# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Config v2 (queue-local environments) loader tests.

Covers entry-only version dispatch, strict closed v2 schema, include merging,
queue-local environment/recipe precedence, client access trees, discovery
stubs, pin write-back and legacy parser compatibility. Everything is offline
and uses synthetic fixture values only.
"""

from __future__ import annotations

import copy
import json
import textwrap
from pathlib import Path

import pytest

from compute_mcp.config import (
    CONFIG_VERSION_KEY,
    CONFIG_VERSION_V2,
    MAX_POLICY_COUNT,
    ConfigError,
    EnvironmentRecipe,
    TargetConfig,
    append_client,
    append_token_hash,
    container_login_user,
    load_config,
    parse_config,
    parse_config_v2,
    parse_duration_minutes_exact,
    pin_queue_environment_host_key,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PlanInvalid,
    PolicyDenied,
    QueueProfile,
    StalePolicy,
    StubQueue,
    deployment_digest_for,
    deployment_identity_for,
    effective_pool_limits,
    effective_queue_max_jobs,
    effective_target_max_jobs,
    environment_limit,
    queue_access,
    queue_environments_granted,
    queue_runnable_reasons,
    reload_policy_atomic,
    resolve_effective_plan,
    resolve_partition_selector,
    target_access,
)

PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_C = "SHA256:" + "C" * 43
PIN_D = "SHA256:" + "D" * 43
CLEAN_IMAGE = "/scratch/operator/prepared/benchmark.sif"
IMAGE_DIGEST = "sha256:" + "0123456789abcdef" * 4


V2_EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml"


def _example_toml() -> str:
    return V2_EXAMPLE.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1-12", 2160),
        ("1-12:30", 2190),
        ("2-00", 2880),
        ("0-01", 60),
        ("1-12:00:00", 2160),
    ],
)
def test_parse_duration_accepts_day_hour_forms(value, expected):
    assert parse_duration_minutes_exact(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "1-12.5",
        "1-12:30.5",
        "1-24",
        "1-12:60",
        "1-12:30:60",
        "0-00",
        "-1-12",
        "1--12",
    ],
)
def test_parse_duration_rejects_fractional_and_invalid_day_hour_forms(value):
    with pytest.raises(ConfigError):
        parse_duration_minutes_exact(value)


def _write_tokens(tmp_path: Path, names: tuple[str, ...] = ("alpaka", "restricted", "newci")) -> Path:
    path = tmp_path / "tokens.toml"
    lines = ["[tokens]"]
    for name in names:
        lines.append(f'{name} = "token-{name}"')
    path.write_text("\n".join(lines) + "\n")
    return path


def _load_example(tmp_path: Path):
    tokens = _write_tokens(tmp_path)
    path = tmp_path / "example.toml"
    path.write_text(
        _example_toml().replace(
            'token_file = "/etc/computemcp/tokens.toml"\n', ""
        )
    )
    return load_config(path, token_file=str(tokens))


def _example_path() -> Path:
    return V2_EXAMPLE


def _example_copy(tmp_path: Path) -> Path:
    """Copy the complete example with a local sibling tokens file for writers."""
    text = _example_toml()
    text = text.replace('token_file = "/etc/computemcp/tokens.toml"\n', "")
    path = tmp_path / "gateway.toml"
    path.write_text(text)
    _write_tokens(tmp_path)
    return path


def _v2_raw() -> dict:
    """Minimal complete canonical v2 target + client fixture."""
    return copy.deepcopy(
        {
            CONFIG_VERSION_KEY: CONFIG_VERSION_V2,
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
                "site": {
                    "ssh_targets": ["site"],
                    "user": "site-login",
                    "container_user": "ubuntu",
                    "client_key": "/home/operator/.ssh/computemcp",
                    "route_host_key_sha256": PIN_D,
                    "host_key_check": "on",
                    "job_transport": "mux",
                    "home_base": "/scratch/operator/homes",
                    "root_mode": "fakeroot",
                    "bundle": {"source": "computemcp-container"},
                    "container": {
                        "runtime": "apptainer",
                        "storage-root": "/scratch/operator/computemcp",
                        "image": "docker://ubuntu:24.04",
                        "gpus": ["nvidia"],
                        "build-location": "login",
                    },
                    "allocation": {
                        "single-node": "gpu-proportional",
                        "multi-node": "full",
                        "max-nodes": 2,
                    },
                    "slurm": {
                        "resource-pool": "pool",
                        "default-queue": "q1",
                        "inspect": {
                            "operations": [
                                "partitions",
                                "jobs",
                                "accounting",
                                "diagnose",
                            ],
                            "fields": [
                                "partition-limits",
                                "node-shapes",
                                "gpu-types",
                                "own-associations",
                            ],
                        },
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
                        "q1": {
                            "partition": "p1",
                            "account": "acct",
                            "qos": "normal",
                            "default-environment": "dev",
                            "default-time": "01:00:00",
                            "limits": {"nodes": 2, "time": "12:00:00"},
                            "node": {
                                "cpus": 48,
                                "gpus": 4,
                                "memory": "300000M",
                            },
                            "environments": {
                                "dev": {
                                    "architecture": "x86_64",
                                    "root_mode": "fakeroot",
                                    "host_key_sha256": PIN_A,
                                    "gpus-per-node": 1,
                                    "walltime": "02:00:00",
                                },
                                "bench": {
                                    "architecture": "x86_64",
                                    "build-location": "compute",
                                    "host_key_sha256": PIN_B,
                                    "gpus-per-node": 4,
                                    "walltime": "04:00:00",
                                },
                            },
                        },
                        "q-stub": {},
                        "q-next": {
                            "partition": "gpu-next",
                            "test": {
                                "pairs": [{"account": "acct", "qos": "normal"}],
                                "max-nodes": 1,
                                "max-gpus-per-node": 1,
                                "max-cpus-per-node": 16,
                                "max-mem-per-node": "64000M",
                                "max-time": "00:10:00",
                            },
                        },
                    },
                }
            },
            "clients": {
                "ci": {
                    "token": "ci-token",
                    "label": "CI",
                    "access": {
                        "site": {
                            "max-jobs": 2,
                            "queues": {
                                "q1": {
                                    "environments": ["dev", "bench"],
                                    "max-jobs": 2,
                                },
                                "q-stub": {},
                                "q-next": {
                                    "test": True,
                                    "associations": True,
                                },
                            },
                        }
                    },
                }
            },
        }
    )


@pytest.mark.parametrize(
    "bad_hash",
    [
        "sha256:abc",
        "sha256:" + "A" * 64,
        "sha256:" + "g" * 64,
        "sha256:" + "0" * 64 + "garbage",
        "sha256:" + "\u00e9" * 64,
        "plain-token",
    ],
)
def test_v2_config_load_rejects_noncanonical_token_hash(tmp_path, bad_hash):
    import tomlkit

    raw = _v2_raw()
    client = raw["clients"]["ci"]
    client.pop("token")
    client["token_hash"] = bad_hash
    path = tmp_path / "config.toml"
    path.write_text(tomlkit.dumps(raw), encoding="utf-8")
    with pytest.raises(ConfigError, match="token_hash"):
        parse_config(raw)
    with pytest.raises(ConfigError, match="token_hash"):
        load_config(path)


def test_v2_config_accepts_canonical_token_hash():
    raw = _v2_raw()
    client = raw["clients"]["ci"]
    client.pop("token")
    client["token_hash"] = "sha256:" + "a" * 64
    config = parse_config(raw)
    assert config.clients["ci"].token_sha256 == "sha256:" + "a" * 64


def test_v2_config_load_rejects_noncanonical_token_hash_from_token_file(tmp_path):
    import tomlkit

    raw = _v2_raw()
    raw["clients"]["ci"].pop("token")
    path = tmp_path / "config.toml"
    path.write_text(tomlkit.dumps(raw), encoding="utf-8")
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\nci = "sha256:abc"\n', encoding="utf-8")
    with pytest.raises(ConfigError, match="token hash for 'ci'"):
        load_config(path, token_file=str(tokens))


@pytest.mark.parametrize("legacy_key", ["sbatch-map", "srun-map"])
def test_v2_canonical_target_rejects_legacy_sibling_stage_maps(legacy_key):
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"][legacy_key] = {
        "cpus-per-node": "cpus-per-task"
    }
    with pytest.raises(ConfigError, match=legacy_key):
        parse_config(raw)


@pytest.mark.parametrize("other_mem", ["mem", "mem-per-cpu"])
@pytest.mark.parametrize("where", ["target", "queue"])
def test_v2_managed_stages_reject_conflicting_memory_option_families(other_mem, where):
    raw = _v2_raw()
    options = {other_mem: "8G", "mem-per-gpu": "4G"}
    if where == "target":
        raw["targets"]["site"]["slurm"]["sbatch"].update(options)
    else:
        raw["targets"]["site"]["queues"]["q1"]["stages"] = {
            "sbatch": {
                "ntasks-per-node": 1,
                **options,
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
                "mapping": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
            },
        }
    with pytest.raises(ConfigError, match="duplicate option alias"):
        parse_config(raw)


@pytest.mark.parametrize("where", ["target", "queue"])
def test_v2_managed_stages_reject_mem_per_gpu_with_mapped_memory_per_node(where):
    raw = _v2_raw()
    if where == "target":
        raw["targets"]["site"]["slurm"]["sbatch"]["mem-per-gpu"] = "4G"
    else:
        raw["targets"]["site"]["queues"]["q1"]["stages"] = {
            "sbatch": {
                "ntasks-per-node": 1,
                "mem-per-gpu": "4G",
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
                "mapping": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
            },
        }
    with pytest.raises(ConfigError, match="mem-per-gpu"):
        parse_config(raw)


# -- Examples A-D fixture loading and target precedence ----------------


def test_examples_a_d_load_two_queues_three_deployments_recipe_precedence_no_synthetic_targets(
    tmp_path: Path,
):
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "base.toml").write_text(
        textwrap.dedent(
            f"""\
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
            resource-pool = "rosi-site"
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

            [targets.rosi.environments.development]
            image = "docker://ubuntu:24.04"
            gpus = ["nvidia"]
            container_user = "developer"
            build-location = "login"
            """
        )
    )
    (systems / "queues-a-b.toml").write_text(
        textwrap.dedent(
            f"""\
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

            [targets.rosi.queues.gpu-v100.allocation]
            single-node = "gpu-proportional"
            multi-node = "full"
            max-nodes = 2

            [targets.rosi.queues.gpu-v100.provision-env]
            login = ["module load apptainer"]
            compute = ["module load apptainer", "module load openmpi/4.1"]

            [targets.rosi.queues.gpu-v100.environments.development]
            architecture = "x86_64"
            root_mode = "fakeroot"
            host_key_sha256 = "{PIN_A}"
            nodes = 1
            gpus-per-node = 1
            walltime = "02:00:00"

            [targets.rosi.queues.gpu-v100.environments.benchmark]
            image = "docker://example.invalid/benchmark:1"
            gpus = ["nvidia"]
            architecture = "x86_64"
            build-location = "compute"
            host_key_sha256 = "{PIN_B}"
            nodes = 1
            gpus-per-node = 4
            walltime = "06:00:00"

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
            """
        )
    )
    (systems / "stubs-d.toml").write_text(
        textwrap.dedent(
            """\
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
            """
        )
    )
    (systems / "clients-c-d.toml").write_text(
        textwrap.dedent(
            """\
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

            [clients.alpaka.access.rosi.queues.cpu-new]

            [clients.alpaka.access.rosi.queues.next]
            test = true
            associations = true

            [clients.restricted]
            token = "restricted-token"
            label = "Development only"

            [clients.restricted.access.rosi]
            max-jobs = 1

            [clients.restricted.access.rosi.queues.gpu-v100]
            environments = ["development"]
            max-jobs = 1
            """
        )
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text(
        textwrap.dedent(
            """\
            config-version = 2
            include = [
                "systems/base.toml",
                "systems/queues-a-b.toml",
                "systems/stubs-d.toml",
                "systems/clients-c-d.toml",
            ]
            """
        )
    )
    config = load_config(entry)
    snapshot = config.policy_snapshot
    assert snapshot is not None
    assert config.config_version == 2
    assert snapshot.config_version == 2
    assert config.include_paths == tuple(
        str(systems / name)
        for name in (
            "base.toml",
            "queues-a-b.toml",
            "stubs-d.toml",
            "clients-c-d.toml",
        )
    )
    # Reusable recipes never synthesize dotted child targets.
    assert set(config.targets) == {"rosi"}
    target = config.targets["rosi"]
    assert set(target.environment_recipes) == {"development"}
    recipe = target.environment_recipes["development"]
    assert recipe == EnvironmentRecipe(
        image="docker://ubuntu:24.04",
        gpus=("nvidia",),
        container_user="developer",
        build_location="login",
    )
    policy = snapshot.targets["rosi"]
    assert isinstance(policy.queues["gpu-v100"], QueueProfile)
    assert isinstance(policy.queues["gpu-h100"], QueueProfile)
    assert isinstance(policy.queues["cpu-new"], StubQueue)
    assert isinstance(policy.queues["next"], StubQueue)
    assert policy.default_queue == "gpu-v100"
    assert set(policy.queues["gpu-v100"].environments) == {
        "development",
        "benchmark",
    }
    assert set(policy.queues["gpu-h100"].environments) == {"development"}
    deployments = [
        (queue, env)
        for queue in ("gpu-v100", "gpu-h100")
        for env in policy.queues[queue].environments
    ]
    assert len(deployments) == 3
    v100 = policy.queues["gpu-v100"]
    dev = v100.environments["development"]
    benchmark = v100.environments["benchmark"]
    h100_dev = policy.queues["gpu-h100"].environments["development"]
    # Precedence: container -> same-named recipe -> local.
    assert dev.image == "docker://ubuntu:24.04"
    assert dev.defaults_origin["image"] == "recipe"
    assert dev.container_user == "developer"
    assert dev.defaults_origin["container_user"] == "recipe"
    assert dev.build_location == "login"
    assert dev.defaults_origin["build_location"] == "recipe"
    assert dev.architecture == "x86_64"
    assert dev.defaults_origin["architecture"] == "local"
    assert dev.host_key_sha256 == PIN_A
    assert dev.defaults_origin["host_key_sha256"] == "local"
    assert (dev.nodes, dev.gpus_per_node, dev.walltime_minutes) == (1, 1, 120)
    # Local-only benchmark does not inherit the recipe or the target pin.
    assert benchmark.image == "docker://example.invalid/benchmark:1"
    assert benchmark.defaults_origin["image"] == "local"
    assert benchmark.build_location == "compute"
    assert benchmark.defaults_origin["build_location"] == "local"
    assert benchmark.container_user is None
    assert (benchmark.nodes, benchmark.gpus_per_node, benchmark.walltime_minutes) == (
        1,
        4,
        360,
    )
    # Same-named recipe on another queue keeps recipe provenance but local
    # build-location/gpu defaults replace it.
    assert h100_dev.image == "docker://ubuntu:24.04"
    assert h100_dev.defaults_origin["image"] == "recipe"
    assert h100_dev.container_user == "developer"
    assert h100_dev.defaults_origin["container_user"] == "recipe"
    assert h100_dev.build_location == "compute"
    assert h100_dev.defaults_origin["build_location"] == "local"
    assert (h100_dev.gpus_per_node, h100_dev.walltime_minutes) == (2, 60)
    assert h100_dev.host_key_sha256 == PIN_C
    # Stubs carry registry/discovery semantics only.
    cpu_stub = policy.queues["cpu-new"]
    assert (cpu_stub.partition, cpu_stub.explicit_partition, cpu_stub.test) == (
        "cpu-new",
        False,
        None,
    )
    next_stub = policy.queues["next"]
    assert (next_stub.partition, next_stub.explicit_partition) == (
        "gpu-next",
        True,
    )
    assert next_stub.test is not None
    assert next_stub.test.pairs == (("project123", "normal"),)
    # Example C/D client grants round-trip.
    alpaka = snapshot.clients["alpaka"]
    restricted = snapshot.clients["restricted"]
    assert effective_target_max_jobs(alpaka, "rosi") == 2
    assert effective_queue_max_jobs(alpaka, "rosi", "gpu-v100") == 2
    assert queue_environments_granted(alpaka, "rosi", "gpu-v100") == frozenset(
        {"development", "benchmark"}
    )
    assert queue_access(alpaka, "rosi", "cpu-new").environments == frozenset()
    assert queue_access(alpaka, "rosi", "next").test is True
    assert queue_access(alpaka, "rosi", "next").associations is True
    assert effective_target_max_jobs(restricted, "rosi") == 1
    assert queue_environments_granted(
        restricted, "rosi", "gpu-v100"
    ) == frozenset({"development"})
    assert "gpu-h100" not in restricted.access["rosi"].queues
    assert target_access(alpaka, "rosi").queues["gpu-h100"].max_jobs == 1


# -- Environment default selection and fail-closed fallback --------------


def test_environment_default_selection_and_fail_closed_no_fallback():
    # Exactly one environment may be the implicit default.
    raw = _v2_raw()
    q1 = raw["targets"]["site"]["queues"]["q1"]
    q1.pop("default-environment")
    q1["environments"] = {"dev": q1["environments"]["dev"]}
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["environments"] = ["dev"]
    config = parse_config(raw)
    queue = config.policy_snapshot.targets["site"].queues["q1"]
    assert queue.default_environment is None
    plan = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(principal="ci", target="site"),
        mode="preview",
    )
    assert plan.environment == "dev"

    # Multiple environments without default-environment fail deterministically.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"].pop("default-environment")
    with pytest.raises(ConfigError, match="default-environment"):
        parse_config(raw)

    # Missing local default reference is rejected.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["default-environment"] = "ghost"
    with pytest.raises(ConfigError, match="not a queue-local environment"):
        parse_config(raw)

    # A target recipe is not a runnable local environment default.
    raw = _v2_raw()
    raw["targets"]["site"]["environments"] = {
        "recipe-only": {"image": "docker://ubuntu:24.04", "build-location": "login"}
    }
    raw["targets"]["site"]["queues"]["q1"]["default-environment"] = "recipe-only"
    with pytest.raises(ConfigError, match="not a queue-local environment"):
        parse_config(raw)

    # Default unauthorized for the caller fails closed (no fallback to another
    # explicitly granted environment); an explicit authorized alternative works.
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"][
        "environments"
    ] = ["bench"]
    config = parse_config(raw)
    with pytest.raises(PolicyDenied):
        resolve_effective_plan(
            config.policy_snapshot,
            PlanInput(principal="ci", target="site"),
            mode="preview",
        )
    explicit = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(
            principal="ci",
            target="site",
            queue="q1",
            environment="bench",
        ),
        mode="preview",
    )
    assert explicit.environment == "bench"


# -- Privileged keys, injected values, mixed schemas and reload ---------


@pytest.mark.parametrize(
    "key",
    [
        "partition",
        "account",
        "qos",
        "use-site-account",
        "use-site-qos",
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
        "bindings",
        "presets",
        "default-preset",
        "route_control",
        "unknown-key",
    ],
)
def test_privileged_queue_local_environment_keys_rejected(key):
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"][key] = "value"
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_route_control_default_and_operator_values():
    assert parse_config(_v2_raw()).targets["site"].route_control == "client"
    raw = _v2_raw()
    raw["targets"]["site"]["route_control"] = "operator"
    assert parse_config(raw).targets["site"].route_control == "operator"
    for bad in ("admin", "true", 1, ["client"]):
        bad_raw = _v2_raw()
        bad_raw["targets"]["site"]["route_control"] = bad
        with pytest.raises(ConfigError, match="route_control"):
            parse_config(bad_raw)


def test_privileged_recipe_and_injected_values_rejected():
    for key, value in (
        ("host_key_sha256", PIN_A),
        ("host-home", "/host/home"),
        ("auto_connect", False),
        ("route_control", "operator"),
        ("idle_stop", 5),
        ("node_info", []),
        ("cpus", 2),
        ("memory", "1G"),
        ("nodes", 1),
        ("gpus-per-node", 1),
        ("walltime", "01:00:00"),
        ("partition", "p"),
    ):
        raw = _v2_raw()
        raw["targets"]["site"]["environments"] = {
            "dev": {"image": "docker://ubuntu:24.04", key: value}
        }
        with pytest.raises(ConfigError):
            parse_config(raw)
    for key, value in (
        ("image", "docker://ubuntu:24.04 --wrap=evil"),
        ("image", "docker://ubuntu:24.04\n--wrap=evil"),
        ("architecture", "x86_64;rm"),
        ("container_user", "root"),
        ("container_user", "Bad User"),
        ("root_mode", "root"),
        ("clean-image", "/scratch/../etc/passwd"),
        ("image-digest", "sha256:short"),
        ("gpus", ["nvidia", "unknown-vendor"]),
        ("sandbox", "yes"),
        ("build-location", "elsewhere"),
    ):
        raw = _v2_raw()
        raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"][key] = value
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Injected scheduler options/stage controls fail closed.
    for stage_options in (
        {"ntasks-per-node": 1, "wrap": "evil"},
        {"ntasks-per-node": 1, "test-only": True},
        {"ntasks-per-node": 1, "parsable": True},
        {"ntasks-per-node": 1, "bad option": 1},
        {"ntasks-per-node": 1, "bad\nkey": 1},
        {"ntasks-per-node": 1, "nodes": 1, "n": 1},
    ):
        raw = _v2_raw()
        raw["targets"]["site"]["slurm"]["sbatch"] = stage_options
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Queue-local complete stages may not repeat partition/qos/time/account.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["stages"] = {
        "sbatch": {
            "partition": "p",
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
            "mapping": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
        },
    }
    with pytest.raises(ConfigError, match="reserved option"):
        parse_config(raw)
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["stages"] = {
        "sbatch": {
            "ntasks-per-node": 1,
            "wrap": "evil",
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
            "mapping": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
        },
    }
    with pytest.raises(ConfigError, match="not permitted"):
        parse_config(raw)
    # Queue provision-env is operator-only table data and rejects bad lines.
    for provision in (
        ["module load apptainer"],
        {"login": ["module load apptainer"], "typo": []},
        {"login": ["line\x00evil"]},
        {"compute": ["line\rextra"]},
        {"login": [""]},
        {"login": "module load apptainer"},
    ):
        raw = _v2_raw()
        raw["targets"]["site"]["queues"]["q1"]["provision-env"] = provision
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Apptainer-only local settings are rejected on a non-Apptainer runtime.
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["runtime"] = "docker"
    with pytest.raises(ConfigError, match="apptainer"):
        parse_config(raw)


def test_mixed_legacy_canonical_schemas_rejected_atomically(tmp_path: Path):
    # v2 rejects legacy slurm placement with migration hints.
    for slurm_key, value in (
        ("queues", {"q": {}}),
        ("discovery", {"partitions": ["p"], "fields": ["node-shapes"]}),
        ("tests", {"p": {}}),
        ("shared-create", True),
    ):
        raw = _v2_raw()
        raw["targets"]["site"]["slurm"][slurm_key] = value
        with pytest.raises(ConfigError, match=slurm_key):
            parse_config(raw)
    # v2 rejects presets/bindings on queues as unknown keys.
    for key in ("bindings", "presets", "default-preset"):
        raw = _v2_raw()
        raw["targets"]["site"]["queues"]["q1"][key] = {}
        with pytest.raises(ConfigError, match=key):
            parse_config(raw)
    # v2 clients reject every legacy grant list with a config v2 hint.
    for key, value in (
        ("targets", ["site"]),
        ("job_limits", {"site": 1}),
        ("allowed_queues", {"site": ["q1"]}),
        ("queue_limits", {"site": {"q1": 1}}),
        ("slurm_discovery", {"site": ["p1"]}),
        ("slurm_tests", {"site": ["p1"]}),
        ("shared_create", {"site": True}),
    ):
        raw = _v2_raw()
        raw["clients"]["ci"][key] = value
        with pytest.raises(ConfigError, match=key):
            parse_config(raw)
    # v2 rejects legacy unprofiled Slurm targets and requires explicit queues.
    raw = _v2_raw()
    raw["targets"]["site"].pop("queues")
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(raw)
    raw = _v2_raw()
    raw["targets"]["site"].pop("queues")
    raw["targets"]["site"].pop("slurm")
    raw["targets"]["site"]["node"] = {"cpus": 4, "gpus": 1, "memory": "8G"}
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(raw)
    # Unsupported / non-integer versions never fall back to a legacy parser.
    for version in (1, 3, "2", True, None):
        raw = _v2_raw()
        raw[CONFIG_VERSION_KEY] = version
        with pytest.raises(ConfigError, match="config-version"):
            parse_config(raw)
    # Include files may never declare config-version (entry-only).
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "bad.toml").write_text("config-version = 2\n")
    entry = tmp_path / "entry.toml"
    entry.write_text('include = ["systems/bad.toml"]\n')
    with pytest.raises(ConfigError, match="entry config file"):
        load_config(entry)
    # Mixed legacy/v2 include graphs are rejected atomically in both directions.
    (systems / "legacy-slurm.toml").write_text(
        '[targets.site.slurm.queues.q1]\npartition = "p"\n'
    )
    entry.write_text(
        'config-version = 2\ninclude = ["systems/legacy-slurm.toml"]\n'
        '[clients.ci]\ntoken = "ci"\n[clients.ci.access.site]\n'
    )
    with pytest.raises(ConfigError, match="queues"):
        load_config(entry)
    (systems / "v2-queues.toml").write_text(
        '[targets.site.queues.q1]\npartition = "p"\n'
    )
    entry.write_text(
        'include = ["systems/v2-queues.toml"]\n'
        '[clients.ci]\ntoken = "ci"\ntargets = ["site"]\n'
    )
    with pytest.raises(ConfigError, match="config-version = 2"):
        load_config(entry)
    # Mixed legacy grant on a v2 client in an include is rejected.
    (systems / "legacy-client.toml").write_text(
        '[clients.old]\ntoken = "old"\ntargets = ["site"]\n'
    )
    entry.write_text(
        'config-version = 2\ninclude = ["systems/legacy-client.toml"]\n'
    )
    with pytest.raises(ConfigError, match="targets"):
        load_config(entry)


def test_atomic_reload_keeps_previous_snapshot_and_rejects_invalid(tmp_path: Path):
    path = _example_copy(tmp_path)
    config = load_config(path)
    snapshot = config.policy_snapshot
    assert snapshot is not None
    original_revision = snapshot.revision
    original_targets = dict(config.targets)
    original_text = path.read_text()

    # Invalid reload fails without mutating the active config or snapshot.
    bad = original_text.replace(
        "[clients.restricted.access.rosi]\nmax-jobs = 1\n",
        "[clients.restricted.access.rosi]\nmax-jobz = 1\n",
    )
    assert bad != original_text
    path.write_text(bad)
    with pytest.raises(ConfigError):
        load_config(path)
    with pytest.raises(ConfigError):
        reload_policy_atomic(path, expected_revision=original_revision)
    assert snapshot.revision == original_revision
    assert dict(config.targets) == original_targets

    # Restore and confirm reload still matches the previous revision.
    path.write_text(original_text)
    reloaded = reload_policy_atomic(path, expected_revision=original_revision)
    assert reloaded.revision == original_revision

    # A valid grant change reloads with a new revision; stale guard rejects it.
    changed = original_text.replace(
        "[clients.restricted.access.rosi]\nmax-jobs = 1\n",
        "[clients.restricted.access.rosi]\nmax-jobs = 0\n",
    )
    path.write_text(changed)
    changed_config = load_config(path)
    assert changed_config.policy_snapshot.revision != original_revision
    with pytest.raises(StalePolicy):
        reload_policy_atomic(path, expected_revision=original_revision)


# -- Legacy Docker pin and v1 policy rejection ---------------------------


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
"""


def test_legacy_docker_pin_and_v1_policy_rejection(tmp_path: Path):
    legacy_docker = tmp_path / "legacy-docker.toml"
    legacy_docker.write_text(LEGACY_DOCKER_CONFIG.format(key=tmp_path / "key"))
    with pytest.raises(ConfigError, match="config-version = 2"):
        load_config(legacy_docker)

    # Versionless legacy v1 policy tables are rejected as well.
    legacy_policy = tmp_path / "legacy-policy.toml"
    legacy_policy.write_text(
        textwrap.dedent(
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

            [clients.alpaka]
            token = "secret-a"
            targets = ["rosi"]
            allowed_queues = { rosi = ["short"] }
            """
        )
    )
    with pytest.raises(ConfigError, match="config-version = 2"):
        load_config(legacy_policy)

    # v2 non-Slurm Docker targets keep legacy environment expansion and require
    # an exact access entry for the dotted environment (no sibling grant).
    raw = {
        CONFIG_VERSION_KEY: CONFIG_VERSION_V2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "user": "me",
                "client_key": str(tmp_path / "key"),
                "host_key_check": "off",
                "container": {
                    "runtime": "docker",
                    "storage-root": "/srv/computemcp",
                    "image": "ubuntu:24.04",
                    "gpus": ["nvidia"],
                },
                "bundle": {"source": "computemcp-container"},
                "environments": {
                    "a": {},
                    "b": {"image": "rocm", "gpus": ["amd"], "idle_stop": 60},
                },
            }
        },
        "clients": {
            "one": {
                "token": "one",
                "access": {"host.a": {"max-jobs": 2}},
            }
        },
    }
    v2_cfg = parse_config(raw)
    assert v2_cfg.config_version == 2
    assert set(v2_cfg.targets) == {"host", "host.a", "host.b"}
    assert v2_cfg.targets["host.a"].environment_of == "host"
    assert v2_cfg.targets["host.b"].idle_stop == 60
    one = v2_cfg.clients["one"]
    assert one.targets == ("host.a",)
    assert one.may_access("host.a")
    assert not one.may_access("host")
    assert not one.may_access("host.b")
    assert effective_target_max_jobs(one.slurm_policy, "host.a") == 2

    # v2 non-Slurm environment host-key write-back targets its own table.
    import tomlkit

    from compute_mcp.config import pin_host_key

    pin_raw = copy.deepcopy(raw)
    pin_raw["targets"]["host"]["host_key_check"] = "accept-new"
    pin_path = tmp_path / "v2-pin.toml"
    pin_path.write_text(tomlkit.dumps(pin_raw))
    pin_cfg = load_config(pin_path)
    pinned = pin_host_key(pin_cfg, pin_cfg.targets["host.a"], PIN_A)
    assert pinned.targets["host.a"].host_key_sha256 == PIN_A
    assert load_config(pin_path).targets["host.a"].host_key_sha256 == PIN_A


def test_v2_layout_fails_closed_on_symbolic_host_home_overlap():
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["container"]["host-home"] = "$HOME/site/state"
    with pytest.raises(ConfigError, match="host_home.*overlaps the state path"):
        parse_config(raw)

    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["container"]["host-home"] = "~/u"
    with pytest.raises(ConfigError, match="host_home.*overlaps"):
        parse_config(raw)

    # A trailing absolute suffix matching the symbolic prefix fails closed even
    # when the symbolic path has extra trailing components.
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["container"]["host-home"] = "$HOME/u/x/y"
    with pytest.raises(ConfigError, match="host_home.*overlaps"):
        parse_config(raw)

    # Clearly disjoint mixed host_home still loads; runtime resolves it.
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["container"]["host-home"] = "$HOME/computemcp/home"
    cfg = parse_config(raw)
    assert (
        cfg.targets["site"].container.host_home == "$HOME/computemcp/home"
    )


def test_v2_layout_rejects_home_base_ancestor_with_runnable_environments():
    raw = _v2_raw()
    raw["targets"]["site"]["home_base"] = "/scratch/operator"
    raw["targets"]["site"]["container"]["storage-root"] = (
        "/scratch/operator/computemcp"
    )
    with pytest.raises(ConfigError, match="home_base.*overlaps"):
        parse_config(raw)

    # A base home containing an explicit deploy-dir rejects at the deploy path
    # too, even when state and queue environments stay disjoint from it.
    raw = _v2_raw()
    raw["targets"]["site"]["home_base"] = "/scratch/operator/homes"
    raw["targets"]["site"]["bundle"]["deploy-dir"] = (
        "/scratch/operator/homes/deploy"
    )
    with pytest.raises(
        ConfigError, match="home_base.*overlaps the deploy path"
    ):
        parse_config(raw)

    # A sibling base whose name shares a prefix stays disjoint and loads.
    raw = _v2_raw()
    raw["targets"]["site"]["home_base"] = "/scratch/operator"
    raw["targets"]["site"]["container"]["storage-root"] = (
        "/scratch/operator2/computemcp"
    )
    cfg = parse_config(raw)
    assert cfg.targets["site"].home_base == "/scratch/operator"


def test_v2_layout_fails_closed_on_unresolved_symbolic_deploy_state_overlap():
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "$HOME/site/state"
    with pytest.raises(ConfigError, match="overlaps the state path"):
        parse_config(raw)

    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "$HOME/site/state/bundle"
    with pytest.raises(ConfigError, match="overlaps the state path"):
        parse_config(raw)

    # Clearly disjoint absolute paths still load and keep the explicit layout.
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/u/bundle"
    cfg = parse_config(raw)
    assert cfg.targets["site"].bundle.deploy_dir == "/scratch/u/bundle"

    # A symbolic deploy suffix that does not meet the absolute state segments
    # remains valid at load; the runtime revalidates the resolved path.
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/scratch/u"
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "$HOME/computemcp/bundle"
    cfg = parse_config(raw)
    assert cfg.targets["site"].bundle.deploy_dir == "$HOME/computemcp/bundle"


def test_v2_non_slurm_layout_rejects_deploy_state_and_home_overlaps():
    def fixture():
        return {
            CONFIG_VERSION_KEY: CONFIG_VERSION_V2,
            "targets": {
                "host": {
                    "ssh_targets": ["host"],
                    "user": "me",
                    "client_key": "/tmp/key",
                    "host_key_check": "off",
                    "container": {
                        "runtime": "docker",
                        "storage-root": "/srv/computemcp",
                        "image": "ubuntu:24.04",
                    },
                    "bundle": {
                        "source": "computemcp-container",
                        "deploy-dir": "/srv/bundle",
                    },
                }
            },
            "clients": {
                "one": {
                    "token": "one",
                    "access": {"host": {"max-jobs": 1}},
                }
            },
        }

    # Valid non-Slurm v2 container/bundle target loads.
    raw = fixture()
    cfg = parse_config(raw)
    assert cfg.targets["host"].container.storage_root == "/srv/computemcp"
    assert cfg.targets["host"].bundle.deploy_dir == "/srv/bundle"

    # A non-Slurm deploy-dir inside its container storage state tree rejects.
    raw = fixture()
    raw["targets"]["host"]["bundle"]["deploy-dir"] = (
        "/srv/computemcp/host/state/bundle"
    )
    with pytest.raises(ConfigError, match="overlaps the state path"):
        parse_config(raw)

    # A non-Slurm host-home overlapping the state tree or storage root rejects.
    raw = fixture()
    raw["targets"]["host"]["container"]["host-home"] = (
        "/srv/computemcp/host/state/agent"
    )
    with pytest.raises(ConfigError, match="overlaps the state path"):
        parse_config(raw)
    raw = fixture()
    raw["targets"]["host"]["container"]["host-home"] = "/srv/computemcp/home"
    with pytest.raises(ConfigError, match="overlaps the storage-root path"):
        parse_config(raw)

    # A non-Slurm base home_base under storage-root rejects too.
    raw = fixture()
    raw["targets"]["host"]["home_base"] = "/srv/computemcp/homes"
    with pytest.raises(ConfigError, match="storage-root"):
        parse_config(raw)

    # Dotted non-Slurm environment targets get the same layout separation.
    raw = fixture()
    raw["targets"]["host"]["environments"] = {"a": {}}
    raw["targets"]["host"]["bundle"]["deploy-dir"] = (
        "/srv/computemcp/host.a/state/bundle"
    )
    raw["clients"]["one"]["access"] = {"host.a": {"max-jobs": 1}}
    with pytest.raises(ConfigError, match="overlaps the state path"):
        parse_config(raw)

    # Direct/non-Slurm Docker targets accept shell-resolved $HOME/~ roots and
    # keep overlap checks symbolic.
    raw = fixture()
    raw["targets"]["host"]["container"]["storage-root"] = "$HOME/computemcp"
    raw["targets"]["host"]["home_base"] = "$HOME/computemcp-homes"
    raw["targets"]["host"]["container"]["host-home"] = "$HOME/host-home"
    raw["targets"]["host"]["bundle"]["deploy-dir"] = "$HOME/computemcp/bundle"
    cfg = parse_config(raw)
    target = cfg.targets["host"]
    assert target.container.storage_root == "$HOME/computemcp"
    assert target.home_base == "$HOME/computemcp-homes"
    assert target.container.host_home == "$HOME/host-home"
    assert target.bundle.deploy_dir == "$HOME/computemcp/bundle"
    raw = fixture()
    raw["targets"]["host"]["container"]["storage-root"] = "$HOME/computemcp/"
    raw["targets"]["host"]["home_base"] = "~/computemcp-homes/"
    raw["targets"]["host"]["container"]["host-home"] = "$HOME/host-home/"
    raw["targets"]["host"]["bundle"]["deploy-dir"] = "$HOME/computemcp/bundle/"
    cfg = parse_config(raw)
    target = cfg.targets["host"]
    assert target.container.storage_root == "$HOME/computemcp"
    assert target.home_base == "~/computemcp-homes"
    assert target.container.host_home == "$HOME/host-home"
    assert target.bundle.deploy_dir == "$HOME/computemcp/bundle"
    raw = fixture()
    raw["targets"]["host"]["container"]["storage-root"] = "$HOME/computemcp"
    raw["targets"]["host"]["home_base"] = "$HOME/computemcp/homes"
    with pytest.raises(ConfigError, match="storage-root"):
        parse_config(raw)


def test_v2_bare_storage_root_rejected_at_config_load():
    def non_slurm():
        return {
            CONFIG_VERSION_KEY: CONFIG_VERSION_V2,
            "targets": {
                "host": {
                    "ssh_targets": ["host"],
                    "user": "me",
                    "client_key": "/tmp/key",
                    "host_key_check": "off",
                    "container": {
                        "runtime": "docker",
                        "storage-root": "$HOME",
                        "image": "ubuntu:24.04",
                    },
                    "bundle": {
                        "source": "computemcp-container",
                        "deploy-dir": "/srv/bundle",
                    },
                }
            },
            "clients": {
                "one": {
                    "token": "one",
                    "access": {"host": {"max-jobs": 1}},
                }
            },
        }

    # Direct/non-Slurm bare roots can never derive a disjoint home_base or
    # separate from an explicit one, so load rejects them up front.
    for storage_root in ("$HOME", "~", "/", "$HOME/", "~/"):
        for home_base in (None, "/scratch/homes", "$HOME/homes"):
            raw = non_slurm()
            raw["targets"]["host"]["container"]["storage-root"] = storage_root
            if home_base is not None:
                raw["targets"]["host"]["home_base"] = home_base
            with pytest.raises(ConfigError, match="storage-root must not"):
                parse_config(raw)

    # Canonical Slurm rejects the filesystem root at the same validation step
    # even with an explicit absolute home_base.
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = "/"
    raw["targets"]["site"]["home_base"] = "/scratch/operator/homes"
    with pytest.raises(
        ConfigError, match="storage-root must not be the filesystem root"
    ):
        parse_config(raw)


# -- Split includes, credentials, wildcards, aliases and mixed ACLs ------


def test_split_includes_credentials_dotted_wildcards_aliases_mixed_acls(tmp_path: Path):
    systems = tmp_path / "systems"
    systems.mkdir()
    raw = _v2_raw()
    # Split a target/pool/client fixture across include files.
    import tomlkit

    base = {
        "resource_pools": raw["resource_pools"],
        "targets": {
            "site": {
                key: value
                for key, value in raw["targets"]["site"].items()
                if key != "queues"
            }
        },
    }
    queues = {"targets": {"site": {"queues": raw["targets"]["site"]["queues"]}}}
    clients = {
        "clients": {
            "ci": {
                "label": "CI",
                "access": raw["clients"]["ci"]["access"],
            }
        }
    }
    (systems / "base.toml").write_text(tomlkit.dumps(base))
    (systems / "queues.toml").write_text(tomlkit.dumps(queues))
    (systems / "clients.toml").write_text(tomlkit.dumps(clients))
    tokens = _write_tokens(tmp_path, names=("ci",))
    entry = tmp_path / "gateway.toml"
    entry.write_text(
        'config-version = 2\n'
        'include = ["systems/base.toml", "systems/queues.toml", '
        '"systems/clients.toml"]\n'
    )
    loaded = load_config(entry, token_file=str(tokens))
    assert loaded.config_version == 2
    assert loaded.include_paths == tuple(
        str(systems / n) for n in ("base.toml", "queues.toml", "clients.toml")
    )
    ci = loaded.clients["ci"]
    assert ci.targets == ("site",)
    assert ci.allow_all is False
    assert ci.job_limit("site") == 2
    assert ci.token_sha256.startswith("sha256:")
    assert ci.slurm_policy.resource_limits == {}
    assert ci.slurm_policy.access["site"].max_jobs == 2
    assert effective_target_max_jobs(ci.slurm_policy, "site") == 2
    # No secret or token hash leaks through the snapshot revision/capabilities.
    dumped = json.dumps(
        loaded.policy_snapshot.capabilities("ci", "site").to_dict(),
        sort_keys=True,
    )
    assert "token-ci" not in dumped
    assert ci.token_sha256 not in dumped
    assert ci.token_sha256 not in loaded.policy_snapshot.revision
    # Duplicate leaf across v2 includes is rejected atomically.
    (systems / "duplicate.toml").write_text(
        tomlkit.dumps(
            {"targets": {"site": {"queues": {"q1": {"partition": "p1"}}}}}
        )
    )
    dup_entry = entry.with_name("dup.toml")
    dup_entry.write_text(
        'config-version = 2\ninclude = ["systems/base.toml", '
        '"systems/queues.toml", "systems/duplicate.toml", '
        '"systems/clients.toml"]\n'
    )
    with pytest.raises(ConfigError, match="duplicate configuration value"):
        load_config(dup_entry, token_file=str(tokens))

    # Wildcards and dotted canonical selectors in access trees are rejected.
    for mutate in (
        lambda r: r["clients"]["ci"]["access"].__setitem__("*", {}),
        lambda r: r["clients"]["ci"]["access"]["site"]["queues"].__setitem__(
            "*", {}
        ),
        lambda r: r["clients"]["ci"]["access"]["site"]["queues"]["q1"].__setitem__(
            "environments", ["*"]
        ),
        lambda r: r["clients"]["ci"]["access"]["site"].__setitem__(
            "environment-limits", {"*": 1}
        ),
        lambda r: r["clients"]["ci"]["access"].__setitem__("site.dev", {}),
    ):
        candidate = _v2_raw()
        mutate(candidate)
        with pytest.raises(ConfigError):
            parse_config(candidate)

    # Duplicate physical partition aliases load separately but require a
    # logical alias and never union client grants across aliases.
    raw = _v2_raw()
    q1 = raw["targets"]["site"]["queues"]["q1"]
    q1_alt = copy.deepcopy(q1)
    q1_alt["environments"]["dev"]["host_key_sha256"] = PIN_C
    q1_alt["default-environment"] = "dev"
    raw["targets"]["site"]["queues"]["q1-alt"] = q1_alt
    # Both aliases map to physical partition p1; client grants only q1.
    config = parse_config(raw)
    policy = config.policy_snapshot.targets["site"]
    assert policy.queues["q1"].partition == policy.queues["q1-alt"].partition == "p1"
    with pytest.raises(PlanInvalid):
        resolve_partition_selector(policy, "p1")
    assert resolve_partition_selector(policy, "q1") == "q1"
    client_policy = config.policy_snapshot.clients["ci"]
    assert queue_environments_granted(client_policy, "site", "q1") == frozenset(
        {"dev", "bench"}
    )
    assert queue_access(client_policy, "site", "q1-alt") is None

    # Mixed pre-v2 ACL keys in a v2 client (access + legacy list) are rejected
    # atomically rather than merged.
    raw = _v2_raw()
    raw["clients"]["ci"]["allowed_queues"] = {"site": ["q1"]}
    with pytest.raises(ConfigError, match="allowed_queues"):
        parse_config(raw)

    # Credentials round-trip: duplicate tokens and invalid references reject.
    raw = _v2_raw()
    raw["clients"]["other"] = {
        "token": "ci-token",
        "access": {"site": {"max-jobs": 1}},
    }
    with pytest.raises(ConfigError, match="share the same token"):
        parse_config(raw)


# -- Complete v2 roundtrip, writers, approvals, stubs and legacy ---------


def test_complete_v2_roundtrip_append_reload_mixed_acl_stub_typos_legacy(tmp_path: Path):
    tokens = _write_tokens(tmp_path)
    example_path = tmp_path / "example.toml"
    example_path.write_text(
        _example_toml().replace(
            'token_file = "/etc/computemcp/tokens.toml"\n', ""
        )
    )
    config = load_config(example_path, token_file=str(tokens))
    snapshot = config.policy_snapshot
    assert config.config_version == 2
    assert snapshot.config_version == 2
    assert set(config.targets) == {"rosi"}
    assert set(config.targets["rosi"].environment_recipes) == {"development"}
    policy = snapshot.targets["rosi"]
    assert set(policy.queues) == {"gpu-v100", "gpu-h100", "cpu-new", "next"}
    assert isinstance(policy.queues["gpu-v100"], QueueProfile)
    assert isinstance(policy.queues["cpu-new"], StubQueue)
    assert set(policy.queues["gpu-v100"].environments) == {
        "development",
        "benchmark",
    }
    assert set(policy.queues["gpu-h100"].environments) == {"development"}
    assert policy.queues["gpu-v100"].default_environment == "development"
    assert policy.queues["gpu-v100"].provision_env.login == (
        "source /etc/profile.d/modules.sh",
        "module load apptainer",
    )
    assert policy.queues["gpu-v100"].provision_env.compute == (
        "source /etc/profile.d/modules.sh",
        "module load apptainer",
        "module load openmpi/4.1",
    )
    assert policy.inspect is not None
    assert policy.inspect.fields == frozenset(
        {
            "partition-limits",
            "node-shapes",
            "gpu-types",
            "own-associations",
        }
    )
    # Round-trip every example grant and limit.
    alpaka = snapshot.clients["alpaka"]
    restricted = snapshot.clients["restricted"]
    assert target_access(alpaka, "rosi").max_jobs == 2
    assert queue_access(alpaka, "rosi", "gpu-v100").max_jobs == 2
    assert queue_environments_granted(alpaka, "rosi", "gpu-v100") == frozenset(
        {"development", "benchmark"}
    )
    assert queue_access(alpaka, "rosi", "gpu-h100").max_jobs == 1
    assert queue_environments_granted(alpaka, "rosi", "gpu-h100") == frozenset(
        {"development"}
    )
    assert queue_access(alpaka, "rosi", "cpu-new") is not None
    assert queue_access(alpaka, "rosi", "cpu-new").environments == frozenset()
    assert queue_access(alpaka, "rosi", "next").test is True
    assert queue_access(alpaka, "rosi", "next").associations is True
    assert effective_target_max_jobs(restricted, "rosi") == 1
    assert effective_queue_max_jobs(restricted, "rosi", "gpu-v100") == 1
    assert queue_environments_granted(
        restricted, "rosi", "gpu-v100"
    ) == frozenset({"development"})
    assert environment_limit(alpaka, "rosi", "development") is None
    # Capabilities advertise queue-local environments additively.
    caps = snapshot.capabilities("alpaka", "rosi", environment_support=True)
    assert caps.queue_environments is True
    assert caps.capability_version == 2
    assert caps.config_versions == (2,)
    assert set(caps.to_dict()["queue_profiles"]) == {
        "gpu-v100",
        "gpu-h100",
        "cpu-new",
        "next",
    }

    # Approval/write path: append_client v2 renders the access tree, reloads,
    # and rolls back invalid or legacy mixed requests.
    copy_path = _example_copy(tmp_path)
    before = copy_path.read_text()
    append_client(
        copy_path,
        "newci",
        label="New CI",
        access={
            "rosi": {
                "max-jobs": 2,
                "environment-limits": {"development": 1},
                "queues": {
                    "gpu-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                        "test": False,
                        "associations": False,
                        "shared-use": False,
                    },
                    "cpu-new": {},
                },
            }
        },
        resource_limits={"rosi-site": {"max-active-jobs": 1}},
    )
    updated = load_config(copy_path)
    newci = updated.clients["newci"]
    assert newci.label == "New CI"
    assert newci.targets == ("rosi",)
    assert target_access(updated.policy_snapshot.clients["newci"], "rosi").max_jobs == 2
    assert environment_limit(
        updated.policy_snapshot.clients["newci"], "rosi", "development"
    ) == 1
    assert queue_environments_granted(
        updated.policy_snapshot.clients["newci"], "rosi", "gpu-v100"
    ) == frozenset({"development"})
    assert queue_access(
        updated.policy_snapshot.clients["newci"], "rosi", "cpu-new"
    ) is not None
    assert newci.slurm_policy.resource_limits["rosi-site"]["max-active-jobs"] == 1
    # Modified file kept all existing grants unchanged.
    assert queue_environments_granted(
        updated.policy_snapshot.clients["restricted"], "rosi", "gpu-v100"
    ) == frozenset({"development"})
    after_valid = copy_path.read_text()
    # Invalid v2 append (unknown queue) rolls back the file atomically.
    with pytest.raises(ConfigError):
        append_client(
            copy_path,
            "bad",
            access={"rosi": {"queues": {"missing": {}}}},
        )
    assert copy_path.read_text() == after_valid
    # Legacy/mixed approval shapes are rejected in v2 and leave file intact.
    for kwargs in (
        {"targets": ("rosi",), "access": {"rosi": {}}},
        {"access": {"rosi": {}}, "allowed_queues": {"rosi": []}},
        {"access": {"rosi": {}}, "job_limits": {"rosi": 1}},
        {"access": {"rosi": {}}, "config_version": 1},
    ):
        with pytest.raises(TypeError):
            append_client(copy_path, "mixed", **kwargs)
        assert copy_path.read_text() == after_valid
    with pytest.raises(ConfigError):
        append_client(copy_path, "mixed", access=None)
    assert copy_path.read_text() == after_valid

    # Misspelled stub/access keys are rejected instead of silently becoming a
    # different stub/full entry; mixed old/new ACLs reject atomically.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["stub-typo"] = {"partitoin": "p2"}
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q-stub"]["partitoin"] = "p2"
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-stub"] = {
        "assosiations": True
    }
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["environment"] = [
        "dev"
    ]
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-stub"] = {
        "environments": ["dev"]
    }
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["max-jobs"] = "2"
    with pytest.raises(ConfigError):
        parse_config(raw)
    # A valid copy of the fixture still loads after every rejected attempt.
    assert parse_config(_v2_raw()).policy_snapshot.config_version == 2
    # A versionless legacy fixture is rejected without config-version = 2.
    legacy_path = tmp_path / "legacy.toml"
    legacy_path.write_text(
        """
[clients.admin]
token = "admin-token"
targets = ["hal"]
admin = true

[targets.hal]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 9
user = "agent"
host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
""",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="config-version = 2"):
        load_config(legacy_path)


# -- Config/API additions ---------------------------------------------------


def test_v2_recipe_precedence_no_synthetic_targets_and_target_pin_not_inherited():
    raw = _v2_raw()
    raw["targets"]["site"]["environments"] = {
        "dev": {
            "image": "docker://example.invalid/recipe:1",
            "gpus": ["nvidia"],
            "sandbox": True,
            "build-location": "login",
            "architecture": "x86_64",
            "container_user": "recipeuser",
            "root_mode": "fakeroot",
        }
    }
    raw["targets"]["site"]["host_key_sha256"] = PIN_D
    # Local environment has no pin or root_mode; the target pin must never be
    # inherited and root_mode comes from the same-named recipe.
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"].pop(
        "host_key_sha256"
    )
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"].pop("root_mode")
    config = parse_config(raw)
    assert set(config.targets) == {"site"}
    assert isinstance(config.targets["site"].environment_recipes["dev"], EnvironmentRecipe)
    queue = config.policy_snapshot.targets["site"].queues["q1"]
    env = queue.environments["dev"]
    assert env.image == "docker://example.invalid/recipe:1"
    assert env.defaults_origin["image"] == "recipe"
    assert env.container_user == "recipeuser"
    assert env.defaults_origin["container_user"] == "recipe"
    assert env.root_mode == "fakeroot"
    assert env.defaults_origin["root_mode"] == "recipe"
    assert env.sandbox is True
    assert env.host_key_sha256 is None
    # Local values override the same-named recipe.
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"].update(
        {"image": "docker://example.invalid/local:1", "container_user": "localuser", "gpus": []}
    )
    config = parse_config(raw)
    env = config.policy_snapshot.targets["site"].queues["q1"].environments["dev"]
    assert env.image == "docker://example.invalid/local:1"
    assert env.defaults_origin["image"] == "local"
    assert env.container_user == "localuser"
    assert env.defaults_origin["container_user"] == "local"
    assert env.gpus == ()
    assert env.defaults_origin["gpus"] == "local"
    # A target recipe alone never makes a queue runnable.
    raw = _v2_raw()
    raw["targets"]["site"]["environments"] = {
        "dev": {"image": "docker://ubuntu:24.04"}
    }
    raw["targets"]["site"]["queues"]["q1"].pop("environments")
    raw["targets"]["site"]["queues"]["q1"].pop("default-environment")
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"].pop("environments")
    with pytest.raises(ConfigError, match="queue-local environment"):
        parse_config(raw)
    # Direct recipe validation rejects invalid fields/values.
    for kwargs in (
        {"image": "bad image"},
        {"gpus": ["unknown"]},
        {"sandbox": "yes"},
        {"build_location": "somewhere"},
        {"architecture": "x86;rm"},
        {"container_user": "root"},
        {"root_mode": "root"},
        {"clean_image": "/scratch/../x"},
        {"image_digest": "sha256:short"},
    ):
        with pytest.raises(ConfigError):
            EnvironmentRecipe(**kwargs)


def test_v2_allocation_defaults_validation_clean_artifacts_and_gpu_clearing():
    # Target and queue-local allocation.max-nodes share the absolute ceiling.
    raw = _v2_raw()
    raw["targets"]["site"]["allocation"]["max-nodes"] = 100001
    with pytest.raises(ConfigError, match="must not exceed 100000"):
        parse_config(raw)
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["allocation"] = {"max-nodes": 100001}
    with pytest.raises(ConfigError, match="must not exceed 100000"):
        parse_config(raw)
    # Allocation layer validation rejects inconsistent multi-node partial defaults.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"].update(
        {"nodes": 2, "gpus-per-node": 1}
    )
    with pytest.raises(ConfigError, match="multi-node"):
        parse_config(raw)
    # Queue allocation defaults participate in precedence.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["allocation"] = {
        "default-gpus": 2,
        "default-cpus": 8,
        "single-node": "gpu-proportional",
        "multi-node": "full",
        "max-nodes": 2,
    }
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"].pop(
        "gpus-per-node"
    )
    config = parse_config(raw)
    plan = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(principal="ci", target="site", queue="q1", environment="dev"),
        mode="preview",
    )
    assert plan.resources.gpus == 2
    assert plan.resources.cpus == 8
    assert plan.defaults_origin["gpus-per-node"] == "queue"
    assert plan.defaults_origin["cpus-per-node"] == "queue"
    # Clean root mode uses inherited container image/build-location provenance,
    # and rejects explicit local image/build-location conflicts or missing data.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["environments"]["bench"] = {
        "architecture": "x86_64",
        "container_user": "runner",
        "root_mode": "clean",
        "clean-image": CLEAN_IMAGE,
        "image-digest": IMAGE_DIGEST,
        "host_key_sha256": PIN_B,
        "gpus-per-node": 4,
        "walltime": "04:00:00",
    }
    config = parse_config(raw)
    bench = config.policy_snapshot.targets["site"].queues["q1"].environments["bench"]
    assert bench.root_mode == "clean"
    assert bench.defaults_origin["image"] == "container"
    assert bench.defaults_origin["build_location"] == "container"
    assert bench.clean_image == CLEAN_IMAGE and bench.image_digest == IMAGE_DIGEST
    for mutate in (
        lambda env: env.__setitem__("image", "docker://ubuntu:24.04"),
        lambda env: env.__setitem__("build-location", "compute"),
        lambda env: env.pop("image-digest"),
        lambda env: env.pop("clean-image"),
        lambda env: env.__setitem__("root_mode", "fakeroot"),
    ):
        raw = _v2_raw()
        env = raw["targets"]["site"]["queues"]["q1"]["environments"]["bench"]
        env.clear()
        env.update(
            {
                "architecture": "x86_64",
                "container_user": "runner",
                "root_mode": "clean",
                "clean-image": CLEAN_IMAGE,
                "image-digest": IMAGE_DIGEST,
                "host_key_sha256": PIN_B,
                "gpus-per-node": 4,
                "walltime": "04:00:00",
            }
        )
        mutate(env)
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Explicit gpus = [] clears inherited vendor integration on a CPU queue.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["cpu"] = {
        "partition": "cpu",
        "account": "acct",
        "qos": "normal",
        "default-environment": "cpu",
        "default-time": "00:10:00",
        "limits": {
            "time": "01:00:00",
            "nodes": 1,
            "gpus-per-node": 0,
            "cpus-per-node": 16,
            "mem-per-node": "64000M",
        },
        "node": {"cpus": 16, "gpus": 0, "memory": "64000M"},
        "allocation": {
            "single-node": "cpu-proportional",
            "multi-node": "full",
            "max-nodes": 1,
        },
        "environments": {
            "cpu": {
                "architecture": "x86_64",
                "host_key_sha256": PIN_A,
                "gpus": [],
                "cpus-per-node": 4,
                "walltime": "00:10:00",
            }
        },
    }
    raw["clients"]["ci"]["access"]["site"]["queues"]["cpu"] = {
        "environments": ["cpu"],
        "max-jobs": 1,
    }
    config = parse_config(raw)
    cpu_env = config.policy_snapshot.targets["site"].queues["cpu"].environments["cpu"]
    assert cpu_env.gpus == ()
    assert cpu_env.defaults_origin["gpus"] == "local"
    plan = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(principal="ci", target="site", queue="cpu", environment="cpu"),
        mode="preview",
    )
    assert plan.resources.gpus == 0
    assert not any(
        "gres" in arg or "gpu" in arg for arg in plan.rendered.sbatch_argv
    )


def test_v2_client_access_limits_inheritance_stubs_and_environment_limits():
    # Omitted target cap defaults to 1; omitted queue cap inherits it.
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"] = {"queues": {"q1": {"environments": ["dev"]}}}
    config = parse_config(raw)
    policy = config.policy_snapshot.clients["ci"]
    assert target_access(policy, "site").max_jobs == 1
    assert queue_access(policy, "site", "q1").max_jobs is None
    assert effective_target_max_jobs(policy, "site") == 1
    assert effective_queue_max_jobs(policy, "site", "q1") == 1
    # Queue cap above parent is clamped, never raising the parent.
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"] = {
        "max-jobs": 2,
        "queues": {"q1": {"environments": ["dev"], "max-jobs": 5}},
    }
    config = parse_config(raw)
    policy = config.policy_snapshot.clients["ci"]
    assert queue_access(policy, "site", "q1").max_jobs == 5
    assert effective_queue_max_jobs(policy, "site", "q1") == 2
    # Zero disables starts at target or queue scope, including empty entries.
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"] = {
        "max-jobs": 0,
        "queues": {"q1": {"environments": ["dev"]}},
    }
    config = parse_config(raw)
    assert effective_queue_max_jobs(config.policy_snapshot.clients["ci"], "site", "q1") == 0
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"] = {
        "max-jobs": 2,
        "queues": {"q1": {"environments": ["dev"], "max-jobs": 0}},
    }
    config = parse_config(raw)
    assert effective_queue_max_jobs(config.policy_snapshot.clients["ci"], "site", "q1") == 0
    # Positive limits on stubs or missing/empty environments are rejected.
    for qentry in (
        {"max-jobs": 1},
        {"environments": [], "max-jobs": 1},
    ):
        raw = _v2_raw()
        raw["clients"]["ci"]["access"]["site"]["queues"]["q1"] = qentry
        with pytest.raises(ConfigError):
            parse_config(raw)
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-stub"] = {"max-jobs": 1}
    with pytest.raises(ConfigError):
        parse_config(raw)
    # Zero on an empty entry/stub is valid (visible but no new starts).
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"] = {"max-jobs": 0}
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-stub"] = {"max-jobs": 0}
    config = parse_config(raw)
    assert effective_queue_max_jobs(config.policy_snapshot.clients["ci"], "site", "q1") == 0
    # Stubs cannot grant environments; unknown/duplicate/wildcard names reject.
    for qentry in (
        {"environments": ["ghost"]},
        {"environments": ["dev", "dev"]},
        {"environments": ["*"]},
    ):
        raw = _v2_raw()
        raw["clients"]["ci"]["access"]["site"]["queues"]["q1"] = qentry
        with pytest.raises(ConfigError):
            parse_config(raw)
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-stub"] = {"environments": ["dev"]}
    with pytest.raises(ConfigError):
        parse_config(raw)
    # test=true requires a queue test policy; associations requires inspect field.
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["test"] = True
    with pytest.raises(ConfigError, match="test policy"):
        parse_config(raw)
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-next"]["test"] = True
    assert parse_config(raw).policy_snapshot.config_version == 2
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["inspect"]["fields"] = ["partition-limits"]
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-next"]["associations"] = True
    with pytest.raises(ConfigError, match="own-associations"):
        parse_config(raw)
    # shared-use requires a runnable queue and a named environment grant.
    for queue_name, qentry in (
        ("q-stub", {"shared-use": True}),
        ("q1", {"shared-use": True}),
        ("q1", {"environments": ["dev"], "shared-use": True}),
    ):
        raw = _v2_raw()
        raw["clients"]["ci"]["access"]["site"]["queues"][queue_name] = qentry
        if queue_name == "q1" and qentry == {"environments": ["dev"], "shared-use": True}:
            config = parse_config(raw)
            assert queue_access(config.policy_snapshot.clients["ci"], "site", "q1").shared_use is True
        else:
            with pytest.raises(ConfigError):
                parse_config(raw)
    # Environment limits grant no access, require known names, and are bounded.
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"] = {
        "environment-limits": {"dev": 1},
    }
    config = parse_config(raw)
    policy = config.policy_snapshot.clients["ci"]
    assert environment_limit(policy, "site", "dev") == 1
    assert queue_access(policy, "site", "q1") is None
    assert effective_queue_max_jobs(policy, "site", "q1") == 0
    for limits in (
        {"ghost": 1},
        {"dev": -1},
        {"dev": True},
        {"dev": "1"},
    ):
        raw = _v2_raw()
        raw["clients"]["ci"]["access"]["site"] = {"environment-limits": limits}
        with pytest.raises(ConfigError):
            parse_config(raw)
    for field, value in (
        ("max-jobs", -1),
        ("max-jobs", True),
        ("max-jobs", "1"),
        ("shared-create", "yes"),
    ):
        raw = _v2_raw()
        raw["clients"]["ci"]["access"]["site"][field] = value
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Resource limits (pool budgets) remain on the client root and validate.
    raw = _v2_raw()
    raw["clients"]["ci"]["resource_limits"] = {
        "pool": {"max-active-jobs": 2, "max-total-gpus": 8}
    }
    config = parse_config(raw)
    ci = config.clients["ci"]
    assert ci.slurm_policy.resource_limits["pool"]["max-active-jobs"] == 2
    assert ci.slurm_policy.resource_limits["pool"]["max-total-gpus"] == 8
    assert ci.slurm_policy.access["site"].max_jobs == 2

    # Documented memory strings normalize to whole MiB at load.
    raw = _v2_raw()
    raw["clients"]["ci"]["resource_limits"] = {
        "pool": {"max-total-memory": "256000M", "max-active-jobs": 2}
    }
    config = parse_config(raw)
    assert config.clients["ci"].slurm_policy.resource_limits["pool"] == {
        "max-total-memory": 256000,
        "max-active-jobs": 2,
    }


def test_v2_client_resource_limits_partition_cap_effective_min_and_visible_alias():
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1-alt"] = copy.deepcopy(
        raw["targets"]["site"]["queues"]["q1"]
    )
    raw["targets"]["site"]["queues"]["q1-alt"]["environments"]["dev"][
        "host_key_sha256"
    ] = PIN_C
    raw["targets"]["site"]["queues"]["q1-alt"]["default-environment"] = "dev"
    raw["clients"]["ci"]["resource_limits"] = {
        "pool": {"max-total-gpus": 8, "max-active-jobs": 4}
    }
    raw["resource_pools"]["pool"]["partitions"] = {
        "p1": {"max-total-gpus": 4, "max-active-jobs": 2}
    }
    config = parse_config(raw)
    policy = config.policy_snapshot.targets["site"]
    assert policy.queues["q1"].partition == policy.queues["q1-alt"].partition
    # Both aliases visible by default: ambiguous physical selector.
    with pytest.raises(PlanInvalid):
        resolve_partition_selector(policy, "p1")
    # Filtering to one permitted/visible alias resolves it uniquely.
    assert (
        resolve_partition_selector(
            policy, "p1", permitted_queues=frozenset({"q1"})
        )
        == "q1"
    )
    assert (
        resolve_partition_selector(
            policy, "p1", permitted_queues=frozenset({"q1-alt"})
        )
        == "q1-alt"
    )
    # Client limits above a partition cap load successfully and are clamped by
    # the documented effective min across pool maximum, partition cap and
    # client resource_limits.
    client_policy = config.policy_snapshot.clients["ci"]
    pool = config.policy_snapshot.pools["pool"]
    effective = effective_pool_limits(pool, client_policy, "p1")
    assert effective.max_total_gpus == 4
    assert effective.max_active_jobs == 2


def test_v2_append_client_resource_limits_accepts_memory_strings_and_caps(
    tmp_path: Path,
):
    path = _example_copy(tmp_path)
    append_client(
        path,
        "newci",
        access={"rosi": {"max-jobs": 1}},
        resource_limits={
            "rosi-site": {
                "max-total-memory": "256000M",
                "max-active-jobs": 2,
                "max-total-gpus": 4,
            }
        },
    )
    text = path.read_text()
    assert '"max-total-memory" = 256000' in text
    loaded = load_config(path)
    limits = loaded.clients["newci"].slurm_policy.resource_limits["rosi-site"]
    assert limits == {
        "max-total-memory": 256000,
        "max-active-jobs": 2,
        "max-total-gpus": 4,
    }
    after_valid = path.read_text()
    for bad in (
        {"max-total-memory": "1.5M"},
        {"max-total-memory": f"{2**63}M"},
        {"max-active-jobs": 2**31},
        {"max-active-jobs": True},
    ):
        with pytest.raises(ConfigError):
            append_client(
                path,
                "badlimit",
                access={"rosi": {"max-jobs": 1}},
                resource_limits={"rosi-site": bad},
            )
        assert path.read_text() == after_valid


@pytest.mark.parametrize(
    ("token_state", "expected"),
    [("malformed", ConfigError), ("missing", ConfigError)],
)
def test_v2_append_client_restores_config_when_token_file_invalid(
    tmp_path: Path, token_state, expected
):
    token_path = tmp_path / "broken-tokens.toml"
    text = _example_toml().replace(
        'token_file = "/etc/computemcp/tokens.toml"',
        f'token_file = "{token_path}"',
    )
    path = tmp_path / "gateway.toml"
    path.write_text(text)
    if token_state == "malformed":
        token_path.write_text("[tokens\nbroken")
    before = path.read_text()
    with pytest.raises(expected):
        append_client(
            path,
            "newci",
            access={"rosi": {"max-jobs": 1}},
        )
    assert path.read_text() == before
    assert "[clients.newci]" not in path.read_text()


@pytest.mark.parametrize("zero", [0, "0"])
def test_v2_pool_partition_memory_limit_zero_writer_loads(zero):
    import tomllib

    from compute_mcp.setup import ResourcePoolAnswers, render_resource_pool_block

    block = render_resource_pool_block(
        ResourcePoolAnswers(
            name="pool",
            max_total_memory="1200000M",
            partitions={"p1": {"max-total-memory": zero}},
        )
    )
    assert 'max-total-memory = "0"' in block
    raw = _v2_raw()
    raw["resource_pools"] = tomllib.loads(block)["resource_pools"]
    cfg = parse_config(raw)
    assert cfg.resource_pools["pool"].partitions["p1"].max_total_memory_mib == 0


def test_v2_queue_node_memory_must_be_string():
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["node"] = {
        "cpus": 8,
        "gpus": 1,
        "memory": 64000,
    }
    with pytest.raises(ConfigError, match="non-empty string"):
        parse_config(raw)


def test_v2_manual_sbatch_float_value_rejected_at_load():
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["sbatch"]["constraint"] = 1.5
    with pytest.raises(ConfigError, match="must be a string, an integer or an array"):
        parse_config(raw)


def test_v2_append_client_v1_rejected_and_empty_access_roundtrip(tmp_path: Path):
    # Legacy v1 implementation writes nothing and is rejected.
    v1_path = tmp_path / "v1.toml"
    v1_path.write_text(
        textwrap.dedent(
            """\
            [targets.t]
            transport = "direct"
            user = "agent"
            native_access = true

            [clients.base]
            token = "base"
            targets = ["t"]
            """
        )
    )
    _write_tokens(tmp_path, names=("new",))
    v1_before = v1_path.read_text()
    with pytest.raises(ConfigError, match="config-version = 2"):
        append_client(v1_path, "new", access={"t": {}})
    assert v1_path.read_text() == v1_before
    with pytest.raises(TypeError):
        append_client(v1_path, "new", ("t",), "New")
    assert v1_path.read_text() == v1_before

    # v2 empty access renders an explicit empty access table and round-trips.
    v2_path = _example_copy(tmp_path)
    append_token_hash(tmp_path / "tokens.toml", "empty", "token-empty")
    append_client(v2_path, "empty", label="Empty", access={})
    updated = load_config(v2_path)
    empty = updated.clients["empty"]
    assert empty.targets == ()
    assert empty.allow_all is False
    assert dict(empty.slurm_policy.access) == {}
    before_bad = v2_path.read_text()
    with pytest.raises(TypeError):
        append_client(v2_path, "bad", access={}, config_version=1)
    with pytest.raises(TypeError):
        append_client(v2_path, "bad")
    with pytest.raises(TypeError):
        append_client(v2_path, "bad", access={}, admin=True)
    assert v2_path.read_text() == before_bad

def test_v2_pin_queue_environment_host_key_writeback_and_rejections(tmp_path: Path):
    text = _example_toml()
    text = text.replace('token_file = "/etc/computemcp/tokens.toml"\n', "")
    text = text.replace(
        'host_key_check = "on"', 'host_key_check = "accept-new"'
    )
    text = text.replace(
        'host_key_sha256 = "SHA256:CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCA"\n',
        "",
    )
    path = tmp_path / "gateway.toml"
    path.write_text(text)
    _write_tokens(tmp_path)
    config = load_config(path)
    old_revision = config.policy_snapshot.revision
    before = path.read_text()
    pinned = pin_queue_environment_host_key(
        config, "rosi", "gpu-h100", "development", PIN_C
    )
    assert pinned.config_version == 2
    env = pinned.policy_snapshot.targets["rosi"].queues["gpu-h100"].environments[
        "development"
    ]
    assert env.host_key_sha256 == PIN_C
    assert pinned.policy_snapshot.revision != old_revision
    assert pinned.targets["rosi"].needs_host_key is True
    recipe = pinned.targets["rosi"].environment_recipes["development"]
    assert not hasattr(recipe, "host_key_sha256") or recipe.host_key_sha256 is None
    updated_text = path.read_text()
    assert updated_text.count("host_key_sha256") == before.count("host_key_sha256") + 1
    assert "Reusable recipe, not an independent authorization" in updated_text
    # The file reloads to the same pinned configuration.
    reloaded = load_config(path)
    assert (
        reloaded.policy_snapshot.targets["rosi"]
        .queues["gpu-h100"]
        .environments["development"]
        .host_key_sha256
        == PIN_C
    )
    assert reloaded.policy_snapshot.revision == pinned.policy_snapshot.revision
    # Existing pin, non-local/recipe environment, stub and non-v2 reject.
    with pytest.raises(ConfigError, match="already has a host key pin"):
        pin_queue_environment_host_key(
            pinned, "rosi", "gpu-h100", "development", PIN_A
        )
    with pytest.raises(ConfigError):
        pin_queue_environment_host_key(
            pinned, "rosi", "gpu-h100", "benchmark", PIN_A
        )
    with pytest.raises(ConfigError):
        pin_queue_environment_host_key(pinned, "rosi", "next", "dev", PIN_A)
    with pytest.raises(ConfigError, match="accept-new"):
        pin_queue_environment_host_key(
            _load_example(tmp_path), "rosi", "gpu-v100", "development", PIN_A
        )
    # Split declaration across files cannot safely receive one pin.
    env_block = (
        '[targets.rosi.queues.gpu-h100.environments.development]\n'
        'architecture = "x86_64"\n'
        'build-location = "compute"\n'
        'gpus-per-node = 2\n'
        'walltime = "01:00:00"'
    )
    replacement = (
        '[targets.rosi.queues.gpu-h100.environments.development]\n'
        'architecture = "x86_64"\n'
        'gpus-per-node = 2\n'
        'walltime = "01:00:00"'
    )
    assert env_block in text
    split_dir = tmp_path / "split"
    split_dir.mkdir()
    split_text = text.replace(env_block, replacement).replace(
        "config-version = 2\n",
        'config-version = 2\ninclude = ["extra.toml"]\n',
        1,
    )
    (split_dir / "extra.toml").write_text(
        '[targets.rosi.queues.gpu-h100.environments.development]\n'
        'build-location = "compute"\n'
    )
    split_path = split_dir / "gateway.toml"
    split_path.write_text(split_text)
    _write_tokens(split_dir)
    split_cfg = load_config(split_path)
    with pytest.raises(ConfigError, match="exactly one file"):
        pin_queue_environment_host_key(
            split_cfg, "rosi", "gpu-h100", "development", PIN_C
        )
    # Versionless legacy configurations are rejected by the v2 pin writer.
    legacy_path = tmp_path / "legacy.toml"
    legacy_path.write_text(
        '[targets.t]\ntransport = "direct"\nuser = "agent"\n'
        'native_access = true\n'
        '[clients.c]\ntoken = "c"\ntargets = ["t"]\n'
    )
    with pytest.raises(ConfigError, match="config-version = 2"):
        pin_queue_environment_host_key(
            load_config(legacy_path), "t", "q", "e", PIN_A
        )


def test_container_login_user_environment_precedence_and_validation(monkeypatch):
    from compute_mcp.slurm_policy import resolve_queue_environment

    target = parse_config(_v2_raw()).targets["site"]
    env = resolve_queue_environment(
        "dev",
        container=target.container,
        local={"container_user": "localuser", "gpus-per-node": 1},
    )
    recipe = EnvironmentRecipe(container_user="recipeuser")
    assert container_login_user(target, env) == "localuser"
    assert container_login_user(target, recipe) == "recipeuser"
    assert container_login_user(target, None) == "ubuntu"
    monkeypatch.setenv("COMPUTEMCP_SSH_USER", "siteagent")
    no_user_target = copy.copy(target)
    object.__setattr__(no_user_target, "container_user", None)
    assert container_login_user(no_user_target, None) == "siteagent"
    assert container_login_user(no_user_target, recipe) == "recipeuser"
    monkeypatch.setenv("COMPUTEMCP_SSH_USER", "root")
    with pytest.raises(ConfigError):
        container_login_user(no_user_target, None)
    with pytest.raises(ConfigError):
        EnvironmentRecipe(container_user="root")


def test_parse_config_v2_direct_dispatch_and_absent_version_guard():
    raw = _v2_raw()
    config = parse_config_v2(raw)
    assert config.config_version == CONFIG_VERSION_V2 == 2
    assert config.policy_snapshot.config_version == 2
    raw_without_version = _v2_raw()
    raw_without_version.pop(CONFIG_VERSION_KEY)
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config_v2(raw_without_version)
    with pytest.raises(ConfigError, match="config-version"):
        parse_config(raw_without_version)


def test_v2_target_clean_policy_not_relaxed_by_local_or_recipe_fakeroot():
    raw = _v2_raw()
    raw["targets"]["site"]["root_mode"] = "clean"
    with pytest.raises(ConfigError, match="relax"):
        parse_config(raw)
    # Remove the second environment so each environment can be clean-valid.
    raw = _v2_raw()
    site = raw["targets"]["site"]
    site["root_mode"] = "clean"
    site["queues"]["q1"]["environments"] = {
        "dev": {
            "architecture": "x86_64",
            "clean-image": CLEAN_IMAGE,
            "image-digest": IMAGE_DIGEST,
            "host_key_sha256": PIN_A,
            "gpus-per-node": 1,
            "walltime": "02:00:00",
        }
    }
    site["queues"]["q1"]["default-environment"] = "dev"
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["environments"] = ["dev"]
    config = parse_config(raw)
    env = config.policy_snapshot.targets["site"].queues["q1"].environments["dev"]
    assert env.root_mode is None
    plan = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(principal="ci", target="site", queue="q1", environment="dev"),
        mode="preview",
    )
    assert plan.root_mode == "clean"
    # A recipe cannot relax a clean target either.
    raw["targets"]["site"]["environments"] = {"dev": {"root_mode": "fakeroot"}}
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"].pop(
        "clean-image"
    )
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"].pop(
        "image-digest"
    )
    with pytest.raises(ConfigError, match="relax"):
        parse_config(raw)


def test_v2_stub_only_default_queue_rules_and_promotion_no_submission_grant():
    raw = _v2_raw()
    site = raw["targets"]["site"]
    site["queues"] = {"q-stub": {}}
    site["slurm"].pop("default-queue")
    raw["clients"]["ci"]["access"]["site"] = {
        "max-jobs": 2,
        "queues": {"q-stub": {}},
    }
    config = parse_config(raw)
    policy = config.policy_snapshot.targets["site"]
    assert policy.default_queue is None
    assert isinstance(policy.queues["q-stub"], StubQueue)
    with pytest.raises(PolicyDenied):
        resolve_effective_plan(
            config.policy_snapshot,
            PlanInput(principal="ci", target="site"),
            mode="preview",
        )
    with pytest.raises(PolicyDenied):
        resolve_effective_plan(
            config.policy_snapshot,
            PlanInput(principal="ci", target="site", queue="q-stub"),
            mode="preview",
        )
    # A stub can never be the default-queue or shared-queue.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"] = {"q-stub": {}}
    raw["clients"]["ci"]["access"]["site"] = {
        "queues": {"q-stub": {}},
    }
    with pytest.raises(ConfigError, match="default-queue"):
        parse_config(raw)
    raw = _v2_raw()
    raw["targets"]["site"]["queues"] = {"q-stub": {}}
    raw["targets"]["site"]["slurm"].pop("default-queue")
    raw["targets"]["site"]["slurm"]["shared-queue"] = "q-stub"
    raw["clients"]["ci"]["access"]["site"] = {"queues": {"q-stub": {}}}
    with pytest.raises(ConfigError, match="shared-queue"):
        parse_config(raw)

    # Promoting a stub to a full queue grants the existing test/association
    # client no environments or submission rights.
    raw = _v2_raw()
    q_next = raw["targets"]["site"]["queues"]["q-next"]
    q_next.update(
        {
            "account": "acct",
            "qos": "normal",
            "default-environment": "dev",
            "default-time": "00:10:00",
            "limits": {
                "time": "00:10:00",
                "nodes": 1,
                "gpus-per-node": 1,
                "cpus-per-node": 16,
                "mem-per-node": "64000M",
            },
            "node": {"cpus": 16, "gpus": 1, "memory": "64000M"},
            "environments": {
                "dev": {
                    "architecture": "x86_64",
                    "host_key_sha256": PIN_A,
                    "gpus-per-node": 1,
                    "walltime": "00:10:00",
                }
            },
        }
    )
    raw["clients"]["ci"]["access"]["site"]["queues"]["q-next"] = {
        "test": True,
        "associations": True,
    }
    config = parse_config(raw)
    client_policy = config.policy_snapshot.clients["ci"]
    entry = queue_access(client_policy, "site", "q-next")
    assert entry is not None
    assert entry.environments == frozenset()
    assert entry.max_jobs is None
    reasons = queue_runnable_reasons(
        config.policy_snapshot.targets["site"],
        client_policy,
        "site",
        "q-next",
        config.clients["ci"],
    )
    assert "no_environments_granted" in reasons
    with pytest.raises(PolicyDenied):
        resolve_effective_plan(
            config.policy_snapshot,
            PlanInput(principal="ci", target="site", queue="q-next"),
            mode="preview",
        )
    with pytest.raises(PolicyDenied):
        resolve_effective_plan(
            config.policy_snapshot,
            PlanInput(principal="ci", target="site", queue="q-next"),
            mode="test",
        )


def test_v2_reserved_operator_client_requires_explicit_admin():
    for admin in (None, False):
        raw = _v2_raw()
        entry = {"token": "operator-token", "access": {}}
        if admin is not None:
            entry["admin"] = admin
        raw["clients"]["operator"] = entry
        with pytest.raises(ConfigError, match="reserved operator client id"):
            parse_config(raw)

    raw = _v2_raw()
    raw["clients"]["operator"] = {
        "token": "operator-token",
        "admin": True,
        "access": {},
    }
    raw["clients"]["operator-lookalike"] = {
        "token": "lookalike-token",
        "access": {},
    }
    cfg = parse_config(raw)
    assert cfg.clients["operator"].admin is True
    assert cfg.clients["operator-lookalike"].admin is False


def test_v2_explicit_admin_client_identity_full_access_policy():
    raw = _v2_raw()
    raw["clients"]["operator"] = {
        "token": "operator-token",
        "label": "Operator",
        "admin": True,
        "access": {},
        "resource_limits": {"pool": {"max-active-jobs": 1}},
    }
    raw["clients"]["ci"]["admin"] = False
    cfg = parse_config(raw)
    operator = cfg.clients["operator"]
    assert operator.admin is True
    assert operator.allow_all is False
    assert operator.targets == ()
    # Admin grants target-level access and a synthesized full access tree.
    assert operator.may_access("site") is True
    assert operator.may_access("other") is True
    assert operator.job_limit("site") == MAX_POLICY_COUNT
    assert set(operator.slurm_policy.access) == {"site"}
    assert operator.slurm_policy.access["site"].max_jobs == MAX_POLICY_COUNT
    # Client resource ceilings are cleared, not widened past pool caps.
    assert dict(operator.slurm_policy.resource_limits) == {}
    snapshot = cfg.policy_snapshot
    pool_limits = effective_pool_limits(
        snapshot.pools["pool"], snapshot.clients["operator"]
    )
    assert pool_limits.max_active_jobs == 4
    assert cfg.clients["ci"].admin is False
    # Explicit admin access entries never restrict or narrow the full tree.
    raw_restricted = copy.deepcopy(raw)
    raw_restricted["clients"]["operator"]["access"] = {
        "site": {
            "max-jobs": 1,
            "environment-limits": {"dev": 1},
            "queues": {"q1": {"environments": ["dev"]}},
        }
    }
    restricted = parse_config(raw_restricted).clients["operator"]
    access = restricted.slurm_policy.access["site"]
    assert access.max_jobs == MAX_POLICY_COUNT
    assert access.environment_limits == {}
    queue = access.queues["q1"]
    assert queue.max_jobs == MAX_POLICY_COUNT
    assert set(queue.environments) == {"dev", "bench"}
    assert queue.test is False
    assert queue.associations is True
    assert queue.shared_use is True
    stub = access.queues["q-stub"]
    assert stub.environments == frozenset()
    assert stub.max_jobs is None
    assert stub.associations is True
    assert stub.shared_use is False
    assert access.shared_create is False
    # shared-create is synthesized only where the target's shared queue and
    # default environment make it valid.
    raw_shared = copy.deepcopy(raw)
    raw_shared["targets"]["site"]["slurm"]["shared-queue"] = "q1"
    shared_admin = parse_config(raw_shared).clients["operator"]
    assert shared_admin.slurm_policy.access["site"].shared_create is True
    # Absent admin defaults false; non-bool values are rejected without widening.
    assert parse_config(_v2_raw()).clients["ci"].admin is False
    for bad in ("true", 1, 0, "operator", [], None):
        broken = copy.deepcopy(raw)
        broken["clients"]["operator"]["admin"] = bad
        with pytest.raises(ConfigError, match="admin"):
            parse_config(broken)
    # Versionless v1 config with admin/targets is rejected outright.
    legacy = {
        "targets": {
            "t": {
                "transport": "direct",
                "user": "agent",
                "native_access": True,
            }
        },
        "clients": {
            "c": {"token": "c-token", "targets": ["t"], "admin": True}
        },
    }
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(legacy)
    v2_bad_admin = {
        "config-version": 2,
        "targets": {
            "t": {
                "transport": "direct",
                "user": "agent",
                "native_access": True,
            }
        },
        "clients": {
            "c": {"token": "c-token", "access": {"t": {}}, "admin": True}
        },
    }
    parsed = parse_config(v2_bad_admin)
    assert parsed.clients["c"].admin is True
    for bad in ("true", 1, 0, [], None):
        broken_v2 = copy.deepcopy(v2_bad_admin)
        broken_v2["clients"]["c"]["admin"] = bad
        with pytest.raises(ConfigError, match="admin must be true or false"):
            parse_config(broken_v2)

def test_v2_build_revision_recipe_local_precedence_and_manifest_identity():
    from compute_mcp.slurm_policy import (
        build_manifest_inputs_for,
        load_policy_snapshot,
        recipe_build_revision_for,
    )

    # Absent build-revision keeps the historical default and identity.
    config0 = parse_config(_v2_raw())
    snapshot0 = load_policy_snapshot(config0)
    profile0 = snapshot0.targets["site"].queues["q1"]
    baseline_env = profile0.environments["dev"]
    assert baseline_env.build_revision == "0"
    assert "build_revision" not in baseline_env.defaults_origin
    baseline_manifest = build_manifest_inputs_for(
        config0.targets["site"], profile0, "dev"
    )
    assert baseline_manifest["build_revision"] == "0"
    baseline_revision = recipe_build_revision_for(
        config0.targets["site"], profile0, "dev"
    )

    # Target recipe build-revision parses and flows through the policy snapshot
    # into the resolved environment and build manifest inputs.
    raw = _v2_raw()
    raw["targets"]["site"]["environments"] = {
        "dev": {
            "image": "docker://example.invalid/recipe:1",
            "build-revision": "recipe-rev.1:tag",
        }
    }
    config = parse_config(raw)
    recipe = config.targets["site"].environment_recipes["dev"]
    assert recipe == EnvironmentRecipe(
        image="docker://example.invalid/recipe:1",
        build_revision="recipe-rev.1:tag",
    )
    snapshot = load_policy_snapshot(config)
    profile = snapshot.targets["site"].queues["q1"]
    env = profile.environments["dev"]
    assert env.build_revision == "recipe-rev.1:tag"
    assert env.defaults_origin["build_revision"] == "recipe"
    recipe_manifest = build_manifest_inputs_for(
        config.targets["site"], profile, "dev"
    )
    assert recipe_manifest["build_revision"] == "recipe-rev.1:tag"
    recipe_revision = recipe_build_revision_for(
        config.targets["site"], profile, "dev"
    )
    assert recipe_revision != baseline_revision

    # Local queue entry overrides the same-named recipe and reaches the build
    # manifest identity.
    raw_local = copy.deepcopy(raw)
    raw_local["targets"]["site"]["queues"]["q1"]["environments"]["dev"][
        "build-revision"
    ] = "local-rebuild:2026"
    config_local = parse_config(raw_local)
    snapshot_local = load_policy_snapshot(config_local)
    profile_local = snapshot_local.targets["site"].queues["q1"]
    env_local = profile_local.environments["dev"]
    assert env_local.build_revision == "local-rebuild:2026"
    assert env_local.defaults_origin["build_revision"] == "local"
    local_manifest = build_manifest_inputs_for(
        config_local.targets["site"], profile_local, "dev"
    )
    assert local_manifest["build_revision"] == "local-rebuild:2026"
    local_revision = recipe_build_revision_for(
        config_local.targets["site"], profile_local, "dev"
    )
    assert local_revision not in (baseline_revision, recipe_revision)

    # A local build-revision alone also overrides the default "0".
    raw_local_only = _v2_raw()
    raw_local_only["targets"]["site"]["queues"]["q1"]["environments"]["dev"][
        "build-revision"
    ] = "local-only"
    config_local_only = parse_config(raw_local_only)
    env_local_only = (
        load_policy_snapshot(config_local_only)
        .targets["site"]
        .queues["q1"]
        .environments["dev"]
    )
    assert env_local_only.build_revision == "local-only"
    assert env_local_only.defaults_origin["build_revision"] == "local"


def test_v2_build_revision_validation_fail_closed_and_absent_default():
    from compute_mcp.slurm_policy import load_policy_snapshot

    assert EnvironmentRecipe().build_revision is None
    for token in ("0", "rebuild-2026-12", "a.b_c:d-1", "A" * 128):
        assert EnvironmentRecipe(build_revision=token).build_revision == token
    for bad in (
        "",
        "-leading",
        " leading",
        "trailing ",
        "bad/token",
        "bad;token",
        "bad\ttoken",
        "bad\ntoken",
        "x" * 129,
        "tök",
        7,
        True,
        ["rev"],
    ):
        with pytest.raises(ConfigError, match="build-revision"):
            EnvironmentRecipe(build_revision=bad)

    for bad in (
        "",
        "bad token",
        "bad/slash",
        "bad\n",
        "x" * 129,
        7,
        True,
        ["rev"],
    ):
        raw = _v2_raw()
        raw["targets"]["site"]["environments"] = {
            "dev": {"build-revision": bad}
        }
        with pytest.raises(ConfigError, match="build-revision"):
            parse_config(raw)
        raw = _v2_raw()
        raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"][
            "build-revision"
        ] = bad
        with pytest.raises(ConfigError, match="build-revision"):
            parse_config(raw)

    # Local explicit null is rejected; a None recipe value stays unset.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"][
        "build-revision"
    ] = None
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _v2_raw()
    raw["targets"]["site"]["environments"] = {"dev": {"build-revision": None}}
    config = parse_config(raw)
    assert config.targets["site"].environment_recipes["dev"].build_revision is None
    assert (
        load_policy_snapshot(config)
        .targets["site"].queues["q1"].environments["dev"]
        .build_revision
        == "0"
    )

    # The underscore spelling is rejected with the canonical key hint.
    raw = _v2_raw()
    raw["targets"]["site"]["environments"] = {"dev": {"build_revision": "r1"}}
    with pytest.raises(ConfigError, match="use 'build-revision'"):
        parse_config(raw)
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"][
        "build_revision"
    ] = "r1"
    with pytest.raises(ConfigError, match="use 'build-revision'"):
        parse_config(raw)


def test_v2_inspect_accounting_lookback_default_validated_and_bounded():
    raw = _v2_raw()
    snapshot = parse_config(raw).policy_snapshot
    assert (
        snapshot.targets["site"].inspect.accounting_lookback_seconds == 86400
    )
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["inspect"][
        "accounting-lookback-seconds"
    ] = 7200
    snapshot = parse_config(raw).policy_snapshot
    assert (
        snapshot.targets["site"].inspect.accounting_lookback_seconds == 7200
    )
    for bad in (0, -1, True, "7200", 30 * 24 * 60 * 60 + 1):
        raw = _v2_raw()
        raw["targets"]["site"]["slurm"]["inspect"][
            "accounting-lookback-seconds"
        ] = bad
        with pytest.raises(ConfigError):
            parse_config(raw)


def test_proxy_jump_allowed_in_v2_canonical_and_direct_rejected():
    raw = _v2_raw()
    raw["targets"]["site"]["proxy_jump"] = "rosi5"
    config = parse_config(raw)
    transport = config.targets["site"].transport
    assert transport.kind == "tunnel"
    assert transport.proxy_jump == "rosi5"

    # A genuinely unknown target key stays closed-schema in v2.
    raw = _v2_raw()
    raw["targets"]["site"]["proxy_jump"] = "rosi5"
    raw["targets"]["site"]["unknown_target_key"] = 1
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)

    # Direct transport still rejects a proxy jump in v2.
    raw = _v2_raw()
    raw["targets"]["site"]["proxy_jump"] = "rosi5"
    raw["targets"]["site"]["transport"] = "direct"
    raw["targets"]["site"]["ssh_targets"] = []
    with pytest.raises(ConfigError, match="proxy_jump"):
        parse_config(raw)


def test_v2_native_access_opt_in_rejects_bare_and_preserves_exact_access():
    raw = {
        CONFIG_VERSION_KEY: CONFIG_VERSION_V2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "user": "agent",
                "host_key_sha256": PIN_A,
            }
        },
        "clients": {
            "allowed": {
                "token": "allowed-token",
                "access": {"host": {"max-jobs": 1}},
            },
            "empty": {"token": "empty-token", "access": {}},
        },
    }
    with pytest.raises(ConfigError, match="native_access = true"):
        parse_config(copy.deepcopy(raw))
    native = copy.deepcopy(raw)
    native["targets"]["host"]["native_access"] = True
    cfg = parse_config(native)
    assert cfg.targets["host"].native_access is True
    assert cfg.clients["allowed"].may_access("host")
    assert not cfg.clients["empty"].may_access("host")
    assert cfg.clients["allowed"].admin is False
    bad = copy.deepcopy(native)
    bad["targets"]["host"]["native_access"] = "true"
    with pytest.raises(ConfigError, match="native_access must be true or false"):
        parse_config(bad)


def test_v2_canonical_managed_slurm_target_rejects_native_access():
    raw = _v2_raw()
    raw["targets"]["site"]["native_access"] = True
    with pytest.raises(ConfigError, match="native_access"):
        parse_config(raw)
    # Without any container/bundle/provision block the managed Slurm target
    # is still rejected for native access rather than treated as bare native.
    raw = _v2_raw()
    target = raw["targets"]["site"]
    target["native_access"] = True
    target.pop("container", None)
    target.pop("bundle", None)
    with pytest.raises(ConfigError, match="native_access|Slurm"):
        parse_config(raw)


def test_v2_canonical_slurm_target_requires_container_and_storage_root():
    # Missing container block is rejected at load even with home_base set.
    raw = _v2_raw()
    target = raw["targets"]["site"]
    assert target["home_base"]
    target.pop("container")
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw)
    text = str(excinfo.value)
    assert "[targets.site]" in text
    assert "[targets.site.container]" in text
    assert "runtime" in text and "storage-root" in text
    assert "Slurm" in text

    # Missing storage-root is rejected separately even with home_base set.
    raw = _v2_raw()
    raw["targets"]["site"]["container"].pop("storage-root")
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw)
    text = str(excinfo.value)
    assert "[targets.site.container]" in text
    assert "storage-root" in text
    assert "Slurm" in text

    # Missing runtime is rejected with the container field path.
    raw = _v2_raw()
    raw["targets"]["site"]["container"].pop("runtime")
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw)
    text = str(excinfo.value)
    assert "[targets.site.container]" in text
    assert "runtime" in text

    # A stub-only canonical target without a container still fails closed
    # unless [bundle] has an explicit deploy-dir for helper deployment.
    raw = _v2_raw()
    target = raw["targets"]["site"]
    target.pop("container")
    target.pop("environments", None)
    target["bundle"] = {"source": "computemcp-container"}
    target["slurm"].pop("default-queue", None)
    target["queues"] = {"q-stub": {}}
    with pytest.raises(ConfigError, match="container"):
        parse_config(raw)

    # Without any bundle the stub-only target also stays rejected.
    raw = _v2_raw()
    target = raw["targets"]["site"]
    target.pop("container")
    target.pop("environments", None)
    target.pop("bundle", None)
    target["slurm"].pop("default-queue", None)
    target["queues"] = {"q-stub": {}}
    with pytest.raises(ConfigError, match="container|bundle"):
        parse_config(raw)

    # All-stub canonical target with an explicit bundle deploy-dir loads
    # without any container/image; the queue stays discovery-only.
    raw = _v2_raw()
    target = raw["targets"]["site"]
    target.pop("container")
    target.pop("environments", None)
    target["bundle"] = {
        "source": "computemcp-container",
        "deploy-dir": "$HOME/computemcp/bundle",
    }
    target["slurm"].pop("default-queue", None)
    target["queues"] = {
        "q-stub": {"partition": "p1"},
        "q-empty": {},
    }
    raw["clients"]["ci"]["access"]["site"]["queues"] = {
        "q-stub": {},
        "q-empty": {},
    }
    raw["clients"]["ci"]["access"]["site"]["max-jobs"] = 0
    config = parse_config(raw)
    loaded = config.targets["site"]
    assert loaded.container is None
    assert loaded.bundle is not None
    assert loaded.bundle.deploy_dir == "$HOME/computemcp/bundle"
    policy_queues = config.policy_snapshot.targets["site"].queues
    assert set(policy_queues) == {"q-stub", "q-empty"}
    assert all(isinstance(q, StubQueue) for q in policy_queues.values())

    # Adding any runnable queue restores the container runtime requirement
    # even when the bundle has an explicit deploy-dir.
    raw = _v2_raw()
    target = raw["targets"]["site"]
    target.pop("container")
    target["bundle"] = {
        "source": "computemcp-container",
        "deploy-dir": "$HOME/computemcp/bundle",
    }
    target["queues"]["q-new-stub"] = {}
    with pytest.raises(ConfigError, match="container"):
        parse_config(raw)


def test_target_config_cluster_id_property_reads_policy_only():
    from dataclasses import replace

    raw = _v2_raw()
    raw["targets"]["site"]["cluster_id"] = "site-cluster"
    target = parse_config(raw).targets["site"]
    assert target.cluster_id == "site-cluster"
    assert target.slurm.cluster_id == "site-cluster"
    assert target.slurm_policy.cluster_id == "site-cluster"
    # The policy value wins over a differing slurm-table fallback.
    policy_wins = replace(
        target,
        slurm_policy=replace(
            target.slurm_policy, cluster_id="policy-cluster"
        ),
    )
    assert policy_wins.cluster_id == "policy-cluster"
    # Without a policy record the target carries no cluster id fallback.
    slurm_only = replace(
        target,
        slurm_policy=None,
        slurm=replace(target.slurm, cluster_id="legacy-cluster"),
    )
    assert slurm_only.cluster_id is None
    # Unset cluster id resolves to None rather than raising.
    raw_unset = _v2_raw()
    assert parse_config(raw_unset).targets["site"].cluster_id is None
    # Slurm-table cluster id spelling is accepted and exposed identically.
    raw_slurm = _v2_raw()
    raw_slurm["targets"]["site"]["slurm"]["cluster_id"] = "slurm-cluster"
    assert (
        parse_config(raw_slurm).targets["site"].cluster_id == "slurm-cluster"
    )
    # Read-only property.
    with pytest.raises(AttributeError):
        target.cluster_id = "other"


def test_v2_target_idle_stop_is_inherited_only_by_environments():
    raw = {
        "config-version": 2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "client_key": "key",
                "idle_stop": 45,
                "container": {"runtime": "docker", "storage-root": "/srv"},
                "bundle": {"source": "computemcp-container"},
                "environments": {"a": {}, "b": {"idle_stop": 60}},
            }
        },
        "clients": {
            "one": {
                "token": "one",
                "access": {
                    "host.a": {"max-jobs": 1},
                    "host.b": {"max-jobs": 1},
                },
            }
        },
    }
    cfg = parse_config(raw)
    assert cfg.targets["host"].idle_stop == 0
    assert cfg.targets["host.a"].idle_stop == 45
    assert cfg.targets["host.b"].idle_stop == 60


def test_presets_v2_empty_outer_tables_noop_and_v1_rejects_new_tables():
    absent = parse_config(_v2_raw())
    assert dict(absent.preset_definitions) == {}
    assert all(not client.preset_grants for client in absent.clients.values())
    raw = _v2_raw()
    raw["presets"] = {}
    raw["clients"]["ci"]["presets"] = {}
    empty = parse_config(raw)
    assert dict(empty.preset_definitions) == {}
    assert all(not client.preset_grants for client in empty.clients.values())
    assert empty.policy_snapshot.revision == absent.policy_snapshot.revision

    v1 = {
        "server": {"listen": "127.0.0.1", "port": 2222},
        "auth": {},
        "targets": {
            "hal": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 2222,
                "user": "agent",
                "host_key_sha256": "SHA256:" + "A" * 43,
            }
        },
        "clients": {"alpaka": {"token": "secret", "targets": ["hal"]}},
    }
    raw_v1 = copy.deepcopy(v1)
    raw_v1["presets"] = {"short": {"target": "hal"}}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw_v1)
    raw_v1 = copy.deepcopy(v1)
    raw_v1["clients"]["alpaka"]["presets"] = {"short": {"max-jobs": 1}}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw_v1)


def _load_shipped_sbatch_helper():
    import importlib.util

    helper_path = (
        Path(__file__).resolve().parent.parent
        / "src"
        / "compute_mcp"
        / "bundles"
        / "computemcp-slurm"
        / "computemcp-slurm-ops.py"
    )
    spec = importlib.util.spec_from_file_location(
        "computemcp_slurm_ops_sbatch_allowlist", str(helper_path)
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_v2_sbatch_allowlist_matches_helper_and_rejects_unsupported_options():
    import compute_mcp.config as config_module

    helper = _load_shipped_sbatch_helper()
    assert (
        config_module.ALLOCATION_SBATCH_OPTIONS
        == helper.ALLOCATION_SBATCH_OPTIONS
    )
    assert config_module.SUPPORTED_SBATCH_OPTIONS == (
        helper.SUBMIT_SBATCH_OPTIONS - frozenset({"parsable"})
    )
    assert (
        config_module.MANAGED_SBATCH_OPTIONS
        == helper.SBATCH_ALLOCATION_OPTIONS
    )
    assert "exclude" not in config_module.ALLOCATION_SBATCH_OPTIONS
    assert "nodelist" not in config_module.ALLOCATION_SBATCH_OPTIONS
    assert "exclude" not in helper.ALLOCATION_SBATCH_OPTIONS
    assert "nodelist" not in helper.ALLOCATION_SBATCH_OPTIONS
    assert not (
        config_module.SUPPORTED_SBATCH_OPTIONS
        & helper.FORBIDDEN_SBATCH_OPTIONS
    )

    # Supported allocation options load through config v2.
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["sbatch"] = {
        "ntasks-per-node": 1,
        "constraint": "gpu",
        "threads-per-core": 1,
    }
    cfg = parse_config(raw)
    assert cfg.targets["site"].slurm.sbatch.options["constraint"] == "gpu"

    # Submission-only options are owned by the managed renderer and rejected
    # at load for base stages and queue-local complete replacement stages.
    # The removed comment binding option is rejected as a generic unsupported
    # sbatch option with no managed-mode alternative.
    for option in ("job-name", "output", "error"):
        raw = _v2_raw()
        raw["targets"]["site"]["slurm"]["sbatch"] = {
            "ntasks-per-node": 1,
            option: "fixed",
        }
        with pytest.raises(ConfigError) as excinfo:
            parse_config(raw)
        message = str(excinfo.value)
        assert "targets.site.slurm.sbatch" in message
        assert option in message
        assert "managed renderer" in message

        raw = _v2_raw()
        raw["targets"]["site"]["queues"]["q1"]["stages"] = {
            "sbatch": {"ntasks-per-node": 1, option: "fixed"},
            "srun": {"ntasks-per-node": 1},
        }
        with pytest.raises(ConfigError) as excinfo:
            parse_config(raw)
        message = str(excinfo.value)
        assert "targets.site.queues.q1.stages.sbatch" in message
        assert option in message
        assert "managed renderer" in message

    for option in ("comment",):
        raw = _v2_raw()
        raw["targets"]["site"]["slurm"]["sbatch"] = {
            "ntasks-per-node": 1,
            option: "fixed",
        }
        with pytest.raises(ConfigError) as excinfo:
            parse_config(raw)
        message = str(excinfo.value)
        assert "targets.site.slurm.sbatch" in message
        assert option in message
        assert "not permitted" in message

        raw = _v2_raw()
        raw["targets"]["site"]["queues"]["q1"]["stages"] = {
            "sbatch": {"ntasks-per-node": 1, option: "fixed"},
            "srun": {"ntasks-per-node": 1},
        }
        with pytest.raises(ConfigError) as excinfo:
            parse_config(raw)
        message = str(excinfo.value)
        assert "targets.site.queues.q1.stages.sbatch" in message
        assert option in message
        assert "not permitted" in message

    # Valid Slurm options outside the helper allowlist fail at config load.
    for name, value in (
        ("requeue", True),
        ("mail-type", "END"),
        ("chdir", "/tmp"),
    ):
        raw = _v2_raw()
        raw["targets"]["site"]["slurm"]["sbatch"] = {
            "ntasks-per-node": 1,
            name: value,
        }
        with pytest.raises(ConfigError, match="not permitted|unsupported"):
            parse_config(raw)

    # The same unsupported argv fails in the real helper, while supported
    # options survive its SUBMIT/TEST_ONLY parsers.
    for bad in ("--requeue", "--mail-type=END", "--chdir=/tmp"):
        with pytest.raises(helper.RequestRejected) as excinfo:
            helper.parse_sbatch_options(
                ["--ntasks-per-node=1", "--parsable", bad],
                helper.SUBMIT_SBATCH_OPTIONS,
                mode="submit",
            )
        assert excinfo.value.code == "forbidden_option"
    parsed = helper.parse_sbatch_options(
        ["--ntasks-per-node=1", "--constraint=gpu", "--parsable"],
        helper.SUBMIT_SBATCH_OPTIONS,
        mode="submit",
    )
    assert parsed["constraint"] == "gpu"
    parsed_test = helper.parse_sbatch_options(
        ["--ntasks-per-node=1", "--constraint=gpu", "--test-only"],
        helper.TEST_ONLY_SBATCH_OPTIONS,
        mode="test_only",
    )
    assert parsed_test["constraint"] == "gpu"


# -- Strict TOML schema hardening regressions --------------------------------


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: r.setdefault("server", {}).__setitem__(
            "allow_enrollment", "false"
        ),
        lambda r: r.setdefault("server", {}).__setitem__("port", True),
        lambda r: r.setdefault("server", {}).__setitem__("port", 0),
        lambda r: r.setdefault("server", {}).__setitem__("port", 65536),
        lambda r: r.setdefault("sessions", {}).__setitem__(
            "max_per_client", True
        ),
        lambda r: r.setdefault("ssh", {}).__setitem__(
            "internal_port_min", "31000"
        ),
        lambda r: r.setdefault("auth", {}).__setitem__("token_file", 123),
        lambda r: r["clients"]["ci"].__setitem__("label", 3),
        lambda r: r["targets"]["site"].__setitem__("interactive_auth", "false"),
        lambda r: r["targets"]["site"].__setitem__("auto_connect", "false"),
        lambda r: r["targets"]["site"].__setitem__("auto_connect", 0),
        lambda r: r["targets"]["site"].__setitem__("route_control", 1),
        lambda r: r["targets"]["site"].__setitem__("route_control", "admin"),
        lambda r: r["targets"]["site"].__setitem__("ssh_targets", "site"),
        lambda r: r["targets"]["site"].__setitem__(
            "provision_command", "/bin/prov"
        ),
        lambda r: r["targets"]["site"].__setitem__("close_command", "scancel"),
        lambda r: r["targets"]["site"].__setitem__(
            "connect_command", "/bin/up"
        ),
        lambda r: r["targets"]["site"].__setitem__(
            "host_key_algorithms", "ssh-ed25519"
        ),
        lambda r: r["targets"]["site"].__setitem__("remote_port", True),
        lambda r: r["targets"]["site"]["container"].__setitem__(
            "sandbox", "false"
        ),
        lambda r: r["targets"]["site"]["container"].__setitem__(
            "gpus", "nvidia"
        ),
        lambda r: r["targets"]["site"]["container"].__setitem__(
            "cpus", True
        ),
        lambda r: r["targets"]["site"]["bundle"].__setitem__(
            "auto-deploy", "false"
        ),
        lambda r: r["targets"]["site"]["bundle"].__setitem__(
            "provision-env", "module load apptainer"
        ),
    ],
)
def test_v2_strict_toml_types_reject_coercion_and_wrong_ranges(mutate):
    raw = _v2_raw()
    mutate(raw)
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_v2_canonical_runnable_target_requires_bundle_and_stub_only_does_not():
    raw = _v2_raw()
    raw["targets"]["site"].pop("bundle")
    with pytest.raises(ConfigError, match=r"bundle"):
        parse_config(raw)

    # Discovery-only stub queues are not runnable; they do not require a
    # bundle and must not advertise submit/preview capabilities.
    raw = _v2_raw()
    target = raw["targets"]["site"]
    target.pop("bundle")
    target["queues"] = {"q-stub": {}}
    target["slurm"].pop("default-queue")
    raw["clients"]["ci"]["access"]["site"] = {
        "queues": {"q-stub": {}},
    }
    config = parse_config(raw)
    caps = config.policy_snapshot.capabilities("ci", "site")
    assert "submit" not in caps.operations
    assert "preview" not in caps.operations


def test_v2_pool_partition_cap_must_name_a_queue_or_stub_partition():
    # A stub partition is a legitimate target for a pool partition cap.
    raw = _v2_raw()
    raw["resource_pools"]["pool"]["partitions"] = {
        "gpu-next": {"max-active-jobs": 1}
    }
    assert parse_config(raw).resource_pools["pool"].partitions["gpu-next"]

    # A typo fails at config load instead of silently leaving the root cap.
    raw = _v2_raw()
    raw["resource_pools"]["pool"]["partitions"] = {
        "p1-typo": {"max-active-jobs": 1}
    }
    with pytest.raises(ConfigError, match=r"p1-typo"):
        parse_config(raw)

    # A pool that no target references may keep arbitrary partition caps.
    raw = _v2_raw()
    raw["resource_pools"]["unused"] = {
        "max-active-jobs": 2,
        "max-total-nodes": 2,
        "max-total-gpus": 4,
        "max-total-cpus": 16,
        "max-total-memory": "128000M",
        "max-submissions-per-minute": 5,
        "max-inspections-per-minute": 10,
        "max-tests-per-minute": 2,
        "partitions": {"never-referenced": {"max-active-jobs": 1}},
    }
    config = parse_config(raw)
    assert config.resource_pools["unused"].partitions[
        "never-referenced"
    ].max_active_jobs == 1


def test_v2_inspect_negative_timeout_rejected():
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["inspect"]["timeout-seconds"] = -1
    with pytest.raises(ConfigError, match="timeout-seconds"):
        parse_config(raw)


@pytest.mark.parametrize(
    "field,value",
    [
        ("storage-root", "/scratch/../x"),
        ("storage-root", "scratch/x"),
        ("storage-root", "/scratch//x"),
        ("storage-root", "/scratch/./x"),
        ("storage-root", "/scratch/$HOME/x"),
    ],
)
def test_v2_canonical_storage_root_validated_at_config_load(field, value):
    raw = _v2_raw()
    raw["targets"]["site"]["container"][field] = value
    with pytest.raises(ConfigError, match="storage-root"):
        parse_config(raw)


@pytest.mark.parametrize(
    "value",
    ["homes", "/scratch/../homes", "/scratch//homes", "/scratch/./homes"],
)
def test_v2_canonical_home_base_validated_at_config_load(value):
    raw = _v2_raw()
    raw["targets"]["site"]["home_base"] = value
    with pytest.raises(ConfigError, match="home_base"):
        parse_config(raw)


def test_v2_canonical_deployment_paths_normalize_trailing_slash():
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = (
        "/scratch/operator/computemcp/"
    )
    raw["targets"]["site"]["home_base"] = "/scratch/operator/homes/"
    target = parse_config(raw).targets["site"]
    assert target.container.storage_root == "/scratch/operator/computemcp"
    assert target.home_base == "/scratch/operator/homes"


def _canonical_identity(config):
    target = config.targets["site"]
    profile = config.policy_snapshot.targets["site"].queues["q1"]
    return (
        config.policy_snapshot.revision,
        deployment_identity_for(target, profile, "dev"),
        deployment_digest_for(target, profile, "dev"),
    )


@pytest.mark.parametrize(
    "spelling",
    [
        "work/clean",
        "/work/clean",
        "work/./clean",
        "//work/./clean/",
        " /work/clean ",
    ],
)
def test_v2_canonical_clean_home_normalized_into_revision_and_digest(spelling):
    baseline = _v2_raw()
    baseline["targets"]["site"]["clean_home"] = "work/clean"
    base_config = parse_config(baseline)
    assert base_config.targets["site"].clean_home == "work/clean"
    base_revision, base_identity, base_digest = _canonical_identity(base_config)
    assert base_identity["clean_home"] == "work/clean"

    raw = _v2_raw()
    raw["targets"]["site"]["clean_home"] = spelling
    config = parse_config(raw)
    assert config.targets["site"].clean_home == "work/clean"
    revision, identity, digest = _canonical_identity(config)
    assert revision == base_revision
    assert identity["clean_home"] == "work/clean"
    assert digest == base_digest


@pytest.mark.parametrize(
    "spelling",
    ["../escape", "work/../escape", "a/./../b", ".."],
)
def test_v2_canonical_clean_home_rejects_traversal(spelling):
    raw = _v2_raw()
    raw["targets"]["site"]["clean_home"] = spelling
    with pytest.raises(ConfigError, match="clean_home"):
        parse_config(raw)


@pytest.mark.parametrize("spelling", ["/", ".", "/./", "  "])
def test_v2_canonical_clean_home_rejects_empty_target(spelling):
    raw = _v2_raw()
    raw["targets"]["site"]["clean_home"] = spelling
    with pytest.raises(ConfigError, match="clean_home"):
        parse_config(raw)


@pytest.mark.parametrize("spelling", ["/srv/home", "/srv/home/"])
def test_v2_canonical_host_home_normalized_into_revision_and_digest(spelling):
    baseline = _v2_raw()
    baseline["targets"]["site"]["container"]["host-home"] = "/srv/home"
    base_config = parse_config(baseline)
    assert base_config.targets["site"].container.host_home == "/srv/home"
    base_revision, base_identity, base_digest = _canonical_identity(base_config)
    assert base_identity["host_home"] == "/srv/home"

    raw = _v2_raw()
    raw["targets"]["site"]["container"]["host-home"] = spelling
    config = parse_config(raw)
    assert config.targets["site"].container.host_home == "/srv/home"
    revision, identity, digest = _canonical_identity(config)
    assert revision == base_revision
    assert identity["host_home"] == "/srv/home"
    assert digest == base_digest


def test_v2_canonical_host_home_home_prefix_normalized_into_identity():
    storage_root = "/scratch/operator/store"
    baseline = _v2_raw()
    baseline["targets"]["site"]["container"]["storage-root"] = storage_root
    baseline["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp/rosi/home"
    )
    base_config = parse_config(baseline)
    assert (
        base_config.targets["site"].container.host_home
        == "$HOME/computemcp/rosi/home"
    )
    base_revision, base_identity, base_digest = _canonical_identity(base_config)

    raw = _v2_raw()
    raw["targets"]["site"]["container"]["storage-root"] = storage_root
    raw["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp/rosi/home/"
    )
    config = parse_config(raw)
    assert (
        config.targets["site"].container.host_home
        == "$HOME/computemcp/rosi/home"
    )
    revision, identity, digest = _canonical_identity(config)
    assert revision == base_revision
    assert identity["host_home"] == base_identity["host_home"]
    assert digest == base_digest

    tilde = _v2_raw()
    tilde["targets"]["site"]["container"]["storage-root"] = storage_root
    tilde["targets"]["site"]["container"]["host-home"] = (
        "~/computemcp/rosi/home/"
    )
    tilde_config = parse_config(tilde)
    assert (
        tilde_config.targets["site"].container.host_home
        == "~/computemcp/rosi/home"
    )


@pytest.mark.parametrize(
    "spelling",
    [
        "relative/home",
        "/srv/../home",
        "/srv/./home",
        "/srv//home",
        "/srv/home//",
        "/srv/$HOME",
        "/srv/home\n",
    ],
)
def test_v2_canonical_host_home_rejects_unsafe_or_noncanonical(spelling):
    raw = _v2_raw()
    raw["targets"]["site"]["container"]["host-home"] = spelling
    with pytest.raises(ConfigError, match="host_home"):
        parse_config(raw)


def test_v2_append_client_zero_resource_limit_memory_rendered_quoted(tmp_path):
    path = _example_copy(tmp_path)
    append_client(
        path,
        "newci",
        access={"rosi": {"max-jobs": 1}},
        resource_limits={
            "rosi-site": {"max-total-memory": 0, "max-active-jobs": 1}
        },
    )
    text = path.read_text()
    assert '"max-total-memory" = "0"' in text
    loaded = load_config(path)
    limits = loaded.clients["newci"].slurm_policy.resource_limits["rosi-site"]
    assert limits["max-total-memory"] == 0
    assert limits["max-active-jobs"] == 1


def _shared_create_valid_raw() -> dict:
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["shared-queue"] = "q1"
    raw["clients"]["ci"]["access"]["site"]["shared-create"] = True
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["shared-use"] = True
    return raw


def test_v2_shared_create_valid_combination_and_invalid_combinations():
    cfg = parse_config(_shared_create_valid_raw())
    caps = cfg.policy_snapshot.capabilities("ci", "site")
    assert "shared_create" in caps.operations

    # Non-Slurm / no shared queue.
    raw = _v2_raw()
    raw["clients"]["ci"]["access"]["site"]["shared-create"] = True
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["shared-use"] = True
    with pytest.raises(ConfigError, match="shared-queue"):
        parse_config(raw)

    raw = {
        CONFIG_VERSION_KEY: CONFIG_VERSION_V2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "user": "agent",
                "native_access": True,
            }
        },
        "clients": {
            "ci": {
                "token": "ci-token",
                "access": {"host": {"shared-create": True}},
            }
        },
    }
    with pytest.raises(ConfigError, match="canonical Slurm target"):
        parse_config(raw)

    # Missing shared-use, wrong environment grant, zero target/queue caps.
    raw = _shared_create_valid_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"][
        "shared-use"
    ] = False
    with pytest.raises(ConfigError, match="shared-use"):
        parse_config(raw)

    raw = _shared_create_valid_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["environments"] = [
        "bench"
    ]
    with pytest.raises(ConfigError, match="named environment grant"):
        parse_config(raw)

    raw = _shared_create_valid_raw()
    raw["clients"]["ci"]["access"]["site"]["max-jobs"] = 0
    with pytest.raises(ConfigError, match="positive max-jobs"):
        parse_config(raw)

    raw = _shared_create_valid_raw()
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["max-jobs"] = 0
    with pytest.raises(ConfigError, match="positive queue max-jobs"):
        parse_config(raw)

    raw = _shared_create_valid_raw()
    raw["clients"]["ci"]["access"]["site"].pop("queues")
    with pytest.raises(ConfigError, match="queue grant"):
        parse_config(raw)


def _dotted_v2_raw() -> dict:
    """V2 fixture whose target, client, pool, partition, queue, env and preset
    names all contain dots, so every writer path must quote each key part."""
    raw = _v2_raw()
    pool = raw["resource_pools"].pop("pool")
    raw["resource_pools"]["pool.a"] = pool

    target = raw["targets"].pop("site")
    target["slurm"]["resource-pool"] = "pool.a"
    target["slurm"]["default-queue"] = "q.a"
    queues = target["queues"]
    q1 = queues.pop("q1")
    q1["partition"] = "gpu.a"
    envs = q1["environments"]
    dev = envs.pop("dev")
    bench = envs.pop("bench")
    envs["env.a"] = dev
    envs["bench.a"] = bench
    q1["default-environment"] = "env.a"
    queues["q.a"] = q1
    raw["targets"]["site.a"] = target

    access = raw["clients"]["ci"]["access"].pop("site")
    q1_access = access["queues"].pop("q1")
    q1_access["environments"] = ["env.a", "bench.a"]
    access["queues"]["q.a"] = q1_access
    raw["clients"]["ci"]["access"]["site.a"] = access
    raw["presets"] = {
        "pre.a": {
            "target": "site.a",
            "queue": "q.a",
            "environment": "env.a",
            "allocation": {
                "nodes": 1,
                "mode": "gpu-proportional",
                "gpus-per-node": 1,
                "cpus-per-node": 4,
                "mem-per-node": "32000M",
            },
        }
    }
    return raw


def test_v2_append_client_dotted_paths_round_trip_and_preserve_prefix(tmp_path):
    import tomllib

    import tomlkit

    path = tmp_path / "config.toml"
    path.write_text("# operator comment\n" + tomlkit.dumps(_dotted_v2_raw()))
    tokens = tmp_path / "tokens.toml"
    append_token_hash(tokens, "ci.bot", "token-ci-bot", create=True)
    base = load_config(path)
    assert set(base.targets) == {"site.a"}
    assert set(base.resource_pools) == {"pool.a"}
    original = path.read_text()

    append_client(
        path,
        "ci.bot",
        label="Bot",
        access={
            "site.a": {
                "max-jobs": 2,
                "environment-limits": {"env.a": 1},
                "queues": {
                    "q.a": {
                        "environments": ["env.a"],
                        "max-jobs": 1,
                    }
                },
            }
        },
        resource_limits={"pool.a": {"max-active-jobs": 1}},
        presets={"pre.a": {"max-jobs": 1}},
    )
    text = path.read_text()
    assert text.startswith(original)
    for header in (
        '[clients."ci.bot"]',
        '[clients."ci.bot".access."site.a"]',
        '[clients."ci.bot".access."site.a".queues."q.a"]',
        '[clients."ci.bot".presets."pre.a"]',
    ):
        assert header in text
    assert 'resource_limits = { "pool.a" = { "max-active-jobs" = 1 } }' in text
    assert 'environment-limits = { "env.a" = 1 }' in text
    parsed = tomllib.loads(text)
    assert set(parsed["clients"]) == {"ci", "ci.bot"}
    assert "ci.bot" in parsed["clients"]
    assert set(parsed["clients"]["ci.bot"]["access"]) == {"site.a"}
    assert set(parsed["clients"]["ci.bot"]["access"]["site.a"]["queues"]) == {"q.a"}

    updated = load_config(path)
    newci = updated.clients["ci.bot"]
    assert newci.targets == ("site.a",)
    assert environment_limit(
        updated.policy_snapshot.clients["ci.bot"], "site.a", "env.a"
    ) == 1
    assert queue_environments_granted(
        updated.policy_snapshot.clients["ci.bot"], "site.a", "q.a"
    ) == frozenset({"env.a"})
    assert newci.slurm_policy.resource_limits["pool.a"]["max-active-jobs"] == 1
    assert newci.preset_grants["pre.a"].max_jobs == 1
    assert set(updated.clients["ci"].preset_grants) == set()


def test_v2_loaded_stage_mappings_and_gpus_are_immutable_snapshots():
    cfg = parse_config_v2(_v2_raw())
    target = cfg.targets["site"]
    assert target.slurm is not None
    stage = target.slurm.sbatch
    assert stage.options["ntasks-per-node"] == 1
    assert stage.mapping["nodes"] == "nodes"
    with pytest.raises(TypeError):
        stage.options["ntasks-per-node"] = 2
    with pytest.raises(TypeError):
        stage.mapping["nodes"] = "gres"
    assert target.container is not None
    assert target.container.gpus == ("nvidia",)
    with pytest.raises(AttributeError):
        target.container.gpus = ("amd",)


def test_inspect_operations_accept_nodes_only_when_selected():
    raw = _v2_raw()
    cfg = parse_config_v2(raw)
    assert cfg.targets["site"].slurm_policy.inspect.operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose"}
    )
    raw["targets"]["site"]["slurm"]["inspect"]["operations"].append("nodes")
    cfg_nodes = parse_config_v2(raw)
    assert cfg_nodes.targets["site"].slurm_policy.inspect.operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose", "nodes"}
    )
    raw["targets"]["site"]["slurm"]["inspect"]["operations"].append("bogus")
    with pytest.raises(ConfigError, match="unsupported operation"):
        parse_config_v2(raw)


def test_inspect_operations_absent_defaults_to_all_five_and_rotates_canonically():
    default_five = {"partitions", "jobs", "accounting", "diagnose", "nodes"}
    raw_absent_ops = _v2_raw()
    del raw_absent_ops["targets"]["site"]["slurm"]["inspect"]["operations"]
    cfg_absent = parse_config_v2(raw_absent_ops)
    assert cfg_absent.policy_snapshot.targets["site"].inspect.operations == frozenset(
        default_five
    )

    raw_explicit_default = _v2_raw()
    raw_explicit_default["targets"]["site"]["slurm"]["inspect"]["operations"] = [
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
        "nodes",
    ]
    cfg_explicit_default = parse_config_v2(raw_explicit_default)
    assert cfg_explicit_default.policy_snapshot.targets["site"].inspect.operations == frozenset(
        default_five
    )
    assert (
        cfg_absent.policy_snapshot.revision
        == cfg_explicit_default.policy_snapshot.revision
    )

    raw_four = _v2_raw()
    cfg_four = parse_config_v2(raw_four)
    assert cfg_four.policy_snapshot.targets["site"].inspect.operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose"}
    )
    assert cfg_four.policy_snapshot.revision != cfg_absent.policy_snapshot.revision

    # Absent inspect table keeps inspection disabled and keeps no inspect policy.
    raw_no_table = _v2_raw()
    del raw_no_table["targets"]["site"]["slurm"]["inspect"]
    raw_no_table["clients"]["ci"]["access"]["site"]["queues"]["q-next"].pop(
        "associations", None
    )
    cfg_no_table = parse_config_v2(raw_no_table)
    assert cfg_no_table.policy_snapshot.targets["site"].inspect is None
    caps = cfg_no_table.policy_snapshot.capabilities("ci", "site")
    assert caps.inspect_operations == frozenset()
    assert "inspect" not in caps.operations


@pytest.mark.parametrize(
    ("operations", "message"),
    (
        ([], "must not be empty"),
        ("partitions", "must be an array"),
        (["partitions", "partitions"], "contains duplicate"),
        ([1], "unsupported operation"),
    ),
)
def test_inspect_operations_validation_errors_preserved(operations, message):
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["inspect"]["operations"] = operations
    with pytest.raises(ConfigError, match=message):
        parse_config_v2(raw)


# -- derived clean root mode ------------------------------------------------


def _derived_clean_raw():
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["environments"]["bench"] = {
        "architecture": "x86_64",
        "container_user": "runner",
        "root_mode": "clean",
        "gpus-per-node": 4,
        "walltime": "04:00:00",
    }
    return raw


def test_v2_derived_clean_config_accepts_inherited_provenance_and_rejects_conflicts():
    raw = _derived_clean_raw()
    config = parse_config(raw)
    env = config.policy_snapshot.targets["site"].queues["q1"].environments[
        "bench"
    ]
    assert env.root_mode == "clean"
    assert env.clean_image is None and env.image_digest is None
    assert env.defaults_origin["image"] == "container"
    assert env.defaults_origin["build_location"] == "container"
    preview = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(
            principal="ci", target="site", queue="q1", environment="bench"
        ),
        mode="preview",
    )
    submit = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(
            principal="ci", target="site", queue="q1", environment="bench"
        ),
        mode="submit",
    )
    assert preview.root_mode == "clean"
    assert preview.clean_source == "derived"
    assert preview.derived_source_revision is not None
    assert preview.derived_source_revision.startswith("sha256:")
    assert submit.clean_source == "derived"
    assert preview.plan_digest == submit.plan_digest
    assert preview.recipe_build_revision == submit.recipe_build_revision

    refusals = [
        {"clean-image": CLEAN_IMAGE},
        {"image-digest": IMAGE_DIGEST},
        {"image": "docker://ubuntu:24.04"},
        {"build-location": "compute"},
        {"host_key_sha256": PIN_B},
    ]
    for extra in refusals:
        raw = _derived_clean_raw()
        raw["targets"]["site"]["queues"]["q1"]["environments"]["bench"].update(
            extra
        )
        with pytest.raises(ConfigError):
            parse_config(raw)
    raw = _derived_clean_raw()
    raw["targets"]["site"]["container"]["runtime"] = "docker"
    with pytest.raises((ConfigError, PlanInvalid)):
        config = parse_config(raw)
        resolve_effective_plan(
            config.policy_snapshot,
            PlanInput(
                principal="ci", target="site", queue="q1", environment="bench"
            ),
            mode="preview",
        )

    # Operator clean with a different image than fakeroot stays valid and
    # unchanged.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["environments"]["bench"] = {
        "architecture": "x86_64",
        "container_user": "runner",
        "root_mode": "clean",
        "clean-image": CLEAN_IMAGE,
        "image-digest": IMAGE_DIGEST,
        "host_key_sha256": PIN_B,
        "gpus-per-node": 4,
        "walltime": "04:00:00",
    }
    config = parse_config(raw)
    operator = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(
            principal="ci", target="site", queue="q1", environment="bench"
        ),
        mode="preview",
    )
    assert operator.clean_image == CLEAN_IMAGE != (
        config.targets["site"].container.image
    )
    assert operator.clean_source == "operator"
    assert operator.derived_source_revision is None


@pytest.mark.parametrize("configured_root_mode", [None, "fakeroot"])
def test_v2_request_clean_on_inherited_or_fakeroot_environment(
    configured_root_mode,
):
    raw = _v2_raw()
    bench = {
        "architecture": "x86_64",
        "gpus-per-node": 4,
        "walltime": "04:00:00",
    }
    if configured_root_mode is not None:
        bench["root_mode"] = configured_root_mode
    raw["targets"]["site"]["queues"]["q1"]["environments"]["bench"] = bench
    config = parse_config(raw)
    env = config.policy_snapshot.targets["site"].queues["q1"].environments[
        "bench"
    ]
    assert env.root_mode == configured_root_mode
    assert env.clean_image is None and env.image_digest is None
    assert env.host_key_sha256 is None
    assert env.defaults_origin["image"] == "container"
    assert env.defaults_origin["build_location"] == "container"
    if configured_root_mode is None:
        assert "root_mode" not in env.defaults_origin
    else:
        assert env.defaults_origin["root_mode"] == "local"
    preview = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(
            principal="ci",
            target="site",
            queue="q1",
            environment="bench",
            root_mode="clean",
        ),
        mode="preview",
    )
    submit = resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(
            principal="ci",
            target="site",
            queue="q1",
            environment="bench",
            root_mode="clean",
        ),
        mode="submit",
    )
    for plan in (preview, submit):
        assert plan.root_mode == "clean"
        assert plan.clean_source == "derived"
        assert plan.clean_image is None
        assert plan.image_digest is None
        assert plan.derived_source_revision is not None
        assert plan.derived_source_revision.startswith("sha256:")
        assert plan.defaults_origin["root_mode"] == (
            "request" if configured_root_mode is None else "local"
        )
    assert preview.plan_digest == submit.plan_digest
    assert preview.recipe_build_revision == submit.recipe_build_revision
    assert preview.deployment_digest == submit.deployment_digest
