# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Regression tests for wizard/target-add generated target usability."""

from __future__ import annotations

import tomllib
from types import SimpleNamespace

from compute_mcp.bundle import environment_settings_for_plan
from compute_mcp.config import load_config
from compute_mcp.setup import (
    ResourcePoolAnswers,
    Wizard,
    collect_target,
    render_gateway_config,
    render_target_block,
    run_add_target,
    run_bootstrap,
    target_relative_path,
    write_target_file,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    QueueProvisionEnv,
    bind_submit_rendering,
    build_setup_digest_for,
    build_setup_digest_from_hooks,
    managed_job_name,
    resolve_effective_plan,
)

ROSI_QUEUE = "gpu-v100-int"
ROSI_ENV = "ubuntu2604"
ROSI_POOL = "rosi-v3-wiz-pool"
ROSI_HOOKS = (
    "source /etc/profile.d/lmod.sh",
    "module load apptainer/1.5.0",
    "export APPTAINER_CACHEDIR=/bigdata/hplsim/scratch/widera/computemcpNext/rosi_wiz/apptainer/cache",
)


def _wizard(values):
    it = iter(values)

    def _input(prompt=""):
        try:
            return next(it)
        except StopIteration as exc:
            raise AssertionError(
                f"wizard asked more questions than provided: {prompt}"
            ) from exc

    return Wizard(input_fn=_input, print_fn=lambda *a, **k: None, terminal=True)


def _rosi_target_answers():
    return [
        "rosi_wiz",
        "tunnel",
        "ex_rosi",
        "widera",
        "/home/operator/.ssh/container_rosi",
        "accept-new",
        "n",
        "n",
        "client",
        "y",
        "apptainer",
        "/bigdata/hplsim/scratch/widera/computemcpNext/rosi_wiz",
        "docker://ubuntu:26.04",
        "nvidia",
        "y",
        ",".join(ROSI_HOOKS),
        "y",
        "direct",
        "y",
        "64",
        "4",
        "380000M",
        "gpu-proportional",
        "full",
        "1",
        "gpu-v100-int",
        "00:30:00",
        "default",
        "none",
        "gpu-v100-int",
        "gpu-v100-int",
        "default",
        "qos_default",
        "ubuntu2604",
        "docker://ubuntu:26.04",
        "00:30:00",
        "00:10:00",
        ROSI_POOL,
    ]


def test_wizard_bootstrap_rosi_slurm_target_is_inspectable_and_submittable(tmp_path):
    config_path = tmp_path / "config.toml"
    answers = ["127.0.0.1", "2222", "n", "y", *_rosi_target_answers(), "n"]
    rc = run_bootstrap(
        config_path,
        wizard=_wizard(answers),
        client_access={
            "rosi_wiz": {
                "max-jobs": 1,
                "queues": {
                    ROSI_QUEUE: {
                        "environments": [ROSI_ENV],
                        "max-jobs": 1,
                        "associations": True,
                    }
                },
            }
        },
    )
    assert rc == 0
    target_text = (tmp_path / "systems" / "rosi_wiz.toml").read_text()
    target_raw = tomllib.loads(target_text)["targets"]["rosi_wiz"]
    assert target_raw["slurm"]["sbatch"]["mapping"] == {
        "nodes": "nodes",
        "gpus-per-node": "gres",
        "cpus-per-node": "cpus-per-task",
        "memory-per-node": "mem",
        "exclusive": "exclusive",
    }
    assert target_raw["slurm"]["srun"]["mapping"] == {
        "nodes": "nodes",
        "cpus-per-node": "cpus-per-task",
    }
    assert '# operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]' in target_text
    inspect_raw = target_raw["slurm"]["inspect"]
    assert "operations" not in inspect_raw
    assert inspect_raw["fields"] == [
        "partition-limits",
        "node-shapes",
        "gpu-types",
        "own-associations",
    ]
    assert inspect_raw["timeout-seconds"] == 10
    assert inspect_raw["max-output-bytes"] == 262144
    assert inspect_raw["cache-seconds"] == 30
    queue_raw = target_raw["queues"][ROSI_QUEUE]
    assert queue_raw["account"] == "default"
    assert queue_raw["qos"] == "qos_default"
    assert "provision-env" not in queue_raw
    assert target_raw["bundle"]["provision-env"] == list(ROSI_HOOKS)

    cfg = load_config(config_path)
    target = cfg.targets["rosi_wiz"]
    policy_target = cfg.policy_snapshot.targets["rosi_wiz"]
    profile = policy_target.queues[ROSI_QUEUE]
    assert profile.provision_env == QueueProvisionEnv()
    assert policy_target.inspect is not None
    assert policy_target.inspect.operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose", "nodes"}
    )
    assert policy_target.inspect.fields == frozenset(
        {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
    )

    plan = resolve_effective_plan(
        cfg.policy_snapshot,
        PlanInput(
            principal="admin",
            target="rosi_wiz",
            kind="private",
            queue=ROSI_QUEUE,
            environment=ROSI_ENV,
            walltime="00:05:00",
        ),
        mode="preview",
    )
    assert plan.partition == "gpu-v100-int"
    assert plan.association.account == "default"
    assert plan.association.qos == "qos_default"
    assert plan.resources.nodes == 1
    assert plan.resources.gpus == 1
    assert plan.resources.cpus == 16
    assert plan.resources.memory_mib == 95000
    sbatch = plan.rendered.sbatch_argv
    for expected in (
        "--account=default",
        "--partition=gpu-v100-int",
        "--qos=qos_default",
        "--time=00:05:00",
        "--ntasks-per-node=1",
        "--nodes=1",
        "--gres=gpu:1",
        "--cpus-per-task=16",
        "--mem=95000M",
    ):
        assert expected in sbatch, (expected, sbatch)
    assert "--gpus-per-node=1" not in sbatch
    assert not any(arg.startswith("--comment") for arg in sbatch)
    assert sbatch[-1] == "--parsable"
    srun = plan.rendered.srun_argv
    for expected in (
        "--ntasks-per-node=1",
        "--cpu-bind=none",
        "--nodes=1",
        "--cpus-per-task=16",
    ):
        assert expected in srun, (expected, srun)

    bound = bind_submit_rendering(
        plan,
        managed_job_id="job-1",
        settings_path="/tmp/rosi_wiz/state/jobs/job-1/srun-rosi_wiz.settings",
    )
    assert f"--job-name={managed_job_name('job-1')}" in bound.sbatch_argv
    assert "--gres=gpu:1" in bound.sbatch_argv
    assert "--gpus-per-node=1" not in bound.sbatch_argv
    assert not any(arg.startswith("--comment") for arg in bound.sbatch_argv)
    assert bound.sbatch_argv[-1] == "--parsable"

    settings = environment_settings_for_plan(
        target, plan, principal="admin", kind="private"
    )
    joined_hooks = "\n".join(ROSI_HOOKS)
    assert settings["COMPUTEMCP_PROVISION_ENV"] == joined_hooks
    assert settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == joined_hooks
    assert settings["COMPUTEMCP_BUILD_SETUP_DIGEST"] == build_setup_digest_for(
        profile, build_location="login", bundle_provision_env=ROSI_HOOKS
    )
    assert build_setup_digest_for(
        profile, build_location="compute", bundle_provision_env=ROSI_HOOKS
    ) == build_setup_digest_from_hooks("compute", ROSI_HOOKS)


def test_collect_target_blank_account_and_qos_use_site_defaults(tmp_path):
    answers = collect_target(
        _wizard(
            [
                "site-q",
                "tunnel",
                "site",
                "agent",
                "/k",
                "accept-new",
                "n",
                "n",
                "client",
                "y",
                "apptainer",
                "/scratch/u/comp",
                "docker://ubuntu:24.04",
                "nvidia",
                "y",
                "",
                "y",
                "direct",
                "y",
                "24",
                "4",
                "378000M",
                "gpu-proportional",
                "full",
                "1",
                "gpu",
                "00:30:00",
                "",
                "none",
                "site-q",
                "gpu",
                "",
                "",
                "development",
                "docker://ubuntu:24.04",
                "00:30:00",
                "00:10:00",
                "site-pool",
            ]
        ),
        set(),
    )
    profile = answers.queue_profiles[0]
    assert profile.account is None
    assert profile.qos is None
    assert profile.use_site_account is True
    assert profile.use_site_qos is True
    parsed = tomllib.loads(render_target_block(answers))["targets"]["site-q"]
    queue_raw = parsed["queues"]["site-q"]
    assert queue_raw["use-site-account"] is True
    assert queue_raw["use-site-qos"] is True
    assert "account" not in queue_raw
    assert "qos" not in queue_raw

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    write_target_file(tmp_path, answers)
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(tokens),
            include=[target_relative_path("site-q")],
            client_access={},
            resource_pools=[ResourcePoolAnswers(name="site-pool")],
        )
    )
    cfg = load_config(config_path)
    loaded_profile = cfg.policy_snapshot.targets["site-q"].queues["site-q"]
    assert loaded_profile.association.use_site_account is True
    assert loaded_profile.association.use_site_qos is True
    assert loaded_profile.association.account is None
    assert loaded_profile.association.qos is None


def test_add_target_fwk388_docker_and_rosi_slurm_generated_configs_load(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(
        config_path,
        wizard=_wizard(["127.0.0.1", "2222", "n", "n"]),
    )
    docker_answers = [
        "fwk388_wiz",
        "tunnel",
        "ex_fwk388",
        "widera",
        "/home/operator/.ssh/container_fwk388",
        "accept-new",
        "n",
        "n",
        "client",
        "y",
        "docker",
        "/home/widera/computemcpNext/v3_wiz_fwk388",
        "rocm/dev-ubuntu-24.04:7.2",
        "amd",
        "y",
        'export PATH="$PATH:/snap/bin"',
        "n",
    ]
    assert run_add_target(config_path, wizard=_wizard(docker_answers)) == 0
    docker_raw = tomllib.loads(
        (tmp_path / "systems" / "fwk388_wiz.toml").read_text()
    )["targets"]["fwk388_wiz"]
    assert docker_raw["container"]["runtime"] == "docker"
    assert docker_raw["container"]["gpus"] == ["amd"]
    assert docker_raw["bundle"]["provision-env"] == ['export PATH="$PATH:/snap/bin"']
    assert "slurm" not in docker_raw
    assert "node" not in docker_raw
    assert "queues" not in docker_raw

    assert run_add_target(config_path, wizard=_wizard(_rosi_target_answers())) == 0
    cfg = load_config(config_path)
    assert set(cfg.targets) == {"fwk388_wiz", "rosi_wiz"}
    assert cfg.targets["fwk388_wiz"].container.runtime == "docker"
    assert cfg.targets["fwk388_wiz"].bundle.provision_env == (
        'export PATH="$PATH:/snap/bin"',
    )
    assert cfg.targets["fwk388_wiz"].slurm is None

    target = cfg.targets["rosi_wiz"]
    rosi_raw = tomllib.loads(
        (tmp_path / "systems" / "rosi_wiz.toml").read_text()
    )["targets"]["rosi_wiz"]
    assert rosi_raw["slurm"]["sbatch"]["mapping"]["gpus-per-node"] == "gres"
    assert rosi_raw["slurm"]["srun"]["mapping"] == {
        "nodes": "nodes",
        "cpus-per-node": "cpus-per-task",
    }
    rosi_text = (tmp_path / "systems" / "rosi_wiz.toml").read_text()
    assert '# operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]' in rosi_text
    assert "operations" not in rosi_raw["slurm"]["inspect"]
    assert cfg.policy_snapshot.targets["rosi_wiz"].inspect.operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose", "nodes"}
    )
    assert rosi_raw["bundle"]["provision-env"] == list(ROSI_HOOKS)
    assert "provision-env" not in rosi_raw["queues"][ROSI_QUEUE]
    profile = cfg.policy_snapshot.targets["rosi_wiz"].queues[ROSI_QUEUE]
    assert profile.provision_env == QueueProvisionEnv()
    assert cfg.policy_snapshot.targets["rosi_wiz"].inspect is not None
    assert cfg.policy_snapshot.targets["rosi_wiz"].inspect.fields == frozenset(
        {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
    )
    settings = environment_settings_for_plan(
        target,
        SimpleNamespace(
            queue=ROSI_QUEUE,
            environment=ROSI_ENV,
            principal="admin",
            kind="private",
        ),
        principal="admin",
        kind="private",
    )
    joined_hooks = "\n".join(ROSI_HOOKS)
    assert settings["COMPUTEMCP_PROVISION_ENV"] == joined_hooks
    assert settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == joined_hooks
