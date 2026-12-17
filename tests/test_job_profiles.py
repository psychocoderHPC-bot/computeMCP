# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Job profiles: named sbatch options a Slurm job picks on top of the target's."""

from __future__ import annotations

import tomllib

import pytest
from aiohttp import web

from compute_mcp import jobs
from compute_mcp.allocation import render_args
from compute_mcp.config import ConfigError, parse_config, with_job_profile
from compute_mcp.gateway import Gateway, _job_parameters, _require_job_profile

CONFIG = """
[targets.rosi]
user = "me"
ssh_targets = ["rosi"]
host_key_check = "off"
client_key = "/tmp/does-not-exist-key"

[targets.rosi.container]
runtime = "apptainer"
storage-root = "$HOME/computemcp"
image = "docker://ubuntu:24.04"

[targets.rosi.bundle]
source = "computemcp-container"

[targets.rosi.node]
gpus = 4
cpus = 32
memory = "256G"

[targets.rosi.slurm.sbatch]
account = "casus"
time = "01:00:00"
ntasks-per-node = 1

[targets.rosi.job-profiles.a100]
partition = "gpu-a100"
time = "04:00:00"

[targets.rosi.job-profiles.low]
partition = "low"
account = "low"
constraint = ["v100", "ib"]

[targets.rosi.environments.cpu]
image = "docker://ubuntu:24.04"

[targets.rosi.environments.cpu.job-profiles.short]
partition = "short"
time = "00:15:00"

[clients.agent]
token = "agent"
targets = ["*"]
"""


def config(text: str = CONFIG):
    return parse_config(tomllib.loads(text))


def sbatch_of(target, profile=None):
    from compute_mcp.allocation import compute_plan

    profiled = with_job_profile(target, profile)
    return list(render_args(profiled, compute_plan(profiled, None))[0])


def test_profiles_are_loaded_per_target_and_environment():
    targets = config().targets
    assert set(targets["rosi"].job_profiles) == {"a100", "low"}
    # An environment has only its own profiles: the default container's
    # profiles belong to its unit and are not inherited.
    assert set(targets["rosi.cpu"].job_profiles) == {"short"}


def test_a_profile_is_laid_over_the_target_sbatch_options():
    target = config().targets["rosi"]
    plain = sbatch_of(target)
    assert "--partition=gpu-a100" not in plain
    assert "--time=01:00:00" in plain and "--account=casus" in plain

    a100 = sbatch_of(target, "a100")
    assert "--partition=gpu-a100" in a100
    assert "--time=04:00:00" in a100 and "--time=01:00:00" not in a100
    assert "--ntasks-per-node=1" in a100 and "--account=casus" in a100

    low = sbatch_of(target, "low")
    assert "--account=low" in low and "--account=casus" not in low
    assert low.count("--constraint=v100") == 1 and "--constraint=ib" in low


def test_an_environment_profile_keeps_the_inherited_slurm_settings():
    env = config().targets["rosi.cpu"]
    args = sbatch_of(env, "short")
    assert "--partition=short" in args and "--time=00:15:00" in args
    assert "--account=casus" in args


def test_no_profile_leaves_the_target_untouched():
    target = config().targets["rosi"]
    assert with_job_profile(target, None) is target


def test_an_unknown_profile_names_the_existing_ones():
    target = config().targets["rosi"]
    with pytest.raises(ConfigError, match=r"no job profile 'h100' \(job profiles: a100, low\)"):
        with_job_profile(target, "h100")
    with pytest.raises(web.HTTPBadRequest):
        _require_job_profile(target, {"profile": "h100"})
    _require_job_profile(target, {"profile": "a100"})
    _require_job_profile(target, {})


@pytest.mark.parametrize(
    "table, message",
    [
        ('[targets.rosi.job-profiles]\nx = 1\n', "must be a table"),
        ('[targets.rosi.job-profiles."bad name"]\npartition = "p"\n', "invalid profile name"),
        ('[targets.rosi.job-profiles.x.mapping]\ngpus-per-node = "gres"\n', "not a table"),
        ('[targets.rosi.job-profiles.x]\naccount = "a b"\n', "must not contain whitespace"),
    ],
)
def test_bad_profiles_are_refused(table, message):
    text = CONFIG.replace("[clients.agent]", table + "\n[clients.agent]")
    with pytest.raises(ConfigError, match=message):
        config(text)


def test_a_profile_needs_slurm():
    text = """
[targets.box]
user = "me"
ssh_targets = ["box"]

[targets.box.job-profiles.a]
partition = "p"
"""
    with pytest.raises(ConfigError, match="needs a \\[targets.box.slurm\\] block"):
        config(text)


def test_a_profile_is_checked_against_the_mapping():
    text = CONFIG.replace(
        "[targets.rosi.job-profiles.a100]",
        '[targets.rosi.slurm.sbatch.mapping]\ncpus-per-node = "cpus-per-task"\n\n'
        "[targets.rosi.job-profiles.a100]\nntasks-per-node = 2",
    )
    with pytest.raises(ConfigError, match="job profile 'a100'"):
        config(text)


def test_job_parameters_carry_the_profile():
    assert _job_parameters(None, None, None) == {}
    assert _job_parameters({"wrap": "x"}, {"nodes": 1}, "a100") == {
        "wrap": "x",
        "set": {"nodes": 1},
        "profile": "a100",
    }


def gateway(tmp_path):
    return Gateway(config(), state_root=tmp_path / "state")


def test_preview_renders_the_profile_and_status_lists_the_profiles(tmp_path):
    gw = gateway(tmp_path)
    plain = gw.preview_target("rosi")
    assert plain["profile"] is None
    assert not any(a.startswith("--partition") for a in plain["sbatch_args"])
    a100 = gw.preview_target("rosi", profile="a100")
    assert a100["profile"] == "a100"
    assert "--partition=gpu-a100" in a100["sbatch_args"]
    assert "--partition=gpu-a100" in a100["provision_env"]["COMPUTEMCP_SBATCH_ARGS"]
    with pytest.raises(ConfigError, match="no job profile"):
        gw.preview_target("rosi", profile="nope")

    status = gw.public_status("rosi")
    assert status["job_profiles"]["low"] == {
        "partition": "low",
        "account": "low",
        "constraint": ["v100", "ib"],
    }
    assert gw.public_status("rosi.cpu")["job_profiles"] == {
        "short": {"partition": "short", "time": "00:15:00"}
    }


def test_a_job_with_a_profile_is_submitted_with_its_options(tmp_path):
    from compute_mcp.gateway import BundleStageProvisioner

    gw = gateway(tmp_path)
    adapter = BundleStageProvisioner(
        gw, gw.config.targets["rosi"], run=None, deploy_dir="/tmp/cmcp", connection=object()
    )

    def record(parameters):
        return jobs.JobRecord(
            job_id=jobs.new_job_id(),
            request_id="r",
            owner_client_id="agent",
            target="rosi",
            kind="shared",
            parameters=parameters,
        )

    args = adapter._stage_env(record({"profile": "a100"}))["COMPUTEMCP_SBATCH_ARGS"]
    assert "--partition=gpu-a100" in args.splitlines()
    plain = adapter._stage_env(record({}))["COMPUTEMCP_SBATCH_ARGS"]
    assert "--partition" not in plain
