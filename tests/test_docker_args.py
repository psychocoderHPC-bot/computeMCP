# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""``docker-args``: passed flags, and refused ones always with their reason."""

from __future__ import annotations

import pytest

from compute_mcp.config import ConfigError
from compute_mcp.docker_args import ALLOWED, REFUSED, memory_swap_mib, parse_docker_args


def parse(value, memory_mib=2048, runtime="docker"):
    return parse_docker_args("[c]", runtime, value, memory_mib)


def refusal(value, memory_mib=2048):
    with pytest.raises(ConfigError) as error:
        parse(value, memory_mib)
    return str(error.value)


def test_allowed_flags_pass_in_order():
    value = ["--memory-swap=2g", " --shm-size=1g ", "--init", "--env=FOO=bar baz"]
    assert parse(value) == ("--memory-swap=2g", "--shm-size=1g", "--init", "--env=FOO=bar baz")


def test_not_set_and_empty():
    assert parse(None) == () and parse([]) == ()


def test_docker_only():
    with pytest.raises(ConfigError, match="requires runtime = 'docker'"):
        parse(["--init"], runtime="apptainer")


@pytest.mark.parametrize("flag", sorted(REFUSED))
def test_every_refused_flag_names_its_reason(flag):
    assert f"{flag} is not allowed: {REFUSED[flag]}" in refusal([f"{flag}=x"])


def test_refused_and_allowed_do_not_overlap():
    assert not set(REFUSED) & set(ALLOWED)


@pytest.mark.parametrize(
    "arg, reason",
    [
        ("--made-up=1", "is not among the flags computeMCP passes on"),
        ("-v", "write --volume=..."),
        ("-x", "write the long form of the flag"),
        ("--shm-size", "needs a value in the same entry: --shm-size=<value>"),
        ("--shm-size=", "--shm-size needs a value"),
        ("--init=true", "--init is a switch and takes no value"),
        ("--env=SSH_USER=root", "SSH_USER is set by computeMCP"),
        ("--shm-size=1g\t--init", "line break or a tab"),
        ("", "empty entry"),
        ("--BAD", "not a Docker flag"),
    ],
)
def test_reasons(arg, reason):
    assert reason in refusal([arg])


def test_every_refused_entry_is_listed_not_only_the_first():
    text = refusal(["--privileged", "--shm-size=1g", "--pid=host"])
    assert "'--privileged'" in text and "'--pid=host'" in text
    assert "--shm-size" not in text


@pytest.mark.parametrize(
    "value, memory_mib, reason",
    [
        (["--memory-swap=2g"], None, "needs the `memory` key with a limit"),
        (["--memory-swap=2g"], 0, "needs the `memory` key with a limit"),
        (["--memory-swap=1g"], 2048, "cannot be below `memory` (2048 MiB)"),
        (["--memory-swap=lots"], 2048, "must be a size such as 4g"),
        (["--memory-swap=2g", "--memory-swap=4g"], 2048, "given more than once"),
    ],
)
def test_swap_needs_a_memory_limit_it_is_not_below(value, memory_mib, reason):
    assert reason in refusal(value, memory_mib)


def test_swap_equal_to_memory_or_unlimited():
    assert parse(["--memory-swap=2g"]) == ("--memory-swap=2g",)
    assert parse(["--memory-swap=-1"]) == ("--memory-swap=-1",)
    assert memory_swap_mib(("--memory-swap=2048m",)) == 2048
    assert memory_swap_mib(("--memory-swap=-1",)) == -1
    assert memory_swap_mib(("--init",)) is None


def test_not_with_slurm():
    from compute_mcp.config import parse_config
    from test_config import base_raw

    raw = base_raw(
        container={"runtime": "docker", "memory": "2G", "docker-args": ["--init"]},
        slurm={"sbatch": {"partition": "gpu"}},
    )
    with pytest.raises(ConfigError, match="cannot be used with Slurm"):
        parse_config(raw)
