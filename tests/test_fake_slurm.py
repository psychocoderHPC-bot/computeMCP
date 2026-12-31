# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Tests for the stateful fake Slurm harness in ``tests/fakes``.

The harness is the scheduler used by the multi-job design tests (design §10
fixtures 2, 5, 6, 7, 8).  These tests pin its contract:

* no command means an empty log (open/no-submit submits nothing);
* N concurrent submits for the last slot admit exactly one job;
* PENDING -> RUNNING -> COMPLETED is observable through ``squeue``;
* ``scancel`` marks a job CANCELLED;
* the queue survives separate processes (durable ``queue.json``);
* a shutdown/inspection path emits zero ``scancel``;
* ``sbatch`` parses argv/params and records script path/body/comment.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from pathlib import Path

import pytest

# ``tests`` has no __init__.py; make ``fakes`` importable no matter how pytest
# is invoked, then re-export the fixtures into this module's namespace.
_TEST_DIR = Path(__file__).resolve().parent
if str(_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(_TEST_DIR))

from fakes.conftest import fake_slurm_ctl, fake_slurm_env  # noqa: E402,F401
from fakes.slurm_ops import (  # noqa: E402
    Barrier,
    BarrierTimeout,
    RecordingSlurmHelper,
)


def _script(tmp_path: Path, name: str = "job.sh", body: str = "#!/bin/bash\necho job\n"):
    path = tmp_path / name
    path.write_text(body, encoding="utf-8")
    return path


def _split_parsable(stdout: str):
    job_id, cluster = stdout.strip().split(";", 1)
    return int(job_id), cluster


def test_open_without_submit_leaves_log_empty(fake_slurm_env):
    """Fixture 2: opening a target must submit nothing and log nothing."""
    env = fake_slurm_env
    assert not env.log_path.exists()
    assert env.read_log() == []
    assert env.read_state() is None


def test_concurrent_last_slot_admits_exactly_one(fake_slurm_env, tmp_path):
    """Fixture 5: N barrier-synchronised submits race for the last slot."""
    env = fake_slurm_env
    script = _script(tmp_path)
    workers = 8
    barrier = tmp_path / "barrier"
    extra = {
        "FAKE_SLURM_MAX_ACTIVE": "1",
        "FAKE_SLURM_BARRIER_DIR": str(barrier),
        "FAKE_SLURM_BARRIER_N": str(workers),
        "FAKE_SLURM_BARRIER_TIMEOUT": "20",
    }
    child_env = env.environment(extra)
    procs = [
        subprocess.Popen(
            ["sbatch", "--parsable", str(script)],
            env=child_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _ in range(workers)
    ]
    results = []
    for proc in procs:
        stdout, stderr = proc.communicate(timeout=60)
        results.append((proc.returncode, stdout, stderr))

    accepted = [item for item in results if item[0] == 0]
    rejected = [item for item in results if item[0] != 0]
    assert len(accepted) == 1, results
    assert len(rejected) == workers - 1
    for code, _stdout, stderr in rejected:
        assert code == 1
        assert "queue is full" in stderr

    state = env.read_state()
    assert state is not None
    assert len(state["jobs"]) == 1
    (job,) = state["jobs"].values()
    assert job["state"] == "PENDING"
    assert state["next_id"] == job["id"] + 1

    sbatch_entries = [
        entry for entry in env.read_log() if entry["command"] == "sbatch"
    ]
    assert len(sbatch_entries) == workers
    assert len([e for e in sbatch_entries if e["result"] == "ok"]) == 1
    assert len([e for e in sbatch_entries if e["result"] == "rejected"]) == workers - 1


def test_pending_to_ready_and_squeue_format(fake_slurm_env, fake_slurm_ctl, tmp_path):
    """Fixture 6: a queued job is visible as PENDING, then becomes RUNNING."""
    env = fake_slurm_env
    script = _script(tmp_path, "demo.sh", "#!/bin/bash\necho demo\n")
    proc = env.submit(script, "--job-name", "demo")
    assert proc.returncode == 0, proc.stderr
    job_id, cluster = _split_parsable(proc.stdout)
    assert cluster == "testcluster"

    queued = env.run("squeue", "--noheader", "--format", "%i|%T|%j")
    assert queued.returncode == 0
    assert f"{job_id}|PENDING|demo" in queued.stdout

    assert fake_slurm_ctl("start-job", str(job_id)).returncode == 0
    running = env.run("squeue", "--noheader", "--format", "%i|%T|%j")
    assert f"{job_id}|RUNNING|demo" in running.stdout

    assert fake_slurm_ctl("set-state", str(job_id), "COMPLETED").returncode == 0
    # Terminal jobs leave the default queue view.
    assert env.run("squeue", "--noheader").stdout.strip() == ""
    finished = env.run("squeue", "--noheader", "--states", "COMPLETED", "--format", "%i|%T")
    assert f"{job_id}|COMPLETED" in finished.stdout


def test_squeue_filters_user_and_cluster(fake_slurm_env, tmp_path):
    """squeue honours --user and --clusters."""
    env = fake_slurm_env
    script = _script(tmp_path)

    alice = env.submit(script, "--job-name", "a", extra_env={"FAKE_SLURM_USER": "alice"})
    bob = env.submit(
        script,
        "--job-name",
        "b",
        "--clusters=other",
        extra_env={"FAKE_SLURM_USER": "bob"},
    )
    assert alice.returncode == 0, alice.stderr
    assert bob.returncode == 0, bob.stderr
    alice_id, _ = _split_parsable(alice.stdout)
    bob_id, bob_cluster = _split_parsable(bob.stdout)
    assert bob_cluster == "other"

    mine = env.run("squeue", "--noheader", "--user", "alice", "--format", "%i|%j")
    assert f"{alice_id}|a" in mine.stdout
    assert f"{bob_id}|b" not in mine.stdout

    only_other = env.run(
        "squeue", "--noheader", "--clusters", "other", "--format", "%i|%j"
    )
    assert f"{bob_id}|b" in only_other.stdout
    assert f"{alice_id}|a" not in only_other.stdout


def test_cancel_marks_job_cancelled(fake_slurm_env, fake_slurm_ctl, tmp_path):
    """Fixture 6: scancel moves one pending job to CANCELLED, leaving peers."""
    env = fake_slurm_env
    first = env.submit(_script(tmp_path))
    second = env.submit(_script(tmp_path))
    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    job_id, _ = _split_parsable(first.stdout)
    other_id, _ = _split_parsable(second.stdout)

    cancel = env.run("scancel", str(job_id))
    assert cancel.returncode == 0, cancel.stderr

    state = env.read_state()
    assert state["jobs"][str(job_id)]["state"] == "CANCELLED"
    assert state["jobs"][str(other_id)]["state"] == "PENDING"
    visible = env.run("squeue", "--noheader", "--format", "%i")
    assert str(other_id) in visible.stdout
    assert str(job_id) not in visible.stdout

    listed = json.loads(fake_slurm_ctl("list").stdout)
    assert listed["jobs"][str(job_id)]["state"] == "CANCELLED"

    scancel_entries = [e for e in env.read_log() if e["command"] == "scancel"]
    assert len(scancel_entries) == 1
    assert scancel_entries[0]["cancelled"] == [job_id]


def test_state_survives_process_restart(fake_slurm_env, fake_slurm_ctl, tmp_path):
    """Fixture 7/8: queue.json is durable and job ids stay monotonic."""
    env = fake_slurm_env
    script = _script(tmp_path)

    first = env.submit(script)
    assert first.returncode == 0, first.stderr
    first_id, _ = _split_parsable(first.stdout)
    assert env.queue_path.exists()

    # Every command is a separate process: this is a cold read of the state.
    listed = json.loads(fake_slurm_ctl("list").stdout)
    assert str(first_id) in listed["jobs"]
    assert listed["next_id"] == first_id + 1

    second = env.submit(script)
    assert second.returncode == 0, second.stderr
    second_id, _ = _split_parsable(second.stdout)
    assert second_id == first_id + 1

    fresh = env.run("squeue", "--noheader", "--format", "%i|%T")
    assert f"{first_id}|PENDING" in fresh.stdout
    assert f"{second_id}|PENDING" in fresh.stdout

    state = env.read_state()
    assert set(state["jobs"]) == {str(first_id), str(second_id)}
    assert state["next_id"] == second_id + 1


def test_shutdown_path_records_zero_scancel(fake_slurm_env, fake_slurm_ctl, tmp_path):
    """Fixture 8: inspecting/returning during shutdown must not cancel jobs."""
    env = fake_slurm_env
    script = _script(tmp_path)
    ids = []
    for index in range(2):
        proc = env.submit(script, "--job-name", f"job{index}")
        assert proc.returncode == 0, proc.stderr
        ids.append(_split_parsable(proc.stdout)[0])

    # Emulate the gateway shutdown path: read state, do not submit or cancel.
    assert fake_slurm_ctl("list").returncode == 0
    assert env.run("squeue", "--noheader").returncode == 0
    assert fake_slurm_ctl("get", str(ids[0])).returncode == 0

    entries = env.read_log()
    assert entries
    assert not [e for e in entries if e["command"] == "scancel"]
    state = env.read_state()
    for job_id in ids:
        assert state["jobs"][str(job_id)]["state"] == "PENDING"


def test_sbatch_argv_and_param_parsing(fake_slurm_env, tmp_path):
    """Fixture 2: sbatch records argv, script body and parsed parameters."""
    env = fake_slurm_env
    body = "#!/bin/bash\necho parsed\n"
    script = _script(tmp_path, "parse.sh", body)
    args = [
        "--parsable",
        "--comment=corr-abc",
        "--job-name=demo",
        "--partition=debug",
        "--nodes=2",
        "--ntasks=4",
        "--cpus-per-task=2",
        "--mem=8G",
        "--time=01:00:00",
        "--gpus=1",
        "--output=out.log",
        str(script),
    ]
    proc = env.run("sbatch", *args)
    assert proc.returncode == 0, proc.stderr
    job_id, cluster = _split_parsable(proc.stdout)
    assert cluster == "testcluster"

    job = env.read_state()["jobs"][str(job_id)]
    assert job["state"] == "PENDING"
    assert job["script_path"] == str(script)
    assert job["script_body"] == body
    assert job["comment"] == "corr-abc"
    assert job["name"] == "demo"
    assert job["partition"] == "debug"
    expected = {
        "nodes": "2",
        "ntasks": "4",
        "cpus-per-task": "2",
        "mem": "8G",
        "time": "01:00:00",
        "gpus": "1",
        "output": "out.log",
    }
    for key, value in expected.items():
        assert job["params"][key] == value
    assert "--comment=corr-abc" in job["argv"]
    assert job["argv"][-1] == str(script)

    # Separate-value spelling and --wrap (no script path).
    wrapped = env.run(
        "sbatch",
        "--parsable",
        "--comment",
        "corr space",
        "--job-name",
        "wrapped",
        "--wrap",
        "echo hi",
    )
    assert wrapped.returncode == 0, wrapped.stderr
    wrap_id, _ = _split_parsable(wrapped.stdout)
    wrap_job = env.read_state()["jobs"][str(wrap_id)]
    assert wrap_job["comment"] == "corr space"
    assert wrap_job["name"] == "wrapped"
    assert wrap_job["script_path"] is None
    assert wrap_job["script_body"] == "echo hi"

    # Short options map to the long parameter names.
    short = env.run("sbatch", "--parsable", "-J", "shorty", "-p", "debug", str(script))
    assert short.returncode == 0, short.stderr
    short_id, _ = _split_parsable(short.stdout)
    short_job = env.read_state()["jobs"][str(short_id)]
    assert short_job["name"] == "shorty"
    assert short_job["partition"] == "debug"

    # Non-parsable superset stays Slurm-compatible.
    classic = env.submit(script, parsable=False)
    assert classic.returncode == 0, classic.stderr
    assert classic.stdout.startswith("Submitted batch job ")


def test_sinfo_reports_one_partition_and_reset_clears(fake_slurm_env, fake_slurm_ctl, tmp_path):
    """sinfo emits one partition line; slurmctl reset clears queue and log."""
    env = fake_slurm_env
    sinfo = env.run("sinfo", "--noheader")
    assert sinfo.returncode == 0
    lines = [line for line in sinfo.stdout.splitlines() if line.strip()]
    assert len(lines) == 1
    assert "idle" in lines[0]

    proc = env.submit(_script(tmp_path))
    assert proc.returncode == 0, proc.stderr
    assert env.read_state()["jobs"]

    reset = fake_slurm_ctl("reset")
    assert reset.returncode == 0
    state = env.read_state()
    assert state["jobs"] == {}
    assert state["next_id"] == 1
    reset_entries = [e for e in env.read_log() if e.get("subcommand") == "reset"]
    assert len(reset_entries) == 1


def test_scancel_unknown_job_errors(fake_slurm_env):
    """An unknown bare id is a scancel error, not a silent success."""
    env = fake_slurm_env
    proc = env.run("scancel", "999")
    assert proc.returncode == 1
    assert "Invalid job id" in proc.stderr


def test_squeue_unknown_job_errors_and_legacy_empty_variant(fake_slurm_env):
    """Real squeue rejects an unknown/purged -j id with bounded nonzero stderr."""
    env = fake_slurm_env
    proc = env.run("squeue", "--noheader", "--jobs", "999")
    assert proc.returncode == 1
    assert proc.stdout == ""
    assert "slurm_load_jobs error: Invalid job id specified" in proc.stderr
    entries = [e for e in env.read_log() if e.get("command") == "squeue"]
    assert entries[-1]["exit_code"] == 1
    assert entries[-1]["result"] == "error"

    # Dedicated fixture variant preserves the legacy empty-success behavior.
    env.set_squeue_missing_job_mode("empty")
    legacy = env.run("squeue", "--noheader", "--jobs", "999")
    assert legacy.returncode == 0
    assert legacy.stdout == ""
    assert legacy.stderr == ""


def test_fake_real_quirks_node_suffixes_gres_partition_list_and_pipe(
    fake_slurm_env, tmp_path
):
    """Fake rows model real sinfo/squeue shapes without claiming captures."""
    env = fake_slurm_env
    env.add_partition(
        "gpu",
        nodes=[
            {
                "name": "n1",
                "cpus": 96,
                "memory_mib": 256000,
                "state": "idle%",
                "gpus": 4,
                "gpu_type": "a100",
                "gres": "gpu:a100:4(S:0,2)",
                "features": ["gpu"],
            },
            {
                "name": "n2",
                "cpus": 96,
                "memory_mib": 256000,
                "state": "mixed@",
                "gpus": 4,
                "gpu_type": "a100",
                "gres": "gpu:a100:4(S:0,2)",
                "features": ["gpu"],
            },
            {
                "name": "n3",
                "cpus": 96,
                "memory_mib": 256000,
                "state": "mixed-",
                "gpus": 0,
                "features": ["gpu"],
            },
        ],
        max_time_minutes=60,
    )
    sinfo = env.run(
        "sinfo",
        "-h",
        "-N",
        "-o",
        "%N|%P|%a|%l|%D|%T|%c|%m|%G|%f",
    )
    assert sinfo.returncode == 0, sinfo.stderr
    lines = sinfo.stdout.splitlines()
    assert (
        "n1|gpu|up|01:00:00|1|idle%|96|256000|"
        "gpu:a100:4(S:0,2)|gpu" in lines
    )
    assert (
        "n2|gpu|up|01:00:00|1|mixed@|96|256000|"
        "gpu:a100:4(S:0,2)|gpu" in lines
    )
    assert "n3|gpu|up|01:00:00|1|mixed-|96|256000||gpu" in lines

    submitted = env.submit(
        _script(tmp_path),
        "--partition",
        "gpu,cpu",
        "--job-name",
        "name|with|pipes",
    )
    assert submitted.returncode == 0, submitted.stderr
    queued = env.run("squeue", "-h", "-o", "%i\x1f%T\x1f%P\x1f%j")
    assert queued.returncode == 0, queued.stderr
    fields = queued.stdout.strip().split("\x1f")
    assert len(fields) == 4
    assert fields[1:] == ["PENDING", "gpu,cpu", "name|with|pipes"]


def test_sacct_zoneless_timestamp_mode_optional_fixture(fake_slurm_env):
    """Zoneless mode models site-local Slurm rendering under helper TZ=UTC."""
    env = fake_slurm_env
    env.set_accounting_rows(
        [
            {
                "JobID": "500",
                "State": "COMPLETED",
                "User": "agent",
                "JobName": "computemcp-job-1",
                "Comment": "tok-abc123",
                "Submit": "2026-12-17T11:59:00Z",
                "Start": "2026-12-17T12:00:00Z",
                "End": "2026-12-17T12:10:00Z",
            }
        ]
    )
    utc = env.run("sacct", "-X", "-n", "-P", "-o", "Submit,Start,End")
    assert utc.returncode == 0, utc.stderr
    assert utc.stdout == (
        "2026-12-17T11:59:00Z|2026-12-17T12:00:00Z|2026-12-17T12:10:00Z\n"
    )

    env.set_sacct_timestamp_mode("zoneless")
    local = env.run("sacct", "-X", "-n", "-P", "-o", "Submit,Start,End")
    assert local.returncode == 0, local.stderr
    assert local.stdout == (
        "2026-12-17T11:59:00|2026-12-17T12:00:00|2026-12-17T12:10:00\n"
    )
    as_json = env.run("sacct", "--json")
    payload = json.loads(as_json.stdout)
    assert payload["jobs"][0]["submit"] == "2026-12-17T11:59:00"


def test_sacct_helpformat_and_timedout_support_variants(fake_slurm_env):
    env = fake_slurm_env
    env.set_accounting_rows(
        [
            {
                "JobID": "500",
                "State": "COMPLETED",
                "User": "agent",
                "JobName": "computemcp-job-1",
                "Comment": "tok-abc123",
                "NodeList": "fake-node",
                "TimedOut": "0",
                "DerivedExitCode": "0:0",
                "Reason": "",
            }
        ]
    )
    help_new = env.run("sacct", "--helpformat")
    assert help_new.returncode == 0, help_new.stderr
    assert "TimedOut" in help_new.stdout.split()
    row_new = env.run(
        "sacct", "-X", "-n", "-P", "-j", "500", "-o", "JobID,TimedOut"
    )
    assert row_new.returncode == 0, row_new.stderr
    assert row_new.stdout == "500|0\n"

    env.set_sacct_timed_out_supported(False)
    help_old = env.run("sacct", "--helpformat")
    assert help_old.returncode == 0, help_old.stderr
    assert "TimedOut" not in help_old.stdout.split()
    assert "NodeList" in help_old.stdout.split()
    rejected = env.run(
        "sacct", "-X", "-n", "-P", "-j", "500", "-o", "JobID,TimedOut"
    )
    assert rejected.returncode != 0
    assert "Invalid field requested" in rejected.stderr
    row_old = env.run(
        "sacct",
        "-X",
        "-n",
        "-P",
        "-j",
        "500",
        "-o",
        "JobID,NodeList,DerivedExitCode,Reason",
    )
    assert row_old.returncode == 0, row_old.stderr
    assert row_old.stdout.endswith("|fake-node|0:0|\n")


def test_squeue_jobs_option_reveals_hidden_partition_and_state(
    fake_slurm_env, tmp_path
):
    """Default squeue hides hidden partitions/states; explicit -j sees them."""
    env = fake_slurm_env
    env.add_partition("secret", nodes=[{"name": "n1"}], hidden=True)
    proc = env.submit(
        _script(tmp_path), "--partition", "secret", "--job-name", "hidden"
    )
    assert proc.returncode == 0, proc.stderr
    job_id, _ = _split_parsable(proc.stdout)

    default = env.run("squeue", "--noheader", "--format", "%i|%T")
    assert default.returncode == 0, default.stderr
    assert str(job_id) not in default.stdout
    explicit = env.run(
        "squeue",
        "--noheader",
        "--jobs",
        str(job_id),
        "--all",
        "--states",
        "all",
        "--format",
        "%i|%T",
    )
    assert explicit.returncode == 0, explicit.stderr
    assert f"{job_id}|PENDING" in explicit.stdout

    env.configure(squeue_hidden_states=["SUSPENDED"])
    state = env.read_state()
    state["jobs"][str(job_id)]["state"] = "SUSPENDED"
    env.queue_path.write_text(json.dumps(state), encoding="utf-8")
    hidden_state = env.run("squeue", "--noheader", "--format", "%i|%T")
    assert hidden_state.returncode == 0, hidden_state.stderr
    assert str(job_id) not in hidden_state.stdout
    explicit_state = env.run(
        "squeue",
        "--noheader",
        "--jobs",
        str(job_id),
        "--all",
        "--states",
        "all",
        "--format",
        "%i|%T",
    )
    assert explicit_state.returncode == 0, explicit_state.stderr
    assert f"{job_id}|SUSPENDED" in explicit_state.stdout


def test_sacct_local_flag_scopes_to_local_cluster(fake_slurm_env):
    """--local filters accounting rows to the fake's local cluster."""
    env = fake_slurm_env
    env.set_accounting_rows(
        [
            {
                "JobID": "500",
                "State": "RUNNING",
                "User": "agent",
                "Cluster": env.cluster,
            },
            {
                "JobID": "501",
                "State": "RUNNING",
                "User": "agent",
                "Cluster": "othercluster",
            },
        ]
    )
    local = env.run(
        "sacct",
        "-X",
        "-n",
        "-P",
        "--local",
        "-j",
        "500",
        "-u",
        "agent",
        "--format=JobID,State,Cluster",
    )
    assert local.returncode == 0, local.stderr
    assert local.stdout == "500|RUNNING|%s\n" % env.cluster

    foreign_local = env.run(
        "sacct",
        "-X",
        "-n",
        "-P",
        "--local",
        "-j",
        "501",
        "-u",
        "agent",
        "--format=JobID,State,Cluster",
    )
    assert foreign_local.returncode == 0, foreign_local.stderr
    assert foreign_local.stdout == ""

    explicit = env.run(
        "sacct",
        "-X",
        "-n",
        "-P",
        "--clusters=othercluster",
        "-j",
        "501",
        "-u",
        "agent",
        "--format=JobID,State,Cluster",
    )
    assert explicit.returncode == 0, explicit.stderr
    assert explicit.stdout == "501|RUNNING|othercluster\n"

def test_sinfo_cluster_filter_scopes_configured_partitions(fake_slurm_env):
    env = fake_slurm_env
    env.add_partition(
        "local", nodes=[{"name": "n1"}], cluster=env.cluster
    )
    env.add_partition(
        "remote", nodes=[{"name": "n2"}], cluster="othercluster"
    )
    both = env.run("sinfo", "-h", "-N", "-o", "%N|%P")
    assert both.returncode == 0, both.stderr
    assert "n1|local" in both.stdout
    assert "n2|remote" in both.stdout

    remote = env.run(
        "sinfo", "-h", "-N", "-o", "%N|%P", "--clusters=othercluster"
    )
    assert remote.returncode == 0, remote.stderr
    assert remote.stdout.strip() == "n2|remote"
    missing = env.run(
        "sinfo", "-h", "-N", "-o", "%N|%P", "--clusters=missing"
    )
    assert missing.returncode == 0, missing.stderr
    assert missing.stdout == ""


def test_sinfo_hidden_partition_requires_all_flag(fake_slurm_env):
    """sinfo hides hidden partitions unless -a/--all (or explicit -p) is used."""
    env = fake_slurm_env
    env.add_partition("secret", nodes=[{"name": "n1"}], hidden=True)
    default = env.run("sinfo", "-h", "-N", "-o", "%N|%P")
    assert default.returncode == 0, default.stderr
    assert "secret" not in default.stdout
    all_rows = env.run("sinfo", "-h", "-N", "-a", "-o", "%N|%P")
    assert all_rows.returncode == 0, all_rows.stderr
    assert "n1|secret" in all_rows.stdout
    long_all = env.run("sinfo", "-h", "-N", "--all", "-o", "%N|%P")
    assert long_all.returncode == 0, long_all.stderr
    assert "n1|secret" in long_all.stdout
    explicit = env.run("sinfo", "-h", "-N", "-p", "secret", "-o", "%N|%P")
    assert explicit.returncode == 0, explicit.stderr
    assert "n1|secret" in explicit.stdout
    conflict = env.run(
        "sinfo", "-h", "-N", "-a", "-p", "secret", "-o", "%N|%P"
    )
    assert conflict.returncode == 1
    assert "Conflicting options, -a and -p" in conflict.stderr
    assert conflict.stdout == ""


def test_squeue_all_reveals_hidden_partition_without_jobs_filter(
    fake_slurm_env, tmp_path
):
    env = fake_slurm_env
    env.add_partition("secret", nodes=[{"name": "n1"}], hidden=True)
    script = tmp_path / "hidden.sh"
    script.write_text("#!/bin/bash\ntrue\n", encoding="utf-8")
    proc = env.submit(script, "--partition", "secret", "--job-name", "hidden")
    assert proc.returncode == 0, proc.stderr
    job_id, _ = _split_parsable(proc.stdout)
    default = env.run("squeue", "--noheader", "--format", "%i|%P")
    assert default.returncode == 0, default.stderr
    assert str(job_id) not in default.stdout
    all_rows = env.run(
        "squeue", "--noheader", "--all", "--format", "%i|%P"
    )
    assert all_rows.returncode == 0, all_rows.stderr
    assert f"{job_id}|secret" in all_rows.stdout


def test_sacct_starttime_and_endtime_filter_rows(fake_slurm_env):
    import datetime

    env = fake_slurm_env
    now = datetime.datetime(
        2026, 12, 17, 13, 0, 0, tzinfo=datetime.timezone.utc
    )
    env.set_clock_epoch(now.timestamp())

    def stamp(minutes):
        return (now + datetime.timedelta(minutes=minutes)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

    env.set_accounting_rows(
        [
            {
                "JobID": "700",
                "State": "COMPLETED",
                "User": "agent",
                "Cluster": env.cluster,
                "Submit": stamp(-120),
                "Start": stamp(-115),
                "End": stamp(-90),
            },
            {
                "JobID": "701",
                "State": "COMPLETED",
                "User": "agent",
                "Cluster": env.cluster,
                "Submit": stamp(-65),
                "Start": stamp(-55),
                "End": stamp(-30),
            },
            {
                "JobID": "702",
                "State": "COMPLETED",
                "User": "agent",
                "Cluster": env.cluster,
                "Submit": stamp(15),
                "Start": stamp(25),
                "End": stamp(35),
            },
            {
                "JobID": "703",
                "State": "RUNNING",
                "User": "agent",
                "Cluster": env.cluster,
                "Submit": stamp(-40),
                "Start": stamp(-35),
                "End": "",
            },
        ]
    )
    windowed = env.run(
        "sacct",
        "-X",
        "-n",
        "-P",
        "-u",
        "agent",
        "--starttime=2026-12-17T12:00:00Z",
        "--endtime=2026-12-17T13:00:00Z",
        "--format=JobID,State",
    )
    assert windowed.returncode == 0, windowed.stderr
    assert windowed.stdout.splitlines() == ["701|COMPLETED", "703|RUNNING"]

    relative = env.run(
        "sacct",
        "-X",
        "-n",
        "-P",
        "-u",
        "agent",
        "-S",
        "now-1hours",
        "-E",
        "now",
        "--format=JobID",
    )
    assert relative.returncode == 0, relative.stderr
    assert relative.stdout.splitlines() == ["701", "703"]


def test_sacct_cluster_aliases_union_lists_and_repeats(fake_slurm_env):
    env = fake_slurm_env
    env.set_accounting_rows(
        [
            {
                "JobID": "800",
                "State": "RUNNING",
                "User": "agent",
                "Cluster": "c1",
            },
            {
                "JobID": "801",
                "State": "RUNNING",
                "User": "agent",
                "Cluster": "c2",
            },
            {
                "JobID": "802",
                "State": "RUNNING",
                "User": "agent",
                "Cluster": "c3",
            },
        ]
    )
    cases = (
        ["--clusters=c1,c2"],
        ["--cluster=c1", "-M", "c2"],
        ["-M", "c1,c2", "--clusters=c2"],
    )
    for argv in cases:
        result = env.run(
            "sacct",
            "-X",
            "-n",
            "-P",
            *argv,
            "-u",
            "agent",
            "--format=JobID,Cluster",
        )
        assert result.returncode == 0, (argv, result.stderr)
        assert result.stdout.splitlines() == ["800|c1", "801|c2"], argv


def test_sacctmgr_clusters_plural_normalizes_to_cluster_filter(fake_slurm_env):
    env = fake_slurm_env
    env.add_association("proj", "normal", user="agent", cluster="c1")
    env.add_association("proj", "normal", user="agent", cluster="c2")
    by_option = env.run(
        "sacctmgr",
        "-n",
        "-P",
        "--clusters=c1",
        "show",
        "assoc",
        "where",
        "user=agent",
        "format=Account,Cluster",
    )
    assert by_option.returncode == 0, by_option.stderr
    assert by_option.stdout.splitlines() == ["proj|c1"]
    by_where = env.run(
        "sacctmgr",
        "-n",
        "-P",
        "show",
        "assoc",
        "where",
        "user=agent",
        "clusters=c2",
        "format=Account,Cluster",
    )
    assert by_where.returncode == 0, by_where.stderr
    assert by_where.stdout.splitlines() == ["proj|c2"]


def test_recording_helper_supports_attach_detach_capabilities(tmp_path):
    helper = RecordingSlurmHelper(root=tmp_path / "helper")
    assert {"ATTACH", "DETACH"} <= set(helper.capabilities)
    for op in ("ATTACH", "DETACH"):
        helper.set_result(op, records=[{"op": op.lower()}])
        request = {"request_id": "req-" + op.lower(), "op": op}
        response = helper.handle_json(request)
        assert response["status"] == "ok", response
        assert response["records"] == [{"op": op.lower()}]
        assert response["parser_version"] == (
            "computemcp-provision-" + op.lower() + "-v1"
        )
        proc = helper.run(
            {"request_id": "proc-" + op.lower(), "op": op}
        )
        assert proc.returncode == 0, proc.stderr
        assert json.loads(proc.stdout.decode("utf-8"))["status"] == "ok"


def test_file_barrier_timeout_leaves_no_stale_state_and_rounds_stay_usable(
    tmp_path,
):
    root = tmp_path / "barriers"
    state_path = root / "b" / "state.json"

    with pytest.raises(BarrierTimeout):
        Barrier("b", 2, root=root, timeout=0.05).arrive()

    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["queue"] == []
    assert state["count"] == 0

    # A lone party must not release on the stale entry from the failed round.
    with pytest.raises(BarrierTimeout):
        Barrier("b", 2, root=root, timeout=0.05).arrive()

    # Real parties still rendezvous and the barrier remains reusable.
    for round_index in range(2):
        errors: list[BaseException] = []

        def party() -> None:
            try:
                Barrier("b", 2, root=root, timeout=5.0).arrive()
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=party) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10.0)
            assert not thread.is_alive(), f"round {round_index} hung"
        assert errors == [], f"round {round_index}: {errors!r}"
        state = json.loads(state_path.read_text(encoding="utf-8"))
        assert state["round"] == round_index + 1
        assert state["queue"] == []
        assert state["count"] == 0


def test_file_barrier_prunes_dead_waiter_entry(tmp_path):
    root = tmp_path / "barriers"
    barrier_dir = root / "b"
    barrier_dir.mkdir(parents=True)
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    stale_fifo = barrier_dir / f"fifo-{proc.pid}-1-dead"
    os.mkfifo(stale_fifo, 0o600)
    (barrier_dir / "state.json").write_text(
        json.dumps({"round": 0, "count": 1, "queue": [str(stale_fifo)]}),
        encoding="utf-8",
    )

    with pytest.raises(BarrierTimeout):
        Barrier("b", 2, root=root, timeout=0.05).arrive()

    state = json.loads(
        (barrier_dir / "state.json").read_text(encoding="utf-8")
    )
    assert state["queue"] == []
    assert state["count"] == 0
