# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""End-to-end shell acceptance for writable locks, hidden states and hooks.

Runs the real shipped bundle shell helpers against the stateful fake Slurm and
the fake container runtime in temporary roots.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

import test_environment_deployment as D
import test_provision_shell as P


def _inspect_request(kind: str):
    return {
        "protocol_version": 1,
        "request_id": "inspect-" + kind,
        "op": "INSPECT",
        "kind": kind,
        "filters": {
            "partition": None,
            "queue": None,
            "managed_job_id": None,
            "scheduler_id": None,
        },
        "timeout_s": 5,
        "max_output_bytes": 10000,
    }


def _make_stubs(tmp_path):
    """Build provision shell stubs while ignoring any active fake-Slurm PATH."""
    original = os.environ.get("PATH", "")
    cleaned = os.pathsep.join(
        entry
        for entry in original.split(os.pathsep)
        if "fake-slurm" not in entry
    )
    os.environ["PATH"] = cleaned
    try:
        stub_root = tmp_path / "stubs"
        stub_root.mkdir()
        stubs = P._Stubs(stub_root)
    finally:
        os.environ["PATH"] = original
    P._stubs_instance = stubs
    return stubs


def test_prepare_configure_lock_contention_and_direct_start_holder_lifetime(
    tmp_path,
):
    path, config, target = D._load(tmp_path)
    plan = D._plan(config, queue="q1")
    tools = D._make_tools(tmp_path)
    env, settings, state_dir = D._env_for(
        target, plan, tmp_path, tools, job_id="lock-live"
    )
    prepared = D._prepare(env, tmp_path, "lock-live")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = D._settings_path_from(prepared)
    layout = D.environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    lock_path = Path(str(writable) + ".lock")
    fresh_root = tmp_path / "fresh-homes"
    blocked_env, _settings, _ = D._env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="lock-other",
        extra={"COMPUTEMCP_LOCK_WAIT_SECONDS": "1"},
    )

    # A held writable lock blocks both prepare and configure before any fresh
    # host-home mutation.
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            blocked = D._prepare(blocked_env, tmp_path, "lock-other")
            assert blocked.returncode == 75, (
                blocked.returncode,
                blocked.stderr,
            )
            assert "is busy" in blocked.stderr
            configured = subprocess.run(
                [
                    "bash",
                    "-c",
                    (
                        f"source {shlex.quote(str(settings_file))}; "
                        f"export COMPUTEMCP_HOST_HOME={shlex.quote(str(fresh_root))}; "
                        "export COMPUTEMCP_LOCK_WAIT_SECONDS=1; "
                        f"exec bash {shlex.quote(str(D.CONTAINER))} configure"
                    ),
                ],
                capture_output=True,
                text=True,
                timeout=60,
                env=env,
                cwd=tmp_path,
            )
            assert configured.returncode == 75, (
                configured.returncode,
                configured.stderr,
            )
            assert "is busy" in configured.stderr
            assert not fresh_root.exists(), list(fresh_root.rglob("*"))
        finally:
            fcntl.flock(held.fileno(), fcntl.LOCK_UN)

    # A direct container start keeps the lock via a detached holder until the
    # runtime exits.
    started = D._start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    holder = state_dir / "writable-lock.holder.pid"
    try:
        assert holder.is_file(), list(state_dir.iterdir())
        with lock_path.open("a+") as probe:
            with pytest.raises(BlockingIOError):
                fcntl.flock(
                    probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB
                )
        second_prepare = D._prepare(blocked_env, tmp_path, "lock-other")
        assert second_prepare.returncode == 75, second_prepare.stderr
        second_start = D._start_container(settings_file, env, tmp_path)
        assert second_start.returncode == 75, (
            second_start.returncode,
            second_start.stderr,
        )
        assert (
            "is busy: readers are active or a writer marker is present."
            in second_start.stderr
        )

        banner_pid = int((state_dir / "runtime" / "banner.pid").read_text())
        os.kill(banner_pid, signal.SIGTERM)
        deadline = time.monotonic() + 8.0
        released = False
        while time.monotonic() < deadline:
            with lock_path.open("a+") as check:
                try:
                    fcntl.flock(
                        check.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB
                    )
                except BlockingIOError:
                    time.sleep(0.1)
                else:
                    fcntl.flock(check.fileno(), fcntl.LOCK_UN)
                    released = True
                    break
        assert released, "holder did not release the lock after runtime exit"
        for _ in range(50):
            if not holder.exists():
                break
            time.sleep(0.1)
        assert not holder.exists()
    finally:
        D._kill_banner(state_dir)


def test_fake_slurm_hidden_state_and_partition_visibility_through_helper(
    fake_slurm_env, tmp_path
):
    env = fake_slurm_env
    env.add_partition("secret", nodes=[{"name": "n1"}], hidden=True)
    env.add_partition("main", nodes=[{"name": "n2"}])
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/bash\ntrue\n", encoding="utf-8")

    hidden = env.submit(
        script, "--partition", "secret", "--job-name", "hidden"
    )
    assert hidden.returncode == 0, hidden.stderr
    hidden_id = hidden.stdout.strip().split(";", 1)[0]
    visible = env.submit(
        script, "--partition", "main", "--job-name", "visible"
    )
    assert visible.returncode == 0, visible.stderr
    visible_id = visible.stdout.strip().split(";", 1)[0]

    env.configure(squeue_hidden_states=["SUSPENDED"])
    state = env.read_state()
    for job_id in (hidden_id, visible_id):
        state["jobs"][str(job_id)]["state"] = "SUSPENDED"
    env.queue_path.write_text(json.dumps(state), encoding="utf-8")

    default = env.run("squeue", "--noheader", "--format", "%i|%T")
    assert default.returncode == 0, default.stderr
    assert hidden_id not in default.stdout
    assert visible_id not in default.stdout

    all_rows = env.run(
        "squeue", "--noheader", "--all", "--format", "%i|%T"
    )
    assert all_rows.returncode == 0, all_rows.stderr
    assert f"{hidden_id}|SUSPENDED" in all_rows.stdout
    assert f"{visible_id}|SUSPENDED" in all_rows.stdout

    states_all = env.run(
        "squeue", "--noheader", "--states=all", "--format", "%i|%T"
    )
    assert states_all.returncode == 0, states_all.stderr
    assert f"{visible_id}|SUSPENDED" in states_all.stdout
    assert hidden_id not in states_all.stdout

    by_job = env.run(
        "squeue",
        "--noheader",
        "--jobs",
        str(hidden_id),
        "--format",
        "%i|%T",
    )
    assert by_job.returncode == 0, by_job.stderr
    assert f"{hidden_id}|SUSPENDED" in by_job.stdout

    # The shipped helper asks for hidden rows (sinfo -a, squeue --all).
    tools = tmp_path / "wrapped-tools"
    tools.mkdir()
    exports = "\n".join(
        (
            f"export FAKE_SLURM_STATE={shlex.quote(str(env.state_dir))}",
            f"export FAKE_SLURM_LOG={shlex.quote(str(env.log_path))}",
            f"export FAKE_SLURM_CLUSTER={shlex.quote(env.cluster)}",
            f"export FAKE_SLURM_CONFIG={shlex.quote(str(env.config_path))}",
        )
    )
    for name in ("sinfo", "squeue"):
        wrapper = tools / name
        wrapper.write_text(
            "#!/bin/sh\n"
            + exports
            + f"\nexec {shlex.quote(sys.executable)} "
            + f"{shlex.quote(str(env.module_path))} {name} \"$@\"\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o755)

    partitions = D._helper_run(
        D.BUNDLE_DIR, tools, _inspect_request("partitions")
    )
    assert partitions["status"] == "ok", partitions
    assert [
        row["partition"] for row in partitions["records"]
    ] == ["secret", "main"] or set(
        row["partition"] for row in partitions["records"]
    ) == {"secret", "main"}

    jobs = D._helper_run(D.BUNDLE_DIR, tools, _inspect_request("jobs"))
    assert jobs["status"] == "ok", jobs
    found = {str(row["scheduler_id"]) for row in jobs["records"]}
    assert {hidden_id, visible_id} <= found


@pytest.mark.parametrize(
    "native",
    ["CANCELLED+", "CANCELED+", "CANCELLED by 1000"],
)
def test_provision_terminal_state_variants_observe_cancel_and_resubmit(
    tmp_path, fake_slurm_env, native
):
    stubs = _make_stubs(tmp_path)
    suffix = re.sub(r"[^A-Za-z0-9]", "", native).lower()
    system = f"term{suffix}"
    try:
        workdir, storage, env = P._fake_env(
            tmp_path,
            stubs,
            fake_slurm_env,
            system,
            job_id="tn",
            extra={"COMPUTEMCP_WAIT_SECONDS": "1"},
        )
        jobdir = P._job_dir(storage, system, "tn")
        submit = P._run_provision(env, workdir, "submit", "tn")
        assert submit.returncode == 0, submit.stderr
        slurm_id = (jobdir / "jobid").read_text().strip()
        queue = json.loads(
            fake_slurm_env.queue_path.read_text(encoding="utf-8")
        )
        queue["jobs"][slurm_id]["state"] = native
        fake_slurm_env.queue_path.write_text(
            json.dumps(queue), encoding="utf-8"
        )

        observed = P._run_provision(env, workdir, "observe", "tn")
        assert observed.returncode == 0, observed.stderr
        assert "STATE terminal" in observed.stdout, observed.stdout
        assert "STATE starting" not in observed.stdout, observed.stdout

        scancel_before = len(
            [
                r
                for r in P._fake_records(fake_slurm_env)
                if r["command"] == "scancel"
            ]
        )
        cancel = P._run_provision(env, workdir, "cancel", "tn")
        assert cancel.returncode == 0, cancel.stderr
        assert (
            len(
                [
                    r
                    for r in P._fake_records(fake_slurm_env)
                    if r["command"] == "scancel"
                ]
            )
            == scancel_before
        )

        sbatch_before = len(
            [
                r
                for r in P._fake_records(fake_slurm_env)
                if r["command"] == "sbatch"
            ]
        )
        resubmit = P._run_provision(env, workdir, "provision", "tn")
        assert "cannot be reused" not in resubmit.stderr, resubmit.stderr
        assert "Submitted job" in resubmit.stderr, resubmit.stderr
        assert (
            len(
                [
                    r
                    for r in P._fake_records(fake_slurm_env)
                    if r["command"] == "sbatch"
                ]
            )
            == sbatch_before + 1
        )
    finally:
        P._cleanup()


def test_provision_sacct_scopes_user_and_multi_row_binding(
    tmp_path, fake_slurm_env
):
    import pwd

    stubs = _make_stubs(tmp_path)
    try:
        workdir, storage, env = P._fake_env(
            tmp_path,
            stubs,
            fake_slurm_env,
            "dupsacct",
            job_id="dup",
            extra={"COMPUTEMCP_WAIT_SECONDS": "1"},
        )
        jobdir = P._job_dir(storage, "dupsacct", "dup")
        submit = P._run_provision(env, workdir, "submit", "dup")
        assert submit.returncode == 0, submit.stderr
        slurm_id = (jobdir / "jobid").read_text().strip()
        token = (jobdir / "job_name_token").read_text().strip()
        expected_job_name = "computemcp-" + token
        started = fake_slurm_env.run("slurmctl", "start-job", slurm_id)
        assert started.returncode == 0, started.stderr
        fake_slurm_env.set_command_behavior(
            "squeue", mode="raw", stdout="", stderr="", exit_code=0
        )
        user = pwd.getpwuid(os.getuid()).pw_name
        cluster = (
            (jobdir / "cluster").read_text().strip()
            or fake_slurm_env.cluster
        )
        fake_slurm_env.configure(
            accounting_rows=[
                {
                    "JobID": slurm_id,
                    "State": "RUNNING",
                    "Cluster": cluster,
                    "User": user,
                    "JobName": expected_job_name,
                },
                {
                    "JobID": slurm_id,
                    "State": "COMPLETED",
                    "Cluster": cluster,
                    "User": user,
                    "JobName": "computemcp-job-deadbeef",
                },
                {
                    "JobID": slurm_id,
                    "State": "COMPLETED",
                    "Cluster": cluster,
                    "User": "somebody-else",
                    "JobName": expected_job_name,
                },
            ]
        )
        observed = P._run_provision(env, workdir, "observe", "dup")
        assert observed.returncode == 0, observed.stderr
        assert "STATE unavailable" in observed.stdout, observed.stdout
        assert "STATE terminal" not in observed.stdout, observed.stdout
        sacct_records = [
            r
            for r in P._fake_records(fake_slurm_env)
            if r["command"] == "sacct"
        ]
        assert any(
            "-u" in r["argv"] and user in r["argv"] for r in sacct_records
        ), sacct_records
    finally:
        P._cleanup()


def test_job_script_recovers_home_and_user_before_compute_hook(tmp_path):
    import pwd

    entry = pwd.getpwuid(os.getuid())
    state = tmp_path / "state"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    container = bundle / "computemcp-container.sh"
    container.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    container.chmod(0o755)
    marker = tmp_path / "compute-hook-marker"
    hook = (
        "module() { printf '%s|%s|%s\\n' \"$HOME\" \"$USER\" \"$*\" "
        f">> {shlex.quote(str(marker))}; }}\n"
        "module load apptainer"
    )
    settings = tmp_path / "settings"
    settings.write_text(
        "\n".join(
            [
                f"export COMPUTEMCP_STATE_DIR={P._shell_quote(str(state))}",
                f"export COMPUTEMCP_BUNDLE_DIR={P._shell_quote(str(bundle))}",
                "export COMPUTEMCP_DEPLOYMENT_ID='site/queues/q1/environments/dev'",
                f"export COMPUTEMCP_COMPUTE_PROVISION_ENV={P._shell_quote(hook)}",
                "export COMPUTEMCP_JOB_ID='hookjob'",
                "export COMPUTEMCP_ROOT_MODE='clean'",
                "export COMPUTEMCP_CONTAINER_RUNTIME='apptainer'",
                "export COMPUTEMCP_HOST_HOME="
                + P._shell_quote(str(tmp_path / "home")),
                "export COMPUTEMCP_CONTAINER_PORT=2222",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = {"PATH": "/usr/bin:/bin", "SLURM_JOB_ID": "9101"}
    result = subprocess.run(
        ["bash", str(P.JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, result.stdout
    assert "unbound variable" not in result.stderr, result.stderr
    assert marker.exists(), result.stderr
    assert marker.read_text(encoding="utf-8").splitlines() == [
        f"{entry.pw_dir}|{entry.pw_name}|load apptainer"
    ]


def test_managed_fakeroot_login_prepare_deferred_and_compute_wait_serializes(
    tmp_path,
):
    path, config, target = D._load(tmp_path)
    plan = D._plan(config, queue="q1")
    tools = D._make_tools(tmp_path)
    layout = D.environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    writable.parent.mkdir(parents=True, exist_ok=True)
    lock_path = Path(str(writable) + ".lock")
    home = Path(layout.private_home)
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        for index in range(3):
            job_id = f"managed-wait-{index}"
            env, _settings, state = D._env_for(
                target,
                plan,
                tmp_path,
                tools,
                job_id=job_id,
                extra={"COMPUTEMCP_DEFER_APPTAINER_WRITABLE": "1"},
            )
            prepared = D._prepare(env, tmp_path, job_id)
            assert prepared.returncode == 0, prepared.stderr
            assert (state / "writable-deferred").is_file()
            assert not writable.exists(), "login prepare mutated writable sandbox"
            assert not home.exists(), "login prepare mutated host home"
        fcntl.flock(held.fileno(), fcntl.LOCK_UN)

    writable.mkdir(parents=True, exist_ok=True)
    counter = tmp_path / "writer-counter"
    counter.write_text("0 0", encoding="utf-8")
    events = tmp_path / "writer-events.log"
    procs = []
    for index in range(3):
        root = tmp_path / f"compute-{index}"
        root.mkdir()
        env = D._writer_contention_env(
            root,
            job_id=f"compute-{index}",
            writable=writable,
            counter=counter,
            events=events,
        )
        procs.append(
            subprocess.Popen(
                ["bash", str(D.JOB)],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        )
    results = [proc.communicate(timeout=30) for proc in procs]
    assert [proc.returncode for proc in procs] == [0, 0, 0], results
    assert all("remained busy" not in stderr for _out, stderr in results)
    assert any(
        "Writable sandbox" in stderr and "waiting" in stderr
        for _out, stderr in results
    )
    cur, peak = map(int, counter.read_text(encoding="utf-8").split())
    assert cur == 0
    assert peak == 1
