# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live workflow tests against the real gateway, Slurm, SSH route and container.

These tests only run when COMPUTEMCP_LIVE_CI=1 and the stack was provisioned by
scripts/ci/live_stack/provision.sh. They use the public HTTP API and the real
bundle/mux/relay path; no test doubles are installed.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import secrets
import shlex
import subprocess
import time
import tomllib
import uuid
from pathlib import Path

import aiohttp
import pytest

from compute_mcp.config import append_client, append_token_hash
from live_helpers import (
    LiveHttp,
    LiveStack,
    cancel_all_active_jobs,
    cancel_job,
    check_session_foreground_completion,
    connect_target,
    ensure_route,
    exec_in_job,
    exec_in_target,
    file_download,
    file_params,
    file_read,
    file_read_base64,
    file_upload,
    file_write,
    gatewayctl_ok,
    job_logs,
    job_status,
    make_tar,
    require_ok,
    run_pty,
    slurm_inspect,
    submit_private_body,
    upload_tar,
    wait_accounting_terminal,
    wait_job_ready,
    wait_job_terminal,
)

pytestmark = pytest.mark.live


def _job_id(payload: dict) -> str:
    job_id = payload.get("job_id")
    if not job_id and isinstance(payload.get("job"), dict):
        job_id = payload["job"].get("job_id")
    assert isinstance(job_id, str) and job_id.startswith("job-"), payload
    return job_id


def _podman(*args: str) -> str:
    return subprocess.run(
        ["podman", *args], check=True, capture_output=True, text=True
    ).stdout.strip()


async def test_health_auth_route_and_slurm_capabilities(
    ctx: LiveStack, http: LiveHttp
) -> None:
    health = await http.request("GET", "/v1/health")
    assert health.status == 200
    assert health.json()["status"] == "ok"

    unauthorized = await http.request("GET", "/v1/targets")
    assert unauthorized.status == 401
    bad_token = await http.request(
        "GET", "/v1/targets", token="wrong-live-token"
    )
    assert bad_token.status == 401

    first = await ensure_route(ctx, http, "live")
    assert first.get("active_route") == "cmcp-live-route"
    # Route-only Slurm open does not provision a container.
    assert first.get("provisioned_endpoint") is None
    # Route open is idempotent.
    second = require_ok(
        await http.request(
            "POST", "/v1/targets/live/open", token=ctx.token("live"), json_body={}
        ),
        "second target open",
    )
    assert second.get("state") == "connected"

    targets = require_ok(
        await http.request("GET", "/v1/targets", token=ctx.token("live")),
        "target list",
    )
    live = [item for item in targets["targets"] if item.get("name") == "live"]
    assert len(live) == 1
    assert live[0]["state"] == "connected"

    status = require_ok(
        await http.request("GET", "/v1/targets/live", token=ctx.token("live")),
        "target status",
    )
    assert status["state"] == "connected"
    assert status["sharing"] == "exclusive"
    assert status["job_transport"] == "mux"
    assert any("CPUs=2" in item for item in status.get("node_info", []))
    caps = status.get("slurm_capabilities")
    assert isinstance(caps, dict), status
    assert caps.get("environment_support") is True, caps
    assert caps.get("shared_queue") == "cpu"
    profile = caps["queue_profiles"]["cpu"]
    assert profile["partition"] == "cpu"
    assert "ubuntu" in profile["environments"]
    assert profile["max_cpus_per_node"] == 2
    assert profile["environments"]["ubuntu"]["gpus_per_node"] == 0
    assert {"inspect", "preview", "submit", "test", "shared_create"} <= set(
        caps["operations"]
    )

    # A read-only client can inspect but cannot submit.
    denied = await http.request(
        "POST",
        "/v1/targets/live/sbatch",
        token=ctx.token("viewer"),
        json_body=submit_private_body(f"viewer-{uuid.uuid4().hex}"),
    )
    assert denied.status in (403, 404, 409), denied.text
    assert denied.json().get("code") in {
        "operation_denied",
        "not_found",
        "queue_quota_exceeded",
        "job_limit_exceeded",
    }


async def test_private_job_preview_lifecycle_exec_files_pty_detach_cancel(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")

    for cpus, expected_status, expected_cpus in ((1, 200, 1), (2, 200, 2), (3, 422, None)):
        preview = await http.request(
            "POST",
            "/v1/targets/live/preview",
            token=token,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu",
                "overrides": {"cpus-per-node": cpus},
            },
        )
        assert preview.status == expected_status, preview.text
        if expected_status == 200:
            plan = preview.json()
            assert plan["resources"]["cpus"] == expected_cpus
            assert plan["resources"]["gpus"] == 0
            assert plan["resources"]["nodes"] == 1
            assert plan["queue"] == "cpu"
            planned = plan.get("planned") or plan.get("effective_plan") or {}
            assert planned.get("environment") == "ubuntu", plan
            argv = " ".join(
                plan.get("rendered", {}).get("sbatch_argv", [])
                or plan.get("sbatch_args", [])
            )
            assert "gres" not in argv and "gpu" not in argv
        else:
            assert preview.json().get("code") == "plan_invalid"

    gpu_denied = await http.request(
        "POST",
        "/v1/targets/live/preview",
        token=token,
        json_body={
            "queue": "cpu",
            "environment": "ubuntu",
            "overrides": {"gpus-per-node": 1},
        },
    )
    assert gpu_denied.status == 422, gpu_denied.text

    request_id = f"live-private-{uuid.uuid4().hex}"
    body = submit_private_body(request_id, overrides={"cpus-per-node": 1})
    submitted = require_ok(
        await http.request(
            "POST", "/v1/targets/live/sbatch", token=token, json_body=body, timeout=540.0
        ),
        "private submit",
    )
    job_id = _job_id(submitted)
    assert submitted["state"] in {"pending", "starting", "ready", "submitting"}

    # Idempotent replay returns the exact job, and a changed intent conflicts.
    replay = require_ok(
        await http.request(
            "POST", "/v1/targets/live/sbatch", token=token, json_body=body
        ),
        "private replay",
    )
    assert _job_id(replay) == job_id
    conflict = await http.request(
        "POST",
        "/v1/targets/live/sbatch",
        token=token,
        json_body=submit_private_body(
            request_id, overrides={"cpus-per-node": 2}
        ),
    )
    assert conflict.status == 409
    assert conflict.json()["code"] == "request_id_conflict"

    job = await wait_job_ready(http, token, job_id, timeout=540.0)
    assert job["state"] == "ready", job
    assert job["job_id"] == job_id
    assert str(job["slurm_job_id"]).isdigit()
    assert job["queue"] == "cpu"
    assert job["environment"] == "ubuntu"
    assert job["partition"] == "cpu"
    assert job["deployment_id"] == "live/queues/cpu/environments/ubuntu"
    assert job["resources"]["cpus"] == 1
    assert job["resources"]["gpus"] == 0
    assert job["scheduler_running"] is True
    assert job["endpoint_published"] is True
    assert job["node"]

    settings_path = (
        ctx.storage / "live" / "state" / "jobs" / job_id / "srun-live.settings"
    )
    assert settings_path.is_file(), settings_path
    settings_text = settings_path.read_text(encoding="utf-8")
    runtime_line = [
        line
        for line in settings_text.splitlines()
        if line.startswith("export COMPUTEMCP_CONTAINER_RUNTIME=")
    ]
    assert runtime_line, settings_text
    assert ctx.runtime in runtime_line[0]
    assert "COMPUTEMCP_ENVIRONMENT=ubuntu" in settings_text

    identity = await exec_in_job(
        http,
        token,
        job_id,
        "printf 'user=%s uid=%s\\n' \"$(id -un)\" \"$(id -u)\"; "
        "grep -E '^(ID|VERSION_ID)=' /etc/os-release; "
        "test -x /usr/bin/apt-get && echo apt-ok; "
        "test -e /usr/local/bin/computemcp-entrypoint && echo docker-entrypoint || true; "
        "test -e /etc/computemcp/runtime-contract && echo apptainer-contract || true",
        cwd="/home/ubuntu",
        env={"COMPUTEMCP_LIVE_TEST": "live-value"},
    )
    assert identity["exit_status"] == 0, identity
    stdout = identity["stdout"]
    if ctx.runtime == "apptainer":
        # Root-mapped fakeroot logs in/executes as UID 0 (root).
        assert "user=root" in stdout
        assert "uid=0" in stdout
        assert "user=ubuntu" not in stdout
    else:
        assert "user=ubuntu" in stdout
        assert "user=root" not in stdout
        uid_line = [line for line in stdout.splitlines() if line.startswith("user=")]
        assert uid_line, stdout
        assert "uid=0 " not in uid_line[0] + " "
    assert "ID=ubuntu" in stdout
    assert 'VERSION_ID="24.04"' in stdout
    assert "apt-ok" in stdout
    if ctx.runtime != "apptainer":
        assert "docker-entrypoint" in stdout
        assert "apptainer-contract" not in stdout
    else:
        assert "apptainer-contract" in stdout
        assert "docker-entrypoint" not in stdout

    if ctx.runtime == "podman":
        # In a scope of its own the container would escape the limits of the job.
        names = _podman("ps", "--format", "{{.Names}}").split()
        (name,) = [name for name in names if name.endswith(job_id)]
        pid = _podman("container", "inspect", "--format", "{{.State.Pid}}", name)
        cgroup = Path(f"/proc/{pid}/cgroup").read_text(encoding="utf-8")
        assert "/podman-" not in cgroup, cgroup

    env_probe = await exec_in_job(
        http,
        token,
        job_id,
        "test \"$COMPUTEMCP_LIVE_TEST\" = live-value && pwd && cat",
        cwd="/home/ubuntu",
        env={"COMPUTEMCP_LIVE_TEST": "live-value"},
        stdin="stdin-payload\n",
    )
    assert env_probe["exit_status"] == 0, env_probe
    assert "/home/ubuntu" in env_probe["stdout"]
    assert "stdin-payload" in env_probe["stdout"]

    status = await job_status(http, token, job_id)
    assert status["authenticated_ready"] is True, status

    # File API: mkdir/write/read/stat/list/chmod/rename/remove, upload and tar.
    base_dir = "/home/ubuntu/cmcp-live-files"
    require_ok(
        await http.request(
            "POST",
            "/v1/files/mkdir",
            token=token,
            params=file_params(job_id),
            json_body={"path": base_dir},
        ),
        "mkdir",
    )
    file_path = f"{base_dir}/hello.txt"
    await file_write(http, token, job_id, file_path, "hello-live\n")
    read_back = await file_read(http, token, job_id, file_path)
    assert read_back["content"] == "hello-live\n"
    stat = require_ok(
        await http.request(
            "GET",
            "/v1/files/stat",
            token=token,
            params=file_params(job_id, path=file_path),
        ),
        "stat",
    )
    assert stat["type"] == "file"
    listing = require_ok(
        await http.request(
            "GET",
            "/v1/files/list",
            token=token,
            params=file_params(job_id, path=base_dir),
        ),
        "list",
    )
    assert any(entry["name"] == "hello.txt" for entry in listing["entries"])
    require_ok(
        await http.request(
            "POST",
            "/v1/files/chmod",
            token=token,
            params=file_params(job_id),
            json_body={"path": file_path, "mode": "640"},
        ),
        "chmod",
    )
    renamed_path = f"{base_dir}/renamed.txt"
    require_ok(
        await http.request(
            "POST",
            "/v1/files/rename",
            token=token,
            params=file_params(job_id),
            json_body={"source": file_path, "destination": renamed_path},
        ),
        "rename",
    )
    assert (await file_read(http, token, job_id, renamed_path))["content"] == "hello-live\n"
    require_ok(
        await http.request(
            "POST",
            "/v1/files/remove",
            token=token,
            params=file_params(job_id),
            json_body={"path": renamed_path},
        ),
        "remove",
    )

    uploaded = b"binary-\x00\xff-upload"
    upload = await file_upload(
        http, token, job_id, f"{base_dir}/binary.dat", uploaded
    )
    assert upload["written"] == len(uploaded)
    assert await file_read_base64(http, token, job_id, f"{base_dir}/binary.dat") == uploaded
    append = await file_upload(
        http,
        token,
        job_id,
        f"{base_dir}/binary.dat",
        b"+tail",
        append=True,
        parents=False,
    )
    assert append["written"] == len(b"+tail")
    assert await file_download(http, token, job_id, f"{base_dir}/binary.dat") == uploaded + b"+tail"

    tar_dir = "/home/ubuntu/cmcp-live-tar"
    archive = make_tar({"tree/a.txt": b"tar-a\n", "tree/b.bin": b"\x00tar-b"})
    tar_result = await upload_tar(http, token, job_id, tar_dir, archive)
    assert tar_result["bytes"] == len(archive)
    assert tar_result["members"] >= 2
    assert (await file_read_base64(http, token, job_id, f"{tar_dir}/tree/a.txt")) == b"tar-a\n"
    assert (await file_read_base64(http, token, job_id, f"{tar_dir}/tree/b.bin")) == b"\x00tar-b"

    await run_pty(
        http, token, job_id, "printf 'PTY_TOKEN_%s\\n' 4242\n", "PTY_TOKEN_4242"
    )
    await check_session_foreground_completion(
        http, token, job_id, expected_bash=True
    )

    detached = require_ok(
        await http.request(
            "POST", f"/v1/jobs/{job_id}/detach", token=token, json_body={}
        ),
        "detach",
    )
    assert detached.get("detached") is True
    assert detached.get("state") == "ready"
    reattached = await exec_in_job(http, token, job_id, "echo reattached-ok")
    assert reattached["exit_status"] == 0
    assert "reattached-ok" in reattached["stdout"]
    after_reattach = await job_status(http, token, job_id)
    assert after_reattach["detached"] is False
    assert after_reattach["slurm_job_id"] == job["slurm_job_id"]

    # Inspection, diagnose, accounting fail-closed shape and test-only.
    partitions = await slurm_inspect(
        http, token, {"operation": "partitions", "queue": "cpu"}
    )
    assert partitions["unavailable"] is False, partitions
    cpu_rows = [row for row in partitions["rows"] if row.get("partition") == "cpu"]
    assert len(cpu_rows) == 1, partitions
    assert cpu_rows[0]["total_cpus"] == 2
    assert cpu_rows[0]["total_memory_mib"] == 2048
    assert cpu_rows[0]["queues"] == ["cpu"]

    jobs_page = await slurm_inspect(http, token, {"operation": "jobs", "queue": "cpu"})
    assert jobs_page["unavailable"] is False, jobs_page
    managed_rows = [
        row
        for row in jobs_page["rows"]
        if row.get("managed_job_id") == job_id
    ]
    assert len(managed_rows) == 1, jobs_page
    assert managed_rows[0]["partition"] == "cpu"
    assert str(managed_rows[0]["scheduler_id"]) == str(job["slurm_job_id"])

    diagnose_page = await slurm_inspect(
        http, token, {"operation": "diagnose", "job_id": job_id}
    )
    assert diagnose_page["unavailable"] is False, diagnose_page
    assert diagnose_page.get("state") in {
        None,
        "PENDING",
        "RUNNING",
        "CONFIGURING",
        "COMPLETING",
    } or diagnose_page.get("reason") is not None

    diagnose = require_ok(
        await http.request(
            "POST",
            f"/v1/jobs/{job_id}/diagnose",
            token=token,
            json_body={},
        ),
        "job diagnose",
    )
    assert "state" in diagnose
    assert diagnostic_is_inactive(diagnose) is False

    accounting_page = await slurm_inspect(
        http, token, {"operation": "accounting", "job_id": job_id}
    )
    # Real MariaDB + slurmdbd accounting is configured.  While the job is
    # running the active row may not have appeared yet, but any returned row
    # must bind to this exact managed job/scheduler id; terminal accounting is
    # verified after cancellation below.
    assert "unavailable" in accounting_page
    if accounting_page.get("unavailable") is False:
        for row in accounting_page.get("rows") or []:
            assert row.get("managed_job_id") == job_id, accounting_page
            assert str(row.get("scheduler_id")) == str(job["slurm_job_id"])

    test_only = require_ok(
        await http.request(
            "POST",
            "/v1/targets/live/sbatch-test",
            token=token,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu",
                "walltime": "00:05:00",
                "overrides": {"cpus-per-node": 1},
            },
            timeout=90.0,
        ),
        "sbatch-test",
    )
    assert test_only["status"] == "passed", test_only
    assert test_only["submitted"] is False
    assert test_only["resources_allocated"] is False
    assert test_only["authorization_guaranteed"] is False
    assert "job_id" not in test_only
    too_many = await http.request(
        "POST",
        "/v1/targets/live/sbatch-test",
        token=token,
        json_body={
            "queue": "cpu",
            "environment": "ubuntu",
            "overrides": {"cpus-per-node": 3},
        },
    )
    assert too_many.status == 422, too_many.text

    # A different client must get the same not-found answer for a private job
    # as for an unknown id.
    foreign = await http.request(
        "GET", f"/v1/jobs/{job_id}", token=ctx.token("live2")
    )
    missing = await http.request(
        "GET", "/v1/jobs/job-" + "0" * 32, token=ctx.token("live2")
    )
    assert foreign.status == missing.status == 404

    cancelled = require_ok(
        await http.request(
            "POST", f"/v1/jobs/{job_id}/cancel", token=token, json_body={}
        ),
        "cancel",
    )
    assert cancelled["state"] in {"stopping", "terminal"}
    assert cancelled["job_id"] == job_id
    terminal = await wait_job_terminal(http, token, job_id)
    assert terminal["state"] == "terminal"
    accounting = await wait_accounting_terminal(http, token, job_id)
    assert accounting["scheduler_id"] == str(job["slurm_job_id"])
    assert accounting["state"].upper().startswith("CANCELLED")


def diagnostic_is_inactive(payload: dict) -> bool:
    """Whether a diagnose projection reports the job as terminal/unavailable."""
    state = str(payload.get("state") or "").upper()
    return state in {"CANCELLED", "CANCELED", "COMPLETED", "FAILED", "TIMEOUT"}


async def test_direct_non_slurm_target_route_host_key_and_persisted_home(
    ctx: LiveStack, http: LiveHttp
) -> None:
    token = ctx.token("live")
    marker = f"direct-status-{uuid.uuid4().hex}"
    stopped = False
    pre_connect_config = tomllib.loads(
        ctx.config_file.read_text(encoding="utf-8")
    )
    pre_connect_direct = pre_connect_config["targets"]["direct"]
    assert pre_connect_direct.get("route_host_key_sha256", "").startswith(
        "SHA256:"
    )
    if ctx.host_key_mode == "secured":
        assert pre_connect_direct.get("host_key_check") == "accept-new"
        assert "host_key_sha256" not in pre_connect_direct
    else:
        assert pre_connect_direct.get("host_key_check") == "off"
        assert "host_key_sha256" not in pre_connect_direct
    try:
        await connect_target(ctx, http, "live", "direct")
        status = require_ok(
            await http.request("GET", "/v1/targets/direct", token=token),
            "direct target status",
        )
        assert status["state"] == "connected"
        assert status.get("active_route") == "cmcp-live-route"
        assert status.get("sharing") == "exclusive"
        assert any("non-Slurm direct target" in item for item in status.get("node_info", []))

        identity = await exec_in_target(
            http,
            token,
            "direct",
            "printf 'user=%s uid=%s\\n' \"$(id -un)\" \"$(id -u)\"; "
            "if command -v sbatch >/dev/null 2>&1; then echo direct-has-slurm; "
            "else echo direct-no-slurm; fi; echo direct-echo-ok",
            cwd="/home/ubuntu",
        )
        assert identity["exit_status"] == 0, identity
        assert "direct-echo-ok" in identity["stdout"]
        assert "direct-no-slurm" in identity["stdout"]
        if ctx.runtime == "apptainer":
            assert "user=root uid=0" in identity["stdout"]
        else:
            assert "user=ubuntu" in identity["stdout"]
            assert "user=root" not in identity["stdout"]
        if ctx.runtime != "apptainer":
            limits = await exec_in_target(
                http,
                token,
                "direct",
                "cat /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.swap.max; "
                "df -m --output=size /dev/shm | tail -1; cat /proc/self/oom_score_adj",
                cwd="/home/ubuntu",
            )
            *sizes, oom_score_adj = limits["stdout"].split()
            assert sizes == ["2147483648", "0", "256"]
            if ctx.runtime == "podman":
                assert oom_score_adj == "500"

        written = await exec_in_target(
            http,
            token,
            "direct",
            "printf '%s\\n' \"$DIRECT_STATUS\" > /home/ubuntu/direct-status.txt",
            cwd="/home/ubuntu",
            env={"DIRECT_STATUS": marker},
        )
        assert written["exit_status"] == 0, written
        host_status = ctx.direct_homes / "shared" / "direct-status.txt"
        assert host_status.read_text(encoding="utf-8") == marker + "\n"

        config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
        live_cfg = config["targets"]["live"]
        direct_cfg = config["targets"]["direct"]
        live_direct_cfg = config["targets"]["live_direct"]
        live_direct_env_cfg = live_direct_cfg["queues"]["cpu"]["environments"][
            "ubuntu"
        ]
        assert live_cfg.get("route_host_key_sha256", "").startswith("SHA256:")
        assert direct_cfg.get("route_host_key_sha256", "").startswith("SHA256:")
        if ctx.host_key_mode == "secured":
            assert live_cfg.get("host_key_check") == "on"
            env_cfg = live_cfg["queues"]["cpu"]["environments"]["ubuntu"]
            assert env_cfg.get("host_key_sha256", "").startswith("SHA256:")
            assert live_direct_cfg.get("host_key_check") == "accept-new"
            assert live_direct_env_cfg.get("host_key_sha256", "").startswith(
                "SHA256:"
            )
            assert direct_cfg.get("host_key_check") == "accept-new"
            assert direct_cfg.get("host_key_sha256", "").startswith("SHA256:")
        else:
            assert live_cfg.get("host_key_check") == "off"
            env_cfg = live_cfg["queues"]["cpu"]["environments"]["ubuntu"]
            assert "host_key_sha256" not in env_cfg
            assert "host_key_sha256" not in live_direct_env_cfg
            assert direct_cfg.get("host_key_check") == "off"
            assert "host_key_sha256" not in direct_cfg

        require_ok(
            await http.request(
                "POST", "/v1/targets/direct/stop", token=token, json_body={}
            ),
            "direct stop",
        )
        stopped = True
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            current = require_ok(
                await http.request("GET", "/v1/targets/direct", token=token),
                "direct target status after stop",
            )
            if current.get("state") != "connected":
                break
            await asyncio.sleep(0.2)

        await connect_target(ctx, http, "live", "direct", timeout=120.0)
        stopped = False
        persisted = await exec_in_target(
            http,
            token,
            "direct",
            "cat /home/ubuntu/direct-status.txt",
            cwd="/home/ubuntu",
        )
        assert persisted["exit_status"] == 0, persisted
        assert persisted["stdout"].strip() == marker
    finally:
        if not stopped:
            with contextlib.suppress(Exception):
                await http.request(
                    "POST", "/v1/targets/direct/stop", token=token, json_body={}
                )


async def _begin_long_command(
    ctx: LiveStack, http: LiveHttp, token: str
) -> asyncio.Task:
    """Start a command on the direct target; return once it runs there."""
    name = f"running-{uuid.uuid4().hex}"
    command = asyncio.create_task(
        http.request(
            "POST",
            "/v1/exec",
            token=token,
            json_body={
                "target": "direct",
                "command": f"touch /home/ubuntu/{name}; sleep 120",
                "timeout": 120,
            },
            timeout=140.0,
        )
    )
    async with asyncio.timeout(30):
        while not (ctx.direct_homes / "shared" / name).exists():
            assert not command.done(), command.result()
            await asyncio.sleep(0.2)
    return command


async def _assert_cut_off(command: asyncio.Task) -> None:
    """The gateway ended the command long before it could finish."""
    async with asyncio.timeout(30):
        (result,) = await asyncio.gather(command, return_exceptions=True)
    assert isinstance(result, aiohttp.ClientError) or result.status != 200, result


async def test_suspended_target_ends_and_refuses_work_until_resumed(
    ctx: LiveStack, http: LiveHttp
) -> None:
    token = ctx.token("live")
    await connect_target(ctx, http, "live", "direct")
    try:
        command = await _begin_long_command(ctx, http, token)
        await gatewayctl_ok(ctx, "operator", ["target-disable", "direct"])
        await _assert_cut_off(command)

        config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
        assert config["targets"]["direct"]["enabled"] is False
        for path, body in (
            ("/v1/targets/direct/connect", {}),
            ("/v1/exec", {"target": "direct", "command": "true"}),
        ):
            refused = await http.request("POST", path, token=token, json_body=body)
            assert refused.status == 409, refused.text
            assert refused.json()["code"] == "target_suspended"

        await gatewayctl_ok(ctx, "operator", ["target-enable", "direct"])
        await connect_target(ctx, http, "live", "direct")
        resumed = await exec_in_target(http, token, "direct", "echo resumed")
        assert resumed["stdout"].strip() == "resumed"
    finally:
        with contextlib.suppress(Exception):
            await gatewayctl_ok(ctx, "operator", ["target-enable", "direct"])
        with contextlib.suppress(Exception):
            await http.request(
                "POST", "/v1/targets/direct/stop", token=token, json_body={}
            )


async def test_revoked_client_loses_access_at_once(
    ctx: LiveStack, http: LiveHttp
) -> None:
    name, token = "leaving", "tok_" + secrets.token_urlsafe(32)
    ctx.tokens[name] = token  # The audit log test knows the principals by this table.
    config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
    tokens_file = Path(config["auth"]["token_file"])
    originals = {path: path.read_text("utf-8") for path in (ctx.config_file, tokens_file)}
    try:
        # What the approval of an enrollment writes.
        append_token_hash(tokens_file, name, token)
        append_client(
            ctx.config_file, name,
            access={"direct": {"max-jobs": 1}}, token_file=tokens_file,
        )
        await gatewayctl_ok(ctx, "operator", ["reload"])
        await connect_target(ctx, http, name, "direct")
        command = await _begin_long_command(ctx, http, token)

        listed = require_ok(
            await http.request("GET", "/v1/clients", token=ctx.token("operator")),
            "client list",
        )
        (row,) = (item for item in listed["clients"] if item["name"] == name)
        revoked = await gatewayctl_ok(
            ctx, "operator",
            ["client-revoke", "--fingerprint", row["token_fingerprint"], name],
        )
        assert revoked["revoked"] is True
        await _assert_cut_off(command)

        denied = await http.request("GET", "/v1/targets", token=token)
        assert denied.status == 401, denied.text
        for path in originals:
            assert name not in path.read_text("utf-8")
        require_ok(
            await http.request("GET", "/v1/targets", token=ctx.token("live")),
            "targets of a client that stays",
        )
    finally:
        for path, text in originals.items():
            path.write_text(text, "utf-8")
        with contextlib.suppress(Exception):
            await gatewayctl_ok(ctx, "operator", ["reload"])
        with contextlib.suppress(Exception):
            await http.request(
                "POST", "/v1/targets/direct/stop", token=ctx.token("live"), json_body={}
            )


async def test_headless_shared_workspace_write_read_workflow(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)

    run_id = uuid.uuid4().hex
    status_name = f"headless-status-{run_id}.txt"
    marker = f"headless-status-{run_id}"
    host_workspace = ctx.homes / "live" / "workspaces" / "shared"

    async def submit_headless(
        request_id: str, command: list[str], env: dict[str, str], mode: str
    ) -> str:
        response = await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=token,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu",
                "request_id": request_id,
                "walltime": "00:05:00",
                "run_mode": "headless",
                "command": command,
                "cwd": "/computemcp/workspace",
                "env": env,
                "workspace": {"scope": "shared", "mode": mode},
            },
            timeout=540.0,
        )
        return _job_id(require_ok(response, "headless submit"))

    writer_id = await submit_headless(
        f"headless-write-{run_id}",
        [
            "/bin/sh",
            "-c",
            'printf \'%s\\n\' "$STATUS_TOKEN" > "$STATUS_FILE" && echo wrote-status',
        ],
        {"STATUS_TOKEN": marker, "STATUS_FILE": status_name},
        "rw",
    )
    writer = await wait_job_terminal(http, token, writer_id)
    assert writer["run_mode"] == "headless"
    assert writer["workspace"] == {
        "scope": "shared",
        "mode": "rw",
        "mount_path": "/computemcp/workspace",
    }
    writer_logs = await job_logs(http, token, writer_id)
    assert writer_logs["available"] is True, writer_logs
    assert "wrote-status" in writer_logs["stdout"], writer_logs
    writer_result = writer_logs.get("result") or {}
    assert writer_result.get("exit_code") == 0, writer_result
    assert (host_workspace / status_name).read_text(encoding="utf-8") == marker + "\n"
    writer_acct = await wait_accounting_terminal(http, token, writer_id)
    assert writer_acct["scheduler_id"] == str(writer["slurm_job_id"])
    assert writer_acct["state"].upper().startswith("COMPLETED")

    reader_id = await submit_headless(
        f"headless-read-{run_id}",
        [
            "/bin/sh",
            "-c",
            'test "$(cat "$STATUS_FILE")" = "$STATUS_TOKEN" && echo verified-status',
        ],
        {"STATUS_TOKEN": marker, "STATUS_FILE": status_name},
        "ro",
    )
    reader = await wait_job_terminal(http, token, reader_id)
    assert reader["run_mode"] == "headless"
    assert reader["workspace"] == {
        "scope": "shared",
        "mode": "ro",
        "mount_path": "/computemcp/workspace",
    }
    reader_logs = await job_logs(http, token, reader_id)
    assert reader_logs["available"] is True, reader_logs
    assert "verified-status" in reader_logs["stdout"], reader_logs
    reader_result = reader_logs.get("result") or {}
    assert reader_result.get("exit_code") == 0, reader_result
    reader_acct = await wait_accounting_terminal(http, token, reader_id)
    assert reader_acct["scheduler_id"] == str(reader["slurm_job_id"])
    assert reader_acct["state"].upper().startswith("COMPLETED")


def _load_host_module_env(modulepath: Path) -> dict[str, str]:
    script = (
        "set -eu\n"
        "if [ -r /etc/profile.d/modules.sh ]; then\n"
        "    . /etc/profile.d/modules.sh\n"
        "elif [ -r /usr/share/modules/init/bash ]; then\n"
        "    . /usr/share/modules/init/bash\n"
        "else\n"
        "    echo 'module system initialization missing' >&2\n"
        "    exit 1\n"
        "fi\n"
        "module use \"$1\"\n"
        "module load openmpi\n"
        "exec /usr/bin/env -0\n"
    )
    env = {
        "HOME": os.environ.get("HOME", "/tmp"),
        "USER": os.environ.get("USER", "runner"),
        "LOGNAME": os.environ.get("LOGNAME", "runner"),
        "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    }
    result = subprocess.run(
        ["bash", "-c", script, "cmcp-host-module", str(modulepath)],
        env=env,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr.decode("utf-8", "replace")
    parsed: dict[str, str] = {}
    for raw in result.stdout.split(b"\0"):
        if b"=" not in raw:
            continue
        key, value = raw.split(b"=", 1)
        parsed[key.decode("utf-8")] = value.decode("utf-8")
    selected: dict[str, str] = {}
    exact_keys = {
        "PATH",
        "LD_LIBRARY_PATH",
        "LIBRARY_PATH",
        "CPATH",
        "CMAKE_PREFIX_PATH",
        "PKG_CONFIG_PATH",
        "MANPATH",
        "MODULEPATH",
    }
    for key, value in parsed.items():
        if not value:
            continue
        if key in exact_keys or key.startswith(("OMPI_", "PMI_", "SLURM_")):
            selected[key] = value
    return selected


async def test_apptainer_clean_headless_module_mpi_env(
    ctx: LiveStack, http: LiveHttp
) -> None:
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer clean-root module/MPI environment test")
    module_env = _load_host_module_env(ctx.modulepath)
    assert "/opt/cmcp-live-openmpi/bin" in module_env.get("PATH", ""), module_env
    assert module_env.get("LD_LIBRARY_PATH"), module_env
    assert module_env.get("OMPI_ALLOW_RUN_AS_ROOT") == "1", module_env
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")
    await cancel_all_active_jobs(http, ctx.token("operator"))
    marker = uuid.uuid4().hex
    script = f"""
set -eu
printf 'marker={marker}\\n'
printf 'path=%s\\n' "$PATH"
printf 'ld=%s\\n' "${{LD_LIBRARY_PATH-}}"
printf 'library_path=%s\\n' "${{LIBRARY_PATH-}}"
printf 'cpath=%s\\n' "${{CPATH-}}"
printf 'omp_root=%s\\n' "${{OMPI_ALLOW_RUN_AS_ROOT-}}"
if [ -d /.singularity.d/libs ]; then echo gpu_libs=yes; else echo gpu_libs=no; fi
command -v mpirun
mpirun --oversubscribe -np 2 /bin/sh -c 'printf "rank=%s world=%s\\n" "${{OMPI_COMM_WORLD_RANK-}}" "${{OMPI_COMM_WORLD_SIZE-}}"'
"""
    job_id: str | None = None
    try:
        response = await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=token,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu-clean",
                "request_id": f"clean-module-mpi-{uuid.uuid4().hex}",
                "walltime": "00:05:00",
                "overrides": {"cpus-per-node": 2},
                "run_mode": "headless",
                "command": ["/bin/sh", "-c", script],
                "cwd": "/home/ubuntu",
                "env": module_env,
            },
            timeout=560.0,
        )
        job_id = _job_id(require_ok(response, "clean module MPI submit"))
        terminal = await wait_job_terminal(http, token, job_id, timeout=300.0)
        assert terminal.get("run_mode") == "headless", terminal
        assert terminal.get("environment") == "ubuntu-clean", terminal
        logs = await job_logs(http, token, job_id)
        assert logs.get("available") is True, logs
        stdout = str(logs.get("stdout", ""))
        result = logs.get("result") or {}
        assert result.get("exit_code") == 0, (
            result,
            stdout,
            logs.get("stderr"),
        )
        assert f"marker={marker}" in stdout, stdout
        assert "rank=0 world=2" in stdout, stdout
        assert "rank=1 world=2" in stdout, stdout
        assert "/opt/cmcp-live-openmpi/bin/mpirun" in stdout, stdout
        assert f"path={module_env['PATH']}" in stdout, stdout
        ld_line = next(
            line for line in stdout.splitlines() if line.startswith("ld=")
        )
        assert ld_line.startswith(f"ld={module_env['LD_LIBRARY_PATH']}"), ld_line
        assert "/.singularity.d/libs" in ld_line, ld_line
        if "LIBRARY_PATH" in module_env:
            assert f"library_path={module_env['LIBRARY_PATH']}" in stdout, stdout
        if "CPATH" in module_env:
            assert f"cpath={module_env['CPATH']}" in stdout, stdout
        assert "omp_root=1" in stdout, stdout
    finally:
        if job_id is not None:
            with contextlib.suppress(Exception):
                status = await job_status(http, token, job_id)
                if status.get("state") != "terminal":
                    await cancel_job(http, ctx.token("operator"), job_id)
                    await wait_job_terminal(
                        http,
                        ctx.token("operator"),
                        job_id,
                        timeout=180.0,
                    )


async def test_apptainer_clean_headless_gpu_probe(
    ctx: LiveStack, http: LiveHttp
) -> None:
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer clean-root GPU probe")
    present: list[str] = []
    if Path("/dev/nvidiactl").exists():
        present.append("nvidia")
    if Path("/dev/kfd").exists():
        present.append("amd")
    if Path("/dev/dri").is_dir() and Path("/opt/intel/oneapi").is_dir():
        present.append("intel")
    if not present:
        pytest.skip(
            "no NVIDIA/AMD/Intel GPU device on the live CI runner; "
            "clean --cleanenv GPU runtime merge is covered by offline tests "
            "and remains hardware-unverified"
        )
    config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
    env_cfg = (
        config.get("targets", {})
        .get("live", {})
        .get("queues", {})
        .get("cpu", {})
        .get("environments", {})
        .get("ubuntu-clean", {})
    )
    enabled = [vendor for vendor in present if vendor in (env_cfg.get("gpus") or [])]
    if not enabled:
        pytest.skip(
            f"GPU hardware present ({present}) but live ubuntu-clean environment "
            f"gpus={env_cfg.get('gpus')!r} does not enable a GPU vendor probe"
        )
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")
    await cancel_all_active_jobs(http, ctx.token("operator"))
    probes: list[str] = []
    vendor_tokens: list[str] = []
    if "nvidia" in enabled:
        probes.append(
            "if command -v nvidia-smi >/dev/null 2>&1; then nvidia-smi -L; "
            "else ls /.singularity.d/libs/libcuda.so* "
            "/.singularity.d/libs/libnvidia-ml.so* >/dev/null; fi\n"
        )
        vendor_tokens.extend(("GPU", "libcuda", "libnvidia-ml"))
    if "amd" in enabled:
        probes.append(
            "if command -v rocm-smi >/dev/null 2>&1; then rocm-smi --showid; "
            "elif command -v rocminfo >/dev/null 2>&1; then rocminfo | head -n 20; "
            "else ls /.singularity.d/libs/libamdhip64.so* "
            "/.singularity.d/libs/libhsa-runtime64.so* >/dev/null; fi\n"
        )
        vendor_tokens.extend(("GPU", "libamdhip64", "libhsa-runtime64"))
    if "intel" in enabled:
        probes.append(
            "if command -v sycl-ls >/dev/null 2>&1; then sycl-ls; "
            "elif command -v ocloc >/dev/null 2>&1; then ocloc --version; "
            "elif command -v clinfo >/dev/null 2>&1; then clinfo | head -n 20; "
            "else ls /opt/intel/oneapi/compiler/latest/lib/libOpenCL.so* >/dev/null; fi\n"
        )
        vendor_tokens.extend(("Device", "Intel", "libOpenCL", "ocl"))
    script = (
        "set -eu\n"
        "printf 'ld=%s\\n' \"${LD_LIBRARY_PATH-}\"\n"
        "printf 'cuda=%s\\n' \"${CUDA_VISIBLE_DEVICES-}\"\n"
        "printf 'hip=%s\\n' \"${HIP_VISIBLE_DEVICES-}\"\n"
        "printf 'rocr=%s\\n' \"${ROCR_VISIBLE_DEVICES-}\"\n"
        "printf 'ze=%s\\n' \"${ZE_AFFINITY_MASK-}\"\n"
        "printf 'oneapi=%s\\n' \"${ONEAPI_DEVICE_SELECTOR-}\"\n"
        "if [ -d /.singularity.d/libs ]; then echo gpu_libs=yes; else echo gpu_libs=no; fi\n"
        + "".join(probes)
    )
    job_id: str | None = None
    try:
        response = await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=token,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu-clean",
                "request_id": f"clean-gpu-{uuid.uuid4().hex}",
                "walltime": "00:05:00",
                "run_mode": "headless",
                "command": ["/bin/sh", "-c", script],
                "cwd": "/home/ubuntu",
                "env": {
                    "CUDA_VISIBLE_DEVICES": "0",
                    "HIP_VISIBLE_DEVICES": "0",
                    "ROCR_VISIBLE_DEVICES": "0",
                    "ZE_AFFINITY_MASK": "0",
                    "ONEAPI_DEVICE_SELECTOR": "level_zero:0",
                },
            },
            timeout=560.0,
        )
        job_id = _job_id(require_ok(response, "clean GPU probe submit"))
        terminal = await wait_job_terminal(http, token, job_id, timeout=300.0)
        assert terminal.get("environment") == "ubuntu-clean", terminal
        logs = await job_logs(http, token, job_id)
        assert logs.get("available") is True, logs
        stdout = str(logs.get("stdout", ""))
        result = logs.get("result") or {}
        assert result.get("exit_code") == 0, (result, stdout, logs.get("stderr"))
        assert "cuda=0" in stdout and "hip=0" in stdout, stdout
        assert "rocr=0" in stdout and "ze=0" in stdout, stdout
        assert "oneapi=level_zero:0" in stdout, stdout
        assert "gpu_libs=yes" in stdout, stdout
        assert any(token in stdout for token in vendor_tokens), stdout
        ld_line = next(
            line for line in stdout.splitlines() if line.startswith("ld=")
        )
        assert "/.singularity.d/libs" in ld_line, ld_line
    finally:
        if job_id is not None:
            with contextlib.suppress(Exception):
                status = await job_status(http, token, job_id)
                if status.get("state") != "terminal":
                    await cancel_job(http, ctx.token("operator"), job_id)
                    await wait_job_terminal(
                        http,
                        ctx.token("operator"),
                        job_id,
                        timeout=180.0,
                    )


async def test_apptainer_fakeroot_sudo_shim_installs_hello(
    ctx: LiveStack, http: LiveHttp
) -> None:
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer fakeroot root/sudo-shim apt test")
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")
    await cancel_all_active_jobs(http, ctx.token("operator"))
    submitted = require_ok(
        await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=token,
            json_body=submit_private_body(
                f"apt-hello-{uuid.uuid4().hex}",
                overrides={"cpus-per-node": 1},
            ),
            timeout=540.0,
        ),
        "apt hello submit",
    )
    job_id = _job_id(submitted)
    try:
        job = await wait_job_ready(http, token, job_id, timeout=540.0)
        assert job["state"] == "ready", job
        command = (
            "export DEBIAN_FRONTEND=noninteractive; "
            "timeout 150 sudo apt-get update -qq && "
            "timeout 180 sudo apt-get install -y --no-install-recommends hello && "
            "test -x /usr/bin/hello && /usr/bin/hello"
        )
        result = await exec_in_job(
            http,
            token,
            job_id,
            command,
            cwd="/home/ubuntu",
            timeout=360.0,
        )
        assert result["exit_status"] == 0, result
        combined = result["stdout"] + "\n" + result["stderr"]
        assert "Hello, world!" in combined, combined[-2000:]
        verify = await exec_in_job(
            http,
            token,
            job_id,
            "command -v hello && test -x /usr/bin/hello && /usr/bin/hello",
            timeout=30.0,
        )
        assert verify["exit_status"] == 0, verify
        assert "Hello, world!" in verify["stdout"], verify
    finally:
        with contextlib.suppress(Exception):
            await cancel_job(http, token, job_id)
        with contextlib.suppress(Exception):
            await wait_job_terminal(http, token, job_id, timeout=180.0)


async def test_shared_job_concurrency_cpu_limits_and_quota(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, "live2")
    live2 = ctx.token("live2")
    live = ctx.token("live")
    operator = ctx.token("operator")

    # Remove any leftover allocation from earlier tests before measuring the
    # 2-CPU node capacity, then let Slurm finish releasing it.
    await cancel_all_active_jobs(http, operator)

    shared_response = await http.request(
        "POST", "/v1/targets/live/shared", token=live2, json_body={}, timeout=540.0
    )
    shared_payload = require_ok(shared_response, "shared submit")
    shared_id = _job_id(shared_payload)
    shared_job = await wait_job_ready(http, live2, shared_id, timeout=540.0)
    assert shared_job["state"] == "ready", shared_job
    assert shared_job["kind"] == "shared"
    assert shared_job["resources"]["cpus"] == 1
    assert shared_job["resources"]["gpus"] == 0
    assert shared_job["queue"] == "cpu"
    assert shared_job["environment"] == "ubuntu"
    assert str(shared_job["slurm_job_id"]).isdigit()

    # Another shared-use client converges on the same single shared job.
    reused = require_ok(
        await http.request(
            "POST", "/v1/targets/live/shared", token=live, json_body={}
        ),
        "shared reuse",
    )
    assert _job_id(reused) == shared_id
    shared_probe = await exec_in_job(
        http,
        live,
        shared_id,
        "printf 'user=%s uid=%s\\n' \"$(id -un)\" \"$(id -u)\"; echo shared-ok",
    )
    assert shared_probe["exit_status"] == 0
    assert "shared-ok" in shared_probe["stdout"]
    if ctx.runtime == "apptainer":
        assert "user=root uid=0" in shared_probe["stdout"]
    else:
        assert "user=ubuntu" in shared_probe["stdout"]
        assert "user=root" not in shared_probe["stdout"]

    # Shared job cancel and detach are operator-only for non-admin clients.
    shared_cancel = await http.request(
        "POST", f"/v1/jobs/{shared_id}/cancel", token=live, json_body={}
    )
    assert shared_cancel.status == 403, shared_cancel.text
    shared_detach = await http.request(
        "POST", f"/v1/jobs/{shared_id}/detach", token=live2, json_body={}
    )
    assert shared_detach.status == 403, shared_detach.text

    # The configured admin/operator client can cancel the shared job; release
    # the 2-CPU node before starting the concurrent private jobs.
    cancelled_shared = await cancel_job(http, operator, shared_id)
    assert cancelled_shared["state"] in {"stopping", "terminal"}
    await wait_job_terminal(http, operator, shared_id)

    # Two different clients start one 1-CPU job each concurrently on the
    # 2-CPU node; distinct writable sandboxes allow both to become ready.
    async def submit(client_name: str) -> tuple[str, dict]:
        response = await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=ctx.token(client_name),
            json_body=submit_private_body(
                f"{client_name}-{uuid.uuid4().hex}",
                overrides={"cpus-per-node": 1},
            ),
            timeout=540.0,
        )
        return client_name, require_ok(response, f"{client_name} submit")

    (name1, first), (name2, second) = await asyncio.gather(submit("conc1"), submit("conc2"))
    first_id = _job_id(first)
    second_id = _job_id(second)
    assert first_id != second_id
    jobs = await asyncio.gather(
        wait_job_ready(http, ctx.token(name1), first_id, timeout=540.0),
        wait_job_ready(http, ctx.token(name2), second_id, timeout=540.0),
    )
    running_page = await slurm_inspect(
        http, operator, {"operation": "jobs", "queue": "cpu"}
    )
    running_ids = {
        row.get("managed_job_id") for row in (running_page.get("rows") or [])
    }
    assert {first_id, second_id} <= running_ids, running_page
    for name, job in zip((name1, name2), jobs):
        assert job["state"] == "ready", job
        assert job["resources"]["cpus"] == 1
        assert job["resources"]["gpus"] == 0
        assert job["scheduler_running"] is True
        probe = await exec_in_job(
            http, ctx.token(name), job["job_id"], "hostname -s; echo conc-ok"
        )
        assert probe["exit_status"] == 0
        assert "conc-ok" in probe["stdout"]
    assert jobs[0]["slurm_job_id"] is not None and jobs[1]["slurm_job_id"] is not None
    assert jobs[0]["slurm_job_id"] != jobs[1]["slurm_job_id"]

    for name, job in zip((name1, name2), jobs):
        cancelled = await cancel_job(http, ctx.token(name), job["job_id"])
        assert cancelled["state"] in {"stopping", "terminal"}
    for name, job in zip((name1, name2), jobs):
        terminal = await wait_job_terminal(
            http, ctx.token(name), job["job_id"]
        )
        assert terminal["slurm_job_id"] == job["slurm_job_id"]

    # Full 2-CPU allocation works after the 1-CPU jobs are released, and a
    # third CPU is rejected by the configured queue/node ceiling (CPUs=2).
    two_cpu = require_ok(
        await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=live2,
            json_body=submit_private_body(
                f"two-cpu-{uuid.uuid4().hex}",
                overrides={"cpus-per-node": 2},
            ),
            timeout=540.0,
        ),
        "two CPU submit",
    )
    two_cpu_id = _job_id(two_cpu)
    two_cpu_job = await wait_job_ready(http, live2, two_cpu_id, timeout=540.0)
    assert two_cpu_job["state"] == "ready", two_cpu_job
    assert two_cpu_job["resources"]["cpus"] == 2
    assert two_cpu_job["resources"]["gpus"] == 0
    over = await http.request(
        "POST",
        "/v1/targets/live/preview",
        token=live2,
        json_body={
            "queue": "cpu",
            "environment": "ubuntu",
            "overrides": {"cpus-per-node": 3},
        },
    )
    assert over.status == 422
    assert over.json()["code"] == "plan_invalid"
    cancelled_two = await cancel_job(http, operator, two_cpu_id)
    assert cancelled_two["state"] in {"stopping", "terminal"}
    await wait_job_terminal(http, live2, two_cpu_id)

    # Quota: the quota client has max-jobs=1; a second private submission is
    # rejected before creating another job record.
    quota_token = ctx.token("quota")
    first_quota = require_ok(
        await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=quota_token,
            json_body=submit_private_body(
                f"quota-{uuid.uuid4().hex}", overrides={"cpus-per-node": 1}
            ),
            timeout=540.0,
        ),
        "quota first submit",
    )
    first_quota_id = _job_id(first_quota)
    over_quota = await http.request(
        "POST",
        "/v1/targets/live/sbatch",
        token=quota_token,
        json_body=submit_private_body(
            f"quota-over-{uuid.uuid4().hex}", overrides={"cpus-per-node": 1}
        ),
    )
    assert over_quota.status == 409, over_quota.text
    assert over_quota.json()["code"] in {
        "job_limit_exceeded",
        "queue_quota_exceeded",
        "client_quota_exceeded",
    }
    listed = require_ok(
        await http.request("GET", "/v1/jobs", token=quota_token), "quota job list"
    )
    assert [job["job_id"] for job in listed["jobs"]].count(first_quota_id) == 1
    require_ok(
        await http.request(
            "POST", f"/v1/jobs/{first_quota_id}/cancel", token=quota_token, json_body={}
        ),
        "quota cancel",
    )
    await cancel_all_active_jobs(http, operator)


def _audit_records(log_path: Path) -> list[dict]:
    records: list[dict] = []
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        marker = "slurm_audit "
        index = line.find(marker)
        if index == -1:
            continue
        try:
            payload = json.loads(line[index + len(marker):])
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and payload.get("event") == "slurm_audit":
            records.append(payload)
    return records


async def test_audit_log_records_and_no_secret_leak(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")
    preview = await http.request(
        "POST",
        "/v1/targets/live/preview",
        token=token,
        json_body={"queue": "cpu", "environment": "ubuntu"},
    )
    require_ok(preview, "audit preview")
    partitions = await slurm_inspect(http, token, {"operation": "partitions", "queue": "cpu"})
    assert partitions["unavailable"] is False
    test_only = await http.request(
        "POST",
        "/v1/targets/live/sbatch-test",
        token=token,
        json_body={
            "queue": "cpu",
            "environment": "ubuntu",
            "overrides": {"cpus-per-node": 1},
        },
        timeout=90.0,
    )
    require_ok(test_only, "audit sbatch-test")

    deadline = time.monotonic() + 10.0
    records: list[dict] = []
    while time.monotonic() < deadline:
        if ctx.gateway_log.is_file():
            records = _audit_records(ctx.gateway_log)
            operations = {record.get("operation") for record in records}
            if {"preview", "slurm", "sbatch-test"} <= operations:
                break
        await asyncio.sleep(0.2)
    operations = {record.get("operation") for record in records}
    assert {"preview", "slurm", "sbatch-test"} <= operations, records

    # Target-bound audit records may name either a configured physical target
    # or a configured preset alias (for example the live-private aliases used
    # by data-handle jobs). Derive the allowed selector set from the live
    # config rather than accepting arbitrary names.
    raw_config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
    configured_targets = set((raw_config.get("targets") or {}).keys())
    presets = raw_config.get("presets") or {}
    assert isinstance(presets, dict), presets
    configured_aliases = set(presets)
    assert {"live", "direct"} <= configured_targets, configured_targets
    for alias, definition in presets.items():
        assert isinstance(definition, dict), alias
        if "target" in definition:
            assert definition["target"] in configured_targets, (
                alias,
                definition,
            )
        else:
            assert definition.get("inherits") in configured_aliases, (
                alias,
                definition,
            )
    configured_selectors = configured_targets | configured_aliases
    assert configured_aliases, "expected at least one configured preset alias"

    target_records = [record for record in records if record.get("target") == "live"]
    assert target_records, records
    for record in records:
        assert record.get("event") == "slurm_audit"
        # Global pre-resolution denials (for example a cancel authorization
        # denial) legitimately carry target=null; target-bound records must
        # still name a configured physical target or configured preset alias
        # and a configured principal.
        if record.get("target") is not None:
            assert record.get("target") in configured_selectors, record
            assert record.get("principal") in ctx.tokens
            assert "http_status" in record
    success_ops = {
        record.get("operation")
        for record in target_records
        if record.get("outcome") == "success"
    }
    assert {"preview", "slurm"} <= success_ops

    log_text = ctx.gateway_log.read_text(encoding="utf-8", errors="replace")
    for secret in ctx.all_tokens:
        assert secret not in log_text, "bearer token leaked into gateway log"
    assert "Bearer " not in log_text


async def test_apptainer_writable_sandbox_lock_serializes_same_client_jobs(
    ctx: LiveStack, http: LiveHttp
) -> None:
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer fakeroot writable-sandbox lock test")
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    run_id = uuid.uuid4().hex
    events_name = f"writable-lock-events-{run_id}.txt"
    events_path = ctx.homes / "live" / "workspaces" / "shared" / events_name
    jobs: list[str] = []
    try:
        async def submit_job(index: int, hold_seconds: int) -> tuple[str, str]:
            marker = f"{run_id}-{index}"
            script = (
                "set -eu\n"
                f"events={shlex.quote('/computemcp/workspace/' + events_name)}\n"
                f"printf 'start %s\\n' {shlex.quote(marker)} >> \"$events\"\n"
                f"sleep {hold_seconds}\n"
                f"printf 'end %s\\n' {shlex.quote(marker)} >> \"$events\"\n"
                f"printf 'done:%s\\n' {shlex.quote(marker)}\n"
            )
            response = await http.request(
                "POST",
                "/v1/targets/live/sbatch",
                token=token,
                json_body={
                    "queue": "cpu",
                    "environment": "ubuntu",
                    "request_id": f"lock-{marker}",
                    "walltime": "00:05:00",
                    "run_mode": "headless",
                    "command": ["/bin/sh", "-c", script],
                    "cwd": "/computemcp/workspace",
                    "workspace": {"scope": "shared", "mode": "rw"},
                },
                timeout=540.0,
            )
            job_id = _job_id(require_ok(response, "writable-lock submit"))
            jobs.append(job_id)
            return marker, job_id

        marker0, job0 = await submit_job(0, 6)
        deadline = time.monotonic() + 540.0
        started = False
        while time.monotonic() < deadline:
            if events_path.is_file() and f"start {marker0}" in events_path.read_text(
                encoding="utf-8"
            ):
                started = True
                break
            current = await job_status(http, token, job0)
            assert current.get("state") != "terminal", current
            await asyncio.sleep(0.2)
        assert started, "first job did not reach its container command"

        outcomes = await asyncio.gather(
            submit_job(1, 2), submit_job(2, 2), return_exceptions=True
        )
        others: list[tuple[str, str]] = []
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome
            others.append(outcome)
        results = [(marker0, job0), *others]
        terminals = await asyncio.gather(
            *[
                wait_job_terminal(http, token, job_id, timeout=540.0)
                for _marker, job_id in results
            ]
        )
        for terminal in terminals:
            assert terminal.get("state") == "terminal", terminal

        waiter_jobs = 0
        for marker, job_id in results:
            logs = await job_logs(http, token, job_id)
            assert logs.get("available") is True, logs
            result = logs.get("result") or {}
            assert result.get("exit_code") == 0, (job_id, result, logs)
            stdout = str(logs.get("stdout", ""))
            stderr = str(logs.get("stderr", ""))
            assert f"done:{marker}" in stdout, (job_id, stdout)
            combined = stdout + "\n" + stderr
            assert "timed out waiting for the writable-sandbox lock" not in combined
            if (
                "is busy; waiting for the current writer to finish." in combined
                and "Acquired writable sandbox lock for" in combined
            ):
                waiter_jobs += 1
        assert waiter_jobs >= 1, "no job recorded writable-sandbox lock wait/acquire"

        assert events_path.is_file(), events_path
        lines = [
            line
            for line in events_path.read_text(encoding="utf-8").splitlines()
            if line
        ]
        assert len(lines) == 6, lines
        seen_markers: list[str] = []
        for index in range(0, len(lines), 2):
            start_kind, start_marker = lines[index].split(" ", 1)
            end_kind, end_marker = lines[index + 1].split(" ", 1)
            assert (start_kind, end_kind) == ("start", "end"), lines
            assert start_marker == end_marker, lines
            seen_markers.append(start_marker)
        assert set(seen_markers) == {marker for marker, _job in results}, lines
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                current = await job_status(http, operator, job_id)
                if current.get("state") != "terminal":
                    await cancel_job(http, operator, job_id)
                    await wait_job_terminal(
                        http, operator, job_id, timeout=240.0
                    )
        with contextlib.suppress(OSError):
            events_path.unlink()


async def test_preview_and_usage_report_writable_concurrency(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, "live")
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    expected_concurrency = 1 if ctx.runtime == "apptainer" else None
    expected_behavior = "serialized" if ctx.runtime == "apptainer" else "parallel"

    async def get_preview(body: dict) -> dict:
        return require_ok(
            await http.request(
                "POST",
                "/v1/targets/live/preview",
                token=token,
                json_body=body,
            ),
            "preview",
        )

    async def get_status_usage() -> dict:
        payload = require_ok(
            await http.request("GET", "/v1/targets/live", token=token),
            "target status",
        )
        usage = payload.get("usage")
        assert isinstance(usage, dict), payload
        return usage

    def assert_concurrency(
        payload: dict, expected: int | None, behavior: str
    ) -> None:
        assert payload.get("writable_concurrency") == expected, payload
        assert payload.get("queue_behavior") == behavior, payload
        budgets = payload.get("budgets")
        if isinstance(budgets, dict):
            assert budgets.get("writable_concurrency") == expected, budgets
            assert budgets.get("queue_behavior") == behavior, budgets

    preview_private = await get_preview(
        {"queue": "cpu", "environment": "ubuntu"}
    )
    assert_concurrency(preview_private, expected_concurrency, expected_behavior)
    preview_shared = await get_preview({"kind": "shared"})
    assert_concurrency(preview_shared, expected_concurrency, expected_behavior)
    if ctx.runtime == "apptainer":
        preview_clean = await get_preview(
            {"queue": "cpu", "environment": "ubuntu-clean"}
        )
        assert_concurrency(preview_clean, None, "parallel")

    usage = await get_status_usage()
    target_usage = usage["target"]
    queue_usage = usage["queues"]["cpu"]
    assert target_usage["writable_concurrency"] == expected_concurrency, usage
    assert queue_usage["writable_concurrency"] == expected_concurrency, usage
    if expected_concurrency is None:
        for entry in (target_usage, queue_usage):
            assert entry["active_writers"] == 0, usage
            assert entry["queued_writers"] == 0, usage

    preview_usage = preview_private.get("usage")
    assert isinstance(preview_usage, dict), preview_private
    assert (
        preview_usage["target"]["writable_concurrency"]
        == expected_concurrency
    ), preview_usage
    assert (
        preview_usage["queues"]["cpu"]["writable_concurrency"]
        == expected_concurrency
    ), preview_usage

    if ctx.runtime != "apptainer":
        return

    active_job: str | None = None
    queued_job: str | None = None
    try:
        submitted_active = require_ok(
            await http.request(
                "POST",
                "/v1/targets/live/sbatch",
                token=token,
                json_body=submit_private_body(
                    f"writer-active-{uuid.uuid4().hex}",
                    overrides={"cpus-per-node": 1},
                ),
                timeout=540.0,
            ),
            "active writer submit",
        )
        active_job = _job_id(submitted_active)
        ready = await wait_job_ready(http, token, active_job, timeout=540.0)
        assert ready.get("state") == "ready", ready

        submitted_queued = require_ok(
            await http.request(
                "POST",
                "/v1/targets/live/sbatch",
                token=token,
                json_body={
                    "queue": "cpu",
                    "environment": "ubuntu",
                    "request_id": f"writer-queued-{uuid.uuid4().hex}",
                    "walltime": "00:05:00",
                    "run_mode": "headless",
                    "command": ["/bin/sh", "-c", "echo queued-writer-ok"],
                    "cwd": "/computemcp/workspace",
                    "workspace": {"scope": "shared", "mode": "rw"},
                },
                timeout=540.0,
            ),
            "queued writer submit",
        )
        queued_job = _job_id(submitted_queued)
        deadline = time.monotonic() + 30.0
        observed = None
        while time.monotonic() < deadline:
            live_usage = await get_status_usage()
            live_target = live_usage.get("target") or {}
            live_queue = (live_usage.get("queues") or {}).get("cpu") or {}
            observed = (live_target, live_queue)
            if (
                live_target.get("active_writers", 0) >= 1
                and live_target.get("queued_writers", 0) >= 1
                and live_queue.get("active_writers", 0) >= 1
                and live_queue.get("queued_writers", 0) >= 1
                and live_queue.get("writable_concurrency") == 1
            ):
                break
            await asyncio.sleep(0.5)
        else:
            raise AssertionError(
                f"active/queued writer counts were not reported: {observed}"
            )
        preview_contended = await get_preview(
            {"queue": "cpu", "environment": "ubuntu"}
        )
        contended_usage = preview_contended.get("usage") or {}
        assert contended_usage["target"]["active_writers"] >= 1
        assert contended_usage["target"]["queued_writers"] >= 1
        assert contended_usage["queues"]["cpu"]["active_writers"] >= 1
        assert contended_usage["queues"]["cpu"]["queued_writers"] >= 1
        assert contended_usage["queues"]["cpu"]["writable_concurrency"] == 1
    finally:
        for job_id in (queued_job, active_job):
            if job_id is None:
                continue
            with contextlib.suppress(Exception):
                current = await job_status(http, operator, job_id)
                if current.get("state") != "terminal":
                    await cancel_job(http, operator, job_id)
                await wait_job_terminal(
                    http, operator, job_id, timeout=240.0
                )
        await cancel_all_active_jobs(http, operator)
