# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live-stack guards for data-mount destination preparation and cleanup.

These tests pin the destination regression where a private headless job with
an approved data mount failed with ``mount_verify_unavailable`` because the
tracked empty destination was removed while the bind was already active.  A
fresh destination whose parents exist on the host but not in the container
image must be created by computeMCP, a sibling job stopping against the same
sandbox and destination must not unlink a live job's mount path, and any
verifier failure must carry the errno/destination diagnostics.  On Apptainer
the sibling-stop ordering is guarded at the deployed helper level because the
writable-sandbox flock serializes gateway sibling jobs before prepare.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hashlib
import json
import os
import shlex
import subprocess
import time
import tomllib
import uuid
from pathlib import Path
from typing import Any

import pytest

from data_fixtures import DataTree
from live_helpers import (
    LiveHttp,
    LiveStack,
    cancel_job,
    gatewayctl_ok,
    job_data_handles,
    job_logs,
    job_status,
    open_target,
    require_ok,
    run_gatewayctl,
    wait_job_terminal,
)

pytestmark = pytest.mark.live

LIVE = "live"
_CANCEL_WAIT_SECONDS = 180.0
# Escape bound for the sibling barrier: derived from the cancel-wait budget so
# a slow but healthy stop never trips it; only a wedged stack reaches it.
_SIBLING_BARRIER_SECONDS = int(_CANCEL_WAIT_SECONDS) + 60


# ---------------------------------------------------------------------------
# Small helpers mirroring the other live data modules
# ---------------------------------------------------------------------------


def _request_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("request")
    return nested if isinstance(nested, dict) else payload


def _grant_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("grant")
    return nested if isinstance(nested, dict) else payload


def _job_id(payload: dict[str, Any]) -> str:
    job_id = payload.get("job_id")
    if not job_id and isinstance(payload.get("job"), dict):
        job_id = payload["job"].get("job_id")
    assert isinstance(job_id, str) and job_id.startswith("job-"), payload
    return job_id


async def _request_and_approve_rw(
    ctx: LiveStack,
    http: LiveHttp,
    client: str,
    path: Path | str,
) -> dict[str, Any]:
    response = await http.request(
        "POST",
        "/v1/data/requests",
        token=ctx.token(client),
        json_body={
            "target": LIVE,
            "path": str(path),
            "access": "rw",
            "reason": f"{client} live data-mount destination test {path}",
        },
    )
    created = _request_obj(require_ok(response, "data request create"))
    request_id = str(created["request_id"])
    approved = await gatewayctl_ok(
        ctx,
        "operator",
        ["data-approve", request_id, "--read-write"],
    )
    req = _request_obj(approved)
    grant = _grant_obj(approved)
    handle = req.get("resource_id") or req.get("handle") or grant.get("handle")
    grant_id = req.get("grant_id") or grant.get("grant_id")
    assert isinstance(handle, str) and handle.startswith("data_"), approved
    assert isinstance(grant_id, str) and grant_id.startswith("dgrant_"), approved
    return {"request_id": request_id, "handle": handle, "grant_id": grant_id}


async def _revoke_safely(ctx: LiveStack, grant_ids: list[str]) -> None:
    for grant_id in list(grant_ids):
        if not grant_id:
            continue
        with contextlib.suppress(Exception):
            await run_gatewayctl(
                ctx,
                "operator",
                ["data-revoke", grant_id, "--reason", "live destination cleanup"],
            )
    grant_ids.clear()


async def _submit_headless(
    http: LiveHttp,
    token: str,
    *,
    request_id: str,
    command: list[str],
    data_handles: list[str],
    workspace: dict[str, Any] | None = None,
    cwd: str = "/computemcp/workspace",
    walltime: str = "00:05:00",
) -> str:
    body: dict[str, Any] = {
        "queue": "cpu",
        "environment": "ubuntu",
        "request_id": request_id,
        "walltime": walltime,
        "run_mode": "headless",
        "command": command,
        "cwd": cwd,
        "data_handles": list(data_handles),
    }
    if workspace is not None:
        body["workspace"] = workspace
    response = await http.request(
        "POST",
        "/v1/targets/live/sbatch",
        token=token,
        json_body=body,
        timeout=560.0,
    )
    return _job_id(require_ok(response, "headless submit"))


async def _cancel_if_active(http: LiveHttp, token: str, job_id: str) -> None:
    with contextlib.suppress(Exception):
        status = await job_status(http, token, job_id)
        if status.get("state") != "terminal":
            await cancel_job(http, token, job_id)
            await wait_job_terminal(
                http, token, job_id, timeout=_CANCEL_WAIT_SECONDS
            )


async def _stop_or_wait(http: LiveHttp, token: str, job_id: str) -> None:
    status = await job_status(http, token, job_id)
    if status.get("state") != "terminal":
        try:
            await cancel_job(http, token, job_id)
        except AssertionError:
            current = await job_status(http, token, job_id)
            if current.get("state") != "terminal":
                raise
    terminal = await wait_job_terminal(
        http, token, job_id, timeout=_CANCEL_WAIT_SECONDS
    )
    assert terminal.get("state") == "terminal", terminal


def _combined_job_text(terminal: dict[str, Any], logs: dict[str, Any]) -> str:
    return "\n".join(
        (
            json.dumps(terminal, sort_keys=True, default=str),
            str(logs.get("stdout", "")),
            str(logs.get("stderr", "")),
        )
    )


def _assert_verifier_diagnostics(text: str) -> None:
    """A verifier failure must name errno and the destination state.

    The old conflated ``cannot stat destination`` message hid whether the
    mountpoint had been removed, the parent was absent, or stat itself failed.
    Requiring the diagnostic fields keeps a future silent regression visible
    in the job log before the stable failure code can be triaged.
    """
    if "mount_verify_unavailable" not in text:
        return
    for field in ("errno=", "dest=", "parent_state=", "mount_matches="):
        assert field in text, (
            f"mount_verify_unavailable without {field}: {text[-2000:]}"
        )


async def _wait_for_host_file(
    http: LiveHttp,
    token: str,
    job_id: str,
    path: Path,
    *,
    timeout: float = 300.0,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file():
            return
        status = await job_status(http, token, job_id)
        if status.get("state") == "terminal":
            logs: dict[str, Any] = {}
            try:
                logs = await job_logs(http, token, job_id)
            except Exception:
                logs = {}
            combined = _combined_job_text(status, logs)
            _assert_verifier_diagnostics(combined)
            raise AssertionError(
                f"job {job_id} terminated before {path} appeared: "
                f"{combined[-2000:]}"
            )
        await asyncio.sleep(0.2)
    raise AssertionError(
        f"timed out after {timeout:.0f}s waiting for {path} from job {job_id}"
    )


# ---------------------------------------------------------------------------
# Fresh destination whose parents are absent from the sandbox image
# ---------------------------------------------------------------------------


async def test_headless_data_mount_creates_missing_destination_parents(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    jobs: list[str] = []
    grant_ids: list[str] = []
    marker = uuid.uuid4().hex
    # Created after provisioning under the unique per-test tree, so its
    # parents exist on the host but in no prebuilt image or earlier sandbox.
    fresh_parent = data_tree.root / f"fresh-destination-{marker}"
    nested_parent = fresh_parent / "nested"
    destination = nested_parent / "output"
    try:
        destination.mkdir(parents=True, exist_ok=True)
        for directory in (fresh_parent, nested_parent, destination):
            directory.chmod(0o777)
        assert destination.is_dir() and not destination.is_symlink()

        # Prove the chosen path's parents are absent inside the runtime
        # environment before any data mount; otherwise a passing job would
        # not show that computeMCP created the destination.
        probe_script = (
            "set -eu\n"
            f"for p in {shlex.quote(str(fresh_parent))} "
            f"{shlex.quote(str(destination))}; do\n"
            '    if [ -e "$p" ]; then echo "present:$p"; '
            'else echo "absent:$p"; fi\n'
            "done\n"
            "echo probe-ok\n"
        )
        probe_job = await _submit_headless(
            http,
            live,
            request_id=f"dest-probe-{marker}",
            command=["/bin/sh", "-c", probe_script],
            data_handles=[],
            workspace={"scope": "shared", "mode": "rw"},
        )
        jobs.append(probe_job)
        probe_terminal = await wait_job_terminal(
            http, live, probe_job, timeout=300.0
        )
        probe_logs = await job_logs(http, live, probe_job)
        probe_text = _combined_job_text(probe_terminal, probe_logs)
        _assert_verifier_diagnostics(probe_text)
        assert probe_logs.get("available") is True, probe_logs
        assert (probe_logs.get("result") or {}).get("exit_code") == 0, probe_logs
        probe_stdout = str(probe_logs.get("stdout", ""))
        assert f"absent:{fresh_parent}" in probe_stdout, probe_stdout
        assert f"absent:{destination}" in probe_stdout, probe_stdout
        assert "probe-ok" in probe_stdout, probe_stdout

        grant = await _request_and_approve_rw(ctx, http, "live", destination)
        grant_ids.append(grant["grant_id"])

        payload = f"destination-ok-{marker}"
        job_script = (
            "set -eu\n"
            f"dest={shlex.quote(str(destination))}\n"
            'test -d "$dest"\n'
            "echo dest-is-directory\n"
            f'printf \'%s\\n\' {shlex.quote(payload)} > '
            f'"$dest/written-{marker}.txt"\n'
            f"echo job-ran-{marker}\n"
        )
        job = await _submit_headless(
            http,
            live,
            request_id=f"dest-fresh-{marker}",
            command=["/bin/sh", "-c", job_script],
            data_handles=[grant["handle"]],
            workspace={"scope": "shared", "mode": "rw"},
        )
        jobs.append(job)
        terminal = await wait_job_terminal(http, live, job, timeout=300.0)
        logs = await job_logs(http, live, job)
        combined = _combined_job_text(terminal, logs)
        stderr = str(logs.get("stderr", ""))
        _assert_verifier_diagnostics(combined)
        assert "mount_verify_unavailable" not in combined, combined[-2000:]
        assert "data mount rejected" not in stderr, stderr[-2000:]
        assert logs.get("available") is True, logs
        result = logs.get("result") or {}
        assert result.get("exit_code") == 0, (result, logs)
        stdout = str(logs.get("stdout", ""))
        assert "dest-is-directory" in stdout, stdout
        assert f"job-ran-{marker}" in stdout, stdout
        assert job_data_handles(terminal) == [grant["handle"]]
        terminal_reason = str(terminal.get("terminal_reason") or "")
        assert "mount_verify_unavailable" not in terminal_reason, terminal
        written = destination / f"written-{marker}.txt"
        assert written.is_file(), written
        assert written.read_text(encoding="utf-8") == payload + "\n"
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                await _cancel_if_active(http, live, job_id)
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Destination stays intact while a sibling job shares and stops
# ---------------------------------------------------------------------------


async def test_headless_data_mount_destination_survives_sibling_stop(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    """Exercise sibling submission and stop against a held mount.

    Docker/Podman run both jobs concurrently and have no destination tracking
    sidecar.  Apptainer fakeroot serializes B behind A at the batch script's
    writable-sandbox flock, so B is cancelled before prepare/run and never
    publishes a sibling reference here; on that cell this is a barrier/stop
    smoke test, not the destination-cleanup guard.  The non-vacuous Apptainer
    guard is
    ``test_apptainer_deployed_stop_preserves_sibling_destination``.
    """
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    jobs: list[str] = []
    grant_ids: list[str] = []
    marker = uuid.uuid4().hex
    destination = data_tree.root / f"race-destination-{marker}"
    ready_file = destination / f"ready-{marker}.txt"
    release_file = destination / f"release-{marker}.txt"
    final_file = destination / f"final-{marker}.txt"
    try:
        destination.mkdir(mode=0o777)
        destination.chmod(0o777)

        grant = await _request_and_approve_rw(ctx, http, "live", destination)
        grant_ids.append(grant["grant_id"])

        # Job A signals readiness through the mounted destination and waits on
        # a barrier released by the test host.  The bound is derived from the
        # sibling cancel-wait budget, not a fixed race window; the host
        # releases it as soon as the sibling job's stop is observed.
        script_a = (
            "set -eu\n"
            f"dest={shlex.quote(str(destination))}\n"
            f"ready={shlex.quote(str(ready_file))}\n"
            f"release={shlex.quote(str(release_file))}\n"
            'test -d "$dest"\n'
            'printf \'ready\\n\' > "$ready"\n'
            "i=0\n"
            f'while [ ! -e "$release" ] && [ "$i" -lt {_SIBLING_BARRIER_SECONDS} ]; do\n'
            "    sleep 1\n"
            "    i=$((i + 1))\n"
            "done\n"
            'if [ ! -e "$release" ]; then echo barrier-timeout >&2; exit 7; fi\n'
            'test -d "$dest"\n'
            f'printf \'final-{marker}\\n\' > {shlex.quote(str(final_file))}\n'
            f"echo job-a-ok-{marker}\n"
        )
        job_a = await _submit_headless(
            http,
            live,
            request_id=f"dest-race-a-{marker}",
            command=["/bin/sh", "-c", script_a],
            data_handles=[grant["handle"]],
            workspace={"scope": "shared", "mode": "rw"},
            walltime="00:10:00",
        )
        jobs.append(job_a)
        await _wait_for_host_file(http, live, job_a, ready_file)

        # Sibling B selects the same handle, so it shares the sandbox and the
        # tracked destination with A.  Stop it (or let it finish if it already
        # ran concurrently) while A is held inside its mounted path.
        sibling_script = (
            "set -eu\n"
            f"test -d {shlex.quote(str(destination))}\n"
            f"echo sibling-ok-{marker}\n"
        )
        job_b = await _submit_headless(
            http,
            live,
            request_id=f"dest-race-b-{marker}",
            command=["/bin/sh", "-c", sibling_script],
            data_handles=[grant["handle"]],
            workspace={"scope": "shared", "mode": "rw"},
            walltime="00:10:00",
        )
        jobs.append(job_b)
        await _stop_or_wait(http, live, job_b)

        release_file.write_text("release\n", encoding="utf-8")
        terminal_a = await wait_job_terminal(http, live, job_a, timeout=300.0)
        logs_a = await job_logs(http, live, job_a)
        combined_a = _combined_job_text(terminal_a, logs_a)
        stderr_a = str(logs_a.get("stderr", ""))
        _assert_verifier_diagnostics(combined_a)
        assert "mount_verify_unavailable" not in combined_a, combined_a[-2000:]
        assert "data mount rejected" not in stderr_a, stderr_a[-2000:]
        assert logs_a.get("available") is True, logs_a
        result_a = logs_a.get("result") or {}
        assert result_a.get("exit_code") == 0, (result_a, logs_a)
        stdout_a = str(logs_a.get("stdout", ""))
        assert f"job-a-ok-{marker}" in stdout_a, stdout_a
        assert "barrier-timeout" not in stderr_a, stderr_a
        assert ready_file.is_file(), ready_file
        assert ready_file.read_text(encoding="utf-8") == "ready\n"
        assert final_file.is_file(), final_file
        assert final_file.read_text(encoding="utf-8") == f"final-{marker}\n"
        assert destination.is_dir() and not destination.is_symlink()
    finally:
        with contextlib.suppress(OSError):
            if release_file.parent.is_dir():
                release_file.write_text("cleanup\n", encoding="utf-8")
        for job_id in jobs:
            with contextlib.suppress(Exception):
                await _cancel_if_active(http, live, job_id)
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Deployed helper diagnostic guard and Apptainer stop-cleanup guard
# ---------------------------------------------------------------------------


def _deployed_helper(ctx: LiveStack) -> Path:
    config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
    deploy_dir = (
        config.get("targets", {})
        .get(LIVE, {})
        .get("bundle", {})
        .get("deploy-dir")
    )
    assert isinstance(deploy_dir, str) and deploy_dir.startswith("/"), deploy_dir
    helper = Path(deploy_dir) / "computemcp-container.sh"
    assert helper.is_file() and not helper.is_symlink(), helper
    return helper


def test_deployed_container_helper_reports_verifier_errno(ctx: LiveStack) -> None:
    text = _deployed_helper(ctx).read_text(encoding="utf-8")
    message_prefix = (
        "data mount rejected [mount_verify_unavailable]: "
        "cannot stat destination:"
    )
    # Match the single diagnostic echo line with the exact prefix; a later
    # sighting of mount_verify_unavailable must not satisfy the field checks.
    matching = [
        line
        for line in text.splitlines()
        if line.lstrip().startswith(('echo "', "echo '"))
        and message_prefix in line
    ]
    assert matching, "deployed helper lacks the destination stat verifier line"
    line = matching[0]
    for field in ("errno=", "dest=", "parent_state=", "mount_matches="):
        assert field in line, (
            f"deployed verifier diagnostic line lacks {field}: {line}"
        )


def _owner_token(job_id: str, state: Path) -> str:
    return hashlib.sha256(
        (job_id + "\0" + str(state)).encode("utf-8")
    ).hexdigest()[:32]


def _process_start_time(pid: int) -> int:
    data = Path(f"/proc/{pid}/stat").read_text(
        encoding="ascii", errors="replace"
    )
    return int(data[data.rfind(")") + 2 :].split()[19])


def _write_private_data_plan(
    state: Path,
    source: Path,
    destination: str,
    *,
    marker: str,
) -> Path:
    mount = {
        "handle": f"data_{marker}",
        "grant_id": f"dgrant_{marker}",
        "native_path": str(source),
        "mount_path": destination,
        "access": "rw",
        "resource_revision": 1,
        "grant_revision": 1,
    }
    payload = {
        "handles": [mount["handle"]],
        "mounts": [mount],
        "shared": False,
        "audience": [],
    }
    digest = "sha256:" + hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    plan = dict(payload)
    plan["plan_digest"] = digest
    path = state / "data-plan.json"
    path.write_text(
        json.dumps(
            plan,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
        + "\n",
        encoding="utf-8",
    )
    path.chmod(0o600)
    return path


def _write_headless_run_spec(state: Path, cwd: str = "/home/ubuntu") -> None:
    argv = state / "run.argv"
    argv.write_bytes(b"/bin/sh\x00-c\x00true\x00")
    argv.chmod(0o600)
    env_file = state / "run.env"
    env_file.write_bytes(b"")
    env_file.chmod(0o600)
    cwd_file = state / "run.cwd"
    cwd_file.write_text(cwd + "\n", encoding="utf-8")
    cwd_file.chmod(0o600)


def _container_helper_env(
    base: Path,
    *,
    sandbox: Path,
    state: Path,
    job_id: str,
    container_name: str,
    plan: Path | None,
    path_prefix: Path | None = None,
) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_")
    }
    if path_prefix is not None:
        env["PATH"] = f"{path_prefix}:{env.get('PATH', '')}".rstrip(":")
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "computemcp",
            "COMPUTEMCP_STORAGE_ROOT": str(base / "storage"),
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_HOST_HOME": str(base / "host-home"),
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_CONTAINER_NAME": container_name,
            "COMPUTEMCP_CONTAINER_PORT": "2222",
        }
    )
    if plan is not None:
        env["COMPUTEMCP_DATA_PLAN_FILE"] = str(plan)
    return env


def _wait_marker_lock_free(lock_path: Path, *, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        fd = os.open(lock_path, os.O_RDWR | os.O_NOFOLLOW)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
                return
        finally:
            os.close(fd)
        time.sleep(0.05)
    raise AssertionError(f"liveness marker lock stayed held: {lock_path}")


def _wait_holder_ready(
    holder: subprocess.Popen[str],
    ready: Path,
    *,
    timeout: float = 15.0,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if ready.is_file() and holder.poll() is None:
            return
        if holder.poll() is not None:
            out, err = holder.communicate()
            raise AssertionError(
                f"controlled holder exited before ready "
                f"rc={holder.returncode}: {out} {err}"
            )
        time.sleep(0.05)
    raise AssertionError(f"controlled holder did not become ready: {ready}")


def test_apptainer_deployed_stop_preserves_sibling_destination(
    ctx: LiveStack, tmp_path: Path
) -> None:
    """Apptainer-only real stop-cleanup guard for a shared destination.

    Docker and Podman have no destination tracking sidecar.  On Apptainer the
    batch script's writable-sandbox flock serializes live sibling jobs before
    prepare, so the gateway barrier test cannot publish a sibling reference
    while job A holds its mount.  This test therefore drives the deployed
    ``computemcp-container.sh`` on a fixture sandbox: the helper's
    run/prepare path publishes owner references for a foreign-host owner A and
    sibling B, a controlled holder keeps A's destination open while holding
    the writable-sandbox lock, and the helper's real ``stop`` path runs
    cleanup with B's token.

    Failure reasoning against the pre-fix parent (15cbaf6e1a8da1042885ff2ed011f009cbcfeaec): old
    ``apptainer_stop`` called cleanup without taking or checking the
    writable-sandbox lock, old cleanup deleted the invoking token's own
    references unconditionally, and old owner liveness treated a foreign-host
    marker with a free liveness lock as dead.  Old cleanup therefore removes
    B's reference and prunes A's unproven reference, rmdirs the empty
    destination while the holder keeps it in use, and drops the sidecar; the
    destination and A-owner assertions below fail.  With the fix, cleanup runs
    in shared mode because the holder owns the writable-sandbox lock, keeps
    the unproven A reference, removes only dead B, and leaves the destination
    intact.
    """
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer destination tracking stop-cleanup guard")
    helper = _deployed_helper(ctx)
    marker = uuid.uuid4().hex
    base = tmp_path.resolve()
    sandbox = base / "sandbox"
    sandbox.mkdir(mode=0o755)
    contract = sandbox / "etc" / "computemcp" / "runtime-contract"
    contract.parent.mkdir(parents=True)
    contract.write_text("2\n", encoding="utf-8")
    state_a = base / "state-a"
    state_a.mkdir(mode=0o700)
    state_b = base / "state-b"
    state_b.mkdir(mode=0o700)
    (base / "host-home").mkdir()
    source = base / "source"
    source.mkdir()
    source = source.resolve()
    destination_rel = f"srv/cmcp-dest-{marker}/output"
    destination = sandbox / destination_rel
    destination_container = "/" + destination_rel
    job_a = f"job-a-{marker}"
    job_b = f"job-b-{marker}"
    container_name = f"cmcp-dest-stop-{marker}"
    remote_host = f"remote-node-{marker}"
    plan_a = _write_private_data_plan(
        state_a, source, destination_container, marker=marker
    )
    plan_b = _write_private_data_plan(
        state_b, source, destination_container, marker=marker
    )
    _write_headless_run_spec(state_a)
    _write_headless_run_spec(state_b)

    fake_bin = base / "fake-bin"
    fake_bin.mkdir()
    fake_apptainer = fake_bin / "apptainer"
    fake_apptainer.write_text(
        "#!/bin/sh\n"
        'case "${1:-}" in\n'
        "  --version) echo 'apptainer version 1.6.1' ;;\n"
        "  instance) echo 'INSTANCES:' ;;\n"
        "  *) exit 0 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    fake_apptainer.chmod(0o755)

    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    token_a = _owner_token(job_a, state_a)
    token_b = _owner_token(job_b, state_b)
    marker_a = state_a / f"data-mount-dirs.active.{token_a}"
    marker_a_lock = state_a / f"data-mount-dirs.active.{token_a}.lock"

    holder_script = base / "holder.sh"
    holder_script.write_text(
        "set -eu\n"
        'exec 9>"$1"\n'
        "flock -n 9\n"
        'exec 8<"$2"\n'
        'cd "$2"\n'
        'printf \'ready\\n\' > "$3"\n'
        'while [ ! -e "$4" ]; do sleep 0.1; done\n',
        encoding="utf-8",
    )
    holder_script.chmod(0o755)
    holder_ready = base / "holder.ready"
    holder_release = base / "holder.release"
    sandbox_lock = Path(str(sandbox) + ".lock")
    holder: subprocess.Popen[str] | None = None
    try:
        env_a = _container_helper_env(
            base,
            sandbox=sandbox,
            state=state_a,
            job_id=job_a,
            container_name=container_name,
            plan=plan_a,
            path_prefix=fake_bin,
        )
        run_a = subprocess.run(
            ["bash", str(helper), "run"],
            env=env_a,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert run_a.returncode == 0, (run_a.stdout, run_a.stderr)
        assert destination.is_dir() and not destination.is_symlink(), destination
        assert sidecar.is_file() and not sidecar.is_symlink(), sidecar
        assert marker_a.is_file() and not marker_a.is_symlink(), marker_a
        assert marker_a_lock.is_file(), marker_a_lock
        _wait_marker_lock_free(marker_a_lock)

        holder = subprocess.Popen(
            [
                "bash",
                str(holder_script),
                str(sandbox_lock),
                str(destination),
                str(holder_ready),
                str(holder_release),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        _wait_holder_ready(holder, holder_ready)

        # Model A as a live owner on another host: the marker records the
        # controlled holder PID but a foreign host identity and a free
        # per-owner lock, so only the held writable-sandbox lock can show that
        # its death is unproven on this host.
        marker_doc = {
            "version": 2,
            "job": job_a,
            "sandbox": str(sandbox),
            "host": remote_host,
            "pid": holder.pid,
            "start_time": _process_start_time(holder.pid),
        }
        marker_a.write_text(
            json.dumps(
                marker_doc,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
            )
            + "\n",
            encoding="utf-8",
        )
        marker_a.chmod(0o600)

        env_b_run = _container_helper_env(
            base,
            sandbox=sandbox,
            state=state_b,
            job_id=job_b,
            container_name=container_name,
            plan=plan_b,
            path_prefix=fake_bin,
        )
        run_b = subprocess.run(
            ["bash", str(helper), "run"],
            env=env_b_run,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert run_b.returncode == 0, (run_b.stdout, run_b.stderr)
        run_b_output = run_b.stdout + "\n" + run_b.stderr
        assert "mount_verify_unavailable" not in run_b_output, run_b_output

        doc_before = json.loads(sidecar.read_text(encoding="utf-8"))
        entries_before = {
            entry["path"]: entry for entry in doc_before["entries"]
        }
        assert destination_rel in entries_before, doc_before
        assert token_b in entries_before[destination_rel]["owners"], doc_before
        assert destination.is_dir() and not destination.is_symlink(), destination
        marker_b_lock = state_b / f"data-mount-dirs.active.{token_b}.lock"
        assert marker_b_lock.is_file(), marker_b_lock
        _wait_marker_lock_free(marker_b_lock)

        env_b_stop = _container_helper_env(
            base,
            sandbox=sandbox,
            state=state_b,
            job_id=job_b,
            container_name=container_name,
            plan=None,
        )
        stop_b = subprocess.run(
            ["bash", str(helper), "stop"],
            env=env_b_stop,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert stop_b.returncode == 0, (stop_b.stdout, stop_b.stderr)
        stop_output = stop_b.stdout + "\n" + stop_b.stderr
        _assert_verifier_diagnostics(stop_output)
        assert "mount_verify_unavailable" not in stop_output, stop_output
        assert "data mount cleanup failed" not in stop_output, stop_output
        assert destination.is_dir() and not destination.is_symlink(), (
            f"stop cleanup removed the held destination {destination}: "
            f"{stop_output}"
        )
        assert holder.poll() is None, "controlled holder exited before release"
        assert os.readlink(f"/proc/{holder.pid}/cwd") == str(destination)
        assert sidecar.is_file() and not sidecar.is_symlink(), sidecar
        doc_after = json.loads(sidecar.read_text(encoding="utf-8"))
        entries_after = {
            entry["path"]: entry for entry in doc_after["entries"]
        }
        assert destination_rel in entries_after, doc_after
        assert entries_after[destination_rel]["owners"] == [token_a], doc_after
        assert doc_after["owners"].get(token_a) == {
            "job": job_a,
            "state": str(state_a),
        }, doc_after
        assert token_b not in doc_after["owners"], doc_after

        holder_release.write_text("release\n", encoding="utf-8")
        holder_out, holder_err = holder.communicate(timeout=10.0)
        assert holder.returncode == 0, (holder_out, holder_err)
        holder = None
    finally:
        if holder is not None:
            with contextlib.suppress(OSError):
                holder_release.write_text("release\n", encoding="utf-8")
            if holder.poll() is None:
                try:
                    holder.communicate(timeout=10.0)
                except subprocess.TimeoutExpired:
                    holder.kill()
                    holder.communicate(timeout=10.0)
            else:
                with contextlib.suppress(Exception):
                    holder.wait(timeout=1.0)
