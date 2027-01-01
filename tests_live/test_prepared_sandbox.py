# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live coverage for ``prepared_sandbox: true`` read-only sandbox reuse.

These tests run against the provisioned Apptainer fakeroot live stack and are
skipped on Docker/Podman.  They cover reader reuse of a persistent writable
sandbox with a per-job tmpfs overlay, rootfs write discard and isolation,
bounded tmpfs ENOSPC, gateway admission refusals in both directions, the
shared-storage marker backstop, reporting/writer-count fields and an optional
data-mount reader case.

Single-node scope: the live stack has one host and an ext4 ``/tmp`` storage
root, so overlap and marker checks exercise the real helper and gateway code
paths but cannot prove cross-node flock non-coherence or GPFS/fuse-overlayfs
behaviour.  The gateway admission test is real on one node because the job
store is centralized; the marker test is a real negative test of the
shared-storage backstop logic on one host, not of cross-host visibility.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import shlex
import shutil
import socket
import stat
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from data_fixtures import OUTPUT_INITIAL, DataTree
from live_helpers import (
    LiveHttp,
    LiveStack,
    Response,
    cancel_all_active_jobs,
    cancel_job,
    ensure_route,
    find_mountinfo,
    gatewayctl_ok,
    job_logs,
    job_status,
    mountinfo_is_readonly,
    require_ok,
    run_gatewayctl,
    slurm_inspect,
    wait_job_terminal,
)

pytestmark = pytest.mark.live

LIVE = "live"
_JOB_WAIT = 540.0


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _require_apptainer(ctx: LiveStack) -> None:
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer fakeroot prepared-sandbox test")


def _job_id(payload: dict[str, Any]) -> str:
    job_id = payload.get("job_id")
    if not job_id and isinstance(payload.get("job"), dict):
        job_id = payload["job"].get("job_id")
    assert isinstance(job_id, str) and job_id.startswith("job-"), payload
    return job_id


def _private_writable_sandbox(
    ctx: LiveStack, environment: str = "ubuntu"
) -> Path:
    env_root = (
        ctx.storage
        / "live"
        / "queues"
        / "cpu"
        / "environments"
        / environment
    )
    matches = sorted(
        path
        for path in env_root.glob("writable/*/agents/live/sandbox")
        if path.is_dir() and not path.is_symlink()
    )
    assert len(matches) == 1, (env_root, matches)
    return matches[0]


def _writer_marker(sandbox: Path) -> Path:
    return Path(str(sandbox) + ".writer")


def _readers_marker(sandbox: Path) -> Path:
    return Path(str(sandbox) + ".readers")


def _shared_file(ctx: LiveStack, name: str) -> Path:
    return ctx.homes / LIVE / "workspaces" / "shared" / name


def _file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
    except OSError as exc:
        return f"error:{exc.errno}"
    return digest.hexdigest()


def _sandbox_tree_hash(sandbox: Path) -> str:
    """Hash paths, types, modes, sizes, mtimes and regular-file content."""
    digest = hashlib.sha256()

    def update(kind: str, rel: str, details: str) -> None:
        digest.update(
            f"{kind}\0{rel}\0{details}\n".encode("utf-8", "surrogateescape")
        )

    stack = [sandbox]
    while stack:
        current = stack.pop()
        try:
            entries = sorted(os.scandir(current), key=lambda entry: entry.name)
        except OSError as exc:
            update("e", str(current.relative_to(sandbox)), f"errno={exc.errno}")
            continue
        for entry in entries:
            path = Path(entry.path)
            rel = path.relative_to(sandbox).as_posix()
            try:
                info = entry.stat(follow_symlinks=False)
            except OSError as exc:
                update("e", rel, f"errno={exc.errno}")
                continue
            mode = stat.S_IMODE(info.st_mode)
            if stat.S_ISLNK(info.st_mode):
                try:
                    target = os.readlink(path)
                except OSError as exc:
                    target = f"error:{exc.errno}"
                update("l", rel, f"mode={mode:o} target={target}")
            elif stat.S_ISDIR(info.st_mode):
                update("d", rel, f"mode={mode:o} mtime={info.st_mtime_ns}")
                stack.append(path)
            elif stat.S_ISREG(info.st_mode):
                if info.st_size > 32 * 1024 * 1024:
                    # Bound hashing time for large image files; size and mtime
                    # still detect any mutation of the sandbox lower.
                    content = f"large:{info.st_size}:{info.st_mtime_ns}"
                else:
                    content = _file_digest(path)
                update(
                    "f",
                    rel,
                    f"mode={mode:o} size={info.st_size} "
                    f"mtime={info.st_mtime_ns} sha256={content}",
                )
            else:
                update(
                    "o",
                    rel,
                    f"mode={mode:o} size={info.st_size} "
                    f"mtime={info.st_mtime_ns}",
                )
    return digest.hexdigest()


def _job_body(
    request_id: str,
    script: str,
    *,
    prepared_sandbox: bool = False,
    data_handles: list[str] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "queue": "cpu",
        "environment": "ubuntu",
        "request_id": request_id,
        "walltime": "00:05:00",
        "overrides": {"cpus-per-node": 1},
        "run_mode": "headless",
        "command": ["/bin/sh", "-c", script],
        "cwd": "/computemcp/workspace",
        "workspace": {"scope": "shared", "mode": "rw"},
    }
    # Absent flag takes the default writer path with the same plan digest;
    # present True marks a read-only reader.
    if prepared_sandbox:
        body["prepared_sandbox"] = True
    if data_handles is not None:
        body["data_handles"] = list(data_handles)
    return body


async def _submit(
    http: LiveHttp,
    token: str,
    *,
    request_id: str,
    script: str,
    prepared_sandbox: bool = False,
    data_handles: list[str] | None = None,
) -> str:
    response = await http.request(
        "POST",
        "/v1/targets/live/sbatch",
        token=token,
        json_body=_job_body(
            request_id,
            script,
            prepared_sandbox=prepared_sandbox,
            data_handles=data_handles,
        ),
        timeout=_JOB_WAIT,
    )
    return _job_id(require_ok(response, f"submit {request_id}"))


async def _wait_terminal_logs(
    http: LiveHttp, token: str, job_id: str, *, timeout: float = _JOB_WAIT
) -> tuple[int, str, str]:
    terminal = await wait_job_terminal(http, token, job_id, timeout=timeout)
    assert terminal.get("state") == "terminal", terminal
    logs = await job_logs(http, token, job_id)
    assert logs.get("available") is True, (job_id, logs)
    result = logs.get("result") or {}
    code = result.get("exit_code")
    assert isinstance(code, int) and not isinstance(code, bool), (
        job_id,
        result,
        logs,
    )
    return code, str(logs.get("stdout", "")), str(logs.get("stderr", ""))


def _assert_no_lock_activity(stdout: str, stderr: str) -> None:
    combined = stdout + "\n" + stderr
    assert "timed out waiting for the writable-sandbox lock" not in combined
    assert (
        "is busy; waiting for the current writer to finish." not in combined
    )
    assert "Acquired writable sandbox lock for" not in combined
    assert "prepared_sandbox requires a writable tmpfs overlay" not in combined


async def _cancel_jobs(
    http: LiveHttp, operator: str, jobs: list[str]
) -> None:
    for job_id in list(jobs):
        with contextlib.suppress(Exception):
            current = await job_status(http, operator, job_id)
            if current.get("state") != "terminal":
                await cancel_job(http, operator, job_id)
            await wait_job_terminal(http, operator, job_id, timeout=240.0)


def _remove_path(path: Path) -> None:
    with contextlib.suppress(OSError):
        if path.is_symlink() or path.is_file():
            path.unlink()
        elif path.is_dir():
            shutil.rmtree(path)


async def _wait_path_gone(path: Path, *, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while path.exists() or path.is_symlink():
        if time.monotonic() >= deadline:
            raise AssertionError(f"path still present after job terminal: {path}")
        await asyncio.sleep(0.1)


async def _wait_for_text(
    http: LiveHttp,
    token: str,
    job_id: str,
    path: Path,
    needle: str,
    *,
    timeout: float = 300.0,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file():
            text = path.read_text(encoding="utf-8", errors="replace")
            if needle in text:
                return
        current = await job_status(http, token, job_id)
        if current.get("state") == "terminal":
            logs = await job_logs(http, token, job_id)
            raise AssertionError(
                f"job {job_id} terminated before {needle!r} appeared in "
                f"{path}: {logs}"
            )
        await asyncio.sleep(0.2)
    raise AssertionError(
        f"timed out waiting for {needle!r} in {path} for job {job_id}"
    )


async def _list_job_ids(http: LiveHttp, token: str) -> set[str]:
    payload = require_ok(
        await http.request("GET", "/v1/jobs", token=token), "job list"
    )
    return {
        str(item["job_id"])
        for item in (payload.get("jobs") or [])
        if isinstance(item, dict) and item.get("job_id")
    }


async def _slurm_job_ids(http: LiveHttp, token: str) -> set[str]:
    page = await slurm_inspect(http, token, {"operation": "jobs", "queue": "cpu"})
    assert page.get("unavailable") is False, page
    return {
        str(row.get("scheduler_id"))
        for row in (page.get("rows") or [])
        if isinstance(row, dict) and row.get("scheduler_id") is not None
    }


def _assert_sandbox_busy(response: Response) -> dict[str, Any]:
    assert response.status == 409, (response.status, response.text[:1000])
    body = response.json()
    assert isinstance(body, dict), response.text[:1000]
    assert body.get("code") == "sandbox_busy", body
    message = body.get("message")
    assert isinstance(message, str) and "sandbox_busy" in message, body
    assert "job_id" not in body, body
    return body


def _create_host_marker(path: Path, job_id: str) -> None:
    contents = (
        f"job_id={job_id}\n"
        f"pid={os.getpid()}\n"
        f"host={socket.gethostname()}\n"
        f"at={int(time.time())}\n"
    )
    fd = os.open(
        path,
        os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
        0o600,
    )
    try:
        os.write(fd, contents.encode("utf-8"))
    finally:
        os.close(fd)


def _ensure_readers_dir(readers: Path) -> None:
    assert not readers.is_symlink(), readers
    readers.mkdir(mode=0o700, exist_ok=True)
    os.chmod(readers, 0o700)


def _cleanup_own_markers(sandbox: Path, job_ids: list[str]) -> None:
    writer = _writer_marker(sandbox)
    readers = _readers_marker(sandbox)
    if writer.is_file() and not writer.is_symlink():
        with contextlib.suppress(OSError):
            text = writer.read_text(encoding="utf-8", errors="replace")
            if any(f"job_id={job_id}" in text for job_id in job_ids):
                writer.unlink()
    if readers.is_dir() and not readers.is_symlink():
        for job_id in job_ids:
            with contextlib.suppress(OSError):
                (readers / job_id).unlink()
        with contextlib.suppress(OSError):
            readers.rmdir()


def _assert_markers_clear(sandbox: Path, job_ids: list[str]) -> None:
    writer = _writer_marker(sandbox)
    assert not writer.exists() and not writer.is_symlink(), (
        f"writer marker left behind: {writer}"
    )
    readers = _readers_marker(sandbox)
    for job_id in job_ids:
        marker = readers / job_id
        assert not marker.exists() and not marker.is_symlink(), marker
    if readers.exists():
        assert not any(readers.iterdir()), list(readers.iterdir())


def _request_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("request")
    return nested if isinstance(nested, dict) else payload


def _grant_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("grant")
    return nested if isinstance(nested, dict) else payload


async def _approve_data_path(
    ctx: LiveStack,
    http: LiveHttp,
    client: str,
    path: Path,
    *,
    access: str = "rw",
    flags: tuple[str, ...] = ("--read-write",),
) -> tuple[str, str]:
    body = {
        "target": LIVE,
        "path": str(path),
        "access": access,
        "reason": f"{client} needs {path} for prepared_sandbox live test",
    }
    response = await http.request(
        "POST", "/v1/data/requests", token=ctx.token(client), json_body=body
    )
    created = _request_obj(require_ok(response, "data request create"))
    request_id = created.get("request_id")
    assert isinstance(request_id, str) and request_id.startswith("dreq_"), (
        created
    )
    assert created.get("state") == "pending", created
    approved = await gatewayctl_ok(
        ctx, "operator", ["data-approve", request_id, *flags]
    )
    assert isinstance(approved, dict), approved
    req = _request_obj(approved)
    grant = _grant_obj(approved)
    handle = (
        req.get("resource_id")
        or req.get("handle")
        or grant.get("resource_id")
        or grant.get("handle")
    )
    grant_id = req.get("grant_id") or grant.get("grant_id")
    assert isinstance(handle, str) and handle.startswith("data_"), approved
    assert isinstance(grant_id, str) and grant_id.startswith("dgrant_"), approved
    return handle, grant_id


async def _revoke_safely(ctx: LiveStack, grant_id: str) -> None:
    with contextlib.suppress(Exception):
        await run_gatewayctl(
            ctx,
            "operator",
            ["data-revoke", grant_id, "--reason", "test cleanup"],
        )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


async def test_prepared_sandbox_readonly_reuse_parallel_readers(
    ctx: LiveStack, http: LiveHttp
) -> None:
    _require_apptainer(ctx)
    await ensure_route(ctx, http, LIVE)
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    sandbox = _private_writable_sandbox(ctx)
    run_id = uuid.uuid4().hex
    events_name = f"prepared-events-{run_id}.txt"
    events_path = _shared_file(ctx, events_name)
    prep_dir = f"cmcp-prepared-{run_id}"
    prep_host = sandbox / "opt" / prep_dir
    jobs: list[str] = []
    try:
        prepare_script = (
            "set -eu\n"
            f"mkdir -p /opt/{prep_dir}\n"
            f"printf 'prepared-%s\\n' {shlex.quote(run_id)} "
            f"> /opt/{prep_dir}/marker\n"
            "printf 'prepared-writer-ok\\n'\n"
        )
        writer = await _submit(
            http,
            token,
            request_id=f"prepared-writer-{run_id}",
            script=prepare_script,
        )
        jobs.append(writer)
        code, stdout, stderr = await _wait_terminal_logs(http, token, writer)
        assert code == 0, (code, stdout, stderr)
        assert "prepared-writer-ok" in stdout, (stdout, stderr)
        prep_marker_host = prep_host / "marker"
        assert prep_marker_host.is_file() and not prep_marker_host.is_symlink()
        assert prep_marker_host.read_text(encoding="utf-8") == (
            f"prepared-{run_id}\n"
        )
        await _wait_path_gone(_writer_marker(sandbox))
        hash_before = _sandbox_tree_hash(sandbox)

        markers = [f"a-{run_id}", f"b-{run_id}"]

        async def submit_reader(index: int) -> tuple[str, str]:
            marker = markers[index]
            peer = markers[1 - index]
            script = (
                "set -eu\n"
                f"events={shlex.quote('/computemcp/workspace/' + events_name)}\n"
                f"test -f /opt/{prep_dir}/marker\n"
                f"test \"$(cat /opt/{prep_dir}/marker)\" = "
                f"'prepared-{run_id}'\n"
                f"printf 'start %s %s\\n' {shlex.quote(marker)} "
                "\"$(date +%s%N)\" >> \"$events\"\n"
                "i=0\n"
                f"while ! grep -q '^start {peer} ' \"$events\" 2>/dev/null; do\n"
                "  i=$((i+1))\n"
                "  if [ \"$i\" -ge 225 ]; then\n"
                "    echo 'barrier-timeout' >&2\n"
                "    exit 4\n"
                "  fi\n"
                "  sleep 0.2\n"
                "done\n"
                f"printf 'seen-peer %s\\n' {shlex.quote(marker)} >> \"$events\"\n"
                f"printf 'end %s %s\\n' {shlex.quote(marker)} "
                "\"$(date +%s%N)\" >> \"$events\"\n"
                f"printf 'reader-done:%s\\n' {shlex.quote(marker)}\n"
            )
            job_id = await _submit(
                http,
                token,
                request_id=f"prepared-reader-{marker}",
                script=script,
                prepared_sandbox=True,
            )
            jobs.append(job_id)
            return marker, job_id

        pair = await asyncio.gather(submit_reader(0), submit_reader(1))
        terminals = await asyncio.gather(
            *[
                wait_job_terminal(http, token, job_id, timeout=_JOB_WAIT)
                for _marker, job_id in pair
            ]
        )
        for terminal in terminals:
            assert terminal.get("state") == "terminal", terminal
        for marker, job_id in pair:
            logs = await job_logs(http, token, job_id)
            assert logs.get("available") is True, (job_id, logs)
            result = logs.get("result") or {}
            code = result.get("exit_code")
            stdout = str(logs.get("stdout", ""))
            stderr = str(logs.get("stderr", ""))
            assert code == 0, (job_id, marker, code, stdout, stderr)
            assert f"reader-done:{marker}" in stdout, (job_id, stdout)
            _assert_no_lock_activity(stdout, stderr)

        assert events_path.is_file(), events_path
        lines = [
            line
            for line in events_path.read_text(encoding="utf-8").splitlines()
            if line
        ]
        starts: dict[str, int] = {}
        ends: dict[str, int] = {}
        seen: set[str] = set()
        for line in lines:
            parts = line.split()
            if parts[0] == "start":
                assert len(parts) == 3, line
                starts[parts[1]] = int(parts[2])
            elif parts[0] == "end":
                assert len(parts) == 3, line
                ends[parts[1]] = int(parts[2])
            elif parts[0] == "seen-peer":
                assert len(parts) == 2, line
                seen.add(parts[1])
            else:
                raise AssertionError(line)
        assert set(starts) == set(markers), lines
        assert set(ends) == set(markers), lines
        assert seen == set(markers), lines
        for marker in markers:
            assert starts[marker] < ends[marker], lines
        # Both readers were inside their commands before either one ended.
        assert max(starts.values()) < min(ends.values()), (starts, ends, lines)

        hash_after = _sandbox_tree_hash(sandbox)
        assert hash_after == hash_before, (
            "prepared_sandbox reader mutated the persistent sandbox"
        )
        for _marker, job_id in pair:
            await _wait_path_gone(_readers_marker(sandbox) / job_id)
        _assert_markers_clear(sandbox, jobs)
    finally:
        await _cancel_jobs(http, operator, jobs)
        _cleanup_own_markers(sandbox, jobs)
        _remove_path(events_path)
        _remove_path(prep_host)


async def test_prepared_sandbox_rootfs_write_discard_and_no_cross_visibility(
    ctx: LiveStack, http: LiveHttp
) -> None:
    _require_apptainer(ctx)
    await ensure_route(ctx, http, LIVE)
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    sandbox = _private_writable_sandbox(ctx)
    run_id = uuid.uuid4().hex
    dir_a = f"cmcp-prep-a-{run_id}"
    dir_b = f"cmcp-prep-b-{run_id}"
    tmp_a = f"cmcp-reader-tmp-{run_id}-a"
    tmp_b = f"cmcp-reader-tmp-{run_id}-b"
    run_a = f"cmcp-reader-run-{run_id}-a"
    run_b = f"cmcp-reader-run-{run_id}-b"
    ws_dir = _shared_file(ctx, f"prepared-iso-{run_id}")
    jobs: list[str] = []
    try:
        ws_dir.mkdir(parents=True, mode=0o755)
        hash_before = _sandbox_tree_hash(sandbox)

        async def submit_side(side: str) -> tuple[str, str]:
            own_dir, peer_dir = (dir_a, dir_b) if side == "a" else (dir_b, dir_a)
            own_file = "x" if side == "a" else "y"
            peer_file = "y" if side == "a" else "x"
            own_tmp, peer_tmp = (tmp_a, tmp_b) if side == "a" else (tmp_b, tmp_a)
            own_run, peer_run = (run_a, run_b) if side == "a" else (run_b, run_a)
            peer_side = "b" if side == "a" else "a"
            script = (
                "set -eu\n"
                f"mkdir -p /opt/{own_dir}\n"
                f"printf 'rootfs-{side}\\n' > /opt/{own_dir}/{own_file}\n"
                f"printf 'tmp-{side}\\n' > /tmp/{own_tmp}\n"
                f"printf 'run-{side}\\n' > /run/{own_run}\n"
                f"printf 'ready\\n' > "
                f"/computemcp/workspace/{ws_dir.name}/ready-{side}\n"
                "i=0\n"
                f"while [ ! -e /computemcp/workspace/{ws_dir.name}/ready-{peer_side} ]; do\n"
                "  i=$((i+1))\n"
                "  if [ \"$i\" -ge 225 ]; then\n"
                "    echo 'barrier-timeout' >&2\n"
                "    exit 4\n"
                "  fi\n"
                "  sleep 0.2\n"
                "done\n"
                f"test ! -e /opt/{peer_dir}/{peer_file}\n"
                f"test ! -e /tmp/{peer_tmp}\n"
                f"test ! -e /run/{peer_run}\n"
                f"test \"$(cat /opt/{own_dir}/{own_file})\" = 'rootfs-{side}'\n"
                f"test \"$(cat /tmp/{own_tmp})\" = 'tmp-{side}'\n"
                f"test \"$(cat /run/{own_run})\" = 'run-{side}'\n"
                f"printf 'reader-iso-{side}-ok\\n'\n"
            )
            job_id = await _submit(
                http,
                token,
                request_id=f"prepared-iso-{side}-{run_id}",
                script=script,
                prepared_sandbox=True,
            )
            jobs.append(job_id)
            return side, job_id

        pair = await asyncio.gather(submit_side("a"), submit_side("b"))
        for side, job_id in pair:
            terminal = await wait_job_terminal(
                http, token, job_id, timeout=_JOB_WAIT
            )
            assert terminal.get("state") == "terminal", terminal
            logs = await job_logs(http, token, job_id)
            assert logs.get("available") is True, (job_id, logs)
            result = logs.get("result") or {}
            code = result.get("exit_code")
            stdout = str(logs.get("stdout", ""))
            stderr = str(logs.get("stderr", ""))
            assert code == 0, (job_id, side, code, stdout, stderr)
            assert f"reader-iso-{side}-ok" in stdout, (job_id, stdout)
            _assert_no_lock_activity(stdout, stderr)

        # Rootfs writes happened only in per-job overlays, never on the host.
        for rel in ((dir_a, "x"), (dir_b, "y")):
            host_path = sandbox / "opt" / rel[0] / rel[1]
            assert not host_path.exists(), host_path
        for subdir, name in (
            ("tmp", tmp_a),
            ("tmp", tmp_b),
            ("run", run_a),
            ("run", run_b),
        ):
            host_path = sandbox / subdir / name
            assert not host_path.exists(), host_path
        assert _sandbox_tree_hash(sandbox) == hash_before, (
            "reader rootfs or /tmp or /run writes leaked into the host sandbox"
        )
        _assert_markers_clear(sandbox, jobs)
    finally:
        await _cancel_jobs(http, operator, jobs)
        _cleanup_own_markers(sandbox, jobs)
        _remove_path(ws_dir)
        for path in (
            sandbox / "opt" / dir_a,
            sandbox / "opt" / dir_b,
            sandbox / "tmp" / tmp_a,
            sandbox / "tmp" / tmp_b,
            sandbox / "run" / run_a,
            sandbox / "run" / run_b,
        ):
            _remove_path(path)


async def test_prepared_sandbox_tmpfs_enospc_bounds_upper(
    ctx: LiveStack, http: LiveHttp
) -> None:
    _require_apptainer(ctx)
    await ensure_route(ctx, http, LIVE)
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    sandbox = _private_writable_sandbox(ctx)
    run_id = uuid.uuid4().hex
    big_dir = f"cmcp-enospc-{run_id}"
    jobs: list[str] = []
    try:
        hash_before = _sandbox_tree_hash(sandbox)
        script = (
            "set -u\n"
            f"mkdir -p /opt/{big_dir}\n"
            f"printf 'small-ok\\n' > /opt/{big_dir}/small.txt\n"
            "echo small-written\n"
            f"dd if=/dev/zero of=/opt/{big_dir}/big.bin bs=1M count=128\n"
            "rc=$?\n"
            "echo dd-rc=$rc\n"
            "exit $rc\n"
        )
        job_id = await _submit(
            http,
            token,
            request_id=f"prepared-enospc-{run_id}",
            script=script,
            prepared_sandbox=True,
        )
        jobs.append(job_id)
        code, stdout, stderr = await _wait_terminal_logs(http, token, job_id)
        combined = stdout + "\n" + stderr
        assert code != 0, (code, stdout, stderr)
        assert code != 75, (code, stdout, stderr)
        assert "small-written" in stdout, (code, stdout, stderr)
        assert "No space left on device" in combined, (code, stdout, stderr)
        assert "Read-only file system" not in combined, (code, stdout, stderr)
        _assert_no_lock_activity(stdout, stderr)
        assert not (sandbox / "opt" / big_dir).exists(), big_dir

        follow_script = "set -eu\nprintf 'reader-followup-ok\\n'\n"
        follow = await _submit(
            http,
            token,
            request_id=f"prepared-enospc-follow-{run_id}",
            script=follow_script,
            prepared_sandbox=True,
        )
        jobs.append(follow)
        code, stdout, stderr = await _wait_terminal_logs(http, token, follow)
        assert code == 0, (code, stdout, stderr)
        assert "reader-followup-ok" in stdout, (stdout, stderr)
        _assert_no_lock_activity(stdout, stderr)
        assert _sandbox_tree_hash(sandbox) == hash_before, (
            "ENOSPC probe mutated the host sandbox"
        )
        _assert_markers_clear(sandbox, jobs)
    finally:
        await _cancel_jobs(http, operator, jobs)
        _cleanup_own_markers(sandbox, jobs)
        _remove_path(sandbox / "opt" / big_dir)


async def test_prepared_sandbox_admission_refuses_reader_writer_both_directions(
    ctx: LiveStack, http: LiveHttp
) -> None:
    _require_apptainer(ctx)
    await ensure_route(ctx, http, LIVE)
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    sandbox = _private_writable_sandbox(ctx)
    run_id = uuid.uuid4().hex
    writer_gate_name = f"prepared-writer-gate-{run_id}"
    reader_gate_name = f"prepared-reader-gate-{run_id}"
    writer_started_name = f"prepared-writer-started-{run_id}"
    reader_started_name = f"prepared-reader-started-{run_id}"
    writer_gate = _shared_file(ctx, writer_gate_name)
    reader_gate = _shared_file(ctx, reader_gate_name)
    writer_started = _shared_file(ctx, writer_started_name)
    reader_started = _shared_file(ctx, reader_started_name)
    jobs: list[str] = []
    created: list[Path] = [
        writer_gate,
        reader_gate,
        writer_started,
        reader_started,
    ]
    try:
        writer_script = (
            "set -eu\n"
            f"printf 'started\\n' > /computemcp/workspace/{writer_started_name}\n"
            "i=0\n"
            f"while [ ! -e /computemcp/workspace/{writer_gate_name} ]; do\n"
            "  i=$((i+1))\n"
            "  if [ \"$i\" -ge 180 ]; then\n"
            "    echo 'gate-timeout' >&2\n"
            "    exit 5\n"
            "  fi\n"
            "  sleep 1\n"
            "done\n"
            "printf 'writer-released\\n'\n"
        )
        writer = await _submit(
            http,
            token,
            request_id=f"admission-writer-{run_id}",
            script=writer_script,
        )
        jobs.append(writer)
        await _wait_for_text(
            http, token, writer, writer_started, "started", timeout=300.0
        )

        # The gateway job store is centralized, so this refusal is real
        # cross-node coverage even on the single-host live stack.
        ids_before = await _list_job_ids(http, operator)
        slurm_before = await _slurm_job_ids(http, operator)
        refused_reader_body = _job_body(
            f"admission-refused-reader-{run_id}",
            "echo must-not-run",
            prepared_sandbox=True,
        )
        refused_reader = await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=token,
            json_body=refused_reader_body,
            timeout=_JOB_WAIT,
        )
        _assert_sandbox_busy(refused_reader)
        assert await _list_job_ids(http, operator) == ids_before
        assert await _slurm_job_ids(http, operator) == slurm_before

        writer_gate.write_text("release\n", encoding="utf-8")
        code, stdout, stderr = await _wait_terminal_logs(http, token, writer)
        assert code == 0, (code, stdout, stderr)
        assert "writer-released" in stdout, (stdout, stderr)
        await _wait_path_gone(_writer_marker(sandbox))

        reader_script = (
            "set -eu\n"
            f"printf 'started\\n' > /computemcp/workspace/{reader_started_name}\n"
            "i=0\n"
            f"while [ ! -e /computemcp/workspace/{reader_gate_name} ]; do\n"
            "  i=$((i+1))\n"
            "  if [ \"$i\" -ge 180 ]; then\n"
            "    echo 'gate-timeout' >&2\n"
            "    exit 5\n"
            "  fi\n"
            "  sleep 1\n"
            "done\n"
            "printf 'reader-released\\n'\n"
        )
        reader = await _submit(
            http,
            token,
            request_id=f"admission-reader-{run_id}",
            script=reader_script,
            prepared_sandbox=True,
        )
        jobs.append(reader)
        await _wait_for_text(
            http, token, reader, reader_started, "started", timeout=300.0
        )

        ids_before = await _list_job_ids(http, operator)
        slurm_before = await _slurm_job_ids(http, operator)
        refused_writer_body = _job_body(
            f"admission-refused-writer-{run_id}",
            "echo must-not-run",
            prepared_sandbox=False,
        )
        refused_writer = await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=token,
            json_body=refused_writer_body,
            timeout=_JOB_WAIT,
        )
        _assert_sandbox_busy(refused_writer)
        assert await _list_job_ids(http, operator) == ids_before
        assert await _slurm_job_ids(http, operator) == slurm_before

        # Clean direction: a second reader is admitted while a reader is
        # non-terminal (readers never block readers).
        allowed_marker = f"allowed-{run_id}"
        allowed_reader = await _submit(
            http,
            token,
            request_id=f"admission-allowed-reader-{run_id}",
            script=(
                "set -eu\n"
                f"printf 'reader-done:{allowed_marker}\\n'\n"
            ),
            prepared_sandbox=True,
        )
        jobs.append(allowed_reader)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, allowed_reader
        )
        assert code == 0, (code, stdout, stderr)
        assert f"reader-done:{allowed_marker}" in stdout, (stdout, stderr)
        _assert_no_lock_activity(stdout, stderr)

        reader_gate.write_text("release\n", encoding="utf-8")
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, reader, timeout=_JOB_WAIT
        )
        assert code == 0, (code, stdout, stderr)
        assert "reader-released" in stdout, (stdout, stderr)
        _assert_no_lock_activity(stdout, stderr)
        await _wait_path_gone(_readers_marker(sandbox) / reader)

        # Clean direction: a writer is admitted again once readers are gone.
        restored_writer = await _submit(
            http,
            token,
            request_id=f"admission-restored-writer-{run_id}",
            script="set -eu\nprintf 'writer-after-ok\\n'\n",
        )
        jobs.append(restored_writer)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, restored_writer
        )
        assert code == 0, (code, stdout, stderr)
        assert "writer-after-ok" in stdout, (stdout, stderr)
        await _wait_path_gone(_writer_marker(sandbox))
        _assert_markers_clear(sandbox, jobs)
    finally:
        await _cancel_jobs(http, operator, jobs)
        _cleanup_own_markers(sandbox, jobs)
        for path in created:
            _remove_path(path)


async def test_prepared_sandbox_marker_backstop_refusals(
    ctx: LiveStack, http: LiveHttp
) -> None:
    _require_apptainer(ctx)
    await ensure_route(ctx, http, LIVE)
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    sandbox = _private_writable_sandbox(ctx)
    writer_marker = _writer_marker(sandbox)
    readers_dir = _readers_marker(sandbox)
    run_id = uuid.uuid4().hex
    ws_prefix = f"prepared-marker-{run_id}"
    jobs: list[str] = []
    created_markers: list[Path] = []
    sentinels: list[Path] = []
    try:
        assert not writer_marker.exists() and not writer_marker.is_symlink(), (
            f"leftover writer marker before marker test: {writer_marker}"
        )
        if readers_dir.exists():
            assert not any(readers_dir.iterdir()), list(readers_dir.iterdir())

        # Prepare one real terminal job id for the stale-reader-marker prune.
        terminal_sentinel = _shared_file(ctx, f"{ws_prefix}-terminal")
        sentinels.append(terminal_sentinel)
        terminal_writer = await _submit(
            http,
            token,
            request_id=f"marker-terminal-{run_id}",
            script=(
                "set -eu\n"
                f"printf 'terminal\\n' > /computemcp/workspace/{terminal_sentinel.name}\n"
                "printf 'terminal-writer-ok\\n'\n"
            ),
        )
        jobs.append(terminal_writer)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, terminal_writer
        )
        assert code == 0, (code, stdout, stderr)
        assert "terminal-writer-ok" in stdout, (stdout, stderr)
        assert terminal_sentinel.is_file(), terminal_sentinel
        await _wait_path_gone(writer_marker)
        # Contract §4.3: writer-acquire prunes reader markers whose job state
        # dir under the shared storage root carries terminal.json.  The live
        # stack gateway job store state root is separate, so T3/T6 must make
        # this file present under the shared storage state dir.
        terminal_state = (
            ctx.storage / LIVE / "state" / "jobs" / terminal_writer / "terminal.json"
        )
        assert terminal_state.is_file() and not terminal_state.is_symlink(), (
            "contract §4.3 requires terminal.json at "
            f"{terminal_state} for stale reader marker pruning"
        )

        # (1) A host-created <sandbox>.writer blocks a reader with exit 75.
        # On one host the marker is directly visible; this still exercises the
        # real reader-acquire marker logic, which the node-local flock does
        # not guard.
        _create_host_marker(writer_marker, f"host-writer-{run_id}")
        created_markers.append(writer_marker)
        reader_sentinel = _shared_file(ctx, f"{ws_prefix}-reader-side-effect")
        sentinels.append(reader_sentinel)
        blocked_reader = await _submit(
            http,
            token,
            request_id=f"marker-blocked-reader-{run_id}",
            script=(
                "set -eu\n"
                f"printf 'side-effect\\n' > /computemcp/workspace/{reader_sentinel.name}\n"
                "printf 'reader-ran\\n'\n"
            ),
            prepared_sandbox=True,
        )
        jobs.append(blocked_reader)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, blocked_reader
        )
        assert code == 75, (code, stdout, stderr)
        assert "Prepared sandbox" in stderr, (stdout, stderr)
        assert "is being written; refusing a reader." in stderr, (stdout, stderr)
        assert not reader_sentinel.exists(), reader_sentinel
        assert writer_marker.is_file() and not writer_marker.is_symlink(), (
            "an existing writer marker must not be removed by a reader"
        )
        await _wait_path_gone(readers_dir / blocked_reader)
        writer_marker.unlink()
        created_markers.remove(writer_marker)

        # (2) A reader marker for an unknown (non-terminal) job blocks a
        # writer with exit 75 and must not be pruned.
        _ensure_readers_dir(readers_dir)
        unknown_reader = f"orphan-reader-{run_id}"
        unknown_marker = readers_dir / unknown_reader
        _create_host_marker(unknown_marker, unknown_reader)
        created_markers.append(unknown_marker)
        writer_sentinel = _shared_file(ctx, f"{ws_prefix}-writer-side-effect")
        sentinels.append(writer_sentinel)
        blocked_writer = await _submit(
            http,
            token,
            request_id=f"marker-blocked-writer-{run_id}",
            script=(
                "set -eu\n"
                f"printf 'side-effect\\n' > /computemcp/workspace/{writer_sentinel.name}\n"
                "printf 'writer-ran\\n'\n"
            ),
        )
        jobs.append(blocked_writer)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, blocked_writer
        )
        assert code == 75, (code, stdout, stderr)
        assert "Prepared sandbox" in stderr, (stdout, stderr)
        assert (
            "is busy: readers are active or a writer marker is present."
            in stderr
        ), (stdout, stderr)
        assert not writer_sentinel.exists(), writer_sentinel
        assert not writer_marker.exists(), (
            "writer-acquire must roll back its marker when readers exist"
        )
        assert unknown_marker.is_file(), (
            "unknown reader marker must remain (treated as live)"
        )
        unknown_marker.unlink()
        created_markers.remove(unknown_marker)

        # (3) A stale reader marker of a terminal job is pruned by a writer.
        stale_terminal_marker = readers_dir / terminal_writer
        _create_host_marker(stale_terminal_marker, terminal_writer)
        created_markers.append(stale_terminal_marker)
        prune_sentinel = _shared_file(ctx, f"{ws_prefix}-prune")
        sentinels.append(prune_sentinel)
        prune_writer = await _submit(
            http,
            token,
            request_id=f"marker-prune-{run_id}",
            script=(
                "set -eu\n"
                f"printf 'pruned\\n' > /computemcp/workspace/{prune_sentinel.name}\n"
                "printf 'writer-prune-ok\\n'\n"
            ),
        )
        jobs.append(prune_writer)
        code, stdout, stderr = await _wait_terminal_logs(http, token, prune_writer)
        assert code == 0, (code, stdout, stderr)
        assert "writer-prune-ok" in stdout, (stdout, stderr)
        assert prune_sentinel.is_file(), prune_sentinel
        assert not stale_terminal_marker.exists(), (
            "terminal reader marker must be pruned by a writer"
        )
        created_markers.remove(stale_terminal_marker)
        await _wait_path_gone(writer_marker)

        # (4) A stale writer marker is never auto-pruned and refuses writers.
        _create_host_marker(writer_marker, f"stale-writer-{run_id}")
        created_markers.append(writer_marker)
        stale_sentinel = _shared_file(ctx, f"{ws_prefix}-stale")
        sentinels.append(stale_sentinel)
        stale_blocked = await _submit(
            http,
            token,
            request_id=f"marker-stale-writer-{run_id}",
            script=(
                "set -eu\n"
                f"printf 'stale\\n' > /computemcp/workspace/{stale_sentinel.name}\n"
                "printf 'writer-ran\\n'\n"
            ),
        )
        jobs.append(stale_blocked)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, stale_blocked
        )
        assert code == 75, (code, stdout, stderr)
        assert "Prepared sandbox" in stderr, (stdout, stderr)
        assert "is busy" in stderr, (stdout, stderr)
        assert not stale_sentinel.exists(), stale_sentinel
        assert writer_marker.is_file(), "stale writer marker must not be pruned"
        writer_marker.unlink()
        created_markers.remove(writer_marker)

        # (5) Removing the markers restores normal reader and writer operation.
        restored_reader = await _submit(
            http,
            token,
            request_id=f"marker-restored-reader-{run_id}",
            script="set -eu\nprintf 'reader-restored-ok\\n'\n",
            prepared_sandbox=True,
        )
        jobs.append(restored_reader)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, restored_reader
        )
        assert code == 0, (code, stdout, stderr)
        assert "reader-restored-ok" in stdout, (stdout, stderr)
        _assert_no_lock_activity(stdout, stderr)

        restored_writer = await _submit(
            http,
            token,
            request_id=f"marker-restored-writer-{run_id}",
            script="set -eu\nprintf 'writer-restored-ok\\n'\n",
        )
        jobs.append(restored_writer)
        code, stdout, stderr = await _wait_terminal_logs(
            http, token, restored_writer
        )
        assert code == 0, (code, stdout, stderr)
        assert "writer-restored-ok" in stdout, (stdout, stderr)
        await _wait_path_gone(writer_marker)
        for job_id in (
            terminal_writer,
            blocked_writer,
            prune_writer,
            restored_reader,
            restored_writer,
        ):
            await _wait_path_gone(readers_dir / job_id)
        _assert_markers_clear(sandbox, jobs)
    finally:
        await _cancel_jobs(http, operator, jobs)
        for path in created_markers:
            _remove_path(path)
        _cleanup_own_markers(sandbox, jobs)
        if readers_dir.exists() and not readers_dir.is_symlink():
            with contextlib.suppress(OSError):
                readers_dir.rmdir()
        for path in sentinels:
            _remove_path(path)


async def test_prepared_sandbox_reporting_and_writer_count_exclusion(
    ctx: LiveStack, http: LiveHttp
) -> None:
    _require_apptainer(ctx)
    await ensure_route(ctx, http, LIVE)
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    sandbox = _private_writable_sandbox(ctx)
    run_id = uuid.uuid4().hex
    gate_name = f"prepared-report-gate-{run_id}"
    started_name = f"prepared-report-started-{run_id}"
    gate_path = _shared_file(ctx, gate_name)
    started_path = _shared_file(ctx, started_name)
    jobs: list[str] = []
    try:
        async def get_preview(body: dict[str, Any]) -> dict[str, Any]:
            payload = require_ok(
                await http.request(
                    "POST",
                    "/v1/targets/live/preview",
                    token=token,
                    json_body=body,
                ),
                "preview",
            )
            assert isinstance(payload, dict), payload
            return payload

        async def get_status_usage() -> dict[str, Any]:
            payload = require_ok(
                await http.request(
                    "GET", "/v1/targets/live", token=token
                ),
                "target status",
            )
            usage = payload.get("usage")
            assert isinstance(usage, dict), payload
            return usage

        def assert_top(
            payload: dict[str, Any],
            expected: int | None,
            behavior: str,
        ) -> None:
            assert payload.get("writable_concurrency") == expected, payload
            assert payload.get("queue_behavior") == behavior, payload
            budgets = payload.get("budgets")
            if isinstance(budgets, dict):
                assert budgets.get("writable_concurrency") == expected, budgets
                assert budgets.get("queue_behavior") == behavior, budgets

        preview_default = await get_preview(
            {"queue": "cpu", "environment": "ubuntu"}
        )
        assert_top(preview_default, 1, "serialized")
        assert "prepared_sandbox" not in preview_default, preview_default

        preview_reader = await get_preview(
            {
                "queue": "cpu",
                "environment": "ubuntu",
                "prepared_sandbox": True,
            }
        )
        assert_top(preview_reader, None, "parallel")
        assert preview_reader.get("prepared_sandbox") is True, preview_reader
        # The nested usage report still describes the Apptainer fakeroot
        # environment (writer concurrency 1); readers contribute no writers.
        nested = preview_reader.get("usage")
        assert isinstance(nested, dict), preview_reader
        nested_queue = (nested.get("queues") or {}).get("cpu") or {}
        assert nested["target"]["writable_concurrency"] == 1, nested
        assert nested_queue.get("writable_concurrency") == 1, nested
        assert nested["target"]["active_writers"] == 0, nested
        assert nested["target"]["queued_writers"] == 0, nested
        assert nested_queue.get("active_writers") == 0, nested
        assert nested_queue.get("queued_writers") == 0, nested

        script = (
            "set -eu\n"
            f"printf 'started\\n' > /computemcp/workspace/{started_name}\n"
            "i=0\n"
            f"while [ ! -e /computemcp/workspace/{gate_name} ]; do\n"
            "  i=$((i+1))\n"
            "  if [ \"$i\" -ge 180 ]; then\n"
            "    echo 'gate-timeout' >&2\n"
            "    exit 5\n"
            "  fi\n"
            "  sleep 1\n"
            "done\n"
            "printf 'reader-released\\n'\n"
        )
        reader = await _submit(
            http,
            token,
            request_id=f"report-reader-{run_id}",
            script=script,
            prepared_sandbox=True,
        )
        jobs.append(reader)
        await _wait_for_text(
            http, token, reader, started_path, "started", timeout=300.0
        )

        deadline = time.monotonic() + 30.0
        usage: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            usage = await get_status_usage()
            target = usage.get("target") or {}
            if int(target.get("used", 0)) >= 1:
                break
            await asyncio.sleep(0.5)
        else:
            raise AssertionError(
                f"active reader was not reflected in usage: {usage}"
            )
        assert usage is not None
        target = usage["target"]
        queue = usage["queues"]["cpu"]
        assert int(target.get("used", 0)) >= 1, usage
        for entry in (target, queue):
            assert entry.get("writable_concurrency") == 1, usage
            assert entry.get("active_writers") == 0, usage
            assert entry.get("queued_writers") == 0, usage
        for _name, entry in (usage.get("environments") or {}).items():
            if isinstance(entry, dict):
                assert entry.get("active_writers") == 0, usage
                assert entry.get("queued_writers") == 0, usage

        preview_active = await get_preview(
            {
                "queue": "cpu",
                "environment": "ubuntu",
                "prepared_sandbox": True,
            }
        )
        assert_top(preview_active, None, "parallel")
        assert preview_active.get("prepared_sandbox") is True, preview_active
        active_usage = preview_active.get("usage") or {}
        assert active_usage["target"]["active_writers"] == 0, active_usage
        assert active_usage["target"]["queued_writers"] == 0, active_usage
        assert active_usage["target"]["writable_concurrency"] == 1, active_usage

        gate_path.write_text("release\n", encoding="utf-8")
        code, stdout, stderr = await _wait_terminal_logs(http, token, reader)
        assert code == 0, (code, stdout, stderr)
        assert "reader-released" in stdout, (stdout, stderr)
        _assert_no_lock_activity(stdout, stderr)
        await _wait_path_gone(_readers_marker(sandbox) / reader)

        preview_default_after = await get_preview(
            {"queue": "cpu", "environment": "ubuntu"}
        )
        assert_top(preview_default_after, 1, "serialized")
        assert "prepared_sandbox" not in preview_default_after, (
            preview_default_after
        )
        usage_after = await get_status_usage()
        for entry in (usage_after["target"], usage_after["queues"]["cpu"]):
            assert entry.get("active_writers") == 0, usage_after
            assert entry.get("queued_writers") == 0, usage_after
        _assert_markers_clear(sandbox, jobs)
    finally:
        await _cancel_jobs(http, operator, jobs)
        _cleanup_own_markers(sandbox, jobs)
        _remove_path(gate_path)
        _remove_path(started_path)


async def test_prepared_sandbox_data_mount_without_sandbox_destination(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    _require_apptainer(ctx)
    await ensure_route(ctx, http, LIVE)
    token = ctx.token("live")
    operator = ctx.token("operator")
    await cancel_all_active_jobs(http, operator)
    sandbox = _private_writable_sandbox(ctx)
    run_id = uuid.uuid4().hex
    dest = str(data_tree.output)
    dest_in_sandbox = sandbox / dest.lstrip("/")
    sentinel_name = f"prepared-reader-output-{run_id}.txt"
    sentinel_line = f"prepared-reader-output-{run_id}"
    sentinel_host = data_tree.output / sentinel_name
    expected_initial = OUTPUT_INITIAL.rstrip("\n")
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        hash_before = _sandbox_tree_hash(sandbox)
        assert not dest_in_sandbox.exists(), dest_in_sandbox
        quarantine_base = sandbox.parent / "data-mount-quarantine"
        qdirs_before = (
            set(quarantine_base.iterdir())
            if quarantine_base.is_dir()
            else set()
        )
        handle, grant_id = await _approve_data_path(
            ctx, http, "live", data_tree.output
        )
        grant_ids.append(grant_id)

        script = (
            "set -eu\n"
            f"dest={shlex.quote(dest)}\n"
            f"test \"$(cat \"$dest/initial.txt\")\" = "
            f"{shlex.quote(expected_initial)}\n"
            f"printf '%s\\n' {shlex.quote(sentinel_line)} "
            f"> \"$dest/{sentinel_name}\"\n"
            f"awk -v p={shlex.quote(dest)} '$5 == p {{print}}' "
            "/proc/self/mountinfo\n"
            "printf 'reader-data-ok\\n'\n"
        )
        job_id = await _submit(
            http,
            token,
            request_id=f"prepared-data-{run_id}",
            script=script,
            prepared_sandbox=True,
            data_handles=[handle],
        )
        jobs.append(job_id)
        code, stdout, stderr = await _wait_terminal_logs(http, token, job_id)
        assert code == 0, (code, stdout, stderr)
        assert "reader-data-ok" in stdout, (stdout, stderr)
        _assert_no_lock_activity(stdout, stderr)
        mounted = find_mountinfo(stdout, dest)
        assert mounted is not None, (dest, stdout)
        assert not mountinfo_is_readonly(mounted), mounted
        assert sentinel_host.is_file() and not sentinel_host.is_symlink(), (
            sentinel_host
        )
        assert sentinel_host.read_text(encoding="utf-8") == (
            sentinel_line + "\n"
        )
        assert sentinel_host.stat().st_uid == os.getuid(), sentinel_host

        # The reader never prepared the host sandbox destination nor
        # quarantined anything; its bind destination lived in the overlay.
        assert not dest_in_sandbox.exists(), dest_in_sandbox
        assert _sandbox_tree_hash(sandbox) == hash_before, (
            "data-mount reader mutated the persistent sandbox"
        )
        qdirs_after = (
            set(quarantine_base.iterdir())
            if quarantine_base.is_dir()
            else set()
        )
        assert qdirs_after == qdirs_before, (qdirs_before, qdirs_after)
        _assert_markers_clear(sandbox, jobs)
    finally:
        await _cancel_jobs(http, operator, jobs)
        _cleanup_own_markers(sandbox, jobs)
        for grant_id in grant_ids:
            await _revoke_safely(ctx, grant_id)
        _remove_path(sentinel_host)
        if dest_in_sandbox.exists():
            _remove_path(dest_in_sandbox)
