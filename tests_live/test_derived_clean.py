# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live coverage for derived clean root mode on the Apptainer host-key off cell.

Derived clean (``root_mode = "clean"`` with both ``clean-image`` and
``image-digest`` absent) snapshots the same environment's fakeroot generation
shared writable sandbox and stamp.  The live stack therefore renders an
``ubuntu-derived`` environment only for Apptainer + host-key ``off`` (a queue
local ``host_key_sha256`` pin is refused for derived clean), without any
prebuilt clean SIF.  This test drives the public gateway path end to end:

* discovers the derived environment through target status/preview, including
  ``clean_source = "derived"`` and the derived source revision;
* temporarily reloads the same environment as ``fakeroot`` (the migration
  shape derived clean is designed for, with the queue default environment
  pinned so a shared job can own the shared writable sandbox) and uses a real
  shared job to install markers and stop cleanly; each prepare and proven stop
  writes the 0600 ``<shared sandbox>.stamp`` token;
* restores the clean derived config and submits private headless clean jobs
  that build, reuse, concurrently start, rebuild after a stamp bump and fail
  closed on a tampered ``base.sif``.

It also covers the inherited-mode operator scenario on the same Apptainer
host-key off cell: an ``ubuntu-inherited`` environment omits ``root_mode`` (so
it inherits the target ``fakeroot`` default) and omits ``clean-image``,
``image-digest`` and ``host_key_sha256``.  After a shared fakeroot writer seeds
its shared sandbox, a private headless job explicitly requesting
``root_mode = "clean"`` must be accepted, derive and materialize ``base.sif``
from that fakeroot generation, and two concurrent requested-clean jobs must
overlap lock-free.

The test process runs as the route/operator account on the single live host,
so it reads the on-host shared sandbox, stamp, manifest and immutable
``base.sif`` directly for assertions, exactly like the prepared-sandbox live
tests do.  Production paths are exercised through the gateway; the host-side
reads only observe the resulting immutable artifacts.  Config reload is the
same admin ``gatewayctl reload`` path used by other live tests.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import re
import shlex
import shutil
import stat
import time
import tomllib
import uuid
from pathlib import Path
from typing import Any

import pytest

from live_helpers import (
    LiveHttp,
    LiveStack,
    cancel_all_active_jobs,
    cancel_job,
    ensure_route,
    exec_in_job,
    gatewayctl_ok,
    job_logs,
    job_status,
    require_ok,
    wait_job_ready,
    wait_job_terminal,
)

pytestmark = pytest.mark.live

LIVE = "live"
DERIVED_ENV = "ubuntu-derived"
INHERITED_ENV = "ubuntu-inherited"
_JOB_WAIT = 540.0
_SUBMIT_TIMEOUT = 600.0
_TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")


def _require_supported(ctx: LiveStack) -> None:
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer derived-clean test")
    if ctx.host_key_mode != "off":
        pytest.skip(
            "derived clean is refused with a host_key_sha256 pin; runs in the "
            "Apptainer host-key off cell"
        )


def _job_id(payload: dict[str, Any]) -> str:
    job_id = payload.get("job_id")
    if not job_id and isinstance(payload.get("job"), dict):
        job_id = payload["job"].get("job_id")
    assert isinstance(job_id, str) and job_id.startswith("job-"), payload
    return job_id


def _env_dir(ctx: LiveStack, environment: str = DERIVED_ENV) -> Path:
    return (
        ctx.storage
        / LIVE
        / "queues"
        / "cpu"
        / "environments"
        / environment
    )


def _derived_env_dir(ctx: LiveStack) -> Path:
    return _env_dir(ctx, DERIVED_ENV)


def _source_paths(
    ctx: LiveStack,
    source_revision: str,
    *,
    environment: str = DERIVED_ENV,
) -> tuple[Path, Path, Path]:
    source_gen = source_revision.split(":", 1)[1]
    env_dir = _env_dir(ctx, environment)
    image_dir = env_dir / "images" / source_gen
    shared = env_dir / "writable" / source_gen / "shared" / "sandbox"
    stamp = Path(str(shared) + ".stamp")
    return image_dir, shared, stamp


def _clean_image_dir(
    ctx: LiveStack,
    recipe_revision: str,
    *,
    environment: str = DERIVED_ENV,
) -> Path:
    generation = recipe_revision.split(":", 1)[1]
    return _env_dir(ctx, environment) / "images" / generation


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_stamp(path: Path, generation: str) -> str:
    info = path.lstat()
    assert not stat.S_ISLNK(info.st_mode) and stat.S_ISREG(info.st_mode), path
    assert info.st_uid == os.getuid(), (path, info.st_uid, os.getuid())
    assert stat.S_IMODE(info.st_mode) == 0o600, (path, oct(stat.S_IMODE(info.st_mode)))
    document = json.loads(path.read_text(encoding="utf-8"))
    assert set(document) == {"version", "generation", "token"}, document
    assert document["version"] == 1, document
    assert document["generation"] == generation, (document, generation)
    token = document["token"]
    assert isinstance(token, str) and _TOKEN_RE.fullmatch(token), document
    return token


async def _wait_stamp_token(
    path: Path,
    generation: str,
    *,
    previous: str | None = None,
    timeout: float = 120.0,
) -> str:
    deadline = time.monotonic() + timeout
    last_error: object = None
    while True:
        if path.exists() or path.is_symlink():
            try:
                token = _read_stamp(path, generation)
            except (AssertionError, OSError, ValueError, KeyError) as exc:
                last_error = exc
            else:
                if previous is None or token != previous:
                    return token
                last_error = "stamp did not change"
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"derived clean stamp {path} did not reach the expected state "
                f"within {timeout:.0f}s: {last_error!r}"
            )
        await asyncio.sleep(0.5)


async def _wait_path_absent(path: Path, *, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while path.exists() or path.is_symlink():
        if time.monotonic() >= deadline:
            raise AssertionError(f"path still present after {timeout:.0f}s: {path}")
        await asyncio.sleep(0.2)


def _read_manifest(path: Path) -> dict[str, Any]:
    info = path.lstat()
    assert not stat.S_ISLNK(info.st_mode) and stat.S_ISREG(info.st_mode), path
    document = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(document, dict), document
    return document


def _assert_no_staging(images_dir: Path) -> None:
    staging = sorted(path.name for path in images_dir.glob(".staging-*"))
    assert staging == [], (images_dir, staging)


def _assert_materialized_base(
    image_dir: Path,
    *,
    source_revision: str,
    source_generation: str,
    stamp: str,
    environment: str = DERIVED_ENV,
) -> tuple[dict[str, Any], str]:
    manifest_path = image_dir / "manifest.json"
    base_path = image_dir / "base.sif"
    manifest = _read_manifest(manifest_path)
    assert manifest.get("clean_source") == "derived", manifest
    assert manifest.get("derived_source_revision") == source_revision, manifest
    assert manifest.get("root_mode") == "clean", manifest
    assert manifest.get("environment") == environment, manifest
    assert manifest.get("clean_image") in ("", None), manifest
    assert manifest.get("image_digest") in ("", None), manifest
    source_identity = manifest.get("source_identity")
    assert isinstance(source_identity, dict), manifest
    assert source_identity.get("kind") == "derived-sandbox", source_identity
    assert source_identity.get("ref") == source_revision, source_identity
    assert source_identity.get("digest") is None, source_identity
    assert source_identity.get("verified") is False, source_identity
    assert manifest.get("source_identity_verified") is False, manifest
    assert manifest.get("derived_source") == {
        "kind": "shared-sandbox",
        "generation": source_generation,
        "stamp": stamp,
    }, manifest.get("derived_source")

    info = base_path.lstat()
    assert not stat.S_ISLNK(info.st_mode) and stat.S_ISREG(info.st_mode), base_path
    mode = stat.S_IMODE(info.st_mode)
    # A fakeroot Apptainer build runs as the euid on userns installs but can
    # produce a root-owned SIF on setuid installs; both are accepted when the
    # file is not writable by group/other and carries no setuid/setgid bits.
    assert info.st_uid in (os.getuid(), 0), (
        base_path,
        info.st_uid,
        os.getuid(),
    )
    assert mode & 0o022 == 0, (base_path, oct(mode))
    assert info.st_mode & (stat.S_ISUID | stat.S_ISGID) == 0, (
        base_path,
        oct(info.st_mode),
    )
    assert info.st_size > 0, base_path
    actual = _sha256_file(base_path)
    expected = manifest.get("sif_digest")
    assert isinstance(expected, str), manifest
    assert expected == "sha256:" + actual, (expected, actual)
    return manifest, actual


def _edit_config_line(text: str, header: str, old: str, new: str) -> str:
    lines = text.splitlines(keepends=True)
    start = next(
        (index for index, line in enumerate(lines) if line.strip() == header),
        None,
    )
    assert start is not None, f"{header} section missing from live config"
    end = len(lines)
    for index in range(start + 1, len(lines)):
        if lines[index].lstrip().startswith("["):
            end = index
            break
    section = "".join(lines[start + 1 : end])
    assert section.count(old) == 1, (header, old, section)
    replacement = section.replace(old, new, 1)
    lines[start + 1 : end] = [replacement]
    return "".join(lines)


def _fakeroot_writer_config(
    original: str, environment: str = DERIVED_ENV
) -> str:
    text = _edit_config_line(
        original,
        "[targets.live.queues.cpu]",
        'default-environment = "ubuntu"',
        f'default-environment = "{environment}"',
    )
    if environment == DERIVED_ENV:
        text = _edit_config_line(
            text,
            f"[targets.live.queues.cpu.environments.{environment}]",
            'root_mode = "clean"',
            'root_mode = "fakeroot"',
        )
    return text


async def _apply_config(ctx: LiveStack, text: str) -> None:
    ctx.config_file.write_text(text, encoding="utf-8")
    await gatewayctl_ok(ctx, "operator", ["reload"])


async def _restore_config(ctx: LiveStack, original: str) -> None:
    if ctx.config_file.read_text(encoding="utf-8") != original:
        ctx.config_file.write_text(original, encoding="utf-8")
    await gatewayctl_ok(ctx, "operator", ["reload"])


async def _preview(
    http: LiveHttp,
    token: str,
    *,
    environment: str,
    root_mode: str | None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "kind": "private",
        "queue": "cpu",
        "environment": environment,
    }
    if root_mode is not None:
        body["root_mode"] = root_mode
    return require_ok(
        await http.request(
            "POST",
            f"/v1/targets/{LIVE}/preview",
            token=token,
            json_body=body,
        ),
        f"preview {environment}",
    )


def _preview_plan(preview: dict[str, Any]) -> dict[str, Any]:
    planned = preview.get("planned") or preview.get("effective_plan")
    assert isinstance(planned, dict), preview
    return planned


def _headless_body(
    request_id: str,
    script: str,
    *,
    environment: str = DERIVED_ENV,
    root_mode: str | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "queue": "cpu",
        "environment": environment,
        "request_id": request_id,
        "walltime": "00:05:00",
        "overrides": {"cpus-per-node": 1},
        "run_mode": "headless",
        "command": ["/bin/sh", "-c", script],
        "cwd": "/computemcp/workspace",
        "workspace": {"scope": "shared", "mode": "rw"},
    }
    if root_mode is not None:
        body["root_mode"] = root_mode
    return body


async def _submit_headless(
    http: LiveHttp,
    token: str,
    *,
    request_id: str,
    script: str,
    environment: str = DERIVED_ENV,
    root_mode: str | None = None,
) -> str:
    response = await http.request(
        "POST",
        f"/v1/targets/{LIVE}/sbatch",
        token=token,
        json_body=_headless_body(
            request_id,
            script,
            environment=environment,
            root_mode=root_mode,
        ),
        timeout=_SUBMIT_TIMEOUT,
    )
    return _job_id(require_ok(response, f"submit {request_id}"))


async def _wait_job_logs(
    http: LiveHttp,
    token: str,
    job_id: str,
    *,
    timeout: float = _JOB_WAIT,
    environment: str = DERIVED_ENV,
) -> tuple[dict[str, Any], int, str, str]:
    terminal = await wait_job_terminal(http, token, job_id, timeout=timeout)
    assert terminal.get("state") == "terminal", terminal
    assert terminal.get("environment") == environment, terminal
    logs = await job_logs(http, token, job_id)
    assert logs.get("available") is True, (job_id, logs)
    result = logs.get("result") or {}
    code = result.get("exit_code")
    assert isinstance(code, int) and not isinstance(code, bool), (job_id, result)
    return (
        terminal,
        code,
        str(logs.get("stdout", "")),
        str(logs.get("stderr", "")),
    )


async def _shared_writer(
    ctx: LiveStack,
    http: LiveHttp,
    original_config: str,
    *,
    source_revision: str,
    source_shared: Path,
    source_gen: str,
    source_stamp: Path,
    marker_name: str,
    marker_token: str,
    jobs: list[str],
    previous_stamp: str | None,
    environment: str = DERIVED_ENV,
) -> str:
    live = ctx.token("live")
    operator = ctx.token("operator")
    try:
        await _apply_config(
            ctx, _fakeroot_writer_config(original_config, environment)
        )
        preview = await _preview(
            http,
            live,
            environment=environment,
            root_mode="fakeroot",
        )
        planned = _preview_plan(preview)
        assert preview.get("root_mode") == "fakeroot", preview
        assert planned.get("root_mode") == "fakeroot", planned
        assert planned.get("environment") == environment, planned
        assert planned.get("recipe_build_revision") == source_revision, planned
        response = await http.request(
            "POST",
            f"/v1/targets/{LIVE}/shared",
            token=live,
            json_body={},
            timeout=_SUBMIT_TIMEOUT,
        )
        shared_id = _job_id(require_ok(response, "shared writer submit"))
        jobs.append(shared_id)
        ready = await wait_job_ready(http, live, shared_id, timeout=_JOB_WAIT)
        assert ready.get("kind") == "shared", ready
        assert ready.get("environment") == environment, ready
        stamp_before_stop = await _wait_stamp_token(
            source_stamp,
            source_gen,
            previous=previous_stamp,
        )
        assert source_shared.is_dir() and not source_shared.is_symlink()
        marker_host = source_shared / marker_name.lstrip("/")
        marker_command = (
            "set -eu\n"
            f"mkdir -p {shlex.quote(str(Path(marker_name).parent))}\n"
            f"printf '%s\\n' {shlex.quote(marker_token)} > "
            f"{shlex.quote(marker_name)}\n"
            f"cat {shlex.quote(marker_name)}\n"
        )
        written = await exec_in_job(http, live, shared_id, marker_command)
        assert written.get("exit_status") == 0, written
        assert marker_token in str(written.get("stdout", "")), written
        assert marker_host.is_file() and not marker_host.is_symlink(), marker_host
        assert marker_host.read_text(encoding="utf-8") == marker_token + "\n"

        await cancel_job(http, operator, shared_id)
        terminal = await wait_job_terminal(
            http, operator, shared_id, timeout=_JOB_WAIT
        )
        assert terminal.get("state") == "terminal", terminal
        stamp_after_stop = await _wait_stamp_token(
            source_stamp,
            source_gen,
            previous=stamp_before_stop,
            timeout=120.0,
        )
        assert stamp_after_stop != stamp_before_stop
        # The stop helper releases the writer marker after the stamp write; a
        # later derived snapshot refuses a live writer marker.
        await _wait_path_absent(Path(str(source_shared) + ".writer"))
        return stamp_after_stop
    finally:
        with contextlib.suppress(Exception):
            await _restore_config(ctx, original_config)


def _remove_path(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink()
    with contextlib.suppress(OSError):
        path.rmdir()


async def _cancel_jobs(
    http: LiveHttp, operator: str, jobs: list[str]
) -> None:
    for job_id in reversed(jobs):
        with contextlib.suppress(Exception):
            status = await job_status(http, operator, job_id)
            if status.get("state") != "terminal":
                await cancel_job(http, operator, job_id)
                await wait_job_terminal(http, operator, job_id, timeout=180.0)


async def test_derived_clean_workflow(
    ctx: LiveStack, http: LiveHttp
) -> None:
    _require_supported(ctx)
    await ensure_route(ctx, http, LIVE)
    live = ctx.token("live")
    operator = ctx.token("operator")
    original_config = ctx.config_file.read_text(encoding="utf-8")
    jobs: list[str] = []
    cleanup_paths: list[Path] = []
    tampered_base: Path | None = None
    tampered_backup: Path | None = None
    source_image_dir: Path | None = None
    source_shared: Path | None = None
    clean_image_dir: Path | None = None
    images_dir: Path | None = None
    workspace_host = ctx.homes / LIVE / "workspaces" / "shared"
    run_id = uuid.uuid4().hex

    try:
        await cancel_all_active_jobs(http, operator)

        # (a) Discover the derived environment and its clean/derived capability.
        status = require_ok(
            await http.request(
                "GET", f"/v1/targets/{LIVE}", token=live
            ),
            "target status",
        )
        caps = status.get("slurm_capabilities")
        assert isinstance(caps, dict), status
        profile = caps["queue_profiles"]["cpu"]
        assert DERIVED_ENV in profile["environments"], profile["environments"]
        assert profile["environments"][DERIVED_ENV]["gpus_per_node"] == 0
        preview = await _preview(
            http, live, environment=DERIVED_ENV, root_mode=None
        )
        planned = _preview_plan(preview)
        assert preview.get("root_mode") == "clean", preview
        assert planned.get("root_mode") == "clean", planned
        assert planned.get("clean_source") == "derived", planned
        source_revision = planned.get("derived_source_revision")
        assert isinstance(source_revision, str) and re.fullmatch(
            r"sha256:[0-9a-f]{8,128}", source_revision
        ), planned
        assert planned.get("image_digest") in ("", None), planned
        assert preview.get("writable_concurrency") is None, preview
        assert preview.get("queue_behavior") == "parallel", preview
        clean_recipe_revision = planned.get("recipe_build_revision")
        assert isinstance(
            clean_recipe_revision, str
        ) and clean_recipe_revision.startswith("sha256:"), planned

        config = tomllib.loads(original_config)
        derived_cfg = (
            config["targets"][LIVE]["queues"]["cpu"]["environments"][DERIVED_ENV]
        )
        assert derived_cfg.get("root_mode") == "clean", derived_cfg
        assert "clean-image" not in derived_cfg, derived_cfg
        assert "image-digest" not in derived_cfg, derived_cfg
        assert "host_key_sha256" not in derived_cfg, derived_cfg
        deploy_dir = config["targets"][LIVE]["bundle"]["deploy-dir"]
        manifest = json.loads(
            (Path(deploy_dir) / "bundle-manifest.json").read_text(encoding="utf-8")
        )
        assert manifest.get("derived_clean_v1") is True, manifest

        source_gen = source_revision.split(":", 1)[1]
        source_image_dir, source_shared, source_stamp = _source_paths(
            ctx, source_revision
        )
        clean_image_dir = _clean_image_dir(ctx, clean_recipe_revision)
        images_dir = _derived_env_dir(ctx) / "images"
        assert not (clean_image_dir / "base.sif").exists(), (
            "provisioning must not prebuild a clean SIF for derived clean",
            clean_image_dir,
        )

        # (b) Writer: fakeroot shared job on the same environment (temporary
        # config reload) installs the marker into the shared sandbox and stops
        # cleanly, which writes/bumps the 0600 shared-sandbox stamp.
        marker_token = f"derived-marker-{run_id}"
        cleanup_paths.append(source_shared / "opt" / "derived-marker")
        stamp_token = await _shared_writer(
            ctx,
            http,
            original_config,
            source_revision=source_revision,
            source_shared=source_shared,
            source_gen=source_gen,
            source_stamp=source_stamp,
            marker_name="/opt/derived-marker",
            marker_token=marker_token,
            jobs=jobs,
            previous_stamp=None,
        )
        assert source_image_dir.is_dir(), source_image_dir
        restored_preview = await _preview(
            http, live, environment=DERIVED_ENV, root_mode=None
        )
        restored_plan = _preview_plan(restored_preview)
        assert restored_preview.get("root_mode") == "clean", restored_preview
        assert restored_plan.get("clean_source") == "derived", restored_plan
        assert (
            restored_plan.get("derived_source_revision") == source_revision
        ), restored_plan

        # (c) First derived clean job: builds base.sif through the gateway
        # prepare path and sees the shared-sandbox marker.
        build_script = (
            "set -eu\n"
            "test -f /opt/derived-marker\n"
            "marker=\"$(cat /opt/derived-marker)\"\n"
            "printf 'marker=%s\\n' \"$marker\"\n"
            "printf 'derived-clean-ok\\n'\n"
        )
        first_job = await _submit_headless(
            http,
            live,
            request_id=f"derived-clean-build-{run_id}",
            script=build_script,
        )
        jobs.append(first_job)
        first_terminal, code, stdout, stderr = await _wait_job_logs(
            http, live, first_job
        )
        assert code == 0, (first_job, code, stdout, stderr)
        assert f"marker={marker_token}" in stdout, (stdout, stderr)
        assert "derived-clean-ok" in stdout, (stdout, stderr)
        assert first_terminal.get("environment") == DERIVED_ENV, first_terminal
        assert (
            first_terminal.get("deployment_id")
            == f"live/queues/cpu/environments/{DERIVED_ENV}"
        ), first_terminal
        assert first_terminal.get("run_mode") == "headless", first_terminal
        first_manifest, first_digest = _assert_materialized_base(
            clean_image_dir,
            source_revision=source_revision,
            source_generation=source_gen,
            stamp=stamp_token,
        )
        _assert_no_staging(images_dir)

        # (d) Two concurrent clean jobs overlap inside their barriers, see the
        # marker and write distinct outputs while start takes no generation
        # lock.
        events_name = f"derived-events-{run_id}.txt"
        events_host = workspace_host / events_name
        cleanup_paths.append(events_host)
        tokens = [f"a-{run_id}", f"b-{run_id}"]
        outputs = [workspace_host / f"derived-out-{token}.txt" for token in tokens]
        cleanup_paths.extend(outputs)

        def parallel_script(index: int) -> str:
            own = tokens[index]
            peer = tokens[1 - index]
            out_name = outputs[index].name
            return (
                "set -eu\n"
                "test -f /opt/derived-marker\n"
                "marker=\"$(cat /opt/derived-marker)\"\n"
                f"events=/computemcp/workspace/{events_name}\n"
                f"out=/computemcp/workspace/{out_name}\n"
                f"printf 'start %s %s\\n' {shlex.quote(own)} "
                "\"$(date +%s%N)\" >> \"$events\"\n"
                "i=0\n"
                f"while ! grep -q '^start {peer} ' \"$events\" 2>/dev/null; do\n"
                "  i=$((i+1))\n"
                "  if [ \"$i\" -ge 450 ]; then\n"
                "    echo 'barrier-timeout' >&2\n"
                "    exit 4\n"
                "  fi\n"
                "  sleep 0.2\n"
                "done\n"
                "printf 'marker=%s\\n' \"$marker\" > \"$out\"\n"
                "printf 'marker=%s\\n' \"$marker\"\n"
                f"printf 'token=%s\\n' {shlex.quote(own)} >> \"$out\"\n"
                f"printf 'end %s %s\\n' {shlex.quote(own)} "
                "\"$(date +%s%N)\" >> \"$events\"\n"
                f"printf 'derived-parallel:%s\\n' {shlex.quote(own)}\n"
            )

        async def submit_parallel(index: int) -> str:
            job_id = await _submit_headless(
                http,
                live,
                request_id=f"derived-clean-parallel-{tokens[index]}",
                script=parallel_script(index),
            )
            jobs.append(job_id)
            return job_id

        pair = await asyncio.gather(submit_parallel(0), submit_parallel(1))
        results = await asyncio.gather(
            *[
                _wait_job_logs(http, live, job_id, timeout=_JOB_WAIT)
                for job_id in pair
            ]
        )
        for index, (terminal, code, stdout, stderr) in enumerate(results):
            assert code == 0, (pair[index], code, stdout, stderr)
            assert f"marker={marker_token}" in stdout, (stdout, stderr)
            assert f"derived-parallel:{tokens[index]}" in stdout, (stdout, stderr)
            assert terminal.get("environment") == DERIVED_ENV, terminal
            assert (
                terminal.get("deployment_id")
                == f"live/queues/cpu/environments/{DERIVED_ENV}"
            ), terminal
            assert terminal.get("run_mode") == "headless", terminal
            assert outputs[index].is_file(), outputs[index]
            text = outputs[index].read_text(encoding="utf-8")
            assert f"marker={marker_token}\n" in text, text
            assert f"token={tokens[index]}\n" in text, text
        assert outputs[0].read_bytes() != outputs[1].read_bytes()

        assert events_host.is_file(), events_host
        starts: dict[str, int] = {}
        ends: dict[str, int] = {}
        for line in events_host.read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if not parts:
                continue
            assert parts[0] in ("start", "end") and len(parts) == 3, line
            (starts if parts[0] == "start" else ends)[parts[1]] = int(parts[2])
        assert set(starts) == set(tokens), starts
        assert set(ends) == set(tokens), ends
        assert max(starts.values()) < min(ends.values()), (starts, ends)
        record_intervals = []
        for terminal in (results[0][0], results[1][0]):
            started = terminal.get("created_at")
            finished = terminal.get("terminal_at")
            assert isinstance(started, (int, float)), terminal
            assert isinstance(finished, (int, float)), terminal
            assert float(finished) > float(started), terminal
            record_intervals.append((float(started), float(finished)))
        assert max(item[0] for item in record_intervals) < min(
            item[1] for item in record_intervals
        ), record_intervals

        # (e) Stamp bump: a second writer adds a marker and stops cleanly; the
        # next clean job rebuilds base.sif in place with the new stamp/digest.
        second_token = f"derived-marker2-{run_id}"
        cleanup_paths.append(source_shared / "opt" / "derived-marker-2")
        bumped_stamp = await _shared_writer(
            ctx,
            http,
            original_config,
            source_revision=source_revision,
            source_shared=source_shared,
            source_gen=source_gen,
            source_stamp=source_stamp,
            marker_name="/opt/derived-marker-2",
            marker_token=second_token,
            jobs=jobs,
            previous_stamp=stamp_token,
        )
        assert bumped_stamp != stamp_token
        rebuild_script = (
            "set -eu\n"
            f"test \"$(cat /opt/derived-marker)\" = {shlex.quote(marker_token)}\n"
            f"test \"$(cat /opt/derived-marker-2)\" = {shlex.quote(second_token)}\n"
            "printf 'derived-rebuilt:%s\\n' \"$(cat /opt/derived-marker-2)\"\n"
        )
        rebuild_job = await _submit_headless(
            http,
            live,
            request_id=f"derived-clean-rebuild-{run_id}",
            script=rebuild_script,
        )
        jobs.append(rebuild_job)
        _, code, stdout, stderr = await _wait_job_logs(http, live, rebuild_job)
        assert code == 0, (rebuild_job, code, stdout, stderr)
        assert f"derived-rebuilt:{second_token}" in stdout, (stdout, stderr)
        rebuilt_manifest, rebuilt_digest = _assert_materialized_base(
            clean_image_dir,
            source_revision=source_revision,
            source_generation=source_gen,
            stamp=bumped_stamp,
        )
        assert rebuilt_manifest["derived_source"]["stamp"] == bumped_stamp
        assert rebuilt_digest != first_digest, (first_digest, rebuilt_digest)
        assert rebuilt_manifest["sif_digest"] != first_manifest["sif_digest"]
        _assert_no_staging(images_dir)

        # (f) Fail-closed: tamper with base.sif; the next clean submission
        # fails in prepare before sbatch with a digest mismatch and does not
        # rebuild.
        base_path = clean_image_dir / "base.sif"
        original_info = base_path.lstat()
        original_size = original_info.st_size
        original_mode = stat.S_IMODE(original_info.st_mode)
        original_digest = rebuilt_digest
        backup_path = clean_image_dir / f".base.sif.orig-{run_id}"
        # A setuid Apptainer install can produce a root-owned 0444/0644 SIF;
        # move the original aside (the route-owned image directory stays
        # writable) and replace it with a modified copy rather than chmod/append.
        base_path.rename(backup_path)
        tampered_base = base_path
        tampered_backup = backup_path
        shutil.copyfile(backup_path, base_path)
        with base_path.open("ab") as handle:
            handle.write(b"\x00")
        os.chmod(base_path, 0o444)
        tampered_digest = _sha256_file(base_path)
        assert tampered_digest != rebuilt_manifest["sif_digest"].split(":", 1)[1]
        manifest_before = (clean_image_dir / "manifest.json").read_bytes()
        staging_before = sorted(
            path.name for path in images_dir.glob(".staging-*")
        )
        rejected = await http.request(
            "POST",
            f"/v1/targets/{LIVE}/sbatch",
            token=live,
            json_body=_headless_body(
                f"derived-clean-fail-closed-{run_id}", "echo should-not-run"
            ),
            timeout=_SUBMIT_TIMEOUT,
        )
        assert rejected.status == 502, (rejected.status, rejected.text[:1000])
        assert "prepare_failed" in rejected.text.lower(), rejected.text[:1000]
        assert base_path.stat().st_size == original_size + 1
        assert _sha256_file(base_path) == tampered_digest
        assert (clean_image_dir / "manifest.json").read_bytes() == manifest_before
        assert sorted(path.name for path in images_dir.glob(".staging-*")) == staging_before

        base_path.unlink()
        backup_path.rename(base_path)
        tampered_base = None
        tampered_backup = None
        restored_info = base_path.lstat()
        assert restored_info.st_uid == original_info.st_uid
        assert stat.S_IMODE(restored_info.st_mode) == original_mode
        assert _sha256_file(base_path) == original_digest
        assert "sha256:" + original_digest == rebuilt_manifest["sif_digest"]
    finally:
        await _cancel_jobs(http, operator, jobs)
        if ctx.config_file.read_text(encoding="utf-8") != original_config:
            ctx.config_file.write_text(original_config, encoding="utf-8")
        with contextlib.suppress(Exception):
            await gatewayctl_ok(ctx, "operator", ["reload"])
        if tampered_base is not None and tampered_backup is not None:
            with contextlib.suppress(OSError):
                if tampered_backup.exists():
                    with contextlib.suppress(OSError):
                        tampered_base.unlink()
                    tampered_backup.rename(tampered_base)
        for path in reversed(cleanup_paths):
            _remove_path(path)
        if source_shared is not None:
            for name in ("derived-marker", "derived-marker-2"):
                _remove_path(source_shared / "opt" / name)
            opt_dir = source_shared / "opt"
            template_opt = (
                source_image_dir / "sandbox" / "opt"
                if source_image_dir is not None
                else None
            )
            if opt_dir.is_dir() and (
                template_opt is None or not template_opt.exists()
            ):
                with contextlib.suppress(OSError):
                    opt_dir.rmdir()
        # Removing the marker files changes the shared-sandbox content after
        # the last stamp was written; drop the derived generation and any
        # staging so no manifest/base stays semantically stale.
        if clean_image_dir is not None:
            with contextlib.suppress(OSError):
                shutil.rmtree(clean_image_dir)
        if images_dir is not None:
            for staging in images_dir.glob(".staging-*"):
                with contextlib.suppress(OSError):
                    shutil.rmtree(staging)



async def test_inherited_fakeroot_request_clean_workflow(
    ctx: LiveStack, http: LiveHttp
) -> None:
    """Operator scenario: fakeroot-inherited env, request root_mode="clean"."""
    _require_supported(ctx)
    await ensure_route(ctx, http, LIVE)
    live = ctx.token("live")
    operator = ctx.token("operator")
    original_config = ctx.config_file.read_text(encoding="utf-8")
    jobs: list[str] = []
    cleanup_paths: list[Path] = []
    source_image_dir: Path | None = None
    source_shared: Path | None = None
    clean_image_dir: Path | None = None
    images_dir: Path | None = None
    workspace_host = ctx.homes / LIVE / "workspaces" / "shared"
    run_id = uuid.uuid4().hex

    try:
        await cancel_all_active_jobs(http, operator)

        # (a) The environment config omits root_mode (target default is
        # fakeroot) and carries no clean artifacts or host pin.
        config = tomllib.loads(original_config)
        inherited_cfg = (
            config["targets"][LIVE]["queues"]["cpu"]["environments"][
                INHERITED_ENV
            ]
        )
        assert "root_mode" not in inherited_cfg, inherited_cfg
        assert "clean-image" not in inherited_cfg, inherited_cfg
        assert "image-digest" not in inherited_cfg, inherited_cfg
        assert "host_key_sha256" not in inherited_cfg, inherited_cfg
        assert config["targets"][LIVE]["root_mode"] == "fakeroot"

        # The same live cell also renders ubuntu with explicit root_mode
        # "fakeroot" on Apptainer; a request clean override there must be
        # accepted as derived clean and lock-free without seeding a new cell.
        ubuntu_cfg = config["targets"][LIVE]["queues"]["cpu"][
            "environments"
        ]["ubuntu"]
        assert ubuntu_cfg.get("root_mode") == "fakeroot", ubuntu_cfg
        assert "clean-image" not in ubuntu_cfg, ubuntu_cfg
        assert "image-digest" not in ubuntu_cfg, ubuntu_cfg
        assert "host_key_sha256" not in ubuntu_cfg, ubuntu_cfg
        ubuntu_preview = await _preview(
            http, live, environment="ubuntu", root_mode="clean"
        )
        ubuntu_plan = _preview_plan(ubuntu_preview)
        assert ubuntu_preview.get("root_mode") == "clean", ubuntu_preview
        assert ubuntu_plan.get("root_mode") == "clean", ubuntu_plan
        assert ubuntu_plan.get("clean_source") == "derived", ubuntu_plan
        ubuntu_source_revision = ubuntu_plan.get("derived_source_revision")
        assert isinstance(ubuntu_source_revision, str) and re.fullmatch(
            r"sha256:[0-9a-f]{8,128}", ubuntu_source_revision
        ), ubuntu_plan
        assert ubuntu_preview.get("writable_concurrency") is None, (
            ubuntu_preview
        )
        assert ubuntu_preview.get("queue_behavior") == "parallel"

        status = require_ok(
            await http.request("GET", f"/v1/targets/{LIVE}", token=live),
            "target status",
        )
        caps = status.get("slurm_capabilities")
        assert isinstance(caps, dict), status
        assert (
            INHERITED_ENV
            in caps["queue_profiles"]["cpu"]["environments"]
        ), caps["queue_profiles"]["cpu"]["environments"]

        # Without an override the environment inherits fakeroot serialization.
        inherited_preview = await _preview(
            http, live, environment=INHERITED_ENV, root_mode=None
        )
        inherited_plan = _preview_plan(inherited_preview)
        assert inherited_preview.get("root_mode") == "fakeroot", (
            inherited_preview
        )
        assert inherited_plan.get("root_mode") == "fakeroot", inherited_plan
        assert inherited_preview.get("writable_concurrency") == 1, (
            inherited_preview
        )
        assert inherited_preview.get("queue_behavior") == "serialized"

        # Requesting clean resolves to derived clean, lock-free and parallel.
        preview = await _preview(
            http, live, environment=INHERITED_ENV, root_mode="clean"
        )
        planned = _preview_plan(preview)
        assert preview.get("root_mode") == "clean", preview
        assert planned.get("root_mode") == "clean", planned
        assert planned.get("clean_source") == "derived", planned
        source_revision = planned.get("derived_source_revision")
        assert isinstance(source_revision, str) and re.fullmatch(
            r"sha256:[0-9a-f]{8,128}", source_revision
        ), planned
        assert planned.get("image_digest") in ("", None), planned
        assert preview.get("writable_concurrency") is None, preview
        assert preview.get("queue_behavior") == "parallel", preview
        preview_env = preview.get("provision_env") or {}
        assert preview_env.get("COMPUTEMCP_ROOT_MODE") == "clean", preview_env
        assert preview_env.get("COMPUTEMCP_CLEAN_SOURCE") == "derived", (
            preview_env
        )
        assert preview_env.get("COMPUTEMCP_DERIVED_SOURCE_REVISION") == (
            source_revision
        ), preview_env
        assert preview_env.get("COMPUTEMCP_CLEAN_IMAGE") == "", preview_env
        assert preview_env.get("COMPUTEMCP_IMAGE_DIGEST") == "", preview_env
        assert preview_env.get("COMPUTEMCP_BUILD_LOCATION") == "login", (
            preview_env
        )
        clean_recipe_revision = planned.get("recipe_build_revision")
        assert isinstance(
            clean_recipe_revision, str
        ) and clean_recipe_revision.startswith("sha256:"), planned
        source_gen = source_revision.split(":", 1)[1]
        source_image_dir, source_shared, source_stamp = _source_paths(
            ctx, source_revision, environment=INHERITED_ENV
        )
        clean_image_dir = _clean_image_dir(
            ctx, clean_recipe_revision, environment=INHERITED_ENV
        )
        images_dir = _env_dir(ctx, INHERITED_ENV) / "images"
        assert not (clean_image_dir / "base.sif").exists(), (
            "provisioning must not prebuild a clean SIF for derived clean",
            clean_image_dir,
        )

        # (b) Seed the same environment's fakeroot shared sandbox/stamp.
        marker_token = f"inherited-marker-{run_id}"
        cleanup_paths.append(source_shared / "opt" / "inherited-marker")
        stamp_token = await _shared_writer(
            ctx,
            http,
            original_config,
            environment=INHERITED_ENV,
            source_revision=source_revision,
            source_shared=source_shared,
            source_gen=source_gen,
            source_stamp=source_stamp,
            marker_name="/opt/inherited-marker",
            marker_token=marker_token,
            jobs=jobs,
            previous_stamp=None,
        )
        assert source_image_dir.is_dir(), source_image_dir
        restored_preview = await _preview(
            http, live, environment=INHERITED_ENV, root_mode="clean"
        )
        restored_plan = _preview_plan(restored_preview)
        assert restored_preview.get("root_mode") == "clean", restored_preview
        assert restored_plan.get("clean_source") == "derived", restored_plan
        assert (
            restored_plan.get("derived_source_revision") == source_revision
        ), restored_plan

        # (c) Requested-clean headless job builds base.sif from that fakeroot
        # generation and sees its marker.
        build_script = (
            "set -eu\n"
            "test -f /opt/inherited-marker\n"
            "marker=\"$(cat /opt/inherited-marker)\"\n"
            "printf 'marker=%s\\n' \"$marker\"\n"
            "printf 'inherited-clean-ok\\n'\n"
        )
        first_job = await _submit_headless(
            http,
            live,
            request_id=f"inherited-clean-build-{run_id}",
            script=build_script,
            environment=INHERITED_ENV,
            root_mode="clean",
        )
        jobs.append(first_job)
        first_terminal, code, stdout, stderr = await _wait_job_logs(
            http, live, first_job, environment=INHERITED_ENV
        )
        assert code == 0, (first_job, code, stdout, stderr)
        assert f"marker={marker_token}" in stdout, (stdout, stderr)
        assert "inherited-clean-ok" in stdout, (stdout, stderr)
        assert first_terminal.get("environment") == INHERITED_ENV, (
            first_terminal
        )
        assert (
            first_terminal.get("deployment_id")
            == f"live/queues/cpu/environments/{INHERITED_ENV}"
        ), first_terminal
        assert first_terminal.get("run_mode") == "headless", first_terminal
        first_manifest, first_digest = _assert_materialized_base(
            clean_image_dir,
            source_revision=source_revision,
            source_generation=source_gen,
            stamp=stamp_token,
            environment=INHERITED_ENV,
        )
        assert first_manifest["derived_source"]["kind"] == "shared-sandbox"
        _assert_no_staging(images_dir)

        # (d) Two concurrent requested-clean jobs overlap lock-free after
        # materialization.  A concurrent first-time build is intentionally
        # serialized by the generation lock; parallel start is asserted here
        # for already-materialized immutable base.sif jobs.
        events_name = f"inherited-events-{run_id}.txt"
        events_host = workspace_host / events_name
        cleanup_paths.append(events_host)
        tokens = [f"a-{run_id}", f"b-{run_id}"]
        outputs = [
            workspace_host / f"inherited-out-{token}.txt" for token in tokens
        ]
        cleanup_paths.extend(outputs)

        def parallel_script(index: int) -> str:
            own = tokens[index]
            peer = tokens[1 - index]
            out_name = outputs[index].name
            return (
                "set -eu\n"
                "test -f /opt/inherited-marker\n"
                "marker=\"$(cat /opt/inherited-marker)\"\n"
                f"events=/computemcp/workspace/{events_name}\n"
                f"out=/computemcp/workspace/{out_name}\n"
                f"printf 'start %s %s\\n' {shlex.quote(own)} "
                "\"$(date +%s%N)\" >> \"$events\"\n"
                "i=0\n"
                f"while ! grep -q '^start {peer} ' \"$events\" 2>/dev/null; do\n"
                "  i=$((i+1))\n"
                "  if [ \"$i\" -ge 450 ]; then\n"
                "    echo 'barrier-timeout' >&2\n"
                "    exit 4\n"
                "  fi\n"
                "  sleep 0.2\n"
                "done\n"
                "printf 'marker=%s\\n' \"$marker\" > \"$out\"\n"
                "printf 'marker=%s\\n' \"$marker\"\n"
                f"printf 'token=%s\\n' {shlex.quote(own)} >> \"$out\"\n"
                f"printf 'end %s %s\\n' {shlex.quote(own)} "
                "\"$(date +%s%N)\" >> \"$events\"\n"
                f"printf 'inherited-parallel:%s\\n' {shlex.quote(own)}\n"
            )

        async def submit_parallel(index: int) -> str:
            job_id = await _submit_headless(
                http,
                live,
                request_id=f"inherited-clean-parallel-{tokens[index]}",
                script=parallel_script(index),
                environment=INHERITED_ENV,
                root_mode="clean",
            )
            jobs.append(job_id)
            return job_id

        pair = await asyncio.gather(submit_parallel(0), submit_parallel(1))
        results = await asyncio.gather(
            *[
                _wait_job_logs(
                    http,
                    live,
                    job_id,
                    timeout=_JOB_WAIT,
                    environment=INHERITED_ENV,
                )
                for job_id in pair
            ]
        )
        for index, (terminal, code, stdout, stderr) in enumerate(results):
            assert code == 0, (pair[index], code, stdout, stderr)
            assert f"marker={marker_token}" in stdout, (stdout, stderr)
            assert f"inherited-parallel:{tokens[index]}" in stdout, (
                stdout,
                stderr,
            )
            assert terminal.get("environment") == INHERITED_ENV, terminal
            assert (
                terminal.get("deployment_id")
                == f"live/queues/cpu/environments/{INHERITED_ENV}"
            ), terminal
            assert terminal.get("run_mode") == "headless", terminal
            assert outputs[index].is_file(), outputs[index]
            text = outputs[index].read_text(encoding="utf-8")
            assert f"marker={marker_token}\n" in text, text
            assert f"token={tokens[index]}\n" in text, text
        assert outputs[0].read_bytes() != outputs[1].read_bytes()

        assert events_host.is_file(), events_host
        starts: dict[str, int] = {}
        ends: dict[str, int] = {}
        for line in events_host.read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if not parts:
                continue
            assert parts[0] in ("start", "end") and len(parts) == 3, line
            (starts if parts[0] == "start" else ends)[parts[1]] = int(parts[2])
        assert set(starts) == set(tokens), starts
        assert set(ends) == set(tokens), ends
        assert max(starts.values()) < min(ends.values()), (starts, ends)
        record_intervals = []
        for terminal in (results[0][0], results[1][0]):
            started = terminal.get("created_at")
            finished = terminal.get("terminal_at")
            assert isinstance(started, (int, float)), terminal
            assert isinstance(finished, (int, float)), terminal
            assert float(finished) > float(started), terminal
            record_intervals.append((float(started), float(finished)))
        assert max(item[0] for item in record_intervals) < min(
            item[1] for item in record_intervals
        ), record_intervals
        manifest_after, digest_after = _assert_materialized_base(
            clean_image_dir,
            source_revision=source_revision,
            source_generation=source_gen,
            stamp=stamp_token,
            environment=INHERITED_ENV,
        )
        assert digest_after == first_digest, (first_digest, digest_after)
        assert manifest_after["sif_digest"] == first_manifest["sif_digest"]
        _assert_no_staging(images_dir)
    finally:
        await _cancel_jobs(http, operator, jobs)
        if ctx.config_file.read_text(encoding="utf-8") != original_config:
            ctx.config_file.write_text(original_config, encoding="utf-8")
        with contextlib.suppress(Exception):
            await gatewayctl_ok(ctx, "operator", ["reload"])
        for path in reversed(cleanup_paths):
            _remove_path(path)
        if source_shared is not None:
            _remove_path(source_shared / "opt" / "inherited-marker")
            opt_dir = source_shared / "opt"
            template_opt = (
                source_image_dir / "sandbox" / "opt"
                if source_image_dir is not None
                else None
            )
            if opt_dir.is_dir() and (
                template_opt is None or not template_opt.exists()
            ):
                with contextlib.suppress(OSError):
                    opt_dir.rmdir()
        if clean_image_dir is not None:
            with contextlib.suppress(OSError):
                shutil.rmtree(clean_image_dir)
        if images_dir is not None:
            for staging in images_dir.glob(".staging-*"):
                with contextlib.suppress(OSError):
                    shutil.rmtree(staging)
