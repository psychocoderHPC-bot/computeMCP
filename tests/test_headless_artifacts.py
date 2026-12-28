# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline unit and HTTP coverage for headless artifact and log retrieval.

The tests exercise the frozen file-level retrieval contract through the real
helper module, the gateway HTTP routes and the MCP tool boundary.  Everything
runs on temporary directories and typed fakes; no scheduler, container,
network or SSH connection is contacted.
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import hashlib
import importlib.util
import inspect
import json
import logging
import os
import shutil
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import web

from compute_mcp import jobs as jobcore
from compute_mcp import schemas as schemas_pkg
from compute_mcp.gateway import (
    Gateway,
    JOB_NOT_FOUND_TEXT,
    _operation_from_path,
)
from compute_mcp.mcp_server import (
    GatewayClient,
    GatewayRequestError,
    MCP_TOOL_NAMES,
    build_server,
)
from test_gateway_v2 import (
    FakeTransport,
    auth,
    http_client,
    open_gateway,
    shared_raw,
)

BUNDLE_DIR = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
)
HELPER_PATH = BUNDLE_DIR / "computemcp-slurm-ops.py"
HELPER_CACHE: dict[str, object] = {}

DATA_HANDLE = "data_" + "a" * 16
OTHER_HANDLE = "data_" + "c" * 16
GRANT_ID = "dgrant_" + "b" * 16
JOB_ID = "job-artifacts1"
SLURM_ID = "42"
PLAN_DIGEST = "sha256:" + "d" * 64
LIST_PARSER = "computemcp-slurm-artifact-list-v1"
READ_PARSER = "computemcp-slurm-artifact-read-v1"
LOGS_PARSER = "computemcp-slurm-logs-v1"


def _helper():
    if "module" not in HELPER_CACHE:
        spec = importlib.util.spec_from_file_location(
            "computemcp_headless_artifacts_helper", str(HELPER_PATH)
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        HELPER_CACHE["module"] = module
    return HELPER_CACHE["module"]


def _canonical_cursor(after: str) -> str:
    raw = json.dumps(
        {"after": after, "v": 1},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str):
    padded = cursor + "=" * (-len(cursor) % 4)
    return json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))


def _write_frozen_settings(path: Path, job_id: str, settings: dict[str, str]) -> None:
    lines = [f"# computeMCP per-job settings for job {job_id} (unit test)"]
    for key, value in settings.items():
        lines.append(f"export {key}={value}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    path.chmod(0o600)


def _mount_record(
    *,
    handle: str = DATA_HANDLE,
    grant_id: str = GRANT_ID,
    native_path: str,
    mount_path: str = "/project/input",
    access: str = "ro",
) -> dict[str, object]:
    return {
        "handle": handle,
        "grant_id": grant_id,
        "native_path": native_path,
        "mount_path": mount_path,
        "access": access,
        "resource_revision": 1,
        "grant_revision": 1,
    }


def _plan_digest_for_mounts(
    *,
    handles: tuple[str, ...],
    mounts: tuple[dict[str, object], ...],
    shared: bool = False,
    audience: tuple[str, ...] = (),
) -> str:
    from compute_mcp.schemas.data import DataMountSpec, compute_digest

    specs = tuple(
        DataMountSpec(
            handle=str(item["handle"]),
            grant_id=str(item["grant_id"]),
            native_path=str(item["native_path"]),
            mount_path=str(item["mount_path"]),
            access=str(item["access"]),
            resource_revision=int(item["resource_revision"]),
            grant_revision=int(item["grant_revision"]),
        )
        for item in mounts
    )
    return compute_digest(
        handles=handles,
        mounts=specs,
        shared=shared,
        audience=audience,
    )


def _make_helper_job(
    tmp_path: Path,
    *,
    job_id: str = JOB_ID,
    workspace_scope: str = "private",
    with_data: bool = False,
    handle: str = DATA_HANDLE,
    result: object = None,
    logs: tuple[bytes, bytes] | None = None,
    settings_overrides: dict[str, str] | None = None,
    omit_settings: bool = False,
    omit_workspace: bool = False,
    extra_plan: bool = False,
    corrupt_plan: bool = False,
    plan_digest_mismatch: bool = False,
    data_handle_in_plan: str | None = None,
    container_runtime: str = "docker",
):
    root = tmp_path / "fixture"
    storage = root / "storage"
    state_dir = storage / "site" / "state" / "jobs" / job_id
    for directory in (
        root,
        storage,
        storage / "site",
        storage / "site" / "state",
        storage / "site" / "state" / "jobs",
        state_dir,
    ):
        directory.mkdir(parents=True, exist_ok=True)
        directory.chmod(0o700)

    home_base = root / "homes" / "site" / "queues" / "q1" / "environments" / "dev"
    home_base.mkdir(parents=True, exist_ok=True)
    home_base.chmod(0o700)
    if workspace_scope == "shared":
        workspace = root / "homes" / "site" / "workspaces" / "shared"
    else:
        workspace = root / "homes" / "site" / "workspaces" / "agents" / "A"
    workspace.mkdir(parents=True, exist_ok=True)
    workspace.chmod(0o700)

    generation = "a" * 64
    environment_dir = storage / "site" / "queues" / "q1" / "environments" / "dev"
    image_dir = environment_dir / "images" / generation
    settings = {
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_STATE_DIR": str(state_dir),
        "COMPUTEMCP_JOB_ID": job_id,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "A",
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": "site/queues/q1/environments/dev",
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
            environment_dir / "writable" / generation / "agents" / "A" / "sandbox"
        ),
        "COMPUTEMCP_HOME_BASE": str(home_base),
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": container_runtime,
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": base64.b64encode(
            json.dumps(
                {
                    "version": 1,
                    "argv": ["/bin/true"],
                    "env": {},
                    "cwd": "/home/ubuntu",
                }
            ).encode("utf-8")
        ).decode("ascii"),
    }
    if not omit_workspace:
        settings["COMPUTEMCP_WORKSPACE_DIR"] = str(workspace)
        settings["COMPUTEMCP_WORKSPACE_MODE"] = "rw"
        settings["COMPUTEMCP_WORKSPACE_SCOPE"] = workspace_scope

    data_root = root / "data" / "input"
    data_root.mkdir(parents=True, exist_ok=True)
    data_root.chmod(0o700)
    plan_digest = None
    if with_data:
        settings["COMPUTEMCP_DEPLOYMENT_GENERATION"] = "2"
        settings["COMPUTEMCP_DATA_ACTIVATION_TIMEOUT"] = "600"
        plan_handle = data_handle_in_plan or handle
        mount = _mount_record(
            handle=plan_handle,
            native_path=str(data_root),
        )
        plan_digest = _plan_digest_for_mounts(
            handles=(plan_handle,), mounts=(mount,)
        )
        helper = _helper()
        wire = {"plan_digest": plan_digest, "shared": False, "mounts": [mount]}
        normalized = helper._validate_data_mounts(wire)
        if plan_digest_mismatch:
            wrong_mount = dict(mount)
            wrong_mount["grant_revision"] = 9
            wrong_digest = _plan_digest_for_mounts(
                handles=(plan_handle,), mounts=(wrong_mount,)
            )
            helper._write_data_plan(
                str(state_dir),
                helper._validate_data_mounts(
                    {
                        "plan_digest": wrong_digest,
                        "shared": False,
                        "mounts": [wrong_mount],
                    }
                ),
            )
        elif corrupt_plan:
            (state_dir / "data-plan.json").write_text("{not-json", encoding="utf-8")
        else:
            helper._write_data_plan(str(state_dir), normalized)
        (state_dir / "data-plan.json").chmod(0o600)
    elif extra_plan:
        mount = _mount_record(native_path=str(data_root))
        written_digest = _plan_digest_for_mounts(
            handles=(handle,), mounts=(mount,)
        )
        helper = _helper()
        helper._write_data_plan(
            str(state_dir),
            helper._validate_data_mounts(
                {
                    "plan_digest": written_digest,
                    "shared": False,
                    "mounts": [mount],
                }
            ),
        )
        (state_dir / "data-plan.json").chmod(0o600)
        # The record exposes no data selection, so the request must send a
        # null expected digest; the helper rejects the unexpected plan file.
        plan_digest = None

    if settings_overrides:
        settings.update(settings_overrides)
    settings_path = state_dir / "srun-site.settings"
    if not omit_settings:
        _write_frozen_settings(settings_path, job_id, settings)

    if result is not None:
        result_path = state_dir / "result.json"
        if isinstance(result, bytes):
            result_path.write_bytes(result)
        elif isinstance(result, str):
            result_path.write_text(result, encoding="utf-8")
        else:
            result_path.write_text(json.dumps(result), encoding="utf-8")
        result_path.chmod(0o600)

    if logs is not None:
        (state_dir / f"slurm-{SLURM_ID}.out").write_bytes(logs[0])
        (state_dir / f"slurm-{SLURM_ID}.err").write_bytes(logs[1])
        for name in (f"slurm-{SLURM_ID}.out", f"slurm-{SLURM_ID}.err"):
            (state_dir / name).chmod(0o600)

    return SimpleNamespace(
        root=root,
        state_dir=state_dir,
        settings_path=settings_path,
        workspace=workspace,
        data_root=data_root,
        handle=handle,
        job_id=job_id,
        scheduler_id=SLURM_ID,
        plan_digest=plan_digest,
        settings=settings,
    )


def _artifact_payload(info, **extra):
    payload = {
        "protocol_version": 1,
        "request_id": "req-artifact",
        "op": "OBSERVE",
        "managed_job_id": info.job_id,
        "scheduler_id": info.scheduler_id,
        "settings_path": str(info.settings_path),
        "plan_digest": PLAN_DIGEST,
        "expected_data_plan_digest": (
            info.plan_digest.split(":", 1)[1] if info.plan_digest else None
        ),
    }
    payload.update(extra)
    return payload


def _helper_run(payload) -> dict:
    return _helper().run_request(
        json.dumps(payload, separators=(",", ":")).encode("utf-8")
    )


def _helper_list(info, **extra):
    payload = _artifact_payload(
        info,
        artifact_op="list",
        artifact_mount=extra.pop("mount", "workspace"),
        artifact_path=extra.pop("path", ""),
    )
    payload.update(extra)
    return _helper_run(payload)


def _helper_read(info, path: str, **extra):
    payload = _artifact_payload(
        info,
        artifact_op="read",
        artifact_mount=extra.pop("mount", "workspace"),
        artifact_path=path,
    )
    payload.update(extra)
    return _helper_run(payload)


def _helper_logs(info, **extra):
    payload = _artifact_payload(
        info,
        include_logs=True,
    )
    if "log_offset" not in extra:
        payload.pop("expected_data_plan_digest", None)
    payload.update(extra)
    return _helper_run(payload)


def _record_of(result: dict) -> dict:
    assert result["status"] == "ok", result
    assert len(result["records"]) == 1, result
    return result["records"][0]


def _rejection_code(result: dict) -> str:
    assert result["status"] == "rejected", result
    return str(result["code"])


# ---------------------------------------------------------------------------
# Helper-level artifact tests
# ---------------------------------------------------------------------------


def test_helper_capabilities_advertise_job_artifacts():
    caps = _helper().capabilities_payload()
    assert caps["job_artifacts_v1"] is True
    assert caps["data_source_create_v1"] is True
    assert set(caps["operations"]) == {
        "INSPECT",
        "TEST_ONLY",
        "SUBMIT",
        "OBSERVE",
        "CANCEL",
        "ATTACH",
        "DETACH",
        "DATA_PROBE",
        "DATA_CREATE_SOURCE",
        "DATA_ACTIVATE",
    }


@pytest.mark.parametrize("runtime", ["docker", "podman", "apptainer"])
def test_helper_artifact_and_log_retrieval_accepts_supported_runtimes(
    tmp_path, runtime
):
    info = _make_helper_job(
        tmp_path / runtime,
        container_runtime=runtime,
        logs=(b"out\n", b"err\n"),
    )
    (info.workspace / "file.txt").write_text("data", encoding="utf-8")
    list_record = _record_of(_helper_list(info))
    assert [entry["path"] for entry in list_record["entries"]] == ["file.txt"]
    read_record = _record_of(_helper_read(info, "file.txt"))
    assert base64.b64decode(read_record["data_b64"]) == b"data"
    logs_record = _record_of(
        _helper_logs(info, log_offset=0, log_limit=100)
    )
    assert logs_record["stdout"] == "out\n"
    assert logs_record["stderr"] == "err\n"


def test_helper_list_pagination_global_order_and_canonical_cursor(tmp_path):
    info = _make_helper_job(tmp_path)
    (info.workspace / "a").mkdir()
    (info.workspace / "a" / "child.txt").write_text("child", encoding="utf-8")
    (info.workspace / "a-b.txt").write_text("dash", encoding="utf-8")
    (info.workspace / "z.txt").write_text("z", encoding="utf-8")

    record = _record_of(
        _helper_list(
            info,
            artifact_recursive=True,
            artifact_entry_limit=2,
        )
    )
    assert record["mount"] == "workspace"
    assert record["path"] == ""
    assert record["recursive"] is True
    assert record["complete"] is False
    assert record["truncated"] is False
    assert record["next_cursor"]
    assert [entry["path"] for entry in record["entries"]] == ["a", "a-b.txt"]
    assert record["entries"][0] == {"path": "a", "type": "directory", "size": None}
    assert record["entries"][1] == {"path": "a-b.txt", "type": "file", "size": 4}
    assert record["next_cursor"] == _canonical_cursor("a-b.txt")

    second = _record_of(
        _helper_list(
            info,
            artifact_recursive=True,
            artifact_entry_limit=2,
            artifact_cursor=record["next_cursor"],
        )
    )
    assert [entry["path"] for entry in second["entries"]] == [
        "a/child.txt",
        "z.txt",
    ]
    assert second["next_cursor"] is None
    assert second["complete"] is True
    assert second["truncated"] is False

    # Cursor after "a/child.txt" must not skip a hyphen-sorted "a-b.txt"
    # because the helper sorts full relative paths, not DFS name order.
    after_child = _record_of(
        _helper_list(
            info,
            artifact_recursive=True,
            artifact_entry_limit=10,
            artifact_cursor=_canonical_cursor("a-b.txt"),
        )
    )
    assert [entry["path"] for entry in after_child["entries"]] == [
        "a/child.txt",
        "z.txt",
    ]

    noncanonical = base64.urlsafe_b64encode(
        json.dumps({"v": 1, "after": "a"}, separators=(", ", ": ")).encode()
    ).decode().rstrip("=")
    result = _helper_list(info, artifact_cursor=noncanonical)
    assert _rejection_code(result) == "invalid_cursor"


def test_helper_list_long_path_cursor_exceeds_512_chars(tmp_path):
    info = _make_helper_job(tmp_path)
    components = [f"d{index:02d}" + "x" * 37 for index in range(10)]
    assert all(len(component.encode("utf-8")) < 100 for component in components)
    parent = info.workspace.joinpath(*components)
    parent.mkdir(parents=True)
    long_name = "h" * 40
    (parent / long_name).write_bytes(b"long")
    (parent / "z.txt").write_bytes(b"z")
    relative_parent = "/".join(components)
    relative_long = f"{relative_parent}/{long_name}"
    assert len(relative_parent.encode("utf-8")) > 380
    assert len(relative_long.encode("utf-8")) <= 1024

    first = _record_of(
        _helper_list(
            info,
            path=relative_parent,
            artifact_entry_limit=1,
        )
    )
    assert [entry["path"] for entry in first["entries"]] == [relative_long]
    cursor = first["next_cursor"]
    assert cursor is not None
    assert len(cursor) > 512
    assert len(cursor) <= 4096
    assert _decode_cursor(cursor) == {"v": 1, "after": relative_long}

    second = _record_of(
        _helper_list(
            info,
            path=relative_parent,
            artifact_entry_limit=1,
            artifact_cursor=cursor,
        )
    )
    assert [entry["path"] for entry in second["entries"]] == [
        f"{relative_parent}/z.txt"
    ]


def test_helper_list_quote_heavy_path_cursor_exceeds_2048_chars(tmp_path):
    info = _make_helper_job(tmp_path)
    base_components = ['"' * 21 for _ in range(45)]
    base = "/".join(base_components)
    base_dir = info.workspace
    for component in base_components:
        base_dir = base_dir / component
        base_dir.mkdir()
    quote_name = '"' * 21
    quote_path = f"{base}/{quote_name}"
    assert len(quote_path.encode("utf-8")) == 1011
    assert len(quote_path.encode("utf-8")) <= 1024
    (base_dir / quote_name).write_bytes(b"x")
    (base_dir / "z.txt").write_bytes(b"z")

    first = _record_of(
        _helper_list(
            info,
            path=base,
            artifact_entry_limit=1,
        )
    )
    assert [entry["path"] for entry in first["entries"]] == [quote_path]
    assert first["complete"] is False
    cursor = first["next_cursor"]
    assert cursor is not None
    assert len(cursor) > 2048
    assert len(cursor) <= 4096
    assert _decode_cursor(cursor) == {"v": 1, "after": quote_path}

    second = _record_of(
        _helper_list(
            info,
            path=base,
            artifact_entry_limit=1,
            artifact_cursor=cursor,
        )
    )
    assert [entry["path"] for entry in second["entries"]] == [f"{base}/z.txt"]
    assert second["next_cursor"] is None
    assert second["complete"] is True


def test_helper_list_depth_and_scan_caps_mark_truncated(tmp_path):
    info = _make_helper_job(tmp_path)
    deep = info.workspace.joinpath(*("d%d" % index for index in range(9)))
    deep.mkdir(parents=True)
    (deep / "leaf.txt").write_text("x", encoding="utf-8")
    depth_record = _record_of(
        _helper_list(info, artifact_recursive=True)
    )
    assert depth_record["truncated"] is True
    assert depth_record["complete"] is False
    assert depth_record["next_cursor"] is None

    scan_info = _make_helper_job(tmp_path / "scan")
    for index in range(5001):
        (scan_info.workspace / f"f{index:05d}.txt").touch()
    scan_record = _record_of(
        _helper_list(
            scan_info, artifact_recursive=False, artifact_entry_limit=100
        )
    )
    assert scan_record["truncated"] is True
    assert scan_record["complete"] is False
    assert scan_record["next_cursor"] is None
    assert len(scan_record["entries"]) == 100
    assert [entry["path"] for entry in scan_record["entries"]] == [
        f"f{index:05d}.txt" for index in range(100)
    ]


def test_helper_list_scan_cap_counts_skipped_entries(tmp_path, monkeypatch):
    helper = _helper()
    monkeypatch.setattr(helper, "ARTIFACT_MAX_SCAN_ENTRIES", 8)
    info = _make_helper_job(tmp_path)
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    for index in range(4):
        (info.workspace / f"link{index}").symlink_to(outside)
    os.mkfifo(info.workspace / "pipe0")
    os.mkfifo(info.workspace / "pipe1")
    for index in range(2):
        bad_name = f"bad-{index}-".encode() + b"\xff.txt"
        fd = os.open(
            bytes(info.workspace) + b"/" + bad_name,
            os.O_WRONLY | os.O_CREAT,
            0o600,
        )
        os.close(fd)
    (info.workspace / "z.txt").write_text("z", encoding="utf-8")

    record = _record_of(
        _helper_list(info, artifact_recursive=True, artifact_entry_limit=100)
    )
    assert record["truncated"] is True
    assert record["complete"] is False
    assert record["next_cursor"] is None
    assert len(record["entries"]) <= 1


def test_helper_list_skips_symlinks_special_and_invalid_utf8(tmp_path):
    info = _make_helper_job(tmp_path)
    (info.workspace / "real.txt").write_text("real", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    (info.workspace / "link.txt").symlink_to(outside)
    (info.workspace / "dirlink").symlink_to(tmp_path)
    os.mkfifo(info.workspace / "pipe")
    bad_name = b"bad-\xff.txt"
    fd = os.open(bytes(info.workspace) + b"/" + bad_name, os.O_WRONLY | os.O_CREAT, 0o600)
    os.close(fd)

    record = _record_of(_helper_list(info, artifact_recursive=True))
    entries = [entry["path"] for entry in record["entries"]]
    assert entries == ["real.txt"]
    assert record["complete"] is True
    assert record["truncated"] is False


@pytest.mark.parametrize(
    "bad_path",
    [
        "/etc/passwd",
        "../outside",
        "a/../outside",
        "a//b",
        "a/",
        "a\\b",
        "a\x00b",
        "a\x01b",
        "a/./b",
        "\udcff",
    ],
)
def test_helper_rejects_unsafe_relative_paths(tmp_path, bad_path):
    info = _make_helper_job(tmp_path)
    (info.workspace / "file.txt").write_text("ok", encoding="utf-8")
    list_result = _helper_list(info, path=bad_path)
    assert _rejection_code(list_result) in ("path_invalid", "invalid_request")
    read_result = _helper_read(info, bad_path)
    assert _rejection_code(read_result) in ("path_invalid", "invalid_request")


def test_helper_rejects_symlink_roots_components_and_fifo(tmp_path):
    info = _make_helper_job(tmp_path)
    real = tmp_path / "real-workspace"
    real.mkdir()
    (real / "file.txt").write_text("data", encoding="utf-8")
    info.workspace.rmdir()
    info.workspace.symlink_to(real)
    assert _rejection_code(_helper_list(info)) == "symlink_rejected"

    info2 = _make_helper_job(tmp_path / "second")
    outside = tmp_path / "outside.dat"
    outside.write_text("secret", encoding="utf-8")
    (info2.workspace / "link.txt").symlink_to(outside)
    (info2.workspace / "dirlink").symlink_to(tmp_path)
    (info2.workspace / "sub").mkdir()
    (info2.workspace / "sub" / "link.txt").symlink_to(outside)
    os.mkfifo(info2.workspace / "fifo")

    assert _rejection_code(_helper_read(info2, "link.txt")) == "symlink_rejected"
    assert (
        _rejection_code(_helper_read(info2, "sub/link.txt"))
        == "symlink_rejected"
    )
    assert _rejection_code(_helper_read(info2, "dirlink/outside.dat")) in (
        "symlink_rejected",
        "path_invalid",
    )
    assert _rejection_code(_helper_read(info2, "fifo")) in (
        "path_invalid",
        "artifact_not_found",
    )


def test_helper_missing_components_return_artifact_not_found(tmp_path):
    info = _make_helper_job(tmp_path)
    (info.workspace / "file.txt").write_text("data", encoding="utf-8")
    assert (
        _rejection_code(_helper_list(info, path="missing/sub"))
        == "artifact_not_found"
    )
    assert (
        _rejection_code(_helper_list(info, path="missing"))
        == "artifact_not_found"
    )
    assert (
        _rejection_code(_helper_read(info, "missing/file.txt"))
        == "artifact_not_found"
    )
    assert (
        _rejection_code(_helper_read(info, "missing/sub/file.txt"))
        == "artifact_not_found"
    )
    assert (
        _rejection_code(_helper_read(info, "absent.txt"))
        == "artifact_not_found"
    )
    assert (
        _rejection_code(_helper_read(info, "file.txt/child"))
        == "path_invalid"
    )


def test_helper_missing_and_corrupt_state_settings_plan_codes(tmp_path):
    missing_state = _make_helper_job(tmp_path / "missing-state")
    shutil.rmtree(missing_state.state_dir)
    assert _rejection_code(_helper_list(missing_state)) == "job_state_missing"

    missing_settings = _make_helper_job(tmp_path / "missing-settings")
    missing_settings.settings_path.unlink()
    assert _rejection_code(_helper_list(missing_settings)) == "settings_missing"

    insecure_settings = _make_helper_job(tmp_path / "insecure-settings")
    insecure_settings.settings_path.chmod(0o644)
    assert _rejection_code(_helper_list(insecure_settings)) == "settings_insecure"

    corrupt_settings = _make_helper_job(tmp_path / "corrupt-settings")
    corrupt_settings.settings_path.write_text("garbage\n", encoding="utf-8")
    corrupt_settings.settings_path.chmod(0o600)
    assert _rejection_code(_helper_list(corrupt_settings)) == "settings_invalid"

    symlink_settings = _make_helper_job(tmp_path / "symlink-settings")
    real_settings = tmp_path / "real-settings"
    real_settings.write_bytes(symlink_settings.settings_path.read_bytes())
    real_settings.chmod(0o600)
    symlink_settings.settings_path.unlink()
    symlink_settings.settings_path.symlink_to(real_settings)
    assert _rejection_code(_helper_list(symlink_settings)) == "settings_insecure"

    missing_plan = _make_helper_job(tmp_path / "missing-plan", with_data=True)
    (missing_plan.state_dir / "data-plan.json").unlink()
    assert _rejection_code(_helper_list(missing_plan, mount=DATA_HANDLE)) == (
        "data_plan_missing"
    )

    corrupt_plan = _make_helper_job(
        tmp_path / "corrupt-plan", with_data=True, corrupt_plan=True
    )
    assert _rejection_code(_helper_list(corrupt_plan, mount=DATA_HANDLE)) == (
        "data_plan_invalid"
    )

    mismatch_plan = _make_helper_job(
        tmp_path / "mismatch-plan", with_data=True, plan_digest_mismatch=True
    )
    assert _rejection_code(_helper_list(mismatch_plan, mount=DATA_HANDLE)) == (
        "constraint_mismatch"
    )

    unexpected_plan = _make_helper_job(tmp_path / "unexpected-plan", extra_plan=True)
    assert _rejection_code(_helper_list(unexpected_plan)) == "constraint_mismatch"


def test_helper_mount_selection_and_expected_digest_binding(tmp_path):
    no_workspace = _make_helper_job(tmp_path / "no-workspace", omit_workspace=True)
    assert _rejection_code(_helper_list(no_workspace)) == "mount_not_selected"

    data_info = _make_helper_job(tmp_path / "data", with_data=True)
    unknown_handle = "data_" + "f" * 16
    assert _rejection_code(
        _helper_list(data_info, mount=unknown_handle)
    ) == "mount_not_selected"

    payload = _artifact_payload(
        data_info,
        artifact_op="list",
        artifact_mount=DATA_HANDLE,
        artifact_path="",
    )
    payload["expected_data_plan_digest"] = "e" * 64
    assert _rejection_code(_helper_run(payload)) == "constraint_mismatch"

    payload["expected_data_plan_digest"] = None
    assert _rejection_code(_helper_run(payload)) == "constraint_mismatch"

    # A data handle recorded in the plan but with a different handle name in
    # the request plan is rejected before any directory is opened.
    wrong_plan = _make_helper_job(
        tmp_path / "wrong-plan",
        with_data=True,
        data_handle_in_plan=OTHER_HANDLE,
    )
    assert _rejection_code(
        _helper_list(wrong_plan, mount=DATA_HANDLE)
    ) == "mount_not_selected"


def test_helper_read_pages_offsets_version_and_current_bytes(tmp_path):
    info = _make_helper_job(tmp_path)
    payload = bytes((index * 37) % 256 for index in range(150000))
    target = info.workspace / "large.bin"
    target.write_bytes(payload)
    target.chmod(0o600)
    expected_version = None
    offset = 0
    collected = bytearray()
    pages = 0
    while True:
        extra = {"artifact_offset": offset, "artifact_byte_limit": 65536}
        if expected_version is not None:
            extra["artifact_version"] = expected_version
        record = _record_of(_helper_read(info, "large.bin", **extra))
        raw_page = base64.b64decode(record["data_b64"], validate=True)
        assert record["size"] == len(payload)
        assert record["offset"] == offset
        assert record["bytes_read"] == len(raw_page)
        assert record["next_offset"] == offset + len(raw_page)
        assert record["eof"] is (record["next_offset"] >= len(payload))
        assert record["complete"] is record["eof"]
        assert record["truncated"] is (not record["eof"])
        assert record["sha256"] == hashlib.sha256(raw_page).hexdigest()
        assert len(record["artifact_version"]) == 64
        if expected_version is None:
            expected_version = record["artifact_version"]
        else:
            assert record["artifact_version"] == expected_version
        collected.extend(raw_page)
        pages += 1
        offset = record["next_offset"]
        if record["eof"]:
            break
    assert pages == 3
    assert bytes(collected) == payload

    eof_at_size = _record_of(
        _helper_read(
            info,
            "large.bin",
            artifact_offset=len(payload),
            artifact_version=expected_version,
        )
    )
    assert eof_at_size["offset"] == len(payload)
    assert eof_at_size["next_offset"] == len(payload)
    assert eof_at_size["bytes_read"] == 0
    assert eof_at_size["data_b64"] == ""
    assert eof_at_size["eof"] is True and eof_at_size["complete"] is True
    assert eof_at_size["truncated"] is False
    assert eof_at_size["sha256"] == hashlib.sha256(b"").hexdigest()

    beyond = _record_of(
        _helper_read(
            info,
            "large.bin",
            artifact_offset=len(payload) + 50,
            artifact_version=expected_version,
        )
    )
    assert beyond["offset"] == len(payload) + 50
    assert beyond["next_offset"] == len(payload)
    assert beyond["size"] == len(payload)
    assert beyond["bytes_read"] == 0
    assert beyond["eof"] is True

    # Supplied version mismatch is rejected before returning bytes.
    stale = _helper_read(
        info,
        "large.bin",
        artifact_offset=0,
        artifact_version="0" * 64,
    )
    assert _rejection_code(stale) == "artifact_changed"

    # Current-bytes semantics: mutation after completion is visible.
    first_page = _record_of(_helper_read(info, "large.bin", artifact_offset=0))
    updated = payload[:100] + b"CHANGED!!!" + payload[108:]
    target.write_bytes(updated)
    target.chmod(0o600)
    next_result = _helper_read(
        info,
        "large.bin",
        artifact_offset=first_page["next_offset"],
        artifact_version=first_page["artifact_version"],
    )
    assert _rejection_code(next_result) == "artifact_changed"
    fresh = _record_of(_helper_read(info, "large.bin", artifact_offset=0))
    assert base64.b64decode(fresh["data_b64"]) == updated[: len(base64.b64decode(fresh["data_b64"]))]


def test_helper_read_detects_same_size_in_place_mutation_pre_post_fstat(
    tmp_path, monkeypatch
):
    info = _make_helper_job(tmp_path)
    target = info.workspace / "mutating.bin"
    payload = b"A" * 200
    target.write_bytes(payload)
    target.chmod(0o600)
    helper = _helper()
    original_pread = os.pread

    def mutating_pread(fd, size, offset):
        chunk = original_pread(fd, size, offset)
        if offset == 0 and chunk:
            with open(target, "r+b") as handle:
                handle.seek(0)
                handle.write(b"B" * len(payload))
                handle.flush()
                os.fsync(handle.fileno())
            # Advance mtime explicitly so the identity token changes even on
            # coarse-timestamp filesystems (same-size in-place write).
            mutated_mtime = target.stat().st_mtime_ns + 10_000_000_000
            os.utime(target, ns=(mutated_mtime, mutated_mtime))
        return chunk

    monkeypatch.setattr(helper.os, "pread", mutating_pread)
    result = _helper_read(
        info,
        "mutating.bin",
        artifact_offset=0,
        artifact_byte_limit=200,
    )
    assert _rejection_code(result) == "artifact_changed"


def test_helper_artifact_result_metadata_guard_and_legacy_result(tmp_path):
    matching_result = {
        "version": 1,
        "job_id": JOB_ID,
        "slurm_job_id": SLURM_ID,
        "exit_code": 7,
        "state": "failed",
        "finished_at": 123.5,
    }
    info = _make_helper_job(tmp_path / "match", result=matching_result)
    (info.workspace / "file.txt").write_text("abc", encoding="utf-8")
    record = _record_of(_helper_list(info))
    assert record["result"]["exit_code"] == 7
    assert record["result"]["job_id"] == JOB_ID
    read_record = _record_of(_helper_read(info, "file.txt"))
    assert read_record["result"]["exit_code"] == 7

    mismatched = dict(matching_result, job_id="job-other")
    mismatch_info = _make_helper_job(tmp_path / "mismatch", result=mismatched)
    (mismatch_info.workspace / "file.txt").write_text("abc", encoding="utf-8")
    assert _record_of(_helper_list(mismatch_info))["result"] is None
    assert _record_of(_helper_read(mismatch_info, "file.txt"))["result"] is None

    mismatched_slurm = dict(matching_result, slurm_job_id="999")
    slurm_info = _make_helper_job(tmp_path / "slurm", result=mismatched_slurm)
    (slurm_info.workspace / "file.txt").write_text("abc", encoding="utf-8")
    assert _record_of(_helper_list(slurm_info))["result"] is None

    corrupt_info = _make_helper_job(tmp_path / "corrupt", result="{not-json")
    (corrupt_info.workspace / "file.txt").write_text("abc", encoding="utf-8")
    assert _record_of(_helper_list(corrupt_info))["result"] is None

    symlink_info = _make_helper_job(tmp_path / "symlink")
    (symlink_info.workspace / "file.txt").write_text("abc", encoding="utf-8")
    real_result = tmp_path / "real-result.json"
    real_result.write_text(json.dumps(matching_result), encoding="utf-8")
    (symlink_info.state_dir / "result.json").symlink_to(real_result)
    assert _record_of(_helper_list(symlink_info))["result"] is None

    # Legacy log result read keeps its historical behavior: no expected IDs
    # and no guarded catch changes for a mismatched result.json.
    legacy_info = _make_helper_job(
        tmp_path / "legacy",
        result=mismatched,
        logs=(b"out\n", b"err\n"),
    )
    legacy = _helper()._handle_logs_read(
        {"settings_path": str(legacy_info.settings_path)},
        {"managed_job_id": legacy_info.job_id, "scheduler_id": SLURM_ID},
    )
    assert legacy["status"] == "ok"
    legacy_record = legacy["records"][0]
    assert legacy_record["result"]["job_id"] == "job-other"
    assert "paging" not in legacy_record
    assert "stdout_offset" not in legacy_record


def test_helper_log_paging_large_streams_exact_reconstruction_and_result(
    tmp_path,
):
    marker = "m" * 12
    stdout = "".join(f"out-{index:04d}-{marker}\n" for index in range(1800)).encode()
    stderr = "".join(f"err-{index:04d}-{marker}\n" for index in range(1600)).encode()
    assert len(stdout) > 32768 and len(stderr) > 32768
    result = {
        "version": 1,
        "job_id": JOB_ID,
        "slurm_job_id": SLURM_ID,
        "exit_code": 7,
        "state": "failed",
        "finished_at": 99.0,
    }
    info = _make_helper_job(
        tmp_path, logs=(stdout, stderr), result=result
    )

    def reconstruct(field: str) -> tuple[str, int]:
        offset = 0
        chunks = []
        pages = 0
        while True:
            record = _record_of(
                _helper_logs(
                    info,
                    log_offset=offset,
                    log_limit=10000,
                )
            )
            assert record["paging"] is True
            assert record["log_offset"] == offset
            assert record["log_limit"] == 10000
            assert record["result"]["exit_code"] == 7
            size = record[f"{field}_size"]
            present = record[f"{field}_present"]
            assert present is True
            assert record[f"{field}_offset"] == offset
            next_offset = record[f"{field}_next_offset"]
            assert next_offset > offset
            assert next_offset <= size
            assert next_offset - offset <= 10000 + 1024
            assert record[f"{field}_eof"] is (next_offset >= size)
            assert record[f"{field}_complete"] is record[f"{field}_eof"]
            assert record[f"{field}_truncated"] is (next_offset < size)
            chunks.append(record[field])
            pages += 1
            offset = next_offset
            if record[f"{field}_complete"]:
                break
        assert pages >= 4
        return "".join(chunks), pages

    reconstructed_out, _ = reconstruct("stdout")
    reconstructed_err, _ = reconstruct("stderr")
    assert reconstructed_out == stdout.decode("utf-8")
    assert reconstructed_err == stderr.decode("utf-8")

    # Legacy tail stays the last 32768 sanitized bytes, unchanged fields.
    legacy = _record_of(_helper_logs(info))
    assert legacy["stdout"] == stdout.decode("utf-8")[-32768:]
    assert legacy["stderr"] == stderr.decode("utf-8")[-32768:]
    assert legacy["stdout_truncated"] is True
    assert legacy["stderr_truncated"] is True
    assert "paging" not in legacy
    assert "stdout_offset" not in legacy
    assert legacy["result"]["exit_code"] == 7


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (b"AAA\xc3\xa9BBBB", "AAA\u00e9BBBB"),
        (b"hi\x1b[31mred\x1b[0m", "hired"),
        (b"tail\xc3", "tail\ufffd"),
        (b"tail\x1b[", "tail ["),
        (b"1234\x1b[31mx", "1234x"),
    ],
)
def test_helper_log_paging_safe_cut_matches_full_sanitizer(
    tmp_path, payload, expected
):
    info = _make_helper_job(tmp_path, logs=(payload, b""))
    helper = _helper()
    assert helper._sanitize_log_bytes(payload) == expected
    offset = 0
    chunks = []
    pages = 0
    while True:
        record = _record_of(
            _helper_logs(info, log_offset=offset, log_limit=4)
        )
        chunks.append(record["stdout"])
        next_offset = record["stdout_next_offset"]
        assert next_offset > offset
        assert next_offset <= len(payload)
        assert next_offset - offset <= 4 + 1024
        pages += 1
        offset = next_offset
        if record["stdout_complete"]:
            break
        assert pages < 50
    assert "".join(chunks) == expected


def test_helper_log_paging_long_csi_equivalence_with_legacy(tmp_path):
    long_csi = b"\x1b[" + b"1" * 1500 + b"m"
    payload = b"head" + long_csi + b"tail\n"
    info = _make_helper_job(tmp_path, logs=(payload, b""))
    helper = _helper()
    expected = helper._sanitize_log_bytes(payload)
    assert expected == "head [" + "1" * 1500 + "mtail\n"
    legacy = _record_of(_helper_logs(info))
    assert legacy["stdout"] == expected[-32768:]

    offset = 0
    chunks = []
    while True:
        record = _record_of(_helper_logs(info, log_offset=offset, log_limit=64))
        chunks.append(record["stdout"])
        offset = record["stdout_next_offset"]
        if record["stdout_complete"]:
            break
    assert "".join(chunks) == expected


def test_helper_log_paging_validation_and_missing_logs(tmp_path):
    info = _make_helper_job(tmp_path, logs=(b"abc\n", b""))
    assert _rejection_code(
        _helper_logs(info, log_limit=10)
    ) == "invalid_request"
    assert _rejection_code(
        _helper_logs(info, include_logs=False, log_offset=0)
    ) == "unknown_field"
    assert _rejection_code(
        _helper_run(
            _artifact_payload(
                info,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path="",
                include_logs=True,
            )
        )
    ) == "invalid_request"

    absent = _make_helper_job(tmp_path / "absent")
    record = _record_of(_helper_logs(absent, log_offset=0, log_limit=4))
    assert record["stdout_present"] is False
    assert record["stderr_present"] is False
    assert record["stdout"] == "" and record["stderr"] == ""
    assert record["stdout_size"] is None and record["stderr_size"] is None
    assert record["stdout_offset"] == 0
    assert record["stdout_next_offset"] == 0
    assert record["stdout_eof"] is True
    assert record["stdout_complete"] is True
    assert record["stdout_truncated"] is False
    assert record["result"] is None


# ---------------------------------------------------------------------------
# Gateway HTTP fakes and fixtures
# ---------------------------------------------------------------------------


def _gateway_result(job_id: str, scheduler_id: str | None = SLURM_ID, exit_code: int = 0):
    return {
        "version": 1,
        "job_id": job_id,
        "slurm_job_id": scheduler_id,
        "exit_code": exit_code,
        "state": "completed" if exit_code == 0 else "failed",
        "finished_at": 1.0,
    }


def _ok_outcome(record: dict, parser_version: str):
    return SimpleNamespace(
        status="ok",
        code="ok",
        records=[record],
        parser_version=parser_version,
    )


class _RejectedOutcome:
    def __init__(self, code: str, status: str = "rejected"):
        self.status = status
        self.code = code
        self.records = ()
        self.parser_version = ""


class ArtifactTransport(FakeTransport):
    """Typed helper double for artifact and log retrieval routes."""

    def __init__(self) -> None:
        super().__init__()
        self.available = True
        self.job_artifacts_v1 = True
        self.data_mounts_v1 = True
        self.data_source_create_v1 = True
        self.lifecycle_requests: list[object] = []
        self.artifact_handler = None
        self.logs_handler = None
        self.raise_lifecycle: BaseException | None = None
        self.read_bytes = b"hello"
        self.artifact_version = hashlib.sha256(b"stable-file").hexdigest()
        self.stdout_bytes = b"out\n"
        self.stderr_bytes = b"err\n"
        self.exit_code = 0
        self.paging_parser_version = LOGS_PARSER
        self.legacy_parser_version: str | None = LOGS_PARSER
        self.result_override = None

    def capabilities(self, target=None) -> dict[str, object]:
        caps = super().capabilities(target)
        caps.update(
            {
                "available": self.available,
                "job_artifacts_v1": self.job_artifacts_v1,
                "data_mounts_v1": self.data_mounts_v1,
                "data_source_create_v1": self.data_source_create_v1,
            }
        )
        return caps

    async def _maybe(self, value):
        if inspect.isawaitable(value):
            return await value
        return value

    def _result(self, job_id: str, scheduler_id):
        if self.result_override is not None:
            value = self.result_override
            return value(job_id, scheduler_id) if callable(value) else value
        return _gateway_result(job_id, scheduler_id, self.exit_code)

    def _default_artifact(self, request):
        op = getattr(request, "artifact_op", None)
        mount = getattr(request, "artifact_mount", "")
        path = getattr(request, "artifact_path", "")
        job_id = getattr(request, "managed_job_id", JOB_ID)
        scheduler_id = getattr(request, "scheduler_id", SLURM_ID)
        if op == "list":
            recursive = bool(getattr(request, "artifact_recursive", False))
            record = {
                "managed_job_id": job_id,
                "artifact_op": "list",
                "mount": mount,
                "path": path,
                "recursive": recursive,
                "entries": [
                    {"path": "file.txt", "type": "file", "size": 5},
                    {"path": "sub", "type": "directory", "size": None},
                ],
                "next_cursor": None,
                "truncated": False,
                "complete": True,
                "result": self._result(job_id, scheduler_id),
            }
            return _ok_outcome(record, LIST_PARSER)
        offset = int(getattr(request, "artifact_offset", 0) or 0)
        limit = int(getattr(request, "artifact_byte_limit", 65536) or 65536)
        data = self.read_bytes
        page = data[offset : offset + limit]
        next_offset = min(offset + len(page), len(data))
        eof = next_offset >= len(data)
        record = {
            "managed_job_id": job_id,
            "artifact_op": "read",
            "mount": mount,
            "path": path,
            "size": len(data),
            "offset": offset,
            "next_offset": next_offset,
            "eof": eof,
            "complete": eof,
            "truncated": not eof,
            "bytes_read": len(page),
            "sha256": hashlib.sha256(page).hexdigest(),
            "data_b64": base64.b64encode(page).decode("ascii"),
            "artifact_version": self.artifact_version,
            "result": self._result(job_id, scheduler_id),
        }
        return _ok_outcome(record, READ_PARSER)

    def _stream_page(self, name: str, data: bytes, offset: int, limit: int) -> dict:
        raw = data[offset : offset + limit]
        next_offset = offset + len(raw)
        eof = next_offset >= len(data)
        return {
            name: raw.decode("utf-8", errors="replace"),
            f"{name}_present": True,
            f"{name}_offset": offset,
            f"{name}_next_offset": next_offset,
            f"{name}_size": len(data),
            f"{name}_eof": eof,
            f"{name}_complete": eof,
            f"{name}_truncated": not eof,
        }

    def _default_logs(self, request):
        job_id = getattr(request, "managed_job_id", JOB_ID)
        scheduler_id = getattr(request, "scheduler_id", SLURM_ID)
        offset = getattr(request, "log_offset", None)
        result = self._result(job_id, scheduler_id)
        if offset is not None:
            limit = getattr(request, "log_limit", None) or 32768
            record = {
                "managed_job_id": job_id,
                "scheduler_id": scheduler_id,
                "paging": True,
                "log_offset": offset,
                "log_limit": limit,
                "result": result,
            }
            record.update(
                self._stream_page("stdout", self.stdout_bytes, offset, limit)
            )
            record.update(
                self._stream_page("stderr", self.stderr_bytes, offset, limit)
            )
            return _ok_outcome(record, self.paging_parser_version)
        record = {
            "managed_job_id": job_id,
            "scheduler_id": scheduler_id,
            "stdout": self.stdout_bytes.decode("utf-8", errors="replace"),
            "stderr": self.stderr_bytes.decode("utf-8", errors="replace"),
            "stdout_present": True,
            "stderr_present": True,
            "stdout_truncated": False,
            "stderr_truncated": False,
            "result": result,
        }
        outcome = _ok_outcome(record, self.legacy_parser_version or "")
        if self.legacy_parser_version is None:
            del outcome.parser_version
        return outcome

    async def lifecycle(self, target, request, *, timeout=None):
        self.lifecycle_requests.append(request)
        if self.raise_lifecycle is not None:
            raise self.raise_lifecycle
        if getattr(request, "artifact_op", None) is not None:
            if self.artifact_handler is not None:
                return await self._maybe(self.artifact_handler(request))
            return self._default_artifact(request)
        if getattr(request, "include_logs", False):
            if self.logs_handler is not None:
                return await self._maybe(self.logs_handler(request))
            return self._default_logs(request)
        return SimpleNamespace(status="ok", code="ok", records=())


def _raw_with_admin() -> dict:
    raw = shared_raw()
    raw["clients"]["admin"] = {"token": "tok-admin", "admin": True, "access": {}}
    return raw


async def _artifact_gateway(tmp_path, *, transport=None, open_route=True):
    transport = transport or ArtifactTransport()
    env = await open_gateway(
        tmp_path,
        raw=_raw_with_admin(),
        transport=transport,
        open_route=open_route,
    )
    client = await http_client(env.gw, env.gw.create_app())
    return env, transport, client


async def _submit_terminal_headless(
    env,
    client,
    *,
    workspace_scope: str = "private",
    mode: str = "rw",
    request_id: str | None = None,
):
    request_id = request_id or f"headless-art-{len(env.gw._ensure_jobs().store.scan())}"
    body = {
        "queue": "q-v100",
        "environment": "development",
        "request_id": request_id,
        "run_mode": "headless",
        "command": ["/bin/true"],
        "workspace": {"scope": workspace_scope, "mode": mode},
    }
    response = await client.post(
        "/v1/targets/rosi/sbatch",
        headers=auth("tok-alpaka"),
        json=body,
    )
    assert response.status == 200, await response.text()
    job_id = (await response.json())["job_id"]
    store = env.gw._ensure_jobs().store
    record = store.load_record(job_id)
    terminal = dataclasses.replace(
        record,
        state=jobcore.TERMINAL,
        scheduler_state="COMPLETED",
        terminal_reason="scheduler_completed",
        slurm_job_id=record.slurm_job_id or SLURM_ID,
    )
    store.save_record(terminal)
    return store.load_record(job_id)


def _with_data_selection(
    record,
    *,
    handle: str = DATA_HANDLE,
    native_path: str = "/project/data",
    digest: str | None = None,
):
    mount = _mount_record(handle=handle, native_path=native_path)
    if digest is None:
        digest = _plan_digest_for_mounts(handles=(handle,), mounts=(mount,))
    return dataclasses.replace(
        record,
        schema_version=6,
        data_handles=(handle,),
        data_mounts=(mount,),
        data_plan_digest=digest,
    )


class _Recheck:
    def __init__(self, results=None):
        self.results = list(results if results is not None else [(True, None)])
        self.calls: list[dict] = []

    def recheck_plan_for_activation(self, **kwargs):
        self.calls.append(dict(kwargs))
        if len(self.results) > 1:
            return self.results.pop(0)
        return self.results[0]


async def _get(client, job_id, token, path="", params=None):
    query = params or {}
    response = await client.get(
        f"/v1/jobs/{job_id}{path}",
        headers=auth(token),
        params=query,
    )
    return response


async def _json(response):
    return await response.json()


# ---------------------------------------------------------------------------
# Gateway authorization, status and capability tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_artifacts_owner_only_no_admin_bypass_foreign_unknown_404(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        owner = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert owner.status == 200, await owner.text()

        before = len(transport.lifecycle_requests)
        for token in ("tok-restricted", "tok-admin"):
            response = await _get(
                client,
                record.job_id,
                token,
                "/artifacts",
                {"mount": "workspace", "path": ""},
            )
            assert response.status == 404, await response.text()
            assert (await response.json())["code"] == "not_found"
            read = await _get(
                client,
                record.job_id,
                token,
                "/artifacts/read",
                {"mount": "workspace", "path": "file.txt"},
            )
            assert read.status == 404, await read.text()
        unknown = await _get(
            client,
            "job-" + "0" * 32,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert unknown.status == 404, await unknown.text()
        assert len(transport.lifecycle_requests) == before
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_headless_logs_owner_only_legacy_and_paging_no_admin_bypass(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        for params in (None, {"offset": 0, "limit": 100}):
            owner = await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/logs",
                params,
            )
            assert owner.status == 200, await owner.text()
            if params is None:
                legacy_body = await owner.json()
                assert legacy_body["available"] is True
                assert "paging" not in legacy_body
            else:
                paging_body = await owner.json()
                assert paging_body["available"] is True
                assert paging_body["paging"] is True
            for token in ("tok-restricted", "tok-admin"):
                denied = await _get(
                    client,
                    record.job_id,
                    token,
                    "/logs",
                    params,
                )
                assert denied.status == 404, await denied.text()
                assert (await denied.json())["code"] == "not_found"
            unknown = await _get(
                client,
                "job-" + "0" * 32,
                "tok-alpaka",
                "/logs",
                params,
            )
            assert unknown.status == 404
        # Non-headless admin behavior stays 400 on legacy and paging routes.
        legacy_record = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="logs-nonheadless",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            queue="q-v100",
            environment="development",
            state=jobcore.PENDING,
        )
        env.gw._ensure_jobs().store.save_record(legacy_record)
        for token, expected in (("tok-alpaka", 400), ("tok-admin", 400), ("tok-restricted", 404)):
            response = await _get(
                client, legacy_record.job_id, token, "/logs"
            )
            assert response.status == expected, await response.text()
            if expected == 400:
                assert (await response.json())["code"] == "invalid_request"
        paging_admin = await _get(
            client,
            legacy_record.job_id,
            "tok-admin",
            "/logs",
            {"offset": 0, "limit": 100},
        )
        assert paging_admin.status == 400, await paging_admin.text()
        assert (await paging_admin.json())["code"] == "invalid_request"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_pending_not_started_and_non_headless_shared_artifact_400(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        store = env.gw._ensure_jobs().store
        pending = dataclasses.replace(
            record, state=jobcore.PENDING, slurm_job_id=None
        )
        store.save_record(pending)
        artifacts = await _get(
            client,
            pending.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert artifacts.status == 409, await artifacts.text()
        assert (await artifacts.json())["code"] == "job_not_started"
        for params in (None, {"offset": 0, "limit": 100}):
            logs = await _get(
                client,
                pending.job_id,
                "tok-alpaka",
                "/logs",
                params,
            )
            assert logs.status == 200, await logs.text()
            body = await logs.json()
            assert body["available"] is False
            assert body["code"] == "job_not_started"

        non_headless = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="artifact-nonheadless",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobcore.TERMINAL,
        )
        store.save_record(non_headless)
        denied = await _get(
            client,
            non_headless.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert denied.status == 400, await denied.text()
        assert (await denied.json())["code"] == "invalid_request"

        shared = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="artifact-shared",
            owner_client_id="alpaka",
            target="rosi",
            kind="shared",
            schema_version=3,
            state=jobcore.TERMINAL,
        )
        store.save_record(shared)
        denied_shared = await _get(
            client,
            shared.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert denied_shared.status == 400, await denied_shared.text()
        assert (await denied_shared.json())["code"] == "invalid_request"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_incomplete_binding_409(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        incomplete = dataclasses.replace(record, rendered_sbatch_argv=())
        env.gw._ensure_jobs().store.save_record(incomplete)
        response = await _get(
            client,
            incomplete.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert response.status == 409, await response.text()
        assert (await response.json())["code"] == "incomplete_binding"
        assert transport.lifecycle_requests == []
        for params in (None, {"offset": 0, "limit": 100}):
            logs = await _get(
                client,
                incomplete.job_id,
                "tok-alpaka",
                "/logs",
                params,
            )
            assert logs.status == 200, await logs.text()
            assert (await logs.json())["code"] == "incomplete_binding"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("helper_code", "status", "code"),
    [
        ("job_state_missing", 409, "job_expired"),
        ("settings_missing", 409, "job_expired"),
        ("data_plan_missing", 409, "job_expired"),
        ("job_state_unreadable", 503, "job_unavailable"),
        ("state_dir_invalid", 503, "job_unavailable"),
        ("settings_insecure", 503, "job_unavailable"),
        ("settings_invalid", 503, "job_unavailable"),
        ("data_plan_invalid", 503, "job_unavailable"),
        ("invalid_data_mounts", 503, "job_unavailable"),
        ("constraint_mismatch", 503, "job_unavailable"),
        ("mount_unavailable", 503, "job_unavailable"),
        ("mount_not_selected", 409, "mount_not_selected"),
        ("artifact_not_found", 404, "artifact_not_found"),
        ("artifact_changed", 409, "artifact_changed"),
        ("path_invalid", 400, "invalid_request"),
        ("invalid_request", 400, "invalid_request"),
        ("symlink_rejected", 400, "symlink_rejected"),
        ("invalid_cursor", 400, "invalid_cursor"),
        ("unknown_field", 409, "unsupported_capability"),
        ("unsupported_operation", 409, "unsupported_capability"),
    ],
)
async def test_artifact_helper_error_code_mapping(
    tmp_path, helper_code, status, code
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        transport.artifact_handler = lambda request: _RejectedOutcome(helper_code)
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert response.status == status, await response.text()
        assert (await response.json())["code"] == code
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_routes_route_closed_and_capability_gates(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    record = await _submit_terminal_headless(env, client)
    await client.close()
    await env.gw.stop()
    # Fresh gateway over the same durable state with no live route and no
    # injected transport: retrieval must fail closed before any helper call.
    gw = Gateway(env.cfg, state_root=tmp_path / "state", slurm_transport=None)
    gw._slurm_transport = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AssertionError("route-closed request dispatched helper")
    )
    closed_client = await http_client(gw, gw.create_app())
    try:
        for path, params in (
            ("/artifacts", {"mount": "workspace", "path": ""}),
            ("/logs", {"offset": 0, "limit": 100}),
        ):
            response = await _get(
                closed_client, record.job_id, "tok-alpaka", path, params
            )
            assert response.status == 503, await response.text()
            assert (await response.json())["code"] == "job_unavailable"
    finally:
        await closed_client.close()
        await gw.stop()

    caps_dir = tmp_path / "caps"
    caps_dir.mkdir()
    env, transport, client = await _artifact_gateway(caps_dir)
    try:
        record = await _submit_terminal_headless(env, client)
        transport.job_artifacts_v1 = False
        artifact = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert artifact.status == 409, await artifact.text()
        assert (await artifact.json())["code"] == "unsupported_capability"
        paging = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": 0, "limit": 100},
        )
        assert paging.status == 409, await paging.text()
        assert (await paging.json())["code"] == "unsupported_capability"
        # Legacy logs do not require the new capability.
        legacy = await _get(client, record.job_id, "tok-alpaka", "/logs")
        assert legacy.status == 200, await legacy.text()
        assert (await legacy.json())["available"] is True

        transport.job_artifacts_v1 = True
        transport.data_mounts_v1 = False
        data_record = _with_data_selection(record)
        env.gw._ensure_jobs().store.save_record(data_record)
        fake_access = _Recheck([(True, None)])
        env.gw._data_access = lambda: fake_access  # type: ignore[method-assign]
        data_artifact = await _get(
            client,
            data_record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": DATA_HANDLE, "path": ""},
        )
        assert data_artifact.status == 409, await data_artifact.text()
        assert (await data_artifact.json())["code"] == "unsupported_capability"

        transport.data_mounts_v1 = True
        transport.available = False
        unavailable = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert unavailable.status == 503, await unavailable.text()
        assert (await unavailable.json())["code"] == "job_unavailable"
        paging_unavailable = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": 0, "limit": 100},
        )
        assert paging_unavailable.status == 503, await paging_unavailable.text()
        assert (await paging_unavailable.json())["code"] == "job_unavailable"
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Mount selection, shared use and data grant recheck
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_workspace_selection_layout_and_shared_use_revocation(
    tmp_path,
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        store = env.gw._ensure_jobs().store
        missing_workspace = dataclasses.replace(
            record,
            workspace_scope=None,
            workspace_mode=None,
            workspace_dir=None,
        )
        store.save_record(missing_workspace)
        response = await _get(
            client,
            missing_workspace.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert response.status == 409, await response.text()
        assert (await response.json())["code"] == "mount_not_selected"

        mismatch = dataclasses.replace(
            record, workspace_dir="/scratch/other/workspace"
        )
        store.save_record(mismatch)
        response = await _get(
            client,
            mismatch.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert response.status == 503, await response.text()
        assert (await response.json())["code"] == "job_unavailable"
        assert transport.lifecycle_requests == []

        private = dataclasses.replace(record, workspace_scope="private")
        store.save_record(private)
        original_shared = env.gw._shared_use_allowed_for_principal
        env.gw._shared_use_allowed_for_principal = lambda principal, name: (  # type: ignore[method-assign]
            (_ for _ in ()).throw(AssertionError("private workspace checked shared-use"))
        )
        private_ok = await _get(
            client,
            private.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert private_ok.status == 200, await private_ok.text()
        env.gw._shared_use_allowed_for_principal = original_shared  # type: ignore[method-assign]

        shared_record = await _submit_terminal_headless(
            env,
            client,
            workspace_scope="shared",
            request_id="headless-shared-artifact",
        )
        before = len(transport.lifecycle_requests)
        env.gw._shared_use_allowed_for_principal = lambda principal, name: False  # type: ignore[method-assign]
        revoked = await _get(
            client,
            shared_record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert revoked.status == 403, await revoked.text()
        assert (await revoked.json())["code"] == "data_access_denied"
        assert len(transport.lifecycle_requests) == before

        calls = {"count": 0}

        def shared_sequence(principal, name):
            calls["count"] += 1
            return calls["count"] == 1

        env.gw._shared_use_allowed_for_principal = shared_sequence  # type: ignore[method-assign]
        before = len(transport.lifecycle_requests)
        post_revoked = await _get(
            client,
            shared_record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert post_revoked.status == 403, await post_revoked.text()
        assert (await post_revoked.json())["code"] == "data_access_denied"
        assert len(transport.lifecycle_requests) == before + 1
        assert calls["count"] == 2
        env.gw._shared_use_allowed_for_principal = original_shared  # type: ignore[method-assign]
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_data_mount_selection_digest_and_expected_wire_field(
    tmp_path,
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        base = await _submit_terminal_headless(env, client)
        store = env.gw._ensure_jobs().store
        base_workspace = await _get(
            client,
            base.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert base_workspace.status == 200, await base_workspace.text()
        assert getattr(
            transport.lifecycle_requests[-1],
            "expected_data_plan_digest",
            "missing",
        ) is None
        transport.lifecycle_requests.clear()
        data_record = _with_data_selection(base)
        store.save_record(data_record)
        fake_access = _Recheck([(True, None)])
        env.gw._data_access = lambda: fake_access  # type: ignore[method-assign]

        unrecorded = await _get(
            client,
            data_record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": OTHER_HANDLE, "path": ""},
        )
        assert unrecorded.status == 409, await unrecorded.text()
        assert (await unrecorded.json())["code"] == "mount_not_selected"
        assert transport.lifecycle_requests == []
        assert fake_access.calls == []

        missing_digest = dataclasses.replace(
            data_record, data_plan_digest=None
        )
        store.save_record(missing_digest)
        missing = await _get(
            client,
            missing_digest.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": DATA_HANDLE, "path": ""},
        )
        assert missing.status == 503, await missing.text()
        assert (await missing.json())["code"] == "job_unavailable"
        assert transport.lifecycle_requests == []

        corrupt_digest = dataclasses.replace(
            data_record, data_plan_digest="sha256:" + "f" * 64
        )
        store.save_record(corrupt_digest)
        corrupt = await _get(
            client,
            corrupt_digest.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": DATA_HANDLE, "path": ""},
        )
        assert corrupt.status == 503, await corrupt.text()
        assert (await corrupt.json())["code"] in (
            "job_unavailable",
            "state_corrupt",
        )

        store.save_record(data_record)
        success = await _get(
            client,
            data_record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": DATA_HANDLE, "path": ""},
        )
        assert success.status == 200, await success.text()
        request_obj = transport.lifecycle_requests[-1]
        assert getattr(request_obj, "artifact_mount", None) == DATA_HANDLE
        expected_hex = data_record.data_plan_digest.split(":", 1)[1]
        assert getattr(request_obj, "expected_data_plan_digest", None) == expected_hex
        assert len(fake_access.calls) == 2
        call = fake_access.calls[0]
        assert call["client"] == "alpaka"
        assert call["target"] == "rosi"
        assert call["shared"] is False
        assert tuple(call["audience"]) == ()
        assert call["plan"].digest == data_record.data_plan_digest

        workspace_again = await _get(
            client,
            data_record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert workspace_again.status == 200, await workspace_again.text()
        assert getattr(
            transport.lifecycle_requests[-1],
            "expected_data_plan_digest",
            "missing",
        ) == expected_hex
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["pre", "post"])
@pytest.mark.parametrize(
    ("reason", "status", "code"),
    [
        ("data_grant_revoked", 409, "data_grant_revoked"),
        ("data_not_found", 404, "data_not_found"),
        ("data_access_denied", 403, "data_access_denied"),
        ("data_source_changed", 422, "data_source_changed"),
        ("shared_data_access_conflict", 409, "shared_data_access_conflict"),
        ("unexpected_reason", 403, "data_access_denied"),
    ],
)
async def test_artifact_data_grant_pre_and_post_recheck_failures(
    tmp_path, phase, reason, status, code
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        base = await _submit_terminal_headless(env, client)
        record = _with_data_selection(base)
        env.gw._ensure_jobs().store.save_record(record)
        results = (
            [(False, reason)]
            if phase == "pre"
            else [(True, None), (False, reason)]
        )
        fake_access = _Recheck(results)
        env.gw._data_access = lambda: fake_access  # type: ignore[method-assign]
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts/read",
            {"mount": DATA_HANDLE, "path": "file.txt"},
        )
        assert response.status == status, await response.text()
        assert (await response.json())["code"] == code
        if phase == "pre":
            assert transport.lifecycle_requests == []
            assert len(fake_access.calls) == 1
        else:
            assert len(transport.lifecycle_requests) == 1
            assert len(fake_access.calls) == 2
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Artifact list/read HTTP validation and success shapes
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_list_query_validation_and_response_shape(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        invalid_queries = [
            ({"path": ""}, "invalid_request"),
            ({"mount": "workspace", "path": "/etc"}, "invalid_request"),
            ({"mount": "workspace", "path": "../x"}, "invalid_request"),
            ({"mount": "workspace", "path": "a\\b"}, "invalid_request"),
            ({"mount": "workspace", "path": "a\x01b"}, "invalid_request"),
            ({"mount": "data:abc", "path": ""}, "invalid_request"),
            (
                {"mount": "workspace", "path": "", "recursive": "yes"},
                "invalid_request",
            ),
            ({"mount": "workspace", "path": "", "limit": "0"}, "invalid_request"),
            (
                {"mount": "workspace", "path": "", "limit": "101"},
                "invalid_request",
            ),
            (
                {"mount": "workspace", "path": "", "limit": "true"},
                "invalid_request",
            ),
            ({"mount": "workspace", "path": "", "limit": ""}, "invalid_request"),
            (
                {"mount": "workspace", "path": "", "cursor": ""},
                "invalid_cursor",
            ),
            (
                {"mount": "workspace", "path": "", "cursor": "bad*cursor"},
                "invalid_cursor",
            ),
            (
                {"mount": "workspace", "path": "", "cursor": "a" * 4097},
                "invalid_cursor",
            ),
            (
                {"mount": "workspace", "path": "", "unknown": "1"},
                "invalid_request",
            ),
        ]
        for params, expected_code in invalid_queries:
            response = await _get(
                client, record.job_id, "tok-alpaka", "/artifacts", params
            )
            assert response.status == 400, (params, await response.text())
            assert (await response.json())["code"] == expected_code, params
        duplicate = await client.get(
            f"/v1/jobs/{record.job_id}/artifacts",
            headers=auth("tok-alpaka"),
            params=[("mount", "workspace"), ("path", ""), ("limit", "1"), ("limit", "2")],
        )
        assert duplicate.status == 400, await duplicate.text()
        assert transport.lifecycle_requests == []

        cursor = _canonical_cursor("file.txt")
        success = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {
                "mount": "workspace",
                "path": "",
                "recursive": "true",
                "cursor": cursor,
                "limit": "7",
            },
        )
        assert success.status == 200, await success.text()
        body = await success.json()
        assert body["job_id"] == record.job_id
        assert body["target"] == "rosi"
        assert body["run_mode"] == "headless"
        assert body["mount"] == "workspace"
        assert body["path"] == ""
        assert body["recursive"] is True
        assert body["entries"] == [
            {"path": "file.txt", "type": "file", "size": 5},
            {"path": "sub", "type": "directory", "size": None},
        ]
        assert body["next_cursor"] is None
        assert body["truncated"] is False
        assert body["complete"] is True
        assert body["result"]["exit_code"] == 0
        request_obj = transport.lifecycle_requests[-1]
        assert getattr(request_obj, "artifact_op", None) == "list"
        assert getattr(request_obj, "artifact_recursive", None) is True
        assert getattr(request_obj, "artifact_cursor", None) == cursor
        assert getattr(request_obj, "artifact_entry_limit", None) == 7
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_quote_heavy_cursor_http_and_mcp_bound(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        quote_path = "/".join(['"' * 250 for _ in range(4)])
        assert len(quote_path.encode("utf-8")) == 1003
        quote_cursor = _canonical_cursor(quote_path)
        assert 2048 < len(quote_cursor) <= 4096
        seen_cursors: list[str] = []

        def handler(request):
            outcome = transport._default_artifact(request)
            record_obj = outcome.records[0]
            cursor = getattr(request, "artifact_cursor", None)
            if cursor is None:
                record_obj["entries"] = [
                    {"path": quote_path, "type": "file", "size": 1}
                ]
                record_obj["next_cursor"] = quote_cursor
                record_obj["truncated"] = False
                record_obj["complete"] = False
            else:
                seen_cursors.append(cursor)
                record_obj["entries"] = [
                    {"path": "zz.txt", "type": "file", "size": 1}
                ]
                record_obj["next_cursor"] = None
                record_obj["truncated"] = False
                record_obj["complete"] = True
            return outcome

        transport.artifact_handler = handler
        first = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": "", "limit": "1"},
        )
        assert first.status == 200, await first.text()
        first_body = await first.json()
        assert first_body["next_cursor"] == quote_cursor
        assert first_body["complete"] is False
        second = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {
                "mount": "workspace",
                "path": "",
                "limit": "1",
                "cursor": quote_cursor,
            },
        )
        assert second.status == 200, await second.text()
        second_body = await second.json()
        assert second_body["entries"] == [
            {"path": "zz.txt", "type": "file", "size": 1}
        ]
        assert second_body["next_cursor"] is None
        assert second_body["complete"] is True
        assert seen_cursors == [quote_cursor]
        transport.artifact_handler = None

        recording = _RecordingClient()
        server = build_server(recording)
        await server.call_tool(
            "computeMCP_job_artifacts",
            {
                "job_id": record.job_id,
                "mount": "workspace",
                "cursor": quote_cursor,
            },
        )
        _method, path, _body, params, _timeout = recording.calls[-1]
        assert path == f"/v1/jobs/{record.job_id}/artifacts"
        assert params["cursor"] == quote_cursor
    finally:
        await client.close()
        await env.gw.stop()


def test_bundle_lifecycle_payload_artifact_cursor_bound():
    from compute_mcp import bundle as bundle_module

    quote_path = "/".join(['"' * 250 for _ in range(4)])
    assert len(quote_path.encode("utf-8")) == 1003
    cursor = _canonical_cursor(quote_path)
    assert 2048 < len(cursor) <= 4096
    manifest = SimpleNamespace(
        renderer_revision="computemcp-slurm-renderer-v2"
    )
    settings_path = (
        "/scratch/operator/computemcp/site/state/jobs/"
        + JOB_ID
        + "/srun-site.settings"
    )
    request = bundle_module.LifecycleRequest(
        request_id="artifacts-bundle-cursor",
        op="OBSERVE",
        plan_digest=PLAN_DIGEST,
        managed_job_id=JOB_ID,
        scheduler_id="42",
        partition="p1",
        site_user="site-login",
        settings_path=settings_path,
        artifact_op="list",
        artifact_mount="workspace",
        artifact_path="",
        artifact_cursor=cursor,
    )
    payload = bundle_module._build_lifecycle_payload(request, manifest)
    assert payload["artifact_cursor"] == cursor
    serialized = json.loads(
        json.dumps(payload, separators=(",", ":"), sort_keys=True)
    )
    assert serialized["artifact_cursor"] == cursor
    assert len(serialized["artifact_cursor"]) == len(cursor)

    overlong = dataclasses.replace(request, artifact_cursor="A" * 4097)
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        bundle_module._build_lifecycle_payload(overlong, manifest)
    assert excinfo.value.code == "invalid_cursor"


@pytest.mark.asyncio
async def test_artifact_list_result_cleaning_and_malformed_records(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        transport.result_override = {
            "version": 1,
            "job_id": "job-other",
            "slurm_job_id": SLURM_ID,
            "exit_code": 0,
        }
        mismatch = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert mismatch.status == 200, await mismatch.text()
        assert (await mismatch.json())["result"] is None
        transport.result_override = None

        def mutate_factory(mutator):
            async def handler(request):
                outcome = transport._default_artifact(request)
                mutator(outcome.records[0])
                return outcome

            return handler

        bad_cases = [
            lambda r: r["entries"].__setitem__(0, {"path": "../x", "type": "file", "size": 1}),
            lambda r: r["entries"].__setitem__(0, {"path": "d", "type": "directory", "size": 1}),
            lambda r: r["entries"].__setitem__(0, {"path": "f", "type": "file", "size": None}),
            lambda r: r.__setitem__("entries", [{"path": "f", "type": "file", "size": 1}] * 5),
            lambda r: r.__setitem__("next_cursor", "bad*cursor"),
            lambda r: r.__setitem__("truncated", "no"),
        ]
        for mutator in bad_cases:
            transport.artifact_handler = mutate_factory(mutator)
            response = await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/artifacts",
                {"mount": "workspace", "path": "", "limit": "1"},
            )
            assert response.status == 503, await response.text()
            assert (await response.json())["code"] == "job_unavailable"
        transport.artifact_handler = None
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_retrieval_result_cleaning_rejects_nonfinite_and_surrogates(
    tmp_path,
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)

        def base_result(**overrides):
            value = {
                "version": 1,
                "job_id": record.job_id,
                "slurm_job_id": record.slurm_job_id,
                "exit_code": 0,
                "state": "completed",
                "finished_at": 1.0,
            }
            value.update(overrides)
            return value

        bad_results = [
            base_result(finished_at=float("nan")),
            base_result(finished_at=float("inf")),
            base_result(finished_at=float("-inf")),
            base_result(state="bad\ud800value"),
            base_result(state="bad\udcffvalue"),
            base_result(exit_code="0"),
            base_result(version=True),
            base_result(finished_at=True),
            base_result(state=["completed"]),
            [base_result()],
        ]
        endpoints = (
            ("/artifacts", {"mount": "workspace", "path": ""}),
            ("/artifacts/read", {"mount": "workspace", "path": "file.txt"}),
            ("/logs", {"offset": "0", "limit": "100"}),
        )
        for bad in bad_results:
            transport.result_override = bad
            for path, params in endpoints:
                response = await _get(
                    client, record.job_id, "tok-alpaka", path, params
                )
                text = await response.text()
                assert response.status == 200, (path, bad, text)
                body = json.loads(text)
                assert body["result"] is None, (path, bad, body)

        # Overlong string fields are omitted from the cleaned result, matching
        # the helper's strict guarded-result summarizer.
        transport.result_override = base_result(state="s" * 257)
        expected_without_state = base_result()
        expected_without_state.pop("state")
        for path, params in endpoints:
            response = await _get(
                client, record.job_id, "tok-alpaka", path, params
            )
            text = await response.text()
            assert response.status == 200, (path, text)
            body = json.loads(text)
            assert body["result"] == expected_without_state, (path, body)

        # Unknown extra keys with non-JSON values are not propagated.
        transport.result_override = base_result(extra=float("nan"))
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert response.status == 200, await response.text()
        body = await response.json()
        assert body["result"] == base_result()
        transport.result_override = None
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_read_query_validation_and_success_shape(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        invalid_queries = [
            {"path": "file.txt"},
            {"mount": "workspace"},
            {"mount": "workspace", "path": ""},
            {"mount": "workspace", "path": "/etc"},
            {"mount": "workspace", "path": "../x"},
            {"mount": "workspace", "path": "file.txt", "offset": "-1"},
            {"mount": "workspace", "path": "file.txt", "offset": "abc"},
            {"mount": "workspace", "path": "file.txt", "offset": "true"},
            {"mount": "workspace", "path": "file.txt", "limit": "0"},
            {"mount": "workspace", "path": "file.txt", "limit": "65537"},
            {"mount": "workspace", "path": "file.txt", "version": "ABC"},
            {"mount": "workspace", "path": "file.txt", "version": "a" * 63},
            {"mount": "workspace", "path": "file.txt", "unknown": "1"},
        ]
        for params in invalid_queries:
            response = await _get(
                client, record.job_id, "tok-alpaka", "/artifacts/read", params
            )
            assert response.status == 400, (params, await response.text())
            assert (await response.json())["code"] == "invalid_request", params
        assert transport.lifecycle_requests == []

        first = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts/read",
            {"mount": "workspace", "path": "file.txt", "offset": "0", "limit": "3"},
        )
        assert first.status == 200, await first.text()
        body = await first.json()
        assert body["job_id"] == record.job_id
        assert body["target"] == "rosi"
        assert body["run_mode"] == "headless"
        assert body["mount"] == "workspace"
        assert body["path"] == "file.txt"
        assert body["size"] == 5
        assert body["offset"] == 0
        assert body["next_offset"] == 3
        assert body["eof"] is False
        assert body["complete"] is False
        assert body["truncated"] is True
        assert body["bytes_read"] == 3
        assert base64.b64decode(body["data_base64"]) == b"hel"
        assert body["sha256"] == hashlib.sha256(b"hel").hexdigest()
        assert body["artifact_version"] == transport.artifact_version
        assert body["result"]["exit_code"] == 0

        second = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts/read",
            {
                "mount": "workspace",
                "path": "file.txt",
                "offset": "3",
                "limit": "3",
                "version": transport.artifact_version,
            },
        )
        assert second.status == 200, await second.text()
        second_body = await second.json()
        assert second_body["offset"] == 3
        assert second_body["next_offset"] == 5
        assert second_body["eof"] is True
        assert second_body["complete"] is True
        assert second_body["truncated"] is False
        assert base64.b64decode(second_body["data_base64"]) == b"lo"

        beyond = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts/read",
            {"mount": "workspace", "path": "file.txt", "offset": "10"},
        )
        assert beyond.status == 200, await beyond.text()
        beyond_body = await beyond.json()
        assert beyond_body["offset"] == 10
        assert beyond_body["next_offset"] == 5
        assert beyond_body["bytes_read"] == 0
        assert beyond_body["eof"] is True
        assert beyond_body["complete"] is True
        assert beyond_body["truncated"] is False
        assert beyond_body["data_base64"] == ""

        stale_version = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts/read",
            {
                "mount": "workspace",
                "path": "file.txt",
                "version": "0" * 64,
            },
        )
        assert stale_version.status == 409, await stale_version.text()
        assert (await stale_version.json())["code"] == "artifact_changed"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_read_malformed_and_helper_outcome_mapping(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)

        def handler_with(mutator):
            async def handler(request):
                outcome = transport._default_artifact(request)
                mutator(outcome.records[0], outcome)
                return outcome

            return handler

        bad_cases = [
            lambda r, o: r.__setitem__("bytes_read", r["bytes_read"] + 1),
            lambda r, o: r.__setitem__("data_b64", "***"),
            lambda r, o: r.__setitem__("sha256", "0" * 64),
            lambda r, o: r.__setitem__("offset", 1),
            lambda r, o: r.__setitem__("next_offset", r["next_offset"] + 1),
            lambda r, o: r.__setitem__("bytes_read", 0)
            or r.__setitem__("next_offset", r["offset"])
            or r.__setitem__("eof", False)
            or r.__setitem__("complete", False)
            or r.__setitem__("truncated", True),
            lambda r, o: r.__setitem__("artifact_version", "not-hex"),
            lambda r, o: r.__setitem__("size", -1),
        ]
        for mutator in bad_cases:
            transport.artifact_handler = handler_with(mutator)
            response = await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/artifacts/read",
                {"mount": "workspace", "path": "file.txt", "offset": "0", "limit": "3"},
            )
            assert response.status == 503, await response.text()
            assert (await response.json())["code"] == "job_unavailable"

        transport.artifact_handler = None
        for outcome, expected_status, code in (
            (_RejectedOutcome("timeout", status="timeout"), 503, "job_unavailable"),
            (_RejectedOutcome("output_truncated", status="truncated"), 503, "job_unavailable"),
            (_RejectedOutcome("job_unavailable", status="unavailable"), 503, "job_unavailable"),
        ):
            transport.artifact_handler = lambda request, value=outcome: value
            response = await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/artifacts",
                {"mount": "workspace", "path": ""},
            )
            assert response.status == expected_status, await response.text()
            assert (await response.json())["code"] == code

        def wrong_parser(request):
            outcome = transport._default_artifact(request)
            outcome.parser_version = "wrong-parser"
            return outcome

        transport.artifact_handler = wrong_parser
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert response.status == 503, await response.text()
        assert (await response.json())["code"] == "job_unavailable"
        transport.artifact_handler = None
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_read_rejects_next_offset_beyond_size(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        page = b"hello?"

        def handler(request):
            outcome = transport._default_artifact(request)
            record_obj = outcome.records[0]
            record_obj["size"] = 5
            record_obj["offset"] = 0
            record_obj["next_offset"] = len(page)
            record_obj["bytes_read"] = len(page)
            record_obj["data_b64"] = base64.b64encode(page).decode("ascii")
            record_obj["sha256"] = hashlib.sha256(page).hexdigest()
            record_obj["eof"] = True
            record_obj["complete"] = True
            record_obj["truncated"] = False
            return outcome

        transport.artifact_handler = handler
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts/read",
            {
                "mount": "workspace",
                "path": "file.txt",
                "offset": "0",
                "limit": "10",
            },
        )
        assert response.status == 503, await response.text()
        assert (await response.json())["code"] == "job_unavailable"
        transport.artifact_handler = None
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Logs paging HTTP contract and legacy compatibility
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_logs_paging_success_fields_stream_filtering_and_result_cleaning(
    tmp_path,
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        transport.exit_code = 3
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert response.status == 200, await response.text()
        body = await response.json()
        assert body["paging"] is True
        assert body["offset"] == 0
        assert body["limit"] == 100
        assert body["available"] is True
        assert body["job_id"] == record.job_id
        assert body["target"] == "rosi"
        assert body["run_mode"] == "headless"
        assert body["state"] == jobcore.TERMINAL
        assert body["stdout"] == "out\n"
        assert body["stderr"] == "err\n"
        assert body["stdout_present"] is True
        assert body["stderr_present"] is True
        assert body["stdout_offset"] == 0
        assert body["stderr_offset"] == 0
        assert body["stdout_next_offset"] == 4
        assert body["stderr_next_offset"] == 4
        assert body["stdout_size"] == 4
        assert body["stderr_size"] == 4
        assert body["stdout_eof"] is True
        assert body["stderr_eof"] is True
        assert body["stdout_complete"] is True
        assert body["stderr_complete"] is True
        assert body["stdout_truncated"] is False
        assert body["stderr_truncated"] is False
        assert body["result"]["exit_code"] == 3
        request_obj = transport.lifecycle_requests[-1]
        assert getattr(request_obj, "include_logs", None) is True
        assert getattr(request_obj, "log_offset", None) == 0
        assert getattr(request_obj, "log_limit", None) == 100
        assert getattr(request_obj, "expected_data_plan_digest", None) is None

        filtered = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"stream": "stdout", "offset": "0", "limit": "100"},
        )
        assert filtered.status == 200, await filtered.text()
        filtered_body = await filtered.json()
        assert "stdout" in filtered_body
        assert not any(key.startswith("stderr") for key in filtered_body)
        assert "stderr" not in filtered_body

        transport.result_override = {
            "version": 1,
            "job_id": "job-other",
            "slurm_job_id": SLURM_ID,
            "exit_code": 0,
        }
        mismatch = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert mismatch.status == 200, await mismatch.text()
        assert (await mismatch.json())["result"] is None
        transport.result_override = None

        def absent(request):
            return _ok_outcome(
                {
                    "managed_job_id": request.managed_job_id,
                    "scheduler_id": request.scheduler_id,
                    "paging": True,
                    "log_offset": 0,
                    "log_limit": 100,
                    "stdout": "",
                    "stderr": "",
                    "stdout_present": False,
                    "stderr_present": False,
                    "stdout_offset": 0,
                    "stderr_offset": 0,
                    "stdout_next_offset": 0,
                    "stderr_next_offset": 0,
                    "stdout_size": None,
                    "stderr_size": None,
                    "stdout_eof": True,
                    "stderr_eof": True,
                    "stdout_complete": True,
                    "stderr_complete": True,
                    "stdout_truncated": False,
                    "stderr_truncated": False,
                    "result": None,
                },
                LOGS_PARSER,
            )

        transport.logs_handler = absent
        missing = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert missing.status == 200, await missing.text()
        missing_body = await missing.json()
        assert missing_body["available"] is False
        assert missing_body["code"] == "logs_not_created"
        transport.logs_handler = None
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_logs_paging_validation_and_outcome_status_mapping(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        for params in (
            {"limit": "100"},
            {"offset": "-1"},
            {"offset": "x"},
            {"offset": "true"},
            {"offset": "0", "limit": "3"},
            {"offset": "0", "limit": "32769"},
            {"offset": "0", "limit": "true"},
        ):
            response = await _get(
                client, record.job_id, "tok-alpaka", "/logs", params
            )
            assert response.status == 400, (params, await response.text())
            assert (await response.json())["code"] == "invalid_request", params

        for helper_code, expected_code in (
            ("job_state_missing", "job_expired"),
            ("settings_missing", "job_expired"),
            ("data_plan_missing", "job_expired"),
            ("job_state_unreadable", "job_unavailable"),
            ("state_dir_invalid", "job_unavailable"),
            ("settings_insecure", "job_unavailable"),
            ("settings_invalid", "job_unavailable"),
            ("data_plan_invalid", "job_unavailable"),
            ("constraint_mismatch", "job_unavailable"),
            ("invalid_data_mounts", "job_unavailable"),
            ("unknown_field", "unsupported_capability"),
            ("unsupported_operation", "unsupported_capability"),
        ):
            transport.logs_handler = lambda request, code=helper_code: _RejectedOutcome(code)
            response = await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/logs",
                {"offset": "0", "limit": "100"},
            )
            assert response.status == 200, (helper_code, await response.text())
            body = await response.json()
            assert body["available"] is False, (helper_code, body)
            assert body["code"] == expected_code, (helper_code, body)

        for outcome in (
            _RejectedOutcome("timeout", status="timeout"),
            _RejectedOutcome("output_truncated", status="truncated"),
            _RejectedOutcome("job_unavailable", status="unavailable"),
        ):
            transport.logs_handler = lambda request, value=outcome: value
            response = await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/logs",
                {"offset": "0", "limit": "100"},
            )
            assert response.status == 200, await response.text()
            assert (await response.json())["code"] == "job_unavailable"

        transport.logs_handler = None
        transport.raise_lifecycle = RuntimeError("transport boom")
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert response.status == 200, await response.text()
        assert (await response.json())["code"] == "job_unavailable"
        transport.raise_lifecycle = None

        transport.paging_parser_version = "wrong-parser"
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert response.status == 200, await response.text()
        assert (await response.json())["code"] == "job_unavailable"
        transport.paging_parser_version = LOGS_PARSER

        def mutate(mutator):
            async def handler(request):
                outcome = transport._default_logs(request)
                mutator(outcome.records[0])
                return outcome

            return handler

        bad_cases = [
            lambda r: r.__setitem__("stdout_next_offset", r["stdout_offset"]),
            lambda r: r.__setitem__("stdout_next_offset", r["stdout_offset"] + 100 + 1025),
            lambda r: r.__setitem__("stdout_next_offset", r["stdout_size"] + 1),
            lambda r: r.__setitem__("stdout_eof", False),
            lambda r: r.__setitem__("stdout_truncated", True),
            lambda r: r.__setitem__("stdout_present", "yes"),
            lambda r: r.__setitem__("stdout", 123),
            lambda r: r.pop("stderr"),
        ]
        for mutator in bad_cases:
            transport.logs_handler = mutate(mutator)
            response = await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/logs",
                {"offset": "0", "limit": "100"},
            )
            assert response.status == 200, await response.text()
            assert (await response.json())["code"] == "job_unavailable"
        transport.logs_handler = None

        # Non-terminal owned record with slurm id: helper missing state maps to
        # logs_unavailable instead of job_expired.
        nonterminal = dataclasses.replace(record, state=jobcore.STARTING)
        env.gw._ensure_jobs().store.save_record(nonterminal)
        transport.logs_handler = lambda request: _RejectedOutcome("job_state_missing")
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert response.status == 200, await response.text()
        body = await response.json()
        assert body["available"] is False
        assert body["code"] == "logs_unavailable"
        transport.logs_handler = None
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_logs_paging_data_handle_expected_digest_binding(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        base = await _submit_terminal_headless(env, client)
        data_record = _with_data_selection(base)
        env.gw._ensure_jobs().store.save_record(data_record)
        fake_access = _Recheck([(True, None)])
        env.gw._data_access = lambda: fake_access  # type: ignore[method-assign]
        response = await _get(
            client,
            data_record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert response.status == 200, await response.text()
        body = await response.json()
        assert body["available"] is True
        request_obj = transport.lifecycle_requests[-1]
        expected_hex = data_record.data_plan_digest.split(":", 1)[1]
        assert getattr(request_obj, "expected_data_plan_digest", None) == expected_hex
        assert len(fake_access.calls) == 2
        assert fake_access.calls[0]["client"] == "alpaka"
        assert fake_access.calls[0]["target"] == "rosi"
        assert fake_access.calls[0]["shared"] is False
        assert tuple(fake_access.calls[0]["audience"]) == ()
        assert fake_access.calls[0]["plan"].digest == data_record.data_plan_digest

        before = len(transport.lifecycle_requests)
        before_calls = len(fake_access.calls)
        transport.data_mounts_v1 = False
        missing_capability = await _get(
            client,
            data_record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert missing_capability.status == 409, await missing_capability.text()
        assert (await missing_capability.json())["code"] == "unsupported_capability"
        assert len(transport.lifecycle_requests) == before
        assert len(fake_access.calls) == before_calls + 1
        transport.data_mounts_v1 = True
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["pre", "post"])
@pytest.mark.parametrize(
    ("reason", "status", "code"),
    [
        ("data_grant_revoked", 409, "data_grant_revoked"),
        ("data_not_found", 404, "data_not_found"),
        ("data_access_denied", 403, "data_access_denied"),
        ("data_source_changed", 422, "data_source_changed"),
        ("shared_data_access_conflict", 409, "shared_data_access_conflict"),
        ("unexpected_reason", 403, "data_access_denied"),
    ],
)
async def test_logs_paging_data_grant_pre_and_post_recheck_failures(
    tmp_path, phase, reason, status, code
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        base = await _submit_terminal_headless(env, client)
        record = _with_data_selection(base)
        env.gw._ensure_jobs().store.save_record(record)
        results = (
            [(False, reason)]
            if phase == "pre"
            else [(True, None), (False, reason)]
        )
        fake_access = _Recheck(results)
        env.gw._data_access = lambda: fake_access  # type: ignore[method-assign]
        response = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert response.status == status, await response.text()
        body = await response.json()
        assert body["code"] == code
        assert "stdout" not in body
        assert "stderr" not in body
        assert "out" not in await response.text()
        if phase == "pre":
            assert transport.lifecycle_requests == []
            assert len(fake_access.calls) == 1
        else:
            assert len(transport.lifecycle_requests) == 1
            assert len(fake_access.calls) == 2
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_logs_paging_workspace_layout_and_shared_use_rechecks(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        store = env.gw._ensure_jobs().store

        mismatch = dataclasses.replace(
            record, workspace_dir="/scratch/other/workspace"
        )
        store.save_record(mismatch)
        before = len(transport.lifecycle_requests)
        response = await _get(
            client,
            mismatch.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert response.status == 503, await response.text()
        assert (await response.json())["code"] == "job_unavailable"
        assert len(transport.lifecycle_requests) == before

        no_workspace = dataclasses.replace(
            record,
            workspace_scope=None,
            workspace_mode=None,
            workspace_dir=None,
        )
        store.save_record(no_workspace)
        original_shared = env.gw._shared_use_allowed_for_principal
        env.gw._shared_use_allowed_for_principal = lambda principal, name: (  # type: ignore[method-assign]
            (_ for _ in ()).throw(
                AssertionError("no-workspace logs checked shared-use")
            )
        )
        no_workspace_response = await _get(
            client,
            no_workspace.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert no_workspace_response.status == 200, await no_workspace_response.text()
        env.gw._shared_use_allowed_for_principal = original_shared  # type: ignore[method-assign]

        private = dataclasses.replace(record, workspace_scope="private")
        store.save_record(private)
        env.gw._shared_use_allowed_for_principal = lambda principal, name: (  # type: ignore[method-assign]
            (_ for _ in ()).throw(
                AssertionError("private workspace checked shared-use")
            )
        )
        private_response = await _get(
            client,
            private.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert private_response.status == 200, await private_response.text()
        env.gw._shared_use_allowed_for_principal = original_shared  # type: ignore[method-assign]

        shared_record = await _submit_terminal_headless(
            env,
            client,
            workspace_scope="shared",
            request_id="headless-shared-logs",
        )
        before = len(transport.lifecycle_requests)
        env.gw._shared_use_allowed_for_principal = lambda principal, name: False  # type: ignore[method-assign]
        revoked = await _get(
            client,
            shared_record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert revoked.status == 403, await revoked.text()
        assert (await revoked.json())["code"] == "data_access_denied"
        assert len(transport.lifecycle_requests) == before

        calls = {"count": 0}

        def shared_sequence(principal, name):
            calls["count"] += 1
            return calls["count"] == 1

        env.gw._shared_use_allowed_for_principal = shared_sequence  # type: ignore[method-assign]
        before = len(transport.lifecycle_requests)
        post_revoked = await _get(
            client,
            shared_record.job_id,
            "tok-alpaka",
            "/logs",
            {"offset": "0", "limit": "100"},
        )
        assert post_revoked.status == 403, await post_revoked.text()
        post_body = await post_revoked.json()
        assert post_body["code"] == "data_access_denied"
        assert "stdout" not in post_body
        assert "out" not in await post_revoked.text()
        assert len(transport.lifecycle_requests) == before + 1
        assert calls["count"] == 2
        env.gw._shared_use_allowed_for_principal = original_shared  # type: ignore[method-assign]
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_legacy_logs_skip_paged_data_and_shared_use_rechecks(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(
            env,
            client,
            workspace_scope="shared",
            request_id="headless-shared-legacy-logs",
        )
        with_data = _with_data_selection(record)
        env.gw._ensure_jobs().store.save_record(with_data)
        fake_access = _Recheck([(False, "data_grant_revoked")])
        env.gw._data_access = lambda: fake_access  # type: ignore[method-assign]
        shared_calls = {"count": 0}

        def shared_denied(principal, name):
            shared_calls["count"] += 1
            return False

        env.gw._shared_use_allowed_for_principal = shared_denied  # type: ignore[method-assign]
        response = await _get(client, with_data.job_id, "tok-alpaka", "/logs")
        assert response.status == 200, await response.text()
        body = await response.json()
        assert body["available"] is True
        assert body["stdout"] == "out\n"
        assert fake_access.calls == []
        assert shared_calls["count"] == 0
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_retrieval_rechecks_suspended_target_after_helper_await(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    original_target = env.gw.config.targets["rosi"]
    try:
        record = await _submit_terminal_headless(env, client)

        def suspend_target():
            env.gw.config.targets["rosi"] = dataclasses.replace(
                env.gw.config.targets["rosi"], enabled=False
            )

        def artifact_handler(request):
            suspend_target()
            return transport._default_artifact(request)

        def logs_handler(request):
            suspend_target()
            return transport._default_logs(request)

        transport.artifact_handler = artifact_handler
        transport.logs_handler = logs_handler
        for path, params in (
            ("/artifacts", {"mount": "workspace", "path": ""}),
            (
                "/artifacts/read",
                {"mount": "workspace", "path": "file.txt"},
            ),
            ("/logs", {"offset": "0", "limit": "100"}),
        ):
            env.gw.config.targets["rosi"] = original_target
            response = await _get(
                client, record.job_id, "tok-alpaka", path, params
            )
            assert response.status == 409, (path, await response.text())
            assert (await response.json())["code"] == "target_suspended"
    finally:
        env.gw.config.targets["rosi"] = original_target
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_missing_intermediate_path_returns_404(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        transport.artifact_handler = lambda request: _RejectedOutcome(
            "artifact_not_found"
        )
        for path, params in (
            ("/artifacts", {"mount": "workspace", "path": "missing/sub"}),
            (
                "/artifacts/read",
                {"mount": "workspace", "path": "missing/file.txt"},
            ),
        ):
            response = await _get(
                client, record.job_id, "tok-alpaka", path, params
            )
            assert response.status == 404, (path, await response.text())
            assert (await response.json())["code"] == "artifact_not_found"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["artifact_list", "artifact_read", "logs_paging"])
async def test_retrieval_registers_and_cancels_on_client_revocation(
    tmp_path, endpoint
):
    env, transport, client = await _artifact_gateway(tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()
    try:
        record = await _submit_terminal_headless(env, client)
        if endpoint in ("artifact_list", "artifact_read"):
            async def slow_artifact(request):
                started.set()
                await release.wait()
                return transport._default_artifact(request)

            transport.artifact_handler = slow_artifact
        else:
            async def slow_logs(request):
                started.set()
                await release.wait()
                return transport._default_logs(request)

            transport.logs_handler = slow_logs
        alpaka = env.gw.auth.authenticate_bearer("Bearer tok-alpaka")
        if endpoint == "artifact_list":
            coro = env.gw.job_artifact_list(
                alpaka, record.job_id, mount="workspace", path=""
            )
        elif endpoint == "artifact_read":
            coro = env.gw.job_artifact_read(
                alpaka, record.job_id, mount="workspace", path="file.txt"
            )
        else:
            coro = env.gw.job_logs(
                alpaka, record.job_id, offset=0, limit=100
            )
        async with asyncio.timeout(5):
            task = asyncio.create_task(coro)
            await started.wait()
            assert ("alpaka", task) in env.gw._client_operations
            for _client_id, operation in list(env.gw._client_operations):
                if operation is task:
                    operation.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert task.cancelled()
            assert all(
                operation is not task
                for _client_id, operation in env.gw._client_operations
            )
    finally:
        release.set()
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["artifact_list", "artifact_read", "logs_paging"])
async def test_retrieval_rejects_client_absent_before_dispatch(
    tmp_path, endpoint
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        alpaka = env.gw.auth.authenticate_bearer("Bearer tok-alpaka")
        del env.gw.config.clients["alpaka"]
        with pytest.raises(web.HTTPUnauthorized):
            if endpoint == "artifact_list":
                await env.gw.job_artifact_list(
                    alpaka, record.job_id, mount="workspace", path=""
                )
            elif endpoint == "artifact_read":
                await env.gw.job_artifact_read(
                    alpaka, record.job_id, mount="workspace", path="file.txt"
                )
            else:
                await env.gw.job_logs(
                    alpaka, record.job_id, offset=0, limit=100
                )
        assert transport.lifecycle_requests == []
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_legacy_logs_does_not_register_retrieval_cancellation(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()
    try:
        record = await _submit_terminal_headless(env, client)

        async def slow_logs(request):
            started.set()
            await release.wait()
            return transport._default_logs(request)

        transport.logs_handler = slow_logs
        alpaka = env.gw.auth.authenticate_bearer("Bearer tok-alpaka")
        async with asyncio.timeout(5):
            task = asyncio.create_task(
                env.gw.job_logs(alpaka, record.job_id)
            )
            await started.wait()
            assert env.gw._client_operations == []
            release.set()
            result = await task
        assert result["available"] is True
        assert result["stdout"] == "out\n"
    finally:
        release.set()
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_legacy_logs_preserved_parser_result_and_error_compatibility(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        # Arbitrary or missing parser_version is ignored in legacy mode.
        for parser_version in ("legacy-parser-v0", None):
            transport.legacy_parser_version = parser_version
            response = await _get(client, record.job_id, "tok-alpaka", "/logs")
            assert response.status == 200, await response.text()
            body = await response.json()
            assert body["available"] is True
            assert body["stdout"] == "out\n"
            assert body["stderr"] == "err\n"
            assert body["result"]["exit_code"] == 0
            assert "paging" not in body
            assert "offset" not in body
            assert "limit" not in body
            assert "stdout_offset" not in body
        transport.legacy_parser_version = LOGS_PARSER

        transport.raise_lifecycle = RuntimeError("transport boom")
        response = await _get(client, record.job_id, "tok-alpaka", "/logs")
        assert response.status == 200, await response.text()
        assert (await response.json())["code"] == "logs_unavailable"
        transport.raise_lifecycle = None

        def malformed(request):
            return SimpleNamespace(status="ok", code="ok", records=[{}, {}], parser_version="")

        transport.logs_handler = malformed
        response = await _get(client, record.job_id, "tok-alpaka", "/logs")
        assert response.status == 200, await response.text()
        assert (await response.json())["code"] == "malformed_logs_response"
        transport.logs_handler = None

        transport.logs_handler = lambda request: _RejectedOutcome("job_state_missing")
        response = await _get(client, record.job_id, "tok-alpaka", "/logs")
        assert response.status == 200, await response.text()
        body = await response.json()
        assert body["available"] is False
        assert body["code"] != "job_expired"
        transport.logs_handler = None
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_artifact_and_log_paging_never_submit_or_mutate_record(tmp_path):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        store = env.gw._ensure_jobs().store
        before_records = {item.job_id: item.to_dict() for item in store.scan()}
        before_submits = list(transport.submits)
        before_observe = list(transport.observe_calls)
        responses = [
            await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/artifacts",
                {"mount": "workspace", "path": ""},
            ),
            await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/artifacts/read",
                {"mount": "workspace", "path": "file.txt"},
            ),
            await _get(
                client,
                record.job_id,
                "tok-alpaka",
                "/logs",
                {"offset": "0", "limit": "100"},
            ),
        ]
        assert all(response.status == 200 for response in responses)
        after_records = {item.job_id: item.to_dict() for item in store.scan()}
        assert after_records == before_records
        assert transport.submits == before_submits
        assert transport.observe_calls == before_observe
        assert store.load_record(record.job_id).state == jobcore.TERMINAL
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Audit
# ---------------------------------------------------------------------------


def test_operation_from_path_maps_artifact_routes():
    assert _operation_from_path("/v1/jobs/job-abc/artifacts") == "job_artifacts"
    assert (
        _operation_from_path("/v1/jobs/job-abc/artifacts/read")
        == "job_artifact_read"
    )
    assert _operation_from_path("/v1/jobs/job-abc/logs") == "job_logs"
    assert _operation_from_path("/v1/exec") == "exec"
    assert _operation_from_path("/v1/sessions") == "sessions"


@pytest.mark.asyncio
async def test_audit_records_operations_without_paths_or_bytes(tmp_path, caplog):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        transport.read_bytes = b"SUPER-SECRET-FILE-BYTES"

        def handler(request):
            outcome = transport._default_artifact(request)
            record_obj = outcome.records[0]
            if getattr(request, "artifact_op", None) == "list":
                record_obj["entries"] = [
                    {"path": "secret-dir/secret-file.txt", "type": "file", "size": 5}
                ]
            return outcome

        transport.artifact_handler = handler

        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        caplog.clear()
        unauthorized = await _get(
            client,
            record.job_id,
            "bad-token",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert unauthorized.status == 401, await unauthorized.text()
        foreign = await _get(
            client,
            record.job_id,
            "tok-restricted",
            "/artifacts",
            {"mount": "workspace", "path": ""},
        )
        assert foreign.status == 404, await foreign.text()
        invalid = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": "../secret"},
        )
        assert invalid.status == 400, await invalid.text()
        success = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts",
            {"mount": "workspace", "path": "secret-dir"},
        )
        assert success.status == 200, await success.text()
        read = await _get(
            client,
            record.job_id,
            "tok-alpaka",
            "/artifacts/read",
            {"mount": "workspace", "path": "secret-dir/secret-file.txt"},
        )
        assert read.status == 200, await read.text()

        audits = []
        for log_record in caplog.records:
            message = log_record.getMessage()
            if message.startswith("slurm_audit "):
                audits.append(json.loads(message[len("slurm_audit ") :]))
        operations = [payload.get("operation") for payload in audits]
        assert "job_artifacts" in operations
        assert "job_artifact_read" in operations
        assert any(
            payload.get("operation") == "job_artifacts"
            and payload.get("principal") is None
            and payload.get("code") == "unauthorized"
            for payload in audits
        )
        assert any(
            payload.get("job_id") == record.job_id
            and payload.get("target") == "rosi"
            and payload.get("operation") == "job_artifacts"
            and payload.get("principal") == "alpaka"
            for payload in audits
        )
        read_audit = [
            payload
            for payload in audits
            if payload.get("operation") == "job_artifact_read"
            and payload.get("job_id") == record.job_id
        ]
        assert read_audit
        for payload in audits:
            text = json.dumps(payload, sort_keys=True)
            assert "secret-dir" not in text
            assert "secret-file.txt" not in text
            assert record.workspace_dir not in text
            assert "SUPER-SECRET-FILE-BYTES" not in text
        transport.artifact_handler = None
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_audit_logs_early_auth_failure_records_job_logs_without_data(
    tmp_path, caplog
):
    env, transport, client = await _artifact_gateway(tmp_path)
    try:
        record = await _submit_terminal_headless(env, client)
        transport.read_bytes = b"SUPER-SECRET-LOG-BYTES"
        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        caplog.clear()
        url = f"/v1/jobs/{record.job_id}/logs"
        for params in (None, {"offset": "0", "limit": "100"}):
            missing = await client.get(url, params=params or {})
            assert missing.status == 401, await missing.text()
            bad = await client.get(
                url, headers=auth("bad-token"), params=params or {}
            )
            assert bad.status == 401, await bad.text()

        audits = []
        for log_record in caplog.records:
            message = log_record.getMessage()
            if message.startswith("slurm_audit "):
                audits.append(json.loads(message[len("slurm_audit ") :]))
        assert len(audits) >= 4
        assert all(payload.get("operation") == "job_logs" for payload in audits)
        assert all(payload.get("principal") is None for payload in audits)
        assert all(payload.get("code") == "unauthorized" for payload in audits)
        assert all(payload.get("http_status") == 401 for payload in audits)
        for payload in audits:
            text = json.dumps(payload, sort_keys=True)
            assert "SUPER-SECRET-LOG-BYTES" not in text
            assert record.job_id not in text
            assert "path" not in payload
            assert "bytes" not in payload
            assert "job_id" not in payload
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# MCP models, tool boundary and download helper
# ---------------------------------------------------------------------------


class _RecordingClient(GatewayClient):
    def __init__(self, response=None) -> None:
        super().__init__("http://127.0.0.1:1", "test-token")
        self.response = response if response is not None else {"ok": True}
        self.calls: list[tuple] = []

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: object = None,
        params: object = None,
        timeout: object = None,
    ):
        self.calls.append((method, path, json, params, timeout))
        return self.response


class _PageClient(GatewayClient):
    def __init__(
        self,
        data: bytes,
        *,
        mutate_after_first=None,
        override=None,
        version: str | None = None,
    ) -> None:
        super().__init__("http://127.0.0.1:1", "test-token")
        self.data = bytes(data)
        self.version = version or hashlib.sha256(self.data or b"empty").hexdigest()
        self.mutate_after_first = mutate_after_first
        self.override = override
        self.calls: list[tuple] = []
        self._first_served = False

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: object = None,
        params: object = None,
        timeout: object = None,
    ):
        self.calls.append((method, path, json, params, timeout))
        query = dict(params or {})
        offset = int(query.get("offset", 0) or 0)
        limit = int(query.get("limit", 65536) or 65536)
        page = self.data[offset : offset + limit]
        next_offset = offset + len(page)
        eof = next_offset >= len(self.data)
        record = {
            "job_id": "job-download1",
            "target": "rosi",
            "run_mode": "headless",
            "mount": str(query.get("mount", "workspace")),
            "path": str(query.get("path", "file.bin")),
            "size": len(self.data),
            "offset": offset,
            "next_offset": next_offset,
            "eof": eof,
            "complete": eof,
            "truncated": not eof,
            "bytes_read": len(page),
            "sha256": hashlib.sha256(page).hexdigest(),
            "data_base64": base64.b64encode(page).decode("ascii"),
            "artifact_version": self.version,
            "result": None,
        }
        if self.override is not None:
            self.override(record, offset, query)
        if self.mutate_after_first is not None and not self._first_served:
            self._first_served = True
            self.mutate_after_first(self)
        return record


def _tool_json(result) -> dict:
    content = getattr(result, "content")
    assert content, result
    value = json.loads(content[0].text)
    assert isinstance(value, dict), value
    return value


async def _tool_error(server, name: str, arguments: dict) -> dict:
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(name, arguments)
    text = str(excinfo.value)
    start = text.find("{")
    if start >= 0:
        try:
            decoded = json.JSONDecoder().raw_decode(text[start:])[0]
            if isinstance(decoded, dict):
                return decoded
        except json.JSONDecodeError:
            pass
    return {"raw": text}


@pytest.mark.asyncio
async def test_mcp_models_constants_closed_schemas_and_tool_registration():
    import importlib

    mcp_schemas = importlib.import_module("compute_mcp.schemas.mcp")
    responses = importlib.import_module("compute_mcp.schemas.responses")
    from pydantic import ValidationError

    assert mcp_schemas.ARTIFACT_LIST_DEFAULT_LIMIT == 50
    assert mcp_schemas.ARTIFACT_LIST_MAX_LIMIT == 100
    assert mcp_schemas.ARTIFACT_LIST_MIN_LIMIT == 1
    assert mcp_schemas.ARTIFACT_READ_DEFAULT_LIMIT == 65536
    assert mcp_schemas.ARTIFACT_READ_MAX_LIMIT == 65536
    assert mcp_schemas.JOB_LOG_PAGING_DEFAULT_LIMIT == 32768
    assert mcp_schemas.JOB_LOG_PAGING_MAX_LIMIT == 32768
    assert mcp_schemas.JOB_LOG_PAGING_MIN_LIMIT == 4
    assert mcp_schemas.LOG_ANSI_CSI_MAX_BYTES == 1024

    ArtifactsRequest = mcp_schemas.JobArtifactsRequest
    DownloadRequest = mcp_schemas.JobArtifactDownloadRequest
    LogsRequest = mcp_schemas.JobLogsRequest
    for name in (
        "JobArtifactsRequest",
        "JobArtifactDownloadRequest",
        "JobLogsRequest",
    ):
        assert getattr(mcp_schemas, name) is not None
        assert getattr(schemas_pkg, name, None) is not None
    for name in (
        "JobArtifactEntryView",
        "JobArtifactsView",
        "JobArtifactReadView",
        "JobArtifactDownloadView",
    ):
        assert getattr(responses, name, None) is not None
        assert getattr(schemas_pkg, name, None) is not None

    default = ArtifactsRequest(job_id="job-1", mount="workspace")
    assert default.path == ""
    assert default.recursive is False
    assert default.cursor is None
    assert default.limit == 50
    explicit = ArtifactsRequest(
        job_id="job-1",
        mount=DATA_HANDLE,
        path="dir/file.txt",
        recursive=True,
        cursor=_canonical_cursor("dir/file.txt"),
        limit=100,
    )
    assert explicit.mount == DATA_HANDLE
    assert explicit.path == "dir/file.txt"
    assert explicit.recursive is True
    assert explicit.limit == 100

    for bad_mount in (
        "",
        "/scratch",
        "data:abc",
        "data_short",
        "data_" + "a" * 15,
        "data_" + "a" * 65,
        "data_" + "bad/slash",
        "DATA_" + "a" * 16,
        "workspace/../x",
    ):
        with pytest.raises(ValidationError):
            ArtifactsRequest(job_id="job-1", mount=bad_mount)

    for bad_path in (
        "/etc/passwd",
        "../outside",
        "a/../outside",
        ".",
        "..",
        "a//b",
        "a/",
        "a\\b",
        "a\x00b",
        "a\x01b",
        "a\x7fb",
        "a\u200eb",
        "\udcff",
        "\ud800",
        "a" * 256,
        "a/" * 512 + "z",
    ):
        with pytest.raises(ValidationError):
            ArtifactsRequest(job_id="job-1", mount="workspace", path=bad_path)
        if bad_path != "":
            with pytest.raises(ValidationError):
                DownloadRequest(
                    job_id="job-1",
                    mount="workspace",
                    path=bad_path,
                    local_path="/tmp/local",
                )

    for bad_cursor in (
        "",
        "a" * 4097,
        "abc=",
        "abc+/",
        "abc\n",
        " abc",
        "abc def",
    ):
        with pytest.raises(ValidationError):
            ArtifactsRequest(
                job_id="job-1", mount="workspace", cursor=bad_cursor
            )
    assert (
        ArtifactsRequest(
            job_id="job-1", mount="workspace", cursor="A" * 4096
        ).cursor
        == "A" * 4096
    )
    for bad_limit in (0, 101, True, 1.0, "5"):
        with pytest.raises(ValidationError):
            ArtifactsRequest(
                job_id="job-1", mount="workspace", limit=bad_limit
            )
    with pytest.raises(ValidationError):
        ArtifactsRequest(
            job_id="job-1", mount="workspace", recursive="true"
        )
    with pytest.raises(ValidationError):
        ArtifactsRequest(job_id="job-1", mount="workspace", extra=1)
    with pytest.raises(ValidationError):
        default.job_id = "job-2"

    for args in (
        {"job_id": "job-1", "mount": "workspace", "path": "", "local_path": "/tmp/x"},
        {"job_id": "job-1", "mount": "workspace", "path": "a", "local_path": ""},
        {"job_id": "job-1", "mount": "workspace", "path": "a"},
        {"job_id": "job-1", "mount": "workspace", "path": "a", "local_path": "x", "extra": 1},
    ):
        with pytest.raises(ValidationError):
            DownloadRequest(**args)
    DownloadRequest(
        job_id="job-1", mount="workspace", path="file.bin", local_path="/tmp/x"
    )

    logs_default = LogsRequest(job_id="job-1")
    assert logs_default.stream == "both"
    assert logs_default.offset is None and logs_default.limit is None
    assert LogsRequest(job_id="job-1", offset=0).limit is None
    assert LogsRequest(job_id="job-1", offset=0, limit=4).limit == 4
    assert LogsRequest(job_id="job-1", offset=0, limit=32768).limit == 32768
    for args in (
        {"job_id": "job-1", "limit": 4},
        {"job_id": "job-1", "limit": 32768},
        {"job_id": "job-1", "offset": -1},
        {"job_id": "job-1", "offset": True},
        {"job_id": "job-1", "offset": 0, "limit": 3},
        {"job_id": "job-1", "offset": 0, "limit": 32769},
        {"job_id": "job-1", "offset": 0, "limit": True},
        {"job_id": "job-1", "offset": 0, "limit": 4.0},
        {"job_id": "job-1", "stream": "other"},
        {"job_id": "job-1", "extra": 1},
    ):
        with pytest.raises(ValidationError):
            LogsRequest(**args)

    from compute_mcp.gateway import POLICY_STATUS_CODES

    expected_statuses = {
        "job_not_started": 409,
        "job_expired": 409,
        "job_unavailable": 503,
        "mount_not_selected": 409,
        "artifact_not_found": 404,
        "artifact_changed": 409,
        "incomplete_binding": 409,
        "target_mismatch": 409,
        "unsupported_capability": 409,
        "invalid_cursor": 400,
        "symlink_rejected": 400,
    }
    for code, status in expected_statuses.items():
        assert POLICY_STATUS_CODES.get(code) == status, code
    gateway_codes = responses.GATEWAY_ERROR_CODES
    for code in (
        "job_not_started",
        "job_expired",
        "job_unavailable",
        "mount_not_selected",
        "artifact_not_found",
        "artifact_changed",
        "incomplete_binding",
        "target_mismatch",
        "unsupported_capability",
    ):
        assert code in gateway_codes, code

    assert "computeMCP_job_artifacts" in MCP_TOOL_NAMES
    assert "computeMCP_job_artifact_download" in MCP_TOOL_NAMES
    server = build_server(None)
    tools = {tool.name: tool for tool in await server.list_tools()}
    expected_schema = {
        "computeMCP_job_artifacts": (
            {"job_id", "mount"},
            {"path", "recursive", "cursor", "limit"},
        ),
        "computeMCP_job_artifact_download": (
            {"job_id", "mount", "path", "local_path"},
            set(),
        ),
        "computeMCP_job_logs": (
            {"job_id"},
            {"stream", "offset", "limit"},
        ),
    }
    for name, (required, optional) in expected_schema.items():
        schema = tools[name].input_schema
        assert schema.get("additionalProperties") is False, name
        properties = schema.get("properties")
        assert isinstance(properties, dict), name
        assert set(properties) == required | optional, name
        assert set(schema.get("required") or []) == required, name
    from compute_mcp import mcp_server

    for name in ("computeMCP_job_artifacts", "computeMCP_job_artifact_download"):
        model = mcp_server._TOOL_REQUEST_MODELS[name]
        registered = server._tool_manager.get_tool(name)
        assert registered is not None
        assert set(inspect.signature(registered.fn).parameters) == set(
            model.model_fields
        )


@pytest.mark.asyncio
async def test_mcp_tool_forwarding_exact_params_and_validation():
    client = _RecordingClient()
    server = build_server(client)

    await server.call_tool(
        "computeMCP_job_artifacts",
        {"job_id": "job-abc", "mount": "workspace"},
    )
    method, path, body, params, _timeout = client.calls[-1]
    assert method == "GET"
    assert path == "/v1/jobs/job-abc/artifacts"
    assert body is None
    assert params == {
        "mount": "workspace",
        "path": "",
        "recursive": "false",
        "limit": "50",
    }
    assert "cursor" not in params

    cursor = _canonical_cursor("dir/file.txt")
    await server.call_tool(
        "computeMCP_job_artifacts",
        {
            "job_id": "job-abc",
            "mount": DATA_HANDLE,
            "path": "dir/file.txt",
            "recursive": True,
            "cursor": cursor,
            "limit": 7,
        },
    )
    _method, path, _body, params, _timeout = client.calls[-1]
    assert path == "/v1/jobs/job-abc/artifacts"
    assert params == {
        "mount": DATA_HANDLE,
        "path": "dir/file.txt",
        "recursive": "true",
        "limit": "7",
        "cursor": cursor,
    }

    await server.call_tool("computeMCP_job_logs", {"job_id": "job-abc"})
    _method, path, _body, params, _timeout = client.calls[-1]
    assert path == "/v1/jobs/job-abc/logs"
    assert params == {"stream": "both"}

    await server.call_tool(
        "computeMCP_job_logs",
        {"job_id": "job-abc", "stream": "stdout", "offset": 0, "limit": 100},
    )
    _method, path, _body, params, _timeout = client.calls[-1]
    assert path == "/v1/jobs/job-abc/logs"
    assert params["stream"] == "stdout"
    assert params["offset"] in (0, "0")
    assert params["limit"] in (100, "100")

    before = len(client.calls)
    invalid_calls = [
        ("computeMCP_job_artifacts", {"job_id": "job-abc", "mount": "/etc"}),
        (
            "computeMCP_job_artifacts",
            {"job_id": "job-abc", "mount": "workspace", "path": "../x"},
        ),
        (
            "computeMCP_job_artifacts",
            {"job_id": "job-abc", "mount": "workspace", "path": "a\x00b"},
        ),
        (
            "computeMCP_job_artifacts",
            {"job_id": "job-abc", "mount": "workspace", "cursor": "bad*cursor"},
        ),
        (
            "computeMCP_job_artifacts",
            {"job_id": "job-abc", "mount": "workspace", "limit": 101},
        ),
        (
            "computeMCP_job_artifacts",
            {"job_id": "job-abc", "mount": "workspace", "recursive": "true"},
        ),
        (
            "computeMCP_job_artifacts",
            {"job_id": "job-abc", "mount": "workspace", "extra": 1},
        ),
        (
            "computeMCP_job_artifact_download",
            {
                "job_id": "job-abc",
                "mount": "workspace",
                "path": "/etc/passwd",
                "local_path": "/tmp/x",
            },
        ),
        (
            "computeMCP_job_artifact_download",
            {
                "job_id": "job-abc",
                "mount": "workspace",
                "path": "file.bin",
                "local_path": "",
            },
        ),
        (
            "computeMCP_job_logs",
            {"job_id": "job-abc", "offset": 0, "limit": 3},
        ),
        (
            "computeMCP_job_logs",
            {"job_id": "job-abc", "limit": 32768},
        ),
    ]
    for tool_name, arguments in invalid_calls:
        error = await _tool_error(server, tool_name, arguments)
        assert error is not None
    assert len(client.calls) == before
    assert MCP_TOOL_NAMES.count("computeMCP_job_artifacts") == 1


@pytest.mark.asyncio
async def test_mcp_job_request_404_preserves_artifact_not_found_and_hides_jobs():
    class ErrorClient(GatewayClient):
        def __init__(self, status: int, text: str) -> None:
            super().__init__("http://127.0.0.1:1", "test-token")
            self.status = status
            self.text = text

        async def request(self, method, path, *, json=None, params=None, timeout=None):
            raise GatewayRequestError(method, path, self.status, self.text)

    artifact_client = ErrorClient(
        404,
        json.dumps({"code": "artifact_not_found", "message": "artifact not found"}),
    )
    with pytest.raises(GatewayRequestError) as excinfo:
        await artifact_client.job_request("GET", "/v1/jobs/job-1/artifacts/read")
    assert excinfo.value.status == 404
    assert "artifact_not_found" in str(excinfo.value)

    for text in (
        json.dumps({"code": "not_found", "message": "not found"}),
        json.dumps({"code": "job_not_found", "message": "not found"}),
        "plain not found",
    ):
        client = ErrorClient(404, text)
        with pytest.raises(RuntimeError) as runtime_info:
            await client.job_request("GET", "/v1/jobs/job-1/artifacts")
        assert type(runtime_info.value) is RuntimeError
        assert str(runtime_info.value) == JOB_NOT_FOUND_TEXT

    visible = _RecordingClient(
        {
            "job_id": "job-abc",
            "target": "rosi",
            "run_mode": "headless",
            "mount": "workspace",
            "path": "",
            "recursive": False,
            "entries": [],
            "next_cursor": None,
            "truncated": False,
            "complete": True,
            "result": None,
        }
    )
    server = build_server(visible)
    result = await server.call_tool(
        "computeMCP_job_artifacts",
        {"job_id": "job-abc", "mount": "workspace"},
    )
    assert _tool_json(result)["job_id"] == "job-abc"

    artifact_error_server = build_server(
        ErrorClient(
            404,
            json.dumps({"code": "artifact_not_found", "message": "artifact not found"}),
        )
    )
    error = await _tool_error(
        artifact_error_server,
        "computeMCP_job_artifacts",
        {"job_id": "job-abc", "mount": "workspace", "path": "missing.txt"},
    )
    assert error.get("code") == "artifact_not_found", error

    hidden_server = build_server(
        ErrorClient(
            404,
            json.dumps({"code": "not_found", "message": "job not found"}),
        )
    )
    hidden_error = await _tool_error(
        hidden_server,
        "computeMCP_job_artifacts",
        {"job_id": "job-hidden", "mount": "workspace"},
    )
    assert hidden_error.get("code") == "not_found", hidden_error


@pytest.mark.asyncio
async def test_mcp_download_tool_atomic_replace_checksum_and_zero_size(tmp_path):
    data = bytes(index % 251 for index in range(70000))
    client = _PageClient(data)
    server = build_server(client)
    destination = tmp_path / "nested" / "artifact.bin"
    destination.parent.mkdir()
    destination.write_bytes(b"old")
    destination.chmod(0o640)
    result = await server.call_tool(
        "computeMCP_job_artifact_download",
        {
            "job_id": "job-download1",
            "mount": "workspace",
            "path": "file.bin",
            "local_path": str(destination),
        },
    )
    payload = _tool_json(result)
    assert destination.read_bytes() == data
    assert stat.S_IMODE(destination.stat().st_mode) == 0o640
    assert payload["job_id"] == "job-download1"
    assert payload["mount"] == "workspace"
    assert payload["path"] == "file.bin"
    assert payload["local_path"] == str(destination)
    assert payload["size"] == len(data)
    assert payload["bytes_written"] == len(data)
    assert payload["sha256"] == hashlib.sha256(data).hexdigest()
    assert payload["complete"] is True
    assert payload["truncated"] is False
    assert payload["pages"] == 2
    assert list(destination.parent.glob(".*.part")) == []
    assert len(client.calls) == 2
    first_params = client.calls[0][3]
    second_params = client.calls[1][3]
    assert first_params.get("version") is None
    assert second_params.get("version") == client.version
    assert client.calls[0][1] == "/v1/jobs/job-download1/artifacts/read"

    empty_client = _PageClient(b"")
    empty_server = build_server(empty_client)
    empty_dest = tmp_path / "empty.bin"
    empty_result = await empty_server.call_tool(
        "computeMCP_job_artifact_download",
        {
            "job_id": "job-download1",
            "mount": "workspace",
            "path": "empty.bin",
            "local_path": str(empty_dest),
        },
    )
    empty_payload = _tool_json(empty_result)
    assert empty_dest.is_file() and empty_dest.read_bytes() == b""
    assert empty_payload["size"] == 0
    assert empty_payload["bytes_written"] == 0
    assert empty_payload["sha256"] == hashlib.sha256(b"").hexdigest()
    assert empty_payload["complete"] is True
    assert empty_payload["truncated"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "same_size_version_change",
        "size_change",
        "no_progress",
        "bad_checksum",
        "bad_base64",
        "missing_version",
    ],
)
async def test_mcp_download_tool_failures_leave_destination_and_no_temp(
    tmp_path, mode
):
    data = bytes(index % 251 for index in range(70000))
    kwargs = {}
    if mode == "same_size_version_change":

        def mutate(client):
            mutated = bytes((byte ^ 0x55) for byte in client.data)
            client.data = mutated
            client.version = hashlib.sha256(b"changed-version").hexdigest()

        kwargs["mutate_after_first"] = mutate
    elif mode == "size_change":

        def mutate(client):
            client.data = client.data[:-10]
            client.version = hashlib.sha256(b"shrunk-version").hexdigest()

        kwargs["mutate_after_first"] = mutate
    elif mode == "no_progress":

        def override(record, offset, query):
            if offset > 0:
                record["next_offset"] = offset
                record["bytes_read"] = 0
                record["data_base64"] = ""
                record["sha256"] = hashlib.sha256(b"").hexdigest()
                record["eof"] = False
                record["complete"] = False
                record["truncated"] = True

        kwargs["override"] = override
    elif mode == "bad_checksum":

        def override(record, offset, query):
            record["sha256"] = "0" * 64

        kwargs["override"] = override
    elif mode == "bad_base64":

        def override(record, offset, query):
            record["data_base64"] = "***"

        kwargs["override"] = override
    else:

        def override(record, offset, query):
            record["artifact_version"] = "short"

        kwargs["override"] = override

    client = _PageClient(data, **kwargs)
    server = build_server(client)
    destination = tmp_path / "artifact.bin"
    destination.write_bytes(b"keep-me")
    destination.chmod(0o600)
    error = await _tool_error(
        server,
        "computeMCP_job_artifact_download",
        {
            "job_id": "job-download1",
            "mount": "workspace",
            "path": "file.bin",
            "local_path": str(destination),
        },
    )
    assert error.get("code") in ("artifact_changed", "job_unavailable"), error
    if mode in ("same_size_version_change", "size_change", "no_progress"):
        assert error.get("code") == "artifact_changed", error
    else:
        assert error.get("code") == "job_unavailable", error
    assert destination.read_bytes() == b"keep-me"
    assert stat.S_IMODE(destination.stat().st_mode) == 0o600
    assert list(tmp_path.glob(".*.part")) == []


@pytest.mark.asyncio
async def test_mcp_download_tool_result_metadata_and_malformed_offset_page(
    tmp_path,
):
    data = bytes(index % 251 for index in range(70000))
    result_meta = {
        "version": 1,
        "job_id": "job-download1",
        "slurm_job_id": "42",
        "exit_code": 7,
        "state": "failed",
        "finished_at": 2.5,
    }

    def with_result(record, offset, query):
        record["result"] = dict(result_meta)

    client = _PageClient(data, override=with_result)
    server = build_server(client)
    destination = tmp_path / "result.bin"
    payload = _tool_json(
        await server.call_tool(
            "computeMCP_job_artifact_download",
            {
                "job_id": "job-download1",
                "mount": "workspace",
                "path": "file.bin",
                "local_path": str(destination),
            },
        )
    )
    assert destination.read_bytes() == data
    assert payload["result"] == result_meta

    def bad_offset(record, offset, query):
        if offset > 0:
            record["offset"] = offset - 1

    bad_client = _PageClient(data, override=bad_offset)
    bad_server = build_server(bad_client)
    keep = tmp_path / "keep.bin"
    keep.write_bytes(b"keep-me")
    error = await _tool_error(
        bad_server,
        "computeMCP_job_artifact_download",
        {
            "job_id": "job-download1",
            "mount": "workspace",
            "path": "file.bin",
            "local_path": str(keep),
        },
    )
    assert error.get("code") == "job_unavailable", error
    assert keep.read_bytes() == b"keep-me"
    assert list(tmp_path.glob(".*.part")) == []


@pytest.mark.asyncio
async def test_mcp_download_tool_refuses_symlink_and_directory_before_gateway(
    tmp_path,
):
    real = tmp_path / "real.txt"
    real.write_bytes(b"untouched")
    link = tmp_path / "link.txt"
    link.symlink_to(real)
    directory = tmp_path / "directory"
    directory.mkdir()
    for local_path in (link, directory):
        client = _PageClient(b"new-data")
        server = build_server(client)
        error = await _tool_error(
            server,
            "computeMCP_job_artifact_download",
            {
                "job_id": "job-download1",
                "mount": "workspace",
                "path": "file.bin",
                "local_path": str(local_path),
            },
        )
        assert error.get("code") == "invalid_request", error
        assert client.calls == []
    assert real.read_bytes() == b"untouched"
    assert list(tmp_path.glob(".*.part")) == []


def test_helper_legacy_log_tail_and_result_contract_preserved(tmp_path):
    stdout = bytes(index % 23 + 65 for index in range(40000))
    stderr = b"warning\n"
    mismatched_result = {
        "version": 1,
        "job_id": "job-other",
        "slurm_job_id": SLURM_ID,
        "exit_code": 4,
        "state": "failed",
        "finished_at": 12.5,
    }
    info = _make_helper_job(
        tmp_path, logs=(stdout, stderr), result=mismatched_result
    )
    result = _helper()._handle_logs_read(
        {"settings_path": str(info.settings_path)},
        {"managed_job_id": info.job_id, "scheduler_id": SLURM_ID},
    )
    assert result["status"] == "ok"
    assert result["parser_version"] == LOGS_PARSER
    record = result["records"][0]
    assert set(record) == {
        "managed_job_id",
        "scheduler_id",
        "stdout",
        "stderr",
        "stdout_present",
        "stderr_present",
        "stdout_truncated",
        "stderr_truncated",
        "result",
    }
    assert record["stdout"] == _helper()._sanitize_log_bytes(stdout)[-32768:]
    assert record["stderr"] == "warning\n"
    assert record["stdout_truncated"] is True
    assert record["stderr_truncated"] is False
    assert record["result"]["job_id"] == "job-other"
    assert record["result"]["exit_code"] == 4
