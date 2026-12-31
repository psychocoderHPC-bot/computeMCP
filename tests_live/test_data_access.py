# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live-stack coverage for operator-approved directory grants and data mounts.

Every scenario runs against the provisioned real gateway, real Slurm, real
Docker/Podman/Apptainer runtime and real SSH route.  Requests, approvals,
grants and job selections go through the production HTTP/CLI/MCP paths; no
state files are written directly by the tests.
"""

from __future__ import annotations

import asyncio
import contextlib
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

from compute_mcp.mcp_server import GatewayClient, build_server

from data_fixtures import (
    FOREIGN_OWNED_TEXT,
    FOREIGN_SECRET,
    GROUP_RESEARCH_TEXT,
    INPUT_NESTED,
    INPUT_README,
    PERMISSIVE_GROUP_TEXT,
    PERMISSIVE_WORLD_TEXT,
    RELOCATED_NOTE,
    SYMLINK_REAL_PARENT,
    SYMLINKED_RESEARCH_TEXT,
    UNGANTED_SECRET,
    DataTree,
    tree_from_root,
)
from live_helpers import (
    LiveHttp,
    LiveStack,
    cancel_all_active_jobs,
    cancel_job,
    exec_in_job,
    exec_in_target,
    find_mountinfo,
    gatewayctl_error,
    gatewayctl_ok,
    job_data_handles,
    job_data_mounts,
    job_logs,
    job_status,
    mountinfo_is_readonly,
    open_target,
    parse_mountinfo,
    require_ok,
    restart_gateway,
    run_gatewayctl,
    wait_job_ready,
    wait_job_terminal,
)

pytestmark = pytest.mark.live

_OMIT = object()
LIVE = "live"
LIVE_DIRECT = "live_direct"


# ---------------------------------------------------------------------------
# Small test helpers
# ---------------------------------------------------------------------------


def _request_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("request")
    if isinstance(nested, dict):
        return nested
    return payload


def _grant_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("grant")
    if isinstance(nested, dict):
        return nested
    return payload


def _job_id(payload: dict[str, Any]) -> str:
    job_id = payload.get("job_id")
    if not job_id and isinstance(payload.get("job"), dict):
        job_id = payload["job"].get("job_id")
    assert isinstance(job_id, str) and job_id.startswith("job-"), payload
    return job_id


def _approval_summary(payload: dict[str, Any]) -> dict[str, Any]:
    req = _request_obj(payload)
    grant = _grant_obj(payload)
    handle = (
        req.get("resource_id")
        or req.get("handle")
        or grant.get("resource_id")
        or grant.get("handle")
    )
    grant_id = req.get("grant_id") or grant.get("grant_id")
    assert isinstance(handle, str) and handle.startswith("data_"), payload
    assert isinstance(grant_id, str) and grant_id.startswith("dgrant_"), payload
    return {
        "body": payload,
        "request": req,
        "grant": grant,
        "handle": handle,
        "grant_id": grant_id,
        "access": req.get("approved_access") or grant.get("access"),
        "native_path": req.get("approved_path")
        or grant.get("native_path")
        or req.get("requested_path"),
        "mount_path": req.get("approved_mount_path")
        or grant.get("mount_path")
        or req.get("approved_path"),
    }


async def _create_request(
    http: LiveHttp,
    token: str,
    path: Path | str,
    *,
    access: str = "ro",
    target: str = LIVE,
    reason: str = "live data access test",
    label: str | None = None,
    request_id: str | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "target": target,
        "path": str(path),
        "access": access,
        "reason": reason,
    }
    if label is not None:
        body["label"] = label
    if request_id is not None:
        body["request_id"] = request_id
    response = await http.request(
        "POST", "/v1/data/requests", token=token, json_body=body
    )
    created = _request_obj(require_ok(response, "data request create"))
    assert created.get("state") == "pending", created
    assert str(created.get("request_id", "")).startswith("dreq_"), created
    return created


async def _approve_cli(
    ctx: LiveStack, request_id: str, *flags: str
) -> dict[str, Any]:
    payload = await gatewayctl_ok(
        ctx, "operator", ["data-approve", request_id, *flags]
    )
    return _approval_summary(payload)


async def _request_and_approve(
    ctx: LiveStack,
    http: LiveHttp,
    client: str,
    path: Path | str,
    *,
    requested_access: str = "ro",
    approve_flags: tuple[str, ...] = (),
    target: str = LIVE,
    label: str | None = None,
) -> dict[str, Any]:
    created = await _create_request(
        http,
        ctx.token(client),
        path,
        access=requested_access,
        target=target,
        reason=f"{client} needs {path} for live data tests",
        label=label,
    )
    approved = await _approve_cli(ctx, created["request_id"], *approve_flags)
    approved["request_id"] = created["request_id"]
    approved["requested_access"] = created.get("requested_access")
    return approved


async def _revoke_cli(
    ctx: LiveStack, grant_id: str, *, reason: str = "live test cleanup"
) -> dict[str, Any]:
    return await gatewayctl_ok(
        ctx, "operator", ["data-revoke", grant_id, "--reason", reason]
    )


async def _revoke_safely(ctx: LiveStack, grant_ids: list[str]) -> None:
    for grant_id in grant_ids:
        if not grant_id:
            continue
        with contextlib.suppress(Exception):
            result = await run_gatewayctl(
                ctx, "operator", ["data-revoke", grant_id, "--reason", "test cleanup"]
            )
            if result.returncode != 0:
                continue


async def _list_resources(
    http: LiveHttp, token: str, target: str = LIVE
) -> list[dict[str, Any]]:
    payload = require_ok(
        await http.request(
            "GET",
            "/v1/data/resources",
            token=token,
            params={"target": target},
        ),
        "data resources",
    )
    items = payload.get("items") if isinstance(payload, dict) else None
    assert isinstance(items, list), payload
    return [item for item in items if isinstance(item, dict)]


async def _list_requests(
    http: LiveHttp, token: str, *, status: str = "pending"
) -> list[dict[str, Any]]:
    payload = require_ok(
        await http.request(
            "GET",
            "/v1/data/requests",
            token=token,
            params={"status": status},
        ),
        "data requests",
    )
    items = payload.get("items") if isinstance(payload, dict) else None
    assert isinstance(items, list), payload
    return [item for item in items if isinstance(item, dict)]


def _affected_ids(payload: dict[str, Any]) -> dict[str, list[str]]:
    affected = payload.get("affected")
    if not isinstance(affected, dict):
        affected = payload
    result: dict[str, list[str]] = {}
    for key in ("queued", "in_flight", "running"):
        raw = affected.get(key)
        ids: list[str] = []
        if isinstance(raw, list):
            for item in raw:
                if isinstance(item, dict):
                    value = item.get("job_id")
                    if value:
                        ids.append(str(value))
                elif item is not None:
                    ids.append(str(item))
        result[key] = ids
    return result


async def _submit_private(
    http: LiveHttp,
    token: str,
    *,
    target: str = LIVE,
    request_id: str | None = None,
    data_handles: Any = _OMIT,
    queue: str = "cpu",
    environment: str = "ubuntu",
    overrides: dict[str, Any] | None = None,
    walltime: str = "00:05:00",
    run_mode: str | None = None,
    command: Any = None,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
    workspace: dict[str, Any] | None = None,
    root_mode: str | None = None,
) -> tuple[Any, dict[str, Any]]:
    body: dict[str, Any] = {
        "queue": queue,
        "environment": environment,
        "request_id": request_id or f"data-{uuid.uuid4().hex}",
        "walltime": walltime,
    }
    if data_handles is not _OMIT:
        body["data_handles"] = list(data_handles)
    if overrides:
        body["overrides"] = overrides
    if run_mode is not None:
        body["run_mode"] = run_mode
    if command is not None:
        body["command"] = command
    if cwd is not None:
        body["cwd"] = cwd
    if env:
        body["env"] = env
    if workspace is not None:
        body["workspace"] = workspace
    if root_mode is not None:
        body["root_mode"] = root_mode
    response = await http.request(
        "POST",
        f"/v1/targets/{target}/sbatch",
        token=token,
        json_body=body,
        timeout=560.0,
    )
    return response, body


async def _submit_private_ok(
    http: LiveHttp, token: str, **kwargs: Any
) -> tuple[str, dict[str, Any]]:
    response, body = await _submit_private(http, token, **kwargs)
    payload = require_ok(response, "private submit")
    return _job_id(payload), body


async def _exec(
    http: LiveHttp,
    token: str,
    job_id: str,
    command: str,
    *,
    target: str = LIVE,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
    timeout: float = 60.0,
) -> dict[str, Any]:
    return await exec_in_target(
        http,
        token,
        target,
        command,
        job_id=job_id,
        cwd=cwd,
        env=env,
        timeout=timeout,
    )


async def _mountinfo(
    http: LiveHttp, token: str, job_id: str, *, target: str = LIVE
) -> str:
    result = await _exec(
        http, token, job_id, "cat /proc/self/mountinfo", target=target
    )
    assert result.get("exit_status") == 0, result
    return str(result.get("stdout", ""))


async def _cancel_and_wait(
    http: LiveHttp,
    token: str,
    job_id: str,
    *,
    cancel_token: str | None = None,
    timeout: float = 240.0,
) -> None:
    with contextlib.suppress(Exception):
        await cancel_job(http, cancel_token or token, job_id)
    await wait_job_terminal(http, token, job_id, timeout=timeout)


def _absence_probe(paths: list[Path | str]) -> str:
    lines = ["set +e"]
    for path in paths:
        quoted = shlex.quote(str(path))
        lines.append(
            f"if [ -e {quoted} ]; then echo present:{path}; else echo absent:{path}; fi"
        )
    return "\n".join(lines)


def _assert_absent(stdout: str, paths: list[Path | str]) -> None:
    for path in paths:
        assert f"absent:{path}" in stdout, stdout


def _transcript_value(value: object, *, limit: int = 240) -> str:
    text = str(value)
    cleaned = "".join(
        ch if 32 <= ord(ch) < 127 else " "
        for ch in text
    )
    cleaned = " ".join(cleaned.split())
    return cleaned[:limit]


def _record_data_transcript(
    ctx: LiveStack, facts: list[tuple[str, object]]
) -> None:
    artifacts = os.environ.get("COMPUTEMCP_LIVE_PYTEST_ARTIFACTS")
    if not artifacts:
        return
    target = Path(artifacts) / "data-access-transcript.txt"
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("a+", encoding="utf-8") as handle:
            handle.seek(0, os.SEEK_END)
            if handle.tell() > 0:
                handle.seek(handle.tell() - 1)
                if handle.read(1) != "\n":
                    handle.write("\n")
            for key, value in facts:
                safe_key = _transcript_value(key, limit=80).replace(" ", "_")
                if not safe_key:
                    continue
                handle.write(
                    f"{safe_key}: {_transcript_value(value)}\n"
                )
    except OSError:
        # Diagnostics recording must never change test behavior.
        return


async def _mcp_call(server: Any, name: str, arguments: dict[str, Any]) -> Any:
    result = await server.call_tool(name, arguments)
    content = getattr(result, "content", None)
    if content:
        text = content[0].text
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    structured = getattr(result, "structuredContent", None)
    if structured is not None:
        return structured
    raise AssertionError(f"unexpected MCP result: {result!r}")


def _normalize_mounts(mounts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    keys = (
        "handle",
        "grant_id",
        "native_path",
        "mount_path",
        "access",
        "resource_revision",
        "grant_revision",
    )
    normalized = []
    for mount in mounts:
        normalized.append({key: mount.get(key) for key in keys})
    normalized.sort(key=lambda item: str(item.get("handle")))
    return normalized


async def _enable_late_shared_use(
    ctx: LiveStack, http: LiveHttp
) -> str:
    original = ctx.config_file.read_text(encoding="utf-8")
    lines = original.splitlines(keepends=True)
    header = "[clients.late.access.live.queues.cpu]"
    start = next(
        (i for i, line in enumerate(lines) if line.strip() == header), None
    )
    assert start is not None, "late client queue table missing from live config"
    end = len(lines)
    for index in range(start + 1, len(lines)):
        if lines[index].lstrip().startswith("["):
            end = index
            break
    section = "".join(lines[start + 1 : end])
    assert "shared-use" not in section, "late client was already shared-use enabled"
    insert_at = end
    for index in range(start + 1, end):
        if lines[index].startswith("max-jobs ="):
            insert_at = index + 1
            break
    lines.insert(insert_at, "shared-use = true\n")
    ctx.config_file.write_text("".join(lines), encoding="utf-8")
    await gatewayctl_ok(ctx, "operator", ["reload"])
    return original


async def _restore_config_and_reload(
    ctx: LiveStack, original: str
) -> None:
    ctx.config_file.write_text(original, encoding="utf-8")
    await gatewayctl_ok(ctx, "operator", ["reload"])


# ---------------------------------------------------------------------------
# Provisioned fixture tree
# ---------------------------------------------------------------------------


def test_provisioned_data_fixtures(ctx: LiveStack) -> None:
    root = ctx.data_root
    assert str(root).startswith("/cmcp-live-data-"), root
    assert root.is_dir() and not root.is_symlink()
    assert not str(root).startswith(("/tmp/", "/home/", "/workspace/")), root
    tree = tree_from_root(root)
    assert tree.input.is_dir()
    assert tree.output.is_dir()
    assert tree.foreign.is_dir()
    assert tree.ungranted.is_dir()
    assert tree.group_research.is_dir()
    assert tree.permissive_world_research.is_dir()
    assert tree.permissive_group_research.is_dir()
    assert tree.foreign_owned_research.is_dir()
    assert tree.symlink_parent.is_symlink()
    assert os.readlink(tree.symlink_parent) == SYMLINK_REAL_PARENT
    assert tree.symlinked_research.is_dir()
    assert (
        tree.symlinked_research.resolve()
        == tree.symlinked_research_canonical.resolve()
    )
    assert tree.relocated.is_dir()
    assert tree.headless.is_dir()
    assert tree.ordinary_file.is_file()

    # Host permissions would allow writing on the ro fixture directories.
    for directory in (
        tree.input,
        tree.output,
        tree.foreign,
        tree.ungranted,
        tree.relocated,
        tree.headless,
    ):
        assert stat.S_IMODE(directory.stat().st_mode) & 0o002, directory
    for path in (
        tree.input_readme,
        tree.nested_file,
        tree.output / "initial.txt",
        tree.foreign_secret,
        tree.ungranted_secret,
        tree.ordinary_file,
        tree.relocated_note,
    ):
        assert stat.S_IMODE(path.stat().st_mode) & 0o002, path
    assert tree.input_readme.read_text(encoding="utf-8") == INPUT_README
    assert tree.nested_file.read_text(encoding="utf-8") == INPUT_NESTED
    assert tree.foreign_secret.read_text(encoding="utf-8") == FOREIGN_SECRET
    assert tree.ungranted_secret.read_text(encoding="utf-8") == UNGANTED_SECRET
    assert (
        tree.group_research_file.read_text(encoding="utf-8")
        == GROUP_RESEARCH_TEXT
    )
    assert (
        tree.permissive_world_file.read_text(encoding="utf-8")
        == PERMISSIVE_WORLD_TEXT
    )
    assert (
        tree.permissive_group_file.read_text(encoding="utf-8")
        == PERMISSIVE_GROUP_TEXT
    )
    assert (
        tree.foreign_owned_file.read_text(encoding="utf-8")
        == FOREIGN_OWNED_TEXT
    )
    assert (
        tree.symlinked_research_file.read_text(encoding="utf-8")
        == SYMLINKED_RESEARCH_TEXT
    )
    assert tree.relocated_note.read_text(encoding="utf-8") == RELOCATED_NOTE
    assert stat.S_IMODE(tree.permissive_world_parent.stat().st_mode) == 0o777
    assert stat.S_IMODE(tree.permissive_group_parent.stat().st_mode) == 0o775
    for path in (
        tree.foreign_owned_parent,
        tree.foreign_owned_research,
        tree.foreign_owned_file,
    ):
        st = path.stat()
        assert st.st_uid != os.geteuid(), (path, st.st_uid)
        assert st.st_gid != os.getegid(), (path, st.st_gid)
    assert os.access(
        tree.foreign_owned_research, os.R_OK | os.W_OK | os.X_OK
    )
    group_mode = stat.S_IMODE(tree.group_research.stat().st_mode)
    if os.geteuid() == tree.group_research.stat().st_uid:
        assert group_mode & 0o020, oct(group_mode)
    assert os.readlink(tree.relative_link) == "README.txt"
    assert os.readlink(tree.absolute_link) == str(tree.input_readme)
    assert os.readlink(tree.external_link) == str(tree.ungranted_secret)
    assert os.readlink(tree.relocated_relative_link) == "note.txt"
    assert os.readlink(tree.relocated_absolute_link) == str(
        tree.relocated_note
    )
    assert os.access(tree.headless_script, os.X_OK)


# ---------------------------------------------------------------------------
# Operator CLI, discovery, filters and structured errors
# ---------------------------------------------------------------------------


async def test_operator_cli_request_approval_discovery_filters_and_errors(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live_token = ctx.token("live")
    live2_token = ctx.token("live2")
    created = await _create_request(
        http,
        live_token,
        data_tree.input,
        access="ro",
        reason="Read campaign inputs for live tests",
        label="cli-input",
        request_id=f"req-{uuid.uuid4().hex}",
    )
    request_id = created["request_id"]
    grant_ids: list[str] = []
    try:
        # Caller-scoped HTTP visibility and foreign/unknown collapse.
        mine = await _list_requests(http, live_token, status="pending")
        assert any(item.get("request_id") == request_id for item in mine)
        other = await _list_requests(http, live2_token, status="pending")
        assert all(item.get("request_id") != request_id for item in other)
        foreign = await http.request(
            "GET", f"/v1/data/requests/{request_id}", token=live2_token
        )
        unknown_id = "dreq_" + "0" * 16
        unknown = await http.request(
            "GET", f"/v1/data/requests/{unknown_id}", token=live2_token
        )
        assert foreign.status == unknown.status == 404, (foreign.text, unknown.text)
        for response in (foreign, unknown):
            payload = response.json()
            assert isinstance(payload, dict)
            assert payload.get("code") == "data_not_found"
            assert isinstance(payload.get("message"), str)
            assert "correlation_id" in payload

        # Real gatewayctl pending listing (JSON and human output).
        pending = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-requests",
                "--status",
                "pending",
                "--target",
                "live",
                "--for-client",
                "live",
            ],
        )
        items = [item for item in pending.get("items", []) if isinstance(item, dict)]
        row = next(
            (item for item in items if item.get("request_id") == request_id), None
        )
        assert row is not None, pending
        assert row.get("client") == "live", row
        assert row.get("target") in ("live", None) or row.get("requested_selector") == "live"
        assert row.get("requested_path") == str(data_tree.input), row
        assert row.get("requested_access") == "ro", row
        assert row.get("reason") == "Read campaign inputs for live tests", row
        assert row.get("label") == "cli-input", row

        human = await gatewayctl_ok(
            ctx,
            "operator",
            ["data-requests", "--status", "pending", "--for-client", "live"],
            json_output=False,
        )
        assert request_id in human.stdout
        assert "Read campaign inputs for live tests" in human.stdout
        assert "approve:" in human.stdout
        assert "computeMCP-gatewayctl data-approve" in human.stdout

        detail = await gatewayctl_ok(
            ctx, "operator", ["data-request", request_id]
        )
        detail_obj = _request_obj(detail)
        assert detail_obj.get("request_id") == request_id
        assert detail_obj.get("state") == "pending"

        # Bare approval inherits the requested read-only mode.
        approved = await _approve_cli(ctx, request_id)
        grant_ids.append(approved["grant_id"])
        assert approved["request"].get("state") == "approved"
        assert approved["request"].get("requested_access") == "ro"
        assert approved["request"].get("approved_access") == "ro"
        assert approved["access"] == "ro"
        assert approved["native_path"] == str(data_tree.input)
        assert approved["mount_path"] == str(data_tree.input)
        assert str(approved["handle"]).startswith("data_")
        assert str(approved["grant_id"]).startswith("dgrant_")

        # Handles and grants are persistent and visible to the grantee only.
        resources = await _list_resources(http, live_token, LIVE)
        resource = next(
            (
                item
                for item in resources
                if item.get("handle") == approved["handle"]
            ),
            None,
        )
        assert resource is not None, resources
        assert resource.get("grant_id") == approved["grant_id"]
        assert resource.get("native_path") == str(data_tree.input)
        assert resource.get("mount_path") == str(data_tree.input)
        assert resource.get("access") == "ro"
        assert "availability" in resource
        assert resource.get("expires_at") is None

        other_resources = await _list_resources(http, live2_token, LIVE)
        assert all(
            item.get("handle") != approved["handle"] for item in other_resources
        )

        grants_json = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-grants",
                "--status",
                "active",
                "--target",
                "live",
                "--for-client",
                "live",
            ],
        )
        grants = [
            _grant_obj(item)
            for item in grants_json.get("items", [])
            if isinstance(item, dict)
        ]
        grant_row = next(
            (
                item
                for item in grants
                if item.get("grant_id") == approved["grant_id"]
            ),
            None,
        )
        assert grant_row is not None, grants_json
        assert grant_row.get("state") == "active"
        assert grant_row.get("access") == "ro"
        assert grant_row.get("native_path") == str(data_tree.input)
        assert grant_row.get("resource_id") == approved["handle"]
        assert grant_row.get("provenance_request") == request_id

        other_grants = await gatewayctl_ok(
            ctx, "live2", ["data-grants", "--status", "all"]
        )
        assert all(
            _grant_obj(item).get("grant_id") != approved["grant_id"]
            for item in other_grants.get("items", [])
            if isinstance(item, dict)
        )

        # Approved history and filters.
        approved_list = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-requests",
                "--status",
                "approved",
                "--target",
                "live",
                "--for-client",
                "live",
                "--approved-by",
                "operator",
            ],
        )
        assert any(
            item.get("request_id") == request_id
            for item in approved_list.get("items", [])
            if isinstance(item, dict)
        ), approved_list
        regex_list = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-requests",
                "--status",
                "all",
                "--path-regex",
                f"^{re.escape(str(data_tree.root))}(/|$)",
                "--client-regex",
                "^live$",
            ],
        )
        regex_row = next(
            (
                item
                for item in regex_list.get("items", [])
                if isinstance(item, dict)
                and item.get("request_id") == request_id
            ),
            None,
        )
        assert regex_row is not None, regex_list
        assert regex_row.get("matched_field") in ("requested", "approved")
        exact_path = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-requests",
                "--status",
                "all",
                "--path",
                str(data_tree.input),
                "--for-client",
                "live",
            ],
        )
        assert any(
            item.get("request_id") == request_id
            for item in exact_path.get("items", [])
            if isinstance(item, dict)
        ), exact_path

        # Structured errors and exit codes.
        _, invalid_regex = await gatewayctl_error(
            ctx, "operator", ["data-requests", "--path-regex", "("]
        )
        assert invalid_regex.get("code") == "invalid_regex", invalid_regex

        _, unknown_approve = await gatewayctl_error(
            ctx, "operator", ["data-approve", "dreq_" + "0" * 16]
        )
        assert unknown_approve.get("code") == "data_not_found", unknown_approve

        _, unknown_revoke = await gatewayctl_error(
            ctx, "operator", ["data-revoke", "dgrant_" + "0" * 16]
        )
        assert unknown_revoke.get("code") == "data_not_found", unknown_revoke

        _, cancel_approved = await gatewayctl_error(
            ctx,
            "operator",
            ["data-request-cancel", request_id, "--reason", "not allowed"],
        )
        assert cancel_approved.get("code") == "request_state_conflict", cancel_approved
        assert "revoke" in str(cancel_approved.get("message", "")).lower()

        # Another client cannot approve a foreign pending request.
        foreign_req = await _create_request(
            http,
            live2_token,
            data_tree.output,
            access="ro",
            reason="foreign approval probe",
        )
        _, denied_approve = await gatewayctl_error(
            ctx, "live", ["data-approve", foreign_req["request_id"]]
        )
        assert denied_approve.get("code") == "data_access_denied", denied_approve
        with contextlib.suppress(Exception):
            await http.request(
                "POST",
                f"/v1/data/requests/{foreign_req['request_id']}/cancel",
                token=live2_token,
                json_body={"reason": "probe complete"},
            )

        # Revocation keeps approved request history and removes active access.
        revoked = await _revoke_cli(
            ctx, approved["grant_id"], reason="campaign finished"
        )
        revoked_grant = _grant_obj(revoked)
        assert revoked_grant.get("state") == "revoked", revoked
        history_detail = require_ok(
            await http.request(
                "GET", f"/v1/data/requests/{request_id}", token=live_token
            ),
            "request history after revoke",
        )
        history_obj = _request_obj(history_detail)
        assert history_obj.get("state") == "approved", history_obj
        assert history_obj.get("grant_state") in (None, "revoked")
        assert all(
            item.get("handle") != approved["handle"]
            for item in await _list_resources(http, live_token, LIVE)
        )
        preview = await http.request(
            "POST",
            "/v1/targets/live/preview",
            token=live_token,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu",
                "data_handles": [approved["handle"]],
            },
        )
        assert preview.status in (404, 409, 410), preview.text
        assert preview.json().get("code") in {
            "data_grant_revoked",
            "data_not_found",
        }
    finally:
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Permission override, explicit selection, real RO/RW and persistence
# ---------------------------------------------------------------------------


async def test_permission_override_explicit_selection_isolation_and_persistence(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        # Request rw, operator approves ro: effective mode and mount are ro.
        override = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.input,
            requested_access="rw",
            approve_flags=("--read-only",),
        )
        grant_ids.append(override["grant_id"])
        assert override["request"].get("requested_access") == "rw"
        assert override["request"].get("approved_access") == "ro"
        assert override["access"] == "ro"

        # Separate explicit rw grant for output (inherits requested rw only when
        # the operator explicitly selects --read-write here).
        output = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.output,
            requested_access="rw",
            approve_flags=("--read-write",),
        )
        grant_ids.append(output["grant_id"])
        assert output["access"] == "rw"

        # Proactive operator grant for the group-owned research directory.  It
        # is a valid grant root but is deliberately not selected by the jobs.
        group_payload = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-grant",
                "live",
                "--for-client",
                "live",
                "--path",
                str(data_tree.group_research),
                "--read-only",
                "--label",
                "group-research",
            ],
        )
        group = _approval_summary(group_payload)
        grant_ids.append(group["grant_id"])
        assert group["access"] == "ro"
        assert group["native_path"] == str(data_tree.group_research)

        handles = sorted([override["handle"], output["handle"]])

        # Job 1: only the input handle (approved as ro via override).
        job1, _ = await _submit_private_ok(
            http, live, data_handles=[override["handle"]]
        )
        jobs.append(job1)
        first = await wait_job_ready(http, live, job1, timeout=540.0)
        assert job_data_handles(first) == [override["handle"]]
        mounts1 = job_data_mounts(first)
        assert len(mounts1) == 1, mounts1
        mount1 = mounts1[0]
        assert mount1.get("handle") == override["handle"]
        assert mount1.get("grant_id") == override["grant_id"]
        assert mount1.get("native_path") == str(data_tree.input)
        assert mount1.get("mount_path") == str(data_tree.input)
        assert mount1.get("access") == "ro"

        probe = await _exec(
            http,
            live,
            job1,
            f"cat {shlex.quote(str(data_tree.input_readme))}; "
            f"cat {shlex.quote(str(data_tree.nested_file))}",
        )
        assert probe.get("exit_status") == 0, probe
        assert probe["stdout"].strip().splitlines()[0] == INPUT_README.strip()
        assert INPUT_NESTED.strip() in probe["stdout"]

        ro_probe = await _exec(
            http,
            live,
            job1,
            (
                "set +e\n"
                f"echo x > {shlex.quote(str(data_tree.input / 'new.txt'))}; echo create=$?\n"
                f"echo x >> {shlex.quote(str(data_tree.input_readme))}; echo append=$?\n"
                f"mv {shlex.quote(str(data_tree.input_readme))} "
                f"{shlex.quote(str(data_tree.input / 'renamed.txt'))}; echo rename=$?\n"
                f"rm -f {shlex.quote(str(data_tree.input_readme))}; echo unlink=$?\n"
                f"test -e {shlex.quote(str(data_tree.input_readme))} && echo intact=1\n"
            ),
        )
        assert ro_probe.get("exit_status") == 0, ro_probe
        out1 = ro_probe["stdout"]
        assert "create=1" in out1 or "create=2" in out1, out1
        assert "append=1" in out1 or "append=2" in out1, out1
        assert "rename=1" in out1, out1
        assert "unlink=1" in out1, out1
        assert "intact=1" in out1, out1
        assert not (data_tree.input / "new.txt").exists()
        assert data_tree.input_readme.read_text(encoding="utf-8") == INPUT_README

        mountinfo1 = await _mountinfo(http, live, job1)
        entry1 = find_mountinfo(mountinfo1, str(data_tree.input))
        assert entry1 is not None, mountinfo1
        assert mountinfo_is_readonly(entry1), entry1
        for excluded in (
            data_tree.output,
            data_tree.foreign,
            data_tree.ungranted,
            data_tree.group_research,
            data_tree.relocated,
        ):
            assert find_mountinfo(mountinfo1, str(excluded)) is None, excluded
            assert str(excluded) not in mountinfo1, excluded
        absent1 = await _exec(
            http,
            live,
            job1,
            _absence_probe(
                [
                    data_tree.output,
                    data_tree.foreign,
                    data_tree.ungranted,
                    data_tree.group_research,
                    data_tree.relocated,
                    data_tree.ungranted_secret,
                    data_tree.foreign_secret,
                ]
            ),
        )
        assert absent1.get("exit_status") == 0, absent1
        _assert_absent(
            absent1["stdout"],
            [
                data_tree.output,
                data_tree.foreign,
                data_tree.ungranted,
                data_tree.group_research,
                data_tree.relocated,
                data_tree.ungranted_secret,
                data_tree.foreign_secret,
            ],
        )
        await _cancel_and_wait(http, live, job1)

        # Job 2: input + output; rw output accepts writes that persist host-side.
        job2, _ = await _submit_private_ok(http, live, data_handles=handles)
        jobs.append(job2)
        second = await wait_job_ready(http, live, job2, timeout=540.0)
        assert job_data_handles(second) == handles
        mounts2 = {item.get("handle"): item for item in job_data_mounts(second)}
        assert set(mounts2) == set(handles), mounts2
        assert mounts2[override["handle"]].get("access") == "ro"
        assert mounts2[output["handle"]].get("access") == "rw"
        assert mounts2[output["handle"]].get("mount_path") == str(data_tree.output)

        rw_probe = await _exec(
            http,
            live,
            job2,
            (
                f"printf 'a\\n' > {shlex.quote(str(data_tree.output / 'rw.txt'))} && "
                f"printf 'b\\n' >> {shlex.quote(str(data_tree.output / 'rw.txt'))} && "
                f"cat {shlex.quote(str(data_tree.output / 'initial.txt'))}"
            ),
        )
        assert rw_probe.get("exit_status") == 0, rw_probe
        assert rw_probe["stdout"].strip() == "cmcp-live-output-initial"
        assert (data_tree.output / "rw.txt").read_text(encoding="utf-8") == "a\nb\n"

        mountinfo2 = await _mountinfo(http, live, job2)
        entry_in = find_mountinfo(mountinfo2, str(data_tree.input))
        entry_out = find_mountinfo(mountinfo2, str(data_tree.output))
        assert entry_in is not None and entry_out is not None, mountinfo2
        assert mountinfo_is_readonly(entry_in), entry_in
        assert not mountinfo_is_readonly(entry_out), entry_out
        assert find_mountinfo(mountinfo2, str(data_tree.group_research)) is None
        ro_rc = {}
        for key in ("create", "append", "rename", "unlink"):
            match = re.search(rf"{key}=(\d+)", out1)
            if match is not None:
                ro_rc[key] = match.group(1)
        rw_readback = (data_tree.output / "rw.txt").read_text(encoding="utf-8")
        _record_data_transcript(
            ctx,
            [
                ("scenario", "private_explicit_selection_ro_rw"),
                ("runtime", ctx.runtime),
                ("host_key_mode", ctx.host_key_mode),
                ("native_path", data_tree.input),
                ("requested_access", override["request"].get("requested_access")),
                ("effective_access", override["access"]),
                ("granted_handle", override["handle"]),
                ("approved_mount_path", override["mount_path"]),
                ("job1_selected_handles", ",".join(job_data_handles(first))),
                ("job1_mount_path", mount1.get("mount_path")),
                ("job1_mount_access", mount1.get("access")),
                (
                    "input_read_result",
                    str(probe.get("stdout", "")).splitlines()[0]
                    if probe.get("stdout")
                    else "",
                ),
                ("ro_create_rc", ro_rc.get("create", "unobserved")),
                ("ro_append_rc", ro_rc.get("append", "unobserved")),
                ("ro_rename_rc", ro_rc.get("rename", "unobserved")),
                ("ro_unlink_rc", ro_rc.get("unlink", "unobserved")),
                ("output_native_path", data_tree.output),
                ("output_requested_access", output["request"].get("requested_access")),
                ("output_effective_access", output["access"]),
                ("output_granted_handle", output["handle"]),
                ("job2_selected_handles", ",".join(job_data_handles(second))),
                (
                    "job2_input_mount_path",
                    mounts2[override["handle"]].get("mount_path"),
                ),
                (
                    "job2_output_mount_path",
                    mounts2[output["handle"]].get("mount_path"),
                ),
                (
                    "job2_output_mount_access",
                    mounts2[output["handle"]].get("access"),
                ),
                (
                    "job2_output_initial_read_result",
                    str(rw_probe.get("stdout", "")).strip(),
                ),
                (
                    "rw_output_write_result",
                    "ok" if rw_probe.get("exit_status") == 0 else "failed",
                ),
                (
                    "rw_output_persistence_result",
                    f"host_persisted={rw_readback == 'a\nb\n'} "
                    f"marker={rw_readback}",
                ),
            ],
        )
        await _cancel_and_wait(http, live, job2)

        # Preview semantics: empty or omitted selection mounts nothing.
        for body in (
            {"queue": "cpu", "environment": "ubuntu"},
            {"queue": "cpu", "environment": "ubuntu", "data_handles": []},
        ):
            preview = require_ok(
                await http.request(
                    "POST", "/v1/targets/live/preview", token=live, json_body=body
                ),
                "empty preview",
            )
            assert job_data_handles(preview) == []
            assert job_data_mounts(preview) == []

        # Job 3: explicit empty selection gets no data mounts.
        job3, _ = await _submit_private_ok(http, live, data_handles=[])
        jobs.append(job3)
        empty_job = await wait_job_ready(http, live, job3, timeout=540.0)
        assert job_data_handles(empty_job) == []
        assert job_data_mounts(empty_job) == []
        mountinfo3 = await _mountinfo(http, live, job3)
        assert str(data_tree.root) not in mountinfo3
        absent3 = await _exec(
            http,
            live,
            job3,
            _absence_probe(
                [
                    data_tree.input,
                    data_tree.output,
                    data_tree.ungranted,
                    data_tree.group_research,
                ]
            ),
        )
        assert absent3.get("exit_status") == 0, absent3
        _assert_absent(
            absent3["stdout"],
            [
                data_tree.input,
                data_tree.output,
                data_tree.ungranted,
                data_tree.group_research,
            ],
        )
        await _cancel_and_wait(http, live, job3)

        # Job 4: a second selected job sees the host-persisted output file and
        # still gets nothing unselected.
        job4, _ = await _submit_private_ok(
            http, live, data_handles=[output["handle"]]
        )
        jobs.append(job4)
        fourth = await wait_job_ready(http, live, job4, timeout=540.0)
        assert job_data_handles(fourth) == [output["handle"]]
        read_back = await _exec(
            http,
            live,
            job4,
            f"cat {shlex.quote(str(data_tree.output / 'rw.txt'))}",
        )
        assert read_back.get("exit_status") == 0, read_back
        assert read_back["stdout"] == "a\nb\n"
        mountinfo4 = await _mountinfo(http, live, job4)
        assert find_mountinfo(mountinfo4, str(data_tree.output)) is not None
        assert find_mountinfo(mountinfo4, str(data_tree.input)) is None
        assert find_mountinfo(mountinfo4, str(data_tree.group_research)) is None
        await _cancel_and_wait(http, live, job4)
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=ctx.token("operator")
                    )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Symlinks and relocation
# ---------------------------------------------------------------------------


async def test_symlinks_and_relocation_behavior(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        input_grant = await _request_and_approve(
            ctx, http, "live", data_tree.input, requested_access="ro"
        )
        grant_ids.append(input_grant["grant_id"])
        # /mnt exists and is empty in the ubuntu:24.04 image, so both
        # runtimes can bind an operator-approved alternate destination there.
        alt_destination = "/mnt"
        relocated_grant = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.relocated,
            requested_access="ro",
            approve_flags=("--mount-at", alt_destination),
        )
        grant_ids.append(relocated_grant["grant_id"])
        assert relocated_grant["native_path"] == str(data_tree.relocated)
        assert relocated_grant["mount_path"] == alt_destination

        job, _ = await _submit_private_ok(
            http,
            live,
            data_handles=[
                input_grant["handle"],
                relocated_grant["handle"],
            ],
        )
        jobs.append(job)
        ready = await wait_job_ready(http, live, job, timeout=540.0)
        mounts = {item.get("handle"): item for item in job_data_mounts(ready)}
        assert mounts[relocated_grant["handle"]].get("mount_path") == alt_destination

        link_probe = await _exec(
            http,
            live,
            job,
            (
                f"cat {shlex.quote(str(data_tree.relative_link))} && "
                f"cat {shlex.quote(str(data_tree.absolute_link))}"
            ),
        )
        assert link_probe.get("exit_status") == 0, link_probe
        assert link_probe["stdout"].count(INPUT_README.strip()) >= 2

        external = await _exec(
            http,
            live,
            job,
            (
                "set +e\n"
                f"cat {shlex.quote(str(data_tree.external_link))}; echo cat_rc=$?\n"
                f"if [ -e {shlex.quote(str(data_tree.ungranted_secret))} ]; then echo unmounted-visible; fi\n"
                f"if [ -e {shlex.quote(str(data_tree.ungranted))} ]; then echo sibling-visible; fi\n"
                "exit 0\n"
            ),
        )
        assert external.get("exit_status") == 0, external
        assert "cat_rc=1" in external["stdout"], external
        assert "unmounted-visible" not in external["stdout"]
        assert "sibling-visible" not in external["stdout"]
        external_combined = external.get("stdout", "") + external.get("stderr", "")
        assert UNGANTED_SECRET.strip() not in external_combined

        relocated_probe = await _exec(
            http,
            live,
            job,
            (
                f"cat {shlex.quote(alt_destination + '/note.txt')} && "
                f"cat {shlex.quote(alt_destination + '/relative-link.txt')}\n"
                "set +e\n"
                f"cat {shlex.quote(alt_destination + '/absolute-link.txt')}; "
                "echo abs_rc=$?\n"
                f"if [ -e {shlex.quote(str(data_tree.relocated))} ]; then "
                "echo native-visible; fi\n"
                "exit 0\n"
            ),
        )
        assert relocated_probe.get("exit_status") == 0, relocated_probe
        assert relocated_probe["stdout"].count(RELOCATED_NOTE.strip()) >= 2
        # An absolute symlink to the native path breaks after --mount-at
        # relocation because the native path is not mounted in the container.
        assert "abs_rc=1" in relocated_probe["stdout"], relocated_probe
        assert "native-visible" not in relocated_probe["stdout"]

        mountinfo = await _mountinfo(http, live, job)
        native_entry = find_mountinfo(mountinfo, str(data_tree.input))
        relocated_entry = find_mountinfo(mountinfo, alt_destination)
        assert native_entry is not None and relocated_entry is not None, mountinfo
        assert mountinfo_is_readonly(native_entry), native_entry
        assert mountinfo_is_readonly(relocated_entry), relocated_entry
        assert find_mountinfo(mountinfo, str(data_tree.relocated)) is None
        await _cancel_and_wait(http, live, job)
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=ctx.token("operator")
                    )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Conflict, rejection and missing-source failures
# ---------------------------------------------------------------------------


async def test_permissive_foreign_owned_sources_and_symlinked_ancestors(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    # The per-test tree must really carry another uid/gid, otherwise a wiring
    # regression could silently leave route-owned 0777 data.
    for path in (
        data_tree.foreign_owned_parent,
        data_tree.foreign_owned_research,
        data_tree.foreign_owned_file,
    ):
        st = path.stat()
        assert st.st_uid != os.geteuid(), (path, st.st_uid)
        assert st.st_gid != os.getegid(), (path, st.st_gid)
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    jobs: list[str] = []
    grant_ids: list[str] = []
    write_name = f"foreign-rw-{uuid.uuid4().hex}.txt"
    write_path = data_tree.foreign_owned_research / write_name
    try:
        world = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.permissive_world_research,
            requested_access="ro",
            label="permissive-world",
        )
        grant_ids.append(world["grant_id"])
        assert world["native_path"] == str(data_tree.permissive_world_research)

        group_payload = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-grant",
                "live",
                "--for-client",
                "live",
                "--path",
                str(data_tree.permissive_group_research),
                "--read-only",
                "--label",
                "permissive-group",
            ],
        )
        group = _approval_summary(group_payload)
        grant_ids.append(group["grant_id"])
        assert group["native_path"] == str(data_tree.permissive_group_research)

        symlinked = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.symlinked_research,
            requested_access="ro",
            label="symlinked-ancestor",
        )
        grant_ids.append(symlinked["grant_id"])
        assert symlinked["native_path"] == str(
            data_tree.symlinked_research_canonical
        )

        foreign = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.foreign_owned_research,
            requested_access="rw",
            label="foreign-owned",
        )
        grant_ids.append(foreign["grant_id"])
        assert foreign["native_path"] == str(data_tree.foreign_owned_research)
        assert foreign["access"] == "rw"

        handles = sorted(
            [
                world["handle"],
                group["handle"],
                symlinked["handle"],
                foreign["handle"],
            ]
        )
        job, _ = await _submit_private_ok(http, live, data_handles=handles)
        jobs.append(job)
        ready = await wait_job_ready(http, live, job, timeout=540.0)
        assert job_data_handles(ready) == handles

        read_probe = await _exec(
            http,
            live,
            job,
            (
                f"cat {shlex.quote(str(data_tree.permissive_world_file))} && "
                f"cat {shlex.quote(str(data_tree.permissive_group_file))} && "
                f"cat {shlex.quote(str(data_tree.symlinked_research_file))} && "
                f"cat {shlex.quote(str(data_tree.foreign_owned_file))}"
            ),
        )
        assert read_probe.get("exit_status") == 0, read_probe
        stdout = read_probe["stdout"]
        for expected in (
            PERMISSIVE_WORLD_TEXT,
            PERMISSIVE_GROUP_TEXT,
            SYMLINKED_RESEARCH_TEXT,
            FOREIGN_OWNED_TEXT,
        ):
            assert expected.strip() in stdout, (expected, stdout)

        write_probe = await _exec(
            http,
            live,
            job,
            (
                f"printf 'foreign-ok\\n' > {shlex.quote(str(write_path))} && "
                f"cat {shlex.quote(str(write_path))}"
            ),
        )
        assert write_probe.get("exit_status") == 0, write_probe
        assert write_probe["stdout"].strip() == "foreign-ok"
        assert write_path.read_text(encoding="utf-8") == "foreign-ok\n"

        mountinfo = await _mountinfo(http, live, job)
        readonly_sources = (
            data_tree.permissive_world_research,
            data_tree.permissive_group_research,
            data_tree.symlinked_research_canonical,
        )
        for source in readonly_sources:
            entry = find_mountinfo(mountinfo, str(source))
            assert entry is not None, (source, mountinfo)
            assert mountinfo_is_readonly(entry), entry
        foreign_entry = find_mountinfo(
            mountinfo, str(data_tree.foreign_owned_research)
        )
        assert foreign_entry is not None, mountinfo
        assert not mountinfo_is_readonly(foreign_entry), foreign_entry
        await _cancel_and_wait(http, live, job)
    finally:
        with contextlib.suppress(Exception):
            if write_path.exists():
                write_path.unlink()
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=ctx.token("operator")
                    )
        await _revoke_safely(ctx, grant_ids)


async def test_readable_non_writable_final_directory_ro_rw(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    readonly = data_tree.root / "readonly-final"
    readonly.mkdir(mode=0o755)
    marker = readonly / "README.txt"
    marker.write_text("readonly-final\n", encoding="utf-8")
    marker.chmod(0o644)
    readonly.chmod(0o555)
    grant_ids: list[str] = []
    pending_requests: list[str] = []
    live = ctx.token("live")
    try:
        await open_target(ctx, http, "live", LIVE)
        rw_request = await _create_request(
            http,
            live,
            readonly,
            access="rw",
            reason="rw must require writable final directory",
        )
        pending_requests.append(rw_request["request_id"])
        _, rw_error = await gatewayctl_error(
            ctx, "operator", ["data-approve", rw_request["request_id"]]
        )
        assert rw_error.get("code") == "data_source_unavailable", rw_error
        assert "writable" in str(rw_error.get("message", "")).lower(), rw_error

        _, grant_error = await gatewayctl_error(
            ctx,
            "operator",
            [
                "data-grant",
                "live",
                "--for-client",
                "live",
                "--path",
                str(readonly),
                "--read-write",
            ],
        )
        assert grant_error.get("code") == "data_source_unavailable", grant_error
        assert "writable" in str(grant_error.get("message", "")).lower(), grant_error

        ro = await _request_and_approve(
            ctx,
            http,
            "live",
            readonly,
            requested_access="ro",
            label="readonly-final-ro",
        )
        grant_ids.append(ro["grant_id"])
        assert ro["native_path"] == str(readonly)
        assert ro["access"] == "ro"

        ro_grant_payload = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-grant",
                "live",
                "--for-client",
                "live2",
                "--path",
                str(readonly),
                "--read-only",
                "--label",
                "readonly-final-ro",
            ],
        )
        ro_grant = _approval_summary(ro_grant_payload)
        grant_ids.append(ro_grant["grant_id"])
        assert ro_grant["native_path"] == str(readonly)
        assert ro_grant["access"] == "ro"
        assert ro_grant["handle"] == ro["handle"]
        assert ro_grant["grant_id"] != ro["grant_id"]
    finally:
        readonly.chmod(0o755)
        for rid in pending_requests:
            with contextlib.suppress(Exception):
                await http.request(
                    "POST",
                    f"/v1/data/requests/{rid}/cancel",
                    token=live,
                    json_body={"reason": "cleanup"},
                )
        await _revoke_safely(ctx, grant_ids)


async def test_conflicts_rejections_and_missing_source_startup(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    live2 = ctx.token("live2")
    grant_ids: list[str] = []
    jobs: list[str] = []
    pending_requests: list[str] = []
    try:
        # File source is rejected at approval time.
        file_request = await _create_request(
            http,
            live,
            data_tree.ordinary_file,
            access="ro",
            reason="file source must be rejected",
        )
        pending_requests.append(file_request["request_id"])
        _, file_error = await gatewayctl_error(
            ctx, "operator", ["data-approve", file_request["request_id"]]
        )
        assert file_error.get("code") == "data_source_not_directory", file_error

        # Protected/managed state path is rejected as a source.
        protected_path = str(ctx.storage / "live" / "state")
        protected_request = await _create_request(
            http,
            live,
            protected_path,
            access="ro",
            reason="protected state must be rejected",
        )
        pending_requests.append(protected_request["request_id"])
        _, protected_error = await gatewayctl_error(
            ctx, "operator", ["data-approve", protected_request["request_id"]]
        )
        assert protected_error.get("code") in {
            "data_source_protected",
            "data_source_invalid",
        }, protected_error

        # Unsafe path and root source are rejected before any approval.
        bad_paths = (
            str(data_tree.root) + "/../etc",
            "relative/path",
            "/",
        )
        for bad in bad_paths:
            response = await http.request(
                "POST",
                "/v1/data/requests",
                token=live,
                json_body={
                    "target": "live",
                    "path": bad,
                    "access": "ro",
                    "reason": "unsafe path",
                },
            )
            assert response.status >= 400, (bad, response.text)
            error = response.json()
            assert isinstance(error, dict)
            assert error.get("code"), error
            assert "message" in error and "correlation_id" in error

        # Workspace destination collision is rejected at approval/grant time.
        workspace_request = await _create_request(
            http,
            live,
            data_tree.output,
            access="ro",
            reason="workspace destination collision",
        )
        pending_requests.append(workspace_request["request_id"])
        _, workspace_error = await gatewayctl_error(
            ctx,
            "operator",
            [
                "data-approve",
                workspace_request["request_id"],
                "--mount-at",
                "/computemcp/workspace",
            ],
        )
        assert workspace_error.get("code") in {
            "mount_path_conflict",
            "data_source_protected",
            "data_source_invalid",
        }, workspace_error
        _, grant_collision = await gatewayctl_error(
            ctx,
            "operator",
            [
                "data-grant",
                "live",
                "--for-client",
                "live",
                "--path",
                str(data_tree.output),
                "--read-only",
                "--mount-at",
                "/computemcp/workspace",
            ],
        )
        assert grant_collision.get("code") in {
            "mount_path_conflict",
            "data_source_protected",
            "data_source_invalid",
        }, grant_collision

        # Unknown handle rejected before submission for both preview and start.
        fake_handle = "data_" + "f" * 16
        for endpoint, body in (
            (
                "preview",
                {
                    "queue": "cpu",
                    "environment": "ubuntu",
                    "data_handles": [fake_handle],
                },
            ),
            (
                "sbatch",
                {
                    "queue": "cpu",
                    "environment": "ubuntu",
                    "request_id": f"unknown-{uuid.uuid4().hex}",
                    "data_handles": [fake_handle],
                },
            ),
        ):
            response = await http.request(
                "POST",
                f"/v1/targets/live/{endpoint}",
                token=live,
                json_body=body,
            )
            assert response.status == 404, response.text
            assert response.json().get("code") == "data_not_found"

        # Foreign handle collapses to the same not-found response and CLI error.
        valid_grant = await _request_and_approve(
            ctx, http, "live", data_tree.input, requested_access="ro"
        )
        grant_ids.append(valid_grant["grant_id"])
        foreign_preview = await http.request(
            "POST",
            "/v1/targets/live/preview",
            token=live2,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu",
                "data_handles": [valid_grant["handle"]],
            },
        )
        assert foreign_preview.status == 404, foreign_preview.text
        assert foreign_preview.json().get("code") == "data_not_found"
        _, cli_foreign = await gatewayctl_error(
            ctx,
            "live2",
            [
                "target-sbatch",
                "live",
                "--queue",
                "cpu",
                "--environment",
                "ubuntu",
                "--data-handle",
                valid_grant["handle"],
                "--dry-run",
            ],
        )
        assert cli_foreign.get("code") == "data_not_found", cli_foreign
        jobs_before = require_ok(
            await http.request("GET", "/v1/jobs", token=ctx.token("operator")),
            "job list",
        )
        before_ids = {job["job_id"] for job in jobs_before.get("jobs", [])}

        # Missing source after approval fails without recreating the host dir.
        missing_dir = ctx.data_root / f"missing-{uuid.uuid4().hex[:10]}"
        missing_dir.mkdir(mode=0o777)
        (missing_dir / "file.txt").write_text("missing soon\n", encoding="utf-8")
        missing_grant = await _request_and_approve(
            ctx, http, "live", missing_dir, requested_access="ro"
        )
        grant_ids.append(missing_grant["grant_id"])
        shutil.rmtree(missing_dir)
        assert not missing_dir.exists()
        marker_path = (
            ctx.homes / "live" / "workspaces" / "shared"
            / f"missing-source-marker-{uuid.uuid4().hex}.txt"
        )
        command = (
            "printf 'should-not-run\\n' > "
            f"{shlex.quote(str(marker_path.name))}"
        )
        response, _ = await _submit_private(
            http,
            live,
            request_id=f"missing-{uuid.uuid4().hex}",
            data_handles=[missing_grant["handle"]],
            run_mode="headless",
            command=["/bin/sh", "-c", f"cd /computemcp/workspace && {command}"],
            cwd="/computemcp/workspace",
            workspace={"scope": "shared", "mode": "rw"},
        )
        if 200 <= response.status < 300:
            job_id = _job_id(response.json())
            jobs.append(job_id)
            terminal = await wait_job_terminal(http, live, job_id, timeout=240.0)
            assert terminal.get("state") == "terminal"
            ready = str(terminal.get("ready_state") or terminal.get("state"))
            assert ready != "ready"
        else:
            assert response.status >= 400, response.text
            assert response.json().get("code") in {
                "data_source_missing",
                "data_source_unavailable",
                "data_not_found",
            }, response.text
        assert not missing_dir.exists(), "empty host source directory was recreated"
        assert not marker_path.exists(), "user command ran despite missing source"
        jobs_after = require_ok(
            await http.request("GET", "/v1/jobs", token=ctx.token("operator")),
            "job list after",
        )
        if not jobs:
            assert {job["job_id"] for job in jobs_after.get("jobs", [])} == before_ids
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=ctx.token("operator")
                    )
        for request_id in pending_requests:
            with contextlib.suppress(Exception):
                await http.request(
                    "POST",
                    f"/v1/data/requests/{request_id}/cancel",
                    token=live,
                    json_body={"reason": "test cleanup"},
                )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Headless execution
# ---------------------------------------------------------------------------


async def test_headless_data_mount_workspace_and_exit_status(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        input_grant = await _request_and_approve(
            ctx, http, "live", data_tree.input, requested_access="ro"
        )
        grant_ids.append(input_grant["grant_id"])
        headless_grant = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.headless,
            requested_access="rw",
            approve_flags=("--read-write",),
        )
        grant_ids.append(headless_grant["grant_id"])
        handles = sorted([input_grant["handle"], headless_grant["handle"]])

        preview_with = require_ok(
            await http.request(
                "POST",
                "/v1/targets/live/preview",
                token=live,
                json_body={
                    "queue": "cpu",
                    "environment": "ubuntu",
                    "data_handles": handles,
                },
            ),
            "headless preview",
        )
        assert job_data_handles(preview_with) == handles
        assert len(job_data_mounts(preview_with)) == 2
        preview_without = require_ok(
            await http.request(
                "POST",
                "/v1/targets/live/preview",
                token=live,
                json_body={"queue": "cpu", "environment": "ubuntu"},
            ),
            "headless preview no handles",
        )
        assert job_data_mounts(preview_without) == []

        marker = f"headless-{uuid.uuid4().hex}"
        workspace_marker = f"workspace-headless-{uuid.uuid4().hex}.txt"
        job1, _ = await _submit_private_ok(
            http,
            live,
            data_handles=handles,
            run_mode="headless",
            command=["/bin/sh", str(data_tree.headless_script)],
            cwd=str(data_tree.headless),
            env={
                "CMCP_INPUT_FILE": str(data_tree.input_readme),
                "CMCP_HEADLESS_MARKER": marker,
                "CMCP_HEADLESS_WORKSPACE_FILE": f"/computemcp/workspace/{workspace_marker}",
            },
            workspace={"scope": "shared", "mode": "rw"},
        )
        jobs.append(job1)
        terminal1 = await wait_job_terminal(http, live, job1, timeout=300.0)
        assert terminal1.get("run_mode") == "headless"
        assert job_data_handles(terminal1) == handles
        assert len(job_data_mounts(terminal1)) == 2
        workspace_meta = terminal1.get("workspace") or {}
        assert workspace_meta.get("scope") == "shared"
        assert workspace_meta.get("mode") == "rw"
        logs1 = await job_logs(http, live, job1)
        assert logs1.get("available") is True, logs1
        assert f"headless-ok:{marker}" in str(logs1.get("stdout", ""))
        assert f"headless-err:{marker}" in str(logs1.get("stderr", ""))
        result1 = logs1.get("result") or {}
        assert result1.get("exit_code") == 0, result1
        result_file = data_tree.headless / "result.txt"
        assert result_file.is_file()
        text = result_file.read_text(encoding="utf-8")
        assert f"marker={marker}" in text
        assert f"input={INPUT_README.strip()}" in text
        assert f"cwd={data_tree.headless}" in text
        workspace_file = (
            ctx.homes / "live" / "workspaces" / "shared" / workspace_marker
        )
        assert workspace_file.read_text(encoding="utf-8").strip() == marker

        # Headless without handles: no implicit mount even though grants exist,
        # and a nonzero user exit status is reported faithfully.
        marker2 = f"headless-nodata-{uuid.uuid4().hex}"
        job2, _ = await _submit_private_ok(
            http,
            live,
            data_handles=[],
            run_mode="headless",
            command=[
                "/bin/sh",
                "-c",
                (
                    f"test ! -e {shlex.quote(str(data_tree.input_readme))} && "
                    f"echo no-data:{marker2} && echo err:{marker2} >&2 && exit 3"
                ),
            ],
            cwd="/computemcp/workspace",
            workspace={"scope": "shared", "mode": "rw"},
        )
        jobs.append(job2)
        terminal2 = await wait_job_terminal(http, live, job2, timeout=300.0)
        assert job_data_mounts(terminal2) == []
        logs2 = await job_logs(http, live, job2)
        assert logs2.get("available") is True, logs2
        assert f"no-data:{marker2}" in str(logs2.get("stdout", ""))
        assert f"err:{marker2}" in str(logs2.get("stderr", ""))
        result2 = logs2.get("result") or {}
        assert result2.get("exit_code") == 3, result2
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=ctx.token("operator")
                    )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Cancellation, denial, revocation and next-job behavior
# ---------------------------------------------------------------------------


async def test_cancellation_denial_revocation_running_and_next_job(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    operator = ctx.token("operator")
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        # Cancel a pending request.
        cancelled_req = await _create_request(
            http, live, data_tree.output, access="ro", reason="temporary request"
        )
        cancelled = require_ok(
            await http.request(
                "POST",
                f"/v1/data/requests/{cancelled_req['request_id']}/cancel",
                token=live,
                json_body={"reason": "No longer needed"},
            ),
            "cancel pending",
        )
        cancelled_obj = _request_obj(cancelled)
        assert cancelled_obj.get("state") == "cancelled"
        history_cancelled = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-requests",
                "--status",
                "cancelled",
                "--for-client",
                "live",
            ],
        )
        assert any(
            item.get("request_id") == cancelled_req["request_id"]
            for item in history_cancelled.get("items", [])
            if isinstance(item, dict)
        )

        # Deny another pending request.
        denied_req = await _create_request(
            http, live, data_tree.relocated, access="ro", reason="temporary"
        )
        denied = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-deny",
                denied_req["request_id"],
                "--reason",
                "Use the project dataset",
            ],
        )
        denied_obj = _request_obj(denied)
        assert denied_obj.get("state") == "denied"
        assert denied_obj.get("decision_reason") == "Use the project dataset"
        denied_detail = require_ok(
            await http.request(
                "GET",
                f"/v1/data/requests/{denied_req['request_id']}",
                token=live,
            ),
            "denied status",
        )
        assert _request_obj(denied_detail).get("state") == "denied"

        # Approved grant and running private job.
        approved = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.input,
            requested_access="ro",
            label="revocation-test",
        )
        grant_ids.append(approved["grant_id"])
        job, _ = await _submit_private_ok(
            http, live, data_handles=[approved["handle"]]
        )
        jobs.append(job)
        ready = await wait_job_ready(http, live, job, timeout=540.0)
        assert job_data_handles(ready) == [approved["handle"]]
        mountinfo_before = await _mountinfo(http, live, job)
        assert find_mountinfo(mountinfo_before, str(data_tree.input)) is not None

        # Revoke while running: affected IDs are reported separately and the
        # running job keeps its frozen mount until explicitly cancelled.
        revoked = await _revoke_cli(
            ctx, approved["grant_id"], reason="Campaign finished"
        )
        assert _grant_obj(revoked).get("state") == "revoked"
        affected = _affected_ids(revoked)
        assert set(affected) == {"queued", "in_flight", "running"}
        assert job in affected["running"] or job in affected["in_flight"], revoked
        still_reads = await _exec(
            http,
            live,
            job,
            f"cat {shlex.quote(str(data_tree.input_readme))}",
        )
        assert still_reads.get("exit_status") == 0, still_reads
        assert INPUT_README.strip() in still_reads["stdout"]
        mountinfo_after = await _mountinfo(http, live, job)
        assert find_mountinfo(mountinfo_after, str(data_tree.input)) is not None

        # New submission with the revoked handle fails before creating a job.
        before_jobs = require_ok(
            await http.request("GET", "/v1/jobs", token=operator), "jobs before"
        )
        before_ids = {item["job_id"] for item in before_jobs.get("jobs", [])}
        preview_denied = await http.request(
            "POST",
            "/v1/targets/live/preview",
            token=live,
            json_body={
                "queue": "cpu",
                "environment": "ubuntu",
                "data_handles": [approved["handle"]],
            },
        )
        assert preview_denied.status in (404, 409, 410), preview_denied.text
        assert preview_denied.json().get("code") in {
            "data_grant_revoked",
            "data_not_found",
        }
        submit_denied, _ = await _submit_private(
            http,
            live,
            data_handles=[approved["handle"]],
            request_id=f"revoked-{uuid.uuid4().hex}",
        )
        assert submit_denied.status in (404, 409, 410), submit_denied.text
        assert submit_denied.json().get("code") in {
            "data_grant_revoked",
            "data_not_found",
        }
        _, cli_denied = await gatewayctl_error(
            ctx,
            "live",
            [
                "target-sbatch",
                "live",
                "--queue",
                "cpu",
                "--environment",
                "ubuntu",
                "--data-handle",
                approved["handle"],
                "--dry-run",
            ],
        )
        assert cli_denied.get("code") in {
            "data_grant_revoked",
            "data_not_found",
        }
        after_jobs = require_ok(
            await http.request("GET", "/v1/jobs", token=operator), "jobs after"
        )
        assert {item["job_id"] for item in after_jobs.get("jobs", [])} == before_ids

        # Cancelling an approved request is a conflict, not a revocation.
        _, cancel_conflict = await gatewayctl_error(
            ctx,
            "operator",
            ["data-request-cancel", approved["request_id"]],
        )
        assert cancel_conflict.get("code") == "request_state_conflict"
        assert "revoke" in str(cancel_conflict.get("message", "")).lower()

        # The running job retains its frozen mount until explicit cancellation.
        await _cancel_and_wait(http, live, job, timeout=240.0)

        # The next job the agent starts after revocation: no mount, handled
        # correctly, and it cannot silently use the revoked grant.
        next_job, _ = await _submit_private_ok(http, live)
        jobs.append(next_job)
        next_ready = await wait_job_ready(http, live, next_job, timeout=540.0)
        assert job_data_handles(next_ready) == []
        assert job_data_mounts(next_ready) == []
        next_mountinfo = await _mountinfo(http, live, next_job)
        assert find_mountinfo(next_mountinfo, str(data_tree.input)) is None
        next_probe = await _exec(
            http,
            live,
            next_job,
            _absence_probe([data_tree.input, data_tree.input_readme]),
        )
        assert next_probe.get("exit_status") == 0, next_probe
        _assert_absent(
            next_probe["stdout"], [data_tree.input, data_tree.input_readme]
        )
        await _cancel_and_wait(http, live, next_job)

        assert all(
            item.get("grant_id") != approved["grant_id"]
            for item in await _list_resources(http, live, LIVE)
        )
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=operator
                    )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Queued revocation and deleted source before activation
# ---------------------------------------------------------------------------


async def test_queued_revocation_and_deleted_source_activation(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    operator = ctx.token("operator")
    jobs: list[str] = []
    grant_ids: list[str] = []
    deleted_dir: Path | None = None
    workspace_marker: Path | None = None
    try:
        await cancel_all_active_jobs(http, operator)
        # Hold the complete 2-CPU Slurm node so the data jobs stay queued.
        blocker, _ = await _submit_private_ok(
            http,
            live,
            overrides={"cpus-per-node": 2},
            request_id=f"blocker-{uuid.uuid4().hex}",
        )
        jobs.append(blocker)
        await wait_job_ready(http, live, blocker, timeout=540.0)

        # Queued job A: its grant is revoked before activation.
        output_grant = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.output,
            requested_access="rw",
            approve_flags=("--read-write",),
        )
        grant_ids.append(output_grant["grant_id"])
        marker_file = data_tree.output / f"activation-marker-{uuid.uuid4().hex}.txt"
        job_a, _ = await _submit_private_ok(
            http,
            live,
            request_id=f"queued-revoke-{uuid.uuid4().hex}",
            data_handles=[output_grant["handle"]],
            run_mode="headless",
            command=[
                "/bin/sh",
                "-c",
                f"printf 'user-command-ran\\n' > {shlex.quote(str(marker_file))}",
            ],
            cwd=str(data_tree.output),
        )
        jobs.append(job_a)
        status_a = await job_status(http, live, job_a)
        assert status_a.get("state") != "ready", status_a
        assert not marker_file.exists()
        revoked = await _revoke_cli(
            ctx, output_grant["grant_id"], reason="revoked while queued"
        )
        affected = _affected_ids(revoked)
        assert set(affected) == {"queued", "in_flight", "running"}
        assert job_a in affected["queued"], revoked
        assert not marker_file.exists()

        # Queued job B: source directory exists at approval/submission, then is
        # deleted while the job waits for capacity.
        deleted_dir = ctx.data_root / f"deleted-source-{uuid.uuid4().hex[:10]}"
        deleted_dir.mkdir(mode=0o777)
        (deleted_dir / "readme.txt").write_text("deleted soon\n", encoding="utf-8")
        deleted_grant = await _request_and_approve(
            ctx,
            http,
            "live",
            deleted_dir,
            requested_access="ro",
        )
        grant_ids.append(deleted_grant["grant_id"])
        workspace_marker = (
            ctx.homes / "live" / "workspaces" / "shared"
            / f"deleted-source-marker-{uuid.uuid4().hex}.txt"
        )
        job_b, _ = await _submit_private_ok(
            http,
            live,
            request_id=f"queued-deleted-{uuid.uuid4().hex}",
            data_handles=[deleted_grant["handle"]],
            run_mode="headless",
            command=[
                "/bin/sh",
                "-c",
                (
                    "printf 'user-command-ran\\n' > "
                    f"{shlex.quote('/computemcp/workspace/' + workspace_marker.name)}"
                ),
            ],
            cwd="/computemcp/workspace",
            workspace={"scope": "shared", "mode": "rw"},
        )
        jobs.append(job_b)
        status_b = await job_status(http, live, job_b)
        assert status_b.get("state") != "ready", status_b
        shutil.rmtree(deleted_dir)
        assert not deleted_dir.exists()

        # Release capacity: both queued data jobs must fail closed before user
        # code runs, and the deleted source must not be recreated empty.
        await _cancel_and_wait(http, live, blocker, timeout=240.0)
        terminal_a, terminal_b = await asyncio.gather(
            wait_job_terminal(http, live, job_a, timeout=300.0),
            wait_job_terminal(http, live, job_b, timeout=300.0),
        )
        assert terminal_a.get("state") == "terminal"
        assert terminal_b.get("state") == "terminal"
        assert str(terminal_a.get("ready_state") or terminal_a.get("state")) != "ready"
        assert str(terminal_b.get("ready_state") or terminal_b.get("state")) != "ready"
        assert not marker_file.exists(), "revoked queued job ran user code"
        assert not workspace_marker.exists(), "deleted-source job ran user code"
        assert not deleted_dir.exists(), "deleted source directory was recreated"
        logs_a = await job_logs(http, live, job_a)
        logs_b = await job_logs(http, live, job_b)
        assert logs_a.get("available") is True, logs_a
        assert logs_b.get("available") is True, logs_b
        text_a = "\n".join(
            str(logs_a.get(key, "")) for key in ("stdout", "stderr")
        )
        text_b = "\n".join(
            str(logs_b.get(key, "")) for key in ("stdout", "stderr")
        )
        assert "data activation gate failed [data_activation_denied]" in text_a, text_a
        assert "activation denied: data_grant_revoked" in text_a, text_a
        assert "data activation gate failed [data_source_missing]" in text_b, text_b
        assert str(deleted_dir) in text_b, text_b
        assert not marker_file.exists(), "revoked queued job ran user code"
        assert not workspace_marker.exists(), "deleted-source job ran user code"
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=operator
                    )
        if deleted_dir is not None and deleted_dir.exists():
            with contextlib.suppress(Exception):
                shutil.rmtree(deleted_dir)
        if workspace_marker is not None and workspace_marker.exists():
            with contextlib.suppress(Exception):
                workspace_marker.unlink()
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Shared jobs: audience, reuse, late access change and revocation
# ---------------------------------------------------------------------------


async def test_shared_data_audience_reuse_late_change_and_revocation(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    live2 = ctx.token("live2")
    late = ctx.token("late")
    operator = ctx.token("operator")
    shared_job: str | None = None
    session_id: str | None = None
    live_session_id: str | None = None
    original_config: str | None = None
    grant_ids: list[str] = []
    try:
        await cancel_all_active_jobs(http, operator)
        live_input = await _request_and_approve(
            ctx, http, "live", data_tree.input, requested_access="ro"
        )
        live_output = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.output,
            requested_access="rw",
            approve_flags=("--read-write",),
        )
        live2_input = await _request_and_approve(
            ctx, http, "live2", data_tree.input, requested_access="ro"
        )
        live2_output = await _request_and_approve(
            ctx,
            http,
            "live2",
            data_tree.output,
            requested_access="rw",
            approve_flags=("--read-write",),
        )
        grant_ids.extend(
            [
                live_input["grant_id"],
                live_output["grant_id"],
                live2_input["grant_id"],
                live2_output["grant_id"],
            ]
        )
        # The same physical directory is deduplicated to one resource handle,
        # while each participant has a distinct caller-specific grant ID.
        assert live_input["handle"] == live2_input["handle"]
        assert live_output["handle"] == live2_output["handle"]
        assert live_input["grant_id"] != live2_input["grant_id"]
        assert live_output["grant_id"] != live2_output["grant_id"]
        handles = sorted([live_input["handle"], live_output["handle"]])

        # Start the shared job through the real MCP job surface.
        mcp_client = GatewayClient(ctx.base_url, live)
        mcp_server = build_server(mcp_client)
        try:
            shared_payload = await _mcp_call(
                mcp_server,
                "computeMCP_job_start",
                {
                    "target": "live",
                    "kind": "shared",
                    "data_handles": handles,
                },
            )
        finally:
            await mcp_client.close()
        shared_job = _job_id(shared_payload)
        ready = await wait_job_ready(http, live, shared_job, timeout=540.0)
        assert ready.get("kind") == "shared"
        mounts = {item.get("handle"): item for item in job_data_mounts(ready)}
        assert set(mounts) == set(handles), mounts
        assert mounts[live_input["handle"]].get("access") == "ro"
        assert mounts[live_output["handle"]].get("access") == "rw"
        assert mounts[live_input["handle"]].get("grant_id") == live_input["grant_id"]
        assert mounts[live_output["handle"]].get("grant_id") == live_output["grant_id"]
        assert mounts[live_input["handle"]].get("grant_id") != live2_input["grant_id"]
        assert mounts[live_output["handle"]].get("grant_id") != live2_output["grant_id"]
        slurm_id = ready.get("slurm_job_id")
        assert slurm_id is not None

        # Real gatewayctl target-shared dry-run and identical-selection reuse.
        shared_preview = await gatewayctl_ok(
            ctx,
            "live2",
            [
                "target-shared",
                "live",
                "--data-handle",
                live2_output["handle"],
                "--data-handle",
                live2_input["handle"],
                "--dry-run",
            ],
        )
        assert job_data_handles(shared_preview) == handles
        preview_mounts = {
            item.get("handle"): item for item in job_data_mounts(shared_preview)
        }
        assert preview_mounts[live_input["handle"]].get("access") == "ro"
        assert preview_mounts[live_output["handle"]].get("access") == "rw"
        assert (
            preview_mounts[live_input["handle"]].get("grant_id")
            == live2_input["grant_id"]
        )
        assert (
            preview_mounts[live_output["handle"]].get("grant_id")
            == live2_output["grant_id"]
        )
        assert (
            preview_mounts[live_input["handle"]].get("grant_id")
            != live_input["grant_id"]
        )
        assert (
            preview_mounts[live_output["handle"]].get("grant_id")
            != live_output["grant_id"]
        )

        # The other participant previewing the identical selection also sees
        # only their own grant identity, never live2's.
        live_shared_preview = await gatewayctl_ok(
            ctx,
            "live",
            [
                "target-shared",
                "live",
                "--data-handle",
                live_input["handle"],
                "--data-handle",
                live_output["handle"],
                "--dry-run",
            ],
        )
        assert job_data_handles(live_shared_preview) == handles
        live_preview_mounts = {
            item.get("handle"): item
            for item in job_data_mounts(live_shared_preview)
        }
        assert (
            live_preview_mounts[live_input["handle"]].get("grant_id")
            == live_input["grant_id"]
        )
        assert (
            live_preview_mounts[live_output["handle"]].get("grant_id")
            == live_output["grant_id"]
        )
        assert (
            live_preview_mounts[live_input["handle"]].get("grant_id")
            != live2_input["grant_id"]
        )
        assert (
            live_preview_mounts[live_output["handle"]].get("grant_id")
            != live2_output["grant_id"]
        )

        reused = await gatewayctl_ok(
            ctx,
            "live2",
            [
                "target-shared",
                "live",
                "--data-handle",
                live2_input["handle"],
                "--data-handle",
                live2_output["handle"],
            ],
        )
        reused_job = reused.get("job_id") or (
            reused.get("job", {}).get("job_id") if isinstance(reused.get("job"), dict) else None
        )
        assert reused_job == shared_job, reused
        reused_job_body = (
            reused.get("job") if isinstance(reused.get("job"), dict) else {}
        )
        reused_mounts = {
            item.get("handle"): item
            for item in job_data_mounts(reused_job_body)
        }
        assert set(reused_mounts) == set(handles), reused
        assert (
            reused_mounts[live2_input["handle"]].get("grant_id")
            == live2_input["grant_id"]
        )
        assert (
            reused_mounts[live2_output["handle"]].get("grant_id")
            == live2_output["grant_id"]
        )
        assert (
            reused_mounts[live2_input["handle"]].get("grant_id")
            != live_input["grant_id"]
        )

        # Empty or different selection returns shared_profile_conflict and does
        # not replace the running shared container.
        _, empty_conflict = await gatewayctl_error(
            ctx, "live2", ["target-shared", "live"]
        )
        assert empty_conflict.get("code") == "shared_profile_conflict", empty_conflict
        _, partial_conflict = await gatewayctl_error(
            ctx,
            "live2",
            [
                "target-shared",
                "live",
                "--data-handle",
                live2_input["handle"],
            ],
        )
        assert partial_conflict.get("code") == "shared_profile_conflict", partial_conflict
        unchanged = await job_status(http, live, shared_job)
        assert unchanged.get("slurm_job_id") == slurm_id
        assert unchanged.get("state") == "ready"

        # Caller-appropriate grant IDs and access from two agents.
        live2_status = await job_status(http, live2, shared_job)
        live2_mounts = {
            item.get("handle"): item for item in job_data_mounts(live2_status)
        }
        assert set(live2_mounts) == set(handles)
        assert (
            live2_mounts[live_input["handle"]].get("grant_id")
            == live2_input["grant_id"]
        )
        assert (
            live2_mounts[live_output["handle"]].get("grant_id")
            == live2_output["grant_id"]
        )
        assert (
            live2_mounts[live_input["handle"]].get("grant_id")
            != live_input["grant_id"]
        )
        assert (
            live2_mounts[live_output["handle"]].get("grant_id")
            != live_output["grant_id"]
        )
        live_read = await exec_in_job(
            http,
            live,
            shared_job,
            f"cat {shlex.quote(str(data_tree.input_readme))}",
        )
        assert live_read.get("exit_status") == 0, live_read
        assert INPUT_README.strip() in live_read["stdout"]
        live2_read = await exec_in_job(
            http,
            live2,
            shared_job,
            f"cat {shlex.quote(str(data_tree.input_readme))}",
        )
        assert live2_read.get("exit_status") == 0, live2_read
        write_name = f"shared-{uuid.uuid4().hex}.txt"
        live2_write = await exec_in_job(
            http,
            live2,
            shared_job,
            f"printf 'shared-ok\\n' > {shlex.quote(str(data_tree.output / write_name))}",
        )
        assert live2_write.get("exit_status") == 0, live2_write
        live_read_out = await exec_in_job(
            http,
            live,
            shared_job,
            f"cat {shlex.quote(str(data_tree.output / write_name))}",
        )
        assert live_read_out.get("exit_status") == 0, live_read_out
        assert live_read_out["stdout"].strip() == "shared-ok"
        assert (data_tree.output / write_name).read_text(encoding="utf-8") == "shared-ok\n"

        # After explicit selection/attach, jobless operations are allowed for
        # the attached clients (live and live2).
        jobless_ok = await exec_in_target(
            http,
            live2,
            "live",
            f"cat {shlex.quote(str(data_tree.input_readme))}",
        )
        assert jobless_ok.get("exit_status") == 0, jobless_ok
        assert INPUT_README.strip() in jobless_ok["stdout"]

        # Enable shared-use for the late client via config edit + reload.
        original_config = ctx.config_file.read_text(encoding="utf-8")
        await _enable_late_shared_use(ctx, http)
        # The late client has no data grants: any path to the data-mounted
        # shared deployment, including jobless operations, must be denied.
        # Current gateway contract: every shared data access path
        # (gateway_data.check_shared_data_access) fails closed with
        # shared_data_access_conflict when the caller lacks the required grant
        # or the live audience differs from the frozen plan audience.
        late_exec = await http.request(
            "POST",
            "/v1/exec",
            token=late,
            json_body={"target": "live", "command": "id"},
        )
        assert late_exec.status == 409, late_exec.text
        assert late_exec.json().get("code") == "shared_data_access_conflict", late_exec.text
        late_explicit = await http.request(
            "POST",
            "/v1/exec",
            token=late,
            json_body={"target": "live", "job_id": shared_job, "command": "id"},
        )
        assert late_explicit.status == 409, late_explicit.text
        assert (
            late_explicit.json().get("code") == "shared_data_access_conflict"
        ), late_explicit.text
        # Shared submit/reuse wraps the same authorization conflict as
        # shared_profile_conflict with reason data_access_conflict when an
        # active shared deployment exists (_target_shared_managed).
        _, late_conflict = await gatewayctl_error(
            ctx,
            "late",
            [
                "target-shared",
                "live",
                "--data-handle",
                live_input["handle"],
                "--data-handle",
                live_output["handle"],
            ],
        )
        assert late_conflict.get("code") == "shared_profile_conflict", late_conflict
        assert late_conflict.get("reason") == "data_access_conflict", late_conflict
        # The running shared container was not replaced by the late request.
        still_same = await job_status(http, operator, shared_job)
        assert still_same.get("slurm_job_id") == slurm_id
        assert still_same.get("state") == "ready"

        # Restore the original audience so the two granted clients are again
        # eligible for the frozen shared deployment before revocation.
        await _restore_config_and_reload(ctx, original_config)
        original_config = None
        jobless_again = await exec_in_target(
            http,
            live2,
            "live",
            f"cat {shlex.quote(str(data_tree.input_readme))}",
        )
        assert jobless_again.get("exit_status") == 0, jobless_again

        # Open gateway-managed sessions for both attached clients before
        # revoking live2's grant.
        session = await http.request(
            "POST",
            "/v1/sessions",
            token=live2,
            json_body={
                "target": "live",
                "job_id": shared_job,
                "columns": 100,
                "rows": 30,
                "cwd": "/home/ubuntu",
            },
        )
        session_body = require_ok(session, "live2 shared session create")
        session_id = session_body.get("session_id")
        assert isinstance(session_id, str), session.text
        live_session = await http.request(
            "POST",
            "/v1/sessions",
            token=live,
            json_body={
                "target": "live",
                "job_id": shared_job,
                "columns": 100,
                "rows": 30,
                "cwd": "/home/ubuntu",
            },
        )
        live_session_body = require_ok(live_session, "live shared session create")
        live_session_id = live_session_body.get("session_id")
        assert isinstance(live_session_id, str), live_session.text

        # Revoke live2's input grant: its gateway-managed session is closed,
        # and all shared data paths for both attached clients are denied with
        # the documented authorization conflict; no session remains usable.
        revoked = await _revoke_cli(
            ctx, live2_input["grant_id"], reason="shared audience revocation"
        )
        assert _grant_obj(revoked).get("state") == "revoked"
        assert revoked.get("closed_shared_sessions") == 1, revoked
        live2_denied = await http.request(
            "POST",
            "/v1/exec",
            token=live2,
            json_body={"target": "live", "job_id": shared_job, "command": "id"},
        )
        assert live2_denied.status == 409, live2_denied.text
        assert (
            live2_denied.json().get("code") == "shared_data_access_conflict"
        ), live2_denied.text
        live2_jobless = await http.request(
            "POST",
            "/v1/exec",
            token=live2,
            json_body={"target": "live", "command": "id"},
        )
        assert live2_jobless.status == 409, live2_jobless.text
        assert (
            live2_jobless.json().get("code") == "shared_data_access_conflict"
        ), live2_jobless.text
        _, live2_denied_rel = await gatewayctl_error(
            ctx,
            "live2",
            [
                "target-shared",
                "live",
                "--data-handle",
                live2_input["handle"],
                "--data-handle",
                live2_output["handle"],
            ],
        )
        assert live2_denied_rel.get("code") == "shared_profile_conflict", live2_denied_rel
        assert live2_denied_rel.get("reason") == "data_access_conflict", live2_denied_rel

        # The revoked client's session was detached and is gone: every session
        # operation returns the documented 404 unknown-session response and
        # the session no longer appears in its owner's session list.
        session_state = await http.request(
            "GET",
            f"/v1/sessions/{session_id}",
            token=live2,
            params={"job_id": shared_job},
        )
        assert session_state.status == 404, session_state.text
        assert "unknown session" in session_state.text.lower(), session_state.text
        for method, path, body in (
            ("POST", f"/v1/sessions/{session_id}/write", {"data": "true\n", "job_id": shared_job}),
            ("POST", f"/v1/sessions/{session_id}/read", {"job_id": shared_job, "max_bytes": 1024, "wait": 0.0}),
        ):
            response = await http.request(
                method, path, token=live2, json_body=body
            )
            assert response.status == 404, response.text
            assert "unknown session" in response.text.lower(), response.text
        owner_sessions = require_ok(
            await http.request(
                "GET",
                "/v1/sessions",
                token=live2,
                params={"job_id": shared_job},
            ),
            "live2 sessions after close",
        )
        assert all(
            item.get("session_id") != session_id
            for item in owner_sessions.get("sessions", [])
        ), owner_sessions

        # The surviving live session is denied on every access path because
        # the shared plan no longer rechecks cleanly after live2's revocation.
        live_session_state = await http.request(
            "GET",
            f"/v1/sessions/{live_session_id}",
            token=live,
            params={"job_id": shared_job},
        )
        assert live_session_state.status == 409, live_session_state.text
        assert (
            live_session_state.json().get("code") == "shared_data_access_conflict"
        ), live_session_state.text
        live_session_write = await http.request(
            "POST",
            f"/v1/sessions/{live_session_id}/write",
            token=live,
            json_body={"data": "true\n", "job_id": shared_job},
        )
        assert live_session_write.status == 409, live_session_write.text
        assert (
            live_session_write.json().get("code") == "shared_data_access_conflict"
        ), live_session_write.text
        live_session_read = await http.request(
            "POST",
            f"/v1/sessions/{live_session_id}/read",
            token=live,
            json_body={"job_id": shared_job, "max_bytes": 1024, "wait": 0.0},
        )
        assert live_session_read.status == 409, live_session_read.text
        assert (
            live_session_read.json().get("code") == "shared_data_access_conflict"
        ), live_session_read.text

        # Revocation never auto-cancels the shared container; explicit
        # operator cancellation remains required.
        still_running = await job_status(http, operator, shared_job)
        assert still_running.get("state") == "ready", still_running
        assert still_running.get("slurm_job_id") == slurm_id
    finally:
        if session_id is not None or live_session_id is not None:
            for cleanup_session_id in (session_id, live_session_id):
                if cleanup_session_id is None:
                    continue
                with contextlib.suppress(Exception):
                    await http.request(
                        "DELETE",
                        f"/v1/sessions/{cleanup_session_id}",
                        token=operator,
                        params={"job_id": shared_job},
                    )
        if original_config is not None:
            with contextlib.suppress(Exception):
                await _restore_config_and_reload(ctx, original_config)
        if shared_job is not None:
            with contextlib.suppress(Exception):
                await cancel_job(http, operator, shared_job)
            with contextlib.suppress(Exception):
                await wait_job_terminal(http, operator, shared_job, timeout=240.0)
        await _revoke_safely(ctx, grant_ids)
        with contextlib.suppress(Exception):
            await cancel_all_active_jobs(http, operator)


# ---------------------------------------------------------------------------
# Gateway restart: grants, frozen selection, no duplicate submission/reattach
# ---------------------------------------------------------------------------


async def test_restart_gateway_preserves_grants_frozen_mounts_and_queued_job(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    operator = ctx.token("operator")
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        await cancel_all_active_jobs(http, operator)
        input_grant = await _request_and_approve(
            ctx, http, "live", data_tree.input, requested_access="ro"
        )
        grant_ids.append(input_grant["grant_id"])
        job, _ = await _submit_private_ok(
            http,
            live,
            data_handles=[input_grant["handle"]],
            request_id=f"restart-run-{uuid.uuid4().hex}",
        )
        jobs.append(job)
        before = await wait_job_ready(http, live, job, timeout=540.0)
        slurm_id = before.get("slurm_job_id")
        handles_before = job_data_handles(before)
        mounts_before = job_data_mounts(before)
        assert handles_before == [input_grant["handle"]]
        assert len(mounts_before) == 1
        mountinfo_before = await _mountinfo(http, live, job)

        # Approve a second grant while the job runs; reattach must not add it.
        output_grant = await _request_and_approve(
            ctx, http, "live", data_tree.output, requested_access="ro"
        )
        grant_ids.append(output_grant["grant_id"])

        await http.close()
        await restart_gateway(ctx)
        await http.start()

        listed_grants = await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-grants",
                "--status",
                "active",
                "--target",
                "live",
                "--for-client",
                "live",
            ],
        )
        grant_ids_seen = {
            _grant_obj(item).get("grant_id")
            for item in listed_grants.get("items", [])
            if isinstance(item, dict)
        }
        assert input_grant["grant_id"] in grant_ids_seen
        resources_after = await _list_resources(http, live, LIVE)
        resource = next(
            (
                item
                for item in resources_after
                if item.get("handle") == input_grant["handle"]
            ),
            None,
        )
        assert resource is not None and resource.get("access") == "ro"

        after = await job_status(http, live, job)
        assert after.get("job_id") == job
        assert after.get("state") == "ready", after
        assert after.get("slurm_job_id") == slurm_id
        assert job_data_handles(after) == handles_before
        assert _normalize_mounts(job_data_mounts(after)) == _normalize_mounts(
            mounts_before
        )
        jobs_listed = require_ok(
            await http.request("GET", "/v1/jobs", token=operator),
            "job list after restart",
        )
        matching = [item for item in jobs_listed.get("jobs", []) if item.get("job_id") == job]
        assert len(matching) == 1, jobs_listed

        # Detach and reattach the existing container: same frozen data mounts,
        # no new mount for the grant approved during the restart window.
        detached = require_ok(
            await http.request(
                "POST", f"/v1/jobs/{job}/detach", token=live, json_body={}
            ),
            "detach after restart",
        )
        assert detached.get("detached") is True
        reattach_probe = await _exec(
            http,
            live,
            job,
            f"cat {shlex.quote(str(data_tree.input_readme))}",
        )
        assert reattach_probe.get("exit_status") == 0, reattach_probe
        assert INPUT_README.strip() in reattach_probe["stdout"]
        mountinfo_after = await _mountinfo(http, live, job)
        entry_in = find_mountinfo(mountinfo_after, str(data_tree.input))
        assert entry_in is not None and mountinfo_is_readonly(entry_in)
        assert find_mountinfo(mountinfo_after, str(data_tree.output)) is None
        assert find_mountinfo(mountinfo_before, str(data_tree.input)) is not None
        status_after_reattach = await job_status(http, live, job)
        assert status_after_reattach.get("detached") is False
        assert status_after_reattach.get("slurm_job_id") == slurm_id
        if "container_name" in before and "container_name" in status_after_reattach:
            assert status_after_reattach["container_name"] == before["container_name"]
        await _cancel_and_wait(http, live, job)

        # Queued job across restart: hold the node, submit, restart, release.
        blocker, _ = await _submit_private_ok(
            http,
            live,
            overrides={"cpus-per-node": 2},
            request_id=f"restart-blocker-{uuid.uuid4().hex}",
        )
        jobs.append(blocker)
        await wait_job_ready(http, live, blocker, timeout=540.0)
        queued_req_id = f"restart-queued-{uuid.uuid4().hex}"
        queued_job, queued_body = await _submit_private_ok(
            http,
            live,
            data_handles=[input_grant["handle"]],
            request_id=queued_req_id,
        )
        jobs.append(queued_job)
        queued_before = await job_status(http, live, queued_job)
        assert queued_before.get("state") != "ready", queued_before
        queued_handles = job_data_handles(queued_before)
        queued_mounts = job_data_mounts(queued_before)
        assert queued_handles == [input_grant["handle"]]

        await http.close()
        await restart_gateway(ctx)
        await http.start()

        queued_after = await job_status(http, live, queued_job)
        assert queued_after.get("job_id") == queued_job
        assert queued_after.get("state") != "terminal", queued_after
        assert job_data_handles(queued_after) == queued_handles
        if queued_mounts:
            assert _normalize_mounts(job_data_mounts(queued_after)) == _normalize_mounts(
                queued_mounts
            )
        replay = await http.request(
            "POST",
            "/v1/targets/live/sbatch",
            token=live,
            json_body=queued_body,
            timeout=560.0,
        )
        replay_job = _job_id(require_ok(replay, "queued replay after restart"))
        assert replay_job == queued_job
        jobs_listed2 = require_ok(
            await http.request("GET", "/v1/jobs", token=operator),
            "job list after second restart",
        )
        with_request_id = [
            item
            for item in jobs_listed2.get("jobs", [])
            if item.get("request_id") == queued_req_id
            or item.get("job_id") == queued_job
        ]
        assert len(with_request_id) == 1, with_request_id

        await _cancel_and_wait(http, live, blocker, timeout=240.0)
        queued_ready = await wait_job_ready(http, live, queued_job, timeout=300.0)
        assert queued_ready.get("state") == "ready", queued_ready
        assert job_data_handles(queued_ready) == [input_grant["handle"]]
        queued_mountinfo = await _mountinfo(http, live, queued_job)
        assert find_mountinfo(queued_mountinfo, str(data_tree.input)) is not None
        await _cancel_and_wait(http, live, queued_job)
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=operator
                    )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# CLI/MCP parity, preset alias and direct job transport
# ---------------------------------------------------------------------------


async def test_cli_mcp_parity_preset_alias_and_direct_transport(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    live2 = ctx.token("live2")
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        input_grant = await _request_and_approve(
            ctx, http, "live2", data_tree.input, requested_access="ro"
        )
        output_grant = await _request_and_approve(
            ctx,
            http,
            "live2",
            data_tree.output,
            requested_access="rw",
            approve_flags=("--read-write",),
        )
        grant_ids.extend([input_grant["grant_id"], output_grant["grant_id"]])
        handles = sorted([input_grant["handle"], output_grant["handle"]])

        cli_preview = await gatewayctl_ok(
            ctx,
            "live2",
            [
                "target-sbatch",
                "live",
                "--queue",
                "cpu",
                "--environment",
                "ubuntu",
                "--data-handle",
                output_grant["handle"],
                "--data-handle",
                input_grant["handle"],
                "--dry-run",
            ],
        )
        assert job_data_handles(cli_preview) == handles
        cli_mounts = _normalize_mounts(job_data_mounts(cli_preview))
        assert len(cli_mounts) == 2, cli_preview
        access_by_handle = {
            item.get("handle"): item.get("access") for item in cli_mounts
        }
        assert access_by_handle == {
            input_grant["handle"]: "ro",
            output_grant["handle"]: "rw",
        }

        client = GatewayClient(ctx.base_url, live2)
        server = build_server(client)
        try:
            mcp_preview = await _mcp_call(
                server,
                "computeMCP_job_preview",
                {
                    "target": "live",
                    "kind": "private",
                    "queue": "cpu",
                    "environment": "ubuntu",
                    "data_handles": [output_grant["handle"], input_grant["handle"]],
                },
            )
            assert job_data_handles(mcp_preview) == handles
            assert _normalize_mounts(job_data_mounts(mcp_preview)) == cli_mounts

            alias_preview_cli = await gatewayctl_ok(
                ctx,
                "live2",
                [
                    "target-sbatch",
                    "live-private",
                    "--data-handle",
                    input_grant["handle"],
                    "--data-handle",
                    output_grant["handle"],
                    "--dry-run",
                ],
            )
            assert job_data_handles(alias_preview_cli) == handles
            assert _normalize_mounts(job_data_mounts(alias_preview_cli)) == cli_mounts
            alias_preview_mcp = await _mcp_call(
                server,
                "computeMCP_job_preview",
                {
                    "target": "live-private",
                    "kind": "private",
                    "data_handles": handles,
                },
            )
            assert job_data_handles(alias_preview_mcp) == handles
            assert _normalize_mounts(job_data_mounts(alias_preview_mcp)) == cli_mounts
        finally:
            await client.close()

        # Preset alias private start via real gatewayctl with handles.
        alias_submit = await gatewayctl_ok(
            ctx,
            "live2",
            [
                "target-sbatch",
                "live-private",
                "--data-handle",
                input_grant["handle"],
                "--request-id",
                f"alias-{uuid.uuid4().hex}",
            ],
            timeout=560.0,
        )
        alias_job = _job_id(alias_submit)
        jobs.append(alias_job)
        alias_ready = await wait_job_ready(http, live2, alias_job, timeout=540.0)
        assert job_data_handles(alias_ready) == [input_grant["handle"]]
        alias_mounts = job_data_mounts(alias_ready)
        assert len(alias_mounts) == 1
        assert alias_mounts[0].get("mount_path") == str(data_tree.input)
        assert alias_mounts[0].get("access") == "ro"
        if alias_ready.get("preset") is not None:
            assert alias_ready.get("preset") == "live-private"
        alias_probe = await _exec(
            http,
            live2,
            alias_job,
            f"cat {shlex.quote(str(data_tree.input_readme))}",
        )
        assert alias_probe.get("exit_status") == 0, alias_probe
        assert INPUT_README.strip() in alias_probe["stdout"]
        await _cancel_and_wait(http, live2, alias_job)

        # Direct job transport target carries the same mount metadata.
        await open_target(ctx, http, "live", LIVE_DIRECT)
        direct_grant = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.input,
            requested_access="ro",
            target=LIVE_DIRECT,
        )
        grant_ids.append(direct_grant["grant_id"])
        direct_job, _ = await _submit_private_ok(
            http,
            live,
            target=LIVE_DIRECT,
            data_handles=[direct_grant["handle"]],
            request_id=f"direct-{uuid.uuid4().hex}",
        )
        jobs.append(direct_job)
        direct_ready = await wait_job_ready(http, live, direct_job, timeout=540.0)
        assert job_data_handles(direct_ready) == [direct_grant["handle"]]
        direct_mounts = job_data_mounts(direct_ready)
        assert len(direct_mounts) == 1
        assert direct_mounts[0].get("native_path") == str(data_tree.input)
        assert direct_mounts[0].get("access") == "ro"
        direct_probe = await _exec(
            http,
            live,
            direct_job,
            f"cat {shlex.quote(str(data_tree.input_readme))}",
            target=LIVE_DIRECT,
        )
        assert direct_probe.get("exit_status") == 0, direct_probe
        assert INPUT_README.strip() in direct_probe["stdout"]
        direct_mountinfo = await _mountinfo(
            http, live, direct_job, target=LIVE_DIRECT
        )
        direct_entry = find_mountinfo(direct_mountinfo, str(data_tree.input))
        assert direct_entry is not None and mountinfo_is_readonly(direct_entry)
        await _cancel_and_wait(http, live, direct_job)
    finally:
        operator = ctx.token("operator")
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, operator, job_id)
                if status.get("state") != "terminal":
                    with contextlib.suppress(Exception):
                        await _cancel_and_wait(
                            http,
                            operator,
                            job_id,
                            cancel_token=operator,
                        )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Root mode coverage (clean SIF on Apptainer; explicit rejection on Docker)
# ---------------------------------------------------------------------------


async def test_clean_root_mode_data_mount(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
    environments = (
        config.get("targets", {})
        .get("live", {})
        .get("queues", {})
        .get("cpu", {})
        .get("environments", {})
    )
    jobs: list[str] = []
    grant_ids: list[str] = []
    try:
        if ctx.runtime == "apptainer":
            assert "ubuntu-clean" in environments, environments
            assert environments["ubuntu-clean"].get("root_mode") == "clean"
            input_grant = await _request_and_approve(
                ctx, http, "live", data_tree.input, requested_access="ro"
            )
            output_grant = await _request_and_approve(
                ctx,
                http,
                "live",
                data_tree.output,
                requested_access="rw",
                approve_flags=("--read-write",),
            )
            grant_ids.extend([input_grant["grant_id"], output_grant["grant_id"]])
            job, _ = await _submit_private_ok(
                http,
                live,
                environment="ubuntu-clean",
                data_handles=[input_grant["handle"], output_grant["handle"]],
                request_id=f"clean-{uuid.uuid4().hex}",
            )
            jobs.append(job)
            ready = await wait_job_ready(http, live, job, timeout=540.0)
            assert ready.get("environment") == "ubuntu-clean"
            if ready.get("root_mode") is not None:
                assert ready.get("root_mode") == "clean"
            mounts = {item.get("handle"): item for item in job_data_mounts(ready)}
            assert mounts[input_grant["handle"]].get("access") == "ro"
            assert mounts[output_grant["handle"]].get("access") == "rw"
            read = await _exec(
                http,
                live,
                job,
                f"cat {shlex.quote(str(data_tree.input_readme))}",
            )
            assert read.get("exit_status") == 0, read
            assert INPUT_README.strip() in read["stdout"]
            write_ro = await _exec(
                http,
                live,
                job,
                (
                    "set +e\n"
                    f"echo x > {shlex.quote(str(data_tree.input / 'clean-new.txt'))}; "
                    "echo create=$?\n"
                    f"echo x >> {shlex.quote(str(data_tree.input_readme))}; "
                    "echo append=$?\n"
                ),
            )
            assert write_ro.get("exit_status") == 0, write_ro
            assert "create=1" in write_ro["stdout"] or "create=2" in write_ro["stdout"]
            assert "append=1" in write_ro["stdout"] or "append=2" in write_ro["stdout"]
            assert not (data_tree.input / "clean-new.txt").exists()
            rw_file = data_tree.output / f"clean-{uuid.uuid4().hex}.txt"
            write_rw = await _exec(
                http,
                live,
                job,
                f"printf 'clean-rw\\n' > {shlex.quote(str(rw_file))}",
            )
            assert write_rw.get("exit_status") == 0, write_rw
            assert rw_file.read_text(encoding="utf-8") == "clean-rw\n"
            mountinfo = await _mountinfo(http, live, job)
            entry_in = find_mountinfo(mountinfo, str(data_tree.input))
            entry_out = find_mountinfo(mountinfo, str(data_tree.output))
            assert entry_in is not None and mountinfo_is_readonly(entry_in)
            assert entry_out is not None and not mountinfo_is_readonly(entry_out)
            await _cancel_and_wait(http, live, job)
        else:
            # Clean root mode is Apptainer-only.  Docker must reject it
            # explicitly instead of silently downgrading to fakeroot.
            assert "ubuntu-clean" not in environments, environments
            input_grant = await _request_and_approve(
                ctx, http, "live", data_tree.input, requested_access="ro"
            )
            grant_ids.append(input_grant["grant_id"])
            response, body = await _submit_private(
                http,
                live,
                environment="ubuntu",
                root_mode="clean",
                data_handles=[input_grant["handle"]],
                request_id=f"docker-clean-{uuid.uuid4().hex}",
            )
            if 200 <= response.status < 300:
                job_id = _job_id(response.json())
                jobs.append(job_id)
                terminal = await wait_job_terminal(
                    http, live, job_id, timeout=240.0
                )
                assert terminal.get("state") == "terminal", terminal
                assert (
                    str(terminal.get("ready_state") or terminal.get("state"))
                    != "ready"
                )
                logs = await job_logs(http, live, job_id)
                combined = json.dumps(
                    {"job": terminal, "logs": logs},
                    sort_keys=True,
                    default=str,
                ).lower()
                assert any(
                    token in combined
                    for token in ("clean", "apptainer", "failed", "error", "plan")
                ), combined[:2000]
            else:
                assert response.status >= 400, response.text
                error = response.json()
                assert isinstance(error, dict) and error.get("code"), error
                assert response.status in (400, 403, 409, 422), response.text
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, live, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=ctx.token("operator")
                    )
        await _revoke_safely(ctx, grant_ids)


# ---------------------------------------------------------------------------
# Apptainer persistent sandbox quarantine and live host-data visibility
# ---------------------------------------------------------------------------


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


async def test_apptainer_quarantines_sandbox_residue_and_mounts_host_data(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree
) -> None:
    if ctx.runtime != "apptainer":
        pytest.skip("Apptainer persistent writable-sandbox quarantine test")
    await open_target(ctx, http, "live", LIVE)
    live = ctx.token("live")
    operator = ctx.token("operator")
    jobs: list[str] = []
    grant_ids: list[str] = []
    qdirs_before: set[Path] = set()
    quarantine_base: Path | None = None
    residue_path: Path | None = None
    marker = uuid.uuid4().hex
    residue_line = f"cmcp-quarantine-residue-{marker}"
    residue_name = f"residue-{marker}.txt"
    sentinel_line = f"cmcp-host-sentinel-{marker}"
    sentinel_path = data_tree.output / f"host-sentinel-{marker}.txt"
    try:
        await cancel_all_active_jobs(http, operator)
        # Run a no-data headless job inside the persistent writable fakeroot
        # sandbox.  The destination path is not bind-mounted here, so the
        # command writes residue directly into the sandbox tree.
        primer_script = (
            "set -eu\n"
            f"mkdir -p {shlex.quote(str(data_tree.output))}\n"
            f"printf '%s\\n' {shlex.quote(residue_line)} > "
            f"{shlex.quote(str(data_tree.output / residue_name))}\n"
            f"chmod 0640 {shlex.quote(str(data_tree.output / residue_name))}\n"
            "printf 'quarantine-primer-ok\\n'\n"
        )
        primer, _ = await _submit_private_ok(
            http,
            live,
            data_handles=[],
            run_mode="headless",
            command=["/bin/sh", "-c", primer_script],
            cwd="/computemcp/workspace",
            workspace={"scope": "shared", "mode": "rw"},
            request_id=f"quarantine-primer-{marker}",
        )
        jobs.append(primer)
        primer_terminal = await wait_job_terminal(
            http, live, primer, timeout=300.0
        )
        assert primer_terminal.get("state") == "terminal"
        primer_logs = await job_logs(http, live, primer)
        assert primer_logs.get("available") is True, primer_logs
        assert (primer_logs.get("result") or {}).get("exit_code") == 0, primer_logs

        sandbox = _private_writable_sandbox(ctx)
        dest_dir = sandbox / str(data_tree.output).lstrip("/")
        residue_path = dest_dir / residue_name
        assert dest_dir.is_dir() and not dest_dir.is_symlink(), dest_dir
        assert residue_path.is_file() and not residue_path.is_symlink(), residue_path
        assert residue_path.read_text(encoding="utf-8") == residue_line + "\n"
        residue_stat = residue_path.stat()
        dest_stat = dest_dir.stat()
        assert stat.S_IMODE(residue_stat.st_mode) == 0o640

        quarantine_base = sandbox.parent / "data-mount-quarantine"
        if quarantine_base.is_dir():
            qdirs_before = set(quarantine_base.iterdir())

        output_grant = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.output,
            requested_access="rw",
            approve_flags=("--read-write",),
        )
        grant_ids.append(output_grant["grant_id"])
        target_script = (
            "set -eu\n"
            f"test ! -e {shlex.quote(str(data_tree.output / residue_name))}\n"
            f"test \"$(cat {shlex.quote(str(data_tree.output / 'initial.txt'))})\" "
            "= \"cmcp-live-output-initial\"\n"
            f"printf '%s\\n' {shlex.quote(sentinel_line)} > "
            f"{shlex.quote(str(sentinel_path))}\n"
            f"awk -v p={shlex.quote(str(data_tree.output))} "
            "'$5 == p {print}' /proc/self/mountinfo\n"
            "printf 'quarantine-data-ok\\n'\n"
        )
        target, _ = await _submit_private_ok(
            http,
            live,
            data_handles=[output_grant["handle"]],
            run_mode="headless",
            command=["/bin/sh", "-c", target_script],
            cwd="/computemcp/workspace",
            workspace={"scope": "shared", "mode": "rw"},
            request_id=f"quarantine-target-{marker}",
        )
        jobs.append(target)
        terminal = await wait_job_terminal(http, live, target, timeout=300.0)
        assert terminal.get("state") == "terminal"
        logs = await job_logs(http, live, target)
        assert logs.get("available") is True, logs
        result = logs.get("result") or {}
        assert result.get("exit_code") == 0, (result, logs)
        stdout = str(logs.get("stdout", ""))
        stderr = str(logs.get("stderr", ""))
        assert "quarantine-data-ok" in stdout, stdout
        mounted = find_mountinfo(stdout, str(data_tree.output))
        assert mounted is not None, (str(data_tree.output), parse_mountinfo(stdout))
        assert not mountinfo_is_readonly(mounted), mounted
        assert sentinel_path.is_file(), sentinel_path
        assert sentinel_path.read_text(encoding="utf-8") == sentinel_line + "\n"
        assert not (dest_dir / residue_name).exists()

        assert quarantine_base is not None and quarantine_base.is_dir()
        new_qdirs = sorted(
            path for path in quarantine_base.iterdir() if path not in qdirs_before
        )
        assert len(new_qdirs) == 1, new_qdirs
        qdir = new_qdirs[0]
        assert re.fullmatch(
            r"q-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{12}-[0-9a-f]{8}", qdir.name
        ), qdir.name
        assert qdir.is_dir() and not qdir.is_symlink(), qdir
        assert stat.S_IMODE(qdir.stat().st_mode) == 0o700
        manifest_path = qdir / "manifest.json"
        assert manifest_path.is_file() and not manifest_path.is_symlink()
        assert stat.S_IMODE(manifest_path.stat().st_mode) == 0o600
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["version"] == 1
        assert manifest["state"] == "complete"
        assert manifest["content_type"] == "directory"
        assert manifest["destination"] == str(data_tree.output)
        assert manifest["relative_path"] == str(data_tree.output).lstrip("/")
        assert manifest["sandbox"] == str(sandbox)
        assert manifest["job_id"] == target
        assert manifest["payload"] == "payload"
        payload = qdir / "payload"
        assert payload.is_dir() and not payload.is_symlink(), payload
        payload_stat = payload.stat()
        assert manifest["source_dev"] == dest_stat.st_dev
        assert manifest["source_ino"] == dest_stat.st_ino
        assert payload_stat.st_dev == dest_stat.st_dev
        assert payload_stat.st_ino == dest_stat.st_ino
        assert stat.S_IMODE(payload_stat.st_mode) == stat.S_IMODE(
            dest_stat.st_mode
        )
        preserved = payload / residue_name
        assert preserved.is_file() and not preserved.is_symlink()
        assert preserved.read_text(encoding="utf-8") == residue_line + "\n"
        preserved_stat = preserved.stat()
        assert stat.S_IMODE(preserved_stat.st_mode) == 0o640
        assert preserved_stat.st_mtime_ns == residue_stat.st_mtime_ns
        warning = (
            "data mount warning [destination_quarantined]: preserved "
            f"pre-existing sandbox content for {data_tree.output} at {qdir} "
            f"(manifest {manifest_path})"
        )
        assert warning in stderr, stderr
    finally:
        for job_id in jobs:
            with contextlib.suppress(Exception):
                status = await job_status(http, operator, job_id)
                if status.get("state") != "terminal":
                    await _cancel_and_wait(
                        http, live, job_id, cancel_token=operator
                    )
        await _revoke_safely(ctx, grant_ids)
        with contextlib.suppress(OSError):
            sentinel_path.unlink()
        if quarantine_base is not None and quarantine_base.is_dir():
            for qdir in list(quarantine_base.iterdir()):
                if qdir not in qdirs_before:
                    shutil.rmtree(qdir, ignore_errors=True)
            with contextlib.suppress(OSError):
                quarantine_base.rmdir()
        if residue_path is not None and residue_path.exists():
            with contextlib.suppress(OSError):
                residue_path.unlink()
