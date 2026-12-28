# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Revoking a client undoes its approval in the files and in the running gateway.

The clients are written by the same functions as an approved enrollment; only
the SSH transport is replaced.
"""

from __future__ import annotations

import asyncio

import pytest
from aiohttp import ServerDisconnectedError

import compute_mcp.gateway as gateway_module
from compute_mcp.auth import hash_token
from compute_mcp.config import (
    ConfigError,
    append_client,
    append_token_hash,
    load_config,
    load_tokens,
)
from test_gateway import auth
from test_target_enabled import (  # noqa: F401 - fixtures of the direct target
    ADMIN,
    BUILDER,
    WORKER,
    api,
    gateway,
    open_session,
    post,
)

REVOKE = "/v1/clients/worker/revoke"
HASH = hash_token("worker-token")
REVIEWED = {"token_fingerprint": HASH[: len("sha256:") + 12]}
CONFIG = f"""config-version = 2
include = ["more.toml"]

[server]
allow_enrollment = true

[clients.admin] # keep this
token = "admin-token"
admin = true
access = {{}}
{BUILDER}"""
MORE = """
[clients.other]
token = "other-token"
access = { builder = { max-jobs = 1 } }
"""


@pytest.fixture
def entry(tmp_path):
    path, tokens = tmp_path / "config.toml", tmp_path / "tokens.toml"
    path.write_text(CONFIG)
    (tmp_path / "more.toml").write_text(MORE)
    tokens.write_text("# keep this too\n[tokens]\n")
    tokens.chmod(0o600)
    append_token_hash(tokens, "unrelated", "unrelated-token")
    append_token_hash(tokens, "worker", "worker-token")
    append_client(path, "worker", access={"builder": {"max-jobs": 1}})
    return path


def contents(entry):
    return {
        name: (entry.parent / name).read_text()
        for name in ("config.toml", "more.toml", "tokens.toml")
    }


async def views(api):
    response = await api.get("/v1/clients", headers=ADMIN)
    return {row["name"]: row for row in (await response.json())["clients"]}


async def test_revoke_removes_the_grant_and_closes_the_sessions(api, gateway, entry):
    await open_session(api)
    kept = await open_session(api, ADMIN)
    worker = (await views(api))["worker"]
    assert worker["can_revoke"] is True
    assert worker["token_fingerprint"] == REVIEWED["token_fingerprint"]

    result = await post(api, REVOKE, ADMIN, REVIEWED)
    assert result == {"client": "worker", "revoked": True, "closed": 1}
    assert (await api.get("/v1/targets", headers=WORKER)).status == 401
    assert (await api.get(f"/v1/sessions/{kept}", headers=ADMIN)).status == 200
    assert set(await views(api)) == {"admin", "other"}

    assert set(load_config(entry).clients) == {"admin", "other"}
    assert "[clients.admin] # keep this" in entry.read_text()
    tokens = entry.parent / "tokens.toml"
    assert load_tokens(tokens) == {"unrelated": hash_token("unrelated-token")}
    assert tokens.read_text().startswith("# keep this too\n")
    assert tokens.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize(
    "name,body,status,code",
    [
        ("worker", {"token_fingerprint": "sha256:0123456789ab"}, 409, "conflict"),
        ("worker", {"token_fingerprint": HASH}, 400, "invalid_request"),
        ("worker", {}, 400, "invalid_request"),
        ("nobody", REVIEWED, 404, "not_found"),
        (
            "admin",
            {"token_fingerprint": hash_token("admin-token")[:19]},
            403,
            "operation_denied",
        ),
        # Its block is in an included file and its token is inline.
        (
            "other",
            {"token_fingerprint": hash_token("other-token")[:19]},
            409,
            "unsupported",
        ),
    ],
)
async def test_refused_revocation_changes_nothing(
    api, gateway, entry, name, body, status, code
):
    before, clients = contents(entry), gateway.config.clients
    error = await post(api, f"/v1/clients/{name}/revoke", ADMIN, body, status=status)
    assert error["code"] == code
    assert contents(entry) == before
    assert gateway.config.clients == clients


@pytest.mark.parametrize("layout", ["inline", "split"])
async def test_definition_beyond_an_enrollment_is_left_alone(api, entry, layout):
    if layout == "inline":
        text = entry.read_text().replace(
            "[clients.worker]", f'[clients.worker]\ntoken_hash = "{HASH}"'
        )
        entry.write_text(text)
    else:
        (entry.parent / "more.toml").write_text(MORE + '[clients.worker]\nlabel = "W"\n')
    await post(api, "/v1/reload", ADMIN)
    before = contents(entry)
    rows = await views(api)
    assert {name: row["can_revoke"] for name, row in rows.items()} == {
        "admin": False, "other": False, "worker": False,
    }
    error = await post(api, REVOKE, ADMIN, REVIEWED, status=409)
    assert error["code"] == "unsupported"
    assert contents(entry) == before


@pytest.mark.parametrize("broken", ["config.toml", "tokens.toml"])
async def test_files_that_would_not_load_are_refused_before_writing(
    api, gateway, entry, broken
):
    with (entry.parent / broken).open("a") as handle:
        handle.write("[unfinished\n")
    before = contents(entry)
    await post(api, REVOKE, ADMIN, REVIEWED, status=400)
    assert contents(entry) == before
    assert "worker" in gateway.config.clients


@pytest.mark.parametrize(
    "headers,status,code",
    [
        ({}, 401, "unauthorized"),
        (WORKER, 403, "operation_denied"),
        (auth("other-token"), 403, "operation_denied"),
    ],
)
async def test_only_an_admin_may_revoke(api, entry, headers, status, code):
    before = contents(entry)
    error = await post(api, REVOKE, headers, REVIEWED, status=status)
    assert error["code"] == code
    assert contents(entry) == before


async def test_admin_role_is_checked_again_after_waiting(api, gateway, entry):
    async with asyncio.timeout(5):
        async with gateway._enrollment_lock:
            pending = asyncio.create_task(post(api, REVOKE, ADMIN, REVIEWED, status=403))
            while not gateway._enrollment_lock._waiters:
                await asyncio.sleep(0)
            entry.write_text(entry.read_text().replace("admin = true", "admin = false"))
            await gateway.reload()
        await pending
    assert "worker" in load_config(entry).clients


async def test_revoke_ends_only_the_commands_of_the_client(api, gateway, monkeypatch):
    running: asyncio.Queue[None] = asyncio.Queue()
    finish = asyncio.Event()

    async def command(*args, **kwargs):
        await running.put(None)
        await finish.wait()
        return gateway_module.asyncssh.SSHCompletedProcess(
            exit_status=0, stdout="done", stderr=""
        )

    monkeypatch.setattr(gateway.backend, "run", command)
    body = {"target": "builder", "command": "x"}
    async with asyncio.timeout(5):
        revoked = asyncio.create_task(api.post("/v1/exec", headers=WORKER, json=body))
        await running.get()
        kept = asyncio.create_task(post(api, "/v1/exec", ADMIN, body))
        await running.get()
        await post(api, REVOKE, ADMIN, REVIEWED)
        with pytest.raises(ServerDisconnectedError):
            await revoked
        finish.set()
        assert (await kept)["stdout"] == "done"
    assert not gateway._client_operations


async def test_command_waiting_for_its_connection_never_starts(
    api, gateway, monkeypatch
):
    dialing, resume = asyncio.Event(), asyncio.Event()

    async def slow_dial(*args):
        dialing.set()
        await resume.wait()
        return object()

    async def forbidden(*args, **kwargs):
        raise AssertionError("a revoked client reached the target")

    monkeypatch.setattr(gateway.backend, "connection", slow_dial)
    monkeypatch.setattr(gateway.backend, "run", forbidden)
    async with asyncio.timeout(5):
        pending = asyncio.create_task(
            api.post("/v1/exec", headers=WORKER, json={"target": "builder", "command": "x"})
        )
        await dialing.wait()
        await post(api, REVOKE, ADMIN, REVIEWED)
        resume.set()
        assert (await pending).status == 401


async def test_revoke_ends_a_transfer_with_a_job(api, gateway):
    started = asyncio.Event()

    async def endless(job_id):
        started.set()
        await asyncio.Future()

    worker = gateway._current_session_client("worker")
    transfer = asyncio.create_task(gateway._run_file_op(worker, "job", endless))
    await asyncio.wait_for(started.wait(), 5)
    await post(api, REVOKE, ADMIN, REVIEWED)
    await asyncio.wait({transfer}, timeout=5)
    assert transfer.cancelled()


async def test_token_nobody_collected_is_discarded(api, gateway):
    request = {"client_id": "waiting", "targets": ["builder"]}
    created = await post(api, "/v1/enroll", {}, request)
    rid = created["request_id"]
    access = {"access": {"builder": {"max-jobs": 1}}}
    await post(api, f"/v1/enroll-requests/{rid}/approve", ADMIN, access)
    row = (await views(api))["waiting"]
    assert row["can_revoke"] is True
    reviewed = {"token_fingerprint": row["token_fingerprint"]}
    await post(api, "/v1/clients/waiting/revoke", ADMIN, reviewed)
    poll = await api.get(
        f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": created["poll_secret"]}
    )
    answer = await poll.json()
    assert answer["status"] == "denied" and "token" not in answer
    await post(api, "/v1/enroll", {}, request)


async def test_client_is_revoked_even_if_its_hash_stays(
    api, gateway, entry, monkeypatch
):
    def failing(path, client_id):
        raise PermissionError(13, "Permission denied", str(path))

    monkeypatch.setattr(gateway_module, "_remove_token_entry", failing)
    error = await post(api, REVOKE, ADMIN, REVIEWED, status=500)
    assert error["code"] == "apply_failed"
    assert "is revoked, but its unused token hash" in error["message"]
    assert HASH not in error["message"]
    assert (await api.get("/v1/targets", headers=WORKER)).status == 401
    assert "worker" not in load_config(entry).clients


async def test_refused_reload_is_reported_and_can_be_repeated(
    api, gateway, entry, monkeypatch
):
    async def refused():
        raise ConfigError("not now")

    with monkeypatch.context() as patch:
        patch.setattr(gateway, "reload", refused)
        error = await post(api, REVOKE, ADMIN, REVIEWED, status=500)
    assert error["code"] == "apply_failed"
    assert "keeps its old configuration" in error["message"]
    assert "worker" not in load_config(entry).clients
    await post(api, "/v1/reload", ADMIN)
    assert (await api.get("/v1/targets", headers=WORKER)).status == 401
