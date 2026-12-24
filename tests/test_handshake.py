# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
import asyncio
import json
import os
import shlex
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from compute_mcp.handshake import (
    BEGIN_MARK,
    CONSUMED_MESSAGE,
    DEFAULT_TIMEOUT,
    END_MARK,
    EXPIRED_MESSAGE,
    HandshakeError,
    RequestExpired,
    _mcp_snippet,
    _parse_system,
    _render_env_file,
    _update_bashrc,
    _write_env_file,
    _validate_system_targets,
)


def test_parse_system_variants():
    assert _parse_system(None) == []
    assert _parse_system("") == []
    assert _parse_system("hal") == ["hal"]
    assert _parse_system("hal,fwk394") == ["hal", "fwk394"]
    assert _parse_system(" hal , fwk394 ") == ["hal", "fwk394"]


def test_parse_system_rejects_internal_whitespace():
    for bad in ("hal fwk394", "hal\tfwk394", "hal\nfwk394", "hal, fwk 394"):
        with pytest.raises(HandshakeError):
            _parse_system(bad)


def test_update_bashrc_is_idempotent(tmp_path: Path):
    rc = tmp_path / ".bashrc"
    rc.write_text("export KEEP=1\n")
    _update_bashrc(rc, source_file=None, url="http://gw:2223", token="tok1")
    _update_bashrc(rc, source_file=None, url="http://gw:2223", token="tok2")
    text = rc.read_text()
    assert text.count(BEGIN_MARK) == 1
    assert text.count(END_MARK) == 1
    assert "export KEEP=1" in text
    assert "tok2" in text and "tok1" not in text


def test_update_bashrc_source_file(tmp_path: Path):
    rc = tmp_path / ".bashrc"
    env = tmp_path / "env"
    env.write_text(_render_env_file("http://gw:2223", "tok"))
    _update_bashrc(rc, source_file=env, url="http://gw:2223", token="tok")
    text = rc.read_text()
    quoted = shlex.quote(str(env.resolve()))
    assert f"[ -r {quoted} ] && . {quoted}" in text
    assert "export COMPUTEMCP_TOKEN" not in text


def test_update_bashrc_preserves_backslashes_and_backrefs(tmp_path: Path):
    rc = tmp_path / ".bashrc"
    url = r"http://gw/\g<0>\1"
    token = r"tok\1\g<0>\\end"
    _update_bashrc(rc, source_file=None, url=url, token=token)
    _update_bashrc(rc, source_file=None, url=url, token=token)
    text = rc.read_text()
    assert f"export COMPUTEMCP_GATEWAY={json.dumps(url)}" in text
    assert f"export COMPUTEMCP_TOKEN={json.dumps(token)}" in text
    assert text.count(BEGIN_MARK) == 1
    assert text.count(END_MARK) == 1


def test_update_bashrc_wraps_oserror_for_absent_parent(tmp_path: Path):
    rc = tmp_path / "absent" / ".bashrc"
    with pytest.raises(HandshakeError, match="cannot update shell file"):
        _update_bashrc(rc, source_file=None, url="http://gw:2223", token="tok")


def test_update_bashrc_wraps_oserror_for_unwritable_parent(tmp_path: Path):
    if os.geteuid() == 0:
        pytest.skip("root ignores directory write permissions")
    parent = tmp_path / "locked"
    parent.mkdir()
    parent.chmod(0o500)
    try:
        rc = parent / ".bashrc"
        with pytest.raises(HandshakeError, match="cannot update shell file"):
            _update_bashrc(
                rc, source_file=None, url="http://gw:2223", token="tok"
            )
    finally:
        parent.chmod(0o700)


def test_main_reports_unwritable_bashrc_without_traceback(
    tmp_path: Path, monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    rc = tmp_path / "absent" / ".bashrc"
    assert handshake_mod.main(["ci", "--bashrc", str(rc)]) == 1
    captured = capsys.readouterr()
    assert "error: cannot update shell file" in captured.err
    assert "Traceback" not in captured.err


def test_preflight_failure_stops_before_enrollment_and_poll(
    tmp_path: Path, monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    calls = []

    async def fake_request(base, client_id, targets, label, timeout):
        calls.append("request")
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        calls.append("poll")
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    rc = tmp_path / "absent" / ".bashrc"
    assert handshake_mod.main(["--bashrc", str(rc), "--json", "ci"]) == 1
    assert calls == []
    assert "error: cannot update shell file" in capsys.readouterr().err


async def test_preflight_env_file_rejects_directory_before_poll(
    tmp_path: Path, monkeypatch
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        raise AssertionError("enrollment should not run after preflight failure")

    async def fake_poll(base, request_id, secret, timeout, interval):
        raise AssertionError("poll should not run after preflight failure")

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    env = tmp_path / "envdir"
    env.mkdir()
    rc = tmp_path / ".bashrc"
    args = handshake_mod.build_parser().parse_args(
        ["--env-file", str(env), "--bashrc", str(rc), "ci"]
    )
    with pytest.raises(HandshakeError, match="not a regular file"):
        await handshake_mod._run(args)


def test_post_approval_bashrc_failure_emits_consumed_token(
    tmp_path: Path, monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    def fail_update(*args, **kwargs):
        raise HandshakeError("cannot update shell file")

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    monkeypatch.setattr(handshake_mod, "_update_bashrc", fail_update)
    rc = tmp_path / ".bashrc"
    assert handshake_mod.main(
        ["--bashrc", str(rc), "--json", "ci"]
    ) == 1
    err = capsys.readouterr().err
    assert "WARNING" in err
    assert "one-shot token was consumed" in err
    assert "tok-secret" in err
    assert "cannot be retrieved again" in err


def test_post_approval_env_file_failure_emits_token_and_skips_bashrc(
    tmp_path: Path, monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    bashrc_calls = []

    def fail_env_write(*args, **kwargs):
        raise HandshakeError("cannot write 0600 env file: disk full")

    def record_bashrc(*args, **kwargs):
        bashrc_calls.append(kwargs)

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    monkeypatch.setattr(handshake_mod, "_write_env_file", fail_env_write)
    monkeypatch.setattr(handshake_mod, "_update_bashrc", record_bashrc)
    env = tmp_path / "private" / "env"
    rc = tmp_path / ".bashrc"
    assert handshake_mod.main(
        ["--env-file", str(env), "--bashrc", str(rc), "--json", "ci"]
    ) == 1
    err = capsys.readouterr().err
    assert "WARNING" in err
    assert "tok-secret" in err
    assert "cannot be retrieved again" in err
    assert bashrc_calls == []
    assert not env.exists()


def test_env_file_survives_later_bashrc_failure(
    tmp_path: Path, monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    def fail_update(*args, **kwargs):
        raise HandshakeError("cannot update shell file")

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    monkeypatch.setattr(handshake_mod, "_update_bashrc", fail_update)
    env = tmp_path / "private" / "env"
    rc = tmp_path / ".bashrc"
    assert handshake_mod.main(
        ["--env-file", str(env), "--bashrc", str(rc), "--json", "ci"]
    ) == 1
    assert env.stat().st_mode & 0o777 == 0o600
    assert "tok-secret" in env.read_text()
    err = capsys.readouterr().err
    assert str(env.resolve()) in err
    assert "tok-secret" in err


def test_mcp_snippet_is_valid_json_fragment():
    snippet = "{" + _mcp_snippet("http://gw:2223", "tok") + "}"
    parsed = json.loads(snippet)
    assert parsed["compute"]["environment"]["COMPUTEMCP_TOKEN"] == "tok"


def test_env_file_creation_is_0600_and_replaces_broad_mode(tmp_path, monkeypatch):
    import compute_mcp.handshake as handshake_mod

    env = tmp_path / "nested" / "env"
    env.parent.mkdir(parents=True)
    env.write_text("old-secret\n")
    env.chmod(0o644)
    old_umask = os.umask(0)
    try:
        _write_env_file(env, _render_env_file("http://gw:2223", "new-token"))
    finally:
        os.umask(old_umask)
    assert env.stat().st_mode & 0o777 == 0o600
    assert "new-token" in env.read_text()
    assert "old-secret" not in env.read_text()
    leftovers = [
        item.name
        for item in env.parent.iterdir()
        if item.name != env.name
    ]
    assert leftovers == []

    # A failed mode hardening must fail closed before any token is written.
    before = env.read_bytes()
    mode_before = env.stat().st_mode & 0o777

    def deny_fchmod(*args, **kwargs):
        raise PermissionError("fchmod denied")

    monkeypatch.setattr(handshake_mod.os, "fchmod", deny_fchmod)
    with pytest.raises(HandshakeError):
        _write_env_file(env, _render_env_file("http://gw:2223", "leaked-token"))
    assert env.read_bytes() == before
    assert env.stat().st_mode & 0o777 == mode_before
    assert [
        item.name for item in env.parent.iterdir() if item.name != env.name
    ] == []


async def test_run_env_file_writes_0600_and_sources_from_bashrc(
    tmp_path, monkeypatch
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    env = tmp_path / "private" / "env"
    rc = tmp_path / ".bashrc"
    args = handshake_mod.build_parser().parse_args(
        ["--env-file", str(env), "--bashrc", str(rc), "--json", "ci"]
    )
    assert await handshake_mod._run(args) == 0
    assert env.stat().st_mode & 0o777 == 0o600
    assert "tok-secret" in env.read_text()
    quoted = shlex.quote(str(env.resolve()))
    assert f"[ -r {quoted} ] && . {quoted}" in rc.read_text()
    assert "tok-secret" not in rc.read_text()


def test_write_env_file_rejects_symlink(tmp_path, capsys):
    victim = tmp_path / "victim"
    victim.write_text("original\n")
    env = tmp_path / "env"
    env.symlink_to(victim)
    with pytest.raises(HandshakeError, match="symlink"):
        _write_env_file(env, _render_env_file("http://gw:2223", "tok"))
    assert victim.read_text() == "original\n"
    assert env.is_symlink()


async def test_run_env_file_rejects_symlink_without_touching_target(
    tmp_path, monkeypatch
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    victim = tmp_path / "victim"
    victim.write_text("original\n")
    env = tmp_path / "env"
    env.symlink_to(victim)
    rc = tmp_path / ".bashrc"
    args = handshake_mod.build_parser().parse_args(
        ["--env-file", str(env), "--bashrc", str(rc), "--json", "ci"]
    )
    with pytest.raises(HandshakeError, match="symlink"):
        await handshake_mod._run(args)
    assert victim.read_text() == "original\n"
    assert env.is_symlink()
    assert not rc.exists()


async def test_run_env_file_resolves_absolute_and_quotes_for_any_cwd(
    tmp_path, monkeypatch
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    monkeypatch.chdir(tmp_path)
    rel_env = Path("env dir") / "token $file\\1"
    rc = tmp_path / ".bashrc"
    args = handshake_mod.build_parser().parse_args(
        ["--env-file", str(rel_env), "--bashrc", str(rc), "--json", "ci"]
    )
    assert await handshake_mod._run(args) == 0
    env_abs = (tmp_path / rel_env).resolve()
    assert env_abs.exists()
    assert env_abs.stat().st_mode & 0o777 == 0o600
    quoted = shlex.quote(str(env_abs))
    text = rc.read_text()
    assert f"[ -r {quoted} ] && . {quoted}" in text
    assert f'. "{rel_env}"' not in text
    if shutil.which("bash"):
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        out = subprocess.run(
            [
                "bash",
                "--noprofile",
                "--norc",
                "-c",
                f"source {shlex.quote(str(rc))}; printf %s \"$COMPUTEMCP_TOKEN\"",
            ],
            cwd=elsewhere,
            capture_output=True,
            text=True,
            check=True,
        )
        assert out.stdout == "tok-secret"


async def test_handshake_printed_approval_command_has_explicit_access_tree(
    monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "denied"}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    args = handshake_mod.build_parser().parse_args(
        ["--system", "hal,rosi", "--no-write", "ci"]
    )
    assert await handshake_mod._run(args) == 2
    err = capsys.readouterr().err
    assert (
        "computeMCP-gatewayctl approve req-1 "
        "--access-target hal,rosi"
    ) in err
    assert (
        "computeMCP-gatewayctl approve req-1 "
        "--access-target hal=max-jobs=1 --access-target rosi=max-jobs=1"
    ) in err

    args = handshake_mod.build_parser().parse_args(
        ["--system", "*", "--no-write", "ci"]
    )
    assert await handshake_mod._run(args) == 2
    err = capsys.readouterr().err
    assert (
        "computeMCP-gatewayctl approve req-1 "
        "--access-target '<target>'"
    ) in err
    assert (
        "computeMCP-gatewayctl approve req-1 "
        "--access-target '<target>=max-jobs=1'"
    ) in err


async def test_json_mode_stdout_is_single_json_document(monkeypatch, capsys):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": "approved", "client_id": "ci", "token": "tok-secret"}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    args = handshake_mod.build_parser().parse_args(
        ["--no-write", "--json", "ci"]
    )
    assert await handshake_mod._run(args) == 0
    captured = capsys.readouterr()
    lines = captured.out.strip().splitlines()
    assert len(lines) == 1
    parsed = json.loads(captured.out)
    assert parsed["status"] == "approved"
    assert parsed["token"] == "tok-secret"
    assert "Requesting access" in captured.err
    assert "Approved." in captured.err


async def test_request_enrollment_timeout_is_handshake_error(monkeypatch):
    import compute_mcp.handshake as handshake_mod

    class TimeoutSession:
        async def __aenter__(self):
            raise asyncio.TimeoutError()

        async def __aexit__(self, *args):
            return False

    monkeypatch.setattr(
        handshake_mod.aiohttp,
        "ClientSession",
        lambda *args, **kwargs: TimeoutSession(),
    )
    with pytest.raises(HandshakeError, match="timed out"):
        await handshake_mod._request_enrollment("http://gw", "ci", [], None, 1.0)


async def test_poll_retries_timeout_and_prints_dots_to_stderr(
    monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    steps = [
        "timeout",
        {"status": "pending"},
        {"status": "approved", "token": "tok"},
    ]

    class FakeResponse:
        status = 200

        def __init__(self, payload):
            self.payload = payload

        async def text(self):
            return json.dumps(self.payload)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        def get(self, *args, **kwargs):
            step = steps.pop(0)
            if step == "timeout":
                raise asyncio.TimeoutError()
            return FakeResponse(step)

    monkeypatch.setattr(
        handshake_mod.aiohttp,
        "ClientSession",
        lambda *args, **kwargs: FakeSession(),
    )
    result = await handshake_mod._poll(
        "http://gw", "req-1", "secret", timeout=5.0, interval=0.0
    )
    assert result["status"] == "approved"
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "." in captured.err


async def test_poll_clips_sleep_to_remaining_deadline(monkeypatch, capsys):
    import compute_mcp.handshake as handshake_mod

    timeouts = []

    class PendingResponse:
        status = 200

        async def text(self):
            return json.dumps({"status": "pending"})

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        def get(self, *args, **kwargs):
            timeouts.append(kwargs["timeout"].total)
            return PendingResponse()

    monkeypatch.setattr(
        handshake_mod.aiohttp,
        "ClientSession",
        lambda *args, **kwargs: FakeSession(),
    )
    started = time.monotonic()
    with pytest.raises(HandshakeError, match="timed out"):
        await handshake_mod._poll(
            "http://gw", "req-1", "secret", timeout=0.15, interval=60.0
        )
    elapsed = time.monotonic() - started
    assert elapsed < 2.0
    assert timeouts
    assert all(total <= 0.15 for total in timeouts)
    assert "." in capsys.readouterr().err


async def test_poll_clips_request_timeout_to_remaining_deadline(monkeypatch):
    import compute_mcp.handshake as handshake_mod

    timeouts = []

    class TimeoutResponse:
        def __init__(self, timeout):
            self.timeout = timeout

        async def __aenter__(self):
            timeouts.append(self.timeout.total)
            await asyncio.sleep(self.timeout.total)
            raise asyncio.TimeoutError()

        async def __aexit__(self, *args):
            return False

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        def get(self, *args, **kwargs):
            return TimeoutResponse(kwargs["timeout"])

    monkeypatch.setattr(
        handshake_mod.aiohttp,
        "ClientSession",
        lambda *args, **kwargs: FakeSession(),
    )
    started = time.monotonic()
    with pytest.raises(HandshakeError, match="timed out"):
        await handshake_mod._poll(
            "http://gw", "req-1", "secret", timeout=0.2, interval=0.05
        )
    elapsed = time.monotonic() - started
    assert elapsed < 2.0
    assert timeouts
    assert all(total <= 0.2 for total in timeouts)


async def test_handshake_end_to_end(tmp_path):
    """Drive request -> approve -> poll -> .bashrc against a live gateway."""
    from aiohttp import web

    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway
    from compute_mcp.handshake import (
        _poll,
        _request_enrollment,
        _update_bashrc,
    )

    cfg = tmp_path / "config.toml"
    cfg.write_text(
        """
        config-version = 2
        [server]
        allow_enrollment = true

        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg))
    app = gw.create_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    try:
        created = await _request_enrollment(base, "newci", ["hal"], "CI", 5.0)
        rid, secret = created["request_id"], created["poll_secret"]

        # Approve directly through the gateway API as admin.
        import aiohttp

        async with aiohttp.ClientSession(
            headers={"Authorization": "Bearer admin-token"}
        ) as s:
            async with s.post(
                f"{base}/v1/enroll-requests/{rid}/approve",
                json={"access": {"hal": {}}},
            ) as r:
                assert r.status == 200

        result = await _poll(base, rid, secret, timeout=5.0, interval=0.05)
        assert result["status"] == "approved"
        assert result["token"]

        rc = tmp_path / ".bashrc"
        _update_bashrc(rc, source_file=None, url=base, token=result["token"])
        assert "COMPUTEMCP_TOKEN" in rc.read_text()

        # The delivered token authenticates.
        async with aiohttp.ClientSession(
            headers={"Authorization": f"Bearer {result['token']}"}
        ) as s:
            async with s.get(f"{base}/v1/targets") as r:
                assert r.status == 200
    finally:
        await runner.cleanup()


def test_validate_system_targets_is_physical_acl_without_alias_mapping():
    assert _validate_system_targets([]) == []
    assert _validate_system_targets(["hal", "fwk394", "*"]) == [
        "hal", "fwk394", "*",
    ]
    # Alias-shaped names are valid target identifiers; handshake never maps
    # them to a physical target, so the gateway rejects unknown entries.
    assert _validate_system_targets(["rosi-short"]) == ["rosi-short"]
    for bad in ("bad/name", "bad name", "-leading", "."):
        with pytest.raises(HandshakeError):
            _validate_system_targets([bad])


async def test_handshake_system_acl_sends_exact_selectors_and_rejects_invalid(
    monkeypatch,
):
    import compute_mcp.handshake as handshake_mod

    seen = []

    async def capture(base, client_id, targets, label, timeout):
        seen.append(list(targets))
        raise HandshakeError("stop before polling")

    monkeypatch.setattr(handshake_mod, "_request_enrollment", capture)
    args = handshake_mod.build_parser().parse_args(
        ["--system", "hal,rosi-short", "--no-write", "ci"]
    )
    with pytest.raises(HandshakeError):
        await handshake_mod._run(args)
    assert seen == [["hal", "rosi-short"]]

    seen.clear()
    args = handshake_mod.build_parser().parse_args(
        ["--system", "bad/name", "--no-write", "ci"]
    )
    with pytest.raises(HandshakeError):
        await handshake_mod._run(args)
    assert seen == []


async def test_handshake_cannot_enroll_alias_like_target_on_gateway(tmp_path):
    """The gateway accepts only physical target IDs; alias-looking entries fail."""
    from aiohttp import web

    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway
    from compute_mcp.handshake import _request_enrollment

    cfg = tmp_path / "config.toml"
    cfg.write_text(
        """
        config-version = 2
        [server]
        allow_enrollment = true

        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg))
    app = gw.create_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        with pytest.raises(HandshakeError) as excinfo:
            await _request_enrollment(
                f"http://127.0.0.1:{port}", "newci", ["rosi-short"], None, 5.0
            )
        assert "unknown target" in str(excinfo.value)
    finally:
        await runner.cleanup()


def test_handshake_timeout_default_is_900_seconds():
    from compute_mcp.handshake import build_parser

    assert DEFAULT_TIMEOUT == 900.0
    assert build_parser().parse_args(["ci"]).timeout == 900.0


class _PendingPollSession:
    def __init__(self):
        self.calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    def get(self, *args, **kwargs):
        self.calls += 1

        class Response:
            status = 200

            async def text(self):
                return json.dumps({"status": "pending"})

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        return Response()


async def test_poll_fails_before_timeout_when_server_expires_at_elapses(
    monkeypatch, capsys,
):
    import compute_mcp.handshake as handshake_mod

    session = _PendingPollSession()
    monkeypatch.setattr(
        handshake_mod.aiohttp,
        "ClientSession",
        lambda *args, **kwargs: session,
    )
    started = time.monotonic()
    with pytest.raises(RequestExpired, match="request expired, re-run computeMCP-handshake"):
        await asyncio.wait_for(
            handshake_mod._poll(
                "http://gw",
                "req-1",
                "secret",
                timeout=900.0,
                interval=0.01,
                expires_at=time.time() + 0.12,
            ),
            timeout=2.0,
        )
    elapsed = time.monotonic() - started
    captured = capsys.readouterr()
    warnings = [
        line for line in captured.err.splitlines() if line.startswith("warning:")
    ]
    assert len(warnings) == 1
    assert warnings[0].startswith(
        "warning: --timeout 900 s exceeds the gateway enrollment expiry; "
        "waiting at most "
    )
    assert captured.out == ""
    assert elapsed < 2.0
    assert session.calls >= 1


async def test_poll_rejects_already_expired_request_without_polling(monkeypatch):
    import compute_mcp.handshake as handshake_mod

    called = []

    class FailOnPollSession:
        async def __aenter__(self):
            called.append("session")
            raise AssertionError("must not poll an already expired request")

        async def __aexit__(self, *args):
            return False

    monkeypatch.setattr(
        handshake_mod.aiohttp,
        "ClientSession",
        lambda *args, **kwargs: FailOnPollSession(),
    )
    with pytest.raises(RequestExpired, match="request expired, re-run computeMCP-handshake"):
        await handshake_mod._poll(
            "http://gw",
            "req-1",
            "secret",
            timeout=60.0,
            interval=0.01,
            expires_at=time.time() - 1.0,
        )
    assert called == []


@pytest.mark.parametrize(
    ("status", "exit_code", "message"),
    [
        ("expired", 3, "request expired, re-run computeMCP-handshake"),
        ("consumed", 4, CONSUMED_MESSAGE),
    ],
)
async def test_run_maps_terminal_expired_and_consumed_statuses(
    monkeypatch, capsys, status, exit_code, message
):
    import compute_mcp.handshake as handshake_mod

    async def fake_request(base, client_id, targets, label, timeout):
        return {"request_id": "req-1", "poll_secret": "secret"}

    async def fake_poll(base, request_id, secret, timeout, interval):
        return {"status": status}

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    args = handshake_mod.build_parser().parse_args(["--no-write", "ci"])
    assert await handshake_mod._run(args) == exit_code
    err = capsys.readouterr().err
    assert message in err
    assert "unexpected status" not in err


async def test_run_bounds_poll_with_server_expires_at_and_returns_expired_exit(
    monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    expires_at = time.time() + 30.0
    seen = {}

    async def fake_request(base, client_id, targets, label, timeout):
        return {
            "request_id": "req-1",
            "poll_secret": "secret",
            "expires_at": expires_at,
        }

    async def fake_poll(base, request_id, secret, timeout, interval, *, expires_at=None):
        seen["expires_at"] = expires_at
        raise RequestExpired(EXPIRED_MESSAGE)

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(handshake_mod, "_poll", fake_poll)
    args = handshake_mod.build_parser().parse_args(["--no-write", "ci"])
    assert await handshake_mod._run(args) == 3
    assert seen["expires_at"] == expires_at
    err = capsys.readouterr().err
    assert "request expired, re-run computeMCP-handshake" in err


async def test_run_warns_once_when_clamped_and_keeps_json_stdout_clean(
    monkeypatch, capsys
):
    import compute_mcp.handshake as handshake_mod

    session = _PendingPollSession()

    async def fake_request(base, client_id, targets, label, timeout):
        return {
            "request_id": "req-1",
            "poll_secret": "secret",
            "expires_at": time.time() + 0.12,
        }

    monkeypatch.setattr(handshake_mod, "_request_enrollment", fake_request)
    monkeypatch.setattr(
        handshake_mod.aiohttp,
        "ClientSession",
        lambda *args, **kwargs: session,
    )
    args = handshake_mod.build_parser().parse_args(
        ["--no-write", "--json", "ci"]
    )
    assert await asyncio.wait_for(handshake_mod._run(args), timeout=2.0) == 3
    captured = capsys.readouterr()
    assert captured.out == ""
    warnings = [
        line for line in captured.err.splitlines() if line.startswith("warning:")
    ]
    assert len(warnings) == 1
    assert warnings[0].startswith(
        "warning: --timeout 900 s exceeds the gateway enrollment expiry; "
        "waiting at most "
    )
    assert EXPIRED_MESSAGE in captured.err
