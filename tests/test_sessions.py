# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Job scoping for persistent PTY sessions.

The tests use fake connections and processes, so no SSH server or container is
needed.  They pin the SessionManager contract:

* an explicit ``job_id`` is authorized before any connection work and is
  forwarded to ``job_provider``;
* an unknown id and a foreign id produce the same public error;
* an omitted id uses the shared provider and never the caller's private job;
* ``close_for_job`` closes only that job's sessions and streams;
* sessions on different jobs have independent processes and are tagged with
  their job id in the public view.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time

import asyncssh
import pytest

from compute_mcp import sessions as sessions_module
from compute_mcp.config import SessionConfig, TargetConfig, TransportConfig
from compute_mcp.files import JOB_ACCESS_DENIED_MESSAGE, JobAccessError
from compute_mcp.session_markers import (
    SessionMarkerParser,
    build_bash_wrapper_script,
    make_marker,
)
from compute_mcp.sessions import (
    SessionError,
    SessionLimitError,
    SessionManager,
    SessionNotFound,
    clean_terminal_text,
)
from compute_mcp.ssh_backend import SSHBackend, SSHError

pytestmark = pytest.mark.asyncio


class _BlockingStdout:
    """A PTY stdout that stays open until the session is closed."""

    def __init__(self):
        self._event = asyncio.Event()

    async def read(self, size=-1):
        await self._event.wait()
        return b""


class _Stdin:
    def __init__(self):
        self.written = []

    def write(self, data):
        self.written.append(bytes(data))


class _Channel:
    def __init__(self):
        self.sizes = []

    def change_terminal_size(self, columns, rows):
        self.sizes.append((columns, rows))


class FakeProcess:
    def __init__(self):
        self.stdout = _BlockingStdout()
        self.stdin = _Stdin()
        self.channel = _Channel()
        self.exit_status = None
        self.terminated = 0
        self._closed = asyncio.Event()

    def terminate(self):
        self.terminated += 1
        self._closed.set()

    async def wait_closed(self):
        await self._closed.wait()


class _ScriptedStdout:
    """PTY stdout fed from a byte queue; ``None`` marks EOF."""

    def __init__(self):
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue()

    def push(self, data: bytes | None) -> None:
        self._queue.put_nowait(data)

    async def read(self, size=-1):
        item = await self._queue.get()
        return b"" if item is None else item


class _MarkerStdin(_Stdin):
    def __init__(self, on_data=None):
        super().__init__()
        self._on_data = on_data

    def write(self, data):
        super().write(data)
        if self._on_data is not None:
            self._on_data(bytes(data))


class _MarkerShellProcess:
    """PTY process double that emits bash shell-integration markers."""

    def __init__(
        self,
        token: str,
        *,
        startup: bool = True,
        auto_commands: bool = True,
        command_delay: float = 0.0,
        command_exit_status: int = 0,
        exit_status: int | None = None,
    ):
        self.token = token
        self.computemcp_shell_marker = token
        self.stdout = _ScriptedStdout()
        self.stdin = _MarkerStdin(self._handle_input)
        self.channel = _Channel()
        self.exit_status = exit_status
        self.terminated = 0
        self._closed = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self.auto_commands = auto_commands
        self.command_delay = command_delay
        self.command_exit_status = command_exit_status
        if startup:
            self.emit(make_marker(token, "I") + make_marker(token, "D", 0))

    def emit(self, data: bytes) -> None:
        self.stdout.push(data)

    def _handle_input(self, payload: bytes) -> None:
        if not self.auto_commands:
            return
        if b"\n" in payload or b"\r" in payload:
            self._tasks.append(asyncio.create_task(self._complete_command()))

    async def _complete_command(self) -> None:
        self.emit(make_marker(self.token, "B"))
        if self.command_delay:
            await asyncio.sleep(self.command_delay)
        self.emit(make_marker(self.token, "D", self.command_exit_status))

    def terminate(self):
        self.terminated += 1
        self._closed.set()
        for task in self._tasks:
            task.cancel()

    async def wait_closed(self):
        await self._closed.wait()


async def _wait_until(predicate, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("condition was not reached before timeout")
        await asyncio.sleep(0.01)


class FakeBackend:
    def __init__(self):
        self.created = []
        self.closed_connections = []

    async def create_session(self, conn, cwd, columns, rows):
        process = FakeProcess()
        self.created.append((conn, cwd, columns, rows, process))
        return process

    async def close_connection(self, conn):
        self.closed_connections.append(conn)


class FakeConnection:
    def __init__(self, job_id):
        self.job_id = job_id
        self.closed = False


def _target(name="slurm"):
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=1
        ),
    )


class Harness:
    def __init__(self, *, authorized=None, with_job_provider=True):
        self.backend = FakeBackend()
        self.target = _target()
        self.provider_calls = []
        self.job_calls = []
        self.authorize_calls = []
        self.authorized = authorized or (lambda target, job_id: True)

        async def provider(name):
            self.provider_calls.append(name)
            return self.target, FakeConnection("shared")

        async def job_provider(name, job_id):
            self.job_calls.append((name, job_id))
            return self.target, FakeConnection(job_id)

        self.manager = SessionManager(
            self.backend,
            provider,
            SessionConfig(),
            job_provider=job_provider if with_job_provider else None,
            job_authorizer=self._authorize,
        )

    async def _authorize(self, target, job_id):
        self.authorize_calls.append((target, job_id))
        return self.authorized(target, job_id)

    async def create(self, client_id="c", job_id=None):
        return await self.manager.create(
            client_id, self.target, None, 80, 24, job_id=job_id
        )


async def _cleanup(harness):
    for session_id in list(harness.manager._sessions):
        await harness.manager.close(session_id, owner=None)


async def test_set_config_lowering_and_raising_max_per_client():
    harness = Harness()
    harness.manager.set_config(SessionConfig(max_per_client=2))
    first = await harness.create()
    second = await harness.create()
    with pytest.raises(SessionLimitError):
        await harness.create()

    harness.manager.set_config(SessionConfig(max_per_client=1))
    assert first.id in harness.manager._sessions
    assert second.id in harness.manager._sessions
    with pytest.raises(SessionLimitError):
        await harness.create()

    harness.manager.set_config(SessionConfig(max_per_client=3))
    third = await harness.create()
    assert harness.manager.count_for_client("c") == 3
    assert third.id in harness.manager._sessions
    with pytest.raises(SessionLimitError):
        await harness.create()
    await _cleanup(harness)


async def test_set_config_applies_idle_timeout_to_reaper():
    harness = Harness()
    session = await harness.create()
    session.last_activity = 100.0

    harness.manager.set_config(SessionConfig(idle_timeout=1000.0))
    assert await harness.manager._reap_idle_once(now=1100.0) == 0
    assert session.id in harness.manager._sessions

    harness.manager.set_config(SessionConfig(idle_timeout=10.0))
    assert await harness.manager._reap_idle_once(now=1100.0) == 1
    assert harness.manager._sessions == {}
    assert session.closed is True
    assert session.process.terminated == 1


async def test_job_id_is_forwarded_and_recorded():
    harness = Harness()
    session = await harness.create(job_id="A")

    assert session.job_id == "A"
    assert harness.job_calls == [("slurm", "A")]
    assert harness.provider_calls == []
    # Authorization runs before the connection provider and is revalidated
    # after the backend PTY creation before the session is published.
    assert harness.authorize_calls == [("slurm", "A"), ("slurm", "A")]
    public = harness.manager.list("c")
    assert public and public[0]["job_id"] == "A"
    await _cleanup(harness)


async def test_omitted_job_id_uses_shared_provider_not_a_private_job():
    harness = Harness()
    session = await harness.create()

    assert session.job_id is None
    assert harness.provider_calls == ["slurm"]
    assert harness.job_calls == []
    await _cleanup(harness)


async def test_unknown_and_foreign_job_ids_are_indistinguishable_and_pre_io():
    harness = Harness(authorized=lambda target, job_id: job_id == "shared")

    errors = []
    for bad in ("missing", "foreign-private"):
        with pytest.raises(JobAccessError) as info:
            await harness.create(job_id=bad)
        errors.append(info.value)

    assert str(errors[0]) == str(errors[1]) == JOB_ACCESS_DENIED_MESSAGE
    assert harness.authorize_calls == [
        ("slurm", "missing"),
        ("slurm", "foreign-private"),
    ]
    # No provider, connection or PTY work happened.
    assert harness.job_calls == []
    assert harness.provider_calls == []
    assert harness.manager._sessions == {}
    assert harness.backend.created == []


async def test_explicit_job_without_a_job_provider_is_refused():
    harness = Harness(with_job_provider=False)

    with pytest.raises(SessionError):
        await harness.create(job_id="A")

    # It must not fall back to the shared provider.
    assert harness.provider_calls == []
    assert harness.manager._sessions == {}


async def test_close_for_job_closes_only_that_jobs_sessions():
    harness = Harness()
    session_a = await harness.create(job_id="A")
    session_b = await harness.create(job_id="B")

    assert session_a.process is not session_b.process
    assert {s.job_id for s in harness.manager._sessions.values()} == {"A", "B"}

    closed = await harness.manager.close_for_job("B")
    assert closed == 1
    assert session_b.id not in harness.manager._sessions
    assert session_a.id in harness.manager._sessions
    # A's process/stream was not touched.
    assert session_a.process.terminated == 0
    assert session_b.process.terminated == 1

    await harness.manager.close_for_job("A")
    assert harness.manager._sessions == {}


async def test_close_for_job_is_idempotent_and_target_wide_close_still_works():
    harness = Harness()
    session_a = await harness.create(job_id="A")
    session_b = await harness.create(job_id="B")

    assert await harness.manager.close_for_job("A") == 1
    assert await harness.manager.close_for_job("A") == 0
    assert session_b.id in harness.manager._sessions

    await harness.manager.close_for_target("slurm", reason="route lost")
    assert harness.manager._sessions == {}
    assert session_b.process.terminated == 1

async def test_paused_create_rechecks_authorization_and_cleans_up():
    harness = Harness()
    entered = asyncio.Event()
    release = asyncio.Event()
    original_create = harness.backend.create_session

    async def paused_create(conn, cwd, columns, rows):
        entered.set()
        await release.wait()
        return await original_create(conn, cwd, columns, rows)

    harness.backend.create_session = paused_create
    allowed = {"value": True}

    async def authorizer(target, job_id):
        harness.authorize_calls.append((target, job_id))
        return allowed["value"]

    harness.manager.job_authorizer = authorizer
    task = asyncio.create_task(harness.create(job_id="A"))
    await asyncio.wait_for(entered.wait(), timeout=5)
    allowed["value"] = False
    release.set()
    with pytest.raises(JobAccessError):
        await asyncio.wait_for(task, timeout=5)
    assert harness.manager._sessions == {}
    assert harness.manager._readers == {}
    assert len(harness.backend.created) == 1
    process = harness.backend.created[0][4]
    assert process.terminated == 1
    assert harness.authorize_calls == [("slurm", "A"), ("slurm", "A")]


async def test_create_discards_process_when_trim_closed_sessions_raises():
    harness = Harness()

    async def failing_trim(client_id):
        raise RuntimeError("trim failed")

    harness.manager._trim_closed_sessions = failing_trim
    with pytest.raises(RuntimeError, match="trim failed"):
        await harness.create()
    assert harness.manager._sessions == {}
    assert harness.manager._reservations == {}
    assert len(harness.backend.created) == 1
    assert harness.backend.created[0][4].terminated == 1


async def test_create_discards_process_when_cancelled_during_trim():
    harness = Harness()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def paused_trim(client_id):
        entered.set()
        await release.wait()

    harness.manager._trim_closed_sessions = paused_trim
    task = asyncio.create_task(harness.create())
    await asyncio.wait_for(entered.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5)
    assert harness.manager._sessions == {}
    assert harness.manager._reservations == {}
    assert len(harness.backend.created) == 1
    assert harness.backend.created[0][4].terminated == 1


async def test_create_trim_error_not_masked_by_discard_close_timeout(
    monkeypatch, caplog
):
    harness = Harness()

    async def failing_trim(client_id):
        raise RuntimeError("trim failed")

    async def failing_close(process):
        raise sessions_module.SessionCloseError("close timed out")

    harness.manager._trim_closed_sessions = failing_trim
    monkeypatch.setattr(
        sessions_module, "_close_remote_process", failing_close
    )
    with caplog.at_level(logging.WARNING, logger="compute_mcp.sessions"):
        with pytest.raises(RuntimeError, match="trim failed"):
            await harness.create()
    assert "failed to close discarded PTY process" in caplog.text
    assert "close timed out" in caplog.text
    assert harness.manager._sessions == {}
    assert harness.manager._reservations == {}


async def test_create_cancel_not_masked_by_discard_close_timeout(
    monkeypatch, caplog
):
    harness = Harness()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def paused_trim(client_id):
        entered.set()
        await release.wait()

    async def failing_close(process):
        raise sessions_module.SessionCloseError("close timed out")

    harness.manager._trim_closed_sessions = paused_trim
    monkeypatch.setattr(
        sessions_module, "_close_remote_process", failing_close
    )
    task = asyncio.create_task(harness.create())
    await asyncio.wait_for(entered.wait(), timeout=5)
    task.cancel()
    with caplog.at_level(logging.WARNING, logger="compute_mcp.sessions"):
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5)
    assert "failed to close discarded PTY process" in caplog.text
    assert "close timed out" in caplog.text
    assert harness.manager._sessions == {}
    assert harness.manager._reservations == {}


async def test_paused_create_recheck_callback_cleanup_on_revocation():
    harness = Harness()
    entered = asyncio.Event()
    release = asyncio.Event()
    original_create = harness.backend.create_session

    async def paused_create(conn, cwd, columns, rows):
        entered.set()
        await release.wait()
        return await original_create(conn, cwd, columns, rows)

    harness.backend.create_session = paused_create
    allowed = {"value": True}

    async def recheck():
        if not allowed["value"]:
            raise JobAccessError()

    task = asyncio.create_task(
        harness.manager.create(
            "c", harness.target, None, 80, 24, job_id="A", recheck=recheck
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=5)
    allowed["value"] = False
    release.set()
    with pytest.raises(JobAccessError):
        await asyncio.wait_for(task, timeout=5)
    assert harness.manager._sessions == {}
    process = harness.backend.created[0][4]
    assert process.terminated == 1


async def test_session_operations_recheck_authorization_before_use():
    harness = Harness()
    session = await harness.create(job_id="A")
    allowed = {"value": True}

    async def recheck():
        if not allowed["value"]:
            raise JobAccessError()

    allowed["value"] = False
    with pytest.raises(JobAccessError):
        await harness.manager.write(
            session.id, "c", "echo no\n", recheck=recheck
        )
    with pytest.raises(JobAccessError):
        await harness.manager.read(session.id, "c", 0, recheck=recheck)
    with pytest.raises(JobAccessError):
        await harness.manager.resize(
            session.id, "c", 100, 30, recheck=recheck
        )
    with pytest.raises(JobAccessError):
        await harness.manager.close(
            session.id, owner="c", recheck=recheck
        )
    # Denied operations did not mutate, write or detach the session.
    assert session.id in harness.manager._sessions
    assert not session.closed
    assert session.process.stdin.written == []
    assert session.process.channel.sizes == []
    await _cleanup(harness)


async def test_resize_rejects_naturally_exited_session():
    harness = Harness()
    session = await harness.create()
    # EOF on stdout ends the reader and marks the session closed while it
    # remains registered in _sessions.
    session.process.stdout._event.set()
    session.process._closed.set()
    for _ in range(100):
        if session.closed:
            break
        await asyncio.sleep(0.01)
    assert session.closed
    assert session.id in harness.manager._sessions

    with pytest.raises(SessionError):
        await harness.manager.resize(session.id, "c", 100, 30)
    assert session.process.channel.sizes == []
    await _cleanup(harness)


async def test_resize_rejects_explicitly_closed_session():
    harness = Harness()
    session = await harness.create()
    await harness.manager.close(session.id, owner="c")
    assert session.closed

    with pytest.raises(SessionNotFound):
        await harness.manager.resize(session.id, "c", 100, 30)
    assert session.process.channel.sizes == []


async def test_resize_rejects_session_closed_during_recheck():
    harness = Harness()
    session = await harness.create()

    async def recheck():
        session.closed = True

    with pytest.raises(SessionError):
        await harness.manager.resize(
            session.id, "c", 100, 30, recheck=recheck
        )
    assert session.process.channel.sizes == []
    await _cleanup(harness)


class _CloseChannel:
    """PTY channel exposing terminal resize and channel close/abort."""

    def __init__(self, owner):
        self.owner = owner
        self.sizes = []

    def change_terminal_size(self, columns, rows):
        self.sizes.append((columns, rows))

    def close(self):
        self.owner.close()

    def abort(self):
        self.owner.abort()


class _IgnoringSigtermProcess:
    """Model an interactive bash over OpenSSH.

    SIGTERM is ignored; only closing/aborting the SSH session channel (which
    closes the remote PTY and sends SIGHUP) ends the shell.
    """

    def __init__(self, *, close_works=True, abort_works=True, wait_error=None):
        self.stdout = _BlockingStdout()
        self.stdin = _Stdin()
        self.channel = _CloseChannel(self)
        self.exit_status = None
        self.terminated = 0
        self.close_calls = 0
        self.abort_calls = 0
        self.alive = True
        self._closed = asyncio.Event()
        self.close_works = close_works
        self.abort_works = abort_works
        self.wait_error = wait_error

    def terminate(self):
        # Interactive bash ignores SIGTERM; an ignored SSH signal request must
        # not be mistaken for a closed remote session.
        self.terminated += 1

    def _finish(self):
        self.alive = False
        self._closed.set()

    def close(self):
        self.close_calls += 1
        if self.close_works:
            self._finish()

    def abort(self):
        self.abort_calls += 1
        if self.abort_works:
            self._finish()

    async def wait_closed(self):
        await self._closed.wait()
        if self.wait_error is not None:
            raise self.wait_error


def _use_process(harness, process):
    async def create_session(conn, cwd, columns, rows):
        harness.backend.created.append((conn, cwd, columns, rows, process))
        return process

    harness.backend.create_session = create_session


class _DropbearPtyProcess(_IgnoringSigtermProcess):
    """Model Dropbear: channel close waits for the remote shell to exit.

    Dropbear records recv_close but only sends CHANNEL_CLOSE after the shell
    child exits; an SSH "signal" HUP request ends the interactive shell.
    """

    def __init__(self, *, hup_works=True, close_works=False, abort_works=False):
        super().__init__(close_works=close_works, abort_works=abort_works)
        self.hup_works = hup_works
        self.signals = []

    def send_signal(self, signal_name):
        self.signals.append(signal_name)
        if signal_name == "HUP" and self.hup_works:
            self._finish()

    async def wait_closed(self):
        await self._closed.wait()


async def test_close_sends_hup_for_dropbear_pty_and_keeps_shared_connection(monkeypatch):
    monkeypatch.setattr(
        sessions_module, "SESSION_SIGNAL_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_ABORT_TIMEOUT", 0.05, raising=False
    )
    harness = Harness()
    process = _DropbearPtyProcess(hup_works=True)
    _use_process(harness, process)
    session = await harness.create()

    await asyncio.wait_for(
        harness.manager.close(session.id, owner="c"), timeout=5
    )

    assert process.signals == ["HUP"]
    assert process.alive is False
    assert process.close_calls == 0
    assert process.abort_calls == 0
    assert harness.backend.closed_connections == []
    assert harness.manager._sessions == {}


async def test_close_falls_back_to_channel_close_when_hup_is_ignored(monkeypatch):
    monkeypatch.setattr(
        sessions_module, "SESSION_SIGNAL_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_TIMEOUT", 0.5, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_ABORT_TIMEOUT", 0.05, raising=False
    )
    harness = Harness()
    process = _DropbearPtyProcess(hup_works=False, close_works=True)
    _use_process(harness, process)
    session = await harness.create()

    await asyncio.wait_for(
        harness.manager.close(session.id, owner="c"), timeout=5
    )

    assert process.signals == ["HUP"]
    assert process.close_calls >= 1
    assert process.alive is False
    assert harness.backend.closed_connections == []
    assert harness.manager._sessions == {}


async def test_close_confirms_remote_shell_exit_via_channel_close():
    harness = Harness()
    process = _IgnoringSigtermProcess()
    _use_process(harness, process)
    session = await harness.create()
    sid = session.id

    await asyncio.wait_for(harness.manager.close(sid, owner="c"), timeout=5)

    assert process.alive is False
    assert process.close_calls + process.abort_calls >= 1
    assert harness.manager.list("c") == []
    assert harness.manager._sessions == {}
    assert harness.manager._readers == {}
    # Repeated close keeps the existing not-found idempotence contract.
    with pytest.raises(SessionNotFound):
        await harness.manager.close(sid, owner="c")


async def test_close_timeout_is_reported_not_suppressed(monkeypatch):
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_ABORT_TIMEOUT", 0.05, raising=False
    )
    harness = Harness()
    process = _IgnoringSigtermProcess(
        close_works=False, abort_works=False
    )
    _use_process(harness, process)
    session = await harness.create()

    with pytest.raises(SSHError) as info:
        await asyncio.wait_for(
            harness.manager.close(session.id, owner="c"), timeout=5
        )
    assert "timed out" in str(info.value).lower()
    assert process.alive is True
    assert process.terminated == 0
    assert session.id not in harness.manager._sessions


async def test_close_wait_error_is_reported_not_suppressed(monkeypatch):
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_ABORT_TIMEOUT", 0.05, raising=False
    )
    harness = Harness()
    process = _IgnoringSigtermProcess(
        wait_error=OSError("channel wait failed")
    )
    _use_process(harness, process)
    session = await harness.create()

    with pytest.raises(SSHError) as info:
        await asyncio.wait_for(
            harness.manager.close(session.id, owner="c"), timeout=5
        )
    assert "channel wait failed" in str(info.value)
    assert session.id not in harness.manager._sessions


async def test_discard_process_closes_channel_when_sigterm_ignored():
    harness = Harness()
    process = _IgnoringSigtermProcess()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def paused_create(conn, cwd, columns, rows):
        harness.backend.created.append((conn, cwd, columns, rows, process))
        entered.set()
        await release.wait()
        return process

    harness.backend.create_session = paused_create
    allowed = {"value": True}

    async def authorizer(target, job_id):
        harness.authorize_calls.append((target, job_id))
        return allowed["value"]

    harness.manager.job_authorizer = authorizer
    task = asyncio.create_task(harness.create(job_id="A"))
    await asyncio.wait_for(entered.wait(), timeout=5)
    allowed["value"] = False
    release.set()
    with pytest.raises(JobAccessError):
        await asyncio.wait_for(task, timeout=5)
    assert process.alive is False
    assert process.close_calls + process.abort_calls >= 1
    assert harness.manager._sessions == {}


async def test_dedicated_connection_closed_even_when_process_close_times_out(
    monkeypatch,
):
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_ABORT_TIMEOUT", 0.05, raising=False
    )
    target = TargetConfig(
        name="docker",
        user="agent",
        connect_mode="dedicated",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=1
        ),
    )
    backend = FakeBackend()
    process = _IgnoringSigtermProcess(
        close_works=False, abort_works=False
    )
    conn = FakeConnection("dedicated")

    async def provider(name):
        return target, conn

    async def dedicated_provider(name):
        return target, conn

    async def create_session(c, cwd, columns, rows):
        backend.created.append((c, cwd, columns, rows, process))
        return process

    backend.create_session = create_session
    manager = SessionManager(
        backend,
        provider,
        SessionConfig(),
        dedicated_provider=dedicated_provider,
    )
    session = await manager.create("c", target, None, 80, 24)
    with pytest.raises(SSHError):
        await asyncio.wait_for(
            manager.close(session.id, owner=None), timeout=5
        )
    assert backend.closed_connections == [conn]


async def test_bulk_close_continues_after_one_session_close_fails(
    monkeypatch,
):
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_ABORT_TIMEOUT", 0.05, raising=False
    )
    harness = Harness()
    bad = _IgnoringSigtermProcess(close_works=False, abort_works=False)
    good = _IgnoringSigtermProcess()
    processes = [bad, good]

    async def create_session(conn, cwd, columns, rows):
        process = processes.pop(0)
        harness.backend.created.append((conn, cwd, columns, rows, process))
        return process

    harness.backend.create_session = create_session
    await harness.create()
    await harness.create()
    assert len(harness.manager._sessions) == 2

    await asyncio.wait_for(
        harness.manager.close_for_target("slurm", reason="route lost"),
        timeout=5,
    )
    assert bad.alive is True
    assert good.alive is False
    assert harness.manager._sessions == {}


async def test_read_max_bytes_does_not_split_utf8_codepoint():
    harness = Harness()
    session = await harness.create()
    session.output_buffer.extend("é".encode())

    first = await harness.manager.read(session.id, "c", 1)

    assert first["data"] == "é"
    assert first["buffered_bytes"] == 0
    assert "\ufffd" not in first["data"]
    await _cleanup(harness)


async def test_read_preserves_incomplete_utf8_bytes_for_next_read():
    harness = Harness()
    session = await harness.create()
    session.output_buffer.extend(b"a\xc3")

    first = await harness.manager.read(session.id, "c", 2)

    assert first["data"] == "a"
    assert first["buffered_bytes"] == 1
    session.output_buffer.extend(b"\xa9")
    second = await harness.manager.read(session.id, "c", 2)
    assert second["data"] == "é"
    assert second["buffered_bytes"] == 0
    await _cleanup(harness)


async def test_read_shrinks_cut_before_incomplete_trailing_sequence():
    harness = Harness()
    session = await harness.create()
    session.output_buffer.extend(b"a\xc3\xa9b")

    first = await harness.manager.read(session.id, "c", 2)
    assert first["data"] == "a"
    assert first["buffered_bytes"] == 3

    second = await harness.manager.read(session.id, "c", 2)
    assert second["data"] == "é"
    assert second["buffered_bytes"] == 1

    third = await harness.manager.read(session.id, "c", 2)
    assert third["data"] == "b"
    assert third["buffered_bytes"] == 0
    await _cleanup(harness)


async def test_unbounded_read_preserves_incomplete_trailing_utf8_bytes():
    harness = Harness()
    session = await harness.create()
    session.output_buffer.extend(b"a\xc3")

    first = await harness.manager.read(session.id, "c", 0)

    assert first["data"] == "a"
    assert first["buffered_bytes"] == 1
    session.output_buffer.extend(b"\xa9")
    second = await harness.manager.read(session.id, "c", 0)
    assert second["data"] == "é"
    assert second["buffered_bytes"] == 0
    await _cleanup(harness)


async def test_waiting_read_ignores_incomplete_utf8_prefix_until_progress():
    harness = Harness()
    session = await harness.create()
    session.output_buffer.extend(b"\xc3")

    async def complete_sequence():
        await asyncio.sleep(0.05)
        session.output_buffer.extend(b"\xa9")

    feeder = asyncio.create_task(complete_sequence())
    try:
        result = await harness.manager.read(session.id, "c", 0, wait=1.0)
    finally:
        await feeder

    assert result["data"] == "é"
    assert result["buffered_bytes"] == 0
    await _cleanup(harness)


async def test_closed_session_read_replaces_truncated_utf8_tail():
    harness = Harness()
    session = await harness.create()
    session.output_buffer.extend(b"a\xc3")
    session.closed = True

    result = await harness.manager.read(session.id, "c", 0)

    assert result["data"] == "a\ufffd"
    assert result["buffered_bytes"] == 0
    assert result["closed"] is True
    await _cleanup(harness)


async def test_read_clean_keeps_raw_mode_identical_and_adds_cleaned_text():
    harness = Harness()
    session = await harness.create()
    raw = b"$ echo hi\r\n\x1b[?2004h\x1b[32mhi\x1b[0m\r\n\x1b[?2004l"
    raw_data = "$ echo hi\r\n\x1b[?2004h\x1b[32mhi\x1b[0m\r\n\x1b[?2004l"

    session.output_buffer.extend(raw)
    default_result = await harness.manager.read(session.id, "c", 0)
    assert set(default_result) == {
        "session_id",
        "data",
        "encoding",
        "exit_status",
        "closed",
        "buffered_bytes",
        "running",
        "command_exit_status",
        "shell_integration",
    }
    assert default_result["data"] == raw_data
    assert default_result["encoding"] == "utf-8-replace"
    assert default_result["exit_status"] is None
    assert default_result["closed"] is False
    assert default_result["buffered_bytes"] == 0

    session.output_buffer.extend(raw)
    clean_result = await harness.manager.read(session.id, "c", 0, clean=True)
    assert set(clean_result) == set(default_result) | {"text"}
    assert {key: clean_result[key] for key in default_result} == default_result
    assert clean_result["text"] == "$ echo hi\nhi\n"
    await _cleanup(harness)


async def test_read_clean_vectors_invalid_utf8_and_empty_chunk():
    harness = Harness()
    session = await harness.create()
    osc = "\x1b]0;title\x07ok\r\n\x1b]8;;https://x\x1b\\link\x1b]8;;\x1b\\\r\n"

    session.output_buffer.extend(osc.encode())
    result = await harness.manager.read(session.id, "c", 0, clean=True)
    assert result["data"] == osc
    assert result["text"] == "ok\nlink\n"

    session.output_buffer.extend(b"bad\xff\r\n")
    result = await harness.manager.read(session.id, "c", 0, clean=True)
    assert result["data"] == "bad\ufffd\r\n"
    assert result["text"] == "bad\ufffd\n"

    result = await harness.manager.read(session.id, "c", 0, clean=True)
    assert result["data"] == ""
    assert result["text"] == ""
    await _cleanup(harness)


async def test_clean_terminal_text_vectors_and_chunk_boundaries():
    assert clean_terminal_text("a\r\nb\n") == "a\nb\n"
    assert clean_terminal_text("a\rb") == "a\rb"
    assert clean_terminal_text("\x1b[31") == "\x1b[31"
    assert clean_terminal_text("mred\r\n") == "mred\n"
    assert clean_terminal_text("\x1bP1;2qdata\x1b\\x\x1b(Bz\x07") == "xz"
    assert clean_terminal_text("\t\\keep\ufffd") == "\t\\keep\ufffd"
    # Standard short ESC forms: DECALN, charset designation, NEL/HTS, SS2/SS3.
    assert clean_terminal_text("\x1b#8\x1b%G\x1bE\x1bH\x1bN\x1bOx") == "x"
    assert clean_terminal_text("\x1b#") == "\x1b#"
    assert clean_terminal_text("\x1b]0;unterminated") == "\x1b]0;unterminated"
    assert clean_terminal_text("\x1bP1;2qdata") == "\x1bP1;2qdata"


async def test_read_clean_manager_split_max_bytes_and_malformed_sequences():
    harness = Harness()
    session = await harness.create()
    raw = b"ab\r\n\x1b]0;unterminated\x1bP1;2qdata"
    session.output_buffer.extend(raw)
    first = await harness.manager.read(session.id, "c", 3, clean=True)
    assert first["data"] == "ab\r"
    assert first["text"] == "ab\r"
    assert first["buffered_bytes"] == len(raw) - 3
    second = await harness.manager.read(session.id, "c", 0, clean=True)
    assert second["data"] == "\n\x1b]0;unterminated\x1bP1;2qdata"
    assert second["text"] == "\n\x1b]0;unterminated\x1bP1;2qdata"
    assert second["buffered_bytes"] == 0

    # max_bytes can split a complete CSI across reads; neither half is removed.
    session.output_buffer.extend(b"\x1b[31mok")
    first = await harness.manager.read(session.id, "c", 3, clean=True)
    assert first["data"] == "\x1b[3"
    assert first["text"] == "\x1b[3"
    second = await harness.manager.read(session.id, "c", 0, clean=True)
    assert second["data"] == "1mok"
    assert second["text"] == "1mok"

    # Malformed unterminated OSC keeps its introducer and payload; complete
    # sequences embedded after it are still removed by later passes.
    session.output_buffer.extend(b"\x1b]0;bad\x1b[31mtext")
    result = await harness.manager.read(session.id, "c", 0, clean=True)
    assert result["data"] == "\x1b]0;bad\x1b[31mtext"
    assert result["text"] == "\x1b]0;badtext"
    await _cleanup(harness)


class _EofStdout:
    async def read(self, size=-1):
        return b""


class _ExitedProcess:
    """A local process stand-in whose shell has exited on its own."""

    def __init__(self):
        self.stdout = _EofStdout()
        self.stdin = _Stdin()
        self.channel = _Channel()
        self.exit_status = 9
        self.terminated = 0
        self.close_calls = 0
        self.abort_calls = 0
        self.alive = False

    def terminate(self):
        self.terminated += 1

    def close(self):
        self.close_calls += 1

    def abort(self):
        self.abort_calls += 1

    async def wait_closed(self):
        return None


class _GatedCloseProcess:
    """PTY process whose channel close waits for the test to release it."""

    def __init__(self):
        self.stdout = _BlockingStdout()
        self.stdin = _Stdin()
        self.channel = _Channel()
        self.exit_status = None
        self.terminated = 0
        self.close_calls = 0
        self.abort_calls = 0
        self.alive = True
        self.close_started = asyncio.Event()
        self.release = asyncio.Event()
        self.wait_cancelled = False

    def terminate(self):
        self.terminated += 1

    def close(self):
        self.close_calls += 1
        self.close_started.set()

    def abort(self):
        self.abort_calls += 1

    async def wait_closed(self):
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.wait_cancelled = True
            raise
        self.alive = False


async def test_concurrent_create_reserves_slot_before_any_await():
    harness = Harness()
    harness.manager.config = SessionConfig(max_per_client=1)
    entered = asyncio.Event()
    release = asyncio.Event()
    original_create = harness.backend.create_session

    async def paused_create(conn, cwd, columns, rows):
        entered.set()
        await release.wait()
        return await original_create(conn, cwd, columns, rows)

    harness.backend.create_session = paused_create
    first = asyncio.create_task(harness.create())
    await asyncio.wait_for(entered.wait(), timeout=5)

    with pytest.raises(SessionLimitError):
        await asyncio.wait_for(harness.create(), timeout=5)
    assert harness.manager._sessions == {}

    release.set()
    session = await asyncio.wait_for(first, timeout=5)
    assert session.id in harness.manager._sessions
    assert harness.manager._reservations == {}
    await _cleanup(harness)


async def test_failed_create_releases_reserved_slot():
    harness = Harness(authorized=lambda target, job_id: job_id == "allowed")
    harness.manager.config = SessionConfig(max_per_client=1)

    with pytest.raises(JobAccessError):
        await harness.create(job_id="denied")
    assert harness.manager._reservations == {}

    session = await harness.create(job_id="allowed")
    assert session.job_id == "allowed"
    assert harness.manager._reservations == {}
    await _cleanup(harness)


async def test_naturally_closed_session_does_not_consume_quota():
    harness = Harness()
    harness.manager.config = SessionConfig(max_per_client=1)
    processes = [_ExitedProcess(), FakeProcess()]

    async def create_session(conn, cwd, columns, rows):
        process = processes.pop(0)
        harness.backend.created.append((conn, cwd, columns, rows, process))
        return process

    harness.backend.create_session = create_session
    first = await harness.create()
    for _ in range(100):
        if first.closed:
            break
        await asyncio.sleep(0.01)

    assert first.closed is True
    assert first.exit_status == 9
    # The closed session remains readable, but its slot is reusable.
    assert first.id in harness.manager._sessions
    assert harness.manager.count_for_client("c") == 0

    second = await harness.create()
    assert second.id != first.id
    assert second.id in harness.manager._sessions
    await _cleanup(harness)


async def test_count_for_target_ignores_naturally_closed_sessions():
    harness = Harness()
    _use_process(harness, _ExitedProcess())
    closed = await harness.create()
    await _wait_until(lambda: closed.closed)

    assert closed.id in harness.manager._sessions
    assert harness.manager.count_for_target("slurm") == 0
    assert harness.manager.count_for_target("other") == 0

    _use_process(harness, FakeProcess())
    active = await harness.create()
    assert active.closed is False
    assert harness.manager.count_for_target("slurm") == 1
    await _cleanup(harness)


async def test_naturally_closed_sessions_have_bounded_retention():
    harness = Harness()
    harness.manager.config = SessionConfig(max_per_client=2)
    iterations = 10
    processes = [_ExitedProcess() for _ in range(iterations)]

    async def create_session(conn, cwd, columns, rows):
        process = processes.pop(0)
        harness.backend.created.append((conn, cwd, columns, rows, process))
        return process

    harness.backend.create_session = create_session
    created_ids = []
    for _ in range(iterations):
        session = await harness.create()
        created_ids.append(session.id)
        for _ in range(100):
            if session.closed:
                break
            await asyncio.sleep(0.01)
        assert session.closed is True
        # Retained active plus closed sessions stay bounded by max_per_client.
        assert len(harness.manager._sessions) <= 2

    assert set(harness.manager._sessions) == set(created_ids[-2:])
    assert harness.manager.count_for_client("c") == 0
    await _cleanup(harness)


async def test_stop_completes_janitor_close_under_cancellation(monkeypatch):
    monkeypatch.setattr(sessions_module, "SESSION_REAP_INTERVAL", 0.01)
    harness = Harness()
    harness.manager.config = SessionConfig(idle_timeout=0.0)
    process = _GatedCloseProcess()
    _use_process(harness, process)
    await harness.create()
    harness.manager.start()
    try:
        await asyncio.wait_for(
            process.close_started.wait(), timeout=5
        )
        stop_task = asyncio.create_task(harness.manager.stop())
        await asyncio.sleep(0.05)
        assert not stop_task.done()
        assert process.wait_cancelled is False
        process.release.set()
        await asyncio.wait_for(stop_task, timeout=5)
    finally:
        if harness.manager._janitor is not None:
            harness.manager._janitor.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await harness.manager._janitor
            harness.manager._janitor = None

    assert process.alive is False
    assert process.wait_cancelled is False
    assert harness.manager._sessions == {}


async def test_finish_detached_completes_all_closes_when_cancelled():
    harness = Harness()
    processes = [_GatedCloseProcess(), _GatedCloseProcess()]

    async def create_session(conn, cwd, columns, rows):
        process = processes.pop(0)
        harness.backend.created.append((conn, cwd, columns, rows, process))
        return process

    harness.backend.create_session = create_session
    await harness.create()
    await harness.create()
    detached = harness.manager.detach_clients(["c"])
    assert len(detached) == 2

    task = asyncio.create_task(
        harness.manager.finish_detached(detached, reason="test")
    )
    first_process = detached[0][0].process
    await asyncio.wait_for(first_process.close_started.wait(), timeout=5)
    task.cancel()
    await asyncio.sleep(0.05)
    assert not task.done()
    assert first_process.wait_cancelled is False

    for session, _reader in detached:
        session.process.release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5)
    for session, _reader in detached:
        assert session.process.alive is False
        assert session.process.wait_cancelled is False
    assert harness.manager._sessions == {}


async def test_blocking_read_refreshes_activity_and_is_not_reaped(monkeypatch):
    monkeypatch.setattr(sessions_module, "SESSION_REAP_INTERVAL", 0.02)
    harness = Harness()
    harness.manager.config = SessionConfig(idle_timeout=0.3)
    session = await harness.create()
    harness.manager.start()
    try:
        started = time.time()
        read_task = asyncio.create_task(
            harness.manager.read(session.id, "c", 0, wait=0.7)
        )
        await asyncio.sleep(0.45)
        assert session.id in harness.manager._sessions
        assert session.closed is False
        assert session.last_activity > started + 0.1
        assert not read_task.done()

        result = await asyncio.wait_for(read_task, timeout=5)
        assert result["closed"] is False
        assert result["data"] == ""
        assert session.id in harness.manager._sessions
    finally:
        await harness.manager.stop()


class _ServerShell(asyncssh.SSHServerSession):
    """AsyncSSH server shell that ignores TERM like interactive bash."""

    def __init__(self, state):
        self.state = state
        self._chan = None
        self._live = False

    def connection_made(self, chan):
        self._chan = chan

    def pty_requested(self, term_type, term_size, term_modes):
        return True

    def exec_requested(self, command):
        self.state["commands"].append(command)
        return True

    def session_started(self):
        self._live = True
        self.state["live"] += 1
        self._chan.write(b"shell ready\n")

    def signal_received(self, signal):
        self.state["signals"].append(signal)

    def connection_lost(self, exc):
        if self._live:
            self._live = False
            self.state["live"] -= 1
        self.state["lost"] += 1


class _ShellServer(asyncssh.SSHServer):
    def __init__(self, state):
        self.state = state

    def begin_auth(self, username):
        return True

    def password_auth_supported(self):
        return True

    async def validate_password(self, username, password):
        return True

    def session_requested(self):
        return _ServerShell(self.state)


@pytest.mark.skipif(
    not hasattr(asyncssh, "listen") or not hasattr(asyncssh, "SSHServer"),
    reason="asyncssh server support unavailable",
)
async def test_real_asyncssh_channel_close_leaves_no_remote_shell():
    state = {
        "live": 0,
        "lost": 0,
        "commands": [],
        "signals": [],
    }
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key],
        server_factory=lambda: _ShellServer(state),
        encoding=None,
    )
    port = server.get_port()
    conn = await asyncssh.connect(
        "127.0.0.1",
        port=port,
        username="agent",
        password="pw",
        known_hosts=None,
    )
    try:
        target = _target("docker")
        backend = SSHBackend()

        async def provider(name):
            return target, conn

        manager = SessionManager(backend, provider, SessionConfig())
        session = await manager.create("c", target, "/tmp", 80, 24)
        for _ in range(100):
            if state["live"]:
                break
            await asyncio.sleep(0.01)
        assert state["live"] == 1

        await asyncio.wait_for(
            manager.close(session.id, owner="c"), timeout=5
        )
        assert state["live"] == 0
        assert state["lost"] == 1
        assert manager.list("c") == []
        assert manager._sessions == {}
    finally:
        conn.close()
        await conn.wait_closed()
        server.close()
        await server.wait_closed()


# ---------------------------------------------------------------------------
# Foreground command completion markers (issue 164)
# ---------------------------------------------------------------------------


async def test_marker_parser_strips_markers_across_every_split_point():
    token = "0123456789abcdef01234567"
    payload = (
        b"pre"
        + make_marker(token, "I")
        + b"mid"
        + make_marker(token, "B")
        + make_marker(token, "D", 127)
        + b"post"
    )
    parser = SessionMarkerParser(token)
    visible, events = parser.feed(payload)
    assert visible == b"premidpost"
    assert [event.kind for event in events] == ["I", "B", "D"]
    assert events[-1].exit_status == 127
    assert parser.flush() == b""

    for split in range(1, len(payload)):
        parser = SessionMarkerParser(token)
        visible_a, events_a = parser.feed(payload[:split])
        visible_b, events_b = parser.feed(payload[split:])
        assert visible_a + visible_b == b"premidpost"
        assert [event.kind for event in events_a + events_b] == [
            "I",
            "B",
            "D",
        ]
        assert parser.flush() == b""


async def test_marker_parser_preserves_unrelated_control_bytes_and_tokens():
    token = "0123456789abcdef01234567"
    other_token = "fedcba9876543210fedcba98"
    data = (
        b"\x1b[31mred\x1b]0;title\x07"
        + make_marker(other_token, "I")
        + b"plain"
    )
    parser = SessionMarkerParser(token)
    visible, events = parser.feed(data)
    assert visible == data
    assert events == []
    assert parser.flush() == b""


async def test_marker_parser_drops_unknown_event_and_flushes_partial_tail():
    token = "0123456789abcdef01234567"
    unknown = b"\x1b]6973;" + token.encode() + b";Z\x07"
    parser = SessionMarkerParser(token)
    visible, events = parser.feed(b"a" + unknown + b"b")
    assert visible == b"ab"
    assert events == []

    partial = make_marker(token, "I")[:5]
    parser = SessionMarkerParser(token)
    visible, events = parser.feed(b"head" + partial)
    assert visible == b"head"
    assert events == []
    assert parser.flush() == partial
    assert parser.flush() == b""


async def test_marker_parser_preserves_utf8_bytes_around_markers():
    token = "0123456789abcdef01234567"
    parser = SessionMarkerParser(token)
    visible, events = parser.feed(
        b"\xc3" + make_marker(token, "B") + b"\xa9"
    )
    assert visible == "é".encode()
    assert [event.kind for event in events] == ["B"]


async def test_bash_wrapper_script_contains_profile_and_hooks():
    token = "0123456789abcdef01234567"
    script = build_bash_wrapper_script(token)
    assert "/etc/profile" in script
    assert ".bash_profile" in script and ".bash_login" in script
    assert "BASH_VERSINFO" in script
    assert "PROMPT_COMMAND" in script
    assert 'PS0="${__cmcp_b_prefix}${PS0-}"' in script
    assert f"6973;{token};D;%s" in script
    assert f"6973;{token};B" in script
    assert f"6973;{token};I" in script
    assert "declare -p PROMPT_COMMAND" in script
    assert "declare -p PS0" in script
    assert '  case "$__cmcp_attrs" in' in script
    assert "*[aA]*)" in script
    assert "*r*)" in script


async def test_session_marker_initial_prompt_is_idle_without_status():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    result = await harness.manager.read(session.id, "c", 0)
    assert result["data"] == ""
    assert result["closed"] is False
    assert result["shell_integration"] is True
    assert result["running"] is False
    assert result["command_exit_status"] is None

    public = harness.manager.list("c")[0]
    assert public["shell_integration"] is True
    assert public["running"] is False
    assert public["command_exit_status"] is None
    await _cleanup(harness)


async def test_session_short_redirected_command_completes_without_output():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, command_delay=0.05)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(
        session.id, "c", "true >/dev/null\n"
    )
    result = await harness.manager.read(session.id, "c", 0, wait=1.0)

    assert result["data"] == ""
    assert result["running"] is False
    assert result["command_exit_status"] == 0
    assert result["closed"] is False
    assert result["exit_status"] is None
    await _cleanup(harness)


async def test_session_completed_before_wait_read_returns_immediately():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, command_delay=0.0)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(session.id, "c", "true >/dev/null\n")
    # The zero-delay command completes before read(wait) is entered.
    await _wait_until(lambda: session.command_completed_seq == 1)
    assert session.foreground_running is False

    started = time.monotonic()
    result = await harness.manager.read(session.id, "c", 0, wait=5.0)
    elapsed = time.monotonic() - started
    assert elapsed < 0.5
    assert result["data"] == ""
    assert result["running"] is False
    assert result["command_exit_status"] == 0
    assert result["closed"] is False

    # The reporting read consumed that completion; a subsequent idle wait must
    # block for its timeout instead of returning immediately again.
    started = time.monotonic()
    idle = await harness.manager.read(session.id, "c", 0, wait=0.3)
    assert time.monotonic() - started >= 0.2
    assert idle["data"] == ""
    assert idle["running"] is False
    assert idle["command_exit_status"] == 0
    await _cleanup(harness)


async def test_session_idle_wait_still_waits_to_timeout():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    started = time.monotonic()
    result = await harness.manager.read(session.id, "c", 0, wait=0.3)
    elapsed = time.monotonic() - started
    assert elapsed >= 0.2
    assert result["data"] == ""
    assert result["running"] is False
    assert result["command_exit_status"] is None
    await _cleanup(harness)


async def test_session_new_write_supersedes_unconsumed_completion():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, auto_commands=False)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(session.id, "c", "first\n")
    process.emit(make_marker(token, "B") + make_marker(token, "D", 0))
    await _wait_until(lambda: session.command_completed_seq == 1)

    await harness.manager.write(session.id, "c", "second\n")
    started = time.monotonic()
    result = await harness.manager.read(session.id, "c", 0, wait=0.3)
    assert time.monotonic() - started >= 0.2
    assert result["data"] == ""
    assert result["running"] is True
    assert result["command_exit_status"] == 0
    await _cleanup(harness)


async def test_marker_token_rejects_trailing_newline_or_other_junk():
    for token in ("abc\n", "abc\r", "abc\nmore", "abc def", ""):
        with pytest.raises(ValueError):
            make_marker(token, "I")
        with pytest.raises(ValueError):
            SessionMarkerParser(token)
        with pytest.raises(ValueError):
            build_bash_wrapper_script(token)


async def test_session_long_redirected_command_wakes_wait_on_completion():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, command_delay=0.35)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(
        session.id, "c", "sleep 1 >/dev/null\n"
    )
    immediate = await harness.manager.read(session.id, "c", 0)
    assert immediate["data"] == ""
    assert immediate["running"] is True
    assert immediate["command_exit_status"] is None

    started = time.monotonic()
    result = await harness.manager.read(session.id, "c", 0, wait=5.0)
    elapsed = time.monotonic() - started
    assert elapsed < 2.0
    assert result["data"] == ""
    assert result["running"] is False
    assert result["command_exit_status"] == 0
    assert result["closed"] is False
    await _cleanup(harness)


async def test_session_wait_timeout_while_command_still_running():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, command_delay=5.0)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(
        session.id, "c", "sleep 10 >/dev/null\n"
    )
    result = await harness.manager.read(session.id, "c", 0, wait=0.25)

    assert result["data"] == ""
    assert result["running"] is True
    assert result["closed"] is False
    assert result["command_exit_status"] is None
    await _cleanup(harness)


async def test_session_close_while_running_flushes_pending_marker_tail():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, command_delay=5.0)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(
        session.id, "c", "sleep 10 >/dev/null\n"
    )
    await _wait_until(lambda: session.foreground_running)
    process.emit(b"tail\x1b]69")
    await _wait_until(lambda: b"tail" in session.output_buffer)
    process.exit_status = 7
    process.stdout.push(None)
    process._closed.set()
    await _wait_until(lambda: session.closed)

    result = await harness.manager.read(session.id, "c", 0)
    assert result["closed"] is True
    assert result["running"] is False
    assert result["exit_status"] == 7
    assert result["command_exit_status"] is None
    assert result["data"] == "tail\x1b]69"
    await _cleanup(harness)


async def test_session_drain_strips_markers_and_keeps_utf8_output():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, startup=False)
    _use_process(harness, process)
    session = await harness.create()
    process.emit(
        make_marker(token, "I")
        + b"\xc3"
        + make_marker(token, "B")
        + b"\xa9"
        + make_marker(token, "D", 0)
        + b"\x1b[32mgreen\x1b[0m"
    )
    await _wait_until(lambda: b"green" in session.output_buffer)

    result = await harness.manager.read(session.id, "c", 0)
    assert result["data"] == "é\x1b[32mgreen\x1b[0m"
    assert result["shell_integration"] is True
    assert result["running"] is False
    assert result["command_exit_status"] == 0
    await _cleanup(harness)


async def test_session_marker_stripped_across_max_bytes_boundary():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, startup=False)
    _use_process(harness, process)
    session = await harness.create()
    process.emit(
        b"ab"
        + make_marker(token, "I")
        + make_marker(token, "D", 0)
        + b"cd"
    )
    await _wait_until(lambda: b"cd" in session.output_buffer)

    first = await harness.manager.read(session.id, "c", 2)
    assert first["data"] == "ab"
    assert first["buffered_bytes"] == 2
    second = await harness.manager.read(session.id, "c", 2)
    assert second["data"] == "cd"
    assert second["buffered_bytes"] == 0
    assert second["command_exit_status"] is None
    await _cleanup(harness)


async def test_session_empty_prompt_marker_does_not_change_status_or_seq():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(
        token, command_delay=0.05, command_exit_status=3
    )
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(session.id, "c", "false >/dev/null\n")
    first = await harness.manager.read(session.id, "c", 0, wait=1.0)
    assert first["command_exit_status"] == 3
    seq = session.command_completed_seq
    assert seq == 1

    process.emit(make_marker(token, "D", 9) + b".")
    await _wait_until(lambda: b"." in session.output_buffer)
    second = await harness.manager.read(session.id, "c", 0)
    assert second["data"] == "."
    assert second["command_exit_status"] == 3
    assert session.command_completed_seq == seq
    await _cleanup(harness)


async def test_session_write_newline_sets_pending_running_before_marker():
    token = "0123456789abcdef01234567"
    harness = Harness()
    process = _MarkerShellProcess(token, auto_commands=False)
    _use_process(harness, process)
    session = await harness.create()
    await _wait_until(lambda: session.shell_integration)

    await harness.manager.write(session.id, "c", "partial")
    assert session.input_pending is False
    first = await harness.manager.read(session.id, "c", 0)
    assert first["running"] is False

    await harness.manager.write(session.id, "c", "input\n")
    assert session.input_pending is True
    second = await harness.manager.read(session.id, "c", 0)
    assert second["running"] is True
    await _cleanup(harness)


async def test_session_without_marker_token_reports_unknown_state():
    harness = Harness()
    session = await harness.create()
    await harness.manager.write(session.id, "c", "echo hi\n")

    result = await harness.manager.read(session.id, "c", 0)
    assert result["shell_integration"] is False
    assert result["running"] is None
    assert result["command_exit_status"] is None
    assert session.input_pending is False
    public = harness.manager.list("c")[0]
    assert public["shell_integration"] is False
    assert public["running"] is None
    assert public["command_exit_status"] is None
    await _cleanup(harness)
