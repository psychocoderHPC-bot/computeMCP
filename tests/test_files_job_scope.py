# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Job scoping for every SFTP file operation.

These tests use fake connections/SFTP clients, so they run without SSH or a
container.  They pin the contract the gateway must satisfy:

* every operation carries an explicit job id through to the resolver;
* an unknown and a foreign id produce one identical public error and do no
  network work;
* a missing id never selects a private job;
* per-job SFTP state, locks and semaphores are independent, and retiring one
  job leaves another job's transfer running;
* paths are forwarded unchanged (traversal behaviour is not altered here).
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import stat as stat_module

import asyncssh
import pytest

from compute_mcp.files import (
    JOB_ACCESS_DENIED_MESSAGE,
    REMOTE_PATH_NOT_FOUND_MESSAGE,
    FileService,
    JobAccessError,
    RemotePathNotFound,
    UploadTooLarge,
    _iter_source,
    _type_of,
    parse_mode,
    upload as files_upload,
)
from compute_mcp.ssh_backend import SSHError


class _Attrs:
    def __init__(self, size=0, permissions=stat_module.S_IFREG | 0o644):
        self.size = size
        self.permissions = permissions
        self.uid = 1000
        self.gid = 1000
        self.mtime = 1234


class _DirEntry:
    def __init__(self, filename, attrs):
        self.filename = filename
        self.attrs = attrs


class _Handle:
    def __init__(self, sftp, path, mode):
        self.sftp = sftp
        self.path = path
        self.mode = mode
        self.pos = 0
        self._writes = bytearray()

    async def __aenter__(self):
        self.sftp.calls.append(("open", self.path, self.mode))
        if "a" in self.mode:
            self._writes.extend(self.sftp.files.get(self.path, b""))
        return self

    async def __aexit__(self, *exc):
        if exc[0] is None and ("w" in self.mode or "a" in self.mode):
            self.sftp.files[self.path] = bytes(self._writes)
        return False

    async def read(self, size=-1):
        if self.path in self.sftp.gated_paths:
            self.sftp.started.set()
            await self.sftp.gate.wait()
        data = self.sftp.files.get(self.path, b"")
        if size is None or size < 0:
            chunk = data[self.pos:]
        else:
            chunk = data[self.pos:self.pos + size]
        self.pos += len(chunk)
        return chunk

    async def write(self, data):
        self._writes.extend(data)
        return len(data)


class FakeSFTP:
    """Small in-memory SFTP client with call recording and optional gating."""

    def __init__(self, files=None, entries=None):
        self.files = dict(files or {})
        self.entries = entries or {}
        self.symlinks: dict[str, str | None] = {}
        self.calls = []
        self.exited = 0
        self.closed = 0
        self.gate = asyncio.Event()
        self.started = asyncio.Event()
        self.gated_paths: set[str] = set()
        self.missing_reason = "nope"
        self.missing_error_cls = asyncssh.SFTPNoSuchFile
        self.readdir_missing_error_cls = asyncssh.SFTPNoSuchPath

    async def stat(self, path):
        self.calls.append(("stat", path))
        if path in self.symlinks:
            target = self.symlinks[path]
            if (
                target is None
                or (target not in self.files and target not in self.entries)
            ):
                raise self.missing_error_cls(self.missing_reason)
            path = target
        if path in self.entries:
            return _Attrs(0, stat_module.S_IFDIR | 0o755)
        if path not in self.files:
            raise self.missing_error_cls(self.missing_reason)
        return _Attrs(len(self.files[path]))

    async def lstat(self, path):
        self.calls.append(("lstat", path))
        if path in self.symlinks:
            return _Attrs(0, stat_module.S_IFLNK | 0o777)
        if path in self.entries:
            return _Attrs(0, stat_module.S_IFDIR | 0o755)
        if path not in self.files:
            raise self.missing_error_cls(self.missing_reason)
        return _Attrs(len(self.files[path]))

    def open(self, path, mode="rb"):
        return _Handle(self, path, mode)

    async def readdir(self, path):
        self.calls.append(("readdir", path))
        if path not in self.entries:
            raise self.readdir_missing_error_cls(self.missing_reason)
        names = self.entries.get(path, [])
        result = [_DirEntry(".", _Attrs(0, stat_module.S_IFDIR | 0o755)),
                  _DirEntry("..", _Attrs(0, stat_module.S_IFDIR | 0o755))]
        for name in names:
            perms = (
                stat_module.S_IFDIR | 0o755
                if name in self.entries
                else stat_module.S_IFREG | 0o644
            )
            result.append(_DirEntry(name, _Attrs(0, perms)))
        return result

    async def makedirs(self, path, exist_ok=False):
        self.calls.append(("makedirs", path, exist_ok))

    async def remove(self, path):
        self.calls.append(("remove", path))
        self.symlinks.pop(path, None)
        self.files.pop(path, None)

    async def rmtree(self, path):
        self.calls.append(("rmtree", path))

    async def rename(self, source, destination):
        # SFTPv3 standard rename (flags=0) refuses an existing destination.
        self.calls.append(("rename", source, destination))
        if (
            destination in self.files
            or destination in self.entries
            or destination in self.symlinks
        ):
            raise asyncssh.SFTPFailure("File exists")
        if source in self.files:
            self.files[destination] = self.files.pop(source)
        elif source in self.entries:
            self.entries[destination] = self.entries.pop(source)
        elif source in self.symlinks:
            self.symlinks[destination] = self.symlinks.pop(source)
        else:
            raise asyncssh.SFTPNoSuchFile(source)

    async def chmod(self, path, mode):
        self.calls.append(("chmod", path, mode))

    def exit(self):
        self.exited += 1

    async def wait_closed(self):
        self.closed += 1


class FakeConnection:
    def __init__(self, job_id, sftp):
        self.job_id = job_id
        self.sftp = sftp
        self.closed = False

    async def start_sftp_client(self):
        return self.sftp


class Harness:
    """Resolver/authorizer harness with recorded calls."""

    def __init__(self, jobs, *, authorized=None):
        self.jobs = jobs
        self.authorized = authorized or (lambda job_id: True)
        self.resolve_calls = []
        self.authorize_calls = []
        self.service = FileService(
            self._resolve, self._authorize, sftp_session=self._session
        )

    async def _resolve(self, job_id):
        self.resolve_calls.append(job_id)
        if job_id not in self.jobs:
            raise KeyError(job_id)
        return self.jobs[job_id]

    async def _authorize(self, job_id):
        self.authorize_calls.append(job_id)
        return self.authorized(job_id)

    @contextlib.asynccontextmanager
    async def _session(self, conn):
        yield conn.sftp


def _harness(*jobs, authorized=None):
    connections = {job_id: FakeConnection(job_id, FakeSFTP()) for job_id in jobs}
    return Harness(connections, authorized=authorized)


async def test_every_operation_forwards_job_id():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/f"] = b"hello"
    sftp.entries["/"] = ["sub"]

    await harness.service.stat("A", "/f")
    await harness.service.list_dir("A", "/")
    await harness.service.read("A", "/f")
    await harness.service.write("A", "/new", b"x")
    await harness.service.mkdir("A", "/dir")
    await harness.service.remove("A", "/new")
    await harness.service.rename("A", "/f", "/g")
    await harness.service.chmod("A", "/f", 0o600)
    assert await harness.service.exists("A", "/missing") is False
    await harness.service.upload("A", "/up", [b"a", b"b"])
    chunks = [chunk async for chunk in harness.service.download("A", "/g")]

    assert b"".join(chunks) == b"hello"
    # Every resolver/authorizer call carried the explicit id.
    assert set(harness.resolve_calls) == {"A"}
    assert set(harness.authorize_calls) == {"A"}
    assert harness.resolve_calls.count("A") >= 11


async def test_unknown_and_foreign_are_indistinguishable_and_do_no_io():
    harness = _harness("shared", authorized=lambda job_id: job_id == "shared")

    errors = []
    for bad in ("missing", "foreign-private"):
        with pytest.raises(JobAccessError) as info:
            await harness.service.stat(bad, "/f")
        errors.append(info.value)

    assert str(errors[0]) == str(errors[1]) == JOB_ACCESS_DENIED_MESSAGE
    # Authorization runs for both, but the resolver (and hence any connection
    # or SFTP work) was never reached.
    assert harness.authorize_calls == ["missing", "foreign-private"]
    assert harness.resolve_calls == []


async def test_resolver_lookup_race_uses_the_same_public_error():
    harness = _harness("shared")

    with pytest.raises(JobAccessError) as info:
        await harness.service.stat("ghost", "/f")

    assert str(info.value) == JOB_ACCESS_DENIED_MESSAGE
    # Authorization succeeded, then the lookup failed; the caller still sees
    # exactly the same error as an unauthorized id.
    assert harness.resolve_calls == ["ghost"]


async def test_resolver_http_not_found_uses_the_same_public_error():
    from aiohttp import web

    harness = _harness("shared")

    async def vanished(job_id):
        harness.resolve_calls.append(job_id)
        raise web.HTTPNotFound(text="resolver-specific detail")

    harness.service.resolve_job = vanished

    with pytest.raises(JobAccessError) as info:
        await harness.service.stat("shared", "/f")

    assert str(info.value) == JOB_ACCESS_DENIED_MESSAGE
    assert "resolver-specific" not in str(info.value)
    assert isinstance(info.value.__cause__, web.HTTPNotFound)
    assert harness.resolve_calls == ["shared"]
    assert harness.service.job_count() == 0


async def test_gateway_resolver_http_not_found_response_matches_job_miss():
    from aiohttp import web

    gw = _legacy_gateway_for_sftp()
    client = gw._current_session_client("alpaka")

    async def authorize(job_id):
        return job_id == "vanished"

    async def resolve(job_id):
        raise web.HTTPNotFound(text="resolver-specific detail")

    gw.files.authorize_job = authorize
    gw.files.resolve_job = resolve

    with pytest.raises(web.HTTPNotFound) as vanished:
        await gw._run_file_op(
            client,
            "vanished",
            lambda job_id: gw.files.stat(job_id, "/f"),
        )
    with pytest.raises(web.HTTPNotFound) as missed:
        await gw._run_file_op(
            client,
            "missing",
            lambda job_id: gw.files.stat(job_id, "/f"),
        )

    assert vanished.value.status == missed.value.status == 404
    assert vanished.value.text == missed.value.text == JOB_ACCESS_DENIED_MESSAGE
    assert "resolver-specific" not in vanished.value.text
    assert gw.files.job_count() == 0


async def test_resolver_lookup_failure_leaves_job_count_unchanged():
    harness = _harness("shared")
    before = harness.service.job_count()

    with pytest.raises(JobAccessError):
        await harness.service.stat("ghost", "/f")

    assert harness.service.job_count() == before == 0
    assert harness.service._states == {}


async def test_repeated_resolver_failures_do_not_accumulate_state():
    harness = _harness("shared")
    harness.authorized = lambda job_id: True

    for index in range(5):
        with pytest.raises(JobAccessError):
            await harness.service.stat(f"ghost-{index}", "/f")

    assert harness.service.job_count() == 0
    assert harness.service._states == {}


async def test_close_job_racing_first_resolve_denies_and_leaves_no_state():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/f"] = b"a"
    started = asyncio.Event()
    release = asyncio.Event()

    async def gated_resolve(job_id):
        harness.resolve_calls.append(job_id)
        started.set()
        await release.wait()
        return harness.jobs[job_id]

    harness.service.resolve_job = gated_resolve

    task = asyncio.create_task(harness.service.stat("A", "/f"))
    await asyncio.wait_for(started.wait(), 2)

    assert await harness.service.close_job("A") is True
    assert harness.service._states["A"].closing is True

    release.set()
    with pytest.raises(JobAccessError):
        await asyncio.wait_for(task, 2)

    assert harness.service.job_count() == 0
    assert harness.service._states == {}
    assert sftp.calls == []


async def test_missing_job_id_never_defaults_to_a_private_job():
    harness = _harness("private")

    for missing in (None, ""):
        with pytest.raises(ValueError):
            await harness.service.stat(missing, "/f")

    assert harness.authorize_calls == []
    assert harness.resolve_calls == []


async def test_per_job_state_is_independent_and_close_leaves_no_state():
    harness = _harness("A", "B")
    harness.jobs["A"].sftp.files["/f"] = b"a"
    harness.jobs["B"].sftp.files["/f"] = b"b"

    await harness.service.stat("A", "/f")
    await harness.service.stat("B", "/f")

    state_a = harness.service._states["A"]
    state_b = harness.service._states["B"]
    assert state_a.sem is not state_b.sem
    assert state_a.lock is not state_b.lock

    assert await harness.service.close_job("B") is True
    assert "B" not in harness.service._states
    assert "A" in harness.service._states
    # Closing B did not touch A's connection or SFTP channel.
    assert harness.jobs["A"].sftp.exited == 0

    assert await harness.service.close_job("A") is True
    assert harness.service.job_count() == 0


async def test_long_transfer_on_a_survives_close_of_b():
    harness = _harness("A", "B")
    payload = b"0123456789" * 4096
    sftp_a = harness.jobs["A"].sftp
    sftp_a.files["/big"] = payload
    sftp_a.gated_paths.add("/big")
    harness.jobs["B"].sftp.files["/small"] = b"b"

    received = bytearray()

    async def consume():
        async for chunk in harness.service.download("A", "/big"):
            received.extend(chunk)

    task = asyncio.create_task(consume())
    await asyncio.wait_for(sftp_a.started.wait(), 2)
    assert not task.done()

    # Stopping/retiring job B must not cancel or close job A's transfer.
    await harness.service.close_job("B")
    assert not task.done()
    assert harness.jobs["A"].sftp.exited == 0

    sftp_a.gate.set()
    await asyncio.wait_for(task, 2)
    assert bytes(received) == payload


async def test_ptyless_transfer_and_second_job_run_concurrently():
    harness = _harness("A", "B")
    sftp_a = harness.jobs["A"].sftp
    sftp_a.files["/big"] = b"x" * 16
    sftp_a.gated_paths.add("/big")
    harness.jobs["B"].sftp.files["/other"] = b"y"

    async def consume():
        return b"".join([c async for c in harness.service.download("A", "/big")])

    task = asyncio.create_task(consume())
    await asyncio.wait_for(sftp_a.started.wait(), 2)

    # B has its own lock/semaphore, so its operation completes while A's
    # channel is still blocked.
    data, _ = await asyncio.wait_for(
        harness.service.read("B", "/other"), 2
    )
    assert data == b"y"
    assert not task.done()

    sftp_a.gate.set()
    assert await asyncio.wait_for(task, 2) == b"x" * 16


async def test_paths_are_forwarded_unchanged():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["../escape"] = b"z"
    sftp.entries["/"] = ["file"]

    await harness.service.stat("A", "../escape")
    await harness.service.exists("A", "../../missing")
    await harness.service.upload("A", "/../up", [b"z"], parents=True)
    await harness.service.list_dir("A", "/")

    stat_paths = [call[1] for call in sftp.calls if call[0] == "stat"]
    assert "../escape" in stat_paths
    assert "../../missing" in stat_paths
    uploads = [
        call for call in sftp.calls
        if call[0] == "open" and call[2] == "wb"
    ]
    assert len(uploads) == 1
    assert uploads[0][1].startswith("/../.up.computeMCP-upload-")
    assert ("rename", uploads[0][1], "/../up") in sftp.calls
    assert sftp.files["/../up"] == b"z"
    # The directory listing still drops "."/".." entries as before.
    listed = await harness.service.list_dir("A", "/")
    assert [entry["name"] for entry in listed] == ["file"]


async def test_inline_read_is_bounded():
    harness = _harness("A")
    harness.jobs["A"].sftp.files["/big"] = b"0123456789"

    with pytest.raises(SSHError):
        await harness.service.read("A", "/big", max_bytes=4)


async def test_upload_limit_preserves_destination_and_cleans_temp():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/existing"] = b"keep"

    with pytest.raises(UploadTooLarge):
        await harness.service.upload(
            "A", "/existing", [b"x" * 10, b"y" * 10], max_bytes=15
        )
    assert sftp.files["/existing"] == b"keep"
    assert not any(".computeMCP-upload-" in path for path in sftp.files)

    calls = list(sftp.calls)
    with pytest.raises(UploadTooLarge):
        await harness.service.upload(
            "A", "/new", [b"x"], max_bytes=2, content_length=3
        )
    assert sftp.calls == calls
    assert "/new" not in sftp.files

    result = await harness.service.upload(
        "A", "/existing", [b"x" * 15], max_bytes=15, content_length=15
    )
    assert result["written"] == 15
    assert sftp.files["/existing"] == b"x" * 15
    assert not any(".computeMCP-upload-" in path for path in sftp.files)


async def test_default_sftp_session_opens_and_closes_the_channel():
    sftp = FakeSFTP({"/f": b"data"})
    conn = FakeConnection("A", sftp)

    async def resolve(job_id):
        return conn

    async def authorize(job_id):
        return True

    service = FileService(resolve, authorize)
    info = await service.stat("A", "/f")
    assert info["size"] == 4
    assert sftp.exited == 1
    assert sftp.closed == 1


@pytest.mark.parametrize(
    "error_cls", [asyncssh.SFTPNoSuchFile, asyncssh.SFTPNoSuchPath]
)
async def test_missing_path_operations_are_bounded_errors_without_side_effects(
    error_cls,
):
    """A missing SFTP file or directory is a bounded 404-class error, not I/O."""
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.missing_reason = "/container/private/secret: No such file"
    sftp.missing_error_cls = error_cls
    sftp.readdir_missing_error_cls = error_cls

    for operation in (
        lambda: harness.service.stat("A", "/missing"),
        lambda: harness.service.read("A", "/missing"),
        lambda: harness.service.list_dir("A", "/missing"),
        lambda: harness.service.remove("A", "/missing"),
    ):
        with pytest.raises(RemotePathNotFound) as excinfo:
            await operation()
        message = str(excinfo.value)
        assert message == REMOTE_PATH_NOT_FOUND_MESSAGE
        assert isinstance(excinfo.value, SSHError)
        assert len(message) < 64
        assert "Traceback" not in message
        assert "secret" not in message
        assert "/container" not in message
        assert isinstance(excinfo.value.__cause__, error_cls)

    assert await harness.service.exists("A", "/missing") is False
    assert not any(call[0] == "open" for call in sftp.calls)
    assert not any(
        call[0] in {"remove", "rmtree", "makedirs", "rename", "chmod"}
        for call in sftp.calls
    )
    assert sftp.files == {}
    assert sftp.exited == 0


async def test_non_missing_sftp_failure_remains_plain_ssh_error():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp

    async def failing_stat(path):
        sftp.calls.append(("stat", path))
        raise asyncssh.SFTPFailure("connection lost")

    sftp.stat = failing_stat
    with pytest.raises(SSHError) as excinfo:
        await harness.service.stat("A", "/f")
    assert not isinstance(excinfo.value, RemotePathNotFound)
    assert str(excinfo.value) == "SFTP error: connection lost"
    assert isinstance(excinfo.value.__cause__, asyncssh.SFTPFailure)


def _legacy_gateway_for_sftp():
    from compute_mcp.auth import hash_token
    from compute_mcp.config import (
        ClientConfig,
        GatewayConfig,
        ServerConfig,
        SessionConfig,
        SSHConfig,
        TargetConfig,
        TransportConfig,
    )
    from compute_mcp.gateway import Gateway

    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        ),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    config = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("hal",),
            )
        },
    )
    return Gateway(config)


class _RecordingSftp:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.opened = 0
        self.mutations: list[tuple[str, str]] = []
        self.stat_error = asyncssh.SFTPNoSuchFile
        self.readdir_error = asyncssh.SFTPNoSuchPath
        self.reason = "/container/private/secret: No such file"

    async def stat(self, path):
        self.calls.append(("stat", path))
        raise self.stat_error(self.reason)

    async def lstat(self, path):
        self.calls.append(("lstat", path))
        raise self.stat_error(self.reason)

    async def readdir(self, path):
        self.calls.append(("readdir", path))
        raise self.readdir_error(self.reason)

    async def remove(self, path):
        self.mutations.append(("remove", path))

    async def rmtree(self, path):
        self.mutations.append(("rmtree", path))

    def open(self, path, mode="rb"):
        self.opened += 1
        raise AssertionError("missing path must not be opened")

    def exit(self):
        return None

    async def wait_closed(self):
        return None


class _SftpContext:
    def __init__(self, sftp) -> None:
        self.sftp = sftp

    async def __aenter__(self):
        return self.sftp

    async def __aexit__(self, *exc):
        return False


async def test_gateway_missing_path_file_operations_return_bounded_404_not_found(
    monkeypatch,
):
    """Missing file/directory paths are bounded 404 not_found with no I/O."""
    from aiohttp.test_utils import TestClient, TestServer

    gw = _legacy_gateway_for_sftp()
    sftp = _RecordingSftp()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(
        gw.backend, "sftp_client", lambda conn: _SftpContext(sftp)
    )

    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    auth = {"Authorization": "Bearer alpaka-token"}
    try:
        requests = (
            (
                "GET",
                "/v1/files/stat",
                {"params": {"target": "hal", "path": "/missing-file"}},
            ),
            (
                "GET",
                "/v1/files/read",
                {"params": {"target": "hal", "path": "/missing-file"}},
            ),
            (
                "GET",
                "/v1/files/read",
                {
                    "params": {
                        "target": "hal",
                        "path": "/missing-file",
                        "encoding": "stream",
                    }
                },
            ),
            (
                "GET",
                "/v1/files/list",
                {"params": {"target": "hal", "path": "/missing-dir"}},
            ),
            (
                "POST",
                "/v1/files/remove",
                {
                    "params": {"target": "hal"},
                    "json": {"path": "/missing-file"},
                },
            ),
        )
        for method, route, kwargs in requests:
            response = await client.request(
                method, route, headers=auth, **kwargs
            )
            body = await response.text()
            assert response.status == 404, (route, response.status, body)
            assert len(body) < 256
            assert "Traceback" not in body
            assert "/home/" not in body
            assert "private" not in body
            payload = json.loads(body)
            assert payload["code"] == "not_found"
            assert payload["message"] == REMOTE_PATH_NOT_FOUND_MESSAGE
        assert sftp.calls == [
            ("stat", "/missing-file"),
            ("stat", "/missing-file"),
            ("stat", "/missing-file"),
            ("readdir", "/missing-dir"),
            ("lstat", "/missing-file"),
        ]
        assert sftp.opened == 0
        assert sftp.mutations == []
        assert gw.backend.known_targets() == []
        assert "hal" in gw.runtimes
    finally:
        await client.close()
        await gw.stop()


async def test_gateway_sftp_transport_failure_remains_bounded_502(monkeypatch):
    """A genuine SFTP transport failure is still an upstream 502."""
    from aiohttp.test_utils import TestClient, TestServer

    gw = _legacy_gateway_for_sftp()
    sftp = _RecordingSftp()
    sftp.stat_error = asyncssh.SFTPFailure
    sftp.reason = "connection lost"

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(
        gw.backend, "sftp_client", lambda conn: _SftpContext(sftp)
    )

    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    auth = {"Authorization": "Bearer alpaka-token"}
    try:
        for route in ("/v1/files/stat", "/v1/files/read"):
            response = await client.get(
                route,
                headers=auth,
                params={"target": "hal", "path": "/work/x"},
            )
            body = await response.text()
            assert response.status == 502, (route, response.status, body)
            assert body == "SFTP error: connection lost"
            assert "not_found" not in body
        assert sftp.opened == 0
        assert gw.backend.known_targets() == []
        assert "hal" in gw.runtimes
    finally:
        await client.close()
        await gw.stop()



@pytest.mark.parametrize("reported_size", [0, None])
async def test_inline_read_bounds_bytes_actually_read(reported_size):
    """Stat size is only a hint; zero-size/growing streams still stay bounded."""
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/stream"] = b"0123456789"

    async def lying_stat(path):
        sftp.calls.append(("stat", path))
        return _Attrs(reported_size, stat_module.S_IFREG | 0o644)

    sftp.stat = lying_stat
    with pytest.raises(SSHError):
        await harness.service.read("A", "/stream", max_bytes=4)
    assert any(call[0] == "open" for call in sftp.calls)


async def test_inline_read_stops_on_unbounded_growing_stream():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/grow"] = b""

    class GrowingHandle:
        def __init__(self):
            self.reads = 0

        async def __aenter__(self):
            sftp.calls.append(("open", "/grow", "rb"))
            return self

        async def __aexit__(self, *exc):
            return False

        async def read(self, size=-1):
            self.reads += 1
            return b"xx"

    handle = GrowingHandle()

    async def lying_stat(path):
        sftp.calls.append(("stat", path))
        return _Attrs(0, stat_module.S_IFREG | 0o644)

    sftp.stat = lying_stat
    sftp.open = lambda path, mode="rb": handle
    with pytest.raises(SSHError):
        await harness.service.read("A", "/grow", max_bytes=5)
    assert handle.reads <= 4



@pytest.mark.parametrize(
    ("permissions", "expected"),
    [
        (stat_module.S_IFREG | 0o644, "file"),
        (stat_module.S_IFDIR | 0o755, "directory"),
        (stat_module.S_IFLNK | 0o777, "symlink"),
        (stat_module.S_IFIFO | 0o600, "fifo"),
        (stat_module.S_IFCHR | 0o600, "character-device"),
        (stat_module.S_IFBLK | 0o600, "block-device"),
        (stat_module.S_IFSOCK | 0o600, "socket"),
        (0, "unknown"),
        (None, "unknown"),
    ],
)
def test_type_of_distinguishes_special_files(permissions, expected):
    assert _type_of(_Attrs(0, permissions)) == expected


@pytest.mark.parametrize(
    "permissions",
    [
        stat_module.S_IFIFO | 0o600,
        stat_module.S_IFCHR | 0o600,
        stat_module.S_IFBLK | 0o600,
        stat_module.S_IFSOCK | 0o600,
        None,
    ],
)
async def test_special_files_are_rejected_before_open(permissions):
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/special"] = b"x"

    async def special_stat(path):
        sftp.calls.append(("stat", path))
        return _Attrs(0, permissions)

    sftp.stat = special_stat
    with pytest.raises(SSHError, match="not a regular file"):
        await harness.service.read("A", "/special")

    async def consume():
        return [chunk async for chunk in harness.service.download("A", "/special")]

    with pytest.raises(SSHError, match="not a regular file"):
        await consume()
    assert not any(call[0] == "open" for call in sftp.calls)



def test_parse_mode_rejects_bool_and_out_of_range_ints():
    for bad in (True, False, -1, 0o10000, 1 << 40):
        with pytest.raises(SSHError):
            parse_mode(bad)
    assert parse_mode(0) == 0
    assert parse_mode(0o7777) == 0o7777



@pytest.mark.parametrize("bad_chunk", [0, -1])
async def test_nonpositive_chunk_size_rejected_without_modifying_destination(
    bad_chunk,
):
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/existing"] = b"keep"

    with pytest.raises(ValueError):
        await harness.service.upload(
            "A", "/existing", [b"new"], chunk_size=bad_chunk
        )
    with pytest.raises(ValueError):
        harness.service.download("A", "/existing", chunk_size=bad_chunk)
    with pytest.raises(ValueError):
        await files_upload(
            sftp, "/direct", [b"new"], chunk_size=bad_chunk
        )
    with pytest.raises(ValueError):
        _iter_source([b"new"], bad_chunk)

    assert sftp.files == {"/existing": b"keep"}
    assert not any(
        call[0] in {"open", "remove", "rmtree", "makedirs", "rename"}
        for call in sftp.calls
    )



async def test_remove_unlinks_symlinks_without_touching_target_directory():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.entries["/target"] = []
    sftp.symlinks["/link-to-dir"] = "/target"
    sftp.symlinks["/dangling"] = None

    await harness.service.remove("A", "/link-to-dir")
    await harness.service.remove("A", "/dangling")

    assert ("remove", "/link-to-dir") in sftp.calls
    assert ("remove", "/dangling") in sftp.calls
    assert not any(call[0] == "rmtree" for call in sftp.calls)
    assert "/target" in sftp.entries
    assert sftp.symlinks == {}

    await harness.service.remove("A", "/target")
    assert ("rmtree", "/target") in sftp.calls

async def test_sftpv3_upload_falls_back_to_plain_rename():
    """AsyncSSH defines posix_rename even for SFTPv3 servers without it."""
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp

    async def unsupported_posix_rename(source, destination):
        sftp.calls.append(("posix_rename", source, destination))
        raise asyncssh.SFTPOpUnsupported("POSIX rename not supported")

    sftp.posix_rename = unsupported_posix_rename

    result = await harness.service.upload("A", "/uploaded", [b"payload"])

    assert result["written"] == 7
    assert sftp.files["/uploaded"] == b"payload"
    assert any(
        call[0] == "posix_rename" and call[2] == "/uploaded"
        for call in sftp.calls
    )
    assert any(
        call[0] == "rename" and call[2] == "/uploaded"
        for call in sftp.calls
    )
    assert not any(".computeMCP-upload-" in path for path in sftp.files)


async def test_sftpv3_upload_replaces_existing_destination():
    """Plain SFTPv3 rename cannot overwrite, so fallback moves dest aside."""
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/uploaded"] = b"old-payload"

    async def unsupported_posix_rename(source, destination):
        sftp.calls.append(("posix_rename", source, destination))
        raise asyncssh.SFTPOpUnsupported("POSIX rename not supported")

    sftp.posix_rename = unsupported_posix_rename

    result = await harness.service.upload("A", "/uploaded", [b"new"])

    assert result["written"] == 3
    assert sftp.files == {"/uploaded": b"new"}
    backup_renames = [
        call for call in sftp.calls
        if call[0] == "rename" and call[1] == "/uploaded"
    ]
    assert len(backup_renames) == 1
    assert backup_renames[0][2].endswith(".bak")
    assert not any(".computeMCP-upload-" in path for path in sftp.files)
    assert not any(".computeMCP-replace-" in path for path in sftp.files)


async def test_sftpv3_upload_rejects_directory_destination():
    """Plain rename fallback must not move a directory aside as a backup."""
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.entries["/uploaded"] = ["keep.txt"]
    sftp.files["/uploaded/keep.txt"] = b"keep"

    async def unsupported_posix_rename(source, destination):
        sftp.calls.append(("posix_rename", source, destination))
        raise asyncssh.SFTPOpUnsupported("POSIX rename not supported")

    sftp.posix_rename = unsupported_posix_rename

    with pytest.raises(SSHError, match="directory"):
        await harness.service.upload("A", "/uploaded", [b"new"])

    assert "/uploaded" in sftp.entries
    assert sftp.entries["/uploaded"] == ["keep.txt"]
    assert sftp.files == {"/uploaded/keep.txt": b"keep"}
    assert not any(call[0] == "rename" for call in sftp.calls)
    assert not any(".computeMCP-upload-" in path for path in sftp.files)
    assert not any(".computeMCP-replace-" in path for path in sftp.files)


@pytest.mark.parametrize("errno_name", ["ENOSYS", "EOPNOTSUPP", "ENOTSUP"])
async def test_upload_falls_back_on_unsupported_posix_rename_errno(errno_name):
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/uploaded"] = b"old"
    code = getattr(errno, errno_name)

    async def unsupported_posix_rename(source, destination):
        raise OSError(code, "unsupported")

    sftp.posix_rename = unsupported_posix_rename

    result = await harness.service.upload("A", "/uploaded", [b"new"])

    assert result["written"] == 3
    assert sftp.files == {"/uploaded": b"new"}


async def test_upload_failure_reports_backup_when_restore_fails():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/uploaded"] = b"old-payload"

    async def unsupported_posix_rename(source, destination):
        sftp.calls.append(("posix_rename", source, destination))
        raise asyncssh.SFTPOpUnsupported("POSIX rename not supported")

    sftp.posix_rename = unsupported_posix_rename
    original_rename = sftp.rename

    async def failing_rename(source, destination):
        if destination == "/uploaded" and ".computeMCP-upload-" in source:
            sftp.calls.append(("rename", source, destination))
            raise asyncssh.SFTPFailure("source rename failed")
        if (
            destination == "/uploaded"
            and ".computeMCP-replace-" in source
        ):
            sftp.calls.append(("rename", source, destination))
            raise asyncssh.SFTPFailure("restore failed")
        await original_rename(source, destination)

    sftp.rename = failing_rename

    with pytest.raises(SSHError) as info:
        await harness.service.upload("A", "/uploaded", [b"new"])

    message = str(info.value)
    backups = [
        path for path in sftp.files if ".computeMCP-replace-" in path
    ]
    assert len(backups) == 1
    assert backups[0] in message
    assert "restore failed" in message
    assert "manually" in message
    assert sftp.files[backups[0]] == b"old-payload"
    assert "/uploaded" not in sftp.files
    assert not any(".computeMCP-upload-" in path for path in sftp.files)


async def test_upload_reraises_unrelated_posix_rename_oserror():
    harness = _harness("A")
    sftp = harness.jobs["A"].sftp
    sftp.files["/uploaded"] = b"old"

    async def denied_posix_rename(source, destination):
        raise OSError(errno.EACCES, "denied")

    sftp.posix_rename = denied_posix_rename

    with pytest.raises(SSHError) as info:
        await harness.service.upload("A", "/uploaded", [b"new"])

    assert "denied" in str(info.value)
    assert sftp.files == {"/uploaded": b"old"}
    assert not any(".computeMCP-upload-" in path for path in sftp.files)
    assert not any(call[0] == "rename" for call in sftp.calls)
