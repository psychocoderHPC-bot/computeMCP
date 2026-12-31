# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Unit tests for the deployable bundle support.

The tests use a fake route connection and a fake SFTP client; no real SSH or
SFTP is involved.  They cover the hash marker (skip vs upload), the
auto-deploy=false pin, the base64 fallback, the SSH public-key derivation, and
the argv construction.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import os
import posixpath
import shutil
import stat as stat_module
import subprocess
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import asyncssh
import pytest

from compute_mcp import bundle as bundle_module
from compute_mcp.config import (
    BundleConfig,
    ConfigError,
    ContainerConfig,
    TargetConfig,
    TransportConfig,
)
from compute_mcp.bundle import (
    BundleError,
    ensure_deployed,
    load_bundle,
    marker_name,
    provision_argv,
    public_key_for,
    resolve_deploy_dir,
)


class _Result:
    def __init__(self, exit_status=0, stdout=b"", stderr=b""):
        self.exit_status = exit_status
        self.stdout = stdout
        self.stderr = stderr


class _FakeSFTP:
    """In-memory SFTP with the subset bundle.py uses."""

    def __init__(
        self,
        store: dict[str, bytes],
        fail: bool = False,
        lstat_error: Exception | None = None,
        lstat_modes: dict[str, int] | None = None,
    ):
        self.store = store
        self.fail = fail
        self.lstat_error = lstat_error
        self.lstat_modes = dict(lstat_modes or {})
        self.mkdirs = []
        self.written: list[str] = []
        self.modes: dict[str, int] = {}
        self.renames: list[tuple[str, str]] = []

    async def makedirs(self, path, exist_ok=False):
        if self.fail:
            raise OSError("sftp refused")
        self.mkdirs.append(path)
        return None

    async def lstat(self, path):
        if self.lstat_error is not None:
            raise self.lstat_error
        if path in self.lstat_modes:
            return SimpleNamespace(permissions=self.lstat_modes[path])
        raise asyncssh.SFTPNoSuchFile(path)

    @contextlib.asynccontextmanager
    async def open(self, path, mode):
        if self.fail:
            raise OSError("sftp refused")
        if "w" in mode:
            buffer = bytearray()

            class _Handle:
                async def write(self, data):
                    buffer.extend(data)
                    return None

            try:
                yield _Handle()
            finally:
                self.store[path] = bytes(buffer)
                self.written.append(path)
        else:
            data = self.store[path]

            class _RHandle:
                async def read(self):
                    return data

            yield _RHandle()

    async def chmod(self, path, mode):
        if self.fail:
            raise OSError("sftp refused")
        self.modes[path] = mode

    async def readdir(self, path):
        return [
            _Entry(posixpath.basename(name))
            for name in self.store
            if posixpath.dirname(name) == path
        ]

    async def remove(self, path):
        self.store.pop(path, None)

    async def rename(self, oldpath, newpath):
        if self.fail:
            raise OSError("sftp refused")
        if oldpath in self.store:
            self.store[newpath] = self.store.pop(oldpath)
        if oldpath in self.written:
            self.written = [
                newpath if entry == oldpath else entry for entry in self.written
            ]
        if oldpath in self.modes:
            self.modes[newpath] = self.modes.pop(oldpath)
        self.renames.append((oldpath, newpath))


class _Entry:
    def __init__(self, filename):
        self.filename = filename


def _sftp_factory(store, fail=False, lstat_error=None, lstat_modes=None):
    def factory(conn):
        @contextlib.asynccontextmanager
        async def manager():
            yield _FakeSFTP(
                store,
                fail=fail,
                lstat_error=lstat_error,
                lstat_modes=lstat_modes,
            )

        return manager()

    return factory


class _FakeConn:
    def __init__(self, store):
        self.store = store
        self.commands: list[str] = []

    async def run(self, command, **kwargs):
        self.commands.append(command)
        # 'test -f <marker>' style probe: report presence from the store.
        if command.startswith("test -f "):
            path = command.split("test -f ", 1)[1].strip().strip("'\"")
            return _Result(0 if path in self.store else 1)
        return _Result(0)


class _LocalShellConn:
    """Run fallback commands with a real local shell and stdin semantics."""

    def __init__(self):
        self.commands: list[str] = []
        self.inputs: list[bytes | None] = []
        self.max_command_bytes = 0

    async def run(self, command, **kwargs):
        self.commands.append(command)
        self.max_command_bytes = max(
            self.max_command_bytes, len(command.encode("utf-8"))
        )
        stdin = kwargs.get("input")
        if isinstance(stdin, str):
            stdin = stdin.encode()
        self.inputs.append(stdin)
        process = await asyncio.create_subprocess_shell(
            command,
            stdin=(
                asyncio.subprocess.PIPE
                if stdin is not None
                else asyncio.subprocess.DEVNULL
            ),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate(stdin)
        return _Result(process.returncode, stdout, stderr)


def _bundle_target(tmp_path, **bundle_kwargs):
    return TargetConfig(
        name="rosi",
        user="agent",
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("rosi",), remote_port=2222
        ),
        client_key="/home/user/.ssh/key",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(source="computemcp-container", **bundle_kwargs),
    )


def test_load_bundle_has_provision_script_and_digest():
    contents = load_bundle("computemcp-container")
    names = {name for name, _ in contents.files}
    assert "computemcp-provision.sh" in names
    assert "computemcp-job.sh" in names
    assert len(contents.digest) == 64


def test_load_bundle_unknown_source_rejected():
    with pytest.raises(BundleError):
        load_bundle("does-not-exist")


def test_load_bundle_rejects_legacy_slurm_alias():
    with pytest.raises(BundleError):
        load_bundle("computemcp-slurm")


def test_resolve_deploy_dir_prefers_explicit_then_storage_root(tmp_path):
    explicit = _bundle_target(tmp_path, deploy_dir="/scratch/x/b")
    assert resolve_deploy_dir(explicit) == "/scratch/x/b"
    derived = _bundle_target(tmp_path)
    assert resolve_deploy_dir(derived) == "/scratch/agent/computemcp/bundle"


def test_resolve_deploy_dir_rejects_symbolic_host_home_state_overlap(tmp_path):
    from dataclasses import replace

    target = _bundle_target(tmp_path)
    bad = replace(
        target,
        container=replace(
            target.container,
            storage_root="/scratch/u",
            host_home="$HOME/rosi/state/agent",
        ),
    )
    with pytest.raises(
        BundleError, match="host_home.*overlaps the state path"
    ):
        resolve_deploy_dir(bad)

    bad_storage = replace(
        target,
        container=replace(
            target.container,
            storage_root="/scratch/u",
            host_home="~/u",
        ),
    )
    with pytest.raises(BundleError, match="host_home.*overlaps"):
        resolve_deploy_dir(bad_storage)


def test_environment_deployment_layout_rejects_configured_home_base_overlap(
    tmp_path,
):
    from dataclasses import replace

    from compute_mcp.bundle import (
        DeploymentLayoutError,
        environment_deployment_layout,
    )

    target = replace(_bundle_target(tmp_path), home_base="/scratch/agent")
    with pytest.raises(
        DeploymentLayoutError, match="configured home_base.*overlaps"
    ):
        environment_deployment_layout(
            target, "q1", "dev", principal="alpaka"
        )

    explicit_deploy = replace(
        _bundle_target(
            tmp_path, deploy_dir="/scratch/agent-homes/deploy"
        ),
        home_base="/scratch/agent-homes",
    )
    with pytest.raises(
        DeploymentLayoutError,
        match="configured home_base.*overlaps the deploy path",
    ):
        environment_deployment_layout(
            explicit_deploy, "q1", "dev", principal="alpaka"
        )

    compatible = replace(
        _bundle_target(tmp_path), home_base="/scratch/agent-homes"
    )
    layout = environment_deployment_layout(
        compatible, "q1", "dev", principal="alpaka"
    )
    assert layout.home_base == (
        "/scratch/agent-homes/rosi/queues/q1/environments/dev"
    )


def test_resolve_deploy_dir_rejects_home_base_ancestor_of_deploy(tmp_path):
    from dataclasses import replace

    target = _bundle_target(
        tmp_path, deploy_dir="/scratch/agent/computemcp/bundle"
    )
    bad = replace(target, home_base="/scratch/agent")
    with pytest.raises(BundleError, match="home_base.*overlaps"):
        resolve_deploy_dir(bad)

    explicit_deploy = _bundle_target(
        tmp_path, deploy_dir="/scratch/agent-homes/deploy"
    )
    bad_explicit = replace(
        explicit_deploy, home_base="/scratch/agent-homes"
    )
    with pytest.raises(
        BundleError, match="home_base.*overlaps the deploy path"
    ):
        resolve_deploy_dir(bad_explicit)

    good = replace(target, home_base="/scratch/agent-homes")
    assert resolve_deploy_dir(good) == "/scratch/agent/computemcp/bundle"


def test_resolve_deploy_dir_rejects_deploy_and_host_home_overlap(tmp_path):
    from dataclasses import replace

    state_path = "/scratch/agent/computemcp/rosi/state"
    for bad_deploy in (state_path, state_path + "/bundle"):
        target = _bundle_target(tmp_path, deploy_dir=bad_deploy)
        with pytest.raises(BundleError, match="overlaps the state path"):
            resolve_deploy_dir(target)
    target = _bundle_target(tmp_path)
    bad_host = replace(
        target,
        container=replace(
            target.container, host_home=state_path + "/agent"
        ),
    )
    with pytest.raises(BundleError, match="overlaps the state path"):
        resolve_deploy_dir(bad_host)


def test_provision_argv_prefers_explicit_command(tmp_path):
    target = _bundle_target(tmp_path)
    assert provision_argv(target, "provision") == (
        "bash",
        "/scratch/agent/computemcp/bundle/computemcp-provision.sh",
        "submit",
    )
    assert provision_argv(target, "stop") == (
        "bash",
        "/scratch/agent/computemcp/bundle/computemcp-provision.sh",
        "stop",
    )


def test_provision_argv_explicit_command_wins(tmp_path):
    target = _bundle_target(tmp_path)
    object.__setattr__(target, "provision_command", ("/custom/prov.sh",))
    object.__setattr__(target, "close_command", ("/custom/close.sh",))
    assert provision_argv(target, "provision") == ("/custom/prov.sh",)
    assert provision_argv(target, "stop") == ("/custom/close.sh",)


@pytest.mark.asyncio
async def test_ensure_deployed_uploads_when_marker_absent(tmp_path, caplog):
    target = _bundle_target(tmp_path)
    contents = load_bundle("computemcp-container")
    store: dict[str, bytes] = {}
    conn = _FakeConn(store)
    deploy_dir = resolve_deploy_dir(target)
    sftps: list[_FakeSFTP] = []

    def factory(_conn):
        @contextlib.asynccontextmanager
        async def manager():
            sftp = _FakeSFTP(store)
            sftps.append(sftp)
            yield sftp

        return manager()

    with caplog.at_level(logging.WARNING, logger="compute_mcp.bundle"):
        await ensure_deployed(conn, target, sftp_factory=factory)

    marker_path = posixpath.join(deploy_dir, marker_name(contents.digest))
    expected_paths = {
        posixpath.join(deploy_dir, name) for name, _ in contents.files
    } | {marker_path}
    assert len(sftps) == 1
    assert set(sftps[0].written) == expected_paths
    assert set(store) == expected_paths
    assert store[posixpath.join(deploy_dir, "computemcp-provision.sh")].startswith(
        b"#!/usr/bin/env bash"
    )
    assert not any("base64 -d" in command for command in conn.commands)
    assert not [
        record
        for record in caplog.records
        if record.name == "compute_mcp.bundle" and record.levelno >= logging.WARNING
    ]


@pytest.mark.asyncio
async def test_deploy_treats_sftp_no_such_path_as_absent(tmp_path):
    target = _bundle_target(tmp_path)
    contents = load_bundle("computemcp-container")
    store: dict[str, bytes] = {}
    conn = _FakeConn(store)
    sftp = _sftp_factory(
        store, lstat_error=asyncssh.SFTPNoSuchPath("No such path")
    )

    await ensure_deployed(conn, target, sftp_factory=sftp)

    marker_path = posixpath.join(
        resolve_deploy_dir(target), marker_name(contents.digest)
    )
    assert marker_path in store
    assert not any("base64 -d" in command for command in conn.commands)


@pytest.mark.asyncio
async def test_ensure_deployed_skips_when_marker_matches(tmp_path):
    target = _bundle_target(tmp_path)
    digest = load_bundle("computemcp-container").digest
    store = {posixpath.join(resolve_deploy_dir(target), marker_name(digest)): b""}
    conn = _FakeConn(store)

    def exploding_factory(_conn):
        raise AssertionError("SFTP must not be used when the marker matches")

    await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert conn.commands and conn.commands[0].startswith("test -f ")


@pytest.mark.asyncio
async def test_auto_deploy_false_never_uploads(tmp_path):
    target = _bundle_target(tmp_path, auto_deploy=False)
    store: dict[str, bytes] = {}
    conn = _FakeConn(store)

    def exploding_factory(_conn):
        raise AssertionError("auto-deploy=false must not upload")

    await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert store == {}


@pytest.mark.asyncio
async def test_ensure_deployed_falls_back_to_base64(tmp_path):
    target = _bundle_target(tmp_path)
    store: dict[str, bytes] = {}
    conn = _FakeConn(store)
    sftp = _sftp_factory(store, fail=True)

    await ensure_deployed(conn, target, sftp_factory=sftp)

    # The shell path decoded base64 payloads; the connection saw base64 commands.
    assert any("base64 -d" in command for command in conn.commands)
    digest = load_bundle("computemcp-container").digest
    marker_path = posixpath.join(resolve_deploy_dir(target), marker_name(digest))
    assert any(digest in command for command in conn.commands)


@pytest.mark.asyncio
async def test_shell_fallback_refuses_symlink(monkeypatch):
    """The base64 fallback must not write through a planted symlink."""
    from compute_mcp import bundle as bundle_module

    commands: list[str] = []

    class _Conn:
        async def run(self, command, **kwargs):
            commands.append(command)
            return _Result(0)

    async def fake_run(conn, command, timeout=120.0, stdin=None):
        return await conn.run(command)

    contents = load_bundle("computemcp-container")
    # The generated write command must contain a symlink guard.
    await bundle_module._deploy_shell(
        _Conn(), "/scratch/agent/computemcp/bundle", contents,
        marker_name(contents.digest), fake_run,
    )
    writes = [c for c in commands if "base64 -d" in c]
    assert writes and all("[ -L " in command for command in writes)
    # No write command may bypass the guard.
    assert all("refusing symlink" in command for command in writes)


@pytest.mark.asyncio
async def test_shell_fallback_streams_large_bundle_without_giant_argv(
    tmp_path,
):
    """A >150KB base64 payload deploys via stdin with a short argv and atomically."""
    deploy_dir = tmp_path / "remote-bundle"
    target = _bundle_target(tmp_path, deploy_dir=str(deploy_dir))
    contents = load_bundle("computemcp-container")
    ops = dict(contents.files)["computemcp-slurm-ops.py"]
    assert len(base64.b64encode(ops)) > 150_000

    conn = _LocalShellConn()
    await ensure_deployed(conn, target, sftp_factory=_sftp_factory({}, fail=True))

    # The payload travels over stdin; no single command argument approaches
    # Linux MAX_ARG_STRLEN (131072 bytes).
    assert conn.max_command_bytes < 65_536
    assert max(len(data or b"") for data in conn.inputs) > 150_000
    for name, data in contents.files:
        path = deploy_dir / name
        assert path.read_bytes() == data
        expected = 0o700 if name in bundle_module._EXECUTABLE else 0o600
        assert stat_module.S_IMODE(path.stat().st_mode) == expected
    marker = deploy_dir / marker_name(contents.digest)
    assert marker.read_text() == contents.digest
    assert stat_module.S_IMODE(marker.stat().st_mode) == 0o600
    assert not list(deploy_dir.glob(".computemcp-tmp.*"))


@pytest.mark.asyncio
async def test_shell_fallback_failure_preserves_target_and_cleans_temp(tmp_path):
    deploy_dir = tmp_path / "remote-bundle"
    deploy_dir.mkdir()
    target_path = deploy_dir / "computemcp-job.sh"
    target_path.write_bytes(b"old bundle")
    old_marker = deploy_dir / marker_name("old")
    old_marker.write_bytes(b"old")
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    class _CorruptingConn(_LocalShellConn):
        async def run(self, command, **kwargs):
            if "base64 -d" in command:
                kwargs = dict(kwargs, input=b"not base64!\n")
            return await super().run(command, **kwargs)

    with pytest.raises(BundleError) as excinfo:
        await bundle_module._deploy_shell(
            _CorruptingConn(),
            str(deploy_dir),
            contents,
            "marker",
            bundle_module._run,
        )
    assert "could not write computemcp-job.sh" in str(excinfo.value)
    assert "invalid input" in str(excinfo.value)
    assert target_path.read_bytes() == b"old bundle"
    assert not old_marker.exists()
    assert not list(deploy_dir.glob(".computemcp-tmp.*"))


@pytest.mark.asyncio
async def test_shell_fallback_real_shell_refuses_symlink(tmp_path):
    deploy_dir = tmp_path / "remote-bundle"
    deploy_dir.mkdir()
    victim = tmp_path / "victim"
    victim.write_bytes(b"untouched")
    target_path = deploy_dir / "computemcp-job.sh"
    target_path.symlink_to(victim)
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    with pytest.raises(BundleError) as excinfo:
        await bundle_module._deploy_shell(
            _LocalShellConn(),
            str(deploy_dir),
            contents,
            "marker",
            bundle_module._run,
        )
    assert "refusing symlink" in str(excinfo.value)
    assert victim.read_bytes() == b"untouched"
    assert target_path.is_symlink()
    assert not list(deploy_dir.glob(".computemcp-tmp.*"))


@pytest.mark.asyncio
async def test_shell_fallback_real_shell_refuses_directory_target(tmp_path):
    deploy_dir = tmp_path / "remote-bundle"
    deploy_dir.mkdir()
    target_path = deploy_dir / "computemcp-job.sh"
    target_path.mkdir()
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    with pytest.raises(BundleError) as excinfo:
        await bundle_module._deploy_shell(
            _LocalShellConn(),
            str(deploy_dir),
            contents,
            "marker",
            bundle_module._run,
        )
    assert "directory" in str(excinfo.value)
    assert target_path.is_dir()
    assert not list(deploy_dir.glob(".computemcp-tmp.*"))


@pytest.mark.asyncio
async def test_shell_fallback_real_shell_refuses_marker_symlink(tmp_path):
    deploy_dir = tmp_path / "remote-bundle"
    deploy_dir.mkdir()
    victim = tmp_path / "victim"
    victim.write_bytes(b"untouched")
    marker_path = deploy_dir / "marker"
    marker_path.symlink_to(victim)
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    with pytest.raises(BundleError) as excinfo:
        await bundle_module._deploy_shell(
            _LocalShellConn(),
            str(deploy_dir),
            contents,
            "marker",
            bundle_module._run,
        )
    assert "refusing symlink" in str(excinfo.value)
    assert victim.read_bytes() == b"untouched"
    assert marker_path.is_symlink()
    assert not list(deploy_dir.glob(".computemcp-tmp.*"))


@pytest.mark.asyncio
async def test_shell_fallback_real_shell_refuses_marker_directory(tmp_path):
    deploy_dir = tmp_path / "remote-bundle"
    deploy_dir.mkdir()
    marker_path = deploy_dir / "marker"
    marker_path.mkdir()
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    with pytest.raises(BundleError) as excinfo:
        await bundle_module._deploy_shell(
            _LocalShellConn(),
            str(deploy_dir),
            contents,
            "marker",
            bundle_module._run,
        )
    assert "directory" in str(excinfo.value)
    assert marker_path.is_dir()
    assert not list(deploy_dir.glob(".computemcp-tmp.*"))


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["symlink", "directory"])
async def test_sftp_deploy_refuses_unsafe_file_target(tmp_path, kind):
    deploy_dir = "/remote/bundle"
    target = posixpath.join(deploy_dir, "computemcp-job.sh")
    mode = (
        stat_module.S_IFLNK | 0o777
        if kind == "symlink"
        else stat_module.S_IFDIR | 0o755
    )
    store: dict[str, bytes] = {}
    factory = _sftp_factory(store, lstat_modes={target: mode})
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    with pytest.raises(BundleError) as excinfo:
        await bundle_module._deploy_sftp(
            factory, None, deploy_dir, contents, "marker"
        )
    assert kind in str(excinfo.value)
    assert target not in store


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["symlink", "directory"])
async def test_sftp_deploy_refuses_unsafe_marker_target(tmp_path, kind):
    deploy_dir = "/remote/bundle"
    marker_path = posixpath.join(deploy_dir, "marker")
    mode = (
        stat_module.S_IFLNK | 0o777
        if kind == "symlink"
        else stat_module.S_IFDIR | 0o755
    )
    store: dict[str, bytes] = {}
    factory = _sftp_factory(store, lstat_modes={marker_path: mode})
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    with pytest.raises(BundleError) as excinfo:
        await bundle_module._deploy_sftp(
            factory, None, deploy_dir, contents, "marker"
        )
    assert kind in str(excinfo.value)
    assert marker_path not in store


@pytest.mark.asyncio
async def test_sftp_deploy_publishes_marker_atomically():
    deploy_dir = "/remote/bundle"
    marker_path = posixpath.join(deploy_dir, "marker")
    store: dict[str, bytes] = {}
    sftps: list[_FakeSFTP] = []

    def factory(_conn):
        @contextlib.asynccontextmanager
        async def manager():
            sftp = _FakeSFTP(store)
            sftps.append(sftp)
            yield sftp

        return manager()

    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )
    await bundle_module._deploy_sftp(
        factory, None, deploy_dir, contents, "marker"
    )
    assert store[marker_path] == b"deadbeef"
    marker_renames = [
        (oldpath, newpath)
        for oldpath, newpath in sftps[0].renames
        if newpath == marker_path
    ]
    assert len(marker_renames) == 1
    oldpath, newpath = marker_renames[0]
    assert ".computemcp-tmp." in oldpath
    assert newpath == marker_path
    assert sftps[0].modes[marker_path] == 0o600
    file_path = posixpath.join(deploy_dir, "computemcp-job.sh")
    assert file_path in store
    assert store[file_path] == b"new bundle\n"
    assert any(
        oldpath.startswith(deploy_dir + "/.computemcp-tmp.")
        and newpath == file_path
        for oldpath, newpath in sftps[0].renames
    )
    expected_mode = (
        0o700 if "computemcp-job.sh" in bundle_module._EXECUTABLE else 0o600
    )
    assert sftps[0].modes[file_path] == expected_mode
    assert not any(".computemcp-tmp." in path for path in store)


@pytest.mark.asyncio
async def test_sftp_deploy_failure_preserves_files_and_clears_previous_marker():
    deploy_dir = "/remote/bundle"
    first = posixpath.join(deploy_dir, "computemcp-a.sh")
    second = posixpath.join(deploy_dir, "computemcp-b.sh")
    old_marker = posixpath.join(deploy_dir, marker_name("old"))
    new_marker = posixpath.join(deploy_dir, marker_name("new"))
    store = {
        first: b"old a\n",
        second: b"old b\n",
        old_marker: b"old",
    }

    class _FailOnSecondChmodSFTP(_FakeSFTP):
        def __init__(self, store):
            super().__init__(store)
            self.chmod_calls = 0

        async def chmod(self, path, mode):
            self.chmod_calls += 1
            if self.chmod_calls == 2:
                raise OSError("chmod failed")
            await super().chmod(path, mode)

    def factory(_conn):
        @contextlib.asynccontextmanager
        async def manager():
            yield _FailOnSecondChmodSFTP(store)

        return manager()

    contents = bundle_module.BundleContents(
        (
            ("computemcp-a.sh", b"new a\n"),
            ("computemcp-b.sh", b"new b\n"),
        ),
        "new",
    )
    with pytest.raises(OSError, match="chmod failed"):
        await bundle_module._deploy_sftp(
            factory, None, deploy_dir, contents, marker_name("new")
        )

    assert old_marker not in store
    assert new_marker not in store
    assert store[first] == b"new a\n"
    assert store[second] == b"old b\n"
    assert not [path for path in store if ".computemcp-tmp." in path]


@pytest.mark.asyncio
async def test_sftp_deploy_removes_stale_markers():
    deploy_dir = "/remote/bundle"
    stale_marker = posixpath.join(deploy_dir, ".computemcp-bundle-old")
    new_marker = ".computemcp-bundle-new"
    marker_path = posixpath.join(deploy_dir, new_marker)
    bundle_file = posixpath.join(deploy_dir, "computemcp-job.sh")
    store: dict[str, bytes] = {
        stale_marker: b"old",
        bundle_file: b"previous bundle\n",
    }
    factory = _sftp_factory(store)
    contents = bundle_module.BundleContents(
        (("computemcp-job.sh", b"new bundle\n"),), "deadbeef"
    )

    await bundle_module._deploy_sftp(
        factory, None, deploy_dir, contents, new_marker
    )

    assert stale_marker not in store
    assert store[marker_path] == b"deadbeef"
    assert store[bundle_file] == b"new bundle\n"


@pytest.mark.parametrize(
    ("pattern_name", "valid", "invalid"),
    [
        ("_REQUEST_ID_RE", "req-1", "req-1\n"),
        ("_IDENT_RE", "part-1", "part-1\n"),
        ("_JOB_ID_RE", "job-1", "job-1\n"),
        ("_USER_RE", "site-u", "site-u\n"),
        ("_SCHEDULER_ID_RE", "12345", "12345\n"),
        (
            "_PLAN_DIGEST_RE",
            "sha256:" + "a" * 64,
            "sha256:" + "a" * 64 + "\n",
        ),
    ],
)
def test_identifier_patterns_reject_trailing_newline(
    pattern_name, valid, invalid
):
    pattern = getattr(bundle_module, pattern_name)
    assert pattern.match(valid)
    assert pattern.fullmatch(valid)
    assert pattern.match(invalid) is None
    assert pattern.fullmatch(invalid) is None


def test_ident_and_plan_digest_validators_reject_trailing_newline():
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        bundle_module._validate_optional_ident(
            "part-1\n", bundle_module._IDENT_RE, "invalid_partition"
        )
    assert excinfo.value.code == "invalid_partition"
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        bundle_module._validate_plan_digest(
            "sha256:" + "a" * 64 + "\n", required=True
        )
    assert excinfo.value.code == "invalid_plan_digest"


def test_public_key_for_reads_pub_file(tmp_path):
    key = tmp_path / "id_ed25519"
    key.write_text("PRIVATE\n")
    (tmp_path / "id_ed25519.pub").write_text("ssh-ed25519 AAAA test@host\n")
    target = _bundle_target(tmp_path)
    object.__setattr__(target, "client_key", str(key))
    assert public_key_for(target) == "ssh-ed25519 AAAA test@host"


def test_public_key_for_missing_key_returns_none(tmp_path):
    target = _bundle_target(tmp_path)
    assert public_key_for(target) is None


class _HomeConn:
    """Connection that answers the HOME probe and records run commands."""

    def __init__(self, home="/home/remote"):
        self.home = home
        self.commands = []

    async def run(self, command, **kwargs):
        self.commands.append(command)
        if command == bundle_module.HOME_COMMAND:
            return _Result(0, self.home.encode())
        if command.startswith("test -f "):
            return _Result(1)  # marker absent -> deploy
        return _Result(0)


@pytest.mark.asyncio
async def test_resolve_remote_dir_expands_home():
    from compute_mcp.bundle import resolve_remote_dir

    conn = _HomeConn("/home/remote")
    assert await resolve_remote_dir(conn, "$HOME/computemcp") == "/home/remote/computemcp"
    assert await resolve_remote_dir(conn, "~/computemcp") == "/home/remote/computemcp"
    assert await resolve_remote_dir(conn, "$HOME") == "/home/remote"
    assert await resolve_remote_dir(conn, "/abs/x") == "/abs/x"


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["$HOME/computemcp", "~/computemcp"])
async def test_resolve_remote_dir_expands_home_to_physical_path(tmp_path, value):
    """A symlinked home resolves to its physical path for deploy-dir checks."""
    from compute_mcp.bundle import resolve_remote_dir

    physical = tmp_path / "data" / "home"
    physical.mkdir(parents=True)
    link = tmp_path / "home"
    link.symlink_to(physical)

    class _SymlinkHomeConn:
        async def run(self, command, **kwargs):
            process = await asyncio.create_subprocess_shell(
                command,
                env={**os.environ, "HOME": str(link)},
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await process.communicate()
            return _Result(process.returncode, stdout, stderr)

    resolved = await resolve_remote_dir(_SymlinkHomeConn(), value)
    assert resolved == f"{physical.resolve()}/computemcp"


@pytest.mark.asyncio
async def test_resolve_remote_dir_rejects_relative():
    from compute_mcp.bundle import BundleError, resolve_remote_dir

    with pytest.raises(BundleError):
        await resolve_remote_dir(_HomeConn(), "relative/path")


@pytest.mark.asyncio
async def test_ensure_deployed_expands_home_for_sftp(tmp_path):
    from compute_mcp.bundle import ensure_deployed, load_bundle, marker_name

    target = _bundle_target(tmp_path, deploy_dir="$HOME/computemcp/bundle")
    store: dict[str, bytes] = {}
    sftp = _sftp_factory(store)
    conn = _HomeConn("/home/remote")
    resolved = await ensure_deployed(conn, target, sftp_factory=sftp)
    assert resolved == "/home/remote/computemcp/bundle"
    digest = load_bundle("computemcp-container").digest
    assert f"/home/remote/computemcp/bundle/{marker_name(digest)}" in store


@pytest.mark.asyncio
async def test_ensure_deployed_reuses_supplied_remote_home(tmp_path):
    from dataclasses import replace
    from compute_mcp.bundle import ensure_deployed

    target = _bundle_target(tmp_path, deploy_dir="/scratch/operator/bundle")
    target = replace(
        target,
        container=replace(
            target.container,
            storage_root="/scratch/operator/store",
            host_home="$HOME/computemcp-homes/rosi/home",
        ),
    )
    store: dict[str, bytes] = {}
    conn = _HomeConn("/home/remote")
    resolved = await ensure_deployed(
        conn,
        target,
        sftp_factory=_sftp_factory(store),
        remote_home="/home/remote",
    )
    assert resolved == "/scratch/operator/bundle"
    assert bundle_module.HOME_COMMAND not in conn.commands


@pytest.mark.asyncio
async def test_ensure_deployed_accepts_symbolic_direct_roots(tmp_path):
    from dataclasses import replace

    target = _bundle_target(tmp_path, deploy_dir="$HOME/computemcp/bundle")
    target = replace(
        target,
        home_base="$HOME/computemcp-homes",
        container=replace(
            target.container,
            storage_root="$HOME/computemcp",
            host_home="$HOME/host-home",
        ),
    )
    store: dict[str, bytes] = {}
    conn = _HomeConn("/home/remote")
    resolved = await ensure_deployed(
        conn, target, sftp_factory=_sftp_factory(store)
    )
    assert resolved == "/home/remote/computemcp/bundle"
    assert conn.commands.count(bundle_module.HOME_COMMAND) == 1
    digest = load_bundle("computemcp-container").digest
    assert f"/home/remote/computemcp/bundle/{marker_name(digest)}" in store


@pytest.mark.asyncio
async def test_ensure_deployed_derives_default_deploy_and_home_from_symbolic_root(
    tmp_path,
):
    from dataclasses import replace

    target = _bundle_target(tmp_path)
    target = replace(
        target,
        container=replace(target.container, storage_root="$HOME/computemcp"),
    )
    store: dict[str, bytes] = {}
    conn = _HomeConn("/home/remote")
    resolved = await ensure_deployed(
        conn, target, sftp_factory=_sftp_factory(store)
    )
    assert resolved == "/home/remote/computemcp/bundle"
    digest = load_bundle("computemcp-container").digest
    assert f"/home/remote/computemcp/bundle/{marker_name(digest)}" in store


@pytest.mark.asyncio
async def test_ensure_deployed_rejects_resolved_symbolic_storage_root_overlap(
    tmp_path,
):
    from dataclasses import replace

    target = _bundle_target(tmp_path, deploy_dir="/scratch/foo/bar")
    target = replace(
        target,
        container=replace(target.container, storage_root="$HOME/x"),
    )
    conn = _HomeConn("/scratch/foo/bar")

    def exploding_factory(_conn):
        raise AssertionError("resolved storage-root overlap must reject before SFTP")

    with pytest.raises(BundleError, match="overlaps the state path"):
        await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert conn.commands == [bundle_module.HOME_COMMAND]


@pytest.mark.asyncio
async def test_ensure_deployed_rejects_resolved_symbolic_home_base_overlap(
    tmp_path,
):
    from dataclasses import replace

    target = _bundle_target(tmp_path, deploy_dir="/scratch/foo")
    target = replace(
        target,
        home_base="$HOME/a",
        container=replace(target.container, storage_root="/scratch/u"),
    )
    conn = _HomeConn("/scratch/foo")

    def exploding_factory(_conn):
        raise AssertionError("resolved home_base overlap must reject before SFTP")

    with pytest.raises(BundleError, match="overlaps the home_base path"):
        await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert conn.commands == [bundle_module.HOME_COMMAND]


@pytest.mark.asyncio
async def test_ensure_deployed_rejects_resolved_home_base_inside_storage_root(
    tmp_path,
):
    from dataclasses import replace

    target = _bundle_target(tmp_path, deploy_dir="/scratch/foo")
    target = replace(
        target,
        home_base="$HOME/computemcp-homes",
        container=replace(target.container, storage_root="/work"),
    )
    conn = _HomeConn("/work/alice")

    def exploding_factory(_conn):
        raise AssertionError(
            "resolved home_base/storage-root overlap must reject before SFTP"
        )

    with pytest.raises(
        BundleError, match="home_base.*overlaps the storage-root path"
    ):
        await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert conn.commands == [bundle_module.HOME_COMMAND]


@pytest.mark.asyncio
async def test_ensure_deployed_rejects_resolved_host_home_covering_home_base(
    tmp_path,
):
    from dataclasses import replace

    target = _bundle_target(tmp_path)
    target = replace(
        target,
        home_base="$HOME/computemcp-homes",
        container=replace(
            target.container,
            storage_root="/scratch/u",
            host_home="/work/alice",
        ),
    )
    conn = _HomeConn("/work/alice")

    def exploding_factory(_conn):
        raise AssertionError(
            "resolved host_home/home_base overlap must reject before SFTP"
        )

    with pytest.raises(
        BundleError, match="host_home.*overlaps the workspace root"
    ):
        await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert conn.commands == [bundle_module.HOME_COMMAND]


@pytest.mark.asyncio
async def test_ensure_deployed_rejects_resolved_home_deploy_into_state_before_remote_ops(
    tmp_path,
):
    """Unknown remote HOME must not turn $HOME into the absolute state tree."""
    state_path = "/scratch/agent/computemcp/rosi/state"
    target = _bundle_target(tmp_path, deploy_dir="$HOME/agent/state")
    conn = _HomeConn(state_path)
    store: dict[str, bytes] = {}

    def exploding_factory(_conn):
        raise AssertionError("resolved state overlap must reject before SFTP")

    with pytest.raises(BundleError, match="overlaps the state path"):
        await ensure_deployed(conn, target, sftp_factory=exploding_factory)

    assert conn.commands == [bundle_module.HOME_COMMAND]
    assert not any(command.startswith("test -f ") for command in conn.commands)
    assert not any(command.startswith("mkdir -p ") for command in conn.commands)
    assert store == {}


@pytest.mark.asyncio
async def test_ensure_deployed_rejects_symbolic_host_home_overlap_before_remote_ops(
    tmp_path,
):
    from dataclasses import replace

    target = _bundle_target(tmp_path)
    target = replace(
        target,
        container=replace(
            target.container,
            storage_root="/scratch/u",
            host_home="$HOME/rosi/state/agent",
        ),
    )
    conn = _HomeConn("/scratch/u")

    def exploding_factory(_conn):
        raise AssertionError("host_home overlap must reject before SFTP")

    with pytest.raises(
        BundleError, match="host_home.*overlaps the state path"
    ):
        await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert conn.commands == []


@pytest.mark.asyncio
async def test_ensure_deployed_rejects_unresolved_symbolic_state_overlap_early(
    tmp_path,
):
    target = _bundle_target(tmp_path, deploy_dir="$HOME/rosi/state/bundle")
    conn = _HomeConn("/scratch/agent/computemcp")

    def exploding_factory(_conn):
        raise AssertionError("symbolic state overlap must reject before SFTP")

    with pytest.raises(BundleError, match="overlaps the state path"):
        await ensure_deployed(conn, target, sftp_factory=exploding_factory)
    assert conn.commands == []


@pytest.mark.asyncio
async def test_ensure_deployed_accepts_clearly_disjoint_absolute_paths(tmp_path):
    target = _bundle_target(tmp_path, deploy_dir="/scratch/remote/bundle")
    store: dict[str, bytes] = {}
    conn = _HomeConn("/home/remote")
    resolved = await ensure_deployed(
        conn, target, sftp_factory=_sftp_factory(store)
    )
    assert resolved == "/scratch/remote/bundle"
    digest = load_bundle("computemcp-container").digest
    assert f"/scratch/remote/bundle/{marker_name(digest)}" in store
    assert any(command.startswith("mkdir -p ") for command in conn.commands)


class _CloseTrackingSFTP:
    def __init__(self, events):
        self.events = events

    def exit(self):
        self.events.append("exit")

    async def wait_closed(self):
        self.events.append("wait_closed")


class _SftpStartConn:
    def __init__(self, events):
        self.events = events

    async def start_sftp_client(self):
        self.events.append("start")
        return _CloseTrackingSFTP(self.events)


@pytest.mark.asyncio
async def test_sftp_client_waits_for_the_channel_to_close():
    """The next route command must not race a still-open SFTP channel.

    A login node can cap session channels per connection at one.  Closing the
    SFTP client is asynchronous, so the context manager has to wait for the
    channel to disappear before its caller opens the next session channel.
    """
    from compute_mcp.bundle import _sftp_client

    events: list[str] = []
    async with _sftp_client(_SftpStartConn(events)) as client:
        assert isinstance(client, _CloseTrackingSFTP)
        events.append("body")
    events.append("after")

    assert events == ["start", "body", "exit", "wait_closed", "after"]


@pytest.mark.asyncio
async def test_ensure_deployed_creates_the_dir_before_opening_sftp(tmp_path):
    """mkdir -p runs first, so sftp.makedirs() never has to create parents.

    A failed parent creation surfaced as a bare "No such file"; doing it over
    the exec channel reports the real error and keeps the SFTP step simple.
    """
    target = _bundle_target(tmp_path)
    deploy_dir = resolve_deploy_dir(target)
    store: dict[str, bytes] = {}
    events: list[tuple[str, str]] = []

    class _Conn:
        async def run(self, command, **kwargs):
            events.append(("run", command))
            if command.startswith("test -f "):
                return _Result(1)
            return _Result(0)

    def factory(_conn):
        @contextlib.asynccontextmanager
        async def manager():
            events.append(("sftp", ""))
            yield _FakeSFTP(store)

        return manager()

    await ensure_deployed(_Conn(), target, sftp_factory=factory)

    mkdirs = [c for k, c in events if k == "run" and c.startswith("mkdir -p ")]
    assert mkdirs == [f"mkdir -p {deploy_dir}"]
    assert events.index(("run", mkdirs[0])) < events.index(("sftp", ""))


@pytest.mark.asyncio
async def test_ensure_deployed_reports_a_real_mkdir_error(tmp_path):
    target = _bundle_target(tmp_path)
    deploy_dir = resolve_deploy_dir(target)

    class _Conn:
        async def run(self, command, **kwargs):
            if command.startswith("test -f "):
                return _Result(1)
            return _Result(1, stderr=b"Permission denied")

    with pytest.raises(BundleError) as excinfo:
        await ensure_deployed(_Conn(), target, sftp_factory=_sftp_factory({}))
    message = str(excinfo.value)
    assert "cannot create deploy dir" in message
    assert deploy_dir in message
    assert "Permission denied" in message


@pytest.mark.asyncio
async def test_ensure_deployed_keeps_both_deploy_errors(tmp_path):
    """A failed fallback must not hide the original SFTP failure."""
    target = _bundle_target(tmp_path)
    deploy_dir = resolve_deploy_dir(target)

    class _Conn:
        async def run(self, command, **kwargs):
            if command.startswith("test -f "):
                return _Result(1)
            if "base64 -d" in command:
                return _Result(1, stderr=b"disk full")
            return _Result(0)

    with pytest.raises(BundleError) as excinfo:
        await ensure_deployed(
            _Conn(), target, sftp_factory=_sftp_factory({}, fail=True)
        )
    message = str(excinfo.value)
    assert deploy_dir in message
    assert "sftp refused" in message
    assert "base64 fallback" in message
    assert "could not write" in message


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error_type", "reason"),
    [
        (asyncssh.SFTPPermissionDenied, "permission denied"),
        (asyncssh.SFTPFailure, "server failure"),
    ],
    ids=["permission-denied", "sftp-failure"],
)
async def test_lstat_sftp_errors_fall_back_and_preserve_error(
    tmp_path, error_type, reason
):
    target = _bundle_target(tmp_path)
    deploy_dir = resolve_deploy_dir(target)
    commands: list[str] = []

    class _Conn:
        async def run(self, command, **kwargs):
            commands.append(command)
            if command.startswith("test -f "):
                return _Result(1)
            if "base64 -d" in command:
                return _Result(1, stderr=b"disk full")
            return _Result(0)

    with pytest.raises(BundleError) as excinfo:
        await ensure_deployed(
            _Conn(),
            target,
            sftp_factory=_sftp_factory({}, lstat_error=error_type(reason)),
        )
    message = str(excinfo.value)
    assert deploy_dir in message
    assert f"SFTP: {reason}" in message
    assert "base64 fallback" in message
    assert "could not write" in message
    assert any("base64 -d" in command for command in commands)


@pytest.mark.asyncio
async def test_run_retries_a_refused_route_channel(monkeypatch):
    """A refused session channel is transient on a single-session route."""
    import asyncio

    import asyncssh

    from compute_mcp import bundle as bundle_module

    async def _no_sleep(*_args, **_kwargs):
        return None

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    class _Conn:
        def __init__(self):
            self.calls = 0

        async def run(self, command, **kwargs):
            self.calls += 1
            if self.calls == 1:
                raise asyncssh.ChannelOpenError(
                    asyncssh.OPEN_CONNECT_FAILED, "open failed"
                )
            return _Result(0)

    conn = _Conn()
    result = await bundle_module._run(conn, "mkdir -p /scratch/x")
    assert conn.calls == 2
    assert result.exit_status == 0


def test_bundle_ships_stage_helpers_and_relay_job_options():
    """The deployed bundle exposes every stage helper and the relay flags.

    Packaging regression guard: a stage or helper that is not shipped cannot be
    deployed.  The relay must accept an explicit job id and endpoint file so
    several relays can run on one login node.
    """
    contents = load_bundle("computemcp-container")
    files = dict(contents.files)
    assert "computemcp-relay.py" in files
    assert "computemcp-container.sh" in files

    provision = files["computemcp-provision.sh"].decode("utf-8")
    for action in ("prepare", "submit", "observe", "attach", "cancel", "detach", "stop"):
        assert action in provision, action
    relay = files["computemcp-relay.py"].decode("utf-8")
    assert "--job-id" in relay
    assert "--ready-file" in relay
    container = files["computemcp-container.sh"].decode("utf-8")
    assert "--writable-tmpfs" in container
    assert "container.port" in container


_REPO = Path(__file__).resolve().parent.parent
_BUNDLE_FILES = (
    "computemcp-provision.sh",
    "computemcp-container.sh",
    "computemcp-job.sh",
    "computemcp-relay.py",
    "computemcp-mux.py",
    "computemcp-slurm-ops.py",
)


@pytest.fixture(scope="module")
def built_wheel(tmp_path_factory):
    """Build the project wheel from a throwaway copy of the source tree.

    Building in a copy keeps ``build/`` and ``*.egg-info`` out of the checkout.
    The build is offline: dependencies are skipped and isolation is disabled.
    """
    pytest.importorskip("setuptools")
    pytest.importorskip("wheel")

    root = tmp_path_factory.mktemp("wheel-src")
    shutil.copy2(_REPO / "pyproject.toml", root / "pyproject.toml")
    shutil.copytree(
        _REPO / "src",
        root / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo"),
    )
    wheel_dir = root / "dist"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            str(root),
            "--no-deps",
            "--no-build-isolation",
            "--wheel-dir",
            str(wheel_dir),
        ],
        capture_output=True,
        text=True,
        timeout=300,
    )
    if result.returncode != 0:
        pytest.skip(f"wheel build unavailable: {result.stderr.strip()[-500:]}")
    wheels = sorted(wheel_dir.glob("*.whl"))
    assert len(wheels) == 1, wheels
    return wheels[0]


def test_package_data_ships_mux_helper_in_built_wheel(built_wheel):
    """Every bundle helper, including computemcp-mux.py, is in the wheel.

    The gateway deploys the wheel's own package data; a helper missing from
    the wheel cannot be uploaded, so the mux has to be asserted explicitly
    rather than inferred from the source tree listing.
    """
    with zipfile.ZipFile(built_wheel) as archive:
        names = set(archive.namelist())
    for helper in _BUNDLE_FILES:
        member = f"compute_mcp/bundles/computemcp-slurm/{helper}"
        assert member in names, (member, sorted(names))


def test_load_bundle_exposes_mux_helper():
    """The runtime bundle loader returns the mux alongside the other helpers."""
    contents = load_bundle("computemcp-container")
    files = dict(contents.files)
    for helper in _BUNDLE_FILES:
        assert helper in files, sorted(files)


@pytest.mark.asyncio
async def test_t04_bundle_ships_typed_helper_manifest_revision_and_modes(tmp_path):
    """The shipped bundle carries the typed helper and matching manifest."""
    from compute_mcp.bundle import (
        load_bundle_manifest,
        slurm_ops_helper_argv,
    )

    manifest = load_bundle_manifest("computemcp-container")
    contents = load_bundle("computemcp-container")
    files = dict(contents.files)
    assert contents.manifest == manifest
    assert manifest.helper == "computemcp-slurm-ops.py"
    assert manifest.helper_protocol == 1
    assert manifest.min_helper_protocol == 1
    assert manifest.renderer_revision == "computemcp-slurm-renderer-v3"
    assert manifest.parser_version == "computemcp-slurm-ops-parser-v8"
    assert manifest.job_name_binding_v1 is True
    assert manifest.stdout_stderr_separated is True
    assert manifest.test_only_estimate is True
    assert manifest.build_manifest_v2 is True
    assert manifest.parser_versions["squeue"] == "squeue-delimited-v4"
    assert manifest.parser_versions["sacct"] == "sacct-delimited-v4"
    assert manifest.parser_versions["squeue_binding"] == "squeue-binding-v4"
    assert manifest.parser_versions["sacct_binding"] == "sacct-binding-v4"
    assert frozenset(manifest.operations) == frozenset(
        {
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
    )
    assert set(manifest.files) == set(files)
    for legacy in _BUNDLE_FILES:
        assert legacy in files
    assert "computemcp-slurm-ops.py" in files
    assert "bundle-manifest.json" in files
    # The manifest is part of the content digest (a stale marker re-deploys).
    expected = bundle_module._digest(
        [(name, files[name]) for name in sorted(files)]
    )
    assert contents.digest == expected
    assert slurm_ops_helper_argv("/scratch/agent/bundle") == (
        "python3",
        "/scratch/agent/bundle/computemcp-slurm-ops.py",
    )

    target = _bundle_target(tmp_path)
    store: dict[str, bytes] = {}
    conn = _FakeConn(store)
    deploy_dir = resolve_deploy_dir(target)

    sftps: list[_FakeSFTP] = []

    def factory(_conn):
        @contextlib.asynccontextmanager
        async def manager():
            sftp = _FakeSFTP(store)
            sftps.append(sftp)
            yield sftp

        return manager()

    await ensure_deployed(conn, target, sftp_factory=factory)
    modes = sftps[0].modes
    assert modes[
        posixpath.join(deploy_dir, "computemcp-slurm-ops.py")
    ] == 0o700
    assert modes[
        posixpath.join(deploy_dir, "bundle-manifest.json")
    ] == 0o600
    assert modes[
        posixpath.join(deploy_dir, "computemcp-provision.sh")
    ] == 0o700
    assert modes[
        posixpath.join(deploy_dir, "computemcp-relay.py")
    ] == 0o600
    assert store[posixpath.join(deploy_dir, "bundle-manifest.json")] == (
        files["bundle-manifest.json"]
    )
    assert store[posixpath.join(deploy_dir, "computemcp-slurm-ops.py")] == (
        files["computemcp-slurm-ops.py"]
    )
    assert posixpath.join(
        deploy_dir, marker_name(contents.digest)
    ) in store


def test_wire_manifest_requires_current_capabilities_and_rejects_legacy_fields():
    from compute_mcp.bundle import CapabilitySet, load_bundle_manifest

    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.job_name_binding_v1 is True
    assert manifest.stdout_stderr_separated is True
    assert manifest.test_only_estimate is True
    assert manifest.parser_versions["squeue"] == "squeue-delimited-v4"
    raw = json.loads(
        (
            Path(bundle_module.__file__).resolve().parent
            / "bundles"
            / "computemcp-slurm"
            / "bundle-manifest.json"
        ).read_text(encoding="utf-8")
    )
    names, data = bundle_module._read_bundle_files("computemcp-container")
    for key in (
        "job_name_binding_v1",
        "stdout_stderr_separated",
        "test_only_estimate",
        "job_artifacts_v1",
        "data_source_create_v1",
        "parser_versions",
    ):
        old_raw = dict(raw)
        old_raw.pop(key)
        old_data = dict(data)
        old_data["bundle-manifest.json"] = json.dumps(old_raw).encode("utf-8")
        with pytest.raises(BundleError):
            bundle_module._parse_manifest("computemcp-container", names, old_data)

    bad = dict(raw)
    bad["job_name_binding_v1"] = "yes"
    bad_data = dict(data)
    bad_data["bundle-manifest.json"] = json.dumps(bad).encode("utf-8")
    with pytest.raises(BundleError):
        bundle_module._parse_manifest("computemcp-container", names, bad_data)
    legacy = dict(raw)
    legacy["legacy_actions"] = ["provision"]
    legacy_data = dict(data)
    legacy_data["bundle-manifest.json"] = json.dumps(legacy).encode("utf-8")
    with pytest.raises(BundleError):
        bundle_module._parse_manifest("computemcp-container", names, legacy_data)

    caps = CapabilitySet(
        target="site",
        operations=frozenset({"INSPECT"}),
        job_name_binding_v1=manifest.job_name_binding_v1,
        stdout_stderr_separated=manifest.stdout_stderr_separated,
        test_only_estimate=manifest.test_only_estimate,
        job_artifacts_v1=manifest.job_artifacts_v1,
        data_source_create_v1=manifest.data_source_create_v1,
        parser_versions=manifest.parser_versions,
    )
    payload = caps.to_dict()
    assert payload["job_name_binding_v1"] is True
    assert payload["stdout_stderr_separated"] is True
    assert payload["test_only_estimate"] is True
    assert payload["job_artifacts_v1"] is True
    assert payload["data_source_create_v1"] is True
    assert payload["parser_versions"]["sacct_binding"] == "sacct-binding-v4"
    defaults = CapabilitySet(target="site").to_dict()
    assert defaults["job_name_binding_v1"] is False
    assert defaults["stdout_stderr_separated"] is False
    assert defaults["test_only_estimate"] is False
    assert defaults["job_artifacts_v1"] is False
    assert defaults["data_source_create_v1"] is False
    assert defaults["parser_versions"] == {}


def test_t04_load_bundle_rejects_missing_or_mismatched_manifest(monkeypatch):
    from compute_mcp import bundle as bundle_module

    real_read = bundle_module._read_bundle_files

    def without_manifest(source):
        names, data = real_read(source)
        names = [name for name in names if name != "bundle-manifest.json"]
        data = {
            key: value
            for key, value in data.items()
            if key != "bundle-manifest.json"
        }
        return names, data

    monkeypatch.setattr(bundle_module, "_read_bundle_files", without_manifest)
    with pytest.raises(BundleError, match="bundle-manifest.json"):
        load_bundle("computemcp-container")


async def test_remote_response_tolerates_leading_shell_startup_output():
    from compute_mcp.bundle import _parse_remote_response

    response = json.dumps(
        {
            "status": "ok",
            "code": "ok",
            "records": [{"partition": "gpu"}],
            "observed_at": None,
            "parser_version": "p",
            "remote_cost": 1,
        }
    ).encode("utf-8")
    parsed = _parse_remote_response(
        b"site banner from .bashrc\n" + response,
        expected_request_id=None,
    )
    assert parsed.status == "ok"
    assert parsed.code == "ok"
    assert parsed.records[0]["partition"] == "gpu"

    # Leading JSON-looking startup output must not spoof the helper response;
    # the last complete object reaching the end wins.
    spoof = b'{"status":"ok","code":"spoof","records":[],"observed_at":null,"parser_version":"p","remote_cost":0}\n'
    parsed2 = _parse_remote_response(spoof + response)
    assert parsed2.status == "ok"
    assert parsed2.records[0]["partition"] == "gpu"

    # Trailing content / malformed output still fails closed.
    trailing = _parse_remote_response(response + b"\ntrailing")
    assert trailing.status == "inconclusive"
    assert trailing.code == "malformed_response"
    malformed = _parse_remote_response(b"\x01\x02not-json")
    assert malformed.status == "inconclusive"
    assert malformed.code == "malformed_response"


async def test_lifecycle_helper_concurrency_is_bounded():
    from compute_mcp.bundle import LifecycleRequest, SlurmOpsTransport

    active = 0
    max_active = 0

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            await asyncio.sleep(0.05)
        finally:
            active -= 1
        return SimpleNamespace(
            exit_status=0,
            stdout=json.dumps(
                {
                    "status": "ok",
                    "code": "ok",
                    "records": [],
                    "observed_at": None,
                    "parser_version": "p",
                    "remote_cost": 0,
                }
            ).encode("utf-8"),
            stderr=b"",
        )

    client = SlurmOpsTransport(
        "site",
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    results = await asyncio.gather(
        *[
            client.lifecycle(
                "site",
                LifecycleRequest(
                    request_id=f"obs-{i}",
                    op="OBSERVE",
                    scheduler_id="123",
                ),
                timeout=5.0,
            )
            for i in range(12)
        ]
    )
    assert all(result.status == "ok" for result in results)
    assert 1 < max_active <= 4, max_active
