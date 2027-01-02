# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline tests for data-directory mounts and the compute-node activation gate.

These tests exercise the embedded Python validators and the real shell helpers
with temporary directories and stubbed container runtimes.  No Docker or
Apptainer installation, network access or real dataset is required.
"""

from __future__ import annotations

import base64
import contextlib
import fcntl
import hashlib
import importlib.util
import json
import os
import re
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
BUNDLE_DIR = REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm"
JOB = BUNDLE_DIR / "computemcp-job.sh"
CONTAINER = BUNDLE_DIR / "computemcp-container.sh"
README = BUNDLE_DIR / "README.md"

DIGEST = "sha256:" + "a" * 64


def _handle(index: int) -> str:
    return "data_" + format(index, "016x")


def _grant(index: int) -> str:
    return "dgrant_" + format(index, "016x")


def _mount(
    index: int,
    native: str,
    destination: str,
    access: str = "ro",
) -> dict:
    return {
        "handle": _handle(index),
        "grant_id": _grant(index),
        "native_path": str(native),
        "mount_path": str(destination),
        "access": access,
        "resource_revision": 1,
        "grant_revision": 1,
    }


def _canonical_plan_digest(mounts, shared=False, audience=()):
    entries = []
    for mount in mounts:
        item = dict(mount)
        for key in ("native_path", "mount_path"):
            value = item.get(key)
            if isinstance(value, str) and value != "/" and value.endswith("/"):
                item[key] = value[:-1]
        if shared:
            entry = {
                key: item[key]
                for key in (
                    "handle",
                    "native_path",
                    "mount_path",
                    "access",
                    "resource_revision",
                )
            }
        else:
            entry = {
                key: item[key]
                for key in (
                    "handle",
                    "grant_id",
                    "native_path",
                    "mount_path",
                    "access",
                    "resource_revision",
                    "grant_revision",
                )
            }
        entries.append(entry)
    handles = sorted(item["handle"] for item in mounts)
    payload = {
        "handles": handles,
        "mounts": entries,
        "shared": bool(shared),
        "audience": list(audience),
    }
    return "sha256:" + hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


def _plan(
    *mounts: dict,
    shared: bool = False,
    digest: str | None = None,
    handles: list[str] | None = None,
    audience: list[str] | None = None,
) -> dict:
    mount_list = list(mounts)
    if audience is None:
        audience = []
    if handles is None:
        handles = sorted(item["handle"] for item in mount_list)
    if digest is None:
        digest = _canonical_plan_digest(mount_list, shared, audience)
    return {
        "plan_digest": digest,
        "shared": shared,
        "handles": list(handles),
        "audience": list(audience),
        "mounts": mount_list,
    }


def _write_plan(path: Path, plan: dict) -> Path:
    path.write_text(json.dumps(plan, sort_keys=True), encoding="utf-8")
    path.chmod(0o600)
    return path


def _extract_python_block(script: Path, tag: str) -> str:
    text = script.read_text(encoding="utf-8")
    marker = "<<'%s'" % tag
    index = text.index(marker)
    start = text.index("\n", index) + 1
    end = text.index("\n" + tag + "\n", start)
    return text[start:end]


def _extract_shell_block(script: Path, tag: str) -> str:
    text = script.read_text(encoding="utf-8")
    marker = "<<'%s'" % tag
    index = text.index(marker)
    start = text.index("\n", index) + 1
    end = text.index("\n" + tag + "\n", start)
    return text[start:end]


def _run_validator(
    tmp_path: Path,
    plan: dict,
    *,
    ssh_user: str = "ubuntu",
    workspace: str = "",
    workspace_mode: str = "rw",
    host_home: str = "",
    rewrites: tuple[tuple[str, str], ...] = (),
) -> subprocess.CompletedProcess:
    plan_path = _write_plan(tmp_path / "plan.json", plan)
    source = _extract_python_block(CONTAINER, "PYDATA_MOUNTS")
    for old, new in rewrites:
        assert source.count(old) == 1, old
        source = source.replace(old, new, 1)
    return subprocess.run(
        [
            sys.executable,
            "-",
            str(plan_path),
            ssh_user,
            str(workspace),
            workspace_mode,
            str(host_home),
        ],
        input=source,
        capture_output=True,
        text=True,
        timeout=20,
    )


def _write_executable(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)
    return path


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class _BannerServer:
    """Minimal SSH banner listener for the Apptainer start readiness probe."""

    def __init__(self, port: int) -> None:
        self._stop = threading.Event()
        self._sock = socket.socket()
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", port))
        self._sock.listen(4)
        self._sock.settimeout(0.2)
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with conn:
                with contextlib.suppress(OSError):
                    conn.sendall(b"SSH-2.0-computemcp-test\r\n")

    def close(self) -> None:
        self._stop.set()
        self._sock.close()
        self._thread.join(timeout=2)


# ---------------------------------------------------------------------------
# Embedded mount-plan / source / destination validator
# ---------------------------------------------------------------------------


def test_validator_accepts_group_writable_source_and_spaces(tmp_path):
    source = tmp_path / "research data"
    source.mkdir()
    source.chmod(0o775)
    destination = "/mnt/computemcp/input data"
    result = _run_validator(
        tmp_path,
        _plan(_mount(1, source, destination, "ro")),
    )
    assert result.returncode == 0, result.stderr
    source_stat = source.stat()
    escaped = destination.replace(" ", "\\040")
    assert result.stdout == (
        f"ro\t{source}\t{destination}\t"
        f"{source_stat.st_dev}:{source_stat.st_ino}\t{escaped}\n"
    )


def test_validator_accepts_canonical_private_and_shared_digest(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    mount = _mount(1, source, "/mnt/computemcp/data", "rw")
    plan = _plan(mount)
    assert plan["handles"] == [mount["handle"]]
    assert plan["audience"] == []
    result = _run_validator(tmp_path, plan)
    assert result.returncode == 0, result.stderr

    shared_source = tmp_path / "shared"
    shared_source.mkdir()
    shared_mount = _mount(2, shared_source, "/mnt/computemcp/shared", "ro")
    shared_mount["resource_revision"] = 2
    shared_mount["grant_revision"] = 3
    shared_plan = _plan(
        shared_mount,
        shared=True,
        audience=["alice", "bob"],
    )
    result = _run_validator(tmp_path, shared_plan)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "mutate",
    [
        lambda p: p.__setitem__("plan_digest", "a" * 64),
        lambda p: p.__setitem__("plan_digest", "sha256:ABC"),
        lambda p: p.__setitem__("extra", 1),
        lambda p: p.pop("shared"),
        lambda p: p["mounts"][0].__setitem__("access", "wo"),
        lambda p: p["mounts"][0].__setitem__("native_path", "relative/path"),
        lambda p: p["mounts"][0].__setitem__("native_path", "/data,input"),
        lambda p: p["mounts"][0].__setitem__("native_path", "/data:input"),
        lambda p: p["mounts"][0].__setitem__("native_path", "/data/../input"),
        lambda p: p["mounts"][0].__setitem__("native_path", "/"),
        lambda p: p["mounts"][0].__setitem__("native_path", "/data//input"),
        lambda p: p["mounts"][0].__setitem__("native_path", "/data/\x01x"),
        lambda p: p["mounts"][0].__setitem__("mount_path", "/etc/passwd"),
        lambda p: p["mounts"][0].__setitem__("mount_path", "/home/ubuntu/data"),
        lambda p: p["mounts"][0].__setitem__("mount_path", "/computemcp/workspace"),
        lambda p: p["mounts"][0].__setitem__("mount_path", "/computemcp-runtime/x"),
        lambda p: p["mounts"][0].__setitem__("mount_path", "/libx32/x"),
        lambda p: p["mounts"][0].__setitem__("mount_path", "/tmp/out"),
        lambda p: p["mounts"][0].__setitem__("resource_revision", 0),
        lambda p: p["mounts"][0].__setitem__("grant_revision", True),
        lambda p: p["mounts"][0].__setitem__("extra", "x"),
        lambda p: p.pop("handles"),
        lambda p: p.pop("audience"),
        lambda p: p.__setitem__("handles", []),
        lambda p: p.__setitem__("audience", ["alice"]),
        lambda p: p.__setitem__("plan_digest", "sha256:" + "b" * 64),
        lambda p: p.__setitem__("mounts", []),
        lambda p: p.__setitem__(
            "mounts", [p["mounts"][0]] * 33
        ),
    ],
)
def test_validator_rejects_invalid_plan_shapes(tmp_path, mutate):
    source = tmp_path / "source"
    source.mkdir()
    plan = _plan(_mount(1, source, "/mnt/computemcp/data", "ro"))
    mutate(plan)
    result = _run_validator(tmp_path, plan)
    assert result.returncode != 0
    assert "data mount rejected" in result.stderr


def test_validator_rejects_unsorted_duplicate_and_overlapping_mounts(tmp_path):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    source_a.mkdir()
    source_b.mkdir()
    unsorted = _run_validator(
        tmp_path,
        _plan(
            _mount(2, source_b, "/mnt/computemcp/b", "ro"),
            _mount(1, source_a, "/mnt/computemcp/a", "ro"),
        ),
    )
    assert unsorted.returncode != 0
    assert "sorted" in unsorted.stderr

    overlapping = _run_validator(
        tmp_path,
        _plan(
            _mount(1, source_a, "/mnt/computemcp/data", "ro"),
            _mount(2, source_b, "/mnt/computemcp/data/sub", "ro"),
        ),
    )
    assert overlapping.returncode != 0
    assert "overlap" in overlapping.stderr

    duplicate_source_conflict = _run_validator(
        tmp_path,
        _plan(
            _mount(1, source_a, "/mnt/computemcp/one", "ro"),
            _mount(2, source_a, "/mnt/computemcp/two", "rw"),
        ),
    )
    assert duplicate_source_conflict.returncode != 0
    assert "contradictory" in duplicate_source_conflict.stderr


def test_validator_requires_write_access_for_rw_and_allows_ro_readonly(tmp_path):
    source = tmp_path / "readonly-final"
    source.mkdir()
    source.chmod(0o555)
    try:
        ro = _run_validator(
            tmp_path,
            _plan(_mount(1, source, "/mnt/computemcp/data", "ro")),
        )
        assert ro.returncode == 0, ro.stderr
        rw = _run_validator(
            tmp_path,
            _plan(_mount(1, source, "/mnt/computemcp/data", "rw")),
        )
        assert rw.returncode != 0
        assert "data_source_unavailable" in rw.stderr
        assert "not writable" in rw.stderr
    finally:
        source.chmod(0o755)


def test_validator_rejects_missing_file_symlink_unreadable_source(tmp_path):
    missing = tmp_path / "missing"
    result = _run_validator(
        tmp_path, _plan(_mount(1, missing, "/mnt/computemcp/data"))
    )
    assert result.returncode != 0
    assert "data_source_missing" in result.stderr
    assert not missing.exists()

    file_source = tmp_path / "file"
    file_source.write_text("x", encoding="utf-8")
    result = _run_validator(
        tmp_path, _plan(_mount(1, file_source, "/mnt/computemcp/data"))
    )
    assert result.returncode != 0
    assert "data_source_not_directory" in result.stderr

    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real, target_is_directory=True)
    result = _run_validator(
        tmp_path, _plan(_mount(1, link, "/mnt/computemcp/data"))
    )
    assert result.returncode != 0
    assert "data_source_changed" in result.stderr

    unreadable = tmp_path / "secret"
    unreadable.mkdir()
    unreadable.chmod(0o000)
    try:
        result = _run_validator(
            tmp_path, _plan(_mount(1, unreadable, "/mnt/computemcp/data"))
        )
        assert result.returncode != 0
        assert "data_source_unavailable" in result.stderr
    finally:
        unreadable.chmod(0o755)


def test_validator_requires_executable_search_permission_on_source(tmp_path):
    source = tmp_path / "no-search"
    source.mkdir()
    source.chmod(0o444)
    try:
        result = _run_validator(
            tmp_path, _plan(_mount(1, source, "/mnt/computemcp/data"))
        )
        assert result.returncode != 0
        assert "not readable and searchable" in result.stderr
    finally:
        source.chmod(0o755)


def test_validator_accepts_writable_source_root_and_permissive_ancestors(tmp_path):
    parent = tmp_path / "parent"
    parent.mkdir()
    source = parent / "research"
    source.mkdir()
    source.chmod(0o777)
    result = _run_validator(
        tmp_path, _plan(_mount(1, source, "/mnt/computemcp/data"))
    )
    assert result.returncode == 0, result.stderr

    parent.chmod(0o777)
    try:
        result = _run_validator(
            tmp_path, _plan(_mount(1, source, "/mnt/computemcp/data"))
        )
        assert result.returncode == 0, result.stderr
    finally:
        parent.chmod(0o755)


@pytest.mark.parametrize(
    "mode", [0o775, 0o770, 0o777, 0o2775, 0o2770, 0o2777]
)
def test_validator_accepts_any_ancestor_mode(tmp_path, mode):
    parent = tmp_path / ("permissive-parent-%o" % mode)
    parent.mkdir()
    source = parent / "research"
    source.mkdir()
    source.chmod(0o755)
    parent.chmod(mode)
    try:
        result = _run_validator(
            tmp_path, _plan(_mount(1, source, "/mnt/computemcp/data"))
        )
        assert result.returncode == 0, result.stderr
    finally:
        parent.chmod(0o755)


def test_validator_accepts_canonical_path_resolved_through_symlinked_ancestor(
    tmp_path,
):
    real_parent = tmp_path / "real-parent"
    real_parent.mkdir()
    source = real_parent / "research"
    source.mkdir()
    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(real_parent, target_is_directory=True)
    # Gateway approval resolves symlinked ancestors and stores the canonical
    # path; compute-node validation must accept that resolved canonical path.
    canonical = (link_parent / "research").resolve()
    result = _run_validator(
        tmp_path, _plan(_mount(1, canonical, "/mnt/computemcp/data"))
    )
    assert result.returncode == 0, result.stderr


def test_validator_accepts_accessible_foreign_owned_source_and_rejects_unreadable(
    tmp_path,
):
    source = tmp_path / "foreign-owned"
    source.mkdir()
    source.chmod(0o755)
    rewrite = (
        "    if stat.S_ISLNK(lst.st_mode):\n",
        "    lst = type(lst)((lst.st_mode, lst.st_ino, lst.st_dev, "
        "lst.st_nlink, 65534, 65534, lst.st_size, lst.st_atime, "
        "lst.st_mtime, lst.st_ctime))\n"
        "    if stat.S_ISLNK(lst.st_mode):\n",
    )
    result = _run_validator(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        rewrites=(rewrite,),
    )
    assert result.returncode == 0, result.stderr

    source.chmod(0o000)
    try:
        result = _run_validator(
            tmp_path,
            _plan(_mount(1, source, "/mnt/computemcp/data")),
            rewrites=(rewrite,),
        )
        assert result.returncode != 0
        assert "inaccessible" in result.stderr or "not readable" in result.stderr
    finally:
        source.chmod(0o755)


def test_validator_rejects_nested_mountpoint_under_source(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    mountinfo = tmp_path / "mountinfo"
    nested = str(source / "nested dir").replace(" ", "\\040")
    mountinfo.write_text(
        "10 1 0:1 / / rw - ext4 /dev/root rw\n"
        f"11 10 0:2 / {nested} rw - tmpfs tmpfs rw\n",
        encoding="utf-8",
    )
    rewrite = (
        '"/proc/self/mountinfo"',
        json.dumps(str(mountinfo)),
    )
    result = _run_validator(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        rewrites=(rewrite,),
    )
    assert result.returncode != 0
    assert "nested mountpoint" in result.stderr

    mountinfo.write_text(
        "10 1 0:1 / / rw - ext4 /dev/root rw\n"
        f"11 10 0:2 / {source} rw - ext4 /dev/data rw\n",
        encoding="utf-8",
    )
    result = _run_validator(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        rewrites=(rewrite,),
    )
    assert result.returncode == 0, result.stderr


def test_validator_rejects_source_overlap_with_home_and_workspace_binds(tmp_path):
    host_home = tmp_path / "home"
    source = host_home / "data"
    source.mkdir(parents=True)
    result = _run_validator(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data", "ro")),
        host_home=str(host_home),
    )
    assert result.returncode != 0
    assert "contradictory" in result.stderr

    workspace = tmp_path / "workspace"
    ws_source = workspace / "data"
    ws_source.mkdir(parents=True)
    result = _run_validator(
        tmp_path,
        _plan(_mount(1, ws_source, "/mnt/computemcp/data", "ro")),
        workspace=str(workspace),
        workspace_mode="rw",
    )
    assert result.returncode != 0
    assert "contradictory" in result.stderr


# ---------------------------------------------------------------------------
# Activation gate in computemcp-job.sh
# ---------------------------------------------------------------------------


def _stub_bundle(root: Path) -> tuple[Path, Path]:
    bundle = root / "bundle"
    bundle.mkdir()
    log = root / "container.log"
    _write_executable(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f'if [ "${{1:-}}" = data-gate ]; then exec bash {shlex.quote(str(CONTAINER))} "$@"; fi\n'
        'printf "%s|%s\\n" "${1:-}" "${COMPUTEMCP_DATA_PLAN_FILE:-}" '
        '>> "${FAKE_CONTAINER_LOG:?}"\n'
        "exit 0\n",
    )
    return bundle, log


def _job_env(
    tmp_path: Path,
    state: Path,
    storage_root: Path,
    bundle: Path,
    log: Path,
    *,
    data_enabled: bool = True,
    **extra: str,
) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPUTEMCP_", "SLURM_"))
    }
    env.update(
        {
            "HOME": str(tmp_path),
            "USER": "agent",
            "LOGNAME": "agent",
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "SLURM_JOB_ID": "4242",
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_STORAGE_ROOT": str(storage_root),
            "COMPUTEMCP_BUNDLE_DIR": str(bundle),
            "COMPUTEMCP_JOB_ID": "job-data-runtime1",
            "COMPUTEMCP_SYSTEM": "site",
            "COMPUTEMCP_CONTAINER_PORT": "0",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "1",
            "FAKE_CONTAINER_LOG": str(log),
        }
    )
    if data_enabled:
        env.update(
            {
                "COMPUTEMCP_DEPLOYMENT_GENERATION": "7",
                "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT": "3",
            }
        )
    env.update(extra)
    return env


def _decision_for(request: dict, **overrides) -> dict:
    now = time.time()
    decision = {
        "job_id": request["job_id"],
        "deployment_generation": request["deployment_generation"],
        "nonce": request["nonce"],
        "plan_digest": request["plan_digest"],
        "allowed": True,
        "reason_code": None,
        "issued_at": now,
        "expires_at": now + 60,
    }
    decision.update(overrides)
    return decision


def _write_decision(path: Path, decision) -> None:
    tmp = path.with_name(path.name + ".tmp")
    if isinstance(decision, bytes):
        tmp.write_bytes(decision)
    else:
        tmp.write_text(json.dumps(decision, sort_keys=True), encoding="utf-8")
    tmp.chmod(0o600)
    os.replace(tmp, path)


def _start_decision_writer(
    request_path: Path,
    decision_path: Path,
    make_decision,
    *,
    before_write=None,
) -> threading.Thread:
    def writer():
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if request_path.exists():
                try:
                    request = json.loads(request_path.read_text(encoding="utf-8"))
                except Exception:
                    time.sleep(0.02)
                    continue
                if before_write is not None:
                    before_write(request)
                _write_decision(decision_path, make_decision(request))
                return
            time.sleep(0.02)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    return thread


def _run_job_with_writer(
    tmp_path: Path,
    plan: dict | None,
    make_decision=None,
    *,
    source: Path | None = None,
    extra_env: dict[str, str] | None = None,
    timeout: float = 15,
    plan_writer=None,
    data_enabled: bool | None = None,
) -> tuple[subprocess.CompletedProcess, Path, Path, Path]:
    root = tmp_path / "case"
    root.mkdir()
    storage_root = root / "storage"
    state = storage_root / "site" / "state" / "jobs" / "job-data-runtime1"
    state.mkdir(parents=True, mode=0o700)
    state.chmod(0o700)
    bundle, log = _stub_bundle(root)
    if plan_writer is not None:
        plan_writer(state)
    elif plan is not None:
        _write_plan(state / "data-plan.json", plan)
    if data_enabled is None:
        data_enabled = plan is not None or plan_writer is not None
    env = _job_env(
        tmp_path,
        state,
        storage_root,
        bundle,
        log,
        data_enabled=data_enabled,
        **(extra_env or {}),
    )
    request_path = state / "data-activation-request.json"
    decision_path = state / "data-activation-decision.json"
    if make_decision is not None:
        _start_decision_writer(
            request_path,
            decision_path,
            make_decision,
            before_write=(
                (lambda _request: shutil.rmtree(source))
                if source is not None
                else None
            ),
        )
    result = subprocess.run(
        ["bash", str(JOB)],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return result, state, request_path, log


def test_job_gate_absent_plan_preserves_baseline(tmp_path):
    result, state, request, log = _run_job_with_writer(tmp_path, None)
    assert result.returncode != 0  # stub publishes no container port
    assert "data activation gate failed" not in result.stderr
    assert log.exists()
    lines = log.read_text(encoding="utf-8").splitlines()
    assert "start|" in lines
    assert not request.exists()
    assert not (state / "data-activation-decision.json").exists()


def test_job_gate_invalid_plan_fails_before_request_or_container(tmp_path):
    source_a = tmp_path / "a"
    source_b = tmp_path / "b"
    source_a.mkdir()
    source_b.mkdir()
    plan = _plan(
        _mount(1, source_a, "/mnt/computemcp/data"),
        _mount(2, source_b, "/mnt/computemcp/data/sub"),
    )
    result, _state, request, log = _run_job_with_writer(tmp_path, plan)
    assert result.returncode != 0
    assert "data activation gate failed" in result.stderr
    assert not request.exists()
    assert not log.exists()


def test_job_gate_missing_source_publishes_request_then_revalidates(tmp_path):
    source = tmp_path / "missing" / "data"
    result, _state, request, log = _run_job_with_writer(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        make_decision=lambda req: _decision_for(req),
    )
    assert result.returncode != 0
    assert "data_source_missing" in result.stderr
    assert not source.exists()
    assert request.exists()
    assert not log.exists()


def test_job_gate_missing_plan_with_data_settings_fails_closed(tmp_path):
    result, state, request, log = _run_job_with_writer(
        tmp_path, None, data_enabled=True
    )
    assert result.returncode != 0
    assert "missing its mount plan" in result.stderr
    assert not request.exists()
    assert not log.exists()
    assert not (state / "data-plan.json").exists()


def test_job_gate_accepts_matching_decision_and_exports_plan(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    plan = _plan(_mount(1, source, "/mnt/computemcp/data", "ro"))
    result, state, request_path, log = _run_job_with_writer(
        tmp_path,
        plan,
        make_decision=lambda request: _decision_for(request),
    )
    assert result.returncode != 0  # stub publishes no container port
    assert "data activation gate failed" not in result.stderr
    assert request_path.exists()
    request = json.loads(request_path.read_text(encoding="utf-8"))
    assert request["job_id"] == "job-data-runtime1"
    assert request["deployment_generation"] == 7
    assert request["target"] == "site"
    assert request["shared"] is False
    assert request["handles"] == [_handle(1)]
    assert request["plan_digest"] == plan["plan_digest"]
    assert re.fullmatch(r"[0-9a-f]{32}", request["nonce"])
    assert isinstance(request["requested_at"], float)
    assert stat.S_IMODE((state / "data-activation-request.json").stat().st_mode) == 0o600
    assert not (state / "data-activation-decision.json").exists()
    lines = log.read_text(encoding="utf-8").splitlines()
    plan_path = str(state / "data-plan.json")
    assert f"start|{plan_path}" in lines


@pytest.mark.parametrize(
    "mode", [0o775, 0o770, 0o777, 0o2775, 0o2770, 0o2777]
)
def test_activation_gate_accepts_permissive_ancestors(tmp_path, mode):
    parent = tmp_path / ("gate-parent-%o" % mode)
    parent.mkdir()
    source = parent / "data"
    source.mkdir()
    source.chmod(0o755)
    parent.chmod(mode)
    try:
        plan = _plan(_mount(1, source, "/mnt/computemcp/data", "ro"))
        result, _state, _request, log = _run_job_with_writer(
            tmp_path,
            plan,
            make_decision=lambda request: _decision_for(request),
        )
        assert "data activation gate failed" not in result.stderr
        assert log.exists()
    finally:
        parent.chmod(0o755)


def test_activation_gate_rejects_non_writable_rw_source(tmp_path):
    source = tmp_path / "readonly-gate"
    source.mkdir()
    source.chmod(0o555)
    try:
        result, _state, request, log = _run_job_with_writer(
            tmp_path,
            _plan(_mount(1, source, "/mnt/computemcp/data", "rw")),
            make_decision=lambda req: _decision_for(req),
        )
        assert result.returncode != 0
        assert "data_source_unavailable" in result.stderr
        assert "not writable" in result.stderr
        assert request.exists()
        assert not log.exists()
    finally:
        source.chmod(0o755)


def test_job_gate_exports_plan_to_headless_container(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    result, state, _request, log = _run_job_with_writer(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data", "rw")),
        make_decision=lambda request: _decision_for(request),
        extra_env={
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_RUN_PAYLOAD": payload,
        },
    )
    assert result.returncode == 0, result.stderr
    plan_path = str(state / "data-plan.json")
    lines = log.read_text(encoding="utf-8").splitlines()
    assert f"prepare-run|{plan_path}" in lines
    assert f"run|{plan_path}" in lines
    assert f"stop|{plan_path}" in lines
    assert lines.index(f"run|{plan_path}") < lines.index(f"stop|{plan_path}")
    assert json.loads((state / "result.json").read_text(encoding="utf-8"))[
        "exit_code"
    ] == 0


@pytest.mark.parametrize(
    "make_decision",
    [
        lambda r: _decision_for(r, nonce="0" * 32),
        lambda r: _decision_for(r, job_id="job-other"),
        lambda r: _decision_for(r, deployment_generation=8),
        lambda r: _decision_for(r, plan_digest="sha256:" + "b" * 64),
        lambda r: _decision_for(r, allowed=False, reason_code="data_grant_revoked"),
        lambda r: _decision_for(r, expires_at=time.time() - 5),
        lambda r: b"{not json",
        lambda r: {"job_id": r["job_id"]},
    ],
)
def test_job_gate_rejects_bad_or_denied_decision(tmp_path, make_decision):
    source = tmp_path / "data"
    source.mkdir()
    result, _state, _request, log = _run_job_with_writer(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        make_decision=make_decision,
        timeout=12,
    )
    assert result.returncode != 0
    assert "data activation gate failed" in result.stderr
    assert not log.exists()


def test_job_gate_denied_decision_preserves_missing_source_diagnostic(tmp_path):
    source = tmp_path / "missing" / "data"
    result, _state, request, log = _run_job_with_writer(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        make_decision=lambda request: _decision_for(
            request, allowed=False, reason_code="data_source_missing"
        ),
    )
    assert result.returncode != 0
    assert "data activation gate failed [data_source_missing]" in result.stderr
    assert "source directory is missing" in result.stderr
    assert str(source) in result.stderr
    assert request.exists()
    assert not log.exists()


def test_job_gate_times_out_without_decision(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    started = time.monotonic()
    result, state, request_path, log = _run_job_with_writer(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        extra_env={"COMPUTEMCP_DATA_ACTIVATION_TIMEOUT": "1"},
        timeout=10,
    )
    elapsed = time.monotonic() - started
    assert result.returncode != 0
    assert "data_activation_timeout" in result.stderr
    assert elapsed < 6
    assert request_path.exists()
    assert not log.exists()


def test_job_gate_revalidates_source_after_decision(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    result, _state, _request, log = _run_job_with_writer(
        tmp_path,
        _plan(_mount(1, source, "/mnt/computemcp/data")),
        make_decision=lambda request: _decision_for(request),
        source=source,
    )
    assert result.returncode != 0
    assert "data_source_missing" in result.stderr
    assert not log.exists()


def test_job_gate_fails_before_writable_sandbox_lock_contention(tmp_path):
    source = tmp_path / "missing-data"
    writable = tmp_path / "writable-sandbox"
    writable.mkdir()
    lock_path = Path(str(writable) + ".lock")
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            result, _state, request, log = _run_job_with_writer(
                tmp_path,
                _plan(_mount(1, source, "/mnt/computemcp/data")),
                make_decision=lambda req: _decision_for(req),
                extra_env={
                    "COMPUTEMCP_DEPLOYMENT_ID": "site/queues/q1/environments/dev",
                    "COMPUTEMCP_ROOT_MODE": "fakeroot",
                    "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
                    "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
                },
            )
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    assert result.returncode != 0
    assert "data_source_missing" in result.stderr
    assert request.exists()
    assert "Writable sandbox" not in result.stderr
    assert not log.exists()


def test_job_gate_interactive_data_configures_compute_writable_sandbox(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    writable = tmp_path / "writable-sandbox"
    plan = _plan(_mount(1, source, "/mnt/computemcp/data", "ro"))
    result, state, request, log = _run_job_with_writer(
        tmp_path,
        plan,
        make_decision=lambda request: _decision_for(request),
        extra_env={
            "COMPUTEMCP_DEPLOYMENT_ID": "site/queues/q1/environments/dev",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        },
    )
    assert result.returncode != 0  # stub publishes no container port
    assert "data activation gate failed" not in result.stderr
    assert request.exists()
    lines = log.read_text(encoding="utf-8").splitlines()
    plan_path = str(state / "data-plan.json")
    configure_line = f"configure|{plan_path}"
    start_line = f"start|{plan_path}"
    assert configure_line in lines, (lines, result.stderr)
    assert start_line in lines, (lines, result.stderr)
    assert lines.index(configure_line) < lines.index(start_line)


_HELPER_CACHE: dict[str, object] = {}


def _ops_helper():
    if "module" not in _HELPER_CACHE:
        spec = importlib.util.spec_from_file_location(
            "data_runtime_ops_helper",
            str(BUNDLE_DIR / "computemcp-slurm-ops.py"),
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _HELPER_CACHE["module"] = module
    return _HELPER_CACHE["module"]


def test_real_helper_private_plan_digest_validates_through_gate(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    mount = _mount(1, source, "/mnt/computemcp/data", "ro")
    digest = _canonical_plan_digest([mount], shared=False)
    helper = _ops_helper()
    normalized = helper._validate_data_mounts(
        {"plan_digest": digest, "shared": False, "mounts": [mount]}
    )
    assert normalized["plan_digest"] == digest
    assert normalized["handles"] == [mount["handle"]]
    assert normalized["audience"] == []

    def write_plan(state: Path):
        helper._write_data_plan(str(state), normalized)

    result, state, _request, log = _run_job_with_writer(
        tmp_path,
        None,
        make_decision=lambda request: _decision_for(request),
        plan_writer=write_plan,
    )
    assert result.returncode != 0  # stub publishes no container port
    assert "data activation gate failed" not in result.stderr
    plan = json.loads((state / "data-plan.json").read_text(encoding="utf-8"))
    assert plan == normalized
    assert plan["handles"] == [mount["handle"]]
    assert plan["audience"] == []
    assert f"start|{state / 'data-plan.json'}" in log.read_text(
        encoding="utf-8"
    ).splitlines()


def test_real_helper_shared_plan_digest_matches_python_and_validates(tmp_path):
    from compute_mcp.schemas.data import DataMountSpec, compute_digest

    source = tmp_path / "shared"
    source.mkdir()
    handle = _handle(1)
    destination = "/mnt/computemcp/shared"
    spec = DataMountSpec(
        handle=handle,
        grant_id=_grant(1),
        native_path=str(source),
        mount_path=destination,
        access="ro",
        resource_revision=2,
        grant_revision=3,
    )
    python_digest = compute_digest(
        handles=(handle,),
        mounts=(spec,),
        shared=True,
        audience=("alice", "bob"),
    )
    mount = _mount(1, source, destination, "ro")
    mount["resource_revision"] = 2
    mount["grant_revision"] = 3
    raw = {
        "plan_digest": python_digest,
        "shared": True,
        "handles": [handle],
        "audience": ["alice", "bob"],
        "mounts": [mount],
    }
    helper = _ops_helper()
    normalized = helper._validate_data_mounts(raw)
    assert normalized["plan_digest"] == python_digest
    assert normalized["handles"] == [handle]
    assert normalized["audience"] == ["alice", "bob"]

    alternate = dict(mount)
    alternate["grant_id"] = _grant(9)
    alternate["grant_revision"] = 7
    normalized_alt = helper._validate_data_mounts(
        {**raw, "mounts": [alternate]}
    )
    assert normalized_alt["plan_digest"] == python_digest

    def write_plan(state: Path):
        helper._write_data_plan(str(state), normalized)

    result, state, _request, log = _run_job_with_writer(
        tmp_path,
        None,
        make_decision=lambda request: _decision_for(request),
        plan_writer=write_plan,
    )
    assert result.returncode != 0
    assert "data activation gate failed" not in result.stderr
    assert f"start|{state / 'data-plan.json'}" in log.read_text(
        encoding="utf-8"
    ).splitlines()


def test_helper_rejects_private_and_shared_digest_mismatches(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    mount = _mount(1, source, "/mnt/computemcp/data", "ro")
    helper = _ops_helper()
    bad_private = {
        "plan_digest": "sha256:" + "b" * 64,
        "shared": False,
        "mounts": [mount],
    }
    with pytest.raises(helper.RequestRejected):
        helper._validate_data_mounts(bad_private)
    private_digest = _canonical_plan_digest([mount], shared=False)
    bad_shared = {
        "plan_digest": private_digest,
        "shared": True,
        "handles": [mount["handle"]],
        "audience": ["alice", "bob"],
        "mounts": [mount],
    }
    with pytest.raises(helper.RequestRejected):
        helper._validate_data_mounts(bad_shared)


@pytest.mark.parametrize(
    "tamper",
    ["digest", "mount_path", "access", "audience", "shared_flag", "handles"],
)
def test_tampered_plan_fails_closed_before_container(tmp_path, tamper):
    source = tmp_path / "data"
    source.mkdir()
    mount = _mount(1, source, "/mnt/computemcp/data", "ro")
    if tamper == "shared_flag":
        plan = _plan(mount, shared=False)
        plan["shared"] = True
    else:
        plan = _plan(mount, shared=True, audience=["alice", "bob"])
        if tamper == "digest":
            plan["plan_digest"] = "sha256:" + "b" * 64
        elif tamper == "mount_path":
            plan["mounts"][0]["mount_path"] = "/mnt/computemcp/other"
        elif tamper == "access":
            plan["mounts"][0]["access"] = "rw"
        elif tamper == "audience":
            plan["audience"] = ["alice", "carol"]
        elif tamper == "handles":
            plan["handles"] = []
    result, _state, _request, log = _run_job_with_writer(tmp_path, plan)
    assert result.returncode != 0
    assert "data activation gate failed" in result.stderr
    assert not log.exists()


def test_container_validator_rejects_tampered_digest_audience_and_shared(tmp_path):
    source = tmp_path / "data"
    source.mkdir()
    mount = _mount(1, source, "/mnt/computemcp/data", "ro")
    plan = _plan(mount, shared=True, audience=["alice", "bob"])
    cases = []
    bad_digest = json.loads(json.dumps(plan))
    bad_digest["plan_digest"] = "sha256:" + "b" * 64
    cases.append(bad_digest)
    bad_audience = json.loads(json.dumps(plan))
    bad_audience["audience"] = ["alice", "carol"]
    cases.append(bad_audience)
    bad_shared = json.loads(json.dumps(plan))
    bad_shared["shared"] = False
    cases.append(bad_shared)
    bad_mount = json.loads(json.dumps(plan))
    bad_mount["mounts"][0]["access"] = "rw"
    cases.append(bad_mount)
    for case in cases:
        result = _run_validator(tmp_path, case)
        assert result.returncode != 0
        assert "data_source_invalid" in result.stderr


def _headless_payload(cwd: str) -> str:
    return base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": cwd,
            }
        ).encode("utf-8")
    ).decode("ascii")


def _workspace_only_headless_settings(cwd: str) -> dict[str, str]:
    return {
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "A",
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_HOME_BASE": (
            "/scratch/operator/homes/site/queues/q1/environments/dev"
        ),
        "COMPUTEMCP_STORAGE_ROOT": "/scratch/storage",
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_STATE_DIR": (
            "/scratch/storage/site/state/jobs/job-test"
        ),
        "COMPUTEMCP_ENVIRONMENT_DIR": (
            "/scratch/storage/site/queues/q1/environments/dev"
        ),
        "COMPUTEMCP_IMAGE_DIR": (
            "/scratch/storage/site/queues/q1/environments/dev/images/gen"
        ),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": (
            "/scratch/storage/site/queues/q1/environments/dev/writable/"
            "gen/agents/A/sandbox"
        ),
        "COMPUTEMCP_HOST_HOME": (
            "/scratch/operator/homes/site/queues/q1/environments/dev/agents/A"
        ),
        "COMPUTEMCP_WORKSPACE_DIR": (
            "/scratch/operator/homes/site/workspaces/agents/A"
        ),
        "COMPUTEMCP_WORKSPACE_MODE": "rw",
        "COMPUTEMCP_WORKSPACE_SCOPE": "private",
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": _headless_payload(cwd),
    }


def _managed_headless_settings(tmp_path: Path, cwd: str) -> dict[str, str]:
    storage = tmp_path / "storage"
    state = storage / "site" / "state" / "jobs" / "job-1"
    generation = "a" * 16
    environment_dir = storage / "site" / "queues" / "q1" / "environments" / "dev"
    image_dir = environment_dir / "images" / generation
    return {
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_STATE_DIR": str(state),
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "agent",
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": (
            "site/queues/q1/environments/dev"
        ),
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
            environment_dir
            / "writable"
            / generation
            / "agents"
            / "agent"
            / "sandbox"
        ),
        "COMPUTEMCP_HOME_BASE": str(
            tmp_path / "homes" / "site" / "queues" / "q1" / "environments" / "dev"
        ),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": _headless_payload(cwd),
        "COMPUTEMCP_DEPLOYMENT_GENERATION": "2",
        "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT": "600",
    }


def test_helper_headless_cwd_accepts_data_mount_destinations(tmp_path):
    helper = _ops_helper()
    ro_mount = _mount(1, "/project/input", "/project/input", "ro")
    rw_mount = _mount(2, "/project/output", "/project/output", "rw")
    plan = _plan(ro_mount, rw_mount)
    for cwd in ("/project/input", "/project/input/sub", "/project/output/run"):
        settings = _workspace_only_headless_settings(cwd)
        helper._validate_workspace_and_run_settings(
            settings, data_mounts=plan
        )
    for cwd in (
        "/project/input2",
        "/project/input/../output",
        "/project",
        "/project/other",
        "/etc/passwd",
    ):
        settings = _workspace_only_headless_settings(cwd)
        with pytest.raises(helper.RequestRejected) as excinfo:
            helper._validate_workspace_and_run_settings(
                settings, data_mounts=plan
            )
        assert excinfo.value.code == "invalid_settings"
    # No data mounts: a cwd under a data destination is rejected.
    with pytest.raises(helper.RequestRejected) as excinfo:
        helper._validate_workspace_and_run_settings(
            _workspace_only_headless_settings("/project/input/sub")
        )
    assert excinfo.value.code == "invalid_settings"
    # Baseline home and workspace cwd rules stay accepted.
    helper._validate_workspace_and_run_settings(
        _workspace_only_headless_settings("/home/ubuntu/work")
    )
    helper._validate_workspace_and_run_settings(
        _workspace_only_headless_settings("/computemcp/workspace/run")
    )


def test_helper_managed_settings_headless_cwd_data_and_persisted_plan(tmp_path):
    helper = _ops_helper()
    storage = tmp_path / "storage"
    state = storage / "site" / "state" / "jobs" / "job-1"
    state.mkdir(parents=True, mode=0o700)
    state.chmod(0o700)
    settings_path = state / "srun-site.settings"
    plan = _plan(
        _mount(1, "/project/input", "/project/input", "ro"),
        _mount(2, "/project/output", "/project/output", "rw"),
    )
    for cwd in ("/project/input/sub", "/project/output"):
        settings = _managed_headless_settings(tmp_path, cwd)
        validated = helper._validate_managed_settings(
            settings,
            managed_job_id="job-1",
            settings_path=str(settings_path),
            data_mounts=plan,
        )
        assert validated["COMPUTEMCP_RUN_MODE"] == "headless"
    # Persisted plan supports ATTACH/DETACH-style validation.
    _write_plan(state / "data-plan.json", plan)
    settings = _managed_headless_settings(tmp_path, "/project/output/run")
    helper._validate_managed_settings(
        settings,
        managed_job_id="job-1",
        settings_path=str(settings_path),
        load_persisted_plan=True,
    )
    # Missing persisted plan with data settings fails closed.
    (state / "data-plan.json").unlink()
    with pytest.raises(helper.RequestRejected) as excinfo:
        helper._validate_managed_settings(
            settings,
            managed_job_id="job-1",
            settings_path=str(settings_path),
            load_persisted_plan=True,
        )
    assert excinfo.value.code == "invalid_data_mounts"
    # Missing data_mounts on SUBMIT with data settings fails closed.
    with pytest.raises(helper.RequestRejected) as excinfo:
        helper._validate_managed_settings(
            settings,
            managed_job_id="job-1",
            settings_path=str(settings_path),
            data_mounts=None,
        )
    assert excinfo.value.code == "invalid_data_mounts"
    # Data mounts without data settings also fail closed.
    no_data_keys = {
        key: value
        for key, value in settings.items()
        if key
        not in (
            "COMPUTEMCP_DEPLOYMENT_GENERATION",
            "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT",
        )
    }
    with pytest.raises(helper.RequestRejected) as excinfo:
        helper._validate_managed_settings(
            no_data_keys,
            managed_job_id="job-1",
            settings_path=str(settings_path),
            data_mounts=plan,
        )
    assert excinfo.value.code == "invalid_data_mounts"
    # Tampered persisted plan fails closed.
    tampered = json.loads(json.dumps(plan))
    tampered["plan_digest"] = "sha256:" + "b" * 64
    _write_plan(state / "data-plan.json", tampered)
    with pytest.raises(helper.RequestRejected) as excinfo:
        helper._validate_managed_settings(
            settings,
            managed_job_id="job-1",
            settings_path=str(settings_path),
            load_persisted_plan=True,
        )
    assert excinfo.value.code == "invalid_data_mounts"


def test_data_gate_action_fixed_contract_and_state_validation(tmp_path):
    root = tmp_path / "gate"
    storage = root / "storage"
    job_id = "job-data-runtime1"
    state = storage / "site" / "state" / "jobs" / job_id
    state.mkdir(parents=True, mode=0o700)
    state.chmod(0o700)
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(root),
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_SYSTEM": "site",
    }
    base_argv = ["bash", str(CONTAINER), "data-gate"]

    wrong_args = subprocess.run(
        base_argv + [str(state)],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert wrong_args.returncode == 2
    assert "Usage:" in wrong_args.stderr

    outside_state = root / "elsewhere"
    outside_state.mkdir(mode=0o700)
    result = subprocess.run(
        base_argv
        + [
            str(outside_state),
            str(outside_state / "data-plan.json"),
            job_id,
            "7",
            "site",
            "5",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode != 0
    assert "outside the managed job state path" in result.stderr

    wrong_target_env = dict(env)
    wrong_target_env["COMPUTEMCP_SYSTEM"] = "other"
    result = subprocess.run(
        base_argv
        + [str(state), str(state / "data-plan.json"), job_id, "7", "site", "5"],
        env=wrong_target_env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode != 0
    assert "does not match the data-gate target" in result.stderr

    result = subprocess.run(
        base_argv
        + [str(state), str(state / "other.json"), job_id, "7", "site", "5"],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode != 0
    assert "outside the managed job state directory" in result.stderr

    state.chmod(0o777)
    try:
        result = subprocess.run(
            base_argv
            + [
                str(state),
                str(state / "data-plan.json"),
                job_id,
                "7",
                "site",
                "5",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode != 0
        assert "unsafe ownership or permissions" in result.stderr
    finally:
        state.chmod(0o700)


def test_job_script_stays_small_enough_for_managed_submit_payload():
    assert JOB.stat().st_size <= 30000
    assert "PYDATAACTIVATE" not in JOB.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Runtime argv construction and headless cwd rules
# ---------------------------------------------------------------------------


DOCKER_STUB = r'''#!/usr/bin/env python3
import json
import os
import sys

args = sys.argv[1:]
with open(os.environ["FAKE_RUNTIME_LOG"], "a", encoding="utf-8") as log:
    log.write(json.dumps(args) + "\n")
cmd = args[0] if args else ""
if cmd == "info":
    raise SystemExit(0)
if cmd == "image":
    raise SystemExit(0)
if cmd == "container":
    sub = args[1] if len(args) > 1 else ""
    if sub == "inspect":
        if "--format" in args:
            fmt = args[args.index("--format") + 1]
            if "owner-uid" in fmt:
                print(os.getuid())
                raise SystemExit(0)
            if "org.computemcp.system" in fmt:
                print(os.environ.get("COMPUTEMCP_SYSTEM", ""))
                raise SystemExit(0)
            if "State.Running" in fmt:
                print("true")
                raise SystemExit(0)
            if "NanoCpus" in fmt:
                print("0 0")
                raise SystemExit(0)
        raise SystemExit(1)
    if sub == "port":
        print("127.0.0.1:2222")
        raise SystemExit(0)
if cmd == "exec":
    if "computemcp-verify-mounts" in args:
        err = os.environ.get("FAKE_DOCKER_VERIFY_STDERR", "")
        if err:
            sys.stderr.write(err)
        raise SystemExit(int(os.environ.get("FAKE_DOCKER_VERIFY_RC", "0")))
    raise SystemExit(0)
if cmd in ("build", "create", "cp", "rm", "start", "stop", "logs"):
    raise SystemExit(0)
if cmd == "run":
    if "--network" in args and "none" in args:
        output = os.environ.get("FAKE_DOCKER_INSPECT_OUTPUT", "")
        if output:
            sys.stdout.write(output)
        raise SystemExit(int(os.environ.get("FAKE_DOCKER_INSPECT_RC", "0")))
    raise SystemExit(0)
raise SystemExit(0)
'''

APPTAINER_STUB = r'''#!/usr/bin/env python3
import json
import os
import sys

args = sys.argv[1:]
keys = (
    "APPTAINER_BIND",
    "APPTAINER_BINDPATH",
    "SINGULARITY_BIND",
    "SINGULARITY_BINDPATH",
) + tuple(sorted(k for k in os.environ if k.startswith("APPTAINERENV_")))
check_path = os.environ.get("FAKE_APPTAINER_CHECK_PATH", "")
with open(os.environ["FAKE_RUNTIME_LOG"], "a", encoding="utf-8") as log:
    log.write(
        json.dumps(
            {
                "argv": args,
                "env": {key: os.environ.get(key) for key in keys},
                "check_path_exists": os.path.isdir(check_path) if check_path else None,
            }
        )
        + "\n"
    )
if args and args[0] == "--version":
    print("apptainer version 1.3.0")
    raise SystemExit(0)
if args and args[0] == "instance":
    started_file = os.environ.get("FAKE_APPTAINER_STARTED_FILE", "")
    if len(args) > 1 and args[1] == "list":
        started = bool(started_file and os.path.exists(started_file))
        list_rc = int(os.environ.get("FAKE_APPTAINER_LIST_RC", "0"))
        if started and "FAKE_APPTAINER_LIST_RC_AFTER_START" in os.environ:
            list_rc = int(os.environ["FAKE_APPTAINER_LIST_RC_AFTER_START"])
        if list_rc:
            raise SystemExit(list_rc)
        after_start = os.environ.get("FAKE_APPTAINER_INSTANCE_LIST_AFTER_START")
        if after_start is not None and started:
            listing = after_start
        else:
            listing = os.environ.get("FAKE_APPTAINER_INSTANCE_LIST", "")
        if listing:
            sys.stdout.write(listing)
        raise SystemExit(0)
    if len(args) > 1 and args[1] == "start":
        if started_file:
            with open(started_file, "w", encoding="utf-8") as handle:
                handle.write("started\n")
        raise SystemExit(int(os.environ.get("FAKE_APPTAINER_START_RC", "0")))
    if len(args) > 1 and args[1] == "stop":
        raise SystemExit(int(os.environ.get("FAKE_APPTAINER_STOP_RC", "0")))
    raise SystemExit(0)
if args and args[0] == "exec":
    if "computemcp-inspect" in args:
        output = os.environ.get("FAKE_APPTAINER_INSPECT_OUTPUT", "")
        if output:
            sys.stdout.write(output)
        raise SystemExit(int(os.environ.get("FAKE_APPTAINER_INSPECT_RC", "0")))
    if "computemcp-verify-mounts" in args:
        err = os.environ.get("FAKE_APPTAINER_VERIFY_STDERR", "")
        if err:
            sys.stderr.write(err)
        raise SystemExit(int(os.environ.get("FAKE_APPTAINER_VERIFY_RC", "0")))
    raise SystemExit(0)
raise SystemExit(0)
'''


def _runtime_log(path: Path) -> list:
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def _container_env(
    tmp_path: Path,
    runtime: str,
    stub_bin: Path,
    log: Path,
    **extra: str,
) -> dict[str, str]:
    root = tmp_path / "runtime"
    root.mkdir(exist_ok=True)
    home = root / "hosthome"
    (home / ".ssh").mkdir(parents=True, exist_ok=True)
    auth = home / ".ssh" / "authorized_keys"
    auth.write_text("ssh-ed25519 AAAA fixture@test\n", encoding="utf-8")
    auth.chmod(0o600)
    storage = root / "storage"
    storage.mkdir(exist_ok=True)
    state = root / "state"
    state.mkdir(mode=0o700, exist_ok=True)
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPUTEMCP_", "SLURM_"))
    }
    env.update(
        {
            "HOME": str(root),
            "PATH": str(stub_bin) + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
            "COMPUTEMCP_SYSTEM": "site",
            "COMPUTEMCP_STORAGE_ROOT": str(storage),
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_JOB_ID": "job-runtime1",
            "COMPUTEMCP_CONTAINER_RUNTIME": runtime,
            "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
            "COMPUTEMCP_CONTAINER_PORT": "2222",
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_HOST_HOME": str(home),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_GPU_VENDORS": "",
            "COMPUTEMCP_CPUS_PER_NODE": "",
            "COMPUTEMCP_GPUS_PER_NODE": "",
            "COMPUTEMCP_MEMORY_PER_NODE_MIB": "",
            "FAKE_RUNTIME_LOG": str(log),
        }
    )
    if runtime == "apptainer":
        env.update(
            {
                "COMPUTEMCP_APPTAINER_PROBE": "/bin/true",
                "COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE": "/bin/true",
                "COMPUTEMCP_SSH_WAIT_SECONDS": "1",
            }
        )
    env.update(extra)
    return env


def _docker_build_env(tmp_path: Path, log: Path, plan_path: Path | None, **extra):
    stub_bin = tmp_path / "docker-bin"
    _write_executable(stub_bin / "docker", DOCKER_STUB)
    base = _container_env(tmp_path, "docker", stub_bin, log, **extra)
    if plan_path is not None:
        base["COMPUTEMCP_DATA_PLAN_FILE"] = str(plan_path)
    return base


def _docker_invocations(log: Path) -> list[list[str]]:
    return [entry if isinstance(entry, list) else entry["argv"] for entry in _runtime_log(log)]


def _arg_after(argv: list[str], flag: str) -> list[str]:
    return [argv[i + 1] for i, token in enumerate(argv[:-1]) if token == flag]


def test_docker_create_argv_ro_rw_with_spaces(tmp_path):
    source_ro = tmp_path / "in put"
    source_rw = tmp_path / "out put"
    source_ro.mkdir()
    source_rw.mkdir()
    dest_ro = "/mnt/computemcp/input data"
    dest_rw = "/mnt/computemcp/result data"
    plan = _plan(
        _mount(1, source_ro, dest_ro, "ro"),
        _mount(2, source_rw, dest_rw, "rw"),
    )
    plan_path = _write_plan(tmp_path / "plan.json", plan)
    log = tmp_path / "docker.log"
    env = _docker_build_env(tmp_path, log, plan_path)
    result = subprocess.run(
        ["bash", str(CONTAINER), "build"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    invocations = _docker_invocations(log)
    creates = [argv for argv in invocations if argv and argv[0] == "create"]
    assert len(creates) == 1, invocations
    create = creates[0]
    mounts = _arg_after(create, "--mount")
    assert f"type=bind,src={source_ro},dst={dest_ro},readonly" in mounts
    assert f"type=bind,src={source_rw},dst={dest_rw}" in mounts
    assert not any(
        token == "-v" or token == "--volume" or token.startswith("--volume=")
        for token in create
    )
    inspect_calls = [
        argv
        for argv in invocations
        if argv and argv[0] == "run" and "--network" in argv and "none" in argv
    ]
    assert len(inspect_calls) == 1
    assert _arg_after(inspect_calls[0], "--entrypoint") == ["/bin/sh"]


@pytest.mark.parametrize(
    "output",
    [
        "non_empty_directory\t/mnt/computemcp/data\n",
        "not_directory\t/mnt/computemcp/data\n",
        "symlink\t/mnt/computemcp/data\n",
    ],
)
def test_docker_create_rejects_destination_conflict_before_create(tmp_path, output):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest))
    )
    log = tmp_path / "docker.log"
    env = _docker_build_env(
        tmp_path, log, plan_path, FAKE_DOCKER_INSPECT_OUTPUT=output
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "build"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_path_conflict" in result.stderr
    assert not list(tmp_path.rglob("data-mount-quarantine"))
    invocations = _docker_invocations(log)
    assert not [argv for argv in invocations if argv and argv[0] == "create"]


def test_docker_inspection_failure_fails_closed(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/mnt/computemcp/data")),
    )
    log = tmp_path / "docker.log"
    env = _docker_build_env(
        tmp_path, log, plan_path, FAKE_DOCKER_INSPECT_RC="1"
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "build"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_path_conflict" in result.stderr
    invocations = _docker_invocations(log)
    assert not [argv for argv in invocations if argv and argv[0] == "create"]


def _docker_data_mounts_current(
    *,
    mounts: str,
    plan: str | None = "/tmp/data-plan.json",
    paths: tuple[str, ...] = (),
    sources: tuple[str, ...] = (),
    access: tuple[str, ...] = (),
) -> int:
    container = CONTAINER.read_text(encoding="utf-8")
    start = container.index("docker_data_mounts_current() {")
    end = container.index("\n}\n", start) + 3
    func = container[start:end]
    def array(name: str, items: tuple[str, ...]) -> str:
        body = " ".join(shlex.quote(item) for item in items)
        return f"{name}=({body})\n"

    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_")
    }
    env.update(
        {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "FAKE_MOUNTS": mounts,
        }
    )
    if plan is not None:
        env["COMPUTEMCP_DATA_PLAN_FILE"] = plan
    script = (
        func
        + "\nNAME=job-test\nSSH_USER=ubuntu\n"
        + array("DATA_MOUNT_PATHS", paths)
        + array("DATA_MOUNT_SOURCES", sources)
        + array("DATA_MOUNT_ACCESS", access)
        + "DOCKER_CMD=(fake_docker)\n"
        + "fake_docker() { printf '%s' \"$FAKE_MOUNTS\"; }\n"
        + "docker_data_mounts_current\n"
    )
    result = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True
    )
    assert result.stderr == "", result.stderr
    return result.returncode


def test_docker_data_mounts_current_rejects_extra_and_stale_mounts():
    fixed = (
        "/home/ubuntu\t/home/agent\ttrue\n"
        "/computemcp/workspace\t/work/w\ttrue\n"
        "/run/computemcp-identity\t/img/identity\tfalse\n"
    )
    mount_a = "/data/a\t/srv/a\ttrue\n"
    mount_b = "/data/b\t/srv/b\tfalse\n"
    assert (
        _docker_data_mounts_current(
            mounts=fixed + mount_a + mount_b,
            paths=("/data/a", "/data/b"),
            sources=("/srv/a", "/srv/b"),
            access=("rw", "ro"),
        )
        == 0
    )
    # A subset plan must not accept the extra stale bind.
    assert (
        _docker_data_mounts_current(
            mounts=fixed + mount_a + mount_b,
            paths=("/data/a",),
            sources=("/srv/a",),
            access=("rw",),
        )
        == 1
    )
    # A supplied plan with no data mounts still rejects stale data binds.
    assert (
        _docker_data_mounts_current(
            mounts=fixed + mount_b,
            paths=(),
            sources=(),
            access=(),
        )
        == 1
    )
    assert _docker_data_mounts_current(mounts=fixed) == 0
    # Without a supplied plan the helper keeps the shell/fingerprint early return.
    assert (
        _docker_data_mounts_current(
            mounts=fixed + mount_b,
            plan=None,
            paths=(),
            sources=(),
            access=(),
        )
        == 0
    )
    # Missing expected or mismatched access/source binds are rejected.
    assert (
        _docker_data_mounts_current(
            mounts=fixed + mount_a,
            paths=("/data/a", "/data/b"),
            sources=("/srv/a", "/srv/b"),
            access=("rw", "ro"),
        )
        == 1
    )
    assert (
        _docker_data_mounts_current(
            mounts=fixed + "/data/a\t/srv/a\tfalse\n",
            paths=("/data/a",),
            sources=("/srv/a",),
            access=("rw",),
        )
        == 1
    )


def _write_headless_spec(state: Path, cwd: str) -> None:
    (state / "run.argv").write_bytes(b"/bin/true\x00")
    (state / "run.env").write_bytes(b"")
    (state / "run.cwd").write_text(cwd + "\n", encoding="utf-8")


def test_docker_headless_mounts_and_cwd_under_destination(tmp_path):
    source = tmp_path / "in put"
    source.mkdir()
    dest = "/mnt/computemcp/input data"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest, "ro"))
    )
    log = tmp_path / "docker.log"
    env = _docker_build_env(tmp_path, log, plan_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, dest + "/subdir")
    env.update(
        {
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    invocations = _docker_invocations(log)
    user_runs = [argv for argv in invocations if "--name" in argv]
    assert len(user_runs) == 1, invocations
    run = user_runs[0]
    assert _arg_after(run, "--workdir") == ["/"]
    assert f"type=bind,src={source},dst={dest},readonly" in _arg_after(
        run, "--mount"
    )
    assert not any(token in ("-v", "--volume") for token in run)
    wrapper_text = (state / "headless-wrapper").read_text(encoding="utf-8")
    assert wrapper_text.index("computemcp-verify-mounts verify") < wrapper_text.index(
        'cd -- "$RUN_CWD_WRAPPER"'
    )


def test_docker_headless_cwd_outside_data_destinations_rejected(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest))
    )
    log = tmp_path / "docker.log"
    env = _docker_build_env(tmp_path, log, plan_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    env.update(
        {
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    for cwd in ("/mnt/computemcp/data2", "/project/elsewhere"):
        _write_headless_spec(state, cwd)
        result = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode != 0, cwd
        assert "run cwd is outside the allowed mounts" in result.stderr
        invocations = _docker_invocations(log)
        assert not [argv for argv in invocations if "--name" in argv]


def test_docker_build_without_plan_does_not_inspect_or_mount_data(tmp_path):
    log = tmp_path / "docker.log"
    env = _docker_build_env(tmp_path, log, None)
    result = subprocess.run(
        ["bash", str(CONTAINER), "build"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    invocations = _docker_invocations(log)
    assert not [
        argv for argv in invocations if argv and argv[0] == "run"
    ]
    creates = [argv for argv in invocations if argv and argv[0] == "create"]
    assert len(creates) == 1
    mounts = _arg_after(creates[0], "--mount")
    assert len(mounts) == 1
    assert mounts[0].endswith("dst=/home/ubuntu")


def _apptainer_env(tmp_path: Path, log: Path, **extra: str) -> dict[str, str]:
    stub_bin = tmp_path / "apptainer-bin"
    _write_executable(stub_bin / "apptainer", APPTAINER_STUB)
    return _container_env(tmp_path, "apptainer", stub_bin, log, **extra)


def _make_legacy_sandbox(root: Path) -> Path:
    sandbox = root / "sandbox"
    shell = sandbox / "usr/local/bin/computemcp-ubuntu-shell"
    _write_executable(shell, "#!/bin/sh\nexit 0\n")
    contract = sandbox / "etc/computemcp/runtime-contract"
    contract.parent.mkdir(parents=True, exist_ok=True)
    contract.write_text("2\n", encoding="utf-8")
    identity = root / "identity"
    identity.mkdir(mode=0o700)
    key = identity / "dropbear_ed25519_host_key"
    key.write_text("key\n", encoding="utf-8")
    key.chmod(0o600)
    return sandbox


def test_apptainer_headless_mounts_cwd_and_bind_env_stripping(tmp_path):
    source = tmp_path / "in put"
    source.mkdir()
    dest = "/mnt/computemcp/input data"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest, "ro"))
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    root = tmp_path / "runtime"
    sandbox = root / "sandbox"
    contract = sandbox / "etc/computemcp/runtime-contract"
    contract.parent.mkdir(parents=True, exist_ok=True)
    contract.write_text("2\n", encoding="utf-8")
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, dest + "/subdir")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
            "APPTAINER_BIND": "/evil/path:/etc:ro",
            "APPTAINER_BINDPATH": "/evil/bin",
            "SINGULARITY_BIND": "/evil/singularity",
            "SINGULARITY_BINDPATH": "/evil/singularity-bin",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    entries = _runtime_log(log)
    execs = [
        entry
        for entry in entries
        if entry["argv"] and entry["argv"][0] == "exec" and "computemcp-inspect" not in entry["argv"]
    ]
    assert len(execs) == 1, entries
    argv = execs[0]["argv"]
    assert _arg_after(argv, "--no-mount") == ["home,cwd,hostfs,bind-paths"]
    assert "--cleanenv" in argv
    assert _arg_after(argv, "--pwd") == ["/"]
    binds = _arg_after(argv, "--bind")
    assert f"{source}:{dest}:ro" in binds
    assert f"{env['COMPUTEMCP_HOST_HOME']}:/home/ubuntu" in binds
    assert "/evil" not in " ".join(argv)
    image_index = argv.index(str(sandbox))
    user_cmd = argv[image_index + 1:]
    assert "/bin/sh" in user_cmd
    assert "computemcp-verify-mounts" in user_cmd
    assert "exec" in user_cmd and dest + "/subdir" in user_cmd
    source_stat = source.stat()
    assert f"{source_stat.st_dev}:{source_stat.st_ino}" in user_cmd
    assert dest.replace(" ", "\\040") in user_cmd
    for key in (
        "APPTAINER_BIND",
        "APPTAINER_BINDPATH",
        "SINGULARITY_BIND",
        "SINGULARITY_BINDPATH",
    ):
        assert not execs[0]["env"][key], (key, execs[0]["env"])


def test_apptainer_headless_wrapper_propagates_run_env_without_apptainer_env(
    tmp_path,
):
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    root = tmp_path / "runtime"
    sandbox = root / "sandbox"
    contract = sandbox / "etc/computemcp/runtime-contract"
    contract.parent.mkdir(parents=True, exist_ok=True)
    contract.write_text("2\n", encoding="utf-8")
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    (state / "run.argv").write_bytes(b"/bin/true\x00")
    (state / "run.env").write_bytes(
        b"STATUS_FILE=/tmp/computemcp-status.json\x00"
        b"STATUS_TOKEN=token-123\x00"
        b"CUSTOM=hello world\x00"
    )
    (state / "run.cwd").write_text("/home/ubuntu\n", encoding="utf-8")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    entries = _runtime_log(log)
    execs = [
        entry
        for entry in entries
        if entry["argv"] and entry["argv"][0] == "exec"
    ]
    assert len(execs) == 1, entries
    argv = execs[0]["argv"]
    assert "--env" not in argv, argv
    assert argv[-1] == "/bin/true", argv
    image_index = argv.index(str(sandbox))
    assert not [
        item
        for item in argv[:image_index]
        if item.startswith(("HOME=", "STATUS_FILE=", "STATUS_TOKEN="))
    ]
    wrapper = argv[image_index + 1 : -1]
    assert wrapper[0:2] == ["/bin/sh", "-c"], wrapper
    assert wrapper[3] == "computemcp-run-env", wrapper
    prelude = wrapper[2]
    assert "unset LD_PRELOAD" in prelude
    assert "FAKEROOTKEY" in prelude
    assert "unset LD_AUDIT" in prelude or "LD_AUDIT" in prelude
    env_count = int(wrapper[4])
    dir_count = int(wrapper[5])
    bin_count = int(wrapper[6])
    cmd_count = int(wrapper[7])
    assert cmd_count == 1
    dirs = wrapper[8 : 8 + dir_count]
    bins = wrapper[8 + dir_count : 8 + dir_count + bin_count]
    env_args = wrapper[8 + dir_count + bin_count :]
    assert len(env_args) == env_count, (env_count, env_args)
    assert "/.singularity.d/libs" in dirs
    assert "/opt/rocm/lib" in dirs
    assert "/opt/intel/oneapi/mpi/latest/lib" in dirs
    assert "/usr/local/cuda/bin" in bins
    assert "/opt/rocm/bin" in bins
    assert "/opt/intel/oneapi/compiler/latest/bin" in bins
    for item in (
        "HOME=/home/ubuntu",
        "USER=ubuntu",
        "LOGNAME=ubuntu",
        "STATUS_FILE=/tmp/computemcp-status.json",
        "STATUS_TOKEN=token-123",
        "CUSTOM=hello world",
    ):
        assert item in env_args, (item, env_args)
    assert not any(item.startswith("PATH=") for item in env_args)
    assert "APPTAINERENV_HOME" not in " ".join(argv)


def test_apptainer_headless_data_verifier_clean_env_preserves_ld_library_path(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    (state / "run.env").write_bytes(
        b"LD_LIBRARY_PATH=/computemcp/workspace/lib\x00"
        b"CUSTOM=hello world\x00"
    )
    (state / "run.cwd").write_text(dest + "/subdir\n", encoding="utf-8")
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    execs = [
        entry
        for entry in _runtime_log(Path(env["FAKE_RUNTIME_LOG"]))
        if entry["argv"] and entry["argv"][0] == "exec"
    ]
    assert len(execs) == 1, execs
    argv = execs[0]["argv"]
    image_index = argv.index(str(sandbox))
    user_cmd = argv[image_index + 1 :]
    # The verifier itself starts in the clean container environment; the
    # saved user environment is applied only after its exec branch.
    assert user_cmd[0] == "/bin/sh"
    assert user_cmd[1] == "-c"
    verifier = user_cmd[2]
    assert "unset LD_LIBRARY_PATH LD_PRELOAD LD_AUDIT LD_DEBUG" in verifier
    verify_index = user_cmd.index("computemcp-verify-mounts")
    assert verify_index > 1
    assert user_cmd[verify_index + 1] == "exec"
    wrapper_index = user_cmd.index("computemcp-run-env")
    assert wrapper_index > user_cmd.index(dest + "/subdir")
    for assignment in (
        "HOME=/home/ubuntu",
        "LD_LIBRARY_PATH=/computemcp/workspace/lib",
        "CUSTOM=hello world",
    ):
        assert assignment not in user_cmd[:wrapper_index]
        assert assignment in user_cmd[wrapper_index:]
    prelude = user_cmd[wrapper_index - 1]
    assert "unset LD_PRELOAD" in prelude
    assert "FAKEROOTKEY" in prelude
    assert user_cmd[-1] == "/bin/true"


def _extract_bash_function(name: str) -> str:
    text = CONTAINER.read_text(encoding="utf-8")
    start = text.index(f"{name}() {{\n")
    end = text.index("\n}\n", start) + 3
    return text[start:end]


def _run_apptainer_prelude(
    dirs: list[Path | str],
    env_args: list[str],
    command: list[str],
    *,
    bin_dirs: list[Path | str] | None = None,
    base_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess:
    prelude = _extract_shell_block(
        CONTAINER, "APPTAINER_RUN_ENV_PRELUDE"
    )
    bins = list(bin_dirs or [])
    argv = [
        "/bin/sh",
        "-c",
        prelude,
        "computemcp-run-env",
        str(len(env_args)),
        str(len(dirs)),
        str(len(bins)),
        str(len(command)),
        *[str(item) for item in dirs],
        *[str(item) for item in bins],
        *env_args,
        *command,
    ]
    env = {"PATH": "/usr/bin:/bin"}
    if base_env:
        env.update(base_env)
    return subprocess.run(
        argv,
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )


def _env_output(result: subprocess.CompletedProcess) -> dict[str, str]:
    assert result.returncode == 0, result.stderr
    parsed: dict[str, str] = {}
    for line in result.stdout.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            parsed[key] = value
    return parsed


def test_apptainer_headless_prelude_merges_ld_library_path(tmp_path):
    gpu_dir = tmp_path / "gpu-lib"
    gpu_dir.mkdir()
    second_dir = tmp_path / "second-lib"
    second_dir.mkdir()
    missing_dir = tmp_path / "missing-lib"
    file_candidate = tmp_path / "not-a-dir"
    file_candidate.write_text("x", encoding="utf-8")
    result = _run_apptainer_prelude(
        [gpu_dir, missing_dir, file_candidate, second_dir, gpu_dir],
        [
            "LD_LIBRARY_PATH=/job/a::relative:/job/b:/job/a",
            "CUSTOM=hello world",
        ],
        ["/usr/bin/env"],
        base_env={"LD_LIBRARY_PATH": "/base/one:/job/b:/base/two"},
    )
    parsed = _env_output(result)
    assert parsed["LD_LIBRARY_PATH"] == (
        f"/job/a:/job/b:{gpu_dir}:{second_dir}:/base/one:/base/two"
    )
    assert parsed["CUSTOM"] == "hello world"


def test_apptainer_headless_prelude_drops_relative_and_empty_base_entries(tmp_path):
    gpu_dir = tmp_path / "gpu-lib"
    gpu_dir.mkdir()
    result = _run_apptainer_prelude(
        [gpu_dir],
        ["LD_LIBRARY_PATH=relative:/job/lib:"],
        ["/usr/bin/env"],
        base_env={"LD_LIBRARY_PATH": "relative/base::/base/lib"},
    )
    parsed = _env_output(result)
    assert parsed["LD_LIBRARY_PATH"] == f"/job/lib:{gpu_dir}:/base/lib"


def test_apptainer_headless_prelude_strips_forbidden_env(tmp_path):
    result = _run_apptainer_prelude(
        [],
        [
            "HOME=/home/ubuntu",
            "STATUS=ok",
            "LD_PRELOAD=/tmp/evil.so",
            "LD_AUDIT=/tmp/evil-audit.so",
            "FAKEROOTKEY=old",
            "FAKEROOTFUID=1",
            "FAKED_MODE=1",
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE=1",
        ],
        ["/usr/bin/env"],
        base_env={
            "LD_LIBRARY_PATH": "/base/lib",
            "LD_PRELOAD": "/nonexistent-cleanenv-test.so",
            "LD_AUDIT": "/nonexistent-cleanenv-audit.so",
            "FAKEROOTSUID": "2",
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1",
        },
    )
    parsed = _env_output(result)
    assert parsed["HOME"] == "/home/ubuntu"
    assert parsed["STATUS"] == "ok"
    assert parsed["LD_LIBRARY_PATH"] == "/base/lib"
    for key in (
        "LD_PRELOAD",
        "LD_AUDIT",
        "FAKEROOTKEY",
        "FAKEROOTFUID",
        "FAKEROOTSUID",
        "FAKED_MODE",
        "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE",
    ):
        assert key not in parsed, (key, parsed)


def test_apptainer_headless_prelude_propagates_module_mpi_env(tmp_path):
    env_map = {
        "PATH": "/opt/module/bin:/usr/bin",
        "LD_LIBRARY_PATH": "/opt/module/lib",
        "LIBRARY_PATH": "/opt/module/lib",
        "CPATH": "/opt/module/include",
        "CMAKE_PREFIX_PATH": "/opt/module",
        "PKG_CONFIG_PATH": "/opt/module/lib/pkgconfig",
        "MANPATH": "/opt/module/share/man",
        "MODULEPATH": "/opt/module/modulefiles",
        "OMPI_ALLOW_RUN_AS_ROOT": "1",
        "PMIX_MCA_gds": "hash",
        "SLURM_CPUS_PER_TASK": "2",
    }
    result = _run_apptainer_prelude(
        [],
        [f"{key}={value}" for key, value in env_map.items()],
        ["/usr/bin/env"],
    )
    parsed = _env_output(result)
    assert parsed["PATH"].startswith("/opt/module/bin:/usr/bin")
    for directory in (
        "/usr/local/sbin",
        "/usr/local/bin",
        "/usr/sbin",
        "/sbin",
    ):
        assert directory in parsed["PATH"].split(":"), parsed["PATH"]
    assert parsed["LD_LIBRARY_PATH"] == "/opt/module/lib"
    for key, value in env_map.items():
        if key in ("PATH", "LD_LIBRARY_PATH"):
            continue
        assert parsed[key] == value, (key, parsed)


def test_apptainer_headless_prelude_merges_vendor_path_and_base(tmp_path):
    vendor_bin = tmp_path / "vendor-bin"
    vendor_bin.mkdir()
    second_vendor_bin = tmp_path / "second-vendor-bin"
    second_vendor_bin.mkdir()
    missing_bin = tmp_path / "missing-bin"
    vendor_file = tmp_path / "not-a-bin-dir"
    vendor_file.write_text("x", encoding="utf-8")
    result = _run_apptainer_prelude(
        [],
        [
            "PATH=/module/bin::relative:/module/bin2:/module/bin",
            "CUSTOM=hello world",
        ],
        ["/usr/bin/env"],
        bin_dirs=[
            vendor_bin,
            missing_bin,
            vendor_file,
            second_vendor_bin,
            vendor_bin,
        ],
        base_env={"PATH": "/base/bin:/module/bin2"},
    )
    parsed = _env_output(result)
    existing_cuda_bins = "".join(
        f":{path}"
        for path in sorted(
            str(candidate)
            for candidate in Path("/usr/local").glob("cuda-*/bin")
            if candidate.is_dir()
        )
    )
    expected_prefix = (
        f"/module/bin:/module/bin2:{vendor_bin}:{second_vendor_bin}"
        f"{existing_cuda_bins}:/base/bin"
    )
    assert parsed["PATH"].startswith(expected_prefix), parsed["PATH"]
    parts = parsed["PATH"].split(":")
    for fixed in (
        "/usr/local/sbin",
        "/usr/local/bin",
        "/usr/sbin",
        "/usr/bin",
        "/sbin",
        "/bin",
    ):
        assert fixed in parts, (fixed, parsed["PATH"])
    assert parts.count("/module/bin") == 1
    assert parts.count("/module/bin2") == 1
    assert "relative" not in parts
    assert "" not in parts


def test_apptainer_headless_prelude_unsets_ld_library_path_without_entries(
    tmp_path,
):
    for base_env in (
        {"PATH": "/usr/bin:/bin"},
        {"PATH": "/usr/bin:/bin", "LD_LIBRARY_PATH": "relative:"},
    ):
        result = _run_apptainer_prelude(
            [],
            [],
            ["/usr/bin/env"],
            base_env=base_env,
        )
        parsed = _env_output(result)
        assert "LD_LIBRARY_PATH" not in parsed, parsed


def test_apptainer_headless_prelude_expands_job_oneapi_root(tmp_path):
    oneapi_root = tmp_path / "oneapi"
    lib_dir = oneapi_root / "compiler" / "latest" / "lib" / "intel64"
    lib_dir.mkdir(parents=True)
    bin_dir = oneapi_root / "compiler" / "latest" / "bin"
    bin_dir.mkdir(parents=True)
    result = _run_apptainer_prelude(
        [],
        [f"ONEAPI_ROOT={oneapi_root}", "LD_LIBRARY_PATH=/job/lib"],
        ["/usr/bin/env"],
        base_env={
            "PATH": "/usr/bin:/bin",
            "ONEAPI_ROOT": "/base-oneapi-root",
        },
    )
    parsed = _env_output(result)
    assert parsed["ONEAPI_ROOT"] == str(oneapi_root)
    lib_base = oneapi_root / "compiler" / "latest" / "lib"
    ld_parts = parsed["LD_LIBRARY_PATH"].split(":")
    assert ld_parts[:3] == ["/job/lib", str(lib_base), str(lib_dir)]
    assert parsed["PATH"].split(":")[0] == str(bin_dir)


def test_apptainer_headless_prelude_preserves_base_oneapi_root(tmp_path):
    oneapi_root = tmp_path / "base-oneapi"
    lib_dir = oneapi_root / "compiler" / "latest" / "lib"
    lib_dir.mkdir(parents=True)
    bin_dir = oneapi_root / "compiler" / "latest" / "bin"
    bin_dir.mkdir(parents=True)
    result = _run_apptainer_prelude(
        [],
        [],
        ["/usr/bin/env"],
        base_env={
            "PATH": "/usr/bin:/bin",
            "ONEAPI_ROOT": str(oneapi_root),
        },
    )
    parsed = _env_output(result)
    assert parsed["ONEAPI_ROOT"] == str(oneapi_root)
    assert str(lib_dir) in parsed["LD_LIBRARY_PATH"].split(":")
    assert str(bin_dir) in parsed["PATH"].split(":")


def test_apptainer_headless_prelude_ignores_non_normalized_oneapi_root(tmp_path):
    oneapi_root = tmp_path / "oneapi"
    (oneapi_root / "compiler" / "latest" / "lib").mkdir(parents=True)
    (oneapi_root / "compiler" / "latest" / "bin").mkdir(parents=True)
    variants = [
        "relative/oneapi",
        f"{oneapi_root}/../{oneapi_root.name}",
        f"{oneapi_root}//",
        f"{oneapi_root}/",
        f"//{str(oneapi_root).lstrip('/')}",
        f"{oneapi_root}:extra",
        "/",
    ]
    for index, root in enumerate(variants):
        result = _run_apptainer_prelude(
            [],
            [f"ONEAPI_ROOT={root}"],
            ["/usr/bin/env"],
            base_env={"PATH": "/usr/bin:/bin"},
        )
        parsed = _env_output(result)
        assert parsed["ONEAPI_ROOT"] == root, (index, root)
        assert "LD_LIBRARY_PATH" not in parsed, (index, root, parsed)
        assert "compiler/latest/bin" not in parsed["PATH"], (index, root)

    control_root = tmp_path / "bad\nroot"
    (control_root / "compiler" / "latest" / "lib").mkdir(parents=True)
    (control_root / "compiler" / "latest" / "bin").mkdir(parents=True)
    result = _run_apptainer_prelude(
        [],
        [f"ONEAPI_ROOT={control_root}"],
        [
            "/bin/sh",
            "-c",
            'test -z "${LD_LIBRARY_PATH-}" && '
            'case "$PATH" in *compiler/latest/bin*) exit 7 ;; esac',
        ],
        base_env={"PATH": "/usr/bin:/bin"},
    )
    assert result.returncode == 0, result.stderr


def test_apptainer_headless_prelude_requires_exact_argument_count():
    prelude = _extract_shell_block(CONTAINER, "APPTAINER_RUN_ENV_PRELUDE")

    def run(args):
        return subprocess.run(
            ["/bin/sh", "-c", prelude, "computemcp-run-env", *args],
            env={"PATH": "/usr/bin:/bin"},
            capture_output=True,
            text=True,
            timeout=20,
        )

    valid = run(["1", "0", "0", "1", "FOO=bar", "/usr/bin/env"])
    assert valid.returncode == 0, valid.stderr
    assert "FOO=bar" in valid.stdout.splitlines()

    multi_arg = run(["0", "0", "0", "3", "/bin/sh", "-c", "exit 0"])
    assert multi_arg.returncode == 0, multi_arg.stderr

    too_few_header = run(["0", "0", "0"])
    assert too_few_header.returncode == 2
    assert "invalid headless environment wrapper invocation" in too_few_header.stderr

    zero_command = run(["0", "0", "0", "0", "/bin/true"])
    assert zero_command.returncode == 2
    assert "invalid headless command count" in zero_command.stderr

    too_many_command_args = run(
        ["1", "0", "0", "1", "FOO=bar", "/bin/echo", "extra"]
    )
    assert too_many_command_args.returncode == 2
    assert (
        "invalid headless environment wrapper argument count"
        in too_many_command_args.stderr
    )

    understated_env_count = run(
        ["1", "0", "0", "1", "FOO=bar", "BAR=baz", "/bin/true"]
    )
    assert understated_env_count.returncode == 2
    assert (
        "invalid headless environment wrapper argument count"
        in understated_env_count.stderr
    )

    truncated = run(["1", "0", "0", "1", "FOO=bar"])
    assert truncated.returncode == 2
    assert (
        "invalid headless environment wrapper argument count" in truncated.stderr
    )


def test_export_vendor_visibility_env_forwards_all_variables():
    text = CONTAINER.read_text(encoding="utf-8")
    match = re.search(
        r"VENDOR_VISIBILITY_VARS=\(\n(.*?)\n\)", text, flags=re.DOTALL
    )
    assert match is not None
    variables = match.group(1).split()
    expected = [
        "CUDA_VISIBLE_DEVICES",
        "HIP_VISIBLE_DEVICES",
        "ROCR_VISIBLE_DEVICES",
        "GPU_DEVICE_ORDINAL",
        "ZE_AFFINITY_MASK",
        "ONEAPI_DEVICE_SELECTOR",
        "SYCL_DEVICE_FILTER",
    ]
    assert variables == expected
    function = _extract_bash_function("export_vendor_visibility_env")
    script = (
        "set -euo pipefail\n"
        f"VENDOR_VISIBILITY_VARS=({' '.join(variables)})\n"
        + function
        + "\nexport_vendor_visibility_env\nenv\n"
    )
    values = {
        "CUDA_VISIBLE_DEVICES": "0,1",
        "HIP_VISIBLE_DEVICES": "1",
        "ROCR_VISIBLE_DEVICES": "2",
        "GPU_DEVICE_ORDINAL": "3",
        "ZE_AFFINITY_MASK": "0",
        "ONEAPI_DEVICE_SELECTOR": "level_zero:0",
        "SYCL_DEVICE_FILTER": "opencl:gpu",
    }
    result = subprocess.run(
        ["bash", "-c", script],
        env={"PATH": "/usr/bin:/bin", **values},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    exported = dict(
        line.split("=", 1) for line in result.stdout.splitlines() if "=" in line
    )
    for key, value in values.items():
        assert exported[f"APPTAINERENV_{key}"] == value, key

    partial = dict(values)
    partial.pop("ZE_AFFINITY_MASK")
    result = subprocess.run(
        ["bash", "-c", script],
        env={"PATH": "/usr/bin:/bin", **partial},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    exported = dict(
        line.split("=", 1) for line in result.stdout.splitlines() if "=" in line
    )
    assert "APPTAINERENV_ZE_AFFINITY_MASK" not in exported
    for key in partial:
        assert f"APPTAINERENV_{key}" in exported, key


def test_apptainer_interactive_start_forwards_all_vendor_visibility_env(tmp_path):
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    visibility = {
        "CUDA_VISIBLE_DEVICES": "0,1",
        "HIP_VISIBLE_DEVICES": "1",
        "ROCR_VISIBLE_DEVICES": "2",
        "GPU_DEVICE_ORDINAL": "3",
        "ZE_AFFINITY_MASK": "0",
        "ONEAPI_DEVICE_SELECTOR": "level_zero:0",
        "SYCL_DEVICE_FILTER": "opencl:gpu",
    }
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            **visibility,
        }
    )
    subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    starts = [
        entry
        for entry in _runtime_log(log)
        if entry["argv"][:2] == ["instance", "start"]
    ]
    assert len(starts) == 1, _runtime_log(log)
    passed = starts[0]["env"]
    for key, value in visibility.items():
        assert passed[f"APPTAINERENV_{key}"] == value, (key, passed)


def test_build_run_env_args_warns_on_all_relative_path():
    script_text = (
        "set -euo pipefail\n"
        "SSH_USER=ubuntu\n"
        "VENDOR_VISIBILITY_VARS=()\n"
        + _extract_bash_function("build_run_path_value")
        + "\n"
        + _extract_bash_function("build_run_env_args")
        + "\n"
        'RUN_ENV=("PATH=relative/bin:also/relative" "FOO=bar")\n'
        "build_run_env_args\n"
        'printf "%s\\n" "${RUN_ENV_ARGS[@]}"\n'
    )
    result = subprocess.run(
        ["bash", "-c", script_text],
        env={"PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert "WARNING: ignoring headless PATH" in result.stderr
    entries = result.stdout.splitlines()
    assert "FOO=bar" in entries
    assert not any(entry.startswith("PATH=") for entry in entries), entries

    mixed_script = script_text.replace(
        '"PATH=relative/bin:also/relative"', '"PATH=/opt/module/bin:relative/bin"'
    )
    result = subprocess.run(
        ["bash", "-c", mixed_script],
        env={"PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert "WARNING: ignoring headless PATH" not in result.stderr
    assert "PATH=/opt/module/bin" in result.stdout.splitlines()


def test_docker_headless_preserves_space_and_non_ascii_env(tmp_path):
    runtime = "docker"
    stub_bin = tmp_path / f"{runtime}-bin"
    _write_executable(stub_bin / runtime, DOCKER_STUB)
    log = tmp_path / f"{runtime}.log"
    env = _container_env(tmp_path, runtime, stub_bin, log)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    path_value = "/opt/module bin/bin:/opt/üñïçødé/bin:/usr/bin"
    ld_value = "/opt/module lib/lib:/opt/ñöñ-äscii/lib"
    custom = "hello wörld with spaces"
    (state / "run.argv").write_bytes(
        b"/bin/echo\x00command arg \xc3\xbc\x00"
    )
    (state / "run.env").write_bytes(
        f"PATH={path_value}\0LD_LIBRARY_PATH={ld_value}\0"
        f"CUSTOM={custom}\0".encode("utf-8")
    )
    (state / "run.cwd").write_text("/home/ubuntu\n", encoding="utf-8")
    env.update(
        {
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    invocations = _docker_invocations(log)
    runs = [argv for argv in invocations if "--name" in argv]
    assert len(runs) == 1, invocations
    run = runs[0]
    assert run[-2:] == ["/bin/echo", "command arg ü"], run
    mounts = _arg_after(run, "--mount")
    env_mount = next(
        mount for mount in mounts if "dst=/run/computemcp-run.env" in mount
    )
    source = env_mount.split(",src=", 1)[1].split(",dst=", 1)[0]
    entries = Path(source).read_bytes().split(b"\0")
    decoded = [entry.decode("utf-8") for entry in entries if entry]
    assert f"PATH={path_value}" in decoded, decoded
    assert f"LD_LIBRARY_PATH={ld_value}" in decoded, decoded
    assert f"CUSTOM={custom}" in decoded, decoded


def test_gpu_lib_dir_candidates_cover_vendors():
    function = _extract_bash_function("build_gpu_lib_dir_candidates")
    script = (
        "set -euo pipefail\n"
        + function
        + "\nbuild_gpu_lib_dir_candidates\n"
        + "printf '%s\\n' \"${GPU_LIB_DIR_CANDIDATES[@]}\"\n"
    )
    result = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 0, result.stderr
    candidates = result.stdout.splitlines()
    for expected in (
        "/.singularity.d/libs",
        "/usr/local/nvidia/lib",
        "/usr/local/nvidia/lib64",
        "/usr/local/cuda/lib64",
        "/opt/rocm/lib",
        "/opt/rocm/lib64",
        "/opt/intel/oneapi/compiler/latest/lib",
        "/opt/intel/oneapi/compiler/latest/lib/intel64",
        "/opt/intel/oneapi/mpi/latest/lib",
        "/opt/intel/oneapi/tbb/latest/lib",
        "/opt/intel/oneapi/mkl/latest/lib",
    ):
        assert expected in candidates, (expected, candidates)


def test_gpu_bin_dir_candidates_cover_vendors():
    function = _extract_bash_function("build_gpu_bin_dir_candidates")
    script = (
        "set -euo pipefail\n"
        + function
        + "\nbuild_gpu_bin_dir_candidates\n"
        + "printf '%s\\n' \"${GPU_BIN_DIR_CANDIDATES[@]}\"\n"
    )
    result = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 0, result.stderr
    candidates = result.stdout.splitlines()
    for expected in (
        "/usr/local/cuda/bin",
        "/usr/local/nvidia/bin",
        "/opt/rocm/bin",
        "/opt/intel/oneapi/compiler/latest/bin",
        "/opt/intel/oneapi/compiler/latest/linux/bin",
        "/opt/intel/oneapi/mpi/latest/bin",
        "/opt/intel/oneapi/tbb/latest/bin",
        "/opt/intel/oneapi/mkl/latest/bin",
    ):
        assert expected in candidates, (expected, candidates)


def test_setup_gpu_args_vendor_flags_and_device_stubs(tmp_path):
    host_helpers = (
        _extract_bash_function("host_has_char_device")
        + "\n"
        + _extract_bash_function("host_has_dir")
    )
    setup = _extract_bash_function("setup_gpu_args")
    real_probe = subprocess.run(
        [
            "bash",
            "-c",
            "set -euo pipefail\n"
            + host_helpers
            + "\nhost_has_char_device /dev/null && echo char-ok\n"
            + "host_has_dir \"$1\" && echo dir-ok\n",
            "_",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert real_probe.returncode == 0, real_probe.stderr
    assert real_probe.stdout.splitlines() == ["char-ok", "dir-ok"]

    stubs = """
host_has_char_device() { [ "$1" = /dev/kfd ] && [ "${STUB_KFD:-0}" = 1 ]; }
host_has_dir() {
    case "$1" in
        /dev/dri) [ "${STUB_DRI:-0}" = 1 ] ;;
        /opt/intel/oneapi) [ "${STUB_ONEAPI:-0}" = 1 ] ;;
        *) [ -d "$1" ] ;;
    esac
}
has_vendor() {
    local wanted="$1" vendor
    for vendor in ${VENDORS[@]+"${VENDORS[@]}"}; do
        [ "$vendor" = "$wanted" ] && return 0
    done
    return 1
}
"""

    def run_case(vendors, **stub_env):
        vendor_tokens = " ".join(vendors)
        script = (
            "set -euo pipefail\n"
            + stubs
            + f"VENDORS=({vendor_tokens})\n"
            + setup
            + "\nsetup_gpu_args\n"
            + 'if [ "${#GPU_ARGS[@]}" -gt 0 ]; then printf "%s\\n" "${GPU_ARGS[@]}"; fi\n'
        )
        env = {"PATH": "/usr/bin:/bin"}
        env.update({key: str(value) for key, value in stub_env.items()})
        result = subprocess.run(
            ["bash", "-c", script],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 0, result.stderr
        return result.stdout.splitlines(), result.stderr

    args, _ = run_case([])
    assert args == []
    args, _ = run_case(["nvidia"])
    assert args == ["--nv"]
    args, _ = run_case(["amd"], STUB_KFD=1, STUB_DRI=1)
    assert args == ["--rocm"]
    args, stderr = run_case(["amd"], STUB_KFD=0, STUB_DRI=0)
    assert args == []
    assert "/dev/kfd is absent" in stderr
    assert "/dev/dri is absent" not in stderr
    args, _ = run_case(["amd"], STUB_KFD=1, STUB_DRI=0)
    assert args == ["--rocm"]
    args, _ = run_case(["intel"], STUB_DRI=1, STUB_ONEAPI=1)
    assert args == ["--bind", "/dev/dri"]
    assert not any("oneapi" in item for item in args)
    args, _ = run_case(["intel"], STUB_DRI=1, STUB_ONEAPI=0)
    assert args == ["--bind", "/dev/dri"]
    args, stderr = run_case(["intel"], STUB_DRI=0, STUB_ONEAPI=1)
    assert args == []
    assert "/dev/dri is absent" in stderr
    assert not any("oneapi" in item for item in args)


def test_setup_gpu_args_never_emits_oneapi_bind(tmp_path):
    setup = _extract_bash_function("setup_gpu_args")
    assert "/opt/intel/oneapi" not in setup
    assert "--bind" in setup
    script = """
set -euo pipefail
has_vendor() { [ "$1" = intel ]; }
host_has_char_device() { return 1; }
host_has_dir() { [ "$1" = /dev/dri ]; }
""" + setup + """
setup_gpu_args
printf '%s\\n' "${GPU_ARGS[@]}"
"""
    result = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["--bind", "/dev/dri"]


def test_apptainer_intel_run_does_not_bind_oneapi_destination(tmp_path):
    script_text = CONTAINER.read_text(encoding="utf-8")
    old = 'host_has_dir() {\n    [ -d "$1" ]\n}'
    new = 'host_has_dir() {\n    return 0\n}'
    assert old in script_text
    for image_provided in (False, True):
        case = tmp_path / ("image" if image_provided else "missing")
        case.mkdir()
        script = case / "computemcp-container.sh"
        script.write_text(script_text.replace(old, new, 1), encoding="utf-8")
        script.chmod(0o755)
        log = case / "apptainer.log"
        stub_bin = case / "apptainer-bin"
        _write_executable(stub_bin / "apptainer", APPTAINER_STUB)
        env = _container_env(case, "apptainer", stub_bin, log)
        sandbox = _make_apptainer_headless_sandbox(case / "runtime")
        image_oneapi = sandbox / "opt/intel/oneapi/compiler/latest/lib"
        if image_provided:
            image_oneapi.mkdir(parents=True)
        else:
            assert not (sandbox / "opt/intel").exists()
        state = Path(env["COMPUTEMCP_STATE_DIR"])
        _write_headless_spec(state, "/home/ubuntu")
        env.update(
            {
                "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
                "COMPUTEMCP_RUN_MODE": "headless",
                "COMPUTEMCP_JOB_KIND": "private",
                "COMPUTEMCP_GPU_VENDORS": "intel",
            }
        )
        result = subprocess.run(
            ["bash", str(script), "run"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, (case.name, result.stderr)
        execs = [
            entry
            for entry in _runtime_log(log)
            if entry["argv"] and entry["argv"][0] == "exec"
        ]
        assert len(execs) == 1, (case.name, execs)
        argv = execs[0]["argv"]
        binds = _arg_after(argv, "--bind")
        assert not any("/opt/intel/oneapi" in bind for bind in binds), binds
        assert image_oneapi.is_dir() == image_provided


def test_apptainer_headless_run_env_merges_module_path_and_vendor_vars(tmp_path):
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_apptainer_headless_sandbox(tmp_path / "runtime")
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    (state / "run.argv").write_bytes(b"/bin/true\x00")
    (state / "run.env").write_bytes(
        b"PATH=/opt/openmpi/bin:/usr/bin\x00"
        b"LD_LIBRARY_PATH=/opt/openmpi/lib\x00"
        b"OMPI_ALLOW_RUN_AS_ROOT=1\x00"
    )
    (state / "run.cwd").write_text("/home/ubuntu\n", encoding="utf-8")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
            "HIP_VISIBLE_DEVICES": "1",
            "ROCR_VISIBLE_DEVICES": "0",
            "GPU_DEVICE_ORDINAL": "0",
            "ZE_AFFINITY_MASK": "0",
            "ONEAPI_DEVICE_SELECTOR": "level_zero:0",
            "SYCL_DEVICE_FILTER": "opencl:gpu",
        }
    )
    env.pop("CUDA_VISIBLE_DEVICES", None)
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    execs = [
        entry
        for entry in _runtime_log(log)
        if entry["argv"] and entry["argv"][0] == "exec"
    ]
    assert len(execs) == 1, execs
    argv = execs[0]["argv"]
    assert "--cleanenv" in argv
    image_index = argv.index(str(sandbox))
    wrapper = argv[image_index + 1 : -1]
    assert wrapper[3] == "computemcp-run-env", wrapper
    env_count = int(wrapper[4])
    lib_count = int(wrapper[5])
    bin_count = int(wrapper[6])
    cmd_count = int(wrapper[7])
    assert cmd_count == 1
    libs = wrapper[8 : 8 + lib_count]
    bins = wrapper[8 + lib_count : 8 + lib_count + bin_count]
    env_args = wrapper[8 + lib_count + bin_count :]
    assert len(env_args) == env_count
    assert "PATH=/opt/openmpi/bin:/usr/bin" in env_args
    assert "/usr/local/cuda/bin" in bins
    assert "/opt/rocm/bin" in bins
    assert "/opt/intel/oneapi/compiler/latest/bin" in bins
    assert "/.singularity.d/libs" in libs
    for expected in (
        "LD_LIBRARY_PATH=/opt/openmpi/lib",
        "OMPI_ALLOW_RUN_AS_ROOT=1",
        "HIP_VISIBLE_DEVICES=1",
        "ROCR_VISIBLE_DEVICES=0",
        "GPU_DEVICE_ORDINAL=0",
        "ZE_AFFINITY_MASK=0",
        "ONEAPI_DEVICE_SELECTOR=level_zero:0",
        "SYCL_DEVICE_FILTER=opencl:gpu",
    ):
        assert expected in env_args, (expected, env_args)


def test_verify_data_mount_script_restores_base_ld_only_on_exec(tmp_path):
    mountinfo = tmp_path / "mountinfo"
    script_text = _verifier_test_script(
        tmp_path, mountinfo, tmp_path / "verify.sh"
    )
    stat_bin = _fake_stat_bin(tmp_path)
    raw_dest = "/mnt/computemcp/input"
    escaped = raw_dest
    expected = "650:100"
    mountinfo.write_text(
        "10 1 8:1 / / rw - rootfs rootfs rw\n"
        f"11 10 8:1 / {escaped} ro,relatime - ext4 /dev/loop0 ro\n",
        encoding="utf-8",
    )
    env = {
        "PATH": str(stat_bin) + ":/usr/bin:/bin",
        "FAKE_STAT_VALUE": expected,
        "LD_LIBRARY_PATH": "/base/container/lib",
        "LD_PRELOAD": "/nonexistent-verifier-test.so",
    }
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    result = subprocess.run(
        [
            "/bin/sh",
            "-c",
            script_text,
            "computemcp-verify-mounts",
            "exec",
            "1",
            "ro",
            expected,
            raw_dest,
            escaped,
            str(cwd),
            "/usr/bin/env",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert "LD_LIBRARY_PATH=/base/container/lib" in result.stdout.splitlines()
    assert "LD_PRELOAD=" not in result.stdout


def test_apptainer_writable_sandbox_prepares_missing_data_destinations(tmp_path):
    source_ro = tmp_path / "input source"
    source_rw = tmp_path / "output source"
    source_ro.mkdir()
    source_rw.mkdir()
    dest_ro = "/mnt/computemcp/input data"
    dest_rw = "/cmcp/nested/result dir"
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(
            _mount(1, source_ro, dest_ro, "ro"),
            _mount(2, source_rw, dest_rw, "rw"),
        ),
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    root = tmp_path / "runtime"
    sandbox = root / "sandbox"
    contract = sandbox / "etc/computemcp/runtime-contract"
    contract.parent.mkdir(parents=True, exist_ok=True)
    contract.write_text("2\n", encoding="utf-8")
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    for run_index in range(2):
        result = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, (run_index, result.stderr)
        assert (sandbox / dest_ro.lstrip("/")).is_dir()
        assert (sandbox / dest_rw.lstrip("/")).is_dir()
        assert not (sandbox / dest_ro.lstrip("/")).is_symlink()
        assert list((sandbox / dest_ro.lstrip("/")).iterdir()) == []
        assert list((sandbox / dest_rw.lstrip("/")).iterdir()) == []
        for destination in (dest_ro, dest_rw):
            assert stat.S_IMODE(
                (sandbox / destination.lstrip("/")).stat().st_mode
            ) == 0o755
    execs = [
        entry
        for entry in _runtime_log(log)
        if entry["argv"]
        and entry["argv"][0] == "exec"
        and "computemcp-inspect" not in entry["argv"]
    ]
    assert len(execs) == 2, execs


def test_apptainer_writable_destination_prep_rejects_symlink_ancestor(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest))
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = tmp_path / "runtime" / "sandbox"
    contract = sandbox / "etc/computemcp/runtime-contract"
    contract.parent.mkdir(parents=True, exist_ok=True)
    contract.write_text("2\n", encoding="utf-8")
    (sandbox / "mnt").symlink_to(outside, target_is_directory=True)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_path_conflict" in result.stderr
    assert list(outside.iterdir()) == []
    assert not (sandbox / "mnt" / "computemcp").exists()
    assert not [
        entry
        for entry in _runtime_log(log)
        if entry["argv"] and entry["argv"][0] == "exec"
    ]


def _make_apptainer_headless_sandbox(root: Path) -> Path:
    sandbox = root / "sandbox"
    contract = sandbox / "etc/computemcp/runtime-contract"
    contract.parent.mkdir(parents=True, exist_ok=True)
    contract.write_text("2\n", encoding="utf-8")
    return sandbox


def _owner_token(job_id: str, state: Path) -> str:
    return hashlib.sha256(
        (job_id + "\0" + str(state)).encode("utf-8")
    ).hexdigest()[:32]


def _host_identity() -> str:
    try:
        value = Path("/proc/sys/kernel/random/boot_id").read_text(
            encoding="utf-8"
        ).strip()
        if (
            value
            and len(value) <= 128
            and all(32 <= ord(ch) < 127 for ch in value)
        ):
            return value
    except OSError:
        pass
    return os.uname().nodename


def _process_start_time(pid: int) -> int:
    data = Path(f"/proc/{pid}/stat").read_text(
        encoding="ascii", errors="replace"
    )
    return int(data[data.rfind(")") + 2 :].split()[19])


def _marker_path(state: Path, job_id: str) -> Path:
    return state / ("data-mount-dirs.active." + _owner_token(job_id, state))


def _write_marker_doc(
    state: Path,
    job_id: str,
    sandbox: Path,
    *,
    pid: int | None = None,
    start_time: int | None = None,
    host: str | None = None,
    doc: object | None = None,
) -> Path:
    path = _marker_path(state, job_id)
    if doc is None:
        if pid is None:
            pid = os.getpid()
        if start_time is None:
            start_time = _process_start_time(pid)
        if host is None:
            host = _host_identity()
        doc = {
            "version": 2,
            "job": job_id,
            "sandbox": str(sandbox),
            "host": host,
            "pid": pid,
            "start_time": start_time,
        }
    path.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
    path.chmod(0o600)
    return path


def _headless_sandbox_env(
    base_env: dict[str, str],
    sandbox: Path,
    job_id: str,
    state: Path,
    plan: Path | None,
) -> dict[str, str]:
    state.mkdir(mode=0o700, exist_ok=True)
    _write_headless_spec(state, "/home/ubuntu")
    result = dict(base_env)
    result.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_STATE_DIR": str(state),
        }
    )
    if plan is None:
        result.pop("COMPUTEMCP_DATA_PLAN_FILE", None)
    else:
        result["COMPUTEMCP_DATA_PLAN_FILE"] = str(plan)
    return result


def _dead_pid_and_start_time() -> tuple[int, int]:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        start_time = _process_start_time(proc.pid)
        proc.wait(timeout=10)
        return proc.pid, start_time
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)


def _run_prepare_block(
    sandbox: Path,
    state: Path,
    job_id: str,
    *destinations: str,
    owner_pid: int | None = None,
) -> subprocess.CompletedProcess:
    source = _extract_python_block(CONTAINER, "PYDATAPREP")
    return subprocess.run(
        [
            sys.executable,
            "-",
            str(sandbox),
            "",
            "",
            job_id,
            str(state),
            str(os.getpid() if owner_pid is None else owner_pid),
            *destinations,
        ],
        input=source,
        capture_output=True,
        text=True,
        timeout=20,
    )


def _cleanup_function_text() -> str:
    text = CONTAINER.read_text(encoding="utf-8")
    start = text.index("\ncleanup_data_mount_destinations() {\n") + 1
    heredoc_end = text.index("\nPYDATACLEAN\n", start)
    end = text.index("\n}\n", heredoc_end) + 3
    return text[start:end]


def _run_cleanup_function(
    sandbox: Path,
    job_id: str,
    state: Path,
    *,
    token_stopped: int = 0,
    inherited_fd: int | None = None,
    function_text: str | None = None,
    env_extra: dict[str, str] | None = None,
) -> subprocess.CompletedProcess:
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock_path = Path(str(sandbox) + ".lock")
    lines = [
        "set -eu",
        _cleanup_function_text() if function_text is None else function_text,
    ]
    if inherited_fd is not None:
        lines.append("exec %d>%s" % (inherited_fd, shlex.quote(str(lock_path))))
        lines.append("flock -n %d" % inherited_fd)
    lines.extend(
        [
            "JOB_ID=%s" % shlex.quote(job_id),
            "STATE=%s" % shlex.quote(str(state)),
            "SSH_USER=ubuntu",
            "DEPLOYMENT_ID=",
            "unset IMAGE_DIR || true",
            "cleanup_data_mount_destinations %s %s"
            % (shlex.quote(str(sandbox)), token_stopped),
        ]
    )
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_")
    }
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        ["bash", "-c", "\n".join(lines)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_apptainer_data_mount_dirs_cleanup_on_stop_and_between_jobs(tmp_path):
    source_one = tmp_path / "source-one"
    source_two = tmp_path / "source-two"
    source_three = tmp_path / "source-three"
    for source in (source_one, source_two, source_three):
        source.mkdir()
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    preexisting = sandbox / "srv"
    preexisting.mkdir(parents=True)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")

    plan_one = _write_plan(
        tmp_path / "plan-one.json",
        _plan(_mount(1, source_one, "/srv/job-one/input", "ro")),
    )
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_one),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    created_one = sandbox / "srv" / "job-one" / "input"
    assert created_one.is_dir()
    assert sidecar.is_file() and not sidecar.is_symlink()
    assert stat.S_IMODE(sidecar.stat().st_mode) == 0o600
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stderr
    assert not created_one.exists()
    assert not (sandbox / "srv" / "job-one").exists()
    assert preexisting.is_dir()
    assert not sidecar.exists()
    stop_again = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_again.returncode == 0, stop_again.stderr

    plan_two = _write_plan(
        tmp_path / "plan-two.json",
        _plan(_mount(1, source_two, "/mnt/job-two/output", "rw")),
    )
    env["COMPUTEMCP_DATA_PLAN_FILE"] = str(plan_two)
    run_two = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_two.returncode == 0, run_two.stderr
    created_two = sandbox / "mnt" / "job-two" / "output"
    assert created_two.is_dir()
    assert not created_one.exists()
    stop_two = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_two.returncode == 0, stop_two.stderr
    assert not created_two.exists()
    assert not (sandbox / "mnt").exists()

    plan_three = _write_plan(
        tmp_path / "plan-three.json",
        _plan(_mount(1, source_three, "/data/job-three/input", "ro")),
    )
    env["COMPUTEMCP_DATA_PLAN_FILE"] = str(plan_three)
    crashed = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert crashed.returncode == 0, crashed.stderr
    created_three = sandbox / "data" / "job-three" / "input"
    assert created_three.is_dir()
    assert sidecar.exists()
    # A later job with an empty selection must clean stale tracked dirs at start.
    env.pop("COMPUTEMCP_DATA_PLAN_FILE", None)
    empty_run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert empty_run.returncode == 0, empty_run.stderr
    assert not created_three.exists()
    assert not (sandbox / "data").exists()
    assert not sidecar.exists()
    stop_empty = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_empty.returncode == 0, stop_empty.stderr


def test_apptainer_shared_sandbox_cleanup_preserves_live_job_mountpoint(
    tmp_path,
):
    source_interactive = tmp_path / "bigdata-source"
    source_b = tmp_path / "job-b-source"
    source_c = tmp_path / "job-c-source"
    for source in (source_interactive, source_b, source_c):
        source.mkdir()
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")

    interactive_state = tmp_path / "runtime" / "state-interactive"
    interactive_state.mkdir(mode=0o700)
    interactive_plan = _write_plan(
        tmp_path / "plan-interactive.json",
        _plan(_mount(1, source_interactive, "/bigdata", "ro")),
    )
    port = _free_port()
    banners: list[_BannerServer] = []
    interactive_env = dict(env)
    interactive_env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(interactive_plan),
            "COMPUTEMCP_CONTAINER_PORT": str(port),
            "COMPUTEMCP_SSH_WAIT_SECONDS": "3",
            "COMPUTEMCP_JOB_ID": "interactive-build",
            "COMPUTEMCP_STATE_DIR": str(interactive_state),
        }
    )
    try:
        started_proc = subprocess.Popen(
            ["bash", str(CONTAINER), "start"],
            env=interactive_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        # The start helper rejects an occupied port before invoking the runtime;
        # start the banner only after the fake runtime reports instance start.
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if log.exists() and '"instance", "start"' in log.read_text(
                encoding="utf-8"
            ):
                banners.append(_BannerServer(port))
                break
            if started_proc.poll() is not None:
                break
            time.sleep(0.02)
        started_out, started_err = started_proc.communicate(timeout=30)
        assert started_proc.returncode == 0, (started_out, started_err)
    finally:
        for banner in banners:
            banner.close()
    live_mount = sandbox / "bigdata"
    assert live_mount.is_dir()
    assert sidecar.is_file()

    def headless_env(job_id: str, state: Path, plan: Path) -> dict[str, str]:
        state.mkdir(mode=0o700)
        _write_headless_spec(state, "/home/ubuntu")
        result = dict(env)
        result.update(
            {
                "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
                "COMPUTEMCP_DATA_PLAN_FILE": str(plan),
                "COMPUTEMCP_RUN_MODE": "headless",
                "COMPUTEMCP_JOB_KIND": "private",
                "COMPUTEMCP_JOB_ID": job_id,
                "COMPUTEMCP_STATE_DIR": str(state),
            }
        )
        return result

    job_b_state = tmp_path / "runtime" / "state-job-b"
    job_b_plan = _write_plan(
        tmp_path / "plan-job-b.json",
        _plan(_mount(1, source_b, "/mnt/job-b/input", "ro")),
    )
    job_b_env = headless_env("headless-b", job_b_state, job_b_plan)
    run_b = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=job_b_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_b.returncode == 0, run_b.stderr
    # The running interactive container still mounts /bigdata.
    assert live_mount.is_dir()
    job_b_mount = sandbox / "mnt" / "job-b" / "input"
    assert job_b_mount.is_dir()
    stop_b = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=job_b_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_b.returncode == 0, stop_b.stderr
    assert not job_b_mount.exists()
    assert not (sandbox / "mnt").exists()
    assert live_mount.is_dir()
    assert sidecar.is_file()

    # Sequential headless reuse of the same sandbox, including a job that
    # mounts the live job's destination: the reference keeps the directory
    # until the interactive job exits.  Model a managed allocation holding the
    # per-job state lock instead of the direct-mode liveness marker.
    job_lock_fd = os.open(
        interactive_state / "job-run.lock",
        os.O_RDWR | os.O_CREAT,
        0o600,
    )
    try:
        fcntl.flock(job_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for marker in interactive_state.glob("data-mount-dirs.active.*"):
            marker.unlink()
        job_c_state = tmp_path / "runtime" / "state-job-c"
        job_c_plan = _write_plan(
            tmp_path / "plan-job-c.json",
            _plan(_mount(1, source_c, "/bigdata", "ro")),
        )
        job_c_env = headless_env("headless-c", job_c_state, job_c_plan)
        run_c = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=job_c_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert run_c.returncode == 0, run_c.stderr
        assert live_mount.is_dir()
        doc = json.loads(sidecar.read_text(encoding="utf-8"))
        entries = {entry["path"]: entry for entry in doc["entries"]}
        assert len(entries["bigdata"]["owners"]) == 2
        stop_c = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=job_c_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert stop_c.returncode == 0, stop_c.stderr
        assert live_mount.is_dir()
        doc = json.loads(sidecar.read_text(encoding="utf-8"))
        entries = {entry["path"]: entry for entry in doc["entries"]}
        assert len(entries["bigdata"]["owners"]) == 1

        # Report the started instance as running so stop takes the normal
        # "instance stopped" path and releases this job's own reference even
        # though its liveness holder is still alive at cleanup time.
        start_argv = [
            entry["argv"]
            for entry in _runtime_log(log)
            if entry["argv"][:2] == ["instance", "start"]
        ][-1]
        interactive_env["FAKE_APPTAINER_INSTANCE_LIST"] = (
            f"{start_argv[-1]} 123 local image\n"
        )
        stopped = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=interactive_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert stopped.returncode == 0, stopped.stderr
        assert not live_mount.exists()
        assert not sandbox.joinpath("mnt").exists()
        assert not sidecar.exists()
        assert not list(interactive_state.glob("data-mount-dirs.active.*"))
        assert not list(job_b_state.glob("data-mount-dirs.active.*"))
        assert not list(job_c_state.glob("data-mount-dirs.active.*"))
    finally:
        fcntl.flock(job_lock_fd, fcntl.LOCK_UN)
        os.close(job_lock_fd)


def test_apptainer_data_mount_cleanup_preserves_content_and_rejects_tamper(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/nonempty/input", "ro")),
    )
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    created = sandbox / "srv" / "nonempty" / "input"
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    (created / "keep.txt").write_text("persist\n", encoding="utf-8")
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stderr
    assert (created / "keep.txt").read_text(encoding="utf-8") == "persist\n"
    assert not Path(str(sandbox) + ".data-mount-dirs.json").exists()

    # A tracked component replaced by a symlink is never followed or removed.
    sym_root = tmp_path / "symlink-case"
    sym_env = _apptainer_env(sym_root, tmp_path / "sym.log")
    sym_sandbox = _make_apptainer_headless_sandbox(sym_root)
    sym_state = Path(sym_env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(sym_state, "/home/ubuntu")
    sym_plan = _write_plan(
        sym_root / "plan.json",
        _plan(_mount(1, source, "/srv/linkcase/input", "ro")),
    )
    outside = sym_root / "outside"
    outside.mkdir()
    sym_env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sym_sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(sym_plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    sym_run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=sym_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert sym_run.returncode == 0, sym_run.stderr
    sym_created = sym_sandbox / "srv" / "linkcase" / "input"
    sym_created.rmdir()
    sym_created.symlink_to(outside, target_is_directory=True)
    sym_stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=sym_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert sym_stop.returncode == 0, sym_stop.stderr
    assert sym_created.is_symlink()
    assert list(outside.iterdir()) == []
    assert not Path(str(sym_sandbox) + ".data-mount-dirs.json").exists()

    # A symlinked tracking file is rejected fail-closed and never followed.
    tamper_root = tmp_path / "tamper-case"
    tamper_env = _apptainer_env(tamper_root, tmp_path / "tamper.log")
    tamper_sandbox = _make_apptainer_headless_sandbox(tamper_root)
    tamper_state = Path(tamper_env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(tamper_state, "/home/ubuntu")
    tamper_plan = _write_plan(
        tamper_root / "plan.json",
        _plan(_mount(1, source, "/srv/tamper/input", "ro")),
    )
    tamper_env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(tamper_sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(tamper_plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    tamper_run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=tamper_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert tamper_run.returncode == 0, tamper_run.stderr
    tamper_created = tamper_sandbox / "srv" / "tamper" / "input"
    tamper_sidecar = Path(str(tamper_sandbox) + ".data-mount-dirs.json")
    outside_file = tamper_root / "sidecar-target.json"
    outside_file.write_text("untouched\n", encoding="utf-8")
    tamper_sidecar.unlink()
    tamper_sidecar.symlink_to(outside_file)
    tamper_stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=tamper_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert tamper_stop.returncode != 0
    assert "data mount cleanup failed [state_invalid]" in tamper_stop.stderr
    assert outside_file.read_text(encoding="utf-8") == "untouched\n"
    assert tamper_created.is_dir()
    assert tamper_sidecar.is_symlink()


def test_apptainer_start_failure_removes_created_mount_destinations(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/job/input", "ro")),
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_SSH_WAIT_SECONDS": "3",
        }
    )
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    holder_pid_file = state / "writable-lock.holder.pid"
    marker_lock = Path(
        str(_marker_path(state, env["COMPUTEMCP_JOB_ID"])) + ".lock"
    )
    proc = subprocess.Popen(
        ["bash", str(CONTAINER), "start"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    holder_pid: int | None = None
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if holder_pid_file.is_file():
            value = holder_pid_file.read_text(encoding="utf-8").strip()
            if value.isdigit():
                holder_pid = int(value)
                break
        if proc.poll() is not None:
            break
        time.sleep(0.02)
    out, err = proc.communicate(timeout=30)
    assert proc.returncode != 0, (out, err)
    assert holder_pid is not None, err
    assert any(
        entry["argv"][:2] == ["instance", "start"]
        for entry in _runtime_log(log)
    )
    assert not (sandbox / "srv").exists()
    assert not Path(str(sandbox) + ".data-mount-dirs.json").exists()
    assert not holder_pid_file.exists()
    _assert_pid_dead(holder_pid)
    _wait_marker_lock_released(marker_lock)
    _wait_holder_gone(state)


def test_apptainer_start_prepare_failure_stops_holder(tmp_path):
    mounts = []
    for index in range(32):
        source = tmp_path / f"source-{index:02d}"
        source.mkdir()
        components = [f"d{index:02d}"] + ["x"] * 32
        mounts.append(
            _mount(index + 1, source, "/" + "/".join(components), "ro")
        )
    plan_path = _write_plan(tmp_path / "plan.json", _plan(*mounts))
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
        }
    )
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    holder_pid_file = state / "writable-lock.holder.pid"
    marker_lock = Path(
        str(_marker_path(state, env["COMPUTEMCP_JOB_ID"])) + ".lock"
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "too many tracked mountpoint directories" in result.stderr
    assert not holder_pid_file.exists()
    assert marker_lock.is_file()
    _wait_marker_lock_released(marker_lock)
    _wait_holder_gone(state)
    assert not (sandbox / "d00").exists()
    assert not Path(str(sandbox) + ".data-mount-dirs.json").exists()


def test_apptainer_sandbox_destination_conflict_quarantined(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest))
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = tmp_path / "runtime" / "sandbox"
    contract = sandbox / "etc/computemcp/runtime-contract"
    contract.parent.mkdir(parents=True, exist_ok=True)
    contract.write_text("2\n", encoding="utf-8")
    occupied = sandbox / dest.lstrip("/")
    occupied.mkdir(parents=True)
    (occupied / "existing.txt").write_text("x", encoding="utf-8")
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "data mount warning [destination_quarantined]" in result.stderr
    assert occupied.is_dir() and not occupied.is_symlink()
    assert list(occupied.iterdir()) == []
    assert stat.S_IMODE(occupied.stat().st_mode) == 0o755
    quarantine = sandbox.parent / "data-mount-quarantine"
    qdirs = list(quarantine.iterdir())
    assert len(qdirs) == 1, qdirs
    qdir = qdirs[0]
    assert stat.S_IMODE(qdir.stat().st_mode) == 0o700
    manifest = json.loads((qdir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["state"] == "complete"
    assert manifest["destination"] == dest
    assert manifest["content_type"] == "directory"
    assert (qdir / "payload" / "existing.txt").read_text(encoding="utf-8") == "x"
    assert stat.S_IMODE((qdir / "manifest.json").stat().st_mode) == 0o600
    execs = [
        entry
        for entry in _runtime_log(log)
        if entry["argv"] and entry["argv"][0] == "exec" and "computemcp-inspect" not in entry["argv"]
    ]
    assert len(execs) == 1
    bind = _arg_after(execs[0]["argv"], "--bind")
    assert f"{source}:{dest}:ro" in bind


def test_apptainer_fakeroot_start_includes_rw_and_ro_binds(tmp_path):
    source_ro = tmp_path / "in put"
    source_rw = tmp_path / "out put"
    source_ro.mkdir()
    source_rw.mkdir()
    dest_ro = "/mnt/computemcp/input data"
    dest_rw = "/mnt/computemcp/result data"
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(
            _mount(1, source_ro, dest_ro, "ro"),
            _mount(2, source_rw, dest_rw, "rw"),
        ),
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
        }
    )
    subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    entries = _runtime_log(log)
    starts = [
        entry
        for entry in entries
        if entry["argv"][:2] == ["instance", "start"]
    ]
    assert len(starts) == 1, entries
    argv = starts[0]["argv"]
    assert _arg_after(argv, "--no-mount") == ["home,cwd,hostfs,bind-paths"]
    assert "--fakeroot" in argv and "--writable" in argv
    binds = _arg_after(argv, "--bind")
    assert f"{source_ro}:{dest_ro}:ro" in binds
    assert f"{source_rw}:{dest_rw}" in binds
    assert f"{env['COMPUTEMCP_HOST_HOME']}:/root" in binds
    assert f"{env['COMPUTEMCP_HOST_HOME']}:/home/ubuntu" in binds
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stderr


def test_apptainer_clean_start_includes_data_binds(tmp_path):
    source = tmp_path / "in put"
    source.mkdir()
    dest = "/mnt/computemcp/input data"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest, "ro"))
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    clean_image = tmp_path / "base.sif"
    clean_image.write_bytes(b"image")
    env.update(
        {
            "COMPUTEMCP_ROOT_MODE": "clean",
            "COMPUTEMCP_CLEAN_IMAGE": str(clean_image),
            "COMPUTEMCP_IMAGE_DIGEST": "sha256:"
            + hashlib.sha256(clean_image.read_bytes()).hexdigest(),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    entries = _runtime_log(log)
    # Clean destination inspection runs in the image before instance start.
    assert any(
        entry["argv"] and entry["argv"][0] == "exec" and "computemcp-inspect" in entry["argv"]
        for entry in entries
    ), entries
    starts = [
        entry for entry in entries if entry["argv"][:2] == ["instance", "start"]
    ]
    assert len(starts) == 1, (entries, result.stderr)
    argv = starts[0]["argv"]
    assert "--writable-tmpfs" in argv
    assert _arg_after(argv, "--no-mount") == ["home,cwd,hostfs,bind-paths"]
    binds = _arg_after(argv, "--bind")
    assert f"{source}:{dest}:ro" in binds
    assert f"{env['COMPUTEMCP_HOST_HOME']}:/home/ubuntu" in binds


def test_all_runtime_mount_sites_use_data_argv_arrays():
    container = CONTAINER.read_text(encoding="utf-8")
    assert container.count('${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"}') >= 7
    assert container.count('${DATA_DOCKER_MOUNT[@]}') >= 2
    assert container.count('--mount "type=bind,src=$HOST_HOME') >= 2
    assert not re.search(r"ARGS\+=\(-v\b|ARGS\+=\(--volume\b", container)
    assert "--volume " not in container
    assert "nosymfollow" not in container
    assert "APPTAINER_BIND APPTAINER_BINDPATH SINGULARITY_BIND SINGULARITY_BINDPATH" in container


def test_readme_documents_data_mounts_and_activation():
    text = README.read_text(encoding="utf-8")
    flat = " ".join(text.split())
    for needle in (
        "data_mounts_v1",
        "data_source_create_v1",
        "data-plan.json",
        "data-activation-request.json",
        "data-activation-decision.json",
        "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT",
        "COMPUTEMCP_DATA_PLAN_FILE",
        "mount_path_conflict",
        '--mount "type=bind',
        "--bind",
        "nested mountpoint",
        "headless",
        "destination_quarantined",
        "data-mount-quarantine",
        "manifest.json",
        "mount_not_active",
        "mount_access_mismatch",
        "Active-mount verification",
        "writable_concurrency",
        "writable-deferred",
        "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS",
    ):
        assert needle in text or needle in flat, needle


def test_apptainer_tracking_ignores_cross_node_dev_ino_and_rejects_tamper(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/nodecase/input", "ro")),
    )
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    created = sandbox / "srv" / "nodecase" / "input"
    assert created.is_dir()
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert doc["sandbox"] == str(sandbox)
    assert len(doc["entries"]) == 3
    # Simulate cleanup on another node/mount where local dev/ino values differ:
    # dev/ino fields are informational and must not invalidate valid state.
    doc["sandbox_dev"] += 123456
    doc["sandbox_ino"] += 654321
    for entry in doc["entries"]:
        entry["dev"] += 777
        entry["ino"] += 888
    sidecar.write_text(json.dumps(doc, sort_keys=True), encoding="utf-8")
    sidecar.chmod(0o600)
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stderr
    assert not created.exists()
    assert not (sandbox / "srv").exists()
    assert not sidecar.exists()

    # Tampered relative path is rejected before any removal.
    path_case = tmp_path / "path-tamper"
    path_env = _apptainer_env(path_case, tmp_path / "path.log")
    path_sandbox = _make_apptainer_headless_sandbox(path_case)
    path_state = Path(path_env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(path_state, "/home/ubuntu")
    path_plan = _write_plan(
        path_case / "plan.json",
        _plan(_mount(1, source, "/srv/pathcase/input", "ro")),
    )
    path_env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(path_sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(path_plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    path_run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=path_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert path_run.returncode == 0, path_run.stderr
    path_sidecar = Path(str(path_sandbox) + ".data-mount-dirs.json")
    path_doc = json.loads(path_sidecar.read_text(encoding="utf-8"))
    path_doc["entries"][0]["path"] = "../escape"
    path_sidecar.write_text(json.dumps(path_doc, sort_keys=True), encoding="utf-8")
    path_sidecar.chmod(0o600)
    path_stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=path_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert path_stop.returncode != 0
    assert "data mount cleanup failed [state_invalid]" in path_stop.stderr
    assert (path_sandbox / "srv" / "pathcase" / "input").is_dir()
    assert path_sidecar.exists()

    # Overly broad tracking-file mode is rejected, directories stay untouched.
    mode_case = tmp_path / "mode-tamper"
    mode_env = _apptainer_env(mode_case, tmp_path / "mode.log")
    mode_sandbox = _make_apptainer_headless_sandbox(mode_case)
    mode_state = Path(mode_env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(mode_state, "/home/ubuntu")
    mode_plan = _write_plan(
        mode_case / "plan.json",
        _plan(_mount(1, source, "/srv/modecase/input", "ro")),
    )
    mode_env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(mode_sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(mode_plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    mode_run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=mode_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert mode_run.returncode == 0, mode_run.stderr
    mode_sidecar = Path(str(mode_sandbox) + ".data-mount-dirs.json")
    mode_sidecar.chmod(0o644)
    mode_stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=mode_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert mode_stop.returncode != 0
    assert "data mount cleanup failed [state_invalid]" in mode_stop.stderr
    assert (mode_sandbox / "srv" / "modecase" / "input").is_dir()

    if os.geteuid() == 0:
        mode_sidecar.chmod(0o600)
        os.chown(mode_sidecar, 1, 1)
        owner_stop = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=mode_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert owner_stop.returncode != 0
        assert "data mount cleanup failed [state_invalid]" in owner_stop.stderr
        assert (mode_sandbox / "srv" / "modecase" / "input").is_dir()


def test_apptainer_mountpoint_tracking_entry_boundary_and_rollback(tmp_path):
    def build_plan(root: Path, depth: int) -> tuple[Path, list[str]]:
        mounts = []
        destinations = []
        for index in range(32):
            source = root / f"source-{index:02d}"
            source.mkdir(parents=True, exist_ok=True)
            components = [f"d{index:02d}"] + ["x"] * (depth - 1)
            destination = "/" + "/".join(components)
            mounts.append(_mount(index + 1, source, destination, "ro"))
            destinations.append(destination)
        return _write_plan(root / f"plan-{depth}.json", _plan(*mounts)), destinations

    # Exact maximum accepted tracked-entry count: 32 mounts x 32 components.
    max_case = tmp_path / "max-entries"
    max_case.mkdir()
    max_plan, max_destinations = build_plan(max_case, 32)
    max_env = _apptainer_env(max_case, max_case / "apptainer.log")
    max_sandbox = _make_apptainer_headless_sandbox(max_case)
    max_state = Path(max_env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(max_state, "/home/ubuntu")
    max_env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(max_sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(max_plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    max_run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=max_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert max_run.returncode == 0, max_run.stderr
    max_sidecar = Path(str(max_sandbox) + ".data-mount-dirs.json")
    assert len(json.loads(max_sidecar.read_text(encoding="utf-8"))["entries"]) == 1024
    assert (max_sandbox / max_destinations[0].lstrip("/")).is_dir()
    max_stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=max_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert max_stop.returncode == 0, max_stop.stderr
    assert not max_sidecar.exists()
    assert not (max_sandbox / "d00").exists()

    # One entry above the limit fails before creating any directory.
    over_case = tmp_path / "over-entries"
    over_case.mkdir()
    over_plan, over_destinations = build_plan(over_case, 33)
    over_env = _apptainer_env(over_case, over_case / "apptainer.log")
    over_sandbox = _make_apptainer_headless_sandbox(over_case)
    over_state = Path(over_env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(over_state, "/home/ubuntu")
    over_env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(over_sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(over_plan),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    over_run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=over_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert over_run.returncode != 0
    assert "too many tracked mountpoint directories" in over_run.stderr
    assert not (over_sandbox / over_destinations[0].lstrip("/")).exists()
    assert not Path(str(over_sandbox) + ".data-mount-dirs.json").exists()

    # Rollback removes already-created dirs when tracking write fails.
    if os.geteuid() != 0:
        rollback_case = tmp_path / "rollback-track"
        rollback_case.mkdir()
        source = rollback_case / "source"
        source.mkdir()
        rollback_plan = _write_plan(
            rollback_case / "plan.json",
            _plan(_mount(1, source, "/srv/rollback/input", "ro")),
        )
        rollback_env = _apptainer_env(
            rollback_case, rollback_case / "apptainer.log"
        )
        rollback_sandbox = _make_apptainer_headless_sandbox(rollback_case)
        rollback_state = Path(rollback_env["COMPUTEMCP_STATE_DIR"])
        _write_headless_spec(rollback_state, "/home/ubuntu")
        rollback_env.update(
            {
                "COMPUTEMCP_SANDBOX_DIR": str(rollback_sandbox),
                "COMPUTEMCP_DATA_PLAN_FILE": str(rollback_plan),
                "COMPUTEMCP_RUN_MODE": "headless",
                "COMPUTEMCP_JOB_KIND": "private",
            }
        )
        os.chmod(rollback_case, 0o500)
        try:
            rollback_run = subprocess.run(
                ["bash", str(CONTAINER), "run"],
                env=rollback_env,
                capture_output=True,
                text=True,
                timeout=30,
            )
        finally:
            os.chmod(rollback_case, 0o700)
        assert rollback_run.returncode != 0
        assert "cannot write tracking file" in rollback_run.stderr
        assert not (rollback_sandbox / "srv").exists()
        assert not Path(str(rollback_sandbox) + ".data-mount-dirs.json").exists()


# ---------------------------------------------------------------------------
# Tracking ownership, liveness, tamper, migration and tracking-lock coverage
# ---------------------------------------------------------------------------


def test_apptainer_dead_owner_pruning_and_stale_marker_cleanup(tmp_path):
    source_a = tmp_path / "source-a"
    source_b = tmp_path / "source-b"
    source_c = tmp_path / "source-c"
    for source in (source_a, source_b, source_c):
        source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    runtime = tmp_path / "runtime"

    state_a = runtime / "state-a"
    plan_a = _write_plan(
        tmp_path / "plan-a.json",
        _plan(_mount(1, source_a, "/srv/job-a/input", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan_a)
    run_a = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_a.returncode == 0, run_a.stderr
    token_a = _owner_token("job-a", state_a)
    dir_a = sandbox / "srv" / "job-a" / "input"
    assert dir_a.is_dir()
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert token_a in doc["owners"]

    # An unlocked leftover job-run.lock must not keep a dead marker alive, and
    # a dead process marker must be pruned even when the lock file is present.
    job_lock = state_a / "job-run.lock"
    job_lock.write_text("", encoding="utf-8")
    job_lock.chmod(0o600)
    dead_pid, dead_start = _dead_pid_and_start_time()
    _write_marker_doc(
        state_a,
        "job-a",
        sandbox,
        pid=dead_pid,
        start_time=dead_start,
    )

    state_b = runtime / "state-b"
    plan_b = _write_plan(
        tmp_path / "plan-b.json",
        _plan(_mount(1, source_b, "/mnt/job-b/input", "ro")),
    )
    env_b = _headless_sandbox_env(env, sandbox, "job-b", state_b, plan_b)
    run_b = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_b.returncode == 0, run_b.stderr
    assert not dir_a.exists()
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert token_a not in doc["owners"]
    assert all(entry["path"] != "srv/job-a/input" for entry in doc["entries"])
    token_b = _owner_token("job-b", state_b)
    assert token_b in doc["owners"]

    # A vanished owner state directory is no longer proof of death: cleanup
    # fails closed and keeps the owner reference and destination for a later
    # retry.  Let the detached pid-mode holder finish unlinking its PID file
    # before removing the state directory.
    _wait_holder_gone(state_b)
    shutil.rmtree(state_b)
    state_c = runtime / "state-c"
    plan_c = _write_plan(
        tmp_path / "plan-c.json",
        _plan(_mount(1, source_c, "/data/job-c/input", "ro")),
    )
    env_c = _headless_sandbox_env(env, sandbox, "job-c", state_c, plan_c)
    run_c = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_c,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_c.returncode == 0, run_c.stderr
    assert (sandbox / "mnt" / "job-b" / "input").is_dir()
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert token_b in doc["owners"]
    kept_b = [
        entry for entry in doc["entries"] if entry["path"] == "mnt/job-b/input"
    ]
    assert kept_b and kept_b[0]["owners"] == [token_b]
    assert _owner_token("job-c", state_c) in doc["owners"]
    assert (sandbox / "data" / "job-c" / "input").is_dir()


def test_cleanup_quiescent_prunes_dead_owner_and_keeps_live_current_token(
    tmp_path,
):
    root = tmp_path / "quiescent"
    root.mkdir()
    sandbox = _make_apptainer_headless_sandbox(root)
    source = root / "source"
    source.mkdir()
    state_dead = root / "state-dead"
    prepare_dead = _run_prepare_block(
        sandbox, state_dead, "job-dead", "/srv/dead/input"
    )
    assert prepare_dead.returncode == 0, prepare_dead.stderr
    state_own = root / "state-own"
    prepare_own = _run_prepare_block(
        sandbox, state_own, "job-own", "/srv/own/input"
    )
    assert prepare_own.returncode == 0, prepare_own.stderr
    dead_pid, dead_start = _dead_pid_and_start_time()
    _write_marker_doc(
        state_dead,
        "job-dead",
        sandbox,
        pid=dead_pid,
        start_time=dead_start,
    )
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    dead_dir = sandbox / "srv" / "dead" / "input"
    own_dir = sandbox / "srv" / "own" / "input"
    assert dead_dir.is_dir() and own_dir.is_dir()

    # Quiescent mode (inherited fd 6 lock) prunes the provably dead owner but
    # keeps the invoking job's own live reference and marker while running.
    cleanup = _run_cleanup_function(
        sandbox, "job-own", state_own, inherited_fd=6
    )
    assert cleanup.returncode == 0, cleanup.stderr
    assert not dead_dir.exists()
    assert not (sandbox / "srv" / "dead").exists()
    assert own_dir.is_dir()
    token_dead = _owner_token("job-dead", state_dead)
    token_own = _owner_token("job-own", state_own)
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert token_dead not in doc["owners"]
    assert token_own in doc["owners"]
    entries = {entry["path"]: entry for entry in doc["entries"]}
    assert entries["srv/own/input"]["owners"] == [token_own]
    assert "srv/dead/input" not in entries
    assert _marker_path(state_own, "job-own").is_file()

    # Once the invoking runtime is declared stopped its own reference, empty
    # directories and marker are released.
    stopped = _run_cleanup_function(
        sandbox, "job-own", state_own, token_stopped=1, inherited_fd=6
    )
    assert stopped.returncode == 0, stopped.stderr
    assert not (sandbox / "srv").exists()
    assert not sidecar.exists()
    assert not _marker_path(state_own, "job-own").exists()


def test_cleanup_shared_mode_keeps_cross_host_free_lock_owner(tmp_path):
    root = tmp_path / "shared-mode"
    root.mkdir()
    sandbox = _make_apptainer_headless_sandbox(root)
    source = root / "source"
    source.mkdir()
    state_dead = root / "state-dead"
    prepare_dead = _run_prepare_block(
        sandbox, state_dead, "job-dead", "/srv/dead/input"
    )
    assert prepare_dead.returncode == 0, prepare_dead.stderr
    state_remote = root / "state-remote"
    prepare_remote = _run_prepare_block(
        sandbox, state_remote, "job-remote", "/srv/remote/input"
    )
    assert prepare_remote.returncode == 0, prepare_remote.stderr
    dead_pid, dead_start = _dead_pid_and_start_time()
    _write_marker_doc(
        state_dead,
        "job-dead",
        sandbox,
        pid=dead_pid,
        start_time=dead_start,
    )
    _write_marker_doc(
        state_remote,
        "job-remote",
        sandbox,
        host="other-node",
        pid=4242,
        start_time=1,
    )
    marker_lock = Path(str(_marker_path(state_remote, "job-remote")) + ".lock")
    marker_lock.write_text("", encoding="utf-8")
    marker_lock.chmod(0o600)
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    dead_dir = sandbox / "srv" / "dead" / "input"
    remote_dir = sandbox / "srv" / "remote" / "input"
    assert dead_dir.is_dir() and remote_dir.is_dir()
    state_clean = root / "state-clean"
    state_clean.mkdir(mode=0o700)

    # Another process holds the sandbox lock: cleanup runs in shared mode.  A
    # same-host dead owner is still provably dead, while a foreign-host owner
    # with a free holder lock is "unknown" and must stay tracked.
    lock_path = Path(str(sandbox) + ".lock")
    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        cleanup = _run_cleanup_function(sandbox, "job-clean", state_clean)
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)
    assert cleanup.returncode == 0, cleanup.stderr
    assert not dead_dir.exists()
    assert not (sandbox / "srv" / "dead").exists()
    assert remote_dir.is_dir()
    token_dead = _owner_token("job-dead", state_dead)
    token_remote = _owner_token("job-remote", state_remote)
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert token_dead not in doc["owners"]
    assert token_remote in doc["owners"]
    entries = {entry["path"]: entry for entry in doc["entries"]}
    assert entries["srv/remote/input"]["owners"] == [token_remote]
    assert "srv/dead/input" not in entries


def test_apptainer_live_marker_preserved_with_unlocked_job_lock(tmp_path):
    source_a = tmp_path / "source-a"
    source_b = tmp_path / "source-b"
    for source in (source_a, source_b):
        source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    runtime = tmp_path / "runtime"

    state_a = runtime / "state-a"
    plan_a = _write_plan(
        tmp_path / "plan-a.json",
        _plan(_mount(1, source_a, "/shared/data", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan_a)
    run_a = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_a.returncode == 0, run_a.stderr
    token_a = _owner_token("job-a", state_a)
    live_dir = sandbox / "shared" / "data"
    assert live_dir.is_dir()
    # Model a live direct/detached job whose state directory also contains an
    # unlocked job-run.lock left behind by an earlier managed job.
    _write_marker_doc(state_a, "job-a", sandbox)
    job_lock = state_a / "job-run.lock"
    job_lock.write_text("", encoding="utf-8")
    job_lock.chmod(0o600)

    state_b = runtime / "state-b"
    plan_b = _write_plan(
        tmp_path / "plan-b.json",
        _plan(_mount(1, source_b, "/shared/data", "ro")),
    )
    env_b = _headless_sandbox_env(env, sandbox, "job-b", state_b, plan_b)
    run_b = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_b.returncode == 0, run_b.stderr
    assert live_dir.is_dir()
    token_b = _owner_token("job-b", state_b)
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    entries = {entry["path"]: entry for entry in doc["entries"]}
    assert set(entries["shared/data"]["owners"]) == {token_a, token_b}
    assert token_a in doc["owners"] and token_b in doc["owners"]

    stop_b = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_b.returncode == 0, stop_b.stderr
    assert live_dir.is_dir()
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    entries = {entry["path"]: entry for entry in doc["entries"]}
    assert entries["shared/data"]["owners"] == [token_a]
    assert token_a in doc["owners"] and token_b not in doc["owners"]

    # Once the marker process is dead (even alongside the unlocked lock file),
    # cleanup prunes the owner, the directory and the tracking file.
    dead_pid, dead_start = _dead_pid_and_start_time()
    _write_marker_doc(
        state_a,
        "job-a",
        sandbox,
        pid=dead_pid,
        start_time=dead_start,
    )
    state_c = runtime / "state-c"
    env_c = _headless_sandbox_env(env, sandbox, "job-c", state_c, None)
    stop_c = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_c,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_c.returncode == 0, stop_c.stderr
    assert not live_dir.exists()
    assert not sidecar.exists()


def test_apptainer_legacy_v1_tracking_sidecar_refusal(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    legacy_dir = sandbox / "srv" / "legacy" / "input"
    legacy_dir.mkdir(parents=True)
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    v1_doc = {
        "version": 1,
        "sandbox": str(sandbox),
        "deployment_id": "",
        "generation": "",
        "sandbox_dev": 1,
        "sandbox_ino": 2,
        "entries": [{"path": "srv/legacy/input", "dev": 1, "ino": 2}],
    }
    sidecar.write_text(
        json.dumps(v1_doc, sort_keys=True) + "\n", encoding="utf-8"
    )
    sidecar.chmod(0o600)
    original = sidecar.read_bytes()
    stop_env = dict(env)
    stop_env["COMPUTEMCP_SANDBOX_DIR"] = str(sandbox)

    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=stop_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode != 0
    assert "data mount cleanup failed [state_invalid]" in stop.stderr
    assert "legacy version 1" in stop.stderr
    assert "README: Upgrading from v1 tracking state" in stop.stderr
    assert sidecar.read_bytes() == original
    assert legacy_dir.is_dir()

    plan = _write_plan(
        tmp_path / "plan-v1.json",
        _plan(_mount(1, source, "/mnt/new/input", "ro")),
    )
    run_env = _headless_sandbox_env(env, sandbox, "job-v1", state, plan)
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=run_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode != 0
    assert "state_invalid" in run.stderr
    assert "legacy version 1" in run.stderr
    assert sidecar.read_bytes() == original
    assert legacy_dir.is_dir()
    assert not (sandbox / "mnt").exists()
    prepare = _run_prepare_block(sandbox, state, "job-v1", "/mnt/new/input")
    assert prepare.returncode != 0
    assert "data mount preparation failed [state_invalid]" in prepare.stderr
    assert "legacy version 1" in prepare.stderr
    assert sidecar.read_bytes() == original


@pytest.mark.parametrize("kind", ["symlink", "broad"])
def test_apptainer_tracking_lock_tamper_fails_closed(tmp_path, kind):
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    runtime = tmp_path / "runtime"
    state = runtime / "state-a"
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/lockcase/input", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state, plan)
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    created = sandbox / "srv" / "lockcase" / "input"
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    sidecar_before = sidecar.read_bytes()
    lock_path = Path(str(sandbox) + ".data-mount-dirs.lock")
    assert lock_path.is_file()
    outside = tmp_path / "outside-lock"
    outside.write_text("keep\n", encoding="utf-8")
    if kind == "symlink":
        lock_path.unlink()
        lock_path.symlink_to(outside)
    else:
        lock_path.chmod(0o644)

    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode != 0
    assert "data mount cleanup failed [state_invalid]" in stop.stderr
    assert created.is_dir()
    assert sidecar.read_bytes() == sidecar_before
    assert outside.read_text(encoding="utf-8") == "keep\n"

    new_plan = _write_plan(
        tmp_path / "plan-new.json",
        _plan(_mount(1, source, "/mnt/new/input", "ro")),
    )
    env_b = _headless_sandbox_env(
        env, sandbox, "job-lock-b", runtime / "state-b", new_plan
    )
    run_b = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run_b.returncode != 0
    assert "state_invalid" in run_b.stderr
    assert not (sandbox / "mnt").exists()
    assert sidecar.read_bytes() == sidecar_before


def _setup_marker_tamper_case(tmp_path: Path) -> tuple[dict[str, str], Path, Path, Path, Path, Path]:
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    runtime = tmp_path / "runtime"
    state_a = runtime / "state-a"
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/marker/input", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan)
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    created = sandbox / "srv" / "marker" / "input"
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    marker = _marker_path(state_a, "job-a")
    assert created.is_dir() and sidecar.is_file() and marker.is_file()
    return env, sandbox, runtime, state_a, created, sidecar


@pytest.mark.parametrize(
    "case",
    ["symlink", "broad", "shape", "lock_symlink", "lock_broad", "wrong_owner"],
)
def test_apptainer_liveness_marker_tamper_fails_closed(tmp_path, case):
    if case == "wrong_owner" and os.geteuid() != 0:
        pytest.skip("changing file ownership requires root")
    (
        env,
        sandbox,
        runtime,
        state_a,
        created,
        sidecar,
    ) = _setup_marker_tamper_case(tmp_path)
    marker = _marker_path(state_a, "job-a")
    marker_lock = Path(str(marker) + ".lock")
    if not marker_lock.exists():
        marker_lock.write_text("", encoding="utf-8")
        marker_lock.chmod(0o600)
    sidecar_before = sidecar.read_bytes()
    outside = tmp_path / "outside-marker"
    outside.write_text("keep\n", encoding="utf-8")
    if case == "symlink":
        marker.unlink()
        marker.symlink_to(outside)
    elif case == "broad":
        marker.chmod(0o644)
    elif case == "shape":
        _write_marker_doc(
            state_a,
            "job-a",
            sandbox,
            doc={"version": 1, "job": "job-a", "sandbox": str(sandbox)},
        )
    elif case == "lock_symlink":
        marker_lock.unlink()
        marker_lock.symlink_to(outside)
    elif case == "lock_broad":
        marker_lock.chmod(0o644)
    else:
        os.chown(marker, 1, 1)

    env_b = dict(env)
    env_b.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_JOB_ID": "job-b",
            "COMPUTEMCP_STATE_DIR": str(runtime / "state-b"),
        }
    )
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode != 0
    assert "data mount cleanup failed [state_invalid]" in stop.stderr
    assert created.is_dir()
    assert sidecar.read_bytes() == sidecar_before
    assert outside.read_text(encoding="utf-8") == "keep\n"



@pytest.mark.parametrize("case", ["lock_symlink", "lock_broad", "lock_held"])
def test_deleted_marker_validates_and_probes_marker_lock(tmp_path, case):
    root = tmp_path / ("deleted-marker-" + case)
    root.mkdir()
    sandbox = _make_apptainer_headless_sandbox(root)
    state_owner = root / "state-owner"
    prepared = _run_prepare_block(
        sandbox, state_owner, "job-owner", "/srv/owner/input"
    )
    assert prepared.returncode == 0, prepared.stderr
    dest_dir = sandbox / "srv" / "owner" / "input"
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    marker = _marker_path(state_owner, "job-owner")
    token = _owner_token("job-owner", state_owner)
    marker_lock = Path(str(marker) + ".lock")
    assert dest_dir.is_dir() and sidecar.is_file() and marker.is_file()
    sidecar_before = sidecar.read_bytes()
    marker.unlink()
    outside = root / "outside-lock"
    outside.write_text("keep\n", encoding="utf-8")
    held_fd = None
    if case == "lock_symlink":
        if marker_lock.exists():
            marker_lock.unlink()
        marker_lock.symlink_to(outside)
    elif case == "lock_broad":
        if not marker_lock.exists():
            marker_lock.write_text("", encoding="utf-8")
        marker_lock.chmod(0o644)
    else:
        if not marker_lock.exists():
            marker_lock.write_text("", encoding="utf-8")
        marker_lock.chmod(0o600)
        held_fd = os.open(marker_lock, os.O_RDONLY)
        fcntl.flock(held_fd, fcntl.LOCK_EX)
    try:
        prepare = _run_prepare_block(
            sandbox, root / "state-other", "job-other", "/srv/other/input"
        )
        cleanup = _run_cleanup_function(
            sandbox, "job-clean", root / "state-clean"
        )
    finally:
        if held_fd is not None:
            fcntl.flock(held_fd, fcntl.LOCK_UN)
            os.close(held_fd)
    if case == "lock_held":
        assert prepare.returncode == 0, prepare.stderr
        assert cleanup.returncode == 0, cleanup.stderr
    else:
        assert prepare.returncode != 0, prepare.stderr
        assert "data mount preparation failed [state_invalid]" in prepare.stderr
        assert "data mount cleanup failed [state_invalid]" in cleanup.stderr
        assert cleanup.returncode != 0, cleanup.stderr
        assert sidecar.read_bytes() == sidecar_before
    assert dest_dir.is_dir()
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert token in doc["owners"]
    assert outside.read_text(encoding="utf-8") == "keep\n"


def test_apptainer_liveness_marker_shape_variants_fail_closed(tmp_path):
    (
        env,
        sandbox,
        runtime,
        state_a,
        created,
        sidecar,
    ) = _setup_marker_tamper_case(tmp_path)
    marker = _marker_path(state_a, "job-a")
    original = marker.read_bytes()
    sidecar_before = sidecar.read_bytes()
    base_doc = json.loads(original.decode("utf-8"))
    variants = [
        {"version": 1, "job": "job-a", "sandbox": str(sandbox)},
        {**base_doc, "job": "other-job"},
        {**base_doc, "sandbox": str(sandbox) + "-other"},
        {**base_doc, "host": ""},
        {**base_doc, "host": "bad\nhost"},
        {**base_doc, "pid": 0},
        {**base_doc, "pid": True},
        {**base_doc, "start_time": -1},
        {**base_doc, "start_time": "1"},
        {key: value for key, value in base_doc.items() if key != "host"},
        {**base_doc, "extra": 1},
    ]
    env_b = dict(env)
    env_b.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_JOB_ID": "job-b",
            "COMPUTEMCP_STATE_DIR": str(runtime / "state-b"),
        }
    )
    for bad_doc in variants:
        _write_marker_doc(state_a, "job-a", sandbox, doc=bad_doc)
        stop = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=env_b,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert stop.returncode != 0, bad_doc
        assert "data mount cleanup failed [state_invalid]" in stop.stderr
        assert created.is_dir()
        assert sidecar.read_bytes() == sidecar_before
        marker.write_bytes(original)
        marker.chmod(0o600)


@pytest.mark.parametrize("kind", ["symlink", "broad", "shape", "wrong_owner"])
def test_apptainer_prepare_rejects_tampered_current_marker(tmp_path, kind):
    if kind == "wrong_owner" and os.geteuid() != 0:
        pytest.skip("changing file ownership requires root")
    (
        env,
        sandbox,
        runtime,
        state_a,
        created,
        sidecar,
    ) = _setup_marker_tamper_case(tmp_path)
    marker = _marker_path(state_a, "job-a")
    marker_lock = Path(str(marker) + ".lock")
    if marker_lock.exists():
        marker_lock.unlink()
    outside = tmp_path / "outside-marker"
    outside.write_text("keep\n", encoding="utf-8")
    if kind == "symlink":
        marker.unlink()
        marker.symlink_to(outside)
    elif kind == "broad":
        marker.chmod(0o644)
    elif kind == "shape":
        _write_marker_doc(
            state_a,
            "job-a",
            sandbox,
            doc={"version": 1, "job": "job-a", "sandbox": str(sandbox)},
        )
    else:
        os.chown(marker, 1, 1)
    sidecar_before = sidecar.read_bytes()
    prepare = _run_prepare_block(sandbox, state_a, "job-a", "/mnt/new/input")
    assert prepare.returncode != 0
    assert "data mount preparation failed [state_invalid]" in prepare.stderr
    assert created.is_dir()
    assert sidecar.read_bytes() == sidecar_before
    assert not (sandbox / "mnt").exists()
    assert outside.read_text(encoding="utf-8") == "keep\n"


@pytest.mark.parametrize("kind", ["symlink", "broad", "wrong_owner"])
def test_apptainer_owner_job_lock_tamper_fails_closed(tmp_path, kind):
    if kind == "wrong_owner" and os.geteuid() != 0:
        pytest.skip("changing file ownership requires root")
    (
        env,
        sandbox,
        runtime,
        state_a,
        created,
        sidecar,
    ) = _setup_marker_tamper_case(tmp_path)
    sidecar_before = sidecar.read_bytes()
    job_lock = state_a / "job-run.lock"
    outside = tmp_path / "outside-job-lock"
    outside.write_text("keep\n", encoding="utf-8")
    if kind == "symlink":
        job_lock.symlink_to(outside)
    elif kind == "broad":
        job_lock.write_text("", encoding="utf-8")
        job_lock.chmod(0o644)
    else:
        job_lock.write_text("", encoding="utf-8")
        job_lock.chmod(0o600)
        os.chown(job_lock, 1, 1)
    env_b = dict(env)
    env_b.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_JOB_ID": "job-b",
            "COMPUTEMCP_STATE_DIR": str(runtime / "state-b"),
        }
    )
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode != 0
    assert "data mount cleanup failed [state_invalid]" in stop.stderr
    assert created.is_dir()
    assert sidecar.read_bytes() == sidecar_before
    assert outside.read_text(encoding="utf-8") == "keep\n"


@pytest.mark.parametrize(
    "case",
    [
        "unknown_entry_owner",
        "duplicate_entry_owner",
        "malformed_owner_token",
        "owner_identity_mismatch",
        "owner_extra_key",
        "entry_owner_not_list",
        "empty_owners",
    ],
)
def test_apptainer_sidecar_owner_validation_failures(tmp_path, case):
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    runtime = tmp_path / "runtime"
    state_a = runtime / "state-a"
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/sidecar/input", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan)
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    created = sandbox / "srv" / "sidecar" / "input"
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    original_doc = json.loads(sidecar.read_text(encoding="utf-8"))
    token_a = _owner_token("job-a", state_a)
    doc = json.loads(json.dumps(original_doc))
    if case == "unknown_entry_owner":
        doc["entries"][0]["owners"].append("f" * 32)
    elif case == "duplicate_entry_owner":
        doc["entries"][0]["owners"] = [token_a, token_a]
    elif case == "malformed_owner_token":
        doc["owners"]["Z" * 32] = doc["owners"][token_a]
    elif case == "owner_identity_mismatch":
        doc["owners"][token_a]["job"] = "other-job"
    elif case == "owner_extra_key":
        doc["owners"][token_a]["extra"] = 1
    elif case == "entry_owner_not_list":
        doc["entries"][0]["owners"] = token_a
    else:
        doc["owners"] = {}
    sidecar.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
    sidecar.chmod(0o600)
    tampered = sidecar.read_bytes()

    env_b = dict(env)
    env_b.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_JOB_ID": "job-b",
            "COMPUTEMCP_STATE_DIR": str(runtime / "state-b"),
        }
    )
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode != 0, case
    assert "data mount cleanup failed [state_invalid]" in stop.stderr
    assert created.is_dir()
    assert sidecar.read_bytes() == tampered
    prepare = _run_prepare_block(sandbox, state_a, "job-a", "/mnt/new/input")
    assert prepare.returncode != 0, case
    assert "data mount preparation failed [state_invalid]" in prepare.stderr
    assert sidecar.read_bytes() == tampered
    assert not (sandbox / "mnt").exists()


def test_apptainer_cleanup_missing_root_locks_before_sidecar_removal(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    runtime = tmp_path / "runtime"
    state_a = runtime / "state-a"
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/gone/input", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan)
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    assert sidecar.is_file()
    shutil.rmtree(sandbox)
    lock_path = Path(str(sandbox) + ".data-mount-dirs.lock")
    assert lock_path.is_file()
    lock_fd = os.open(lock_path, os.O_RDWR)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        proc = subprocess.Popen(
            ["bash", str(CONTAINER), "stop"],
            env=env_a,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(0.4)
        assert proc.poll() is None
        assert sidecar.exists()
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)
    out, err = proc.communicate(timeout=20)
    assert proc.returncode == 0, (out, err)
    assert not sidecar.exists()


BLOCKING_APPTAINER_STUB = r'''#!/usr/bin/env python3
import json
import os
import sys
import time

args = sys.argv[1:]
with open(os.environ["FAKE_RUNTIME_LOG"], "a", encoding="utf-8") as log:
    log.write(json.dumps({"argv": args, "env": {}}) + "\n")
if args and args[0] == "exec" and "computemcp-inspect" not in args:
    ready = os.environ.get("FAKE_RUN_READY", "")
    release = os.environ.get("FAKE_RUN_RELEASE", "")
    if ready:
        with open(ready, "w", encoding="utf-8") as handle:
            handle.write(str(os.getpid()) + "\n")
    while release and not os.path.exists(release):
        time.sleep(0.02)
    raise SystemExit(0)
if args and args[0] == "instance":
    if len(args) > 1 and args[1] == "list":
        raise SystemExit(0)
    raise SystemExit(0)
raise SystemExit(0)
'''


def _wait_path(path: Path, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {path}")


def _wait_marker_lock_released(path: Path, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            fd = os.open(path, os.O_RDWR)
        except FileNotFoundError:
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            time.sleep(0.02)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
            return
        finally:
            os.close(fd)
    raise AssertionError(f"marker lock was not released: {path}")


def _acquire_file_lock(path: Path, timeout: float = 10.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        fd = os.open(path, os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            time.sleep(0.02)
        else:
            return fd
    raise AssertionError(f"could not acquire file lock in time: {path}")


def _holder_pids_for_state(state: Path) -> list[int]:
    pids: list[int] = []
    state_bytes = str(state).encode("utf-8")
    proc = Path("/proc")
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        parts = raw.split(b"\0")
        if state_bytes not in parts:
            continue
        if not any(b"computemcp-writable-lock-holder:" in part for part in parts):
            continue
        pids.append(int(entry.name))
    return pids


def _wait_holder_gone(state: Path, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _holder_pids_for_state(state):
            return
        time.sleep(0.02)
    raise AssertionError(
        f"holder processes still alive for {state}: {_holder_pids_for_state(state)}"
    )


def _assert_pid_dead(pid: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        except PermissionError:
            pass
        time.sleep(0.02)
    raise AssertionError(f"holder pid still alive: {pid}")


def test_apptainer_cross_host_marker_lock_held_from_prepare_through_run(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    _write_executable(tmp_path / "apptainer-bin" / "apptainer", BLOCKING_APPTAINER_STUB)
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    runtime = tmp_path / "runtime"
    state_a = runtime / "state-a"
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/shared/data", "ro")),
    )
    ready = tmp_path / "run.ready"
    release = tmp_path / "run.release"
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan)
    env_a.update(
        {
            "FAKE_RUN_READY": str(ready),
            "FAKE_RUN_RELEASE": str(release),
        }
    )
    proc = subprocess.Popen(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        _wait_path(ready)
        _wait_path(sidecar)
        created = sandbox / "shared" / "data"
        assert created.is_dir()
        marker = _marker_path(state_a, "job-a")
        marker_lock = Path(str(marker) + ".lock")
        assert marker.is_file() and marker_lock.is_file()
        probe_fd = os.open(marker_lock, os.O_RDWR)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(probe_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(probe_fd)
        token_a = _owner_token("job-a", state_a)
        doc = json.loads(marker.read_text(encoding="utf-8"))
        doc["host"] = "other-node"
        marker.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
        marker.chmod(0o600)
        sidecar_before = sidecar.read_bytes()

        env_b = dict(env)
        env_b.update(
            {
                "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
                "COMPUTEMCP_JOB_ID": "job-b",
                "COMPUTEMCP_STATE_DIR": str(runtime / "state-b"),
            }
        )
        stop_b = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=env_b,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert stop_b.returncode == 0, stop_b.stderr
        assert created.is_dir()
        assert sidecar.read_bytes() == sidecar_before
        doc = json.loads(sidecar.read_text(encoding="utf-8"))
        assert token_a in doc["owners"]
    finally:
        release.write_text("go\n", encoding="utf-8")
        out, err = proc.communicate(timeout=20)
    assert proc.returncode == 0, (out, err)
    marker_lock = Path(str(_marker_path(state_a, "job-a")) + ".lock")
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        try:
            probe_fd = os.open(marker_lock, os.O_RDWR)
        except FileNotFoundError:
            break
        try:
            fcntl.flock(probe_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            time.sleep(0.05)
        else:
            fcntl.flock(probe_fd, fcntl.LOCK_UN)
            break
        finally:
            os.close(probe_fd)
    else:
        raise AssertionError("marker lock holder did not release after run exit")

    env_c = dict(env)
    env_c.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_JOB_ID": "job-c",
            "COMPUTEMCP_STATE_DIR": str(runtime / "state-c"),
        }
    )
    stop_c = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_c,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_c.returncode == 0, stop_c.stderr
    assert not (sandbox / "shared" / "data").exists()
    assert not sidecar.exists()


def test_apptainer_cross_host_marker_liveness_uses_held_marker_lock(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state_a = tmp_path / "runtime" / "state-a"
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/cross/input", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan)
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    created = sandbox / "srv" / "cross" / "input"
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    marker = _marker_path(state_a, "job-a")
    marker_lock = Path(str(marker) + ".lock")
    assert marker_lock.is_file()
    _wait_marker_lock_released(marker_lock)
    doc = json.loads(marker.read_text(encoding="utf-8"))
    doc["host"] = "other-node"
    marker.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
    marker.chmod(0o600)

    def stop_env(job_id: str, state: Path) -> dict[str, str]:
        result = dict(env)
        result.update(
            {
                "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
                "COMPUTEMCP_JOB_ID": job_id,
                "COMPUTEMCP_STATE_DIR": str(state),
            }
        )
        return result

    stop_b = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=stop_env("job-b", tmp_path / "runtime" / "state-b"),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_b.returncode == 0, stop_b.stderr
    assert not created.exists()
    assert not sidecar.exists()

    # Fresh case: foreign host with a held marker lock must be preserved.
    held_root = tmp_path / "held"
    held_root.mkdir()
    source2 = held_root / "source"
    source2.mkdir()
    env2 = _apptainer_env(held_root, held_root / "apptainer.log")
    sandbox2 = _make_apptainer_headless_sandbox(held_root)
    state_a2 = held_root / "runtime" / "state-a"
    plan2 = _write_plan(
        held_root / "plan.json",
        _plan(_mount(1, source2, "/srv/cross/input", "ro")),
    )
    env_a2 = _headless_sandbox_env(env2, sandbox2, "job-a", state_a2, plan2)
    run2 = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a2,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run2.returncode == 0, run2.stderr
    created2 = sandbox2 / "srv" / "cross" / "input"
    sidecar2 = Path(str(sandbox2) + ".data-mount-dirs.json")
    marker2 = _marker_path(state_a2, "job-a")
    marker_lock2 = Path(str(marker2) + ".lock")
    assert marker_lock2.is_file()
    _wait_marker_lock_released(marker_lock2)
    doc2 = json.loads(marker2.read_text(encoding="utf-8"))
    doc2["host"] = "other-node"
    marker2.write_text(json.dumps(doc2, sort_keys=True) + "\n", encoding="utf-8")
    marker2.chmod(0o600)
    token_a2 = _owner_token("job-a", state_a2)
    lock_fd = _acquire_file_lock(marker_lock2)
    try:
        env_b2 = dict(env2)
        env_b2.update(
            {
                "COMPUTEMCP_SANDBOX_DIR": str(sandbox2),
                "COMPUTEMCP_JOB_ID": "job-b",
                "COMPUTEMCP_STATE_DIR": str(held_root / "runtime" / "state-b"),
            }
        )
        stop_b2 = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=env_b2,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert stop_b2.returncode == 0, stop_b2.stderr
        assert created2.is_dir()
        doc2 = json.loads(sidecar2.read_text(encoding="utf-8"))
        assert token_a2 in doc2["owners"]
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)
    env_c2 = dict(env2)
    env_c2.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox2),
            "COMPUTEMCP_JOB_ID": "job-c",
            "COMPUTEMCP_STATE_DIR": str(held_root / "runtime" / "state-c"),
        }
    )
    stop_c2 = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_c2,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop_c2.returncode == 0, stop_c2.stderr
    assert not created2.exists()
    assert not sidecar2.exists()


def test_apptainer_same_host_marker_rejects_reused_pid_start_time(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state_a = tmp_path / "runtime" / "state-a"
    plan = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/reuse/input", "ro")),
    )
    env_a = _headless_sandbox_env(env, sandbox, "job-a", state_a, plan)
    run = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env_a,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    created = sandbox / "srv" / "reuse" / "input"
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    marker = _marker_path(state_a, "job-a")
    marker_lock = Path(str(marker) + ".lock")
    if not marker_lock.exists():
        marker_lock.write_text("", encoding="utf-8")
        marker_lock.chmod(0o600)
    doc = json.loads(marker.read_text(encoding="utf-8"))
    doc["host"] = _host_identity()
    doc["pid"] = os.getpid()
    doc["start_time"] = _process_start_time(os.getpid()) + 1
    marker.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
    marker.chmod(0o600)
    env_b = dict(env)
    env_b.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_JOB_ID": "job-b",
            "COMPUTEMCP_STATE_DIR": str(tmp_path / "runtime" / "state-b"),
        }
    )
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env_b,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stderr
    assert not created.exists()
    assert not sidecar.exists()


def test_apptainer_prepare_rejects_unheld_marker_lock(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = tmp_path / "runtime" / "state-prep-lock"
    state.mkdir(mode=0o700, parents=True)
    marker_lock = Path(str(_marker_path(state, "job-prep-lock")) + ".lock")
    marker_lock.write_text("", encoding="utf-8")
    marker_lock.chmod(0o600)
    prepare = _run_prepare_block(
        sandbox, state, "job-prep-lock", "/mnt/lock/input"
    )
    assert prepare.returncode != 0
    assert "data mount preparation failed [state_invalid]" in prepare.stderr
    assert "liveness marker lock is not held" in prepare.stderr
    assert not (sandbox / "mnt").exists()
    assert not Path(str(sandbox) + ".data-mount-dirs.json").exists()


def test_apptainer_prepare_waits_for_tracking_lock(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    env = _apptainer_env(tmp_path, tmp_path / "apptainer.log")
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = tmp_path / "runtime" / "state-prep"
    lock_path = Path(str(sandbox) + ".data-mount-dirs.lock")
    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    os.fchmod(lock_fd, 0o600)
    script = tmp_path / "prepare-block.py"
    script.write_text(
        _extract_python_block(CONTAINER, "PYDATAPREP"), encoding="utf-8"
    )
    proc: subprocess.Popen[str] | None = None
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        proc = subprocess.Popen(
            [
                sys.executable,
                str(script),
                str(sandbox),
                "",
                "",
                "job-prep",
                str(state),
                str(os.getpid()),
                "/mnt/prep/input",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(0.4)
        assert proc.poll() is None
        assert not (sandbox / "mnt").exists()
        assert not Path(str(sandbox) + ".data-mount-dirs.json").exists()
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)
    assert proc is not None
    out, err = proc.communicate(timeout=20)
    assert proc.returncode == 0, (out, err)
    assert (sandbox / "mnt" / "prep" / "input").is_dir()
    assert Path(str(sandbox) + ".data-mount-dirs.json").is_file()


# ---------------------------------------------------------------------------
# Data-mount quarantine and active-mount verification
# ---------------------------------------------------------------------------


def _sandbox_plan_env(tmp_path: Path, sandbox: Path, plan_path: Path, **extra: str) -> dict[str, str]:
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, "/home/ubuntu")
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    env.update(extra)
    return env


def _quarantine_manifests(sandbox: Path) -> list[tuple[Path, dict]]:
    base = sandbox.parent / "data-mount-quarantine"
    if not base.is_dir():
        return []
    result = []
    for qdir in sorted(base.iterdir()):
        manifest = qdir / "manifest.json"
        if manifest.is_file():
            result.append((qdir, json.loads(manifest.read_text(encoding="utf-8"))))
    return result


def test_apptainer_quarantine_preserves_ro_and_rw_content_and_manifest(tmp_path):
    source_ro = tmp_path / "input"
    source_rw = tmp_path / "output"
    source_ro.mkdir()
    source_rw.mkdir()
    dest_ro = "/mnt/computemcp/input"
    dest_rw = "/mnt/computemcp/output"
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(
            _mount(1, source_ro, dest_ro, "ro"),
            _mount(2, source_rw, dest_rw, "rw"),
        ),
    )
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    ro_dir = sandbox / dest_ro.lstrip("/")
    rw_dir = sandbox / dest_rw.lstrip("/")
    ro_dir.mkdir(parents=True)
    rw_dir.mkdir(parents=True)
    (ro_dir / "old-ro.txt").write_text("ro-old\n", encoding="utf-8")
    (rw_dir / "old-rw.txt").write_text("rw-old\n", encoding="utf-8")
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert result.stderr.count("data mount warning [destination_quarantined]") == 2
    for dest in (dest_ro, dest_rw):
        leaf = sandbox / dest.lstrip("/")
        assert leaf.is_dir() and not leaf.is_symlink()
        assert list(leaf.iterdir()) == []
        assert stat.S_IMODE(leaf.stat().st_mode) == 0o755
    manifests = _quarantine_manifests(sandbox)
    assert len(manifests) == 2
    by_dest = {doc["destination"]: (qdir, doc) for qdir, doc in manifests}
    for dest, source, filename, content in (
        (dest_ro, source_ro, "old-ro.txt", "ro-old\n"),
        (dest_rw, source_rw, "old-rw.txt", "rw-old\n"),
    ):
        qdir, doc = by_dest[dest]
        assert doc["version"] == 1
        assert doc["state"] == "complete"
        assert doc["content_type"] == "directory"
        assert doc["sandbox"] == str(sandbox)
        assert doc["destination"] == dest
        assert doc["relative_path"] == dest.lstrip("/")
        assert doc["payload"] == "payload"
        payload_stat = (qdir / "payload").stat()
        assert doc["source_dev"] == payload_stat.st_dev
        assert doc["source_ino"] == payload_stat.st_ino
        assert doc["job_id"] == env["COMPUTEMCP_JOB_ID"]
        assert len(doc["owner_token"]) == 32
        assert (qdir / "payload" / filename).read_text(encoding="utf-8") == content
        assert stat.S_IMODE(qdir.stat().st_mode) == 0o700
        assert stat.S_IMODE((qdir / "manifest.json").stat().st_mode) == 0o600
    # A second run is idempotent: no new quarantine directory and no warning.
    again = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert again.returncode == 0, again.stderr
    assert "destination_quarantined" not in again.stderr
    assert len(_quarantine_manifests(sandbox)) == 2


def test_apptainer_quarantine_rejects_symlink_special_live_owner_and_bad_base(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))

    # Symlink leaf is never followed or moved.
    sym_root = tmp_path / "symlink-case"
    sym_sandbox = _make_apptainer_headless_sandbox(sym_root)
    outside = sym_root / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("outside\n", encoding="utf-8")
    leaf = sym_sandbox / dest.lstrip("/")
    leaf.parent.mkdir(parents=True)
    leaf.symlink_to(outside, target_is_directory=True)
    sym_env = _sandbox_plan_env(sym_root, sym_sandbox, plan_path)
    sym_res = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=sym_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert sym_res.returncode != 0
    assert "mount_path_conflict" in sym_res.stderr
    assert leaf.is_symlink()
    assert (outside / "keep.txt").read_text(encoding="utf-8") == "outside\n"
    assert not (sym_sandbox.parent / "data-mount-quarantine").exists()

    # Special file leaf (FIFO) is rejected fail-closed.
    fifo_root = tmp_path / "fifo-case"
    fifo_sandbox = _make_apptainer_headless_sandbox(fifo_root)
    fifo_leaf = fifo_sandbox / dest.lstrip("/")
    fifo_leaf.parent.mkdir(parents=True)
    os.mkfifo(fifo_leaf)
    fifo_env = _sandbox_plan_env(fifo_root, fifo_sandbox, plan_path)
    fifo_res = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=fifo_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert fifo_res.returncode != 0
    assert "mount_path_conflict" in fifo_res.stderr
    assert stat.S_ISFIFO(fifo_leaf.lstat().st_mode)
    assert not (fifo_sandbox.parent / "data-mount-quarantine").exists()

    # A live owner in the tracking sidecar blocks quarantine.
    live_root = tmp_path / "live-case"
    live_sandbox = _make_apptainer_headless_sandbox(live_root)
    live_leaf = live_sandbox / dest.lstrip("/")
    live_leaf.mkdir(parents=True)
    (live_leaf / "live.txt").write_text("live\n", encoding="utf-8")
    live_env = _sandbox_plan_env(live_root, live_sandbox, plan_path)
    other_state = live_root / "other-state"
    other_state.mkdir(mode=0o700)
    other_lock = other_state / "job-run.lock"
    other_lock.write_text("", encoding="utf-8")
    other_lock.chmod(0o600)
    other_job = "other-job"
    token = _owner_token(other_job, other_state)
    sidecar = Path(str(live_sandbox) + ".data-mount-dirs.json")
    sidecar.write_text(
        json.dumps(
            {
                "version": 2,
                "sandbox": str(live_sandbox),
                "deployment_id": live_env.get("COMPUTEMCP_DEPLOYMENT_ID", ""),
                "generation": "",
                "owners": {token: {"job": other_job, "state": str(other_state)}},
                "entries": [
                    {
                        "path": dest.lstrip("/"),
                        "owners": [token],
                    }
                ],
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    sidecar.chmod(0o600)
    fd = os.open(other_lock, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        live_res = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=live_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
    assert live_res.returncode != 0
    assert "mount_path_conflict" in live_res.stderr
    assert "live job" in live_res.stderr
    assert (live_leaf / "live.txt").read_text(encoding="utf-8") == "live\n"
    assert not (live_sandbox.parent / "data-mount-quarantine").exists()

    # Quarantine base tampering: symlink and wrong mode fail closed.
    for label, make_bad in (
        ("symlink", lambda base: base.symlink_to(outside, target_is_directory=True)),
        ("mode", lambda base: base.mkdir(mode=0o755)),
    ):
        bad_root = tmp_path / f"bad-base-{label}"
        bad_sandbox = _make_apptainer_headless_sandbox(bad_root)
        bad_leaf = bad_sandbox / dest.lstrip("/")
        bad_leaf.mkdir(parents=True)
        (bad_leaf / "bad.txt").write_text("bad\n", encoding="utf-8")
        base = bad_sandbox.parent / "data-mount-quarantine"
        make_bad(base)
        bad_env = _sandbox_plan_env(bad_root, bad_sandbox, plan_path)
        bad_res = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=bad_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert bad_res.returncode != 0, label
        assert "quarantine_failed" in bad_res.stderr, (label, bad_res.stderr)
        assert (bad_leaf / "bad.txt").read_text(encoding="utf-8") == "bad\n"
    assert (outside / "keep.txt").read_text(encoding="utf-8") == "outside\n"


def test_apptainer_quarantine_cross_device_branch_fails_closed(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    leaf = sandbox / dest.lstrip("/")
    leaf.mkdir(parents=True)
    (leaf / "data.txt").write_text("keep\n", encoding="utf-8")
    base = sandbox.parent / "data-mount-quarantine"
    base.mkdir(mode=0o700)
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    source_py = _extract_python_block(CONTAINER, "PYDATAPREP")
    needle = "        if int(bst.st_dev) != int(root_fstat.st_dev):\n"
    assert source_py.count(needle) == 1
    source_py = source_py.replace(needle, "        if True:\n", 1)
    result = subprocess.run(
        [
            sys.executable,
            "-",
            str(sandbox),
            "",
            "",
            "job-cross-device",
            str(state),
            str(os.getpid()),
            dest,
        ],
        input=source_py,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode != 0
    assert "quarantine_failed" in result.stderr
    assert (leaf / "data.txt").read_text(encoding="utf-8") == "keep\n"
    assert not list(base.iterdir())


def test_apptainer_quarantine_regular_file_and_nested_sidecar_entries(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/srv/nonempty/input"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    leaf = sandbox / dest.lstrip("/")
    leaf.parent.mkdir(parents=True)
    leaf.write_text("regular-file-content\n", encoding="utf-8")
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    token = _owner_token(env["COMPUTEMCP_JOB_ID"], state)
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    sidecar.write_text(
        json.dumps(
            {
                "version": 2,
                "sandbox": str(sandbox),
                "deployment_id": env.get("COMPUTEMCP_DEPLOYMENT_ID", ""),
                "generation": "",
                "owners": {
                    token: {
                        "job": env["COMPUTEMCP_JOB_ID"],
                        "state": str(state),
                    }
                },
                "entries": [
                    {"path": dest.lstrip("/"), "owners": [token]},
                    {"path": dest.lstrip("/") + "/nested", "owners": [token]},
                ],
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    sidecar.chmod(0o600)
    prep_script = _extract_python_block(CONTAINER, "PYDATAPREP")
    result = subprocess.run(
        [
            sys.executable,
            "-",
            str(sandbox),
            env.get("COMPUTEMCP_DEPLOYMENT_ID", ""),
            "",
            env["COMPUTEMCP_JOB_ID"],
            str(state),
            str(os.getpid()),
            dest,
        ],
        input=prep_script,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "destination_quarantined" in result.stderr
    assert leaf.is_dir() and list(leaf.iterdir()) == []
    manifests = _quarantine_manifests(sandbox)
    assert len(manifests) == 1
    qdir, doc = manifests[0]
    assert doc["content_type"] == "file"
    assert doc["tracking_paths_removed"] == [
        dest.lstrip("/"),
        dest.lstrip("/") + "/nested",
    ]
    assert (qdir / "payload").read_text(encoding="utf-8") == "regular-file-content\n"
    doc_sidecar = json.loads(sidecar.read_text(encoding="utf-8"))
    paths = {entry["path"] for entry in doc_sidecar["entries"]}
    assert paths == {dest.lstrip("/")}
    assert (sandbox / "srv/nonempty").is_dir()


def test_apptainer_quarantine_recovery_prepared_manifest_idempotent(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    leaf = sandbox / dest.lstrip("/")
    leaf.mkdir(parents=True)
    (leaf / "old.txt").write_text("preserved\n", encoding="utf-8")
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    first = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert first.returncode == 0, first.stderr
    qdir, doc = _quarantine_manifests(sandbox)[0]
    # Model a crash after the payload rename but before the complete manifest:
    # remove the tracked destination and set state back to prepared.
    leaf.rmdir()
    manifest = qdir / "manifest.json"
    prepared = dict(doc)
    prepared["state"] = "prepared"
    manifest.write_text(json.dumps(prepared, sort_keys=True) + "\n", encoding="utf-8")
    manifest.chmod(0o600)
    second = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert second.returncode == 0, second.stderr
    completed = json.loads(manifest.read_text(encoding="utf-8"))
    assert completed["state"] == "complete"
    assert (qdir / "payload" / "old.txt").read_text(encoding="utf-8") == "preserved\n"
    assert leaf.is_dir() and list(leaf.iterdir()) == []


def test_apptainer_quarantine_recovery_aborts_prepared_without_payload(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/srv/new/input")),
    )
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    old_dest = "/srv/old/input"
    old_leaf = sandbox / old_dest.lstrip("/")
    old_leaf.mkdir(parents=True)
    (old_leaf / "still-there.txt").write_text("keep\n", encoding="utf-8")
    old_stat = old_leaf.stat()
    base = sandbox.parent / "data-mount-quarantine"
    base.mkdir(mode=0o700)
    qid = "q-20261228T000000Z-0123456789ab-deadbeef"
    qdir = base / qid
    qdir.mkdir(mode=0o700)
    doc = {
        "version": 1,
        "state": "prepared",
        "quarantine_id": qid,
        "created_at": "2026-12-28T00:00:00Z",
        "sandbox": str(sandbox),
        "sandbox_dev": sandbox.stat().st_dev,
        "sandbox_ino": sandbox.stat().st_ino,
        "deployment_id": "",
        "generation": "",
        "job_id": "job-old",
        "owner_token": "0" * 32,
        "destination": old_dest,
        "relative_path": old_dest.lstrip("/"),
        "content_type": "directory",
        "source_dev": old_stat.st_dev,
        "source_ino": old_stat.st_ino,
        "payload": "payload",
        "tracking_paths_removed": [],
        "reason": "pre-existing sandbox destination content",
    }
    manifest = qdir / "manifest.json"
    manifest.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
    manifest.chmod(0o600)
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert not qdir.exists()
    assert (old_leaf / "still-there.txt").read_text(encoding="utf-8") == "keep\n"
    assert (sandbox / "srv/new/input").is_dir()


def test_apptainer_quarantine_recovery_fails_closed_on_ambiguous_or_tampered_state(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    leaf = sandbox / dest.lstrip("/")
    leaf.mkdir(parents=True)
    (leaf / "old.txt").write_text("preserved\n", encoding="utf-8")
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    first = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert first.returncode == 0, first.stderr
    qdir, doc = _quarantine_manifests(sandbox)[0]
    manifest = qdir / "manifest.json"
    # Payload plus a non-empty destination is ambiguous for prepared state.
    prepared = dict(doc)
    prepared["state"] = "prepared"
    manifest.write_text(json.dumps(prepared, sort_keys=True) + "\n", encoding="utf-8")
    manifest.chmod(0o600)
    (leaf / "new-local.txt").write_text("ambiguous\n", encoding="utf-8")
    ambiguous = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert ambiguous.returncode != 0
    assert "quarantine_state_invalid" in ambiguous.stderr
    assert (qdir / "payload" / "old.txt").read_text(encoding="utf-8") == "preserved\n"
    assert (leaf / "new-local.txt").read_text(encoding="utf-8") == "ambiguous\n"

    # Tampered manifest mode fails closed without touching payload or dest.
    prepared["state"] = "complete"
    manifest.write_text(json.dumps(prepared, sort_keys=True) + "\n", encoding="utf-8")
    manifest.chmod(0o644)
    tampered = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert tampered.returncode != 0
    assert "quarantine_state_invalid" in tampered.stderr
    assert (qdir / "payload" / "old.txt").read_text(encoding="utf-8") == "preserved\n"


def test_apptainer_clean_sif_nonempty_destination_fails_closed_without_quarantine(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/mnt/computemcp/data", "ro")),
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    clean_image = tmp_path / "base.sif"
    clean_image.write_bytes(b"image")
    env.update(
        {
            "COMPUTEMCP_ROOT_MODE": "clean",
            "COMPUTEMCP_CLEAN_IMAGE": str(clean_image),
            "COMPUTEMCP_IMAGE_DIGEST": "sha256:"
            + hashlib.sha256(clean_image.read_bytes()).hexdigest(),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "FAKE_APPTAINER_INSPECT_OUTPUT": "non_empty_directory\t/mnt/computemcp/data\n",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_path_conflict" in result.stderr
    assert not (tmp_path / "data-mount-quarantine").exists()
    assert not [
        entry
        for entry in _runtime_log(log)
        if entry["argv"][:2] == ["instance", "start"]
    ]


def _verifier_test_script(tmp_path: Path, mountinfo: Path, script_path: Path) -> str:
    source = _extract_shell_block(CONTAINER, "DATA_VERIFY_SH")
    source = source.replace("/proc/self/mountinfo", str(mountinfo))
    script_path.write_text(source + "\n", encoding="utf-8")
    script_path.chmod(0o755)
    return source


def _fake_stat_bin(tmp_path: Path) -> Path:
    stub_bin = tmp_path / "verify-stat-bin"
    _write_executable(
        stub_bin / "stat",
        "#!/bin/sh\n"
        "printf '%s\\n' \"${FAKE_STAT_VALUE:-650:100}\"\n",
    )
    return stub_bin


def test_verify_data_mount_script_requires_active_bind_and_access(tmp_path):
    mountinfo = tmp_path / "mountinfo"
    script_text = _verifier_test_script(
        tmp_path, mountinfo, tmp_path / "verify.sh"
    )
    stat_bin = _fake_stat_bin(tmp_path)
    raw_dest = "/mnt/computemcp/input data"
    escaped = r"/mnt/computemcp/input\040data"
    expected = "650:100"
    good_line = f"10 1 8:1 / {escaped} ro,relatime - ext4 /dev/loop0 ro\n"
    rw_line = f"10 1 8:1 / {escaped} rw,relatime - ext4 /dev/loop0 rw\n"
    base_env = {
        "PATH": str(stat_bin) + ":/usr/bin:/bin",
        "FAKE_STAT_VALUE": expected,
    }

    def run(args, env=None, stdin=None):
        return subprocess.run(
            ["/bin/sh", "-c", script_text, *args],
            env=env or base_env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    mountinfo.write_text(good_line, encoding="utf-8")
    ok = run(["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped])
    assert ok.returncode == 0, ok.stderr
    mountinfo.write_text(rw_line, encoding="utf-8")
    ok_rw = run(["computemcp-verify-mounts", "verify", "1", "rw", expected, raw_dest, escaped])
    assert ok_rw.returncode == 0, ok_rw.stderr

    # Missing mountpoint and parent-prefix-only mountpoint fail.
    mountinfo.write_text("10 1 8:1 / /mnt/computemcp ro,relatime - ext4 /dev/loop0 ro\n", encoding="utf-8")
    missing = run(["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped])
    assert missing.returncode != 0
    assert "mount_not_active" in missing.stderr
    mountinfo.write_text("", encoding="utf-8")
    absent = run(["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped])
    assert absent.returncode != 0 and "mount_not_active" in absent.stderr

    # Duplicate stacked mountpoints fail conservatively.
    mountinfo.write_text(good_line + good_line, encoding="utf-8")
    duplicate = run(["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped])
    assert duplicate.returncode != 0 and "mount_not_active" in duplicate.stderr

    # Source inode mismatch means the sandbox-local path is not the bind.
    mountinfo.write_text(good_line, encoding="utf-8")
    mismatch_env = dict(base_env, FAKE_STAT_VALUE="650:999")
    mismatch = run(
        ["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped],
        env=mismatch_env,
    )
    assert mismatch.returncode != 0 and "mount_not_active" in mismatch.stderr

    # ro/rw mismatches are rejected.
    wrong_ro = run(
        ["computemcp-verify-mounts", "verify", "1", "rw", expected, raw_dest, escaped]
    )
    assert wrong_ro.returncode != 0 and "mount_access_mismatch" in wrong_ro.stderr
    mountinfo.write_text(rw_line, encoding="utf-8")
    wrong_rw = run(
        ["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped]
    )
    assert wrong_rw.returncode != 0 and "mount_access_mismatch" in wrong_rw.stderr

    # Malformed records and unavailable stat fail closed.
    mountinfo.write_text(good_line, encoding="utf-8")
    for bad_args in (
        ["computemcp-verify-mounts", "verify", "x", "ro", expected, raw_dest, escaped],
        ["computemcp-verify-mounts", "verify", "1", "ro", "bad", raw_dest, escaped],
        ["computemcp-verify-mounts", "verify", "1", "ro", expected],
    ):
        bad = run(bad_args)
        assert bad.returncode != 0 and "mount_verify_unavailable" in bad.stderr, bad.stderr
    no_stat_env = {"PATH": "/nonexistent", "FAKE_STAT_VALUE": expected}
    no_stat = run(
        ["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped],
        env=no_stat_env,
    )
    assert no_stat.returncode != 0 and "mount_verify_unavailable" in no_stat.stderr

    # exec mode changes cwd only after verification and runs the command.
    cwd = tmp_path / "run-cwd"
    cwd.mkdir()
    marker = tmp_path / "ran.marker"
    exec_ok = run(
        [
            "computemcp-verify-mounts",
            "exec",
            "1",
            "ro",
            expected,
            raw_dest,
            escaped,
            str(cwd),
            "/bin/sh",
            "-c",
            f"pwd > {shlex.quote(str(marker))}",
        ]
    )
    assert exec_ok.returncode == 0, exec_ok.stderr
    assert marker.read_text(encoding="utf-8").strip() == str(cwd)
    marker.unlink()
    exec_fail = run(
        [
            "computemcp-verify-mounts",
            "exec",
            "1",
            "ro",
            expected,
            raw_dest,
            escaped,
            str(cwd),
            "/bin/sh",
            "-c",
            f"touch {shlex.quote(str(marker))}",
        ],
        env=mismatch_env,
    )
    assert exec_fail.returncode != 0 and "mount_not_active" in exec_fail.stderr
    assert not marker.exists()
    bad_cwd = run(
        [
            "computemcp-verify-mounts",
            "exec",
            "1",
            "ro",
            expected,
            raw_dest,
            escaped,
            str(tmp_path / "missing-cwd"),
            "/bin/sh",
            "-c",
            "true",
        ]
    )
    assert bad_cwd.returncode != 0
    assert "headless_cwd_unavailable" in bad_cwd.stderr
    assert "headless cwd unavailable" in bad_cwd.stderr


def test_verify_data_mount_script_reports_missing_destination_errno(tmp_path):
    root = tmp_path / "verify-missing"
    parent = root / "mnt" / "computemcp"
    parent.mkdir(parents=True)
    dest = parent / "data"
    mountinfo = root / "mountinfo"
    raw_dest = str(dest)
    escaped = raw_dest.replace(" ", r"\040")
    mountinfo.write_text(
        f"10 1 8:1 / {escaped} ro,relatime - ext4 /dev/loop0 ro\n",
        encoding="utf-8",
    )
    script_text = _verifier_test_script(root, mountinfo, root / "verify.sh")
    result = subprocess.run(
        [
            "/bin/sh",
            "-c",
            script_text,
            "computemcp-verify-mounts",
            "verify",
            "1",
            "ro",
            "650:100",
            raw_dest,
            escaped,
        ],
        env={"PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 2, result.stderr
    assert (
        "data mount rejected [mount_verify_unavailable]: cannot stat destination: "
        f"{raw_dest} (" in result.stderr
    ), result.stderr
    assert "errno=enoent" in result.stderr, result.stderr
    assert "dest=missing" in result.stderr, result.stderr
    assert f"parent={parent} parent_state=present" in result.stderr, result.stderr
    assert "parent_entries=[]" in result.stderr, result.stderr
    assert "mount_matches=1" in result.stderr, result.stderr
    assert "stat_error=" in result.stderr, result.stderr
    assert not dest.exists()
    assert list(parent.iterdir()) == []


def test_verify_data_mount_script_reports_unreadable_destination_errno(tmp_path):
    if os.geteuid() == 0:
        pytest.skip("permission checks require a non-root user")
    root = tmp_path / "verify-eacces"
    parent = root / "mnt"
    parent.mkdir(parents=True)
    dest = parent / "data"
    dest.mkdir()
    mountinfo = root / "mountinfo"
    raw_dest = str(dest)
    escaped = raw_dest.replace(" ", r"\040")
    mountinfo.write_text(
        f"10 1 8:1 / {escaped} ro,relatime - ext4 /dev/loop0 ro\n",
        encoding="utf-8",
    )
    script_text = _verifier_test_script(root, mountinfo, root / "verify.sh")
    parent.chmod(0o000)
    try:
        result = subprocess.run(
            [
                "/bin/sh",
                "-c",
                script_text,
                "computemcp-verify-mounts",
                "verify",
                "1",
                "ro",
                "650:100",
                raw_dest,
                escaped,
            ],
            env={"PATH": "/usr/bin:/bin"},
            capture_output=True,
            text=True,
            timeout=10,
        )
    finally:
        parent.chmod(0o755)
    assert result.returncode == 2, result.stderr
    assert (
        "data mount rejected [mount_verify_unavailable]: cannot stat destination: "
        in result.stderr
    ), result.stderr
    assert "errno=eacces" in result.stderr, result.stderr
    assert "dest=unknown" in result.stderr, result.stderr
    assert dest.is_dir()


def test_apptainer_headless_run_reasserts_vanished_destination_before_exec(
    tmp_path,
):
    root = tmp_path / "reassert"
    root.mkdir()
    source = root / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(
        root / "plan.json", _plan(_mount(1, source, dest, "ro"))
    )
    sandbox = _make_apptainer_headless_sandbox(root)
    env = _sandbox_plan_env(root, sandbox, plan_path)
    host_dest = sandbox / dest.lstrip("/")
    flag = root / "vanished.flag"
    shim = (
        "#!/bin/sh\n"
        "is_prepare=0\n"
        'if [ "$1" = "-" ] && [ "$#" -ge 8 ]; then\n'
        '    case "$7" in\n'
        "        ''|*[!0-9]*) ;;\n"
        '        *) case "$8" in /*) is_prepare=1 ;; esac ;;\n'
        "    esac\n"
        "fi\n"
        'if [ "$is_prepare" = 1 ]; then\n'
        f"    {shlex.quote(sys.executable)} \"$@\"\n"
        "    rc=$?\n"
        f'    if [ "$rc" = 0 ] && [ ! -e {shlex.quote(str(flag))} ]; then\n'
        f"        : > {shlex.quote(str(flag))}\n"
        f"        rm -rf -- {shlex.quote(str(host_dest))}\n"
        "    fi\n"
        '    exit "$rc"\n'
        "fi\n"
        f"exec {shlex.quote(sys.executable)} \"$@\"\n"
    )
    _write_executable(root / "apptainer-bin" / "python3", shim)
    env["FAKE_APPTAINER_CHECK_PATH"] = str(host_dest)
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    # The shim removed the prepared destination after the first preparation;
    # the host-side re-assert before exec must restore it from tracked state.
    assert flag.is_file()
    assert host_dest.is_dir()
    entries = _runtime_log(Path(env["FAKE_RUNTIME_LOG"]))
    execs = [
        entry
        for entry in entries
        if entry["argv"]
        and entry["argv"][0] == "exec"
        and "computemcp-inspect" not in entry["argv"]
    ]
    assert len(execs) == 1, entries
    assert execs[0]["check_path_exists"] is True, execs[0]
    assert "computemcp-verify-mounts" in execs[0]["argv"]
    assert "mkdir" not in _extract_shell_block(CONTAINER, "DATA_VERIFY_SH")


def test_apptainer_headless_verifier_failure_blocks_user_command(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    env = _sandbox_plan_env(
        tmp_path,
        sandbox,
        plan_path,
        FAKE_APPTAINER_VERIFY_RC="2",
        FAKE_APPTAINER_VERIFY_STDERR="data mount rejected [mount_not_active]: test verifier failure\n",
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_not_active" in result.stderr
    execs = [
        entry
        for entry in _runtime_log(Path(env["FAKE_RUNTIME_LOG"]))
        if entry["argv"] and entry["argv"][0] == "exec"
    ]
    assert len(execs) == 1
    assert "computemcp-verify-mounts" in execs[0]["argv"]
    assert _arg_after(execs[0]["argv"], "--pwd") == ["/"]


def test_apptainer_interactive_verification_failure_stops_before_ready(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_SSH_WAIT_SECONDS": "1",
            "FAKE_APPTAINER_VERIFY_RC": "2",
            "FAKE_APPTAINER_VERIFY_STDERR": "data mount rejected [mount_not_active]: interactive failure\n",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_not_active" in result.stderr
    entries = _runtime_log(log)
    assert any(entry["argv"][:2] == ["instance", "start"] for entry in entries)
    assert any(entry["argv"][:2] == ["instance", "stop"] for entry in entries)
    verifier_joins = [
        entry["argv"]
        for entry in entries
        if entry["argv"] and entry["argv"][0] == "exec"
        and "computemcp-verify-mounts" in entry["argv"]
    ]
    assert len(verifier_joins) == 1, entries
    verify_argv = verifier_joins[0]
    assert "--userns" in verify_argv, verify_argv
    assert "--cleanenv" in verify_argv, verify_argv
    assert "--fakeroot" not in verify_argv, verify_argv
    assert any(item.startswith("instance://") for item in verify_argv), verify_argv
    assert not (state / "container.endpoint").exists()
    assert not (state / "ready").exists()
    assert not (sandbox / dest.lstrip("/")).exists()
    assert not (state / "writable-lock.holder.pid").exists()


def test_apptainer_clean_interactive_verification_failure_stops_before_endpoint(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/mnt/computemcp/data", "ro")),
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    clean_image = tmp_path / "base.sif"
    clean_image.write_bytes(b"image")
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    env.update(
        {
            "COMPUTEMCP_ROOT_MODE": "clean",
            "COMPUTEMCP_CLEAN_IMAGE": str(clean_image),
            "COMPUTEMCP_IMAGE_DIGEST": "sha256:"
            + hashlib.sha256(clean_image.read_bytes()).hexdigest(),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "FAKE_APPTAINER_VERIFY_RC": "2",
            "FAKE_APPTAINER_VERIFY_STDERR": "data mount rejected [mount_access_mismatch]: clean failure\n",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_access_mismatch" in result.stderr
    entries = _runtime_log(log)
    assert any(entry["argv"][:2] == ["instance", "stop"] for entry in entries)
    verifier_joins = [
        entry["argv"]
        for entry in entries
        if entry["argv"] and entry["argv"][0] == "exec"
        and "computemcp-verify-mounts" in entry["argv"]
    ]
    assert len(verifier_joins) == 1, entries
    verify_argv = verifier_joins[0]
    assert "--userns" in verify_argv, verify_argv
    assert "--cleanenv" in verify_argv, verify_argv
    assert "--fakeroot" not in verify_argv, verify_argv
    assert any(item.startswith("instance://") for item in verify_argv), verify_argv
    assert not (state / "container.endpoint").exists()


def test_apptainer_shell_and_fingerprint_join_use_userns(tmp_path):
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    for action in ("shell", "fingerprint"):
        result = subprocess.run(
            ["bash", str(CONTAINER), action],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, (action, result.stderr)
    joins = [
        entry["argv"]
        for entry in _runtime_log(log)
        if entry["argv"] and entry["argv"][0] == "exec"
    ]
    assert len(joins) == 2, joins
    for argv in joins:
        assert "--userns" in argv, argv
        assert "--fakeroot" not in argv, argv
        assert any(item.startswith("instance://") for item in argv), argv
    assert "/usr/local/bin/computemcp-ubuntu-shell" in joins[0], joins[0]
    assert joins[0][-1] == "-l", joins[0]
    assert "/usr/bin/dropbearkey" in joins[1], joins[1]


def test_docker_interactive_verifier_failure_stops_before_endpoint(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, "/mnt/computemcp/data", "ro")),
    )
    log = tmp_path / "docker.log"
    env = _docker_build_env(tmp_path, log, plan_path)
    env.update(
        {
            "FAKE_DOCKER_VERIFY_RC": "2",
            "FAKE_DOCKER_VERIFY_STDERR": "data mount rejected [mount_not_active]: docker failure\n",
        }
    )
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "mount_not_active" in result.stderr
    invocations = _docker_invocations(log)
    assert any(argv and argv[0] == "exec" for argv in invocations)
    assert any(argv and argv[0] == "stop" for argv in invocations)
    assert not (state / "container.endpoint").exists()
    assert not (state / "container.port").exists()


def test_docker_headless_verifier_spec_and_precommand_check(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/input data"
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, dest, "ro")),
    )
    log = tmp_path / "docker.log"
    env = _docker_build_env(tmp_path, log, plan_path)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(state, dest + "/subdir")
    env.update(
        {
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    invocations = _docker_invocations(log)
    runs = [argv for argv in invocations if "--name" in argv]
    assert len(runs) == 1
    run = runs[0]
    assert _arg_after(run, "--workdir") == ["/"]
    mounts = _arg_after(run, "--mount")
    spec_file = state / "data-mount-verify-spec"
    assert spec_file.is_file() and not spec_file.is_symlink()
    assert stat.S_IMODE(spec_file.stat().st_mode) == 0o600
    assert f"type=bind,src={spec_file},dst=/run/computemcp-mount-spec,readonly" in mounts
    assert "COMPUTEMCP_DATA_MOUNT_SPEC=/run/computemcp-mount-spec" in _arg_after(run, "--env")
    raw = spec_file.read_bytes()
    fields = raw.split(b"\0")
    assert fields[-1] == b""
    fields = fields[:-1]
    assert len(fields) == 4
    source_stat = source.stat()
    assert fields == [
        b"ro",
        f"{source_stat.st_dev}:{source_stat.st_ino}".encode(),
        dest.encode(),
        dest.replace(" ", "\\040").encode(),
    ]
    wrapper_text = (state / "headless-wrapper").read_text(encoding="utf-8")
    verify_index = wrapper_text.index("computemcp-verify-mounts verify")
    cd_index = wrapper_text.index('cd -- "$RUN_CWD_WRAPPER"')
    exec_index = wrapper_text.index('exec env -i "${ENV_PAIRS[@]}" "$@"')
    assert verify_index < cd_index < exec_index
    assert "VERIFY_SCRIPT=" in wrapper_text

    # Run the generated wrapper against a non-active mount: the verifier fails
    # before cd/exec and the user command never creates its marker.
    fake_mountinfo = tmp_path / "fake-mountinfo"
    fake_mountinfo.write_text(
        "10 1 8:1 / / rw,relatime - ext4 /dev/root rw\n", encoding="utf-8"
    )
    rewritten = wrapper_text.replace(
        "/proc/self/mountinfo", str(fake_mountinfo)
    ).replace(
        "/run/computemcp-run.env", str(tmp_path / "run.env")
    ).replace(
        "/run/computemcp-mount-spec", str(spec_file)
    )
    wrapper = tmp_path / "test-wrapper"
    wrapper.write_text(rewritten + "\n", encoding="utf-8")
    wrapper.chmod(0o755)
    env_file = tmp_path / "run.env"
    env_file.write_bytes(b"PATH=/usr/bin:/bin\0")
    cwd = tmp_path / "cmd-cwd"
    cwd.mkdir()
    marker = tmp_path / "user-command.marker"
    wrapped_env = {
        "PATH": "/usr/bin:/bin",
        "COMPUTEMCP_DATA_MOUNT_SPEC": str(spec_file),
    }
    wrapped = subprocess.run(
        [
            "bash",
            str(wrapper),
            str(env_file),
            str(cwd),
            "/bin/sh",
            "-c",
            f"touch {shlex.quote(str(marker))}",
        ],
        env=wrapped_env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert wrapped.returncode != 0
    assert "mount_not_active" in wrapped.stderr
    assert not marker.exists()


def _run_prep_direct(
    sandbox: Path,
    job_id: str,
    state: Path,
    destinations: list[str],
    *,
    rewrites: tuple[tuple[str, str], ...] = (),
) -> subprocess.CompletedProcess:
    source = _extract_python_block(CONTAINER, "PYDATAPREP")
    for old, new in rewrites:
        assert source.count(old) >= 1, old
        source = source.replace(old, new, 1)
    state.mkdir(mode=0o700, exist_ok=True)
    state.chmod(0o700)
    return subprocess.run(
        [
            sys.executable,
            "-",
            str(sandbox),
            "",
            "",
            job_id,
            str(state),
            str(os.getpid()),
            *destinations,
        ],
        input=source,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_apptainer_quarantine_recovers_manifestless_and_temp_only_qdirs(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/missing-dest"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))

    for label, files in (
        ("empty", {}),
        ("temp", {"manifest.json.tmp.1234.deadbeef": b"{}\n"}),
    ):
        case = tmp_path / label
        sandbox = _make_apptainer_headless_sandbox(case)
        base = sandbox.parent / "data-mount-quarantine"
        base.mkdir(mode=0o700)
        qdir = base / (
            "q-20261228T000000Z-0123456789ab-12345678"
            if label == "empty"
            else "q-20261228T000001Z-0123456789ab-12345679"
        )
        qdir.mkdir(mode=0o700)
        for name, content in files.items():
            path = qdir / name
            path.write_bytes(content)
            path.chmod(0o600)
        env = _sandbox_plan_env(case, sandbox, plan_path)
        result = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, (label, result.stderr)
        assert not qdir.exists(), label
        assert (sandbox / dest.lstrip("/")).is_dir()
        assert not list(base.iterdir()), label


def test_apptainer_quarantine_sigkill_after_mkdir_and_after_rename_recover(
    tmp_path,
):
    for label, kill_rewrite in (
        (
            "after-mkdir",
            (
                "        }\n        write_quarantine_manifest(qdir_fd, doc, qpath)\n        try:\n",
                "        }\n        os.kill(os.getpid(), 9)\n        try:\n",
            ),
        ),
        (
            "after-rename",
            (
                "        write_quarantine_manifest(qdir_fd, complete, qpath)\n",
                "        os.kill(os.getpid(), 9)\n",
            ),
        ),
    ):
        case = tmp_path / label
        source = case / "source"
        source.mkdir(parents=True)
        dest = "/mnt/computemcp/data"
        plan_path = _write_plan(case / "plan.json", _plan(_mount(1, source, dest)))
        sandbox = _make_apptainer_headless_sandbox(case)
        leaf = sandbox / dest.lstrip("/")
        leaf.mkdir(parents=True)
        (leaf / "preserved.txt").write_text("payload\n", encoding="utf-8")
        state = case / "state"
        killed = _run_prep_direct(
            sandbox,
            f"job-{label}",
            state,
            [dest],
            rewrites=(kill_rewrite,),
        )
        assert killed.returncode == -9, (label, killed.returncode, killed.stderr)
        env = _sandbox_plan_env(case, sandbox, plan_path, COMPUTEMCP_JOB_ID=f"job-{label}")
        recovered = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert recovered.returncode == 0, (label, recovered.stderr)
        manifests = _quarantine_manifests(sandbox)
        assert len(manifests) == 1, (label, manifests)
        qdir, doc = manifests[0]
        assert doc["state"] == "complete"
        assert (qdir / "payload" / "preserved.txt").read_text(encoding="utf-8") == "payload\n"
        assert leaf.is_dir() and list(leaf.iterdir()) == []


def test_apptainer_quarantine_concurrent_prepare_race(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    leaf = sandbox / dest.lstrip("/")
    leaf.mkdir(parents=True)
    (leaf / "race.txt").write_text("race\n", encoding="utf-8")
    source_code = _extract_python_block(CONTAINER, "PYDATAPREP")
    script_path = tmp_path / "prep-race.py"
    script_path.write_text(source_code, encoding="utf-8")
    procs = []
    for index in range(2):
        state = tmp_path / f"state-{index}"
        state.mkdir(mode=0o700)
        procs.append(
            subprocess.Popen(
                [
                    sys.executable,
                    str(script_path),
                    str(sandbox),
                    "",
                    "",
                    f"race-job-{index}",
                    str(state),
                    str(os.getpid()),
                    dest,
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        )
    results = [proc.communicate(timeout=30) for proc in procs]
    assert [proc.returncode for proc in procs] == [0, 0], results
    manifests = _quarantine_manifests(sandbox)
    assert len(manifests) == 1
    qdir, doc = manifests[0]
    assert doc["state"] == "complete"
    assert (qdir / "payload" / "race.txt").read_text(encoding="utf-8") == "race\n"
    assert leaf.is_dir() and list(leaf.iterdir()) == []


def test_apptainer_quarantine_old_sandbox_inode_entry_does_not_block_prepare(
    tmp_path,
):
    source = tmp_path / "source"
    source.mkdir()
    old_dest = "/mnt/computemcp/data"
    plan_path = _write_plan(
        tmp_path / "plan.json",
        _plan(_mount(1, source, old_dest)),
    )
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    leaf = sandbox / old_dest.lstrip("/")
    leaf.mkdir(parents=True)
    (leaf / "old.txt").write_text("old\n", encoding="utf-8")
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    first = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert first.returncode == 0, first.stderr
    qdir, doc = _quarantine_manifests(sandbox)[0]
    manifest = qdir / "manifest.json"
    doc["sandbox_ino"] += 1
    manifest.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
    manifest.chmod(0o600)
    # Simulate a recreated writable sandbox: the preserved old quarantine
    # entry must not block future prepares.
    leaf.rmdir()
    second = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert second.returncode == 0, second.stderr
    assert leaf.is_dir()
    assert (qdir / "payload" / "old.txt").read_text(encoding="utf-8") == "old\n"
    assert json.loads(manifest.read_text(encoding="utf-8"))["state"] == "complete"


def test_apptainer_quarantine_no_base_skips_parent_feasibility_checks(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/missing"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    # Rewrite the parent ownership check to fail; with no quarantine base and
    # no residue, prepare must succeed without ever evaluating it.
    prep_source = _extract_python_block(CONTAINER, "PYDATAPREP")
    old = "    if pst.st_uid != os.getuid():\n"
    assert prep_source.count(old) == 1
    prep_source = prep_source.replace(old, "    if True:\n", 1)
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    result = subprocess.run(
        [
            sys.executable,
            "-",
            str(sandbox),
            "",
            "",
            env["COMPUTEMCP_JOB_ID"],
            str(state),
            str(os.getpid()),
            dest,
        ],
        input=prep_source,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert not (sandbox.parent / "data-mount-quarantine").exists()


def test_apptainer_quarantine_edge_rejections_and_missing_payload(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/data"
    plan_path = _write_plan(tmp_path / "plan.json", _plan(_mount(1, source, dest)))

    # Regular-file ancestor fails closed.
    file_root = tmp_path / "file-ancestor"
    file_sandbox = _make_apptainer_headless_sandbox(file_root)
    ancestor = file_sandbox / "mnt/computemcp"
    ancestor.parent.mkdir(parents=True)
    ancestor.write_text("not-a-directory\n", encoding="utf-8")
    file_env = _sandbox_plan_env(file_root, file_sandbox, plan_path)
    file_res = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=file_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert file_res.returncode != 0
    assert "mount_path_conflict" in file_res.stderr
    assert not (file_sandbox.parent / "data-mount-quarantine").exists()

    # Unreadable destination directory fails closed.
    unreadable_root = tmp_path / "unreadable"
    unreadable_sandbox = _make_apptainer_headless_sandbox(unreadable_root)
    unreadable_leaf = unreadable_sandbox / dest.lstrip("/")
    unreadable_leaf.mkdir(parents=True)
    (unreadable_leaf / "secret.txt").write_text("x", encoding="utf-8")
    unreadable_env = _sandbox_plan_env(unreadable_root, unreadable_sandbox, plan_path)
    unreadable_leaf.chmod(0o000)
    try:
        unreadable_res = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            env=unreadable_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        unreadable_leaf.chmod(0o755)
    assert unreadable_res.returncode != 0
    assert "mount_path_conflict" in unreadable_res.stderr
    assert not (unreadable_sandbox.parent / "data-mount-quarantine").exists()

    # Foreign-owned base branch fails closed (rewrite ownership check).
    foreign_root = tmp_path / "foreign-base"
    foreign_sandbox = _make_apptainer_headless_sandbox(foreign_root)
    foreign_leaf = foreign_sandbox / dest.lstrip("/")
    foreign_leaf.mkdir(parents=True)
    (foreign_leaf / "x.txt").write_text("x", encoding="utf-8")
    base = foreign_sandbox.parent / "data-mount-quarantine"
    base.mkdir(mode=0o700)
    foreign_state = foreign_root / "state"
    prep_source = _extract_python_block(CONTAINER, "PYDATAPREP")
    needle = "        if bst.st_uid != os.getuid():\n"
    assert prep_source.count(needle) == 1
    prep_source = prep_source.replace(needle, "        if True:\n", 1)
    foreign_res = subprocess.run(
        [
            sys.executable,
            "-",
            str(foreign_sandbox),
            "",
            "",
            "job-foreign",
            str(foreign_state),
            str(os.getpid()),
            dest,
        ],
        input=prep_source,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert foreign_res.returncode != 0
    assert "quarantine_failed" in foreign_res.stderr
    assert (foreign_leaf / "x.txt").read_text(encoding="utf-8") == "x"

    # Complete quarantine with missing payload fails closed.
    missing_root = tmp_path / "missing-payload"
    missing_sandbox = _make_apptainer_headless_sandbox(missing_root)
    missing_leaf = missing_sandbox / dest.lstrip("/")
    missing_leaf.mkdir(parents=True)
    (missing_leaf / "old.txt").write_text("old\n", encoding="utf-8")
    missing_env = _sandbox_plan_env(missing_root, missing_sandbox, plan_path)
    first = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=missing_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert first.returncode == 0, first.stderr
    qdir, _doc = _quarantine_manifests(missing_sandbox)[0]
    shutil.rmtree(qdir / "payload")
    missing_res = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=missing_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert missing_res.returncode != 0
    assert "quarantine_state_invalid" in missing_res.stderr
    assert "missing payload" in missing_res.stderr


def test_apptainer_quarantine_aborted_manifest_recovery_removes_qdir(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, "/srv/new/dest"))
    )
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    old_dest = "/srv/old/dest"
    old_leaf = sandbox / old_dest.lstrip("/")
    old_leaf.mkdir(parents=True)
    (old_leaf / "keep.txt").write_text("keep\n", encoding="utf-8")
    old_stat = old_leaf.stat()
    base = sandbox.parent / "data-mount-quarantine"
    base.mkdir(mode=0o700)
    qid = "q-20261228T000002Z-0123456789ab-1234567a"
    qdir = base / qid
    qdir.mkdir(mode=0o700)
    doc = {
        "version": 1,
        "state": "aborted",
        "quarantine_id": qid,
        "created_at": "2026-12-28T00:00:00Z",
        "sandbox": str(sandbox),
        "sandbox_dev": sandbox.stat().st_dev,
        "sandbox_ino": sandbox.stat().st_ino,
        "deployment_id": "",
        "generation": "",
        "job_id": "job-aborted",
        "owner_token": "0" * 32,
        "destination": old_dest,
        "relative_path": old_dest.lstrip("/"),
        "content_type": "directory",
        "source_dev": old_stat.st_dev,
        "source_ino": old_stat.st_ino,
        "payload": "payload",
        "tracking_paths_removed": [],
        "reason": "pre-existing sandbox destination content",
    }
    manifest = qdir / "manifest.json"
    manifest.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
    manifest.chmod(0o600)
    env = _sandbox_plan_env(tmp_path, sandbox, plan_path)
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert not qdir.exists()
    assert (old_leaf / "keep.txt").read_text(encoding="utf-8") == "keep\n"
    assert (sandbox / "srv/new/dest").is_dir()


def test_verify_data_mount_script_mountinfo_and_escape_edges(tmp_path):
    mountinfo = tmp_path / "mountinfo"
    script_text = _verifier_test_script(
        tmp_path, mountinfo, tmp_path / "verify-edge.sh"
    )
    stat_bin = _fake_stat_bin(tmp_path)
    expected = "650:100"
    escaped = r"/mnt/computemcp/input\040data"
    raw_dest = "/mnt/computemcp/input data"
    env = {
        "PATH": str(stat_bin) + ":/usr/bin:/bin",
        "FAKE_STAT_VALUE": expected,
        "LD_LIBRARY_PATH": "/nonexistent/loader/path",
    }

    def run(args):
        return subprocess.run(
            ["/bin/sh", "-c", script_text, *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    # Missing mountinfo file fails closed.
    missing = run(
        ["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped]
    )
    assert missing.returncode != 0
    assert "mount_verify_unavailable" in missing.stderr
    mountinfo.write_text(
        "1 0 0:1 / / rw - rootfs rootfs rw\n"
        f"2 1 8:1 / {escaped} ro,relatime - ext4 /dev/loop0 ro\n"
        "3 1 0:2 / /tmp rw - tmpfs tmpfs rw\n",
        encoding="utf-8",
    )
    multiple = run(
        ["computemcp-verify-mounts", "verify", "1", "ro", expected, raw_dest, escaped]
    )
    assert multiple.returncode == 0, multiple.stderr

    # Non-space mountinfo escapes (backslash) are matched exactly.
    raw_backslash = "/mnt/computemcp/a\\b"
    escaped_backslash = r"/mnt/computemcp/a\134b"
    mountinfo.write_text(
        f"4 1 8:1 / {escaped_backslash} rw,relatime - ext4 /dev/loop0 rw\n",
        encoding="utf-8",
    )
    backslash = run(
        [
            "computemcp-verify-mounts",
            "verify",
            "1",
            "rw",
            expected,
            raw_backslash,
            escaped_backslash,
        ]
    )
    assert backslash.returncode == 0, backslash.stderr


def test_consumed_activation_lease_written_and_expiry_rechecked_before_mount(
    tmp_path,
):
    # data-gate persists the consumed decision lease with expiry metadata.
    source = tmp_path / "source"
    source.mkdir()
    plan = _plan(_mount(1, source, "/mnt/computemcp/data", "ro"))
    result, state, _request, log = _run_job_with_writer(
        tmp_path,
        plan,
        make_decision=lambda request: _decision_for(request),
    )
    assert result.returncode != 0  # stub publishes no container port
    lease_path = state / "data-activation-consumed.json"
    assert lease_path.is_file()
    lease = json.loads(lease_path.read_text(encoding="utf-8"))
    assert lease["version"] == 1
    assert lease["job_id"] == "job-data-runtime1"
    assert lease["deployment_generation"] == 7
    assert lease["plan_digest"] == plan["plan_digest"]
    assert lease["expires_at"] >= lease["issued_at"]
    assert stat.S_IMODE(lease_path.stat().st_mode) == 0o600
    assert not (state / "data-activation-decision.json").exists()

    # The running container helper rejects expired or missing leases before
    # mounting/executing when job.sh marks the lease required.
    log2 = tmp_path / "apptainer-lease.log"
    env = _apptainer_env(tmp_path / "lease-case", log2)
    case_root = tmp_path / "lease-case"
    sandbox = _make_apptainer_headless_sandbox(case_root)
    case_state = Path(env["COMPUTEMCP_STATE_DIR"])
    _write_headless_spec(case_state, "/home/ubuntu")
    case_plan_path = _write_plan(case_state / "data-plan.json", plan)
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(case_plan_path),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_JOB_ID": "job-lease",
            "COMPUTEMCP_DEPLOYMENT_GENERATION": "7",
            "COMPUTEMCP_DATA_ACTIVATION_LEASE_REQUIRED": "1",
        }
    )
    case_lease_path = case_state / "data-activation-consumed.json"

    # Missing lease fails closed.
    missing = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert missing.returncode != 0
    assert "data_activation_invalid" in missing.stderr
    assert not [
        entry
        for entry in _runtime_log(log2)
        if entry["argv"] and entry["argv"][0] == "exec"
    ]

    def write_case_lease(**overrides):
        now = time.time()
        doc = {
            "version": 1,
            "job_id": "job-lease",
            "deployment_generation": 7,
            "plan_digest": plan["plan_digest"],
            "issued_at": now - 10,
            "expires_at": now + 60,
            "consumed_at": now,
        }
        doc.update(overrides)
        case_lease_path.write_text(json.dumps(doc, sort_keys=True) + "\n", encoding="utf-8")
        case_lease_path.chmod(0o600)

    # Expired lease fails closed after the wait window before mount/run.
    write_case_lease(expires_at=time.time() - 1)
    expired = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert expired.returncode != 0
    assert "data_activation_expired" in expired.stderr
    assert not [
        entry
        for entry in _runtime_log(log2)
        if entry["argv"] and entry["argv"][0] == "exec"
    ]

    # Digest mismatch fails closed.
    write_case_lease(plan_digest="sha256:" + "f" * 64)
    mismatch = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert mismatch.returncode != 0
    assert "data_activation_invalid" in mismatch.stderr

    # Valid lease permits the headless run after source revalidation.
    write_case_lease()
    valid = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert valid.returncode == 0, valid.stderr


# ---------------------------------------------------------------------------
# Stop-proof regressions and cleanup-lock hardening
# ---------------------------------------------------------------------------


def _marker_lock_is_held(path: Path) -> bool:
    fd = os.open(path, os.O_RDWR)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
    finally:
        os.close(fd)


def _release_detached_holder(holder_pid_file: Path, state: Path) -> None:
    if holder_pid_file.is_file():
        value = holder_pid_file.read_text(encoding="utf-8").strip()
        if value.isdigit():
            with contextlib.suppress(ProcessLookupError):
                os.kill(int(value), signal.SIGTERM)
    _wait_holder_gone(state)


def _start_legacy_interactive(
    container: Path, env: dict[str, str], log: Path
) -> subprocess.CompletedProcess:
    port = int(env["COMPUTEMCP_CONTAINER_PORT"])
    banners: list[_BannerServer] = []
    proc = subprocess.Popen(
        ["bash", str(container), "start"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if log.exists() and '"instance", "start"' in log.read_text(
                encoding="utf-8"
            ):
                banners.append(_BannerServer(port))
                break
            if proc.poll() is not None:
                break
            time.sleep(0.02)
        out, err = proc.communicate(timeout=30)
    finally:
        for banner in banners:
            banner.close()
    return subprocess.CompletedProcess(proc.args, proc.returncode, out, err)


@pytest.mark.parametrize("case", ["instance_still_listed", "list_unreadable"])
def test_apptainer_unproven_stop_keeps_holder_and_destination(tmp_path, case):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/unproven"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest, "ro"))
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    name = "cmcp-stop-proof"
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_CONTAINER_NAME": name,
            "COMPUTEMCP_SSH_WAIT_SECONDS": "1",
            "FAKE_APPTAINER_VERIFY_RC": "2",
            "FAKE_APPTAINER_VERIFY_STDERR": (
                "data mount rejected [mount_not_active]: unproven stop\n"
            ),
            "FAKE_APPTAINER_STOP_RC": "1",
        }
    )
    if case == "instance_still_listed":
        env["FAKE_APPTAINER_STARTED_FILE"] = str(tmp_path / "started.flag")
        env["FAKE_APPTAINER_INSTANCE_LIST_AFTER_START"] = f"{name}  /tmp/x\n"
    else:
        env["FAKE_APPTAINER_STARTED_FILE"] = str(tmp_path / "started.flag")
        env["FAKE_APPTAINER_LIST_RC_AFTER_START"] = "1"
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    job_id = env["COMPUTEMCP_JOB_ID"]
    holder_pid_file = state / "writable-lock.holder.pid"
    try:
        result = subprocess.run(
            ["bash", str(CONTAINER), "start"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode != 0
        stops = [
            entry
            for entry in _runtime_log(log)
            if entry["argv"][:2] == ["instance", "stop"]
        ]
        assert len(stops) == 1, result.stderr
        # The unproven stop keeps the holder alive as the marker's anchor.
        assert holder_pid_file.is_file(), result.stderr
        holder_pid = int(holder_pid_file.read_text(encoding="utf-8").strip())
        os.kill(holder_pid, 0)
        marker = _marker_path(state, job_id)
        marker_doc = json.loads(marker.read_text(encoding="utf-8"))
        assert marker_doc["pid"] == holder_pid
        assert marker_doc["start_time"] == _process_start_time(holder_pid)
        marker_lock = Path(str(marker) + ".lock")
        assert _marker_lock_is_held(marker_lock)
        dest_dir = sandbox / dest.lstrip("/")
        sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
        token = _owner_token(job_id, state)
        assert dest_dir.is_dir()
        assert sidecar.is_file()
        doc = json.loads(sidecar.read_text(encoding="utf-8"))
        assert token in doc["owners"]
        # A later quiescent cleanup must classify the anchored owner live and
        # keep the destination, the sidecar reference and the marker.
        cleanup = _run_cleanup_function(sandbox, job_id, state, inherited_fd=6)
        assert cleanup.returncode == 0, cleanup.stderr
        assert dest_dir.is_dir()
        assert sidecar.is_file()
        doc = json.loads(sidecar.read_text(encoding="utf-8"))
        assert token in doc["owners"]
        assert marker.is_file()
        assert _marker_lock_is_held(marker_lock)
    finally:
        _release_detached_holder(holder_pid_file, state)


def _no_awk_bin(tmp_path: Path) -> Path:
    bindir = tmp_path / "no-awk-bin"
    bindir.mkdir()
    seen: set[str] = set()
    for base in (Path("/usr/bin"), Path("/bin")):
        if not base.is_dir():
            continue
        for entry in base.iterdir():
            name = entry.name
            if name in seen or name in {"awk", "gawk", "mawk", "nawk", "busybox"}:
                continue
            resolved = entry.resolve()
            if not resolved.is_file() or not os.access(resolved, os.X_OK):
                continue
            (bindir / name).symlink_to(resolved)
            seen.add(name)
    if not (bindir / "python3").exists():
        (bindir / "python3").symlink_to(sys.executable)
    for missing in ("awk", "gawk", "mawk", "nawk"):
        assert not (bindir / missing).exists()
    return bindir


def _optional_bash_function(name: str) -> str | None:
    text = CONTAINER.read_text(encoding="utf-8")
    if f"{name}() {{\n" not in text:
        return None
    return _extract_bash_function(name)


def test_apptainer_missing_awk_keeps_unproven_stop_destination(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/srv/awk/input"
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = tmp_path / "state-awk"
    prepared = _run_prepare_block(sandbox, state, "job-awk", dest)
    assert prepared.returncode == 0, prepared.stderr
    assert (sandbox / dest.lstrip("/")).is_dir()

    bindir = _no_awk_bin(tmp_path)

    log = tmp_path / "apptainer.log"
    stub_bin = tmp_path / "apptainer-bin"
    _write_executable(stub_bin / "apptainer", APPTAINER_STUB)
    script = "\n".join(
        [
            "set -euo pipefail",
            *(
                text
                for text in (
                    _optional_bash_function("classify_apptainer_instance"),
                )
                if text is not None
            ),
            _extract_bash_function("apptainer_instance_absent"),
            _extract_bash_function("apptainer_instance_stop_proven"),
            _cleanup_function_text(),
            _extract_bash_function("stop_writable_lock_holder"),
            _extract_bash_function("verify_apptainer_instance_data_mounts"),
            "JOB_ID=job-awk",
            "STATE=%s" % shlex.quote(str(state)),
            "SSH_USER=ubuntu",
            "DEPLOYMENT_ID=",
            "WRITABLE_SANDBOX=%s" % shlex.quote(str(sandbox)),
            "DATA_MOUNT_PATHS=(/mnt/computemcp/data)",
            "VERIFY_RECORDS=(ro 1:2 /mnt/computemcp/data /mnt/computemcp/data)",
            "DATA_VERIFY_SH='exit 2'",
            'verify_apptainer_instance_data_mounts cmcp-awk "$WRITABLE_SANDBOX"',
        ]
    )
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_")
    }
    env.update(
        {
            "PATH": str(stub_bin) + os.pathsep + str(bindir),
            "FAKE_RUNTIME_LOG": str(log),
            "FAKE_APPTAINER_VERIFY_RC": "2",
            "FAKE_APPTAINER_STOP_RC": "1",
        }
    )
    result = subprocess.run(
        ["/bin/bash", "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert (sandbox / dest.lstrip("/")).is_dir(), result.stderr
    assert Path(str(sandbox) + ".data-mount-dirs.json").is_file()
    assert _marker_path(state, "job-awk").is_file()


def test_apptainer_stop_proven_rc0_releases_holder_and_owner(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/stop-rc0"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest, "ro"))
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    name = "cmcp-stop-rc0"
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_CONTAINER_NAME": name,
            "COMPUTEMCP_SSH_WAIT_SECONDS": "3",
            "FAKE_APPTAINER_STARTED_FILE": str(tmp_path / "started.flag"),
            "FAKE_APPTAINER_INSTANCE_LIST_AFTER_START": f"{name}  /tmp/x\n",
        }
    )
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    job_id = env["COMPUTEMCP_JOB_ID"]
    holder_pid_file = state / "writable-lock.holder.pid"
    try:
        started = _start_legacy_interactive(CONTAINER, env, log)
        assert started.returncode == 0, started.stderr
        assert holder_pid_file.is_file()
        holder_pid = int(holder_pid_file.read_text(encoding="utf-8").strip())
        dest_dir = sandbox / dest.lstrip("/")
        sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
        marker = _marker_path(state, job_id)
        token = _owner_token(job_id, state)
        assert dest_dir.is_dir() and sidecar.is_file() and marker.is_file()
        stop = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert stop.returncode == 0, stop.stderr
        assert not dest_dir.exists()
        assert not sidecar.exists()
        assert not marker.exists()
        assert not holder_pid_file.exists()
        _wait_holder_gone(state)
        assert not _marker_path(state, job_id).exists()
        doc = (
            json.loads(sidecar.read_text(encoding="utf-8"))
            if sidecar.exists()
            else {"owners": {}}
        )
        assert token not in doc["owners"]
    finally:
        _release_detached_holder(holder_pid_file, state)


def test_apptainer_stop_unlisted_instance_prunes_interactive_holder(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/mnt/computemcp/stop-unlisted"
    plan_path = _write_plan(
        tmp_path / "plan.json", _plan(_mount(1, source, dest, "ro"))
    )
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    name = "cmcp-stop-unlisted"
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_DATA_PLAN_FILE": str(plan_path),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_CONTAINER_NAME": name,
            "COMPUTEMCP_SSH_WAIT_SECONDS": "3",
            "FAKE_APPTAINER_STARTED_FILE": str(tmp_path / "started.flag"),
            "FAKE_APPTAINER_INSTANCE_LIST_AFTER_START": f"{name}  /tmp/x\n",
        }
    )
    state = Path(env["COMPUTEMCP_STATE_DIR"])
    job_id = env["COMPUTEMCP_JOB_ID"]
    holder_pid_file = state / "writable-lock.holder.pid"
    dest_dir = sandbox / dest.lstrip("/")
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    marker = _marker_path(state, job_id)
    try:
        started = _start_legacy_interactive(CONTAINER, env, log)
        assert started.returncode == 0, started.stderr
        assert holder_pid_file.is_file()
        assert dest_dir.is_dir() and sidecar.is_file() and marker.is_file()
        # The stop helper's instance list is readable and empty; the detached
        # holder proves this direct interactive runtime has ended.
        stop_env = dict(env)
        stop_env.pop("FAKE_APPTAINER_INSTANCE_LIST_AFTER_START", None)
        stop = subprocess.run(
            ["bash", str(CONTAINER), "stop"],
            env=stop_env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert stop.returncode == 0, stop.stderr
        assert not dest_dir.exists()
        assert not sidecar.exists()
        assert not marker.exists()
        assert not holder_pid_file.exists()
        _wait_holder_gone(state)
    finally:
        _release_detached_holder(holder_pid_file, state)


def test_apptainer_stop_unlisted_instance_keeps_headless_references(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    dest = "/srv/headless-stop/input"
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = tmp_path / "state-headless"
    job_id = "job-headless"
    prepared = _run_prepare_block(
        sandbox, state, job_id, dest, owner_pid=os.getpid()
    )
    assert prepared.returncode == 0, prepared.stderr
    dest_dir = sandbox / dest.lstrip("/")
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    marker = _marker_path(state, job_id)
    token = _owner_token(job_id, state)
    assert dest_dir.is_dir() and sidecar.is_file() and marker.is_file()
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_CONTAINER_NAME": "cmcp-headless-stop",
        }
    )
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stderr
    # A headless exec has no direct-interactive holder: a readable empty
    # instance list does not prove teardown and keeps the live reference.
    assert dest_dir.is_dir()
    assert sidecar.is_file()
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert token in doc["owners"]
    assert marker.is_file()


def test_cleanup_too_broad_lock_mode_degrades_to_shared(tmp_path):
    root = tmp_path / "broad-mode"
    root.mkdir()
    sandbox = _make_apptainer_headless_sandbox(root)
    state_dead = root / "state-dead"
    prepare_dead = _run_prepare_block(
        sandbox, state_dead, "job-dead", "/srv/dead/input"
    )
    assert prepare_dead.returncode == 0, prepare_dead.stderr
    state_remote = root / "state-remote"
    prepare_remote = _run_prepare_block(
        sandbox, state_remote, "job-remote", "/srv/remote/input"
    )
    assert prepare_remote.returncode == 0, prepare_remote.stderr
    dead_pid, dead_start = _dead_pid_and_start_time()
    _write_marker_doc(
        state_dead, "job-dead", sandbox, pid=dead_pid, start_time=dead_start
    )
    _write_marker_doc(
        state_remote,
        "job-remote",
        sandbox,
        host="other-node",
        pid=4242,
        start_time=1,
    )
    marker_lock = Path(str(_marker_path(state_remote, "job-remote")) + ".lock")
    marker_lock.write_text("", encoding="utf-8")
    marker_lock.chmod(0o600)
    lock_path = Path(str(sandbox) + ".lock")
    lock_path.write_text("", encoding="utf-8")
    lock_path.chmod(0o644)
    state_clean = root / "state-clean"
    cleanup = _run_cleanup_function(sandbox, "job-clean", state_clean)
    assert cleanup.returncode == 0, cleanup.stderr
    assert not (sandbox / "srv" / "dead" / "input").exists()
    assert (sandbox / "srv" / "remote" / "input").is_dir()
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert _owner_token("job-remote", state_remote) in doc["owners"]


def test_cleanup_lock_path_symlink_rejected_and_target_untouched(tmp_path):
    root = tmp_path / "symlink-lock"
    root.mkdir()
    sandbox = _make_apptainer_headless_sandbox(root)
    state_dead = root / "state-dead"
    prepare_dead = _run_prepare_block(
        sandbox, state_dead, "job-dead", "/srv/dead/input"
    )
    assert prepare_dead.returncode == 0, prepare_dead.stderr
    state_remote = root / "state-remote"
    prepare_remote = _run_prepare_block(
        sandbox, state_remote, "job-remote", "/srv/remote/input"
    )
    assert prepare_remote.returncode == 0, prepare_remote.stderr
    dead_pid, dead_start = _dead_pid_and_start_time()
    _write_marker_doc(
        state_dead, "job-dead", sandbox, pid=dead_pid, start_time=dead_start
    )
    _write_marker_doc(
        state_remote,
        "job-remote",
        sandbox,
        host="other-node",
        pid=4242,
        start_time=1,
    )
    marker_lock = Path(str(_marker_path(state_remote, "job-remote")) + ".lock")
    marker_lock.write_text("", encoding="utf-8")
    marker_lock.chmod(0o600)
    sentinel = root / "sentinel.lock"
    sentinel.write_text("do-not-touch\n", encoding="utf-8")
    sentinel.chmod(0o600)
    lock_path = Path(str(sandbox) + ".lock")
    lock_path.symlink_to(sentinel)
    state_clean = root / "state-clean"
    cleanup = _run_cleanup_function(sandbox, "job-clean", state_clean)
    assert cleanup.returncode == 0, cleanup.stderr
    assert not (sandbox / "srv" / "dead" / "input").exists()
    assert (sandbox / "srv" / "remote" / "input").is_dir()
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert _owner_token("job-remote", state_remote) in doc["owners"]
    assert sentinel.read_text(encoding="utf-8") == "do-not-touch\n"


def test_cleanup_lock_path_append_preserves_existing_content(tmp_path):
    root = tmp_path / "append-lock"
    root.mkdir()
    sandbox = _make_apptainer_headless_sandbox(root)
    state_remote = root / "state-remote"
    prepare_remote = _run_prepare_block(
        sandbox, state_remote, "job-remote", "/srv/remote/input"
    )
    assert prepare_remote.returncode == 0, prepare_remote.stderr
    _write_marker_doc(
        state_remote,
        "job-remote",
        sandbox,
        host="other-node",
        pid=4242,
        start_time=1,
    )
    marker_lock = Path(str(_marker_path(state_remote, "job-remote")) + ".lock")
    marker_lock.write_text("", encoding="utf-8")
    marker_lock.chmod(0o600)
    lock_path = Path(str(sandbox) + ".lock")
    lock_path.write_text("sentinel-lock\n", encoding="utf-8")
    lock_path.chmod(0o600)
    state_clean = root / "state-clean"
    cleanup = _run_cleanup_function(sandbox, "job-clean", state_clean)
    assert cleanup.returncode == 0, cleanup.stderr
    # Quiescent acquisition happened (the foreign free-lock owner is pruned)
    # and the append open left the existing lock content untouched.
    assert not (sandbox / "srv" / "remote" / "input").exists()
    assert lock_path.read_text(encoding="utf-8") == "sentinel-lock\n"


def test_cleanup_root_parent_lock_path_single_slash(tmp_path):
    shim_bin = tmp_path / "python-shim"
    shim_bin.mkdir()
    log = tmp_path / "lock-args.log"
    shim = (
        "#!/bin/bash\n"
        'if [ "$#" -eq 2 ] && [ "$1" = "-" ]; then\n'
        f"  {shlex.quote(sys.executable)} \"$@\"\n"
        "  rc=$?\n"
        "  printf '%s rc=%s\\n' \"$2\" \"$rc\" >> \"$CMP_LOCK_ARG_LOG\"\n"
        "  exit \"$rc\"\n"
        "fi\n"
        f"exec {shlex.quote(sys.executable)} \"$@\"\n"
    )
    _write_executable(shim_bin / "python3", shim)
    name = "cmp-w2b-rootparent-%d" % os.getpid()
    lock_file = Path("/" + name + ".lock")
    sidecar = Path("/" + name + ".data-mount-dirs.json")
    sandbox = Path("/" + name)
    state = tmp_path / "state-root"
    env_path = os.environ.get("PATH", "/usr/bin:/bin")
    try:
        cleanup = _run_cleanup_function(
            sandbox,
            "job-root",
            state,
            env_extra={
                "PATH": str(shim_bin) + os.pathsep + env_path,
                "CMP_LOCK_ARG_LOG": str(log),
            },
        )
        lines = log.read_text(encoding="utf-8").splitlines()
        assert lines == [f"/{name}.lock rc=0"], (cleanup.stderr, lines)
    finally:
        for path in (lock_file, sidecar):
            with contextlib.suppress(OSError):
                path.unlink()


def test_cleanup_lock_path_and_fd_reject_foreign_owner_and_mismatch(tmp_path):
    cleanlock = _extract_python_block(CONTAINER, "PYCLEANLOCK")
    owned = tmp_path / "owned.lock"
    owned.write_text("", encoding="utf-8")
    owned.chmod(0o600)
    ok = subprocess.run(
        [sys.executable, "-", str(owned)],
        input=cleanlock,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert ok.returncode == 0, ok.stderr
    assert ok.stdout.strip() == (
        "%d:%d" % (owned.stat().st_dev, owned.stat().st_ino)
    )
    foreign = Path("/etc/shadow")
    if foreign.is_file() and os.getuid() != foreign.stat().st_uid:
        rejected = subprocess.run(
            [sys.executable, "-", str(foreign)],
            input=cleanlock,
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert rejected.returncode != 0
        assert rejected.stdout.strip() == ""

    fdblock = _extract_python_block(CONTAINER, "PYCLEANLOCKFD")
    lock_a = tmp_path / "a.lock"
    lock_b = tmp_path / "b.lock"
    for path in (lock_a, lock_b):
        path.write_text("", encoding="utf-8")
        path.chmod(0o600)
    st = lock_a.stat()
    identity = "%d:%d" % (st.st_dev, st.st_ino)

    def run_fd(open_path: Path, expected_path: Path, expected_id: str):
        script = (
            "exec 9>>%s\n"
            "%s - %s %s 9 <<'PYCLEANLOCKFD'\n%s\nPYCLEANLOCKFD\n"
            % (
                shlex.quote(str(open_path)),
                shlex.quote(sys.executable),
                shlex.quote(str(expected_path)),
                shlex.quote(expected_id),
                fdblock,
            )
        )
        return subprocess.run(
            ["/bin/bash", "-c", script],
            capture_output=True,
            text=True,
            timeout=20,
        )

    assert run_fd(lock_a, lock_a, identity).returncode == 0
    assert run_fd(lock_a, lock_b, identity).returncode != 0
    assert run_fd(lock_a, lock_a, "1:1").returncode != 0
    lock_a.chmod(0o644)
    assert run_fd(lock_a, lock_a, identity).returncode != 0


def test_cleanup_pid_liveness_unknown_when_proc_stat_unopenable(tmp_path):
    root = tmp_path / "proc-stat"
    root.mkdir()
    sandbox = _make_apptainer_headless_sandbox(root)
    state_dead = root / "state-dead"
    prepare_dead = _run_prepare_block(
        sandbox, state_dead, "job-dead", "/srv/dead/input"
    )
    assert prepare_dead.returncode == 0, prepare_dead.stderr
    dead_pid, dead_start = _dead_pid_and_start_time()
    _write_marker_doc(
        state_dead, "job-dead", sandbox, pid=dead_pid, start_time=dead_start
    )
    function_text = _cleanup_function_text()
    needle = '"/proc/self/stat"'
    assert function_text.count(needle) == 1
    function_text = function_text.replace(
        needle, '"/nonexistent/cmp-proc/self/stat"'
    )
    state_own = root / "state-own"
    cleanup = _run_cleanup_function(
        sandbox,
        "job-own",
        state_own,
        inherited_fd=6,
        function_text=function_text,
    )
    assert cleanup.returncode == 0, cleanup.stderr
    assert (sandbox / "srv" / "dead" / "input").is_dir()
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert _owner_token("job-dead", state_dead) in doc["owners"]


def test_verify_data_mount_script_minimal_path_emits_diagnostics(tmp_path):
    root = tmp_path / "verify-minimal"
    parent = root / "mnt" / "computemcp"
    parent.mkdir(parents=True)
    (parent / "entry.txt").write_text("x", encoding="utf-8")
    dest = parent / "data"
    mountinfo = root / "mountinfo"
    raw_dest = str(dest)
    escaped = raw_dest
    mountinfo.write_text(
        f"10 1 8:1 / {escaped} ro,relatime - ext4 /dev/loop0 ro\n",
        encoding="utf-8",
    )
    script_text = _verifier_test_script(root, mountinfo, root / "verify.sh")
    stat_bin = root / "stat-only-bin"
    _write_executable(
        stat_bin / "stat",
        "#!/bin/sh\n"
        "printf '%s\\n' 'stat: cannot stat: No such file or directory' >&2\n"
        "exit 1\n",
    )
    result = subprocess.run(
        [
            "/bin/sh",
            "-c",
            script_text,
            "computemcp-verify-mounts",
            "verify",
            "1",
            "ro",
            "650:100",
            raw_dest,
            escaped,
        ],
        env={"PATH": str(stat_bin)},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 2, result.stderr
    assert (
        "data mount rejected [mount_verify_unavailable]: cannot stat destination: "
        f"{raw_dest} (" in result.stderr
    ), result.stderr
    assert "errno=enoent" in result.stderr
    assert "dest=missing" in result.stderr
    assert (
        f"parent={parent} parent_state=present parent_entries=[] "
        "mount_matches=1"
    ) in result.stderr, result.stderr
    assert "stat_error=" in result.stderr


def _run_extracted_stop(
    tmp_path: Path,
    env: dict[str, str],
    sandbox: Path,
    state: Path,
    name: str,
) -> subprocess.CompletedProcess:
    parts = ["set -euo pipefail"]
    for function_name in (
        "classify_apptainer_instance",
        "writable_lock_holder_live",
    ):
        text = _optional_bash_function(function_name)
        if text is not None:
            parts.append(text)
    parts.extend(
        [
            _cleanup_function_text(),
            _extract_bash_function("stop_writable_lock_holder"),
            _extract_bash_function("apptainer_stop"),
            "unset IMAGE_DIR",
            "NAME=%s" % shlex.quote(name),
            "STATE=%s" % shlex.quote(str(state)),
            "JOB_ID=job-stop-awk",
            "SSH_USER=ubuntu",
            "DEPLOYMENT_ID=",
            "ROOT_MODE=fakeroot",
            "WRITABLE_SANDBOX=%s" % shlex.quote(str(sandbox)),
            "SANDBOX=%s" % shlex.quote(str(sandbox)),
            "apptainer_stop",
        ]
    )
    return subprocess.run(
        ["/bin/bash", "-c", "\n".join(parts)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_apptainer_stop_missing_awk_with_listed_instance_fails_closed(tmp_path):
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = tmp_path / "state-stop-awk"
    state.mkdir(mode=0o700)
    job_id = "job-stop-awk"
    dest = "/srv/stop-awk/input"
    name = "cmcp-stop-awk"
    holder_proc = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import time; time.sleep(120)",
            f"computemcp-writable-lock-holder:{sandbox}",
        ]
    )
    try:
        prepared = _run_prepare_block(
            sandbox, state, job_id, dest, owner_pid=holder_proc.pid
        )
        assert prepared.returncode == 0, prepared.stderr
        dest_dir = sandbox / dest.lstrip("/")
        sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
        marker = _marker_path(state, job_id)
        token = _owner_token(job_id, state)
        holder_pid_file = state / "writable-lock.holder.pid"
        holder_pid_file.write_text(f"{holder_proc.pid}\n", encoding="utf-8")
        holder_pid_file.chmod(0o600)
        endpoint = state / "container.endpoint"
        port = state / "container.port"
        endpoint.write_text("127.0.0.1:2222\n", encoding="utf-8")
        port.write_text("2222\n", encoding="utf-8")
        log = tmp_path / "apptainer.log"
        stub_bin = tmp_path / "apptainer-bin"
        _write_executable(stub_bin / "apptainer", APPTAINER_STUB)
        bindir = _no_awk_bin(tmp_path)
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("COMPUTEMCP_")
        }
        env.update(
            {
                "PATH": str(stub_bin) + os.pathsep + str(bindir),
                "FAKE_RUNTIME_LOG": str(log),
                "FAKE_APPTAINER_INSTANCE_LIST": f"{name}  /tmp/x\n",
            }
        )
        result = _run_extracted_stop(tmp_path, env, sandbox, state, name)
        assert result.returncode != 0, result.stderr
        entries = _runtime_log(log)
        assert any(
            entry["argv"][:2] == ["instance", "list"] for entry in entries
        )
        assert not any(
            entry["argv"][:2] == ["instance", "stop"] for entry in entries
        )
        assert endpoint.read_text(encoding="utf-8") == "127.0.0.1:2222\n"
        assert port.read_text(encoding="utf-8") == "2222\n"
        assert holder_pid_file.is_file()
        assert holder_pid_file.read_text(encoding="utf-8").strip() == str(
            holder_proc.pid
        )
        assert holder_proc.poll() is None
        assert marker.is_file()
        assert dest_dir.is_dir() and sidecar.is_file()
        cleanup = _run_cleanup_function(
            sandbox, job_id, state, token_stopped=0, inherited_fd=6
        )
        assert cleanup.returncode == 0, cleanup.stderr
        assert dest_dir.is_dir()
        doc = json.loads(sidecar.read_text(encoding="utf-8"))
        assert token in doc["owners"]
        assert marker.is_file()
    finally:
        with contextlib.suppress(ProcessLookupError):
            holder_proc.terminate()
        try:
            holder_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            holder_proc.kill()
            holder_proc.wait(timeout=5)


def test_instance_exists_missing_awk_fails_closed(tmp_path):
    name = "cmcp-exists-awk"
    log = tmp_path / "apptainer.log"
    stub_bin = tmp_path / "apptainer-bin"
    _write_executable(stub_bin / "apptainer", APPTAINER_STUB)
    bindir = _no_awk_bin(tmp_path)
    parts = ["set -euo pipefail"]
    classify = _optional_bash_function("classify_apptainer_instance")
    if classify is not None:
        parts.append(classify)
    parts.extend(
        [
            _extract_bash_function("instance_exists"),
            "NAME=%s" % shlex.quote(name),
            "instance_exists",
        ]
    )
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_")
    }
    env.update(
        {
            "PATH": str(stub_bin) + os.pathsep + str(bindir),
            "FAKE_RUNTIME_LOG": str(log),
            "FAKE_APPTAINER_INSTANCE_LIST": f"{name}  /tmp/x\n",
        }
    )
    result = subprocess.run(
        ["/bin/bash", "-c", "\n".join(parts)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("case", ["awk_failure", "list_failure"])
def test_apptainer_start_refuses_unknown_instance_state(tmp_path, case):
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    sandbox = _make_legacy_sandbox(tmp_path / "runtime")
    name = "cmcp-unknown-state"
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_CONTAINER_NAME": name,
            "COMPUTEMCP_SSH_WAIT_SECONDS": "1",
        }
    )
    if case == "awk_failure":
        _write_executable(
            tmp_path / "apptainer-bin" / "awk", "#!/bin/sh\nexit 2\n"
        )
    else:
        env["FAKE_APPTAINER_LIST_RC"] = "1"
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "already running" in result.stderr, result.stderr
    assert not [
        entry
        for entry in _runtime_log(log)
        if entry["argv"][:2] == ["instance", "start"]
    ]


def test_apptainer_stop_stale_holder_does_not_prove_absent_instance(tmp_path):
    sandbox = _make_apptainer_headless_sandbox(tmp_path)
    state = tmp_path / "state-stale"
    state.mkdir(mode=0o700)
    job_id = "job-stale"
    dest = "/srv/stale/input"
    prepared = _run_prepare_block(
        sandbox, state, job_id, dest, owner_pid=os.getpid()
    )
    assert prepared.returncode == 0, prepared.stderr
    stale_pid, _stale_start = _dead_pid_and_start_time()
    holder_pid_file = state / "writable-lock.holder.pid"
    holder_pid_file.write_text(f"{stale_pid}\n", encoding="utf-8")
    holder_pid_file.chmod(0o600)
    log = tmp_path / "apptainer.log"
    env = _apptainer_env(tmp_path, log)
    env.update(
        {
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_CONTAINER_NAME": "cmcp-stale-holder",
        }
    )
    stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stderr
    dest_dir = sandbox / dest.lstrip("/")
    sidecar = Path(str(sandbox) + ".data-mount-dirs.json")
    marker = _marker_path(state, job_id)
    assert dest_dir.is_dir()
    assert sidecar.is_file()
    doc = json.loads(sidecar.read_text(encoding="utf-8"))
    assert _owner_token(job_id, state) in doc["owners"]
    assert marker.is_file()


def test_cleanup_lock_fd_rejects_symlinked_expected_path(tmp_path):
    fdblock = _extract_python_block(CONTAINER, "PYCLEANLOCKFD")
    lock_a = tmp_path / "a.lock"
    lock_a.write_text("", encoding="utf-8")
    lock_a.chmod(0o600)
    link = tmp_path / "link.lock"
    link.symlink_to(lock_a)
    st = lock_a.stat()
    identity = "%d:%d" % (st.st_dev, st.st_ino)

    def run_fd(expected_id: str) -> subprocess.CompletedProcess:
        script = (
            "exec 9>>%s\n"
            "%s - %s %s 9 <<'PYCLEANLOCKFD'\n%s\nPYCLEANLOCKFD\n"
            % (
                shlex.quote(str(lock_a)),
                shlex.quote(sys.executable),
                shlex.quote(str(link)),
                shlex.quote(expected_id),
                fdblock,
            )
        )
        return subprocess.run(
            ["/bin/bash", "-c", script],
            capture_output=True,
            text=True,
            timeout=20,
        )

    assert run_fd("absent").returncode != 0
    assert run_fd(identity).returncode != 0
