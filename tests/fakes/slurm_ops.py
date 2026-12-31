# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Reusable, deterministic test fixtures for the native Slurm extension.

Pure test infrastructure: nothing here touches a real scheduler, real SSH
login node or the network.  See ``tests/fakes/fakes.md`` for the API contract
and usage examples.

Provided symbols
----------------
FakeClock, Barrier, LocalBarrier, BarrierTimeout, NodeSpec, RecordedCommand,
RecordingSlurmHelper, MuxTestHarness, DirectSession, MuxSession, PtySession,
MuxStream, PtyProcess and transport exception types.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import json
import os
import select
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

try:  # POSIX
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None


# ---------------------------------------------------------------------------
# Clock
# ---------------------------------------------------------------------------


class FakeClock:
    """Deterministic clock with injectable wall and monotonic time.

    ``now()`` returns wall-clock epoch seconds (UTC float). ``monotonic()``
    returns a non-decreasing counter.  Neither method ever sleeps.
    """

    def __init__(
        self,
        start: float = 1_700_000_000.0,
        *,
        monotonic_start: float = 0.0,
    ) -> None:
        self._wall = float(start)
        self._monotonic = float(monotonic_start)
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._wall

    def advance(self, seconds: float) -> float:
        delta = float(seconds)
        if delta != delta or delta in (float("inf"), float("-inf")):
            raise ValueError("FakeClock.advance requires a finite number")
        if delta < 0:
            raise ValueError("FakeClock.advance cannot move time backwards")
        with self._lock:
            self._wall += delta
            self._monotonic += delta
            return self._wall

    def set(self, epoch: float) -> None:
        value = float(epoch)
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError("FakeClock.set requires a finite number")
        with self._lock:
            delta = value - self._wall
            if delta > 0:
                self._monotonic += delta
            self._wall = value

    @property
    def wall(self) -> float:
        return self.now()

    def monotonic(self) -> float:
        with self._lock:
            return self._monotonic

    def iso(self, *, at: float | None = None) -> str:
        value = self.now() if at is None else float(at)
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(value))

    def sleep(self, seconds: float) -> None:
        """Fake sleep: advance the clock instead of blocking."""
        self.advance(seconds)

    def __call__(self) -> float:
        return self.now()


# ---------------------------------------------------------------------------
# Barriers
# ---------------------------------------------------------------------------


class BarrierTimeout(TimeoutError):
    """Raised when a barrier is not released before its timeout."""


def _safe_component(value: str) -> str:
    cleaned = "".join(
        ch if ch.isalnum() or ch in "._-" else "_" for ch in value
    )
    return cleaned or "barrier"


class Barrier:
    """Cross-process file/FIFO barrier with a hard timeout.

    Processes constructing ``Barrier(name, parties, root=shared_dir)`` meet at
    :meth:`arrive`.  Waiting blocks in ``select`` on a private FIFO (no polling
    sleeps); state transitions use an exclusive ``flock``; a waiter exceeding
    ``timeout`` raises :class:`BarrierTimeout`.  Omit ``root`` only for a
    process-wide default under ``$TMPDIR/cm-fake-barriers-<uid>``; pass a
    per-test ``tmp_path`` root (as the ``file_barrier`` fixture does).
    """

    def __init__(
        self,
        name: str,
        parties: int,
        *,
        root: str | os.PathLike[str] | None = None,
        timeout: float = 10.0,
    ) -> None:
        if int(parties) < 1:
            raise ValueError("Barrier parties must be >= 1")
        self.name = str(name)
        self.parties = int(parties)
        self.timeout = float(timeout)
        if root is None:
            base = os.environ.get("FAKE_BARRIER_ROOT")
            if base:
                root_path = Path(base)
            else:
                root_path = (
                    Path(tempfile.gettempdir()) / f"cm-fake-barriers-{os.getuid()}"
                )
        else:
            root_path = Path(root)
        self.root = root_path
        self.path = root_path / _safe_component(self.name)

    def __enter__(self) -> "Barrier":
        return self

    def __exit__(self, *exc: object) -> None:
        self.cleanup()

    def _state_path(self) -> Path:
        return self.path / "state.json"

    def _lock_path(self) -> Path:
        return self.path / "lock"

    @contextlib.contextmanager
    def _file_lock(self):
        self.path.mkdir(parents=True, exist_ok=True)
        lock_path = self._lock_path()
        if fcntl is None:  # pragma: no cover
            fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
            try:
                yield
            finally:
                os.close(fd)
                with contextlib.suppress(OSError):
                    os.unlink(lock_path)
            return
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _load_state(self) -> dict[str, Any]:
        try:
            with open(self._state_path(), "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (FileNotFoundError, ValueError):
            data = {}
        if not isinstance(data, dict):
            data = {}
        data.setdefault("round", 0)
        data.setdefault("count", 0)
        queue = data.get("queue")
        data["queue"] = list(queue) if isinstance(queue, list) else []
        return data

    def _save_state(self, state: Mapping[str, Any]) -> None:
        target = self._state_path()
        tmp = target.with_name(f".{target.name}.{os.getpid()}.{uuid.uuid4().hex}")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(state, fh, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)

    def _timeout_error(self) -> BarrierTimeout:
        return BarrierTimeout(
            f"barrier {self.name!r} timed out after {self.timeout}s "
            f"with {self.parties} parties"
        )

    @staticmethod
    def _entry_alive(entry: str) -> bool:
        """Return whether a queued FIFO belongs to a live waiting process."""
        if not os.path.exists(entry):
            return False
        parts = os.path.basename(entry).split("-")
        if len(parts) >= 2 and parts[0] == "fifo":
            try:
                pid = int(parts[1])
            except ValueError:
                return True
            if pid > 0 and hasattr(os, "kill"):
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return False
                except OSError:
                    return True
        return True

    def _discard_waiter(self, fifo: Path) -> None:
        """Remove this waiter from shared state after an aborted arrival."""
        with contextlib.suppress(OSError):
            with self._file_lock():
                state = self._load_state()
                entry = str(fifo)
                if entry not in state["queue"]:
                    return
                state["queue"] = [
                    queued for queued in state["queue"] if queued != entry
                ]
                state["count"] = len(state["queue"])
                self._save_state(state)

    def arrive(self) -> None:
        if self.parties == 1:
            self.path.mkdir(parents=True, exist_ok=True)
            return
        self.path.mkdir(parents=True, exist_ok=True)
        fifo = self.path / (
            f"fifo-{os.getpid()}-{threading.get_ident()}-{uuid.uuid4().hex}"
        )
        os.mkfifo(fifo, 0o600)
        read_fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
        completed = False
        try:
            leader = False
            notify: list[str] = []
            with self._file_lock():
                state = self._load_state()
                queue: list[str] = []
                for entry in state["queue"]:
                    if not self._entry_alive(entry):
                        with contextlib.suppress(OSError):
                            os.unlink(entry)
                        continue
                    queue.append(entry)
                queue.append(str(fifo))
                state["queue"] = queue
                state["count"] = len(queue)
                if state["count"] >= self.parties:
                    leader = True
                    notify = list(queue[:-1])
                    state = {
                        "round": int(state.get("round", 0)) + 1,
                        "count": 0,
                        "queue": [],
                    }
                self._save_state(state)
            if leader:
                completed = True
                for entry in notify:
                    try:
                        write_fd = os.open(
                            entry, os.O_WRONLY | os.O_NONBLOCK
                        )
                    except OSError:
                        continue
                    try:
                        os.write(write_fd, b"x")
                    except OSError:
                        pass
                    finally:
                        os.close(write_fd)
                return
            deadline = time.monotonic() + self.timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise self._timeout_error()
                ready, _, _ = select.select([read_fd], [], [], remaining)
                if not ready:
                    raise self._timeout_error()
                try:
                    data = os.read(read_fd, 1)
                except BlockingIOError:
                    continue
                if data:
                    completed = True
                    return
                if not os.path.exists(fifo):
                    return
        finally:
            with contextlib.suppress(OSError):
                os.close(read_fd)
            with contextlib.suppress(OSError):
                os.unlink(fifo)
            if not completed:
                self._discard_waiter(fifo)

    def wait(self, timeout: float | None = None) -> None:
        if timeout is None:
            self.arrive()
            return
        original = self.timeout
        self.timeout = float(timeout)
        try:
            self.arrive()
        finally:
            self.timeout = original

    def cleanup(self) -> None:
        shutil.rmtree(self.path, ignore_errors=True)


class LocalBarrier:
    """In-process (thread) barrier variant with the same ``arrive()`` API."""

    def __init__(
        self,
        name: str,
        parties: int,
        *,
        timeout: float | None = 10.0,
    ) -> None:
        if int(parties) < 1:
            raise ValueError("LocalBarrier parties must be >= 1")
        self.name = str(name)
        self.parties = int(parties)
        self.timeout = timeout
        self._barrier = threading.Barrier(self.parties)

    def _raise(self) -> None:
        raise BarrierTimeout(f"local barrier {self.name!r} timed out/broke")

    def arrive(self) -> None:
        try:
            self._barrier.wait(timeout=self.timeout)
        except threading.BrokenBarrierError:
            self._raise()

    def wait(self, timeout: float | None = None) -> None:
        try:
            self._barrier.wait(
                timeout=self.timeout if timeout is None else timeout
            )
        except threading.BrokenBarrierError:
            self._raise()

    def reset(self) -> None:
        self._barrier.reset()

    @property
    def broken(self) -> bool:
        return self._barrier.broken


# ---------------------------------------------------------------------------
# RecordedCommand
# ---------------------------------------------------------------------------

HOSTILE_ENV_KEYS = frozenset(
    {
        "BASH_ENV",
        "BASHOPTS",
        "CDPATH",
        "ENV",
        "GLOBIGNORE",
        "IFS",
        "LD_AUDIT",
        "LD_DEBUG",
        "LD_LIBRARY_PATH",
        "LD_PRELOAD",
        "PYTHONHOME",
        "PYTHONINSPECT",
        "PYTHONPATH",
        "PYTHONSTARTUP",
        "PYTHONWARNINGS",
        "SHELLOPTS",
    }
)
HOSTILE_ENV_PREFIXES = ("SBATCH_", "SLURM_")
SHELL_NAMES = frozenset(
    {"sh", "bash", "dash", "zsh", "ksh", "mksh", "fish", "csh", "tcsh"}
)
PROHIBITED_SBATCH_FLAGS = frozenset(
    {
        "--wrap",
        "--export",
        "--get-user-env",
        "--array",
        "--dependency",
        "--reservation",
        "--licenses",
        "--license",
        "--plugin",
        "--hetjob",
        "--bb",
    }
)
_SHELL_META = (";", "&&", "||", "|", "$(", "`", "\n", "\r")


@dataclasses.dataclass(frozen=True)
class RecordedCommand:
    """One recorded executable/transport invocation.

    ``command`` is the base command name (e.g. ``sbatch``, ``INSPECT``, or a
    PTY process basename).  ``argv`` is the exact argv tuple.  ``env``,
    ``stdin`` and ``cwd`` capture the invocation environment exactly.
    """

    command: str
    argv: tuple[str, ...]
    env: Mapping[str, str]
    stdin: str
    cwd: str
    started_at: float
    exit_code: int | None = None
    stdout: str = ""
    stderr: str = ""
    raw: Mapping[str, Any] = dataclasses.field(
        default_factory=dict, repr=False, compare=False
    )

    @classmethod
    def from_log_entry(cls, entry: Mapping[str, Any]) -> "RecordedCommand":
        argv_raw = entry.get("argv") or ()
        env_raw = entry.get("env") or {}
        if not isinstance(env_raw, Mapping):
            env_raw = {}
        exit_code = entry.get("exit_code")
        return cls(
            command=str(entry.get("command", "")),
            argv=tuple(str(item) for item in argv_raw),
            env={str(key): str(value) for key, value in env_raw.items()},
            stdin=entry["stdin"] if isinstance(entry.get("stdin"), str) else "",
            cwd=str(entry.get("cwd") or ""),
            started_at=float(
                entry.get("started_at", entry.get("ts", 0.0)) or 0.0
            ),
            exit_code=exit_code if isinstance(exit_code, int) else None,
            stdout=str(entry.get("stdout", "") or ""),
            stderr=str(entry.get("stderr", "") or ""),
            raw=dict(entry),
        )

    # -- option helpers -----------------------------------------------------

    def has_flag(self, flag: str) -> bool:
        return any(
            token == flag or token.startswith(flag + "=") for token in self.argv
        )

    def option_values(self, flag: str) -> list[str]:
        values: list[str] = []
        prefix = flag + "="
        tokens = list(self.argv)
        for index, token in enumerate(tokens):
            if token == flag and index + 1 < len(tokens):
                values.append(tokens[index + 1])
            elif token.startswith(prefix):
                values.append(token[len(prefix) :])
        return values

    @property
    def test_only(self) -> bool:
        if "test_only" in self.raw:
            return bool(self.raw["test_only"])
        return self.has_flag("--test-only")

    # -- assertions ---------------------------------------------------------

    def assert_no_host_shell(self) -> "RecordedCommand":
        if not self.argv:
            raise AssertionError("recorded command has empty argv")
        base = os.path.basename(self.argv[0])
        if base in SHELL_NAMES:
            raise AssertionError(
                f"host shell invocation is forbidden: {self.argv!r}"
            )
        for index, token in enumerate(self.argv):
            if token.startswith("/bin/sh") or token.startswith("/bin/bash"):
                raise AssertionError(
                    f"host shell path is forbidden: {self.argv!r}"
                )
            if token in ("-c", "-lc", "-ec") and index > 0:
                if any(
                    os.path.basename(item) in SHELL_NAMES
                    for item in self.argv[:index]
                ):
                    raise AssertionError(
                        f"shell -c payload is forbidden: {self.argv!r}"
                    )
        return self

    def assert_no_shell_interpolation(self) -> "RecordedCommand":
        for token in self.argv[1:]:
            if token.startswith("--") and "=" in token:
                continue
            for marker in _SHELL_META:
                if marker in token:
                    raise AssertionError(
                        f"shell metacharacter {marker!r} in argv token "
                        f"{token!r} of {self.argv!r}"
                    )
        return self

    def assert_no_wrap_or_script(
        self,
        *,
        allowed_scripts: Iterable[str] = (),
        allowed_paths: Iterable[str] = (),
    ) -> "RecordedCommand":
        allowed = {str(item) for item in allowed_scripts}
        allowed_paths = {str(item) for item in allowed_paths}
        for token in list(self.argv[1:]):
            if token == "--wrap" or token.startswith("--wrap="):
                raise AssertionError(
                    f"arbitrary --wrap script is forbidden: {self.argv!r}"
                )
            if token.startswith("-") or token == "--":
                continue
            if token in allowed or token in allowed_paths:
                continue
            if token.endswith((".sh", ".py", ".bash")) or "/" in token:
                raise AssertionError(
                    f"unexpected script/executable path {token!r} in "
                    f"{self.argv!r}"
                )
        return self

    def hostile_env(
        self,
        *,
        allowed: Iterable[str] = (),
        allow_prefixes: Iterable[str] = (),
    ) -> list[str]:
        allowed_set = {str(item) for item in allowed}
        prefixes = tuple(str(item) for item in allow_prefixes)
        bad: list[str] = []
        for key in self.env:
            if key in allowed_set:
                continue
            if key in HOSTILE_ENV_KEYS:
                bad.append(key)
                continue
            if key.startswith(HOSTILE_ENV_PREFIXES) and not (
                prefixes and key.startswith(prefixes)
            ):
                bad.append(key)
        return sorted(set(bad))

    def assert_clean_env(
        self,
        *,
        allowed: Iterable[str] = (),
        allow_prefixes: Iterable[str] = (),
    ) -> "RecordedCommand":
        bad = self.hostile_env(allowed=allowed, allow_prefixes=allow_prefixes)
        if bad:
            raise AssertionError(
                f"hostile environment variables in {self.command!r}: {bad}"
            )
        return self

    def assert_env_allowlist(
        self,
        allowed: Iterable[str],
        *,
        allow_prefixes: Iterable[str] = (),
    ) -> "RecordedCommand":
        allowed_set = {str(item) for item in allowed}
        prefixes = tuple(str(item) for item in allow_prefixes)
        unexpected = sorted(
            key
            for key in self.env
            if key not in allowed_set
            and not (prefixes and key.startswith(prefixes))
        )
        if unexpected:
            raise AssertionError(
                f"environment keys outside allowlist in {self.command!r}: "
                f"{unexpected}"
            )
        return self

    def injected_flags(
        self, forbidden: Iterable[str] | None = None
    ) -> list[str]:
        forbidden_set = (
            set(PROHIBITED_SBATCH_FLAGS)
            if forbidden is None
            else {str(item) for item in forbidden}
        )
        return [
            token.split("=", 1)[0]
            for token in self.argv[1:]
            if token.startswith("-")
            and token.split("=", 1)[0] in forbidden_set
        ]

    def assert_no_injected_flags(
        self, forbidden: Iterable[str] | None = None
    ) -> "RecordedCommand":
        found = self.injected_flags(forbidden)
        if found:
            raise AssertionError(
                f"prohibited/injected flags in {self.argv!r}: "
                f"{sorted(set(found))}"
            )
        return self

    def assert_managed_clean(
        self,
        *,
        allowed_env: Iterable[str] = (),
        allow_env_prefixes: Iterable[str] = (),
        allowed_scripts: Iterable[str] = (),
    ) -> "RecordedCommand":
        self.assert_no_host_shell()
        self.assert_no_shell_interpolation()
        self.assert_no_injected_flags()
        self.assert_no_wrap_or_script(allowed_scripts=allowed_scripts)
        self.assert_clean_env(
            allowed=allowed_env, allow_prefixes=allow_env_prefixes
        )
        return self


# ---------------------------------------------------------------------------
# NodeSpec
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class NodeSpec:
    """Node shape/state description for ``FakeSlurm.add_partition``."""

    name: str
    cpus: int | None = None
    gpus: int = 0
    memory_mib: int | None = None
    state: str = "idle"
    gpu_type: str | None = None
    features: tuple[str, ...] = ()
    sockets: int | None = None
    cores_per_socket: int | None = None
    threads_per_core: int | None = None
    alloc_cpus: int | None = None
    alloc_memory_mib: int | None = None
    alloc_gpus: int | None = None
    reason: str | None = None
    gres: str | None = None
    extra: Mapping[str, Any] = dataclasses.field(default_factory=dict)

    def effective_cpus(self) -> int:
        if self.cpus is not None:
            return int(self.cpus)
        if (
            self.sockets is not None
            and self.cores_per_socket is not None
            and self.threads_per_core is not None
        ):
            return (
                int(self.sockets)
                * int(self.cores_per_socket)
                * int(self.threads_per_core)
            )
        if self.sockets is not None and self.cores_per_socket is not None:
            return int(self.sockets) * int(self.cores_per_socket)
        return 1

    def to_dict(self) -> dict[str, Any]:
        data = dataclasses.asdict(self)
        data["features"] = list(self.features)
        data["extra"] = dict(self.extra)
        data["cpus"] = self.effective_cpus()
        return data


# ---------------------------------------------------------------------------
# RecordingSlurmHelper
# ---------------------------------------------------------------------------

_DEFAULT_CAPABILITIES = (
    "INSPECT",
    "TEST_ONLY",
    "SUBMIT",
    "OBSERVE",
    "CANCEL",
    "ATTACH",
    "DETACH",
)

_HELPER_SCRIPT = r'''#!/usr/bin/env python3
# Auto-generated fake computeMCP Slurm operations helper for tests only.
import base64
import json
import os
import sys
import time
import uuid

try:
    import fcntl
except ImportError:
    fcntl = None

ROOT = __ROOT__
PROTOCOL = __PROTOCOL__
CAPABILITIES = __CAPABILITIES__


def _next_seq():
    path = os.path.join(ROOT, "call-seq")
    os.makedirs(ROOT, exist_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    except OSError:
        return 0
    try:
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
            except OSError:
                pass
        raw = os.read(fd, 64) if os.fstat(fd).st_size else b""
        try:
            value = int(raw.decode("ascii").strip() or "0")
        except ValueError:
            value = 0
        os.lseek(fd, 0, os.SEEK_SET)
        os.ftruncate(fd, 0)
        os.write(fd, str(value + 1).encode("ascii"))
        return value
    finally:
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(fd)


def _atomic_write(path, data):
    tmp = path + ".tmp." + uuid.uuid4().hex
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def _read_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def _parser_for(op, request):
    if not isinstance(request, dict):
        return "computemcp-slurm-ops-parser-v8"
    if op == "INSPECT":
        return {
            "partitions": "sinfo-delimited-v2",
            "discover_partitions": "sinfo-delimited-v2",
            "nodes": "nodes-delimited-v1",
            "jobs": "squeue-delimited-v4",
            "diagnose": "squeue-delimited-v4",
            "accounting": "sacct-delimited-v4",
            "own_associations": "sacctmgr-delimited-v1",
        }.get(request.get("kind"), "computemcp-slurm-ops-parser-v8")
    if op in ("TEST_ONLY", "SUBMIT"):
        return "sbatch-delimited-v1"
    if op == "OBSERVE":
        return "squeue-binding-v4"
    if op == "CANCEL":
        return "scancel-v1"
    if op == "ATTACH":
        return "computemcp-provision-attach-v1"
    if op == "DETACH":
        return "computemcp-provision-detach-v1"
    return "computemcp-slurm-ops-parser-v8"


def _base(request_id, op, request=None):
    return {
        "protocol": 1,
        "request_id": request_id,
        "op": op,
        "status": "ok",
        "code": "",
        "records": [],
        "observed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "parser_version": _parser_for(op, request),
        "remote_cost": 0,
    }


def main():
    started = time.time()
    argv = list(sys.argv)
    env = dict(os.environ)
    cwd = os.getcwd()
    raw_stdin = sys.stdin.buffer.read() if sys.stdin is not None else b""
    stdin_text = raw_stdin.decode("utf-8", "replace")
    seq = _next_seq()
    call_id = uuid.uuid4().hex
    calls_dir = os.path.join(ROOT, "calls")
    os.makedirs(calls_dir, exist_ok=True)
    call_path = os.path.join(calls_dir, call_id + ".json")
    invocation = {
        "command": os.path.basename(argv[0]) if argv else "helper",
        "argv": argv,
        "env": env,
        "stdin": stdin_text,
        "cwd": cwd,
        "started_at": started,
        "exit_code": None,
        "stdout": "",
        "stderr": "",
    }
    parsed_ok = True
    try:
        request = json.loads(stdin_text) if stdin_text.strip() else None
    except Exception:
        parsed_ok = False
        request = {"_malformed": True, "raw": stdin_text}
    if not isinstance(request, dict):
        parsed_ok = False
        request = {"_malformed": True, "raw": stdin_text}
    violations = []
    _atomic_write(call_path, {
        "seq": seq,
        "invocation": invocation,
        "request": request,
        "violations": violations,
    })

    op = request.get("op") if parsed_ok else None
    request_id = request.get("request_id") if parsed_ok else None
    config = _read_json(os.path.join(ROOT, "config.json"), {})
    protocol = int(config.get("protocol", PROTOCOL))
    capabilities = list(config.get("capabilities", CAPABILITIES))
    results = _read_json(os.path.join(ROOT, "results.json"), {})
    result = results.get(str(op), {}) if op else {}
    if not isinstance(result, dict):
        result = {}
    status = result.get("status", "ok")
    code = result.get("code", "")
    exit_code = result.get("exit_code")
    delay = result.get("delay")
    payload_b64 = result.get("payload_b64")
    payload = base64.b64decode(payload_b64) if isinstance(payload_b64, str) and payload_b64 else b""

    response = _base(request_id, op, request)
    executed_submission = False
    raw_output = None
    process_exit = 0
    typed = ("INSPECT", "TEST_ONLY", "SUBMIT", "OBSERVE", "CANCEL", "ATTACH", "DETACH")
    supported = parsed_ok and protocol >= 3 and op in capabilities and op in typed
    if not parsed_ok:
        response["status"] = "rejected"
        response["code"] = "invalid_request"
    elif not supported:
        response["status"] = "unsupported"
        response["code"] = "unsupported_capability"
    elif op == "TEST_ONLY":
        argv_list = request.get("sbatch_argv")
        argv_list = list(argv_list) if isinstance(argv_list, (list, tuple)) else []
        if "--test-only" not in argv_list:
            response["status"] = "rejected"
            response["code"] = "missing_test_only"
            violations.append({"op": "TEST_ONLY", "code": "missing_test_only"})
        else:
            response["status"] = status
            response["code"] = code
            response["records"] = list(result.get("records", []))
            for key in (
                "observed_at",
                "parser_version",
                "remote_cost",
                "sacct_field_variant",
            ):
                if key in result:
                    response[key] = result[key]
    else:
        response["status"] = status
        response["code"] = code
        response["records"] = list(result.get("records", []))
        for key in (
            "observed_at",
            "parser_version",
            "remote_cost",
            "sacct_field_variant",
        ):
            if key in result:
                response[key] = result[key]
        if op == "SUBMIT":
            executed_submission = status in ("ok", "", "accepted")

    if supported and status == "timeout":
        response["status"] = "timeout"
        if isinstance(delay, (int, float)) and delay > 0:
            time.sleep(float(delay))
            process_exit = int(exit_code) if isinstance(exit_code, int) else 124
    elif supported and status in ("malformed", "truncated") and not payload:
        text = json.dumps(response, sort_keys=True).encode("utf-8")
        raw_output = (b'{"status": "ok", ' if status == "malformed"
                      else text[: max(1, len(text) // 2)])
    elif supported and payload:
        raw_output = payload

    raw_bytes = raw_output if raw_output is not None else json.dumps(response, sort_keys=True).encode("utf-8")
    if isinstance(exit_code, int) and status != "timeout":
        process_exit = exit_code
    try:
        sys.stdout.buffer.write(raw_bytes)
        sys.stdout.buffer.flush()
    except Exception:
        pass
    invocation["exit_code"] = process_exit
    invocation["stdout"] = raw_bytes.decode("utf-8", "replace")
    invocation["stderr"] = ""
    _atomic_write(call_path, {
        "seq": seq,
        "invocation": invocation,
        "request": request,
        "violations": violations,
        "response_status": response.get("status"),
        "response_code": response.get("code"),
        "executed_submission": executed_submission,
    })
    return process_exit


if __name__ == "__main__":
    sys.exit(main())
'''


def _parser_version_for(op, request):
    if not isinstance(request, Mapping):
        return "computemcp-slurm-ops-parser-v8"
    if op == "INSPECT":
        return {
            "partitions": "sinfo-delimited-v2",
            "discover_partitions": "sinfo-delimited-v2",
            "nodes": "nodes-delimited-v1",
            "jobs": "squeue-delimited-v4",
            "diagnose": "squeue-delimited-v4",
            "accounting": "sacct-delimited-v4",
            "own_associations": "sacctmgr-delimited-v1",
        }.get(request.get("kind"), "computemcp-slurm-ops-parser-v8")
    if op in ("TEST_ONLY", "SUBMIT"):
        return "sbatch-delimited-v1"
    if op == "OBSERVE":
        return "squeue-binding-v4"
    if op == "CANCEL":
        return "scancel-v1"
    if op == "ATTACH":
        return "computemcp-provision-attach-v1"
    if op == "DETACH":
        return "computemcp-provision-detach-v1"
    return "computemcp-slurm-ops-parser-v8"


class RecordingSlurmHelper:
    """Fake typed Slurm operations helper (v3 protocol) with full recording.

    A standalone executable script is created at :attr:`script_path`; it reads
    one JSON request from stdin and emits one JSON response (or configured raw
    bytes).  ``protocol < 3`` models an old helper that reports ``unsupported``
    for every typed operation.  ``TEST_ONLY`` without an exact ``--test-only``
    argv token is rejected and recorded as a violation, and never increments the
    submission counter.
    """

    def __init__(
        self,
        *,
        protocol: int = 3,
        capabilities: Sequence[str] = _DEFAULT_CAPABILITIES,
        root: str | os.PathLike[str] | None = None,
        clock: FakeClock | None = None,
    ) -> None:
        self.protocol = int(protocol)
        self.capabilities = tuple(str(item) for item in capabilities)
        self.clock = clock or FakeClock()
        self._owns_root = root is None
        if root is None:
            self.root = Path(tempfile.mkdtemp(prefix="cm-recording-helper-"))
        else:
            self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.calls_dir = self.root / "calls"
        self.calls_dir.mkdir(parents=True, exist_ok=True)
        self.script_path = self.root / "computemcp-slurm-ops-fake.py"
        self._lock = threading.RLock()
        self._results: dict[str, dict[str, Any]] = {}
        self._write_script()
        self._write_config()
        self._write_results()
        self._finalizer = None
        if self._owns_root:
            import weakref

            self._finalizer = weakref.finalize(
                self, shutil.rmtree, str(self.root), True
            )

    # -- setup --------------------------------------------------------------

    def _write_script(self) -> None:
        text = (
            _HELPER_SCRIPT.replace("__ROOT__", repr(str(self.root)))
            .replace("__PROTOCOL__", repr(self.protocol))
            .replace("__CAPABILITIES__", repr(list(self.capabilities)))
        )
        self.script_path.write_text(text, encoding="utf-8")
        self.script_path.chmod(0o755)

    def _atomic_json(self, path: Path, data: Any) -> None:
        tmp = path.with_name(f".{path.name}.tmp.{uuid.uuid4().hex}")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(data, fh, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)

    def _write_config(self) -> None:
        self._atomic_json(
            self.root / "config.json",
            {
                "protocol": self.protocol,
                "capabilities": list(self.capabilities),
            },
        )

    def _write_results(self) -> None:
        self._atomic_json(self.root / "results.json", self._results)

    def set_protocol(
        self, protocol: int, capabilities: Sequence[str] | None = None
    ) -> None:
        with self._lock:
            self.protocol = int(protocol)
            if capabilities is not None:
                self.capabilities = tuple(str(item) for item in capabilities)
            self._write_config()

    def set_capabilities(self, capabilities: Sequence[str]) -> None:
        with self._lock:
            self.capabilities = tuple(str(item) for item in capabilities)
            self._write_config()

    # -- frozen API ---------------------------------------------------------

    def set_result(
        self,
        op: str,
        *,
        status: str = "ok",
        code: str = "",
        records: Sequence[Mapping[str, Any]] = (),
        payload: bytes | str = b"",
        delay: float | None = None,
        exit_code: int | None = None,
        observed_at: str | None = None,
        parser_version: str | None = None,
        remote_cost: int | None = None,
        sacct_field_variant: object = None,
    ) -> None:
        """Configure the response for ``op``.

        ``status``: ok / rejected / inconclusive / unavailable / unsupported
        (JSON), malformed / truncated (raw malformed bytes), timeout (executable
        sleeps ``delay`` then exits 124; in-process returns timeout JSON
        immediately).  Non-empty ``payload`` overrides output with raw bytes.
        """
        entry: dict[str, Any] = {
            "status": str(status),
            "code": str(code),
            "records": [dict(item) for item in records],
        }
        if payload:
            raw = (
                payload.encode("utf-8")
                if isinstance(payload, str)
                else bytes(payload)
            )
            entry["payload_b64"] = base64.b64encode(raw).decode("ascii")
        if delay is not None:
            entry["delay"] = float(delay)
        if exit_code is not None:
            entry["exit_code"] = int(exit_code)
        if observed_at is not None:
            entry["observed_at"] = str(observed_at)
        if parser_version is not None:
            entry["parser_version"] = str(parser_version)
        if remote_cost is not None:
            entry["remote_cost"] = int(remote_cost)
        if sacct_field_variant is not None:
            entry["sacct_field_variant"] = sacct_field_variant
        with self._lock:
            self._results[str(op)] = entry
            self._write_results()

    @property
    def requests(self) -> list[dict[str, Any]]:
        return [record["request"] for record in self._calls()]

    @property
    def invocations(self) -> list[RecordedCommand]:
        return [
            RecordedCommand.from_log_entry(record["invocation"])
            for record in self._calls()
        ]

    # -- introspection ------------------------------------------------------

    def _calls(self) -> list[dict[str, Any]]:
        records = []
        try:
            paths = sorted(self.calls_dir.glob("*.json"))
        except OSError:
            return []
        for path in paths:
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if isinstance(data, dict):
                records.append(data)
        records.sort(
            key=lambda item: (
                item.get("seq", 0),
                item.get("invocation", {}).get("started_at", 0.0),
            )
        )
        return records

    @property
    def responses(self) -> list[dict[str, Any]]:
        return [
            dict(record)
            for record in self._calls()
            if "response_status" in record or "response_code" in record
        ]

    @property
    def violations(self) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        for record in self._calls():
            found.extend(
                dict(item)
                for item in record.get("violations", [])
                if isinstance(item, dict)
            )
        return found

    @property
    def test_only_calls(self) -> int:
        return sum(
            1
            for req in self.requests
            if isinstance(req, dict) and req.get("op") == "TEST_ONLY"
        )

    @property
    def test_only_requests(self) -> int:
        return self.test_only_calls

    @property
    def submission_requests(self) -> int:
        return sum(
            1
            for req in self.requests
            if isinstance(req, dict) and req.get("op") == "SUBMIT"
        )

    @property
    def submission_calls(self) -> int:
        return self.submission_requests

    @property
    def real_submissions(self) -> int:
        return sum(
            1 for record in self._calls() if record.get("executed_submission")
        )

    @property
    def test_only_without_flag(self) -> int:
        return sum(
            1
            for item in self.violations
            if item.get("code") == "missing_test_only"
        )

    # -- invocation helpers -------------------------------------------------

    def clean_env(
        self, *, extra: Mapping[str, str] | None = None
    ) -> dict[str, str]:
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "LANG": "C",
        }
        if extra:
            env.update({str(k): str(v) for k, v in extra.items()})
        return env

    def _request_bytes(
        self, request: Mapping[str, Any] | str | bytes
    ) -> bytes:
        if isinstance(request, bytes):
            return request
        if isinstance(request, str):
            return request.encode("utf-8")
        return json.dumps(request, sort_keys=True).encode("utf-8")

    def run(
        self,
        request: Mapping[str, Any] | str | bytes,
        *,
        env: Mapping[str, str] | None = None,
        cwd: str | os.PathLike[str] | None = None,
        argv: Sequence[str] | None = None,
        timeout: float = 30.0,
        text: bool = False,
    ) -> subprocess.CompletedProcess:
        """Run the fake helper executable; default returns bytes output."""
        stdin_bytes = self._request_bytes(request)
        run_argv = (
            [str(item) for item in argv]
            if argv is not None
            else [str(self.script_path)]
        )
        run_env = (
            self.clean_env()
            if env is None
            else {str(k): str(v) for k, v in env.items()}
        )
        return subprocess.run(
            run_argv,
            input=stdin_bytes,
            env=run_env,
            capture_output=True,
            cwd=None if cwd is None else str(cwd),
            timeout=timeout,
            text=text,
        )

    def run_text(
        self,
        request: Mapping[str, Any] | str | bytes,
        **kwargs: Any,
    ) -> subprocess.CompletedProcess:
        kwargs["text"] = True
        return self.run(request, **kwargs)

    def _next_seq(self) -> int:
        path = self.root / "call-seq"
        fd = None
        try:
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
            if fcntl is not None:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_EX)
            raw = os.read(fd, 64) if os.fstat(fd).st_size else b""
            try:
                value = int(raw.decode("ascii").strip() or "0")
            except ValueError:
                value = 0
            os.lseek(fd, 0, os.SEEK_SET)
            os.ftruncate(fd, 0)
            os.write(fd, str(value + 1).encode("ascii"))
            return value
        except OSError:
            return 0
        finally:
            if fd is not None:
                with contextlib.suppress(OSError):
                    if fcntl is not None:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def _evaluate_in_process(
        self, request: Mapping[str, Any]
    ) -> tuple[bytes, dict[str, Any], list[dict[str, Any]], bool]:
        op = request.get("op")
        request_id = request.get("request_id")
        with self._lock:
            results = dict(self._results)
        result = results.get(str(op), {}) if isinstance(op, str) else {}
        if not isinstance(result, dict):
            result = {}
        response: dict[str, Any] = {
            "protocol": 1,
            "request_id": request_id,
            "op": op,
            "status": "ok",
            "code": "",
            "records": [],
            "observed_at": self.clock.iso(),
            "parser_version": _parser_version_for(op, request),
            "remote_cost": 0,
        }
        status = str(result.get("status", "ok"))
        code = str(result.get("code", ""))
        violations: list[dict[str, Any]] = []
        supported = (
            self.protocol >= 3
            and isinstance(op, str)
            and op in self.capabilities
            and op in _DEFAULT_CAPABILITIES
        )
        executed = False
        if not supported:
            response["status"] = "unsupported"
            response["code"] = "unsupported_capability"
        elif op == "TEST_ONLY":
            argv = request.get("sbatch_argv")
            argv_list = (
                list(argv) if isinstance(argv, (list, tuple)) else []
            )
            if "--test-only" not in argv_list:
                response["status"] = "rejected"
                response["code"] = "missing_test_only"
                violations.append(
                    {"op": "TEST_ONLY", "code": "missing_test_only"}
                )
            else:
                response["status"] = status
                response["code"] = code
                response["records"] = list(result.get("records", []))
                for key in (
                    "observed_at",
                    "parser_version",
                    "remote_cost",
                    "sacct_field_variant",
                ):
                    if key in result:
                        response[key] = result[key]
        else:
            response["status"] = status
            response["code"] = code
            response["records"] = list(result.get("records", []))
            for key in (
                "observed_at",
                "parser_version",
                "remote_cost",
                "sacct_field_variant",
            ):
                if key in result:
                    response[key] = result[key]
            if op == "SUBMIT":
                executed = status in ("ok", "", "accepted")
        payload_b64 = result.get("payload_b64")
        payload = (
            base64.b64decode(payload_b64)
            if isinstance(payload_b64, str) and payload_b64
            else b""
        )
        raw_output: bytes | None = None
        if supported and status == "timeout":
            response["status"] = "timeout"
        elif supported and status in ("malformed", "truncated") and not payload:
            text = json.dumps(response, sort_keys=True).encode("utf-8")
            raw_output = (
                b'{"status": "ok", '
                if status == "malformed"
                else text[: max(1, len(text) // 2)]
            )
        elif supported and payload:
            raw_output = payload
        if raw_output is None:
            raw_output = json.dumps(response, sort_keys=True).encode("utf-8")
        return raw_output, response, violations, executed

    def handle(
        self,
        request: Mapping[str, Any] | str | bytes,
        *,
        argv: Sequence[str] | None = None,
        env: Mapping[str, str] | None = None,
        cwd: str | os.PathLike[str] | None = None,
        record: bool = True,
    ) -> bytes:
        """Handle one request in-process; returns raw response bytes."""
        raw_stdin = self._request_bytes(request)
        stdin_text = raw_stdin.decode("utf-8", "replace")
        parsed_ok = True
        try:
            parsed: Any = json.loads(stdin_text) if stdin_text.strip() else None
        except Exception:
            parsed_ok = False
            parsed = {"_malformed": True, "raw": stdin_text}
        if not isinstance(parsed, dict):
            parsed_ok = False
            parsed = {"_malformed": True, "raw": stdin_text}
        run_argv = (
            [str(item) for item in argv]
            if argv is not None
            else [str(self.script_path)]
        )
        run_env = (
            self.clean_env()
            if env is None
            else {str(k): str(v) for k, v in env.items()}
        )
        invocation = {
            "command": (
                os.path.basename(run_argv[0]) if run_argv else "helper"
            ),
            "argv": run_argv,
            "env": run_env,
            "stdin": stdin_text,
            "cwd": str(cwd) if cwd is not None else os.getcwd(),
            "started_at": self.clock.now(),
            "exit_code": 0,
            "stdout": "",
            "stderr": "",
        }
        if not parsed_ok:
            response = {
                "protocol": 1,
                "request_id": None,
                "op": None,
                "status": "rejected",
                "code": "invalid_request",
                "records": [],
                "observed_at": self.clock.iso(),
                "parser_version": "fake-1",
                "remote_cost": 0,
            }
            raw = json.dumps(response, sort_keys=True).encode("utf-8")
            violations: list[dict[str, Any]] = []
            executed = False
        else:
            raw, response, violations, executed = self._evaluate_in_process(
                parsed
            )
        invocation["stdout"] = raw.decode("utf-8", "replace")
        if record:
            call_id = uuid.uuid4().hex
            seq = self._next_seq()
            self.calls_dir.mkdir(parents=True, exist_ok=True)
            self._atomic_json(
                self.calls_dir / f"{call_id}.json",
                {
                    "seq": seq,
                    "invocation": invocation,
                    "request": parsed,
                    "violations": violations,
                    "response_status": response.get("status"),
                    "response_code": response.get("code"),
                    "executed_submission": executed,
                },
            )
        return raw

    def handle_json(
        self, request: Mapping[str, Any] | str | bytes, **kwargs: Any
    ) -> dict[str, Any]:
        raw = self.handle(request, **kwargs)
        return json.loads(raw.decode("utf-8"))

    def cleanup(self) -> None:
        if self._finalizer is not None:
            self._finalizer()
            self._finalizer = None
        elif self._owns_root:
            shutil.rmtree(self.root, ignore_errors=True)

    def __enter__(self) -> "RecordingSlurmHelper":
        return self

    def __exit__(self, *exc: object) -> None:
        self.cleanup()


# ---------------------------------------------------------------------------
# Mux / direct / PTY transport harness
# ---------------------------------------------------------------------------

_TYPED_OPS = (
    "INSPECT",
    "TEST_ONLY",
    "SUBMIT",
    "OBSERVE",
    "CANCEL",
    "ATTACH",
    "DETACH",
)
_MIN_MUX_PROTOCOL = 3


class SessionLimitExceeded(RuntimeError):
    """A second SSH session was attempted beyond ``MaxSessions``."""


class RouteNotOpenError(RuntimeError):
    """An operation required an open route connection."""


class ConnectionClosedError(RuntimeError):
    """A session/stream was used after close or disconnect."""


class UnsupportedProtocolError(RuntimeError):
    """A mux protocol version below the supported minimum was requested."""


class DuplicateFrameError(RuntimeError):
    """The same mux frame was delivered twice."""


class HarnessTimeoutError(TimeoutError):
    """A harness operation hit its deadline (deadlock/starvation probe)."""


class HarnessViolationError(AssertionError):
    """The harness recorded one or more transport invariant violations."""


@dataclasses.dataclass
class MuxFrame:
    kind: str
    request_id: str | None
    seq: int
    payload: bytes

    def key(self) -> tuple[str, str | None, int]:
        return (self.kind, self.request_id, self.seq)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "request_id": self.request_id,
            "seq": self.seq,
            "payload": self.payload.decode("utf-8", "replace"),
        }


class _HarnessSession:
    """Common session accounting, command recording and typed requests."""

    transport = "mux"

    def __init__(
        self,
        harness: "MuxTestHarness",
        route: "RouteConnection",
        session_id: int,
    ) -> None:
        self.harness = harness
        self.route = route
        self.session_id = session_id
        self.is_open = True
        self.streams: list[MuxStream] = []
        self.processes: list[PtyProcess] = []
        self.negotiated_protocol: int | None = None
        self.capabilities: frozenset[str] = frozenset()
        self._request_counter = 0
        self._frames: list[MuxFrame] = []
        self._seen_frames: set[tuple[str, str | None, int]] = set()
        self._seq = 0
        self._recv_queue: deque[MuxFrame] = deque()
        self._typed_request_ids: set[str] = set()

    def _require_open(self) -> None:
        if not self.is_open or not self.route.is_open:
            raise ConnectionClosedError(
                f"session {self.session_id} is closed or disconnected"
            )

    def _next_request_id(self) -> str:
        self._request_counter += 1
        return f"req-{self.session_id}-{self._request_counter}"

    def _record_command(
        self,
        command: str,
        argv: Sequence[str],
        *,
        stdin: str = "",
        stdout: str = "",
        exit_code: int | None = 0,
        extra: Mapping[str, Any] | None = None,
    ) -> RecordedCommand:
        raw: dict[str, Any] = {
            "command": command,
            "argv": list(argv),
            "route": self.route.name,
            "session_id": self.session_id,
            "transport": self.transport,
        }
        if extra:
            raw.update(extra)
        recorded = RecordedCommand(
            command=command,
            argv=tuple(str(item) for item in argv),
            env=(
                dict(self.harness.helper.clean_env())
                if self.transport == "direct"
                else {}
            ),
            stdin=stdin,
            cwd=str(self.harness.root),
            started_at=self.harness.clock.now(),
            exit_code=exit_code,
            stdout=stdout,
            stderr="",
            raw=raw,
        )
        self.harness._record_command(recorded)
        return recorded

    def _check_fault(self, op: str) -> None:
        fault = self.harness._consume_fault(op)
        if fault == "deadlock":
            self.harness._violation(
                "deadlock", session=self.session_id, op=op
            )
            self.harness.deadlock_detected = True
            raise HarnessTimeoutError(f"injected deadlock waiting for {op}")
        if fault == "starvation":
            self.harness._violation(
                "starvation", session=self.session_id, op=op
            )
            self.harness.starvation_detected = True
            raise HarnessTimeoutError(
                f"injected starvation waiting for {op}"
            )
        if fault == "duplicate_frame":
            self.harness._violation(
                "duplicate_frame", session=self.session_id, op=op
            )
            self.harness.duplicate_frames_detected = True
            raise DuplicateFrameError(
                f"injected duplicate frame while handling {op}"
            )

    def _unsupported_response(
        self, op: str, request_id: str, code: str
    ) -> dict[str, Any]:
        return {
            "protocol": 1,
            "request_id": request_id,
            "op": op,
            "status": "unsupported",
            "code": code,
            "records": [],
            "observed_at": None,
            "parser_version": "fake-1",
            "remote_cost": 0,
        }

    async def request(
        self,
        op: str,
        payload: Mapping[str, Any] | None = None,
        *,
        request_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        self._require_open()
        op_name = str(op).upper()
        self._check_fault(op_name)
        req = dict(payload or {})
        req["op"] = op_name
        req_id = request_id or req.get("request_id") or self._next_request_id()
        req["request_id"] = req_id
        stdin = json.dumps(req, sort_keys=True)
        if op_name not in _TYPED_OPS:
            self.harness._violation(
                "unknown_op", session=self.session_id, op=op_name
            )
            response = self._unsupported_response(
                op_name, req_id, "unsupported_operation"
            )
        elif self._request_unsupported(op_name):
            response = self._unsupported_response(
                op_name, req_id, self._unsupported_code()
            )
        else:
            if op_name in _TYPED_OPS:
                if req_id in self._typed_request_ids:
                    self.harness._violation(
                        "duplicate_frame",
                        session=self.session_id,
                        detail=f"duplicate request_id {req_id}",
                    )
                    self.harness.duplicate_frames_detected = True
                    raise DuplicateFrameError(f"duplicate request_id {req_id}")
                self._typed_request_ids.add(req_id)
            raw = self.harness.helper.handle(req, cwd=self.harness.root)
            response = json.loads(raw.decode("utf-8"))
            if response.get("code") == "missing_test_only":
                self.harness._violation(
                    "test_only_missing_flag",
                    session=self.session_id,
                    request_id=req_id,
                )
            if response.get("status") == "timeout":
                self.harness._violation(
                    "deadlock",
                    session=self.session_id,
                    op=op_name,
                    detail="helper timeout",
                )
                self.harness.deadlock_detected = True
                raise HarnessTimeoutError(f"{op_name} timed out")
        if self.transport == "direct":
            argv = (str(self.harness.helper.script_path), op_name, req_id)
        else:
            argv = ("computemcp-mux.py", op_name, req_id)
        self._record_command(
            op_name,
            argv,
            stdin=stdin,
            stdout=json.dumps(response, sort_keys=True),
            exit_code=0,
            extra={"status": response.get("status")},
        )
        return response

    def _request_unsupported(self, op: str) -> bool:
        if self.transport == "direct":
            return (
                self.harness.helper.protocol < 3
                or op not in self.harness.helper.capabilities
            )
        return (self.negotiated_protocol or 0) < 3

    def _unsupported_code(self) -> str:
        return (
            "unsupported_protocol"
            if self.transport == "mux"
            else "unsupported_capability"
        )

    # -- typed operation conveniences --------------------------------------

    async def inspect(
        self,
        kind: str = "partitions",
        *,
        filters: Mapping[str, Any] | None = None,
        request_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        return await self.request(
            "INSPECT",
            {
                "kind": kind,
                "filters": dict(filters or {}),
                "timeout_s": 10,
                "max_output_bytes": 262144,
            },
            request_id=request_id,
            timeout=timeout,
        )

    async def test_only(
        self,
        sbatch_argv: Sequence[str],
        *,
        sbatch_script: bytes | str = b"",
        constraints: Mapping[str, Any] | None = None,
        plan_digest: str = "plan-digest",
        renderer_revision: str = "computemcp-slurm-renderer-v3",
        request_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        script = (
            sbatch_script.decode("utf-8", "replace")
            if isinstance(sbatch_script, bytes)
            else str(sbatch_script)
        )
        return await self.request(
            "TEST_ONLY",
            {
                "plan_digest": plan_digest,
                "renderer_revision": renderer_revision,
                "sbatch_argv": [str(item) for item in sbatch_argv],
                "sbatch_script": script,
                "constraints": dict(constraints or {}),
            },
            request_id=request_id,
            timeout=timeout,
        )

    async def submit(
        self,
        *,
        plan_digest: str | None = None,
        managed_job_id: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return await self.request(
            "SUBMIT",
            {
                "plan_digest": plan_digest,
                "managed_job_id": managed_job_id,
            },
            request_id=request_id,
        )

    async def observe(
        self,
        *,
        managed_job_id: str | None = None,
        scheduler_id: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return await self.request(
            "OBSERVE",
            {
                "managed_job_id": managed_job_id,
                "scheduler_id": scheduler_id,
            },
            request_id=request_id,
        )

    async def cancel(
        self,
        *,
        managed_job_id: str | None = None,
        scheduler_id: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return await self.request(
            "CANCEL",
            {
                "managed_job_id": managed_job_id,
                "scheduler_id": scheduler_id,
            },
            request_id=request_id,
        )

    # -- frames / streams (mux only) ---------------------------------------

    def send_frame(
        self,
        kind: str,
        payload: bytes | str = b"",
        *,
        request_id: str | None = None,
        seq: int | None = None,
        raise_on_duplicate: bool = True,
    ) -> MuxFrame:
        if self.transport != "mux":
            raise NotImplementedError("streams/frames require mux transport")
        self._require_open()
        data = (
            payload.encode("utf-8")
            if isinstance(payload, str)
            else bytes(payload)
        )
        frame = MuxFrame(
            kind=str(kind),
            request_id=request_id,
            seq=int(seq if seq is not None else self._seq),
            payload=data,
        )
        self._seq = max(self._seq, frame.seq + 1)
        key = frame.key()
        if key in self._seen_frames:
            self.harness._violation(
                "duplicate_frame",
                session=self.session_id,
                frame=frame.to_dict(),
            )
            self.harness.duplicate_frames_detected = True
            if raise_on_duplicate:
                raise DuplicateFrameError(
                    f"duplicate mux frame {kind} request={request_id} "
                    f"seq={frame.seq}"
                )
        self._seen_frames.add(key)
        self._frames.append(frame)
        self._recv_queue.append(frame)
        return frame

    def inject_duplicate_frame(
        self, frame: MuxFrame | Mapping[str, Any] | None = None
    ) -> MuxFrame:
        if self.transport != "mux":
            raise NotImplementedError("streams/frames require mux transport")
        self._require_open()
        if frame is None:
            if not self._frames:
                self.send_frame("PING", b"", request_id="probe")
            duplicate = dataclasses.replace(self._frames[-1])
        elif isinstance(frame, MuxFrame):
            duplicate = frame
        else:
            payload = frame.get("payload", b"")
            duplicate = MuxFrame(
                kind=str(frame.get("kind", "PING")),
                request_id=frame.get("request_id"),
                seq=int(frame.get("seq", 0)),
                payload=(
                    payload
                    if isinstance(payload, bytes)
                    else str(payload).encode("utf-8")
                ),
            )
        self.harness._violation(
            "duplicate_frame",
            session=self.session_id,
            frame=duplicate.to_dict(),
        )
        self.harness.duplicate_frames_detected = True
        self._recv_queue.append(duplicate)
        raise DuplicateFrameError(
            f"duplicate mux frame {duplicate.kind} seq={duplicate.seq}"
        )

    async def recv_frame(
        self, *, timeout: float | None = None
    ) -> MuxFrame:
        if self.transport != "mux":
            raise NotImplementedError("streams/frames require mux transport")
        self._require_open()
        if not self._recv_queue:
            if timeout is None:
                return MuxFrame("EOF", None, self._seq, b"")
            event = asyncio.Event()
            try:
                await asyncio.wait_for(event.wait(), timeout=timeout)
            except asyncio.TimeoutError as exc:
                self.harness._violation(
                    "starvation",
                    session=self.session_id,
                    detail="recv_frame timed out",
                )
                self.harness.starvation_detected = True
                raise HarnessTimeoutError("recv_frame timed out") from exc
        return self._recv_queue.popleft()

    def open_stream(
        self, *, kind: str = "relay", request_id: str | None = None
    ) -> "MuxStream":
        if self.transport != "mux":
            raise NotImplementedError("streams/frames require mux transport")
        self._require_open()
        stream = MuxStream(self, kind=kind, request_id=request_id)
        self.streams.append(stream)
        self.harness._streams_opened += 1
        return stream

    async def close(self) -> None:
        if not self.is_open:
            return
        self.is_open = False
        for stream in self.streams:
            if not stream.closed:
                self.harness._leaked_streams += 1
                self.harness._violation(
                    "leaked_stream",
                    session=self.session_id,
                    stream=stream.stream_id,
                )
                stream.closed = True
        for process in self.processes:
            if process.running:
                self.harness._leaked_processes += 1
                self.harness._violation(
                    "leaked_process",
                    session=self.session_id,
                    pid=process.pid,
                    argv=list(process.argv),
                )
                process.terminate()
        self.harness._release_session(self)


class MuxStream:
    """Typed/relay mux stream attached to a :class:`MuxSession`."""

    def __init__(
        self,
        session: _HarnessSession,
        *,
        kind: str,
        request_id: str | None,
    ) -> None:
        self.session = session
        self.stream_id = len(session.streams)
        self.kind = kind
        self.request_id = request_id or session._next_request_id()
        self.closed = False

    def _require_open(self) -> None:
        if (
            self.closed
            or not self.session.is_open
            or not self.session.route.is_open
        ):
            raise ConnectionClosedError(
                f"stream {self.stream_id} is closed"
            )

    def send(self, data: bytes | str) -> MuxFrame:
        self._require_open()
        payload = (
            data.encode("utf-8") if isinstance(data, str) else bytes(data)
        )
        return self.session.send_frame(
            "DATA", payload, request_id=self.request_id
        )

    def recv(self) -> bytes:
        self._require_open()
        if not self.session._recv_queue:
            return b""
        frame = self.session._recv_queue.popleft()
        if frame.request_id != self.request_id:
            self.session._recv_queue.appendleft(frame)
            return b""
        return frame.payload

    def close(self) -> None:
        if self.closed:
            return
        if self.session.is_open and self.session.route.is_open:
            self.session.send_frame(
                "EOF", b"", request_id=self.request_id
            )
        self.closed = True

    def reset(self) -> None:
        if not self.closed and self.session.is_open and self.session.route.is_open:
            self.session.send_frame(
                "RESET", b"", request_id=self.request_id
            )
        self.closed = True


class DirectSession(_HarnessSession):
    """Direct (non-mux) helper invocation channel over one SSH session."""

    transport = "direct"


class MuxSession(_HarnessSession):
    """Mux protocol session with negotiated version and typed operations."""

    transport = "mux"

    def __init__(
        self,
        harness: "MuxTestHarness",
        route: "RouteConnection",
        session_id: int,
        *,
        negotiated_protocol: int,
    ) -> None:
        super().__init__(harness, route, session_id)
        self.negotiated_protocol = negotiated_protocol
        self.capabilities = (
            frozenset(harness.helper.capabilities)
            if negotiated_protocol >= 3 and harness.helper.protocol >= 3
            else frozenset()
        )

    async def disconnect(self) -> None:
        await self.harness.disconnect(self.route.name)

    async def __aenter__(self) -> "MuxSession":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


class PtyProcess:
    """Logical process attached to a PTY session (leak tracking)."""

    _next_pid = 40000

    def __init__(
        self,
        session: "PtySession",
        argv: Sequence[str],
        *,
        pid: int | None = None,
    ) -> None:
        if pid is None:
            PtyProcess._next_pid += 1
            pid = PtyProcess._next_pid
        self.session = session
        self.pid = int(pid)
        self.argv = tuple(str(item) for item in argv)
        self.running = True
        self.terminated = False

    def terminate(self) -> None:
        if self.running:
            self.running = False
            self.terminated = True

    def kill(self) -> None:
        self.terminate()

    async def wait(self) -> int:
        self.running = False
        return 0


class PtySession(_HarnessSession):
    """Live in-process PTY channel with echo/output buffering/processes."""

    transport = "pty"

    def __init__(
        self,
        harness: "MuxTestHarness",
        route: "RouteConnection",
        session_id: int,
        *,
        echo: bool = True,
    ) -> None:
        super().__init__(harness, route, session_id)
        self.echo = bool(echo)
        self.buffer = bytearray()
        self.window = (24, 80)
        self.writes: list[bytes] = []
        self.resizes: list[tuple[int, int]] = []

    async def write(self, data: str | bytes) -> None:
        self._require_open()
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        self.writes.append(raw)
        if self.echo:
            self.buffer.extend(raw)

    async def read(self, *, timeout: float | None = None) -> bytes:
        self._require_open()
        if not self.buffer:
            if timeout is None:
                return b""
            event = asyncio.Event()
            try:
                await asyncio.wait_for(event.wait(), timeout=timeout)
            except asyncio.TimeoutError as exc:
                self.harness._violation(
                    "starvation",
                    session=self.session_id,
                    detail="pty read timed out",
                )
                self.harness.starvation_detected = True
                raise HarnessTimeoutError("pty read timed out") from exc
        data = bytes(self.buffer)
        self.buffer.clear()
        return data

    async def resize(self, rows: int, cols: int) -> None:
        self._require_open()
        self.window = (int(rows), int(cols))
        self.resizes.append(self.window)

    async def start_process(
        self,
        argv: Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
        cwd: str | os.PathLike[str] | None = None,
        stdin: str = "",
        background: bool = True,
    ) -> PtyProcess:
        self._require_open()
        recorded = RecordedCommand(
            command=os.path.basename(str(argv[0])) if argv else "",
            argv=tuple(str(item) for item in argv),
            env={str(k): str(v) for k, v in (env or {}).items()},
            stdin=str(stdin),
            cwd=(
                str(cwd) if cwd is not None else str(self.harness.root)
            ),
            started_at=self.harness.clock.now(),
            exit_code=None if background else 0,
            stdout="",
            stderr="",
            raw={
                "channel": "pty",
                "route": self.route.name,
                "session_id": self.session_id,
                "background": background,
            },
        )
        self.harness._record_command(recorded)
        process = PtyProcess(self, argv)
        self.processes.append(process)
        if not background:
            process.running = False
        self.buffer.extend(
            f"[pty] {' '.join(str(item) for item in argv)}\n".encode(
                "utf-8"
            )
        )
        return process

    async def run(self, argv: Sequence[str], **kwargs: Any) -> PtyProcess:
        kwargs.setdefault("background", False)
        return await self.start_process(argv, **kwargs)


class RouteConnection:
    """One logical SSH connection carrying MaxSessions-limited sessions."""

    def __init__(
        self,
        harness: "MuxTestHarness",
        name: str,
        connection_id: int,
    ) -> None:
        self.harness = harness
        self.name = name
        self.connection_id = connection_id
        self.is_open = True
        self.sessions: list[_HarnessSession] = []


class MuxTestHarness:
    """In-process direct/MaxSessions/mux/PTY transport test harness.

    Tracks SSH connections and sessions, enforces ``MaxSessions`` per
    connection, simulates direct and mux typed operations through a
    :class:`RecordingSlurmHelper`, detects duplicate frames, injected
    deadlocks/starvation and leaked streams/processes.
    """

    MIN_PROTOCOL = _MIN_MUX_PROTOCOL

    def __init__(
        self,
        *,
        max_sessions: int = 1,
        protocol: int = 3,
        timeout: float = 5.0,
        helper: RecordingSlurmHelper | None = None,
        root: str | os.PathLike[str] | None = None,
        clock: FakeClock | None = None,
    ) -> None:
        if int(max_sessions) < 1:
            raise ValueError("max_sessions must be >= 1")
        self.max_sessions = int(max_sessions)
        self.protocol = int(protocol)
        self.timeout = float(timeout)
        self.clock = clock or FakeClock()
        self._owns_root = root is None
        if root is None:
            self.root = Path(tempfile.mkdtemp(prefix="cm-mux-harness-"))
        else:
            self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._owns_helper = helper is None
        self.helper = helper or RecordingSlurmHelper(
            protocol=self.protocol,
            root=self.root / "helper",
            clock=self.clock,
        )
        self._routes: dict[str, RouteConnection] = {}
        self._connection_counter = 0
        self._session_counter = 0
        self.connections_opened = 0
        self.connections_closed = 0
        self.sessions_opened = 0
        self.sessions_attempted = 0
        self.negotiated_protocol: int | None = None
        self.second_session_detected = False
        self.duplicate_frames_detected = False
        self.deadlock_detected = False
        self.starvation_detected = False
        self._violations: list[dict[str, Any]] = []
        self._commands: list[RecordedCommand] = []
        self._streams_opened = 0
        self._leaked_streams = 0
        self._leaked_processes = 0
        self._faults: dict[str, deque[str]] = {}
        self._results: dict[str, dict[str, Any]] = {}

    # -- introspection ------------------------------------------------------

    @property
    def commands(self) -> list[RecordedCommand]:
        return list(self._commands)

    @property
    def violations(self) -> list[dict[str, Any]]:
        return list(self._violations)

    @property
    def leaked_streams(self) -> int:
        return self._leaked_streams

    @property
    def leaked_processes(self) -> int:
        return self._leaked_processes

    @property
    def active_sessions(self) -> int:
        return sum(
            1
            for route in self._routes.values()
            if route.is_open
            for session in route.sessions
            if session.is_open
        )

    @property
    def sessions_active(self) -> int:
        return self.active_sessions

    @property
    def open_connections(self) -> int:
        return sum(1 for route in self._routes.values() if route.is_open)

    @property
    def duplicate_frames(self) -> int:
        return sum(
            1 for item in self._violations if item.get("kind") == "duplicate_frame"
        )

    def _record_command(self, command: RecordedCommand) -> None:
        self._commands.append(command)

    def _violation(self, kind: str, **details: Any) -> None:
        entry = {"kind": kind}
        entry.update(details)
        self._violations.append(entry)

    def schedule_fault(
        self, fault: str, *, op: str | None = None, count: int = 1
    ) -> None:
        """Queue a deterministic fault for the next matching operation.

        ``fault`` is ``deadlock``, ``starvation`` or ``duplicate_frame``.
        ``op`` defaults to any operation (``"*"``).
        """
        key = str(op).upper() if op else "*"
        queue = self._faults.setdefault(key, deque())
        for _ in range(int(count)):
            queue.append(str(fault))

    def _consume_fault(self, op: str) -> str | None:
        for key in (op, "*"):
            queue = self._faults.get(key)
            if queue:
                return queue.popleft()
        return None

    def assert_clean(self, *, allow: Iterable[str] = ()) -> None:
        allowed = {str(item) for item in allow}
        bad = [
            item
            for item in self._violations
            if item.get("kind") not in allowed
        ]
        if bad:
            raise HarnessViolationError(
                f"transport invariant violations: {bad}"
            )

    # -- route/session management ------------------------------------------

    async def open_route(self, name: str = "default") -> RouteConnection:
        existing = self._routes.get(name)
        if existing is not None and existing.is_open:
            return existing
        self._connection_counter += 1
        route = RouteConnection(self, name, self._connection_counter)
        self._routes[name] = route
        self.connections_opened += 1
        return route

    def _require_route(self, name: str) -> RouteConnection:
        route = self._routes.get(name)
        if route is None or not route.is_open:
            raise RouteNotOpenError(f"route {name!r} is not open")
        return route

    def _allocate_session(
        self, route: RouteConnection, kind: str
    ) -> _HarnessSession:
        self.sessions_attempted += 1
        active = sum(1 for session in route.sessions if session.is_open)
        if active >= self.max_sessions:
            self.second_session_detected = True
            self._violation(
                "second_session",
                connection=route.name,
                connection_id=route.connection_id,
                active=active,
                max_sessions=self.max_sessions,
                attempted=kind,
            )
            raise SessionLimitExceeded(
                f"MaxSessions={self.max_sessions} already reached on route "
                f"{route.name!r}; refusing second session ({kind})"
            )
        self._session_counter += 1
        self.sessions_opened += 1
        return _HarnessSession(self, route, self._session_counter)

    async def open_mux(
        self,
        *,
        protocol: int | None = None,
        route: str = "default",
    ) -> MuxSession:
        if route not in self._routes or not self._routes[route].is_open:
            await self.open_route(route)
        route_obj = self._require_route(route)
        client_protocol = self.protocol if protocol is None else int(protocol)
        if client_protocol < self.MIN_PROTOCOL or self.protocol < self.MIN_PROTOCOL:
            self._violation(
                "bad_version",
                client=client_protocol,
                server=self.protocol,
            )
            raise UnsupportedProtocolError(
                f"mux protocol negotiation failed: client={client_protocol} "
                f"server={self.protocol} minimum={self.MIN_PROTOCOL}"
            )
        negotiated = min(client_protocol, self.protocol)
        session = self._allocate_session(route_obj, "mux")
        mux = MuxSession(
            self,
            route_obj,
            session.session_id,
            negotiated_protocol=negotiated,
        )
        route_obj.sessions.append(mux)
        self.negotiated_protocol = negotiated
        return mux

    async def open_direct(self, *, route: str = "default") -> DirectSession:
        if route not in self._routes or not self._routes[route].is_open:
            await self.open_route(route)
        route_obj = self._require_route(route)
        session = self._allocate_session(route_obj, "direct")
        direct = DirectSession(self, route_obj, session.session_id)
        route_obj.sessions.append(direct)
        return direct

    async def direct_request(
        self,
        op: str,
        payload: Mapping[str, Any] | None = None,
        *,
        route: str = "default",
        request_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        session = await self.open_direct(route=route)
        try:
            return await session.request(
                op, payload, request_id=request_id, timeout=timeout
            )
        finally:
            await session.close()

    async def open_pty(
        self,
        *,
        route: str = "default",
        echo: bool = True,
    ) -> PtySession:
        if route not in self._routes or not self._routes[route].is_open:
            await self.open_route(route)
        route_obj = self._require_route(route)
        session = self._allocate_session(route_obj, "pty")
        pty = PtySession(self, route_obj, session.session_id, echo=echo)
        route_obj.sessions.append(pty)
        return pty

    def _release_session(self, session: _HarnessSession) -> None:
        session.route.sessions = [
            item
            for item in session.route.sessions
            if item is not session
        ]

    # -- disconnect / cleanup ----------------------------------------------

    async def disconnect(self, name: str | None = None) -> None:
        names = (
            list(self._routes)
            if name is None
            else ([name] if name in self._routes else [])
        )
        for route_name in names:
            route = self._routes[route_name]
            if not route.is_open:
                continue
            for session in list(route.sessions):
                await session.close()
            route.is_open = False
            self.connections_closed += 1

    async def close(self) -> None:
        await self.disconnect()
        if self._owns_helper:
            self.helper.cleanup()
        if self._owns_root:
            shutil.rmtree(self.root, ignore_errors=True)

    async def __aenter__(self) -> "MuxTestHarness":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()
