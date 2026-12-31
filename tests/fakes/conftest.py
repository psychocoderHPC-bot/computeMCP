# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared fixtures for the stateful fake Slurm harness.

Existing ``fake_slurm_env`` / ``fake_slurm_ctl`` behavior is preserved.  The
``FakeSlurm`` object gains the frozen per-test configuration API (partitions,
nodes, associations, accounting, behaviors, recording helpers) documented in
``tests/fakes/fakes.md``.

Every test gets its own ``tmp_path`` state directory.  Bin entries are private
regular copies of ``fake_slurm.py`` so a test that replaces one command (for
example a custom ``sacct`` stub) cannot corrupt the other fake commands.
"""

from __future__ import annotations

import contextlib
import getpass
import json
import os
import shutil
import subprocess
import threading
import uuid
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import pytest

try:  # imported as ``fakes.conftest`` or standalone
    from .slurm_ops import (
        Barrier,
        FakeClock,
        LocalBarrier,
        MuxTestHarness,
        NodeSpec,
        RecordedCommand,
        RecordingSlurmHelper,
    )
except ImportError:  # pragma: no cover - direct module execution
    from slurm_ops import (  # type: ignore
        Barrier,
        FakeClock,
        LocalBarrier,
        MuxTestHarness,
        NodeSpec,
        RecordedCommand,
        RecordingSlurmHelper,
    )

FAKES_DIR = Path(__file__).resolve().parent
FAKE_SLURM = FAKES_DIR / "fake_slurm.py"
COMMANDS = (
    "sbatch",
    "squeue",
    "scancel",
    "srun",
    "sinfo",
    "slurmctl",
    "sacct",
    "sacctmgr",
    "scontrol",
)
_ACCOUNTING_MODES = ("ok", "unavailable", "malformed", "truncated")


def _as_node_dict(node: NodeSpec | Mapping[str, Any] | str) -> dict[str, Any]:
    if isinstance(node, NodeSpec):
        return node.to_dict()
    if isinstance(node, str):
        return NodeSpec(node).to_dict()
    data = dict(node)
    data.setdefault("state", "idle")
    data.setdefault("gpus", 0)
    data.setdefault("features", [])
    data.setdefault("extra", {})
    if data.get("cpus") is None:
        sockets = data.get("sockets")
        cores = data.get("cores_per_socket")
        threads = data.get("threads_per_core")
        if sockets and cores and threads:
            data["cpus"] = int(sockets) * int(cores) * int(threads)
        elif sockets and cores:
            data["cpus"] = int(sockets) * int(cores)
        else:
            data["cpus"] = 1
    return data


class FakeSlurm:
    """A per-test fake scheduler: state dir, log path, bin dir and runner."""

    def __init__(
        self,
        root: Path,
        state_dir: Path,
        log_path: Path,
        bin_dir: Path,
        cluster: str,
        base_path: str,
    ) -> None:
        self.root = root
        self.state_dir = state_dir
        self.log_path = log_path
        self.bin_dir = bin_dir
        self.cluster = cluster
        self.base_path = base_path
        self.module_path = FAKE_SLURM
        self.config_path = root / "config.json"
        self._config: dict[str, Any] = {}
        self._config_lock = threading.RLock()
        self._expect_test_only = False
        self._write_config()

    # -- environment --------------------------------------------------------

    def environment(self, extra=None):
        """Full subprocess environment with this fake cluster on PATH."""
        env = dict(os.environ)
        env["FAKE_SLURM_STATE"] = str(self.state_dir)
        env["FAKE_SLURM_LOG"] = str(self.log_path)
        env["FAKE_SLURM_CLUSTER"] = self.cluster
        env["FAKE_SLURM_CONFIG"] = str(self.config_path)
        env["PATH"] = str(self.bin_dir) + os.pathsep + self.base_path
        # Drop inherited knobs so a test never picks up a sibling's config.
        for name in (
            "FAKE_SLURM_MAX_ACTIVE",
            "FAKE_SLURM_MAX_JOBS",
            "FAKE_SLURM_BARRIER_DIR",
            "FAKE_SLURM_BARRIER_N",
            "FAKE_SLURM_BARRIER_TIMEOUT",
            "FAKE_SLURM_SUBMIT_DELAY",
            "FAKE_SLURM_AUTO_LAUNCH",
            "FAKE_SLURM_SRUN_EXEC",
            "FAKE_SLURM_USER",
            "FAKE_SLURM_PARTITION",
            "FAKE_SLURM_CONFIG",
            "FAKE_SLURM_CLOCK_EPOCH",
            "FAKE_SLURM_FORBID_REAL_SUBMISSION",
        ):
            env.pop(name, None)
        env["FAKE_SLURM_CONFIG"] = str(self.config_path)
        if extra:
            env.update({str(key): str(value) for key, value in extra.items()})
        return env

    # -- config builder -----------------------------------------------------

    def _write_config(self) -> None:
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.config_path.with_name(
            f".{self.config_path.name}.{uuid.uuid4().hex}"
        )
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self._config, fh, sort_keys=True, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.config_path)

    @property
    def config(self) -> dict[str, Any]:
        with self._config_lock:
            return json.loads(json.dumps(self._config))

    def configure(self, **updates: Any) -> None:
        """Merge raw configuration keys (advanced/escape hatch)."""
        with self._config_lock:
            self._config.update(updates)
            self._write_config()

    def add_partition(
        self,
        name: str,
        *,
        nodes: Sequence[NodeSpec | Mapping[str, Any]],
        max_time_minutes: int | None = None,
        memory_semantics: str = "per-node",
        features: Iterable[str] = (),
        gpu_type: str | None = None,
        max_nodes: int | None = None,
        **extra: Any,
    ) -> None:
        """Add or replace a partition with its node entries.

        Duplicate node names/rows are preserved; the same node name may appear
        in several partitions (shared-node fixtures).
        """
        entry = {
            "nodes": [_as_node_dict(node) for node in nodes],
            "max_time_minutes": max_time_minutes,
            "memory_semantics": memory_semantics,
            "features": [str(item) for item in features],
            "gpu_type": gpu_type,
            "max_nodes": max_nodes,
        }
        if extra:
            entry.update(extra)
        with self._config_lock:
            partitions = self._config.setdefault("partitions", {})
            partitions[str(name)] = entry
            self._write_config()

    def remove_partition(self, name: str) -> None:
        with self._config_lock:
            partitions = self._config.setdefault("partitions", {})
            partitions.pop(str(name), None)
            self._write_config()

    def add_sinfo_row(self, row: Mapping[str, Any]) -> None:
        with self._config_lock:
            self._config.setdefault("sinfo_rows", []).append(dict(row))
            self._write_config()

    def add_account_qos_pair(self, account: str, qos: str) -> None:
        """Register a valid (account, qos) pair and an association row."""
        with self._config_lock:
            pairs = self._config.setdefault("account_qos_pairs", [])
            pair = [str(account), str(qos)]
            if pair not in pairs:
                pairs.append(pair)
            associations = self._config.setdefault("associations", [])
            user = os.environ.get("FAKE_SLURM_USER") or getpass.getuser()
            if not any(
                item.get("account") == str(account)
                and item.get("qos") == str(qos)
                and item.get("user") == user
                for item in associations
            ):
                associations.append(
                    {
                        "account": str(account),
                        "qos": str(qos),
                        "user": user,
                        "partition": "",
                    }
                )
            self._write_config()

    def add_association(
        self,
        account: str,
        qos: str | None = None,
        *,
        user: str | None = None,
        partition: str | None = None,
        default: bool = False,
        **extra: Any,
    ) -> None:
        row = {
            "account": str(account),
            "qos": qos,
            "user": (
                str(user)
                if user is not None
                else (os.environ.get("FAKE_SLURM_USER") or getpass.getuser())
            ),
            "partition": "" if partition is None else str(partition),
            "default": bool(default),
        }
        row.update(extra)
        with self._config_lock:
            self._config.setdefault("associations", []).append(row)
            self._write_config()

    def set_node_state(
        self,
        node: str,
        state: str,
        *,
        partition: str | None = None,
    ) -> None:
        """Update node state in one partition or all matching entries."""
        updated = 0
        with self._config_lock:
            partitions = self._config.get("partitions")
            if not isinstance(partitions, dict):
                partitions = {}
            targets = (
                [(partition, partitions.get(partition))]
                if partition is not None
                else list(partitions.items())
            )
            for _name, part in targets:
                if not isinstance(part, dict):
                    continue
                nodes = part.get("nodes")
                if not isinstance(nodes, list):
                    continue
                for item in nodes:
                    if isinstance(item, dict) and item.get("name") == node:
                        item["state"] = str(state)
                        updated += 1
            if updated == 0:
                raise KeyError(
                    f"node {node!r} not found"
                    + (f" in partition {partition!r}" if partition else "")
                )
            self._write_config()

    def set_command_behavior(
        self,
        command: str,
        *,
        stdout: str = "",
        stderr: str = "",
        exit_code: int = 0,
        delay: float = 0.0,
        mode: str = "ok",
        **extra: Any,
    ) -> None:
        entry: dict[str, Any] = {
            "mode": str(mode),
            "stdout": str(stdout),
            "stderr": str(stderr),
            "exit_code": int(exit_code),
            "delay": float(delay),
        }
        entry.update(extra)
        with self._config_lock:
            behaviors = self._config.setdefault("behaviors", {})
            behaviors[str(command)] = {"responses": [entry]}
            self._write_config()

    def set_command_sequence(
        self,
        command: str,
        responses: Sequence[Mapping[str, Any]],
    ) -> None:
        """Consume one behavior per invocation (last entry repeats)."""
        normalized = []
        for response in responses:
            entry = {
                "mode": "ok",
                "stdout": "",
                "stderr": "",
                "exit_code": 0,
                "delay": 0.0,
            }
            entry.update(dict(response))
            normalized.append(entry)
        with self._config_lock:
            behaviors = self._config.setdefault("behaviors", {})
            behaviors[str(command)] = {"responses": normalized}
            self._write_config()

    def clear_command_behavior(self, command: str | None = None) -> None:
        with self._config_lock:
            if command is None:
                self._config.pop("behaviors", None)
            else:
                self._config.get("behaviors", {}).pop(str(command), None)
            self._write_config()

    def set_accounting_mode(self, mode: str) -> None:
        if mode not in _ACCOUNTING_MODES:
            raise ValueError(
                f"accounting mode {mode!r} not in {_ACCOUNTING_MODES}"
            )
        with self._config_lock:
            self._config["accounting_mode"] = str(mode)
            self._write_config()

    def set_sacctmgr_mode(self, mode: str) -> None:
        with self._config_lock:
            self._config["sacctmgr_mode"] = str(mode)
            self._write_config()

    def set_squeue_missing_job_mode(self, mode: str) -> None:
        """Model real unknown/-j failure ("error") or legacy empty success."""
        if mode not in ("error", "empty"):
            raise ValueError(
                f"squeue missing-job mode {mode!r} not in ('error', 'empty')"
            )
        with self._config_lock:
            self._config["squeue_missing_job_mode"] = str(mode)
            self._write_config()

    def set_sacct_timestamp_mode(self, mode: str) -> None:
        """Emit UTC ``Z`` timestamps or zone-less local-style timestamps."""
        if mode not in ("utc", "zoneless"):
            raise ValueError(
                f"sacct timestamp mode {mode!r} not in ('utc', 'zoneless')"
            )
        with self._config_lock:
            self._config["sacct_timestamp_mode"] = str(mode)
            self._write_config()

    def set_sacct_timed_out_supported(self, supported: bool = True) -> None:
        """Model Slurm 24.05+ (``TimedOut`` listed) or 23.11 (absent)."""
        with self._config_lock:
            self._config["sacct_timed_out_supported"] = bool(supported)
            self._write_config()

    def set_accounting_rows(self, rows: Sequence[Mapping[str, Any]]) -> None:
        with self._config_lock:
            self._config["accounting_rows"] = [dict(row) for row in rows]
            self._write_config()

    def add_accounting_row(self, row: Mapping[str, Any]) -> None:
        with self._config_lock:
            self._config.setdefault("accounting_rows", []).append(dict(row))
            self._write_config()

    def set_clock_epoch(self, epoch: float | None) -> None:
        with self._config_lock:
            if epoch is None:
                self._config.pop("clock_epoch", None)
            else:
                self._config["clock_epoch"] = float(epoch)
            self._write_config()

    def forbid_real_submissions(self, forbid: bool = True) -> None:
        """Fail real sbatch calls and mark a test violation if invoked."""
        with self._config_lock:
            self._config["forbid_real_submission"] = bool(forbid)
            self._write_config()
        self._expect_test_only = bool(forbid)

    @contextlib.contextmanager
    def expect_test_only(self):
        self.forbid_real_submissions(True)
        try:
            yield self
        finally:
            self.assert_no_real_submissions()
            self.forbid_real_submissions(False)

    def assert_no_real_submissions(self) -> None:
        marker = self.state_dir / "VIOLATION-real-submission"
        if marker.exists() or self.real_submissions:
            sample = []
            if marker.exists():
                sample = marker.read_text(encoding="utf-8").splitlines()
            raise AssertionError(
                "validation path attempted a real sbatch submission: "
                f"{self.real_submissions} invocation(s), marker={sample[:3]}"
            )

    # -- process helpers ----------------------------------------------------

    def run(
        self,
        command,
        *args,
        extra_env=None,
        timeout=30,
        check=False,
        input=None,
        cwd=None,
    ):
        """Run a fake command through ``PATH`` (proves argv[0] dispatch)."""
        argv = [str(command)]
        argv.extend(str(arg) for arg in args)
        return subprocess.run(
            argv,
            env=self.environment(extra_env),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=check,
            input=input,
            cwd=None if cwd is None else str(cwd),
        )

    def submit(self, script=None, *args, extra_env=None, parsable=True):
        """Convenience wrapper for ``sbatch``."""
        argv = ["--parsable"] if parsable else []
        argv.extend(str(arg) for arg in args)
        if script is not None:
            argv.append(str(script))
        return self.run("sbatch", *argv, extra_env=extra_env)

    # -- state / log readers ------------------------------------------------

    @property
    def queue_path(self) -> Path:
        return self.state_dir / "queue.json"

    def read_state(self):
        try:
            return json.loads(self.queue_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None

    def read_log(self):
        try:
            text = self.log_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return []
        return [json.loads(line) for line in text.splitlines() if line.strip()]

    def commands_logged(self):
        return [entry.get("command") for entry in self.read_log()]

    def records(self, command: str | None = None) -> list[RecordedCommand]:
        result = [
            RecordedCommand.from_log_entry(entry)
            for entry in self.read_log()
        ]
        if command is not None:
            result = [item for item in result if item.command == command]
        return result

    def count(
        self, command: str, *, test_only: bool | None = None
    ) -> int:
        total = 0
        for entry in self.read_log():
            if entry.get("command") != command:
                continue
            flag = entry.get("test_only")
            if flag is None:
                flag = "--test-only" in [str(x) for x in entry.get("argv", [])]
            if test_only is not None and bool(flag) != bool(test_only):
                continue
            total += 1
        return total

    @property
    def real_submissions(self) -> int:
        return self.count("sbatch", test_only=False)

    @property
    def test_only_calls(self) -> int:
        return self.count("sbatch", test_only=True)

    @property
    def cancel_calls(self) -> int:
        return self.count("scancel")

    @property
    def violations(self) -> list[str]:
        marker = self.state_dir / "VIOLATION-real-submission"
        if not marker.exists():
            return []
        return marker.read_text(encoding="utf-8").splitlines()


def _create_fake_slurm(
    root: Path,
    *,
    cluster: str = "testcluster",
    base_path: str | None = None,
) -> FakeSlurm:
    bin_dir = root / "bin"
    state_dir = root / "state"
    log_path = root / "commands.jsonl"
    bin_dir.mkdir(parents=True)
    if not os.access(FAKE_SLURM, os.X_OK):
        os.chmod(FAKE_SLURM, 0o755)
    for name in COMMANDS:
        # Private regular copies avoid symlink overwrite hazards when a test
        # installs its own stub for a single command (e.g. sacct).
        shutil.copy2(FAKE_SLURM, bin_dir / name)
        os.chmod(bin_dir / name, 0o755)
    if base_path is None:
        base_path = os.environ.get("PATH", "")
    return FakeSlurm(
        root=root,
        state_dir=state_dir,
        log_path=log_path,
        bin_dir=bin_dir,
        cluster=cluster,
        base_path=base_path,
    )


class _BarrierFactory:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.created: list[Barrier] = []

    def __call__(
        self,
        name: str,
        parties: int,
        *,
        timeout: float = 10.0,
    ) -> Barrier:
        barrier = Barrier(
            name, parties, root=self.root, timeout=timeout
        )
        self.created.append(barrier)
        return barrier

    def file(
        self, name: str, parties: int, *, timeout: float = 10.0
    ) -> Barrier:
        return self(name, parties, timeout=timeout)

    def in_process(
        self,
        name: str,
        parties: int,
        *,
        timeout: float | None = 10.0,
    ) -> LocalBarrier:
        return LocalBarrier(name, parties, timeout=timeout)

    def cleanup(self) -> None:
        for barrier in self.created:
            barrier.cleanup()
        shutil.rmtree(self.root, ignore_errors=True)


@pytest.fixture
def fake_slurm_env(tmp_path, monkeypatch):
    """Isolated fake Slurm cluster for one test."""
    root = tmp_path / "fake-slurm"
    env = _create_fake_slurm(root, cluster="testcluster")
    monkeypatch.setenv("FAKE_SLURM_STATE", str(env.state_dir))
    monkeypatch.setenv("FAKE_SLURM_LOG", str(env.log_path))
    monkeypatch.setenv("FAKE_SLURM_CLUSTER", "testcluster")
    monkeypatch.setenv("FAKE_SLURM_CONFIG", str(env.config_path))
    monkeypatch.setenv("PATH", str(env.bin_dir) + os.pathsep + env.base_path)
    yield env
    if env._expect_test_only:
        env.assert_no_real_submissions()


@pytest.fixture
def fake_slurm(fake_slurm_env):
    """Alias fixture exposing the frozen ``FakeSlurm`` API."""
    return fake_slurm_env


@pytest.fixture
def fake_slurm_ctl(fake_slurm_env):
    """Callable wrapper around the ``slurmctl`` control command."""

    def ctl(*args, **kwargs):
        return fake_slurm_env.run("slurmctl", *args, **kwargs)

    ctl.env = fake_slurm_env
    return ctl


@pytest.fixture
def fake_slurm_factory(tmp_path):
    """Factory creating additional isolated ``FakeSlurm`` instances."""
    created: list[FakeSlurm] = []

    def make(
        name: str = "fake-slurm",
        *,
        cluster: str = "testcluster",
        base_path: str | None = None,
    ) -> FakeSlurm:
        env = _create_fake_slurm(
            tmp_path / name,
            cluster=cluster,
            base_path=base_path,
        )
        created.append(env)
        return env

    make.created = created  # type: ignore[attr-defined]
    return make


@pytest.fixture
def fake_clock():
    return FakeClock()


@pytest.fixture
def file_barrier(tmp_path):
    factory = _BarrierFactory(tmp_path / "barriers")
    yield factory
    factory.cleanup()


@pytest.fixture
def recording_helper(tmp_path):
    helper = RecordingSlurmHelper(root=tmp_path / "recording-helper")
    yield helper
    helper.cleanup()


@pytest.fixture
def recording_helper_factory(tmp_path):
    created: list[RecordingSlurmHelper] = []

    def make(
        name: str = "helper",
        *,
        protocol: int = 3,
        capabilities: Sequence[str] | None = None,
    ) -> RecordingSlurmHelper:
        kwargs: dict[str, Any] = {"protocol": protocol}
        if capabilities is not None:
            kwargs["capabilities"] = capabilities
        helper = RecordingSlurmHelper(
            root=tmp_path / f"recording-helper-{name}-{len(created)}",
            **kwargs,
        )
        created.append(helper)
        return helper

    make.created = created  # type: ignore[attr-defined]
    return make


@pytest.fixture
def mux_harness(tmp_path):
    harness = MuxTestHarness(root=tmp_path / "mux-harness")
    yield harness
    # Best-effort cleanup without depending on pytest-asyncio loop state.
    for route in list(harness._routes.values()):
        for session in list(route.sessions):
            session.is_open = False
            for stream in session.streams:
                stream.closed = True
            for process in session.processes:
                process.terminate()
    harness.helper.cleanup()


@pytest.fixture
def mux_harness_factory(tmp_path):
    created: list[MuxTestHarness] = []

    def make(
        name: str = "mux",
        *,
        max_sessions: int = 1,
        protocol: int = 3,
        timeout: float = 5.0,
        helper: RecordingSlurmHelper | None = None,
        clock: FakeClock | None = None,
    ) -> MuxTestHarness:
        harness = MuxTestHarness(
            max_sessions=max_sessions,
            protocol=protocol,
            timeout=timeout,
            helper=helper,
            root=tmp_path / f"mux-harness-{name}-{len(created)}",
            clock=clock,
        )
        created.append(harness)
        return harness

    make.created = created  # type: ignore[attr-defined]
    return make
