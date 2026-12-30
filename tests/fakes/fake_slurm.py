#!/usr/bin/env python3
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""A tiny, stateful fake Slurm cluster for multi-job tests.

The module is deliberately stdlib-only (Python 3.8+) and dispatches on the
basename of ``argv[0]``.  Place symlinks named ``sbatch``, ``squeue``,
``scancel``, ``srun``, ``sinfo`` and ``slurmctl`` next to it (or call
``python fake_slurm.py <command> ...``); every invocation is one short-lived
process, so the queue lives in a JSON file guarded by a ``flock`` lock.

Environment
-----------
``FAKE_SLURM_STATE``
    Directory holding ``queue.json`` and the default log (required).
``FAKE_SLURM_LOG``
    JSON-lines command log path (default: ``$FAKE_SLURM_STATE/log.jsonl``).
``FAKE_SLURM_CLUSTER``
    Cluster name reported by ``sbatch``/``squeue`` (default ``testcluster``).
``FAKE_SLURM_USER``
    Job owner used when ``sbatch`` does not get ``--user`` (default: the
    current login name).
``FAKE_SLURM_PARTITION``
    Partition name used by ``sinfo``/default jobs (default ``normal``).
``FAKE_SLURM_MAX_ACTIVE`` (alias ``FAKE_SLURM_MAX_JOBS``)
    Maximum number of PENDING/CONFIGURING/RUNNING/COMPLETING jobs.  ``0`` or
    unset means unlimited.  A submit over the cap fails with exit 1.
``FAKE_SLURM_BARRIER_DIR`` / ``FAKE_SLURM_BARRIER_N``
    Optional submit barrier: every ``sbatch`` drops an arrival marker and
    waits until ``FAKE_SLURM_BARRIER_N`` markers exist before entering the
    slot-check critical section.  This makes a last-slot race deterministic.
``FAKE_SLURM_BARRIER_TIMEOUT``
    Barrier release timeout in seconds (default ``10``); on expiry the
    submit proceeds instead of hanging the test.
``FAKE_SLURM_SUBMIT_DELAY``
    Optional float seconds slept before parsing, to widen race windows.
``FAKE_SLURM_AUTO_LAUNCH``
    ``1`` makes ``sbatch`` record the job as RUNNING instead of PENDING.
``FAKE_SLURM_SRUN_EXEC``
    ``1`` makes ``srun ... -- <cmd>`` execute the command; otherwise srun is
    a logging no-op and exits 0.

All queue mutations happen under an exclusive ``flock`` on
``$FAKE_SLURM_STATE/queue.lock`` (an O_EXCL lockfile fallback is used on
platforms without ``fcntl``), and ``queue.json`` is replaced atomically.
Each invocation appends exactly one JSON object to the command log, so tests
can assert e.g. that a shutdown path emitted zero ``scancel`` records.
"""

from __future__ import annotations

import contextlib
import datetime
import errno
import getpass
import io
import json
import os
import re
import select
import stat
import subprocess
import sys
import time
import uuid

try:  # POSIX
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None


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

# Set by ``main`` for every short-lived invocation: exact environment, cwd,
# bounded stdin and process start time included in the command log.
_INVOCATION = {}
_CONFIG = {}
_CLOCK_EPOCH = None
_FORCED_EXIT_CODE = None

DEFAULT_CLUSTER = "testcluster"
DEFAULT_PARTITION = "normal"

TERMINAL_STATES = frozenset(
    {
        "COMPLETED",
        "CANCELLED",
        "FAILED",
        "TIMEOUT",
        "NODE_FAIL",
        "PREEMPTED",
        "OUT_OF_MEMORY",
        "BOOT_FAIL",
        "DEADLINE",
        "REVOKED",
    }
)
ACTIVE_STATES = frozenset({"PENDING", "CONFIGURING", "RUNNING", "COMPLETING"})
KNOWN_STATES = frozenset(
    {
        "PENDING",
        "CONFIGURING",
        "RUNNING",
        "COMPLETING",
        "COMPLETED",
        "CANCELLED",
        "FAILED",
        "TIMEOUT",
        "NODE_FAIL",
        "PREEMPTED",
        "OUT_OF_MEMORY",
        "BOOT_FAIL",
        "DEADLINE",
        "REVOKED",
    }
)

SHORT_STATES = {
    "PENDING": "PD",
    "CONFIGURING": "CF",
    "RUNNING": "R",
    "COMPLETING": "CG",
    "COMPLETED": "CD",
    "CANCELLED": "CA",
    "FAILED": "F",
    "TIMEOUT": "TO",
    "NODE_FAIL": "NF",
    "PREEMPTED": "PR",
    "OUT_OF_MEMORY": "OOM",
    "BOOT_FAIL": "BF",
    "DEADLINE": "DL",
    "REVOKED": "RV",
}

SQUEUE_LABELS = {
    "%i": "JOBID",
    "%A": "JOBID",
    "%T": "STATE",
    "%t": "ST",
    "%j": "NAME",
    "%u": "USER",
    "%P": "PARTITION",
    "%C": "CPUS",
    "%D": "NODES",
    "%M": "TIME",
    "%R": "NODELIST(REASON)",
    "%r": "REASON",
    "%N": "NODELIST",
}

SINFO_LABELS = {
    "%P": "PARTITION",
    "%a": "AVAIL",
    "%l": "TIMELIMIT",
    "%D": "NODES",
    "%t": "STATE",
    "%T": "STATE",
    "%N": "NODELIST",
    "%c": "CPUS",
    "%m": "MEMORY",
    "%G": "GRES",
    "%f": "FEATURES",
    "%C": "CPUS(A/I/O/T)",
    "%z": "SOCKETS",
    "%Y": "THREADS",
    "%r": "REASON",
    "%E": "REASON",
    "%e": "FREE_MEM",
    "%w": "TRES",
}

SQUEUE_LABELS.update(
    {
        "%k": "COMMENT",
        "%l": "TIME_LIMIT",
        "%S": "START_TIME",
        "%V": "SUBMIT_TIME",
        "%Z": "WORK_DIR",
    }
)

# Long options of ``sbatch`` that consume the following argv element when the
# ``--key=value`` spelling is not used.  Unknown ``--key`` is treated as a flag.
_SBATCH_VALUE_OPTS = frozenset(
    {
        "comment",
        "job-name",
        "partition",
        "user",
        "nodes",
        "ntasks",
        "cpus-per-task",
        "gpus",
        "gres",
        "mem",
        "memory",
        "mem-per-cpu",
        "mem-per-gpu",
        "time",
        "output",
        "error",
        "chdir",
        "wrap",
        "export",
        "cluster",
        "clusters",
        "account",
        "qos",
        "nodelist",
        "exclude",
        "array",
        "dependency",
        "mail-type",
        "mail-user",
        "signal",
        "constraint",
        "distribution",
        "threads-per-core",
        "ntasks-per-node",
        "gpus-per-node",
        "gpus-per-task",
        "cpus-per-gpu",
        "tmp",
        "input",
        "open-mode",
        "propagate",
        "uenv",
        "reservation",
        "begin",
        "deadline",
        "wckey",
        "tres-per-node",
        "tres-per-task",
        "switches",
        "core-spec",
    }
)

_SBATCH_SHORT_VALUE = {
    "J": "job-name",
    "p": "partition",
    "N": "nodes",
    "n": "ntasks",
    "c": "cpus-per-task",
    "t": "time",
    "o": "output",
    "e": "error",
    "D": "chdir",
    "a": "array",
    "w": "nodelist",
    "x": "exclude",
    "C": "constraint",
    "A": "account",
    "q": "qos",
    "M": "clusters",
    "G": "gpus",
    "d": "dependency",
}


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _env(name, default=None):
    value = os.environ.get(name)
    return default if value is None or value == "" else value


def _float_env(name, default):
    try:
        return float(_env(name, str(default)))
    except (TypeError, ValueError):
        return default


def _int_env(name, default=0):
    try:
        return int(_env(name, str(default)))
    except (TypeError, ValueError):
        return default


def _truthy(name):
    return _env(name, "").strip().lower() in ("1", "true", "yes", "on")


def _now_epoch():
    return float(_CLOCK_EPOCH) if _CLOCK_EPOCH is not None else time.time()


def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(_now_epoch()))


def _config_path(state_dir):
    return _env("FAKE_SLURM_CONFIG", os.path.join(state_dir, "config.json"))


def _load_config(state_dir):
    path = _config_path(state_dir)
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (FileNotFoundError, ValueError, OSError):
        return {}
    return data if isinstance(data, dict) else {}


def _capture_stdin(limit=4194304):
    """Best-effort bounded read of piped/regular stdin (never blocks)."""
    try:
        info = os.fstat(0)
    except OSError:
        return ""
    if stat.S_ISREG(info.st_mode):
        try:
            data = os.read(0, limit)
        except OSError:
            return ""
        return data.decode("utf-8", "replace")
    if stat.S_ISFIFO(info.st_mode):
        try:
            ready, _, _ = select.select([0], [], [], 0)
        except (OSError, ValueError):
            return ""
        if not ready:
            return ""
        chunks = []
        total = 0
        while total < limit:
            try:
                chunk = os.read(0, min(65536, limit - total))
            except OSError:
                break
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        return b"".join(chunks).decode("utf-8", "replace")
    return ""


def _behavior_lock_path(state_dir, key):
    safe = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in key)
    return os.path.join(state_dir, "behavior-%s.lock" % safe)


def _resolve_behavior(state_dir, command, test_only=False):
    """Select the configured behavior entry for this invocation."""
    behaviors = _CONFIG.get("behaviors")
    if not isinstance(behaviors, dict):
        return {}
    keys = []
    if command == "sbatch" and test_only:
        keys.append("sbatch-test-only")
    keys.append(command)
    keys.append("*")
    for key in keys:
        entry = behaviors.get(key)
        if entry is None:
            continue
        if isinstance(entry, list):
            entry = {"responses": entry}
        if not isinstance(entry, dict):
            continue
        responses = entry.get("responses")
        if isinstance(responses, list) and responses:
            index = 0
            if len(responses) > 1:
                index = _next_behavior_index(state_dir, key, len(responses))
            selected = responses[min(index, len(responses) - 1)]
            return dict(selected) if isinstance(selected, dict) else {}
        return dict(entry)
    return {}


def _next_behavior_index(state_dir, key, length):
    path = _behavior_lock_path(state_dir, key)
    os.makedirs(state_dir, exist_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
    except OSError:
        return 0
    try:
        if fcntl is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_EX)
        raw = os.read(fd, 64) if os.fstat(fd).st_size else b""
        try:
            index = int(raw.decode("ascii").strip() or "0")
        except ValueError:
            index = 0
        os.lseek(fd, 0, os.SEEK_SET)
        os.ftruncate(fd, 0)
        os.write(fd, str(index + 1).encode("ascii"))
        return min(index, max(0, length - 1))
    finally:
        with contextlib.suppress(OSError):
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _state_dir():
    path = _env("FAKE_SLURM_STATE")
    if not path:
        sys.stderr.write("fake_slurm: FAKE_SLURM_STATE is not set\n")
        raise SystemExit(2)
    return path


def _log_path(state_dir):
    return _env("FAKE_SLURM_LOG", os.path.join(state_dir, "log.jsonl"))


def _cluster():
    return _env("FAKE_SLURM_CLUSTER", DEFAULT_CLUSTER)


def _partition():
    return _env("FAKE_SLURM_PARTITION", DEFAULT_PARTITION)


def _user():
    return _env("FAKE_SLURM_USER", getpass.getuser())


def _append_log(state_dir, command, argv, **fields):
    """Append exactly one JSON line for this invocation (atomic O_APPEND)."""
    path = _log_path(state_dir)
    record = {
        "ts": _now_epoch(),
        "time": _now(),
        "pid": os.getpid(),
        "command": command,
        "argv": list(argv),
        "started_at": _INVOCATION.get("started_at", _now_epoch()),
        "env": dict(_INVOCATION.get("env", {})),
        "stdin": _INVOCATION.get("stdin", ""),
        "cwd": _INVOCATION.get("cwd", ""),
    }
    if "test_only" not in fields:
        argv_list = [str(item) for item in argv]
        record["test_only"] = "--test-only" in argv_list
    record.update(fields)
    if _FORCED_EXIT_CODE is not None and "exit_code" in record:
        record["exit_code"] = _FORCED_EXIT_CODE
    parent = os.path.dirname(os.path.abspath(path))
    with contextlib.suppress(OSError):
        os.makedirs(parent, exist_ok=True)
    line = (json.dumps(record, sort_keys=True) + "\n").encode("utf-8")
    fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
    try:
        os.write(fd, line)
    finally:
        os.close(fd)


def _truncate_log(state_dir):
    path = _log_path(state_dir)
    parent = os.path.dirname(os.path.abspath(path))
    with contextlib.suppress(OSError):
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8"):
        pass


# ---------------------------------------------------------------------------
# Locking and state
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def _state_lock(state_dir, timeout=15.0):
    """Exclusive cross-process lock for one state directory."""
    os.makedirs(state_dir, exist_ok=True)
    lock_path = os.path.join(state_dir, "queue.lock")
    deadline = time.monotonic() + timeout
    if fcntl is not None:
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN):
                        raise
                    if time.monotonic() > deadline:
                        raise TimeoutError(
                            "timed out waiting for fake Slurm state lock"
                        )
                    time.sleep(0.002)
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
        return

    # Portable fallback: O_EXCL lockfile with stale-owner recovery.
    while True:
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            os.write(fd, str(os.getpid()).encode("ascii"))
            os.close(fd)
            break
        except FileExistsError:
            if time.monotonic() > deadline:
                raise TimeoutError("timed out waiting for fake Slurm state lock")
            stale = False
            try:
                with open(lock_path, "r", encoding="ascii") as fh:
                    owner = int(fh.read().strip() or "0")
                if owner <= 0:
                    stale = True
                else:
                    try:
                        os.kill(owner, 0)
                    except ProcessLookupError:
                        stale = True
            except (OSError, ValueError):
                stale = True
            if stale:
                with contextlib.suppress(OSError):
                    os.unlink(lock_path)
            time.sleep(0.002)
    try:
        yield
    finally:
        with contextlib.suppress(OSError):
            os.unlink(lock_path)


def _state_file(state_dir):
    return os.path.join(state_dir, "queue.json")


def _default_state(cluster):
    return {"version": 1, "next_id": 1, "cluster": cluster, "jobs": {}}


def _load_state(state_dir):
    path = _state_file(state_dir)
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except FileNotFoundError:
        return _default_state(_cluster())
    if not isinstance(data, dict):
        raise ValueError("fake Slurm state is not a JSON object")
    if not isinstance(data.get("jobs"), dict):
        data["jobs"] = {}
    if not isinstance(data.get("next_id"), int) or data["next_id"] < 1:
        data["next_id"] = 1
    data.setdefault("cluster", _cluster())
    return data


def _save_state(state_dir, state):
    path = _state_file(state_dir)
    tmp = "%s.tmp.%d.%s" % (path, os.getpid(), uuid.uuid4().hex[:8])
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(state, fh, sort_keys=True, indent=2)
        fh.write("\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


@contextlib.contextmanager
def _transaction(state_dir):
    """Load, mutate and atomically persist the queue under one lock."""
    with _state_lock(state_dir):
        state = _load_state(state_dir)
        yield state
        _save_state(state_dir, state)


@contextlib.contextmanager
def _snapshot(state_dir):
    """Read the queue under the lock without rewriting it."""
    with _state_lock(state_dir):
        yield _load_state(state_dir)


# ---------------------------------------------------------------------------
# argv parsing
# ---------------------------------------------------------------------------


def _parse_options(args, value_options=frozenset(), short_value=None):
    """Split argv into ``{name: [values...]}`` plus positional arguments.

    Supports ``--key=value``, ``--key value`` (only for known value options),
    ``--flag``, ``-k value`` and ``-kvalue``.  Everything after ``--`` is
    positional.
    """
    short_value = short_value or {}
    options = {}
    positional = []
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == "--":
            positional.extend(args[i + 1 :])
            break
        if arg.startswith("--") and len(arg) > 2:
            body = arg[2:]
            if "=" in body:
                key, value = body.split("=", 1)
            else:
                key = body
                if key in value_options and i + 1 < len(args):
                    value = args[i + 1]
                    i += 1
                else:
                    value = True
            options.setdefault(key, []).append(value)
        elif arg.startswith("-") and arg not in ("-", "--"):
            body = arg[1:]
            if body in short_value:
                if i + 1 < len(args):
                    value = args[i + 1]
                    i += 1
                else:
                    value = True
                options.setdefault(short_value[body], []).append(value)
            elif len(body) > 1 and body[0] in short_value:
                options.setdefault(short_value[body[0]], []).append(body[1:])
            else:
                options.setdefault(body, []).append(True)
        else:
            positional.append(arg)
        i += 1
    return options, positional


def _last(options, key, default=None):
    values = options.get(key)
    if not values:
        return default
    return values[-1]


def _as_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _render_format(template, mapping):
    out = []
    i = 0
    while i < len(template):
        char = template[i]
        if char == "%" and i + 1 < len(template):
            if template[i + 1] == "{":
                end = template.find("}", i + 2)
                if end != -1:
                    name = template[i + 2 : end]
                    value = mapping.get(name)
                    if value is None:
                        value = mapping.get(name.upper(), "")
                    out.append(str(value))
                    i = end + 1
                    continue
            token = "%" + template[i + 1]
            if token == "%%":
                out.append("%")
            else:
                out.append(str(mapping.get(token, token)))
            i += 2
            continue
        out.append(char)
        i += 1
    return "".join(out)


def _config_for(state_dir):
    return _CONFIG if _CONFIG else _load_config(state_dir)


def _state_parts(raw_state):
    """Map configurable node state to (short, long, base)."""
    text = str(raw_state or "idle").strip()
    suffix = ""
    while text and text[-1] in "*~#!%$@^-":
        suffix = text[-1] + suffix
        text = text[:-1]
    key = text.lower()
    mapping = {
        "idle": ("idle", "idle"),
        "mixed": ("mix", "mixed"),
        "mix": ("mix", "mixed"),
        "allocated": ("alloc", "allocated"),
        "alloc": ("alloc", "allocated"),
        "down": ("down", "down"),
        "drained": ("drng", "draining"),
        "draining": ("drng", "draining"),
        "drain": ("drng", "draining"),
        "drng": ("drng", "draining"),
        "completing": ("comp", "completing"),
        "comp": ("comp", "completing"),
        "reserved": ("resv", "reserved"),
        "unknown": ("unk", "unknown"),
        "fail": ("fail", "failed"),
        "failed": ("fail", "failed"),
    }
    short, long_state = mapping.get(key, (key[:4] or "unk", key or "unknown"))
    if suffix:
        short = short + suffix
        long_state = long_state + suffix
    return short, long_state, key


def _format_timelimit(minutes):
    if minutes is None:
        return "infinite"
    try:
        total = int(minutes)
    except (TypeError, ValueError):
        return "infinite"
    if total <= 0:
        return "infinite"
    days, rem = divmod(total, 24 * 60)
    hours, rem = divmod(rem, 60)
    if days:
        return "%d-%02d:%02d:%02d" % (days, hours, rem, 0)
    return "%02d:%02d:%02d" % (hours, rem, 0)


def _partition_nodes(partition_cfg):
    nodes = partition_cfg.get("nodes")
    if not isinstance(nodes, list):
        return []
    return [dict(item) for item in nodes if isinstance(item, dict)]


def _node_row(partition_name, partition_cfg, node):
    cpus = node.get("cpus")
    if cpus is None:
        sockets = node.get("sockets")
        cores = node.get("cores_per_socket")
        threads = node.get("threads_per_core")
        if sockets is not None and cores is not None and threads is not None:
            cpus = int(sockets) * int(cores) * int(threads)
        elif sockets is not None and cores is not None:
            cpus = int(sockets) * int(cores)
        else:
            cpus = 1
    cpus = int(cpus)
    raw_state = node.get("state", "idle")
    short_state, long_state, base_state = _state_parts(raw_state)
    short_state = partition_cfg.get("state_short", short_state)
    long_state = partition_cfg.get("state_long", long_state)
    memory = node.get("memory_mib")
    memory_text = "" if memory is None else str(int(memory))
    gpus = int(node.get("gpus") or 0)
    gpu_type = node.get("gpu_type") or partition_cfg.get("gpu_type")
    gres = node.get("gres")
    if gres is None:
        if gpus > 0:
            gres = (
                "gpu:%s:%d" % (gpu_type, gpus)
                if gpu_type
                else "gpu:%d" % gpus
            )
        else:
            gres = ""
    node_features = list(node.get("features") or [])
    part_features = list(partition_cfg.get("features") or [])
    features = []
    for item in node_features + part_features:
        if item not in features:
            features.append(item)
    if node.get("alloc_cpus") is not None:
        alloc_cpus = int(node["alloc_cpus"])
    elif base_state in ("allocated", "alloc"):
        alloc_cpus = cpus
    elif base_state == "mixed":
        alloc_cpus = max(0, cpus // 2)
    else:
        alloc_cpus = 0
    idle_cpus = cpus - alloc_cpus if base_state in ("idle", "mixed", "allocated", "alloc") else 0
    avail = partition_cfg.get("avail", "up")
    row = {
        "%P": partition_name,
        "%a": avail,
        "%l": partition_cfg.get("timelimit")
        or _format_timelimit(partition_cfg.get("max_time_minutes")),
        "%D": node.get("node_count", 1),
        "%t": short_state,
        "%T": long_state,
        "%N": node.get("name", ""),
        "%c": cpus,
        "%m": memory_text,
        "%G": gres,
        "%f": ",".join(str(item) for item in features),
        "%C": "%d/%d/%d/%d" % (alloc_cpus, max(0, idle_cpus), 0, cpus),
        "%z": "" if node.get("sockets") is None else node.get("sockets"),
        "%Y": (
            ""
            if node.get("threads_per_core") is None
            else node.get("threads_per_core")
        ),
        "%r": node.get("reason") or "",
        "%E": node.get("reason") or "",
        "%e": (
            ""
            if node.get("alloc_memory_mib") is None
            else max(0, int(memory or 0) - int(node["alloc_memory_mib"]))
        ),
        "PARTITION": partition_name,
        "AVAIL": avail,
        "TIMELIMIT": partition_cfg.get("timelimit")
        or _format_timelimit(partition_cfg.get("max_time_minutes")),
        "NODES": node.get("node_count", 1),
        "STATE": short_state,
        "STATELONG": long_state,
        "NODELIST": node.get("name", ""),
        "CPUS": cpus,
        "MEMORY": memory_text,
        "GRES": gres,
        "FEATURES": ",".join(str(item) for item in features),
        "SOCKETS": "" if node.get("sockets") is None else node.get("sockets"),
        "THREADS_PER_CORE": (
            ""
            if node.get("threads_per_core") is None
            else node.get("threads_per_core")
        ),
        "REASON": node.get("reason") or "",
        "CPUS(A/I/O/T)": "%d/%d/%d/%d" % (alloc_cpus, max(0, idle_cpus), 0, cpus),
        "FREE_MEM": (
            ""
            if node.get("alloc_memory_mib") is None
            else max(0, int(memory or 0) - int(node["alloc_memory_mib"]))
        ),
        "TRES": node.get("tres", ""),
        "memory_semantics": partition_cfg.get("memory_semantics", "per-node"),
        "MEMORY_SEMANTICS": partition_cfg.get("memory_semantics", "per-node"),
    }
    extra = node.get("extra")
    if isinstance(extra, dict):
        for key, value in extra.items():
            row[key] = value
            row[str(key).upper()] = value
    part_extra = partition_cfg.get("extra")
    if isinstance(part_extra, dict):
        for key, value in part_extra.items():
            row.setdefault(key, value)
            row.setdefault(str(key).upper(), value)
    for key, value in node.items():
        if key in ("name", "extra"):
            continue
        label = key.upper().replace("-", "_")
        row.setdefault(label, value)
    return row


def _configured_sinfo_rows(state_dir):
    config = _config_for(state_dir)
    partitions = config.get("partitions")
    rows = []
    if isinstance(partitions, dict):
        for part_name, part_cfg in partitions.items():
            if not isinstance(part_cfg, dict):
                continue
            nodes = _partition_nodes(part_cfg)
            if not nodes:
                # A partition without explicit node entries still reports a
                # bucket row only when the builder asked for one.
                if part_cfg.get("emit_empty"):
                    rows.append((str(part_name), _node_row(str(part_name), part_cfg, {})))
                continue
            for node in nodes:
                rows.append((str(part_name), _node_row(str(part_name), part_cfg, node)))
    explicit = config.get("sinfo_rows")
    if isinstance(explicit, list):
        token_aliases = {
            "PARTITION": "%P",
            "P": "%P",
            "AVAIL": "%a",
            "A": "%a",
            "TIMELIMIT": "%l",
            "L": "%l",
            "NODES": "%D",
            "D": "%D",
            "STATE": "%t",
            "STATELONG": "%T",
            "T": "%T",
            "NODELIST": "%N",
            "N": "%N",
            "CPUS": "%c",
            "C": "%c",
            "MEMORY": "%m",
            "M": "%m",
            "GRES": "%G",
            "G": "%G",
            "FEATURES": "%f",
            "F": "%f",
            "REASON": "%E",
            "%E": "%E",
        }
        for item in explicit:
            if not isinstance(item, dict):
                continue
            partition = ""
            for key in ("PARTITION", "partition", "P"):
                if key in item:
                    partition = str(item[key])
                    break
            mapping = {}
            for key, value in item.items():
                text_key = str(key)
                upper = text_key.upper()
                mapping[text_key] = value
                mapping[upper] = value
                mapping["%" + text_key] = value
                if upper in token_aliases:
                    mapping[token_aliases[upper]] = value
                if len(text_key) == 1:
                    mapping["%" + text_key] = value
            if "STATE" in mapping and "%T" not in mapping:
                mapping["%T"] = mapping["STATE"]
            if "STATELONG" in mapping and "%t" not in mapping:
                mapping["%t"] = mapping["STATELONG"]
            if "PARTITION" in mapping and "%P" not in mapping:
                mapping["%P"] = mapping["PARTITION"]
            rows.append((partition, mapping))
    return rows


def _partition_info(state_dir):
    config = _config_for(state_dir)
    partitions = config.get("partitions")
    return partitions if isinstance(partitions, dict) else {}


def _association_rows(state_dir, user=None):
    config = _config_for(state_dir)
    rows = []
    associations = config.get("associations")
    if isinstance(associations, list):
        for item in associations:
            if not isinstance(item, dict):
                continue
            account = item.get("account", "")
            qos = item.get("qos", "")
            row_user = item.get("user", _user())
            if user is not None and str(row_user) != str(user):
                continue
            rows.append(
                {
                    "Account": account,
                    "User": row_user,
                    "Partition": item.get("partition", ""),
                    "QOS": "" if qos is None else qos,
                    "DefaultQOS": item.get("default_qos", qos or ""),
                    "DefaultAccount": (
                        "Yes" if item.get("default", False) else "No"
                    ),
                    "Default": (
                        "Yes" if item.get("default", False) else "No"
                    ),
                    "Cluster": item.get("cluster", _cluster()),
                    "Parent": item.get("parent", "root"),
                    "Shares": item.get("shares", "1"),
                    "Priority": item.get("priority", ""),
                    "_default": bool(item.get("default", False)),
                }
            )
    return rows


def _default_accounting_row(job):
    stamp = job.get("submitted_at", _now())
    return {
        "JobID": str(job.get("id", "")),
        "JobName": job.get("name", ""),
        "State": job.get("state", "PENDING"),
        "User": job.get("user", ""),
        "UID": job.get("uid", ""),
        "Account": job.get("account", ""),
        "QOS": job.get("qos", ""),
        "Partition": job.get("partition", ""),
        "Cluster": job.get("cluster", _cluster()),
        "Comment": job.get("comment") or "",
        "Submit": stamp,
        "Start": job.get("started_at") or "",
        "End": job.get("completed_at") or "",
        "Elapsed": "00:00:00",
        "NodeList": job.get("node_list", "fake-node"),
        "ExitCode": "0:0",
        "TimedOut": job.get("timed_out", "0"),
        "DerivedExitCode": job.get("derived_exit_code", "0:0"),
        "Reason": job.get("reason", ""),
        "AllocCPUS": (job.get("params") or {}).get("cpus-per-task", "1"),
        "AllocGPUS": (job.get("params") or {}).get("gpus", "0"),
        "ReqCPUS": (job.get("params") or {}).get("cpus-per-task", "1"),
        "ReqMem": (job.get("params") or {}).get("mem", ""),
        "WorkDir": job.get("workdir", ""),
        "EstimatedStart": job.get("estimated_start", ""),
        "_steps": job.get("steps", []),
    }


def _accounting_rows(state_dir):
    config = _config_for(state_dir)
    rows = []
    explicit = config.get("accounting_rows")
    if isinstance(explicit, list):
        for item in explicit:
            if isinstance(item, dict):
                rows.append(dict(item))
    with _snapshot(state_dir) as state:
        jobs = sorted(
            state.get("jobs", {}).values(), key=lambda job: job.get("id", 0)
        )
    if not explicit:
        for job in jobs:
            rows.append(_default_accounting_row(job))
    return rows


# ---------------------------------------------------------------------------
# sbatch
# ---------------------------------------------------------------------------


def _job_name(options, script_path, wrap):
    name = _last(options, "job-name")
    if name:
        return str(name)
    if script_path:
        return os.path.basename(script_path)
    if wrap:
        return "wrap"
    return "sbatch"


def _read_script(path):
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except OSError:
        return ""


def _barrier_wait():
    barrier_dir = _env("FAKE_SLURM_BARRIER_DIR")
    count = _int_env("FAKE_SLURM_BARRIER_N", 0)
    if not barrier_dir or count <= 1:
        return
    os.makedirs(barrier_dir, exist_ok=True)
    marker = os.path.join(
        barrier_dir, "arrive-%d-%s" % (os.getpid(), uuid.uuid4().hex[:8])
    )
    with open(marker, "w", encoding="utf-8"):
        pass
    release = os.path.join(barrier_dir, "release")
    deadline = time.monotonic() + _float_env("FAKE_SLURM_BARRIER_TIMEOUT", 10.0)
    while time.monotonic() < deadline:
        if os.path.exists(release):
            return
        arrivals = [
            name for name in os.listdir(barrier_dir) if name.startswith("arrive-")
        ]
        if len(arrivals) >= count:
            try:
                fd = os.open(release, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
                os.close(fd)
            except FileExistsError:
                pass
            return
        time.sleep(0.002)
    # Timeout: proceed rather than wedge the caller; the log still records it.


def _cmd_sbatch(state_dir, argv):
    args = argv[1:]
    test_only = any(
        arg == "--test-only" or arg.startswith("--test-only=") for arg in args
    )
    config = _config_for(state_dir)
    forbid_real = bool(config.get("forbid_real_submission")) or _truthy(
        "FAKE_SLURM_FORBID_REAL_SUBMISSION"
    )
    if forbid_real and not test_only:
        os.makedirs(state_dir, exist_ok=True)
        with open(
            os.path.join(state_dir, "VIOLATION-real-submission"),
            "a",
            encoding="utf-8",
        ) as fh:
            fh.write(" ".join(str(item) for item in argv) + "\n")
        _append_log(
            state_dir,
            "sbatch",
            argv,
            result="forbidden",
            exit_code=99,
            error="real submission forbidden during validation",
            test_only=False,
        )
        sys.stderr.write(
            "fake_slurm: real submission is forbidden during validation\n"
        )
        return 99

    delay = _float_env("FAKE_SLURM_SUBMIT_DELAY", 0.0)
    if not test_only:
        if delay > 0:
            time.sleep(delay)
        _barrier_wait()

    options, positional = _parse_options(
        args, _SBATCH_VALUE_OPTS, _SBATCH_SHORT_VALUE
    )
    parsable = _as_bool(_last(options, "parsable", False))
    wrap = _last(options, "wrap")
    script_path = positional[-1] if positional else None
    if wrap:
        script_body = str(wrap)
        script_path = None
    elif script_path is not None:
        script_body = _read_script(script_path)
    else:
        script_body = _INVOCATION.get("stdin", "")
        if not script_body:
            _append_log(
                state_dir,
                "sbatch",
                argv,
                result="error",
                exit_code=1,
                error="no batch script or --wrap",
                test_only=test_only,
            )
            sys.stderr.write(
                "sbatch: error: No job script or --wrap was specified\n"
            )
            return 1

    comment = _last(options, "comment")
    params = {}
    for key, values in options.items():
        params[key] = values[-1] if len(values) == 1 else list(values)
    cluster = (
        _last(options, "clusters")
        or _last(options, "cluster")
        or _cluster()
    )
    cluster = str(cluster)
    partition = str(_last(options, "partition", _partition()))
    user = str(_last(options, "user", _user()))
    name = _job_name(options, script_path, wrap)
    if test_only:
        _append_log(
            state_dir,
            "sbatch",
            argv,
            result="test-only",
            exit_code=0,
            test_only=True,
            real_submission=False,
            script_path=script_path,
            script_body=script_body,
            name=name,
            partition=partition,
            cluster=cluster,
            comment=None if comment is None else str(comment),
            params=params,
        )
        sys.stdout.write("sbatch: Job validation passed (test-only)\n")
        return 0
    max_active = _int_env(
        "FAKE_SLURM_MAX_ACTIVE", _int_env("FAKE_SLURM_MAX_JOBS", 0)
    )

    rejected = False
    job_id = None
    with _transaction(state_dir) as state:
        active = sum(
            1
            for job in state["jobs"].values()
            if job.get("state") in ACTIVE_STATES
        )
        if max_active > 0 and active >= max_active:
            rejected = True
        else:
            job_id = int(state["next_id"])
            state["next_id"] = job_id + 1
            stamp = _now()
            state_value = "RUNNING" if _truthy("FAKE_SLURM_AUTO_LAUNCH") else "PENDING"
            state["jobs"][str(job_id)] = {
                "id": job_id,
                "state": state_value,
                "name": name,
                "user": user,
                "cluster": cluster,
                "partition": partition,
                "script_path": script_path,
                "script_body": script_body,
                "comment": None if comment is None else str(comment),
                "params": params,
                "argv": list(argv),
                "submitted_at": stamp,
                "updated_at": stamp,
                "started_at": stamp if state_value == "RUNNING" else None,
                "cancelled_at": None,
                "completed_at": None,
                "late_ready_at": None,
                "late_ready_after_cancel": False,
            }

    if rejected:
        _append_log(
            state_dir,
            "sbatch",
            argv,
            result="rejected",
            exit_code=1,
            reason="max-active",
            max_active=max_active,
        )
        sys.stderr.write(
            "sbatch: error: Batch job submission failed: "
            "queue is full (max active jobs %d)\n" % max_active
        )
        return 1

    _append_log(
        state_dir,
        "sbatch",
        argv,
        result="ok",
        exit_code=0,
        job_id=job_id,
        cluster=cluster,
        comment=None if comment is None else str(comment),
    )
    if parsable:
        sys.stdout.write("%d;%s\n" % (job_id, cluster))
    else:
        sys.stdout.write("Submitted batch job %d\n" % job_id)
    return 0


# ---------------------------------------------------------------------------
# squeue
# ---------------------------------------------------------------------------


_SQUEUE_VALUE_OPTS = frozenset(
    {
        "user",
        "format",
        "clusters",
        "cluster",
        "jobs",
        "job",
        "states",
        "state",
        "name",
        "partition",
        "sort",
        "nodelist",
        "account",
        "qos",
    }
)

_SQUEUE_SHORT_VALUE = {
    "u": "user",
    "o": "format",
    "M": "clusters",
    "j": "jobs",
    "t": "states",
    "p": "partition",
    "n": "name",
    "A": "account",
    "q": "qos",
}


def _job_row(job):
    state = job.get("state", "PENDING")
    params = job.get("params") or {}
    return {
        "%i": job.get("id", ""),
        "%A": job.get("id", ""),
        "%T": state,
        "%t": SHORT_STATES.get(state, state[:2]),
        "%j": job.get("name", ""),
        "%u": job.get("user", ""),
        "%P": job.get("partition", ""),
        "%C": params.get("cpus-per-task", "1"),
        "%D": params.get("nodes", "1"),
        "%M": "0:00",
        "%R": "(Resources)" if state not in ("RUNNING", "COMPLETING") else "fake-node",
        "%r": "Resources" if state not in ("RUNNING", "COMPLETING") else "",
        "%N": "fake-node" if state in ("RUNNING", "COMPLETING") else "",
        "%k": job.get("comment") or "",
        "%l": params.get("time", ""),
        "%S": job.get("started_at") or "",
        "%V": job.get("submitted_at") or "",
        "%Z": job.get("workdir", ""),
    }


def _cmd_squeue(state_dir, argv):
    args = argv[1:]
    options, _positional = _parse_options(
        args, _SQUEUE_VALUE_OPTS, _SQUEUE_SHORT_VALUE
    )
    noheader = _as_bool(_last(options, "noheader", False)) or _as_bool(
        _last(options, "h", False)
    )
    show_all = _as_bool(_last(options, "all", False)) or _as_bool(
        _last(options, "a", False)
    )
    fmt = _last(options, "format")
    user = _last(options, "user")
    clusters = _last(options, "clusters") or _last(options, "cluster")
    jobs_arg = _last(options, "jobs") or _last(options, "job")
    states_arg = _last(options, "states") or _last(options, "state")
    name = _last(options, "name")
    partition = _last(options, "partition")
    config = _config_for(state_dir)
    missing_mode = str(
        config.get("squeue_missing_job_mode", "error") or "error"
    ).lower()
    if missing_mode not in ("error", "empty"):
        missing_mode = "error"

    selected_states = None
    states_requested_all = False
    if states_arg:
        requested_states = {
            part.strip().upper() for part in str(states_arg).split(",") if part.strip()
        }
        if "ALL" in requested_states:
            states_requested_all = True
        else:
            selected_states = requested_states
    selected_clusters = None
    if clusters:
        selected_clusters = {
            part.strip() for part in str(clusters).split(",") if part.strip()
        }
    selected_jobs = None
    if jobs_arg:
        selected_jobs = {
            part.strip() for part in str(jobs_arg).split(",") if part.strip()
        }
    hidden_states = {
        str(item).strip().upper()
        for item in (config.get("squeue_hidden_states") or [])
        if str(item).strip()
    }
    partitions = config.get("partitions")
    if not isinstance(partitions, dict):
        partitions = {}

    def _partition_hidden(part_name):
        part_cfg = partitions.get(str(part_name))
        if not isinstance(part_cfg, dict):
            return False
        value = part_cfg.get("hidden", False)
        return value is True or str(value).strip().lower() in (
            "1",
            "true",
            "yes",
            "on",
        )

    with _snapshot(state_dir) as state:
        jobs = sorted(state["jobs"].values(), key=lambda job: job.get("id", 0))

    # Real Slurm rejects an unknown/purged ``-j`` id with a bounded nonzero
    # error instead of an empty success.  Fixtures can opt into the
    # historical empty-success behavior with squeue_missing_job_mode="empty".
    if selected_jobs is not None and missing_mode == "error":
        known_ids = {str(job.get("id")) for job in jobs}
        if any(job_id not in known_ids for job_id in selected_jobs):
            sys.stderr.write(
                "slurm_load_jobs error: Invalid job id specified\n"
            )
            _append_log(
                state_dir,
                "squeue",
                argv,
                result="error",
                exit_code=1,
                error="invalid job id specified",
                requested=sorted(selected_jobs),
            )
            return 1

    rows = []
    for job in jobs:
        job_state = str(job.get("state", "PENDING"))
        job_state_upper = job_state.upper()
        if selected_states is not None:
            if job_state_upper not in selected_states:
                continue
        elif job_state_upper in TERMINAL_STATES and not states_requested_all:
            continue
        if (
            job_state_upper in hidden_states
            and not (
                show_all
                or states_requested_all
                or selected_jobs is not None
            )
        ):
            continue
        if user is not None and job.get("user") != str(user):
            continue
        if selected_clusters is not None and job.get("cluster") not in selected_clusters:
            continue
        if selected_jobs is not None and str(job.get("id")) not in selected_jobs:
            continue
        if name is not None and job.get("name") != str(name):
            continue
        job_partitions = str(job.get("partition", "")).split(",")
        if partition is not None:
            if str(partition) not in job_partitions:
                continue
        if (
            any(_partition_hidden(item) for item in job_partitions)
            and not (
                show_all
                or selected_jobs is not None
                or (
                    partition is not None
                    and str(partition) in job_partitions
                )
            )
        ):
            continue
        rows.append(job)

    lines = []
    if fmt:
        if not noheader:
            lines.append(_render_format(str(fmt), SQUEUE_LABELS))
        for job in rows:
            lines.append(_render_format(str(fmt), _job_row(job)))
    else:
        if not noheader:
            lines.append("JOBID PARTITION NAME USER ST TIME NODES NODELIST(REASON)")
        for job in rows:
            row = _job_row(job)
            lines.append(
                "{id} {partition} {name} {user} {short} {time} {nodes} {nodelist}".format(
                    id=row["%i"],
                    partition=row["%P"],
                    name=row["%j"],
                    user=row["%u"],
                    short=row["%t"],
                    time=row["%M"],
                    nodes=row["%D"],
                    nodelist=row["%R"],
                )
            )

    if lines:
        sys.stdout.write("\n".join(lines) + "\n")
    _append_log(
        state_dir,
        "squeue",
        argv,
        result="ok",
        exit_code=0,
        jobs=[job.get("id") for job in rows],
    )
    return 0


# ---------------------------------------------------------------------------
# scancel
# ---------------------------------------------------------------------------


def _cmd_scancel(state_dir, argv):
    args = argv[1:]
    options, positional = _parse_options(
        args,
        frozenset(
            {
                "user",
                "name",
                "state",
                "signal",
                "account",
                "qos",
                "partition",
                "nodelist",
                "clusters",
                "cluster",
            }
        ),
        {"u": "user", "n": "name", "t": "state", "s": "signal", "M": "clusters"},
    )
    ids = set()
    for item in positional:
        for part in str(item).split(","):
            part = part.strip()
            if part:
                ids.add(part)
    user = _last(options, "user")
    name = _last(options, "name")
    state_filter = _last(options, "state")
    clusters = _last(options, "clusters") or _last(options, "cluster")
    selected_clusters = None
    if clusters:
        selected_clusters = {
            part.strip() for part in str(clusters).split(",") if part.strip()
        }
    selected_states = None
    if state_filter:
        selected_states = {
            part.strip().upper()
            for part in str(state_filter).split(",")
            if part.strip()
        }

    cancelled = []
    with _transaction(state_dir) as state:
        default_cluster = str(state.get("cluster", _cluster()))
        for key, job in state["jobs"].items():
            if ids and key not in ids:
                continue
            job_cluster = job.get("cluster")
            if job_cluster is None:
                job_cluster = default_cluster
            if (
                selected_clusters is not None
                and str(job_cluster) not in selected_clusters
            ):
                continue
            if user is not None and job.get("user") != str(user):
                continue
            if name is not None and job.get("name") != str(name):
                continue
            if selected_states is not None and job.get("state") not in selected_states:
                continue
            if job.get("state") == "CANCELLED":
                continue
            stamp = _now()
            job["state"] = "CANCELLED"
            job["cancelled_at"] = stamp
            job["updated_at"] = stamp
            cancelled.append(job.get("id"))

    if ids and not cancelled and (
        user is None and name is None and state_filter is None
        or selected_clusters is not None
    ):
        _append_log(
            state_dir,
            "scancel",
            argv,
            result="error",
            exit_code=1,
            error="no matching job",
            requested=sorted(ids),
            clusters=sorted(selected_clusters) if selected_clusters else None,
        )
        sys.stderr.write(
            "scancel: error: Invalid job id specification %s\n"
            % ",".join(sorted(ids))
        )
        return 1

    _append_log(
        state_dir,
        "scancel",
        argv,
        result="ok",
        exit_code=0,
        cancelled=cancelled,
        clusters=sorted(selected_clusters) if selected_clusters else None,
    )
    return 0


# ---------------------------------------------------------------------------
# srun
# ---------------------------------------------------------------------------


def _cmd_srun(state_dir, argv):
    args = argv[1:]
    options, positional = _parse_options(
        args,
        frozenset(
            {
                "jobid",
                "job-name",
                "ntasks",
                "nodes",
                "cpus-per-task",
                "gpus",
                "partition",
                "clusters",
                "chdir",
                "export",
                "input",
                "output",
                "error",
                "time",
                "mem",
                "nodelist",
                "exclude",
            }
        ),
        {
            "J": "job-name",
            "n": "ntasks",
            "N": "nodes",
            "c": "cpus-per-task",
            "p": "partition",
            "w": "nodelist",
            "x": "exclude",
        },
    )
    job_id = _last(options, "jobid")
    _append_log(
        state_dir,
        "srun",
        argv,
        result="ok",
        exit_code=0,
        job_id=None if job_id is None else str(job_id),
        args=positional,
    )
    if _truthy("FAKE_SLURM_SRUN_EXEC") and positional:
        os.execvp(positional[0], positional)
    return 0


# ---------------------------------------------------------------------------
# sinfo
# ---------------------------------------------------------------------------


_SINFO_VALUE_OPTS = frozenset(
    {"format", "partition", "clusters", "cluster", "nodes", "nodelist", "sort"}
)
_SINFO_SHORT_VALUE = {"o": "format", "p": "partition", "M": "clusters", "n": "nodes"}


def _cmd_sinfo(state_dir, argv):
    args = argv[1:]
    options, _positional = _parse_options(
        args, _SINFO_VALUE_OPTS, _SINFO_SHORT_VALUE
    )
    noheader = _as_bool(_last(options, "noheader", False)) or _as_bool(
        _last(options, "h", False)
    )
    show_all = _as_bool(_last(options, "all", False)) or _as_bool(
        _last(options, "a", False)
    )
    partition = _last(options, "partition")
    if show_all and partition:
        _append_log(
            state_dir,
            "sinfo",
            argv,
            result="error",
            exit_code=1,
            error="conflicting options -a and -p",
            partition=str(partition),
        )
        sys.stderr.write(
            "sinfo: error: Conflicting options, -a and -p, specified. "
            "Please choose one or the other.\n"
        )
        return 1
    fmt = _last(options, "format")
    clusters_arg = _last(options, "clusters") or _last(options, "cluster")
    selected_clusters = None
    if clusters_arg:
        selected_clusters = {
            part.strip()
            for part in str(clusters_arg).split(",")
            if part.strip()
        }

    def _default_cluster():
        try:
            with _snapshot(state_dir) as state:
                return str(state.get("cluster", _cluster()))
        except (OSError, ValueError):
            return _cluster()

    configured = _configured_sinfo_rows(state_dir)
    lines = []
    if configured:
        rows = configured
        if selected_clusters is not None:
            partitions = _partition_info(state_dir)
            default_cluster = _default_cluster()
            filtered = []
            for part, row in rows:
                part_cfg = (
                    partitions.get(str(part))
                    if isinstance(partitions, dict)
                    else None
                )
                row_cluster = None
                if isinstance(part_cfg, dict) and part_cfg.get("cluster") is not None:
                    row_cluster = str(part_cfg.get("cluster"))
                elif isinstance(row, dict):
                    if row.get("Cluster") is not None:
                        row_cluster = str(row.get("Cluster"))
                    elif row.get("cluster") is not None:
                        row_cluster = str(row.get("cluster"))
                    else:
                        for key, value in row.items():
                            if str(key).lower() in ("%{cluster}", "cluster"):
                                row_cluster = str(value)
                                break
                if row_cluster is None:
                    row_cluster = default_cluster
                if row_cluster in selected_clusters:
                    filtered.append((part, row))
            rows = filtered
        partitions = _partition_info(state_dir)

        def _hidden_partition(part_name, row):
            part_cfg = partitions.get(str(part_name))
            if not isinstance(part_cfg, dict) and isinstance(row, dict):
                part_cfg = partitions.get(str(row.get("%P", part_name)))
            if isinstance(part_cfg, dict):
                value = part_cfg.get("hidden", False)
                if value is True or str(value).strip().lower() in (
                    "1",
                    "true",
                    "yes",
                    "on",
                ):
                    return True
            if isinstance(row, dict):
                value = row.get("hidden", row.get("HIDDEN", False))
                if value is True or str(value).strip().lower() in (
                    "1",
                    "true",
                    "yes",
                    "on",
                ):
                    return True
            return False

        if partition:
            rows = [
                (part, row)
                for part, row in rows
                if str(row.get("%P", part)) == str(partition)
                or str(part) == str(partition)
            ]
        if not show_all:
            filtered = []
            for part, row in rows:
                row_part = str(row.get("%P", part)) if isinstance(row, dict) else str(part)
                if _hidden_partition(part, row) and not (
                    partition is not None
                    and str(partition) in (str(part), row_part)
                ):
                    continue
                filtered.append((part, row))
            rows = filtered
        if fmt:
            if not noheader:
                lines.append(_render_format(str(fmt), SINFO_LABELS))
            for _part, row in rows:
                lines.append(_render_format(str(fmt), row))
        else:
            if not noheader:
                lines.append("PARTITION AVAIL TIMELIMIT NODES STATE NODELIST")
            for _part, row in rows:
                lines.append(
                    "{P} {a} {l} {D} {t} {N}".format(
                        P=row.get("%P", ""),
                        a=row.get("%a", "up"),
                        l=row.get("%l", "infinite"),
                        D=row.get("%D", 1),
                        t=row.get("%t", "idle"),
                        N=row.get("%N", ""),
                    )
                )
        partition_name = str(partition) if partition else "all"
    else:
        default_cluster = _default_cluster()
        if partition:
            partition_name = str(partition)
        else:
            partition_name = default_cluster
        values = {
            "%P": partition_name,
            "%a": "up",
            "%l": "infinite",
            "%D": "1",
            "%t": "idle",
            "%T": "idle",
            "%N": "fake-node",
            "%c": "64",
            "%m": "128000",
            "%G": "",
            "%f": "",
            "%C": "0/64/0/64",
            "PARTITION": partition_name,
            "AVAIL": "up",
            "TIMELIMIT": "infinite",
            "NODES": "1",
            "STATE": "idle",
            "STATELONG": "idle",
            "NODELIST": "fake-node",
            "CPUS": "64",
            "MEMORY": "128000",
            "GRES": "",
            "FEATURES": "",
            "CPUS(A/I/O/T)": "0/64/0/64",
        }
        emit = (
            selected_clusters is None
            or default_cluster in selected_clusters
        )
        if emit and fmt:
            if not noheader:
                lines.append(_render_format(str(fmt), SINFO_LABELS))
            lines.append(_render_format(str(fmt), values))
        elif emit:
            if not noheader:
                lines.append("PARTITION AVAIL TIMELIMIT NODES STATE NODELIST")
            lines.append(
                "{partition} up infinite 1 idle fake-node".format(
                    partition=partition_name
                )
            )
    sys.stdout.write("\n".join(lines) + ("\n" if lines else ""))
    _append_log(
        state_dir,
        "sinfo",
        argv,
        result="ok",
        exit_code=0,
        partition=partition_name,
        rows=len(configured) if configured else 1,
    )
    return 0


# ---------------------------------------------------------------------------
# sacct (accounting history)
# ---------------------------------------------------------------------------

_SACCT_HELPFORMAT_BASE = (
    "JobID",
    "State",
    "Partition",
    "Account",
    "User",
    "Elapsed",
    "ExitCode",
    "Start",
    "End",
    "Submit",
    "JobName",
    "Comment",
    "Cluster",
    "NodeList",
    "DerivedExitCode",
    "Reason",
    "AllocCPUS",
    "AllocGPUS",
    "ReqCPUS",
    "ReqMem",
    "WorkDir",
    "EstimatedStart",
)
_SACCT_HELPFORMAT_TIMED_OUT = (
    _SACCT_HELPFORMAT_BASE[:14]
    + ("TimedOut",)
    + _SACCT_HELPFORMAT_BASE[14:]
)

_SACCT_VALUE_OPTS = frozenset(
    {
        "format",
        "output",
        "jobs",
        "job",
        "user",
        "uid",
        "starttime",
        "endtime",
        "clusters",
        "cluster",
        "partition",
        "account",
        "qos",
        "state",
        "nodelist",
        "delimiter",
        "name",
    }
)
_SACCT_SHORT_VALUE = {
    "j": "jobs",
    "u": "user",
    "S": "starttime",
    "E": "endtime",
    "M": "clusters",
    "o": "format",
    "s": "state",
    "A": "account",
    "q": "qos",
    "r": "partition",
    "N": "nodelist",
}


def _csv_list(value):
    if value is None:
        return None
    items = [
        part.strip()
        for part in str(value).split(",")
        if part.strip()
    ]
    return set(items) if items else None


def _sacct_field(row, name):
    key = str(name).strip()
    if key in row:
        return row[key]
    lowered = key.lower()
    for candidate, value in row.items():
        if str(candidate).lower() == lowered:
            return value
    aliases = {
        "jobid": "JobID",
        "jobname": "JobName",
        "state": "State",
        "user": "User",
        "uid": "UID",
        "account": "Account",
        "qos": "QOS",
        "partition": "Partition",
        "cluster": "Cluster",
        "comment": "Comment",
        "submit": "Submit",
        "start": "Start",
        "end": "End",
        "elapsed": "Elapsed",
        "nodelist": "NodeList",
        "exitcode": "ExitCode",
        "timedout": "TimedOut",
        "derivedexitcode": "DerivedExitCode",
        "reason": "Reason",
        "alloccpus": "AllocCPUS",
        "allocgpus": "AllocGPUS",
        "reqcpus": "ReqCPUS",
        "reqmem": "ReqMem",
        "workdir": "WorkDir",
        "estimatedstart": "EstimatedStart",
    }
    mapped = aliases.get(lowered)
    if mapped and mapped in row:
        return row[mapped]
    return ""


def _sacct_steps(rows, allocations_only):
    output = []
    for row in rows:
        steps = row.get("_steps") or row.get("steps")
        base_id = str(row.get("JobID", ""))
        if not allocations_only:
            output.append(row)
            if isinstance(steps, list):
                for step in steps:
                    if not isinstance(step, dict):
                        continue
                    step_row = dict(row)
                    step_row.update(step)
                    step_id = str(step_row.get("JobID", ""))
                    if step_id and not step_id.startswith(base_id + "."):
                        step_id = base_id + "." + step_id
                    elif not step_id:
                        step_id = base_id + ".batch"
                    step_row["JobID"] = step_id
                    output.append(step_row)
        elif "." not in base_id:
            output.append(row)
    return output


def _sacct_time_value(value, timestamp_mode):
    text = str(value)
    if timestamp_mode == "zoneless" and text.endswith("Z"):
        return text[:-1]
    return text


def _sacct_value(row, field, timestamp_mode):
    value = _sacct_field(row, field)
    if str(field).strip().lower() in ("submit", "start", "end"):
        return _sacct_time_value(value, timestamp_mode)
    return value


def _sacct_json(rows, timestamp_mode="utc"):
    jobs = []
    for row in rows:
        job_id = _sacct_field(row, "JobID")
        state = str(_sacct_field(row, "State"))
        reason = str(_sacct_field(row, "Reason"))
        try:
            numeric_id = int(str(job_id))
        except (TypeError, ValueError):
            numeric_id = str(job_id)
        entry = {
            "job_id": numeric_id,
            "name": _sacct_field(row, "JobName"),
            "user": _sacct_field(row, "User"),
            "uid": _sacct_field(row, "UID"),
            "account": _sacct_field(row, "Account"),
            "partition": _sacct_field(row, "Partition"),
            "cluster": _sacct_field(row, "Cluster") or _cluster(),
            "comment": _sacct_field(row, "Comment"),
            "state": {"current": state, "reason": reason},
            "job_state": state,
            "reason": reason,
            "nodes": _sacct_field(row, "NodeList"),
            "node_list": _sacct_field(row, "NodeList"),
            "exit_code": _sacct_field(row, "ExitCode"),
            "timed_out": _sacct_field(row, "TimedOut"),
            "derived_exit_code": _sacct_field(row, "DerivedExitCode"),
            "submit": _sacct_time_value(
                _sacct_field(row, "Submit"), timestamp_mode
            ),
            "start": _sacct_time_value(
                _sacct_field(row, "Start"), timestamp_mode
            ),
            "end": _sacct_time_value(
                _sacct_field(row, "End"), timestamp_mode
            ),
            "elapsed": _sacct_field(row, "Elapsed"),
            "alloc_cpus": _sacct_field(row, "AllocCPUS"),
            "alloc_gpus": _sacct_field(row, "AllocGPUS"),
            "req_cpus": _sacct_field(row, "ReqCPUS"),
            "req_mem": _sacct_field(row, "ReqMem"),
            "work_dir": _sacct_field(row, "WorkDir"),
            "estimated_start": _sacct_field(row, "EstimatedStart"),
        }
        jobs.append(entry)
    return {"jobs": jobs}


def _option_csv_values(options, *keys):
    """Collect comma-separated option values across alias spellings."""
    found = False
    values = []
    for key in keys:
        for raw in options.get(key, []) or []:
            if isinstance(raw, bool):
                continue
            found = True
            for part in str(raw).split(","):
                part = part.strip()
                if part and part not in values:
                    values.append(part)
    if values:
        return set(values)
    return set() if found else None


def _parse_sacct_time(value, now_epoch=None):
    """Parse a bounded Slurm sacct absolute/relative start/end time."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    now = _now_epoch() if now_epoch is None else float(now_epoch)
    lowered = text.lower()
    if lowered == "now":
        return now
    match = re.match(
        r"^now([+-])([0-9]+)(second|seconds|minute|minutes|hour|hours|day|days|week|weeks)$",
        lowered,
    )
    if match:
        sign = 1 if match.group(1) == "+" else -1
        count = int(match.group(2))
        unit = match.group(3)
        multipliers = {
            "second": 1,
            "seconds": 1,
            "minute": 60,
            "minutes": 60,
            "hour": 3600,
            "hours": 3600,
            "day": 86400,
            "days": 86400,
            "week": 604800,
            "weeks": 604800,
        }
        return now + sign * count * multipliers[unit]
    if lowered in ("today", "midnight"):
        current = datetime.datetime.fromtimestamp(now, datetime.timezone.utc)
        if lowered == "midnight":
            current = current.replace(hour=0, minute=0, second=0, microsecond=0)
        return current.timestamp()
    normalized = text
    if normalized.endswith(("Z", "z")):
        normalized = normalized[:-1] + "+00:00"
    for fmt in (
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
    ):
        try:
            parsed = datetime.datetime.strptime(normalized, fmt)
        except ValueError:
            continue
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        return parsed.timestamp()
    try:
        parsed = datetime.datetime.fromisoformat(normalized)
    except ValueError:
        parsed = None
    if parsed is not None:
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        return parsed.timestamp()
    match = re.match(r"^([0-9]{1,2}):([0-9]{2})(?::([0-9]{2}))?$", text)
    if match:
        current = datetime.datetime.fromtimestamp(now, datetime.timezone.utc)
        current = current.replace(
            hour=int(match.group(1)) % 24,
            minute=int(match.group(2)),
            second=int(match.group(3) or 0),
            microsecond=0,
        )
        return current.timestamp()
    return None


def _row_time_bounds(row, now_epoch):
    submit = _parse_sacct_time(_sacct_field(row, "Submit"), now_epoch)
    start = _parse_sacct_time(_sacct_field(row, "Start"), now_epoch)
    end = _parse_sacct_time(_sacct_field(row, "End"), now_epoch)
    row_start = start if start is not None else submit
    if row_start is None:
        row_start = end
    return row_start, end


def _cmd_sacct(state_dir, argv):
    args = argv[1:]
    options, _positional = _parse_options(
        args, _SACCT_VALUE_OPTS, _SACCT_SHORT_VALUE
    )
    config = _config_for(state_dir)
    timed_out_supported = bool(
        config.get("sacct_timed_out_supported", True)
    )
    if _as_bool(_last(options, "helpformat", False)):
        fields = (
            _SACCT_HELPFORMAT_TIMED_OUT
            if timed_out_supported
            else _SACCT_HELPFORMAT_BASE
        )
        sys.stdout.write(" ".join(fields) + "\n")
        _append_log(
            state_dir,
            "sacct",
            argv,
            result="ok",
            exit_code=0,
            helpformat=True,
            timed_out_supported=timed_out_supported,
        )
        return 0
    accounting_mode = str(config.get("accounting_mode", "ok") or "ok")
    mode = accounting_mode
    if mode == "unavailable":
        _append_log(
            state_dir, "sacct", argv, result="unavailable", exit_code=1,
            accounting_mode=mode,
        )
        sys.stderr.write("sacct: error: Slurm accounting storage is disabled\n")
        return 1
    if mode == "malformed":
        sys.stdout.write('{"jobs": [{"job_id": ')
        _append_log(
            state_dir, "sacct", argv, result="malformed", exit_code=0,
            accounting_mode=mode,
        )
        return 0
    if mode == "truncated":
        sys.stdout.write("123|RUN")
        _append_log(
            state_dir, "sacct", argv, result="truncated", exit_code=0,
            accounting_mode=mode,
        )
        return 0

    noheader = any(
        _as_bool(_last(options, key, False))
        for key in ("noheader", "n", "h")
    )
    parsable2 = any(
        _as_bool(_last(options, key, False))
        for key in ("parsable2", "P")
    )
    parsable = any(
        _as_bool(_last(options, key, False))
        for key in ("parsable", "p")
    )
    allocations_only = _as_bool(_last(options, "allocations", False)) or _as_bool(
        _last(options, "X", False)
    )
    json_mode = _as_bool(_last(options, "json", False))
    timestamp_mode = str(
        config.get("sacct_timestamp_mode", "utc") or "utc"
    ).lower()
    if timestamp_mode not in ("utc", "zoneless"):
        timestamp_mode = "utc"
    fmt = _last(options, "format") or _last(options, "output")
    if fmt and not timed_out_supported:
        requested_fields = [
            part.strip() for part in str(fmt).split(",") if part.strip()
        ]
        if any(field.lower() == "timedout" for field in requested_fields):
            sys.stderr.write(
                'sacct: error: Invalid field requested: "TimedOut"\n'
            )
            _append_log(
                state_dir,
                "sacct",
                argv,
                result="rejected",
                exit_code=1,
                accounting_mode=mode,
                field_error="TimedOut",
            )
            return 1
    delimiter = _last(options, "delimiter")
    if delimiter is None:
        delimiter = "|" if (parsable or parsable2) else " "
    else:
        delimiter = str(delimiter)

    jobs_filter = _csv_list(_last(options, "jobs") or _last(options, "job"))
    user_filter = _last(options, "user")
    uid_filter = _last(options, "uid")
    clusters_filter = _option_csv_values(options, "clusters", "cluster")
    local_only = _as_bool(_last(options, "local", False))
    if clusters_filter is None and local_only:
        clusters_filter = {_cluster()}
    partition_filter = _last(options, "partition")
    account_filter = _last(options, "account")
    qos_filter = _last(options, "qos")
    state_filter = _csv_list(_last(options, "state"))
    name_filter = _last(options, "name")
    now_epoch = _now_epoch()
    starttime_raw = _last(options, "starttime")
    endtime_raw = _last(options, "endtime")
    starttime_epoch = (
        _parse_sacct_time(starttime_raw, now_epoch)
        if starttime_raw is not None
        else None
    )
    endtime_epoch = (
        _parse_sacct_time(endtime_raw, now_epoch)
        if endtime_raw is not None
        else None
    )

    rows = _accounting_rows(state_dir)
    rows = _sacct_steps(rows, allocations_only)
    selected = []
    for row in rows:
        base_id = str(_sacct_field(row, "JobID")).split(".", 1)[0]
        if jobs_filter is not None and (
            str(_sacct_field(row, "JobID")) not in jobs_filter
            and base_id not in jobs_filter
        ):
            continue
        row_user = str(_sacct_field(row, "User"))
        if user_filter is not None and row_user != str(user_filter):
            continue
        if uid_filter is not None and str(_sacct_field(row, "UID")) != str(uid_filter):
            continue
        if row.get("private") is True and user_filter is not None and row_user != str(user_filter):
            continue
        if clusters_filter is not None:
            row_cluster = str(_sacct_field(row, "Cluster") or _cluster())
            if row_cluster not in clusters_filter:
                continue
        if partition_filter is not None and str(_sacct_field(row, "Partition")) != str(partition_filter):
            continue
        if account_filter is not None and str(_sacct_field(row, "Account")) != str(account_filter):
            continue
        if qos_filter is not None and str(_sacct_field(row, "QOS")) != str(qos_filter):
            continue
        if state_filter is not None:
            row_state = str(_sacct_field(row, "State")).split()[0].upper()
            if row_state not in {item.upper() for item in state_filter}:
                continue
        if name_filter is not None and str(_sacct_field(row, "JobName")) != str(name_filter):
            continue
        if starttime_epoch is not None or endtime_epoch is not None:
            row_start, row_end = _row_time_bounds(row, now_epoch)
            if starttime_epoch is not None and row_end is not None and row_end < starttime_epoch:
                continue
            if endtime_epoch is not None and row_start is not None and row_start > endtime_epoch:
                continue
        selected.append(row)

    if json_mode:
        payload = json.dumps(
            _sacct_json(selected, timestamp_mode), sort_keys=True
        )
        sys.stdout.write(payload + "\n")
    else:
        fields = (
            [part.strip() for part in str(fmt).split(",") if part.strip()]
            if fmt
            else ["JobID", "State", "Comment"]
        )
        lines = []
        if not noheader:
            lines.append(delimiter.join(fields))
        for row in selected:
            values = [
                str(_sacct_value(row, field, timestamp_mode))
                for field in fields
            ]
            line = delimiter.join(values)
            if parsable and not parsable2:
                line += delimiter
            lines.append(line)
        if lines:
            sys.stdout.write("\n".join(lines) + "\n")
    _append_log(
        state_dir,
        "sacct",
        argv,
        result="ok",
        exit_code=0,
        accounting_mode=mode,
        rows=len(selected),
        json=json_mode,
        format=None if fmt is None else str(fmt),
        jobs=sorted(jobs_filter) if jobs_filter else None,
    )
    return 0


# ---------------------------------------------------------------------------
# sacctmgr (read-only associations)
# ---------------------------------------------------------------------------

_SACCTMGR_VALUE_OPTS = frozenset(
    {
        "format",
        "output",
        "account",
        "user",
        "qos",
        "partition",
        "clusters",
        "cluster",
        "name",
        "where",
    }
)
_SACCTMGR_SHORT_VALUE = {
    "o": "format",
    "A": "account",
    "u": "user",
    "q": "qos",
    "M": "clusters",
}
_SACCTMGR_READ_OBJECTS = {
    "assoc",
    "assocs",
    "association",
    "associations",
    "account",
    "accounts",
    "user",
    "users",
    "qos",
    "cluster",
}
_SACCTMGR_MUTATING = {
    "add",
    "create",
    "delete",
    "remove",
    "modify",
    "update",
    "load",
    "clear",
    "rename",
    "set",
    "dump",
}
_SACCTMGR_DEFAULT_FIELDS = ["Account", "User", "Partition", "QOS", "DefaultQOS"]
_SACCTMGR_ALIASES = {
    "account": "Account",
    "user": "User",
    "partition": "Partition",
    "qos": "QOS",
    "defaultqos": "DefaultQOS",
    "defaultaccount": "DefaultAccount",
    "cluster": "Cluster",
    "parent": "Parent",
    "shares": "Shares",
    "priority": "Priority",
}


def _sacctmgr_value(row, field):
    key = str(field).strip()
    if key in row:
        return row[key]
    mapped = _SACCTMGR_ALIASES.get(key.lower())
    if mapped and mapped in row:
        return row[mapped]
    for candidate, value in row.items():
        if str(candidate).lower() == key.lower():
            return value
    return ""


def _cmd_sacctmgr(state_dir, argv):
    args = argv[1:]
    config = _config_for(state_dir)
    mode = str(config.get("sacctmgr_mode", "ok") or "ok")
    if mode == "unavailable":
        _append_log(
            state_dir, "sacctmgr", argv, result="unavailable", exit_code=1,
            sacctmgr_mode=mode,
        )
        sys.stderr.write(
            "sacctmgr: error: Slurm accounting storage is disabled\n"
        )
        return 1
    if mode in ("malformed", "truncated"):
        sys.stdout.write(
            '{"associations": [' if mode == "malformed" else "Account|User"
        )
        _append_log(
            state_dir, "sacctmgr", argv, result=mode, exit_code=0,
            sacctmgr_mode=mode,
        )
        return 0
    options, positional = _parse_options(
        args, _SACCTMGR_VALUE_OPTS, _SACCTMGR_SHORT_VALUE
    )
    positional = [str(item) for item in positional]
    if not positional:
        sys.stderr.write("sacctmgr: error: no subcommand given\n")
        _append_log(
            state_dir, "sacctmgr", argv, result="rejected", exit_code=1,
            error="no subcommand",
        )
        return 1
    sub = positional[0].lower()
    if sub in _SACCTMGR_MUTATING:
        sys.stderr.write(
            "sacctmgr: error: read-only fake rejects %s\n" % positional[0]
        )
        _append_log(
            state_dir, "sacctmgr", argv, result="rejected", exit_code=1,
            subcommand=sub, error="read-only fake",
        )
        return 1
    if sub not in ("show", "list"):
        sys.stderr.write(
            "sacctmgr: error: unsupported subcommand %r\n" % positional[0]
        )
        _append_log(
            state_dir, "sacctmgr", argv, result="rejected", exit_code=1,
            subcommand=sub, error="unknown subcommand",
        )
        return 1
    if len(positional) < 2:
        sys.stderr.write("sacctmgr: error: show requires an object\n")
        _append_log(
            state_dir, "sacctmgr", argv, result="rejected", exit_code=1,
            subcommand=sub, error="missing object",
        )
        return 1
    obj = positional[1].lower()
    if obj not in _SACCTMGR_READ_OBJECTS:
        sys.stderr.write(
            "sacctmgr: error: unsupported read-only object %r\n" % positional[1]
        )
        _append_log(
            state_dir, "sacctmgr", argv, result="rejected", exit_code=1,
            subcommand=sub, object=obj, error="unknown object",
        )
        return 1

    # Parse optional simple `where field=value ...` pairs.
    where_fields = {}
    rest = positional[2:]
    positional_format = None
    index = 0
    while index < len(rest):
        token = rest[index]
        lower_token = token.lower()
        if lower_token == "where":
            index += 1
            continue
        if lower_token.startswith("format="):
            positional_format = token.split("=", 1)[1]
            index += 1
            continue
        if "=" in token:
            key, value = token.split("=", 1)
            key = key.lower()
            if key == "clusters":
                key = "cluster"
            if key == "cluster":
                existing = where_fields.get("cluster")
                where_fields["cluster"] = (
                    "%s,%s" % (existing, value) if existing else value
                )
            else:
                where_fields[key] = value
        index += 1
    for key in ("account", "user", "qos", "partition"):
        value = _last(options, key)
        if value is not None:
            where_fields[key] = str(value)
        elif key in where_fields:
            where_fields[key] = str(where_fields[key])
    cluster_values = []
    for raw in list(options.get("clusters", []) or []) + list(
        options.get("cluster", []) or []
    ):
        if not isinstance(raw, bool):
            cluster_values.append(str(raw))
    if "cluster" in where_fields:
        cluster_values.append(str(where_fields["cluster"]))
    cluster_filter = None
    if cluster_values:
        cluster_filter = set()
        for raw in cluster_values:
            for part in raw.split(","):
                part = part.strip()
                if part:
                    cluster_filter.add(part)
    rows = _association_rows(
        state_dir,
        user=where_fields.get("user"),
    )
    selected = []
    for row in rows:
        if "account" in where_fields and str(row.get("Account", "")) != where_fields["account"]:
            continue
        if "qos" in where_fields and str(row.get("QOS", "")) != where_fields["qos"]:
            continue
        if "partition" in where_fields and str(row.get("Partition", "")) != where_fields["partition"]:
            continue
        if cluster_filter is not None and str(row.get("Cluster", "")) not in cluster_filter:
            continue
        selected.append(row)

    if obj in ("account", "accounts"):
        seen = set()
        unique = []
        for row in selected:
            account = str(row.get("Account", ""))
            if account in seen:
                continue
            seen.add(account)
            unique.append(row)
        selected = unique

    fmt = (
        _last(options, "format")
        or _last(options, "output")
        or positional_format
    )
    fields = (
        [part.strip() for part in str(fmt).split(",") if part.strip()]
        if fmt
        else list(_SACCTMGR_DEFAULT_FIELDS)
    )
    noheader = any(
        _as_bool(_last(options, key, False)) for key in ("noheader", "n")
    )
    parsable = any(
        _as_bool(_last(options, key, False))
        for key in ("parsable", "p", "parsable2", "P")
    )
    delimiter = "|" if parsable else " "
    lines = []
    if not noheader:
        lines.append(delimiter.join(fields))
    for row in selected:
        lines.append(
            delimiter.join(
                str(_sacctmgr_value(row, field)) for field in fields
            )
        )
    if lines:
        sys.stdout.write("\n".join(lines) + "\n")
    _append_log(
        state_dir,
        "sacctmgr",
        argv,
        result="ok",
        exit_code=0,
        subcommand=sub,
        object=obj,
        rows=len(selected),
        format=None if fmt is None else str(fmt),
        filters=where_fields,
    )
    return 0


# ---------------------------------------------------------------------------
# scontrol (read-only partition/node/job show; no show config)
# ---------------------------------------------------------------------------


def _scontrol_bool(value):
    return "YES" if value else "NO"


def _scontrol_partition_lines(partition_name, part_cfg):
    nodes = _partition_nodes(part_cfg)
    node_names = [str(node.get("name", "")) for node in nodes]
    total_cpus = 0
    for node in nodes:
        total_cpus += _node_row(partition_name, part_cfg, node)["CPUS"]
    default_time = _format_timelimit(
        part_cfg.get("default_time_minutes", part_cfg.get("max_time_minutes"))
    )
    max_time = _format_timelimit(part_cfg.get("max_time_minutes"))
    features = part_cfg.get("features") or []
    lines = [
        "PartitionName=%s" % partition_name,
        "   AllowGroups=ALL AllowAccounts=ALL AllowQos=ALL",
        "   AllocNodes=ALL Default=%s"
        % _scontrol_bool(part_cfg.get("default", False)),
        "   DefaultTime=%s MaxTime=%s" % (default_time, max_time),
        "   Nodes=%s"
        % ",".join(node_names)
        if node_names
        else "   Nodes=",
        "   TotalCPUs=%d TotalNodes=%d" % (total_cpus, len(nodes)),
        "   State=%s" % str(part_cfg.get("state", "UP")).upper(),
        "   Features=%s" % ",".join(str(item) for item in features),
        "   MemorySemantics=%s"
        % part_cfg.get("memory_semantics", "per-node"),
        "   MaxNodes=%s" % part_cfg.get("max_nodes", ""),
    ]
    extra = part_cfg.get("extra")
    if isinstance(extra, dict):
        for key, value in extra.items():
            lines.append("   %s=%s" % (key, value))
    return lines


def _scontrol_node_line(node, partitions):
    partition_cfg = {"features": [], "gpu_type": None, "memory_semantics": "per-node"}
    if partitions:
        partition_cfg = dict(partitions[0][1])
    row = _node_row(
        str(partitions[0][0]) if partitions else "",
        partition_cfg,
        node,
    )
    cpus = int(row["CPUS"])
    sockets = int(node.get("sockets") or 1)
    threads = int(node.get("threads_per_core") or 1)
    cores = node.get("cores_per_socket")
    if cores is None:
        cores = max(1, cpus // max(1, sockets * threads))
    alloc_cpus = row["%C"].split("/")[0]
    memory = node.get("memory_mib")
    parts = [
        "NodeName=%s" % node.get("name", ""),
        "Arch=x86_64",
        "CoresPerSocket=%d" % int(cores),
        "CPUAlloc=%s" % alloc_cpus,
        "CPUEfctv=%d" % cpus,
        "CPUTot=%d" % cpus,
        "CPUs=%d" % cpus,
        "Sockets=%d" % sockets,
        "ThreadsPerCore=%d" % threads,
        "State=%s" % row["%T"].upper(),
        "Partitions=%s"
        % ",".join(str(item[0]) for item in partitions),
    ]
    if row["%G"]:
        parts.append("Gres=%s" % row["%G"])
    if memory is not None:
        parts.append("RealMemory=%d" % int(memory))
        if node.get("alloc_memory_mib") is not None:
            parts.append("AllocMem=%d" % int(node["alloc_memory_mib"]))
    if row["%f"]:
        parts.append("Features=%s" % row["%f"])
    if node.get("reason"):
        parts.append("Reason=%s" % node["reason"])
    if node.get("alloc_gpus") is not None:
        parts.append("GresUsed=gpu:%s" % node["alloc_gpus"])
    extra = node.get("extra")
    if isinstance(extra, dict):
        for key, value in extra.items():
            parts.append("%s=%s" % (key, value))
    return " ".join(str(item) for item in parts)


def _scontrol_job_lines(job):
    params = job.get("params") or {}
    user = job.get("user", "")
    lines = [
        "JobId=%s JobName=%s" % (job.get("id", ""), job.get("name", "")),
        "   UserId=%s(%s) GroupId=%s(%s)"
        % (user, job.get("uid", ""), user, job.get("uid", "")),
        "   Partition=%s Account=%s QOS=%s"
        % (
            job.get("partition", ""),
            job.get("account", ""),
            job.get("qos", ""),
        ),
        "   JobState=%s Reason=%s"
        % (
            str(job.get("state", "PENDING")).upper(),
            job.get("reason", "None"),
        ),
        "   Comment=%s" % (job.get("comment") or ""),
        "   SubmitTime=%s" % (job.get("submitted_at") or ""),
        "   StartTime=%s" % (job.get("started_at") or "Unknown"),
        "   EligibleTime=%s" % (job.get("eligible_at") or "Unknown"),
        "   NumNodes=%s NumCPUs=%s"
        % (
            params.get("nodes", "1"),
            params.get("cpus-per-task", "1"),
        ),
        "   NodeList=%s" % (job.get("node_list") or ""),
        "   WorkDir=%s" % (job.get("workdir") or ""),
    ]
    if job.get("estimated_start") not in (None, ""):
        lines.append("   EstimatedStartTime=%s" % job["estimated_start"])
    if job.get("estimated_start") is not None and job.get("reason"):
        lines.append("   Reason=%s" % job["reason"])
    return lines


def _cmd_scontrol(state_dir, argv):
    args = argv[1:]
    options, positional = _parse_options(
        args,
        frozenset({"format", "partition", "nodes", "job"}),
        {"p": "partition", "n": "nodes", "j": "job"},
    )
    positional = [str(item) for item in positional]
    if not positional:
        sys.stderr.write("scontrol: error: no subcommand given\n")
        _append_log(
            state_dir, "scontrol", argv, result="rejected", exit_code=1,
            error="no subcommand",
        )
        return 1
    sub = positional[0].lower()
    if sub != "show":
        sys.stderr.write(
            "scontrol: error: unsupported read-only subcommand %r\n"
            % positional[0]
        )
        _append_log(
            state_dir, "scontrol", argv, result="rejected", exit_code=1,
            subcommand=sub, error="unsupported subcommand",
        )
        return 1
    if len(positional) < 2:
        sys.stderr.write("scontrol: error: show requires an object\n")
        _append_log(
            state_dir, "scontrol", argv, result="rejected", exit_code=1,
            subcommand="show", error="missing object",
        )
        return 1
    obj_raw = positional[1].lower()
    names = set(positional[2:])
    if obj_raw == "config":
        sys.stderr.write(
            "scontrol: error: show config is disabled on this site\n"
        )
        _append_log(
            state_dir, "scontrol", argv, result="denied", exit_code=1,
            subcommand="show", object="config", denied="show config",
        )
        return 1
    obj_map = {
        "partition": "partition",
        "partitions": "partition",
        "node": "node",
        "nodes": "node",
        "job": "job",
        "jobs": "job",
    }
    obj = obj_map.get(obj_raw)
    if obj is None:
        sys.stderr.write(
            "scontrol: error: unsupported read-only object %r\n"
            % positional[1]
        )
        _append_log(
            state_dir, "scontrol", argv, result="rejected", exit_code=1,
            subcommand="show", object=obj_raw, error="unsupported object",
        )
        return 1

    output = []
    if obj == "partition":
        partitions = _partition_info(state_dir)
        matched = []
        for name, cfg in partitions.items():
            if names and str(name) not in names and not any(
                str(cfg.get("node_match", "")) == n for n in names
            ):
                continue
            matched.append((str(name), cfg if isinstance(cfg, dict) else {}))
        if names and not matched:
            sys.stderr.write(
                "scontrol: error: Partition %s not found\n"
                % ",".join(sorted(names))
            )
            _append_log(
                state_dir, "scontrol", argv, result="error", exit_code=1,
                subcommand="show", object="partition", error="not found",
            )
            return 1
        if not matched and not partitions:
            matched = [
                (
                    _partition(),
                    {"nodes": [], "max_time_minutes": None},
                )
            ]
        for name, cfg in matched:
            output.append(_scontrol_partition_lines(name, cfg))
    elif obj == "node":
        partitions = _partition_info(state_dir)
        unique = {}
        for part_name, part_cfg in partitions.items():
            if not isinstance(part_cfg, dict):
                continue
            for node in _partition_nodes(part_cfg):
                node_name = str(node.get("name", ""))
                if names and node_name not in names:
                    continue
                unique.setdefault(node_name, []).append((str(part_name), part_cfg))
        if names and not unique:
            sys.stderr.write(
                "scontrol: error: Node %s not found\n"
                % ",".join(sorted(names))
            )
            _append_log(
                state_dir, "scontrol", argv, result="error", exit_code=1,
                subcommand="show", object="node", error="not found",
            )
            return 1
        if not unique and not partitions:
            node = {"name": "fake-node", "cpus": 64, "memory_mib": 128000, "state": "idle"}
            if names and "fake-node" not in names:
                sys.stderr.write(
                    "scontrol: error: Node %s not found\n"
                    % ",".join(sorted(names))
                )
                _append_log(
                    state_dir, "scontrol", argv, result="error", exit_code=1,
                    subcommand="show", object="node", error="not found",
                )
                return 1
            unique["fake-node"] = [(_partition(), {"nodes": [node]})]
        for node_name, entries in unique.items():
            node = None
            for part_name, part_cfg in entries:
                nodes = _partition_nodes(part_cfg)
                node = next(
                    (item for item in nodes if str(item.get("name", "")) == node_name),
                    None,
                )
                if node is not None:
                    break
            if node is None:
                continue
            output.append([_scontrol_node_line(node, entries)])
    else:  # job
        with _snapshot(state_dir) as state:
            jobs = sorted(
                state.get("jobs", {}).values(),
                key=lambda item: item.get("id", 0),
            )
        matched = []
        for job in jobs:
            job_id = str(job.get("id", ""))
            if names and job_id not in names and str(job.get("name", "")) not in names:
                continue
            matched.append(job)
        if names and not matched:
            sys.stderr.write(
                "scontrol: error: Job %s not found\n"
                % ",".join(sorted(names))
            )
            _append_log(
                state_dir, "scontrol", argv, result="error", exit_code=1,
                subcommand="show", object="job", error="not found",
            )
            return 1
        for job in matched:
            output.append(_scontrol_job_lines(job))

    if _as_bool(_last(options, "oneline", False)) or _as_bool(_last(options, "o", False)) or _as_bool(_last(options, "details", False)):
        for block in output:
            sys.stdout.write(" ".join(part.strip() for part in block) + "\n")
    else:
        for block in output:
            sys.stdout.write("\n".join(block) + "\n")
    _append_log(
        state_dir,
        "scontrol",
        argv,
        result="ok",
        exit_code=0,
        subcommand="show",
        object=obj,
        names=sorted(names),
    )
    return 0


# ---------------------------------------------------------------------------
# slurmctl
# ---------------------------------------------------------------------------


def _find_job(state, job_id):
    return state["jobs"].get(str(job_id))


def _set_state(state_dir, job_id, new_state):
    new_state = str(new_state).strip().upper()
    if new_state not in KNOWN_STATES:
        sys.stderr.write(
            "slurmctl: unknown state %r (known: %s)\n"
            % (new_state, ", ".join(sorted(KNOWN_STATES)))
        )
        return None, 2
    with _transaction(state_dir) as state:
        job = _find_job(state, job_id)
        if job is None:
            sys.stderr.write("slurmctl: no such job %s\n" % job_id)
            return None, 1
        stamp = _now()
        job["state"] = new_state
        job["updated_at"] = stamp
        if new_state == "RUNNING" and not job.get("started_at"):
            job["started_at"] = stamp
        if new_state in TERMINAL_STATES:
            job["completed_at"] = stamp
        return job.get("id"), 0


def _cmd_slurmctl(state_dir, argv):
    args = argv[1:]
    if not args:
        sys.stderr.write(
            "usage: slurmctl {set-state <id> <STATE>|start-job <id>|"
            "late-ready <id>|list|log|reset|get <id>}\n"
        )
        _append_log(state_dir, "slurmctl", argv, result="error", exit_code=2)
        return 2

    sub = args[0]
    rest = args[1:]

    if sub == "set-state":
        if len(rest) < 2:
            sys.stderr.write("usage: slurmctl set-state <id> <STATE>\n")
            _append_log(state_dir, "slurmctl", argv, result="error", exit_code=2)
            return 2
        job_id, code = _set_state(state_dir, rest[0], rest[1])
        _append_log(
            state_dir,
            "slurmctl",
            argv,
            result="ok" if code == 0 else "error",
            exit_code=code,
            subcommand=sub,
            job_id=job_id,
            state=str(rest[1]).upper() if code == 0 else None,
        )
        return code

    if sub == "start-job":
        if len(rest) < 1:
            sys.stderr.write("usage: slurmctl start-job <id>\n")
            _append_log(state_dir, "slurmctl", argv, result="error", exit_code=2)
            return 2
        job_id, code = _set_state(state_dir, rest[0], "RUNNING")
        _append_log(
            state_dir,
            "slurmctl",
            argv,
            result="ok" if code == 0 else "error",
            exit_code=code,
            subcommand=sub,
            job_id=job_id,
        )
        return code

    if sub == "late-ready":
        if len(rest) < 1:
            sys.stderr.write("usage: slurmctl late-ready <id>\n")
            _append_log(state_dir, "slurmctl", argv, result="error", exit_code=2)
            return 2
        with _transaction(state_dir) as state:
            job = _find_job(state, rest[0])
            if job is None:
                _append_log(
                    state_dir,
                    "slurmctl",
                    argv,
                    result="error",
                    exit_code=1,
                    subcommand=sub,
                )
                sys.stderr.write("slurmctl: no such job %s\n" % rest[0])
                return 1
            stamp = _now()
            job["late_ready_at"] = stamp
            job["updated_at"] = stamp
            # A readiness event after a terminal transition must not revive
            # the job; only record that it arrived late.
            if job.get("state") in TERMINAL_STATES:
                job["late_ready_after_cancel"] = True
            else:
                job["state"] = "RUNNING"
                if not job.get("started_at"):
                    job["started_at"] = stamp
            job_id = job.get("id")
        _append_log(
            state_dir,
            "slurmctl",
            argv,
            result="ok",
            exit_code=0,
            subcommand=sub,
            job_id=job_id,
        )
        return 0

    if sub == "get":
        if len(rest) < 1:
            sys.stderr.write("usage: slurmctl get <id>\n")
            _append_log(state_dir, "slurmctl", argv, result="error", exit_code=2)
            return 2
        with _snapshot(state_dir) as state:
            job = _find_job(state, rest[0])
        if job is None:
            _append_log(
                state_dir,
                "slurmctl",
                argv,
                result="error",
                exit_code=1,
                subcommand=sub,
            )
            sys.stderr.write("slurmctl: no such job %s\n" % rest[0])
            return 1
        sys.stdout.write(json.dumps(job, sort_keys=True, indent=2) + "\n")
        _append_log(
            state_dir,
            "slurmctl",
            argv,
            result="ok",
            exit_code=0,
            subcommand=sub,
            job_id=job.get("id"),
        )
        return 0

    if sub == "list":
        with _snapshot(state_dir) as state:
            payload = json.dumps(state, sort_keys=True, indent=2)
        sys.stdout.write(payload + "\n")
        _append_log(
            state_dir,
            "slurmctl",
            argv,
            result="ok",
            exit_code=0,
            subcommand=sub,
        )
        return 0

    if sub == "log":
        path = _log_path(state_dir)
        try:
            with open(path, "r", encoding="utf-8") as fh:
                payload = fh.read()
        except FileNotFoundError:
            payload = ""
        sys.stdout.write(payload)
        _append_log(
            state_dir,
            "slurmctl",
            argv,
            result="ok",
            exit_code=0,
            subcommand=sub,
        )
        return 0

    if sub == "reset":
        with _state_lock(state_dir):
            _save_state(state_dir, _default_state(_cluster()))
            _truncate_log(state_dir)
        _append_log(
            state_dir,
            "slurmctl",
            argv,
            result="ok",
            exit_code=0,
            subcommand=sub,
        )
        return 0

    sys.stderr.write("slurmctl: unknown subcommand %r\n" % sub)
    _append_log(
        state_dir,
        "slurmctl",
        argv,
        result="error",
        exit_code=2,
        subcommand=sub,
    )
    return 2


# ---------------------------------------------------------------------------
# entry point
# ---------------------------------------------------------------------------


_HANDLERS = {
    "sbatch": _cmd_sbatch,
    "squeue": _cmd_squeue,
    "scancel": _cmd_scancel,
    "srun": _cmd_srun,
    "sinfo": _cmd_sinfo,
    "slurmctl": _cmd_slurmctl,
    "sacct": _cmd_sacct,
    "sacctmgr": _cmd_sacctmgr,
    "scontrol": _cmd_scontrol,
}


def _execute_with_behavior(state_dir, command, full_argv, behavior, test_only):
    global _FORCED_EXIT_CODE
    mode = str(behavior.get("mode", "ok") or "ok").lower()
    delay = behavior.get("delay")
    if mode == "hang":
        hang_delay = float(30.0 if delay is None else delay)
        spawn = bool(behavior.get("spawn_child") or behavior.get("child"))
        child_pid = None
        if spawn:
            try:
                child = subprocess.Popen(
                    [
                        sys.executable,
                        "-c",
                        "import time; time.sleep(%f)" % max(0.1, hang_delay),
                    ]
                )
                child_pid = child.pid
            except OSError:
                child_pid = None
        _append_log(
            state_dir,
            command,
            full_argv,
            result="hang",
            exit_code=124,
            test_only=test_only,
            behavior_mode=mode,
            child_pid=child_pid,
            hang_seconds=hang_delay,
        )
        if hang_delay > 0:
            time.sleep(hang_delay)
        return 124
    if isinstance(delay, (int, float)) and delay > 0:
        time.sleep(float(delay))
    if mode in (
        "raw",
        "malformed",
        "truncated",
        "control",
        "huge_stderr",
        "unavailable",
        "reject",
        "error",
    ):
        stdout = behavior.get("stdout")
        stderr = behavior.get("stderr")
        override = behavior.get("exit_code")
        if mode == "malformed":
            out = stdout if stdout not in (None, "") else '{"jobs": [{"job_id": '
            err = stderr if stderr not in (None, "") else ""
        elif mode == "truncated":
            out = stdout if stdout not in (None, "") else "123|RUN"
            err = stderr if stderr not in (None, "") else ""
        elif mode == "control":
            out = (
                stdout
                if stdout not in (None, "")
                else "\x00\x01\x1b[31mcontrol\x07\x1b[0m\n"
            )
            err = stderr if stderr not in (None, "") else ""
        elif mode == "huge_stderr":
            out = stdout if stdout not in (None, "") else ""
            if stderr not in (None, ""):
                err = stderr
            else:
                size = int(behavior.get("size", 1000000) or 1000000)
                err = "E" * size
        elif mode == "unavailable":
            out = stdout if stdout not in (None, "") else ""
            err = (
                stderr
                if stderr not in (None, "")
                else "%s: unavailable\n" % command
            )
        elif mode in ("reject", "error"):
            out = stdout if stdout not in (None, "") else ""
            err = (
                stderr
                if stderr not in (None, "")
                else "%s: rejected by fake scheduler\n" % command
            )
        else:
            out = stdout if stdout not in (None, "") else ""
            err = stderr if stderr not in (None, "") else ""
        if mode in ("unavailable", "reject", "error"):
            code = (
                int(override)
                if isinstance(override, int) and override > 0
                else 1
            )
        else:
            code = int(override) if isinstance(override, int) else 0
        if out:
            sys.stdout.write(str(out))
        if err:
            sys.stderr.write(str(err))
        _append_log(
            state_dir,
            command,
            full_argv,
            result=mode,
            exit_code=code,
            test_only=test_only,
            behavior_mode=mode,
            error=None if mode == "raw" else mode,
        )
        return code

    out_buf = io.StringIO()
    err_buf = io.StringIO()
    override_exit = behavior.get("exit_code")
    if isinstance(override_exit, int) and override_exit != 0:
        # A non-zero configured exit code in "ok" mode is a rejection: fail
        # closed without mutating queue/accounting state.
        out = behavior.get("stdout") or ""
        err = behavior.get("stderr") or (
            "%s: rejected by fake scheduler\n" % command
        )
        if out:
            sys.stdout.write(str(out))
        if err:
            sys.stderr.write(str(err))
        _append_log(
            state_dir,
            command,
            full_argv,
            result="rejected",
            exit_code=int(override_exit),
            test_only=test_only,
            behavior_mode="reject",
            error="configured-exit-code",
        )
        return int(override_exit)
    _FORCED_EXIT_CODE = None
    try:
        with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(
            err_buf
        ):
            code = _HANDLERS[command](state_dir, full_argv)
    finally:
        _FORCED_EXIT_CODE = None
    out_text = out_buf.getvalue()
    err_text = err_buf.getvalue()
    if behavior.get("stdout") not in (None, ""):
        out_text = str(behavior["stdout"])
    if behavior.get("stderr") not in (None, ""):
        err_text = str(behavior["stderr"])
    if out_text:
        sys.stdout.write(out_text)
    if err_text:
        sys.stderr.write(err_text)
    if isinstance(override_exit, int) and override_exit != 0:
        return override_exit
    return code


def main(argv=None):
    global _CONFIG, _CLOCK_EPOCH, _INVOCATION
    argv = list(sys.argv if argv is None else argv)
    if not argv:
        sys.stderr.write("fake_slurm: missing argv\n")
        return 2
    program = os.path.basename(argv[0])
    rest = argv[1:]
    if program in COMMANDS:
        command = program
    elif rest and rest[0] in COMMANDS:
        command = rest[0]
        rest = rest[1:]
    else:
        sys.stderr.write(
            "fake_slurm: unknown command %r (expected one of %s)\n"
            % (program, ", ".join(COMMANDS))
        )
        return 2
    state_dir = _state_dir()
    _CONFIG = _load_config(state_dir)
    clock_epoch = _CONFIG.get("clock_epoch")
    if clock_epoch is None:
        raw_clock = _env("FAKE_SLURM_CLOCK_EPOCH")
        if raw_clock is not None:
            try:
                clock_epoch = float(raw_clock)
            except ValueError:
                clock_epoch = None
    else:
        try:
            clock_epoch = float(clock_epoch)
        except (TypeError, ValueError):
            clock_epoch = None
    _CLOCK_EPOCH = clock_epoch
    _INVOCATION = {
        "started_at": _now_epoch(),
        "env": dict(os.environ),
        "stdin": _capture_stdin(),
        "cwd": os.getcwd(),
    }
    full_argv = [command] + rest
    test_only = command == "sbatch" and any(
        arg == "--test-only" or arg.startswith("--test-only=")
        for arg in rest
    )
    behavior = _resolve_behavior(state_dir, command, test_only=test_only)
    return _execute_with_behavior(
        state_dir, command, full_argv, behavior, test_only
    )


if __name__ == "__main__":
    sys.exit(main())
