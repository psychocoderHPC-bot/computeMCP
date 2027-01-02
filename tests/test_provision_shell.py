# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""End-to-end regression tests for the Slurm bundle shell helpers.

The tests run the REAL shipped scripts from
``src/compute_mcp/bundles/computemcp-slurm/`` through bash, against a stub
PATH that emulates a minimal Slurm cluster (``sbatch``/``squeue``/``scancel``/
``srun``), a stateful ``docker`` client and a loopback SSH-banner server.

The tests are hermetic *per test*, not per suite: the mode the provisioning
helper picks is computed FROM THE STATE IT READS (``STATE/mode``), not from
PATH alone.  Previously tracked jobs therefore take the path the mode file
specifies, even if the PATH shifted.  To keep the direct tests deterministic,
each of them starts from a fresh (absent) ``STATE`` so the helper's mode
stays ``direct`` even if an earlier test in the suite ran in Slurm mode.

Covered behavior:

- Slurm mode (sbatch + srun on PATH): ``sbatch`` is invoked, the jobid is
  tracked in the state directory and the endpoint is the forward/relay port.
- Direct mode (no sbatch/srun on PATH): no Slurm tool is ever called; the
  container is built and started on the node, the endpoint is the container's
  own loopback port, and a second provision reuses the running container
  (no rebuild, no restart) -- the "setup if needed / start if not running /
  connect" contract.
- The ``COMPUTEMCP_PROVISION_ENV`` hook: each line runs in the provisioning
  shell (login node), and, on the Slurm path, the per-job settings file lets
  ``computemcp-job.sh`` re-apply the same lines in the job step (compute
  node): a login-node ``module load`` does not propagate into the allocation.
- A failing hook line aborts provisioning before any build or start.

Everything runs in a fresh ``tmp_path``; the only network access is loopback
banner servers on ephemeral ports.  Slurm-mode tests spawn one background
relay/job process that is torn down in a ``finally`` block; subprocess
run timeouts (180 s) bound the worst case.  Every test asserts which PATH
variant it used, so a mis-set PATH fails loudly rather than silently picking
the wrong provisioning mode.
"""

from __future__ import annotations

import ast
import base64
import contextlib
import fcntl
import hashlib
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
import textwrap
import time
from pathlib import Path

import pytest

_TEST_DIR = Path(__file__).resolve().parent
if str(_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(_TEST_DIR))

from fakes.conftest import fake_slurm_ctl, fake_slurm_env  # noqa: E402,F401

REPO = Path(__file__).resolve().parent.parent
BUNDLE_DIR = REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm"
PROVISION = BUNDLE_DIR / "computemcp-provision.sh"
JOB = BUNDLE_DIR / "computemcp-job.sh"
CONTAINER = BUNDLE_DIR / "computemcp-container.sh"
FAKE_SLURM = REPO / "tests" / "fakes" / "fake_slurm.py"

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None, reason="bash is required for the shell tests"
)


# --- helpers ---------------------------------------------------------------


def _free_port() -> int:
    sock = socket.socket()
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def _wait_port(port: int, timeout: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except OSError:
            time.sleep(0.05)
    return False


# Per-test roots used by :func:`_cleanup`.  Parallel pytest workers in other
# checkouts may run the same shell helpers; a global ``pkill`` would kill their
# processes (and they ours).  Cleanup is therefore scoped to the test roots
# registered here instead of matching a bare script name.
_TEST_ROOTS: set[str] = set()


def _register_root(path) -> None:
    _TEST_ROOTS.add(str(path))


def _scoped_pids(patterns) -> list[int]:
    roots = [root for root in _TEST_ROOTS if root]
    if not roots:
        return []
    pids = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(
                "utf-8", "replace"
            )
            cwd = os.readlink(entry / "cwd")
        except (OSError, ValueError):
            continue
        if not any(name in cmdline for name in patterns):
            continue
        if any(root in cmdline or cwd.startswith(root) for root in roots):
            pids.append(int(entry.name))
    return pids


def _cleanup() -> None:
    """Stop the background helpers *this test* may still be holding."""
    for pid in _scoped_pids(
        (
            "t8_banner_server.py",
            "t8_connect_bridge.py",
            "computemcp-relay.py",
            "computemcp-job.sh",
        )
    ):
        with contextlib.suppress(OSError, ValueError):
            subprocess.run(["kill", str(pid)], check=False)


def _docker_counts(log: Path) -> dict:
    if not log.exists():
        return {"build": 0, "create": 0, "start": 0}
    text = log.read_text(encoding="utf-8", errors="replace")
    return {
        "build": text.count("docker build --build-arg"),
        "create": text.count("\ndocker create"),
        "start": text.count("docker start"),
        # "docker stop <name>" as logged by the stub; the distinct trailing
        # space keeps it from counting "docker start".
        "stop": sum(
            1
            for line in text.splitlines()
            if line.startswith("docker stop ") or line.startswith("docker stop\t")
        ),
    }


def _published_port(container_port: int) -> int:
    """A host port distinct from ``container_port`` for the docker stub.

    Real ``--publish 127.0.0.1::<port>`` makes Docker pick an arbitrary
    ephemeral host port, so the host endpoint must never be assumed equal to
    the container port.  The test reserves a free port and pins it through
    ``DOCKER_STUB_PUBLISHED_PORT``; the docker stub's own default is a fixed
    40000+ mapping (``published_port`` in the stub).
    """
    for _ in range(50):
        port = _free_port()
        if port != container_port:
            return port
    raise AssertionError("could not find a free published port")


def _shell_quote(text: str) -> str:
    """Render a value the way bash ``printf %q`` does for the settings file."""
    return "'" + text.replace("'", "'\\''") + "'"


def _embedded_python_blocks(script: Path) -> list[tuple[str, str]]:
    """Extract ``python3 ... <<'TAG' ... TAG`` heredocs from a shell script.

    Only blocks whose opening command mentions ``python`` are returned, and the
    interpreter reads the body verbatim, so parsing the captured body is the
    same source the shipped script executes.
    """
    text = script.read_text(encoding="utf-8")
    blocks: list[tuple[str, str]] = []
    for match in re.finditer(r"<<'([A-Za-z_][A-Za-z0-9_]*)'[^\n]*\n", text):
        tag = match.group(1)
        line_start = text.rfind("\n", 0, match.start()) + 1
        header = text[line_start:match.start()]
        if "python" not in header:
            continue
        end = text.find("\n" + tag + "\n", match.end())
        if end == -1:
            continue
        blocks.append((tag, text[match.end():end]))
    return blocks


# --- stub scripts ----------------------------------------------------------


BANNER_SERVER = '''#!/usr/bin/env python3
"""Tiny TCP server that sends an SSH banner on every connection.

Every accepted connection gets a single banner line; that is all the
container's ``wait_for_banner`` needs to be satisfied.
"""
import socket
import sys
import threading

port = int(sys.argv[1])


def serve(sock):
    try:
        with sock:
            sock.sendall(b"SSH-2.0-computemcp-test\\r\\n")
            sock.settimeout(2)
            while True:
                if not sock.recv(4096):
                    break
    except OSError:
        pass


with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", port))
    listener.listen(16)
    sys.stderr.write("banner on %d\\n" % port)
    sys.stderr.flush()
    while True:
        conn, _ = listener.accept()
        threading.Thread(target=serve, args=(conn,), daemon=True).start()
'''

DRIBBLE_BANNER_SERVER = '''#!/usr/bin/env python3
"""TCP server that dribbles bytes forever without sending an SSH banner."""
import socket
import sys
import threading
import time

port = int(sys.argv[1])


def serve(conn):
    try:
        with conn:
            while True:
                conn.sendall(b"x")
                time.sleep(0.1)
    except OSError:
        pass


with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", port))
    listener.listen(16)
    while True:
        conn, _ = listener.accept()
        threading.Thread(target=serve, args=(conn,), daemon=True).start()
'''

CONNECT_BRIDGE = '''#!/usr/bin/env python3
"""Bridge stdin/stdout to 127.0.0.1:<port> (the srun --connect relay step)."""
import socket
import sys
import threading

port = int(sys.argv[1])
with socket.create_connection(("127.0.0.1", port), timeout=10) as conn:
    conn.settimeout(None)
    reader = conn.makefile("rb", buffering=0)
    writer = conn.makefile("wb", buffering=0)

    def upstream():
        try:
            while True:
                data = sys.stdin.buffer.read(65536)
                if not data:
                    break
                writer.write(data)
                writer.flush()
        except (OSError, ValueError):
            pass
        finally:
            try:
                conn.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    threading.Thread(target=upstream, daemon=True).start()
    try:
        while True:
            data = reader.read(65536)
            if not data:
                break
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
    except (OSError, ValueError):
        pass
'''

DOCKER_STUB = r'''#!/usr/bin/env bash
# Minimal stateful docker stub for the computeMCP shell tests.
# Invocations are logged; the state directory tracks images and containers so
# repeated provisions are distinguishable from first-time builds.  "start"
# spawns the real loopback banner server so the provisioning helper's
# wait_for_banner succeeds against a live TCP endpoint.
set -euo pipefail
STATE_DIR="${DOCKER_STUB_STATE:?}"
LOG="${DOCKER_STUB_LOG:-/dev/null}"
BANNER_BIN="$BANNER_SERVER"
mkdir -p "$STATE_DIR"
printf '%s %s\n' "${0##*/}" "$*" >> "$LOG"

CMD="${1:-}"
shift || true

img_marker() { printf '%s/image-%s' "$STATE_DIR" "$(printf '%s' "$1" | tr '/:' '__')"; }
ctr_dir() { printf '%s/ctr-%s' "$STATE_DIR" "$1"; }
# Docker maps the container port to an EPHEMERAL host port for
# ``--publish 127.0.0.1::<container-port>``; model that here.  Tests that
# exercise the distinct published endpoint pin it with
# DOCKER_STUB_PUBLISHED_PORT.  Without a pin the stub keeps the historical
# behavior (published == container port), so Slurm-mode tests that rely on a
# container-port banner are unchanged.
published_port() {
    if [ -n "${DOCKER_STUB_PUBLISHED_PORT:-}" ]; then
        printf '%s' "$DOCKER_STUB_PUBLISHED_PORT"
        return
    fi
    printf '%s' "${1:-${COMPUTEMCP_CONTAINER_PORT:-2222}}"
}

case "$CMD" in
    info) exit 0 ;;
    image)
        [ "${1:-}" = inspect ] || exit 1
        [ -f "$(img_marker "${2:-}")" ] && exit 0 || exit 1
        ;;
    build)
        TAG=""
        CONTEXT=""
        while [ "$#" -gt 0 ]; do
            case "$1" in
                --tag) TAG="$2"; shift 2 ;;
                --build-arg) shift 2 ;;
                *) CONTEXT="$1"; shift ;;
            esac
        done
        # Optional hook: capture the generated Dockerfile so a test can assert
        # on the resolved base image (DOCKER_STUB_DOCKERFILE_LOG).
        if [ -n "${DOCKER_STUB_DOCKERFILE_LOG:-}" ] && [ -f "$CONTEXT/Dockerfile" ]; then
            cat "$CONTEXT/Dockerfile" >> "$DOCKER_STUB_DOCKERFILE_LOG"
        fi
        touch "$(img_marker "$TAG")"
        exit 0
        ;;
    container)
        SUB="${1:-}"; shift || true
        case "$SUB" in
            inspect)
                FORMAT=""
                NAME=""
                while [ "$#" -gt 0 ]; do
                    case "$1" in
                        --format) FORMAT="$2"; shift 2 ;;
                        *) NAME="$1"; shift ;;
                    esac
                done
                [ -d "$(ctr_dir "$NAME")" ] || exit 1
                case "$FORMAT" in
                    *owner-uid*) cat "$(ctr_dir "$NAME")/owner" ;;
                    *org.computemcp.system*) cat "$(ctr_dir "$NAME")/system" ;;
                    *HostConfig.NanoCpus*)
                        printf '%s\n' "${DOCKER_STUB_LIMITS:-1000000000 21474836480}"
                        ;;
                    *State.Running*)
                        if [ -f "$(ctr_dir "$NAME")/running" ]; then echo true; else echo false; fi
                        ;;
                    *) echo "$NAME" ;;
                esac
                exit 0
                ;;
            port)
                NAME="$1"
                [ -f "$(ctr_dir "$NAME")/running" ] || exit 1
                # Docker assigns an ephemeral HOST port for
                # ``--publish 127.0.0.1::<container-port>``; the real mapping is
                # not the container port.
                printf '127.0.0.1:%s\n' "$(published_port)"
                exit 0
                ;;
            *) exit 0 ;;
        esac
        ;;
    create)
        NAME=""
        while [ "$#" -gt 0 ]; do
            case "$1" in
                --name) NAME="$2"; shift 2 ;;
                --label) shift 2 ;;
                --publish|--mount|--env|--memory|--cpus|--device|--security-opt|--group-add|--restart) shift 2 ;;
                *) shift ;;
            esac
        done
        mkdir -p "$(ctr_dir "$NAME")"
        echo "$(id -u)" > "$(ctr_dir "$NAME")/owner"
        echo "${COMPUTEMCP_SYSTEM:-computemcp}" > "$(ctr_dir "$NAME")/system"
        exit 0
        ;;
    cp) exit 0 ;;
    update) exit "${DOCKER_STUB_UPDATE_EXIT:-0}" ;;
    start)
        NAME="$1"
        PORT="${COMPUTEMCP_CONTAINER_PORT:-2222}"
        PUBLISHED="$(published_port "$PORT")"
        DIR="$(ctr_dir "$NAME")"
        mkdir -p "$DIR"
        if [ "${DOCKER_STUB_NO_BANNER:-}" = 1 ]; then
            touch "$DIR/running"
            exit 0
        fi
        if [ ! -f "$DIR/running" ]; then
            # The container SSH endpoint is reachable inside on the container
            # port and on the host through the published port; the stub serves
            # the banner on both so either check succeeds.
            # Inherit descriptors like conmon: production code must close its locks.
            nohup python3 "$BANNER_BIN" "$PORT" >"$DIR/banner.out" 2>&1 </dev/null &
            echo "$!" > "$DIR/banner.pid"
            if [ "$PUBLISHED" != "$PORT" ]; then
                nohup python3 "$BANNER_BIN" "$PUBLISHED" >"$DIR/banner-published.out" 2>&1 </dev/null &
                echo "$!" > "$DIR/banner-published.pid"
            fi
            touch "$DIR/running"
        fi
        exit 0
        ;;
    stop)
        NAME="$1"
        DIR="$(ctr_dir "$NAME")"
        for PIDFILE in "$DIR/banner.pid" "$DIR/banner-published.pid"; do
            if [ -f "$PIDFILE" ]; then
                kill "$(cat "$PIDFILE")" 2>/dev/null || true
            fi
        done
        rm -f "$DIR/running"
        exit 0
        ;;
    exec) exit 0 ;;
    logs) exit 0 ;;
    *) exit 0 ;;
esac
'''

SBATCH = '''#!/usr/bin/env bash
# sbatch stub: log argv, then emulate the scheduler starting the batch script.
# Slurm passes the batch script path and the per-job settings file as the last
# two positional arguments, so it runs that script in the background with a
# fake job id and reports the id plus a test cluster name.  With
# SLURM_STRIP_JOB_ENV=1 it launches the batch script with HOME and every
# COMPUTEMCP_* variable removed, modelling a restrictive ``--export`` policy;
# the positional settings path survives, so the batch script must re-source it.
set -euo pipefail
LOG="${SLURM_STUB_LOG:-/dev/null}"
printf 'sbatch %s\\n' "$*" >> "$LOG"

ARGS=("$@")
N=${#ARGS[@]}
SETTINGS="${ARGS[N-1]}"
JOB_SCRIPT="${ARGS[N-2]}"
JOB_NAME=""
for ARG in "${ARGS[@]}"; do
    case "$ARG" in
        --job-name=*) JOB_NAME="${ARG#--job-name=}" ;;
    esac
done
if [ -n "${SLURM_JOBID_FILE:-}" ]; then
    printf '%s\n' "$JOB_NAME" > "${SLURM_JOBID_FILE}.name"
fi
export SLURM_JOB_ID=4242
LAUNCH=(bash)
if [ "${SLURM_STRIP_JOB_ENV:-}" = 1 ]; then
    LAUNCH=(env -u HOME
        -u COMPUTEMCP_SYSTEM -u COMPUTEMCP_STORAGE_ROOT -u COMPUTEMCP_STATE_DIR
        -u COMPUTEMCP_BUNDLE_DIR -u COMPUTEMCP_SANDBOX_DIR -u COMPUTEMCP_HOST_HOME
        -u COMPUTEMCP_CONTAINER_RUNTIME -u COMPUTEMCP_IMAGE -u COMPUTEMCP_GPU_VENDORS
        -u COMPUTEMCP_BUILD_LOCATION -u COMPUTEMCP_CPUS_PER_NODE
        -u COMPUTEMCP_GPUS_PER_NODE -u COMPUTEMCP_MEMORY_PER_NODE_MIB
        -u COMPUTEMCP_CONTAINER_PORT -u COMPUTEMCP_SSH_WAIT_SECONDS -u COMPUTEMCP_SSH_USER
        -u COMPUTEMCP_SSH_PUBLIC_KEY -u COMPUTEMCP_CPU_BIND -u COMPUTEMCP_SRUN_ARGS
        -u COMPUTEMCP_PROVISION_ENV
        bash)
fi
if [ -n "${SLURM_JOB_OUT:-}" ]; then
    nohup "${LAUNCH[@]}" "$JOB_SCRIPT" "$SETTINGS" >"$SLURM_JOB_OUT" 2>&1 </dev/null 9>&- &
    echo "$!" > "$SLURM_JOB_OUT.pid"
fi
printf '4242;testcluster\\n'
'''

SQUEUE = '''#!/usr/bin/env bash
set -euo pipefail
JOBID_FILE="${SLURM_JOBID_FILE:-}"
JOBID="$(cat "$JOBID_FILE" 2>/dev/null || true)"
JOB_NAME="$(cat "${JOBID_FILE}.name" 2>/dev/null || true)"
FMT=""
while [ "$#" -gt 0 ]; do
    case "$1" in
        --format=*) FMT="${1#--format=}" ;;
        --format|-o) shift; FMT="${1:-}" ;;
    esac
    shift || true
done
if [ -n "$JOBID" ]; then
    if [[ "$FMT" == *"%j"* ]]; then
        OUT="$FMT"
        OUT="${OUT//%i/$JOBID}"
        OUT="${OUT//%T/RUNNING}"
        OUT="${OUT//%u/$(id -un)}"
        OUT="${OUT//%j/$JOB_NAME}"
        printf '%s\\n' "$OUT"
    else
        printf '%s|RUNNING\\n' "$JOBID"
    fi
fi
'''

SCANCEL = '''#!/usr/bin/env bash
set -euo pipefail
printf 'scancel %s\\n' "$*" >> "${SLURM_STUB_LOG:-/dev/null}"
exit 0
'''

SRUN = '''#!/usr/bin/env bash
# srun stub.
#   * If the step ends in ``--connect <port>`` (the relay's per-connection
#     step), bridge stdin/stdout to 127.0.0.1:<port>.
#   * Otherwise run the requested command exactly as an srun job step would
#     and return when it exits (the allocation is kept alive by job.sh itself).
set -euo pipefail
LOG="${SLURM_STUB_LOG:-/dev/null}"
printf 'srun %s\\n' "$*" >> "$LOG"
env | grep '^COMPUTEMCP_' | sort >> "$LOG" || true

ARGS=("$@")
N=${#ARGS[@]}
if [ "$N" -ge 2 ] && [ "${ARGS[N-2]}" = "--connect" ]; then
    exec python3 "$CONNECT_BRIDGE" "${ARGS[N-1]}"
fi

exec "$@"
'''


def _write_stub(path: Path, content: str, *, executable: bool = True) -> None:
    path.write_text(content, encoding="utf-8")
    if executable:
        path.chmod(0o755)


# --- stub PATH management --------------------------------------------------


class _StubPath:
    """A stub PATH prefix.

    ``bin`` is the directory holding the stub executables; ``shell_path`` is
    the final PATH string pytest exposes to the helper (the host tools env is
    set in ``_base_env``).
    """

    def __init__(self, bin: Path, shell_path: str):
        self.bin = bin
        self.shell_path = shell_path


class _Stubs:
    """Executable stub PATHs for the shell tests: one with Slurm, one without.

    Both share the same ``banner_server.py``/``connect_bridge.py`` helper and
    the same ``docker`` stub.  The forcing stub directory is a single temp
    directory - the host PATH is appended AFTER it in ``_base_env`` so that
    real system tools (``bash``, ``awk``, ``python3``, ``install``, ...)
    resolve, while ``sbatch``/``srun`` resolve to the fixtures (or are
    absent in the no-Slurm case).  This matches the production deployment
    where the gateway's route is a set of PATH entries: a stub first, the
    rest of the system after it.
    """

    def __init__(self, root: Path):
        self.root = root
        base = root / "stubbin"
        base.mkdir()
        self.banner = base / "t8_banner_server.py"
        self.bridge = base / "t8_connect_bridge.py"
        _write_stub(self.banner, BANNER_SERVER, executable=False)
        _write_stub(self.bridge, CONNECT_BRIDGE, executable=False)
        _write_stub(base / "docker", DOCKER_STUB)
        _write_stub(base / "podman", DOCKER_STUB)
        _write_stub(base / "squeue", SQUEUE)
        _write_stub(base / "scancel", SCANCEL)
        _write_stub(base / "sbatch", SBATCH)
        _write_stub(base / "srun", SRUN)

        slurm_path = str(base) + os.pathsep + os.environ.get("PATH", "")
        self.slurm = _StubPath(base, slurm_path)

        # Direct PATH: stub tools WITHOUT sbatch/srun, then system.
        # bash's PATH lookup (command -v) consults directories in order, so
        # the absence of sbatch/srun in the stub dir means the lookup
        # continues to the system dirs.  The host sandbox does NOT ship
        # slurm tools, so this is a true hermetic "no slurm" PATH.  We
        # still assert the absence before each direct-mode run as a guard
        # against a site installing a real cluster stack.
        direct_base = root / "stubbin-direct"
        direct_base.mkdir()
        for path in base.iterdir():
            if path.name in ("sbatch", "srun"):
                continue
            link = direct_base / path.name
            if not link.exists():
                link.symlink_to(path)
        direct_path = str(direct_base) + os.pathsep + os.environ.get("PATH", "")
        # Sanity: the direct PATH must not carry the slurm tools anywhere.
        for entry in direct_path.split(os.pathsep):
            if not entry:
                continue
            for name in ("sbatch", "srun"):
                if (Path(entry) / name).exists():
                    pytest.fail(
                        f"direct PATH carries {name!r} at {entry}: the test "
                        f"environment is not hermetic"
                    )
        self.direct = _StubPath(direct_base, direct_path)


_stubs_instance: _Stubs | None = None


@pytest.fixture
def stubs(tmp_path: Path) -> _Stubs:
    global _stubs_instance
    _stubs_instance = _Stubs(tmp_path)
    return _stubs_instance


def stubs_banner_path() -> Path:
    """Path of the banner server (public helper for housekeeping)."""
    assert _stubs_instance is not None
    return _stubs_instance.banner


class _Housekeeping:
    """Track background helper processes the tests spawn so teardown is safe.

    The docker stub spawns a banner server per started container.
    The slurm-mode provision spawns a relay process and a job.sh background
    child.  ``_cleanup`` kills them all by name; this blunt sweep also
    covers cross-test leaks (a banner from a previous run).
    """

    def __init__(self) -> None:
        self._procs: list[subprocess.Popen] = []

    def start_banner(self, port: int) -> subprocess.Popen:
        proc = subprocess.Popen(
            ["python3", str(stubs_banner_path()), str(port)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        self._procs.append(proc)
        return proc

    def stop(self) -> None:
        for proc in self._procs:
            if proc.poll() is None:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, 15)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
        self._procs.clear()
        _cleanup()


@pytest.fixture
def housekeeping():
    handle = _Housekeeping()
    yield handle
    handle.stop()


def _base_env(system: str, storage_root: Path, port: int) -> dict:
    """The gateway-style COMPUTEMCP_* environment of one provisioning run.

    The caller's PATH layout decides which mode the helper picks:
    ``stubs.slurm.shell_path`` puts the slurm stubs first;
    ``stubs.direct.shell_path`` puts only the non-slurm stubs first.  Either
    way the remainder of the host PATH is appended (not prepended) so a
    stray ``sbatch`` in /usr/bin would NOT be picked up before the stubs -
    matching the "stub first, system after" production layout.
    """
    _register_root(storage_root)
    _register_root(storage_root.parent)
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_SYSTEM": system,
            "COMPUTEMCP_STORAGE_ROOT": str(storage_root),
            "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
            "COMPUTEMCP_CONTAINER_PORT": str(port),
            "COMPUTEMCP_FORWARD_PORT": str(port + 1),
            "COMPUTEMCP_SSH_WAIT_SECONDS": "30",
            "COMPUTEMCP_WAIT_SECONDS": "120",
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_NODES": "1",
            # Pin the runtime name so the existing assertions stay readable.
            # The helper defaults to ``computemcp-<uid>-<system>``; tests that
            # exercise the default derivation pop this key first.
            "COMPUTEMCP_CONTAINER_NAME": f"computemcp-{system}",
            # Both the direct ``docker start`` path (via the docker stub) and
            # the slurm ``srun --connect`` path (via the srun stub) need this.
            "BANNER_SERVER": str(stubs_banner_path()),
            "CONNECT_BRIDGE": str(stubs_banner_path().with_name("t8_connect_bridge.py")),
        }
    )
    return env


# --- tests -----------------------------------------------------------------


def test_slurm_mode_submits_job_and_reports_relay_endpoint(tmp_path, stubs):
    """Slurm present: sbatch is invoked and the relay port is the endpoint.

    The stub scheduler background-launches the batch script (like a fast
    scheduler would), which starts the container inside the allocation; the
    login-node relay then serves the configured FORWARD port.  The script
    must report exactly that login-side port: the client connects to the
    relay, which srun-bridges the bytes into the allocation.
    """
    container_port = _free_port()
    forward_port = _free_port()
    workdir = tmp_path / "slurm"
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / "casetest" / "state" / "jobs" / "default"

    env = _base_env("casetest", storage, container_port)
    env["COMPUTEMCP_FORWARD_PORT"] = str(forward_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["SLURM_JOB_OUT"] = str(workdir / "slurm-job.out")
    env["SLURM_JOBID_FILE"] = str(state_dir / "jobid")
    env["PATH"] = stubs.slurm.shell_path

    result = _run_provision(env, workdir, "provision")
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        endpoint_line = next(
            line for line in result.stdout.splitlines()
            if line.strip().startswith("ENDPOINT")
        )
        assert (
            endpoint_line.strip() == f"ENDPOINT 127.0.0.1:{forward_port}"
        ), endpoint_line
        # The scheduler was actually invoked and the jobid was persisted.
        assert "sbatch --parsable" in (workdir / "slurm.log").read_text()
        assert (state_dir / "jobid").read_text().strip() == "4242"
        assert (state_dir / "mode").read_text().strip() == "slurm"
        # Per-job settings file (written before sbatch by design) transports
        # the whole container configuration plus the provision hook.
        settings = state_dir / "srun-casetest.settings"
        assert settings.exists()
        assert "COMPUTEMCP_PROVISION_ENV" in settings.read_text()
        # The compute node may run the job step with HOME stripped, so the
        # settings file must carry the already-resolved ABSOLUTE storage root.
        # Read it back through bash's own parser to avoid depending on ``%q``
        # quoting details.
        storage_line = next(
            line for line in settings.read_text().splitlines()
            if line.startswith("export COMPUTEMCP_STORAGE_ROOT=")
        )
        resolved = subprocess.run(
            ["bash", "-c", f"{storage_line}; printf '%s' \"$COMPUTEMCP_STORAGE_ROOT\""],
            capture_output=True,
            text=True,
        )
        assert resolved.returncode == 0, resolved.stderr
        assert resolved.stdout == str(storage), resolved.stdout
        assert resolved.stdout.startswith("/"), resolved.stdout
        # The relay must be listening on the reported forward port so that
        # the "provisioned endpoint" exposed to the gateway is real.
        assert _wait_port(forward_port, timeout=15), (
            f"relay not listening on {forward_port}\nstderr:\n{result.stderr}"
        )
    finally:
        teardown()


def test_slurm_job_start_resources_settings_when_env_is_stripped(tmp_path, stubs):
    """The direct container start works under a restrictive export policy.

    A JURECA submission with ``--export=SLURM_SUBMIT_DIR=...`` (no ``ALL``)
    strips the batch script's runtime environment, so ``computemcp-job.sh``
    starts without the ``COMPUTEMCP_*`` values the gateway exported and
    ``computemcp-container.sh`` would abort with "Neither
    COMPUTEMCP_STORAGE_ROOT nor HOME".  The settings file path is passed as a
    positional argument, which Slurm delivers even under ``--export=NONE``, and
    job.sh re-sources it in its own shell before the DIRECT container start, so
    the restrictive export never reaches the start.  The sbatch stub runs the
    batch script with HOME and every ``COMPUTEMCP_*`` variable removed; the
    container must still start.  Note there is no srun step involved: the start
    runs directly on the batch node, whose lifetime keeps the instance alive.
    """
    container_port = _free_port()
    forward_port = _free_port()
    workdir = tmp_path / "slurm-strip"
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / "striptest" / "state" / "jobs" / "default"

    env = _base_env("striptest", storage, container_port)
    env["COMPUTEMCP_FORWARD_PORT"] = str(forward_port)
    env["SLURM_STRIP_JOB_ENV"] = "1"
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["SLURM_JOB_OUT"] = str(workdir / "slurm-job.out")
    env["SLURM_JOBID_FILE"] = str(state_dir / "jobid")
    env["PATH"] = stubs.slurm.shell_path

    result = _run_provision(env, workdir, "provision")
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        settings = state_dir / "srun-striptest.settings"
        assert settings.exists()
        assert settings.read_text(), settings
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        endpoint_line = next(
            line for line in result.stdout.splitlines()
            if line.strip().startswith("ENDPOINT")
        )
        assert (
            endpoint_line.strip() == f"ENDPOINT 127.0.0.1:{forward_port}"
        ), endpoint_line
        # The start must NOT have fallen back to the HOME-less failure path:
        # job.sh re-sourced the settings file in its own shell.
        job_out = (workdir / "slurm-job.out").read_text()
        combined = result.stderr + job_out
        assert "Neither COMPUTEMCP_STORAGE_ROOT nor HOME" not in combined, combined
        # It reached the container runtime: the docker stub started the container.
        docker_log = workdir / "docker.log"
        assert docker_log.exists()
        assert "\ndocker start " in docker_log.read_text(), docker_log.read_text()
    finally:
        teardown()


def test_direct_mode_builds_once_starts_once_and_reuses(tmp_path, stubs):
    """No Slurm: direct mode on this node, idempotent on repeat runs.

    Regression core of the feature: first provision must build
    (``docker build --build-arg`` exactly once), create the container and
    start it (``docker start`` exactly once, which in the stub brings up a
    real loopback banner server) and emit the container's PUBLISHED host port.
    Docker publishes an ephemeral host port (the stub maps the container port
    to a distinct 40000+ port), so the endpoint must be the mapping, not the
    container port.  The second provision against the same storage root must
    NOT build or start again: the container is running, so it is reused and
    the same endpoint line is emitted.  This is the "setup if needed / start
    if not running / connect" contract of direct_provision.
    """
    container_port = _free_port()
    workdir = tmp_path / "direct"
    workdir.mkdir()
    storage = workdir / "storage"

    env = _base_env("directtest", storage, container_port)
    published_port = _published_port(container_port)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path

    docker_log = workdir / "docker.log"
    slurm_log = workdir / "slurm.log"

    first = _run_provision(env, workdir, "provision")

    def teardown():
        _cleanup()

    try:
        assert published_port != container_port, (
            "test must exercise a host port distinct from the container port"
        )
        assert first.returncode == 0, (
            f"first provision exited {first.returncode}\n"
            f"stdout:\n{first.stdout}\nstderr:\n{first.stderr}"
        )
        # Direct mode emits Docker's published host port, never the container port.
        assert (
            first.stdout.splitlines()[-1].strip()
            == f"ENDPOINT 127.0.0.1:{published_port}"
        ), first.stdout
        # Direct mode must never touch the scheduler.  The slurm log is
        # empty (sbatch/srun were not resolved; the stubs are not on PATH
        # and the host does not carry the real tools).
        assert not slurm_log.exists() or not slurm_log.read_text().strip(), (
            f"direct mode invoked a Slurm tool:\n{slurm_log.read_text()}"
        )
        # First time: exactly one build, one create, one start.
        assert _docker_counts(docker_log) == {
            "build": 1, "create": 1, "start": 1, "stop": 0,
        }, _docker_counts(docker_log)
        # The published host port must really serve the SSH endpoint;
        # that is what the gateway will forward to.
        assert _wait_port(published_port, timeout=15)

        second = _run_provision(env, workdir, "provision")
        assert second.returncode == 0, second.stderr
        # Same endpoint line, printed again (reuse, not re-provision).
        assert (
            second.stdout.splitlines()[-1].strip()
            == f"ENDPOINT 127.0.0.1:{published_port}"
        ), second.stdout
        # The build/start/reuse invariant: NOTHING rebuilt or restarted on
        # the second run while the container stayed alive.
        assert _docker_counts(docker_log) == {
            "build": 1, "create": 1, "start": 1, "stop": 0,
        }, _docker_counts(docker_log)
        assert "Reusing running container" in second.stderr
        # The tracked mode is direct and status reports a live endpoint.
        assert (
            storage / "directtest" / "state" / "mode"
        ).read_text().strip() == "direct"
        status = subprocess.run(
            ["bash", str(PROVISION), "status"],
            capture_output=True,
            text=True,
            env=env,
            cwd=workdir,
        )
        assert status.returncode == 0
        assert f"endpoint: 127.0.0.1:{published_port}" in status.stdout
        assert "state: running" in status.stdout
    finally:
        teardown()


def test_direct_mode_honors_home_base_prefix_for_container_home(tmp_path, stubs):
    """Direct submit must export the selected home, not the storage fallback.

    ``COMPUTEMCP_HOME_BASE="$HOME/..."`` is resolved by ``select_home`` after
    the top-level export; the direct branch must re-export the resolved
    COMPUTEMCP_HOST_HOME so container.sh mounts the configured home.
    """
    container_port = _free_port()
    workdir = tmp_path / "directhome"
    workdir.mkdir()
    storage = workdir / "storage"
    real_home = tmp_path / "data" / "home"
    real_home.mkdir(parents=True)
    home_link = tmp_path / "home"
    home_link.symlink_to(real_home)

    env = _base_env("directhome", storage, container_port)
    published_port = _published_port(container_port)
    env["HOME"] = str(home_link)
    env["COMPUTEMCP_HOME_BASE"] = "$HOME/direct-homes"
    env.pop("COMPUTEMCP_HOST_HOME", None)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path

    result = _run_provision(env, workdir, "provision")

    def teardown():
        _cleanup()

    try:
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        assert (
            result.stdout.splitlines()[-1].strip()
            == f"ENDPOINT 127.0.0.1:{published_port}"
        ), result.stdout
        expected_home = f"{real_home.resolve()}/direct-homes/shared"
        docker_log = workdir / "docker.log"
        create_lines = [
            line
            for line in docker_log.read_text(encoding="utf-8").splitlines()
            if line.startswith("docker create")
        ]
        assert create_lines, docker_log.read_text(encoding="utf-8")
        assert (
            f"--mount type=bind,src={expected_home},dst=/home/" in create_lines[-1]
        ), create_lines[-1]
        assert f"{storage}/directhome/home" not in create_lines[-1], create_lines[-1]
        assert f"Container home will use {expected_home}" in result.stderr, result.stderr
    finally:
        teardown()


def test_default_container_name_includes_uid(tmp_path, stubs):
    """Without an override the runtime name embeds the remote uid.

    Docker is daemon-global, so ``computemcp-$SYSTEM`` collides for two users
    on the same node.  The default derivation is
    ``computemcp-<id -u>-<system>``; this runs the real provisioner without
    ``COMPUTEMCP_CONTAINER_NAME`` and asserts the docker stub trace carries the
    uid-qualified name, and that its image tag derives from the same name.
    """
    container_port = _free_port()
    workdir = tmp_path / "defaultname"
    workdir.mkdir()
    storage = workdir / "storage"
    published_port = _published_port(container_port)
    expected = f"computemcp-{os.getuid()}-defaultname"

    env = _base_env("defaultname", storage, container_port)
    # Exercise the default derivation, not the pinned test override.
    env.pop("COMPUTEMCP_CONTAINER_NAME", None)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        log = (workdir / "docker.log").read_text(encoding="utf-8", errors="replace")
        # The container was created/started and the image built under the
        # uid-qualified name; the image tag is the lowercased NAME.
        assert f"--name {expected}" in log, log
        assert "docker build --build-arg" in log
        assert f"--tag {expected}:latest" in log, log
        assert f"docker start {expected}" in log, log
        # The stub records the state under a directory named after the container.
        assert (workdir / "dockerstate" / f"ctr-{expected}").is_dir()
    finally:
        _cleanup()


def test_container_name_override_is_used_and_validated(tmp_path, stubs):
    """The optional override is honored and still validated.

    ``COMPUTEMCP_CONTAINER_NAME`` lets an operator pin a name.  A legal value
    is used verbatim in the docker trace; an illegal value (a ``/`` or an empty
    segment) exits 2 with a clear message before any docker command runs.
    """
    container_port = _free_port()
    workdir = tmp_path / "override"
    workdir.mkdir()
    storage = workdir / "storage"
    published_port = _published_port(container_port)

    env = _base_env("overridetest", storage, container_port)
    env["COMPUTEMCP_CONTAINER_NAME"] = "computemcp-custom"
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, result.stderr
        log = (workdir / "docker.log").read_text(encoding="utf-8", errors="replace")
        assert "--name computemcp-custom" in log, log

        # An illegal name is rejected before touching docker.
        bad_workdir = tmp_path / "override-bad"
        bad_workdir.mkdir()
        bad_env = _base_env("overridetest", bad_workdir / "storage", _free_port())
        bad_env["COMPUTEMCP_CONTAINER_NAME"] = "computemcp/evil"
        bad_env["DOCKER_STUB_LOG"] = str(bad_workdir / "docker.log")
        bad_env["DOCKER_STUB_STATE"] = str(bad_workdir / "dockerstate")
        bad_env["PATH"] = stubs.direct.shell_path
        bad = _run_provision(bad_env, bad_workdir, "provision")
        assert bad.returncode == 2, (bad.returncode, bad.stderr)
        assert "Invalid container name" in bad.stderr, bad.stderr
        bad_log = bad_workdir / "docker.log"
        assert not bad_log.exists() or not bad_log.read_text().strip(), (
            "an invalid override still invoked docker"
        )
    finally:
        _cleanup()


def test_direct_mode_status_reports_published_endpoint(tmp_path, stubs):
    """The ``status`` action reports Docker's published host port.

    It must read the recorded ``container.endpoint`` (the real mapping), not
    hardcode the container port, because Docker publishes an ephemeral host
    port for ``--publish 127.0.0.1::<container-port>``.
    """
    container_port = _free_port()
    workdir = tmp_path / "status"
    workdir.mkdir()
    storage = workdir / "storage"
    published_port = _published_port(container_port)

    env = _base_env("statustest", storage, container_port)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path

    def teardown():
        _cleanup()

    try:
        provision = _run_provision(env, workdir, "provision")
        assert provision.returncode == 0, provision.stderr
        # The endpoint file holds the real published mapping.
        endpoint_file = storage / "statustest" / "state" / "container.endpoint"
        assert endpoint_file.read_text().strip() == (
            f"127.0.0.1:{published_port}"
        ), endpoint_file.read_text()
        status = subprocess.run(
            ["bash", str(PROVISION), "status"],
            capture_output=True,
            text=True,
            env=env,
            cwd=workdir,
        )
        assert status.returncode == 0, status.stderr
        assert f"endpoint: 127.0.0.1:{published_port}" in status.stdout, status.stdout
        assert f"endpoint: 127.0.0.1:{container_port}" not in status.stdout
        assert "state: running" in status.stdout
    finally:
        teardown()


def test_direct_mode_live_port_beats_stale_cached_endpoint(tmp_path, stubs):
    """A changed published port heals even with a stale ``container.endpoint``.

    Regression for the daemon-restart staleness bug: the cached endpoint used
    to be returned whenever it was valid-format, BEFORE the live runtime query,
    so a Docker daemon restart that re-published the container on a new
    ephemeral host port left the gateway forwarding to the dead port on every
    ``status``/``target-refresh``.  The live ``docker container port`` query is
    now authoritative; a stale file must neither be emitted nor survive the
    call, and the reported endpoint must match the current published port.
    """
    container_port = _free_port()
    workdir = tmp_path / "stale"
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / "staletest" / "state"
    old_port = _published_port(container_port)
    new_port = _published_port(container_port)
    assert old_port != new_port and new_port != container_port

    env = _base_env("staletest", storage, container_port)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(old_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path

    def teardown():
        _cleanup()

    try:
        first = _run_provision(env, workdir, "provision")
        assert first.returncode == 0, first.stderr
        assert (
            first.stdout.splitlines()[-1].strip()
            == f"ENDPOINT 127.0.0.1:{old_port}"
        ), first.stdout

        # Simulate a daemon restart that re-publishes on a new host port: the
        # stub reports the new mapping while the cached file still holds the
        # dead one.
        endpoint_file = state_dir / "container.endpoint"
        endpoint_file.write_text(f"127.0.0.1:{old_port}\n", encoding="utf-8")
        env["DOCKER_STUB_PUBLISHED_PORT"] = str(new_port)

        second = _run_provision(env, workdir, "provision")
        assert second.returncode == 0, second.stderr
        assert (
            second.stdout.splitlines()[-1].strip()
            == f"ENDPOINT 127.0.0.1:{new_port}"
        ), second.stdout
        # The stale file was refreshed to the live mapping.
        assert endpoint_file.read_text().strip() == f"127.0.0.1:{new_port}"

        status = subprocess.run(
            ["bash", str(PROVISION), "status"],
            capture_output=True,
            text=True,
            env=env,
            cwd=workdir,
        )
        assert status.returncode == 0, status.stderr
        assert f"endpoint: 127.0.0.1:{new_port}" in status.stdout, status.stdout
        assert f"endpoint: 127.0.0.1:{old_port}" not in status.stdout
    finally:
        teardown()


def test_direct_apptainer_ephemeral_port_reports_published_endpoint(tmp_path, stubs):
    """Direct Apptainer with port 0 must report the published ephemeral port.

    ``COMPUTEMCP_CONTAINER_PORT=0`` makes the container helper pick a free
    port and publish it in ``$STATE/container.port`` and
    ``$STATE/container.endpoint``.  The provisioning resolver used to print
    ``127.0.0.1:0`` for Apptainer, which the gateway rejects and which never
    matches the running instance.
    """
    workdir = tmp_path / "appport"
    workdir.mkdir()
    storage = workdir / "storage"
    system = "appport"
    state_dir = storage / system / "state"
    sandbox_root = workdir / "sandboxroot"
    sandbox = _make_fake_sandbox(sandbox_root)
    host_home = storage / system / "home"
    configure, sandbox, host_home = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox, host_home=host_home
    )
    assert configure.returncode == 0, configure.stderr

    app_bin = workdir / "bin"
    app_bin.mkdir()
    banner_pid = workdir / "banner.pid"
    _write_stub(
        app_bin / "apptainer",
        "#!/usr/bin/env bash\n"
        'if [ "${1:-}" = instance ] && [ "${2:-}" = list ]; then exit 0; fi\n'
        'if [ "${1:-}" = instance ] && [ "${2:-}" = start ]; then\n'
        '    PORT="$(cat "$COMPUTEMCP_STATE_DIR/runtime/container.port")"\n'
        f'    nohup python3 {shlex.quote(str(stubs.banner))} "$PORT" '
        f'>/dev/null 2>&1 </dev/null &\n'
        f'    echo "$!" > {shlex.quote(str(banner_pid))}\n'
        "fi\n"
        "exit 0\n",
    )
    _write_stub(app_bin / "ss", "#!/bin/sh\nexit 0\n")

    env = _base_env(system, storage, 0)
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "apptainer"
    env["COMPUTEMCP_IMAGE"] = "docker://ubuntu:24.04"
    env["COMPUTEMCP_SANDBOX_DIR"] = str(sandbox)
    env["COMPUTEMCP_HOST_HOME"] = str(host_home)
    env["COMPUTEMCP_FORWARD_PORT"] = str(_free_port())
    env["COMPUTEMCP_SSH_WAIT_SECONDS"] = "15"
    env["PATH"] = str(app_bin) + os.pathsep + stubs.direct.shell_path

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        published_port = int((state_dir / "container.port").read_text().strip())
        assert 1 <= published_port <= 65535, published_port
        assert (
            state_dir / "container.endpoint"
        ).read_text().strip() == f"127.0.0.1:{published_port}"
        assert (
            result.stdout.splitlines()[-1].strip()
            == f"ENDPOINT 127.0.0.1:{published_port}"
        ), result.stdout
        assert "127.0.0.1:0" not in result.stdout
        status = _run_provision(env, workdir, "status")
        assert status.returncode == 0, status.stderr
        assert f"endpoint: 127.0.0.1:{published_port}" in status.stdout, status.stdout
        assert "endpoint: 127.0.0.1:0" not in status.stdout
    finally:
        if banner_pid.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(banner_pid.read_text().strip()), 15)
        _cleanup()


def test_direct_stop_without_container_runtime_env(tmp_path, stubs):
    """``stop`` with only COMPUTEMCP_STATE_DIR must still stop the container.

    Regression: the gateway invoked ``stop`` with no COMPUTEMCP_* environment,
    so the helper exited 2 with "must be apptainer or docker" and the remote
    container was never stopped.  With the runtime recorded in
    ``$STATE/container.runtime`` at provision time, ``stop`` derives it and
    stops the container without any runtime variable.
    """
    container_port = _free_port()
    workdir = tmp_path / "stopenv"
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / "stopruntime" / "state"
    published_port = _published_port(container_port)

    provision_env = _base_env("stopruntime", storage, container_port)
    provision_env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    provision_env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    provision_env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    provision_env["PATH"] = stubs.direct.shell_path

    def teardown():
        _cleanup()

    try:
        provision = _run_provision(provision_env, workdir, "provision")
        assert provision.returncode == 0, provision.stderr
        assert (state_dir / "container.runtime").read_text().strip() == "docker"

        # The gateway-style stop environment: state dir only, no COMPUTEMCP_*
        # runtime/port/system.  PATH still reaches the docker stub.
        stop_env = {
            "PATH": stubs.direct.shell_path,
            "HOME": os.environ.get("HOME", str(workdir)),
            "COMPUTEMCP_STATE_DIR": str(state_dir),
            # The provisioner that created ``computemcp-stopruntime`` used this
            # pinned override; the env-less stop must resolve the same name.
            "COMPUTEMCP_CONTAINER_NAME": "computemcp-stopruntime",
            "BANNER_SERVER": str(stubs_banner_path()),
            "DOCKER_STUB_LOG": str(workdir / "docker-stop.log"),
            "DOCKER_STUB_STATE": str(workdir / "dockerstate"),
        }
        stop = subprocess.run(
            ["bash", str(PROVISION), "stop"],
            capture_output=True,
            text=True,
            timeout=60,
            env=stop_env,
            cwd=workdir,
        )
        assert "must be apptainer or docker" not in stop.stderr, stop.stderr
        assert stop.returncode == 0, (
            f"stop exited {stop.returncode}\nstdout:{stop.stdout}\nstderr:{stop.stderr}"
        )
        # The container was actually stopped through the docker runtime.
        stop_log = workdir / "docker-stop.log"
        assert stop_log.exists(), "docker stub did not run for stop"
        assert "docker stop computemcp-stopruntime" in stop_log.read_text()
        # And it no longer serves the endpoint.
        assert not _wait_port(published_port, timeout=3)
    finally:
        teardown()


def test_shell_without_container_runtime_env(tmp_path, stubs, fake_slurm_env):
    """``shell`` with only COMPUTEMCP_STATE_DIR must derive the runtime.

    Regression: the runtime derivation only covered stop/status/detach/cancel,
    so an env-less shell exported an empty COMPUTEMCP_CONTAINER_RUNTIME and
    aborted inside computemcp-container.sh with exit 2.  The runtime recorded
    in ``$STATE/container.runtime`` at prepare time must reach the compute node.
    """
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "shellenv", job_id="sh"
    )
    jobdir = _job_dir(storage, "shellenv", "sh")
    prepared = _run_provision(env, workdir, "prepare", "sh")
    assert prepared.returncode == 0, prepared.stderr
    assert (jobdir / "mode").read_text().strip() == "slurm"
    assert (jobdir / "container.runtime").read_text().strip() == "docker"
    (jobdir / "jobid").write_text("4242\n", encoding="utf-8")
    (jobdir / "ready").write_text("fake-node\n", encoding="utf-8")

    shell_log = workdir / "shell-runtime.log"
    shell_bin = workdir / "shell-bin"
    shell_bin.mkdir()
    _write_stub(
        shell_bin / "srun",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s|%s\\n' \"${{COMPUTEMCP_CONTAINER_RUNTIME:-}}\" \"$*\" >> '{shell_log}'\n"
        "case \"${COMPUTEMCP_CONTAINER_RUNTIME:-}\" in\n"
        "  apptainer|docker) ;;\n"
        "  \"\") echo 'COMPUTEMCP_CONTAINER_RUNTIME must be apptainer or docker.' >&2; exit 2 ;;\n"
        "  *) echo \"Unsupported container runtime: $COMPUTEMCP_CONTAINER_RUNTIME\" >&2; exit 2 ;;\n"
        "esac\n"
        "exit 0\n",
    )
    shell_env = {
        "PATH": str(shell_bin) + os.pathsep + stubs.direct.shell_path,
        "HOME": os.environ.get("HOME", str(workdir)),
        "COMPUTEMCP_STATE_DIR": str(jobdir),
    }
    shell = subprocess.run(
        ["bash", str(PROVISION), "shell", "sh"],
        capture_output=True,
        text=True,
        timeout=60,
        env=shell_env,
        cwd=workdir,
    )
    assert "must be apptainer or docker" not in shell.stderr, shell.stderr
    assert shell.returncode == 0, (
        f"shell exited {shell.returncode}\nstdout:{shell.stdout}\nstderr:{shell.stderr}"
    )
    line = shell_log.read_text(encoding="utf-8").strip()
    runtime, args = line.split("|", 1)
    assert runtime == "docker", line
    assert "--jobid=4242" in args, line
    assert "--pty" in args, line


def test_direct_mode_hook_marker_applied_on_login(tmp_path, stubs):
    """COMPUTEMCP_PROVISION_ENV lines run in the login-node shell.

    One hook line creates a marker file in the provisioning CWD: the helper
    must apply the line before the container steps (so the marker exists)
    and still emit the endpoint (a successful hook does not break the path).
    This covers the login-node half of the hook contract.
    """
    container_port = _free_port()
    workdir = tmp_path / "hookok"
    workdir.mkdir()
    storage = workdir / "storage"
    marker = workdir / "hook-login-marker"

    env = _base_env("hookok", storage, container_port)
    published_port = _published_port(container_port)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path
    env["COMPUTEMCP_PROVISION_ENV"] = f"touch {marker}"

    result = _run_provision(env, workdir, "provision")

    def teardown():
        _cleanup()

    try:
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n{result.stderr}"
        )
        assert marker.exists(), "login-node hook line did not run"
        assert (
            result.stdout.splitlines()[-1].strip()
            == f"ENDPOINT 127.0.0.1:{published_port}"
        ), result.stdout
    finally:
        teardown()


def test_direct_mode_failing_hook_aborts_before_container(tmp_path, stubs):
    """A failing COMPUTEMCP_PROVISION_ENV line must abort the provision.

    The helper runs every hook line in the provisioning shell under
    ``set -euo pipefail``; a failing line (``false``) therefore exits before
    the container is ever built or started and no state is written.  This is
    the guard against a misconfigured ``module load`` leaving a
    half-provisioned target behind.
    """
    container_port = _free_port()
    workdir = tmp_path / "hookfail"
    workdir.mkdir()
    storage = workdir / "storage"

    env = _base_env("hookfail", storage, container_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path
    env["COMPUTEMCP_PROVISION_ENV"] = "false"

    result = _run_provision(env, workdir, "provision")
    assert result.returncode != 0, (
        f"expected non-zero, got {result.returncode}\n{result.stdout}"
    )
    # The hook aborted before any container runtime use.
    docker_log = workdir / "docker.log"
    assert not docker_log.exists() or not docker_log.read_text().strip()
    # No state (no jobid; no mode file) was written either.
    state_dir = storage / "hookfail" / "state"
    assert not (state_dir / "jobid").exists()
    assert not (state_dir / "mode").exists()


def test_job_sh_reapplies_hook_from_settings_file(tmp_path, stubs, housekeeping):
    """computemcp-job.sh re-applies hook lines in the job step.

    A login-node ``module load`` does not propagate into the allocation, so
    the per-job settings file transports ``COMPUTEMCP_PROVISION_ENV`` (via
    ``%q``) and the batch script re-runs each line in its own shell before
    the container starts.  This runs the REAL job.sh with a settings file
    whose two hook lines create a marker and append a count: both must be
    applied in the job shell while job.sh starts the container directly on
    the batch node (banner already running) and keeps the allocation alive
    until this test tears it down.
    """
    container_port = _free_port()
    workdir = tmp_path / "jobhook"
    workdir.mkdir()
    jobdir = workdir / "jobcheck"
    jobdir.mkdir()
    state_dir = jobdir / "state"
    storage = workdir / "storage"

    env = _base_env("jobhook", storage, container_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.slurm.shell_path

    hook_marker = workdir / "job-hook-marker"
    hook_count = workdir / "job-hook-count"
    lines = (f"touch {hook_marker}", f"echo applied >> {hook_count}")
    env["COMPUTEMCP_PROVISION_ENV"] = "\n".join(lines)

    # Pre-seed everything the stub "start" path needs so the job's container
    # start succeeds without an image build: an existing, labeled container
    # plus a live banner server on the container port.
    dockerstate = workdir / "dockerstate"
    ctr_dir = dockerstate / "ctr-computemcp-jobhook"
    ctr_dir.mkdir(parents=True)
    (ctr_dir / "running").touch()
    (ctr_dir / "owner").write_text(str(os.getuid()), encoding="utf-8")
    (ctr_dir / "system").write_text("jobhook", encoding="utf-8")
    housekeeping.start_banner(container_port)
    assert _wait_port(container_port, timeout=15)

    settings = jobdir / "settings"
    settings.write_text(
        "\n".join(
            [
                "export COMPUTEMCP_SYSTEM=jobhook",
                f"export COMPUTEMCP_STATE_DIR={state_dir}",
                f"export COMPUTEMCP_SANDBOX_DIR={jobdir / 'sandbox'}",
                f"export COMPUTEMCP_HOST_HOME={jobdir / 'home'}",
                "export COMPUTEMCP_CONTAINER_RUNTIME=docker",
                "export COMPUTEMCP_IMAGE=docker://ubuntu:22.04",
                "export COMPUTEMCP_GPU_VENDORS=''",
                "export COMPUTEMCP_CPUS_PER_NODE=''",
                "export COMPUTEMCP_GPUS_PER_NODE=''",
                "export COMPUTEMCP_MEMORY_PER_NODE_MIB=''",
                f"export COMPUTEMCP_CONTAINER_PORT={container_port}",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=15",
                "export COMPUTEMCP_SSH_USER=agent",
                "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAATEST fixture@test'",
                "export COMPUTEMCP_CPU_BIND=none",
                "export COMPUTEMCP_SRUN_ARGS=''",
                "export COMPUTEMCP_PROVISION_ENV="
                + _shell_quote(env["COMPUTEMCP_PROVISION_ENV"]),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    # Validate the round-trip before launch: sourcing the settings file must
    # reproduce the original hook byte-for-byte (spaces, newlines, parens).
    check = subprocess.run(
        ["bash", "-c",
         f"source {settings}; printf '%s' \"$COMPUTEMCP_PROVISION_ENV\""],
        capture_output=True,
        text=True,
        env=env,
    )
    assert check.returncode == 0, check.stderr
    assert check.stdout == env["COMPUTEMCP_PROVISION_ENV"]

    job_env = dict(env)
    job_env["SLURM_JOB_ID"] = "7777"
    stderr_path = workdir / "job.sh.stderr"
    job = subprocess.Popen(
        ["bash", str(JOB), str(settings)],
        env=job_env,
        cwd=jobdir,
        stdout=subprocess.DEVNULL,
        stderr=stderr_path.open("wb"),
        start_new_session=True,
    )
    try:
        # The job keeps the allocation alive forever; wait for both hook lines
        # and for the container start path to publish readiness.  Waiting only
        # for the hook files races the docker stub's first invocation and sees
        # no docker.log before container.sh has started.
        ready_file = state_dir / "ready"
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if (
                hook_marker.exists()
                and hook_count.exists()
                and ready_file.exists()
            ):
                break
            if job.poll() is not None:
                break
            time.sleep(0.1)
        stderr = stderr_path.read_text(encoding="utf-8", errors="replace")
        assert hook_marker.exists(), (
            f"job.sh did not apply the compute-node hook line; "
            f"job_exited={job.poll() is not None}\n"
            f"job stderr:\n{stderr}"
        )
        counts = hook_count.read_text(encoding="utf-8", errors="replace").splitlines()
        assert counts == ["applied"], counts
        assert ready_file.exists(), (
            "job.sh did not start the container and publish readiness; "
            f"job_exited={job.poll() is not None}\n"
            f"job stderr:\n{stderr}"
        )
        # The start ran directly on the batch node: the docker stub saw the
        # container start path run (it would not appear if the start had been
        # wrapped in an srun step that exits).
        docker_log = (workdir / "docker.log").read_text(
            encoding="utf-8", errors="replace"
        )
        assert "docker container inspect computemcp-jobhook" in docker_log, docker_log
        assert job.poll() is None, (
            "job.sh exited instead of keeping the allocation alive; "
            f"job stderr:\n{stderr}"
        )
    finally:
        if job.poll() is None:
            with contextlib.suppress(OSError):
                os.killpg(job.pid, 15)
            with contextlib.suppress(Exception):
                job.wait(timeout=10)
        housekeeping.stop()


def test_slurm_mode_settings_roundtrip_preserves_hook(tmp_path, stubs):
    """The per-job settings file transports the hook byte-for-byte.

    The slurm path (covered in the sbatch test) writes
    ``srun-<system>.settings`` BEFORE submitting the job so the batch script
    can source it.  This test runs the real provision in slurm mode with a
    multi-line hook (spaces + parentheses + an embedded newline boundary) and
    asserts the settings file round-trips the value through bash ``source``
    exactly, which is the transport contract between login and compute node.
    """
    container_port = _free_port()
    forward_port = _free_port()
    published_port = _published_port(container_port)
    workdir = tmp_path / "slurmhk"
    workdir.mkdir()
    storage = workdir / "storage"

    env = _base_env("slurmhk", storage, container_port)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["COMPUTEMCP_FORWARD_PORT"] = str(forward_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    state_dir_slurm = storage / "slurmhk" / "state" / "jobs" / "default"
    env["SLURM_JOBID_FILE"] = str(state_dir_slurm / "jobid")
    env["SLURM_JOB_OUT"] = str(workdir / "slurm-job.out")
    env["PATH"] = stubs.slurm.shell_path
    # Deliberately spicy values: newline delimiter, spaces, $ and (;
    # %q must protect every character for the transport to be safe.
    marker_a = workdir / "hook-a (v1)"
    marker_b = workdir / "hook-b $x"
    # Hook lines are user-authored shell (that is what makes `module load x`
    # and `source ...` work), so literal paths with spaces/parentheses must be
    # quoted by the author.  Single-quote each path; the value still carries
    # `(`, spaces, `$`, `;` and a newline, which is what the %q transport must
    # protect when the settings file is sourced on the compute node.
    hook = (
        f"touch '{marker_a}'\n"
        f"printf '%s\\n' 'x ($y) ;' > '{marker_b}'"
    )
    env["COMPUTEMCP_PROVISION_ENV"] = hook

    result = _run_provision(env, workdir, "provision")
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        settings = (storage / "slurmhk" / "state" / "jobs" / "default") / "srun-slurmhk.settings"
        assert settings.exists()
        check = subprocess.run(
            ["bash", "-c",
             f"source {settings}; printf '%s' \"$COMPUTEMCP_PROVISION_ENV\""],
            capture_output=True,
            text=True,
        )
        assert check.returncode == 0, check.stderr
        assert check.stdout == hook, (
            f"round-trip mismatch:\nexpected {hook!r}\ngot      {check.stdout!r}"
        )
        # The login shell ALSO ran both lines (apply_provision_env), so
        # marker-a exists; marker-b holds the literal 'x ($y) ;' line.
        assert marker_a.exists(), "line 1 of the hook did not run on the login node"
        assert (
            marker_b.read_text(encoding="utf-8", errors="replace")
            == "x ($y) ;\n"
        ), marker_b.read_text(encoding="utf-8", errors="replace")
    finally:
        teardown()


def test_slurm_settings_roundtrip_data_activation_keys(tmp_path, stubs):
    """write_settings transports the data-activation settings when present."""
    container_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "slurmgen", container_port
    )
    env["COMPUTEMCP_DEPLOYMENT_GENERATION"] = "42"
    env["COMPUTEMCP_DATA_ACTIVATION_TIMEOUT"] = "600"
    env["COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS"] = "0.5"
    try:
        result = _raw_run_provision(env, workdir, "prepare")
        assert result.returncode == 0, (result.returncode, result.stderr)
        settings = state_dir / "srun-slurmgen.settings"
        assert settings.exists()
        check = subprocess.run(
            [
                "bash",
                "-c",
                f"source {settings}; printf '%s|%s|%s' "
                '"$COMPUTEMCP_DEPLOYMENT_GENERATION" '
                '"$COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" '
                '"$COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS"',
            ],
            capture_output=True,
            text=True,
        )
        assert check.returncode == 0, check.stderr
        assert check.stdout == "42|600|0.5"
    finally:
        _cleanup()


def test_slurm_settings_omits_data_activation_keys_when_unset(tmp_path, stubs):
    container_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "slurmnoactivation", container_port
    )
    env.pop("COMPUTEMCP_DEPLOYMENT_GENERATION", None)
    env.pop("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT", None)
    env.pop("COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS", None)
    try:
        result = _raw_run_provision(env, workdir, "prepare")
        assert result.returncode == 0, (result.returncode, result.stderr)
        settings = state_dir / "srun-slurmnoactivation.settings"
        text = settings.read_text()
        assert "COMPUTEMCP_DEPLOYMENT_GENERATION" not in text
        assert "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" not in text
        assert "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS" not in text
    finally:
        _cleanup()


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("COMPUTEMCP_DEPLOYMENT_GENERATION", "-1"),
        ("COMPUTEMCP_DEPLOYMENT_GENERATION", "abc"),
        ("COMPUTEMCP_DEPLOYMENT_GENERATION", "1; touch /tmp/injected"),
        ("COMPUTEMCP_DEPLOYMENT_GENERATION", "1000000000000"),
        ("COMPUTEMCP_DEPLOYMENT_GENERATION", ""),
        ("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT", "0"),
        ("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT", "3601"),
        ("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT", "abc"),
        ("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT", "1; touch /tmp/injected"),
        ("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT", ""),
        ("COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS", "-1"),
        ("COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS", "86401"),
        ("COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS", "abc"),
        ("COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS", "1; touch /tmp/injected"),
    ],
)
def test_slurm_settings_rejects_unsafe_data_activation_values(
    tmp_path, stubs, variable, value
):
    container_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "slurmbadactivation", container_port
    )
    env[variable] = value
    try:
        result = _raw_run_provision(env, workdir, "prepare")
        assert result.returncode == 2, (result.returncode, result.stderr)
        assert "Invalid COMPUTEMCP_" in result.stderr
        assert not (state_dir / "srun-slurmbadactivation.settings").exists()
    finally:
        _cleanup()


def test_prepare_defers_docker_container_creation_for_data_jobs(tmp_path, stubs):
    """A data-enabled prepare builds the image but never creates the container."""
    container_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "slurmdefer", container_port
    )
    env["COMPUTEMCP_DEFER_DOCKER_CONTAINER"] = "1"
    docker_log = workdir / "docker.log"
    docker_state = workdir / "dockerstate"
    try:
        result = _raw_run_provision(env, workdir, "prepare")
        assert result.returncode == 0, (result.returncode, result.stderr)
        assert (state_dir / "srun-slurmdefer.settings").exists()
        log = docker_log.read_text(encoding="utf-8")
        assert "docker build --build-arg" in log, log
        assert "\ndocker create" not in log and not log.startswith("docker create"), log
        assert not list(docker_state.glob("ctr-*")), list(docker_state.iterdir())
    finally:
        _cleanup()


# --- Build location: login vs compute node ---------------------------------


def _provision_slurm_arrays(tmp_path):
    """Write an argv-recording ``apptainer`` stub and return its bin dir.

    The login-node runtime check (``command -v apptainer``) needs a stub so the
    test does not depend on Apptainer being installed; the recorded argv lets a
    test prove whether the login node attempted a build.
    """
    root = tmp_path / "stublog"
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True)
    stub = bin_dir / "apptainer"
    stub.write_text(
        f'#!/usr/bin/env bash\nprintf \'apptainer %s\\n\' "$*" >> {root}/apptainer.log\nexit 0\n',
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return root, bin_dir


def _base_apptainer_env(system, storage_root, port, container_name):
    env = {
        "PATH": os.environ.get("PATH", ""),
        "COMPUTEMCP_SYSTEM": system,
        "COMPUTEMCP_STORAGE_ROOT": str(storage_root),
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_CONTAINER_NAME": container_name,
        "COMPUTEMCP_CONTAINER_PORT": str(port),
        "COMPUTEMCP_FORWARD_PORT": str(port + 1),
        "COMPUTEMCP_SSH_WAIT_SECONDS": "15",
        "COMPUTEMCP_WAIT_SECONDS": "60",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
        "COMPUTEMCP_NODES": "1",
    }
    return env


def test_provision_compute_build_skips_login_build(tmp_path, stubs):
    """build-location = compute: the login node must NOT build the sandbox.

    The architecture-mismatched partition case: the login node is x86-64 but the
    compute node is aarch64, so a login-node ``apptainer build`` would produce a
    sandbox that fails with exec format error.  With no sandbox present, the
    login-node provision must instead print the informational message, carry
    ``COMPUTEMCP_BUILD_LOCATION=compute`` into the per-job settings, and submit
    the allocation so the batch job builds it on the compute node.
    """
    container_port = _free_port()
    forward_port = _free_port()
    workdir = tmp_path / "computebuild"
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / "archtest" / "state" / "jobs" / "default"

    env = _base_apptainer_env(
        "archtest", storage, container_port, "computemcp-archtest"
    )
    env["COMPUTEMCP_FORWARD_PORT"] = str(forward_port)
    env["COMPUTEMCP_BUILD_LOCATION"] = "compute"
    env["COMPUTEMCP_WAIT_SECONDS"] = "3"
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    # No SLURM_JOB_OUT: the sbatch stub does not launch the batch job, so only
    # the login-node phase runs.  Any apptainer build here would be the bug this
    # test guards against; the job-owned build is covered separately.
    env["SLURM_JOBID_FILE"] = str(state_dir / "jobid")
    _root, app_bin = _provision_slurm_arrays(tmp_path)
    env["PATH"] = str(app_bin) + os.pathsep + stubs.slurm.shell_path

    result = _run_provision(env, workdir, "provision")

    try:
        # The login node skipped the build: no sandbox tree and no build call.
        assert not (storage / "archtest" / "sandbox").exists()
        assert "will be built on the compute node" in result.stderr, result.stderr
        app_log = _root / "apptainer.log"
        assert not app_log.exists() or "build" not in app_log.read_text(
            encoding="utf-8"
        ), app_log.read_text(encoding="utf-8")
        # The submission still happened and the settings carry the flag.
        settings = state_dir / "srun-archtest.settings"
        assert settings.exists()
        assert "export COMPUTEMCP_BUILD_LOCATION=compute" in settings.read_text()
        assert "sbatch --parsable" in (workdir / "slurm.log").read_text()
    finally:
        _cleanup()


def test_provision_login_build_unchanged_by_default(tmp_path, stubs):
    """The default build-location = login keeps the existing build behavior.

    A missing Apptainer sandbox is built on the login node before submission;
    the stub records the login-node build call.
    """
    container_port = _free_port()
    forward_port = _free_port()
    workdir = tmp_path / "loginbuild"
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / "loginbuild" / "state" / "jobs" / "default"

    env = _base_apptainer_env(
        "loginbuild", storage, container_port, "computemcp-loginbuild"
    )
    env["COMPUTEMCP_FORWARD_PORT"] = str(forward_port)
    env["COMPUTEMCP_WAIT_SECONDS"] = "3"
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    # No SLURM_JOB_OUT: only the login-node phase runs; the stub apptainer
    # records the login-node build that this default must perform.
    env["SLURM_JOBID_FILE"] = str(state_dir / "jobid")
    _root, app_bin = _provision_slurm_arrays(tmp_path)
    env["PATH"] = str(app_bin) + os.pathsep + stubs.slurm.shell_path

    result = _run_provision(env, workdir, "provision")

    try:
        assert "building it on the login node" in result.stderr, result.stderr
        app_log = (_root / "apptainer.log").read_text(encoding="utf-8")
        assert "build" in app_log, app_log
    finally:
        _cleanup()


def test_provision_rejects_invalid_build_location(tmp_path, stubs):
    """An unknown build-location is rejected with exit 2 before any build."""
    container_port = _free_port()
    workdir = tmp_path / "badbuild"
    workdir.mkdir()
    storage = workdir / "storage"
    env = _base_apptainer_env(
        "badbuild", storage, container_port, "computemcp-badbuild"
    )
    env["COMPUTEMCP_BUILD_LOCATION"] = "head"
    env["PATH"] = stubs.slurm.shell_path

    result = _run_provision(env, workdir, "provision")
    assert result.returncode == 2, (result.returncode, result.stderr)
    assert "Invalid COMPUTEMCP_BUILD_LOCATION" in result.stderr, result.stderr
    assert not (storage / "badbuild" / "sandbox").exists()


def test_provision_compute_without_slurm_falls_back_to_login(tmp_path, stubs):
    """Direct mode + build-location = compute warns and builds on the node.

    There is no allocation to build on, so the helper falls back to the default
    login-node build and still provisions successfully in direct mode.
    """
    container_port = _free_port()
    workdir = tmp_path / "directcompute"
    workdir.mkdir()
    storage = workdir / "storage"
    published_port = _published_port(container_port)

    env = _base_env("directcompute", storage, container_port)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published_port)
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["COMPUTEMCP_BUILD_LOCATION"] = "compute"
    env["PATH"] = stubs.direct.shell_path

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, (result.returncode, result.stderr)
        assert "requires Slurm" in result.stderr, result.stderr
        # It fell back to a normal direct-mode build on this node.
        assert _docker_counts(workdir / "docker.log")["build"] == 1
    finally:
        _cleanup()


def test_job_sh_builds_sandbox_on_compute_node(tmp_path, stubs):
    """build-location = compute: job.sh builds+configures before start.

    The login node skipped the build, so the batch script (running on the first
    allocated compute node) must build and configure the sandbox there before
    starting the container.  The stub apptainer log proves the build ran on the
    compute node.
    """
    APPTH = tmp_path / "apptainer-stub"
    APPTH.mkdir()
    call_log = tmp_path / "apptainer.log"
    app = APPTH / "apptainer"
    app.write_text(
        "#!/usr/bin/env bash\n"
        f'printf \'apptainer %s\\n\' "$*" >> {call_log}\n'
        "exit 0\n",
        encoding="utf-8",
    )
    app.chmod(0o755)

    workdir = tmp_path / "jobbuild"
    workdir.mkdir()
    state = workdir / "state"
    state.mkdir()
    sandbox = workdir / "sandbox"
    bundle = BUNDLE_DIR
    settings = workdir / "settings"
    settings.write_text(
        "\n".join(
            [
                "export COMPUTEMCP_SYSTEM=archtest",
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_SANDBOX_DIR={sandbox}",
                f"export COMPUTEMCP_HOST_HOME={workdir / 'home'}",
                "export COMPUTEMCP_CONTAINER_RUNTIME=apptainer",
                "export COMPUTEMCP_IMAGE=docker://ubuntu:24.04",
                "export COMPUTEMCP_BUILD_LOCATION=compute",
                "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAATEST fixture@test'",
                "export COMPUTEMCP_SSH_USER=ubuntu",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=2",
                f"export COMPUTEMCP_CONTAINER_PORT={_free_port()}",
                f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
                "export COMPUTEMCP_SRUN_ARGS=''",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["SLURM_JOB_ID"] = "9876"
    env["PATH"] = (
        str(APPTH) + os.pathsep + stubs.slurm.shell_path
    )
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=workdir,
    )
    calls = call_log.read_text(encoding="utf-8") if call_log.exists() else ""
    # The batch script reached the compute-node container build path: the
    # apptainer stub saw the build command.  The stub build makes no sandbox, so
    # the single build command is the proof that the job owned the build (a real
    # build produces the sandbox and its built-in configure installs the key).
    assert "build" in calls, (calls, result.stderr, result.stdout)


def test_job_sh_compute_build_docker_reuses_existing_and_builds_missing(
    tmp_path, stubs
):
    """Docker compute-location gate checks the daemon, not sandbox-dir existence."""
    for label, existing in (("existing", True), ("missing", False)):
        scenario = tmp_path / label
        scenario.mkdir()
        state = scenario / "state"
        state.mkdir()
        host_home = scenario / "home"
        host_home.mkdir()
        container_port = _free_port()
        published_port = _published_port(container_port)
        job_id = "job-1"
        name = f"computemcp-{os.getuid()}-jdocker-{job_id}"
        docker_log = scenario / "docker.log"
        docker_state = scenario / "dockerstate"
        if existing:
            ctr = docker_state / f"ctr-{name}"
            ctr.mkdir(parents=True)
            (ctr / "owner").write_text(str(os.getuid()), encoding="utf-8")
            (ctr / "system").write_text("jdocker", encoding="utf-8")
        settings = scenario / "settings"
        settings.write_text(
            "\n".join(
                [
                    "export COMPUTEMCP_SYSTEM=jdocker",
                    f"export COMPUTEMCP_STATE_DIR={state}",
                    f"export COMPUTEMCP_STORAGE_ROOT={scenario / 'storage'}",
                    f"export COMPUTEMCP_HOST_HOME={host_home}",
                    "export COMPUTEMCP_CONTAINER_RUNTIME=docker",
                    "export COMPUTEMCP_IMAGE=docker://ubuntu:24.04",
                    "export COMPUTEMCP_BUILD_LOCATION=compute",
                    f"export COMPUTEMCP_SANDBOX_DIR={scenario / 'absent-sandbox'}",
                    "export COMPUTEMCP_ROOT_MODE=fakeroot",
                    "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAATEST fixture@test'",
                    "export COMPUTEMCP_SSH_USER=ubuntu",
                    "export COMPUTEMCP_SSH_WAIT_SECONDS=5",
                    f"export COMPUTEMCP_CONTAINER_PORT={container_port}",
                    f"export COMPUTEMCP_JOB_ID={job_id}",
                    f"export COMPUTEMCP_BUNDLE_DIR={BUNDLE_DIR}",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        env = dict(os.environ)
        env.update(
            {
                "SLURM_JOB_ID": "9981" if existing else "9982",
                "PATH": stubs.direct.shell_path,
                "BANNER_SERVER": str(stubs_banner_path()),
                "DOCKER_STUB_LOG": str(docker_log),
                "DOCKER_STUB_STATE": str(docker_state),
                "DOCKER_STUB_PUBLISHED_PORT": str(published_port),
            }
        )
        stdout_path = scenario / "stdout"
        stderr_path = scenario / "stderr"
        with stdout_path.open("w", encoding="utf-8") as out_stream, (
            stderr_path.open("w", encoding="utf-8")
        ) as err_stream:
            proc = subprocess.Popen(
                ["/bin/bash", str(JOB), str(settings)],
                stdin=subprocess.DEVNULL,
                stdout=out_stream,
                stderr=err_stream,
                text=True,
                env=env,
                cwd=scenario,
                start_new_session=True,
            )
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if (state / "ready").is_file():
                    break
                if proc.poll() is not None:
                    break
                time.sleep(0.05)
            ready = (state / "ready").is_file()
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=10)
            stdout = stdout_path.read_text(encoding="utf-8")
            stderr = stderr_path.read_text(encoding="utf-8")
            assert ready, (label, proc.returncode, stdout, stderr)
            assert "already exists; use update" not in stderr, stderr
            text = (
                docker_log.read_text(encoding="utf-8")
                if docker_log.exists()
                else ""
            )
            assert f"docker start {name}" in text, (label, text)
            if existing:
                assert "docker build" not in text, (label, text)
                assert "docker create" not in text, (label, text)
            else:
                assert "docker build" in text, (label, text)
                assert "docker create" in text, (label, text)
        finally:
            if proc.poll() is None:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
            else:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
        _cleanup()


def test_job_sh_login_build_location_does_not_build(tmp_path, stubs):
    """build-location = login: job.sh never builds on the compute node.

    The default keeps the existing behavior exactly: the sandbox was built on
    the login node, so the batch script only starts the container (the start
    runs DIRECTLY on the batch node; no apptainer build call is made).  The
    sandbox is absent here, so start stops at container.sh's "Missing sandbox"
    gate -- proving the direct invocation reached the container script without
    an srun step.
    """
    APPTH = tmp_path / "apptainer-stub"
    APPTH.mkdir()
    call_log = tmp_path / "apptainer.log"
    app = APPTH / "apptainer"
    app.write_text(
        "#!/usr/bin/env bash\n"
        f'printf \'apptainer %s\\n\' "$*" >> {call_log}\n'
        "exit 0\n",
        encoding="utf-8",
    )
    app.chmod(0o755)

    workdir = tmp_path / "joblogin"
    workdir.mkdir()
    state = workdir / "state"
    state.mkdir()
    settings = workdir / "settings"
    settings.write_text(
        "\n".join(
            [
                "export COMPUTEMCP_SYSTEM=plain",
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_SANDBOX_DIR={workdir / 'sandbox'}",
                "export COMPUTEMCP_CONTAINER_RUNTIME=apptainer",
                "export COMPUTEMCP_IMAGE=docker://ubuntu:24.04",
                "export COMPUTEMCP_BUILD_LOCATION=login",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=2",
                f"export COMPUTEMCP_CONTAINER_PORT={_free_port()}",
                f"export COMPUTEMCP_BUNDLE_DIR={BUNDLE_DIR}",
                "export COMPUTEMCP_SRUN_ARGS=''",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["SLURM_JOB_ID"] = "9877"
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["PATH"] = str(APPTH) + os.pathsep + stubs.slurm.shell_path
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=workdir,
    )
    calls = call_log.read_text(encoding="utf-8") if call_log.exists() else ""
    assert "build" not in calls, (calls, result.stderr)
    # The container start ran directly on this node: container.sh's own
    # missing-sandbox gate fired, and no srun step carried the start.
    assert "Missing sandbox; use build first." in result.stderr, result.stderr
    slurm_log = workdir / "slurm.log"
    slurm_text = slurm_log.read_text(encoding="utf-8") if slurm_log.exists() else ""
    assert "start" not in slurm_text, slurm_text


def test_batch_job_starts_container_directly_not_via_srun(tmp_path, stubs):
    """Regression: the Slurm batch path must start the instance WITHOUT srun.

    Under fakeroot/root-mapped Apptainer (no user namespaces) the instance's
    lifetime is tied to the ``srun`` job step: when the step command exits the
    scheduler tears down the step cgroup and kills the instance, so
    ``instance start`` reports success but the instance is gone moments later
    ("no instance found").  The batch process itself keeps the allocation
    alive, so job.sh must call ``computemcp-container.sh start`` directly.
    A stub ``srun`` and a stub ``apptainer`` both log their invocations; the
    test asserts the apptainer ``instance start`` happened and that no srun
    call carried the container start.
    """
    APPTH = tmp_path / "apptainer-stub"
    APPTH.mkdir()
    app_log = tmp_path / "apptainer.log"
    app = APPTH / "apptainer"
    app.write_text(
        "#!/usr/bin/env bash\n"
        f'printf \'apptainer %s\\n\' "$*" >> {app_log}\n'
        "exit 0\n",
        encoding="utf-8",
    )
    app.chmod(0o755)

    # srun stub records every call.  The relay's --connect steps never run in
    # this test (the relay runs on the login node), so any srun entry carrying
    # the container script would prove the start was wrapped.
    srun_dir = tmp_path / "srun-stub"
    srun_dir.mkdir()
    srun_log = srun_dir / "srun.log"
    _write_stub(
        srun_dir / "srun",
        "#!/usr/bin/env bash\n"
        f"printf 'srun %s\\\\n' \"$*\" >> {srun_log}\n"
        "exit 0\n",
    )
    # The start path probes the container port with ``ss`` when available;
    # stub it to report the port free so the run reaches ``instance start``.
    _write_stub(srun_dir / "ss", "#!/bin/sh\nexit 0\n")

    workdir = tmp_path / "directstart"
    workdir.mkdir()
    state = workdir / "state"
    state.mkdir()
    port = _free_port()
    sandbox = _make_fake_sandbox(workdir)
    result, sandbox, host_home = _run_apptainer_configure(
        tmp_path, "ubuntu", port, sandbox=sandbox
    )
    assert result.returncode == 0, result.stderr

    settings = workdir / "settings"
    settings.write_text(
        "\n".join(
            [
                "export COMPUTEMCP_SYSTEM=directstart",
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_SANDBOX_DIR={sandbox}",
                f"export COMPUTEMCP_HOST_HOME={host_home}",
                "export COMPUTEMCP_CONTAINER_RUNTIME=apptainer",
                "export COMPUTEMCP_IMAGE=docker://ubuntu:24.04",
                "export COMPUTEMCP_BUILD_LOCATION=login",
                "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAATEST fixture@test'",
                "export COMPUTEMCP_SSH_USER=ubuntu",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=2",
                f"export COMPUTEMCP_CONTAINER_PORT={port}",
                f"export COMPUTEMCP_BUNDLE_DIR={BUNDLE_DIR}",
                "export COMPUTEMCP_SRUN_ARGS='--cpu-bind=none'",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["SLURM_JOB_ID"] = "9879"
    env["PATH"] = (
        str(srun_dir) + os.pathsep
        + str(APPTH) + os.pathsep
        + os.environ.get("PATH", "")
    )
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=workdir,
    )
    # The direct start reached ``apptainer instance start``; the stub serves no
    # banner, so the run then stops at the container script's banner wait.
    app_calls = app_log.read_text(encoding="utf-8") if app_log.exists() else ""
    assert "instance start" in app_calls, (app_calls, result.stderr, result.stdout)
    # Regression: the start did NOT go through an srun step.  A future change
    # that wraps the start in srun (the container-lifetime bug) would make the
    # srun stub log the container script path here.
    srun_text = srun_log.read_text(encoding="utf-8") if srun_log.exists() else ""
    assert "computemcp-container.sh" not in srun_text, (
        f"the container start went through srun:\n{srun_text}\n"
        f"{result.stdout}\n{result.stderr}"
    )


# --- Apptainer account provisioning ---------------------------------------

_SANDBOX_PASSWD = (
    "root:x:0:0:root:/root:/bin/bash\n"
    "daemon:x:1:1:daemon:/usr/sbin:/usr/sbin/nologin\n"
    "ubuntu:x:1000:1000:Ubuntu:/home/ubuntu:/bin/bash\n"
)


def _make_fake_sandbox(root: Path) -> Path:
    """Build the minimal Apptainer sandbox tree ``apptainer_configure`` needs.

    The real sandbox is created by ``apptainer build``; for the hermetic test
    only the executable sentinels, the host key and an Ubuntu account are
    needed, so the test does not require Apptainer on the host.
    """
    sandbox = root / "sandbox"
    for rel in (
        "usr/bin/fakeroot",
        "usr/sbin/dropbear",
        "usr/lib/openssh/sftp-server",
    ):
        path = sandbox / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        path.chmod(0o755)
    (sandbox / "etc/dropbear").mkdir(parents=True, exist_ok=True)
    identity_dir = root / "identity"
    identity_dir.mkdir(parents=True, exist_ok=True)
    identity_dir.chmod(0o700)
    identity_key = identity_dir / "dropbear_ed25519_host_key"
    if not identity_key.exists():
        identity_key.write_text("not-a-real-key\n", encoding="utf-8")
        identity_key.chmod(0o600)
    (sandbox / "etc/passwd").write_text(_SANDBOX_PASSWD, encoding="utf-8")
    (sandbox / "etc/shadow").write_text(
        "root:*:19000:0:99999:7:::\nubuntu:*:19000:0:99999:7:::\n",
        encoding="utf-8",
    )
    (sandbox / "etc/shells").write_text("/bin/sh\n/bin/bash\n", encoding="utf-8")
    return sandbox


def _run_apptainer_configure(
    tmp_path: Path,
    ssh_user: str | None,
    port: int,
    *,
    sandbox: Path | None = None,
    host_home: Path | None = None,
) -> tuple[subprocess.CompletedProcess, Path, Path]:
    """Run the real ``apptainer_configure`` against a fake sandbox.

    A stub ``apptainer`` satisfies the helper's ``command -v apptainer`` check;
    the configuration itself only edits ordinary sandbox files with host
    ``python3``.  Returns (result, sandbox, host_home).  Pass ``sandbox`` to
    reuse an already-configured tree (idempotency tests) instead of building a
    pristine one.
    """
    root = tmp_path / "apptainer"
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    apptainer_stub = bin_dir / "apptainer"
    apptainer_stub.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    apptainer_stub.chmod(0o755)
    if sandbox is None:
        sandbox = _make_fake_sandbox(root)
    identity_dir = sandbox.parent / "identity"
    identity_dir.mkdir(parents=True, exist_ok=True)
    identity_dir.chmod(0o700)
    identity_key = identity_dir / "dropbear_ed25519_host_key"
    if not identity_key.exists():
        identity_key.write_text("not-a-real-key\n", encoding="utf-8")
        identity_key.chmod(0o600)
    sandbox_key = sandbox / "etc/dropbear/dropbear_ed25519_host_key"
    if sandbox_key.exists():
        sandbox_key.unlink()
    if host_home is None:
        host_home = root / "hosthome"
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "aptest",
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_HOST_HOME": str(host_home),
            "COMPUTEMCP_CONTAINER_PORT": str(port),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
        }
    )
    if ssh_user is not None:
        env["COMPUTEMCP_SSH_USER"] = ssh_user
    else:
        env.pop("COMPUTEMCP_SSH_USER", None)
    env["PATH"] = str(bin_dir) + os.pathsep + os.environ.get("PATH", "")
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    return result, sandbox, host_home


def _passwd_account(sandbox: Path) -> dict:
    rows = {}
    for line in (sandbox / "etc/passwd").read_text(encoding="utf-8").splitlines():
        fields = line.split(":")
        rows[fields[0]] = fields
    return rows


@pytest.mark.parametrize("ssh_user", ["agent", "dev", None])
def test_apptainer_configure_renames_account_to_ssh_user(tmp_path, ssh_user):
    """Apptainer exposes the gateway's login account, not hardcoded ``ubuntu``.

    Regression: ``apptainer_configure`` used to keep the sandbox ``ubuntu``
    account and ignore ``COMPUTEMCP_SSH_USER``, so a default target
    (``container_user = "ubuntu"``) connected but could not exec (502).  The
    sandbox account is renamed to the resolved login name (default ``ubuntu``)
    and every downstream reference follows it.
    """
    expected = ssh_user or "ubuntu"
    result, sandbox, host_home = _run_apptainer_configure(
        tmp_path, ssh_user, _free_port()
    )
    assert result.returncode == 0, (
        f"configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    accounts = _passwd_account(sandbox)
    assert expected in accounts, accounts
    if expected != "ubuntu":
        assert "ubuntu" not in accounts, f"unexpected sandbox account retained: {accounts}"
    line = accounts[expected]
    # UID/GID (and the passwd field count) are preserved from the base image.
    assert line[2] == "1000" and line[3] == "1000", line
    assert line[5] == f"/home/{expected}", line
    assert line[6] == f"/usr/local/bin/computemcp-{expected}-shell", line
    assert line[1] == "*", line

    shell_path = sandbox / f"usr/local/bin/computemcp-{expected}-shell"
    assert shell_path.is_file(), shell_path
    assert os.access(shell_path, os.X_OK)
    shell_text = shell_path.read_text(encoding="utf-8")
    assert f"HOME=/home/{expected}" in shell_text
    assert f"USER={expected}" in shell_text
    assert f"LOGNAME={expected}" in shell_text
    assert "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" in shell_text
    assert "/usr/bin/fakeroot" not in shell_text
    assert "-u LD_PRELOAD" in shell_text
    assert "-u FAKEROOTKEY" in shell_text
    assert "-u FAKED_MODE" in shell_text
    assert "-u FAKEROOTNOCHOWN" in shell_text
    assert "-u FAKEROOT_FD_BASE" in shell_text
    assert "-u FAKEROOTFUID" in shell_text
    assert "-u FAKEROOTFGID" in shell_text
    assert "-u FAKEROOTSUID" in shell_text
    assert "-u FAKEROOTSGID" in shell_text
    assert "-u COMPUTEMCP_SUDO_FAKEROOT_ACTIVE" in shell_text
    assert '/bin/bash "$@"' in shell_text
    assert (
        (sandbox / "etc/shells")
        .read_text(encoding="utf-8")
        .splitlines()
        .count(f"/usr/local/bin/computemcp-{expected}-shell")
        == 1
    )

    startscript = (sandbox / ".singularity.d/startscript").read_text(encoding="utf-8")
    assert f"/home/{expected}/.ssh/authorized_keys" in startscript
    assert "CONTAINER_PORT" not in startscript  # substituted, not left literal
    assert "/usr/bin/fakeroot /usr/sbin/dropbear" in startscript
    assert "/usr/sbin/dropbear" in startscript
    assert "-u LD_PRELOAD" in startscript
    assert "-u FAKEROOTKEY" in startscript
    assert "-u FAKED_MODE" in startscript
    assert "-u FAKEROOTNOCHOWN" in startscript
    assert "-u FAKEROOT_FD_BASE" in startscript
    assert "-u FAKEROOTFUID" in startscript
    assert "-u FAKEROOTFGID" in startscript
    assert "-u FAKEROOTSUID" in startscript
    assert "-u FAKEROOTSGID" in startscript
    assert "-u COMPUTEMCP_SUDO_FAKEROOT_ACTIVE" in startscript
    for relative in ("usr/lib/sftp-server", "usr/libexec/sftp-server"):
        wrapper = sandbox / relative
        assert wrapper.is_file(), wrapper
        assert not wrapper.is_symlink(), wrapper
        assert os.access(wrapper, os.X_OK)
        wrapper_text = wrapper.read_text(encoding="utf-8")
        assert "/usr/lib/openssh/sftp-server" in wrapper_text
        assert "/usr/bin/fakeroot" not in wrapper_text
        assert "-u LD_PRELOAD" in wrapper_text
        assert "-u FAKEROOTKEY" in wrapper_text
        assert "-u FAKEROOTFUID" in wrapper_text
        assert "-u FAKEROOTFGID" in wrapper_text
        assert "-u FAKEROOTSUID" in wrapper_text
        assert "-u FAKEROOTSGID" in wrapper_text
        assert "-u COMPUTEMCP_SUDO_FAKEROOT_ACTIVE" in wrapper_text

    shim_path = sandbox / "usr/local/bin/sudo"
    assert shim_path.is_file(), shim_path
    assert os.access(shim_path, os.X_OK)
    assert not (shim_path.stat().st_mode & (stat.S_ISUID | stat.S_ISGID))
    assert shim_path.read_text(encoding="utf-8") == (
        BUNDLE_DIR / "computemcp-sudo.sh"
    ).read_text(encoding="utf-8")
    assert (sandbox / "etc/computemcp/runtime-contract").read_text(
        encoding="utf-8"
    ) == "2\n"

    auth = host_home / ".ssh/authorized_keys"
    assert auth.read_text(encoding="utf-8") == (
        "ssh-ed25519 AAAATEST fixture@test\n"
    )
    # The original account files are preserved for recovery.
    backup = sandbox / "etc/passwd.computemcp-backup"
    assert "ubuntu:x:1000" in backup.read_text(encoding="utf-8")


def test_apptainer_configure_creates_runtime_bind_destination(tmp_path):
    """The writable sandbox must contain the /computemcp-runtime mount point.

    Apptainer 1.5 with ``--writable`` does not create a missing bind destination
    automatically, so starting the instance failed with
    "destination /computemcp-runtime doesn't exist in container" unless the
    directory was created by hand.  ``configure`` must create it together with
    the other bind destinations.
    """
    result, sandbox, _ = _run_apptainer_configure(tmp_path, "ubuntu", _free_port())
    assert result.returncode == 0, (
        f"configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    runtime_dir = sandbox / "computemcp-runtime"
    assert runtime_dir.is_dir(), runtime_dir
    assert not runtime_dir.is_symlink(), runtime_dir
    workspace_dir = sandbox / "computemcp" / "workspace"
    assert workspace_dir.is_dir(), workspace_dir
    assert not workspace_dir.is_symlink(), workspace_dir


def test_login_shell_strips_fakeroot_preload_and_keeps_runtime_env(tmp_path):
    """Login shell runs without fakeroot preload and keeps inherited settings.

    Background descendants launched from the login shell must not inherit a
    global libfakeroot/faked environment.
    """
    result, sandbox, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port()
    )
    assert result.returncode == 0, result.stderr
    shell_path = sandbox / "usr/local/bin/computemcp-ubuntu-shell"
    out = tmp_path / "shell.env"
    background = tmp_path / "background.env"
    env = dict(os.environ)
    env.pop("BASH_ENV", None)
    env.pop("ENV", None)
    env.update(
        {
            "LD_PRELOAD": "libfakeroot-sysv.so",
            "FAKEROOTKEY": "stale",
            "FAKEROOTUID": "1",
            "FAKEROOTGID": "1",
            "FAKEROOTEUID": "1",
            "FAKEROOTEGID": "1",
            "FAKEROOTFUID": "1",
            "FAKEROOTFGID": "1",
            "FAKEROOTSUID": "1",
            "FAKEROOTSGID": "1",
            "FAKEROOTNOCHOWN": "1",
            "FAKEROOT_FD_BASE": "9",
            "FAKED_MODE": "stale-mode",
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1",
            "LD_LIBRARY_PATH": "/valid/lib",
            "CUDA_VISIBLE_DEVICES": "1,2",
            "SHELL_ENV_OUT": str(out),
            "SHELL_ENV_BG": str(background),
        }
    )
    command = (
        '/usr/bin/env > "$SHELL_ENV_OUT"; '
        '(/bin/sleep 0.05; /usr/bin/env > "$SHELL_ENV_BG") & wait'
    )
    run = subprocess.run(
        [str(shell_path), "-c", command],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, (run.stdout, run.stderr)
    for path in (out, background):
        values = dict(
            line.split("=", 1)
            for line in path.read_text(encoding="utf-8").splitlines()
            if "=" in line
        )
        for key in (
            "LD_PRELOAD",
            "FAKEROOTKEY",
            "FAKEROOTUID",
            "FAKEROOTGID",
            "FAKEROOTEUID",
            "FAKEROOTEGID",
            "FAKEROOTFUID",
            "FAKEROOTFGID",
            "FAKEROOTSUID",
            "FAKEROOTSGID",
            "FAKEROOTDONTTRYCHOWN",
            "FAKEROOTNOCHOWN",
            "FAKEROOT_FD_BASE",
            "FAKED_MODE",
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE",
        ):
            assert key not in values, (path.name, key)
        assert values["HOME"] == "/home/ubuntu"
        assert values["USER"] == "ubuntu"
        assert values["LOGNAME"] == "ubuntu"
        assert values["LD_LIBRARY_PATH"] == "/valid/lib"
        assert values["CUDA_VISIBLE_DEVICES"] == "1,2"
        assert values["PATH"] == (
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
        )


def test_startscript_wraps_dropbear_in_fakeroot_and_cleans_stale_env(tmp_path):
    result, sandbox, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port()
    )
    assert result.returncode == 0, result.stderr
    runtime_dir = tmp_path / "runtime"
    runtime_dir.mkdir()
    (runtime_dir / "container.port").write_text("23456\n", encoding="utf-8")
    auth = tmp_path / "authorized_keys"
    auth.write_text("ssh-ed25519 AAAATEST fixture@test\n", encoding="utf-8")
    key = tmp_path / "host_key"
    key.write_text("key\n", encoding="utf-8")
    fr_args = tmp_path / "fakeroot.args"
    fr_env = tmp_path / "fakeroot.env"
    db_args = tmp_path / "dropbear.args"
    db_env = tmp_path / "dropbear.env"
    fakeroot_stub = tmp_path / "fakeroot-stub"
    _write_stub(
        fakeroot_stub,
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" > {fr_args}\n"
        f"/usr/bin/env > {fr_env}\n"
        'exec "$@"\n',
    )
    dropbear_stub = tmp_path / "dropbear-stub"
    _write_stub(
        dropbear_stub,
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" > {db_args}\n"
        f"/usr/bin/env > {db_env}\n"
        "exit 0\n",
    )
    script = (
        (sandbox / ".singularity.d/startscript")
        .read_text(encoding="utf-8")
        .replace("RUNTIME_DIR=/computemcp-runtime", f"RUNTIME_DIR={runtime_dir}")
        .replace("/home/ubuntu/.ssh/authorized_keys", str(auth))
        .replace("/computemcp-identity/dropbear_ed25519_host_key", str(key))
        .replace("/usr/bin/fakeroot", str(fakeroot_stub))
        .replace("/usr/sbin/dropbear", str(dropbear_stub))
    )
    script_path = tmp_path / "startscript"
    script_path.write_text(script, encoding="utf-8")
    script_path.chmod(0o755)
    env = dict(os.environ)
    env.pop("BASH_ENV", None)
    env.pop("ENV", None)
    env.update(
        {
            "LD_PRELOAD": "libfakeroot-sysv.so",
            "FAKEROOTKEY": "stale-key",
            "FAKEROOTUID": "123",
            "FAKEROOTGID": "456",
            "FAKEROOTEUID": "123",
            "FAKEROOTEGID": "456",
            "FAKEROOTFUID": "123",
            "FAKEROOTFGID": "456",
            "FAKEROOTSUID": "123",
            "FAKEROOTSGID": "456",
            "FAKEROOTDONTTRYCHOWN": "1",
            "FAKEROOTNOCHOWN": "1",
            "FAKEROOT_FD_BASE": "9",
            "FAKED_MODE": "stale-mode",
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1",
        }
    )
    run = subprocess.run(
        ["/bin/sh", str(script_path)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, (run.stdout, run.stderr)
    assert str(dropbear_stub) in fr_args.read_text(encoding="utf-8")
    fr_values = dict(
        line.split("=", 1)
        for line in fr_env.read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    for key_name in (
        "LD_PRELOAD",
        "FAKEROOTKEY",
        "FAKEROOTUID",
        "FAKEROOTGID",
        "FAKEROOTEUID",
        "FAKEROOTEGID",
        "FAKEROOTFUID",
        "FAKEROOTFGID",
        "FAKEROOTSUID",
        "FAKEROOTSGID",
        "FAKEROOTNOCHOWN",
        "FAKEROOT_FD_BASE",
        "FAKED_MODE",
        "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE",
    ):
        assert key_name not in fr_values, key_name
    assert fr_values["FAKEROOTDONTTRYCHOWN"] == "1"
    db_arguments = db_args.read_text(encoding="utf-8")
    assert "-F -E -e -s -j -k" in db_arguments
    assert "-p 127.0.0.1:23456" in db_arguments
    assert str(key) in db_arguments


def test_sftp_wrapper_unsets_fakeroot_env_and_preserves_arguments(tmp_path):
    result, sandbox, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port()
    )
    assert result.returncode == 0, result.stderr
    sftp_args = tmp_path / "sftp.args"
    sftp_env = tmp_path / "sftp.env"
    sftp_stub = tmp_path / "sftp-server-stub"
    _write_stub(
        sftp_stub,
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$*\" > {sftp_args}\n"
        f"/usr/bin/env > {sftp_env}\n"
        "exit 0\n",
    )
    wrapper_text = (sandbox / "usr/libexec/sftp-server").read_text(
        encoding="utf-8"
    )
    wrapper = tmp_path / "sftp-wrapper"
    wrapper.write_text(
        wrapper_text.replace("/usr/lib/openssh/sftp-server", str(sftp_stub)),
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    env = dict(os.environ)
    env.pop("BASH_ENV", None)
    env.pop("ENV", None)
    env.update(
        {
            "LD_PRELOAD": "libfakeroot-sysv.so",
            "FAKEROOTKEY": "stale",
            "FAKEROOTUID": "1",
            "FAKEROOTGID": "1",
            "FAKEROOTEUID": "1",
            "FAKEROOTEGID": "1",
            "FAKEROOTFUID": "1",
            "FAKEROOTFGID": "1",
            "FAKEROOTSUID": "1",
            "FAKEROOTSGID": "1",
            "FAKEROOTDONTTRYCHOWN": "1",
            "FAKEROOTNOCHOWN": "1",
            "FAKEROOT_FD_BASE": "9",
            "FAKED_MODE": "stale-mode",
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1",
        }
    )
    run = subprocess.run(
        [str(wrapper), "-e", "/tmp/sftp-root"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, (run.stdout, run.stderr)
    assert sftp_args.read_text(encoding="utf-8").strip() == "-e /tmp/sftp-root"
    values = dict(
        line.split("=", 1)
        for line in sftp_env.read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    for key_name in (
        "LD_PRELOAD",
        "FAKEROOTKEY",
        "FAKEROOTUID",
        "FAKEROOTGID",
        "FAKEROOTEUID",
        "FAKEROOTEGID",
        "FAKEROOTFUID",
        "FAKEROOTFGID",
        "FAKEROOTSUID",
        "FAKEROOTSGID",
        "FAKEROOTDONTTRYCHOWN",
        "FAKEROOTNOCHOWN",
        "FAKEROOT_FD_BASE",
        "FAKED_MODE",
        "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE",
    ):
        assert key_name not in values, key_name


def test_sftp_setup_rejects_symlinked_parent_without_unlinking_host_file(
    tmp_path,
):
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    outside = tmp_path / "outside"
    (outside / "openssh").mkdir(parents=True)
    _write_stub(outside / "openssh" / "sftp-server", "#!/bin/sh\nexit 0\n")
    victim = outside / "sftp-server"
    victim.write_text("host-victim\n", encoding="utf-8")
    shutil.rmtree(sandbox / "usr/lib")
    (sandbox / "usr/lib").symlink_to(outside, target_is_directory=True)
    result, _, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode != 0, (result.returncode, result.stderr)
    assert "symlink" in result.stderr, result.stderr
    assert victim.exists(), "host file behind symlinked parent was unlinked"
    assert victim.read_text(encoding="utf-8") == "host-victim\n"


def test_sftp_setup_replaces_leaf_symlink_without_touching_target(tmp_path):
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    outside = tmp_path / "outside-target"
    outside.write_text("host-target\n", encoding="utf-8")
    (sandbox / "usr/libexec").mkdir(parents=True, exist_ok=True)
    leaf = sandbox / "usr/libexec/sftp-server"
    leaf.symlink_to(outside)
    result, sandbox, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, result.stderr
    assert not leaf.is_symlink()
    assert leaf.is_file()
    wrapper_text = leaf.read_text(encoding="utf-8")
    assert "/usr/lib/openssh/sftp-server" in wrapper_text
    assert outside.exists(), "leaf symlink target was removed"
    assert outside.read_text(encoding="utf-8") == "host-target\n"

    second, _, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert second.returncode == 0, second.stderr
    assert leaf.read_text(encoding="utf-8") == wrapper_text


def test_sftp_setup_rejects_wrapper_recursion(tmp_path):
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    original = sandbox / "usr/lib/sftp-server"
    _write_stub(original, "#!/bin/sh\nexit 0\n")
    openssh = sandbox / "usr/lib/openssh/sftp-server"
    openssh.unlink()
    openssh.symlink_to("../sftp-server")
    result, _, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode != 0, (result.returncode, result.stderr)
    assert "recursion" in result.stderr, result.stderr
    assert original.read_text(encoding="utf-8") == "#!/bin/sh\nexit 0\n"


def test_apptainer_configure_rejects_invalid_ssh_user(tmp_path):
    result, _, _ = _run_apptainer_configure(tmp_path, "root", _free_port())
    assert result.returncode == 2, result
    assert "Invalid COMPUTEMCP_SSH_USER" in result.stderr, result.stderr


def _run_configure_with_home(
    base: Path, runtime: str, host_home: Path
) -> subprocess.CompletedProcess:
    """Run a legacy/direct ``configure`` for ``runtime`` with ``host_home``."""
    if runtime == "apptainer":
        result, _sandbox, _host_home = _run_apptainer_configure(
            base, "agent", _free_port(), host_home=host_home
        )
        return result
    root = base / "docker"
    root.mkdir(parents=True, exist_ok=True)
    bin_dir = root / "bin"
    bin_dir.mkdir()
    _write_stub(
        bin_dir / "docker",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        'case "${1:-}" in\n'
        "  info) exit 0 ;;\n"
        "  container) exit 1 ;;\n"
        "  *) exit 0 ;;\n"
        "esac\n",
    )
    env = dict(os.environ)
    for key in list(env):
        if key.startswith("COMPUTEMCP_") or key == "SLURM_JOB_ID":
            env.pop(key, None)
    env.update(
        {
            "HOME": str(root / "home"),
            "PATH": str(bin_dir) + os.pathsep + os.environ.get("PATH", ""),
            "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
            "COMPUTEMCP_SYSTEM": "safehome",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
            "COMPUTEMCP_HOST_HOME": str(host_home),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
        }
    )
    return subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )


@pytest.mark.parametrize("runtime", ["apptainer", "docker"])
def test_configure_creates_private_home_components_and_rejects_symlinks(
    tmp_path, runtime
):
    """Legacy/direct configure creates 0700 components and refuses symlinks."""
    fresh_root = tmp_path / "fresh-homes"
    host_home = fresh_root / "agents" / "agent-x" / "benchmarks" / "run-42"
    result = _run_configure_with_home(tmp_path / f"{runtime}-ok", runtime, host_home)
    assert result.returncode == 0, (
        result.returncode,
        result.stdout,
        result.stderr,
    )
    auth = host_home / ".ssh" / "authorized_keys"
    assert auth.read_text(encoding="utf-8") == "ssh-ed25519 AAAATEST fixture@test\n"
    assert (auth.stat().st_mode & 0o777) == 0o600
    for component in (
        fresh_root,
        fresh_root / "agents",
        fresh_root / "agents" / "agent-x",
        fresh_root / "agents" / "agent-x" / "benchmarks",
        host_home,
        host_home / ".ssh",
    ):
        assert component.is_dir() and not component.is_symlink(), component
        assert (component.stat().st_mode & 0o777) == 0o700, (
            component,
            oct(component.stat().st_mode & 0o777),
        )

    outside = tmp_path / f"{runtime}-outside"
    outside.mkdir(mode=0o700)
    for label, setup in (
        (
            "intermediate",
            lambda root: (root / "agents").symlink_to(
                outside, target_is_directory=True
            ),
        ),
        (
            "final",
            lambda root: (root / "run-42").symlink_to(
                outside, target_is_directory=True
            ),
        ),
    ):
        link_root = tmp_path / f"{runtime}-{label}-homes"
        link_root.mkdir(mode=0o700)
        setup(link_root)
        rejected_home = (
            link_root / "agents" / "agent-x" / "run-42"
            if label == "intermediate"
            else link_root / "run-42"
        )
        rejected = _run_configure_with_home(
            tmp_path / f"{runtime}-{label}-reject", runtime, rejected_home
        )
        assert rejected.returncode == 2, (
            label,
            rejected.returncode,
            rejected.stdout,
            rejected.stderr,
        )
        assert "symlink" in rejected.stderr, (label, rejected.stderr)
        assert list(outside.iterdir()) == [], label


def test_apptainer_configure_is_idempotent(tmp_path):
    """A second configure of an already-renamed sandbox must succeed.

    Regression: every ``ensure_container`` calls ``configure``; after the first
    run the ``ubuntu`` account no longer exists (it was renamed to the login
    user), so the old "Expected exactly one existing ubuntu account" check made
    every subsequent connect abort.  The second run must reconfigure the
    requested account in place and leave exactly one account behind.
    """
    port = _free_port()
    result, sandbox, _ = _run_apptainer_configure(tmp_path, "agent", port)
    assert result.returncode == 0, (
        f"first configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    original_backup = (sandbox / "etc/passwd.computemcp-backup").read_bytes()

    second, sandbox2, _ = _run_apptainer_configure(
        tmp_path, "agent", port, sandbox=sandbox
    )
    assert second.returncode == 0, (
        f"second configure exited {second.returncode}\n"
        f"stdout:{second.stdout}\nstderr:{second.stderr}"
    )
    assert sandbox2 == sandbox
    accounts = _passwd_account(sandbox)
    assert "agent" in accounts, accounts
    assert "ubuntu" not in accounts, accounts
    names = [line.split(":")[0] for line in
             (sandbox / "etc/passwd").read_text(encoding="utf-8").splitlines()]
    assert names.count("agent") == 1, names
    # The original base-image passwd must not be overwritten on a re-run.
    assert (
        sandbox / "etc/passwd.computemcp-backup"
    ).read_bytes() == original_backup


def test_apptainer_configure_ubuntu_is_idempotent(tmp_path):
    """When the resolved login user is ``ubuntu`` the rename is a no-op.

    The base image already ships an ``ubuntu`` account; configuring for
    ``COMPUTEMCP_SSH_USER=ubuntu`` must accept that single account as the
    target, reconfigure it in place, and succeed again on a second configure
    without creating a duplicate or aborting.
    """
    port = _free_port()
    result, sandbox, _ = _run_apptainer_configure(tmp_path, "ubuntu", port)
    assert result.returncode == 0, (
        f"first configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    original_backup = (sandbox / "etc/passwd.computemcp-backup").read_bytes()
    accounts = _passwd_account(sandbox)
    assert accounts["ubuntu"][5] == "/home/ubuntu", accounts
    assert accounts["ubuntu"][6] == "/usr/local/bin/computemcp-ubuntu-shell", accounts

    second, sandbox2, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", port, sandbox=sandbox
    )
    assert second.returncode == 0, (
        f"second configure exited {second.returncode}\n"
        f"stdout:{second.stdout}\nstderr:{second.stderr}"
    )
    assert sandbox2 == sandbox
    accounts = _passwd_account(sandbox)
    assert "ubuntu" in accounts, accounts
    names = [line.split(":")[0] for line in
             (sandbox / "etc/passwd").read_text(encoding="utf-8").splitlines()]
    assert names.count("ubuntu") == 1, names
    # The original base-image passwd must not be overwritten on a re-run.
    assert (
        sandbox / "etc/passwd.computemcp-backup"
    ).read_bytes() == original_backup


def _make_previously_managed_sandbox(
    root: Path, managed_name: str = "agent"
) -> Path:
    """Build a sandbox as if an earlier configure renamed ``ubuntu``.

    Mirrors a sandbox configured when the container user was ``managed_name``:
    the base ``ubuntu`` account is gone and the managed account carries the
    computeMCP shell path ``/usr/local/bin/computemcp-<name>-shell``.
    """
    sandbox = _make_fake_sandbox(root)
    passwd = sandbox / "etc/passwd"
    text = passwd.read_text(encoding="utf-8")
    text = text.replace(
        "ubuntu:x:1000:1000:Ubuntu:/home/ubuntu:/bin/bash",
        f"{managed_name}:x:1000:1000:Ubuntu:/home/{managed_name}:"
        f"/usr/local/bin/computemcp-{managed_name}-shell",
    )
    passwd.write_text(text, encoding="utf-8")
    shadow = sandbox / "etc/shadow"
    shadow.write_text(
        "root:*:19000:0:99999:7:::\n"
        f"{managed_name}:*:19000:0:99999:7:::\n",
        encoding="utf-8",
    )
    return sandbox


def test_apptainer_configure_reconfigures_managed_account_to_new_user(tmp_path):
    """A change of the configured container user must not need a rebuild.

    Regression: a sandbox built and configured while the container user was
    ``agent`` has no ``ubuntu`` account, so reconnecting with the new default
    ``ubuntu`` aborted ("Expected exactly one 'ubuntu' or 'ubuntu' account").
    The previously-managed account is detected by its computeMCP shell path and
    renamed in place, keeping the UID/GID and leaving the base-image backup.
    """
    root = tmp_path / "apptainer"
    sandbox = _make_previously_managed_sandbox(root, "agent")
    before = (sandbox / "etc/passwd").read_bytes()
    result, sandbox, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, (
        f"configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    accounts = _passwd_account(sandbox)
    assert "ubuntu" in accounts, accounts
    assert "agent" not in accounts, accounts
    line = accounts["ubuntu"]
    assert line[2] == "1000" and line[3] == "1000", line
    assert line[5] == "/home/ubuntu", line
    assert line[6] == "/usr/local/bin/computemcp-ubuntu-shell", line
    backup = sandbox / "etc/passwd.computemcp-backup"
    assert backup.read_bytes() == before, "backup must be the pre-configure passwd"


def test_apptainer_configure_reconfigures_managed_account_to_explicit_user(tmp_path):
    """A previously-managed sandbox can be moved to any explicit user in place."""
    root = tmp_path / "apptainer"
    sandbox = _make_previously_managed_sandbox(root, "agent")
    before = (sandbox / "etc/passwd").read_bytes()
    result, sandbox, _ = _run_apptainer_configure(
        tmp_path, "dev", _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, (
        f"configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    accounts = _passwd_account(sandbox)
    assert "dev" in accounts, accounts
    assert "agent" not in accounts, accounts
    line = accounts["dev"]
    assert line[2] == "1000", line
    assert line[6] == "/usr/local/bin/computemcp-dev-shell", line
    assert (sandbox / "etc/passwd.computemcp-backup").read_bytes() == before
    # A second run with the same user is idempotent (candidate source 2).
    original_backup = (sandbox / "etc/passwd.computemcp-backup").read_bytes()
    second, sandbox2, _ = _run_apptainer_configure(
        tmp_path, "dev", _free_port(), sandbox=sandbox
    )
    assert second.returncode == 0, (
        f"second configure exited {second.returncode}\n"
        f"stdout:{second.stdout}\nstderr:{second.stderr}"
    )
    assert sandbox2 == sandbox
    assert "dev" in _passwd_account(sandbox)
    assert (sandbox / "etc/passwd.computemcp-backup").read_bytes() == original_backup


def test_apptainer_configure_rejects_ambiguous_managed_accounts(tmp_path):
    """Two computeMCP-managed accounts are ambiguous and must be rejected."""
    root = tmp_path / "apptainer"
    sandbox = _make_previously_managed_sandbox(root, "agent")
    with (sandbox / "etc/passwd").open("a", encoding="utf-8") as stream:
        stream.write("dev:x:1001:1001:Dev:/home/dev:/usr/local/bin/computemcp-dev-shell\n")
    result, _, _ = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode != 0, result
    assert "Expected exactly one" in result.stderr, result.stderr
    assert "ubuntu" in result.stderr, result.stderr


def test_apptainer_start_after_rename_uses_new_shell_path(tmp_path):
    """``start`` checks the renamed account's shell, not the stale old file.

    A sandbox configured while the container user was ``agent`` carries a
    ``computemcp-agent-shell`` file; renaming the account to ``ubuntu`` adds
    ``computemcp-ubuntu-shell`` but leaves the old file in place.  The start
    gate must check ``computemcp-<SSH_USER>-shell`` only, so the stale file is
    harmless and start proceeds past the gate and the authorized_keys check to
    ``apptainer instance start`` (the stub only records its argv, so the run
    then stops at the SSH banner wait).
    """
    root = tmp_path / "apptainer"
    sandbox = _make_previously_managed_sandbox(root, "agent")
    stale = sandbox / "usr/local/bin/computemcp-agent-shell"
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    stale.chmod(0o755)  # a stale configured shell, exactly as a real build left it

    result, sandbox, host_home = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, (
        f"configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    accounts = _passwd_account(sandbox)
    assert "ubuntu" in accounts, accounts
    assert "agent" not in accounts, accounts
    shell = sandbox / "usr/local/bin/computemcp-ubuntu-shell"
    assert shell.is_file(), shell
    assert os.access(shell, os.X_OK)
    # The stale file is left in place by configure; start must ignore it.
    assert stale.is_file(), stale

    # Silently failing the stub is not enough: record its argv so the run can
    # be proven to have reached ``apptainer instance start``.
    stub = root / "bin" / "apptainer"
    calls = root / "apptainer-calls.log"
    stub.write_text(f"#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{calls}'\nexit 0\n", encoding="utf-8")

    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "apstart",
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_HOST_HOME": str(host_home),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "2",
        }
    )
    # The remote uid makes the instance name unique, but this node still serves
    # the loopback banner for the container port, so keep the free fixed port.
    port = _free_port()
    env["COMPUTEMCP_CONTAINER_PORT"] = str(port)
    env["PATH"] = str(root / "bin") + os.pathsep + env["PATH"]
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    # Not the missing-configure gate...
    assert "Run configure once before starting this existing sandbox." not in (
        result.stderr
    ), result.stderr
    # ...and not the authorized_keys gate either.
    assert "Missing authorized_keys" not in result.stderr, result.stderr
    # The recorded argv proves start passed both gates and started the instance.
    assert calls.is_file(), result.stderr
    calls_text = calls.read_text(encoding="utf-8")
    assert "instance start" in calls_text, calls_text
    assert f"--bind {host_home}:/home/ubuntu" in calls_text, calls_text
    # The stub serves no SSH banner, so the run stops at the banner wait.
    assert "Apptainer SSH endpoint did not become ready." in result.stderr, (
        result.returncode,
        result.stdout,
        result.stderr,
    )


def test_apptainer_start_rejects_old_runtime_contract_and_failed_userns_probe(
    tmp_path,
):
    """Old sandbox wrappers and an unsupported root-mapped userns fail closed."""
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    result, sandbox, host_home = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, result.stderr
    marker = sandbox / "etc/computemcp/runtime-contract"
    assert marker.read_text(encoding="utf-8") == "2\n"

    calls = root / "apptainer-calls.log"
    _write_stub(
        root / "bin" / "apptainer",
        "#!/bin/sh\n"
        'if [ "$1" = --version ]; then echo "apptainer version 1.3.3"; exit 0; fi\n'
        f"printf '%s\\n' \"$*\" >> {calls}\n"
        "exit 0\n",
    )
    port = _free_port()
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "apcontract",
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_HOST_HOME": str(host_home),
            "COMPUTEMCP_STATE_DIR": str(root / "storage" / "apcontract" / "state"),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "2",
            "COMPUTEMCP_CONTAINER_PORT": str(port),
            "PATH": str(root / "bin") + os.pathsep + env.get("PATH", ""),
        }
    )

    marker.write_text("1\n", encoding="utf-8")
    stale = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert stale.returncode != 0, (stale.returncode, stale.stdout, stale.stderr)
    assert "runtime contract" in stale.stderr, stale.stderr
    assert "run configure" in stale.stderr, stale.stderr
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" not in calls_text, calls_text

    marker.write_text("2\n", encoding="utf-8")
    env["COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE"] = "false"
    probe_failed = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert probe_failed.returncode != 0, (
        probe_failed.returncode,
        probe_failed.stdout,
        probe_failed.stderr,
    )
    assert "root-mapped user namespace" in probe_failed.stderr, (
        probe_failed.stderr
    )
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" not in calls_text, calls_text

    env.pop("COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE")
    reached = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert "Apptainer SSH endpoint did not become ready." in reached.stderr, (
        reached.stderr
    )
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" in calls_text, calls_text


def test_root_mapped_userns_probe_generic_override_does_not_bypass(tmp_path):
    """Only the dedicated root-mapped probe override affects the probe."""
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    result, sandbox, host_home = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, result.stderr
    calls = root / "apptainer-calls.log"
    _write_stub(
        root / "bin" / "apptainer",
        "#!/bin/sh\n"
        'if [ "$1" = --version ]; then echo "apptainer version 1.3.3"; exit 0; fi\n'
        f"printf '%s\\n' \"$*\" >> {calls}\n"
        'if [ "$1" = exec ]; then exit 1; fi\n'
        "exit 0\n",
    )
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "approbe",
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_HOST_HOME": str(host_home),
            "COMPUTEMCP_STATE_DIR": str(root / "storage" / "approbe" / "state"),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "2",
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_APPTAINER_PROBE": "true",
            "PATH": str(root / "bin") + os.pathsep + env.get("PATH", ""),
        }
    )
    failed = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert failed.returncode != 0, (failed.returncode, failed.stderr)
    assert "root-mapped user namespace" in failed.stderr, failed.stderr
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" not in calls_text, calls_text

    env["COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE"] = "true"
    reached = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert "Apptainer SSH endpoint did not become ready." in reached.stderr, (
        reached.stderr
    )
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" in calls_text, calls_text


def test_root_mapped_userns_probe_fails_closed_without_image(tmp_path):
    """The helper fails closed for missing images and ignores the generic probe."""
    script = CONTAINER.read_text(encoding="utf-8")
    code = (
        "set -euo pipefail\n"
        + _shell_function(script, "run_bounded")
        + _shell_function(script, "apptainer_root_mapped_userns_works")
        + 'if apptainer_root_mapped_userns_works "$1" "$2"; then exit 0; else exit 1; fi\n'
    )
    env = dict(os.environ)
    env.pop("COMPUTEMCP_APPTAINER_PROBE", None)
    env["COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE"] = "true"
    for bad_image in ("", str(tmp_path / "missing-sandbox")):
        result = subprocess.run(
            ["bash", "-c", code, "sh", "/bin/true", bad_image],
            capture_output=True,
            text=True,
            env=env,
        )
        assert result.returncode == 1, (bad_image, result.stderr)
    existing = tmp_path / "sandbox-image"
    existing.mkdir()
    allowed = subprocess.run(
        ["bash", "-c", code, "sh", "/bin/true", str(existing)],
        capture_output=True,
        text=True,
        env=env,
    )
    assert allowed.returncode == 0, allowed.stderr

    generic_env = dict(env)
    generic_env.pop("COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE")
    generic_env["COMPUTEMCP_APPTAINER_PROBE"] = "true"
    generic = subprocess.run(
        ["bash", "-c", code, "sh", "/bin/false", str(existing)],
        capture_output=True,
        text=True,
        env=generic_env,
    )
    assert generic.returncode == 1, generic.stderr


def test_apptainer_configure_rejects_ambiguous_accounts(tmp_path):
    """Two ``ubuntu`` accounts are ambiguous and must be rejected clearly."""
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    with (sandbox / "etc/passwd").open("a", encoding="utf-8") as stream:
        stream.write("ubuntu:x:1001:1001:Second:/home/ubuntu2:/bin/bash\n")
    result, _, _ = _run_apptainer_configure(
        tmp_path, "agent", _free_port(), sandbox=sandbox
    )
    assert result.returncode != 0, result
    assert "Expected exactly one" in result.stderr, result.stderr
    assert "agent" in result.stderr, result.stderr


def test_apptainer_configure_rejects_cross_name_ambiguity(tmp_path):
    """A pre-added account matching the login user plus the base ``ubuntu``
    account are cross-name-ambiguous and must be rejected cleanly.

    Regression: the idempotency fix accepts the requested user
    account as a candidate so a re-run of an already-renamed sandbox succeeds.
    That same branch makes a *pristine* sandbox with both ``ubuntu`` (uid 1000)
    and a pre-existing ``agent`` (uid 1001) ambiguous: two candidates.  The
    configure must abort and, being a rejection, change no account (no rename,
    no uid/GID edit) so a failed run has zero side effects.
    """
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    passwd = sandbox / "etc/passwd"
    # A "pre-added" account with the requested login name and a different uid,
    # so the code finds both the base ``ubuntu`` and a ``user`` candidate.
    with passwd.open("a", encoding="utf-8") as stream:
        stream.write("agent:x:1001:1001:Agent:/home/agent:/bin/bash\n")
    original = passwd.read_bytes()
    result, _, _ = _run_apptainer_configure(
        tmp_path, "agent", _free_port(), sandbox=sandbox
    )
    assert result.returncode != 0, result
    assert "Expected exactly one" in result.stderr, result.stderr
    accounts = _passwd_account(sandbox)
    assert "ubuntu" in accounts, accounts
    assert "agent" in accounts, accounts
    assert accounts["ubuntu"][2] == "1000"
    assert accounts["agent"][2] == "1001"
    # A rejected configure must be side-effect free: passwd left byte-identical.
    assert passwd.read_bytes() == original, "passwd was modified on failure"


def test_job_sh_relocated_resolves_bundle_dir_from_settings(tmp_path):
    """A scheduler-spooled job.sh finds the container script via settings.

    JURECA copies ``computemcp-job.sh`` into ``/var/spool/parastation/jobs/`` and
    runs it there, so ``BASH_SOURCE`` no longer points at the bundle.  The
    per-job settings file carries ``COMPUTEMCP_BUNDLE_DIR``; the relocated copy
    must use it and reach ``computemcp-container.sh start``.  A stub container
    script that records its argv stands in for the real one (the real start
    needs a configured sandbox); reaching it proves the sibling resolution.
    """
    spool = tmp_path / "spool"
    spool.mkdir()
    relocated = spool / "computemcp-job.sh"
    shutil.copy2(JOB, relocated)
    state = tmp_path / "state"
    state.mkdir()
    # A sibling container script that marks the unreachable line: if job.sh
    # resolves COMPUTEMCP_BUNDLE_DIR, it runs this and fails here rather than
    # writing a ready file, which the test detects via the marker.
    bundle = tmp_path / "spoolbundle"
    bundle.mkdir()
    container = bundle / "computemcp-container.sh"
    container.write_text(
        "#!/bin/sh\necho STUB-CONTAINER-REACHED >&2\nexit 1\n", encoding="utf-8"
    )
    container.chmod(0o755)
    # srun is deliberately NOT stubbed: if job.sh still wrapped the start in an
    # srun job step, the missing srun would abort the run before the marker.
    settings = tmp_path / "settings"
    settings.write_text(
        f"export COMPUTEMCP_STATE_DIR={_shell_quote(str(state))}\n"
        f"export COMPUTEMCP_BUNDLE_DIR={_shell_quote(str(bundle))}\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env.pop("COMPUTEMCP_BUNDLE_DIR", None)
    env["SLURM_JOB_ID"] = "9001"
    result = subprocess.run(
        ["bash", str(relocated), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=spool,
    )
    assert "Missing container script" not in result.stderr, result.stderr
    # Reaching the stub container script proves the sibling resolution succeeded
    # and that the start was invoked directly (no srun).
    assert "STUB-CONTAINER-REACHED" in result.stderr, result.stderr


def test_job_sh_relocated_without_bundle_dir_reports_missing_script(tmp_path):
    """A relocated copy with no ``COMPUTEMCP_BUNDLE_DIR`` fails clearly."""
    spool = tmp_path / "spool"
    spool.mkdir()
    relocated = spool / "computemcp-job.sh"
    shutil.copy2(JOB, relocated)
    state = tmp_path / "state"
    settings = tmp_path / "settings"
    settings.write_text(
        f"export COMPUTEMCP_STATE_DIR={_shell_quote(str(state))}\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env.pop("COMPUTEMCP_BUNDLE_DIR", None)
    env["SLURM_JOB_ID"] = "9002"
    result = subprocess.run(
        ["bash", str(relocated), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=spool,
    )
    assert result.returncode == 1, result
    assert "Missing container script" in result.stderr, result.stderr
    assert str(spool) in result.stderr, result.stderr


# --- HOME-less compute-node regression ------------------------------------
#
# Slurm can submit the batch job with ``--export=NONE`` (or a custom export
# policy), so the job step -- and thus computemcp-container.sh -- runs with
# HOME stripped.  The container script previously referenced a bare ``$HOME``
# in its STORAGE_ROOT fallback under ``set -u`` and crashed with
# "HOME: unbound variable" on the compute node.  The per-job settings file now
# carries the absolute login-node COMPUTEMCP_STORAGE_ROOT, and the script
# guards every HOME reference so it neither crashes nor needs HOME when the
# absolute value is present.


def _container_env_without_home(
    root: Path, system: str, *, storage_root: str | None
) -> dict:
    """A minimal container-script environment with HOME explicitly removed."""
    env = {
        "PATH": str(root / "bin") + os.pathsep + os.environ.get("PATH", ""),
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SYSTEM": system,
        "COMPUTEMCP_SANDBOX_DIR": str(root / "sandbox"),
        "COMPUTEMCP_HOST_HOME": str(root / "hosthome"),
        "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
    }
    if storage_root is not None:
        env["COMPUTEMCP_STORAGE_ROOT"] = storage_root
    env.pop("HOME", None)  # the point of the test: Slurm stripped HOME
    return env


def _stub_apptainer(root: Path) -> None:
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    stub = bin_dir / "apptainer"
    stub.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    stub.chmod(0o755)


def test_container_configure_without_home_uses_absolute_storage_root(tmp_path):
    """``configure`` with HOME unset must not crash and use the absolute root.

    Regression for the JURECA compute-node failure
    ``computemcp-container.sh: line 27: HOME: unbound variable``.  With HOME
    removed but an absolute COMPUTEMCP_STORAGE_ROOT present (the normal
    compute-node case after the settings file carries it), the script must
    succeed, create its state directory under the absolute root, and never
    mention an unbound variable.
    """
    root = tmp_path / "nohome"
    root.mkdir()
    sandbox = _make_fake_sandbox(root)
    _stub_apptainer(root)
    storage = root / "abs-storage"

    env = _container_env_without_home(root, "nohome", storage_root=str(storage))
    env["COMPUTEMCP_SANDBOX_DIR"] = str(sandbox)
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert result.returncode == 0, (
        f"configure exited {result.returncode}\n"
        f"stdout:{result.stdout}\nstderr:{result.stderr}"
    )
    assert "unbound variable" not in result.stderr, result.stderr
    # The absolute root was used verbatim; STATE lives below it, not under HOME.
    assert (storage / "nohome" / "state").is_dir(), sorted(storage.rglob("*"))
    assert ".local/share/computemcp" not in result.stderr


def test_container_without_home_and_without_storage_root_fails_clearly(tmp_path):
    """Neither storage root nor HOME: a clear error, not an unbound variable.

    The old fallback ``${COMPUTEMCP_STORAGE_ROOT:-$HOME/...}`` raised a raw
    ``HOME: unbound variable`` under ``set -u``.  The script must instead exit
    non-zero naming the missing input.
    """
    root = tmp_path / "nosettings"
    root.mkdir()
    _make_fake_sandbox(root)
    _stub_apptainer(root)

    env = _container_env_without_home(root, "nosettings", storage_root=None)
    for action in ("configure", "start"):
        result = subprocess.run(
            ["bash", str(CONTAINER), action],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
            cwd=root,
        )
        assert result.returncode != 0, (action, result.stdout)
        assert "unbound variable" not in result.stderr, result.stderr
        assert "COMPUTEMCP_STORAGE_ROOT" in result.stderr, result.stderr
        assert "HOME" in result.stderr, result.stderr


def test_provision_without_home_and_without_storage_root_fails_clearly(tmp_path):
    """``provision`` likewise rejects an ambiguous HOME-less configuration."""
    workdir = tmp_path / "provision-nohome"
    workdir.mkdir()
    env = {
        "PATH": os.environ.get("PATH", ""),
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SYSTEM": "provisionnohome",
        "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
        "COMPUTEMCP_FORWARD_PORT": str(_free_port()),
    }
    env.pop("HOME", None)
    result = _run_provision(env, workdir, "provision")
    assert result.returncode != 0, result.stdout
    assert "unbound variable" not in result.stderr, result.stderr
    assert "COMPUTEMCP_STORAGE_ROOT" in result.stderr, result.stderr
    assert "HOME" in result.stderr, result.stderr


# --- Apptainer sandbox architecture hardening ------------------------------
#
# JURECA's ``dc-gh`` partition is ARM/aarch64 (NVIDIA Grace).  A sandbox built
# on the x86-64 login node aborts inside Apptainer with an opaque
# ``exec format error``; the start path now reads the sandbox ELF architecture,
# compares it with the node, and reports the mismatch clearly.  The node arch
# is injectable through COMPUTEMCP_NODE_ARCH (test/override only) so the check
# is hermetic.


def _write_elf_stub(path: Path, e_machine: int, *, endianness: str = "little") -> None:
    """Write a minimal ELF header carrying ``e_machine``.

    ``endianness`` selects the ELF byte order (``EI_DATA``): ``"little"``
    (ELFDATA2LSB, the default, matching the original caller) or ``"big"``
    (ELFDATA2MSB).
    """
    if endianness not in ("little", "big"):
        raise ValueError(f"unsupported endianness: {endianness!r}")
    header = bytearray(20)
    header[0:4] = b"\x7fELF"
    header[4] = 2  # EI_CLASS = ELFCLASS64
    # e_type lives at offset 16; e_machine at offsets 18-19 (0x12), whose order
    # follows the ELF header byte order.
    low = e_machine & 0xFF
    high = (e_machine >> 8) & 0xFF
    if endianness == "little":
        header[5] = 1  # EI_DATA = ELFDATA2LSB
        header[18] = low
        header[19] = high
    else:
        header[5] = 2  # EI_DATA = ELFDATA2MSB
        header[18] = high
        header[19] = low
    header[16] = 3  # ET_DYN
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(bytes(header))


def _run_apptainer_start(
    tmp_path: Path,
    *,
    sandbox_sh_machine: int,
    node_arch: str,
    ssh_user: str = "ubuntu",
    endianness: str = "little",
    ssh_wait_seconds: int = 2,
    dribble_banner: bool = False,
    timeout: int = 60,
) -> tuple[subprocess.CompletedProcess, Path]:
    """Configure a fake sandbox, give ``bin/sh`` an ELF machine, then ``start``.

    Returns (result, apptainer call log path).  The apptainer stub records its
    argv so a test can prove whether ``instance start`` was reached.
    """
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    result, sandbox, host_home = _run_apptainer_configure(
        tmp_path, ssh_user, _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, result.stderr
    _write_elf_stub(sandbox / "bin/sh", sandbox_sh_machine, endianness=endianness)

    stub = root / "bin" / "apptainer"
    calls = root / "apptainer-calls.log"
    if dribble_banner:
        dribbler = root / "dribble_banner.py"
        dribbler.write_text(DRIBBLE_BANNER_SERVER, encoding="utf-8")
        stub_body = (
            "#!/bin/sh\n"
            f"printf '%s\\n' \"$*\" >> '{calls}'\n"
            'if [ "$1" = instance ] && [ "$2" = start ]; then\n'
            f'  PORT="$(cat "$COMPUTEMCP_STATE_DIR/runtime/container.port")"\n'
            f'  nohup python3 "{dribbler}" "$PORT" >/dev/null 2>&1 </dev/null &\n'
            '  echo "$!" > "$COMPUTEMCP_STATE_DIR/runtime/dribble.pid"\n'
            'fi\n'
            "exit 0\n"
        )
    else:
        stub_body = f"#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{calls}'\nexit 0\n"
    stub.write_text(stub_body, encoding="utf-8")

    state = root / "storage" / "archtest" / "state"
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "archtest",
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_HOST_HOME": str(host_home),
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
            "COMPUTEMCP_SSH_USER": ssh_user,
            "COMPUTEMCP_SSH_WAIT_SECONDS": str(ssh_wait_seconds),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_NODE_ARCH": node_arch,
        }
    )
    env["PATH"] = str(root / "bin") + os.pathsep + env["PATH"]
    result = subprocess.run(
        ["bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
        cwd=root,
    )
    return result, calls


def test_apptainer_start_rejects_arch_mismatch(tmp_path):
    """A sandbox of another architecture fails with an actionable message.

    Case A: the sandbox ``/bin/sh`` is aarch64 (0xb7) while the node is x86_64,
    so start must exit non-zero, name both architectures and the sandbox path,
    and never reach ``apptainer instance start``.
    """
    result, calls = _run_apptainer_start(
        tmp_path, sandbox_sh_machine=0xB7, node_arch="x86_64"
    )
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "does not match" in result.stderr, result.stderr
    assert "aarch64" in result.stderr, result.stderr
    assert "x86_64" in result.stderr, result.stderr
    assert "bin/sh" in result.stderr, result.stderr
    assert "exec format error" in result.stderr, result.stderr
    # The opaque error must be prevented, not merely explained afterwards.
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" not in calls_text, calls_text


def test_apptainer_start_proceeds_on_matching_arch(tmp_path):
    """Matching architectures pass the check and reach ``instance start``.

    Case B: an x86-64 sandbox (0x3e) on an x86_64 node must not emit the arch
    error; the stub start succeeds and the run then stops at the banner wait,
    exactly like the existing start tests.
    """
    result, calls = _run_apptainer_start(
        tmp_path, sandbox_sh_machine=0x3E, node_arch="x86_64"
    )
    assert "does not match" not in result.stderr, result.stderr
    assert calls.is_file(), result.stderr
    calls_text = calls.read_text(encoding="utf-8")
    assert "instance start" in calls_text, calls_text
    # The stub serves no SSH banner, so the run stops at the banner wait.
    assert "Apptainer SSH endpoint did not become ready." in result.stderr, (
        result.returncode,
        result.stdout,
        result.stderr,
    )


def test_apptainer_start_warns_on_unknown_arch(tmp_path):
    """An unclassifiable sandbox only warns and proceeds.

    Case C: an unknown e_machine (0x1234) cannot be compared, so the check must
    warn instead of blocking a setup that may well work.
    """
    result, calls = _run_apptainer_start(
        tmp_path, sandbox_sh_machine=0x1234, node_arch="x86_64"
    )
    assert "does not match" not in result.stderr, result.stderr
    assert "WARNING" in result.stderr, result.stderr
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" in calls_text, calls_text


def test_apptainer_start_rejects_big_endian_arch_mismatch(tmp_path):
    """A big-endian sandbox ELF is decoded and a mismatch still fails.

    Case D: a binary whose ELF header declares big-endian (``EI_DATA = 2``)
    holds ``e_machine`` in most-significant-byte-first order (bytes 18,19),
    so aarch64 encodes as 0x00 0xb7.  The check must decode that byte order,
    recognize aarch64, and reject the sandbox on an x86_64 node with the
    actionable error instead of silently passing.
    """
    result, calls = _run_apptainer_start(
        tmp_path,
        sandbox_sh_machine=0xB7,
        node_arch="x86_64",
        endianness="big",
    )
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "does not match" in result.stderr, result.stderr
    assert "aarch64" in result.stderr, result.stderr
    assert "x86_64" in result.stderr, result.stderr
    assert "bin/sh" in result.stderr, result.stderr
    assert "exec format error" in result.stderr, result.stderr
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" not in calls_text, calls_text


def test_apptainer_start_ignores_invalid_node_arch_override(tmp_path):
    """An invalid COMPUTEMCP_NODE_ARCH is not trusted as the node identity.

    The override must be validated through canonical_arch; garbage falls back to
    the real ``uname -m`` so a mismatched sandbox is still rejected instead of
    the architecture check being silently skipped.
    """
    machine = os.uname().machine.lower()
    if machine in ("x86_64", "amd64"):
        sandbox_machine = 0xB7
        expected_node_arch = "x86_64"
    elif machine in ("aarch64", "arm64"):
        sandbox_machine = 0x3E
        expected_node_arch = "aarch64"
    else:
        pytest.skip(f"no ELF stub mapping for host architecture {machine!r}")

    result, calls = _run_apptainer_start(
        tmp_path,
        sandbox_sh_machine=sandbox_machine,
        node_arch="not-a-real-arch",
    )
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "does not match" in result.stderr, result.stderr
    assert expected_node_arch in result.stderr, result.stderr
    calls_text = calls.read_text(encoding="utf-8") if calls.exists() else ""
    assert "instance start" not in calls_text, calls_text


def test_apptainer_wait_for_banner_enforces_wall_clock_deadline(tmp_path):
    """Dribbled bytes must not extend the banner read past SSH_WAIT_SECONDS."""
    state = tmp_path / "apptainer" / "storage" / "archtest" / "state"
    started = time.monotonic()
    try:
        result, _ = _run_apptainer_start(
            tmp_path,
            sandbox_sh_machine=0x3E,
            node_arch="x86_64",
            ssh_wait_seconds=2,
            dribble_banner=True,
            timeout=15,
        )
    finally:
        pidfile = state / "runtime" / "dribble.pid"
        if pidfile.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(pidfile.read_text(encoding="utf-8").strip()), 15)
    elapsed = time.monotonic() - started
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "Container SSH server did not become ready" in result.stderr, result.stderr
    assert elapsed < 10, f"banner wait ignored its wall-clock deadline: {elapsed:.1f}s"


def test_batch_job_start_rejects_stale_login_arch_sandbox(tmp_path):
    """The joint build-location x arch-check path catches a stale sandbox.

    With ``build-location = compute`` the login node skips the build and the
    batch job runs ``computemcp-container.sh start`` on the first allocated
    node, so a STALE sandbox - built earlier on the arch-mismatched login node
    (here: an x86-64 login leaving an e_machine 0x3e /bin/sh) - must be
    rejected by the START path's architecture gate on the aarch64 compute node,
    with the actionable "does not match this node" error.  The batch script is
    run exactly as the scheduler would (SLURM_JOB_ID + settings file): it starts
    the container DIRECTLY on this node (no srun step), and a stub apptainer that
    records argv proves ``instance start`` was never reached.
    """
    APPTH = tmp_path / "apptainer-stub"
    APPTH.mkdir()
    call_log = tmp_path / "apptainer.log"
    app = APPTH / "apptainer"
    app.write_text(
        "#!/usr/bin/env bash\n"
        f'printf \'apptainer %s\\n\' "$*" >> {call_log}\n'
        "exit 0\n",
        encoding="utf-8",
    )
    app.chmod(0o755)
    # srun stub: the start must NOT go through it.  It only logs; if job.sh ever
    # sent the start here the log would carry the container script path.
    srun_dir = tmp_path / "srun-stub"
    srun_dir.mkdir()
    srun_log = srun_dir / "srun.log"
    _write_stub(
        srun_dir / "srun",
        "#!/usr/bin/env bash\n"
        f"printf 'srun %s\\\\n' \"$*\" >> {srun_log}\n"
        "exit 0\n",
    )

    workdir = tmp_path / "stalesandbox"
    workdir.mkdir()
    state = workdir / "state"
    state.mkdir()
    sandbox = _make_fake_sandbox(workdir)
    # The stale sandbox: its /bin/sh is the login-node x86-64 binary, left
    # over from an earlier build on the x86-64 login node.
    _write_elf_stub(sandbox / "bin/sh", 0x3E)
    # The login node still manages to configure the existing (stale) sandbox:
    # configure is architecture-independent and must not be blocked here.
    configure_result, _, _ = _run_apptainer_configure(
        workdir, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert configure_result.returncode == 0, configure_result.stderr

    host_home = workdir / "hosthome"
    (host_home / ".ssh").mkdir(parents=True, exist_ok=True)
    (host_home / ".ssh" / "authorized_keys").write_text(
        "ssh-ed25519 AAAATEST fixture@test\n", encoding="utf-8"
    )

    settings = workdir / "settings"
    settings.write_text(
        "\n".join(
            [
                "export COMPUTEMCP_SYSTEM=stalearch",
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_SANDBOX_DIR={sandbox}",
                f"export COMPUTEMCP_HOST_HOME={host_home}",
                "export COMPUTEMCP_CONTAINER_RUNTIME=apptainer",
                "export COMPUTEMCP_IMAGE=docker://ubuntu:24.04",
                "export COMPUTEMCP_BUILD_LOCATION=compute",
                "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAATEST fixture@test'",
                "export COMPUTEMCP_SSH_USER=ubuntu",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=2",
                f"export COMPUTEMCP_NODE_ARCH=aarch64",
                f"export COMPUTEMCP_CONTAINER_PORT={_free_port()}",
                f"export COMPUTEMCP_BUNDLE_DIR={BUNDLE_DIR}",
                "export COMPUTEMCP_SRUN_ARGS=''",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["SLURM_JOB_ID"] = "9878"
    # The batch script runs as the scheduler would: srun/stage tools from the
    # stub dir, apptainer from the apptainer stub, everything else system.
    env["PATH"] = (
        str(srun_dir) + os.pathsep
        + str(APPTH) + os.pathsep
        + os.environ.get("PATH", "")
    )
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=workdir,
    )
    calls = call_log.read_text(encoding="utf-8") if call_log.exists() else ""
    # The batch script recognizes the STALE sandbox as present, so the
    # compute-node build path is not triggered (the job only builds a MISSING
    # sandbox): no ``apptainer build`` call was made.
    assert "build" not in calls, (calls, result.stderr)
    # The start ran directly on the batch node, not in an srun step: the srun
    # stub never saw the container script.  (The relay's --connect steps are
    # created by the login-side relay process, not by this batch script.)
    slurm_log = srun_log.read_text(encoding="utf-8") if srun_log.exists() else ""
    assert "computemcp-container.sh" not in slurm_log, (slurm_log, result.stderr)
    # start exited non-zero with the actionable message, naming both
    # architectures, and the job script has no apptainer call log at all
    # (the arch gate fires before the first apptainer instance call), and the
    # ``instance start`` argv was never recorded.
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "does not match" in result.stderr, result.stderr
    assert "aarch64" in result.stderr and "x86_64" in result.stderr, result.stderr
    assert "instance start" not in calls, (
        f"instance start was reached despite the arch gate:\n{calls}\n"
        f"{result.stdout}\n{result.stderr}"
    )


# --- COMPUTEMCP_IMAGE normalization ----------------------------------------
#
# A doubled ``docker://`` prefix (the wizard default retyped) made Apptainer
# treat ``docker://`` as the source transport host and fail with an opaque
# "lookup docker: no such host".  The helper now collapses repeated prefixes
# and, for Apptainer, accepts a bare registry reference.


def _run_apptainer_build(
    tmp_path: Path,
    image: str,
    *,
    build_exit: int = 0,
    partial_sandbox: bool = False,
) -> tuple[subprocess.CompletedProcess, Path]:
    """Run the real ``apptainer_build`` with an argv/def-capturing stub.

    The stub ``apptainer`` records its argv and copies the definition file
    (the last argument of ``apptainer build``) next to its log, so a test can
    assert on the generated ``From:`` line without Apptainer installed.
    """
    root = tmp_path / "appbuild"
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True)
    def_capture = root / "definition"
    calls = root / "apptainer.log"
    stub = bin_dir / "apptainer"
    partial = (
        "  SANDBOX_PATH=''\n"
        "  PREV=''\n"
        "  for ARG in \"$@\"; do\n"
        "    [ \"$PREV\" = '--sandbox' ] && SANDBOX_PATH=\"$ARG\"\n"
        "    PREV=\"$ARG\"\n"
        "  done\n"
        "  [ -n \"$SANDBOX_PATH\" ] && mkdir -p \"$SANDBOX_PATH/partial\"\n"
        if partial_sandbox
        else ""
    )
    stub.write_text(
        "#!/usr/bin/env bash\n"
        f"printf 'apptainer %s\\n' \"$*\" >> '{calls}'\n"
        "if [ \"$1\" = build ]; then\n"
        "  # The definition path is the final argv element of ``apptainer build``.\n"
        "  for LAST in \"$@\"; do :; done\n"
        f"  [ -f \"$LAST\" ] && cp -- \"$LAST\" '{def_capture}'\n"
        + partial
        + f"  exit {build_exit}\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    sandbox = root / "sandbox"
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "imgtest",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_HOST_HOME": str(root / "hosthome"),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_IMAGE": image,
        }
    )
    env["PATH"] = str(bin_dir) + os.pathsep + env["PATH"]
    result = subprocess.run(
        ["bash", str(CONTAINER), "build"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    return result, def_capture


def _definition_from(def_capture: Path) -> str:
    assert def_capture.is_file(), "the apptainer build did not receive a definition"
    return def_capture.read_text(encoding="utf-8")


def test_apptainer_build_collapses_doubled_docker_prefix(tmp_path):
    """A doubled ``docker://`` must not reach the definition's ``From:`` line."""
    result, def_capture = _run_apptainer_build(
        tmp_path, "docker://docker://nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04"
    )
    definition = _definition_from(def_capture)
    assert (
        "From: nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04\n" in definition
    ), definition
    assert "From: docker://" not in definition, definition
    assert "Bootstrap: docker\n" in definition, definition


def test_apptainer_build_prefixes_bare_registry_reference(tmp_path):
    """A bare registry reference is accepted and prefixed for Apptainer."""
    result, def_capture = _run_apptainer_build(
        tmp_path, "nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04"
    )
    definition = _definition_from(def_capture)
    assert (
        "From: nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04\n" in definition
    ), definition
    assert "From: docker://" not in definition, definition


def test_apptainer_build_leaves_single_docker_prefix_unchanged(tmp_path):
    """A normal single ``docker://`` ref is unchanged."""
    result, def_capture = _run_apptainer_build(tmp_path, "docker://ubuntu:24.04")
    definition = _definition_from(def_capture)
    assert "From: ubuntu:24.04\n" in definition, definition
    assert "From: docker://" not in definition, definition


def test_apptainer_build_leaves_unsupported_scheme_untouched(tmp_path):
    """Another scheme is not rewritten; Apptainer/Aptainer gets it verbatim."""
    result, _ = _run_apptainer_build(tmp_path, "oras://ghcr.io/org/img:tag")
    assert result.returncode == 2, (result.returncode, result.stderr)
    assert "must use docker://" in result.stderr, result.stderr


def test_apptainer_build_failure_removes_partial_sandbox(tmp_path):
    """A failed build must exit non-zero and leave no sandbox behind."""
    result, _ = _run_apptainer_build(
        tmp_path,
        "docker://ubuntu:24.04",
        build_exit=7,
        partial_sandbox=True,
    )
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "Apptainer build failed" in result.stderr, result.stderr
    sandbox = tmp_path / "appbuild" / "sandbox"
    assert not sandbox.exists(), "failed apptainer build promoted a partial sandbox"


def test_docker_build_collapses_doubled_docker_prefix(tmp_path, stubs):
    """A doubled ``docker://`` must not leak ``docker://`` into ``FROM``."""
    container_port = _free_port()
    workdir = tmp_path / "dockerfile"
    workdir.mkdir()
    storage = workdir / "storage"
    dockerfile_log = workdir / "Dockerfile.log"

    env = _base_env("dockerfiletest", storage, container_port)
    env["COMPUTEMCP_IMAGE"] = "docker://docker://ubuntu:24.04"
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(_published_port(container_port))
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["DOCKER_STUB_DOCKERFILE_LOG"] = str(dockerfile_log)
    env["PATH"] = stubs.direct.shell_path

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, (result.returncode, result.stderr)
        assert dockerfile_log.is_file(), "the docker build did not capture the Dockerfile"
        dockerfile = dockerfile_log.read_text(encoding="utf-8")
        # FROM is parameterized by BASE_IMAGE; the resolved value must be the
        # collapsed ref, and no transport prefix may survive into the build.
        assert "ARG BASE_IMAGE=ubuntu:24.04" in dockerfile, dockerfile
        assert "docker://" not in dockerfile, dockerfile
    finally:
        _cleanup()


def _docker_limit_calls(
    tmp_path, stubs, *, existing=None, extra_env=None, **limits
):
    """Provision once or, with ``existing`` limits, again; the docker calls of the last run."""
    container_port = _free_port()
    workdir = tmp_path / "limits"
    workdir.mkdir(parents=True)
    env = _base_env("limitstest", workdir / "storage", container_port)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(_published_port(container_port))
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path
    if extra_env:
        env.update(extra_env)
    runs = [("submit", limits)]
    if existing is not None:
        # A running container is reused as it is; limits apply at the next start.
        runs = [("submit", {}), ("stop", {}), *runs]
    try:
        for action, extra in runs:
            (workdir / "docker.log").write_text("")
            result = subprocess.run(
                ["bash", str(PROVISION), action],
                capture_output=True,
                text=True,
                timeout=180,
                env={**env, **extra, "DOCKER_STUB_LIMITS": existing or "0 0"},
                cwd=workdir,
            )
            assert result.returncode == 0, (result.returncode, result.stderr)
        return (workdir / "docker.log").read_text().splitlines()
    finally:
        _cleanup()


def _docker_cpu_args(create_line: str) -> list[str]:
    """Exact values passed as ``--cpus`` in a logged docker invocation."""
    tokens = create_line.split()
    return [
        tokens[index + 1]
        for index, token in enumerate(tokens[:-1])
        if token == "--cpus"
    ]


@pytest.mark.parametrize(
    "limits, expected_cpus, memory",
    [
        ({}, [], "--memory 20G"),
        ({"COMPUTEMCP_CPUS_PER_NODE": ""}, [], "--memory 20G"),
        (
            {"COMPUTEMCP_CONTAINER_CPUS": "8", "COMPUTEMCP_CONTAINER_MEMORY_MIB": "65536"},
            ["8"],
            "--memory 65536m",
        ),
        (
            {"COMPUTEMCP_CONTAINER_CPUS": "0", "COMPUTEMCP_CONTAINER_MEMORY_MIB": "0"},
            [],
            None,
        ),
        ({"COMPUTEMCP_CPUS_PER_NODE": "16"}, ["16"], "--memory 20G"),
        (
            {"COMPUTEMCP_CONTAINER_CPUS": "8", "COMPUTEMCP_CPUS_PER_NODE": "16"},
            ["8"],
            "--memory 20G",
        ),
        ({"COMPUTEMCP_MEMORY_PER_NODE_MIB": "65536"}, [], "--memory 65536m"),
        (
            {
                "COMPUTEMCP_CONTAINER_MEMORY_MIB": "32768",
                "COMPUTEMCP_MEMORY_PER_NODE_MIB": "65536",
            },
            [],
            "--memory 32768m",
        ),
    ],
    ids=[
        "default",
        "empty-allocation",
        "limited",
        "no-limit",
        "allocation",
        "container-precedence",
        "per-node-memory",
        "per-node-memory-override-wins",
    ],
)
def test_docker_create_uses_the_configured_limits(
    tmp_path, stubs, limits, expected_cpus, memory
):
    log = _docker_limit_calls(tmp_path, stubs, **limits)
    create = next(line for line in log if line.startswith("docker create"))
    assert _docker_cpu_args(create) == expected_cpus, create
    if memory is None:
        assert "--memory" not in create, create
    else:
        assert memory in create, create


@pytest.mark.parametrize(
    "limits, expected",
    [({}, None), ({"COMPUTEMCP_CONTAINER_SHM_SIZE_MIB": "4096"}, "--shm-size 4096m")],
    ids=["default", "configured"],
)
def test_docker_create_sets_shm_size_only_when_configured(
    tmp_path, stubs, limits, expected
):
    log = _docker_limit_calls(tmp_path, stubs, **limits)
    create = next(line for line in log if line.startswith("docker create"))
    if expected is None:
        assert "--shm-size" not in create, create
    else:
        assert expected in create, create


def test_docker_slurm_context_without_plan_uses_scheduler_allocation(tmp_path, stubs):
    """A Slurm job without a rendered CPU value must not be uncapped."""
    log = _docker_limit_calls(
        tmp_path / "scheduler",
        stubs,
        extra_env={"SLURM_JOB_ID": "4242", "SLURM_CPUS_ON_NODE": "12"},
    )
    create = next(line for line in log if line.startswith("docker create"))
    assert _docker_cpu_args(create) == ["12"], create

    # With no allocation information at all the old conservative cap remains.
    log = _docker_limit_calls(
        tmp_path / "unknown",
        stubs,
        extra_env={"SLURM_JOB_ID": "4242"},
    )
    create = next(line for line in log if line.startswith("docker create"))
    assert _docker_cpu_args(create) == ["1"], create


def _host_memory_mib() -> int:
    """Host MemTotal in MiB, matching docker_update_limits' fallback."""
    with open("/proc/meminfo", encoding="utf-8") as meminfo:
        for line in meminfo:
            if line.startswith("MemTotal:"):
                return int(int(line.split()[1]) / 1024)
    raise AssertionError("MemTotal missing from /proc/meminfo")


@pytest.mark.parametrize(
    "existing, limits, update",
    [
        # The old one-core default must be removed from an existing container.
        ("1000000000 21474836480", {}, f"--cpus {os.cpu_count()}"),
        ("0 21474836480", {}, None),
        ("1000000000 21474836480", {"COMPUTEMCP_CONTAINER_CPUS": "1"}, None),
        ("1000000000 21474836480", {"COMPUTEMCP_CONTAINER_CPUS": "8"}, "--cpus 8"),
        ("1000000000 21474836480", {"COMPUTEMCP_CPUS_PER_NODE": "12"}, "--cpus 12"),
        (
            "0 21474836480",
            {"COMPUTEMCP_CONTAINER_MEMORY_MIB": "65536"},
            "--memory 65536m --memory-swap 131072m",
        ),
        # ``docker update --cpus 0`` would change nothing.
        ("1000000000 21474836480", {"COMPUTEMCP_CONTAINER_CPUS": "0"}, f"--cpus {os.cpu_count()}"),
        ("0 21474836480", {"COMPUTEMCP_CONTAINER_CPUS": "0"}, None),
        # The Slurm per-node allocation must reach an existing container too.
        (
            "0 21474836480",
            {"COMPUTEMCP_MEMORY_PER_NODE_MIB": "65536"},
            "--memory 65536m --memory-swap 131072m",
        ),
        (
            "0 21474836480",
            {
                "COMPUTEMCP_CONTAINER_MEMORY_MIB": "32768",
                "COMPUTEMCP_MEMORY_PER_NODE_MIB": "65536",
            },
            "--memory 32768m --memory-swap 65536m",
        ),
        (
            "0 68719476736",
            {"COMPUTEMCP_MEMORY_PER_NODE_MIB": "65536"},
            None,
        ),
        # An unset per-node value keeps the default 20G limit, not an old cap.
        (
            "0 68719476736",
            {},
            "--memory 20480m --memory-swap 40960m",
        ),
        # An explicitly empty per-node value means no limit and must clear an
        # old cap to host memory, the same as an explicit 0.
        (
            "0 1234567890",
            {"COMPUTEMCP_MEMORY_PER_NODE_MIB": ""},
            f"--memory {_host_memory_mib()}m --memory-swap {_host_memory_mib() * 2}m",
        ),
        (
            "0 0",
            {"COMPUTEMCP_MEMORY_PER_NODE_MIB": ""},
            None,
        ),
    ],
    ids=[
        "unconfigured-heals-old-cap",
        "unconfigured-already-uncapped",
        "same",
        "cpus",
        "allocation",
        "memory",
        "no-limit",
        "no-limit-already-uncapped",
        "per-node-memory",
        "per-node-memory-override-wins",
        "per-node-memory-same",
        "default-memory",
        "explicit-empty-heals-old-cap",
        "explicit-empty-already-uncapped",
    ],
)
def test_docker_existing_container_gets_changed_limits(
    tmp_path, stubs, existing, limits, update
):
    """A container is kept, so a changed limit has to reach the existing one."""
    log = _docker_limit_calls(tmp_path, stubs, existing=existing, **limits)
    assert not any(line.startswith("docker create") for line in log)
    updates = [line for line in log if line.startswith("docker update")]
    if update is None:
        assert updates == []
    else:
        assert len(updates) == 1 and f"docker update {update} " in updates[0], updates


# --- Dynamic relay-port allocation -----------------------------------------
#
# A fixed login-node relay port collides when two bundle targets share one login
# node (the second relay fails with EADDRINUSE).  The helper now asks the relay
# to bind an ephemeral port and learns the concrete port from its ready file,
# persisting it to ``state/relay.port`` so a reconnect reuses it.


def _endpoint_port(stdout: str) -> int:
    """Parse the port from the helper's ``ENDPOINT 127.0.0.1:<port>`` line."""
    for line in stdout.splitlines():
        if line.strip().startswith("ENDPOINT"):
            host_port = line.split()[-1]
            return int(host_port.rsplit(":", 1)[1])
    raise AssertionError(f"no ENDPOINT line in stdout:\n{stdout}")


def _slurm_env(tmp_path, stubs, system, container_port, forward_port=None):
    """Build a gateway-style Slurm environment with its own work/storage tree."""
    workdir = tmp_path / system
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / system / "state" / "jobs" / "default"
    env = _base_env(system, storage, container_port)
    # The default is dynamic allocation; only pin the override when asked.
    env.pop("COMPUTEMCP_FORWARD_PORT", None)
    if forward_port is not None:
        env["COMPUTEMCP_FORWARD_PORT"] = str(forward_port)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["SLURM_JOB_OUT"] = str(workdir / "slurm-job.out")
    env["SLURM_JOBID_FILE"] = str(state_dir / "jobid")
    env["PATH"] = stubs.slurm.shell_path
    return workdir, storage, state_dir, env


@contextlib.contextmanager
def _simple_ssh_banner(port: int):
    import threading

    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", port))
    sock.listen(4)
    sock.settimeout(0.2)
    stop = threading.Event()

    def serve():
        while not stop.is_set():
            try:
                conn, _addr = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with conn:
                with contextlib.suppress(OSError):
                    conn.sendall(b"SSH-2.0-computemcp-test\r\n")

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        sock.close()
        thread.join(timeout=2)


def _writable_job_settings(
    tmp_path,
    *,
    state,
    bundle,
    writable,
    port,
    extra=(),
):
    settings = tmp_path / "writable-wait.settings"
    lines = [
        f"export COMPUTEMCP_STATE_DIR={state}",
        f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
        f"export COMPUTEMCP_CONTAINER_PORT={port}",
        "export COMPUTEMCP_SSH_WAIT_SECONDS=5",
        "export COMPUTEMCP_DEPLOYMENT_ID=wait-dep",
        f"export COMPUTEMCP_WRITABLE_SANDBOX_DIR={writable}",
        "export COMPUTEMCP_ROOT_MODE=fakeroot",
        *extra,
    ]
    settings.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return settings


def _hold_gate_stub_bundle(tmp_path, log, configure_exit=1):
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$*\" >> {shlex.quote(str(log))}\n"
        "case \"$1\" in\n"
        "  sandbox-marker)\n"
        "    case \"$2\" in\n"
        "      writer-acquire)\n"
        "        printf 'held\\n' > \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      writer-release)\n"
        "        rm -f \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      *) exit 9 ;;\n"
        "    esac ;;\n"
        "  configure)\n"
        "    [ ! -e \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" ] || exit 9\n"
        f"    exit {configure_exit} ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
    )
    return bundle


def _write_lstat_uid_shim(case_root, target_path, *, name, delta=12345):
    shim_dir = case_root / name
    shim_dir.mkdir()
    (shim_dir / "sitecustomize.py").write_text(
        "import os\n"
        f"_TARGET = {str(target_path)!r}\n"
        f"_DELTA = {delta!r}\n"
        "_real_lstat = os.lstat\n"
        "def _lstat(path, *args, **kwargs):\n"
        "    st = _real_lstat(path, *args, **kwargs)\n"
        "    try:\n"
        "        if os.fspath(path) == _TARGET:\n"
        "            return os.stat_result(\n"
        "                (st.st_mode, st.st_ino, st.st_dev, st.st_nlink,\n"
        "                 st.st_uid + _DELTA, st.st_gid, st.st_size,\n"
        "                 st.st_atime, st.st_mtime, st.st_ctime)\n"
        "            )\n"
        "    except Exception:\n"
        "        pass\n"
        "    return st\n"
        "os.lstat = _lstat\n",
        encoding="utf-8",
    )
    pythonpath = str(shim_dir)
    inherited = os.environ.get("PYTHONPATH")
    if inherited:
        pythonpath += os.pathsep + inherited
    return pythonpath


def _lock_is_free(path: Path) -> bool:
    with path.open("a+") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        else:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            return True


def _write_writable_stub_bundle(tmp_path, port, log):
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"if [ \"$1\" != sandbox-marker ]; then printf '%s\\n' \"$1\" >> '{log}'; fi\n"
        'case "$1" in\n'
        "    sandbox-marker) exit 0 ;;\n"
        f"    start) printf '%s\\n' '{port}' > \"$COMPUTEMCP_STATE_DIR/container.port\" ;;\n"
        "    stop) exit 0 ;;\n"
        "    configure)\n"
        "        if ! python3 - \"$COMPUTEMCP_WRITABLE_SANDBOX_DIR.lock\" <<'PYL'\n"
        "import fcntl, os, sys\n"
        "fd = os.open(sys.argv[1], os.O_RDWR)\n"
        "try:\n"
        "    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "except BlockingIOError:\n"
        "    raise SystemExit(0)\n"
        "else:\n"
        "    raise SystemExit(1)\n"
        "finally:\n"
        "    os.close(fd)\n"
        "PYL\n"
        "        then echo configure-without-lock >> '{log}'; exit 9; fi ;;\n"
        "esac\n",
    )
    return bundle


def test_job_sh_waits_for_writable_lock_then_starts(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _write_writable_stub_bundle(tmp_path, port, log)
    state = tmp_path / "state"
    state.mkdir()
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    lock_path = Path(str(writable) + ".lock")
    stderr_file = tmp_path / "stderr.log"
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
        extra=("export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=5",),
    )
    with _simple_ssh_banner(port):
        assert _wait_port(port, timeout=10)
        with lock_path.open("a+") as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            with stderr_file.open("w", encoding="utf-8") as err:
                proc = subprocess.Popen(
                    ["/bin/bash", str(JOB), str(settings)],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=err,
                    env={"SLURM_JOB_ID": "1001", "PATH": "/usr/bin:/bin"},
                    cwd=tmp_path,
                    start_new_session=True,
                )
                try:
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        if "waiting" in stderr_file.read_text(encoding="utf-8"):
                            break
                        if proc.poll() is not None:
                            break
                        time.sleep(0.05)
                    assert proc.poll() is None, stderr_file.read_text(encoding="utf-8")
                    assert "Writable sandbox" in stderr_file.read_text(encoding="utf-8")
                    assert "waiting" in stderr_file.read_text(encoding="utf-8")
                    assert not log.exists(), "container started while lock was held"
                    time.sleep(0.3)
                    assert proc.poll() is None
                    fcntl.flock(held.fileno(), fcntl.LOCK_UN)
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline:
                        if (state / "ready").is_file() and log.exists():
                            break
                        if proc.poll() is not None:
                            break
                        time.sleep(0.05)
                    assert (state / "ready").is_file(), stderr_file.read_text(encoding="utf-8")
                    assert "Acquired writable sandbox lock" in stderr_file.read_text(encoding="utf-8")
                    os.kill(proc.pid, signal.SIGTERM)
                    proc.wait(timeout=10)
                finally:
                    with contextlib.suppress(OSError):
                        os.killpg(proc.pid, signal.SIGTERM)
                    with contextlib.suppress(Exception):
                        proc.wait(timeout=5)
            assert log.read_text(encoding="utf-8").splitlines() == ["start", "stop"]
            assert _lock_is_free(lock_path)

@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_job_sh_non_apptainer_interactive_skips_writable_lock(tmp_path, runtime):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _write_writable_stub_bundle(tmp_path, port, log)
    state = tmp_path / "state"
    state.mkdir()
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    lock_path = Path(str(writable) + ".lock")
    stderr_file = tmp_path / "stderr.log"
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
        extra=(
            f"export COMPUTEMCP_CONTAINER_RUNTIME={runtime}",
            "export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=1",
        ),
    )
    with _simple_ssh_banner(port):
        assert _wait_port(port, timeout=10)
        with lock_path.open("a+") as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            with stderr_file.open("w", encoding="utf-8") as err:
                proc = subprocess.Popen(
                    ["/bin/bash", str(JOB), str(settings)],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=err,
                    env={"SLURM_JOB_ID": "1011", "PATH": "/usr/bin:/bin"},
                    cwd=tmp_path,
                    start_new_session=True,
                )
                try:
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        if (state / "ready").is_file() and log.exists():
                            break
                        if proc.poll() is not None:
                            break
                        time.sleep(0.05)
                    assert proc.poll() is None, stderr_file.read_text(
                        encoding="utf-8"
                    )
                    assert (state / "ready").is_file(), stderr_file.read_text(
                        encoding="utf-8"
                    )
                    stderr_text = stderr_file.read_text(encoding="utf-8")
                    assert "waiting" not in stderr_text
                    os.kill(proc.pid, signal.SIGTERM)
                    proc.wait(timeout=10)
                finally:
                    with contextlib.suppress(OSError):
                        os.killpg(proc.pid, signal.SIGTERM)
                    with contextlib.suppress(Exception):
                        proc.wait(timeout=5)
            assert log.read_text(encoding="utf-8").splitlines() == ["start", "stop"]
    assert _lock_is_free(lock_path)


def test_job_sh_writable_lock_released_after_deadline_exits_75(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _write_writable_stub_bundle(tmp_path, port, log)
    state = tmp_path / "state"
    state.mkdir()
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    lock_path = Path(str(writable) + ".lock")
    stderr_file = tmp_path / "stderr.log"
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
        extra=(
            "export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=1.0",
            "export COMPUTEMCP_SSH_WAIT_SECONDS=1",
        ),
    )
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with stderr_file.open("w", encoding="utf-8") as err:
            proc = subprocess.Popen(
                ["/bin/bash", str(JOB), str(settings)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=err,
                env={"SLURM_JOB_ID": "1012", "PATH": "/usr/bin:/bin"},
                cwd=tmp_path,
                start_new_session=True,
            )
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if "waiting" in stderr_file.read_text(encoding="utf-8"):
                        break
                    if proc.poll() is not None:
                        break
                    time.sleep(0.01)
                assert proc.poll() is None, stderr_file.read_text(encoding="utf-8")
                assert "waiting" in stderr_file.read_text(encoding="utf-8")
                fcntl.flock(held.fileno(), fcntl.LOCK_UN)
                proc.wait(timeout=10)
            finally:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
        stderr_text = stderr_file.read_text(encoding="utf-8")
    assert proc.returncode == 75, (proc.returncode, stderr_text)
    assert "remained busy" in stderr_text
    assert not log.exists()


def test_job_sh_writable_lock_wait_timeout_exits_75(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _write_writable_stub_bundle(tmp_path, port, log)
    state = tmp_path / "state"
    state.mkdir()
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    lock_path = Path(str(writable) + ".lock")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
        extra=("export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=0.5",),
    )
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        started = time.monotonic()
        result = subprocess.run(
            ["/bin/bash", str(JOB), str(settings)],
            capture_output=True,
            text=True,
            timeout=10,
            env={"SLURM_JOB_ID": "1002", "PATH": "/usr/bin:/bin"},
            cwd=tmp_path,
        )
        elapsed = time.monotonic() - started
    assert result.returncode == 75, (result.returncode, result.stderr)
    assert str(writable) in result.stderr
    assert "remained busy" in result.stderr and "timed out" in result.stderr
    assert elapsed < 5
    assert not log.exists()
    assert lock_path.is_file()
    assert _lock_is_free(lock_path)


def test_job_sh_writable_lock_wait_invalid_and_slurm_end_time(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _write_writable_stub_bundle(tmp_path, port, log)
    state = tmp_path / "state"
    state.mkdir()
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    lock_path = Path(str(writable) + ".lock")
    base_settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    invalid_settings = tmp_path / "invalid.settings"
    invalid_settings.write_text(
        base_settings.read_text(encoding="utf-8")
        + "export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=bogus\n",
        encoding="utf-8",
    )
    invalid = subprocess.run(
        ["/bin/bash", str(JOB), str(invalid_settings)],
        capture_output=True,
        text=True,
        timeout=10,
        env={"SLURM_JOB_ID": "1006", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert invalid.returncode == 2, (invalid.returncode, invalid.stderr)
    assert "Invalid writable-sandbox lock wait configuration" in invalid.stderr
    assert not log.exists()

    # Unparseable SLURM_JOB_END_TIME is ignored in favor of the finite budget,
    # while a Slurm job end within the 30 s margin or already in the past forces
    # an immediate timeout (75) when the lock is held, without starting the
    # container.
    budget_settings = tmp_path / "budget.settings"
    budget_settings.write_text(
        base_settings.read_text(encoding="utf-8")
        + "export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=0.5\n",
        encoding="utf-8",
    )
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        bad_end = subprocess.run(
            ["/bin/bash", str(JOB), str(budget_settings)],
            capture_output=True,
            text=True,
            timeout=10,
            env={
                "SLURM_JOB_ID": "1007",
                "PATH": "/usr/bin:/bin",
                "SLURM_JOB_END_TIME": "not-a-number",
            },
            cwd=tmp_path,
        )
        assert bad_end.returncode == 75, (bad_end.returncode, bad_end.stderr)
        assert "remained busy" in bad_end.stderr
        result = subprocess.run(
            ["/bin/bash", str(JOB), str(base_settings)],
            capture_output=True,
            text=True,
            timeout=10,
            env={
                "SLURM_JOB_ID": "1008",
                "PATH": "/usr/bin:/bin",
                "SLURM_JOB_END_TIME": str(int(time.time()) + 1),
            },
            cwd=tmp_path,
        )
    assert result.returncode == 75, (result.returncode, result.stderr)
    assert "remained busy" in result.stderr
    assert not log.exists()

    # A numeric SLURM_JOB_END_TIME already in the past also forces an immediate
    # timeout (75) instead of falling back to the default wait budget.
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        expired = subprocess.run(
            ["/bin/bash", str(JOB), str(base_settings)],
            capture_output=True,
            text=True,
            timeout=10,
            env={
                "SLURM_JOB_ID": "1010",
                "PATH": "/usr/bin:/bin",
                "SLURM_JOB_END_TIME": str(int(time.time()) - 5),
            },
            cwd=tmp_path,
        )
    assert expired.returncode == 75, (expired.returncode, expired.stderr)
    assert "remained busy" in expired.stderr
    assert not log.exists()

def test_job_sh_interrupt_during_deferred_configure_cleans_without_start(tmp_path):
    case = tmp_path / "configure-int"
    case.mkdir()
    port = _free_port()
    log = case / "container.log"
    bundle = case / "bundle"
    bundle.mkdir()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"if [ \"$1\" != sandbox-marker ]; then printf '%s\\n' \"$1\" >> '{log}'; fi\n"
        "case \"$1\" in\n"
        "  sandbox-marker) exit 0 ;;\n"
        "  configure) sleep 5; exit 0 ;;\n"
        "  start) exit 0 ;;\n"
        "esac\n",
    )
    state = case / "state"
    state.mkdir()
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = case / "writable" / "sandbox"
    writable.mkdir(parents=True)
    settings = _writable_job_settings(
        case,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    proc = subprocess.Popen(
        ["/bin/bash", str(JOB), str(settings)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={"SLURM_JOB_ID": "1009", "PATH": "/usr/bin:/bin"},
        cwd=case,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if log.exists() and "configure" in log.read_text(encoding="utf-8"):
                break
            if proc.poll() is not None:
                break
            time.sleep(0.05)
        assert log.exists() and "configure" in log.read_text(encoding="utf-8")
        started = time.monotonic()
        os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=5)
        assert time.monotonic() - started < 3
    finally:
        with contextlib.suppress(OSError):
            os.killpg(proc.pid, signal.SIGTERM)
        with contextlib.suppress(Exception):
            proc.wait(timeout=5)
    assert proc.returncode == 0
    lines = log.read_text(encoding="utf-8").splitlines()
    assert "configure" in lines and "start" not in lines
    assert not (state / "ready").exists()
    assert _lock_is_free(Path(str(writable) + ".lock"))


def test_job_sh_keeps_writer_marker_when_stamp_write_fails_during_configure(
    tmp_path,
):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$*\" >> '{log}'\n"
        "case \"$1\" in\n"
        "  sandbox-marker)\n"
        "    case \"$2\" in\n"
        "      writer-acquire)\n"
        "        printf 'held\\n' > \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      writer-release)\n"
        "        rm -f \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      *) exit 9 ;;\n"
        "    esac ;;\n"
        "  configure)\n"
        # New container.sh records the hold flag BEFORE configure/stamp; the
        # simulated stamp failure must not be the step that creates it.
        "    python3 - \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" <<'PYH'\n"
        "import os, sys\n"
        "fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)\n"
        "os.close(fd)\n"
        "PYH\n"
        "    [ -f \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" ] || exit 9\n"
        "    exit 1 ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    marker = Path(str(writable) + ".writer")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env={"SLURM_JOB_ID": "1011", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode == 1, (result.returncode, result.stdout, result.stderr)
    actions = [
        line.split()[1] if line.startswith("sandbox-marker ") else line.split()[0]
        for line in log.read_text(encoding="utf-8").splitlines()
    ]
    assert "writer-acquire" in actions, actions
    assert "configure" in actions, actions
    assert "writer-release" not in actions, actions
    assert marker.is_file(), "writer marker must stay held after stamp failure"
    assert (state / "writer-marker-hold").is_file()
    assert _lock_is_free(Path(str(writable) + ".lock"))


def test_job_sh_releases_writer_marker_after_normal_configure_and_stop(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$*\" >> '{log}'\n"
        "case \"$1\" in\n"
        "  sandbox-marker)\n"
        "    case \"$2\" in\n"
        "      writer-acquire)\n"
        "        printf 'held\\n' > \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      writer-release)\n"
        "        rm -f \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      *) exit 9 ;;\n"
        "    esac ;;\n"
        f"  start) printf '%s\\n' '{port}' > \"$COMPUTEMCP_STATE_DIR/container.port\" ; exit 0 ;;\n"
        "  configure)\n"
        "    python3 - \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" <<'PYH'\n"
        "import os, sys\n"
        "fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)\n"
        "os.close(fd)\n"
        "PYH\n"
        "    [ -f \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" ] || exit 9\n"
        "    python3 - \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" <<'PYC'\n"
        "import os, sys\n"
        "os.unlink(sys.argv[1])\n"
        "PYC\n"
        "    exit 0 ;;\n"
        "  stop) exit 0 ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    marker = Path(str(writable) + ".writer")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    with _simple_ssh_banner(port):
        assert _wait_port(port, timeout=10)
        proc = subprocess.Popen(
            ["/bin/bash", str(JOB), str(settings)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env={"SLURM_JOB_ID": "1012", "PATH": "/usr/bin:/bin"},
            cwd=tmp_path,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if (state / "ready").is_file() and marker.is_file():
                    break
                if proc.poll() is not None:
                    break
                time.sleep(0.05)
            assert (state / "ready").is_file(), (
                proc.poll(),
                proc.stderr.read(2000) if proc.poll() is not None else "",
            )
            assert not (state / "writer-marker-hold").exists(), (
                "hold flag must be cleared after successful configure"
            )
            os.kill(proc.pid, signal.SIGTERM)
            proc.wait(timeout=10)
        finally:
            with contextlib.suppress(OSError):
                os.killpg(proc.pid, signal.SIGTERM)
            with contextlib.suppress(Exception):
                proc.wait(timeout=5)
    assert proc.returncode == 0, proc.stderr.read() if proc.stderr else ""
    lines = log.read_text(encoding="utf-8").splitlines()
    actions = [
        line.split()[1] if line.startswith("sandbox-marker ") else line.split()[0]
        for line in lines
    ]
    assert actions.index("configure") < actions.index("start") < actions.index("stop")
    assert "writer-release" in actions, actions
    assert not marker.exists(), marker
    assert not (state / "writer-marker-hold").exists()
    assert _lock_is_free(Path(str(writable) + ".lock"))


def test_job_sh_keeps_writer_marker_when_configure_helper_is_killed(tmp_path):
    # Simulate the helper crashing (SIGKILL) after it already recorded the hold
    # flag before configure and before its stamp-write failure.  The old design
    # had no flag at this point; the new design must keep the marker.
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$*\" >> '{log}'\n"
        "case \"$1\" in\n"
        "  sandbox-marker)\n"
        "    case \"$2\" in\n"
        "      writer-acquire)\n"
        "        printf 'held\\n' > \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      writer-release)\n"
        "        rm -f \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      *) exit 9 ;;\n"
        "    esac ;;\n"
        "  configure)\n"
        "    python3 - \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" <<'PYH'\n"
        "import os, sys\n"
        "fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)\n"
        "os.close(fd)\n"
        "PYH\n"
        "    [ -f \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\" ] || exit 9\n"
        "    kill -KILL $$ ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    marker = Path(str(writable) + ".writer")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env={"SLURM_JOB_ID": "1013", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode == 137, (result.returncode, result.stdout, result.stderr)
    actions = [
        line.split()[1] if line.startswith("sandbox-marker ") else line.split()[0]
        for line in log.read_text(encoding="utf-8").splitlines()
    ]
    assert "configure" in actions, actions
    assert "writer-release" not in actions, actions
    assert marker.is_file(), "writer marker must stay held after helper crash"
    assert (state / "writer-marker-hold").is_file()
    assert _lock_is_free(Path(str(writable) + ".lock"))


def test_job_sh_keeps_writer_marker_when_hold_flag_write_fails(tmp_path):
    # A helper that cannot record the hold flag exits with the dedicated
    # fail-closed status (76); job.sh must keep the marker even though no flag
    # file exists.
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$*\" >> '{log}'\n"
        "case \"$1\" in\n"
        "  sandbox-marker)\n"
        "    case \"$2\" in\n"
        "      writer-acquire)\n"
        "        printf 'held\\n' > \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      writer-release)\n"
        "        rm -f \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      *) exit 9 ;;\n"
        "    esac ;;\n"
        "  configure) exit 76 ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    marker = Path(str(writable) + ".writer")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env={"SLURM_JOB_ID": "1014", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode == 76, (result.returncode, result.stdout, result.stderr)
    actions = [
        line.split()[1] if line.startswith("sandbox-marker ") else line.split()[0]
        for line in log.read_text(encoding="utf-8").splitlines()
    ]
    assert "writer-release" not in actions, actions
    assert marker.is_file(), "failed flag write must not release the writer marker"
    assert not (state / "writer-marker-hold").exists()
    assert _lock_is_free(Path(str(writable) + ".lock"))


@pytest.mark.parametrize("kind", ("directory", "symlink"))
def test_job_sh_keeps_writer_marker_for_non_regular_hold_flag(tmp_path, kind):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    if kind == "directory":
        make_flag = "mkdir \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\"\n"
    else:
        make_flag = "ln -s /nonexistent \"$COMPUTEMCP_STATE_DIR/writer-marker-hold\"\n"
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$*\" >> '{log}'\n"
        "case \"$1\" in\n"
        "  sandbox-marker)\n"
        "    case \"$2\" in\n"
        "      writer-acquire)\n"
        "        printf 'held\\n' > \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      writer-release)\n"
        "        rm -f \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.writer\" ; exit 0 ;;\n"
        "      *) exit 9 ;;\n"
        "    esac ;;\n"
        "  configure)\n"
        f"    {make_flag}"
        "    exit 1 ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    marker = Path(str(writable) + ".writer")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env={"SLURM_JOB_ID": f"1015-{kind}", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode == 1, (result.returncode, result.stdout, result.stderr)
    actions = [
        line.split()[1] if line.startswith("sandbox-marker ") else line.split()[0]
        for line in log.read_text(encoding="utf-8").splitlines()
    ]
    assert "writer-release" not in actions, actions
    assert marker.is_file(), f"{kind} hold flag must keep the marker"
    flag = state / "writer-marker-hold"
    if kind == "symlink":
        assert flag.is_symlink()
    else:
        assert flag.is_dir()
    assert _lock_is_free(Path(str(writable) + ".lock"))


def test_job_sh_clears_owned_stale_hold_flag_before_configure(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _hold_gate_stub_bundle(tmp_path, log)
    state = tmp_path / "state"
    state.mkdir()
    flag = state / "writer-marker-hold"
    flag.write_text("", encoding="utf-8")
    os.chmod(flag, 0o600)
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    marker = Path(str(writable) + ".writer")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env={"SLURM_JOB_ID": "1016", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode == 1, (result.returncode, result.stdout, result.stderr)
    assert not flag.exists(), result.stderr
    assert not marker.exists()
    actions = [
        line.split()[1] if line.startswith("sandbox-marker ") else line.split()[0]
        for line in log.read_text(encoding="utf-8").splitlines()
    ]
    assert "writer-acquire" in actions, actions
    assert "configure" in actions, actions
    assert "writer-release" in actions, actions


@pytest.mark.parametrize(
    "case",
    (
        "foreign-flag",
        "foreign-state",
        "symlink-state",
        "non-directory-state",
        "directory-flag",
        "symlink-flag",
    ),
)
def test_job_sh_refuses_unsafe_stale_hold_flag_or_state(tmp_path, case):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _hold_gate_stub_bundle(tmp_path, log)
    state = tmp_path / "state"
    state.mkdir()
    flag = state / "writer-marker-hold"
    extra = ()
    expected_flag = None
    if case == "foreign-flag":
        flag.write_text("", encoding="utf-8")
        os.chmod(flag, 0o600)
        extra = (
            "export PYTHONPATH="
            + shlex.quote(
                _write_lstat_uid_shim(tmp_path, flag, name="flag-shim")
            ),
        )
        expected_flag = "file"
    elif case == "foreign-state":
        extra = (
            "export PYTHONPATH="
            + shlex.quote(
                _write_lstat_uid_shim(tmp_path, state, name="state-shim")
            ),
        )
    elif case == "symlink-state":
        real_state = tmp_path / "state-real"
        real_state.mkdir()
        flag_real = real_state / "writer-marker-hold"
        flag_real.write_text("", encoding="utf-8")
        os.chmod(flag_real, 0o600)
        state.rmdir()
        state.symlink_to(real_state, target_is_directory=True)
        expected_flag = "real-file"
    elif case == "non-directory-state":
        state.rmdir()
        state.write_text("not a directory\n", encoding="utf-8")
    elif case == "directory-flag":
        flag.mkdir()
        expected_flag = "directory"
    else:
        flag.symlink_to("/nonexistent")
        expected_flag = "symlink"
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    marker = Path(str(writable) + ".writer")
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
        extra=extra,
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env={"SLURM_JOB_ID": f"1017-{case}", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode == 1, (result.returncode, result.stdout, result.stderr)
    assert not log.exists(), result.stderr
    assert not marker.exists()
    if case == "non-directory-state":
        assert state.read_text(encoding="utf-8") == "not a directory\n"
        return
    assert "Refusing to clear unsafe writer marker hold flag" in result.stderr, (
        result.stderr
    )
    if expected_flag == "file":
        assert flag.is_file()
    elif expected_flag == "real-file":
        assert (tmp_path / "state-real" / "writer-marker-hold").is_file()
    elif expected_flag == "directory":
        assert flag.is_dir()
    elif expected_flag == "symlink":
        assert flag.is_symlink()


def test_job_sh_wait_cancel_releases_without_start(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _write_writable_stub_bundle(tmp_path, port, log)
    state = tmp_path / "state"
    state.mkdir()
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    lock_path = Path(str(writable) + ".lock")
    stderr_file = tmp_path / "stderr.log"
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
        extra=("export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=30",),
    )
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with stderr_file.open("w", encoding="utf-8") as err:
            proc = subprocess.Popen(
                ["/bin/bash", str(JOB), str(settings)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=err,
                env={"SLURM_JOB_ID": "1003", "PATH": "/usr/bin:/bin"},
                cwd=tmp_path,
                start_new_session=True,
            )
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if "waiting" in stderr_file.read_text(encoding="utf-8"):
                        break
                    if proc.poll() is not None:
                        break
                    time.sleep(0.05)
                assert proc.poll() is None
                started = time.monotonic()
                os.kill(proc.pid, signal.SIGTERM)
                proc.wait(timeout=5)
                assert time.monotonic() - started < 3
            finally:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
        assert proc.returncode == 0
        assert not log.exists(), "container started during cancelled wait"
        assert not (state / "ready").exists()
    assert _lock_is_free(lock_path)


def test_job_sh_deferred_writable_configure_runs_under_lock(tmp_path):
    port = _free_port()
    log = tmp_path / "container.log"
    bundle = _write_writable_stub_bundle(tmp_path, port, log)
    state = tmp_path / "state"
    state.mkdir()
    (state / "writable-deferred").write_text("", encoding="utf-8")
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    settings = _writable_job_settings(
        tmp_path,
        state=state,
        bundle=bundle,
        writable=writable,
        port=port,
        extra=("export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=5",),
    )
    with _simple_ssh_banner(port):
        assert _wait_port(port, timeout=10)
        proc = subprocess.Popen(
            ["/bin/bash", str(JOB), str(settings)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env={"SLURM_JOB_ID": "1004", "PATH": "/usr/bin:/bin"},
            cwd=tmp_path,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if (state / "ready").is_file() and log.exists():
                    break
                if proc.poll() is not None:
                    break
                time.sleep(0.05)
            assert (state / "ready").is_file(), (
                proc.poll(),
                proc.stderr.read(2000) if proc.poll() is not None else "",
            )
            os.kill(proc.pid, signal.SIGTERM)
            proc.wait(timeout=10)
        finally:
            with contextlib.suppress(OSError):
                os.killpg(proc.pid, signal.SIGTERM)
            with contextlib.suppress(Exception):
                proc.wait(timeout=5)
    assert log.read_text(encoding="utf-8").splitlines() == [
        "configure",
        "start",
        "stop",
    ]

    # Clean root and non-Apptainer runtime skip the deferred configure call.
    for label, runtime, root_mode in (
        ("clean", "apptainer", "clean"),
        ("docker", "docker", "fakeroot"),
    ):
        case = tmp_path / label
        case.mkdir()
        port = _free_port()
        case_log = case / "container.log"
        bundle = _write_writable_stub_bundle(case, port, case_log)
        state = case / "state"
        state.mkdir()
        (state / "writable-deferred").write_text("", encoding="utf-8")
        writable = case / "writable" / "sandbox"
        writable.mkdir(parents=True)
        settings = _writable_job_settings(
            case,
            state=state,
            bundle=bundle,
            writable=writable,
            port=port,
            extra=(
                f"export COMPUTEMCP_CONTAINER_RUNTIME={runtime}",
                f"export COMPUTEMCP_ROOT_MODE={root_mode}",
            ),
        )
        with _simple_ssh_banner(port):
            assert _wait_port(port, timeout=10)
            proc = subprocess.Popen(
                ["/bin/bash", str(JOB), str(settings)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={"SLURM_JOB_ID": f"1005-{label}", "PATH": "/usr/bin:/bin"},
                cwd=case,
                start_new_session=True,
            )
            try:
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    if (state / "ready").is_file() and case_log.exists():
                        break
                    if proc.poll() is not None:
                        break
                    time.sleep(0.05)
                assert (state / "ready").is_file(), (
                    label,
                    proc.poll(),
                    proc.stderr.read(2000) if proc.poll() is not None else "",
                )
                os.kill(proc.pid, signal.SIGTERM)
                proc.wait(timeout=10)
            finally:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
        assert "configure" not in case_log.read_text(encoding="utf-8").splitlines(), label


def _raw_run_provision(env, workdir, *args):
    return subprocess.run(
        ["bash", str(PROVISION), *args],
        capture_output=True,
        text=True,
        timeout=180,
        env=env,
        cwd=workdir,
    )


def _run_provision(env, workdir, *args):
    # Legacy synchronous "provision" was removed.  Tests written against it
    # exercise the current stages: submit, then attach when Slurm reports
    # pending instead of an immediate direct ENDPOINT.
    if args and args[0] == "provision":
        submit = _raw_run_provision(env, workdir, "submit", *args[1:])
        if submit.returncode != 0 or "ENDPOINT" in submit.stdout:
            return submit
        attach = _raw_run_provision(env, workdir, "attach", *args[1:])
        return subprocess.CompletedProcess(
            attach.args,
            attach.returncode,
            submit.stdout + attach.stdout,
            submit.stderr + attach.stderr,
        )
    return _raw_run_provision(env, workdir, *args)


def test_slurm_mode_docker_uses_allocated_cpus_per_node(tmp_path, stubs):
    """The Slurm allocation CPU count caps the Docker container on creation."""
    container_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "slurmcpus", container_port
    )
    env["COMPUTEMCP_CPUS_PER_NODE"] = "24"
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, (result.returncode, result.stderr)
        settings = (state_dir / "srun-slurmcpus.settings").read_text()
        assert "export COMPUTEMCP_CPUS_PER_NODE=24" in settings, settings
        create_lines = [
            line
            for line in (workdir / "docker.log").read_text().splitlines()
            if line.startswith("docker create")
        ]
        assert create_lines, (workdir / "docker.log").read_text()
        assert _docker_cpu_args(create_lines[0]) == ["24"], create_lines[0]
    finally:
        teardown()


def test_slurm_distinct_state_dirs_get_distinct_relay_ports(tmp_path, stubs):
    """Two targets on one login node must not collide on a fixed relay port.

    Each provision has its own state directory but runs against the same stubbed
    host, so the relays would share a login node in production.  The dynamic
    allocation must yield different ports and both relays must actually listen.
    """
    container_a, container_b = _free_port(), _free_port()
    wd_a, _storage_a, _state_a, env_a = _slurm_env(tmp_path, stubs, "uniqa", container_a)
    wd_b, _storage_b, _state_b, env_b = _slurm_env(tmp_path, stubs, "uniqb", container_b)

    def teardown():
        for wd in (wd_a, wd_b):
            pid_file = Path(wd / "slurm-job.out.pid")
            if pid_file.exists():
                with contextlib.suppress(OSError, ValueError):
                    os.kill(int(pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        result_a = _run_provision(env_a, wd_a, "provision")
        result_b = _run_provision(env_b, wd_b, "provision")
        assert result_a.returncode == 0, (result_a.returncode, result_a.stderr)
        assert result_b.returncode == 0, (result_b.returncode, result_b.stderr)
        port_a = _endpoint_port(result_a.stdout)
        port_b = _endpoint_port(result_b.stdout)
        assert port_a != port_b, (result_a.stdout, result_b.stdout)
        assert _wait_port(port_a, timeout=15), port_a
        assert _wait_port(port_b, timeout=15), port_b
    finally:
        teardown()


def test_slurm_repeated_provision_reuses_recorded_relay_port(tmp_path, stubs):
    """A reconnect against the same state reuses the port and keeps the relay."""
    container_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "reuseport", container_port
    )
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        first = _run_provision(env, workdir, "provision")
        assert first.returncode == 0, (first.returncode, first.stderr)
        port = _endpoint_port(first.stdout)
        relay_pid = (state_dir / "relay.pid").read_text().strip()
        recorded = (state_dir / "relay.port").read_text().strip()
        assert recorded == str(port), (recorded, port)

        second = _run_provision(env, workdir, "attach")
        assert second.returncode == 0, (second.returncode, second.stderr)
        assert _endpoint_port(second.stdout) == port
        assert (state_dir / "relay.port").read_text().strip() == str(port)
        # The relay was reused, not restarted: the pid is unchanged.
        assert (state_dir / "relay.pid").read_text().strip() == relay_pid
        assert _wait_port(port, timeout=15), port
    finally:
        teardown()


def test_slurm_explicit_forward_port_override_is_honored(tmp_path, stubs):
    """COMPUTEMCP_FORWARD_PORT is used verbatim and reported in ENDPOINT."""
    container_port = _free_port()
    forward_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "overrideport", container_port, forward_port=forward_port
    )
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, (result.returncode, result.stderr)
        assert _endpoint_port(result.stdout) == forward_port
        assert (state_dir / "relay.port").read_text().strip() == str(forward_port)
    finally:
        teardown()


def test_slurm_ready_file_carries_pid_and_port_never_zero(tmp_path, stubs):
    """The ready file holds ``<pid> <port>`` and ENDPOINT is never ``:0``."""
    container_port = _free_port()
    workdir, _storage, state_dir, env = _slurm_env(
        tmp_path, stubs, "readyformat", container_port
    )
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        result = _run_provision(env, workdir, "provision")
        assert result.returncode == 0, (result.returncode, result.stderr)
        fields = (state_dir / "relay.ready").read_text().split()
        assert len(fields) == 2, fields
        relay_pid, bound_port = int(fields[0]), int(fields[1])
        assert bound_port >= 1
        assert relay_pid > 0
        port = _endpoint_port(result.stdout)
        assert port == bound_port, (port, bound_port)
        assert ":0" not in result.stdout, result.stdout
        # The readiness check must work against the new ready-file format.
        check = subprocess.run(
            ["python3", str(BUNDLE_DIR / "computemcp-relay.py"), "--check", str(port)],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert check.returncode == 0, (check.returncode, check.stderr)
    finally:
        teardown()


# --- Multi-job stage tests (fake Slurm) ------------------------------------
#
# These tests reuse tests/fakes/fake_slurm.py (the durable JSON queue shared by
# the multi-job design tests) and drive the REAL provision helper through its
# explicit submit/observe/attach/cancel/detach stages.  Everything is scoped to
# a per-test tmp tree; no global pkill or fixed PID names are used.


def _fake_records(fake_slurm_env) -> list[dict]:
    try:
        text = fake_slurm_env.log_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return []
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _job_dir(storage: Path, system: str, job_id: str) -> Path:
    return storage / system / "state" / "jobs" / job_id


def _fake_env(
    tmp_path: Path,
    stubs: _Stubs,
    fake_slurm_env,
    system: str,
    *,
    job_id: str = "default",
    extra: dict | None = None,
):
    """A gateway-style environment whose scheduler is the fake Slurm harness."""
    workdir = tmp_path / system
    workdir.mkdir()
    storage = workdir / "storage"
    env = _base_env(system, storage, _free_port())
    # Derive a per-job instance name; co-located jobs must not share one.
    env.pop("COMPUTEMCP_CONTAINER_NAME", None)
    env.update(fake_slurm_env.environment())
    env["PATH"] = str(fake_slurm_env.bin_dir) + os.pathsep + stubs.direct.shell_path
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["COMPUTEMCP_JOB_ID"] = job_id
    env.pop("COMPUTEMCP_FORWARD_PORT", None)
    if extra:
        env.update({str(key): str(value) for key, value in extra.items()})
    return workdir, storage, env


def _bridged_fake_bin(tmp_path: Path, stubs: _Stubs, fake_slurm_env) -> Path:
    """Fake Slurm commands plus a real srun -> container-port bridge."""
    bin_dir = tmp_path / "bridged-bin"
    bin_dir.mkdir()
    for name in ("sbatch", "squeue", "scancel", "sinfo", "slurmctl"):
        (bin_dir / name).symlink_to(fake_slurm_env.module_path)
    _write_stub(bin_dir / "srun", SRUN)
    shutil.copy2(stubs.slurm.bin / "docker", bin_dir / "docker")
    return bin_dir


def test_submit_returns_fast_and_observe_reports_each_state(
    tmp_path, stubs, fake_slurm_env
):
    """submit returns on sbatch acceptance; observe tracks PENDING->READY.

    ``submit`` must not wait in the queue: the fake job stays PENDING and the
    call still returns.  ``observe`` then reports pending, starting once the
    scheduler starts the job, ready after the job publishes its node, and
    terminal after the scheduler marks it complete.
    """
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "stageflow", job_id="stage"
    )
    jobdir = _job_dir(storage, "stageflow", "stage")

    started = time.monotonic()
    submit = _run_provision(env, workdir, "submit")
    elapsed = time.monotonic() - started
    assert submit.returncode == 0, (submit.returncode, submit.stderr)
    assert elapsed < 30, elapsed
    assert "JOB_ID stage" in submit.stdout, submit.stdout
    assert "SLURM_JOB_ID" in submit.stdout, submit.stdout
    assert "STATE pending" in submit.stdout, submit.stdout
    # Fast return: no relay was started and the numeric id is persisted.
    assert not (jobdir / "relay.ready").exists()
    slurm_id = (jobdir / "jobid").read_text().strip()

    def observe() -> subprocess.CompletedProcess:
        return _run_provision(env, workdir, "observe", "stage")

    pending = observe()
    assert pending.returncode == 0, pending.stderr
    assert "STATE pending" in pending.stdout, pending.stdout

    ctl = fake_slurm_env.run("slurmctl", "start-job", slurm_id)
    assert ctl.returncode == 0, ctl.stderr
    starting = observe()
    assert "STATE starting" in starting.stdout, starting.stdout

    # The batch job publishes its node and the concrete container port.
    (jobdir / "ready").write_text("fake-node\n", encoding="utf-8")
    (jobdir / "container.port").write_text("23456\n", encoding="utf-8")
    ready = observe()
    assert "STATE ready" in ready.stdout, ready.stdout
    assert "NODE fake-node" in ready.stdout, ready.stdout
    assert "CONTAINER_PORT 23456" in ready.stdout, ready.stdout

    assert fake_slurm_env.run(
        "slurmctl", "set-state", slurm_id, "COMPLETED"
    ).returncode == 0
    terminal = observe()
    assert "STATE terminal" in terminal.stdout, terminal.stdout


def test_multi_node_allocation_submits_and_rejects_invalid_node_counts(
    tmp_path, stubs, fake_slurm_env
):
    """Explicit multi-node reaches sbatch; legacy counts and invalid bounds fail closed."""
    sbatch_args = "\n".join(
        (
            "--account=proj",
            "--partition=gpu",
            "--qos=normal",
            "--time=00:05:00",
            "--ntasks-per-node=1",
            "--nodes=2",
            "--gres=gpu:1",
            "--cpus-per-task=4",
            "--mem=4000M",
            "--parsable",
        )
    )
    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "multinode",
        job_id="mn",
        extra={"COMPUTEMCP_SBATCH_ARGS": sbatch_args},
    )
    # Without an explicit ceiling a legacy target stays at one node.
    for legacy_nodes in ("2", "5000"):
        legacy_env = dict(env)
        legacy_env["COMPUTEMCP_NODES"] = legacy_nodes
        legacy_env.pop("COMPUTEMCP_MAX_NODES", None)
        failed = _run_provision(
            legacy_env, workdir, "submit", f"legacy-{legacy_nodes}"
        )
        assert failed.returncode == 2, (
            legacy_nodes,
            failed.returncode,
            failed.stderr,
        )
        assert "Invalid node count" in failed.stderr, failed.stderr

    # An explicit configured bound admits multi-node up to that ceiling.
    explicit_env = dict(env)
    explicit_env.update(
        {"COMPUTEMCP_NODES": "2", "COMPUTEMCP_MAX_NODES": "2"}
    )
    submit = _run_provision(explicit_env, workdir, "submit", "mn")
    assert submit.returncode == 0, submit.stderr
    assert "JOB_ID mn" in submit.stdout, submit.stdout
    sbatch_records = [
        record for record in _fake_records(fake_slurm_env)
        if record["command"] == "sbatch"
    ]
    assert len(sbatch_records) == 1, sbatch_records
    assert "--nodes=2" in sbatch_records[0]["argv"], sbatch_records[0]
    assert "multi-node not yet supported" not in submit.stderr

    before = len(sbatch_records)
    over_env = dict(explicit_env)
    over_env["COMPUTEMCP_NODES"] = "3"
    failed = _run_provision(over_env, workdir, "submit", "over-max")
    assert failed.returncode == 2, failed.stderr
    assert "Invalid node count" in failed.stderr, failed.stderr
    for bad in ("0", "-1", "abc", "01"):
        bad_env = dict(explicit_env)
        bad_env["COMPUTEMCP_NODES"] = bad
        failed = _run_provision(bad_env, workdir, "submit", f"bad-{bad}")
        assert failed.returncode == 2, (bad, failed.returncode, failed.stderr)
        assert "Invalid node count" in failed.stderr, failed.stderr
    ceiling_env = dict(explicit_env)
    ceiling_env.update(
        {"COMPUTEMCP_NODES": "100001", "COMPUTEMCP_MAX_NODES": "100000"}
    )
    failed = _run_provision(ceiling_env, workdir, "submit", "bad-absolute")
    assert failed.returncode == 2, failed.stderr
    assert "Invalid node count" in failed.stderr, failed.stderr
    after = [
        record for record in _fake_records(fake_slurm_env)
        if record["command"] == "sbatch"
    ]
    assert len(after) == before


def test_attach_starts_relay_only_after_ready(
    tmp_path, stubs, fake_slurm_env, housekeeping
):
    """attach waits for readiness, then starts the job's own relay."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "attachflow", job_id="att"
    )
    env["PATH"] = (
        str(_bridged_fake_bin(tmp_path, stubs, fake_slurm_env))
        + os.pathsep
        + stubs.direct.shell_path
    )
    jobdir = _job_dir(storage, "attachflow", "att")
    container_port = _free_port()
    env["COMPUTEMCP_CONTAINER_PORT"] = str(container_port)

    submit = _run_provision(env, workdir, "submit")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    assert fake_slurm_env.run("slurmctl", "start-job", slurm_id).returncode == 0
    (jobdir / "ready").write_text("fake-node\n", encoding="utf-8")
    (jobdir / "container.port").write_text(
        str(container_port) + "\n", encoding="utf-8"
    )
    housekeeping.start_banner(container_port)
    assert _wait_port(container_port, timeout=10)

    attach = _run_provision(env, workdir, "attach", "att")
    assert attach.returncode == 0, (attach.returncode, attach.stderr)
    endpoint_line = next(
        line for line in attach.stdout.splitlines() if line.strip().startswith("ENDPOINT")
    )
    port = int(endpoint_line.split()[1].rsplit(":", 1)[1])
    assert _wait_port(port, timeout=15)
    assert (jobdir / "relay.ready").exists()
    relay_pid = int((jobdir / "relay.ready").read_text().split()[0])

    try:
        detach = _run_provision(env, workdir, "detach", "att")
        assert detach.returncode == 0, detach.stderr
        # detach removes the relay files but leaves the job record intact.
        assert not (jobdir / "relay.ready").exists()
        assert (jobdir / "jobid").exists()
    finally:
        with contextlib.suppress(OSError, ValueError):
            os.kill(relay_pid, 15)


def test_detach_and_teardown_never_cancel_and_cancel_is_explicit(
    tmp_path, stubs, fake_slurm_env
):
    """Shutdown-style detach/teardown emit zero scancel; cancel emits one."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "cancelrule", job_id="creq"
    )
    jobdir = _job_dir(storage, "cancelrule", "creq")
    submit = _run_provision(env, workdir, "submit")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()

    assert _run_provision(env, workdir, "detach", "creq").returncode == 0
    removed_alias = _raw_run_provision(env, workdir, "teardown", "creq")
    assert removed_alias.returncode == 2
    assert "Usage:" in removed_alias.stderr
    scancel_before = [r for r in _fake_records(fake_slurm_env) if r["command"] == "scancel"]
    assert scancel_before == []

    cancel = _run_provision(env, workdir, "cancel", "creq")
    assert cancel.returncode == 0, cancel.stderr
    scancel_after = [r for r in _fake_records(fake_slurm_env) if r["command"] == "scancel"]
    assert len(scancel_after) == 1, scancel_after
    assert scancel_after[0].get("cancelled") == [int(slurm_id)]
    # Repeated cancel is safe and does not scancel a terminal job again.
    assert _run_provision(env, workdir, "cancel", "creq").returncode == 0


def test_cancel_propagates_scancel_failure_and_keeps_state_unconfirmed(
    tmp_path, stubs, fake_slurm_env
):
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "cancelfail", job_id="cf"
    )
    jobdir = _job_dir(storage, "cancelfail", "cf")
    submit = _run_provision(env, workdir, "submit", "cf")
    assert submit.returncode == 0, submit.stderr
    fake_slurm_env.set_command_behavior(
        "scancel",
        mode="raw",
        stdout="",
        stderr="scancel: error: controller timeout\n",
        exit_code=7,
    )
    result = _run_provision(env, workdir, "cancel", "cf")
    assert result.returncode == 7, result.stdout + result.stderr
    assert "scancel failed" in result.stderr, result.stderr
    assert not (jobdir / "cancelled").exists()
    scancel = [
        r for r in _fake_records(fake_slurm_env)
        if r["command"] == "scancel"
    ]
    assert len(scancel) == 1, scancel


def test_cancel_recovery_query_error_fails_without_cancelled_marker(
    tmp_path, stubs, fake_slurm_env
):
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "cancelrecover", job_id="cr"
    )
    jobdir = _job_dir(storage, "cancelrecover", "cr")
    submit = _run_provision(env, workdir, "submit", "cr")
    assert submit.returncode == 0, submit.stderr
    # Simulate the crash window: id lost, token retained, scheduler down.
    (jobdir / "jobid").unlink()
    fake_slurm_env.set_command_behavior(
        "squeue",
        mode="raw",
        stdout="",
        stderr="slurm_load_jobs error: Socket timed out\n",
        exit_code=1,
    )
    result = _run_provision(env, workdir, "cancel", "cr")
    assert result.returncode != 0, result.stdout + result.stderr
    assert "recovery query failed" in result.stderr, result.stderr
    assert not (jobdir / "cancelled").exists()
    assert [
        r for r in _fake_records(fake_slurm_env)
        if r["command"] == "scancel"
    ] == []
    # The same failure with a known id must also refuse a false cancellation.
    (jobdir / "jobid").write_text("4242\n", encoding="utf-8")
    result = _run_provision(env, workdir, "cancel", "cr")
    assert result.returncode != 0, result.stdout + result.stderr
    assert "state query failed" in result.stderr, result.stderr
    assert not (jobdir / "cancelled").exists()


def test_cancel_absent_recovery_rc1_is_idempotent_noop(
    tmp_path, stubs, fake_slurm_env
):
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "cancelabsent", job_id="ca"
    )
    jobdir = _job_dir(storage, "cancelabsent", "ca")
    submit = _run_provision(env, workdir, "submit", "ca")
    assert submit.returncode == 0, submit.stderr
    # No tracked id and no matching scheduler job-name binding: proven absent,
    # no scancel.
    (jobdir / "jobid").unlink()
    fake_slurm_env.set_command_behavior(
        "squeue", mode="raw", stdout="", stderr="", exit_code=0
    )
    _install_sacct_stub(fake_slurm_env, env)
    result = _run_provision(env, workdir, "cancel", "ca")
    assert result.returncode == 0, result.stderr
    assert (jobdir / "cancelled").exists()
    assert [
        r for r in _fake_records(fake_slurm_env)
        if r["command"] == "scancel"
    ] == []


def _expected_job_name(job_id: str) -> tuple[str, str]:
    token = hashlib.sha256(
        ("computemcp-job-name-v1:" + job_id).encode("utf-8")
    ).hexdigest()[:20]
    return "computemcp-" + token, token


def _install_sacct_stub(
    fake_slurm_env,
    env: dict,
    *,
    job_id: str | None = None,
    state: str = "",
    comment: str = "",
    cluster: str | None = None,
    job_name: str = "",
) -> None:
    """Put a deterministic ``sacct`` on the fake cluster PATH.

    The shipped code only shells out to ``sacct`` as a fallback, so the fake
    Slurm harness does not model it.  With ``job_id=None`` the stub prints
    nothing (a purged job); otherwise it renders the requested ``--format``
    columns from the configured values (JobID/State/Cluster/User/JobName/Comment).
    """
    stub = fake_slurm_env.bin_dir / "sacct"
    _write_stub(
        stub,
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        'FMT=""\n'
        'for ARG in "$@"; do\n'
        '    case "$ARG" in --format=*) FMT="${ARG#--format=}" ;; esac\n'
        "done\n"
        'if [ -n "${FAKE_SACCT_JOB_ID:-}" ]; then\n'
        '    LINE=""\n'
        '    IFS="," read -r -a FIELDS <<< "$FMT"\n'
        '    for FIELD in "${FIELDS[@]}"; do\n'
        '        case "$FIELD" in\n'
        '            JobID) VALUE="$FAKE_SACCT_JOB_ID" ;;\n'
        '            State) VALUE="${FAKE_SACCT_STATE:-}" ;;\n'
        '            Comment) VALUE="${FAKE_SACCT_COMMENT:-}" ;;\n'
        '            Cluster) VALUE="${FAKE_SACCT_CLUSTER:-}" ;;\n'
        '            User) VALUE="$(id -un)" ;;\n'
        '            JobName) VALUE="${FAKE_SACCT_JOBNAME:-}" ;;\n'
        '            *) VALUE="" ;;\n'
        "        esac\n"
        '        LINE="${LINE:+$LINE|}$VALUE"\n'
        "    done\n"
        '    printf \'%s\\n\' "$LINE"\n'
        "fi\n"
        "exit 0\n",
    )
    if job_id is not None:
        env["FAKE_SACCT_JOB_ID"] = str(job_id)
        env["FAKE_SACCT_STATE"] = state
        env["FAKE_SACCT_COMMENT"] = comment
        env["FAKE_SACCT_JOBNAME"] = job_name
        env["FAKE_SACCT_CLUSTER"] = (
            fake_slurm_env.cluster if cluster is None else cluster
        )
    else:
        env.pop("FAKE_SACCT_JOB_ID", None)
        env.pop("FAKE_SACCT_CLUSTER", None)
        env.pop("FAKE_SACCT_JOBNAME", None)


def test_submit_emits_job_name_token_and_recovers_lost_id(
    tmp_path, stubs, fake_slurm_env
):
    """submit persists/emits the canonical job-name token; observe recovers.

    The crash window is between sbatch acceptance and
    ``state/jobid`` persistence.  The derived token is written before sbatch
    and embedded in the durable JobName, so removing the id file still lets
    observe find the job through the scheduler record.
    """
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "corrflow", job_id="corr"
    )
    jobdir = _job_dir(storage, "corrflow", "corr")
    expected_name, expected_token = _expected_job_name("corr")

    submit = _run_provision(env, workdir, "submit", "corr")
    assert submit.returncode == 0, submit.stderr
    token = (jobdir / "job_name_token").read_text().strip()
    assert token == expected_token
    assert f"CORRELATION_TOKEN" not in submit.stdout, submit.stdout
    slurm_id = (jobdir / "jobid").read_text().strip()

    sbatch_records = [
        record for record in _fake_records(fake_slurm_env)
        if record["command"] == "sbatch"
    ]
    assert len(sbatch_records) == 1, sbatch_records
    assert f"--job-name={expected_name}" in sbatch_records[0]["argv"], sbatch_records[0]
    assert not any(
        arg.split("=", 1)[0] == "--comment" for arg in sbatch_records[0]["argv"]
    ), sbatch_records[0]

    assert fake_slurm_env.run("slurmctl", "start-job", slurm_id).returncode == 0
    # Simulate the crash: the numeric id was never persisted.
    (jobdir / "jobid").unlink()
    _install_sacct_stub(
        fake_slurm_env,
        env,
        job_id=slurm_id,
        state="RUNNING",
        job_name=expected_name,
    )

    recovered = _run_provision(env, workdir, "observe", "corr")
    assert recovered.returncode == 0, recovered.stderr
    assert f"SLURM_JOB_ID {slurm_id}" in recovered.stdout, recovered.stdout
    assert "STATE starting" in recovered.stdout, recovered.stdout
    assert "CORRELATION_TOKEN" not in recovered.stdout, recovered.stdout
    # Recovery must re-persist the id for the next call.
    assert (jobdir / "jobid").read_text().strip() == slurm_id


def test_resubmit_failure_does_not_retain_stale_jobid_or_cluster(
    tmp_path, stubs, fake_slurm_env
):
    """A failed same-job resubmit drops the previous allocation's id/cluster."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "resubmitfail", job_id="rsf"
    )
    jobdir = _job_dir(storage, "resubmitfail", "rsf")
    submit = _run_provision(env, workdir, "submit", "rsf")
    assert submit.returncode == 0, submit.stderr
    old_id = (jobdir / "jobid").read_text().strip()
    assert (jobdir / "cluster").read_text().strip() == fake_slurm_env.cluster
    assert fake_slurm_env.run(
        "slurmctl", "set-state", old_id, "COMPLETED"
    ).returncode == 0

    fake_slurm_env.set_command_behavior(
        "sbatch",
        mode="raw",
        stdout="",
        stderr="sbatch: error: Batch job submission failed: rejected\n",
        exit_code=1,
    )
    failed = _run_provision(env, workdir, "submit", "rsf")
    assert failed.returncode != 0, failed.stdout
    assert not (jobdir / "jobid").exists()
    assert not (jobdir / "cluster").exists()

    observed = _run_provision(env, workdir, "observe", "rsf")
    assert observed.returncode == 0, observed.stderr
    assert f"SLURM_JOB_ID {old_id}" not in observed.stdout, observed.stdout
    assert "SLURM_JOB_ID" not in observed.stdout, observed.stdout
    assert "STATE absent" in observed.stdout, observed.stdout


def test_resubmit_crash_window_recovers_new_attempt_not_stale_jobid(
    tmp_path, stubs, fake_slurm_env
):
    """A prepared resubmit drops the old id so lost-id recovery finds the new job."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "crashnew", job_id="crn"
    )
    jobdir = _job_dir(storage, "crashnew", "crn")
    submit = _run_provision(env, workdir, "submit", "crn")
    assert submit.returncode == 0, submit.stderr
    old_id = (jobdir / "jobid").read_text().strip()
    old_sbatch = [
        record for record in _fake_records(fake_slurm_env)
        if record["command"] == "sbatch"
    ][-1]["argv"]
    assert fake_slurm_env.run(
        "slurmctl", "set-state", old_id, "COMPLETED"
    ).returncode == 0

    # prepare runs before the typed helper's sbatch; it must forget the old
    # allocation identity while retaining the deterministic job-name token.
    prepared = _raw_run_provision(env, workdir, "prepare", "crn")
    assert prepared.returncode == 0, prepared.stderr
    assert not (jobdir / "jobid").exists()
    assert not (jobdir / "cluster").exists()
    assert (jobdir / "job_name_token").is_file()

    # The new sbatch is accepted, then the helper crashes before persisting
    # its numeric id.
    new_sbatch = subprocess.run(
        ["sbatch", *old_sbatch[1:]],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=workdir,
    )
    assert new_sbatch.returncode == 0, new_sbatch.stderr
    new_id = new_sbatch.stdout.strip().split(";", 1)[0]
    assert new_id.isdigit() and new_id != old_id
    assert not (jobdir / "jobid").exists()

    observed = _run_provision(env, workdir, "observe", "crn")
    assert observed.returncode == 0, observed.stderr
    assert f"SLURM_JOB_ID {new_id}" in observed.stdout, observed.stdout
    assert f"SLURM_JOB_ID {old_id}" not in observed.stdout, observed.stdout
    assert "STATE pending" in observed.stdout, observed.stdout
    assert (jobdir / "jobid").read_text().strip() == new_id


def test_attach_recovers_lost_id_then_reports_terminal(
    tmp_path, stubs, fake_slurm_env
):
    """attach also recovers by job name and never starts a relay for a dead job."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "attachrec", job_id="arec"
    )
    jobdir = _job_dir(storage, "attachrec", "arec")
    submit = _run_provision(env, workdir, "submit", "arec")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("arec")
    assert fake_slurm_env.run(
        "slurmctl", "set-state", slurm_id, "COMPLETED"
    ).returncode == 0
    (jobdir / "jobid").unlink()
    _install_sacct_stub(
        fake_slurm_env,
        env,
        job_id=slurm_id,
        state="COMPLETED",
        job_name=expected_name,
    )

    attach = _run_provision(env, workdir, "attach", "arec")
    assert attach.returncode != 0, attach.stdout
    assert "terminal" in attach.stderr.lower(), attach.stderr
    assert (jobdir / "jobid").read_text().strip() == slurm_id
    assert not (jobdir / "relay.ready").exists()
    assert not (jobdir / "relay.pid").exists()


def test_observe_maps_every_terminal_state_and_purged_id(
    tmp_path, stubs, fake_slurm_env
):
    """Every real terminal state, plus a purged id, reports terminal.

    A terminal mapping that misses a state (PREEMPTED, a timeout) leaves the
    gateway quota slot stuck, so all of them are asserted explicitly.
    """
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "termflow", job_id="term"
    )
    jobdir = _job_dir(storage, "termflow", "term")
    submit = _run_provision(env, workdir, "submit", "term")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()

    for native in ("COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "NODE_FAIL"):
        assert fake_slurm_env.run(
            "slurmctl", "set-state", slurm_id, native
        ).returncode == 0, native
        observed = _run_provision(env, workdir, "observe", "term")
        assert observed.returncode == 0, (native, observed.stderr)
        assert "STATE terminal" in observed.stdout, (native, observed.stdout)

    # PREEMPTED is a real Slurm state the fake controller does not model, so
    # inject it into the queue directly.
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["state"] = "PREEMPTED"
    fake_slurm_env.queue_path.write_text(json.dumps(queue), encoding="utf-8")
    observed = _run_provision(env, workdir, "observe", "term")
    assert "STATE terminal" in observed.stdout, observed.stdout

    # Purged: neither squeue nor sacct knows the id any more.
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    del queue["jobs"][slurm_id]
    fake_slurm_env.queue_path.write_text(json.dumps(queue), encoding="utf-8")
    _install_sacct_stub(fake_slurm_env, env)
    observed = _run_provision(env, workdir, "observe", "term")
    assert observed.returncode == 0, observed.stderr
    assert "STATE terminal" in observed.stdout, observed.stdout


def test_legacy_sacct_fallback_scopes_local_and_tracked_cluster(
    tmp_path, stubs, fake_slurm_env
):
    import pwd

    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "sacctscope", job_id="sc"
    )
    jobdir = _job_dir(storage, "sacctscope", "sc")
    submit = _run_provision(env, workdir, "submit", "sc")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("sc")
    user = pwd.getpwuid(os.getuid()).pw_name
    assert fake_slurm_env.run(
        "slurmctl", "set-state", slurm_id, "CANCELLED"
    ).returncode == 0

    # No tracked cluster: sacct must scope to --local so the foreign row with
    # the same numeric id is not selected first.
    (jobdir / "cluster").unlink()
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": "foreigncluster",
                "User": user,
                "JobName": expected_name,
            },
            {
                "JobID": slurm_id,
                "State": "RUNNING",
                "Cluster": "testcluster",
                "User": user,
                "JobName": expected_name,
            },
        ]
    )
    observed = _run_provision(env, workdir, "observe", "sc")
    assert observed.returncode == 0, observed.stderr
    assert "STATE starting" in observed.stdout, observed.stdout
    assert "STATE terminal" not in observed.stdout, observed.stdout
    sacct_argv = [
        r["argv"] for r in _fake_records(fake_slurm_env)
        if r["command"] == "sacct"
    ]
    assert any("--local" in argv for argv in sacct_argv), sacct_argv
    assert not any(
        any(arg.startswith("--clusters=") for arg in argv)
        for argv in sacct_argv
    ), sacct_argv
    assert any(
        "--format=JobID,State,Cluster" in " ".join(argv)
        for argv in sacct_argv
    ), sacct_argv

    # A tracked cluster scopes with --clusters and filters the Cluster column.
    (jobdir / "cluster").write_text("testcluster\n", encoding="utf-8")
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": slurm_id,
                "State": "FAILED",
                "Cluster": "foreigncluster",
                "User": user,
                "JobName": expected_name,
            },
            {
                "JobID": slurm_id,
                "State": "RUNNING",
                "Cluster": "testcluster",
                "User": user,
                "JobName": expected_name,
            },
        ]
    )
    before = len(_fake_records(fake_slurm_env))
    observed = _run_provision(env, workdir, "observe", "sc")
    assert observed.returncode == 0, observed.stderr
    assert "STATE starting" in observed.stdout, observed.stdout
    new_records = _fake_records(fake_slurm_env)[before:]
    sacct_argv = [
        r["argv"] for r in new_records if r["command"] == "sacct"
    ]
    assert any(
        "--clusters=testcluster" in argv for argv in sacct_argv
    ), sacct_argv
    assert not any("--local" in argv for argv in sacct_argv), sacct_argv


def test_sacct_recovery_restores_lost_id_and_cluster(
    tmp_path, stubs, fake_slurm_env
):
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "clusterrec", job_id="cc"
    )
    jobdir = _job_dir(storage, "clusterrec", "cc")
    submit = _run_provision(env, workdir, "submit", "cc")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("cc")
    assert fake_slurm_env.run(
        "slurmctl", "set-state", slurm_id, "COMPLETED"
    ).returncode == 0
    (jobdir / "jobid").unlink()
    (jobdir / "cluster").unlink()
    _install_sacct_stub(
        fake_slurm_env,
        env,
        job_id=slurm_id,
        state="COMPLETED",
        job_name=expected_name,
        cluster="testcluster",
    )
    observed = _run_provision(env, workdir, "observe", "cc")
    assert observed.returncode == 0, observed.stderr
    assert f"SLURM_JOB_ID {slurm_id}" in observed.stdout, observed.stdout
    assert "CLUSTER testcluster" in observed.stdout, observed.stdout
    assert "STATE terminal" in observed.stdout, observed.stdout
    assert (jobdir / "jobid").read_text().strip() == slurm_id
    assert (jobdir / "cluster").read_text().strip() == "testcluster"


def test_shell_tracked_rows_reject_pipe_suffix_and_contradictory_identity(
    tmp_path, stubs, fake_slurm_env
):
    """Known-id squeue/sacct parsing is exact and fails closed on conflicts."""
    import pwd

    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "bindfail", job_id="bf"
    )
    jobdir = _job_dir(storage, "bindfail", "bf")
    submit = _run_provision(env, workdir, "submit", "bf")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("bf")
    user = pwd.getpwuid(os.getuid()).pw_name
    cluster = (
        (jobdir / "cluster").read_text().strip()
        or fake_slurm_env.cluster
    )

    # Pipe-suffixed JobName in the active queue must not match the canonical
    # name.
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["name"] = expected_name + "|suffix"
    fake_slurm_env.queue_path.write_text(
        json.dumps(queue), encoding="utf-8"
    )
    observed = _run_provision(env, workdir, "observe", "bf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE unavailable" in observed.stdout, observed.stdout
    assert "STATE terminal" not in observed.stdout, observed.stdout

    queue["jobs"][slurm_id]["name"] = expected_name
    fake_slurm_env.queue_path.write_text(
        json.dumps(queue), encoding="utf-8"
    )
    ok_row = f"{slurm_id}\x1fRUNNING\x1f{user}\x1f{expected_name}"
    for rows in (
        ok_row
        + "\n"
        + f"{slurm_id}\x1fPENDING\x1f{user}\x1f{expected_name}\n",
        ok_row
        + "\n"
        + f"{slurm_id}\x1fRUNNING\x1f{user}\x1f{expected_name}|suffix\n",
        ok_row
        + "\n"
        + f"{slurm_id}\x1fRUNNING\x1fother-user\x1f{expected_name}\n",
    ):
        fake_slurm_env.set_command_behavior(
            "squeue", mode="raw", stdout=rows, stderr="", exit_code=0
        )
        observed = _run_provision(env, workdir, "observe", "bf")
        assert observed.returncode == 0, observed.stderr
        assert "STATE unavailable" in observed.stdout, (rows, observed.stdout)
        assert "STATE terminal" not in observed.stdout, (
            rows,
            observed.stdout,
        )
    fake_slurm_env.clear_command_behavior("squeue")

    # Accounting fallback rejects pipe-suffixed and contradictory same-id rows.
    fake_slurm_env.set_command_behavior(
        "squeue", mode="raw", stdout="", stderr="", exit_code=0
    )
    for rows in (
        [
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name + "|suffix",
            }
        ],
        [
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name,
            },
            {
                "JobID": slurm_id,
                "State": "RUNNING",
                "Cluster": cluster,
                "User": user,
                "JobName": "foreign-name",
            },
        ],
    ):
        fake_slurm_env.configure(accounting_rows=rows)
        observed = _run_provision(env, workdir, "observe", "bf")
        assert observed.returncode == 0, observed.stderr
        assert "STATE unavailable" in observed.stdout, (rows, observed.stdout)
        assert "STATE terminal" not in observed.stdout, (
            rows,
            observed.stdout,
        )

    # Wrong-user same-id row (bypassing fake sacct's user filter) must fail
    # closed rather than being skipped.
    fake_slurm_env.configure(accounting_rows=[])
    fake_slurm_env.set_command_behavior(
        "sacct",
        mode="raw",
        stdout=(
            f"{slurm_id}|COMPLETED|{cluster}|other-user|"
            f"{expected_name}\n"
        ),
        stderr="",
        exit_code=0,
    )
    observed = _run_provision(env, workdir, "observe", "bf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE unavailable" in observed.stdout, observed.stdout
    assert "STATE terminal" not in observed.stdout, observed.stdout
    fake_slurm_env.clear_command_behavior("sacct")

    # Exact canonical squeue and sacct rows still match.
    fake_slurm_env.clear_command_behavior("squeue")
    observed = _run_provision(env, workdir, "observe", "bf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE pending" in observed.stdout, observed.stdout

    fake_slurm_env.set_command_behavior(
        "squeue", mode="raw", stdout="", stderr="", exit_code=0
    )
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name,
            }
        ]
    )
    observed = _run_provision(env, workdir, "observe", "bf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE terminal" in observed.stdout, observed.stdout


def test_shell_recovery_rejects_pipe_suffix_and_contradictory_rows(
    tmp_path, stubs, fake_slurm_env
):
    """Job-name recovery is exact and fails closed on malformed/conflicting rows."""
    import pwd

    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "recfail", job_id="rf"
    )
    jobdir = _job_dir(storage, "recfail", "rf")
    submit = _run_provision(env, workdir, "submit", "rf")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("rf")
    user = pwd.getpwuid(os.getuid()).pw_name
    cluster = (
        (jobdir / "cluster").read_text().strip()
        or fake_slurm_env.cluster
    )

    def lose_id():
        for name in ("jobid", "cluster"):
            path = jobdir / name
            if path.exists():
                path.unlink()

    # Pipe-suffixed JobName must not recover the allocation by name.
    lose_id()
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["name"] = expected_name + "|suffix"
    fake_slurm_env.queue_path.write_text(
        json.dumps(queue), encoding="utf-8"
    )
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": "999999",
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": "computemcp-unrelated",
            }
        ]
    )
    observed = _run_provision(env, workdir, "observe", "rf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE absent" in observed.stdout, observed.stdout
    assert not (jobdir / "jobid").exists()

    # Duplicate or contradictory same-id squeue recovery rows fail closed.
    ok_row = f"{slurm_id}\x1f{expected_name}"
    for rows in (
        ok_row + "\n" + f"{slurm_id}\x1f{expected_name}\n",
        ok_row + "\n" + f"{slurm_id}\x1fforeign-name\n",
    ):
        lose_id()
        fake_slurm_env.configure(accounting_rows=[])
        fake_slurm_env.set_command_behavior(
            "squeue", mode="raw", stdout=rows, stderr="", exit_code=0
        )
        observed = _run_provision(env, workdir, "observe", "rf")
        assert observed.returncode == 0, observed.stderr
        assert "STATE unavailable" in observed.stdout, (rows, observed.stdout)
        assert not (jobdir / "jobid").exists()
    fake_slurm_env.clear_command_behavior("squeue")

    # Sacct recovery rejects pipe-suffixed and contradictory same-id rows.
    lose_id()
    for rows in (
        [
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name + "|suffix",
            }
        ],
        [
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name,
            },
            {
                "JobID": slurm_id,
                "State": "RUNNING",
                "Cluster": cluster,
                "User": user,
                "JobName": "foreign-name",
            },
        ],
    ):
        lose_id()
        fake_slurm_env.configure(accounting_rows=rows)
        observed = _run_provision(env, workdir, "observe", "rf")
        assert observed.returncode == 0, observed.stderr
        assert "STATE unavailable" in observed.stdout, (rows, observed.stdout)
        assert not (jobdir / "jobid").exists()

    # Exact canonical JobName recovery still works.
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["name"] = expected_name
    fake_slurm_env.queue_path.write_text(
        json.dumps(queue), encoding="utf-8"
    )
    lose_id()
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": "999999",
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": "computemcp-unrelated",
            }
        ]
    )
    observed = _run_provision(env, workdir, "observe", "rf")
    assert observed.returncode == 0, observed.stderr
    assert f"SLURM_JOB_ID {slurm_id}" in observed.stdout, observed.stdout
    assert (jobdir / "jobid").read_text().strip() == slurm_id


def _apptainer_stub(bin_dir: Path, log: Path, banner: Path) -> None:
    _write_stub(
        bin_dir / "apptainer",
        r'''#!/usr/bin/env bash
set -euo pipefail
printf 'apptainer %s\n' "$*" >> "$APP_LOG"
if [ "$1" = instance ] && [ "$2" = start ]; then
    PORT="$(cat "$COMPUTEMCP_STATE_DIR/runtime/container.port")"
    nohup python3 "$T8_BANNER" "$PORT" \
        >"$COMPUTEMCP_STATE_DIR/runtime/banner.out" 2>&1 </dev/null 9>&- &
    echo "$!" > "$COMPUTEMCP_STATE_DIR/runtime/banner.pid"
fi
if [ "$1" = instance ] && [ "$2" = stop ]; then
    if [ -f "$COMPUTEMCP_STATE_DIR/runtime/banner.pid" ]; then
        kill "$(cat "$COMPUTEMCP_STATE_DIR/runtime/banner.pid")" 2>/dev/null || true
    fi
fi
exit 0
''',
    )
    _write_stub(bin_dir / "ss", "#!/bin/sh\nexit 0\n")
    (bin_dir / "apptainer.log.target").write_text(str(log), encoding="utf-8")


def _apptainer_base_env(tmp_path: Path, stubs: _Stubs, *, system: str) -> dict:
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    configured, sandbox, host_home = _run_apptainer_configure(
        tmp_path, "ubuntu", _free_port(), sandbox=sandbox
    )
    assert configured.returncode == 0, configured.stderr
    bin_dir = tmp_path / "appbin"
    bin_dir.mkdir()
    log = tmp_path / "apptainer.log"
    _apptainer_stub(bin_dir, log, stubs_banner_path())
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": system,
            "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "storage"),
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_HOST_HOME": str(host_home),
            "COMPUTEMCP_CONTAINER_PORT": "0",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "10",
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "APP_LOG": str(log),
            "T8_BANNER": str(stubs_banner_path()),
            "PATH": str(bin_dir) + os.pathsep + os.environ.get("PATH", ""),
        }
    )
    return env, sandbox, host_home, log


def test_two_colocated_jobs_get_distinct_instance_ports_and_runtime_files(
    tmp_path, stubs
):
    """Same node: distinct instance names, ports and runtime files."""
    env, sandbox, host_home, log = _apptainer_base_env(
        tmp_path, stubs, system="coloc"
    )
    state_root = tmp_path / "storage" / "coloc" / "state"
    ports = {}
    banners = []
    for job_id in ("a", "b"):
        job_env = dict(env)
        job_env["COMPUTEMCP_JOB_ID"] = job_id
        job_state = state_root / "jobs" / job_id
        job_env["COMPUTEMCP_STATE_DIR"] = str(job_state)
        result = subprocess.run(
            ["bash", str(CONTAINER), "start"],
            capture_output=True,
            text=True,
            timeout=60,
            env=job_env,
            cwd=tmp_path,
        )
        assert result.returncode == 0, (job_id, result.returncode, result.stderr)
        ports[job_id] = int((job_state / "container.port").read_text().strip())
        runtime = job_state / "runtime"
        assert (runtime / "container.port").exists()
        pid_file = runtime / "banner.pid"
        if pid_file.exists():
            banners.append(int(pid_file.read_text().strip()))
    try:
        assert ports["a"] != ports["b"], ports
        text = log.read_text(encoding="utf-8")
        assert any(name.endswith("-coloc-a") for name in text.split()), text
        assert any(name.endswith("-coloc-b") for name in text.split()), text
        # The runtime directories are per job, not shared.
        assert (state_root / "jobs" / "a" / "runtime").is_dir()
        assert (state_root / "jobs" / "b" / "runtime").is_dir()
    finally:
        for pid in banners:
            with contextlib.suppress(OSError, ValueError):
                os.kill(pid, 15)


def test_fakeroot_and_clean_root_modes_differ_and_record_digest(tmp_path, stubs):
    """fakeroot uses the writable sandbox; clean uses a SIF + digest."""
    env, sandbox, host_home, log = _apptainer_base_env(
        tmp_path, stubs, system="rootmode"
    )
    state_root = tmp_path / "storage" / "rootmode" / "state"
    banners = []

    def start(job_id: str, extra: dict) -> Path:
        job_state = state_root / "jobs" / job_id
        job_env = dict(env)
        job_env.update({k: str(v) for k, v in extra.items()})
        job_env["COMPUTEMCP_JOB_ID"] = job_id
        job_env["COMPUTEMCP_STATE_DIR"] = str(job_state)
        result = subprocess.run(
            ["bash", str(CONTAINER), "start"],
            capture_output=True,
            text=True,
            timeout=60,
            env=job_env,
            cwd=tmp_path,
        )
        assert result.returncode == 0, (job_id, result.returncode, result.stderr)
        pid_file = job_state / "runtime" / "banner.pid"
        if pid_file.exists():
            banners.append(int(pid_file.read_text().strip()))
        return job_state

    try:
        fake_state = start("fake", {"COMPUTEMCP_ROOT_MODE": "fakeroot"})
        fake_line = [
            line for line in log.read_text(encoding="utf-8").splitlines()
            if "instance start" in line
        ][-1]
        assert "--fakeroot" in fake_line and "--writable" in fake_line, fake_line
        assert str(sandbox) in fake_line, fake_line

        image = tmp_path / "clean-base.sif"
        image.write_bytes(b"immutable clean base\n")
        clean_digest = hashlib.sha256(image.read_bytes()).hexdigest()
        clean_state = start(
            "clean",
            {
                "COMPUTEMCP_ROOT_MODE": "clean",
                "COMPUTEMCP_CLEAN_IMAGE": str(image),
                "COMPUTEMCP_IMAGE_DIGEST": "sha256:" + clean_digest,
            },
        )
        clean_line = [
            line for line in log.read_text(encoding="utf-8").splitlines()
            if "instance start" in line
        ][-1]
        assert "--writable-tmpfs" in clean_line, clean_line
        assert " --writable " not in clean_line, clean_line
        assert str(image) in clean_line, clean_line
        # Clean mode keeps its immutable SIF path and never uses the fakeroot
        # sandbox or its runtime contract marker.
        assert str(sandbox) not in clean_line, clean_line
        digest = (clean_state / "image.digest").read_text().strip()
        assert digest == hashlib.sha256(image.read_bytes()).hexdigest()
    finally:
        for pid in banners:
            with contextlib.suppress(OSError, ValueError):
                os.kill(pid, 15)


def test_home_selection_shared_private_and_clean_home(tmp_path, stubs, fake_slurm_env):
    """Homes: shared, per-client private, and clean_home beneath the private one."""
    home_base = tmp_path / "homes"
    shared = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "homeshared",
        job_id="s",
        extra={"COMPUTEMCP_HOME_BASE": str(home_base), "COMPUTEMCP_JOB_KIND": "shared"},
    )
    wd, storage, env = shared
    r = _run_provision(env, wd, "submit", "s")
    assert r.returncode == 0, r.stderr
    shared_home = (_job_dir(storage, "homeshared", "s") / "home").read_text().strip()
    assert shared_home == str((home_base / "shared").resolve())

    def private(job_id: str, clean_home: str):
        wd, storage, env = _fake_env(
            tmp_path,
            stubs,
            fake_slurm_env,
            f"home{job_id}",
            job_id=job_id,
            extra={
                "COMPUTEMCP_HOME_BASE": str(home_base),
                "COMPUTEMCP_JOB_KIND": "private",
                "COMPUTEMCP_CLIENT_ID": "agent-x",
                "COMPUTEMCP_CLEAN_HOME": clean_home,
            },
        )
        result = _run_provision(env, wd, "submit", job_id)
        assert result.returncode == 0, (job_id, result.returncode, result.stderr)
        return (
            _job_dir(storage, f"home{job_id}", job_id) / "home"
        ).read_text().strip()

    absolute = private("abs", "/benchmarks/run-42")
    relative = private("rel", "benchmarks/run-42")
    expected = str((home_base / "agents" / "agent-x" / "benchmarks" / "run-42").resolve())
    assert absolute == expected, absolute
    assert relative == expected, relative


def test_home_rejects_traversal_and_symlink_escape(tmp_path, stubs, fake_slurm_env):
    home_base = tmp_path / "homes"
    counter = {"n": 0}

    def run(clean_home: str):
        counter["n"] += 1
        wd, storage, env = _fake_env(
            tmp_path,
            stubs,
            fake_slurm_env,
            f"homebad{counter['n']}",
            job_id="bad",
            extra={
                "COMPUTEMCP_HOME_BASE": str(home_base),
                "COMPUTEMCP_JOB_KIND": "private",
                "COMPUTEMCP_CLIENT_ID": "agent-x",
                "COMPUTEMCP_CLEAN_HOME": clean_home,
            },
        )
        return _run_provision(env, wd, "submit", "bad")

    traversal = run("../escape")
    assert traversal.returncode == 2, (traversal.returncode, traversal.stderr)
    assert "'..'" in traversal.stderr or ".." in traversal.stderr, traversal.stderr

    outside = tmp_path / "outside"
    outside.mkdir()
    (home_base / "agents" / "agent-x").mkdir(parents=True)
    (home_base / "agents" / "agent-x" / "link").symlink_to(
        outside, target_is_directory=True
    )
    symlink = run("link")
    assert symlink.returncode == 2, (symlink.returncode, symlink.stderr)
    assert "symlink" in symlink.stderr, symlink.stderr

    # Rejections happen before any submission or container work.
    assert not [r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"]


def test_submit_applies_provision_env_bootstrap(tmp_path, stubs, fake_slurm_env):
    """The site hook runs on the login node and is carried into the settings."""
    marker = tmp_path / "login-hook-marker"
    wd, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "envboot",
        job_id="env",
        extra={"COMPUTEMCP_PROVISION_ENV": f"touch {marker}"},
    )
    result = _run_provision(env, wd, "submit", "env")
    assert result.returncode == 0, result.stderr
    assert marker.exists()
    settings = _job_dir(storage, "envboot", "env") / "srun-envboot.settings"
    assert settings.exists()
    assert "COMPUTEMCP_PROVISION_ENV" in settings.read_text()


# --- Portability and prerequisite regressions ------------------------------
#
# Bundle portability and prerequisite regressions: Python 3.8 compatibility of
# the embedded helpers, the missing Apptainer account on bare base images, the
# Apptainer prerequisite probe, the Slurm+Docker published-port bug, stale
# re-submit state, the digest pin, and the relay argv guard.


def test_embedded_container_python_is_python38_compatible():
    """The embedded Python helpers must parse with the 3.8 grammar.

    ``computemcp-container.sh`` embeds Python that runs on the node's
    ``python3``.  A 3.9-only call (``Path.is_relative_to``) previously slipped
    in, so every block is parsed with ``feature_version=(3, 8)``.
    """
    blocks = _embedded_python_blocks(CONTAINER)
    tags = {tag for tag, _ in blocks}
    assert {"PY", "CONFIGURE", "PYPORT", "PYDIGEST"} <= tags, tags
    for tag, code in blocks:
        ast.parse(
            code,
            filename=f"{CONTAINER.name}:{tag}",
            feature_version=(3, 8),
        )


def test_relay_cli_rejects_missing_arguments():
    """No argv or a partial mode must print usage, never an IndexError."""
    relay = BUNDLE_DIR / "computemcp-relay.py"
    noargs = subprocess.run(
        [sys.executable, str(relay)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert noargs.returncode != 0, noargs.stdout
    assert "usage:" in (noargs.stdout + noargs.stderr).lower(), noargs.stderr
    assert "Traceback" not in noargs.stderr, noargs.stderr

    partial = subprocess.run(
        [sys.executable, str(relay), "--check"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert partial.returncode != 0, partial.stdout
    assert "usage:" in (partial.stdout + partial.stderr).lower(), partial.stderr
    assert "Traceback" not in partial.stderr, partial.stderr


def test_relay_cli_help_prints_to_stdout_and_exits_zero():
    """-h/--help must print usage to stdout and succeed, not exit 1 on stderr."""
    relay = BUNDLE_DIR / "computemcp-relay.py"
    for flag in ("--help", "-h"):
        result = subprocess.run(
            [sys.executable, str(relay), flag],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, (flag, result.stdout, result.stderr)
        assert "computemcp-relay.py" in result.stdout, (flag, result.stdout)
        assert "--ready-file" in result.stdout, (flag, result.stdout)
        assert result.stderr == "", (flag, result.stderr)


def _apptainer_probe_env(
    tmp_path: Path,
    version: str,
    *,
    exec_rc: int = 0,
    starter: str | None = None,
    userns_probe: str | None = None,
) -> dict:
    """Write a stub ``apptainer`` for the prerequisite probe and build its env.

    ``exec_rc`` is the functional ``apptainer exec`` result, ``starter`` names a
    setuid helper to create beside the CLI, and ``userns_probe`` overrides the
    unprivileged-user-namespace check so a test never depends on the host's
    policy.  The probe timeout is kept short because every stub returns at once.
    """
    root = tmp_path / "appprobe"
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True)
    stub = bin_dir / "apptainer"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        'if [ "${1:-}" = --version ]; then\n'
        f"    printf 'apptainer version {version}\\n'\n"
        "    exit 0\n"
        "fi\n"
        'if [ "${1:-}" = exec ]; then exit '
        f"{exec_rc}\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    if starter:
        helper = bin_dir / starter
        helper.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        helper.chmod(0o4755)
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SYSTEM": "probe",
            "COMPUTEMCP_STORAGE_ROOT": str(root / "storage"),
            "COMPUTEMCP_SANDBOX_DIR": str(root / "sandbox"),
            "COMPUTEMCP_HOST_HOME": str(root / "home"),
            "COMPUTEMCP_CONTAINER_PORT": str(_free_port()),
            "COMPUTEMCP_APPTAINER_PROBE_TIMEOUT": "2",
        }
    )
    if userns_probe is not None:
        env["COMPUTEMCP_APPTAINER_USERNS_PROBE"] = userns_probe
    env["PATH"] = str(bin_dir) + os.pathsep + os.environ.get("PATH", "")
    return env


def test_apptainer_prerequisites_reject_legacy_version(tmp_path):
    """A legacy Singularity (major 0) fails with an actionable message."""
    env = _apptainer_probe_env(tmp_path, "0.9.9")
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, (result.returncode, result.stderr)
    assert "1.x or newer is required" in result.stderr, result.stderr
    assert "Singularity" in result.stderr, result.stderr


def test_apptainer_prerequisites_accept_modern_version(tmp_path):
    """Apptainer 1.x passes the probe and reaches the normal configure path."""
    env = _apptainer_probe_env(tmp_path, "1.3.3")
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    # No sandbox exists, so configure stops there; the prerequisite check did
    # not reject the version.
    assert "1.x or newer is required" not in result.stderr, result.stderr
    assert "Missing sandbox" in result.stderr, result.stderr


def test_apptainer_prerequisites_accept_setuid_starter_fallback(tmp_path):
    """A setuid install is accepted when the functional probe cannot run.

    Regression: the probe tested ``[ -u "$BIN" ]``, but a setuid Apptainer
    install puts the bit on ``starter-suid``.  On Ubuntu 24.04, where
    unprivileged user namespaces are restricted, that falsely rejected a valid
    install.  The fake ``starter-suid`` is setuid and the userns check is forced
    off, so this passes on a locked-down host.
    """
    env = _apptainer_probe_env(
        tmp_path,
        "1.3.3",
        exec_rc=1,
        starter="starter-suid",
        userns_probe="false",
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert "fakeroot is unavailable" not in result.stderr, result.stderr
    assert "Missing sandbox" in result.stderr, result.stderr


def test_apptainer_prerequisites_reject_without_fakeroot_capability(tmp_path):
    """No probe, no setuid starter and no userns rejects with the site policy.

    The userns check is forced off, so the rejection is independent of whether
    the test host allows unprivileged user namespaces.
    """
    env = _apptainer_probe_env(
        tmp_path, "1.3.3", exec_rc=1, userns_probe="false"
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, (result.returncode, result.stderr)
    assert "fakeroot is unavailable" in result.stderr, result.stderr
    assert "site policy" in result.stderr, result.stderr
    assert "starter-suid" in result.stderr, result.stderr
    assert "user namespaces" in result.stderr, result.stderr


def test_apptainer_prerequisites_reject_prepare_run_legacy_version(tmp_path):
    """prepare-run runs the prerequisite probe before any build or configure."""
    env = _apptainer_probe_env(tmp_path, "0.9.9")
    result = subprocess.run(
        ["bash", str(CONTAINER), "prepare-run"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, (result.returncode, result.stderr)
    assert "1.x or newer is required" in result.stderr, result.stderr
    assert "Missing sandbox" not in result.stderr, result.stderr


def test_apptainer_prerequisites_reject_prepare_run_without_fakeroot(tmp_path):
    """prepare-run fails closed when no fakeroot capability is available."""
    env = _apptainer_probe_env(
        tmp_path, "1.3.3", exec_rc=1, userns_probe="false"
    )
    result = subprocess.run(
        ["bash", str(CONTAINER), "prepare-run"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, (result.returncode, result.stderr)
    assert "fakeroot is unavailable" in result.stderr, result.stderr
    assert "Missing sandbox" not in result.stderr, result.stderr


def test_apptainer_prerequisites_probe_override_is_honored(tmp_path):
    """``COMPUTEMCP_APPTAINER_PROBE`` decides the functional probe for stubs."""
    env = _apptainer_probe_env(
        tmp_path, "1.3.3", exec_rc=1, userns_probe="false"
    )
    env["COMPUTEMCP_APPTAINER_PROBE"] = "true"
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert "fakeroot is unavailable" not in result.stderr, result.stderr
    assert "Missing sandbox" in result.stderr, result.stderr


def test_apptainer_configure_creates_missing_account(tmp_path):
    """A base image with only ``root`` gets a non-root account for the user.

    Some images (the NVIDIA CUDA bases) ship no ``ubuntu`` account.  Configure
    must create one with a free UID/GID instead of aborting.
    """
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    (sandbox / "etc/passwd").write_text("root:x:0:0:root:/root:/bin/bash\n")
    (sandbox / "etc/shadow").write_text("root:*:19000:0:99999:7:::\n")
    result, sandbox, host_home = _run_apptainer_configure(
        tmp_path, "agent", _free_port(), sandbox=sandbox
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    accounts = _passwd_account(sandbox)
    assert "agent" in accounts, accounts
    line = accounts["agent"]
    assert int(line[2]) >= 1000, line
    assert line[2] == line[3], line
    assert line[5] == "/home/agent", line
    assert line[6] == "/usr/local/bin/computemcp-agent-shell", line

    groups = {}
    for group_line in (sandbox / "etc/group").read_text().splitlines():
        fields = group_line.split(":")
        groups[fields[0]] = fields
    assert "agent" in groups, groups
    assert groups["agent"][2] == line[3], groups
    shadow = (sandbox / "etc/shadow").read_text()
    assert any(row.startswith("agent:") for row in shadow.splitlines()), shadow
    assert (host_home / ".ssh/authorized_keys").is_file()


@pytest.mark.parametrize("failure", ["python", "install"])
def test_apptainer_configure_propagates_failure_in_conditional_context(
    tmp_path, failure
):
    """A configure failure inside ``if !`` must return non-zero.

    Bash disables errexit for a function called in a conditional context, so
    the trailing success echo used to mask Python or authorized-key install
    failures.  Exercise the real functions in that exact calling context.
    """
    script = CONTAINER.read_text(encoding="utf-8")
    root = tmp_path / "apptainer"
    sandbox = _make_fake_sandbox(root)
    if failure == "python":
        (sandbox / "usr/bin/fakeroot").unlink()
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    apptainer_stub = bin_dir / "apptainer"
    apptainer_stub.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    apptainer_stub.chmod(0o755)
    host_home = root / "hosthome"
    if failure == "install":
        host_home.mkdir(parents=True, exist_ok=True)
        (host_home / ".ssh").write_text("not a directory\n", encoding="utf-8")
    code = (
        "set -euo pipefail\n"
        "umask 077\n"
        + _shell_function(script, "install_authorized_key")
        + _shell_function(script, "apptainer_configure")
        + f"SANDBOX={shlex.quote(str(sandbox))}\n"
        + f"SUDO_SHIM_TEMPLATE={shlex.quote(str(BUNDLE_DIR / 'computemcp-sudo.sh'))}\n"
        + "CONTAINER_PORT=2222\nSSH_USER=ubuntu\n"
        + f"HOST_HOME={shlex.quote(str(host_home))}\n"
        + "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAATEST fixture@test'\n"
        + "if ! apptainer_configure; then exit 42; fi\n"
        + "exit 0\n"
    )
    env = dict(os.environ)
    env["PATH"] = str(bin_dir) + os.pathsep + env.get("PATH", "")
    result = subprocess.run(
        ["bash", "-c", code],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert result.returncode == 42, (
        result.returncode,
        result.stdout,
        result.stderr,
    )
    assert "Configured sandbox" not in result.stderr, result.stderr
    if failure == "install":
        assert "cannot install authorized_keys" in result.stderr, result.stderr


def test_clean_image_digest_pin_mismatch_fails(tmp_path, stubs):
    """An operator-pinned digest aborts on a different clean base."""
    env, _sandbox, _host_home, _log = _apptainer_base_env(
        tmp_path, stubs, system="digest"
    )
    image = tmp_path / "clean-base.sif"
    image.write_bytes(b"immutable clean base\n")
    digest = hashlib.sha256(image.read_bytes()).hexdigest()
    job_state = tmp_path / "storage" / "digest" / "state" / "jobs" / "pin"
    job_env = dict(env)
    job_env.update(
        {
            "COMPUTEMCP_ROOT_MODE": "clean",
            "COMPUTEMCP_CLEAN_IMAGE": str(image),
            "COMPUTEMCP_STATE_DIR": str(job_state),
            "COMPUTEMCP_JOB_ID": "pin",
        }
    )

    wrong = dict(job_env)
    wrong["COMPUTEMCP_IMAGE_DIGEST"] = "sha256:" + "0" * 64
    rejected = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=wrong,
        cwd=tmp_path,
    )
    assert rejected.returncode != 0, (rejected.returncode, rejected.stderr)
    assert "digest mismatch" in rejected.stderr, rejected.stderr

    pinned = dict(job_env)
    pinned["COMPUTEMCP_IMAGE_DIGEST"] = "sha256:" + digest
    accepted = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=pinned,
        cwd=tmp_path,
    )
    assert accepted.returncode == 0, (accepted.returncode, accepted.stderr)
    assert (job_state / "image.digest").read_text().strip() == digest


def test_submit_clears_stale_runtime_state(tmp_path, stubs, fake_slurm_env):
    """A re-submit drops the previous allocation's readiness files."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "staleflow", job_id="stale"
    )
    jobdir = _job_dir(storage, "staleflow", "stale")
    jobdir.mkdir(parents=True, exist_ok=True)
    stale = {
        "ready": "dead-node\n",
        "container.port": "23456\n",
        "container.endpoint": "127.0.0.1:23456\n",
        "cancelled": "cancelled\n",
        "ready.ABC123": "dead-node\n",
        "data-plan.json": '{"plan_digest":"old"}\n',
        "data-plan.json.tmp.1234": '{"plan_digest":"partial"}\n',
        "result.json": '{"state":"failed","exit_code":2}\n',
        "result.json.tmp.5678": '{"state":"partial"}\n',
        "unrelated-keep.txt": "keep\n",
    }
    for name, value in stale.items():
        (jobdir / name).write_text(value, encoding="utf-8")

    result = _run_provision(env, workdir, "submit", "stale")
    assert result.returncode == 0, (result.returncode, result.stderr)
    for name in stale:
        if name == "unrelated-keep.txt":
            assert (jobdir / name).read_text(encoding="utf-8") == "keep\n"
        else:
            assert not (jobdir / name).exists(), name


def test_direct_submit_reexports_selected_host_home(tmp_path, stubs):
    """Direct submit passes the selected (not inherited stale) home to container.sh."""
    workdir = tmp_path / "directhome"
    workdir.mkdir()
    storage = workdir / "storage"
    bundle = workdir / "bundle"
    bundle.mkdir()
    shutil.copy2(PROVISION, bundle / "computemcp-provision.sh")
    log = workdir / "container-home.log"
    container = bundle / "computemcp-container.sh"
    container.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s|%s\\n' \"${{1:-}}\" \"${{COMPUTEMCP_HOST_HOME:-}}\" >> {log}\n"
        "case \"${1:-}\" in\n"
        "  build|configure) exit 0 ;;\n"
        "  start)\n"
        "    printf '127.0.0.1:%s\\n' \"$COMPUTEMCP_CONTAINER_PORT\" > \"$COMPUTEMCP_STATE_DIR/container.endpoint\"\n"
        "    printf '%s\\n' \"$COMPUTEMCP_CONTAINER_PORT\" > \"$COMPUTEMCP_STATE_DIR/container.port\"\n"
        "    exit 0 ;;\n"
        "  *) exit 0 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    container.chmod(0o755)
    port = _free_port()
    env = _base_env("directhome", storage, port)
    env["PATH"] = stubs.direct.shell_path
    env["COMPUTEMCP_JOB_KIND"] = "private"
    env["COMPUTEMCP_CLIENT_ID"] = "alice"
    stale_home = workdir / "inherited-stale-home"
    env["COMPUTEMCP_HOST_HOME"] = str(stale_home)

    result = subprocess.run(
        ["bash", str(bundle / "computemcp-provision.sh"), "submit", "dhome"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=workdir,
    )
    assert result.returncode == 0, (result.returncode, result.stderr)
    expected = (storage / "directhome" / "home" / "agents" / "alice").resolve()
    lines = log.read_text(encoding="utf-8").splitlines()
    assert lines, result.stderr
    for line in lines:
        action, seen = line.split("|", 1)
        assert seen == str(expected), (action, seen, expected)
        assert seen != str(stale_home)
    assert f"ENDPOINT 127.0.0.1:{port}" in result.stdout, result.stdout


def _spawn_relay(relay_script: Path, args: list[str], cwd: Path):
    env = dict(os.environ)
    env["COMPUTEMCP_CONTAINER_PORT"] = "2222"
    env["COMPUTEMCP_CPU_BIND"] = "none"
    return subprocess.Popen(
        ["python3", str(relay_script), *args],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        env=env,
        cwd=cwd,
    )


def _wait_file(path: Path, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return True
        time.sleep(0.05)
    return False


def _kill_proc(proc) -> None:
    if proc.poll() is None:
        with contextlib.suppress(OSError):
            proc.terminate()
        with contextlib.suppress(Exception):
            proc.wait(timeout=5)
    if proc.poll() is None:
        with contextlib.suppress(OSError):
            proc.kill()


def test_submit_stops_stale_relay_and_removes_endpoint_files(
    tmp_path, stubs, fake_slurm_env
):
    """A re-submit stops the old relay and removes its PID/ready/port/tunnel state."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "staleflow", job_id="stale"
    )
    jobdir = _job_dir(storage, "staleflow", "stale")
    jobdir.mkdir(parents=True, exist_ok=True)
    ready = jobdir / "relay.ready"
    proc = _spawn_relay(
        BUNDLE_DIR / "computemcp-relay.py",
        [
            "--job-id", "stale",
            "--ready-file", str(ready),
            "0", "4242", "fake-node",
        ],
        workdir,
    )
    try:
        assert _wait_file(ready), "relay did not start"
        (jobdir / "relay.pid").write_text(f"{proc.pid}\n", encoding="utf-8")
        (jobdir / "relay.port").write_text("33333\n", encoding="utf-8")
        (jobdir / "tunnel-job").write_text(
            "default 4242 fake-node 33333 2222\n", encoding="utf-8"
        )
        stale = {
            "ready": "dead-node\n",
            "container.port": "23456\n",
            "container.endpoint": "127.0.0.1:23456\n",
            "ready.ABC123": "dead-node\n",
            "cancelled": "cancelled\n",
        }
        for name, value in stale.items():
            (jobdir / name).write_text(value, encoding="utf-8")

        result = _run_provision(env, workdir, "submit", "stale")
        assert result.returncode == 0, (result.returncode, result.stderr)
        proc.wait(timeout=5)
        for name in list(stale) + [
            "relay.pid", "relay.ready", "relay.port", "tunnel-job"
        ]:
            assert not (jobdir / name).exists(), name
    finally:
        _kill_proc(proc)


def test_detach_does_not_kill_recycled_pid_of_other_job_relay(
    tmp_path, stubs, fake_slurm_env
):
    """Ownership checks keep relay_running/stop_relay from killing another job's relay."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "relayown", job_id="own"
    )
    jobdir = _job_dir(storage, "relayown", "own")
    other_dir = _job_dir(storage, "relayown", "other")
    other_dir.mkdir(parents=True, exist_ok=True)
    other_ready = other_dir / "relay.ready"
    proc = _spawn_relay(
        BUNDLE_DIR / "computemcp-relay.py",
        [
            "--job-id", "other",
            "--cluster", fake_slurm_env.cluster,
            "--ready-file", str(other_ready),
            "0", "9999", "other-node",
        ],
        workdir,
    )
    try:
        assert _wait_file(other_ready), "other relay did not start"
        submit = _run_provision(env, workdir, "submit", "own")
        assert submit.returncode == 0, submit.stderr
        # Recycled PID: own relay.pid now names the other job's live relay.
        (jobdir / "relay.pid").write_text(f"{proc.pid}\n", encoding="utf-8")
        (jobdir / "relay.ready").write_text("0 1\n", encoding="utf-8")
        detach = _run_provision(env, workdir, "detach", "own")
        assert detach.returncode == 0, detach.stderr
        time.sleep(0.3)
        assert proc.poll() is None, "detach killed another job's relay"
        assert not (jobdir / "relay.pid").exists()
        assert not (jobdir / "relay.ready").exists()
    finally:
        _kill_proc(proc)


def test_observe_and_attach_ignore_stale_ready_while_job_is_requeued(
    tmp_path, stubs, fake_slurm_env
):
    """Stale old-attempt ready/port is not reported or attached while requeued."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "requeuestale", job_id="rq"
    )
    jobdir = _job_dir(storage, "requeuestale", "rq")
    assert _run_provision(env, workdir, "submit", "rq").returncode == 0
    slurm_id = (jobdir / "jobid").read_text().strip()
    (jobdir / "ready").write_text("dead-node\n", encoding="utf-8")
    (jobdir / "container.port").write_text("23456\n", encoding="utf-8")
    (jobdir / "container.endpoint").write_text(
        "127.0.0.1:23456\n", encoding="utf-8"
    )
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["state"] = "REQUEUED"
    fake_slurm_env.queue_path.write_text(json.dumps(queue), encoding="utf-8")

    observed = _run_provision(env, workdir, "observe", "rq")
    assert observed.returncode == 0, observed.stderr
    assert "STATE starting" in observed.stdout, observed.stdout
    assert "NODE " not in observed.stdout, observed.stdout
    assert "CONTAINER_PORT " not in observed.stdout, observed.stdout

    attach_env = dict(env)
    attach_env["COMPUTEMCP_WAIT_SECONDS"] = "1"
    attached = _run_provision(attach_env, workdir, "attach", "rq")
    assert attached.returncode != 0, attached.stdout
    assert "timed out" in (attached.stdout + attached.stderr).lower(), (
        attached.stdout,
        attached.stderr,
    )
    assert not (jobdir / "relay.ready").exists()


def test_observe_and_attach_agree_on_non_terminal_states(
    tmp_path, stubs, fake_slurm_env
):
    """SUSPENDED/COMPLETING/STOPPED are non-terminal in observe AND attach.

    Regression: observe mapped them to ``starting`` while attach aborted with
    "terminal", so the two stages disagreed about the same allocation.
    """
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "agreeflow", job_id="agree"
    )
    jobdir = _job_dir(storage, "agreeflow", "agree")
    submit = _run_provision(env, workdir, "submit", "agree")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()

    attach_env = dict(env)
    attach_env["COMPUTEMCP_WAIT_SECONDS"] = "1"
    for native in ("SUSPENDED", "COMPLETING", "STOPPED"):
        queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
        queue["jobs"][slurm_id]["state"] = native
        fake_slurm_env.queue_path.write_text(json.dumps(queue), encoding="utf-8")

        observed = _run_provision(env, workdir, "observe", "agree")
        assert observed.returncode == 0, observed.stderr
        assert "STATE starting" in observed.stdout, (native, observed.stdout)

        attached = _run_provision(attach_env, workdir, "attach", "agree")
        assert attached.returncode != 0, (native, attached.stderr)
        combined = (attached.stdout + attached.stderr).lower()
        assert "timed out" in combined, (native, combined)
        assert "is terminal" not in combined, (native, combined)


def test_slurm_docker_port_zero_uses_published_host_port(tmp_path, stubs):
    """Slurm+Docker: port 0 resolves to the concrete published host port.

    Restriction: the request is 0 ("ephemeral"), so the readiness check and the
    relay must dial the host port Docker published, never 0 and never the
    in-container 2222.
    """
    published = _free_port()
    forward = _free_port()
    workdir = tmp_path / "portzero"
    workdir.mkdir()
    storage = workdir / "storage"
    state_dir = storage / "portzero" / "state" / "jobs" / "default"

    env = _base_env("portzero", storage, 0)
    env["COMPUTEMCP_CONTAINER_PORT"] = "0"
    env["COMPUTEMCP_FORWARD_PORT"] = str(forward)
    env["DOCKER_STUB_PUBLISHED_PORT"] = str(published)
    env["SLURM_STUB_LOG"] = str(workdir / "slurm.log")
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["SLURM_JOB_OUT"] = str(workdir / "slurm-job.out")
    env["SLURM_JOBID_FILE"] = str(state_dir / "jobid")
    env["PATH"] = stubs.slurm.shell_path

    result = _run_provision(env, workdir, "provision")
    job_pid_file = Path(env["SLURM_JOB_OUT"] + ".pid")

    def teardown():
        if job_pid_file.exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(job_pid_file.read_text().strip()), 15)
        _cleanup()

    try:
        assert result.returncode == 0, (
            f"provision exited {result.returncode}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
        assert (state_dir / "container.port").read_text().strip() == str(
            published
        )
        endpoint_line = next(
            line for line in result.stdout.splitlines()
            if line.strip().startswith("ENDPOINT")
        )
        assert endpoint_line.strip() == f"ENDPOINT 127.0.0.1:{forward}"
        slurm_log = (workdir / "slurm.log").read_text()
        assert f"--connect {published}" in slurm_log, slurm_log
        assert "--connect 0" not in slurm_log, slurm_log
        assert "--connect 2222" not in slurm_log, slurm_log
    finally:
        teardown()


# --- Fixed typed helper compatibility ---------------------------------------
#
# The typed helper is additive: the legacy shell helper and its stage names
# above stay untouched.  These checks pin the fixed-path/fixed-argv contract
# and Python 3.8 compatibility of the new entry point.


def test_slurm_ops_helper_is_python38_compatible_and_fixed_interface():
    ops = BUNDLE_DIR / "computemcp-slurm-ops.py"
    assert ops.is_file()
    ast.parse(
        ops.read_text(encoding="utf-8"),
        filename=ops.name,
        feature_version=(3, 8),
    )
    for legacy in (
        "computemcp-provision.sh",
        "computemcp-container.sh",
        "computemcp-job.sh",
        "computemcp-relay.py",
        "computemcp-mux.py",
    ):
        assert (BUNDLE_DIR / legacy).is_file(), legacy

    version = subprocess.run(
        [sys.executable, str(ops), "--version"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert version.returncode == 0, version.stderr
    assert "computemcp-slurm-ops protocol 1" in version.stdout

    caps = subprocess.run(
        [sys.executable, str(ops), "--capabilities"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert caps.returncode == 0, caps.stderr
    payload = json.loads(caps.stdout)
    assert payload["protocol_version"] == 1
    assert payload["operations"] == [
        "INSPECT",
        "TEST_ONLY",
        "SUBMIT",
        "OBSERVE",
        "CANCEL",
        "ATTACH",
        "DETACH",
        "DATA_PROBE",
        "DATA_ACTIVATE",
        "DATA_CREATE_SOURCE",
    ]
    assert "EXEC" not in payload["operations"]

    helped = subprocess.run(
        [sys.executable, str(ops), "--help"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert helped.returncode == 0, helped.stderr
    assert "INSPECT" in helped.stdout
    assert "TEST_ONLY" in helped.stdout


def test_slurm_ops_helper_has_no_generic_action_or_exec_path(tmp_path):
    ops = BUNDLE_DIR / "computemcp-slurm-ops.py"
    marker = tmp_path / "touched"
    # Arbitrary positional actions/commands are rejected by argparse and never
    # executed; legacy-style "submit" is not a helper argument.
    for argv in (
        ["submit"],
        ["provision"],
        ["/bin/sh", "-c", f"touch {marker}"],
    ):
        result = subprocess.run(
            [sys.executable, str(ops), *argv],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 2, (argv, result.returncode, result.stderr)
        assert "Traceback" not in result.stderr
    assert not marker.exists()

    # A non-JSON (old/unknown) frame returns an explicit unsupported JSON
    # result with zero scheduler execution instead of running anything.
    tool_dir = tmp_path / "empty-tools"
    tool_dir.mkdir()
    env = {
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tool_dir),
        "PATH": "/usr/bin:/bin",
        "LANG": "C",
    }
    result = subprocess.run(
        [sys.executable, str(ops)],
        input=b"submit\n",
        capture_output=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert b"Traceback" not in result.stderr
    payload = json.loads(result.stdout.decode("utf-8"))
    assert payload["status"] == "unsupported"
    assert payload["code"] == "unsupported_frame"
    assert payload["remote_cost"] == 0
    assert list(tool_dir.iterdir()) == []


def test_login_hook_supplies_tools_before_detection_attach_and_shell_once(
    tmp_path, stubs, fake_slurm_env, housekeeping
):
    """Login hook must run before tool detection and for attach/shell exactly once."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "hooktools", job_id="ht"
    )
    jobdir = _job_dir(storage, "hooktools", "ht")
    bridged = _bridged_fake_bin(tmp_path, stubs, fake_slurm_env)
    marker = tmp_path / "hook-lines"
    container_port = _free_port()
    env["COMPUTEMCP_CONTAINER_PORT"] = str(container_port)
    env["PATH"] = stubs.direct.shell_path
    env["COMPUTEMCP_PROVISION_ENV"] = (
        f"export PATH='{bridged}':$PATH\n"
        f"echo applied >> {marker}"
    )

    submit = _run_provision(env, workdir, "submit", "ht")
    assert submit.returncode == 0, submit.stderr
    assert "JOB_ID ht" in submit.stdout
    # The hook ran before HAVE_SLURM/prerequisite detection and only once.
    assert marker.read_text().splitlines() == ["applied"]
    assert (jobdir / "cluster").read_text().strip() == "testcluster"
    slurm_id = (jobdir / "jobid").read_text().strip()
    assert fake_slurm_env.run("slurmctl", "start-job", slurm_id).returncode == 0
    (jobdir / "ready").write_text("fake-node\n", encoding="utf-8")
    (jobdir / "container.port").write_text(
        str(container_port) + "\n", encoding="utf-8"
    )
    housekeeping.start_banner(container_port)
    assert _wait_port(container_port, timeout=10)

    attach = _run_provision(env, workdir, "attach", "ht")
    try:
        assert attach.returncode == 0, (attach.returncode, attach.stderr)
        endpoint_line = next(
            line
            for line in attach.stdout.splitlines()
            if line.strip().startswith("ENDPOINT")
        )
        port = int(endpoint_line.split()[1].rsplit(":", 1)[1])
        assert _wait_port(port, timeout=15)
        relay_pid = int((jobdir / "relay.ready").read_text().split()[0])
        assert "--clusters=testcluster" in (
            workdir / "slurm.log"
        ).read_text(encoding="utf-8", errors="replace")
        # Attach invoked the login hook exactly once for this helper process.
        assert marker.read_text().splitlines() == ["applied", "applied"]
    finally:
        _run_provision(env, workdir, "detach", "ht")
        if (jobdir / "relay.ready").exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(
                    int((jobdir / "relay.ready").read_text().split()[0]), 15
                )

    # Shell action also applies the login hook before locating srun.
    shell_log = tmp_path / "shell-srun.log"
    shell_bin = tmp_path / "shell-bin"
    shell_bin.mkdir()
    _write_stub(
        shell_bin / "srun",
        "#!/usr/bin/env bash\n"
        f"printf 'srun %s\\n' \"$*\" >> '{shell_log}'\n"
        "exit 0\n",
    )
    shell_env = dict(env)
    shell_env["COMPUTEMCP_PROVISION_ENV"] = (
        f"export PATH='{shell_bin}:{bridged}':$PATH\n"
        f"echo applied >> {marker}"
    )
    shell_env["PATH"] = stubs.direct.shell_path
    shell = _run_provision(shell_env, workdir, "shell", "ht")
    assert shell.returncode == 0, (shell.returncode, shell.stderr)
    # Shell invoked the login hook exactly once for this helper process too
    # (submit + attach + detach + shell = four processes, one hook each).
    assert marker.read_text().splitlines() == [
        "applied",
        "applied",
        "applied",
        "applied",
    ]
    text = shell_log.read_text(encoding="utf-8")
    assert "--clusters=testcluster" in text, text
    assert "--pty" in text, text


def test_attach_relay_srun_uses_federation_cluster(
    tmp_path, stubs, fake_slurm_env, housekeeping
):
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "fedrelay", job_id="fr"
    )
    jobdir = _job_dir(storage, "fedrelay", "fr")
    bridged = _bridged_fake_bin(tmp_path, stubs, fake_slurm_env)
    env["PATH"] = str(bridged) + os.pathsep + stubs.direct.shell_path
    container_port = _free_port()
    env["COMPUTEMCP_CONTAINER_PORT"] = str(container_port)
    submit = _run_provision(env, workdir, "submit", "fr")
    assert submit.returncode == 0, submit.stderr
    assert (jobdir / "cluster").read_text().strip() == "testcluster"
    slurm_id = (jobdir / "jobid").read_text().strip()
    assert fake_slurm_env.run("slurmctl", "start-job", slurm_id).returncode == 0
    (jobdir / "ready").write_text("fake-node\n", encoding="utf-8")
    (jobdir / "container.port").write_text(
        str(container_port) + "\n", encoding="utf-8"
    )
    housekeeping.start_banner(container_port)
    assert _wait_port(container_port, timeout=10)

    attach = _run_provision(env, workdir, "attach", "fr")
    try:
        assert attach.returncode == 0, (attach.returncode, attach.stderr)
        endpoint_line = next(
            line
            for line in attach.stdout.splitlines()
            if line.strip().startswith("ENDPOINT")
        )
        port = int(endpoint_line.split()[1].rsplit(":", 1)[1])
        assert _wait_port(port, timeout=15)
        log = (workdir / "slurm.log").read_text(
            encoding="utf-8", errors="replace"
        )
        assert "--clusters=testcluster" in log, log
        assert "--connect" in log, log
    finally:
        _run_provision(env, workdir, "detach", "fr")
        if (jobdir / "relay.ready").exists():
            with contextlib.suppress(OSError, ValueError):
                os.kill(
                    int((jobdir / "relay.ready").read_text().split()[0]), 15
                )


def test_legacy_state_query_failure_is_unavailable_not_terminal(
    tmp_path, stubs, fake_slurm_env
):
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "statefail", job_id="sf"
    )
    submit = _run_provision(env, workdir, "submit", "sf")
    assert submit.returncode == 0, submit.stderr

    # A transient squeue/controller failure must not look like a purged job.
    _write_stub(
        fake_slurm_env.bin_dir / "squeue",
        "#!/usr/bin/env bash\n"
        "echo 'slurm_load_jobs error: Socket timed out' >&2\n"
        "exit 1\n",
    )
    observed = _run_provision(env, workdir, "observe", "sf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE unavailable" in observed.stdout, observed.stdout
    assert "STATE terminal" not in observed.stdout, observed.stdout
    attach_env = dict(env)
    attach_env["COMPUTEMCP_WAIT_SECONDS"] = "2"
    attach = _run_provision(attach_env, workdir, "attach", "sf")
    assert attach.returncode != 0, attach.stdout
    combined = (attach.stdout + attach.stderr).lower()
    assert "unavailable" in combined, combined
    assert "is terminal" not in combined, combined

    # squeue succeeds without an active row, but accounting is down: still
    # unavailable, never terminal.
    _write_stub(
        fake_slurm_env.bin_dir / "squeue",
        "#!/usr/bin/env bash\nexit 0\n",
    )
    _write_stub(
        fake_slurm_env.bin_dir / "sacct",
        "#!/usr/bin/env bash\n"
        "echo 'sacct: error: Slurm accounting storage is down' >&2\n"
        "exit 1\n",
    )
    observed = _run_provision(env, workdir, "observe", "sf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE unavailable" in observed.stdout, observed.stdout
    assert "STATE terminal" not in observed.stdout, observed.stdout

    # Both queries succeed with no row: proven absence -> terminal.
    _write_stub(
        fake_slurm_env.bin_dir / "sacct",
        "#!/usr/bin/env bash\nexit 0\n",
    )
    observed = _run_provision(env, workdir, "observe", "sf")
    assert observed.returncode == 0, observed.stderr
    assert "STATE terminal" in observed.stdout, observed.stdout


@pytest.mark.parametrize(
    "native",
    [
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "SIGNALING",
        "STAGE_OUT",
        "RESV_DEL_HOLD",
        "CANCELLING",
        "POWER_UP_NODE",
        "SOME_FUTURE_STATE",
    ],
)
def test_requeue_and_unknown_states_stay_nonterminal(
    tmp_path, stubs, fake_slurm_env, native
):
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, f"req{native.lower()}", job_id="rq"
    )
    jobdir = _job_dir(storage, f"req{native.lower()}", "rq")
    submit = _run_provision(env, workdir, "submit", "rq")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["state"] = native
    fake_slurm_env.queue_path.write_text(json.dumps(queue), encoding="utf-8")

    observed = _run_provision(env, workdir, "observe", "rq")
    assert observed.returncode == 0, observed.stderr
    assert "STATE starting" in observed.stdout, (native, observed.stdout)
    assert "STATE terminal" not in observed.stdout, (native, observed.stdout)


def test_hidden_partition_job_cancel_and_provision_reuse(
    tmp_path, stubs, fake_slurm_env
):
    """A job hidden from default squeue --user is still active and tracked."""
    import getpass

    fake_slurm_env.add_partition(
        "hidden", nodes=[{"name": "n1"}], hidden=True
    )
    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "hiddenpart",
        job_id="hp",
        extra={
            "FAKE_SLURM_PARTITION": "hidden",
            "COMPUTEMCP_WAIT_SECONDS": "1",
        },
    )
    jobdir = _job_dir(storage, "hiddenpart", "hp")
    submit = _run_provision(env, workdir, "submit", "hp")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    assert fake_slurm_env.run(
        "slurmctl", "start-job", slurm_id
    ).returncode == 0

    default_view = fake_slurm_env.run(
        "squeue",
        "--noheader",
        "--user",
        getpass.getuser(),
        "--format",
        "%i|%T",
    )
    assert default_view.returncode == 0, default_view.stderr
    assert slurm_id not in default_view.stdout

    sbatch_before = len(
        [r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"]
    )
    reuse = _raw_run_provision(env, workdir, "provision", "hp")
    assert reuse.returncode == 2, reuse.stdout + reuse.stderr
    assert "Usage:" in reuse.stderr
    assert (
        len([r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"])
        == sbatch_before
    )

    cancel = _run_provision(env, workdir, "cancel", "hp")
    assert cancel.returncode == 0, cancel.stderr
    scancel = [
        r for r in _fake_records(fake_slurm_env) if r["command"] == "scancel"
    ]
    assert len(scancel) == 1, scancel
    assert scancel[0].get("cancelled") == [int(slurm_id)]


def test_hidden_partition_recovery_finds_job_by_name(
    tmp_path, stubs, fake_slurm_env
):
    """Lost-id recovery sees a matching job in a hidden partition."""
    import getpass

    fake_slurm_env.add_partition(
        "hidden", nodes=[{"name": "n1"}], hidden=True
    )
    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "hiddenrecover",
        job_id="hr",
        extra={"FAKE_SLURM_PARTITION": "hidden"},
    )
    jobdir = _job_dir(storage, "hiddenrecover", "hr")
    submit = _run_provision(env, workdir, "submit", "hr")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    assert fake_slurm_env.run(
        "slurmctl", "start-job", slurm_id
    ).returncode == 0

    default_view = fake_slurm_env.run(
        "squeue",
        "--noheader",
        "--user",
        getpass.getuser(),
        "--format",
        "%i|%j",
    )
    assert default_view.returncode == 0, default_view.stderr
    assert slurm_id not in default_view.stdout

    # Give accounting only a non-matching row so base without --all cannot
    # recover the hidden-partition job through the fallback.
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": "999999",
                "State": "COMPLETED",
                "Cluster": fake_slurm_env.cluster,
                "User": getpass.getuser(),
                "JobName": "computemcp-unrelated",
            }
        ]
    )
    (jobdir / "jobid").unlink()
    before = len(_fake_records(fake_slurm_env))
    observed = _run_provision(env, workdir, "observe", "hr")
    assert observed.returncode == 0, observed.stderr
    assert f"SLURM_JOB_ID {slurm_id}" in observed.stdout, observed.stdout
    assert "STATE starting" in observed.stdout, observed.stdout
    assert (jobdir / "jobid").read_text().strip() == slurm_id
    recovery_queries = [
        r for r in _fake_records(fake_slurm_env)[before:]
        if r["command"] == "squeue" and "--jobs" not in r["argv"]
    ]
    assert any("--all" in r["argv"] for r in recovery_queries), recovery_queries


def test_hidden_state_job_is_not_treated_absent(
    tmp_path, stubs, fake_slurm_env
):
    """A configured hidden active state remains visible by tracked job id."""
    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "hiddenstate",
        job_id="hs",
        extra={"COMPUTEMCP_WAIT_SECONDS": "1"},
    )
    jobdir = _job_dir(storage, "hiddenstate", "hs")
    submit = _run_provision(env, workdir, "submit", "hs")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    fake_slurm_env.configure(squeue_hidden_states=["SUSPENDED"])
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["state"] = "SUSPENDED"
    fake_slurm_env.queue_path.write_text(json.dumps(queue), encoding="utf-8")
    default_view = fake_slurm_env.run(
        "squeue", "--noheader", "--format", "%i|%T"
    )
    assert slurm_id not in default_view.stdout

    observed = _run_provision(env, workdir, "observe", "hs")
    assert observed.returncode == 0, observed.stderr
    assert "STATE starting" in observed.stdout, observed.stdout

    sbatch_before = len(
        [r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"]
    )
    reuse = _raw_run_provision(env, workdir, "provision", "hs")
    assert reuse.returncode == 2, reuse.stdout + reuse.stderr
    assert "Usage:" in reuse.stderr
    assert (
        len([r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"])
        == sbatch_before
    )

    cancel = _run_provision(env, workdir, "cancel", "hs")
    assert cancel.returncode == 0, cancel.stderr
    scancel = [
        r for r in _fake_records(fake_slurm_env) if r["command"] == "scancel"
    ]
    assert len(scancel) == 1, scancel
    assert scancel[0].get("cancelled") == [int(slurm_id)]


def test_accounting_keeps_active_job_when_squeue_omits_row(
    tmp_path, stubs, fake_slurm_env
):
    """Before treating a tracked id as absent, consult sacct for active work."""
    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "acctactive",
        job_id="aa",
        extra={"COMPUTEMCP_WAIT_SECONDS": "1"},
    )
    jobdir = _job_dir(storage, "acctactive", "aa")
    submit = _run_provision(env, workdir, "submit", "aa")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    assert fake_slurm_env.run(
        "slurmctl", "start-job", slurm_id
    ).returncode == 0
    fake_slurm_env.set_command_behavior(
        "squeue", mode="raw", stdout="", stderr="", exit_code=0
    )
    sbatch_before = len(
        [r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"]
    )
    reuse = _raw_run_provision(env, workdir, "provision", "aa")
    assert reuse.returncode == 2, reuse.stdout + reuse.stderr
    assert "Usage:" in reuse.stderr
    assert (
        len([r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"])
        == sbatch_before
    )
    cancel = _run_provision(env, workdir, "cancel", "aa")
    assert cancel.returncode == 0, cancel.stderr
    scancel = [
        r for r in _fake_records(fake_slurm_env) if r["command"] == "scancel"
    ]
    assert scancel == []


def test_cluster_recovered_after_startup_scopes_later_state_queries(
    tmp_path, stubs, fake_slurm_env
):
    """A cluster recovered by ensure_jobid is used by the next squeue query."""
    import getpass

    fake_slurm_env.add_partition(
        "hidden", nodes=[{"name": "n1"}], hidden=True
    )
    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "clusterchg",
        job_id="cc",
        extra={
            "FAKE_SLURM_CLUSTER": "sitecluster",
            "FAKE_SLURM_PARTITION": "hidden",
        },
    )
    jobdir = _job_dir(storage, "clusterchg", "cc")
    submit = _run_provision(env, workdir, "submit", "cc")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("cc")
    assert (jobdir / "cluster").read_text().strip() == "sitecluster"
    # Simulate losing both id and cluster: recovery gets the cluster from
    # sacct when the active-view squeue query has no matching row.
    fake_slurm_env.set_command_sequence(
        "squeue",
        [
            {"mode": "raw", "stdout": "", "stderr": "", "exit_code": 0},
            {"mode": "ok"},
        ],
    )
    (jobdir / "jobid").unlink()
    (jobdir / "cluster").unlink()
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": slurm_id,
                "State": "RUNNING",
                "JobName": expected_name,
                "Cluster": "sitecluster",
                "User": getpass.getuser(),
            }
        ]
    )
    before = len(_fake_records(fake_slurm_env))
    cancel = _run_provision(env, workdir, "cancel", "cc")
    assert cancel.returncode == 0, cancel.stderr
    assert "Recovered Slurm job" in cancel.stderr, cancel.stderr
    assert (jobdir / "cluster").read_text().strip() == "sitecluster"
    new_records = _fake_records(fake_slurm_env)[before:]
    state_queries = [
        r for r in new_records
        if r["command"] == "squeue"
        and "--jobs" in r["argv"]
    ]
    assert any(
        "--clusters=sitecluster" in r["argv"] for r in state_queries
    ), state_queries
    scancel = [r for r in new_records if r["command"] == "scancel"]
    assert len(scancel) == 1, scancel
    assert "--clusters=sitecluster" in scancel[0]["argv"]


def test_provision_and_status_fail_closed_on_state_and_recovery_queries(
    tmp_path, stubs, fake_slurm_env
):
    """Provision refuses duplicates and status reports unavailable on RC2."""
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, "queryrefusal", job_id="qr"
    )
    jobdir = _job_dir(storage, "queryrefusal", "qr")
    submit = _run_provision(env, workdir, "submit", "qr")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    sbatch_before = len(
        [r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"]
    )

    # Known tracked id with an active-state query outage: refuse, never submit.
    _write_stub(
        fake_slurm_env.bin_dir / "squeue",
        "#!/usr/bin/env bash\n"
        "echo 'slurm_load_jobs error: Socket timed out' >&2\n"
        "exit 1\n",
    )
    refused_state = _raw_run_provision(env, workdir, "provision", "qr")
    assert refused_state.returncode == 2, refused_state.stdout
    assert "Usage:" in refused_state.stderr
    assert (
        len([r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"])
        == sbatch_before
    )
    status = _run_provision(env, workdir, "status", "qr")
    assert status.returncode == 0, status.stderr
    assert "state: unavailable" in status.stdout, status.stdout

    # Lost id with a recovery query outage: also refuse and report unavailable.
    (jobdir / "jobid").unlink()
    refused_recovery = _raw_run_provision(env, workdir, "provision", "qr")
    assert refused_recovery.returncode == 2, refused_recovery.stdout
    assert "Usage:" in refused_recovery.stderr
    assert (
        len([r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"])
        == sbatch_before
    )
    status = _run_provision(env, workdir, "status", "qr")
    assert status.returncode == 0, status.stderr
    assert "state: unavailable" in status.stdout, status.stdout

    # squeue succeeds empty but accounting is down: still fail closed (RC2).
    (jobdir / "jobid").write_text(slurm_id + "\n", encoding="utf-8")
    _write_stub(
        fake_slurm_env.bin_dir / "squeue",
        "#!/usr/bin/env bash\nexit 0\n",
    )
    _write_stub(
        fake_slurm_env.bin_dir / "sacct",
        "#!/usr/bin/env bash\n"
        "echo 'sacct: error: Slurm accounting storage is down' >&2\n"
        "exit 1\n",
    )
    refused_accounting = _raw_run_provision(env, workdir, "provision", "qr")
    assert refused_accounting.returncode == 2, refused_accounting.stdout
    assert "Usage:" in refused_accounting.stderr
    assert (
        len([r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"])
        == sbatch_before
    )
    status = _run_provision(env, workdir, "status", "qr")
    assert status.returncode == 0, status.stderr
    assert "state: unavailable" in status.stdout, status.stdout


def test_batch_job_keeps_sane_path_and_recovers_home_under_minimal_export(
    tmp_path, stubs, housekeeping
):
    """job.sh appends system dirs and recovers HOME when --export strips them."""
    import pwd

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    state = tmp_path / "state"
    state.mkdir()
    container_log = tmp_path / "container-env.log"
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf 'PATH=%s\\nHOME=%s\\n' \"${{PATH:-}}\" \"${{HOME:-}}\" > '{container_log}'\n",
    )
    port = _free_port()
    housekeeping.start_banner(port)
    assert _wait_port(port, timeout=10)
    settings = tmp_path / "srun-striptest.settings"
    settings.write_text(
        "\n".join(
            (
                "# computeMCP per-job settings for job default (slurm 77)",
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
                f"export COMPUTEMCP_CONTAINER_PORT={port}",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=10",
            )
        )
        + "\n",
        encoding="utf-8",
    )
    env = {
        "SLURM_JOB_ID": "77",
        "PATH": "/nonexistent",
        # HOME deliberately absent, mirroring a restrictive --export policy.
    }
    proc = subprocess.Popen(
        ["/bin/bash", str(JOB), str(settings)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=tmp_path,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if (state / "ready").exists() and container_log.exists():
                break
            if proc.poll() is not None:
                break
            time.sleep(0.05)
        assert (state / "ready").exists(), (
            proc.poll(),
            proc.stderr.read(2000) if proc.poll() is not None else "",
        )
        result = container_log.read_text(encoding="utf-8")
        path_line = result.splitlines()[0]
        home_line = result.splitlines()[1]
        assert "/usr/bin" in path_line and "/bin" in path_line, result
        assert home_line == f"HOME={pwd.getpwuid(os.getuid()).pw_dir}", result
    finally:
        with contextlib.suppress(OSError):
            os.killpg(proc.pid, 15)
        with contextlib.suppress(Exception):
            proc.wait(timeout=10)
        with contextlib.suppress(Exception):
            proc.stdout.close()
            proc.stderr.close()


def test_job_sh_rejects_symlinked_writable_lock_without_truncating_target(tmp_path):
    """The final writable lock path must not follow a symlink before exec 7>."""
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    log = tmp_path / "container.log"
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        f"printf '%s\\n' \"$1\" >> '{log}'\n"
        "exit 0\n",
    )
    state = tmp_path / "state"
    writable = tmp_path / "writable" / "sandbox"
    writable.parent.mkdir(parents=True)
    target = tmp_path / "lock-target"
    target.write_text("must-survive\n", encoding="utf-8")
    Path(str(writable) + ".lock").symlink_to(target)
    settings = tmp_path / "symlink.settings"
    settings.write_text(
        "\n".join(
            (
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
                "export COMPUTEMCP_CONTAINER_PORT=2222",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=2",
                "export COMPUTEMCP_DEPLOYMENT_ID=symlink-dep",
                f"export COMPUTEMCP_WRITABLE_SANDBOX_DIR={writable}",
                "export COMPUTEMCP_ROOT_MODE=fakeroot",
            )
        )
        + "\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=15,
        env={"SLURM_JOB_ID": "994", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "symlink" in result.stderr, result.stderr
    assert target.read_text(encoding="utf-8") == "must-survive\n"
    assert not log.exists(), "container script ran despite symlinked writable lock"


def test_job_sh_term_releases_writable_lock_immediately(
    tmp_path, stubs, housekeeping
):
    """The background sleep must not inherit the job lock descriptors."""
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    log = tmp_path / "container.log"
    port = _free_port()
    housekeeping.start_banner(port)
    assert _wait_port(port, timeout=10)
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"if [ \"$1\" != sandbox-marker ]; then printf '%s\\n' \"$1\" >> '{log}'; fi\n"
        'case "$1" in\n'
        "    sandbox-marker) exit 0 ;;\n"
        f"    start) printf '%s\\n' '{port}' > \"$COMPUTEMCP_STATE_DIR/container.port\" ;;\n"
        "    stop) exit 0 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    lock_path = Path(str(writable) + ".lock")
    settings = tmp_path / "lock.settings"
    settings.write_text(
        "\n".join(
            (
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
                f"export COMPUTEMCP_CONTAINER_PORT={port}",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=5",
                "export COMPUTEMCP_DEPLOYMENT_ID=lock-release-dep",
                f"export COMPUTEMCP_WRITABLE_SANDBOX_DIR={writable}",
                "export COMPUTEMCP_ROOT_MODE=fakeroot",
            )
        )
        + "\n",
        encoding="utf-8",
    )
    proc = subprocess.Popen(
        ["/bin/bash", str(JOB), str(settings)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={"SLURM_JOB_ID": "995", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if (state / "ready").is_file() and log.exists():
                break
            if proc.poll() is not None:
                break
            time.sleep(0.05)
        assert (state / "ready").is_file(), (
            proc.poll(),
            proc.stderr.read(2000) if proc.poll() is not None else "",
        )
        assert lock_path.exists()
        time.sleep(0.3)
        os.kill(proc.pid, signal.SIGTERM)
        proc.wait(timeout=10)
        deadline = time.monotonic() + 2.5
        released = False
        while time.monotonic() < deadline:
            with lock_path.open("a+") as lock:
                try:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    time.sleep(0.05)
                else:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                    released = True
                    break
        assert released, "background sleep kept the writable lock after TERM"
        assert log.read_text(encoding="utf-8").splitlines() == ["start", "stop"]
    finally:
        with contextlib.suppress(OSError):
            os.killpg(proc.pid, signal.SIGTERM)
        with contextlib.suppress(Exception):
            proc.wait(timeout=5)
        with contextlib.suppress(Exception):
            proc.stdout.close()
            proc.stderr.close()


def test_job_sh_cleanup_stops_container_when_ready_removal_fails(
    tmp_path, stubs, housekeeping
):
    """A failing ready cleanup must not abort the EXIT trap before stop."""
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    log = tmp_path / "container.log"
    port = _free_port()
    housekeeping.start_banner(port)
    assert _wait_port(port, timeout=10)
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$1\" >> '{log}'\n"
        'case "$1" in\n'
        f"    start) printf '%s\\n' '{port}' > \"$COMPUTEMCP_STATE_DIR/container.port\" ;;\n"
        "    stop) exit 0 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    settings = tmp_path / "cleanup.settings"
    settings.write_text(
        "\n".join(
            (
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
                f"export COMPUTEMCP_CONTAINER_PORT={port}",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=5",
            )
        )
        + "\n",
        encoding="utf-8",
    )
    proc = subprocess.Popen(
        ["/bin/bash", str(JOB), str(settings)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={"SLURM_JOB_ID": "996", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if (state / "ready").is_file() and log.exists():
                break
            if proc.poll() is not None:
                break
            time.sleep(0.05)
        assert (state / "ready").is_file(), (
            proc.poll(),
            proc.stderr.read(2000) if proc.poll() is not None else "",
        )
        # Make rm -f "$READY" fail in the EXIT trap.
        (state / "ready").unlink()
        (state / "ready").mkdir()
        time.sleep(0.2)
        os.kill(proc.pid, signal.SIGTERM)
        proc.wait(timeout=10)
        assert log.read_text(encoding="utf-8").splitlines() == ["start", "stop"]
    finally:
        with contextlib.suppress(OSError):
            os.killpg(proc.pid, signal.SIGTERM)
        with contextlib.suppress(Exception):
            proc.wait(timeout=5)
        with contextlib.suppress(Exception):
            proc.stdout.close()
            proc.stderr.close()


def test_job_sh_stops_container_when_start_fails_after_launch(tmp_path):
    """A post-start start failure still triggers container stop cleanup."""
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    log = tmp_path / "container.log"
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$1\" >> '{log}'\n"
        'case "$1" in\n'
        "    start) exit 1 ;;\n"
        "    stop) exit 0 ;;\n"
        "esac\n",
    )
    state = tmp_path / "state"
    state.mkdir()
    settings = tmp_path / "srun.settings"
    settings.write_text(
        "\n".join(
            (
                f"export COMPUTEMCP_STATE_DIR={state}",
                f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
                "export COMPUTEMCP_CONTAINER_PORT=2222",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=5",
            )
        )
        + "\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env={"SLURM_JOB_ID": "991", "PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
    )
    assert result.returncode != 0, result.stdout
    assert log.read_text(encoding="utf-8").splitlines() == ["start", "stop"]


def test_job_sh_banner_wait_enforces_wall_clock_deadline(tmp_path):
    """The batch job's second banner probe must honor one wall-clock deadline."""
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    log = tmp_path / "container.log"
    port = _free_port()
    _write_stub(
        bundle / "computemcp-container.sh",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$1\" >> '{log}'\n"
        'case "$1" in\n'
        f"    start) printf '%s\\n' '{port}' > \"$COMPUTEMCP_STATE_DIR/container.port\" ;;\n"
        "    stop) exit 0 ;;\n"
        "esac\n",
    )
    dribbler = tmp_path / "dribble_banner.py"
    dribbler.write_text(DRIBBLE_BANNER_SERVER, encoding="utf-8")
    server = subprocess.Popen(
        [sys.executable, str(dribbler), str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        assert _wait_port(port, timeout=10)
        state = tmp_path / "state"
        state.mkdir()
        settings = tmp_path / "job.settings"
        settings.write_text(
            "\n".join(
                (
                    f"export COMPUTEMCP_STATE_DIR={state}",
                    f"export COMPUTEMCP_BUNDLE_DIR={bundle}",
                    f"export COMPUTEMCP_CONTAINER_PORT={port}",
                    "export COMPUTEMCP_SSH_WAIT_SECONDS=2",
                )
            )
            + "\n",
            encoding="utf-8",
        )
        started = time.monotonic()
        result = subprocess.run(
            ["/bin/bash", str(JOB), str(settings)],
            capture_output=True,
            text=True,
            timeout=15,
            env={"SLURM_JOB_ID": "993", "PATH": "/usr/bin:/bin"},
            cwd=tmp_path,
        )
        elapsed = time.monotonic() - started
    finally:
        with contextlib.suppress(OSError):
            os.killpg(server.pid, 15)
        with contextlib.suppress(Exception):
            server.wait(timeout=5)
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert "Container SSH server did not become ready" in result.stderr, result.stderr
    assert elapsed < 10, f"job.sh banner wait ignored its deadline: {elapsed:.1f}s"
    assert log.read_text(encoding="utf-8").splitlines() == ["start", "stop"]
    assert not (state / "ready").exists()


def test_docker_endpoint_fails_for_absent_or_unqueryable_container(tmp_path, stubs):
    """Docker endpoint must propagate absent-container and port-query failure."""
    container_port = _free_port()
    workdir = tmp_path / "dockerendpoint"
    workdir.mkdir()
    env = _base_env("dockendpoint", workdir / "storage", container_port)
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["PATH"] = stubs.direct.shell_path

    absent = subprocess.run(
        ["bash", str(CONTAINER), "endpoint"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=workdir,
    )
    assert absent.returncode != 0, (absent.returncode, absent.stdout, absent.stderr)
    assert "ENDPOINT" not in absent.stdout, absent.stdout

    ctr = workdir / "dockerstate" / "ctr-computemcp-dockendpoint"
    ctr.mkdir(parents=True)
    (ctr / "owner").write_text(str(os.getuid()), encoding="utf-8")
    (ctr / "system").write_text("dockendpoint", encoding="utf-8")
    unqueryable = subprocess.run(
        ["bash", str(CONTAINER), "endpoint"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=workdir,
    )
    assert unqueryable.returncode != 0, (
        unqueryable.returncode,
        unqueryable.stdout,
        unqueryable.stderr,
    )
    assert "ENDPOINT" not in unqueryable.stdout, unqueryable.stdout


def test_container_start_stops_docker_after_banner_failure(tmp_path, stubs):
    container_port = _free_port()
    workdir = tmp_path / "dockpostfail"
    workdir.mkdir()
    storage = workdir / "storage"
    env = _base_env("dockpostfail", storage, container_port)
    env["DOCKER_STUB_LOG"] = str(workdir / "docker.log")
    env["DOCKER_STUB_STATE"] = str(workdir / "dockerstate")
    env["DOCKER_STUB_NO_BANNER"] = "1"
    env["COMPUTEMCP_SSH_WAIT_SECONDS"] = "1"
    env["PATH"] = stubs.direct.shell_path
    dockerstate = workdir / "dockerstate"
    ctr = dockerstate / "ctr-computemcp-dockpostfail"
    ctr.mkdir(parents=True)
    (ctr / "owner").write_text(str(os.getuid()), encoding="utf-8")
    (ctr / "system").write_text("dockpostfail", encoding="utf-8")
    result = subprocess.run(
        ["/bin/bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=workdir,
    )
    try:
        assert result.returncode != 0, result.stderr
        log = (workdir / "docker.log").read_text(encoding="utf-8")
        assert "docker start computemcp-dockpostfail" in log, log
        assert "docker stop computemcp-dockpostfail" in log, log
        assert not (ctr / "running").exists()
        assert not (storage / "dockpostfail" / "state" / "container.endpoint").exists()
    finally:
        _cleanup()


def test_container_start_stops_apptainer_after_banner_failure(tmp_path, stubs):
    env, _sandbox, _host_home, log = _apptainer_base_env(
        tmp_path, stubs, system="apppostfail"
    )
    bin_dir = Path(env["PATH"].split(os.pathsep)[0])
    _write_stub(
        bin_dir / "apptainer",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "printf 'apptainer %s\\n' \"$*\" >> \"$APP_LOG\"\n"
        "exit 0\n",
    )
    env["COMPUTEMCP_SSH_WAIT_SECONDS"] = "1"
    result = subprocess.run(
        ["/bin/bash", str(CONTAINER), "start"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, result.stderr
    text = log.read_text(encoding="utf-8")
    assert "apptainer instance start" in text, text
    assert "apptainer instance stop" in text, text


def test_container_script_appends_system_path_and_fails_closed_minimal_path(
    tmp_path,
):
    storage = tmp_path / "storage"
    (storage / "pathcheck" / "state").mkdir(parents=True)
    minbin = tmp_path / "minbin"
    minbin.mkdir()
    log = tmp_path / "runtime.log"
    _write_stub(
        minbin / "docker",
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf 'OKPATH=%s ARGS=%s\\n' \"$PATH\" \"$*\" >> '{log}'\n"
        'case "$1" in info) exit 0 ;; container) exit 1 ;; esac\n'
        "exit 0\n",
    )
    env = {
        "PATH": str(minbin),
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_SYSTEM": "pathcheck",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_CONTAINER_NAME": "computemcp-pathcheck",
        "COMPUTEMCP_CONTAINER_PORT": "2222",
    }
    ok = subprocess.run(
        ["/bin/bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=tmp_path,
    )
    assert ok.returncode == 0, ok.stderr
    expected_path = f"{minbin}:/usr/local/bin:/usr/bin:/bin"
    text = log.read_text(encoding="utf-8")
    assert f"OKPATH={expected_path} " in text, text

    # A failing runtime under the same minimal PATH is propagated (fail closed)
    # only after the fixed system directories have been restored.
    _write_stub(
        minbin / "docker",
        "#!/usr/bin/env bash\n"
        f"printf 'FAILPATH=%s\\n' \"$PATH\" >> '{log}'\n"
        "echo 'runtime unavailable' >&2\n"
        "exit 7\n",
    )
    failed = subprocess.run(
        ["/bin/bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=tmp_path,
    )
    assert failed.returncode == 7, failed.stderr
    assert "runtime unavailable" in failed.stderr
    assert f"FAILPATH={expected_path}" in log.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "native",
    [
        "CANCELLED+",
        "CANCELED+",
        "CANCELLED by 1000",
        "cancelled",
        "CANCELLED (site)",
        "  canceled++ ",
    ],
)
def test_shell_terminal_state_forms_observe_cancel_and_resubmit(
    tmp_path, stubs, fake_slurm_env, native
):
    """Terminal states with flags/reasons/case are canonicalized across stages."""
    suffix = re.sub(r"[^A-Za-z0-9]", "", native).lower()
    system = f"term{suffix}"
    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        system,
        job_id="tn",
        extra={"COMPUTEMCP_WAIT_SECONDS": "1"},
    )
    jobdir = _job_dir(storage, system, "tn")
    submit = _run_provision(env, workdir, "submit", "tn")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    queue = json.loads(fake_slurm_env.queue_path.read_text(encoding="utf-8"))
    queue["jobs"][slurm_id]["state"] = native
    fake_slurm_env.queue_path.write_text(json.dumps(queue), encoding="utf-8")

    observed = _run_provision(env, workdir, "observe", "tn")
    assert observed.returncode == 0, observed.stderr
    assert "STATE terminal" in observed.stdout, (native, observed.stdout)
    assert "STATE starting" not in observed.stdout, (native, observed.stdout)

    scancel_before = [
        r for r in _fake_records(fake_slurm_env) if r["command"] == "scancel"
    ]
    cancel = _run_provision(env, workdir, "cancel", "tn")
    assert cancel.returncode == 0, cancel.stderr
    scancel_after = [
        r for r in _fake_records(fake_slurm_env) if r["command"] == "scancel"
    ]
    assert len(scancel_after) == len(scancel_before), (native, scancel_after)

    sbatch_before = len(
        [r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"]
    )
    resubmit = _run_provision(env, workdir, "submit", "tn")
    assert "cannot be reused" not in resubmit.stderr, resubmit.stderr
    assert "Submitted job" in resubmit.stderr, resubmit.stderr
    sbatch_after = [
        r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"
    ]
    assert len(sbatch_after) == sbatch_before + 1, (native, sbatch_after)


def test_sacct_duplicate_rows_contradictory_job_name_fail_closed(
    tmp_path, stubs, fake_slurm_env
):
    """Duplicate accounting rows for one id with contradictory names fail closed."""
    import pwd

    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "dupsacct",
        job_id="dup",
        extra={"COMPUTEMCP_WAIT_SECONDS": "1"},
    )
    jobdir = _job_dir(storage, "dupsacct", "dup")
    submit = _run_provision(env, workdir, "submit", "dup")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("dup")
    assert fake_slurm_env.run(
        "slurmctl", "start-job", slurm_id
    ).returncode == 0
    fake_slurm_env.set_command_behavior(
        "squeue", mode="raw", stdout="", stderr="", exit_code=0
    )
    user = pwd.getpwuid(os.getuid()).pw_name
    cluster = (jobdir / "cluster").read_text().strip() or fake_slurm_env.cluster
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": slurm_id,
                "State": "RUNNING",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name,
            },
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": "computemcp-job-deadbeef",
            },
        ]
    )
    observed = _run_provision(env, workdir, "observe", "dup")
    assert observed.returncode == 0, observed.stderr
    assert "STATE unavailable" in observed.stdout, observed.stdout
    assert "STATE terminal" not in observed.stdout, observed.stdout
    sacct_records = [
        r for r in _fake_records(fake_slurm_env) if r["command"] == "sacct"
    ]
    assert any(
        "-u" in r["argv"] and user in r["argv"] for r in sacct_records
    ), sacct_records


def test_sacct_ambiguous_duplicate_rows_fail_closed(
    tmp_path, stubs, fake_slurm_env
):
    """Two unresolved matching rows must not be guessed as terminal/active."""
    import pwd

    workdir, storage, env = _fake_env(
        tmp_path,
        stubs,
        fake_slurm_env,
        "ambsacct",
        job_id="amb",
        extra={"COMPUTEMCP_WAIT_SECONDS": "1"},
    )
    jobdir = _job_dir(storage, "ambsacct", "amb")
    submit = _run_provision(env, workdir, "submit", "amb")
    assert submit.returncode == 0, submit.stderr
    slurm_id = (jobdir / "jobid").read_text().strip()
    expected_name, _token = _expected_job_name("amb")
    fake_slurm_env.set_command_behavior(
        "squeue", mode="raw", stdout="", stderr="", exit_code=0
    )
    user = pwd.getpwuid(os.getuid()).pw_name
    cluster = (jobdir / "cluster").read_text().strip() or fake_slurm_env.cluster
    fake_slurm_env.configure(
        accounting_rows=[
            {
                "JobID": slurm_id,
                "State": "COMPLETED",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name,
            },
            {
                "JobID": slurm_id,
                "State": "RUNNING",
                "Cluster": cluster,
                "User": user,
                "JobName": expected_name,
            },
        ]
    )
    observed = _run_provision(env, workdir, "observe", "amb")
    assert observed.returncode == 0, observed.stderr
    assert "STATE unavailable" in observed.stdout, observed.stdout
    assert "STATE terminal" not in observed.stdout, observed.stdout
    assert "ambiguous" in (observed.stdout + observed.stderr).lower(), (
        observed.stdout,
        observed.stderr,
    )
    sbatch_before = len(
        [r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"]
    )
    refused = _raw_run_provision(env, workdir, "provision", "amb")
    assert refused.returncode == 2, refused.stdout
    assert "Usage:" in refused.stderr
    assert (
        len([r for r in _fake_records(fake_slurm_env) if r["command"] == "sbatch"])
        == sbatch_before
    )


def test_job_sh_clears_stale_attempt_state_before_container_start(tmp_path):
    """A restarted batch job fences ready/port/endpoint to the new attempt."""
    state = tmp_path / "state"
    state.mkdir()
    for name, value in (
        ("ready", "old-node\n"),
        ("ready.OLD123", "old-node\n"),
        ("container.port", "23456\n"),
        ("container.endpoint", "127.0.0.1:23456\n"),
    ):
        (state / name).write_text(value, encoding="utf-8")
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    marker = tmp_path / "container-observed"
    container = bundle / "computemcp-container.sh"
    container.write_text(
        "#!/usr/bin/env bash\n"
        "if [ \"${1:-}\" = start ]; then\n"
        f"  printf '%s\\n' \"$1\" > {marker}\n"
        "  for name in ready ready.OLD123 container.port container.endpoint; do\n"
        "    if [ -e \"$COMPUTEMCP_STATE_DIR/$name\" ]; then\n"
        f"      printf '%s\\n' \"$name\" >> {marker}\n"
        "    fi\n"
        "  done\n"
        "fi\n"
        "exit 1\n",
        encoding="utf-8",
    )
    container.chmod(0o755)
    settings = tmp_path / "settings"
    settings.write_text(
        "\n".join(
            [
                f"export COMPUTEMCP_STATE_DIR={_shell_quote(str(state))}",
                f"export COMPUTEMCP_BUNDLE_DIR={_shell_quote(str(bundle))}",
                "export COMPUTEMCP_HOST_HOME=" + _shell_quote(str(tmp_path / "home")),
                "export COMPUTEMCP_ROOT_MODE='clean'",
                "export COMPUTEMCP_CONTAINER_RUNTIME='apptainer'",
                "export COMPUTEMCP_CONTAINER_PORT=2222",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = {"PATH": "/usr/bin:/bin", "SLURM_JOB_ID": "9201"}
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, result.stdout
    assert marker.read_text(encoding="utf-8").splitlines() == ["start"]


def test_job_sh_fences_stale_publication_before_compute_hook(tmp_path):
    """The stale fence runs before the compute provision hook, after locking."""
    state = tmp_path / "state"
    state.mkdir()
    stale_names = (
        "ready",
        "ready.OLD123",
        "container.port",
        "container.endpoint",
        "container.port.tmp.OLD",
        "container.endpoint.tmp.OLD",
    )
    for name in stale_names:
        (state / name).write_text("stale\n", encoding="utf-8")
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    container = bundle / "computemcp-container.sh"
    container.write_text("#!/usr/bin/env bash\nexit 1\n", encoding="utf-8")
    container.chmod(0o755)
    marker = tmp_path / "hook-observed"
    hook = (
        "for name in ready ready.OLD123 container.port container.endpoint "
        "container.port.tmp.OLD container.endpoint.tmp.OLD; do "
        "if [ -e \"$COMPUTEMCP_STATE_DIR/$name\" ]; then "
        f"printf '%s\\n' \"$name\" >> {_shell_quote(str(marker))}; "
        f"fi; done\nprintf 'hook-ran\\n' >> {_shell_quote(str(marker))}"
    )
    settings = tmp_path / "settings"
    settings.write_text(
        "\n".join(
            [
                f"export COMPUTEMCP_STATE_DIR={_shell_quote(str(state))}",
                f"export COMPUTEMCP_BUNDLE_DIR={_shell_quote(str(bundle))}",
                "export COMPUTEMCP_DEPLOYMENT_ID='site/queues/q1/environments/dev'",
                f"export COMPUTEMCP_COMPUTE_PROVISION_ENV={_shell_quote(hook)}",
                "export COMPUTEMCP_JOB_ID='fencejob'",
                "export COMPUTEMCP_ROOT_MODE='clean'",
                "export COMPUTEMCP_CONTAINER_RUNTIME='apptainer'",
                "export COMPUTEMCP_HOST_HOME=" + _shell_quote(str(tmp_path / "home")),
                "export COMPUTEMCP_CONTAINER_PORT=2222",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = {"PATH": "/usr/bin:/bin", "SLURM_JOB_ID": "9203"}
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, result.stdout
    assert marker.read_text(encoding="utf-8").splitlines() == ["hook-ran"]


def test_job_sh_cleanup_removes_runtime_publication(tmp_path):
    """Normal/failed exit cleans ready plus container port/endpoint files."""
    state = tmp_path / "state"
    state.mkdir()
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    port = _free_port()
    container = bundle / "computemcp-container.sh"
    container.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' {port} > \"$COMPUTEMCP_STATE_DIR/container.port\"\n"
        f"printf '127.0.0.1:%s\\n' {port} > \"$COMPUTEMCP_STATE_DIR/container.endpoint\"\n"
        "exit 0\n",
        encoding="utf-8",
    )
    container.chmod(0o755)
    settings = tmp_path / "settings"
    settings.write_text(
        "\n".join(
            [
                f"export COMPUTEMCP_STATE_DIR={_shell_quote(str(state))}",
                f"export COMPUTEMCP_BUNDLE_DIR={_shell_quote(str(bundle))}",
                "export COMPUTEMCP_HOST_HOME=" + _shell_quote(str(tmp_path / "home")),
                "export COMPUTEMCP_ROOT_MODE='clean'",
                "export COMPUTEMCP_CONTAINER_RUNTIME='apptainer'",
                "export COMPUTEMCP_CONTAINER_PORT=2222",
                "export COMPUTEMCP_SSH_WAIT_SECONDS=1",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = {"PATH": "/usr/bin:/bin", "SLURM_JOB_ID": "9202"}
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, result.stdout
    assert not (state / "ready").exists()
    assert not (state / "container.port").exists()
    assert not (state / "container.endpoint").exists()


def test_job_sh_recovers_home_user_before_compute_hook(tmp_path):
    """A minimal compute environment without HOME/USER still runs the hook."""
    import pwd

    entry = pwd.getpwuid(os.getuid())
    state = tmp_path / "state"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    container = bundle / "computemcp-container.sh"
    container.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    container.chmod(0o755)
    marker = tmp_path / "compute-hook-marker"
    hook = (
        "module() { printf '%s|%s|%s\\n' \"$HOME\" \"$USER\" \"$*\" "
        f">> {marker}; }}\n"
        "module load apptainer"
    )
    settings = tmp_path / "settings"
    settings.write_text(
        "\n".join(
            [
                f"export COMPUTEMCP_STATE_DIR={_shell_quote(str(state))}",
                f"export COMPUTEMCP_BUNDLE_DIR={_shell_quote(str(bundle))}",
                "export COMPUTEMCP_DEPLOYMENT_ID='site/queues/q1/environments/dev'",
                f"export COMPUTEMCP_COMPUTE_PROVISION_ENV={_shell_quote(hook)}",
                "export COMPUTEMCP_JOB_ID='hookjob'",
                "export COMPUTEMCP_ROOT_MODE='clean'",
                "export COMPUTEMCP_CONTAINER_RUNTIME='apptainer'",
                "export COMPUTEMCP_HOST_HOME=" + _shell_quote(str(tmp_path / "home")),
                "export COMPUTEMCP_CONTAINER_PORT=2222",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    env = {
        "PATH": "/usr/bin:/bin",
        "SLURM_JOB_ID": "9101",
    }
    result = subprocess.run(
        ["bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode != 0, result.stdout
    assert "unbound variable" not in result.stderr, result.stderr
    assert marker.exists(), result.stderr
    assert marker.read_text(encoding="utf-8").splitlines() == [
        f"{entry.pw_dir}|{entry.pw_name}|load apptainer"
    ]


def test_pol15_container_rejects_home_overlapping_storage_root(tmp_path):
    storage = tmp_path / "storage"
    generation = "a" * 16
    deployment_id = "site/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable = (
        environment_dir / "writable" / generation / "shared" / "sandbox"
    )
    base_env = {
        "PATH": "/usr/bin:/bin",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_CLEAN_IMAGE": "",
        "COMPUTEMCP_IMAGE_DIGEST": "",
        "COMPUTEMCP_ARCHITECTURE": "",
        "COMPUTEMCP_JOB_KIND": "shared",
        "COMPUTEMCP_CLIENT_ID": "",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_STATE_DIR": str(storage / "site" / "state" / "jobs" / "job-1"),
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_CONTAINER_PORT": "0",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
    }
    for label, host_home in (
        ("home-under-storage", storage / "site" / "home"),
        ("storage-under-home", None),
        ("home-equals-environment", environment_dir),
    ):
        env = dict(base_env)
        if label == "storage-under-home":
            env["COMPUTEMCP_STORAGE_ROOT"] = str(tmp_path / "nested" / "storage")
            env["COMPUTEMCP_ENVIRONMENT_DIR"] = str(
                tmp_path / "nested" / "storage" / deployment_id
            )
            env["COMPUTEMCP_IMAGE_DIR"] = str(
                tmp_path / "nested" / "storage"
                / deployment_id
                / "images"
                / generation
            )
            env["COMPUTEMCP_SANDBOX_DIR"] = str(
                Path(env["COMPUTEMCP_IMAGE_DIR"]) / "sandbox"
            )
            env["COMPUTEMCP_WRITABLE_SANDBOX_DIR"] = str(
                tmp_path / "nested" / "storage"
                / deployment_id
                / "writable"
                / generation
                / "shared"
                / "sandbox"
            )
            env["COMPUTEMCP_STATE_DIR"] = str(
                tmp_path / "nested" / "storage" / "site" / "state" / "jobs" / "job-1"
            )
            env["COMPUTEMCP_HOST_HOME"] = str(tmp_path)
        else:
            env["COMPUTEMCP_HOST_HOME"] = str(host_home)
        result = subprocess.run(
            ["bash", str(CONTAINER), "endpoint"],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
            cwd=tmp_path,
        )
        assert result.returncode == 2, (label, result.stdout, result.stderr)
        assert "overlap" in result.stderr, (label, result.stderr)


def test_v2_provision_direct_safe_home_fallback_and_overlap_rejection(
    tmp_path, stubs, fake_slurm_env
):
    """Direct v2 provision derives <storage-root>-homes/<deployment_id>."""
    system = "v2fb"
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, system, job_id="v2fb"
    )
    generation = "b" * 16
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable_root = environment_dir / "writable" / generation
    env.update(
        {
            "COMPUTEMCP_QUEUE": "q1",
            "COMPUTEMCP_ENVIRONMENT": "dev",
            "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
            "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
            "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
            "COMPUTEMCP_IMAGE_DIR": str(image_dir),
            "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
                writable_root / "shared" / "sandbox"
            ),
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_BUILD_REVISION": "0",
            "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
            "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
        }
    )
    env.pop("COMPUTEMCP_HOME_BASE", None)
    env.pop("COMPUTEMCP_HOST_HOME", None)

    prepared = _run_provision(env, workdir, "prepare", "v2fb")
    assert prepared.returncode == 0, prepared.stderr
    expected_base = f"{storage}-homes/{deployment_id}"
    job_state = _job_dir(storage, system, "v2fb")
    assert (job_state / "home").read_text(encoding="utf-8").strip() == str(
        (Path(expected_base) / "shared").resolve()
    )
    settings_text = (job_state / f"srun-{system}.settings").read_text(
        encoding="utf-8"
    )
    assert "COMPUTEMCP_HOME_BASE" in settings_text
    assert expected_base in settings_text

    docker_log = workdir / "docker.log"
    before_log = (
        docker_log.read_text(encoding="utf-8") if docker_log.exists() else ""
    )
    for label, bad_home in (
        ("storage", str(storage)),
        ("environment", str(environment_dir)),
        ("image", str(image_dir)),
        ("writable", str(writable_root)),
        ("state-root", str(storage / system / "state")),
        ("state-job", str(job_state)),
        ("deploy", str(storage / "bundle")),
        ("ancestor", str(storage.parent)),
    ):
        bad_env = dict(env)
        bad_env["COMPUTEMCP_HOME_BASE"] = bad_home
        rejected = _run_provision(
            bad_env, workdir, "prepare", f"bad-{label}"
        )
        assert rejected.returncode == 2, (
            label,
            rejected.returncode,
            rejected.stderr,
        )
        assert "overlap" in rejected.stderr, (label, rejected.stderr)
    after_log = docker_log.read_text(encoding="utf-8") if docker_log.exists() else ""
    assert after_log == before_log

    root_env = dict(env)
    root_env["COMPUTEMCP_STORAGE_ROOT"] = "/"
    rejected_root = _run_provision(root_env, workdir, "prepare", "bad-root")
    assert rejected_root.returncode == 2
    assert "cannot derive a default home_base" in rejected_root.stderr


def _select_workspace_source() -> str:
    provision = PROVISION.read_text(encoding="utf-8")
    start = provision.index("select_workspace() {")
    end = provision.index("\n}\n", start) + 3
    return provision[start:end]


@pytest.mark.parametrize(
    ("job_kind", "client_id", "scope", "rel_path"),
    [
        ("shared", "", "shared", ("workspaces", "shared")),
        ("private", "A", "private", ("workspaces", "agents", "A")),
    ],
)
def test_provision_select_workspace_creates_missing_target_root(
    tmp_path, job_kind, client_id, scope, rel_path
):
    """A fresh v2 target workspace prepare creates a missing target home root."""
    target_root = tmp_path / "fresh-homes" / "site"
    home_base = target_root / "queues" / "q1" / "environments" / "dev"
    storage = tmp_path / "storage" / "site"
    environment_dir = storage / "queues" / "q1" / "environments" / "dev"
    state_root = storage / "site" / "state" / "jobs" / "job-fresh"
    host_home = (
        home_base / "agents" / client_id if client_id else home_base / "shared"
    )
    workspace = target_root.joinpath(*rel_path)
    assert not target_root.exists()
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "V2_ENV": "1",
        "WORKSPACE_DIR": str(workspace),
        "WORKSPACE_MODE": "rw",
        "WORKSPACE_SCOPE": scope,
        "JOB_KIND": job_kind,
        "CLIENT_ID": client_id,
        "QUEUE": "q1",
        "ENVIRONMENT": "dev",
        "COMPUTEMCP_HOME_BASE": str(home_base),
        "STORAGE_ROOT": str(storage),
        "ENVIRONMENT_DIR": str(environment_dir),
        "STATE_ROOT": str(state_root),
        "COMPUTEMCP_HOST_HOME": str(host_home),
        "SYSTEM": "site",
    }
    script = (
        "set -euo pipefail\n"
        + _select_workspace_source()
        + "\nselect_workspace\nprintf '%s\\n' \"$COMPUTEMCP_WORKSPACE_DIR\"\n"
    )
    result = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(workspace)
    assert target_root.is_dir() and not target_root.is_symlink()
    assert (target_root.stat().st_mode & 0o777) == 0o700
    assert workspace.is_dir() and not workspace.is_symlink()
    assert (workspace.stat().st_mode & 0o777) == 0o700

    marker = workspace / "keep.txt"
    marker.write_text("keep\n", encoding="utf-8")
    again = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True, timeout=30
    )
    assert again.returncode == 0, again.stderr
    assert marker.read_text(encoding="utf-8") == "keep\n"


def test_provision_select_workspace_rejects_symlink_in_missing_target_root(tmp_path):
    """Creating a missing target root must not cross a symlinked component."""
    real_root = tmp_path / "real"
    real_root.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(real_root, target_is_directory=True)
    target_root = alias / "site"
    home_base = target_root / "queues" / "q1" / "environments" / "dev"
    storage = tmp_path / "storage" / "site"
    environment_dir = storage / "queues" / "q1" / "environments" / "dev"
    state_root = storage / "site" / "state" / "jobs" / "job-symlink"
    workspace = target_root / "workspaces" / "shared"
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "V2_ENV": "1",
        "WORKSPACE_DIR": str(workspace),
        "WORKSPACE_MODE": "rw",
        "WORKSPACE_SCOPE": "shared",
        "JOB_KIND": "shared",
        "CLIENT_ID": "",
        "QUEUE": "q1",
        "ENVIRONMENT": "dev",
        "COMPUTEMCP_HOME_BASE": str(home_base),
        "STORAGE_ROOT": str(storage),
        "ENVIRONMENT_DIR": str(environment_dir),
        "STATE_ROOT": str(state_root),
        "COMPUTEMCP_HOST_HOME": str(home_base / "shared"),
        "SYSTEM": "site",
    }
    script = (
        "set -euo pipefail\n"
        + _select_workspace_source()
        + "\nselect_workspace\nprintf '%s\\n' \"$COMPUTEMCP_WORKSPACE_DIR\"\n"
    )
    result = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True, timeout=30
    )
    assert result.returncode != 0
    assert "refusing symlink in target home root" in result.stderr
    assert not (real_root / "site").exists()
def _v2_provision_fields(storage: Path, system: str, generation: str) -> dict[str, str]:
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable_root = environment_dir / "writable" / generation
    return {
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
            writable_root / "shared" / "sandbox"
        ),
        "COMPUTEMCP_BUILD_REVISION": "0",
        "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
        "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
    }


def test_v2_provision_shell_uses_recorded_home_not_legacy_default(
    tmp_path, stubs, fake_slurm_env
):
    """v2 shell loads the persisted deployment home instead of $SYSTEM_DIR/home."""
    system = "v2shell"
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, system, job_id="v2s"
    )
    generation = "b" * 16
    home_base = workdir / "homes"
    env.update(_v2_provision_fields(storage, system, generation))
    env.update(
        {
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_HOME_BASE": str(home_base),
        }
    )
    env.pop("COMPUTEMCP_HOST_HOME", None)

    prepared = _run_provision(env, workdir, "prepare", "v2s")
    assert prepared.returncode == 0, prepared.stderr
    job_state = _job_dir(storage, system, "v2s")
    expected_home = (home_base / "shared").resolve()
    assert (job_state / "home").read_text(encoding="utf-8").strip() == str(
        expected_home
    )

    (job_state / "jobid").write_text("4242\n", encoding="utf-8")
    (job_state / "ready").write_text("fake-node\n", encoding="utf-8")
    shell_log = workdir / "shell-home.log"
    shell_bin = workdir / "shell-bin"
    shell_bin.mkdir()
    _write_stub(
        shell_bin / "srun",
        "#!/usr/bin/env bash\n"
        f"printf '%s\\n' \"${{COMPUTEMCP_HOST_HOME:-}}\" > '{shell_log}'\n"
        "exit 0\n",
    )
    shell_env = dict(env)
    shell_env["COMPUTEMCP_HOST_HOME"] = ""
    shell_env["PATH"] = str(shell_bin) + os.pathsep + env["PATH"]

    shell = _run_provision(shell_env, workdir, "shell", "v2s")
    assert shell.returncode == 0, (shell.returncode, shell.stderr)
    assert shell_log.read_text(encoding="utf-8").strip() == str(expected_home)
    assert str(expected_home) != str(storage / system / "home")


def test_v2_direct_stop_uses_recorded_home_and_rejects_tampering(tmp_path, stubs):
    """v2 direct stop uses the recorded home and fails closed on a tampered one."""
    system = "v2dstop"
    workdir = tmp_path / system
    workdir.mkdir()
    storage = workdir / "storage"
    bundle = workdir / "bundle"
    bundle.mkdir()
    bundle_provision = bundle / "computemcp-provision.sh"
    shutil.copy2(PROVISION, bundle_provision)
    log = workdir / "container-home.log"
    container = bundle / "computemcp-container.sh"
    container.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s|%s\\n' \"${{1:-}}\" \"${{COMPUTEMCP_HOST_HOME:-}}\" >> {log}\n"
        "case \"${1:-}\" in\n"
        "  start)\n"
        "    printf '127.0.0.1:%s\\n' \"$COMPUTEMCP_CONTAINER_PORT\" > \"$COMPUTEMCP_STATE_DIR/container.endpoint\"\n"
        "    printf '%s\\n' \"$COMPUTEMCP_CONTAINER_PORT\" > \"$COMPUTEMCP_STATE_DIR/container.port\"\n"
        "    exit 0 ;;\n"
        "  *) exit 0 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    container.chmod(0o755)
    port = _free_port()
    env = _base_env(system, storage, port)
    env.update(_v2_provision_fields(storage, system, "e" * 16))
    env.pop("COMPUTEMCP_HOST_HOME", None)
    env.pop("COMPUTEMCP_HOME_BASE", None)
    env.update(
        {
            "PATH": stubs.direct.shell_path,
            "DOCKER_STUB_LOG": str(workdir / "docker.log"),
            "DOCKER_STUB_STATE": str(workdir / "dockerstate"),
        }
    )

    def run_bundle(action: str, run_env: dict[str, str]):
        return subprocess.run(
            ["bash", str(bundle_provision), action],
            capture_output=True,
            text=True,
            timeout=180,
            env=run_env,
            cwd=workdir,
        )

    submitted = run_bundle("submit", env)
    assert submitted.returncode == 0, (submitted.returncode, submitted.stderr)
    deployment_id = env["COMPUTEMCP_DEPLOYMENT_ID"]
    expected_home = (
        Path(f"{storage}-homes") / deployment_id / "shared"
    ).resolve()
    state = storage / system / "state"
    assert (state / "home").read_text(encoding="utf-8").strip() == str(
        expected_home
    )

    stop_env = dict(env)
    stop_env["COMPUTEMCP_HOST_HOME"] = ""
    stopped = run_bundle("stop", stop_env)
    assert stopped.returncode == 0, (stopped.returncode, stopped.stderr)
    lines = log.read_text(encoding="utf-8").splitlines()
    stop_homes = [
        line.split("|", 1)[1] for line in lines if line.startswith("stop|")
    ]
    assert stop_homes and stop_homes[-1] == str(expected_home)
    assert stop_homes[-1] != str(storage / system / "home")

    before_tamper = log.read_text(encoding="utf-8")
    (state / "home").write_text(
        str(tmp_path / "outside-home") + "\n", encoding="utf-8"
    )
    tampered = run_bundle("stop", stop_env)
    assert tampered.returncode == 2, (tampered.returncode, tampered.stderr)
    assert "invalid recorded host home" in tampered.stderr
    assert log.read_text(encoding="utf-8") == before_tamper


@pytest.mark.parametrize(
    ("value_kind", "expected"),
    [
        ("good", ""),
        ("outside", "outside the configured home base"),
        ("traversal", "unsafe components"),
        ("symlink", "refusing a symlink"),
        ("relative", "absolute and canonical"),
        ("trailing", "absolute and canonical"),
    ],
)
def test_validate_recorded_home_rejects_unsafe_paths(
    tmp_path, value_kind, expected
):
    """Recorded home validation enforces the same path safety as select_home."""
    root = tmp_path / "homes"
    shared = root / "shared"
    shared.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    escape = root / "escape"
    escape.symlink_to(outside, target_is_directory=True)
    values = {
        "good": str(shared),
        "outside": str(outside),
        "traversal": str(root) + "/shared/../outside",
        "symlink": str(escape / "shared"),
        "relative": "homes/shared",
        "trailing": str(shared) + "/",
    }
    script = PROVISION.read_text(encoding="utf-8")
    code = (
        "set -euo pipefail\n"
        + _shell_function(script, "validate_recorded_home")
        + 'validate_recorded_home "$1" "$2"\n'
    )
    result = subprocess.run(
        ["bash", "-c", code, "probe", values[value_kind], str(root)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if expected:
        assert result.returncode == 2, (value_kind, result.stdout, result.stderr)
        assert expected in result.stderr, (value_kind, result.stderr)
    else:
        assert result.returncode == 0, (value_kind, result.stdout, result.stderr)


@pytest.mark.parametrize("action", ["prepare", "submit"])
def test_v2_provision_lock_contention_leaves_fresh_clean_home_absent(
    tmp_path, stubs, fake_slurm_env, action
):
    """A refused prepare/submit must not create a fresh clean_home tree."""
    system = "v2lock"
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, system, job_id="v2lock"
    )
    generation = "f" * 16
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    sandbox = image_dir / "sandbox"
    writable = (
        environment_dir
        / "writable"
        / generation
        / "agents"
        / "alpaka"
        / "sandbox"
    )
    fresh_root = tmp_path / "fresh-homes"
    fresh_home = fresh_root / "agents" / "alpaka" / "fresh-clean-home"
    apptainer_bin = tmp_path / "apptainer-bin"
    apptainer_bin.mkdir()
    apptainer = apptainer_bin / "apptainer"
    apptainer.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    apptainer.chmod(0o755)
    env.update(
        {
            "COMPUTEMCP_QUEUE": "q1",
            "COMPUTEMCP_ENVIRONMENT": "dev",
            "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
            "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
            "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
            "COMPUTEMCP_IMAGE_DIR": str(image_dir),
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_BUILD_LOCATION": "login",
            "COMPUTEMCP_BUILD_REVISION": "0",
            "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
            "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CLIENT_ID": "alpaka",
            "COMPUTEMCP_CLEAN_HOME": "fresh-clean-home",
            "COMPUTEMCP_HOME_BASE": str(fresh_root),
            "COMPUTEMCP_LOCK_WAIT_SECONDS": "1",
            "PATH": str(apptainer_bin) + os.pathsep + env["PATH"],
        }
    )
    sandbox.mkdir(parents=True)
    writable.parent.mkdir(parents=True, exist_ok=True)
    lock_path = Path(str(writable) + ".lock")
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        result = _run_provision(env, workdir, action, "v2lock")
    assert result.returncode == 75, (result.returncode, result.stderr)
    assert "Writable sandbox" in result.stderr and "busy" in result.stderr
    assert not fresh_home.exists()
    assert not fresh_root.exists()


def test_container_rejects_explicit_state_dir_overlapping_protected_paths(
    tmp_path,
):
    storage = tmp_path / "storage"
    generation = "a" * 16
    deployment_id = "site/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable = (
        environment_dir / "writable" / generation / "shared" / "sandbox"
    )
    home = tmp_path / "safe-home"
    home_base = tmp_path / "base-homes"
    base_env = {
        "PATH": "/usr/bin:/bin",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_CLEAN_IMAGE": "",
        "COMPUTEMCP_IMAGE_DIGEST": "",
        "COMPUTEMCP_ARCHITECTURE": "",
        "COMPUTEMCP_JOB_KIND": "shared",
        "COMPUTEMCP_CLIENT_ID": "",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_CONTAINER_PORT": "0",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
        "COMPUTEMCP_HOST_HOME": str(home),
        "COMPUTEMCP_HOME_BASE": str(home_base),
    }
    for label, bad_state in (
        ("home", str(home)),
        ("home-child", str(home / "state")),
        ("home-base", str(home_base)),
        ("storage-root", str(storage)),
        ("deploy", str(storage / "bundle")),
        ("environment", str(environment_dir)),
        ("image", str(image_dir)),
        ("writable", str(writable)),
        ("storage-ancestor", str(storage.parent)),
    ):
        env = dict(base_env)
        env["COMPUTEMCP_STATE_DIR"] = bad_state
        result = subprocess.run(
            ["bash", str(CONTAINER), "endpoint"],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
            cwd=tmp_path,
        )
        assert result.returncode == 2, (
            label,
            result.stdout,
            result.stderr,
        )
        assert "overlap" in result.stderr, (label, result.stderr)


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ("COMPUTEMCP_RECIPE_BUILD_REVISION", "invalid recipe build revision"),
        ("COMPUTEMCP_BUILD_REVISION", "invalid build revision"),
        ("COMPUTEMCP_BUILD_SETUP_DIGEST", "invalid build setup digest"),
        ("COMPUTEMCP_BUILD_HELPER_REVISION", "invalid build helper revision"),
    ],
)
def test_v2_provision_rejects_trailing_newline_build_identity_before_mutation(
    tmp_path, stubs, fake_slurm_env, field, message
):
    """Provision layout rejects trailing-newline build identity before writes."""
    system = "v2nl"
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, system, job_id="v2nl"
    )
    generation = "f" * 16
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable_root = environment_dir / "writable" / generation
    env.update(
        {
            "COMPUTEMCP_QUEUE": "q1",
            "COMPUTEMCP_ENVIRONMENT": "dev",
            "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
            "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
            "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
            "COMPUTEMCP_IMAGE_DIR": str(image_dir),
            "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
                writable_root / "shared" / "sandbox"
            ),
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_BUILD_LOCATION": "compute",
            "COMPUTEMCP_BUILD_REVISION": "0",
            "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
            "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
        }
    )
    env.pop("COMPUTEMCP_HOME_BASE", None)
    env.pop("COMPUTEMCP_HOST_HOME", None)
    env[field] = env[field] + "\n"
    rejected = _run_provision(env, workdir, "prepare", "v2nl")
    assert rejected.returncode == 2, (
        field,
        rejected.returncode,
        rejected.stdout,
        rejected.stderr,
    )
    assert message in rejected.stderr, rejected.stderr
    assert not Path(f"{storage}-homes").exists()
    job_state = _job_dir(storage, system, "v2nl")
    assert not (job_state / f"srun-{system}.settings").exists()
    assert not (job_state / "home").exists()


def test_direct_v2_fallback_rejects_state_inside_derived_home_base(tmp_path):
    """Derived <storage-root>-homes home_base is validated against STATE_DIR."""
    storage = tmp_path / "storage"
    generation = "a" * 16
    deployment_id = "site/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable = (
        environment_dir / "writable" / generation / "shared" / "sandbox"
    )
    derived_base = Path(f"{storage}-homes") / deployment_id
    env = {
        "PATH": "/usr/bin:/bin",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_CLEAN_IMAGE": "",
        "COMPUTEMCP_IMAGE_DIGEST": "",
        "COMPUTEMCP_ARCHITECTURE": "",
        "COMPUTEMCP_JOB_KIND": "shared",
        "COMPUTEMCP_CLIENT_ID": "",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_STATE_DIR": str(derived_base / "state"),
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_CONTAINER_PORT": "0",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
    }
    result = subprocess.run(
        ["bash", str(CONTAINER), "endpoint"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode == 2, (result.returncode, result.stdout, result.stderr)
    assert "overlap" in result.stderr, result.stderr


def test_container_rejects_trailing_newline_recipe_revision(tmp_path):
    """A revision with a trailing newline must fail layout validation (exit 2)."""
    storage = tmp_path / "storage"
    generation = "a" * 16
    deployment_id = "site/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable = (
        environment_dir / "writable" / generation / "shared" / "sandbox"
    )
    env = {
        "PATH": "/usr/bin:/bin",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation + "\n",
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_CLEAN_IMAGE": "",
        "COMPUTEMCP_IMAGE_DIGEST": "",
        "COMPUTEMCP_ARCHITECTURE": "",
        "COMPUTEMCP_JOB_KIND": "shared",
        "COMPUTEMCP_CLIENT_ID": "",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_STATE_DIR": str(storage / "site" / "state" / "jobs" / "job-1"),
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_CONTAINER_PORT": "0",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
        "COMPUTEMCP_HOST_HOME": str(tmp_path / "safe-home"),
        "COMPUTEMCP_HOME_BASE": str(tmp_path / "base-homes"),
    }
    result = subprocess.run(
        ["bash", str(CONTAINER), "endpoint"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode == 2, (result.returncode, result.stdout, result.stderr)
    assert "invalid recipe build revision" in result.stderr, result.stderr


def test_v2_provision_rejects_explicit_state_dir_and_host_home_overlaps(
    tmp_path, stubs, fake_slurm_env
):
    system = "v2state"
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, system, job_id="v2state"
    )
    generation = "e" * 16
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable_root = environment_dir / "writable" / generation
    env.update(
        {
            "COMPUTEMCP_QUEUE": "q1",
            "COMPUTEMCP_ENVIRONMENT": "dev",
            "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
            "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
            "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
            "COMPUTEMCP_IMAGE_DIR": str(image_dir),
            "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
                writable_root / "shared" / "sandbox"
            ),
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_BUILD_REVISION": "0",
            "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
            "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
        }
    )
    env.pop("COMPUTEMCP_HOME_BASE", None)
    env.pop("COMPUTEMCP_HOST_HOME", None)
    env.pop("COMPUTEMCP_STATE_DIR", None)
    expected_base = Path(f"{storage}-homes/{deployment_id}")
    bad_states = (
        ("home", expected_base / "shared"),
        ("home-base-child", expected_base / "state"),
        ("storage-root", storage),
        ("deploy", storage / "bundle"),
        ("environment", environment_dir),
        ("image", image_dir),
        ("writable", writable_root),
        ("storage-ancestor", storage.parent),
    )
    for label, bad_state in bad_states:
        bad_env = dict(env)
        bad_env["COMPUTEMCP_STATE_DIR"] = str(bad_state)
        rejected = _run_provision(
            bad_env, workdir, "prepare", f"bad-state-{label}"
        )
        assert rejected.returncode == 2, (
            label,
            rejected.returncode,
            rejected.stderr,
        )
        assert "overlap" in rejected.stderr, (label, rejected.stderr)

    bad_host = dict(env)
    bad_host["COMPUTEMCP_HOST_HOME"] = str(environment_dir)
    rejected_host = _run_provision(
        bad_host, workdir, "prepare", "bad-explicit-host-home"
    )
    assert rejected_host.returncode == 2, rejected_host.stderr
    assert "overlap" in rejected_host.stderr, rejected_host.stderr


def _shell_function(script: str, name: str) -> str:
    start = script.index(f"{name}() {{\n")
    pos = start
    while True:
        end = script.index("\n}\n", pos) + 3
        segment = script[start:end]
        skip_to = None
        search_from = 0
        while True:
            match = re.search(r"<<'([A-Za-z_][A-Za-z0-9_]*)'", segment[search_from:])
            if match is None:
                break
            tag = match.group(1)
            opener_end = start + search_from + match.end()
            line_end = script.find("\n", opener_end)
            close = script.find("\n" + tag + "\n", line_end)
            if close == -1:
                break
            if close + len(tag) + 2 > end:
                skip_to = close
                break
            search_from = close + len(tag) + 2 - start
        if skip_to is None:
            return segment
        pos = skip_to


@pytest.mark.parametrize("value", ["$HOME/store", "~/store"])
def test_home_prefix_expands_to_the_physical_home(tmp_path, value):
    """A symlinked home expands to its physical path, accepted by deploy checks."""
    real = tmp_path / "data" / "home"
    real.mkdir(parents=True)
    link = tmp_path / "home"
    link.symlink_to(real)
    script = PROVISION.read_text(encoding="utf-8")
    code = (
        "set -euo pipefail\n"
        + _shell_function(script, "physical_home")
        + _shell_function(script, "expand_home_prefix")
        + 'expand_home_prefix "$1"\n'
    )
    result = subprocess.run(
        ["bash", "-c", code, "probe", value],
        capture_output=True,
        text=True,
        timeout=30,
        env={"PATH": os.environ.get("PATH", ""), "HOME": str(link)},
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == f"{real.resolve()}/store"


@pytest.mark.parametrize(
    ("configured", "expected"),
    [
        ("$HOME/store", "store"),
        ("~/store", "store"),
        (None, ".local/share/computemcp"),
    ],
)
def test_container_expands_storage_root_to_the_physical_home(
    tmp_path, configured, expected
):
    real = tmp_path / "data" / "home"
    real.mkdir(parents=True)
    link = tmp_path / "home"
    link.symlink_to(real)
    script = CONTAINER.read_text(encoding="utf-8")
    start = script.index('STORAGE_ROOT="${COMPUTEMCP_STORAGE_ROOT:-}"')
    end = script.index('SYSTEM_DIR="$STORAGE_ROOT/$SYSTEM"', start)
    code = (
        "set -euo pipefail\n"
        + _shell_function(script, "physical_home")
        + script[start:end]
        + 'printf "%s" "$STORAGE_ROOT"\n'
    )
    env = {"PATH": os.environ.get("PATH", ""), "HOME": str(link)}
    if configured is not None:
        env["COMPUTEMCP_STORAGE_ROOT"] = configured
    result = subprocess.run(
        ["bash", "-c", code],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == f"{real.resolve()}/{expected}"


@pytest.mark.parametrize(
    ("configured_base", "configured_host"),
    [
        ("$HOME/homes", "$HOME/host-home"),
        ("~/homes", "~/host-home"),
    ],
)
def test_provision_expands_home_base_and_host_home_to_the_physical_home(
    tmp_path, configured_base, configured_host
):
    """Direct v2 paths with $HOME/~ expand to one physical target-host root."""
    real = tmp_path / "data" / "home"
    real.mkdir(parents=True)
    link = tmp_path / "home"
    link.symlink_to(real)
    script = PROVISION.read_text(encoding="utf-8")
    start = script.index('STORAGE_ROOT="${COMPUTEMCP_STORAGE_ROOT:-}"')
    end = script.index('SYSTEM_DIR="$STORAGE_ROOT/$SYSTEM"', start)
    code = (
        "set -euo pipefail\n"
        "SYSTEM=test\n"
        + _shell_function(script, "physical_home")
        + _shell_function(script, "expand_home_prefix")
        + script[start:end]
        + 'printf "%s\\n%s\\n" "$COMPUTEMCP_HOME_BASE" "$COMPUTEMCP_HOST_HOME"\n'
    )
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(link),
        "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "storage"),
        "COMPUTEMCP_HOME_BASE": configured_base,
        "COMPUTEMCP_HOST_HOME": configured_host,
    }
    result = subprocess.run(
        ["bash", "-c", code],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        f"{real.resolve()}/homes",
        f"{real.resolve()}/host-home",
    ]


@pytest.mark.parametrize(
    ("configured_base", "configured_host"),
    [
        ("$HOME/homes", "$HOME/host-home"),
        ("~/homes", "~/host-home"),
    ],
)
def test_container_expands_home_base_and_host_home_to_the_physical_home(
    tmp_path, configured_base, configured_host
):
    """The container helper expands the same $HOME/~ paths independently."""
    real = tmp_path / "data" / "home"
    real.mkdir(parents=True)
    link = tmp_path / "home"
    link.symlink_to(real)
    script = CONTAINER.read_text(encoding="utf-8")
    start = script.index('if [ -n "${COMPUTEMCP_HOME_BASE:-}" ]; then')
    end = script.index("# A per-job caller", start)
    code = (
        "set -euo pipefail\n"
        "SYSTEM=test\n"
        'STORAGE_ROOT="/storage"\n'
        + _shell_function(script, "physical_home")
        + script[start:end]
        + 'printf "%s\\n%s\\n" "$COMPUTEMCP_HOME_BASE" "$HOST_HOME"\n'
    )
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(link),
        "COMPUTEMCP_HOME_BASE": configured_base,
        "COMPUTEMCP_HOST_HOME": configured_host,
    }
    result = subprocess.run(
        ["bash", "-c", code],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        f"{real.resolve()}/homes",
        f"{real.resolve()}/host-home",
    ]


def test_provision_and_container_reject_home_prefix_when_home_is_unset(tmp_path):
    """A $HOME/~ home_base or host_home fails clearly when HOME is stripped."""
    provision = PROVISION.read_text(encoding="utf-8")
    start = provision.index('STORAGE_ROOT="${COMPUTEMCP_STORAGE_ROOT:-}"')
    end = provision.index('SYSTEM_DIR="$STORAGE_ROOT/$SYSTEM"', start)
    provision_code = (
        "set -euo pipefail\n"
        "SYSTEM=test\n"
        + _shell_function(provision, "physical_home")
        + _shell_function(provision, "expand_home_prefix")
        + provision[start:end]
    )
    container = CONTAINER.read_text(encoding="utf-8")
    start = container.index('if [ -n "${COMPUTEMCP_HOME_BASE:-}" ]; then')
    end = container.index("# A per-job caller", start)
    container_code = (
        "set -euo pipefail\n"
        "SYSTEM=test\n"
        'STORAGE_ROOT="/storage"\n'
        + _shell_function(container, "physical_home")
        + container[start:end]
    )
    for code in (provision_code, container_code):
        env = {
            "PATH": os.environ.get("PATH", ""),
            "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "storage"),
            "COMPUTEMCP_HOME_BASE": "$HOME/homes",
            "COMPUTEMCP_HOST_HOME": "$HOME/host-home",
        }
        result = subprocess.run(
            ["bash", "-c", code],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
        )
        assert result.returncode == 2, result.stderr
        assert "starts with $HOME" in result.stderr, result.stderr
        assert "HOME is unset" in result.stderr, result.stderr
        assert "unbound variable" not in result.stderr, result.stderr


def _run_install_authorized_key(host_home, public_key="ssh-ed25519 AAAA test"):
    script = CONTAINER.read_text(encoding="utf-8")
    code = (
        "set -euo pipefail\n"
        + _shell_function(script, "install_authorized_key")
        + "\ninstall_authorized_key\n"
    )
    return subprocess.run(
        ["bash", "-c", code],
        capture_output=True,
        text=True,
        timeout=30,
        env={
            "PATH": os.environ.get("PATH", ""),
            "HOST_HOME": str(host_home),
            "COMPUTEMCP_SSH_PUBLIC_KEY": public_key,
        },
    )


def test_install_authorized_key_rejects_symlinked_ssh_directory(tmp_path):
    host_home = tmp_path / "home"
    host_home.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / "authorized_keys"
    sentinel = b"ssh-ed25519 OUTSIDE operator@host\n"
    target.write_bytes(sentinel)
    target.chmod(0o640)
    (host_home / ".ssh").symlink_to(outside, target_is_directory=True)

    result = _run_install_authorized_key(host_home)

    assert result.returncode != 0, (result.stdout, result.stderr)
    assert "cannot install authorized_keys" in result.stderr, result.stderr
    assert (host_home / ".ssh").is_symlink()
    assert target.read_bytes() == sentinel
    assert (target.stat().st_mode & 0o777) == 0o640
    assert sorted(path.name for path in outside.iterdir()) == ["authorized_keys"]


def test_install_authorized_key_rejects_symlinked_authorized_keys(tmp_path):
    host_home = tmp_path / "home"
    ssh_dir = host_home / ".ssh"
    ssh_dir.mkdir(parents=True)
    outside = tmp_path / "operator-authorized_keys"
    sentinel = b"ssh-ed25519 OUTSIDE operator@host\n"
    outside.write_bytes(sentinel)
    outside.chmod(0o640)
    (ssh_dir / "authorized_keys").symlink_to(outside)

    result = _run_install_authorized_key(host_home)

    assert result.returncode != 0, (result.stdout, result.stderr)
    assert "symlink" in result.stderr, result.stderr
    assert (ssh_dir / "authorized_keys").is_symlink()
    assert outside.read_bytes() == sentinel
    assert (outside.stat().st_mode & 0o777) == 0o640
    assert sorted(path.name for path in ssh_dir.iterdir()) == ["authorized_keys"]


def test_install_authorized_key_replaces_regular_file_and_backs_up(tmp_path):
    host_home = tmp_path / "home"
    ssh_dir = host_home / ".ssh"
    ssh_dir.mkdir(parents=True)
    auth = ssh_dir / "authorized_keys"
    old = b"ssh-ed25519 OLD operator@host\n"
    auth.write_bytes(old)
    auth.chmod(0o644)

    result = _run_install_authorized_key(host_home)

    assert result.returncode == 0, (result.stdout, result.stderr)
    assert not auth.is_symlink()
    assert auth.read_text(encoding="utf-8") == "ssh-ed25519 AAAA test\n"
    assert (auth.stat().st_mode & 0o777) == 0o600
    assert (ssh_dir.stat().st_mode & 0o777) == 0o700
    backups = sorted(ssh_dir.glob("authorized_keys.backup.*"))
    assert len(backups) == 1, backups
    assert backups[0].read_bytes() == old
    assert (backups[0].stat().st_mode & 0o777) == 0o600
    assert sorted(path.name for path in ssh_dir.iterdir()) == sorted(
        ["authorized_keys", backups[0].name]
    )


def _write_v2_defer_apptainer_stub(app_bin: Path, app_log: Path) -> None:
    app_bin.mkdir(parents=True, exist_ok=True)
    apptainer = app_bin / "apptainer"
    apptainer.write_text(
        textwrap.dedent(
            f"""\
            #!/usr/bin/env bash
            set -euo pipefail
            printf 'apptainer %s\\n' "$*" >> {app_log}
            case "$1" in
              --version) echo "apptainer version 1.6.1"; exit 0 ;;
              build)
                SANDBOX_DIR=""
                shift
                while [ $# -gt 0 ]; do
                  case "$1" in
                    --sandbox) SANDBOX_DIR="$2"; shift 2 ;;
                    *) shift ;;
                  esac
                done
                [ -n "$SANDBOX_DIR" ]
                mkdir -p "$SANDBOX_DIR/usr/bin" "$SANDBOX_DIR/usr/sbin" \\
                    "$SANDBOX_DIR/usr/lib/openssh" "$SANDBOX_DIR/etc/dropbear" \\
                    "$SANDBOX_DIR/.singularity.d"
                for rel in usr/bin/fakeroot usr/sbin/dropbear usr/lib/openssh/sftp-server; do
                  printf '#!/bin/sh\\nexit 0\\n' > "$SANDBOX_DIR/$rel"
                  chmod 755 "$SANDBOX_DIR/$rel"
                done
                printf 'not-a-real-key\\n' > "$SANDBOX_DIR/etc/dropbear/dropbear_ed25519_host_key"
                printf 'root:x:0:0:root:/root:/bin/bash\\nubuntu:x:1000:1000:ubuntu:/home/ubuntu:/bin/bash\\n' > "$SANDBOX_DIR/etc/passwd"
                printf 'root:*:19000:0:99999:7:::\\nubuntu:*:19000:0:99999:7:::\\n' > "$SANDBOX_DIR/etc/shadow"
                printf 'root:x:0:\\nubuntu:x:1000:\\n' > "$SANDBOX_DIR/etc/group"
                printf '/bin/sh\\n/bin/bash\\n' > "$SANDBOX_DIR/etc/shells"
                exit 0 ;;
              exec) echo 1000; exit 0 ;;
              instance) exit 0 ;;
              *) exit 0 ;;
            esac
            """
        ),
        encoding="utf-8",
    )
    apptainer.chmod(0o755)


def test_headless_data_prepare_defers_apptainer_writable_mutation(
    tmp_path, stubs, fake_slurm_env
):
    """Login prepare of a queued headless data job must not contend for the
    writable sandbox lock; it verifies the template only and leaves writable
    and home trees for the compute node after the activation gate."""
    system = "v2defer"
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, system, job_id="v2defer-base"
    )
    generation = "e" * 16
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    sandbox = image_dir / "sandbox"
    writable = (
        environment_dir
        / "writable"
        / generation
        / "agents"
        / "alpaka"
        / "sandbox"
    )
    home_base = tmp_path / "v2defer-homes"
    app_bin = tmp_path / "v2defer-apptainer"
    app_log = tmp_path / "apptainer.log"
    _write_v2_defer_apptainer_stub(app_bin, app_log)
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
    env.update(
        {
            "COMPUTEMCP_QUEUE": "q1",
            "COMPUTEMCP_ENVIRONMENT": "dev",
            "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
            "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
            "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
            "COMPUTEMCP_IMAGE_DIR": str(image_dir),
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_BUILD_LOCATION": "login",
            "COMPUTEMCP_BUILD_REVISION": "0",
            "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
            "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CLIENT_ID": "alpaka",
            "COMPUTEMCP_HOME_BASE": str(home_base),
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_RUN_PAYLOAD": payload,
            "COMPUTEMCP_LOCK_WAIT_SECONDS": "1",
            "PATH": str(app_bin) + os.pathsep + env["PATH"],
        }
    )
    baseline = _run_provision(env, workdir, "prepare", "v2defer-base")
    assert baseline.returncode == 0, baseline.stderr
    assert (sandbox / "etc/passwd").is_file()
    assert (writable / "etc/passwd").is_file()
    snapshot = {
        rel: (writable / rel).read_bytes()
        for rel in (
            "etc/passwd",
            "usr/local/bin/computemcp-ubuntu-shell",
            ".singularity.d/startscript",
        )
        if (writable / rel).exists()
    }
    assert snapshot, list(writable.rglob("*"))
    log_before = app_log.read_text(encoding="utf-8")
    fresh_home = home_base / "agents" / "alpaka" / "deferred-fresh"
    lock_path = Path(str(writable) + ".lock")
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        deferred_env = dict(env)
        deferred_env.update(
            {
                "COMPUTEMCP_JOB_ID": "v2defer-deferred",
                "COMPUTEMCP_CLEAN_HOME": "deferred-fresh",
                "COMPUTEMCP_DEFER_APPTAINER_WRITABLE": "1",
            }
        )
        deferred = _run_provision(
            deferred_env, workdir, "prepare", "v2defer-deferred"
        )
        assert deferred.returncode == 0, deferred.stderr
        deferred_job_dir = _job_dir(storage, system, "v2defer-deferred")
        settings = deferred_job_dir / f"srun-{system}.settings"
        assert settings.is_file()
        assert (deferred_job_dir / "writable-deferred").is_file()
        assert not fresh_home.exists(), list(home_base.rglob("*"))
        assert {
            rel: (writable / rel).read_bytes() for rel in snapshot
        } == snapshot
        assert app_log.read_text(encoding="utf-8") == log_before

        refused_env = dict(env)
        refused_env.update(
            {
                "COMPUTEMCP_JOB_ID": "v2defer-refused",
                "COMPUTEMCP_CLEAN_HOME": "deferred-fresh",
            }
        )
        refused = _run_provision(
            refused_env, workdir, "prepare", "v2defer-refused"
        )

        interactive_env = dict(env)
        interactive_env.pop("COMPUTEMCP_RUN_MODE", None)
        interactive_env.pop("COMPUTEMCP_RUN_PAYLOAD", None)
        interactive_env.update(
            {
                "COMPUTEMCP_JOB_ID": "v2defer-interactive",
                "COMPUTEMCP_CLEAN_HOME": "deferred-interactive",
                "COMPUTEMCP_DEFER_APPTAINER_WRITABLE": "1",
            }
        )
        interactive = _run_provision(
            interactive_env, workdir, "prepare", "v2defer-interactive"
        )
        assert interactive.returncode == 0, interactive.stderr
        interactive_job_dir = _job_dir(storage, system, "v2defer-interactive")
        assert (interactive_job_dir / f"srun-{system}.settings").is_file()
        assert (interactive_job_dir / "writable-deferred").is_file()
        interactive_home = (
            home_base / "agents" / "alpaka" / "deferred-interactive"
        )
        assert not interactive_home.exists(), list(home_base.rglob("*"))
        assert {
            rel: (writable / rel).read_bytes() for rel in snapshot
        } == snapshot

        interactive_refused_env = dict(env)
        interactive_refused_env.pop("COMPUTEMCP_RUN_MODE", None)
        interactive_refused_env.pop("COMPUTEMCP_RUN_PAYLOAD", None)
        interactive_refused_env.update(
            {
                "COMPUTEMCP_JOB_ID": "v2defer-interactive-refused",
                "COMPUTEMCP_CLEAN_HOME": "deferred-interactive",
            }
        )
        interactive_refused = _run_provision(
            interactive_refused_env,
            workdir,
            "prepare",
            "v2defer-interactive-refused",
        )
    assert refused.returncode == 75, (refused.returncode, refused.stderr)
    assert "Writable sandbox" in refused.stderr and "busy" in refused.stderr
    assert not fresh_home.exists(), list(home_base.rglob("*"))
    assert interactive_refused.returncode == 75, (
        interactive_refused.returncode,
        interactive_refused.stderr,
    )
    assert (
        "Writable sandbox" in interactive_refused.stderr
        and "busy" in interactive_refused.stderr
    )
    assert not interactive_home.exists(), list(home_base.rglob("*"))


def test_interactive_data_prepare_without_template_defers_home_mutation(
    tmp_path, stubs, fake_slurm_env
):
    """A deferred interactive data job with a missing template must not create
    or mutate HOST_HOME on login; compute-node configure prepares it after the
    activation gate."""
    system = "v2deferfresh"
    workdir, storage, env = _fake_env(
        tmp_path, stubs, fake_slurm_env, system, job_id="v2defer-fresh-login"
    )
    generation = "f" * 16
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    sandbox = image_dir / "sandbox"
    writable = (
        environment_dir
        / "writable"
        / generation
        / "agents"
        / "alpaka"
        / "sandbox"
    )
    home_base = tmp_path / "v2defer-fresh-homes"
    app_bin = tmp_path / "v2defer-fresh-apptainer"
    app_log = tmp_path / "fresh-apptainer.log"
    _write_v2_defer_apptainer_stub(app_bin, app_log)
    env.pop("COMPUTEMCP_RUN_MODE", None)
    env.pop("COMPUTEMCP_RUN_PAYLOAD", None)
    env.update(
        {
            "COMPUTEMCP_QUEUE": "q1",
            "COMPUTEMCP_ENVIRONMENT": "dev",
            "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
            "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
            "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
            "COMPUTEMCP_IMAGE_DIR": str(image_dir),
            "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_BUILD_LOCATION": "login",
            "COMPUTEMCP_BUILD_REVISION": "0",
            "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
            "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CLIENT_ID": "alpaka",
            "COMPUTEMCP_HOME_BASE": str(home_base),
            "COMPUTEMCP_DEFER_APPTAINER_WRITABLE": "1",
            "COMPUTEMCP_LOCK_WAIT_SECONDS": "1",
            "PATH": str(app_bin) + os.pathsep + env["PATH"],
        }
    )
    writable.parent.mkdir(parents=True, mode=0o700)
    lock_path = Path(str(writable) + ".lock")
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        login = _run_provision(
            env, workdir, "prepare", "v2defer-fresh-login"
        )
    assert login.returncode == 0, login.stderr
    assert (sandbox / "etc/passwd").is_file()
    assert (sandbox / "etc/computemcp/runtime-contract").is_file()
    assert (sandbox / ".singularity.d/startscript").is_file()
    assert "computemcp-ubuntu-shell" in (
        sandbox / "etc/passwd"
    ).read_text(encoding="utf-8")
    assert not writable.exists()
    assert not home_base.exists(), list(home_base.rglob("*"))

    compute_env = dict(env)
    compute_env.pop("COMPUTEMCP_DEFER_APPTAINER_WRITABLE", None)
    compute_env["COMPUTEMCP_JOB_ID"] = "v2defer-fresh-compute"
    compute = _run_provision(
        compute_env, workdir, "prepare", "v2defer-fresh-compute"
    )
    assert compute.returncode == 0, compute.stderr
    assert (writable / "etc/computemcp/runtime-contract").is_file()
    authorized_keys = (
        home_base / "agents" / "alpaka" / ".ssh" / "authorized_keys"
    )
    assert authorized_keys.is_file()
    assert "ssh-ed25519" in authorized_keys.read_text(encoding="utf-8")

# --- derived clean settings, exports and shell validation gates -------------


def _clean_v2_provision_env(
    tmp_path,
    stubs,
    system,
    *,
    root_mode="clean",
    clean_source="",
    derived_rev="",
    clean_image="",
    digest="",
):
    workdir = tmp_path / system
    workdir.mkdir()
    storage = workdir / "storage"
    env = _base_env(system, storage, _free_port())
    app_bin = tmp_path / f"{system}-appbin"
    app_bin.mkdir()
    apptainer_stub = app_bin / "apptainer"
    apptainer_stub.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    apptainer_stub.chmod(0o755)
    env["PATH"] = str(app_bin) + os.pathsep + stubs.direct.shell_path
    generation = "a" * 16
    deployment_id = f"{system}/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    env.update(
        {
            "COMPUTEMCP_QUEUE": "q1",
            "COMPUTEMCP_ENVIRONMENT": "dev",
            "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
            "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
            "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
            "COMPUTEMCP_IMAGE_DIR": str(image_dir),
            "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
                environment_dir / "writable" / generation / "shared" / "sandbox"
            ),
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_ROOT_MODE": root_mode,
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_BUILD_LOCATION": "login",
            "COMPUTEMCP_BUILD_REVISION": "0",
            "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
            "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_HOME_BASE": str(tmp_path / f"{system}-homes"),
            "COMPUTEMCP_CLEAN_SOURCE": clean_source,
            "COMPUTEMCP_DERIVED_SOURCE_REVISION": derived_rev,
            "COMPUTEMCP_CLEAN_IMAGE": clean_image,
            "COMPUTEMCP_IMAGE_DIGEST": digest,
        }
    )
    return workdir, storage, env


def test_provision_clean_source_exports_and_settings_only_for_clean(tmp_path, stubs):
    bundle = tmp_path / "clean-settings-bundle"
    shutil.copytree(
        BUNDLE_DIR,
        bundle,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    log = tmp_path / "clean-settings-container.log"
    stub = bundle / "computemcp-container.sh"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "printf '%s|%s|%s\\n' \"${1:-}\" "
        "\"${COMPUTEMCP_CLEAN_SOURCE-}\" "
        "\"${COMPUTEMCP_DERIVED_SOURCE_REVISION-}\" "
        f">> {shlex.quote(str(log))}\n"
        "exit 0\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)

    revision = "sha256:" + "b" * 32
    clean_workdir, clean_storage, clean_env = _clean_v2_provision_env(
        tmp_path,
        stubs,
        "cleansrc",
        root_mode="clean",
        clean_source="derived",
        derived_rev=revision,
    )
    clean_result = subprocess.run(
        [
            "bash",
            str(bundle / "computemcp-provision.sh"),
            "prepare",
            "cleanjob",
        ],
        capture_output=True,
        text=True,
        timeout=120,
        env=clean_env,
        cwd=clean_workdir,
    )
    assert clean_result.returncode == 0, clean_result.stderr
    clean_log = log.read_text(encoding="utf-8").splitlines()
    assert clean_log == [f"configure|derived|{revision}"], clean_log
    clean_settings = Path(
        next(
            line.split(" ", 1)[1]
            for line in clean_result.stdout.splitlines()
            if line.startswith("SETTINGS_PATH ")
        ).strip()
    )
    clean_text = clean_settings.read_text(encoding="utf-8")
    assert "export COMPUTEMCP_CLEAN_SOURCE=" in clean_text
    assert "export COMPUTEMCP_DERIVED_SOURCE_REVISION=" in clean_text
    roundtrip = subprocess.run(
        [
            "bash",
            "-c",
            f"source {shlex.quote(str(clean_settings))}; "
            "printf '%s|%s|%s' \"$COMPUTEMCP_ROOT_MODE\" "
            "\"$COMPUTEMCP_CLEAN_SOURCE\" "
            "\"$COMPUTEMCP_DERIVED_SOURCE_REVISION\"",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert roundtrip.returncode == 0, roundtrip.stderr
    assert roundtrip.stdout == f"clean|derived|{revision}"

    fake_workdir, fake_storage, fake_env = _clean_v2_provision_env(
        tmp_path,
        stubs,
        "fakesrc",
        root_mode="fakeroot",
        clean_source="",
        derived_rev="",
    )
    fake_result = subprocess.run(
        [
            "bash",
            str(bundle / "computemcp-provision.sh"),
            "prepare",
            "fakejob",
        ],
        capture_output=True,
        text=True,
        timeout=120,
        env=fake_env,
        cwd=fake_workdir,
    )
    assert fake_result.returncode == 0, fake_result.stderr
    fake_log = log.read_text(encoding="utf-8").splitlines()
    fake_action, fake_clean, fake_rev = fake_log[-1].split("|")
    assert fake_action in ("build", "configure"), fake_log
    assert fake_clean == "" and fake_rev == "", fake_log
    fake_settings = Path(
        next(
            line.split(" ", 1)[1]
            for line in fake_result.stdout.splitlines()
            if line.startswith("SETTINGS_PATH ")
        ).strip()
    )
    fake_text = fake_settings.read_text(encoding="utf-8")
    assert "COMPUTEMCP_CLEAN_SOURCE" not in fake_text
    assert "COMPUTEMCP_DERIVED_SOURCE_REVISION" not in fake_text


@pytest.mark.parametrize(
    ("label", "root_mode", "clean_source", "derived_rev", "keyword"),
    [
        ("invalid-source", "clean", "bogus", "", "CLEAN_SOURCE"),
        (
            "invalid-revision",
            "clean",
            "derived",
            "sha256:not-hex",
            "derived-source-revision",
        ),
        (
            "derived-fakeroot",
            "fakeroot",
            "derived",
            "sha256:" + "b" * 32,
            "root mode clean",
        ),
    ],
)
def test_provision_rejects_invalid_clean_source_settings(
    tmp_path, stubs, label, root_mode, clean_source, derived_rev, keyword
):
    workdir, storage, env = _clean_v2_provision_env(
        tmp_path,
        stubs,
        f"bad{label}",
        root_mode=root_mode,
        clean_source=clean_source,
        derived_rev=derived_rev,
        clean_image=(
            "/tmp/clean.sif"
            if root_mode == "clean" and clean_source != "derived"
            else ""
        ),
        digest=(
            "sha256:" + "e" * 64
            if root_mode == "clean" and clean_source != "derived"
            else ""
        ),
    )
    result = _raw_run_provision(env, workdir, "prepare", "badclean")
    assert result.returncode == 2, (label, result.returncode, result.stderr)
    assert keyword in result.stderr, (label, result.stderr)


def _clean_container_gate_env(tmp_path):
    storage = tmp_path / "storage"
    generation = "a" * 16
    deployment_id = "site/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable = environment_dir / "writable" / generation / "shared" / "sandbox"
    env = {
        "PATH": "/usr/bin:/bin",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_CLEAN_IMAGE": "",
        "COMPUTEMCP_IMAGE_DIGEST": "",
        "COMPUTEMCP_ARCHITECTURE": "",
        "COMPUTEMCP_JOB_KIND": "shared",
        "COMPUTEMCP_CLIENT_ID": "",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_BUILD_REVISION": "0",
        "COMPUTEMCP_BUILD_SETUP_DIGEST": "sha256:" + "c" * 64,
        "COMPUTEMCP_BUILD_HELPER_REVISION": "sha256:" + "d" * 64,
        "COMPUTEMCP_STATE_DIR": str(storage / "site" / "state" / "jobs" / "job-1"),
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_CONTAINER_PORT": "0",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
        "COMPUTEMCP_HOST_HOME": str(tmp_path / "host-home"),
        "COMPUTEMCP_HOME_BASE": str(tmp_path / "home-base"),
    }
    return env


@pytest.mark.parametrize(
    ("label", "updates", "keyword"),
    [
        (
            "derived-with-clean-image",
            {
                "COMPUTEMCP_ROOT_MODE": "clean",
                "COMPUTEMCP_CLEAN_SOURCE": "derived",
                "COMPUTEMCP_DERIVED_SOURCE_REVISION": "sha256:" + "b" * 32,
                "COMPUTEMCP_CLEAN_IMAGE": "/tmp/base.sif",
            },
            "COMPUTEMCP_CLEAN_IMAGE",
        ),
        (
            "derived-without-revision",
            {
                "COMPUTEMCP_ROOT_MODE": "clean",
                "COMPUTEMCP_CLEAN_SOURCE": "derived",
                "COMPUTEMCP_DERIVED_SOURCE_REVISION": "",
            },
            "COMPUTEMCP_DERIVED_SOURCE_REVISION",
        ),
        (
            "derived-on-fakeroot",
            {
                "COMPUTEMCP_ROOT_MODE": "fakeroot",
                "COMPUTEMCP_CLEAN_SOURCE": "derived",
                "COMPUTEMCP_DERIVED_SOURCE_REVISION": "sha256:" + "b" * 32,
            },
            "root mode clean",
        ),
        (
            "operator-empty-digest-legacy",
            {
                "COMPUTEMCP_ROOT_MODE": "clean",
                "COMPUTEMCP_CLEAN_SOURCE": "operator",
                "COMPUTEMCP_CLEAN_IMAGE": "/tmp/base.sif",
                "COMPUTEMCP_IMAGE_DIGEST": "",
            },
            "COMPUTEMCP_IMAGE_DIGEST",
        ),
        (
            "operator-inferred-empty-digest-legacy",
            {
                "COMPUTEMCP_ROOT_MODE": "clean",
                "COMPUTEMCP_CLEAN_IMAGE": "/tmp/base.sif",
                "COMPUTEMCP_IMAGE_DIGEST": "",
            },
            "COMPUTEMCP_IMAGE_DIGEST",
        ),
    ],
)
def test_container_rejects_clean_source_gate_errors(tmp_path, label, updates, keyword):
    env = _clean_container_gate_env(tmp_path)
    if label in (
        "operator-empty-digest-legacy",
        "operator-inferred-empty-digest-legacy",
    ):
        for key in (
            "COMPUTEMCP_QUEUE",
            "COMPUTEMCP_ENVIRONMENT",
            "COMPUTEMCP_DEPLOYMENT_ID",
            "COMPUTEMCP_RECIPE_BUILD_REVISION",
            "COMPUTEMCP_ENVIRONMENT_DIR",
            "COMPUTEMCP_IMAGE_DIR",
        ):
            env.pop(key, None)
    env.update(updates)
    result = subprocess.run(
        ["bash", str(CONTAINER), "endpoint"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode == 2, (label, result.returncode, result.stderr)
    assert keyword in result.stderr, (label, result.stderr)

