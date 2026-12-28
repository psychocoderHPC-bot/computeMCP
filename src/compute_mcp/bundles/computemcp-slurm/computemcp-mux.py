#!/usr/bin/env python3
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Login-node multiplexer helper for the computeMCP single-channel proxy.

The gateway runs this file as a user process on the login node over one binary
SSH session channel (stdin/stdout, no PTY).  It speaks the frame protocol
implemented by ``compute_mcp.mux`` on the gateway side.  Legacy ``OPEN``
messages dial the local job relay endpoint named by the gateway and pump opaque
bytes in both directions with credit flow control, directional EOF and reset.

Protocol version 3 (minimum 3) adds negotiated capabilities
and typed ``OPEN`` messages carrying ``kind`` and ``request_id`` for the fixed
managed operations ``INSPECT``, ``TEST_ONLY``, ``SUBMIT``, ``OBSERVE`` and
``CANCEL``.  A typed stream is dispatched to the fixed sibling helper
``computemcp-slurm-ops.py`` over stdin/stdout with a clean environment; there is
no generic exec path, no shell, no extra login session and no fallback to a
live submission.  Older protocol peers are rejected during handshake.

This helper must run on a login node, so it is deliberately standard-library
only and compatible with Python 3.8.  Usage::

    computemcp-mux.py
    computemcp-mux.py --fd 3

Each relay ``OPEN`` names the job's relay endpoint itself: the gateway knows
every job's endpoint and sends it in the frame, so the helper needs no file
shared with the gateway host.  An endpoint may be ``"127.0.0.1:PORT"`` or
``{"host": "127.0.0.1", "port": PORT}``.  Hosts must be loopback; the helper
never dials an arbitrary destination and never shells out.
"""

import argparse
import asyncio
import contextlib
import errno
import ipaddress
import json
import os
import re
import signal
import socket
import stat
import struct
import sys

MIN_PYTHON = (3, 8)
PROTOCOL_VERSION = 3
MIN_PROTOCOL_VERSION = 3

TYPED_OPERATIONS = frozenset(
    (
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
    )
)
RELAY_STREAM_KIND = "relay"

HELPER_SYSTEM_PATH = "/usr/local/bin:/usr/bin:/bin"
HELPER_TOOLS_DIR_ENV = "COMPUTEMCP_SLURM_TOOLS_DIR"
HELPER_PATH_ENV = "COMPUTEMCP_SLURM_PATH"
HELPER_SLURM_CONF_ENV = "COMPUTEMCP_SLURM_CONF"
HELPER_SAFE_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
HELPER_SCRIPT_NAME = "computemcp-slurm-ops.py"
MAX_TYPED_REQUEST_BYTES = 65536
MAX_TYPED_RESPONSE_BYTES = 256 * 1024
MAX_TYPED_STDERR_BYTES = 16 * 1024
TYPED_DEFAULT_TIMEOUT = 15.0
TYPED_LIFECYCLE_DEFAULT_TIMEOUT = 900.0
TYPED_TIMEOUT_GRACE = 5.0
TYPED_MAX_REQUEST_TIMEOUT = 7200.0
TYPED_MAX_TIMEOUT = 7205.0
TYPED_KILL_GRACE = 2.0
MAX_TYPED_STREAMS = 32
TYPED_LIFECYCLE_OPERATIONS = frozenset(
    ("SUBMIT", "ATTACH", "DETACH", "OBSERVE", "CANCEL")
)

HEADER = struct.Struct("!BBHII")
HEADER_SIZE = HEADER.size

VERSION = 0x01
OPEN = 0x02
OPEN_OK = 0x03
OPEN_ERR = 0x04
CREDIT = 0x05
EOF = 0x06
RESET = 0x07
PING = 0x08
PONG = 0x09
DATA = 0x10

MAX_DATA_FRAME = 65536
MAX_CONTROL_PAYLOAD = 1024 * 1024
ABSOLUTE_MAX_PAYLOAD = 16 * 1024 * 1024
RECV_WINDOW = 256 * 1024
CREDIT_THRESHOLD = 64 * 1024
CONNECT_TIMEOUT = 10.0


class ProtocolError(Exception):
    """The gateway violated the wire protocol."""


def check_python(version_info):
    """Abort with a clear message when the interpreter is too old."""
    major = version_info[0]
    minor = version_info[1]
    if (major, minor) < MIN_PYTHON:
        sys.stderr.write(
            "computemcp-mux: Python >= %d.%d is required, found %d.%d. "
            "Load a suitable Python module on the login node before launching "
            "the helper.\n"
            % (MIN_PYTHON[0], MIN_PYTHON[1], major, minor)
        )
        raise SystemExit(2)


def _require_loopback(host):
    if host == "localhost":
        return
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        raise ValueError(
            "relay endpoint host must be a loopback IP literal or localhost"
        )
    if not address.is_loopback:
        raise ValueError("relay endpoint host is not loopback: %s" % host)


def parse_endpoint(value):
    """Return ``(host, port)`` for a relay endpoint, rejecting non-loopback."""
    port_text = None
    if isinstance(value, str):
        host, sep, port_text = value.rpartition(":")
        if not sep:
            raise ValueError("endpoint must be 'host:port'")
    elif isinstance(value, dict):
        host = value.get("host", "127.0.0.1")
        if "port" not in value:
            raise ValueError("endpoint object has no port")
        port_text = str(value["port"])
    elif isinstance(value, (list, tuple)) and len(value) == 2:
        host = value[0]
        port_text = str(value[1])
    else:
        raise ValueError("unsupported endpoint value")
    if not host:
        host = "127.0.0.1"
    if not isinstance(host, str):
        raise ValueError("endpoint host must be a string")
    try:
        port = int(port_text)
    except (TypeError, ValueError):
        raise ValueError("endpoint port is not an integer")
    if not 1 <= port <= 65535:
        raise ValueError("endpoint port out of range")
    _require_loopback(host)
    return host, port


def encode_frame(frame_type, stream_id, payload=b"", version=PROTOCOL_VERSION):
    return HEADER.pack(
        version, frame_type, 0, stream_id, len(payload)
    ) + payload


async def read_exactly(reader, count):
    readexactly = getattr(reader, "readexactly", None)
    if readexactly is not None:
        try:
            return await readexactly(count)
        except asyncio.IncompleteReadError:
            return None
    chunks = []
    remaining = count
    while remaining:
        chunk = await reader.read(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _parse_json(payload):
    try:
        body = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ProtocolError("invalid control payload: %s" % exc)
    if not isinstance(body, dict):
        raise ProtocolError("control payload is not a JSON object")
    return body


def _short(text, limit=200):
    text = " ".join(str(text).split())
    if len(text) > limit:
        text = text[: limit - 3] + "..."
    return text


def _result_bytes(status, code, parser_version="transport", remote_cost=0):
    """Encode one fixed RemoteResult JSON object for a typed stream."""
    body = {
        "status": status,
        "code": code,
        "records": [],
        "observed_at": None,
        "parser_version": parser_version,
        "remote_cost": int(remote_cost),
    }
    return (
        json.dumps(body, separators=(",", ":"), sort_keys=True) + "\n"
    ).encode("utf-8")


def _parse_request_object_loose(data):
    """Parse a request only for local guard checks; the helper validates it."""
    try:
        value = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _request_operation(data):
    obj = _parse_request_object_loose(data)
    if obj is None:
        return None
    op = obj.get("op")
    return op if isinstance(op, str) else None


def _request_timeout(data):
    """Return the helper wall-clock bound for one typed request.

    A validated integer ``timeout_s`` is honored for every typed operation
    that carries it, bounded by the transport maximum plus grace.  When it is
    absent or invalid the operation's safe default applies: managed lifecycle
    operations (SUBMIT/ATTACH/DETACH and OBSERVE/CANCEL, whose squeue+sacct
    verification can exceed a single 15 s query budget) default to the 900 s
    lifecycle budget, while bounded one-query operations keep the 15 s
    transport default.
    """
    obj = _parse_request_object_loose(data)
    op = obj.get("op") if obj is not None else None
    if isinstance(op, str) and op in TYPED_LIFECYCLE_OPERATIONS:
        default_timeout = min(
            TYPED_MAX_TIMEOUT,
            TYPED_LIFECYCLE_DEFAULT_TIMEOUT + TYPED_TIMEOUT_GRACE,
        )
    else:
        default_timeout = TYPED_DEFAULT_TIMEOUT
    if obj is not None:
        timeout_s = obj.get("timeout_s")
        if (
            type(timeout_s) is int
            and 1 <= timeout_s <= TYPED_MAX_REQUEST_TIMEOUT
        ):
            return min(TYPED_MAX_TIMEOUT, float(timeout_s) + TYPED_TIMEOUT_GRACE)
    return default_timeout


def _validate_trusted_directory(path, env_name):
    """Reject symlinked, foreign-owned or writable trusted PATH components.

    Every component from ``/`` to ``path`` must be a real directory owned by
    root or the current user and must not be group/world writable.  A
    root-owned sticky ancestor (notably ``/tmp``) is allowed for temporary
    operator/test trees; the final PATH entry must never be group/world
    writable.  ``lstat`` checks feed a reopen walk relative to the parent
    descriptor with ``O_NOFOLLOW|O_DIRECTORY`` and a second ``fstat`` check, so
    symlinks at any level are rejected.  Same-uid/root races after validation
    remain trusted; unprivileged users cannot replace a validated component
    because ownership and write bits are enforced.
    """
    parts = [part for part in path.split("/") if part]
    current_uid = os.getuid()

    def check(st, component, is_final):
        if stat.S_ISLNK(st.st_mode):
            raise ValueError(
                "%s must not contain symlinks: %s" % (env_name, component)
            )
        if not stat.S_ISDIR(st.st_mode):
            raise ValueError(
                "%s must reference existing directories: %s"
                % (env_name, component)
            )
        if st.st_uid not in (0, current_uid):
            raise ValueError(
                "%s directories must be owned by the current user or root: %s"
                % (env_name, component)
            )
        if st.st_mode & 0o022:
            if not (
                not is_final
                and st.st_uid == 0
                and (st.st_mode & stat.S_ISVTX)
            ):
                raise ValueError(
                    "%s directories must not be group or world writable: %s"
                    % (env_name, component)
                )

    current = ""
    if not parts:
        try:
            st = os.lstat("/")
        except OSError:
            raise ValueError("%s cannot be inspected" % env_name)
        check(st, "/", True)
    else:
        for index, part in enumerate(parts):
            current += "/" + part
            try:
                st = os.lstat(current)
            except FileNotFoundError:
                raise ValueError(
                    "%s must reference existing directories" % env_name
                )
            except OSError:
                raise ValueError("%s cannot be inspected" % env_name)
            check(st, current, index == len(parts) - 1)
    try:
        if os.path.realpath(path) != path:
            raise ValueError("%s must not traverse symlinks" % env_name)
    except OSError:
        raise ValueError("%s cannot be inspected" % env_name)
    open_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_CLOEXEC", 0)
    )
    try:
        fd = os.open(
            "/",
            os.O_RDONLY
            | getattr(os, "O_DIRECTORY", 0)
            | getattr(os, "O_CLOEXEC", 0),
        )
    except OSError:
        raise ValueError("%s cannot be inspected" % env_name)
    try:
        for index, part in enumerate(parts):
            try:
                next_fd = os.open(part, open_flags, dir_fd=fd)
            except FileNotFoundError:
                raise ValueError(
                    "%s must reference existing directories" % env_name
                )
            except OSError as exc:
                if getattr(exc, "errno", None) == errno.ELOOP:
                    raise ValueError(
                        "%s must not contain symlinks" % env_name
                    )
                raise ValueError("%s cannot be inspected" % env_name)
            try:
                fst = os.fstat(next_fd)
                check(
                    fst,
                    "/" + "/".join(parts[: index + 1]),
                    index == len(parts) - 1,
                )
            except BaseException:
                os.close(next_fd)
                raise
            os.close(fd)
            fd = next_fd
        if not parts:
            try:
                fst = os.fstat(fd)
            except OSError:
                raise ValueError("%s cannot be inspected" % env_name)
            check(fst, "/", True)
    finally:
        os.close(fd)


def build_helper_environment():
    """Return the fixed child environment allowlist for the typed helper."""
    env = {
        "PATH": HELPER_SYSTEM_PATH,
        "LANG": "C",
        "LC_ALL": "C",
    }
    tools_dir = os.environ.get(HELPER_TOOLS_DIR_ENV)
    if tools_dir is not None:
        if (
            not isinstance(tools_dir, str)
            or not tools_dir
            or not tools_dir.startswith("/")
            or ":" in tools_dir
            or "\x00" in tools_dir
            or "\n" in tools_dir
            or "\r" in tools_dir
        ):
            raise ValueError(
                "%s must be one absolute directory" % HELPER_TOOLS_DIR_ENV
            )
        _validate_trusted_directory(tools_dir, HELPER_TOOLS_DIR_ENV)
        env[HELPER_TOOLS_DIR_ENV] = tools_dir
    site_path = os.environ.get(HELPER_PATH_ENV)
    if site_path is not None:
        if (
            not isinstance(site_path, str)
            or not site_path
            or len(site_path) > 4096
            or "\x00" in site_path
            or "\n" in site_path
            or "\r" in site_path
        ):
            raise ValueError(
                "%s must be a colon-separated absolute path" % HELPER_PATH_ENV
            )
        for part in site_path.split(":"):
            if (
                not part
                or len(part) > 1024
                or not part.startswith("/")
                or not HELPER_SAFE_PATH_RE.match(part)
                or any(
                    seg in ("", ".", "..") for seg in part.split("/")[1:]
                )
            ):
                raise ValueError(
                    "%s must be a colon-separated absolute path"
                    % HELPER_PATH_ENV
                )
            _validate_trusted_directory(part, HELPER_PATH_ENV)
        env[HELPER_PATH_ENV] = site_path
    slurm_conf = os.environ.get(HELPER_SLURM_CONF_ENV)
    if slurm_conf is not None:
        if (
            not isinstance(slurm_conf, str)
            or not slurm_conf
            or len(slurm_conf) > 1024
            or not slurm_conf.startswith("/")
            or not HELPER_SAFE_PATH_RE.match(slurm_conf)
            or slurm_conf.endswith("/")
            or "//" in slurm_conf
            or any(
                seg in ("", ".", "..") for seg in slurm_conf.split("/")[1:]
            )
        ):
            raise ValueError(
                "%s must be one absolute file path" % HELPER_SLURM_CONF_ENV
            )
        env[HELPER_SLURM_CONF_ENV] = slurm_conf
    return env


def helper_script_path():
    """Return the fixed absolute path of the bundled typed helper."""
    return os.path.join(
        os.path.dirname(os.path.abspath(__file__)), HELPER_SCRIPT_NAME
    )


def _python_executable():
    executable = sys.executable
    if (
        isinstance(executable, str)
        and executable.startswith("/")
        and os.path.isfile(executable)
    ):
        return executable
    return "python3"


def _signal_process_group(proc, sig):
    pid = getattr(proc, "pid", None)
    if isinstance(pid, int) and pid > 0:
        try:
            os.killpg(pid, sig)
            return
        except (ProcessLookupError, PermissionError, OSError):
            pass
    send_signal = getattr(proc, "send_signal", None)
    if callable(send_signal):
        with contextlib.suppress(ProcessLookupError, OSError):
            send_signal(sig)


class HelperStream:
    """One opened job relay plus the pump tasks that bridge it to the gateway."""

    def __init__(self, helper, stream_id, relay_reader, relay_writer, job_id):
        self.helper = helper
        self.stream_id = stream_id
        self.relay_reader = relay_reader
        self.relay_writer = relay_writer
        self.job_id = job_id

        self._in_queue = []
        self._in_bytes = 0
        self._in_wake = asyncio.Event()
        self._recv_credit = RECV_WINDOW
        self._consumed_since_credit = 0

        self._send_credit = 0
        self._send_wake = asyncio.Event()

        self._eof_from_gateway = False
        self._relay_write_closed = False
        self._eof_to_gateway_sent = False
        self._closed = False
        self._tasks = []

    def start(self):
        self._tasks = [
            asyncio.ensure_future(self._relay_reader()),
            asyncio.ensure_future(self._relay_writer()),
        ]

    # -- gateway -> helper ----------------------------------------------

    def feed_data(self, payload):
        if self._closed:
            raise ProtocolError("DATA on a closed stream")
        if self._eof_from_gateway:
            raise ProtocolError("DATA after gateway EOF")
        if len(payload) > self._recv_credit:
            raise ProtocolError(
                "peer sent %d bytes with %d credit"
                % (len(payload), self._recv_credit)
            )
        self._in_queue.append(payload)
        self._in_bytes += len(payload)
        self._recv_credit -= len(payload)
        if self._in_bytes > RECV_WINDOW:
            raise ProtocolError("receive buffer exceeded its window")
        self._in_wake.set()

    def add_credit(self, credit):
        self._send_credit += credit
        self._send_wake.set()

    def gateway_eof(self):
        self._eof_from_gateway = True
        self._in_wake.set()

    def gateway_reset(self):
        self._finalize()

    # -- pumps -----------------------------------------------------------

    async def _grant_credit(self, amount):
        if amount <= 0:
            return
        self._recv_credit += amount
        self._consumed_since_credit += amount
        if self._consumed_since_credit >= CREDIT_THRESHOLD:
            grant = self._consumed_since_credit
            self._consumed_since_credit = 0
            await self.helper.send_credit(self.stream_id, grant)

    async def _relay_reader(self):
        try:
            while not self._closed:
                while self._send_credit <= 0 and not self._closed:
                    self._send_wake.clear()
                    if self._send_credit > 0 or self._closed:
                        break
                    await self._send_wake.wait()
                if self._closed:
                    return
                take = min(MAX_DATA_FRAME, self._send_credit)
                try:
                    data = await self.relay_reader.read(take)
                except asyncio.IncompleteReadError:
                    data = b""
                except OSError as exc:
                    self._relay_failed(
                        "relay read failed: %s" % _short(exc)
                    )
                    return
                if not data:
                    await self._send_eof()
                    return
                self._send_credit -= len(data)
                await self.helper.send_data(self.stream_id, data)
        except asyncio.CancelledError:
            raise
        except ProtocolError:
            raise
        except Exception as exc:  # noqa: BLE001 - reported on the wire
            self._relay_failed("relay read failed: %s" % _short(exc))

    async def _relay_writer(self):
        try:
            while not self._closed:
                if not self._in_queue:
                    if self._eof_from_gateway:
                        await self._half_close_write()
                        return
                    self._in_wake.clear()
                    if self._in_queue or self._closed or self._eof_from_gateway:
                        continue
                    await self._in_wake.wait()
                    continue
                chunk = self._in_queue.pop(0)
                self._in_bytes -= len(chunk)
                try:
                    self.relay_writer.write(chunk)
                    drain = getattr(self.relay_writer, "drain", None)
                    if drain is not None:
                        await drain()
                except (OSError, RuntimeError) as exc:
                    self._relay_failed("relay write failed: %s" % _short(exc))
                    return
                await self._grant_credit(len(chunk))
        except asyncio.CancelledError:
            raise
        except ProtocolError:
            raise
        except Exception as exc:  # noqa: BLE001 - reported on the wire
            self._relay_failed("relay writer failed: %s" % _short(exc))

    async def _half_close_write(self):
        if self._relay_write_closed:
            return
        self._relay_write_closed = True
        try:
            write_eof = getattr(self.relay_writer, "write_eof", None)
            if write_eof is not None:
                write_eof()
            else:
                sock = self.relay_writer.get_extra_info("socket")
                if sock is not None:
                    sock.shutdown(socket.SHUT_WR)
        except (OSError, RuntimeError, AttributeError):
            pass
        self._maybe_cleanup()

    async def _send_eof(self):
        if self._eof_to_gateway_sent or self._closed:
            return
        self._eof_to_gateway_sent = True
        with contextlib.suppress(OSError):
            await self.helper.send_frame(EOF, self.stream_id, b"")
        self._maybe_cleanup()

    def _maybe_cleanup(self):
        if (
            self._eof_from_gateway
            and self._relay_write_closed
            and self._eof_to_gateway_sent
        ):
            self._finalize()

    def _relay_failed(self, reason):
        if self._closed:
            return
        task = asyncio.ensure_future(
            self.helper.send_reset(self.stream_id, reason)
        )
        self.helper.track(task)
        self._finalize()

    def _finalize(self):
        if self._closed:
            return
        self._closed = True
        self._in_queue = []
        self._in_bytes = 0
        self._in_wake.set()
        self._send_wake.set()
        with contextlib.suppress(Exception):
            self.relay_writer.close()
        current = asyncio.current_task()
        for task in self._tasks:
            if task is not current and not task.done():
                task.cancel()
        self.helper.remove(self.stream_id)

    def close(self):
        self._finalize()


class TypedStream:
    """One v3 typed operation stream executed by the fixed sibling helper."""

    def __init__(self, helper, stream_id, kind, request_id):
        self.helper = helper
        self.stream_id = stream_id
        self.kind = kind
        self.request_id = request_id

        self._request = bytearray()
        self._recv_credit = RECV_WINDOW
        self._send_credit = 0
        self._send_wake = asyncio.Event()
        self._eof_from_gateway = False
        self._eof_wake = asyncio.Event()
        self._eof_to_gateway_sent = False
        self._closed = False
        self._tasks = []
        self._proc = None

    def start(self):
        task = asyncio.ensure_future(self._run())
        self._tasks = [task]

    # -- gateway -> helper ----------------------------------------------

    def feed_data(self, payload):
        if self._closed:
            raise ProtocolError("DATA on a closed stream")
        if self._eof_from_gateway:
            raise ProtocolError("DATA after gateway EOF")
        if len(payload) > self._recv_credit:
            raise ProtocolError(
                "peer sent %d bytes with %d credit"
                % (len(payload), self._recv_credit)
            )
        self._recv_credit -= len(payload)
        if len(self._request) + len(payload) > MAX_TYPED_REQUEST_BYTES:
            raise ProtocolError(
                "typed request exceeds %d bytes" % MAX_TYPED_REQUEST_BYTES
            )
        self._request.extend(payload)

    def add_credit(self, credit):
        self._send_credit += credit
        self._send_wake.set()

    def gateway_eof(self):
        if self._closed:
            return
        self._eof_from_gateway = True
        self._eof_wake.set()

    def gateway_reset(self):
        self._signal_subprocess(signal.SIGTERM)
        self._finalize()

    # -- execution -------------------------------------------------------

    async def _run(self):
        try:
            await self._eof_wake.wait()
            if self._closed:
                return
            request_bytes = bytes(self._request)
            operation = _request_operation(request_bytes)
            if operation is not None and operation != self.kind:
                response = _result_bytes(
                    "unsupported", "unsupported_operation"
                )
            else:
                response = await self._execute(request_bytes)
            if self._closed or response is None:
                return
            if not await self._send_payload(response):
                return
            if not self._closed:
                await self._send_eof_frame()
        except asyncio.CancelledError:
            await self._terminate_subprocess()
            raise
        except Exception:  # noqa: BLE001 - isolated stream failure
            if not self._closed:
                with contextlib.suppress(Exception):
                    if await self._send_payload(
                        _result_bytes("unavailable", "helper_failed")
                    ):
                        await self._send_eof_frame()
        finally:
            await self._terminate_subprocess()
            self._finalize()

    async def _execute(self, request_bytes):
        try:
            child_env = build_helper_environment()
        except ValueError:
            return _result_bytes("unavailable", "operator_action_required")
        script_path = helper_script_path()
        if not os.path.isfile(script_path):
            return _result_bytes("unavailable", "operator_action_required")
        try:
            proc = await asyncio.create_subprocess_exec(
                _python_executable(),
                script_path,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=child_env,
                cwd=os.path.dirname(script_path),
                start_new_session=True,
                close_fds=True,
            )
        except (OSError, ValueError):
            return _result_bytes("unavailable", "operator_action_required")
        self._proc = proc
        stdout = bytearray()
        stderr = bytearray()
        state = {"truncated": False, "timed_out": False}
        timeout = _request_timeout(request_bytes)

        async def _write_stdin():
            try:
                proc.stdin.write(request_bytes)
                await proc.stdin.drain()
            except (BrokenPipeError, ConnectionResetError, OSError, ValueError):
                pass
            finally:
                with contextlib.suppress(Exception):
                    proc.stdin.close()

        async def _read_stdout():
            while True:
                chunk = await proc.stdout.read(65536)
                if not chunk:
                    return
                if len(stdout) + len(chunk) > MAX_TYPED_RESPONSE_BYTES:
                    state["truncated"] = True
                    _signal_process_group(proc, signal.SIGKILL)
                    return
                stdout.extend(chunk)

        async def _read_stderr():
            while True:
                chunk = await proc.stderr.read(65536)
                if not chunk:
                    return
                if len(stderr) < MAX_TYPED_STDERR_BYTES:
                    stderr.extend(
                        chunk[: MAX_TYPED_STDERR_BYTES - len(stderr)]
                    )

        tasks = [
            asyncio.ensure_future(_write_stdin()),
            asyncio.ensure_future(_read_stdout()),
            asyncio.ensure_future(_read_stderr()),
        ]

        async def _finish():
            # Consume both pipes and reap the child before reporting.
            for task in tasks:
                await task
            await proc.wait()

        loop = asyncio.get_running_loop()
        remaining = max(0.0, timeout)
        try:
            await asyncio.wait_for(_finish(), remaining)
        except asyncio.TimeoutError:
            state["timed_out"] = True
        except asyncio.CancelledError:
            for task in tasks:
                if not task.done():
                    task.cancel()
            with contextlib.suppress(Exception):
                await asyncio.gather(*tasks, return_exceptions=True)
            await self._terminate_subprocess(proc)
            raise
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                with contextlib.suppress(Exception):
                    await asyncio.gather(*tasks, return_exceptions=True)
            if proc.returncode is None:
                await self._terminate_subprocess(proc)
            self._proc = None

        if state["timed_out"]:
            return _result_bytes("timeout", "timeout")
        if state["truncated"]:
            return _result_bytes("truncated", "output_truncated")
        if proc.returncode != 0:
            return _result_bytes("unavailable", "helper_failed")
        if not stdout:
            return _result_bytes("inconclusive", "malformed_response")
        return bytes(stdout)

    def _signal_subprocess(self, sig):
        proc = self._proc
        if proc is not None and proc.returncode is None:
            _signal_process_group(proc, sig)

    async def _terminate_subprocess(self, proc=None):
        proc = self._proc if proc is None else proc
        if proc is None:
            return
        if proc.returncode is None:
            _signal_process_group(proc, signal.SIGTERM)
            try:
                await asyncio.wait_for(proc.wait(), TYPED_KILL_GRACE)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass
        if proc.returncode is None:
            _signal_process_group(proc, signal.SIGKILL)
            try:
                await asyncio.wait_for(proc.wait(), 1.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass
        if proc is self._proc:
            self._proc = None

    # -- helper -> gateway ----------------------------------------------

    async def _send_payload(self, data):
        offset = 0
        total = len(data)
        while offset < total:
            while self._send_credit <= 0 and not self._closed:
                self._send_wake.clear()
                if self._send_credit > 0 or self._closed:
                    break
                await self._send_wake.wait()
            if self._closed:
                return False
            take = min(MAX_DATA_FRAME, self._send_credit, total - offset)
            await self.helper.send_data(
                self.stream_id, data[offset : offset + take]
            )
            self._send_credit -= take
            offset += take
        return True

    async def _send_eof_frame(self):
        if self._eof_to_gateway_sent or self._closed:
            return
        self._eof_to_gateway_sent = True
        with contextlib.suppress(OSError):
            await self.helper.send_frame(EOF, self.stream_id, b"")

    def _finalize(self):
        if self._closed:
            return
        self._closed = True
        self._eof_wake.set()
        self._send_wake.set()
        current = asyncio.current_task()
        for task in self._tasks:
            if task is not current and not task.done():
                task.cancel()
        self.helper.remove(self.stream_id)

    def close(self):
        self._signal_subprocess(signal.SIGTERM)
        self._finalize()


class Helper:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self._write_lock = asyncio.Lock()
        self._streams = {}
        self._pending = set()
        self._tasks = set()
        self._closed = False
        self._negotiated = None
        self._capabilities = frozenset(TYPED_OPERATIONS)
        self._peer_capabilities = frozenset()
        self._negotiated_capabilities = frozenset()

    @property
    def negotiated_version(self):
        return self._negotiated

    @property
    def capabilities(self):
        return self._capabilities

    @property
    def peer_capabilities(self):
        return self._peer_capabilities

    @property
    def negotiated_capabilities(self):
        return self._negotiated_capabilities

    def _outgoing_version(self):
        if self._negotiated is None:
            return PROTOCOL_VERSION
        return self._negotiated

    # -- output ----------------------------------------------------------

    async def send_frame(self, frame_type, stream_id, payload=b""):
        data = encode_frame(
            frame_type,
            stream_id,
            payload,
            version=self._outgoing_version(),
        )
        async with self._write_lock:
            if self._closed:
                return
            self.writer.write(data)
            drain = getattr(self.writer, "drain", None)
            if drain is not None:
                await drain()

    async def send_control(self, frame_type, kind, **fields):
        body = {"type": kind}
        body.update(fields)
        payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
        await self.send_frame(frame_type, 0, payload)

    async def send_data(self, stream_id, data):
        await self.send_frame(DATA, stream_id, data)

    async def send_credit(self, stream_id, amount):
        if amount > 0:
            await self.send_control(
                CREDIT, "CREDIT", stream_id=stream_id, credit=amount
            )

    async def send_reset(self, stream_id, reason):
        body = {"type": "RESET", "reason": _short(reason)}
        payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
        await self.send_frame(RESET, stream_id, payload)

    def track(self, task):
        self._tasks.add(task)
        try:
            task.add_done_callback(self._tasks.discard)
        except AttributeError:  # pragma: no cover - very old loop objects
            pass

    def remove(self, stream_id):
        self._streams.pop(stream_id, None)

    # -- lifecycle -------------------------------------------------------

    async def run(self):
        await self.send_control(
            VERSION,
            "VERSION",
            version=PROTOCOL_VERSION,
            min_version=MIN_PROTOCOL_VERSION,
            capabilities=sorted(self._capabilities),
        )
        while not self._closed:
            frame = await self._read_frame()
            if frame is None:
                break
            await self._dispatch(frame)

    async def _read_frame(self):
        header = await read_exactly(self.reader, HEADER_SIZE)
        if header is None:
            return None
        version, frame_type, flags, stream_id, length = HEADER.unpack(header)
        if length > ABSOLUTE_MAX_PAYLOAD:
            raise ProtocolError(
                "declared payload %d exceeds absolute limit" % length
            )
        if frame_type == DATA:
            limit = MAX_DATA_FRAME
        else:
            limit = MAX_CONTROL_PAYLOAD
        payload = b""
        if length:
            payload = await read_exactly(self.reader, length)
            if payload is None:
                return None
        if length > limit:
            if frame_type == DATA:
                with contextlib.suppress(Exception):
                    await self.send_reset(
                        stream_id, "oversize DATA frame %d > %d" % (length, limit)
                    )
                stream = self._streams.get(stream_id)
                if stream is not None:
                    stream.gateway_reset()
                return (version, frame_type, flags, stream_id, None)
            raise ProtocolError("oversize control frame %d > %d" % (length, limit))
        return (version, frame_type, flags, stream_id, payload)

    async def _dispatch(self, frame):
        version, frame_type, _flags, stream_id, payload = frame
        if self._negotiated is None:
            if frame_type != VERSION:
                raise ProtocolError("first frame must be VERSION")
            if stream_id != 0:
                raise ProtocolError("VERSION on a non-control stream")
            body = _parse_json(payload)
            peer_version = body.get("version")
            peer_min = body.get("min_version", 1)
            if type(peer_version) is not int or type(peer_min) is not int:
                raise ProtocolError("VERSION version fields are not integers")
            if not 1 <= peer_version <= 0xFF or not 1 <= peer_min <= 0xFF:
                raise ProtocolError("VERSION version fields out of range")
            if peer_min > PROTOCOL_VERSION or peer_version < MIN_PROTOCOL_VERSION:
                raise ProtocolError(
                    "version mismatch: peer %d/min %d, local %d/min %d"
                    % (
                        peer_version,
                        peer_min,
                        PROTOCOL_VERSION,
                        MIN_PROTOCOL_VERSION,
                    )
                )
            raw_caps = body.get("capabilities")
            if raw_caps is None:
                peer_caps = frozenset()
            elif (
                isinstance(raw_caps, list)
                and len(raw_caps) <= 64
                and all(isinstance(item, str) for item in raw_caps)
            ):
                peer_caps = frozenset(raw_caps)
            else:
                raise ProtocolError("invalid VERSION capabilities")
            negotiated = min(peer_version, PROTOCOL_VERSION)
            self._peer_capabilities = peer_caps
            self._negotiated = negotiated
            self._negotiated_capabilities = (
                frozenset(self._capabilities & peer_caps)
                if negotiated >= 3
                else frozenset()
            )
            return
        if version != self._outgoing_version():
            raise ProtocolError(
                "frame version %d != negotiated %d"
                % (version, self._negotiated)
            )

        if payload is None:
            return
        if frame_type == DATA:
            await self._handle_data(stream_id, payload)
        elif frame_type == OPEN:
            if stream_id != 0:
                raise ProtocolError("OPEN on a non-control stream")
            await self._handle_open(payload)
        elif frame_type == CREDIT:
            if stream_id != 0:
                raise ProtocolError("CREDIT on a non-control stream")
            await self._handle_credit(payload)
        elif frame_type == EOF:
            self._handle_eof(stream_id)
        elif frame_type == RESET:
            self._handle_reset(stream_id, payload)
        elif frame_type == PING:
            if stream_id != 0:
                raise ProtocolError("PING on a non-control stream")
            await self.send_control(PONG, "PONG")
        elif frame_type == PONG:
            if stream_id != 0:
                raise ProtocolError("PONG on a non-control stream")
            return
        elif frame_type == VERSION:
            raise ProtocolError("duplicate VERSION frame")
        elif frame_type in (OPEN_OK, OPEN_ERR):
            raise ProtocolError("helper does not open streams")
        else:
            raise ProtocolError("unknown frame type %d" % frame_type)

    async def _handle_data(self, stream_id, payload):
        if stream_id == 0:
            raise ProtocolError("DATA on the control stream")
        stream = self._streams.get(stream_id)
        if stream is None:
            await self.send_reset(stream_id, "unknown stream")
            return
        try:
            stream.feed_data(payload)
        except ProtocolError as exc:
            await self.send_reset(stream_id, str(exc))
            stream.gateway_reset()

    async def _handle_open(self, payload):
        body = _parse_json(payload)
        raw_stream_id = body.get("stream_id")
        if isinstance(raw_stream_id, bool):
            raise ProtocolError("OPEN without a valid stream_id")
        try:
            stream_id = int(raw_stream_id)
        except (KeyError, TypeError, ValueError):
            raise ProtocolError("OPEN without a valid stream_id")
        job_id = body.get("job_id")
        if job_id is not None and not isinstance(job_id, str):
            raise ProtocolError("OPEN job_id must be a string")
        if stream_id <= 0 or stream_id > 0xFFFFFFFF:
            raise ProtocolError("OPEN stream_id out of range")
        endpoint = body.get("endpoint")
        raw_kind = body.get("kind")
        request_id = body.get("request_id")
        kind = raw_kind
        error = None
        if not isinstance(kind, str) or kind not in (
            frozenset((RELAY_STREAM_KIND,)) | TYPED_OPERATIONS
        ):
            error = "unsupported_operation"
        elif kind != RELAY_STREAM_KIND:
            if (self._negotiated or 0) < 3:
                error = "unsupported_protocol"
            elif (
                kind not in self._negotiated_capabilities
                or kind not in self._capabilities
            ):
                error = "unsupported_capability"
            elif (
                not isinstance(request_id, str)
                or not request_id
                or len(request_id) > 128
            ):
                error = "invalid_request"
            elif endpoint is not None:
                error = "invalid_request"
        else:
            if not isinstance(endpoint, str) or not endpoint:
                error = "invalid_request"
            elif request_id is not None and not isinstance(request_id, str):
                error = "invalid_request"
        if error is not None:
            await self.send_control(
                OPEN_ERR,
                "OPEN_ERR",
                stream_id=stream_id,
                error=error,
            )
            return
        if stream_id in self._streams or stream_id in self._pending:
            await self.send_control(
                OPEN_ERR,
                "OPEN_ERR",
                stream_id=stream_id,
                error="stream already open",
            )
            return
        if kind != RELAY_STREAM_KIND:
            active_typed = sum(
                1
                for stream in self._streams.values()
                if isinstance(stream, TypedStream)
            )
            if active_typed >= MAX_TYPED_STREAMS:
                await self.send_control(
                    OPEN_ERR,
                    "OPEN_ERR",
                    stream_id=stream_id,
                    error="overloaded",
                )
                return
            await self._open_typed_stream(stream_id, kind, request_id)
            return
        self._pending.add(stream_id)
        task = asyncio.ensure_future(
            self._open_stream(stream_id, job_id, endpoint)
        )
        self.track(task)

    async def _open_typed_stream(self, stream_id, kind, request_id):
        stream = TypedStream(self, stream_id, kind, request_id)
        self._streams[stream_id] = stream
        await self.send_control(OPEN_OK, "OPEN_OK", stream_id=stream_id)
        await self.send_credit(stream_id, RECV_WINDOW)
        if self._closed:
            stream.close()
            return
        stream.start()

    async def _open_stream(self, stream_id, job_id, endpoint):
        relay_reader = None
        relay_writer = None
        try:
            if endpoint is None:
                raise LookupError("OPEN for job %r names no relay endpoint" % job_id)
            host, port = parse_endpoint(endpoint)
            relay_reader, relay_writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                CONNECT_TIMEOUT,
            )
        except Exception as exc:  # noqa: BLE001 - reported to the gateway
            if relay_writer is not None:
                with contextlib.suppress(Exception):
                    relay_writer.close()
            await self.send_control(
                OPEN_ERR,
                "OPEN_ERR",
                stream_id=stream_id,
                error=_short(exc),
            )
            return
        finally:
            self._pending.discard(stream_id)
        if self._closed:
            with contextlib.suppress(Exception):
                relay_writer.close()
            return
        stream = HelperStream(
            self, stream_id, relay_reader, relay_writer, job_id
        )
        self._streams[stream_id] = stream
        await self.send_control(OPEN_OK, "OPEN_OK", stream_id=stream_id)
        await self.send_credit(stream_id, RECV_WINDOW)
        stream.start()

    async def _handle_credit(self, payload):
        body = _parse_json(payload)
        try:
            stream_id = int(body["stream_id"])
            credit = int(body["credit"])
        except (KeyError, TypeError, ValueError):
            raise ProtocolError("CREDIT without stream_id/credit")
        if credit <= 0:
            raise ProtocolError("CREDIT must be positive")
        stream = self._streams.get(stream_id)
        if stream is None:
            await self.send_reset(stream_id, "CREDIT for unknown stream")
            return
        stream.add_credit(credit)

    def _handle_eof(self, stream_id):
        if stream_id == 0:
            raise ProtocolError("EOF on the control stream")
        stream = self._streams.get(stream_id)
        if stream is None:
            return
        stream.gateway_eof()

    def _handle_reset(self, stream_id, payload):
        if stream_id == 0:
            raise ProtocolError("RESET on the control stream")
        stream = self._streams.get(stream_id)
        if stream is not None:
            stream.gateway_reset()

    # -- teardown --------------------------------------------------------

    async def close(self):
        if self._closed:
            return
        self._closed = True
        stream_tasks = []
        for stream in list(self._streams.values()):
            stream_tasks.extend(stream._tasks)
            stream.close()
        self._streams.clear()
        tasks = [
            task
            for task in list(self._tasks) + stream_tasks
            if not task.done() and task is not asyncio.current_task()
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True), 4.0
                )
        close = getattr(self.writer, "close", None)
        if close is not None:
            with contextlib.suppress(Exception):
                close()
        wait_closed = getattr(self.writer, "wait_closed", None)
        if wait_closed is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(wait_closed(), 2.0)


async def _control_streams(args):
    if args.fd is not None:
        sock = socket.socket(
            socket.AF_UNIX, socket.SOCK_STREAM, fileno=args.fd
        )
        sock.setblocking(False)
        return await asyncio.open_connection(sock=sock)
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin.buffer)
    transport, writer_protocol = await loop.connect_write_pipe(
        asyncio.streams.FlowControlMixin, sys.stdout.buffer
    )
    writer = asyncio.StreamWriter(transport, writer_protocol, reader, loop)
    return reader, writer


async def _amain(args):
    reader, writer = await _control_streams(args)
    helper = Helper(reader, writer)
    try:
        await helper.run()
    finally:
        await helper.close()


def build_parser():
    parser = argparse.ArgumentParser(
        description=(
            "computeMCP login-node multiplexer helper (protocol %d, minimum "
            "%d). It reads framed control messages on stdin (or --fd), dials "
            "the loopback job relay for relay OPEN requests and dispatches "
            "v3 typed operations to the fixed sibling slurm-ops helper."
            % (PROTOCOL_VERSION, MIN_PROTOCOL_VERSION)
        )
    )
    parser.add_argument(
        "--fd",
        type=int,
        default=None,
        help="use this connected socket file descriptor instead of stdin/stdout",
    )
    parser.add_argument(
        "--version",
        action="store_true",
        help="print the protocol version and exit",
    )
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.version:
        print(
            "computemcp-mux protocol %d (min %d)"
            % (PROTOCOL_VERSION, MIN_PROTOCOL_VERSION)
        )
        return 0
    check_python(tuple(sys.version_info[:2]))
    try:
        asyncio.run(_amain(args))
    except (BrokenPipeError, ConnectionResetError):
        return 0
    except KeyboardInterrupt:
        return 130
    except ProtocolError as exc:
        sys.stderr.write("computemcp-mux: protocol error: %s\n" % exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
