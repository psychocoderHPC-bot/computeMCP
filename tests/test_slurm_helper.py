# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Tests for the fixed typed Slurm helper (protocol 1).

Every test runs the REAL shipped helper from
``src/compute_mcp/bundles/computemcp-slurm/computemcp-slurm-ops.py`` as a
subprocess against local fake scheduler executables created in ``tmp_path``.
The fakes record exact argv, stdin and environment for every invocation, so the
tests prove bounded output, fixed argv construction, clean environment, timeout
and process-group cleanup without depending on the shared tests/fakes module or
any live Slurm installation.

Acceptance coverage: T01 (exact argv/stdin/env, no shell/injection), T03
(old/unknown frames, bad version, unsupported, timeout/cancel), T04 (packaged
helper + manifest + capabilities/help), I04 (malformed/delimited/JSON/control/
huge output), D04 (TEST_ONLY never submits and never falls back).
"""

from __future__ import annotations

import base64
import copy
import hashlib
import importlib.util
import json
import math
import os
import pwd
import re
import shutil
import signal
import stat
import subprocess
import sys
import time
import types
import zipfile
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
BUNDLE_DIR = REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm"
HELPER = BUNDLE_DIR / "computemcp-slurm-ops.py"
MANIFEST = BUNDLE_DIR / "bundle-manifest.json"

REQUIRED_BUNDLE_FILES = (
    "computemcp-provision.sh",
    "computemcp-container.sh",
    "computemcp-job.sh",
    "computemcp-relay.py",
    "computemcp-mux.py",
)
FAKE_TOOLS = (
    "sbatch",
    "sinfo",
    "squeue",
    "sacct",
    "sacctmgr",
    "scancel",
    "srun",
)

PLAN_DIGEST = "sha256:" + "a" * 64
RENDERER_REVISION = "computemcp-slurm-renderer-v3"
BINDING_JOB_NAME = "computemcp-3f780462ba7cf120cccb"
BINDING_JOB_NAME_2 = "computemcp-eba17a01097a2a7b6840"
TRUSTED_SCRIPT = b"#!/bin/bash\necho trusted-test-only-script\n"
USER = __import__("pwd").getpwuid(os.getuid()).pw_name


FAKE_TOOL_SOURCE = r'''#!/usr/bin/env python3
import base64
import json
import os
import signal
import subprocess
import sys
import time

LOG = __LOG__
BEHAVIOR = __BEHAVIOR__
SACCT_HELPFORMAT = (
    "JobID State Partition Account User Elapsed ExitCode Start End Submit "
    "JobName Comment Cluster NodeList TimedOut DerivedExitCode Reason\n"
)


def main():
    tool = os.path.basename(sys.argv[0])
    args = sys.argv[1:]
    try:
        stdin_data = sys.stdin.buffer.read()
    except Exception:
        stdin_data = b""
    record = {
        "tool": tool,
        "argv": args,
        "stdin_b64": base64.b64encode(stdin_data).decode("ascii"),
        "env": dict(os.environ),
        "cwd": os.getcwd(),
        "pid": os.getpid(),
    }
    with open(LOG, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True) + "\n")
        fh.flush()
    try:
        with open(BEHAVIOR, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except FileNotFoundError:
        data = {}
    cfg = data.get(tool, {})
    if tool == "sacct" and args == ["--helpformat"]:
        if "helpformat_delay" in cfg:
            time.sleep(float(cfg["helpformat_delay"]))
        if "helpformat_stdout" in cfg:
            sys.stdout.write(cfg["helpformat_stdout"])
            sys.stdout.flush()
        elif not (
            "helpformat_exit_code" in cfg or "helpformat_stderr" in cfg
        ):
            sys.stdout.write(SACCT_HELPFORMAT)
            sys.stdout.flush()
        if cfg.get("helpformat_stderr"):
            sys.stderr.write(cfg["helpformat_stderr"])
            sys.stderr.flush()
        return int(cfg.get("helpformat_exit_code", 0))
    if cfg.get("ignore_term"):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    child_cmd = cfg.get("spawn_child")
    if child_cmd:
        child = subprocess.Popen(child_cmd)
        child_pid_file = cfg.get("child_pid_file")
        if child_pid_file:
            with open(child_pid_file, "w", encoding="utf-8") as fh:
                fh.write(str(child.pid))
                fh.flush()
    delay = cfg.get("delay", 0)
    if delay:
        time.sleep(delay)
    if cfg.get("signal"):
        os.kill(os.getpid(), int(cfg["signal"]))
        time.sleep(1)
    if cfg.get("stdout_repeat"):
        chunk = cfg.get("stdout_char", "x") * 1024
        total = int(cfg["stdout_repeat"])
        written = 0
        while written < total:
            part = chunk[: min(len(chunk), total - written)]
            try:
                sys.stdout.write(part)
                sys.stdout.flush()
            except (BrokenPipeError, OSError):
                break
            written += len(part)
    if cfg.get("stderr_repeat"):
        chunk = cfg.get("stderr_char", "e") * 1024
        total = int(cfg["stderr_repeat"])
        written = 0
        while written < total:
            part = chunk[: min(len(chunk), total - written)]
            try:
                sys.stderr.write(part)
                sys.stderr.flush()
            except (BrokenPipeError, OSError):
                break
            written += len(part)
    if cfg.get("stdout"):
        sys.stdout.write(cfg["stdout"])
        sys.stdout.flush()
    if cfg.get("stdout_hex"):
        sys.stdout.buffer.write(bytes.fromhex(cfg["stdout_hex"]))
        sys.stdout.buffer.flush()
    if cfg.get("stderr"):
        sys.stderr.write(cfg["stderr"])
        sys.stderr.flush()
    return int(cfg.get("exit_code", 0))


if __name__ == "__main__":
    sys.exit(main())
'''


class FakeScheduler:
    """Local fake scheduler binaries that record every invocation."""

    def __init__(self, root: Path, *, tools=FAKE_TOOLS):
        self.root = root
        self.bin_dir = root / "bin"
        self.bin_dir.mkdir()
        self.log_path = root / "invocations.jsonl"
        self.behavior_path = root / "behavior.json"
        source = FAKE_TOOL_SOURCE.replace(
            "#!/usr/bin/env python3", "#!" + sys.executable
        ).replace(
            "__LOG__", repr(str(self.log_path))
        ).replace("__BEHAVIOR__", repr(str(self.behavior_path)))
        for tool in tools:
            path = self.bin_dir / tool
            path.write_text(source, encoding="utf-8")
            path.chmod(0o755)
        self.behavior_path.write_text("{}", encoding="utf-8")
        self.storage_root = root / "storage"
        self.storage_root.mkdir()
        self.provision_log = root / "provision.log"
        self.bundle_dir = root / "bundle"
        shutil.copytree(BUNDLE_DIR, self.bundle_dir)
        self.helper = self.bundle_dir / "computemcp-slurm-ops.py"
        self._write_provision_stub()

    def _write_provision_stub(self) -> None:
        log = str(self.provision_log)
        script = """#!/usr/bin/env bash
set -euo pipefail
ACTION="${1:-}"
JOB_ID="${2:-}"
LOG=__LOG__
{
  printf 'ACTION %s\n' "$ACTION"
  printf 'JOB_ID %s\n' "$JOB_ID"
  env | LC_ALL=C sort
  printf -- '--\n'
} >> "$LOG"
if [ -e __FAIL__ ]; then
  echo "injected prepare failure" >&2
  exit 7
fi
if [ -e __PREPARE_SLEEP__ ]; then
  sleep "$(cat __PREPARE_SLEEP__)"
fi
if [ -e __PREPARE_TRUNC__ ]; then
  head -c 300000 /dev/zero | tr '\0' 'x' >&2
  exit 7
fi
if [ "$ACTION" = prepare ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"
  SYSTEM="${COMPUTEMCP_SYSTEM:?}"
  mkdir -p "$STATE"
  chmod 700 "$STATE"
  SETTINGS="$STATE/srun-$SYSTEM.settings"
  {
    printf '# computeMCP per-job settings for job %s (slurm none)\n' "$JOB_ID"
    printf 'export COMPUTEMCP_SYSTEM=%q\n' "$SYSTEM"
    printf 'export COMPUTEMCP_STORAGE_ROOT=%q\n' "${COMPUTEMCP_STORAGE_ROOT:?}"
    printf 'export COMPUTEMCP_JOB_ID=%q\n' "$JOB_ID"
    printf 'export COMPUTEMCP_STATE_DIR=%q\n' "$STATE"
    printf 'export COMPUTEMCP_JOB_KIND=%q\n' "${COMPUTEMCP_JOB_KIND:?}"
    printf 'export COMPUTEMCP_ROOT_MODE=%q\n' "${COMPUTEMCP_ROOT_MODE:?}"
    printf 'export COMPUTEMCP_CONTAINER_RUNTIME=%q\n' "${COMPUTEMCP_CONTAINER_RUNTIME:?}"
    printf 'export COMPUTEMCP_CPUS_PER_NODE=%q\n' "${COMPUTEMCP_CPUS_PER_NODE:-}"
    printf 'export COMPUTEMCP_PROVISION_ENV=%q\n' "${COMPUTEMCP_PROVISION_ENV:-}"
    printf 'export COMPUTEMCP_COMPUTE_PROVISION_ENV=%q\n' "${COMPUTEMCP_COMPUTE_PROVISION_ENV:-}"
  } > "$SETTINGS.tmp"
  chmod 600 "$SETTINGS.tmp"
  mv -- "$SETTINGS.tmp" "$SETTINGS"
elif [ "$ACTION" = attach ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"
  printf 'cn1\n' > "$STATE/ready"
  printf '2345\n' > "$STATE/container.port"
  printf 'ENDPOINT 127.0.0.1:43210\n'
elif [ "$ACTION" = detach ]; then
  :
else
  exit 2
fi
exit 0
""".replace("__LOG__", repr(log)).replace(
            "__FAIL__", repr(str(self.root / "prepare_fail"))
        ).replace(
            "__PREPARE_SLEEP__", repr(str(self.root / "prepare_sleep"))
        ).replace(
            "__PREPARE_TRUNC__", repr(str(self.root / "prepare_trunc"))
        )
        path = self.bundle_dir / "computemcp-provision.sh"
        path.write_text(script, encoding="utf-8")
        path.chmod(0o755)

    def _managed_defaults(self, request):
        op = request.get("op")
        if op not in ("SUBMIT", "ATTACH", "DETACH"):
            return request
        job_id = request.get("managed_job_id") or "job-1"
        if request.get("settings") is None:
            deployment_id = "rosi/queues/q1/environments/dev"
            environment_dir = self.storage_root / deployment_id
            generation = "a" * 16
            image_dir = environment_dir / "images" / generation
            sandbox_dir = image_dir / "sandbox"
            writable = (
                environment_dir
                / "writable"
                / generation
                / "agents"
                / "agent"
                / "sandbox"
            )
            state_dir = self.storage_root / "rosi" / "state" / "jobs" / job_id
            setup_digest = "sha256:" + hashlib.sha256(
                b'{"hooks":[],"stage":"login"}'
            ).hexdigest()
            helper_revision = "sha256:" + "b" * 64
            build_revision = "build-1"
            recipe_revision = "sha256:" + generation
            manifest = {
                "format_version": 2,
                "target": "rosi",
                "queue": "q1",
                "environment": "dev",
                "deployment_id": deployment_id,
                "generation": generation,
                "recipe_build_revision": recipe_revision,
                "root_mode": "fakeroot",
                "container_user": "agent",
                "runtime": "docker",
                "image": "docker://ubuntu:22.04",
                "gpus": [],
                "build_location": "login",
                "architecture": "",
                "clean_image": "",
                "image_digest": "",
                "build_manifest_version": 2,
                "source_identity": {
                    "kind": "mutable-tag",
                    "ref": "docker://ubuntu:22.04",
                    "digest": None,
                    "verified": False,
                },
                "source_identity_verified": False,
                "build_setup_digest": setup_digest,
                "build_helper_revision": helper_revision,
                "build_revision": build_revision,
            }
            image_dir.mkdir(parents=True, exist_ok=True)
            (image_dir / "manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            request["settings"] = {
                "COMPUTEMCP_SYSTEM": "rosi",
                "COMPUTEMCP_STORAGE_ROOT": str(self.storage_root),
                "COMPUTEMCP_STATE_DIR": str(state_dir),
                "COMPUTEMCP_JOB_ID": job_id,
                "COMPUTEMCP_JOB_KIND": "private",
                "COMPUTEMCP_CLIENT_ID": "agent",
                "COMPUTEMCP_QUEUE": "q1",
                "COMPUTEMCP_ENVIRONMENT": "dev",
                "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
                "COMPUTEMCP_RECIPE_BUILD_REVISION": recipe_revision,
                "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
                "COMPUTEMCP_IMAGE_DIR": str(image_dir),
                "COMPUTEMCP_SANDBOX_DIR": str(sandbox_dir),
                "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
                "COMPUTEMCP_HOME_BASE": str(self.storage_root) + "-homes",
                "COMPUTEMCP_ROOT_MODE": "fakeroot",
                "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
                "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
                "COMPUTEMCP_SSH_USER": "agent",
                "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
                "COMPUTEMCP_GPU_VENDORS": "",
                "COMPUTEMCP_BUILD_LOCATION": "login",
                "COMPUTEMCP_BUILD_REVISION": build_revision,
                "COMPUTEMCP_BUILD_SETUP_DIGEST": setup_digest,
                "COMPUTEMCP_BUILD_HELPER_REVISION": helper_revision,
                "COMPUTEMCP_NODES": "1",
                "COMPUTEMCP_MAX_NODES": "1",
                "COMPUTEMCP_CPUS_PER_NODE": "24",
                "COMPUTEMCP_GPUS_PER_NODE": "1",
                "COMPUTEMCP_MEMORY_PER_NODE_MIB": "64000",
                "COMPUTEMCP_EXCLUSIVE": "false",
                "COMPUTEMCP_MODE": "gpu-proportional",
                "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
            }
            allocation_args = [
                arg
                for arg in (request.get("sbatch_argv") or [])
                if arg.startswith("--")
                and arg[2:].split("=", 1)[0]
                not in ("job-name", "parsable")
            ]
            request["settings"]["COMPUTEMCP_SBATCH_ARGS"] = "\n".join(
                allocation_args
            )
        if request.get("settings_path") is None:
            settings = request["settings"]
            request["settings_path"] = (
                settings["COMPUTEMCP_STATE_DIR"]
                + "/srun-"
                + settings["COMPUTEMCP_SYSTEM"]
                + ".settings"
            )
        if request.get("timeout_s") is None:
            request["timeout_s"] = 10
        if op == "SUBMIT" and request.get("sbatch_script") == "__BOUND__":
            job_script = (self.bundle_dir / "computemcp-job.sh").read_bytes()
            marker = b'SETTINGS="${1:-${COMPUTEMCP_SRUN_SETTINGS_FILE:-}}"' + b"\n"
            bound = job_script.replace(
                marker,
                (
                    "export COMPUTEMCP_SRUN_SETTINGS_FILE='%s'\n"
                    % request["settings_path"]
                ).encode("utf-8")
                + marker,
                1,
            )
            request["sbatch_script"] = base64.b64encode(bound).decode("ascii")
        return request

    def bound_script(self, settings_path: str) -> bytes:
        job_script = (self.bundle_dir / "computemcp-job.sh").read_bytes()
        marker = b'SETTINGS="${1:-${COMPUTEMCP_SRUN_SETTINGS_FILE:-}}"' + b"\n"
        return job_script.replace(
            marker,
            (
                "export COMPUTEMCP_SRUN_SETTINGS_FILE='%s'\n"
                % settings_path
            ).encode("utf-8")
            + marker,
            1,
        )

    def provision_entries(self) -> list[dict]:
        if not self.provision_log.exists():
            return []
        entries = []
        current = None
        for line in self.provision_log.read_text(encoding="utf-8").splitlines():
            if line.startswith("ACTION "):
                current = {"ACTION": line.split(" ", 1)[1], "env": {}}
                entries.append(current)
            elif line == "--":
                current = None
            elif current is not None and line.startswith("JOB_ID "):
                current["JOB_ID"] = line.split(" ", 1)[1]
            elif current is not None and "=" in line:
                key, value = line.split("=", 1)
                current["env"][key] = value
        return entries

    def set_behavior(self, tool: str, **config) -> None:
        data = json.loads(self.behavior_path.read_text(encoding="utf-8"))
        data[tool] = config
        self.behavior_path.write_text(json.dumps(data), encoding="utf-8")

    def reset_log(self) -> None:
        if self.log_path.exists():
            self.log_path.unlink()

    def invocations(self, tool: str | None = None) -> list[dict]:
        if not self.log_path.exists():
            return []
        records = []
        for line in self.log_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            record = json.loads(line)
            if tool is None or record["tool"] == tool:
                records.append(record)
        return records

    def helper_env(self, **extra) -> dict:
        env = {
            "COMPUTEMCP_SLURM_TOOLS_DIR": str(self.bin_dir),
            "PATH": "/nonexistent-hostile-path",
            "LANG": "C.UTF-8",
            # Hostile/misleading parent variables that must never reach the
            # scheduler child.
            "SLURM_CONF": "/nonexistent/slurm.conf",
            "SLURM_JOB_ID": "999999",
            "SLURM_PARTITION": "evil",
            "SBATCH_OPTIONS": "--wrap=evil",
            "SBATCH_EXPORT": "ALL",
            "BASH_ENV": "/nonexistent/bash-env",
            "ENV": "/nonexistent/env",
            "PYTHONPATH": "/nonexistent/pythonpath",
            "HOME": "/nonexistent/home",
            "TMPDIR": "/nonexistent/tmp",
            "USER": "hostile-user",
        }
        env.update({str(k): str(v) for k, v in extra.items()})
        return env

    def call_raw(
        self,
        payload: bytes,
        *,
        env_extra=None,
        timeout: float = 30.0,
        helper_env=None,
    ):
        env = helper_env if helper_env is not None else self.helper_env(**(env_extra or {}))
        proc = subprocess.run(
            [sys.executable, str(self.helper)],
            input=payload,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            timeout=timeout,
        )
        assert proc.returncode == 0, (
            proc.returncode,
            proc.stdout,
            proc.stderr,
        )
        assert b"Traceback" not in proc.stderr, proc.stderr
        lines = [line for line in proc.stdout.splitlines() if line.strip()]
        assert len(lines) == 1, proc.stdout
        return proc, json.loads(lines[0].decode("utf-8"))

    def call(self, request, **kwargs):
        if isinstance(request, dict):
            request = self._managed_defaults(request)
        return self.call_raw(
            json.dumps(request).encode("utf-8"), **kwargs
        )


@pytest.fixture
def scheduler(tmp_path):
    return FakeScheduler(tmp_path)


def inspect_request(
    kind,
    filters=None,
    *,
    timeout_s=5,
    max_output_bytes=10000,
    request_id="req-1",
):
    base_filters = {
        "partition": None,
        "queue": None,
        "managed_job_id": None,
        "scheduler_id": None,
    }
    if filters:
        base_filters.update(filters)
    return {
        "protocol_version": 1,
        "request_id": request_id,
        "op": "INSPECT",
        "kind": kind,
        "filters": base_filters,
        "timeout_s": timeout_s,
        "max_output_bytes": max_output_bytes,
    }


TEST_CONSTRAINTS = {
    "account": "proj",
    "partition": "gpu-long",
    "qos": "normal",
    "time_minutes": 10,
    "nodes": 1,
    "gpus_per_node": 1,
    "cpus_per_node": 24,
    "mem_mib_per_node": 64000,
}

TEST_ONLY_ARGV = [
    "--account=proj",
    "--partition=gpu-long",
    "--qos=normal",
    "--time=00:10:00",
    "--ntasks-per-node=1",
    "--nodes=1",
    "--gres=gpu:1",
    "--cpus-per-task=24",
    "--mem=64000M",
    "--test-only",
]


def make_test_only_request(
    *,
    argv=None,
    script=TRUSTED_SCRIPT,
    constraints=None,
    settings=None,
    renderer_revision=RENDERER_REVISION,
    plan_digest=PLAN_DIGEST,
    request_id="test-1",
):
    return {
        "protocol_version": 1,
        "request_id": request_id,
        "op": "TEST_ONLY",
        "plan_digest": plan_digest,
        "renderer_revision": renderer_revision,
        "sbatch_argv": list(TEST_ONLY_ARGV if argv is None else argv),
        "sbatch_script": base64.b64encode(script).decode("ascii"),
        "constraints": dict(
            TEST_CONSTRAINTS if constraints is None else constraints
        ),
        "settings": dict(
            {"COMPUTEMCP_SRUN_ARGS": ""}
            if settings is None
            else settings
        ),
    }


def lifecycle_request(op, **fields):
    request = {
        "protocol_version": 1,
        "request_id": "life-1",
        "op": op,
        "plan_digest": None,
        "managed_job_id": None,
        "scheduler_id": None,
        "rounded_walltime_minutes": None,
    }
    request.update(fields)
    return request


def submit_request(**overrides):
    argv = overrides.pop(
        "argv",
        [
            "--account=proj",
            "--partition=gpu-long",
            "--qos=normal",
            "--time=00:10:00",
            "--ntasks-per-node=1",
            "--nodes=1",
            "--gres=gpu:1",
            "--cpus-per-task=24",
            "--mem=64000M",
            "--job-name=computemcp-3f780462ba7cf120cccb",
            "--parsable",
        ],
    )
    request = lifecycle_request(
        "SUBMIT",
        plan_digest=PLAN_DIGEST,
        managed_job_id="job-1",
        scheduler_id=None,
        rounded_walltime_minutes=10,
        renderer_revision=RENDERER_REVISION,
        sbatch_argv=list(argv),
        sbatch_script="__BOUND__",
        settings=None,
        settings_path=None,
        partition="gpu-long",
        constraints=dict(TEST_CONSTRAINTS),
    )
    request.update(overrides)
    return request


def _clean_env_expected(bin_dir: Path) -> dict:
    return {
        "PATH": f"{bin_dir}:/usr/local/bin:/usr/bin:/bin",
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
        "HOME": pwd.getpwuid(os.getuid()).pw_dir,
    }


def _wait_for_file(path: Path, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists() and path.read_text(encoding="utf-8").strip():
            return
        time.sleep(0.02)
    raise AssertionError("timed out waiting for %s" % path)


def _process_alive(pid: int) -> bool:
    stat_path = Path("/proc") / str(pid) / "stat"
    try:
        text = stat_path.read_text(encoding="utf-8")
    except OSError:
        return False
    fields = text.rsplit(")", 1)[-1].split()
    if not fields:
        return False
    return fields[0] not in ("Z", "X", "x")


# ---------------------------------------------------------------------------
# Protocol / version / unsupported behavior (T03)
# ---------------------------------------------------------------------------


def test_helper_version_capabilities_and_help():
    version = subprocess.run(
        [sys.executable, str(HELPER), "--version"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert version.returncode == 0, version.stderr
    assert "computemcp-slurm-ops protocol 1" in version.stdout

    caps = subprocess.run(
        [sys.executable, str(HELPER), "--capabilities"],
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
    assert payload["renderer_revision"] == RENDERER_REVISION
    assert payload["job_name_binding_v1"] is True
    assert "managed_binding_v1" not in payload
    assert payload["stdout_stderr_separated"] is True
    assert payload["test_only_estimate"] is True
    assert payload["job_artifacts_v1"] is True
    assert payload["data_source_create_v1"] is True
    assert payload["placement_overrides_v1"] is True
    assert payload["test_only_placement_verify_v1"] is True
    assert payload["parser_version"] == "computemcp-slurm-ops-parser-v8"
    assert "nodes" in payload["inspect_kinds"]
    assert payload["parser_versions"]["nodes"] == "nodes-delimited-v1"
    assert payload["parser_versions"]["squeue"] == "squeue-delimited-v4"
    assert payload["parser_versions"]["sacct"] == "sacct-delimited-v4"
    assert payload["parser_versions"]["sacct_binding"] == "sacct-binding-v4"
    assert payload["parser_versions"]["squeue_binding"] == "squeue-binding-v4"
    assert "EXEC" not in payload["operations"]

    helped = subprocess.run(
        [sys.executable, str(HELPER), "--help"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert helped.returncode == 0, helped.stderr
    for name in (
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
    ):
        assert name in helped.stdout


def test_helper_rejects_arbitrary_argv_without_executing(tmp_path):
    marker = tmp_path / "executed"
    argv = [
        sys.executable,
        str(HELPER),
        "/bin/sh",
        "-c",
        "touch " + str(marker),
    ]
    result = subprocess.run(
        argv, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 2
    assert not marker.exists()
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize(
    "payload, status, code",
    [
        (
            b"not json at all\n",
            "unsupported",
            "unsupported_frame",
        ),
        (
            b"\xff\xfe\x00not utf8",
            "unsupported",
            "unsupported_frame",
        ),
        (
            b'{"protocol_version":2,"request_id":"r1","op":"INSPECT",'
            b'"kind":"partitions","filters":{},"timeout_s":1,'
            b'"max_output_bytes":10}',
            "unsupported",
            "unsupported_protocol_version",
        ),
        (
            b'{"protocol_version":"1","request_id":"r1","op":"INSPECT",'
            b'"kind":"partitions","filters":{},"timeout_s":1,'
            b'"max_output_bytes":10}',
            "unsupported",
            "unsupported_protocol_version",
        ),
        (
            b'{"request_id":"r1","op":"INSPECT","kind":"partitions",'
            b'"filters":{},"timeout_s":1,"max_output_bytes":10}',
            "unsupported",
            "unsupported_protocol_version",
        ),
        (
            json.dumps(
                {
                    "protocol_version": 1,
                    "request_id": "r1",
                    "op": "EXEC",
                    "argv": ["/bin/sh"],
                }
            ).encode(),
            "unsupported",
            "unsupported_operation",
        ),
        (
            json.dumps(inspect_request("not-a-kind")).encode(),
            "unsupported",
            "unsupported_kind",
        ),
        (
            b'{"protocol_version":1,"protocol_version":1,"request_id":"r1",'
            b'"op":"INSPECT","kind":"partitions","filters":{},"timeout_s":1,'
            b'"max_output_bytes":10}',
            "rejected",
            "duplicate_key",
        ),
        (
            b'{"protocol_version":1,"request_id":"r1","op":"INSPECT",'
            b'"kind":"partitions","filters":{},"timeout_s":NaN,'
            b'"max_output_bytes":10}',
            "rejected",
            "invalid_number",
        ),
        (
            b'{"protocol_version":1,"request_id":"r1","op":"INSPECT",'
            b'"kind":"partitions","filters":{},"timeout_s":1e400,'
            b'"max_output_bytes":10}',
            "rejected",
            "invalid_number",
        ),
        (
            json.dumps(
                {
                    **inspect_request("partitions"),
                    "unexpected": True,
                }
            ).encode(),
            "rejected",
            "unknown_field",
        ),
        (
            json.dumps(
                {
                    **inspect_request("partitions"),
                    "timeout_s": True,
                }
            ).encode(),
            "rejected",
            "invalid_timeout",
        ),
    ],
)
def test_bad_frames_and_versions_are_graceful_and_run_nothing(
    scheduler, payload, status, code
):
    _proc, result = scheduler.call_raw(payload)
    assert result["status"] == status
    assert result["code"] == code
    assert result["remote_cost"] == 0
    assert result["records"] == []
    assert scheduler.invocations() == []


def test_missing_or_overlong_request_is_rejected_without_execution(
    scheduler,
):
    _proc, result = scheduler.call_raw(b'{"pad":"' + b"x" * 70000 + b'"}')
    assert result["status"] == "rejected"
    assert result["code"] == "request_too_large"
    assert scheduler.invocations() == []

    # Oversized non-JSON input still fails closed as an unknown frame and
    # never runs anything.
    _proc, result = scheduler.call_raw(b"x" * 70000)
    assert result["status"] == "unsupported"
    assert result["code"] == "unsupported_frame"
    assert scheduler.invocations() == []

    _proc, result = scheduler.call_raw(b"")
    assert result["status"] == "unsupported"
    assert result["code"] == "unsupported_frame"
    assert scheduler.invocations() == []


# ---------------------------------------------------------------------------
# INSPECT: fixed commands, projections, filtering, clean environment (T01/I04)
# ---------------------------------------------------------------------------

SINFO_OUTPUT = (
    "gpu-node1|gpu-long*|up|01:00:00|2|idle|96|256000|gpu:a100:4|gpu,volta\n"
    "gpu-node2|gpu-long*|up|01:00:00|2|mixed+drain|96|256000|gpu:a100:4|gpu,volta\n"
    "gpu-node2|gpu-debug|up|00:30:00|1|allocated|24|64000|gpu:a100:1|gpu\n"
    "gpu-node3|gpu-long*|up|infinite|2|down*|96|256000|(null)|gpu\n"
)


def test_inspect_partitions_uses_fixed_sinfo_template_and_clean_env(
    scheduler,
):
    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT)
    _proc, result = scheduler.call(
        inspect_request("partitions", {"partition": "gpu-long"})
    )
    assert result["status"] == "ok", result
    assert result["code"] == "ok"
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "sinfo-delimited-v2"
    assert result["observed_at"].endswith("Z")
    rows = result["records"]
    assert [row["node"] for row in rows] == [
        "gpu-node1",
        "gpu-node2",
        "gpu-node3",
    ]
    first = rows[0]
    assert first["partition"] == "gpu-long"
    assert first["state"] == "idle"
    assert first["unavailable"] is False
    assert first["cpus"] == 96
    assert first["memory_mib"] == 256000
    assert first["gpu_count"] == 4
    assert first["gpus"] == [{"type": "a100", "count": 4}]
    assert first["features"] == ["gpu", "volta"]
    assert first["partition_state"] == "up"
    assert first["partition_unavailable"] is False
    assert first["partition_time_limit_minutes"] == 60
    assert first["partition_time_limit_unlimited"] is False
    assert first["partition_node_count"] == 3
    drained = rows[1]
    assert drained["state"] == "mixed"
    assert "drain" in drained["state_flags"]
    assert drained["unavailable"] is True
    down = rows[2]
    assert down["state"] == "down"
    assert "not_responding" in down["state_flags"]
    assert down["unavailable"] is True
    assert down["gpu_count"] == 0
    assert down["gpus"] == []
    assert down["partition_time_limit_unlimited"] is True
    assert down["partition_time_limit_minutes"] is None

    invocations = scheduler.invocations("sinfo")
    assert len(invocations) == 1
    invocation = invocations[0]
    assert invocation["argv"] == [
        "-h",
        "-N",
        "-a",
        "-o",
        "%N|%P|%a|%l|%D|%T|%c|%m|%G|%f",
    ]
    assert invocation["stdin_b64"] == ""
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert invocation["env"]["HOME"] == pwd.getpwuid(os.getuid()).pw_dir
    for hostile in (
        "SLURM_CONF",
        "SLURM_JOB_ID",
        "SBATCH_OPTIONS",
        "BASH_ENV",
        "ENV",
        "PYTHONPATH",
        "USER",
    ):
        assert hostile not in invocation["env"]
    assert scheduler.invocations("scontrol") == []
    assert scheduler.invocations("sbatch") == []


def test_inspect_discover_partitions_reserves_cost_two_and_keeps_overlaps(
    scheduler,
):
    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT)
    _proc, result = scheduler.call(
        inspect_request("discover_partitions", {"partition": "gpu-long"})
    )
    assert result["status"] == "ok", result
    assert result["remote_cost"] == 2
    # Overlapping partitions remain distinct rows.
    assert len(result["records"]) == 3
    assert scheduler.invocations("scontrol") == []
    assert scheduler.invocations("sbatch") == []
    assert scheduler.invocations("scancel") == []


def test_inspect_discover_partitions_rejects_identical_duplicate_rows(
    scheduler,
):
    duplicate = "gpu-node1|gpu-long*|up|01:00:00|2|idle|96|256000|gpu:a100:4|gpu,volta\n"
    scheduler.set_behavior(
        "sinfo", stdout=SINFO_OUTPUT + duplicate
    )
    _proc, result = scheduler.call(
        inspect_request("discover_partitions", {"partition": "gpu-long"})
    )
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    assert result["records"] == []


def test_inspect_filtered_partition_excludes_decoy_rows_client_side(
    scheduler,
):
    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT)
    _proc, result = scheduler.call(
        inspect_request("discover_partitions", {"partition": "gpu-debug"})
    )
    assert result["status"] == "ok", result
    assert [row["partition"] for row in result["records"]] == ["gpu-debug"]
    assert [row["node"] for row in result["records"]] == ["gpu-node2"]
    assert result["records"][0]["partition_node_count"] == 1
    argv = scheduler.invocations("sinfo")[-1]["argv"]
    assert "-a" in argv
    assert "-p" not in argv


def test_inspect_rejects_injection_and_unresolved_queue_filter(
    scheduler,
):
    for bad_filter in (
        {"partition": "gpu-long;touch /tmp/x"},
        {"partition": "--wrap=evil"},
        {"partition": "gpu-long,other"},
        {"partition": "-gpu"},
        {"scheduler_id": "123,456"},
        {"scheduler_id": "123_1"},
        {"managed_job_id": "../escape"},
        {"partition": None, "queue": "short"},
    ):
        _proc, result = scheduler.call(
            inspect_request("partitions", bad_filter)
        )
        assert result["status"] == "rejected", (bad_filter, result)
        assert result["remote_cost"] == 0
    assert scheduler.invocations() == []


def test_inspect_malformed_json_control_and_non_utf8_output_fail_closed(
    scheduler,
):
    cases = [
        ("stdout", '{"sinfo": []}\n'),
        ("stdout", "only|three|fields\n"),
        (
            "stdout",
            "node1|gpu|up|01:00:00|1|idle|96|1000|gpu:1|bad\x07feature\n",
        ),
        ("stdout_hex", b"node1|gpu|up|01:00:00|1|idle|96|1000|gpu:1|\xff\n".hex()),
    ]
    for key, value in cases:
        scheduler.set_behavior("sinfo", **{key: value})
        _proc, result = scheduler.call(inspect_request("discover_partitions"))
        assert result["status"] == "inconclusive", (key, value, result)
        assert result["code"] == "parser_error"
        assert result["records"] == []
        assert result["remote_cost"] == 2
    # No scheduler mutation ever occurred.
    assert scheduler.invocations("sbatch") == []
    assert scheduler.invocations("scancel") == []


def test_inspect_truncation_and_huge_stderr_are_bounded(scheduler):
    scheduler.set_behavior("sinfo", stdout_repeat=200000)
    started = time.monotonic()
    _proc, result = scheduler.call(
        inspect_request("partitions", max_output_bytes=64, timeout_s=5)
    )
    elapsed = time.monotonic() - started
    assert result["status"] == "truncated"
    assert result["code"] == "output_truncated"
    assert result["records"] == []
    assert elapsed < 10.0

    scheduler.set_behavior("sinfo", stderr_repeat=200000)
    _proc, result = scheduler.call(
        inspect_request("partitions", max_output_bytes=64, timeout_s=5)
    )
    assert result["status"] == "truncated"
    assert result["code"] == "output_truncated"
    assert result["records"] == []


def test_inspect_json_expansion_returns_typed_truncated_within_mux_cap(
    scheduler,
):
    sinfo_rows = "".join(
        "gpu-node%04d|gpu-long|up|01:00:00|1600|idle|96|256000|"
        "gpu:a100:4|gpu,volta\n" % index
        for index in range(1600)
    )
    scheduler.set_behavior("sinfo", stdout=sinfo_rows)
    for requested in (262144, 1048576):
        proc, result = scheduler.call(
            inspect_request(
                "partitions", max_output_bytes=requested, timeout_s=5
            )
        )
        assert len(proc.stdout) <= 256 * 1024
        assert result["status"] == "truncated"
        assert result["code"] == "output_truncated"
        assert result["records"] == []
        assert result["parser_version"] == "sinfo-delimited-v2"
        assert result["remote_cost"] == 1

    squeue_rows = "".join(
        "%d\x1fRUNNING\x1fgpu-long\x1fjob-%d\x1f%s\x1f24\x1f1\x1f"
        "0:01\x1fNone\x1fnode%d\x1fN/A\x1f\n"
        % (100000 + index, index, USER, index)
        for index in range(1600)
    )
    scheduler.set_behavior("squeue", stdout=squeue_rows)
    proc, result = scheduler.call(
        inspect_request("jobs", max_output_bytes=1048576, timeout_s=5)
    )
    assert len(proc.stdout) <= 256 * 1024
    assert result["status"] == "truncated"
    assert result["code"] == "output_truncated"
    assert result["records"] == []
    assert result["parser_version"] == "squeue-delimited-v4"
    assert result["remote_cost"] == 1


def test_inspect_timeout_kills_process_group(scheduler, tmp_path):
    child_pid_file = tmp_path / "child.pid"
    scheduler.set_behavior(
        "sinfo",
        delay=30,
        ignore_term=True,
        spawn_child=[
            sys.executable,
            "-c",
            "import signal, time; "
            "signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)",
        ],
        child_pid_file=str(child_pid_file),
    )
    started = time.monotonic()
    _proc, result = scheduler.call(
        inspect_request("partitions", timeout_s=1),
        timeout=20,
    )
    elapsed = time.monotonic() - started
    assert result["status"] == "timeout"
    assert result["code"] == "timeout"
    assert result["records"] == []
    assert elapsed < 12.0
    invocations = scheduler.invocations("sinfo")
    assert len(invocations) == 1
    tool_pid = invocations[0]["pid"]
    _wait_for_file(child_pid_file)
    child_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline and (
        _process_alive(tool_pid) or _process_alive(child_pid)
    ):
        time.sleep(0.05)
    assert not _process_alive(tool_pid)
    assert not _process_alive(child_pid)


def test_inspect_sigterm_cancellation_kills_child_group(scheduler, tmp_path):
    child_pid_file = tmp_path / "cancel-child.pid"
    scheduler.set_behavior(
        "sinfo",
        delay=30,
        spawn_child=[
            sys.executable,
            "-c",
            "import time; time.sleep(60)",
        ],
        child_pid_file=str(child_pid_file),
    )
    env = scheduler.helper_env()
    proc = subprocess.Popen(
        [sys.executable, str(HELPER)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )
    proc.stdin.write(
        json.dumps(inspect_request("partitions", timeout_s=30)).encode("utf-8")
    )
    proc.stdin.close()
    _wait_for_file(child_pid_file)
    invocations = scheduler.invocations("sinfo")
    assert len(invocations) == 1
    tool_pid = invocations[0]["pid"]
    child_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
    proc.terminate()
    proc.wait(timeout=10)
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline and (
        _process_alive(tool_pid) or _process_alive(child_pid)
    ):
        time.sleep(0.05)
    assert not _process_alive(tool_pid)
    assert not _process_alive(child_pid)


def test_missing_tool_is_unavailable_distinct_from_parser_error(tmp_path):
    scheduler = FakeScheduler(tmp_path, tools=("squeue",))
    _proc, result = scheduler.call(inspect_request("partitions"))
    assert result["status"] == "unavailable"
    assert result["code"] == "scheduler_unavailable"
    assert result["records"] == []

    acct_root = tmp_path / "acct"
    acct_root.mkdir()
    missing_accounting = FakeScheduler(acct_root, tools=())
    _proc, result = missing_accounting.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "unavailable"
    assert result["code"] == "accounting_unavailable"


SQUEUE_OUTPUT = (
    "12345\x1fPENDING\x1fgpu-long\x1fjob-one\x1f{user}\x1f24\x1f1\x1f0:00\x1f(Resources)\x1f\x1f"
    "2026-12-17T12:00:00\x1f\n"
    "22222\x1fRUNNING\x1fgpu-long\x1fother-job\x1fother-user\x1f4\x1f1\x1f1:00\x1fNone\x1fnode9\x1fN/A\x1f\n"
    "33333\x1fRUNNING\x1fgpu-debug\x1fjob-three\x1f{user}\x1f4\x1f1\x1f1:00\x1fNone\x1fnode7\x1fN/A\x1f\n"
)

SACCT_OUTPUT = (
    "12345|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
    "2026-12-17T12:00:00|2026-12-17T12:10:00|2026-12-17T11:59:00|"
    "computemcp-3f780462ba7cf120cccb|tok-abc123|testcluster|"
    "gpu[01-02]|0|0:0|None\n"
    "12345|CANCELLED by 1000|gpu-long|proj|other-user|00:01:00|0:15|"
    "2026-12-17T12:00:00|2026-12-17T12:01:00|2026-12-17T11:59:00|"
    "computemcp-3f780462ba7cf120cccb|tok-abc123|testcluster|"
    "gpu03|1|0:15|(Cancelled by admin)\n"
)

SACCTMGR_OUTPUT = (
    "{user}|proj|gpu-long|normal,debug|normal|2\n"
    "{user}|proj-all||normal|normal|unlimited\n"
    "other-user|other|gpu-long|normal|normal|1\n"
)


def test_inspect_jobs_scopes_to_own_user_and_fixed_argv(scheduler):
    scheduler.set_behavior(
        "squeue", stdout=SQUEUE_OUTPUT.format(user=USER)
    )
    _proc, result = scheduler.call(
        inspect_request(
            "jobs",
            {"partition": "gpu-long", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "ok", result
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "squeue-delimited-v4"
    rows = result["records"]
    assert len(rows) == 1
    row = rows[0]
    assert row["scheduler_id"] == "12345"
    assert row["state"] == "PENDING"
    assert row["normalized_state"] == "PENDING"
    assert row["state_class"] == "pending"
    assert row["partition"] == "gpu-long"
    assert row["user"] == USER
    assert row["reason"] == "Resources"
    assert row["nodelist"] is None
    assert row["estimated_start"] == "2026-12-17T12:00:00Z"
    assert row["source"] == "squeue"
    assert row["comment"] == ""
    invocations = scheduler.invocations("squeue")
    assert len(invocations) == 1
    assert invocations[0]["argv"] == [
        "-h",
        "-o",
        "%i\x1f%T\x1f%P\x1f%j\x1f%u\x1f%C\x1f%D\x1f%M\x1f%r\x1f%N\x1f%S\x1f%k",
        "-u",
        USER,
        "--all",
        "-j",
        "12345",
        "-p",
        "gpu-long",
    ]
    assert invocations[0]["env"] == _clean_env_expected(scheduler.bin_dir)
    # Own-user listing without a scheduler id still never asks for --me or
    # another user and filters foreign rows.
    _proc, result = scheduler.call(inspect_request("jobs"))
    assert result["status"] == "ok"
    assert [r["scheduler_id"] for r in result["records"]] == [
        "12345",
        "33333",
    ]
    assert all(r["user"] == USER for r in result["records"])
    assert scheduler.invocations("sbatch") == []


def test_inspect_diagnose_requires_scheduler_id_and_uses_squeue_only(
    scheduler,
):
    scheduler.set_behavior(
        "squeue", stdout=SQUEUE_OUTPUT.format(user=USER)
    )
    _proc, result = scheduler.call(
        inspect_request("diagnose")
    )
    assert result["status"] == "rejected"
    assert result["code"] == "missing_required_filter"
    assert scheduler.invocations() == []

    _proc, result = scheduler.call(
        inspect_request(
            "diagnose",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "ok", result
    assert result["records"][0]["reason"] == "Resources"
    assert result["remote_cost"] == 1
    assert len(scheduler.invocations("squeue")) == 1
    assert scheduler.invocations("sbatch") == []
    assert scheduler.invocations("scancel") == []


def test_inspect_accounting_requires_binding_and_filters_own_user(
    scheduler,
):
    scheduler.set_behavior(
        "sacct", stdout=SACCT_OUTPUT.format(user=USER)
    )
    _proc, result = scheduler.call(
        inspect_request("accounting", {"managed_job_id": "job-1"})
    )
    assert result["status"] == "rejected"
    assert result["code"] == "missing_required_filter"
    assert scheduler.invocations() == []

    _proc, result = scheduler.call(
        inspect_request("accounting", {"scheduler_id": "12345"})
    )
    assert result["status"] == "rejected"
    assert result["code"] == "missing_required_filter"
    assert scheduler.invocations() == []

    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "ok", result
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "sacct-delimited-v4"
    rows = result["records"]
    assert len(rows) == 1
    assert rows[0]["scheduler_id"] == "12345"
    assert rows[0]["user"] == USER
    assert rows[0]["state"] == "COMPLETED"
    assert rows[0]["normalized_state"] == "COMPLETED"
    assert rows[0]["state_class"] == "terminal"
    assert rows[0]["exit_code"] == "0:0"
    assert rows[0]["submit"] == "2026-12-17T11:59:00Z"
    assert rows[0]["start"] == "2026-12-17T12:00:00Z"
    assert rows[0]["end"] == "2026-12-17T12:10:00Z"
    assert rows[0]["job_name"] == "computemcp-3f780462ba7cf120cccb"
    assert rows[0]["cluster"] == "testcluster"
    assert rows[0]["node_list"] == "gpu[01-02]"
    assert rows[0]["timed_out"] is False
    assert rows[0]["derived_exit_code"] == "0:0"
    assert rows[0]["reason"] is None
    assert result["sacct_field_variant"] == "timed_out"
    sacct_calls = scheduler.invocations("sacct")
    assert [call["argv"] for call in sacct_calls] == [
        ["--helpformat"],
        [
            "-X",
            "-n",
            "-P",
            "-j",
            "12345",
            "-u",
            USER,
            "--format=JobID,State,Partition,Account,User,Elapsed,ExitCode,"
            "Start,End,Submit,JobName,Comment,Cluster,NodeList,TimedOut,"
            "DerivedExitCode,Reason",
            "--local",
        ],
    ]
    invocation = sacct_calls[-1]
    assert invocation["argv"] == [
        "-X",
        "-n",
        "-P",
        "-j",
        "12345",
        "-u",
        USER,
        "--format=JobID,State,Partition,Account,User,Elapsed,ExitCode,"
        "Start,End,Submit,JobName,Comment,Cluster,NodeList,TimedOut,"
        "DerivedExitCode,Reason",
        "--local",
    ]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.invocations("sbatch") == []


def test_inspect_accounting_cluster_filter_scopes_sacct_and_filters_rows(
    scheduler,
):
    row = (
        "12345|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00|2026-12-17T12:10:00|2026-12-17T11:59:00|"
        "computemcp-3f780462ba7cf120cccb|tok-abc123|{cluster}|"
        "node1|0||\n"
    )
    scheduler.set_behavior(
        "sacct",
        stdout=row.format(user=USER, cluster="testcluster")
        + row.format(user=USER, cluster="foreigncluster"),
        exit_code=0,
    )
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {
                "managed_job_id": "job-1",
                "scheduler_id": "12345",
                "cluster": "testcluster",
            },
        )
    )
    assert result["status"] == "ok", result
    assert len(result["records"]) == 1
    assert result["records"][0]["cluster"] == "testcluster"
    invocation = scheduler.invocations("sacct")[-1]
    assert invocation["argv"][-1] == "--clusters=testcluster"
    assert "--local" not in invocation["argv"]
    assert "Cluster" in " ".join(invocation["argv"])


def test_accounting_helper_ignores_unrelated_and_fails_on_managed_array_rows(
    scheduler,
):
    plain = (
        "12345|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00|2026-12-17T12:10:00|2026-12-17T11:59:00|"
        "computemcp-3f780462ba7cf120cccb|tok-abc123|testcluster|"
        "node1|0|0:0|None"
    ).format(user=USER)
    unrelated_array = (
        "99999_[1-9]|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00|2026-12-17T12:10:00|2026-12-17T11:59:00|"
        "unrelated-step|cmcp-other|testcluster|node9|0||"
    ).format(user=USER)
    scheduler.set_behavior(
        "sacct",
        stdout=unrelated_array + "\n" + plain + "\n",
        exit_code=0,
    )
    filters = {"managed_job_id": "job-1", "scheduler_id": "12345"}
    _proc, result = scheduler.call(inspect_request("accounting", filters))
    assert result["status"] == "ok", result
    assert [row["scheduler_id"] for row in result["records"]] == ["12345"]

    # An array/step row claiming the canonical managed name, protected id or
    # durable token must fail closed before the gateway can accept evidence.
    for bad_line in (
        (
            "12345_[1-9]|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
            "2026-12-17T12:00:00|2026-12-17T12:10:00|"
            "2026-12-17T11:59:00|other-name|cmcp-other|testcluster|"
            "node1|0||"
        ).format(user=USER),
        (
            "99999_[1-9]|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
            "2026-12-17T12:00:00|2026-12-17T12:10:00|"
            "2026-12-17T11:59:00|computemcp-3f780462ba7cf120cccb|cmcp-other|testcluster|"
            "node1|0||"
        ).format(user=USER),
    ):
        scheduler.reset_log()
        scheduler.set_behavior("sacct", stdout=bad_line + "\n", exit_code=0)
        _proc, result = scheduler.call(
            inspect_request("accounting", filters)
        )
        assert result["status"] == "inconclusive", bad_line
        assert result["code"] == "parser_error", bad_line
        assert result["records"] == []

    module = _load_helper_module()
    assert module.parse_sacct_rows(
        unrelated_array,
        managed_job_id="job-1",
        protected_scheduler_id="12345",
    ) == []
    assert module.parse_sacct_rows(
        (
            "99999_1|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
            "2026-12-17T12:00:00|2026-12-17T12:10:00|"
            "2026-12-17T11:59:00|unrelated-step|tok-abc123|testcluster|"
            "node1|0||"
        ).format(user=USER),
        managed_job_id="job-1",
        protected_scheduler_id="12345",
    ) == []
    with pytest.raises(module.ParserError):
        module.parse_sacct_rows(
            (
                "99999_1|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
                "2026-12-17T12:00:00|2026-12-17T12:10:00|"
                "2026-12-17T11:59:00|computemcp-3f780462ba7cf120cccb|"
                "tok-abc123|testcluster|node1|0||"
            ).format(user=USER),
            managed_job_id="job-1",
            protected_scheduler_id="12345",
        )


def test_accounting_and_binding_skip_pipe_in_unrelated_job_rows(scheduler):
    module = _load_helper_module()
    canonical = (
        "12345|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00|2026-12-17T12:10:00|2026-12-17T11:59:00|"
        "{name}|tok-abc123|testcluster|node1|0|0:0|None"
    ).format(user=USER, name=BINDING_JOB_NAME)
    unrelated_pipe = (
        "99999|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00|2026-12-17T12:10:00|2026-12-17T11:59:00|"
        "manual|job|manual-comment|testcluster|node2|0||"
    ).format(user=USER)
    rows = module.parse_sacct_rows(
        unrelated_pipe + "\n" + canonical,
        managed_job_id="job-1",
        protected_scheduler_id="12345",
    )
    assert [row["scheduler_id"] for row in rows] == ["12345"]

    # INSPECT accounting keeps the managed row instead of aborting on the
    # unrelated pipe-containing own-user row.
    scheduler.set_behavior(
        "sacct",
        stdout=unrelated_pipe + "\n" + canonical + "\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "ok", result
    assert [row["scheduler_id"] for row in result["records"]] == ["12345"]
    assert result["warnings"] == ["skipped_malformed_sacct_row_1"]

    # A malformed row carrying the managed canonical name still fails closed.
    managed_pipe = canonical.replace("|tok-abc123|", "|tok|abc|")
    scheduler.set_behavior("sacct", stdout=managed_pipe + "\n", exit_code=0)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"

    # OBSERVE binding recovery skips the same unrelated pipe row.
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior(
        "sacct",
        stdout=(
            unrelated_pipe
            + "\n"
            + BINDING_SACCT_LINE.format(user=USER)
            + "\n"
        ),
        exit_code=0,
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "ok", result
    assert result["records"][0]["scheduler_id"] == "55555"

    # A malformed binding row for the expected canonical name fails closed.
    bad_binding = BINDING_SACCT_LINE.format(user=USER).replace(
        BINDING_JOB_NAME, BINDING_JOB_NAME + "|suffix"
    )
    scheduler.set_behavior(
        "sacct", stdout=bad_binding + "\n", exit_code=0
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    assert result["records"] == []


def _sacct_row_text(
    *,
    variant="timed_out",
    job_id="12345",
    state="COMPLETED",
    partition="gpu-long",
    account="proj",
    user=None,
    elapsed="00:10:00",
    exit_code="0:0",
    start="2026-12-17T12:00:00",
    end="2026-12-17T12:10:00",
    submit="2026-12-17T11:59:00",
    job_name="computemcp-3f780462ba7cf120cccb",
    comment="tok-abc123",
    cluster="testcluster",
    node_list="gpu[01-02]",
    timed_out="0",
    derived_exit_code="0:0",
    reason="None",
):
    values = [
        job_id,
        state,
        partition,
        account,
        user or USER,
        elapsed,
        exit_code,
        start,
        end,
        submit,
        job_name,
        comment,
        cluster,
        node_list,
        derived_exit_code,
        reason,
    ]
    if variant == "timed_out":
        values.insert(14, timed_out)
    elif variant != "base":
        raise AssertionError("unknown variant")
    return "|".join(values)


def _sacct_helpformat(timed_out=True):
    fields = [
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
    ]
    if timed_out:
        fields.insert(14, "TimedOut")
    return " ".join(fields) + "\n"


def _nodelist_of_bytes(total, groups=32):
    base = total - (groups - 1)
    length, extra = divmod(base, groups)
    names = []
    for index in range(groups):
        prefix = "n%02d" % index
        name_length = length + (1 if index < extra else 0)
        assert name_length >= len(prefix)
        names.append(prefix + "0" * (name_length - len(prefix)))
    value = ",".join(names)
    assert len(value.encode("utf-8")) == total
    return value


def test_sacct_row_requires_selected_variant_field_count_and_projects_fields():
    module = _load_helper_module()
    assert module.SACCT_PARSER == "sacct-delimited-v4"
    assert module.PARSER_VERSIONS["sacct"] == "sacct-delimited-v4"
    assert module.SACCT_FORMAT_TIMED_OUT.endswith(
        "NodeList,TimedOut,DerivedExitCode,Reason"
    )
    assert module.SACCT_FORMAT_BASE.endswith(
        "NodeList,DerivedExitCode,Reason"
    )
    assert "TimedOut" not in module.SACCT_FORMAT_BASE

    line = _sacct_row_text(
        variant="timed_out",
        state="NODE_FAIL",
        exit_code="1:15",
        node_list="gpu[01-02,06]",
        timed_out="1",
        derived_exit_code="1:15",
        reason="NodeFailure",
    )
    assert len(line.split("|")) == 17
    row = module._parse_sacct_row(
        line,
        variant="timed_out",
        managed_job_id="job-1",
        protected_scheduler_id="12345",
    )
    assert row["node_list"] == "gpu[01-02,06]"
    assert row["timed_out"] is True
    assert row["derived_exit_code"] == "1:15"
    assert row["reason"] == "NodeFailure"
    assert row["comment"] == "tok-abc123"

    empty = module._parse_sacct_row(
        _sacct_row_text(
            variant="timed_out",
            node_list="",
            timed_out="",
            derived_exit_code="",
            reason="",
        ),
        variant="timed_out",
    )
    assert empty["node_list"] is None
    assert empty["timed_out"] is None
    assert empty["derived_exit_code"] is None
    assert empty["reason"] is None

    base_line = _sacct_row_text(
        variant="base",
        state="NODE_FAIL",
        node_list="gpu[01-02,06]",
        derived_exit_code="1:15",
        reason="NodeFailure",
    )
    assert len(base_line.split("|")) == 16
    base_row = module._parse_sacct_row(
        base_line,
        variant="base",
        managed_job_id="job-1",
        protected_scheduler_id="12345",
    )
    assert base_row["node_list"] == "gpu[01-02,06]"
    assert "timed_out" not in base_row
    assert base_row["derived_exit_code"] == "1:15"
    assert base_row["reason"] == "NodeFailure"

    # The old 13-field row and an extra-delimiter 18-field row both fail;
    # managed rows fail closed instead of being skipped.  Each selected variant
    # accepts only its own field count for the process.
    old_row = "|".join(_sacct_row_text().split("|")[:13])
    with pytest.raises(module.ParserError, match="13 fields"):
        module._parse_sacct_row(old_row, variant="timed_out")
    extra_row = _sacct_row_text(reason="bad|reason")
    with pytest.raises(module.ParserError, match="18 fields"):
        module._parse_sacct_row(extra_row, variant="timed_out")
    with pytest.raises(module.ParserError, match="16 fields"):
        module._parse_sacct_row(base_line, variant="timed_out")
    with pytest.raises(module.ParserError, match="17 fields"):
        module._parse_sacct_row(line, variant="base")
    with pytest.raises(module.ParserError, match="managed sacct row malformed"):
        module.parse_sacct_rows(
            old_row,
            variant="timed_out",
            managed_job_id="job-1",
            protected_scheduler_id="12345",
        )
    with pytest.raises(module.ParserError, match="no valid sacct rows"):
        module.parse_sacct_rows(
            "99999|COMPLETED|gpu-long|proj|%s|00:10:00|0:0|Unknown|Unknown|"
            "Unknown|other|tok|testcluster" % USER,
            variant="timed_out",
        )
    assert "NodeList,TimedOut,DerivedExitCode,Reason" in module.SACCT_FORMAT


def test_sacct_field_variant_probe_caches_and_fails_closed_on_bad_output():
    module = _load_helper_module()
    module._SACCT_PROBE_CACHE = None
    module._SACCT_ACTIVE_VARIANT = module.SACCT_VARIANT_TIMED_OUT
    calls = []

    def fake_run(executable, args, **kwargs):
        calls.append((executable, list(args), kwargs))
        return module.CommandOutcome(
            "ok",
            "",
            0,
            _sacct_helpformat(timed_out=False).encode("utf-8"),
            stderr=b"",
        )

    module.run_fixed_command = fake_run
    assert module._resolve_sacct_field_variant(5) == module.SACCT_VARIANT_BASE
    assert module._resolve_sacct_field_variant(5) == module.SACCT_VARIANT_BASE
    assert len(calls) == 1
    assert calls[0][0] == "sacct"
    assert calls[0][1] == ["--helpformat"]
    assert module._SACCT_ACTIVE_VARIANT == module.SACCT_VARIANT_BASE
    base_row = module.parse_sacct_rows(
        _sacct_row_text(variant="base"),
        managed_job_id="job-1",
        protected_scheduler_id="12345",
    )
    assert len(base_row) == 1
    assert "timed_out" not in base_row[0]
    with pytest.raises(
        module.ParserError, match="managed sacct row malformed"
    ):
        module.parse_sacct_rows(
            _sacct_row_text(variant="timed_out"),
            managed_job_id="job-1",
            protected_scheduler_id="12345",
        )

    module = _load_helper_module()
    module._SACCT_PROBE_CACHE = None
    failure_calls = []

    def failing_run(executable, args, **kwargs):
        failure_calls.append(list(args))
        return module.CommandOutcome(
            "ok", "", 1, b"", stderr=b"sacct: error: Invalid field\n"
        )

    module.run_fixed_command = failing_run
    for _ in range(2):
        with pytest.raises(module._SacctFieldProbeError) as excinfo:
            module._resolve_sacct_field_variant(5)
        assert excinfo.value.code == "accounting_unavailable"
    assert failure_calls == [["--helpformat"]]

    module = _load_helper_module()
    module._SACCT_PROBE_CACHE = None

    def malformed_run(executable, args, **kwargs):
        return module.CommandOutcome(
            "ok", "", 0, b"JobID State\n", stderr=b""
        )

    module.run_fixed_command = malformed_run
    with pytest.raises(module._SacctFieldProbeError) as excinfo:
        module._resolve_sacct_field_variant(5)
    assert excinfo.value.code == "accounting_unavailable"


def test_accounting_selects_base_variant_when_sacct_lacks_timedout(scheduler):
    base_row = _sacct_row_text(
        variant="base",
        state="NODE_FAIL",
        exit_code="1:15",
        node_list="gpu[01-02,06]",
        derived_exit_code="1:15",
        reason="NodeFailure",
    )
    scheduler.set_behavior(
        "sacct",
        helpformat_stdout=_sacct_helpformat(timed_out=False),
        helpformat_exit_code=0,
        stdout=base_row + "\n",
        exit_code=0,
    )
    request = inspect_request(
        "accounting",
        {"managed_job_id": "job-1", "scheduler_id": "12345"},
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sacct-delimited-v4"
    assert result["sacct_field_variant"] == "base"
    row = result["records"][0]
    assert row["node_list"] == "gpu[01-02,06]"
    assert "timed_out" not in row
    assert row["derived_exit_code"] == "1:15"
    assert row["reason"] == "NodeFailure"
    calls = scheduler.invocations("sacct")
    assert calls[0]["argv"] == ["--helpformat"]
    assert calls[1]["argv"][-2] == (
        "--format=JobID,State,Partition,Account,User,Elapsed,ExitCode,"
        "Start,End,Submit,JobName,Comment,Cluster,NodeList,"
        "DerivedExitCode,Reason"
    )
    assert "TimedOut" not in calls[1]["argv"][-2]
    assert calls[1]["argv"][-1] == "--local"

    # A 17-field row under the selected 16-field variant fails closed.
    scheduler.set_behavior(
        "sacct",
        helpformat_stdout=_sacct_helpformat(timed_out=False),
        helpformat_exit_code=0,
        stdout=_sacct_row_text(variant="timed_out") + "\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    assert result["records"] == []

    # Base variant still enforces the bounded NodeList and strict fields.
    scheduler.set_behavior(
        "sacct",
        helpformat_stdout=_sacct_helpformat(timed_out=False),
        helpformat_exit_code=0,
        stdout=(
            _sacct_row_text(variant="base", node_list="gpu[1-257]") + "\n"
        ),
        exit_code=0,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    scheduler.set_behavior(
        "sacct",
        helpformat_stdout=_sacct_helpformat(timed_out=False),
        helpformat_exit_code=0,
        stdout=(
            _sacct_row_text(variant="base", derived_exit_code="bad") + "\n"
        ),
        exit_code=0,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"


def test_accounting_timedout_variant_rejects_16_field_rows_and_strict_values(
    scheduler,
):
    request = inspect_request(
        "accounting",
        {"managed_job_id": "job-1", "scheduler_id": "12345"},
    )
    scheduler.set_behavior(
        "sacct",
        helpformat_stdout=_sacct_helpformat(timed_out=True),
        helpformat_exit_code=0,
        stdout=_sacct_row_text(variant="base") + "\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    assert result["records"] == []

    scheduler.set_behavior(
        "sacct",
        helpformat_stdout=_sacct_helpformat(timed_out=True),
        helpformat_exit_code=0,
        stdout=_sacct_row_text(timed_out="2") + "\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"


@pytest.mark.parametrize(
    "behavior",
    [
        {"helpformat_exit_code": 1, "helpformat_stderr": "sacct: error\n"},
        {"helpformat_exit_code": 0, "helpformat_stdout": ""},
        {"helpformat_exit_code": 0, "helpformat_stdout": "JobID State\n"},
    ],
)
def test_accounting_probe_failure_fails_closed_without_query(
    scheduler, behavior
):
    scheduler.set_behavior("sacct", stdout="", exit_code=0, **behavior)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "unavailable", result
    assert result["code"] == "accounting_unavailable"
    assert result["records"] == []
    calls = scheduler.invocations("sacct")
    assert len(calls) == 1
    assert calls[0]["argv"] == ["--helpformat"]


def test_sacct_field_rules_reject_invalid_and_overlong_values_without_truncation():
    module = _load_helper_module()
    for token in ("", "(null)", "none", "n/a", "None"):
        row = module._parse_sacct_row(
            _sacct_row_text(node_list=token, reason="None")
        )
        assert row["node_list"] is None
        assert row["reason"] is None
    exact_512 = _nodelist_of_bytes(512)
    exact_513 = _nodelist_of_bytes(513)
    assert (
        module._parse_sacct_row(
            _sacct_row_text(node_list=exact_512)
        )["node_list"]
        == exact_512
    )
    with pytest.raises(module.ParserError, match="too long"):
        module._parse_sacct_row(_sacct_row_text(node_list=exact_513))
    with pytest.raises(module.ParserError, match="too long"):
        module._parse_sacct_row(_sacct_row_text(node_list=",".join(["n"] * 300)))
    with pytest.raises(module.ParserError, match="expands to too many nodes"):
        module._parse_sacct_row(_sacct_row_text(node_list="gpu[1-257]"))
    assert (
        module._parse_sacct_row(
            _sacct_row_text(node_list="gpu[1-256]")
        )["node_list"]
        == "gpu[1-256]"
    )
    with pytest.raises(module.ParserError, match="expands to too many nodes"):
        module._parse_sacct_row(
            _sacct_row_text(node_list="rack[1-2]node[1-200]")
        )
    assert (
        module._parse_sacct_row(
            _sacct_row_text(node_list="rack[1-2]node[1-128]")
        )["node_list"]
        == "rack[1-2]node[1-128]"
    )

    for bad in ("2", "true", "yes", "(null)", "none", "0.0"):
        with pytest.raises(module.ParserError, match="timed out"):
            module._parse_sacct_row(_sacct_row_text(timed_out=bad))
    for bad in ("1", "1:", "12345:0", "a:b", "1:2:3", "(null)"):
        with pytest.raises(module.ParserError, match="derived exit code"):
            module._parse_sacct_row(
                _sacct_row_text(derived_exit_code=bad)
            )
    for good in ("0:0", "127:137", "1234:5678"):
        assert (
            module._parse_sacct_row(
                _sacct_row_text(derived_exit_code=good)
            )["derived_exit_code"]
            == good
        )

    with pytest.raises(module.ParserError, match="reason too long"):
        module._parse_sacct_row(_sacct_row_text(reason="r" * 129))
    for bad_reason in (
        "\x1b[31mred",
        "\u202erev",
        "line\tbreak",
        "bad\x7fcontrol",
        "bad reason!",
    ):
        with pytest.raises(module.ParserError):
            module._parse_sacct_row(_sacct_row_text(reason=bad_reason))
    assert module._parse_sacct_row(
        _sacct_row_text(reason="(NodeFailure)")
    )["reason"] == "NodeFailure"


def test_inspect_jobs_diagnose_partitions_and_associations_thread_cluster_filter(
    scheduler,
):
    scheduler.set_behavior(
        "squeue", stdout=SQUEUE_OUTPUT.format(user=USER)
    )
    _proc, result = scheduler.call(
        inspect_request("jobs", {"cluster": "site-a"})
    )
    assert result["status"] == "ok", result
    jobs_argv = scheduler.invocations("squeue")[-1]["argv"]
    assert jobs_argv[-1] == "--clusters=site-a"
    assert "--local" not in jobs_argv

    _proc, result = scheduler.call(
        inspect_request(
            "diagnose",
            {
                "managed_job_id": "job-1",
                "scheduler_id": "12345",
                "cluster": "site-b",
            },
        )
    )
    assert result["status"] == "ok", result
    diagnose_argv = scheduler.invocations("squeue")[-1]["argv"]
    assert diagnose_argv[-1] == "--clusters=site-b"
    assert "-j" in diagnose_argv and "12345" in diagnose_argv

    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT)
    _proc, result = scheduler.call(
        inspect_request(
            "partitions", {"partition": "gpu-long", "cluster": "site-c"}
        )
    )
    assert result["status"] == "ok", result
    sinfo_argv = scheduler.invocations("sinfo")[-1]["argv"]
    assert sinfo_argv[-1] == "--clusters=site-c"
    assert "-a" in sinfo_argv
    assert "-p" not in sinfo_argv

    _proc, result = scheduler.call(
        inspect_request("discover_partitions", {"cluster": "site-d"})
    )
    assert result["status"] == "ok", result
    assert scheduler.invocations("sinfo")[-1]["argv"][-1] == "--clusters=site-d"

    scheduler.set_behavior(
        "sacctmgr", stdout=SACCTMGR_OUTPUT.format(user=USER)
    )
    _proc, result = scheduler.call(
        inspect_request("own_associations", {"cluster": "site-e"})
    )
    assert result["status"] == "ok", result
    mgr_argv = scheduler.invocations("sacctmgr")[-1]["argv"]
    assert "cluster=site-e" in mgr_argv

    # Local behavior is unchanged when no cluster filter is supplied.
    scheduler.set_behavior(
        "squeue", stdout=SQUEUE_OUTPUT.format(user=USER)
    )
    _proc, result = scheduler.call(inspect_request("jobs"))
    assert result["status"] == "ok", result
    local_argv = scheduler.invocations("squeue")[-1]["argv"]
    assert not any(arg.startswith("--clusters=") for arg in local_argv)


def test_inspect_own_associations_uses_read_only_scoped_sacctmgr(
    scheduler,
):
    scheduler.set_behavior(
        "sacctmgr", stdout=SACCTMGR_OUTPUT.format(user=USER)
    )
    _proc, result = scheduler.call(
        inspect_request("own_associations", {"partition": "gpu-long"})
    )
    assert result["status"] == "ok", result
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "sacctmgr-delimited-v1"
    rows = result["records"]
    # other-user is filtered; the partition-less association applies to the
    # filtered partition as well.
    assert len(rows) == 2
    assert all(row["user"] == USER for row in rows)
    by_account = {row["account"]: row for row in rows}
    assert by_account["proj"]["partition"] == "gpu-long"
    assert by_account["proj"]["qos"] == "normal,debug"
    assert by_account["proj"]["max_nodes"] == 2
    assert by_account["proj"]["max_nodes_unlimited"] is False
    assert by_account["proj-all"]["partition"] is None
    assert by_account["proj-all"]["max_nodes"] is None
    assert by_account["proj-all"]["max_nodes_unlimited"] is True
    invocation = scheduler.invocations("sacctmgr")[0]
    assert invocation["argv"] == [
        "-n",
        "-P",
        "show",
        "assoc",
        "where",
        "user=" + USER,
        "format=User,Account,Partition,QOS,DefaultQOS,MaxNodes",
    ]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.invocations("scontrol") == []


# ---------------------------------------------------------------------------
# TEST_ONLY: verified fixed sbatch, script on stdin, never submits (T01/D04)
# ---------------------------------------------------------------------------


def test_test_only_invokes_fixed_sbatch_records_exact_argv_stdin_env(
    scheduler,
):
    scheduler.set_behavior(
        "sbatch",
        stdout="sbatch: Job 4242 to start at 2026-12-17T12:00:00\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "ok", result
    assert result["code"] == "test_passed"
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "sbatch-delimited-v1"
    assert result["observed_at"].endswith("Z")
    assert len(result["records"]) == 1
    record = result["records"][0]
    assert record["submitted"] is False
    assert record["test_only"] is True
    assert record["exit_status"] == 0
    assert record["plan_digest"] == PLAN_DIGEST
    assert record["renderer_revision"] == RENDERER_REVISION
    assert "job_id" not in record
    assert "scheduler_id" not in record
    assert record["diagnostics"] == []

    invocations = scheduler.invocations("sbatch")
    assert len(invocations) == 1
    invocation = invocations[0]
    assert invocation["argv"] == TEST_ONLY_ARGV
    assert "--test-only" in invocation["argv"]
    assert base64.b64decode(invocation["stdin_b64"]) == TRUSTED_SCRIPT
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert invocation["env"]["PATH"] == (
        f"{scheduler.bin_dir}:/usr/local/bin:/usr/bin:/bin"
    )
    assert invocation["env"]["HOME"] == pwd.getpwuid(os.getuid()).pw_dir
    for hostile in (
        "SLURM_CONF",
        "SLURM_JOB_ID",
        "SBATCH_OPTIONS",
        "SBATCH_EXPORT",
        "BASH_ENV",
        "ENV",
        "PYTHONPATH",
        "TMPDIR",
        "USER",
    ):
        assert hostile not in invocation["env"]
    # The validation path must never look like a real submission.
    real = [
        inv
        for inv in invocations
        if "--test-only" not in inv["argv"]
    ]
    assert real == []
    assert scheduler.invocations("scancel") == []
    assert scheduler.invocations("srun") == []


def test_test_only_scheduler_rejection_is_rejected_and_never_retries(
    scheduler,
):
    scheduler.set_behavior(
        "sbatch",
        stdout="",
        stderr="sbatch: error: Invalid account\nsbatch: error: Batch job submission failed\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "rejected"
    assert result["code"] == "scheduler_rejected"
    assert result["remote_cost"] == 1
    records = result["records"]
    assert len(records) == 1
    assert records[0]["submitted"] is False
    assert records[0]["exit_status"] == 1
    assert any("Invalid account" in line for line in records[0]["diagnostics"])
    invocations = scheduler.invocations("sbatch")
    assert len(invocations) == 1
    assert "--test-only" in invocations[0]["argv"]
    assert [
        inv for inv in invocations if "--test-only" not in inv["argv"]
    ] == []


def test_test_only_diagnostics_strip_control_characters(scheduler):
    scheduler.set_behavior(
        "sbatch",
        stdout="",
        stderr="sbatch: error: Invalid account \x1b[31mname\x07\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "rejected"
    diagnostics = result["records"][0]["diagnostics"]
    assert diagnostics
    for line in diagnostics:
        assert "\x1b" not in line
        assert "\x07" not in line


def _replace_option(argv, name, replacement):
    result = []
    replaced = False
    for item in argv:
        if item == "--" + name or item.startswith("--" + name + "="):
            if replacement is not None:
                result.append(replacement)
            replaced = True
        else:
            result.append(item)
    if replacement is not None and not replaced:
        result.append(replacement)
    return result


def _without_test_only():
    return [item for item in TEST_ONLY_ARGV if item != "--test-only"]


def _invalid_test_only_cases():
    cases = []
    cases.append(("missing_test_only", {"argv": _without_test_only()}, "test_only_required"))
    cases.append(("duplicate_test_only", {"argv": TEST_ONLY_ARGV + ["--test-only"]}, "duplicate_option"))
    cases.append(("test_only_value", {"argv": _replace_option(TEST_ONLY_ARGV, "test-only", "--test-only=true")}, "invalid_option_value"))
    for forbidden in (
        "--wrap=evil",
        "--export=ALL",
        "--get-user-env",
        "--array=1-2",
        "--dependency=afterok:1",
        "--reservation=blocked",
        "--licenses=foo",
        "--foo-plugin=bar",
        "-J=job",
        "/tmp/script.sh",
    ):
        argv = TEST_ONLY_ARGV[:-1] + [forbidden, "--test-only"]
        cases.append(("forbidden:" + forbidden, {"argv": argv}, "forbidden_option"))
    cases.append(("duplicate_nodes", {"argv": TEST_ONLY_ARGV + ["--nodes=2"]}, "duplicate_option"))
    cases.append(("account_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "account", "--account=other")}, "constraint_mismatch"))
    cases.append(("partition_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "partition", "--partition=other")}, "constraint_mismatch"))
    cases.append(("qos_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "qos", "--qos=debug")}, "constraint_mismatch"))
    cases.append(("qos_unexpected", {"argv": _replace_option(TEST_ONLY_ARGV, "qos", None)}, "constraint_mismatch"))
    cases.append(("time_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "time", "--time=00:30:00")}, "constraint_mismatch"))
    cases.append(("nodes_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "nodes", "--nodes=2")}, "constraint_mismatch"))
    cases.append(("gres_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "gres", "--gres=gpu:2")}, "constraint_mismatch"))
    cases.append(("gpus_zero_conflict", {"constraints": {**TEST_CONSTRAINTS, "gpus_per_node": 0}}, "constraint_mismatch"))
    cases.append(("cpus_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "cpus-per-task", "--cpus-per-task=48")}, "constraint_mismatch"))
    cases.append(
        (
            "task_layout_cpus_mismatch",
            {
                "argv": _replace_option(
                    TEST_ONLY_ARGV, "ntasks-per-node", "--ntasks-per-node=2"
                )
            },
            "constraint_mismatch",
        )
    )
    cases.append(
        (
            "ntasks_mismatch",
            {
                "argv": _replace_option(
                    _replace_option(TEST_ONLY_ARGV, "nodes", "--nodes=2"),
                    "gres",
                    "--gres=gpu:1",
                )
                + ["--ntasks=3"],
                "constraints": {**TEST_CONSTRAINTS, "nodes": 2},
            },
            "constraint_mismatch",
        )
    )
    cases.append(
        (
            "mincpus_cpus_mismatch",
            {"argv": TEST_ONLY_ARGV[:-1] + ["--mincpus=48", "--test-only"]},
            "constraint_mismatch",
        )
    )
    cases.append(
        (
            "gpus_total_mismatch",
            {
                "argv": _replace_option(
                    _replace_option(TEST_ONLY_ARGV, "nodes", "--nodes=2"),
                    "gres",
                    "--gpus=2",
                ),
                "constraints": {
                    **TEST_CONSTRAINTS,
                    "nodes": 2,
                    "gpus_per_node": 2,
                },
            },
            "constraint_mismatch",
        )
    )
    cases.append(
        (
            "gpus_per_task_mismatch",
            {
                "argv": _replace_option(
                    _replace_option(
                        _replace_option(
                            _replace_option(
                                TEST_ONLY_ARGV,
                                "nodes",
                                "--nodes=2",
                            ),
                            "ntasks-per-node",
                            "--ntasks-per-node=2",
                        ),
                        "cpus-per-task",
                        "--cpus-per-task=12",
                    ),
                    "gres",
                    "--gpus-per-task=2",
                ),
                "constraints": {
                    **TEST_CONSTRAINTS,
                    "nodes": 2,
                    "gpus_per_node": 2,
                },
            },
            "constraint_mismatch",
        )
    )
    cases.append(("mem_mismatch", {"argv": _replace_option(TEST_ONLY_ARGV, "mem", "--mem=128000M")}, "constraint_mismatch"))
    cases.append(("gpu_family_conflict", {"argv": TEST_ONLY_ARGV[:-1] + ["--gpus-per-node=1", "--test-only"]}, "conflicting_options"))
    cases.append(("mem_family_conflict", {"argv": TEST_ONLY_ARGV[:-1] + ["--mem-per-cpu=1000M", "--test-only"]}, "conflicting_options"))
    cases.append(("script_sbatch_directive", {"script": b"#!/bin/bash\n#SBATCH --partition=evil\n"}, "prohibited_script_directive"))
    cases.append(("script_indented_directive", {"script": b"#!/bin/bash\n  #sbatch --export=ALL\n"}, "prohibited_script_directive"))
    cases.append(("renderer_mismatch", {"renderer_revision": "other-renderer"}, "renderer_revision_mismatch"))
    cases.append(("plan_digest_invalid", {"plan_digest": "not-a-digest"}, "invalid_plan_digest"))
    cases.append(("script_bad_base64", {"script": "not base64 !!"}, "invalid_sbatch_script"))
    cases.append(("missing_sbatch_argv", {"argv": "not-a-list"}, "invalid_sbatch_argv"))
    cases.append(("account_injection", {"argv": _replace_option(TEST_ONLY_ARGV, "account", "--account=proj;rm")}, "invalid_option_value"))
    cases.append(("option_newline", {"argv": _replace_option(TEST_ONLY_ARGV, "account", "--account=proj\n--wrap=x")}, "invalid_sbatch_argv"))
    return cases


@pytest.mark.parametrize(
    "name, kwargs, code",
    _invalid_test_only_cases(),
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_test_only_rejects_unsafe_or_mismatched_requests_before_sbatch(
    scheduler, name, kwargs, code
):
    request = make_test_only_request()
    if "argv" in kwargs:
        request["sbatch_argv"] = kwargs["argv"]
    if "script" in kwargs:
        script = kwargs["script"]
        if isinstance(script, str):
            request["sbatch_script"] = script
        else:
            request["sbatch_script"] = base64.b64encode(script).decode(
                "ascii"
            )
    for key in ("constraints", "renderer_revision", "plan_digest"):
        if key in kwargs:
            request[key] = kwargs[key]
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", (name, result)
    assert result["code"] == code, (name, result)
    assert result["remote_cost"] == 0, (name, result)
    assert result["records"] == []
    assert scheduler.invocations() == [], name


def test_test_only_accepts_equivalent_task_mincpus_and_gpu_layouts(scheduler):
    scheduler.set_behavior(
        "sbatch",
        stdout="sbatch: Job 4242 to start at 2026-12-17T12:00:00\n",
        exit_code=0,
    )
    valid_cases = (
        (
            _replace_option(
                _replace_option(
                    TEST_ONLY_ARGV, "ntasks-per-node", "--ntasks-per-node=2"
                ),
                "cpus-per-task",
                "--cpus-per-task=12",
            ),
            TEST_CONSTRAINTS,
        ),
        (
            TEST_ONLY_ARGV[:-1] + ["--mincpus=16", "--test-only"],
            TEST_CONSTRAINTS,
        ),
        (
            _replace_option(
                _replace_option(TEST_ONLY_ARGV, "nodes", "--nodes=2"),
                "gres",
                "--gpus=4",
            ),
            {**TEST_CONSTRAINTS, "nodes": 2, "gpus_per_node": 2},
        ),
        (
            _replace_option(
                _replace_option(
                    _replace_option(
                        _replace_option(
                            TEST_ONLY_ARGV,
                            "nodes",
                            "--nodes=2",
                        ),
                        "ntasks-per-node",
                        "--ntasks-per-node=2",
                    ),
                    "cpus-per-task",
                    "--cpus-per-task=12",
                ),
                "gres",
                "--gpus-per-task=1",
            ),
            {**TEST_CONSTRAINTS, "nodes": 2, "gpus_per_node": 2},
        ),
    )
    for argv, constraints in valid_cases:
        scheduler.reset_log()
        _proc, result = scheduler.call(
            make_test_only_request(argv=argv, constraints=constraints)
        )
        assert result["status"] == "ok", (argv, result)
        assert result["code"] == "test_passed", (argv, result)
        invocations = scheduler.invocations("sbatch")
        assert len(invocations) == 1
        assert invocations[0]["argv"] == list(argv)


def test_test_only_missing_sbatch_is_unavailable_without_fallback(tmp_path):
    root = tmp_path / "no-sbatch"
    root.mkdir()
    scheduler = FakeScheduler(root, tools=("sinfo", "squeue", "scancel"))
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "unavailable"
    assert result["code"] == "sbatch_unavailable"
    assert result["remote_cost"] == 1
    assert scheduler.invocations("sbatch") == []


# ---------------------------------------------------------------------------
# Site-default account/QoS authorization (use-site-account / use-site-qos)
# ---------------------------------------------------------------------------

SITE_DEFAULT_ACCOUNT_ARGV = _replace_option(TEST_ONLY_ARGV, "account", None)
SITE_DEFAULT_QOS_ARGV = _replace_option(TEST_ONLY_ARGV, "qos", None)
SITE_DEFAULT_BOTH_ARGV = _replace_option(
    SITE_DEFAULT_ACCOUNT_ARGV, "qos", None
)


def _has_account_or_qos_arg(argv):
    for arg in argv:
        if arg in ("-A", "-q") or arg.startswith("-A"):
            return True
        if arg.startswith("--account") or arg.startswith("--qos"):
            return True
    return False


def _assert_test_only_invocation(scheduler, argv):
    invocations = scheduler.invocations("sbatch")
    assert len(invocations) == 1
    invocation = invocations[0]
    assert invocation["argv"] == list(argv)
    assert "--test-only" in invocation["argv"]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert base64.b64decode(invocation["stdin_b64"]) == TRUSTED_SCRIPT
    assert scheduler.invocations("scancel") == []
    assert scheduler.invocations("srun") == []


def test_site_default_account_test_only_omits_account_and_records_exact_argv_env(
    scheduler,
):
    constraints = {
        **TEST_CONSTRAINTS,
        "account": None,
        "use_site_account": True,
        "use_site_qos": False,
    }
    request = make_test_only_request(
        argv=SITE_DEFAULT_ACCOUNT_ARGV, constraints=constraints
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "test_passed"
    record = result["records"][0]
    assert record["submitted"] is False
    assert record["test_only"] is True
    _assert_test_only_invocation(scheduler, SITE_DEFAULT_ACCOUNT_ARGV)
    argv = scheduler.invocations("sbatch")[0]["argv"]
    assert not any(
        arg == "--account" or arg.startswith("--account=") or arg.startswith("-A")
        for arg in argv
    )
    assert "--qos=normal" in argv


def test_site_default_qos_test_only_omits_qos_and_records_exact_argv_env(
    scheduler,
):
    constraints = {
        **TEST_CONSTRAINTS,
        "account": "proj",
        "use_site_account": False,
        "qos": None,
        "use_site_qos": True,
    }
    request = make_test_only_request(
        argv=SITE_DEFAULT_QOS_ARGV, constraints=constraints
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "test_passed"
    assert result["records"][0]["submitted"] is False
    _assert_test_only_invocation(scheduler, SITE_DEFAULT_QOS_ARGV)
    argv = scheduler.invocations("sbatch")[0]["argv"]
    assert not any(
        arg == "--qos" or arg.startswith("--qos=") or arg == "-q"
        for arg in argv
    )
    assert "--account=proj" in argv


def test_site_default_account_and_qos_test_only_omits_both_without_fabrication(
    scheduler,
):
    constraints = {
        **TEST_CONSTRAINTS,
        "account": None,
        "use_site_account": True,
        "qos": None,
        "use_site_qos": True,
    }
    request = make_test_only_request(
        argv=SITE_DEFAULT_BOTH_ARGV, constraints=constraints
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "test_passed"
    assert result["records"][0]["submitted"] is False
    _assert_test_only_invocation(scheduler, SITE_DEFAULT_BOTH_ARGV)
    argv = scheduler.invocations("sbatch")[0]["argv"]
    assert not _has_account_or_qos_arg(argv)


def test_legacy_qos_null_constraints_still_omit_qos(scheduler):
    # The frozen TestConstraints.qos=str|None encoding of "no --qos option"
    # stays accepted alongside the explicit use_site_qos boolean.
    constraints = {**TEST_CONSTRAINTS, "qos": None}
    request = make_test_only_request(
        argv=SITE_DEFAULT_QOS_ARGV, constraints=constraints
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "test_passed"
    _assert_test_only_invocation(scheduler, SITE_DEFAULT_QOS_ARGV)


def test_concrete_account_and_qos_test_only_regression(scheduler):
    # Explicit concrete constraints (with and without explicit false bits)
    # preserve the pre-rework argv and environment exactly.
    for constraints in (
        TEST_CONSTRAINTS,
        {
            **TEST_CONSTRAINTS,
            "use_site_account": False,
            "use_site_qos": False,
        },
    ):
        scheduler.reset_log()
        _proc, result = scheduler.call(
            make_test_only_request(constraints=constraints)
        )
        assert result["status"] == "ok", result
        assert result["code"] == "test_passed"
        _assert_test_only_invocation(scheduler, TEST_ONLY_ARGV)
        argv = scheduler.invocations("sbatch")[0]["argv"]
        assert "--account=proj" in argv
        assert "--qos=normal" in argv


@pytest.mark.parametrize(
    "name, argv, constraints, code",
    [
        (
            "concrete_account_but_argv_omits",
            SITE_DEFAULT_ACCOUNT_ARGV,
            TEST_CONSTRAINTS,
            "constraint_mismatch",
        ),
        (
            "site_account_but_argv_includes",
            TEST_ONLY_ARGV,
            {
                **TEST_CONSTRAINTS,
                "account": None,
                "use_site_account": True,
            },
            "constraint_mismatch",
        ),
        (
            "concrete_qos_but_argv_omits",
            SITE_DEFAULT_QOS_ARGV,
            TEST_CONSTRAINTS,
            "constraint_mismatch",
        ),
        (
            "site_qos_but_argv_includes",
            TEST_ONLY_ARGV,
            {
                **TEST_CONSTRAINTS,
                "qos": None,
                "use_site_qos": True,
            },
            "constraint_mismatch",
        ),
        (
            "named_account_and_site_default",
            SITE_DEFAULT_ACCOUNT_ARGV,
            {
                **TEST_CONSTRAINTS,
                "account": "proj",
                "use_site_account": True,
            },
            "invalid_constraints",
        ),
        (
            "named_qos_and_site_default",
            SITE_DEFAULT_QOS_ARGV,
            {
                **TEST_CONSTRAINTS,
                "qos": "normal",
                "use_site_qos": True,
            },
            "invalid_constraints",
        ),
        (
            "account_omitted_without_authorization",
            SITE_DEFAULT_ACCOUNT_ARGV,
            {**TEST_CONSTRAINTS, "account": None},
            "invalid_constraints",
        ),
        (
            "site_account_not_bool",
            SITE_DEFAULT_ACCOUNT_ARGV,
            {
                **TEST_CONSTRAINTS,
                "account": None,
                "use_site_account": "yes",
            },
            "invalid_constraints",
        ),
        (
            "site_qos_not_bool",
            SITE_DEFAULT_QOS_ARGV,
            {
                **TEST_CONSTRAINTS,
                "qos": None,
                "use_site_qos": 1,
            },
            "invalid_constraints",
        ),
    ],
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_site_default_rejects_mismatched_or_unauthorized_states_before_sbatch(
    scheduler, name, argv, constraints, code
):
    request = make_test_only_request(argv=argv, constraints=constraints)
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", (name, result)
    assert result["code"] == code, (name, result)
    assert result["remote_cost"] == 0
    assert result["records"] == []
    assert scheduler.invocations() == []


# ---------------------------------------------------------------------------
# Management lifecycle: SUBMIT / OBSERVE / CANCEL with the same safety rules
# ---------------------------------------------------------------------------


def test_submit_runs_fixed_parsable_sbatch_and_returns_binding(scheduler):
    scheduler.set_behavior(
        "sbatch", stdout="12345;testcluster\n", exit_code=0
    )
    request = submit_request()
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "submitted"
    assert result["remote_cost"] == 1
    assert len(result["records"]) == 1
    record = result["records"][0]
    assert record["scheduler_id"] == "12345"
    assert record["cluster"] == "testcluster"
    assert record["managed_job_id"] == "job-1"
    assert record["plan_digest"] == PLAN_DIGEST
    invocations = scheduler.invocations("sbatch")
    assert len(invocations) == 1
    assert invocations[0]["argv"] == request["sbatch_argv"]
    assert "--test-only" not in invocations[0]["argv"]
    assert "--parsable" in invocations[0]["argv"]
    assert base64.b64decode(invocations[0]["stdin_b64"]) == scheduler.bound_script(
        request["settings_path"]
    )
    entries = scheduler.provision_entries()
    assert [entry["ACTION"] for entry in entries] == ["prepare"]
    assert entries[0]["env"]["COMPUTEMCP_JOB_ID"] == "job-1"
    assert invocations[0]["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.invocations("scancel") == []


def test_submit_ack_malformed_is_inconclusive_and_never_retried(scheduler):
    scheduler.set_behavior(
        "sbatch", stdout="Submitted batch job 12345\n", exit_code=0
    )
    _proc, result = scheduler.call(submit_request())
    assert result["status"] == "inconclusive"
    assert result["code"] == "submit_ack_malformed"
    assert result["remote_cost"] == 1
    assert result["records"] == []
    assert len(scheduler.invocations("sbatch")) == 1


def test_submit_scheduler_rejection_is_rejected(scheduler):
    scheduler.set_behavior(
        "sbatch",
        stdout="",
        stderr="sbatch: error: Invalid partition\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(submit_request())
    assert result["status"] == "rejected"
    assert result["code"] == "scheduler_rejected"
    assert result["records"][0]["exit_status"] == 1
    assert len(scheduler.invocations("sbatch")) == 1


def test_job9_signal_and_unknown_nonzero_sbatch_are_uncertain(scheduler):
    request = submit_request()

    # A signaled sbatch may have created the job before its reply was lost.
    scheduler.set_behavior("sbatch", signal=int(signal.SIGKILL))
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "submit_outcome_uncertain"
    assert result["records"][0]["exit_status"] < 0
    assert len(scheduler.invocations("sbatch")) == 1

    # Non-zero with empty/unrecognised diagnostics is not proven rejection.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch", stdout="", stderr="wrapper exited unexpectedly\n", exit_code=3
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "submit_outcome_uncertain"

    # A possible acknowledgement on stdout keeps a non-zero exit ambiguous.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="12345;testcluster\n",
        stderr="sbatch: error: Invalid partition\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "submit_outcome_uncertain"

    # Transport/controller failures are ambiguous even with a known pattern.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="",
        stderr=(
            "sbatch: error: Batch job submission failed: "
            "Socket timed out on send/recv operation\n"
        ),
        exit_code=1,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "submit_outcome_uncertain"

    # Only a recognised validation rejection stays definitively rejected.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="",
        stderr="sbatch: error: Batch job submission failed: queue is full\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "scheduler_rejected"


@pytest.mark.parametrize(
    "mutate, code",
    [
        (
            lambda req: req.pop("sbatch_argv"),
            "submit_argv_required",
        ),
        (
            lambda req: req.pop("sbatch_script"),
            "submit_argv_required",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_argv",
                ["--partition=gpu", "--time=00:10:00",
                 "--nodes=1", "--comment=tok-abc123", "--parsable"],
            ),
            "forbidden_option",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_argv",
                _replace_option(req["sbatch_argv"], "parsable", None),
            ),
            "parsable_required",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_argv",
                req["sbatch_argv"] + ["--test-only"],
            ),
            "test_only_not_allowed",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_argv",
                _replace_option(
                    req["sbatch_argv"],
                    "job-name",
                    "--job-name=computemcp-eba17a01097a2a7b6840",
                ),
            ),
            "constraint_mismatch",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_argv",
                _replace_option(req["sbatch_argv"], "time", "--time=00:30:00"),
            ),
            "constraint_mismatch",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_argv",
                req["sbatch_argv"] + ["--wrap=evil"],
            ),
            "forbidden_option",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_argv",
                req["sbatch_argv"] + ["--nodes=2"],
            ),
            "duplicate_option",
        ),
        (
            lambda req: req.__setitem__(
                "sbatch_script",
                base64.b64encode(b"#!/bin/bash\n#SBATCH --wrap=x\n").decode(),
            ),
            "prohibited_script_directive",
        ),
        (
            lambda req: req.__setitem__("scheduler_id", "999"),
            "invalid_scheduler_id",
        ),
        (
            lambda req: req.__setitem__("rounded_walltime_minutes", None),
            "missing_rounded_walltime",
        ),
    ],
)
def test_submit_rejects_unsafe_rendered_argv_before_sbatch(
    scheduler, mutate, code
):
    request = submit_request()
    mutate(request)
    _proc, result = scheduler.call(request)
    if code is None:
        # The mutated argv omitted resources entirely; the constraint check on
        # required allocation options rejects it without invoking sbatch.
        assert result["status"] == "rejected", result
        assert result["code"] == "constraint_mismatch", result
    elif code == "submit_argv_required":
        # The frozen LifecycleRequest lacks argv/script, so an old caller gets
        # an explicit unsupported and never a live submission fallback.
        assert result["status"] == "unsupported", result
        assert result["code"] == code, result
    else:
        assert result["status"] == "rejected", (code, result)
        assert result["code"] == code, result
    assert result["remote_cost"] == 0
    assert scheduler.invocations() == []


def test_submit_site_default_account_and_qos_never_fabricates_options(
    scheduler,
):
    scheduler.set_behavior(
        "sbatch", stdout="12346;testcluster\n", exit_code=0
    )
    argv = _replace_option(
        _replace_option(submit_request()["sbatch_argv"], "account", None),
        "qos",
        None,
    )
    request = submit_request(
        argv=argv,
        use_site_account=True,
        use_site_qos=True,
        constraints={
            **TEST_CONSTRAINTS,
            "account": None,
            "qos": None,
            "use_site_account": True,
            "use_site_qos": True,
        },
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "submitted"
    assert result["records"][0]["scheduler_id"] == "12346"
    invocations = scheduler.invocations("sbatch")
    assert len(invocations) == 1
    invocation = invocations[0]
    assert invocation["argv"] == argv
    assert not _has_account_or_qos_arg(invocation["argv"])
    assert "--parsable" in invocation["argv"]
    assert "--test-only" not in invocation["argv"]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert base64.b64decode(invocation["stdin_b64"]) == scheduler.bound_script(
        request["settings_path"]
    )


@pytest.mark.parametrize(
    "name, overrides, code",
    [
        (
            "account_option_present_under_site_default",
            {"use_site_account": True},
            "constraint_mismatch",
        ),
        (
            "qos_option_present_under_site_default",
            {"use_site_qos": True},
            "constraint_mismatch",
        ),
        (
            "site_account_not_bool",
            {"use_site_account": "yes"},
            "invalid_constraints",
        ),
        (
            "site_qos_not_bool",
            {"use_site_qos": 1},
            "invalid_constraints",
        ),
        (
            "account_omitted_without_authorization",
            {},
            "constraint_mismatch",
        ),
    ],
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_submit_site_default_rejects_mismatched_or_invalid_flags(
    scheduler, name, overrides, code
):
    request = submit_request(**dict(overrides))
    if name == "account_omitted_without_authorization":
        request["sbatch_argv"] = _replace_option(
            request["sbatch_argv"], "account", None
        )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", (name, result)
    assert result["code"] == code, (name, result)
    assert result["remote_cost"] == 0
    assert result["records"] == []
    assert scheduler.invocations() == []


def test_observe_and_cancel_reject_site_default_fields_as_unknown(scheduler):
    for op, extra in (
        ("OBSERVE", {"scheduler_id": "12345"}),
        ("CANCEL", {"scheduler_id": "12345"}),
    ):
        for field in ("use_site_account", "use_site_qos"):
            _proc, result = scheduler.call(
                lifecycle_request(op, **extra, **{field: True})
            )
            assert result["status"] == "rejected"
            assert result["code"] == "unknown_field"
    assert scheduler.invocations() == []


def test_v2_submit_requires_constraints_and_partition_fail_closed(scheduler):
    scheduler.set_behavior(
        "sbatch", stdout="12345;testcluster\n", exit_code=0
    )
    for mutate, code in (
        (lambda req: req.pop("constraints"), "missing_constraints"),
        (lambda req: req.__setitem__("constraints", None), "missing_constraints"),
        (lambda req: req.pop("partition"), "partition_required"),
        (lambda req: req.__setitem__("partition", None), "partition_required"),
    ):
        request = submit_request()
        mutate(request)
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", result
        assert result["code"] == code, result
        assert result["remote_cost"] == 0
        assert result["records"] == []
        assert scheduler.invocations() == []
        assert scheduler.provision_entries() == []


BINDING_SQUEUE_LINE = (
    "55555\x1fPENDING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}"
)
BINDING_SACCT_LINE = (
    "55555|COMPLETED|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
    "testcluster|2026-12-17T11:59:00|2026-12-17T12:00:00|"
    "2026-12-17T12:10:00"
)


def test_observe_uses_fixed_squeue_scoped_to_own_user(scheduler):
    scheduler.set_behavior(
        "squeue", stdout=BINDING_SQUEUE_LINE.format(user=USER) + "\n"
    )
    request = lifecycle_request(
        "OBSERVE",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "squeue-binding-v4"
    rows = result["records"]
    assert len(rows) == 1
    assert rows[0]["scheduler_id"] == "55555"
    assert rows[0]["state"] == "PENDING"
    assert rows[0]["normalized_state"] == "PENDING"
    assert rows[0]["state_class"] == "pending"
    assert rows[0]["job_name"] == "computemcp-3f780462ba7cf120cccb"
    invocation = scheduler.invocations("squeue")[0]
    assert invocation["argv"] == [
        "-h",
        "-o",
        "%i\x1f%T\x1f%P\x1f%j\x1f%u",
        "-u",
        USER,
        "-j",
        "55555",
    ]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.invocations("sacct") == []
    assert scheduler.invocations("scancel") == []
    assert scheduler.invocations("sbatch") == []


def test_observe_falls_back_to_fixed_sacct_when_squeue_hides_terminal(
    scheduler,
):
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior(
        "sacct",
        stdout=BINDING_SACCT_LINE.format(user=USER) + "\n",
        exit_code=0,
    )
    request = lifecycle_request(
        "OBSERVE",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sacct-binding-v4"
    rows = result["records"]
    assert len(rows) == 1
    assert rows[0]["scheduler_id"] == "55555"
    assert rows[0]["state"] == "COMPLETED"
    assert rows[0]["normalized_state"] == "COMPLETED"
    assert rows[0]["state_class"] == "terminal"
    assert rows[0]["user"] == USER
    assert rows[0]["submit"] == "2026-12-17T11:59:00Z"
    assert rows[0]["start"] == "2026-12-17T12:00:00Z"
    assert rows[0]["end"] == "2026-12-17T12:10:00Z"
    assert len(scheduler.invocations("squeue")) == 1
    invocation = scheduler.invocations("sacct")[0]
    assert invocation["argv"] == [
        "-X",
        "-n",
        "-P",
        "-j",
        "55555",
        "-u",
        USER,
        "--format=JobID,State,Partition,Account,User,JobName,"
        "Cluster,Submit,Start,End",
        "--local",
    ]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.invocations("scancel") == []


def test_observe_requires_scheduler_id_or_managed_job_id(scheduler):
    _proc, result = scheduler.call(lifecycle_request("OBSERVE"))
    assert result["status"] == "rejected"
    assert result["code"] == "missing_required_filter"
    assert scheduler.invocations() == []


def _observe_binding_request(**fields):
    return lifecycle_request(
        "OBSERVE",
        plan_digest=PLAN_DIGEST,
        managed_job_id="job-1",
        **fields,
    )


def test_observe_binding_recovers_unique_squeue_match_with_fixed_user_query(
    scheduler,
):
    scheduler.set_behavior(
        "squeue", stdout=BINDING_SQUEUE_LINE.format(user=USER) + "\n"
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "ok", result
    assert result["code"] == "ok"
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "squeue-binding-v4"
    assert result["records"] == [
        {
            "source": "squeue",
            "scheduler_id": "55555",
            "state": "PENDING",
            "normalized_state": "PENDING",
            "state_class": "pending",
            "partition": "gpu-debug",
            "job_name": "computemcp-3f780462ba7cf120cccb",
            "user": USER,
            "cluster": None,
            "managed_job_id": "job-1",
        }
    ]
    invocation = scheduler.invocations("squeue")[0]
    assert invocation["argv"] == [
        "-h",
        "-o",
        "%i\x1f%T\x1f%P\x1f%j\x1f%u",
        "-u",
        USER,
    ]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.invocations("sacct") == []
    assert scheduler.invocations("scancel") == []
    assert scheduler.invocations("sbatch") == []


def test_observe_binding_falls_back_to_bounded_own_user_sacct(scheduler):
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior(
        "sacct",
        stdout=BINDING_SACCT_LINE.format(user=USER) + "\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sacct-binding-v4"
    row = result["records"][0]
    assert row["scheduler_id"] == "55555"
    assert row["state"] == "COMPLETED"
    assert row["normalized_state"] == "COMPLETED"
    assert row["state_class"] == "terminal"
    assert row["partition"] == "gpu-debug"
    assert row["job_name"] == "computemcp-3f780462ba7cf120cccb"
    assert row["user"] == USER
    assert row["cluster"] == "testcluster"
    assert row["submit"] == "2026-12-17T11:59:00Z"
    sacct_invocation = scheduler.invocations("sacct")[0]
    assert sacct_invocation["argv"] == [
        "-X",
        "-n",
        "-P",
        "-u",
        USER,
        "--starttime=now-1days",
        "--format=JobID,State,Partition,Account,User,JobName,"
        "Cluster,Submit,Start,End",
        "--local",
    ]
    assert sacct_invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.invocations("sbatch") == []
    assert scheduler.invocations("scancel") == []


@pytest.mark.parametrize(
    "seconds,expected",
    [
        (60, "now-1minutes"),
        (90, "now-90seconds"),
        (3600, "now-1hours"),
        (7200, "now-2hours"),
        (86400, "now-1days"),
        (172800, "now-2days"),
        (30 * 24 * 60 * 60, "now-30days"),
    ],
)
def test_observe_binding_accounting_lookback_window_rendered_and_bounded(
    scheduler, seconds, expected
):
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior("sacct", stdout="", exit_code=0)
    request = _observe_binding_request(accounting_lookback_seconds=seconds)
    _proc, result = scheduler.call(request)
    # Zero rows, including expired/purged jobs outside the configured window,
    # fail closed as inconclusive missing evidence without state guesses.
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_not_found"
    assert result["records"] == []
    invocation = scheduler.invocations("sacct")[0]
    assert invocation["argv"] == [
        "-X",
        "-n",
        "-P",
        "-u",
        USER,
        "--starttime=" + expected,
        "--format=JobID,State,Partition,Account,User,JobName,"
        "Cluster,Submit,Start,End",
        "--local",
    ]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)


@pytest.mark.parametrize(
    "bad", [0, -1, True, "3600", 1.5, 30 * 24 * 60 * 60 + 1]
)
def test_observe_binding_accounting_lookback_rejects_invalid_values(
    scheduler, bad
):
    request = _observe_binding_request(accounting_lookback_seconds=bad)
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", (bad, result)
    assert result["code"] == "invalid_accounting_lookback"
    assert scheduler.invocations() == []


def test_cancel_rejects_accounting_lookback_field_as_unknown(scheduler):
    request = lifecycle_request(
        "CANCEL",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
        accounting_lookback_seconds=3600,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected"
    assert result["code"] == "unknown_field"
    assert scheduler.invocations() == []


def test_observe_binding_zero_or_mismatched_matches_are_inconclusive(scheduler):
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    mismatched = (
        "55555|COMPLETED|gpu-debug|proj|{user}|computemcp-other|"
        "testcluster|Unknown|Unknown|Unknown\n"
        "55556|COMPLETED|gpu-debug|proj|{user}|computemcp-other-2|"
        "testcluster|Unknown|Unknown|Unknown\n"
        "55557|COMPLETED|gpu-debug|proj|other-user|computemcp-3f780462ba7cf120cccb|"
        "testcluster|Unknown|Unknown|Unknown\n"
    ).format(user=USER)
    scheduler.set_behavior("sacct", stdout=mismatched, exit_code=0)
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_not_found"
    assert result["records"] == []
    assert result["remote_cost"] == 1
    assert scheduler.invocations("sbatch") == []
    assert scheduler.invocations("scancel") == []


@pytest.mark.parametrize("source", ["squeue", "sacct"])
def test_observe_binding_multiple_matches_fail_closed(scheduler, source):
    rows = (
        "55555\x1fPENDING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\n"
        "55556\x1fRUNNING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\n"
    ).format(user=USER)
    if source == "squeue":
        scheduler.set_behavior("squeue", stdout=rows, exit_code=0)
    else:
        scheduler.set_behavior("squeue", stdout="", exit_code=0)
        sacct_rows = (
            "55555|COMPLETED|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
            "testcluster|Unknown|Unknown|Unknown\n"
            "55556|CANCELLED|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
            "testcluster|Unknown|Unknown|Unknown\n"
        ).format(user=USER)
        scheduler.set_behavior("sacct", stdout=sacct_rows, exit_code=0)
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "ambiguous_binding"
    assert result["records"] == []
    assert scheduler.invocations("sbatch") == []


def test_observe_binding_validates_job_id_and_rejects_old_token_field(scheduler):
    for fields, code in (
        ({"correlation_token": "tok-abc123"}, "unknown_field"),
        ({"managed_job_id": "../job"}, "invalid_managed_job_id"),
        ({"managed_job_id": "job 1"}, "invalid_managed_job_id"),
        ({"managed_job_id": None}, "missing_required_filter"),
        ({"scheduler_id": "55555", "partition": "gpu-debug"},
         "missing_required_filter"),
    ):
        request = lifecycle_request("OBSERVE", **fields)
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (fields, result)
        assert result["code"] == code, (fields, result)
    assert scheduler.invocations() == []


def test_observe_binding_scheduler_failure_is_unavailable_not_guessed(scheduler):
    scheduler.set_behavior("squeue", stdout="", exit_code=1)
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "unavailable"
    assert result["code"] == "scheduler_unavailable"
    assert result["records"] == []
    assert scheduler.invocations("sacct") == []
    assert scheduler.invocations("sbatch") == []


def test_observe_with_scheduler_id_keeps_existing_query_when_token_also_set(
    scheduler,
):
    scheduler.set_behavior(
        "squeue", stdout=BINDING_SQUEUE_LINE.format(user=USER) + "\n"
    )
    request = lifecycle_request(
        "OBSERVE",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["records"][0]["scheduler_id"] == "55555"
    invocation = scheduler.invocations("squeue")[0]
    assert invocation["argv"] == [
        "-h",
        "-o",
        "%i\x1f%T\x1f%P\x1f%j\x1f%u",
        "-u",
        USER,
        "-j",
        "55555",
    ]


def test_cancel_runs_only_fixed_scancel_with_validated_id(scheduler):
    scheduler.set_behavior(
        "squeue", stdout=BINDING_SQUEUE_LINE.format(user=USER) + "\n"
    )
    scheduler.set_behavior("scancel", stdout="", exit_code=0)
    request = lifecycle_request(
        "CANCEL",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "cancel_requested"
    assert result["records"] == [
        {"scheduler_id": "55555", "cancel_requested": True}
    ]
    invocation = scheduler.invocations("scancel")[0]
    assert invocation["argv"] == ["55555"]
    assert invocation["stdin_b64"] == ""
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert len(scheduler.invocations("squeue")) == 1
    assert scheduler.invocations("sacct") == []
    assert scheduler.invocations("sbatch") == []


@pytest.mark.parametrize(
    "scheduler_id",
    ["123,456", "123-130", "1;evil", "123_1", "--help", "-1", "", "../1"],
)
def test_cancel_rejects_ranges_ids_and_injection(scheduler, scheduler_id):
    request = lifecycle_request(
        "CANCEL", managed_job_id="job-1", scheduler_id=scheduler_id
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected"
    assert result["code"] == "invalid_scheduler_id"
    assert result["remote_cost"] == 0
    assert scheduler.invocations() == []


def test_cancel_nonzero_exit_is_rejected_not_ok(scheduler):
    scheduler.set_behavior(
        "squeue", stdout=BINDING_SQUEUE_LINE.format(user=USER) + "\n"
    )
    scheduler.set_behavior(
        "scancel",
        stderr="scancel: error: Invalid job id\n",
        exit_code=1,
    )
    request = lifecycle_request(
        "CANCEL",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected"
    assert result["code"] == "cancel_rejected"
    assert result["records"][0]["exit_status"] == 1
    assert len(scheduler.invocations("scancel")) == 1


def test_lifecycle_unknown_fields_and_missing_request_id_rejected(scheduler):
    _proc, result = scheduler.call(
        {
            **submit_request(),
            "unexpected": 1,
        }
    )
    assert result["status"] == "rejected"
    assert result["code"] == "unknown_field"
    request = submit_request()
    request.pop("request_id")
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected"
    assert result["code"] == "missing_field"
    assert scheduler.invocations() == []


def test_helper_responds_without_stdin_eof_for_stream_transport(
    scheduler,
):
    """A typed mux stream can send one JSON object without half-closing."""
    import select

    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT)
    proc = subprocess.Popen(
        [sys.executable, str(HELPER)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=scheduler.helper_env(),
    )
    try:
        payload = json.dumps(
            inspect_request("partitions", {"partition": "gpu-long"})
        ).encode("utf-8")
        proc.stdin.write(payload)
        proc.stdin.flush()
        ready, _, _ = select.select([proc.stdout], [], [], 10.0)
        assert ready, "helper did not answer before stdin EOF"
        line = proc.stdout.readline()
        result = json.loads(line.decode("utf-8"))
        assert result["status"] == "ok", result
        proc.stdin.close()
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)


def test_helper_gres_parser_distinguishes_count_from_type():
    spec = importlib.util.spec_from_file_location(
        "computemcp_slurm_ops_helper", str(HELPER)
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.parse_gres("gpu:4") == (
        "gpu:4",
        [{"type": None, "count": 4}],
        4,
    )
    assert module.parse_gres("gpu:a100:4(S:0-1),gpu:2") == (
        "gpu:a100:4(S:0-1),gpu:2",
        [{"type": "a100", "count": 4}, {"type": None, "count": 2}],
        6,
    )
    assert module.parse_time_minutes("01:00:00") == 60
    assert module.parse_time_minutes("1-02:03:00") == 1440 + 123
    # Slurm time-spec grammar: a lone field is minutes and may exceed 59;
    # post-dash fields on day specs are hours[:minutes[:seconds]].
    for spec, expected in {
        "90": 90,
        "90:00": 90,
        "1-12": 2160,
        "1-12:00": 2160,
        "1-12:30": 2190,
        "1-12:30:00": 2190,
    }.items():
        assert module.parse_time_minutes(spec) == expected, spec
    for bad in (
        "90:30",
        "1-12:30:01",
        "1-12:60",
        "1-12:30:60",
        "1-",
        "-12",
        "1:2:3:4",
    ):
        with pytest.raises(module.ParserError):
            module.parse_time_minutes(bad)
    assert module.parse_memory_mib("64000M") == 64000
    assert module.parse_memory_mib("1G") == 1024


# ---------------------------------------------------------------------------
# Managed lifecycle: settings preparation, attach/detach, fail-closed
# ---------------------------------------------------------------------------


def test_submit_prepares_protected_settings_before_sbatch(scheduler):
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request()
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    rec = result["records"][0]
    assert rec["settings_path"] == request["settings_path"]
    assert rec["settings_digest"].startswith("sha256:")
    entries = scheduler.provision_entries()
    assert [entry["ACTION"] for entry in entries] == ["prepare"]
    env = entries[0]["env"]
    assert env["COMPUTEMCP_JOB_ID"] == "job-1"
    assert env["COMPUTEMCP_SYSTEM"] == "rosi"
    assert env["COMPUTEMCP_STATE_DIR"] == request["settings"]["COMPUTEMCP_STATE_DIR"]
    assert env["COMPUTEMCP_BUNDLE_DIR"] == str(scheduler.bundle_dir)
    assert env["LANG"] == "C" and env["LC_ALL"] == "C"
    assert "COMPUTEMCP_SLURM_TOOLS_DIR" not in env
    # The prepare stub wrote the per-job settings file; helper verifies it.
    settings_file = Path(request["settings_path"])
    assert settings_file.is_file()
    assert settings_file.stat().st_mode & 0o077 == 0
    invocations = scheduler.invocations("sbatch")
    assert len(invocations) == 1
    job_name_args = [
        arg
        for arg in invocations[0]["argv"]
        if arg.startswith("--job-name=")
    ]
    assert job_name_args == ["--job-name=" + BINDING_JOB_NAME]
    assert not any(
        arg.split("=", 1)[0] == "--comment" for arg in invocations[0]["argv"]
    )
    assert "--parsable" in invocations[0]["argv"]
    assert invocations[0]["env"] == _clean_env_expected(scheduler.bin_dir)
    assert scheduler.provision_entries()[-1]["ACTION"] == "prepare"
    state_dir = Path(request["settings"]["COMPUTEMCP_STATE_DIR"])
    assert (state_dir / "jobid").read_text().strip() == "9001"
    assert (state_dir / "cluster").read_text().strip() == "site"
    assert not (state_dir / "correlation_token").exists()


def test_submit_prepare_failure_never_invokes_sbatch(scheduler):
    (scheduler.root / "prepare_fail").write_text("1")
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request()
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "prepare_failed"
    assert result["records"][0]["exit_status"] == 7
    diagnostics = result["records"][0]["diagnostics"]
    assert "injected prepare failure" in diagnostics
    assert len(diagnostics) <= 10
    assert all(len(line) <= 240 for line in diagnostics)
    assert scheduler.invocations() == []
    assert not Path(request["settings_path"]).exists()


def test_job9_prepare_timeout_and_truncated_are_definitive_rejections(scheduler):
    # A prepare timeout happens before sbatch: no scheduler job can exist, so
    # it is a definitive rejected/released outcome, not an uncertainty.
    (scheduler.root / "prepare_sleep").write_text("5")
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request(timeout_s=1)
    _proc, result = scheduler.call(request, timeout=20)
    assert result["status"] == "rejected", result
    assert result["code"] == "prepare_failed"
    assert result["records"][0]["status"] == "timeout"
    assert scheduler.invocations("sbatch") == []
    assert not Path(request["settings_path"]).exists()
    (scheduler.root / "prepare_sleep").unlink()

    # Prepare stdout/stderr truncation also proves sbatch never ran.
    (scheduler.root / "prepare_trunc").write_text("1")
    _proc, result = scheduler.call(submit_request(), timeout=20)
    assert result["status"] == "rejected", result
    assert result["code"] == "prepare_failed"
    assert result["records"][0]["status"] == "truncated"
    assert scheduler.invocations("sbatch") == []
    (scheduler.root / "prepare_trunc").unlink()


@pytest.mark.parametrize(
    "mutate, code",
    [
        (
            lambda req: req.__setitem__("sbatch_script", base64.b64encode(TRUSTED_SCRIPT).decode()),
            "untrusted_script",
        ),
        (
            lambda req: req.__setitem__("settings_path", req["settings_path"] + ".other"),
            "settings_path_mismatch",
        ),
        (
            lambda req: req["settings"].__setitem__("COMPUTEMCP_JOB_ID", "job-2"),
            "constraint_mismatch",
        ),
        (
            lambda req: req["settings"].__setitem__("COMPUTEMCP_STATE_DIR", "/tmp/elsewhere"),
            "constraint_mismatch",
        ),
        (
            lambda req: req["settings"].__setitem__("UNEXPECTED_KEY", "x"),
            "invalid_settings",
        ),
        (
            lambda req: req["settings"].pop("COMPUTEMCP_SYSTEM"),
            "invalid_settings",
        ),
        (
            lambda req: req["settings"].__setitem__(
                "COMPUTEMCP_CPUS_PER_NODE", "8"
            ),
            "constraint_mismatch",
        ),
        (
            lambda req: req.__setitem__("renderer_revision", "other"),
            "renderer_revision_mismatch",
        ),
    ],
)
def test_submit_rejects_invalid_managed_binding_before_prepare(
    scheduler, mutate, code
):
    request = submit_request()
    scheduler._managed_defaults(request)
    mutate(request)
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", (code, result)
    assert result["code"] == code, (code, result)
    assert result["remote_cost"] == 0
    assert scheduler.invocations() == []
    assert scheduler.provision_entries() == []


def test_v2_settings_reject_state_dir_and_host_home_overlaps(scheduler):
    import importlib.util as _ilu

    spec = _ilu.spec_from_file_location("v2_layout_ops", str(HELPER))
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)
    request = submit_request()
    scheduler._managed_defaults(request)
    base = request["settings"]
    storage = base["COMPUTEMCP_STORAGE_ROOT"]
    environment_dir = base["COMPUTEMCP_ENVIRONMENT_DIR"]
    image_dir = base["COMPUTEMCP_IMAGE_DIR"]
    generation = Path(image_dir).name
    writable_root = str(Path(environment_dir) / "writable" / generation)
    deploy_dir = str(Path(storage) / "bundle")
    default_state = str(Path(storage) / "rosi" / "state")

    def rejected(settings):
        with pytest.raises(module.RequestRejected) as excinfo:
            module._validate_v2_settings(settings)
        assert excinfo.value.code == "invalid_settings"

    # The default valid layout and disjoint optional paths stay accepted.
    module._validate_v2_settings(dict(base))
    for host_home in (
        "/scratch/host-home",
        "/scratch/host-home/",
        "$HOME/computemcp/home",
        "~/computemcp/home",
    ):
        valid = dict(base)
        valid["COMPUTEMCP_HOST_HOME"] = host_home
        module._validate_v2_settings(valid)
    valid = dict(base)
    valid["COMPUTEMCP_STATE_DIR"] = "/scratch/operator/custom-state/job-1"
    module._validate_v2_settings(valid)
    valid_host = dict(base)
    valid_host["COMPUTEMCP_HOST_HOME"] = "/scratch/host-home"
    module._validate_v2_settings(valid_host)

    # Explicit state directories may live under storage-root but must not
    # overlap environment/image/writable/deploy/home trees or contain storage.
    bad_states = (
        storage,
        str(Path(storage).parent),
        deploy_dir,
        environment_dir,
        image_dir,
        writable_root,
        base["COMPUTEMCP_HOME_BASE"] + "/state",
    )
    for bad_state in bad_states:
        forged = dict(base)
        forged["COMPUTEMCP_STATE_DIR"] = bad_state
        rejected(forged)
    custom_state = "/scratch/operator/custom-state/job-1"
    custom_base = dict(base)
    custom_base["COMPUTEMCP_STATE_DIR"] = custom_state
    module._validate_v2_settings(custom_base)
    forged_host = dict(custom_base)
    forged_host["COMPUTEMCP_HOST_HOME"] = custom_state + "/home"
    rejected(forged_host)

    # Host-home spellings are canonicalized and validated like bundle.py.
    for bad_host in (
        "relative/home",
        "/scratch/../home",
        "/scratch/./home",
        "/scratch//home",
        "/scratch/home//",
        "/scratch/$HOME",
        "/scratch/home\n",
    ):
        forged = dict(base)
        forged["COMPUTEMCP_HOST_HOME"] = bad_host
        rejected(forged)
    for bad_host in (
        storage,
        environment_dir,
        image_dir,
        writable_root,
        deploy_dir,
        default_state + "/agent",
    ):
        forged = dict(base)
        forged["COMPUTEMCP_HOST_HOME"] = bad_host
        rejected(forged)


def test_v2_settings_reject_symbolic_host_home_overlap_fail_closed(scheduler):
    import importlib.util as _ilu

    spec = _ilu.spec_from_file_location("v2_symbolic_layout_ops", str(HELPER))
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)
    request = submit_request()
    scheduler._managed_defaults(request)
    base = request["settings"]
    old_storage = base["COMPUTEMCP_STORAGE_ROOT"]
    storage = "/home/user/computemcp/home/storage"
    rebound = {
        key: (
            value.replace(old_storage, storage)
            if isinstance(value, str)
            else value
        )
        for key, value in base.items()
    }

    def rejected(settings):
        with pytest.raises(module.RequestRejected) as excinfo:
            module._validate_v2_settings(settings)
        assert excinfo.value.code == "invalid_settings"

    for host_home in (
        "$HOME/computemcp/home",
        "~/computemcp/home",
        "$HOME",
        "~",
    ):
        forged = dict(rebound)
        forged["COMPUTEMCP_HOST_HOME"] = host_home
        rejected(forged)
    valid = dict(rebound)
    valid["COMPUTEMCP_HOST_HOME"] = "$HOME/elsewhere/home"
    module._validate_v2_settings(valid)


def test_submit_rejects_host_home_overlap_before_prepare(scheduler):
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request()
    scheduler._managed_defaults(request)
    request["settings"]["COMPUTEMCP_HOST_HOME"] = request["settings"][
        "COMPUTEMCP_ENVIRONMENT_DIR"
    ]
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "invalid_settings", result
    assert scheduler.invocations() == []
    assert scheduler.provision_entries() == []

    request = submit_request()
    scheduler._managed_defaults(request)
    request["settings"]["COMPUTEMCP_HOST_HOME"] = (
        request["settings"]["COMPUTEMCP_STORAGE_ROOT"] + "-host-home"
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result


def test_attach_and_detach_use_frozen_settings_without_rebuilding(scheduler):
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request()
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    attach = {
        "protocol_version": 1,
        "request_id": "attach-1",
        "op": "ATTACH",
        "plan_digest": PLAN_DIGEST,
        "managed_job_id": "job-1",
        "scheduler_id": "9001",
        "rounded_walltime_minutes": None,
        "settings": request["settings"],
        "settings_path": request["settings_path"],
        "timeout_s": 10,
    }
    _proc, result = scheduler.call(attach)
    assert result["status"] == "ok", result
    assert result["code"] == "attached"
    rec = result["records"][0]
    assert rec["node"] == "cn1"
    assert rec["relay_endpoint"] == "127.0.0.1:43210"
    assert rec["container_endpoint"] == "cn1:2345"
    assert [entry["ACTION"] for entry in scheduler.provision_entries()] == [
        "prepare",
        "attach",
    ]
    assert len(scheduler.invocations("sbatch")) == 1
    detach = {
        "protocol_version": 1,
        "request_id": "detach-1",
        "op": "DETACH",
        "plan_digest": PLAN_DIGEST,
        "managed_job_id": "job-1",
        "scheduler_id": "9001",
        "rounded_walltime_minutes": None,
        "settings": request["settings"],
        "settings_path": request["settings_path"],
        "timeout_s": 10,
    }
    _proc, result = scheduler.call(detach)
    assert result["status"] == "ok", result
    assert result["code"] == "detached"
    assert result["records"][0] == {
        "managed_job_id": "job-1",
        "detached": True,
    }
    actions = [entry["ACTION"] for entry in scheduler.provision_entries()]
    assert actions == ["prepare", "attach", "detach"]
    assert len(scheduler.invocations("scancel")) == 0


def test_attach_fails_closed_when_settings_missing_or_insecure(scheduler):
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request()
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    settings_file = Path(request["settings_path"])
    attach = {
        "protocol_version": 1,
        "request_id": "attach-1",
        "op": "ATTACH",
        "plan_digest": PLAN_DIGEST,
        "managed_job_id": "job-1",
        "scheduler_id": "9001",
        "rounded_walltime_minutes": None,
        "settings": request["settings"],
        "settings_path": request["settings_path"],
        "timeout_s": 10,
    }
    settings_file.chmod(0o644)
    _proc, result = scheduler.call(copy.deepcopy(attach))
    assert result["status"] == "unavailable"
    assert result["code"] == "settings_insecure"
    settings_file.unlink()
    _proc, result = scheduler.call(copy.deepcopy(attach))
    assert result["status"] == "unavailable"
    assert result["code"] == "settings_missing"
    assert [entry["ACTION"] for entry in scheduler.provision_entries()] == [
        "prepare"
    ]


def test_test_only_never_prepares_or_requires_settings(scheduler):
    scheduler.set_behavior(
        "sbatch", stdout="sbatch: Job validation passed (test-only)\n", exit_code=0
    )
    request = make_test_only_request()
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "test_passed"
    assert scheduler.provision_entries() == []
    invocations = scheduler.invocations("sbatch")
    assert len(invocations) == 1
    assert "--test-only" in invocations[0]["argv"]


# ---------------------------------------------------------------------------
# Scheduler binding, parsing, accounting and transport regressions
# ---------------------------------------------------------------------------


def _load_helper_module():
    spec = importlib.util.spec_from_file_location(
        "computemcp_slurm_ops_under_test", str(HELPER)
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_real_squeue_rows_pending_reason_multinode_ranges_running_completing_and_unrelated_arrays(
    scheduler,
):
    rows = (
        "10001\x1fPENDING\x1fgpu-long\x1fjob-pending\x1f{user}\x1f24\x1f1\x1f0:00\x1f"
        "(Resources)\x1f\x1f2026-12-17T12:00:00\x1f\n"
        "10002\x1fRUNNING\x1fgpu-long\x1fjob-run\x1f{user}\x1f48\x1f2\x1f0:10\x1fNone\x1f"
        "gpu[01-02,06]\x1f2026-12-17T12:00:00\x1f\n"
        "10003\x1fCOMPLETING\x1fgpu-long\x1fjob-comp\x1f{user}\x1f48\x1f2\x1f0:10\x1fNone\x1f"
        "gpu[01-02],gpu06\x1fN/A\x1f\n"
        "10004_1\x1fPENDING\x1fgpu-long\x1farray-task\x1f{user}\x1f1\x1f1\x1f0:00\x1f"
        "(Priority)\x1f\x1fN/A\x1f\n"
        "10004_[1-9]\x1fPENDING\x1fgpu-long\x1farray-job\x1f{user}\x1f1\x1f1\x1f0:00\x1f"
        "(Priority)\x1f\x1fN/A\x1f\n"
    ).format(user=USER)
    scheduler.set_behavior("squeue", stdout=rows, exit_code=0)
    _proc, result = scheduler.call(inspect_request("jobs"))
    assert result["status"] == "ok", result
    assert result["parser_version"] == "squeue-delimited-v4"
    by_id = {row["scheduler_id"]: row for row in result["records"]}
    assert sorted(by_id) == ["10001", "10002", "10003"]
    assert by_id["10001"]["reason"] == "Resources"
    assert by_id["10001"]["nodelist"] is None
    assert by_id["10001"]["estimated_start"] == "2026-12-17T12:00:00Z"
    assert by_id["10002"]["nodelist"] == "gpu[01-02,06]"
    assert by_id["10002"]["reason"] is None
    assert by_id["10002"]["normalized_state"] == "RUNNING"
    assert by_id["10002"]["state_class"] == "running"
    assert by_id["10003"]["nodelist"] == "gpu[01-02],gpu06"
    assert by_id["10003"]["normalized_state"] == "COMPLETING"
    assert by_id["10003"]["state_class"] == "running"

    # A valid binding surrounded by unrelated array tasks recovers normally.
    binding_rows = (
        "10004_1\x1fPENDING\x1fgpu-debug\x1fother-array\x1f{user}\n"
        "55555\x1fPENDING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\n"
        "10004_[1-9]\x1fPENDING\x1fgpu-debug\x1farray-job\x1f{user}\n"
    ).format(user=USER)
    scheduler.reset_log()
    scheduler.set_behavior("squeue", stdout=binding_rows, exit_code=0)
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "ok", result
    assert result["records"][0]["scheduler_id"] == "55555"

    # A matching managed binding on an array id fails closed, not as a managed
    # numeric scheduler id.
    scheduler.reset_log()
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "55555_[1-9]\x1fPENDING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f"
            "{user}\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "ambiguous_binding"
    assert result["records"] == []
    assert scheduler.invocations("sacct") == []

    module = _load_helper_module()
    assert module.validate_slurm_nodelist("rack[1-2]node[01-02]") == (
        "rack[1-2]node[01-02]"
    )
    for bad in (
        "gpu[",
        "gpu[]",
        "gpu[2-1]",
        "gpu[1-99999999999999999999]",
        "gpu[1-2],,gpu3",
    ):
        with pytest.raises(module.ParserError):
            module.validate_slurm_nodelist(bad)


def test_squeue_comment_schema_is_bounded_and_versioned():
    module = _load_helper_module()
    assert module.SQUEUE_PARSER == "squeue-delimited-v4"
    assert module.PARSER_VERSIONS["squeue"] == "squeue-delimited-v4"
    line = (
        "10001\x1fRUNNING\x1fgpu-long\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1f24\x1f1\x1f0:00\x1fNone\x1f"
        "node1\x1f2026-12-17T12:00:00\x1ftok-abc123\n"
    ).format(user=USER)
    rows = module.parse_squeue_rows(line)
    unmanaged = (
        "10002\x1fPENDING\x1fgpu-long\x1fjob-two\x1f{user}\x1f24\x1f1\x1f0:00\x1f(Resources)\x1f\x1f"
        "2026-12-17T12:00:00\x1f\n"
    ).format(user=USER)
    assert module.parse_squeue_rows(unmanaged)[0]["comment"] == ""
    for bad in (
        # Legacy schema missing the durable comment column fails closed.
        "10001\x1fRUNNING\x1fgpu-long\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1f24\x1f1\x1f0:00\x1fNone\x1f"
        "node1\x1f2026-12-17T12:00:00\n",
        # Overlong comment text.
        "10001\x1fRUNNING\x1fgpu-long\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1f24\x1f1\x1f0:00\x1fNone\x1f"
        "node1\x1fN/A\x1f" + "x" * 257 + "\n",
        # Extra delimiter attempts to inject fields.
        "10001\x1fRUNNING\x1fgpu-long\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1f24\x1f1\x1f0:00\x1fNone\x1f"
        "node1\x1fN/A\x1ftok\x1fextra\n",
        # Control character in comment text.
        "10001\x1fRUNNING\x1fgpu-long\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1f24\x1f1\x1f0:00\x1fNone\x1f"
        "node1\x1fN/A\x1ftok\x01\n",
    ):
        with pytest.raises(module.ParserError):
            module.parse_squeue_rows(bad.format(user=USER))


def test_inspect_jobs_and_diagnose_return_bounded_comment(scheduler):
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "55555\x1fRUNNING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1f1\x1f1\x1f0:00\x1fNone\x1f"
            "node1\x1fN/A\x1ftok-abc123\n"
            "55556\x1fRUNNING\x1fgpu-debug\x1fjob-other\x1f{user}\x1f1\x1f1\x1f0:00\x1fNone\x1f"
            "node2\x1fN/A\x1f\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(inspect_request("jobs"))
    assert result["status"] == "ok", result
    assert result["parser_version"] == "squeue-delimited-v4"
    by_id = {row["scheduler_id"]: row for row in result["records"]}
    assert by_id["55555"]["comment"] == "tok-abc123"
    assert by_id["55555"]["job_name"] == "computemcp-3f780462ba7cf120cccb"
    assert by_id["55556"]["comment"] == ""
    _proc, diag = scheduler.call(
        inspect_request(
            "diagnose",
            {"managed_job_id": "job-1", "scheduler_id": "55555"},
        )
    )
    assert diag["status"] == "ok", diag
    assert diag["records"][0]["comment"] == "tok-abc123"
    assert diag["records"][0]["scheduler_id"] == "55555"


def test_purged_missing_id_bounded_sacct_fallback_and_failure_codes_distinct(
    scheduler,
):
    terminal_sacct = (
        "55555|CANCELLED by 1000|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
        "testcluster|2026-12-17T11:59:00|Unknown|"
        "2026-12-17T12:01:00\n"
    ).format(user=USER)
    request = lifecycle_request(
        "OBSERVE",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )

    # Purged job: squeue single-id nonzero invalid-job response falls back to
    # bounded own-user accounting instead of exiting as scheduler_unavailable.
    scheduler.set_behavior(
        "squeue",
        stdout="",
        stderr="slurm_load_jobs error: Invalid job id specified\n",
        exit_code=1,
    )
    scheduler.set_behavior("sacct", stdout=terminal_sacct, exit_code=0)
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    row = result["records"][0]
    assert row["state"] == "CANCELLED by 1000"
    assert row["normalized_state"] == "CANCELLED"
    assert row["state_class"] == "terminal"
    assert row["start"] is None
    assert row["submit"] == "2026-12-17T11:59:00Z"
    assert len(scheduler.invocations("squeue")) == 1
    sacct_calls = scheduler.invocations("sacct")
    assert len(sacct_calls) == 1
    assert sacct_calls[0]["argv"] == [
        "-X",
        "-n",
        "-P",
        "-j",
        "55555",
        "-u",
        USER,
        "--format=JobID,State,Partition,Account,User,JobName,"
        "Cluster,Submit,Start,End",
        "--local",
    ]

    # Normal empty output + delayed accounting: no terminal guess.
    scheduler.reset_log()
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior("sacct", stdout="", exit_code=0)
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_not_found"
    assert result["records"] == []
    assert len(scheduler.invocations("squeue")) == 1
    assert len(scheduler.invocations("sacct")) == 1

    # Controller outage remains scheduler_unavailable, no accounting call.
    scheduler.reset_log()
    scheduler.set_behavior(
        "squeue",
        stdout="",
        stderr="slurm_load_jobs error: Socket timed out on send/recv operation\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "unavailable"
    assert result["code"] == "scheduler_unavailable"
    assert scheduler.invocations("sacct") == []

    # Permission failure is distinct from outage, on both scheduler and
    # accounting legs.
    scheduler.reset_log()
    scheduler.set_behavior(
        "squeue",
        stdout="",
        stderr="slurm_load_jobs error: Permission denied\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "unavailable"
    assert result["code"] == "permission_denied"
    assert scheduler.invocations("sacct") == []

    scheduler.reset_log()
    scheduler.set_behavior(
        "squeue",
        stdout="",
        stderr="slurm_load_jobs error: Invalid job id specified\n",
        exit_code=1,
    )
    scheduler.set_behavior(
        "sacct",
        stdout="",
        stderr="sacct: error: Access denied\n",
        exit_code=1,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "unavailable"
    assert result["code"] == "permission_denied"
    assert len(scheduler.invocations("sacct")) == 1

    # Ambiguous/multiple accounting rows fail closed distinctly.
    scheduler.reset_log()
    scheduler.set_behavior(
        "squeue",
        stdout="",
        stderr="slurm_load_jobs error: Invalid job id specified\n",
        exit_code=1,
    )
    ambiguous_rows = (
        "55555|COMPLETED|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
        "testcluster|Unknown|Unknown|Unknown\n"
        "55555|CANCELLED|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
        "testcluster|Unknown|Unknown|Unknown\n"
    ).format(user=USER)
    scheduler.set_behavior("sacct", stdout=ambiguous_rows, exit_code=0)
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "accounting_ambiguous"
    assert result["records"] == []

    module = _load_helper_module()
    assert module.normalize_scheduler_state("CANCELLED by 1000") == "CANCELLED"
    assert module.normalize_scheduler_state("CANCELED") == "CANCELLED"
    assert module.normalize_scheduler_state("CANCELLED+") == "CANCELLED"
    assert module.scheduler_state_is_terminal("DEADLINE") is True
    assert module.scheduler_state_is_terminal("BOOT_FAIL") is True
    assert module.scheduler_state_is_terminal("REVOKED") is True
    assert module.normalize_scheduler_state("  revoked  ") == "REVOKED"
    assert module.scheduler_state_is_terminal("Revoked by 1000") is True
    assert module.scheduler_state_is_terminal("CANCELLED by 1000") is True
    for nonterminal in (
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "SUSPENDED",
        "STOPPED",
        "RESIZING",
        "SIGNALING",
        "STAGE_OUT",
        "SPECIAL_EXIT",
        "POWER_UP_NODE",
        "RESV_DEL_HOLD",
        "CANCELLING",
    ):
        assert module.scheduler_state_is_terminal(nonterminal) is False
        assert module.scheduler_state_class(nonterminal) == "other"
    assert module.scheduler_state_class("SOMETHING_NEW") == "unknown"
    assert module.scheduler_state_is_terminal("SOMETHING_NEW") is False
    assert module.normalize_scheduler_state("") is None
    assert module.scheduler_state_class(None) == "unknown"


def test_accounting_emits_explicit_utc_iso_submit_identity_and_unknown_modes(
    scheduler,
):
    canonical_row = (
        "12345|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00-05:00|2026-12-17T12:10:00.123456Z|"
        "2026-12-17T11:59:00|computemcp-3f780462ba7cf120cccb|tok-abc123|testcluster|"
        "gpu[01-02]|0|0:0|None\n"
    ).format(user=USER)
    scheduler.set_behavior("sacct", stdout=canonical_row, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sacct-delimited-v4"
    row = result["records"][0]
    assert row["start"] == "2026-12-17T17:00:00Z"
    assert row["end"] == "2026-12-17T12:10:00.123456Z"
    assert row["submit"] == "2026-12-17T11:59:00Z"
    assert row["job_name"] == "computemcp-3f780462ba7cf120cccb"
    invocation = scheduler.invocations("sacct")[-1]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert invocation["env"]["TZ"] == "UTC"

    # Cancellation before start with unknown/unparseable times stays unknown,
    # never affirmative; submit/end identity remain explicit.
    cancelled = (
        "12346|CANCELLED by 1000|gpu-debug|proj|{user}|00:01:00|0:15|"
        "Unknown|not-a-time|2026-12-17T11:59:00.5|computemcp-eba17a01097a2a7b6840|"
        "tok-def456|testcluster|node7|1||(Cancelled before start)\n"
    ).format(user=USER)
    scheduler.set_behavior("sacct", stdout=cancelled, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-2", "scheduler_id": "12346"},
        )
    )
    assert result["status"] == "ok", result
    row = result["records"][0]
    assert row["start"] is None
    assert row["end"] is None
    assert row["submit"] == "2026-12-17T11:59:00.5Z"
    assert row["normalized_state"] == "CANCELLED"
    assert row["state_class"] == "terminal"
    assert row["job_name"] == "computemcp-eba17a01097a2a7b6840"
    assert row["comment"] == "tok-def456"

    # Reused numeric IDs retain their distinct submit identities for the
    # shared verifier to reject ambiguity rather than matching by number alone.
    reused = (
        "12347|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00|2026-12-17T12:10:00|2026-12-17T11:59:00|"
        "computemcp-9db1918cd367818e74d0|tok-aaa|testcluster|"
        "node1|0|0:0|None\n"
        "12347|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T13:00:00|2026-12-17T13:10:00|2026-12-17T12:59:00|"
        "computemcp-e64b0f3416a83f09fc38|tok-bbb|testcluster|"
        "node2|0|0:1|\n"
    ).format(user=USER)
    scheduler.set_behavior("sacct", stdout=reused, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-3", "scheduler_id": "12347"},
        )
    )
    assert result["status"] == "ok", result
    assert {
        (row["job_name"], row["comment"], row["submit"])
        for row in result["records"]
    } == {
        ("computemcp-9db1918cd367818e74d0", "tok-aaa", "2026-12-17T11:59:00Z"),
        ("computemcp-e64b0f3416a83f09fc38", "tok-bbb", "2026-12-17T12:59:00Z"),
    }

    # Accounting fallback without independent submit identity is unavailable,
    # never an affirmative terminal observation.
    scheduler.reset_log()
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior(
        "sacct",
        stdout=(
            "55555|COMPLETED|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
            "testcluster|Unknown|Unknown|"
            "2026-12-17T12:10:00\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(
        lifecycle_request(
            "OBSERVE",
            managed_job_id="job-1",
            scheduler_id="55555",
            partition="gpu-debug",
        )
    )
    assert result["status"] == "unavailable", result
    assert result["code"] == "accounting_unavailable"
    assert result["records"] == []

    module = _load_helper_module()
    assert module.normalize_scheduler_timestamp("2026-03-08T01:30:00-05:00") == (
        "2026-03-08T06:30:00Z"
    )
    assert module.normalize_scheduler_timestamp("2026-03-08T03:30:00-04:00") == (
        "2026-03-08T07:30:00Z"
    )
    assert module.normalize_scheduler_timestamp("2026-11-01T01:30:00-04:00") == (
        "2026-11-01T05:30:00Z"
    )
    assert module.normalize_scheduler_timestamp("2026-11-01T01:30:00-05:00") == (
        "2026-11-01T06:30:00Z"
    )
    assert module.normalize_scheduler_timestamp("1700000000.250000") == (
        "2023-11-14T22:13:20.250000Z"
    )
    for unknown in ("", "Unknown", "N/A", "None", "unparseable", None):
        assert module.normalize_scheduler_timestamp(unknown) is None


def test_inspect_accounting_active_row_null_end_binding(scheduler):
    running_row = (
        "12348|RUNNING|gpu-long|proj|{user}|00:05:00|0:0|"
        "2026-12-17T12:00:00|Unknown|2026-12-17T11:59:00|"
        "computemcp-3f780462ba7cf120cccb||testcluster|node1|0||\n"
    ).format(user=USER)
    scheduler.set_behavior("sacct", stdout=running_row, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12348"},
        )
    )
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sacct-delimited-v4"
    row = result["records"][0]
    assert row["scheduler_id"] == "12348"
    assert row["state"] == "RUNNING"
    assert row["normalized_state"] == "RUNNING"
    assert row["state_class"] == "running"
    assert row["start"] == "2026-12-17T12:00:00Z"
    assert row["end"] is None
    assert row["submit"] == "2026-12-17T11:59:00Z"
    assert row["job_name"] == "computemcp-3f780462ba7cf120cccb"
    assert row["comment"] == ""
    invocation = scheduler.invocations("sacct")[-1]
    assert invocation["argv"] == [
        "-X",
        "-n",
        "-P",
        "-j",
        "12348",
        "-u",
        USER,
        "--format=JobID,State,Partition,Account,User,Elapsed,ExitCode,"
        "Start,End,Submit,JobName,Comment,Cluster,NodeList,TimedOut,"
        "DerivedExitCode,Reason",
        "--local",
    ]
    assert invocation["env"] == _clean_env_expected(scheduler.bin_dir)
    assert invocation["env"]["TZ"] == "UTC"

    pending_row = (
        "12349|PENDING|gpu-long|proj|{user}|00:00:00|0:0|"
        "Unknown|Unknown|2026-12-17T11:59:00|"
        "computemcp-eba17a01097a2a7b6840||cluster-rosi|(null)|0||n/a\n"
    ).format(user=USER)
    scheduler.reset_log()
    scheduler.set_behavior("sacct", stdout=pending_row, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-2", "scheduler_id": "12349"},
        )
    )
    assert result["status"] == "ok", result
    row = result["records"][0]
    assert row["scheduler_id"] == "12349"
    assert row["state"] == "PENDING"
    assert row["state_class"] == "pending"
    assert row["start"] is None
    assert row["end"] is None
    assert row["submit"] == "2026-12-17T11:59:00Z"
    assert row["job_name"] == "computemcp-eba17a01097a2a7b6840"
    assert row["comment"] == ""
    assert row["cluster"] == "cluster-rosi"


def test_known_id_observe_and_cancel_verify_name_token_partition_user_and_refuse_mismatch(
    scheduler,
):
    good_sacct = (
        "55555|COMPLETED|gpu-debug|proj|{user}|computemcp-3f780462ba7cf120cccb|"
        "testcluster|2026-12-17T11:59:00|2026-12-17T12:00:00|"
        "2026-12-17T12:10:00\n"
    ).format(user=USER)
    observe = lifecycle_request(
        "OBSERVE",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
        cluster="testcluster",
        site_user=USER,
    )
    cancel = lifecycle_request(
        "CANCEL",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
        cluster="testcluster",
        site_user=USER,
    )

    # Positive matching cancellation verifies immediately before scancel.
    scheduler.set_behavior(
        "squeue", stdout=BINDING_SQUEUE_LINE.format(user=USER) + "\n"
    )
    scheduler.set_behavior("scancel", stdout="", exit_code=0)
    _proc, result = scheduler.call(cancel)
    assert result["status"] == "ok", result
    assert result["code"] == "cancel_requested"
    scancel_calls = scheduler.invocations("scancel")
    assert len(scancel_calls) == 1
    assert scancel_calls[0]["argv"] == ["--clusters=testcluster", "55555"]
    squeue_calls = scheduler.invocations("squeue")
    assert len(squeue_calls) == 1
    assert "--clusters=testcluster" in squeue_calls[0]["argv"]

    # Same number/user/partition but different managed name or comment must
    # never reach scancel or accounting fallback.
    bad_rows = (
        ("55555\x1fPENDING\x1fgpu-debug\x1fforeign-name\x1f{user}\n").format(
            user=USER
        ),
        ("55555\x1fPENDING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1fother-user\n").format(
            user=USER
        ),
        ("55555\x1fPENDING\x1fgpu-other\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\n").format(
            user=USER
        ),
    )
    for bad_row in bad_rows:
        scheduler.reset_log()
        scheduler.set_behavior("squeue", stdout=bad_row, exit_code=0)
        _proc, result = scheduler.call(observe)
        assert result["status"] == "inconclusive", (bad_row, result)
        assert result["code"] == "binding_mismatch"
        assert result["records"] == []
        assert scheduler.invocations("scancel") == []
        assert scheduler.invocations("sacct") == []
        _proc, result = scheduler.call(cancel)
        assert result["status"] == "inconclusive", (bad_row, result)
        assert result["code"] == "binding_mismatch"
        assert scheduler.invocations("scancel") == []

    # Expected site user must match the authenticated helper user.
    scheduler.reset_log()
    wrong_user = lifecycle_request(
        "CANCEL",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
        site_user="someone-else",
    )
    _proc, result = scheduler.call(wrong_user)
    assert result["status"] == "rejected", result
    assert result["code"] == "site_user_mismatch"
    assert scheduler.invocations() == []

    # Duplicate contradictory rows for one scheduler id fail closed.
    scheduler.reset_log()
    duplicate_rows = (
        "55555\x1fPENDING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\n"
        "55555\x1fRUNNING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\n"
    ).format(user=USER)
    scheduler.set_behavior("squeue", stdout=duplicate_rows, exit_code=0)
    _proc, result = scheduler.call(cancel)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "ambiguous_binding"
    assert scheduler.invocations("scancel") == []

    # CANCEL never falls back to accounting-only evidence and never invokes
    # scancel when the active view is absent, terminal or mismatched.
    scheduler.reset_log()
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    foreign = good_sacct.replace("|testcluster|", "|foreigncluster|")
    scheduler.set_behavior("sacct", stdout=foreign, exit_code=0)
    _proc, result = scheduler.call(cancel)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_not_found"
    assert scheduler.invocations("sacct") == []
    assert scheduler.invocations("scancel") == []

    scheduler.reset_log()
    scheduler.set_behavior(
        "squeue",
        stdout="55555\x1fCOMPLETED\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\n".format(
            user=USER
        ),
        exit_code=0,
    )
    scheduler.set_behavior("sacct", stdout=good_sacct, exit_code=0)
    _proc, result = scheduler.call(cancel)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_mismatch"
    assert scheduler.invocations("sacct") == []
    assert scheduler.invocations("scancel") == []

    # Matching accounting fallback verifies and returns canonical identity.
    scheduler.reset_log()
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior("sacct", stdout=good_sacct, exit_code=0)
    _proc, result = scheduler.call(observe)
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sacct-binding-v4"
    row = result["records"][0]
    assert row["scheduler_id"] == "55555"
    assert row["cluster"] == "testcluster"
    assert row["job_name"] == "computemcp-3f780462ba7cf120cccb"

    # Missing binding fields are rejected without any scheduler call.
    scheduler.reset_log()
    missing = lifecycle_request(
        "CANCEL",
        managed_job_id="job-1",
        scheduler_id="55555",
    )
    _proc, result = scheduler.call(missing)
    assert result["status"] == "rejected"
    assert result["code"] == "missing_required_filter"
    assert scheduler.invocations() == []


def test_runner_warning_before_and_after_valid_id_multiple_ids_noisy_stderr_backpressure_timeout_single_sbatch(
    scheduler,
):
    request = submit_request()

    # stderr warnings before/after the single valid stdout id are sanitized
    # separately and never corrupt the acknowledgment.
    scheduler.set_behavior(
        "sbatch",
        stdout="12345;testcluster\n",
        stderr="warning: wrapper init\n12346;fake\nwarning: wrapper done\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert result["code"] == "submitted"
    assert result["records"][0]["scheduler_id"] == "12345"
    assert result["records"][0]["diagnostics"] == [
        "warning: wrapper init",
        "12346;fake",
        "warning: wrapper done",
    ]
    assert len(scheduler.invocations("sbatch")) == 1

    # Multiple stdout IDs conflict and are never retried.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="12345;testcluster\n12346;testcluster\n",
        stderr="warning: noisy\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "submit_ack_malformed"
    assert result["records"] == []
    assert len(scheduler.invocations("sbatch")) == 1

    # Noisy stderr under backpressure is drained concurrently with stdout and
    # bounded without losing the valid stdout ack.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="12345;testcluster\n",
        stderr_repeat=120000,
        stderr_char="w",
        exit_code=0,
    )
    _proc, result = scheduler.call(request, timeout=30)
    assert result["status"] == "ok", result
    assert result["records"][0]["scheduler_id"] == "12345"
    diagnostics = result["records"][0]["diagnostics"]
    assert diagnostics and len(diagnostics) <= 10
    assert all(len(line) <= 240 for line in diagnostics)
    assert len(scheduler.invocations("sbatch")) == 1

    # Timeout still returns no parseable ack and executes sbatch exactly once.
    scheduler.reset_log()
    scheduler.set_behavior("sbatch", delay=30, exit_code=0)
    _proc, result = scheduler.call(request, timeout=20)
    assert result["status"] == "timeout", result
    assert result["code"] == "timeout"
    assert result["records"] == []
    assert len(scheduler.invocations("sbatch")) == 1


def test_inspection_warning_success_and_malformed_ack_no_retry(
    scheduler,
):
    scheduler.set_behavior(
        "sinfo",
        stdout=SINFO_OUTPUT,
        stderr="sinfo: warning: site wrapper notice\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(
        inspect_request("partitions", {"partition": "gpu-long"})
    )
    assert result["status"] == "ok", result
    assert result["records"][0]["partition"] == "gpu-long"
    assert len(scheduler.invocations("sinfo")) == 1

    # Malformed stdout ack with warning stderr remains inconclusive and is not
    # retried.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="Submitted batch job 12345\n",
        stderr="warning: harmless\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(submit_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "submit_ack_malformed"
    assert result["records"] == []
    assert len(scheduler.invocations("sbatch")) == 1


def test_test_only_estimate_parsed_absent_unparseable_and_diagnostics(
    scheduler,
):
    import datetime

    expected_epoch = int(
        datetime.datetime(
            2026, 12, 17, 12, 0, 0, tzinfo=datetime.timezone.utc
        ).timestamp()
    )

    scheduler.set_behavior(
        "sbatch",
        stdout="sbatch: Job 4242 to start at 2026-12-17T12:00:00\n",
        stderr="sbatch: warning: test-only wrapper notice\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "ok", result
    record = result["records"][0]
    assert record["estimated_start"] == expected_epoch
    assert record["estimate_status"] == "parsed"
    assert record["diagnostics"] == [
        "sbatch: warning: test-only wrapper notice"
    ]
    assert len(scheduler.invocations("sbatch")) == 1

    # Explicit non-UTC offset in documented output is normalized at the
    # boundary and preserves the same instant.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="sbatch: Job 4242 to start at 2026-12-17T07:00:00-05:00\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "ok", result
    assert result["records"][0]["estimated_start"] == expected_epoch
    assert result["records"][0]["estimate_status"] == "parsed"

    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="sbatch: Job validation passed (test-only)\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "ok", result
    record = result["records"][0]
    assert record["estimated_start"] is None
    assert record["estimate_status"] == "absent"
    assert record["diagnostics"] == []

    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch",
        stdout="sbatch: Job 4242 to start at not-a-time\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "ok", result
    record = result["records"][0]
    assert record["estimated_start"] is None
    assert record["estimate_status"] == "unparseable"


def test_test_only_estimate_parsed_from_sanitized_stderr(scheduler):
    import datetime

    expected_epoch = int(
        datetime.datetime(
            2026, 12, 17, 12, 0, 0, tzinfo=datetime.timezone.utc
        ).timestamp()
    )
    # Slurm 22.05/23.02/24.05 emit the --test-only estimate on stderr while
    # stdout stays empty.  Control characters are sanitized before parsing.
    scheduler.set_behavior(
        "sbatch",
        stdout="",
        stderr=(
            "sbatch: warning: site hook notice\n"
            "sbatch: Job 4242 to start at \x1b[31m"
            "2026-12-17T12:00:00\x1b[0m\n"
        ),
        exit_code=0,
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "ok", result
    assert result["code"] == "test_passed"
    record = result["records"][0]
    assert record["submitted"] is False
    assert record["estimated_start"] == expected_epoch
    assert record["estimate_status"] == "parsed"
    assert any("site hook notice" in line for line in record["diagnostics"])
    for line in record["diagnostics"]:
        assert "\x1b" not in line
    assert len(scheduler.invocations("sbatch")) == 1


@pytest.mark.parametrize(
    "stderr",
    [
        "sbatch: error: allocation failure: Requested node configuration is not available\n",
        "sbatch: error: unusual site policy message\n",
    ],
)
def test_test_only_nonzero_exit_is_always_rejected(scheduler, stderr):
    scheduler.set_behavior(
        "sbatch", stdout="", stderr=stderr, exit_code=1
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "rejected", result
    assert result["code"] == "scheduler_rejected"
    record = result["records"][0]
    assert record["submitted"] is False
    assert record["exit_status"] == 1
    assert record["diagnostics"]
    assert len(scheduler.invocations("sbatch")) == 1
    assert [
        inv for inv in scheduler.invocations("sbatch") if "--test-only" not in inv["argv"]
    ] == []


def test_test_only_signaled_exit_is_uncertain_not_rejected(scheduler):
    scheduler.set_behavior(
        "sbatch", signal=int(signal.SIGKILL), stderr="partial site message\n"
    )
    _proc, result = scheduler.call(make_test_only_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "submit_outcome_uncertain"
    record = result["records"][0]
    assert record["submitted"] is False
    assert record["exit_status"] < 0
    assert len(scheduler.invocations("sbatch")) == 1


def test_submit_allocation_failure_diagnostic_is_rejected(scheduler):
    scheduler.set_behavior(
        "sbatch",
        stdout="",
        stderr=(
            "sbatch: error: allocation failure: "
            "Requested node configuration is not available\n"
        ),
        exit_code=1,
    )
    _proc, result = scheduler.call(submit_request())
    assert result["status"] == "rejected", result
    assert result["code"] == "scheduler_rejected"
    assert any(
        "allocation failure" in line
        for line in result["records"][0]["diagnostics"]
    )
    assert len(scheduler.invocations("sbatch")) == 1


def test_scheduler_children_use_configured_site_path_and_slurm_conf(
    scheduler, tmp_path
):
    site_a = tmp_path / "site-a"
    site_b = tmp_path / "site-b"
    site_a.mkdir()
    site_b.mkdir()
    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT)
    _proc, result = scheduler.call(
        inspect_request("partitions", {"partition": "gpu-long"}),
        env_extra={
            "COMPUTEMCP_SLURM_PATH": f"{site_a}:{site_b}",
            "COMPUTEMCP_SLURM_CONF": "/etc/slurm/site-slurm.conf",
        },
    )
    assert result["status"] == "ok", result
    invocation = scheduler.invocations("sinfo")[0]
    assert invocation["env"] == {
        "PATH": (
            f"{scheduler.bin_dir}:{site_a}:{site_b}:"
            "/usr/local/bin:/usr/bin:/bin"
        ),
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
        "HOME": pwd.getpwuid(os.getuid()).pw_dir,
        "SLURM_CONF": "/etc/slurm/site-slurm.conf",
    }
    # The hostile inherited SLURM_CONF value never reaches the child.
    assert invocation["env"]["SLURM_CONF"] != "/nonexistent/slurm.conf"
    assert not any(
        key.startswith("COMPUTEMCP_") for key in invocation["env"]
    )


def test_scheduler_children_reject_invalid_site_path_or_conf(scheduler, tmp_path):
    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT)
    for extra in (
        {"COMPUTEMCP_SLURM_PATH": "relative/path"},
        {"COMPUTEMCP_SLURM_PATH": "/opt/a:/opt/b"},
        {"COMPUTEMCP_SLURM_CONF": "relative.conf"},
    ):
        scheduler.reset_log()
        _proc, result = scheduler.call(
            inspect_request("partitions", {"partition": "gpu-long"}),
            env_extra=extra,
        )
        assert result["status"] == "unavailable", (extra, result)
        assert result["code"] == "tool_path_invalid", (extra, result)
        assert scheduler.invocations("sinfo") == []


def test_bundle_provision_child_gets_configured_path_conf_and_home(
    scheduler, tmp_path
):
    site = tmp_path / "site"
    site.mkdir()
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    _proc, result = scheduler.call(
        submit_request(),
        env_extra={
            "COMPUTEMCP_SLURM_PATH": str(site),
            "COMPUTEMCP_SLURM_CONF": "/etc/slurm/site-slurm.conf",
        },
    )
    assert result["status"] == "ok", result
    entries = scheduler.provision_entries()
    assert [entry["ACTION"] for entry in entries] == ["prepare"]
    env = entries[0]["env"]
    assert env["PATH"] == (
        f"{scheduler.bin_dir}:{site}:/usr/local/bin:/usr/bin:/bin"
    )
    assert env["SLURM_CONF"] == "/etc/slurm/site-slurm.conf"
    assert env["HOME"] == pwd.getpwuid(os.getuid()).pw_dir


def test_federation_cluster_scopes_sacct_and_known_id_fallback(scheduler):
    accepted = BINDING_SACCT_LINE.format(user=USER) + "\n"
    # Recovery by binding with no scheduler id scopes both squeue and sacct.
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior("sacct", stdout=accepted, exit_code=0)
    _proc, result = scheduler.call(
        _observe_binding_request(cluster="testcluster")
    )
    assert result["status"] == "ok", result
    squeue_calls = scheduler.invocations("squeue")
    sacct_calls = scheduler.invocations("sacct")
    assert "--clusters=testcluster" in squeue_calls[0]["argv"]
    assert sacct_calls[0]["argv"][-1] == "--clusters=testcluster"

    # Known-id accounting fallback must also be scoped to the same cluster.
    scheduler.reset_log()
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior("sacct", stdout=accepted, exit_code=0)
    request = lifecycle_request(
        "OBSERVE",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
        cluster="testcluster",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    campo = scheduler.invocations("sacct")[0]["argv"]
    assert campo[-1] == "--clusters=testcluster"
    assert "--clusters=testcluster" in scheduler.invocations("squeue")[0]["argv"]


def test_inspect_hidden_partition_and_hidden_partition_job_with_fake_slurm(
    tmp_path, fake_slurm_env
):
    """INSPECT requests sinfo -a and squeue --all so hidden queues stay visible."""
    env = fake_slurm_env
    env.add_partition("secret", nodes=[{"name": "n1"}], hidden=True)
    script = tmp_path / "hidden.sh"
    script.write_text("#!/bin/bash\ntrue\n", encoding="utf-8")
    submitted = env.submit(
        script, "--partition", "secret", "--job-name", "hidden-job"
    )
    assert submitted.returncode == 0, submitted.stderr
    job_id = submitted.stdout.strip().split(";", 1)[0]

    # Helper children run with a clean environment; wrap the fake tools so the
    # per-test fake cluster state reaches them without changing the helper.
    tools = tmp_path / "wrapper-tools"
    tools.mkdir()
    exports = "\n".join(
        (
            f"export FAKE_SLURM_STATE={_sh_quote(str(env.state_dir))}",
            f"export FAKE_SLURM_LOG={_sh_quote(str(env.log_path))}",
            f"export FAKE_SLURM_CLUSTER={_sh_quote(env.cluster)}",
            f"export FAKE_SLURM_CONFIG={_sh_quote(str(env.config_path))}",
        )
    )
    for name in ("sinfo", "squeue"):
        wrapper = tools / name
        wrapper.write_text(
            "#!/bin/sh\n"
            + exports
            + f"\nexec {_sh_quote(sys.executable)} "
            + f"{_sh_quote(str(env.module_path))} {name} \"$@\"\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o755)

    helper_env = {
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools),
        "PATH": "/usr/bin:/bin",
        "LANG": "C",
    }

    def call(request):
        proc = subprocess.run(
            [sys.executable, str(HELPER)],
            input=json.dumps(request).encode("utf-8"),
            capture_output=True,
            timeout=30,
            env=helper_env,
        )
        assert proc.returncode == 0, (proc.stdout, proc.stderr)
        return json.loads(proc.stdout.decode("utf-8").splitlines()[0])

    partitions = call(inspect_request("partitions"))
    assert partitions["status"] == "ok", partitions
    assert [row["partition"] for row in partitions["records"]] == ["secret"]

    filtered_partitions = call(
        inspect_request("partitions", {"partition": "secret"})
    )
    assert filtered_partitions["status"] == "ok", filtered_partitions
    assert [
        row["partition"] for row in filtered_partitions["records"]
    ] == ["secret"]

    filtered_discover = call(
        inspect_request("discover_partitions", {"partition": "secret"})
    )
    assert filtered_discover["status"] == "ok", filtered_discover
    assert [
        row["partition"] for row in filtered_discover["records"]
    ] == ["secret"]

    jobs = call(inspect_request("jobs"))
    assert jobs["status"] == "ok", jobs
    assert [row["scheduler_id"] for row in jobs["records"]] == [job_id]
    assert jobs["records"][0]["partition"] == "secret"


def _sh_quote(value):
    return "'" + str(value).replace("'", "'\\''") + "'"


# ---------------------------------------------------------------------------
# Packaging / manifest / wheel integration (T04)
# ---------------------------------------------------------------------------


def test_bundle_manifest_matches_helper_capabilities_and_files():
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    assert manifest["helper"] == HELPER.name
    assert manifest["helper_protocol"] == 1
    assert manifest["renderer_revision"] == RENDERER_REVISION
    assert manifest["operations"] == [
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
    actual_files = {
        path.name for path in BUNDLE_DIR.iterdir() if path.is_file()
    }
    assert set(manifest["files"]) == actual_files
    for helper_file in REQUIRED_BUNDLE_FILES:
        assert helper_file in actual_files
    caps = subprocess.run(
        [sys.executable, str(HELPER), "--capabilities"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert caps.returncode == 0, caps.stderr
    payload = json.loads(caps.stdout)
    assert payload["renderer_revision"] == manifest["renderer_revision"]
    assert payload["protocol_version"] == manifest["helper_protocol"]
    assert payload["operations"] == manifest["operations"]
    assert payload["inspect_kinds"] == manifest["inspect_kinds"]
    assert payload["parser_version"] == manifest["parser_version"]
    assert payload["parser_versions"] == manifest["parser_versions"]
    assert manifest["bundle_revision"] == 8
    assert manifest["job_artifacts_v1"] is True
    assert manifest["data_source_create_v1"] is True
    assert manifest["test_only_placement_verify_v1"] is True
    assert manifest["remote_costs"]["OBSERVE"] == 1
    assert manifest["remote_costs"]["nodes"] == 1
    assert manifest["remote_costs"]["DATA_CREATE_SOURCE"] == 0
    assert payload["job_name_binding_v1"] == manifest["job_name_binding_v1"]
    assert payload["stdout_stderr_separated"] == manifest["stdout_stderr_separated"]
    assert payload["test_only_estimate"] == manifest["test_only_estimate"]
    assert payload["job_artifacts_v1"] == manifest["job_artifacts_v1"]
    assert payload["data_source_create_v1"] == manifest["data_source_create_v1"]
    assert payload["test_only_placement_verify_v1"] == manifest["test_only_placement_verify_v1"]


def test_bundle_loader_includes_helper_and_manifest_with_required_files():
    from compute_mcp.bundle import load_bundle

    contents = load_bundle("computemcp-container")
    names = {name for name, _ in contents.files}
    assert "computemcp-slurm-ops.py" in names
    assert "bundle-manifest.json" in names
    for helper_file in REQUIRED_BUNDLE_FILES:
        assert helper_file in names
    assert len(contents.digest) == 64
    helper_data = dict(contents.files)
    if len(helper_data["computemcp-slurm-ops.py"]) > 0:
        assert b"PROTOCOL_VERSION = 1" in helper_data[
            "computemcp-slurm-ops.py"
        ]


def test_built_wheel_ships_typed_helper_and_manifest(tmp_path):
    pytest.importorskip("setuptools")
    pytest.importorskip("wheel")
    root = tmp_path / "wheel-src"
    root.mkdir()
    shutil.copy2(REPO / "pyproject.toml", root / "pyproject.toml")
    shutil.copytree(
        REPO / "src",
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
    assert result.returncode == 0, result.stderr[-1000:]
    wheels = sorted(wheel_dir.glob("*.whl"))
    assert len(wheels) == 1
    with zipfile.ZipFile(wheels[0]) as archive:
        names = set(archive.namelist())
    base = "compute_mcp/bundles/computemcp-slurm/"
    for helper in REQUIRED_BUNDLE_FILES + ("computemcp-slurm-ops.py",):
        assert base + helper in names, (helper, sorted(names))
    assert base + "bundle-manifest.json" in names


def test_slm1_partition_list_pipe_name_and_row_isolation(scheduler):
    rows = (
        "10001\x1fPENDING\x1fgpu,cpu\x1fname|with|pipes\x1f{user}\x1f24\x1f1\x1f0:00\x1f(Resources)\x1f\x1f"
        "2026-12-17T12:00:00\x1f\n"
        "malformed-row-with-three-fields\n"
        "10002\x1fRUNNING\x1fgpu\x1fjob-two\x1f{user}\x1f4\x1f1\x1f0:05\x1fNone\x1fnode1\x1fN/A\x1fcomment|also\n"
    ).format(user=USER)
    scheduler.set_behavior("squeue", stdout=rows, exit_code=0)
    _proc, result = scheduler.call(inspect_request("jobs"))
    assert result["status"] == "ok", result
    assert result["parser_version"] == "squeue-delimited-v4"
    by_id = {row["scheduler_id"]: row for row in result["records"]}
    assert sorted(by_id) == ["10001", "10002"]
    assert by_id["10001"]["partition"] == "gpu,cpu"
    assert by_id["10001"]["job_name"] == "name|with|pipes"
    assert by_id["10002"]["comment"] == "comment|also"
    assert result["warnings"] == ["skipped_malformed_squeue_row_2"]

    # A page consisting only of malformed rows still fails closed.
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "10001\x1fPENDING\x1fgpu\x1fname\x1f{user}\x1f1\x1f1\x1f0:00\x1fNone\x1fnode\x1fN/A\x1ftok\x1fextra\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(inspect_request("jobs"))
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"

    # A malformed row that names a managed job fails closed even beside a
    # valid unrelated row.
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "10001\x1fPENDING\x1fgpu,cpu\x1fjob-one\x1f{user}\x1f24\x1f1\x1f0:00\x1f(Resources)\x1f\x1f"
            "2026-12-17T12:00:00\x1f\n"
            "bad-managed-row\x1fcomputemcp-3f780462ba7cf120cccb\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(inspect_request("jobs"))
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"


def test_short_protected_scheduler_id_does_not_overmark_other_rows(
    scheduler,
):
    rows = (
        "42\x1fRUNNING\x1fgpu-debug\x1fjob-x\x1f{user}\x1f4\x1f1\x1f1:42\x1fNone\x1fnode1\x1f2026-12-17T12:42:00\x1f\n"
        "420_1\x1fPENDING\x1fgpu-debug\x1fjob-y\x1f{user}\x1f4\x1f1\x1f0:04\x1fNone\x1f\x1f2026-12-17T12:42:00\x1f\n"
        "99999\x1fPENDING\x1fgpu-debug\x1fjob-z\x1f{user}\x1fbad\x1f1\x1f0:04\x1fNone\x1f\x1f2026-12-17T12:42:00\x1f\n"
    ).format(user=USER)
    scheduler.set_behavior("squeue", stdout=rows, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request("jobs", {"scheduler_id": "42"})
    )
    assert result["status"] == "ok", result
    assert [row["scheduler_id"] for row in result["records"]] == ["42"]
    assert result["warnings"] == ["skipped_malformed_squeue_row_3"]

    # An array row whose id genuinely prefixes the protected id must still
    # fail closed when malformed.
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "42_1\x1fPENDING\x1fgpu-debug\x1fjob-y\x1f{user}\x1fbad\x1f1\x1f"
            "0:04\x1fNone\x1f\x1f2026-12-17T12:42:00\x1f\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(
        inspect_request("jobs", {"scheduler_id": "42"})
    )
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"


def test_heterogeneous_plus_job_id_rows_fail_closed_for_protected_id(
    scheduler,
):
    module = _load_helper_module()
    # Malformed heterogeneous squeue row for the protected id must fail closed
    # through the line-mention check instead of being skipped as unrelated.
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "42+0\x1fPENDING\x1fgpu-debug\x1fjob-y\x1f{user}\x1fbad\x1f1\x1f"
            "0:04\x1fNone\x1f\x1f2026-12-17T12:42:00\x1f\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(
        inspect_request("jobs", {"scheduler_id": "42"})
    )
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"

    # A well-formed heterogeneous target row is rejected by the row filter
    # instead of being silently dropped from the result set.
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "42+0\x1fRUNNING\x1fgpu-debug\x1fjob-y\x1f{user}\x1f4\x1f1\x1f"
            "0:04\x1fNone\x1fnode1\x1f2026-12-17T12:42:00\x1f\n"
        ).format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(
        inspect_request("jobs", {"scheduler_id": "42"})
    )
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"

    # Accounting treats a protected-id heterogeneous row as managed and fails
    # closed rather than skipping it.
    sacct_row = (
        "12345+0|COMPLETED|gpu-long|proj|{user}|00:10:00|0:0|"
        "2026-12-17T12:00:00|2026-12-17T12:10:00|"
        "2026-12-17T11:59:00|unrelated-name|tok-abc123|testcluster|"
        "node1|0||"
    ).format(user=USER)
    scheduler.set_behavior("sacct", stdout=sacct_row + "\n", exit_code=0)
    _proc, result = scheduler.call(
        inspect_request(
            "accounting",
            {"managed_job_id": "job-1", "scheduler_id": "12345"},
        )
    )
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    with pytest.raises(module.ParserError):
        module.parse_sacct_rows(
            sacct_row,
            managed_job_id="job-1",
            protected_scheduler_id="12345",
        )

    # Binding recovery reports parser_error when a skipped malformed row uses
    # the '+' heterogeneous component for the known target id.
    scheduler.set_behavior(
        "squeue",
        stdout="42+0\x1fPENDING\x1fgpu-debug\x1fjob-x\x1f{user}\x1fEXTRA\n"
        .format(user=USER),
        exit_code=0,
    )
    _proc, result = scheduler.call(
        lifecycle_request(
            "OBSERVE",
            managed_job_id="job-1",
            scheduler_id="42",
            partition="gpu-debug",
        )
    )
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    assert result["records"] == []


def test_slm1_binding_skips_unrelated_bad_row_but_protects_managed_row(
    scheduler,
):
    good_binding = BINDING_SQUEUE_LINE.format(user=USER)
    scheduler.set_behavior(
        "squeue",
        stdout="broken-row\n" + good_binding + "\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "ok", result
    assert result["records"][0]["scheduler_id"] == "55555"

    # A malformed row that carries the managed name/token/id must fail closed
    # even when a valid unrelated managed row is present.
    bad_managed = (
        "55555\x1fPENDING\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1fEXTRA\n"
    ).format(user=USER)
    scheduler.set_behavior(
        "squeue", stdout=good_binding + "\n" + bad_managed, exit_code=0
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "parser_error"
    assert result["records"] == []


def test_slm2_node_state_suffixes_gres_parentheses_and_projection_parity(
    scheduler,
):
    module = _load_helper_module()
    raw, gpus, total = module.parse_gres("gpu:a100:4(S:0,2),gpu:2")
    assert raw == "gpu:a100:4(S:0,2),gpu:2"
    assert gpus == [{"type": "a100", "count": 4}, {"type": None, "count": 2}]
    assert total == 6
    assert module.parse_gres("gpu:a100:4(S:0,2)") == (
        "gpu:a100:4(S:0,2)",
        [{"type": "a100", "count": 4}],
        4,
    )
    assert module.parse_features("gpu,nvlink(foo,bar)") == [
        "gpu",
        "nvlink(foo,bar)",
    ]
    for raw_state, state, flag, expect_unavailable in (
        ("idle*", "idle", "not_responding", True),
        ("idle~", "idle", "powered_off", True),
        ("idle#", "idle", "powering_up", True),
        ("idle!", "idle", "pending_power_down", True),
        ("idle%", "idle", "powering_down", True),
        ("idle$", "idle", "maintenance", True),
        ("idle@", "idle", "pending_reboot", True),
        ("idle^", "idle", "reboot_issued", True),
        ("mixed-", "mixed", "planned", False),
        ("mixed?", "mixed", "degraded", False),
        ("down?", "down", "degraded", True),
        ("allocated+", "allocated", "completing", False),
        ("ALLOC+", "allocated", "completing", False),
        ("mixed+drain", "mixed", "drain", True),
    ):
        parsed_state, flags, unavailable = module.normalize_node_state(
            raw_state
        )
        assert parsed_state == state
        assert flag in flags
        assert unavailable is expect_unavailable
    for raw_state, state in (
        ("PLANNED", "planned"),
        ("PLND", "planned"),
        ("DEGRADED", "degraded"),
        ("DEG", "degraded"),
    ):
        parsed_state, flags, unavailable = module.normalize_node_state(
            raw_state
        )
        assert parsed_state == state
        assert flags == []
        assert unavailable is False
    for malformed in (
        "ALLOCATED++",
        "+",
        "++",
        "+allocated",
        "",
        "   ",
    ):
        with pytest.raises(module.ParserError):
            module.normalize_node_state(malformed)

    sinfo = (
        "n1|gpu|up|01:00:00|1|idle%|96|256000|gpu:a100:4(S:0,2)|gpu\n"
        "n2|gpu|up|01:00:00|1|mixed@|96|256000|gpu:a100:4(S:0,2)|gpu\n"
        "n3|gpu|up|01:00:00|1|mixed-|96|256000|gpu:a100:4(S:0,2)|gpu\n"
        "n4|gpu|up|01:00:00|1|down*|96|256000|(null)|gpu\n"
        "n5|gpu|up|01:00:00|1|ALLOCATED+|96|256000|(null)|gpu\n"
    )
    scheduler.set_behavior("sinfo", stdout=sinfo, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request("partitions", {"partition": "gpu"})
    )
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sinfo-delimited-v2"
    by_node = {row["node"]: row for row in result["records"]}
    assert by_node["n1"]["state_flags"] == ["powering_down"]
    assert by_node["n1"]["unavailable"] is True
    assert by_node["n2"]["state_flags"] == ["pending_reboot"]
    assert by_node["n2"]["unavailable"] is True
    assert by_node["n3"]["state_flags"] == ["planned"]
    assert by_node["n3"]["unavailable"] is False
    assert by_node["n4"]["state_flags"] == ["not_responding"]
    assert by_node["n4"]["unavailable"] is True
    assert by_node["n5"]["state"] == "allocated"
    assert by_node["n5"]["state_flags"] == ["completing"]
    assert by_node["n5"]["unavailable"] is False
    assert by_node["n1"]["partition_node_count"] == 5
    assert by_node["n1"]["gpus"] == [{"type": "a100", "count": 4}]
    assert by_node["n1"]["gres"] == "gpu:a100:4(S:0,2)"

    from compute_mcp.slurm_inspect import _validate_partition_records

    projected = _validate_partition_records(result["records"])
    assert [row.node for row in projected] == ["n1", "n2", "n3", "n4", "n5"]
    assert projected[0].state_flags == ("powering_down",)
    assert projected[2].unavailable is False
    assert projected[3].state_flags == ("not_responding",)


def test_sinfo_allocated_plus_row_isolation_and_partition_node_counts(
    scheduler,
):
    module = _load_helper_module()
    stdout = (
        "n1|gpu|up|01:00:00|1|ALLOCATED+|96|256000||gpu\n"
        "bad-row\n"
        "n2|gpu|up|01:00:00|1|ALLOC+|96|256000||gpu\n"
        "n3|cpu|up|01:00:00|1|idle|64|128000||\n"
    )
    rows = module.parse_sinfo_rows(stdout)
    by_node = {row["node"]: row for row in rows}
    assert by_node["n1"]["state"] == "allocated"
    assert by_node["n1"]["state_flags"] == ["completing"]
    assert by_node["n1"]["unavailable"] is False
    assert by_node["n1"]["partition_node_count"] == 2
    assert by_node["n2"]["state_flags"] == ["completing"]
    assert by_node["n2"]["partition_node_count"] == 2
    assert by_node["n3"]["partition_node_count"] == 1

    scheduler.set_behavior("sinfo", stdout=stdout, exit_code=0)
    _proc, result = scheduler.call(inspect_request("discover_partitions"))
    assert result["status"] == "ok", result
    assert result["warnings"] == ["skipped_malformed_sinfo_row_2"]
    by_node = {row["node"]: row for row in result["records"]}
    assert by_node["n1"]["state"] == "allocated"
    assert by_node["n1"]["state_flags"] == ["completing"]
    assert by_node["n1"]["partition_node_count"] == 2
    assert by_node["n2"]["partition_node_count"] == 2
    assert by_node["n3"]["partition_node_count"] == 1

    warnings = []
    with pytest.raises(module.ParserError):
        module.parse_sinfo_rows("bad\nworse\n", warnings=warnings)
    assert warnings == [
        "skipped_malformed_sinfo_row_1",
        "skipped_malformed_sinfo_row_2",
    ]
    valid = "n1|gpu|up|01:00:00|1|idle|96|256000||\n"
    with pytest.raises(module.ParserError):
        module.parse_sinfo_rows(
            valid + "n1|gpu|up|01:00:00|1|mixed|96|256000||\n"
        )


NODES_OUTPUT = (
    "gpu-node1|gpu-long*|up|idle|None|96|256000|gpu:a100:4|gpu,volta\n"
    "gpu-node2|gpu-long|up|mixed+drain|(Incorrect node config)|96|256000|(null)|\n"
    "gpu-node3|gpu-long|up|down*|n/a|96|256000||\n"
)


def test_inspect_nodes_uses_scoped_fixed_sinfo_and_projects_reason(scheduler):
    scheduler.set_behavior("sinfo", stdout=NODES_OUTPUT)
    _proc, result = scheduler.call(
        inspect_request("nodes", {"partition": "gpu-long", "queue": "short"})
    )
    assert result["status"] == "ok", result
    assert result["code"] == "ok"
    assert result["remote_cost"] == 1
    assert result["parser_version"] == "nodes-delimited-v1"
    assert result.get("warnings", []) == []
    rows = result["records"]
    assert [row["node"] for row in rows] == [
        "gpu-node1",
        "gpu-node2",
        "gpu-node3",
    ]
    assert set(rows[0]) == {
        "partition",
        "node",
        "state",
        "state_flags",
        "unavailable",
        "reason",
        "cpus",
        "memory_mib",
        "gres",
        "gpus",
        "gpu_count",
        "features",
        "partition_state",
        "partition_unavailable",
    }
    assert rows[0]["partition"] == "gpu-long"
    assert rows[0]["state"] == "idle"
    assert rows[0]["reason"] is None
    assert rows[0]["cpus"] == 96
    assert rows[0]["memory_mib"] == 256000
    assert rows[0]["gpu_count"] == 4
    assert rows[0]["gpus"] == [{"type": "a100", "count": 4}]
    assert rows[0]["features"] == ["gpu", "volta"]
    assert rows[1]["state"] == "mixed"
    assert "drain" in rows[1]["state_flags"]
    assert rows[1]["unavailable"] is True
    assert rows[1]["reason"] == "Incorrect node config"
    assert rows[1]["gres"] == ""
    assert rows[2]["state"] == "down"
    assert "not_responding" in rows[2]["state_flags"]
    assert rows[2]["reason"] is None
    invocation = scheduler.invocations("sinfo")[-1]
    assert invocation["argv"] == [
        "-h",
        "-N",
        "-p",
        "gpu-long",
        "-o",
        "%N|%P|%a|%T|%E|%c|%m|%G|%f",
    ]
    assert "-a" not in invocation["argv"]

    # Helper-side queue scope requires the resolved physical partition.
    _proc, result = scheduler.call(inspect_request("nodes", {}))
    assert result["status"] == "rejected", result
    assert result["code"] == "missing_required_filter"


def test_inspect_nodes_fails_closed_on_malformed_and_wrong_field_count(
    scheduler,
):
    valid = "n1|gpu-long|up|idle|None|96|256000||gpu\n"
    cases = (
        valid + "broken-row\n",
        valid + "n2|gpu-long|up|idle|Bad|pipe|reason|96|256000||gpu\n",
        valid + "n2|gpu-long|up|idle|too|few|fields\n",
        valid + "n2|gpu-long|up|idle|control\x07reason|96|256000||gpu\n",
        valid + "n1|gpu-long|up|mixed|None|96|256000||gpu\n",
        valid + valid,
        valid + "n2|gpu-long|up|idle|tab\treason|96|256000||gpu\n",
        valid + "n2|gpu-long|up|idle|bidi\u202ereason|96|256000||gpu\n",
    )
    for stdout in cases:
        scheduler.set_behavior("sinfo", stdout=stdout)
        _proc, result = scheduler.call(
            inspect_request("nodes", {"partition": "gpu-long"})
        )
        assert result["status"] == "inconclusive", (stdout, result)
        assert result["code"] == "parser_error"
        assert result["records"] == []
        assert not result.get("warnings")


def test_inspect_nodes_reason_rule_null_normalization_and_bounds():
    module = _load_helper_module()
    for token in ("", "  ", "none", "None", "(null)", "n/a", " N/A "):
        assert module._normalize_reason(token) is None
        row = module.parse_nodes_rows(
            "n1|gpu|up|idle|%s|8|1000||\n" % token
        )[0]
        assert row["reason"] is None
    for token in ("Resources", "(Incorrect node config)"):
        row = module.parse_nodes_rows(
            "n1|gpu|up|idle|%s|8|1000||\n" % token
        )[0]
        assert row["reason"] == token.strip("()")
    accepted = module.parse_nodes_rows(
        "n1|gpu|up|idle|%s|8|1000||\n" % ("R" * 128)
    )[0]
    assert accepted["reason"] == "R" * 128
    bad_reasons = [
        "R" * 129,
        "bad;reason",
        "bad|reason",
        "bad\treason",
        "bad\nreason",
        "bad\x00reason",
        "bad\x85reason",
        "bad\u009breason",
        "bad\u202ereason",
        "bad\u200breason",
        "bad\u2028reason",
        "bad\u2029reason",
    ]
    for reason in bad_reasons:
        with pytest.raises(module.ParserError):
            module.parse_nodes_rows(
                "n1|gpu|up|idle|%s|8|1000||\n" % reason
            )
        with pytest.raises(module.ParserError):
            module._normalize_reason(reason)


def test_inspect_own_associations_normalizes_blank_unlimited_max_nodes(
    scheduler,
):
    stdout = (
        "{user}|proj|gpu-long|normal,debug|normal|\n"
        "{user}|proj2|gpu-long|normal|normal|(null)\n"
        "{user}|proj3|gpu-long|normal|normal|unlimited\n"
        "{user}|proj4|gpu-long|normal|normal|0\n"
    ).format(user=USER)
    scheduler.set_behavior("sacctmgr", stdout=stdout, exit_code=0)
    _proc, result = scheduler.call(
        inspect_request("own_associations", {"partition": "gpu-long"})
    )
    assert result["status"] == "ok", result
    by_account = {row["account"]: row for row in result["records"]}
    assert set(by_account) == {"proj", "proj2", "proj3", "proj4"}
    assert by_account["proj"]["qos"] == "normal,debug"
    assert by_account["proj"]["max_nodes"] is None
    assert by_account["proj"]["max_nodes_unlimited"] is True
    for account in ("proj2", "proj3"):
        assert by_account[account]["max_nodes"] is None
        assert by_account[account]["max_nodes_unlimited"] is True
    assert by_account["proj4"]["max_nodes"] == 0
    assert by_account["proj4"]["max_nodes_unlimited"] is False


# ---------------------------------------------------------------------------
# Helper hardening regressions
# ---------------------------------------------------------------------------


def _allocation_args(argv):
    return [
        arg
        for arg in argv
        if arg.startswith("--")
        and arg[2:].split("=", 1)[0]
        not in ("job-name", "parsable")
    ]


def _submit_with_argv(scheduler, mutate, *, mutate_settings=None):
    request = submit_request()
    scheduler._managed_defaults(request)
    request["sbatch_argv"] = mutate(list(request["sbatch_argv"]))
    request["settings"]["COMPUTEMCP_SBATCH_ARGS"] = "\n".join(
        _allocation_args(request["sbatch_argv"])
    )
    if mutate_settings is not None:
        mutate_settings(request["settings"])
    return request


def test_job15_submit_reserves_sbatch_budget_inside_timeout(scheduler):
    (scheduler.root / "prepare_sleep").write_text("11", encoding="utf-8")
    scheduler.set_behavior("sbatch", stdout="12345;testcluster\n", exit_code=0)
    started = time.monotonic()
    _proc, result = scheduler.call(
        submit_request(timeout_s=12), timeout=30
    )
    elapsed = time.monotonic() - started
    assert result["status"] == "rejected", result
    assert result["code"] == "prepare_failed"
    assert result["records"][0]["status"] == "timeout"
    assert elapsed < 8.0, elapsed
    assert scheduler.invocations("sbatch") == []
    (scheduler.root / "prepare_sleep").unlink()

    # A slow-but-successful prepare still leaves the reserved sbatch share;
    # the overall helper wall clock stays within timeout_s plus kill grace.
    (scheduler.root / "prepare_sleep").write_text("1.5", encoding="utf-8")
    scheduler.set_behavior("sbatch", delay=10.5, exit_code=0)
    started = time.monotonic()
    _proc, result = scheduler.call(
        submit_request(timeout_s=12), timeout=30
    )
    elapsed = time.monotonic() - started
    assert result["status"] == "timeout", result
    assert result["code"] == "timeout"
    assert elapsed < 17.0, elapsed
    assert len(scheduler.invocations("sbatch")) == 1


def test_pol9_submit_constraints_bind_plan_allocation(scheduler):
    scheduler.set_behavior(
        "sbatch", stdout="12345;testcluster\n", exit_code=0
    )

    def request_with(constraints=None, **overrides):
        request = submit_request(**overrides)
        request["partition"] = overrides.get("partition", "gpu-long")
        request["constraints"] = dict(
            TEST_CONSTRAINTS if constraints is None else constraints
        )
        return request

    _proc, result = scheduler.call(request_with())
    assert result["status"] == "ok", result
    assert len(scheduler.invocations("sbatch")) == 1

    bad_constraints = (
        {"account": "other"},
        {"qos": "other"},
        {"partition": "other-partition"},
        {"time_minutes": 20},
        {"nodes": 2},
        {"cpus_per_node": 12},
        {"gpus_per_node": 0},
        {"mem_mib_per_node": 32000},
    )
    for mutation in bad_constraints:
        scheduler.reset_log()
        constraints = {**TEST_CONSTRAINTS, **mutation}
        request = request_with(constraints=constraints)
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (mutation, result)
        assert result["code"] == "constraint_mismatch", (mutation, result)
        assert scheduler.invocations("sbatch") == []

    # Site-default constraints use the same binding and must match the flags.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch", stdout="12346;testcluster\n", exit_code=0
    )
    site_argv = _replace_option(
        _replace_option(submit_request()["sbatch_argv"], "account", None),
        "qos",
        None,
    )
    site_constraints = {
        **TEST_CONSTRAINTS,
        "account": None,
        "qos": None,
        "use_site_account": True,
        "use_site_qos": True,
    }
    request = submit_request(
        argv=site_argv,
        use_site_account=True,
        use_site_qos=True,
        partition="gpu-long",
        constraints=site_constraints,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    scheduler.reset_log()
    mismatched_site = dict(site_constraints)
    mismatched_site["use_site_account"] = False
    mismatched_site["account"] = "proj"
    request = submit_request(
        argv=site_argv,
        use_site_account=True,
        use_site_qos=True,
        partition="gpu-long",
        constraints=mismatched_site,
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []


def test_pol9_submit_compares_partition_and_frozen_render_args(scheduler):
    partition_mismatch = submit_request(partition="other-partition")
    _proc, result = scheduler.call(partition_mismatch)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []

    missing_render = submit_request()
    scheduler._managed_defaults(missing_render)
    missing_render["settings"]["COMPUTEMCP_SBATCH_ARGS"] = ""
    _proc, result = scheduler.call(missing_render)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []

    for old, new in (
        ("--account=proj", "--account=other"),
        ("--partition=gpu-long", "--partition=other"),
        ("--qos=normal", "--qos=other"),
    ):
        scheduler.reset_log()
        request = submit_request()
        scheduler._managed_defaults(request)
        expected = request["settings"]["COMPUTEMCP_SBATCH_ARGS"]
        assert old in expected
        request["settings"]["COMPUTEMCP_SBATCH_ARGS"] = expected.replace(
            old, new
        )
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (old, result)
        assert result["code"] == "constraint_mismatch", (old, result)
        assert scheduler.invocations("sbatch") == []


def test_pol9_submit_binds_multiplying_options_and_resources(scheduler):
    scheduler.set_behavior("sbatch", stdout="12345;testcluster\n", exit_code=0)

    # ntasks-per-node multiplies cpus-per-task: 32 * 24 != 24.
    request = _submit_with_argv(
        scheduler,
        lambda argv: _replace_option(
            argv, "ntasks-per-node", "--ntasks-per-node=32"
        ),
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []

    # Compensating cpus-per-task * ntasks-per-node equals the plan CPUs.
    request = _submit_with_argv(
        scheduler,
        lambda argv: _replace_option(
            _replace_option(argv, "ntasks-per-node", "--ntasks-per-node=2"),
            "cpus-per-task",
            "--cpus-per-task=12",
        ),
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert scheduler.invocations("sbatch")

    # --exclusive must match COMPUTEMCP_EXCLUSIVE.
    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler, lambda argv: argv + ["--exclusive"]
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []

    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler,
        lambda argv: argv + ["--exclusive"],
        mutate_settings=lambda settings: settings.__setitem__(
            "COMPUTEMCP_EXCLUSIVE", "true"
        ),
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert scheduler.invocations("sbatch")

    # --mincpus raises the effective CPU request above the plan.
    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler, lambda argv: argv + ["--mincpus=64"]
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"

    # --cpus-per-gpu is multiplied by GPUs per node, not treated as CPUs/node.
    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler,
        lambda argv: _replace_option(
            argv, "cpus-per-task", "--cpus-per-gpu=12"
        ),
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler,
        lambda argv: _replace_option(
            argv, "cpus-per-task", "--cpus-per-gpu=24"
        ),
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert scheduler.invocations("sbatch")

    # --mem-per-cpu multiplies by effective CPUs per node.
    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler,
        lambda argv: _replace_option(argv, "mem", "--mem-per-cpu=2000M"),
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"

    # threads-per-core is bound to frozen render args and validated as an int.
    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler, lambda argv: argv + ["--threads-per-core=2"]
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    assert scheduler.invocations("sbatch")
    scheduler.reset_log()
    request = _submit_with_argv(
        scheduler, lambda argv: argv + ["--threads-per-core=abc"]
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"


def test_nit7_submit_requires_canonical_job_name(scheduler):
    missing = submit_request()
    scheduler._managed_defaults(missing)
    missing["sbatch_argv"] = _replace_option(
        missing["sbatch_argv"], "job-name", None
    )
    missing["settings"]["COMPUTEMCP_SBATCH_ARGS"] = "\n".join(
        _allocation_args(missing["sbatch_argv"])
    )
    _proc, result = scheduler.call(missing)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []

    wrong = _submit_with_argv(
        scheduler,
        lambda argv: _replace_option(
            argv, "job-name", "--job-name=computemcp-other"
        ),
    )
    _proc, result = scheduler.call(wrong)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []


def test_pol14_attach_detach_verify_frozen_settings_and_reject_hooks(scheduler):
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request()
    scheduler._managed_defaults(request)
    request["settings"]["COMPUTEMCP_PROVISION_ENV"] = (
        "source /etc/profile.d/modules.sh\nmodule load apptainer"
    )
    request["settings"]["COMPUTEMCP_COMPUTE_PROVISION_ENV"] = (
        "module load openmpi/4.1\nmodule load apptainer"
    )
    request["settings"]["COMPUTEMCP_CPUS_PER_NODE"] = "24"
    setup_digest = "sha256:" + hashlib.sha256(
        json.dumps(
            {
                "stage": "login",
                "hooks": request["settings"][
                    "COMPUTEMCP_PROVISION_ENV"
                ].split("\n"),
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("utf-8")
    ).hexdigest()
    request["settings"]["COMPUTEMCP_BUILD_SETUP_DIGEST"] = setup_digest
    manifest_path = (
        Path(request["settings"]["COMPUTEMCP_IMAGE_DIR"]) / "manifest.json"
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["build_setup_digest"] = setup_digest
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result
    settings = request["settings"]

    def attach(settings_obj, request_id):
        return scheduler.call(
            {
                "protocol_version": 1,
                "request_id": request_id,
                "op": "ATTACH",
                "plan_digest": PLAN_DIGEST,
                "managed_job_id": "job-1",
                "scheduler_id": "9001",
                "rounded_walltime_minutes": None,
                "settings": settings_obj,
                "settings_path": request["settings_path"],
                "timeout_s": 10,
            }
        )

    def detach(settings_obj, request_id):
        return scheduler.call(
            {
                "protocol_version": 1,
                "request_id": request_id,
                "op": "DETACH",
                "plan_digest": PLAN_DIGEST,
                "managed_job_id": "job-1",
                "scheduler_id": "9001",
                "rounded_walltime_minutes": None,
                "settings": settings_obj,
                "settings_path": request["settings_path"],
                "timeout_s": 10,
            }
        )

    _proc, result = attach(copy.deepcopy(settings), "attach-ok")
    assert result["status"] == "ok", result
    assert result["code"] == "attached"
    assert [e["ACTION"] for e in scheduler.provision_entries()] == [
        "prepare",
        "attach",
    ]

    forged = copy.deepcopy(settings)
    forged["COMPUTEMCP_PROVISION_ENV"] = "touch /tmp/forged-hook"
    _proc, result = attach(forged, "attach-forged-login-hook")
    assert result["status"] == "rejected", result
    assert result["code"] == "invalid_settings"
    assert [e["ACTION"] for e in scheduler.provision_entries()] == [
        "prepare",
        "attach",
    ]

    forged = copy.deepcopy(settings)
    forged["COMPUTEMCP_COMPUTE_PROVISION_ENV"] = "touch /tmp/forged-hook"
    _proc, result = attach(forged, "attach-forged-hook")
    assert result["status"] == "unavailable", result
    assert result["code"] == "settings_mismatch"
    assert [e["ACTION"] for e in scheduler.provision_entries()] == [
        "prepare",
        "attach",
    ]

    forged = copy.deepcopy(settings)
    forged["COMPUTEMCP_CPUS_PER_NODE"] = "8"
    _proc, result = attach(forged, "attach-forged-field")
    assert result["status"] == "unavailable", result
    assert result["code"] == "settings_mismatch"

    _proc, result = detach(copy.deepcopy(settings), "detach-ok")
    assert result["status"] == "ok", result
    assert result["code"] == "detached"
    assert [e["ACTION"] for e in scheduler.provision_entries()] == [
        "prepare",
        "attach",
        "detach",
    ]

    forged = copy.deepcopy(settings)
    forged["COMPUTEMCP_COMPUTE_PROVISION_ENV"] = "touch /tmp/forged-compute"
    _proc, result = detach(forged, "detach-forged-hook")
    assert result["status"] == "unavailable", result
    assert result["code"] == "settings_mismatch"
    assert [e["ACTION"] for e in scheduler.provision_entries()] == [
        "prepare",
        "attach",
        "detach",
    ]

    # Tampering with the on-disk frozen file is also rejected on DETACH.
    settings_file = Path(request["settings_path"])
    original = settings_file.read_text(encoding="utf-8")
    tampered = original.replace(
        "COMPUTEMCP_PROVISION_ENV=$'source /etc/profile.d/modules.sh\\nmodule load apptainer'",
        "COMPUTEMCP_PROVISION_ENV=$'touch /tmp/tampered'",
    )
    assert tampered != original
    settings_file.write_text(tampered, encoding="utf-8")
    settings_file.chmod(0o600)
    _proc, result = detach(copy.deepcopy(settings), "detach-tampered")
    assert result["status"] == "unavailable", result
    assert result["code"] == "settings_mismatch"
    assert [e["ACTION"] for e in scheduler.provision_entries()] == [
        "prepare",
        "attach",
        "detach",
    ]


def test_frozen_settings_require_protected_keys(scheduler):
    scheduler.set_behavior("sbatch", stdout="9001;site\n", exit_code=0)
    request = submit_request()
    scheduler._managed_defaults(request)
    _proc, result = scheduler.call(request)
    assert result["status"] == "ok", result

    settings_path = Path(request["settings_path"])
    lines = settings_path.read_text(encoding="utf-8").splitlines(
        keepends=True
    )
    filtered = [
        line
        for line in lines
        if not line.startswith("export COMPUTEMCP_ROOT_MODE=")
    ]
    assert len(filtered) == len(lines) - 1
    settings_path.write_text("".join(filtered), encoding="utf-8")
    settings_path.chmod(0o600)

    _proc, result = scheduler.call(
        {
            "protocol_version": 1,
            "request_id": "attach-missing-root-mode",
            "op": "ATTACH",
            "plan_digest": PLAN_DIGEST,
            "managed_job_id": "job-1",
            "scheduler_id": "9001",
            "rounded_walltime_minutes": None,
            "settings": copy.deepcopy(request["settings"]),
            "settings_path": request["settings_path"],
            "timeout_s": 10,
        }
    )
    assert result["status"] == "unavailable", result
    assert result["code"] == "settings_mismatch"
    assert [e["ACTION"] for e in scheduler.provision_entries()] == [
        "prepare"
    ]


def test_submit_requires_max_nodes(scheduler):
    request = submit_request()
    scheduler._managed_defaults(request)
    del request["settings"]["COMPUTEMCP_MAX_NODES"]
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "constraint_mismatch"
    assert scheduler.invocations("sbatch") == []


def test_ensure_state_dir_rejects_unsafe_paths_before_mutation(
    tmp_path, monkeypatch
):
    module = _load_helper_module()

    target = tmp_path / "state-target"
    target.mkdir()
    target.chmod(0o755)
    link = tmp_path / "state-link"
    link.symlink_to(target, target_is_directory=True)
    with pytest.raises(module.RequestRejected) as exc:
        module._ensure_state_dir(str(link))
    assert exc.value.code == "state_dir_invalid"
    assert stat.S_IMODE(target.stat().st_mode) == 0o755
    assert link.is_symlink()

    regular = tmp_path / "state-file"
    regular.write_text("not a directory", encoding="utf-8")
    regular.chmod(0o644)
    with pytest.raises(module.RequestRejected) as exc:
        module._ensure_state_dir(str(regular))
    assert exc.value.code == "state_dir_invalid"
    assert stat.S_IMODE(regular.stat().st_mode) == 0o644

    foreign = tmp_path / "state-foreign"
    foreign.mkdir()
    foreign.chmod(0o755)
    original_lstat = module.os.lstat
    original_makedirs = module.os.makedirs
    original_chmod = module.os.chmod
    mutations = []

    class FakeStat:
        st_mode = stat.S_IFDIR | 0o755
        st_uid = os.getuid() + 12345

    def fake_lstat(path, *args, **kwargs):
        if str(path) == str(foreign):
            return FakeStat()
        return original_lstat(path, *args, **kwargs)

    def fake_makedirs(path, *args, **kwargs):
        mutations.append(("makedirs", str(path)))
        return original_makedirs(path, *args, **kwargs)

    def fake_chmod(path, *args, **kwargs):
        mutations.append(("chmod", str(path)))
        return original_chmod(path, *args, **kwargs)

    monkeypatch.setattr(module.os, "lstat", fake_lstat)
    monkeypatch.setattr(module.os, "makedirs", fake_makedirs)
    monkeypatch.setattr(module.os, "chmod", fake_chmod)
    with pytest.raises(module.RequestRejected) as exc:
        module._ensure_state_dir(str(foreign))
    assert exc.value.code == "state_dir_invalid"
    assert mutations == []
    assert stat.S_IMODE(foreign.stat().st_mode) == 0o755


@pytest.mark.parametrize("umask", [0o002, 0o007, 0o022])
def test_ensure_state_dir_creates_private_parents_under_any_umask(
    tmp_path, umask
):
    module = _load_helper_module()
    system_dir = tmp_path / "storage" / "system"
    system_dir.mkdir(parents=True)
    system_dir.chmod(0o755)
    state_dir = system_dir / "state" / "jobs" / "job-1"
    settings_path = state_dir / "srun-test.settings"

    old_umask = os.umask(umask)
    try:
        result = module._ensure_state_dir(str(state_dir))
    finally:
        os.umask(old_umask)

    assert result == str(state_dir)
    for directory in (
        system_dir / "state",
        system_dir / "state" / "jobs",
        state_dir,
    ):
        assert stat.S_IMODE(directory.stat().st_mode) == 0o700
    assert stat.S_IMODE(system_dir.stat().st_mode) == 0o755
    assert (
        module._validate_log_state_dir(str(settings_path), "job-1")
        == str(state_dir)
    )


def test_slm11_tools_dir_owner_and_write_bits_fail_closed(
    scheduler, tmp_path, monkeypatch
):
    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT, exit_code=0)
    for mode in (0o775, 0o777):
        insecure = tmp_path / ("tools-%o" % mode)
        insecure.mkdir()
        insecure.chmod(mode)
        _proc, result = scheduler.call(
            inspect_request("partitions", {"partition": "gpu-long"}),
            env_extra={"COMPUTEMCP_SLURM_TOOLS_DIR": str(insecure)},
        )
        assert result["status"] == "unavailable", (mode, result)
        assert result["code"] == "tool_path_invalid", (mode, result)
        assert scheduler.invocations("sinfo") == []

    module = _load_helper_module()
    tools = tmp_path / "foreign-tools"
    tools.mkdir()
    original_lstat = module.os.lstat

    class FakeStat:
        st_mode = stat.S_IFDIR | 0o700
        st_uid = os.getuid() + 12345

    def fake_lstat(path, *args, **kwargs):
        if str(path) == str(tools):
            return FakeStat()
        return original_lstat(path, *args, **kwargs)

    monkeypatch.setattr(module.os, "lstat", fake_lstat)
    monkeypatch.setenv(module.TOOLS_DIR_ENV, str(tools))
    with pytest.raises(module.ToolPathError):
        module._configured_tools_dir()


def test_slm11_site_path_dirs_owner_and_write_bits_fail_closed(
    scheduler, tmp_path, monkeypatch
):
    scheduler.set_behavior("sinfo", stdout=SINFO_OUTPUT, exit_code=0)
    for mode in (0o775, 0o777):
        insecure = tmp_path / ("site-%o" % mode)
        insecure.mkdir()
        insecure.chmod(mode)
        _proc, result = scheduler.call(
            inspect_request("partitions", {"partition": "gpu-long"}),
            env_extra={"COMPUTEMCP_SLURM_PATH": str(insecure)},
        )
        assert result["status"] == "unavailable", (mode, result)
        assert result["code"] == "tool_path_invalid", (mode, result)
        assert scheduler.invocations("sinfo") == []

    missing = tmp_path / "missing-site"
    _proc, result = scheduler.call(
        inspect_request("partitions", {"partition": "gpu-long"}),
        env_extra={"COMPUTEMCP_SLURM_PATH": str(missing)},
    )
    assert result["status"] == "unavailable", result
    assert result["code"] == "tool_path_invalid", result
    assert scheduler.invocations("sinfo") == []

    module = _load_helper_module()
    site = tmp_path / "foreign-site"
    site.mkdir()
    original_lstat = module.os.lstat

    class FakeStat:
        st_mode = stat.S_IFDIR | 0o755
        st_uid = os.getuid() + 12345

    def fake_lstat(path, *args, **kwargs):
        if str(path) == str(site):
            return FakeStat()
        return original_lstat(path, *args, **kwargs)

    monkeypatch.setattr(module.os, "lstat", fake_lstat)
    monkeypatch.setenv(module.HELPER_PATH_ENV, str(site))
    with pytest.raises(module.ToolPathError):
        module._configured_site_path_dirs()


def test_ins11_sanitizer_rejects_c1_bidi_and_zero_width(scheduler):
    module = _load_helper_module()
    for bad in (
        "job\u009bname",
        "job\u202ename",
        "zero\u200bwidth",
        "zero\u200djoiner",
        "bom\ufeffname",
        "bidi\u2066isolate",
    ):
        with pytest.raises(module.ParserError):
            module._sanitize_text_field(bad, "job name")


def test_script_filter_rejects_pbs_and_bsub_directives(scheduler):
    module = _load_helper_module()
    for script in (
        b"#!/bin/bash\n#PBS -l nodes=1\n",
        b"#!/bin/bash\n#pbs -N name\n",
        b"#!/bin/bash\n  #BSUB -n 2\n",
        b"#!/bin/bash\n\t#bsub -q queue\n",
        b"#!/bin/bash\n #SBATCH --wrap=x\n",
    ):
        with pytest.raises(module.RequestRejected) as excinfo:
            module._decode_base64_script(base64.b64encode(script).decode())
        assert excinfo.value.code == "prohibited_script_directive"

    request = make_test_only_request(
        script=b"#!/bin/bash\n#PBS -l select=1\n"
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "prohibited_script_directive"
    assert scheduler.invocations("sbatch") == []


def test_slm12_submit_rejects_conflicting_sbatch_cluster_ack(scheduler):
    scheduler.set_behavior(
        "sbatch", stdout="12345;foreigncluster\n", exit_code=0
    )
    request = submit_request(cluster="testcluster")
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "cluster_mismatch"
    assert len(scheduler.invocations("sbatch")) == 1
    # The parsed allocation identity is preserved for gateway reconciliation
    # and a fixed cluster-scoped scancel is attempted; cancellation is not
    # treated as terminal proof, so the reservation stays charged/uncertain.
    assert len(result["records"]) == 1
    rec = result["records"][0]
    assert rec["scheduler_id"] == "12345"
    assert rec["cluster"] == "foreigncluster"
    assert rec["expected_cluster"] == "testcluster"
    assert rec["managed_job_id"] == "job-1"
    assert rec["plan_digest"] == PLAN_DIGEST
    assert rec["settings_path"] == request["settings_path"]
    assert rec["settings_digest"].startswith("sha256:")
    assert rec["charged"] is True
    assert rec["uncertain"] is True
    assert rec["cancel_attempted"] is True
    assert rec["cancel_requested"] is True
    assert rec["cancel_status"] == "ok"
    assert rec["cancel_code"] == "cancel_requested"
    assert rec["cancel_unproven"] is True
    scancel = scheduler.invocations("scancel")
    assert len(scancel) == 1
    assert scancel[0]["argv"] == ["--clusters=foreigncluster", "12345"]
    assert not (
        Path(request["settings"]["COMPUTEMCP_STATE_DIR"]) / "jobid"
    ).exists()
    assert not (
        Path(request["settings"]["COMPUTEMCP_STATE_DIR"]) / "cluster"
    ).exists()

    # If the best-effort cancel fails, the result stays inconclusive with the
    # parsed identity and explicit unproven-cancel evidence for the gateway.
    scheduler.reset_log()
    scheduler.set_behavior(
        "sbatch", stdout="12345;foreigncluster\n", exit_code=0
    )
    scheduler.set_behavior(
        "scancel", stdout="", stderr="scancel: error: denied\n", exit_code=1
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "cluster_mismatch"
    rec = result["records"][0]
    assert rec["scheduler_id"] == "12345"
    assert rec["cluster"] == "foreigncluster"
    assert rec["cancel_attempted"] is True
    assert rec["cancel_requested"] is False
    assert rec["cancel_status"] == "rejected"
    assert rec["cancel_code"] == "cancel_rejected"
    assert rec["cancel_unproven"] is True
    assert rec["charged"] is True

    scheduler.reset_log()
    scheduler.set_behavior("sbatch", stdout="12345;testcluster\n", exit_code=0)
    _proc, result = scheduler.call(submit_request(cluster="testcluster"))
    assert result["status"] == "ok", result
    assert result["records"][0]["cluster"] == "testcluster"


def test_slm6_duplicate_allocation_options_rejected(scheduler):
    module = _load_helper_module()
    assert module.REPEATABLE_SBATCH_OPTIONS == frozenset()
    with pytest.raises(module.RequestRejected) as excinfo:
        module.parse_sbatch_options(
            ["--constraint=a", "--constraint=b"],
            module.SUBMIT_SBATCH_OPTIONS,
            mode="submit",
        )
    assert excinfo.value.code == "duplicate_option"

    request = submit_request()
    scheduler._managed_defaults(request)
    request["sbatch_argv"].append("--constraint=gpu")
    request["sbatch_argv"].append("--constraint=debug")
    _proc, result = scheduler.call(request)
    assert result["status"] == "rejected", result
    assert result["code"] == "duplicate_option"
    assert scheduler.invocations("sbatch") == []


def test_pol8_helper_rejects_forbidden_srun_settings(scheduler):
    for directive in (
        "--chdir=/tmp",
        "--export-file=/tmp/env",
        "--uid=0",
        "--gid=0",
        "--container=evil",
        "--bb=/tmp",
        "--clusters=other",
        "--begin=now",
        "--wrap=evil",
        "--unlisted=1",
        "-n2",
    ):
        scheduler.reset_log()
        request = submit_request()
        scheduler._managed_defaults(request)
        request["settings"]["COMPUTEMCP_SRUN_ARGS"] = directive
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (directive, result)
        assert result["code"] == "forbidden_option", (directive, result)
        assert scheduler.invocations("sbatch") == []


def test_slm11_site_path_rejects_symlinks_and_unsafe_ancestors(
    tmp_path, monkeypatch
):
    module = _load_helper_module()
    real_site = tmp_path / "real-site"
    real_site.mkdir()
    # Normal temp dirs under /tmp (root-owned sticky ancestor) are allowed.
    monkeypatch.setenv(module.HELPER_PATH_ENV, str(real_site))
    assert module._configured_site_path_dirs() == [str(real_site)]
    # Final component symlink is rejected.
    link_site = tmp_path / "link-site"
    link_site.symlink_to(real_site, target_is_directory=True)
    monkeypatch.setenv(module.HELPER_PATH_ENV, str(link_site))
    with pytest.raises(module.ToolPathError, match="symlink"):
        module._configured_site_path_dirs()
    # Symlinked ancestor is rejected.
    ancestor = tmp_path / "real-parent"
    ancestor.mkdir()
    child = ancestor / "site"
    child.mkdir()
    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(ancestor, target_is_directory=True)
    monkeypatch.setenv(module.HELPER_PATH_ENV, str(link_parent / "site"))
    with pytest.raises(module.ToolPathError, match="symlink"):
        module._configured_site_path_dirs()
    # World-writable, non-sticky ancestor is rejected even if owned by us.
    unsafe_parent = tmp_path / "unsafe-parent"
    unsafe_parent.mkdir()
    unsafe_parent.chmod(0o777)
    safe_child = unsafe_parent / "site"
    safe_child.mkdir()
    safe_child.chmod(0o755)
    try:
        monkeypatch.setenv(module.HELPER_PATH_ENV, str(safe_child))
        with pytest.raises(module.ToolPathError, match="writable"):
            module._configured_site_path_dirs()
    finally:
        unsafe_parent.chmod(0o700)
    # Foreign-owned ancestor is rejected.
    foreign_parent = tmp_path / "foreign-parent"
    foreign_parent.mkdir()
    foreign_child = foreign_parent / "site"
    foreign_child.mkdir()
    real_lstat = module.os.lstat

    class FakeStat:
        st_mode = stat.S_IFDIR | 0o755
        st_uid = os.getuid() + 12345

    def fake_lstat(path, *args, **kwargs):
        if str(path) == str(foreign_parent):
            return FakeStat()
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(module.os, "lstat", fake_lstat)
    monkeypatch.setenv(module.HELPER_PATH_ENV, str(foreign_child))
    with pytest.raises(module.ToolPathError, match="owned"):
        module._configured_site_path_dirs()


def test_job_name_token_format_length_and_gateway_helper_parity():
    import re as _re

    from compute_mcp import jobs as _jobs
    from compute_mcp import slurm_policy as _policy

    module = _load_helper_module()
    assert module.SQUEUE_BINDING_PARSER == "squeue-binding-v4"
    assert module.SACCT_BINDING_PARSER == "sacct-binding-v4"
    assert module.PARSER_VERSION == "computemcp-slurm-ops-parser-v8"
    assert module.RENDERER_REVISION == "computemcp-slurm-renderer-v3"
    assert module.SQUEUE_BINDING_FORMAT == "%i\x1f%T\x1f%P\x1f%j\x1f%u"
    assert module.SACCT_BINDING_FORMAT == (
        "JobID,State,Partition,Account,User,JobName,Cluster,Submit,Start,End"
    )
    for job_id in ("job-1", "job-" + "a" * 32, _jobs.new_job_id()):
        token = _jobs.job_name_token(job_id)
        name = _jobs.managed_job_name(job_id)
        assert _re.fullmatch(r"[0-9a-f]{20}", token)
        assert len(name) == 31
        assert _re.fullmatch(r"computemcp-[0-9a-f]{20}", name)
        assert token == _jobs.job_name_token(job_id)
        assert token == _policy.job_name_token(job_id)
        assert token == module.job_name_token(job_id)
        assert name == _policy.managed_job_name(job_id)
        assert name == module._binding_expected_job_name(job_id)
    assert _jobs.job_name_token("job-1") != _jobs.job_name_token("job-2")


def test_data_probe_directory_requires_read_and_search_permission(tmp_path):
    helper = _load_helper_module()

    def probe(path):
        result = helper.run_request(
            json.dumps(
                {
                    "protocol_version": 1,
                    "request_id": "probe-perms",
                    "op": "DATA_PROBE",
                    "target_path": str(path),
                }
            ).encode("utf-8")
        )
        assert result["status"] == "ok", result
        return result["records"][0]

    searchable = tmp_path / "searchable"
    searchable.mkdir()
    searchable.chmod(0o755)
    try:
        record = probe(searchable)
        assert record["is_directory"] is True
        assert record["readable"] is True
        assert record["mode"] == "0755"

        for mode in (0o444, 0o644):
            searchable.chmod(mode)
            record = probe(searchable)
            assert record["is_directory"] is True
            assert record["readable"] is False, (oct(mode), record)
            assert record["mode"] == format(mode, "04o")
    finally:
        searchable.chmod(0o755)

    regular = tmp_path / "regular.txt"
    regular.write_text("data", encoding="utf-8")
    regular.chmod(0o644)
    record = probe(regular)
    assert record["is_directory"] is False
    assert record["readable"] is True
    assert record["code"] == "data_source_not_directory"

    link = tmp_path / "link"
    link.symlink_to(searchable, target_is_directory=True)
    record = probe(link)
    assert record["is_directory"] is True
    assert record["is_symlink"] is True
    assert record["readable"] is True
    assert record["canonical_path"] == str(searchable)

    missing = tmp_path / "missing"
    record = probe(missing)
    assert record["exists"] is False
    assert record["code"] == "data_source_missing"


def _run_data_helper(module, request):
    return module.run_request(json.dumps(request).encode("utf-8"))


def _data_create_source_request(target_path, expected_parent, request_id="create-1"):
    return {
        "protocol_version": 1,
        "request_id": request_id,
        "op": "DATA_CREATE_SOURCE",
        "target_path": str(target_path),
        "expected_parent": str(expected_parent),
    }


def test_data_probe_reports_parent_canonical_metadata(tmp_path):
    helper = _load_helper_module()

    def probe(path):
        result = _run_data_helper(
            helper,
            {
                "protocol_version": 1,
                "request_id": "probe-parent",
                "op": "DATA_PROBE",
                "target_path": str(path),
            },
        )
        assert result["status"] == "ok", result
        return result["records"][0]

    parent = tmp_path / "parent"
    parent.mkdir()
    missing = parent / "missing"
    record = probe(missing)
    assert record["exists"] is False
    assert record["code"] == "data_source_missing"
    assert record["parent_canonical_path"] == str(parent.resolve())
    assert record["parent_exists"] is True
    assert record["parent_is_directory"] is True
    assert record["parent_writable"] is True
    assert not missing.exists()

    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(parent, target_is_directory=True)
    record = probe(link_parent / "missing")
    assert record["parent_canonical_path"] == str(parent.resolve())
    assert record["parent_exists"] is True
    assert record["parent_is_directory"] is True
    assert not (parent / "missing").exists()

    missing_parent = tmp_path / "missing-parent"
    record = probe(missing_parent / "child")
    assert record["code"] == "data_source_missing"
    assert record["parent_canonical_path"] is None
    assert record["parent_exists"] is False
    assert record["parent_is_directory"] is False
    assert record["parent_writable"] is False
    assert not missing_parent.exists()

    file_parent = tmp_path / "file-parent"
    file_parent.write_text("data", encoding="utf-8")
    record = probe(file_parent / "child")
    assert record["code"] == "data_source_not_directory"
    assert record["parent_canonical_path"] is None
    assert record["parent_exists"] is True
    assert record["parent_is_directory"] is False
    assert record["parent_writable"] is False


def test_data_create_source_creates_single_level_directory_and_symlink_parent(
    tmp_path,
):
    helper = _load_helper_module()
    parent = tmp_path / "source-root"
    parent.mkdir()
    target = parent / "dataset"
    result = _run_data_helper(
        helper, _data_create_source_request(target, parent)
    )
    assert result["status"] == "ok", result
    assert result["code"] == "ok"
    assert result["parser_version"] == "computemcp-data-probe-v1"
    assert result["remote_cost"] == 0
    record = result["records"][0]
    assert record["created"] is True
    assert record["code"] is None
    assert record["path"] == str(target)
    assert record["basename"] == "dataset"
    assert record["exists"] is True
    assert record["is_directory"] is True
    assert record["is_symlink"] is False
    assert record["mode"] == "0755"
    assert record["canonical_path"] == str(target.resolve())
    assert record["parent_canonical_path"] == str(parent.resolve())
    assert record["parent_exists"] is True
    assert record["parent_is_directory"] is True
    assert record["parent_writable"] is True
    assert stat.S_IMODE(target.stat().st_mode) == 0o755

    result = _run_data_helper(
        helper, _data_create_source_request(target, parent, request_id="create-2")
    )
    assert result["status"] == "ok"
    assert result["records"] == [
        {
            "path": str(target),
            "basename": "dataset",
            "created": False,
            "code": "data_source_changed",
        }
    ]
    assert stat.S_IMODE(target.stat().st_mode) == 0o755

    real_parent = tmp_path / "real-parent"
    real_parent.mkdir()
    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(real_parent, target_is_directory=True)
    linked_target = link_parent / "via-link"
    result = _run_data_helper(
        helper,
        _data_create_source_request(linked_target, real_parent, request_id="create-link"),
    )
    assert result["status"] == "ok", result
    record = result["records"][0]
    assert record["created"] is True
    assert record["code"] is None
    assert record["path"] == str(linked_target)
    assert record["basename"] == "via-link"
    assert record["parent_canonical_path"] == str(real_parent.resolve())
    assert (real_parent / "via-link").is_dir()


def test_data_create_source_refuses_existing_targets_unchanged(tmp_path):
    helper = _load_helper_module()
    parent = tmp_path / "parent"
    parent.mkdir()
    existing_dir = parent / "existing-dir"
    existing_dir.mkdir(mode=0o700)
    existing_file = parent / "existing-file"
    existing_file.write_text("data", encoding="utf-8")
    link_target = parent / "link-target"
    link_target.mkdir()
    existing_link = parent / "existing-link"
    existing_link.symlink_to(link_target, target_is_directory=True)
    dangling_link = parent / "dangling-link"
    dangling_link.symlink_to(parent / "absent")

    for index, target in enumerate(
        (existing_dir, existing_file, existing_link, dangling_link)
    ):
        result = _run_data_helper(
            helper,
            _data_create_source_request(
                target, parent, request_id=f"refuse-{index}"
            ),
        )
        assert result["status"] == "ok", result
        assert result["records"] == [
            {
                "path": str(target),
                "basename": target.name,
                "created": False,
                "code": "data_source_changed",
            }
        ]

    assert existing_dir.is_dir()
    assert list(existing_dir.iterdir()) == []
    assert existing_file.read_text(encoding="utf-8") == "data"
    assert existing_link.is_symlink()
    assert existing_link.resolve() == link_target.resolve()
    assert dangling_link.is_symlink()
    assert dangling_link.readlink() == parent / "absent"


def test_data_create_source_validates_parent_state_and_never_creates_grandparents(
    tmp_path,
):
    helper = _load_helper_module()
    parent = tmp_path / "parent"
    parent.mkdir()
    other = tmp_path / "other"
    other.mkdir()

    mismatch_target = parent / "mismatch"
    result = _run_data_helper(
        helper,
        _data_create_source_request(mismatch_target, other, request_id="mismatch"),
    )
    assert result["status"] == "ok"
    assert result["records"] == [
        {
            "path": str(mismatch_target),
            "basename": "mismatch",
            "created": False,
            "code": "data_source_changed",
        }
    ]
    assert not mismatch_target.exists()

    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(parent, target_is_directory=True)
    noncanonical = link_parent / "noncanonical"
    result = _run_data_helper(
        helper,
        _data_create_source_request(
            noncanonical, link_parent, request_id="noncanonical"
        ),
    )
    assert result["records"][0]["created"] is False
    assert result["records"][0]["code"] == "data_source_changed"
    assert not (parent / "noncanonical").exists()

    missing_parent = tmp_path / "missing-parent"
    missing_target = missing_parent / "child"
    result = _run_data_helper(
        helper,
        _data_create_source_request(
            missing_target, missing_parent, request_id="missing-parent"
        ),
    )
    assert result["status"] == "ok"
    assert result["records"] == [
        {
            "path": str(missing_target),
            "basename": "child",
            "created": False,
            "code": "data_source_missing",
        }
    ]
    assert not missing_parent.exists()

    file_parent = tmp_path / "file-parent"
    file_parent.write_text("data", encoding="utf-8")
    file_target = file_parent / "child"
    result = _run_data_helper(
        helper,
        _data_create_source_request(
            file_target, file_parent, request_id="file-parent"
        ),
    )
    assert result["status"] == "ok"
    assert result["records"] == [
        {
            "path": str(file_target),
            "basename": "child",
            "created": False,
            "code": "data_source_not_directory",
        }
    ]
    assert not file_target.exists()


def test_data_create_source_rejects_unwritable_parent(tmp_path):
    helper = _load_helper_module()
    parent = tmp_path / "readonly-parent"
    parent.mkdir()
    parent.chmod(0o555)
    try:
        if os.access(parent, os.W_OK | os.X_OK):
            pytest.skip("filesystem permissions do not deny parent writes")
        target = parent / "child"
        result = _run_data_helper(
            helper,
            _data_create_source_request(target, parent, request_id="readonly"),
        )
        assert result["status"] == "ok"
        assert result["records"] == [
            {
                "path": str(target),
                "basename": "child",
                "created": False,
                "code": "data_source_unavailable",
            }
        ]
        assert not target.exists()
    finally:
        parent.chmod(0o755)


def test_data_create_source_accepts_root_expected_parent_and_rejects_invalid_requests(
    tmp_path,
):
    helper = _load_helper_module()
    parent = tmp_path / "parent"
    parent.mkdir()
    target = parent / "child"

    root_target = f"/compute-mcp-t4-create-source-{os.getpid()}"
    if os.access("/", os.W_OK | os.X_OK):
        pytest.skip("root directory is writable in this environment")
    assert not os.path.lexists(root_target)
    root_result = _run_data_helper(
        helper,
        _data_create_source_request(root_target, "/", request_id="root-parent"),
    )
    assert root_result["status"] == "ok"
    assert root_result["records"] == [
        {
            "path": root_target,
            "basename": root_target.rsplit("/", 1)[-1],
            "created": False,
            "code": "data_source_unavailable",
        }
    ]
    assert not os.path.lexists(root_target)

    base = _data_create_source_request(target, parent, request_id="valid")
    unknown = {**base, "extra": 1}
    result = _run_data_helper(helper, unknown)
    assert result["status"] == "rejected"
    assert result["code"] == "unknown_field"

    missing = dict(base)
    missing.pop("expected_parent")
    result = _run_data_helper(helper, missing)
    assert result["status"] == "rejected"
    assert result["code"] == "missing_field"

    for bad_id in ("", "bad id", "bad/id"):
        result = _run_data_helper(helper, {**base, "request_id": bad_id})
        assert result["status"] == "rejected"
        assert result["code"] == "invalid_request_id"

    for bad_target in ("relative/path", "/", "/a/../b", "//x", "/a\x00b"):
        result = _run_data_helper(helper, {**base, "target_path": bad_target})
        assert result["status"] == "rejected", bad_target
        assert result["code"] == "invalid_target_path"

    for bad_parent in (str(parent) + "/", "", "relative/path", "/a/../b"):
        result = _run_data_helper(
            helper,
            {**base, "target_path": str(parent / "child"), "expected_parent": bad_parent},
        )
        assert result["status"] == "rejected", bad_parent
        assert result["code"] == "invalid_target_path"

    assert not target.exists()


def test_lifecycle_rejects_old_token_field_and_token_setting():
    import importlib.util as _ilu
    import json as _json

    spec = _ilu.spec_from_file_location("t8d_ops_direct", str(HELPER))
    module = _ilu.module_from_spec(spec)
    spec.loader.exec_module(module)
    # An old request carrying the removed wire field is rejected fail-closed.
    old = {
        "protocol_version": 1,
        "request_id": "old-token",
        "op": "OBSERVE",
        "plan_digest": PLAN_DIGEST,
        "managed_job_id": "job-1",
        "scheduler_id": None,
        "correlation_token": "tok-abc123",
    }
    result = module.run_request(_json.dumps(old).encode("utf-8"))
    assert result["status"] == "rejected", result
    assert result["code"] == "unknown_field", result
    # Old settings key is rejected as invalid_settings before any scheduler call.
    settings = {
        "COMPUTEMCP_SYSTEM": "rosi",
        "COMPUTEMCP_STORAGE_ROOT": "/scratch/agent",
        "COMPUTEMCP_STATE_DIR": "/scratch/agent/rosi/state/jobs/job-1",
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "agent",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_CORRELATION_TOKEN": "tok-abc123",
    }
    with pytest.raises(module.RequestRejected) as excinfo:
        module._validate_managed_settings(
            settings,
            managed_job_id="job-1",
            settings_path="/scratch/agent/rosi/state/jobs/job-1/srun-rosi.settings",
        )
    assert excinfo.value.code == "invalid_settings"


def test_known_id_terminal_squeue_forces_accounting_fallback(scheduler):
    # Squeue terminal row alone must never terminalize without accounting
    # timing; the helper queries sacct and fails closed when accounting is empty.
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "55555\x1fCOMPLETED\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f"
            f"{USER}\n"
        ),
        exit_code=0,
    )
    scheduler.set_behavior("sacct", stdout="", exit_code=0)
    request = lifecycle_request(
        "OBSERVE",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_not_found", result
    assert len(scheduler.invocations("sacct")) == 1
    assert scheduler.invocations("scancel") == []


def test_observe_binding_no_id_terminal_squeue_forces_accounting_fallback(
    scheduler,
):
    # No-ID recovery must not return a terminal squeue row as authoritative;
    # it queries fixed sacct for the same scheduler id and fails closed when
    # accounting timing is absent.
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "55555\x1fCOMPLETED\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f"
            f"{USER}\n"
        ),
        exit_code=0,
    )
    scheduler.set_behavior("sacct", stdout="", exit_code=0)
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_not_found", result
    assert result["records"] == []
    sacct_calls = scheduler.invocations("sacct")
    assert len(sacct_calls) == 1
    assert "-j" in sacct_calls[0]["argv"]
    assert "55555" in sacct_calls[0]["argv"]
    assert scheduler.invocations("sbatch") == []
    assert scheduler.invocations("scancel") == []


def test_observe_binding_no_id_terminal_squeue_uses_sacct_timing(scheduler):
    scheduler.set_behavior(
        "squeue",
        stdout=(
            "55555\x1fCOMPLETED\x1fgpu-debug\x1fcomputemcp-3f780462ba7cf120cccb\x1f"
            f"{USER}\n"
        ),
        exit_code=0,
    )
    scheduler.set_behavior(
        "sacct",
        stdout=BINDING_SACCT_LINE.format(user=USER) + "\n",
        exit_code=0,
    )
    _proc, result = scheduler.call(_observe_binding_request())
    assert result["status"] == "ok", result
    assert result["parser_version"] == "sacct-binding-v4"
    row = result["records"][0]
    assert row["source"] == "sacct"
    assert row["state"] == "COMPLETED"
    assert row["scheduler_id"] == "55555"
    assert row["job_name"] == "computemcp-3f780462ba7cf120cccb"
    assert row["submit"] == "2026-12-17T11:59:00Z"
    sacct_calls = scheduler.invocations("sacct")
    assert len(sacct_calls) == 1
    assert sacct_calls[0]["argv"] == [
        "-X",
        "-n",
        "-P",
        "-j",
        "55555",
        "-u",
        USER,
        "--format=JobID,State,Partition,Account,User,JobName,"
        "Cluster,Submit,Start,End",
        "--local",
    ]
    assert scheduler.invocations("sbatch") == []
    assert scheduler.invocations("scancel") == []


def test_strict_cancel_accounting_only_nonterminal_zero_scancel(scheduler):
    # Accounting-only RUNNING evidence must never authorize scancel.
    scheduler.set_behavior("squeue", stdout="", exit_code=0)
    scheduler.set_behavior(
        "sacct",
        stdout=(
            "55555|RUNNING|gpu-debug|proj|"
            f"{USER}|computemcp-3f780462ba7cf120cccb|testcluster|"
            "2026-12-17T11:59:00|2026-12-17T12:00:00|Unknown\n"
        ),
        exit_code=0,
    )
    request = lifecycle_request(
        "CANCEL",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    _proc, result = scheduler.call(request)
    assert result["status"] == "inconclusive", result
    assert result["code"] == "binding_not_found", result
    assert scheduler.invocations("sacct") == []
    assert scheduler.invocations("scancel") == []


# ---------------------------------------------------------------------------
# Job artifact retrieval and log paging
# ---------------------------------------------------------------------------


def _retrieval_quote(value):
    if value == "":
        return "''"
    if all(not ch.isspace() and ch not in "\\'\"" for ch in value):
        return value
    escaped = []
    for ch in value:
        if ch == "\\":
            escaped.append("\\\\")
        elif ch == "'":
            escaped.append("\\'")
        elif ch == "\n":
            escaped.append("\\n")
        elif ch == "\r":
            escaped.append("\\r")
        elif ch == "\t":
            escaped.append("\\t")
        else:
            escaped.append(ch)
    return "$'" + "".join(escaped) + "'"


def _write_frozen_settings(path, job_id, settings):
    lines = ["# computeMCP per-job settings for job %s (synthetic)" % job_id]
    for key, value in settings.items():
        lines.append(
            "export %s=%s" % (key, _retrieval_quote(str(value)))
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.chmod(path, 0o600)


def _retrieval_fixture(
    module,
    tmp_path,
    *,
    job_id="job-art1",
    workspace=True,
    settings_overrides=None,
    remove_settings_keys=(),
):
    root = tmp_path / ("retrieval-" + job_id)
    system = "rosi"
    queue = "q1"
    environment = "dev"
    client = "A"
    generation = "a" * 16
    storage = root / "storage"
    state_dir = (
        storage / system / "state" / "jobs" / job_id
    )
    state_dir.mkdir(parents=True, exist_ok=True)
    jobs_dir = state_dir.parent
    state_root = jobs_dir.parent
    for directory in (state_root, jobs_dir, state_dir):
        os.chmod(directory, 0o700)
    deployment_id = "%s/queues/%s/environments/%s" % (
        system,
        queue,
        environment,
    )
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    sandbox_dir = image_dir / "sandbox"
    writable = (
        environment_dir
        / "writable"
        / generation
        / "agents"
        / client
        / "sandbox"
    )
    home_base = (
        root
        / "homes"
        / "site"
        / "queues"
        / queue
        / "environments"
        / environment
    )
    workspace_dir = (
        root
        / "homes"
        / "site"
        / "workspaces"
        / "agents"
        / client
    )
    if workspace:
        workspace_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(workspace_dir, 0o700)
    run_payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": None,
            },
            separators=(",", ":"),
        ).encode("utf-8")
    ).decode("ascii")
    settings = {
        "COMPUTEMCP_SYSTEM": system,
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_STATE_DIR": str(state_dir),
        "COMPUTEMCP_JOB_ID": job_id,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": client,
        "COMPUTEMCP_QUEUE": queue,
        "COMPUTEMCP_ENVIRONMENT": environment,
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(sandbox_dir),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        "COMPUTEMCP_HOME_BASE": str(home_base),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": run_payload,
    }
    if workspace:
        settings["COMPUTEMCP_WORKSPACE_DIR"] = str(workspace_dir)
        settings["COMPUTEMCP_WORKSPACE_MODE"] = "rw"
        settings["COMPUTEMCP_WORKSPACE_SCOPE"] = "private"
    if settings_overrides:
        for key, value in settings_overrides.items():
            settings[key] = str(value)
    for key in remove_settings_keys:
        settings.pop(key, None)
    settings_path = state_dir / ("srun-%s.settings" % system)
    _write_frozen_settings(settings_path, job_id, settings)
    return {
        "module": module,
        "root": root,
        "job_id": job_id,
        "system": system,
        "client": client,
        "storage_root": storage,
        "state_dir": state_dir,
        "state_root": state_root,
        "jobs_dir": jobs_dir,
        "settings_path": settings_path,
        "settings": settings,
        "workspace_dir": workspace_dir,
        "home_base": home_base,
        "environment_dir": environment_dir,
        "image_dir": image_dir,
        "writable": writable,
        "deployment_id": deployment_id,
    }


def _install_retrieval_plan(
    module,
    fixture,
    native_path,
    *,
    handle="data_0123456789abcdef",
    grant_id="dgrant_0123456789abcdef",
    mount_path="/mnt/data0",
):
    mount = {
        "handle": handle,
        "grant_id": grant_id,
        "native_path": str(native_path),
        "mount_path": mount_path,
        "access": "ro",
        "resource_revision": 1,
        "grant_revision": 1,
    }
    raw = {
        "shared": False,
        "mounts": [mount],
        "handles": [handle],
        "audience": [],
    }
    digest = module._data_plan_digest(
        handles=[handle],
        mounts=[mount],
        shared=False,
        audience=[],
    )
    raw["plan_digest"] = digest
    normalized = module._validate_data_mounts(raw)
    module._write_data_plan(str(fixture["state_dir"]), normalized)
    return handle, digest


def _retrieval_request(fixture, **fields):
    request = {
        "protocol_version": 1,
        "request_id": "retrieval-1",
        "op": "OBSERVE",
        "plan_digest": PLAN_DIGEST,
        "managed_job_id": fixture["job_id"],
        "scheduler_id": "42",
        "settings_path": str(fixture["settings_path"]),
    }
    request.update(fields)
    return request


def _run_helper_request(module, request):
    return module.run_request(json.dumps(request).encode("utf-8"))


def _assert_rejected(result, code):
    assert result["status"] == "rejected", result
    assert result["code"] == code, result


def _write_result(state_dir, job_id, slurm_job_id="42", **extra):
    payload = {
        "version": 1,
        "job_id": job_id,
        "slurm_job_id": slurm_job_id,
        "exit_code": 3,
        "state": "failed",
        "finished_at": 123.5,
    }
    payload.update(extra)
    (state_dir / "result.json").write_text(
        json.dumps(payload), encoding="utf-8"
    )


def _page_log_stream(module, fixture, stream, limit):
    offset = 0
    chunks = []
    pages = 0
    last = None
    prefix = stream + "_"
    while True:
        request = _retrieval_request(
            fixture,
            include_logs=True,
            log_offset=offset,
            log_limit=limit,
        )
        result = _run_helper_request(module, request)
        assert result["status"] == "ok", result
        assert result["parser_version"] == "computemcp-slurm-logs-v1"
        record = result["records"][0]
        assert record["paging"] is True
        assert record["log_offset"] == offset
        assert record["log_limit"] == limit
        assert record["managed_job_id"] == fixture["job_id"]
        assert record["scheduler_id"] == "42"
        assert record[prefix + "offset"] == offset
        assert record[prefix + "eof"] == record[prefix + "complete"]
        chunks.append(record[stream])
        size = record[prefix + "size"]
        present = record[prefix + "present"]
        next_offset = record[prefix + "next_offset"]
        if present:
            assert isinstance(size, int) and size >= 0
            assert record[prefix + "eof"] == (next_offset >= size)
            assert record[prefix + "truncated"] == (
                next_offset < size
            )
            if offset < size:
                assert next_offset > offset
                assert (
                    next_offset - offset
                    <= limit + module.LOG_ANSI_CSI_MAX_BYTES
                )
            else:
                assert next_offset == size
        else:
            assert size is None
            assert next_offset == offset
            assert record[prefix + "eof"] is True
            assert record[prefix + "truncated"] is False
            assert record[stream] == ""
        last = record
        pages += 1
        assert pages < 1000
        if record[prefix + "complete"]:
            break
        offset = next_offset
    return "".join(chunks), last, pages


def test_job_artifacts_manifest_and_capabilities_contract():
    module = _load_helper_module()
    caps = module.capabilities_payload()
    assert caps["job_artifacts_v1"] is True
    assert caps["data_source_create_v1"] is True
    assert caps["operations"] == [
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
    assert caps["parser_version"] == "computemcp-slurm-ops-parser-v8"
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    assert manifest["bundle_revision"] == 8
    assert manifest["job_artifacts_v1"] is True
    assert manifest["data_source_create_v1"] is True
    assert manifest["test_only_placement_verify_v1"] is True
    assert manifest["operations"] == caps["operations"]
    assert manifest["remote_costs"]["OBSERVE"] == 1
    assert manifest["parser_versions"] == caps["parser_versions"]


def test_artifact_relative_path_and_canonical_cursor_validation():
    module = _load_helper_module()
    assert module.ARTIFACT_CURSOR_MAX_CHARS == 4096
    long_valid = "/".join(["a" * 255] * 4)
    assert len(long_valid) == 1023
    for value in (
        "a",
        "a/b.txt",
        "file name.txt",
        "ümlaut.txt",
        "a" * 255,
        long_valid,
    ):
        assert (
            module._validate_artifact_relative_path(
                value, allow_empty=False
            )
            == value
        )
    assert module._validate_artifact_relative_path(
        "", allow_empty=True
    ) == ""
    invalid_paths = [
        "",
        "/abs",
        "a//b",
        "a/./b",
        "a/../b",
        "..",
        "../x",
        "a/",
        "a\\b",
        "a\x00b",
        "a\x1fb",
        "a\x7fb",
        "a\u0085b",
        "a\u202eb",
        "a\udcffb",
        "a" * 256,
        "é" * 128,
        "/".join(["a" * 255] * 5),
    ]
    for value in invalid_paths:
        with pytest.raises(module.RequestRejected) as excinfo:
            module._validate_artifact_relative_path(
                value, allow_empty=False
            )
        assert excinfo.value.code == "path_invalid"
    with pytest.raises(module.RequestRejected) as excinfo:
        module._validate_artifact_relative_path(
            "a" * 256, allow_empty=True
        )
    assert excinfo.value.code == "path_invalid"

    after = "dir/" + "x" * 200
    token = module._artifact_cursor_encode(after)
    assert re.match(r"^[A-Za-z0-9_-]+$", token)
    assert "=" not in token
    assert module._artifact_cursor_decode(token) == after
    long_after = "/".join(["x" * 200] * 5)
    long_token = module._artifact_cursor_encode(long_after)
    assert len(long_token) > 512
    assert len(long_token) <= module.ARTIFACT_CURSOR_MAX_CHARS
    assert module._artifact_cursor_decode(long_token) == long_after
    decoded_raw = base64.urlsafe_b64decode(
        token + "=" * ((4 - len(token) % 4) % 4)
    )
    assert json.loads(decoded_raw.decode("utf-8")) == {
        "after": after,
        "v": 1,
    }

    def _encode_raw(raw):
        return (
            base64.urlsafe_b64encode(raw)
            .decode("ascii")
            .rstrip("=")
        )

    invalid_cursors = [
        "",
        token + "=",
        token + "+",
        token + "/",
        "A" * (module.ARTIFACT_CURSOR_MAX_CHARS + 1),
        _encode_raw(
            json.dumps(
                {"after": after, "v": 1},
                ensure_ascii=False,
            ).encode("utf-8")
        ),
        _encode_raw(
            json.dumps(
                {"after": after, "v": 1, "x": 2},
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ),
        _encode_raw(b'{"after":"a","after":"b","v":1}'),
        _encode_raw(b'{"after":"a","v":2}'),
        _encode_raw(b'{"after":"a","v":true}'),
        _encode_raw(b'{"after":"","v":1}'),
        _encode_raw(b'{"after":"/abs","v":1}'),
        _encode_raw(b'{"after":"../x","v":1}'),
        _encode_raw(b'{"after":"a\\\\b","v":1}'),
        _encode_raw(b'{"after":"a","v":1'),
        _encode_raw(b"\xff\xfe"),
    ]
    for cursor in invalid_cursors:
        with pytest.raises(module.RequestRejected) as excinfo:
            module._artifact_cursor_decode(cursor)
        assert excinfo.value.code == "invalid_cursor", cursor


def test_artifact_list_quote_heavy_path_cursor_within_4096_bound(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-quote-cursor"
    )
    workspace = fixture["workspace_dir"]
    components = ['"' * 100] * 10
    long_path = "/".join(components)
    assert len(long_path.encode("utf-8")) == 1009
    parent = workspace
    for component in components[:-1]:
        parent = parent / component
        parent.mkdir()
    (parent / components[-1]).write_text("x", encoding="utf-8")
    (parent / "z").write_text("y", encoding="utf-8")
    parent_path = "/".join(components[:-1])
    first = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path=parent_path,
            artifact_recursive=False,
            artifact_entry_limit=1,
        ),
    )
    assert first["status"] == "ok", first
    first_record = first["records"][0]
    assert [
        item["path"] for item in first_record["entries"]
    ] == [long_path]
    cursor = first_record["next_cursor"]
    assert cursor is not None
    assert len(cursor) > 2048
    assert len(cursor) <= 4096
    assert len(cursor) <= module.ARTIFACT_CURSOR_MAX_CHARS
    assert module._artifact_cursor_decode(cursor) == long_path
    assert first_record["complete"] is False
    assert first_record["truncated"] is False
    second = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path=parent_path,
            artifact_recursive=False,
            artifact_entry_limit=1,
            artifact_cursor=cursor,
        ),
    )
    assert second["status"] == "ok", second
    second_record = second["records"][0]
    assert [
        item["path"] for item in second_record["entries"]
    ] == [parent_path + "/z"]
    assert second_record["next_cursor"] is None
    assert second_record["complete"] is True
    assert second_record["truncated"] is False


def test_artifact_list_recursive_global_sort_pagination_and_skips(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-list")
    workspace = fixture["workspace_dir"]
    (workspace / "a-b").write_text("dash", encoding="utf-8")
    (workspace / "a").mkdir()
    (workspace / "a" / "child").write_text("child", encoding="utf-8")
    (workspace / "z").write_text("z", encoding="utf-8")
    outside = tmp_path / "outside-list"
    outside.mkdir()
    (outside / "secret").write_text("secret", encoding="utf-8")
    (workspace / "linkfile").symlink_to(outside / "secret")
    (workspace / "linkdir").symlink_to(outside, target_is_directory=True)
    os.mkfifo(workspace / "fifo")
    dir_fd = os.open(workspace, os.O_RDONLY | os.O_DIRECTORY)
    try:
        bad_fd = os.open(
            b"bad\xffname",
            os.O_CREAT | os.O_WRONLY,
            0o600,
            dir_fd=dir_fd,
        )
        os.close(bad_fd)
    finally:
        os.close(dir_fd)
    _write_result(fixture["state_dir"], fixture["job_id"])

    result = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
        ),
    )
    assert result["status"] == "ok", result
    assert (
        result["parser_version"]
        == "computemcp-slurm-artifact-list-v1"
    )
    record = result["records"][0]
    assert record["artifact_op"] == "list"
    assert record["mount"] == "workspace"
    assert record["path"] == ""
    assert record["recursive"] is False
    assert record["entries"] == [
        {"path": "a", "type": "directory", "size": None},
        {"path": "a-b", "type": "file", "size": 4},
        {"path": "z", "type": "file", "size": 1},
    ]
    assert record["next_cursor"] is None
    assert record["truncated"] is False
    assert record["complete"] is True
    assert record["result"]["exit_code"] == 3
    assert record["result"]["state"] == "failed"

    recursive = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
            artifact_recursive=True,
        ),
    )
    assert recursive["status"] == "ok", recursive
    recursive_record = recursive["records"][0]
    paths = [item["path"] for item in recursive_record["entries"]]
    assert paths == ["a", "a-b", "a/child", "z"]
    assert paths == sorted(paths)
    assert paths.index("a-b") < paths.index("a/child")
    assert recursive_record["complete"] is True
    assert recursive_record["truncated"] is False

    sub = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="a",
            artifact_recursive=True,
        ),
    )
    assert sub["status"] == "ok", sub
    assert [
        item["path"] for item in sub["records"][0]["entries"]
    ] == ["a/child"]

    collected = []
    cursor = None
    pages = 0
    while True:
        fields = {
            "artifact_op": "list",
            "artifact_mount": "workspace",
            "artifact_path": "",
            "artifact_recursive": True,
            "artifact_entry_limit": 2,
        }
        if cursor is not None:
            fields["artifact_cursor"] = cursor
        page = _run_helper_request(
            module, _retrieval_request(fixture, **fields)
        )
        assert page["status"] == "ok", page
        page_record = page["records"][0]
        assert len(page_record["entries"]) <= 2
        collected.extend(
            item["path"] for item in page_record["entries"]
        )
        pages += 1
        cursor = page_record["next_cursor"]
        if cursor is None:
            assert page_record["complete"] is True
            assert page_record["truncated"] is False
            break
        assert page_record["complete"] is False
        assert page_record["truncated"] is False
        assert pages < 10
    assert pages == 2
    assert collected == ["a", "a-b", "a/child", "z"]

    for artifact_path, code in (
        ("missing", "artifact_not_found"),
        ("a-b", "path_invalid"),
        ("../outside", "path_invalid"),
        ("/etc/passwd", "path_invalid"),
        ("linkdir", "symlink_rejected"),
        ("linkfile", "symlink_rejected"),
    ):
        result = _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path=artifact_path,
            ),
        )
        _assert_rejected(result, code)


def test_artifact_list_depth_cap_and_streaming_scan_cap(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-depth")
    workspace = fixture["workspace_dir"]
    current = workspace
    for index in range(1, 8):
        current = current / ("d%d" % index)
        current.mkdir()
    (current / "file8").write_text("ok", encoding="utf-8")
    result = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
            artifact_recursive=True,
        ),
    )
    assert result["status"] == "ok", result
    record = result["records"][0]
    assert record["truncated"] is False
    assert record["complete"] is True
    assert "d1/d2/d3/d4/d5/d6/d7/file8" in [
        item["path"] for item in record["entries"]
    ]
    deeper = current / "d8"
    deeper.mkdir()
    (deeper / "file9").write_text("no", encoding="utf-8")
    capped = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
            artifact_recursive=True,
        ),
    )
    assert capped["status"] == "ok", capped
    capped_record = capped["records"][0]
    assert capped_record["truncated"] is True
    assert capped_record["complete"] is False
    assert capped_record["next_cursor"] is None
    capped_paths = [
        item["path"] for item in capped_record["entries"]
    ]
    assert capped_paths == sorted(capped_paths)
    assert "d1/d2/d3/d4/d5/d6/d7/d8" in capped_paths
    assert not any("file9" in path for path in capped_paths)

    cap_fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-scan-cap"
    )
    many = cap_fixture["workspace_dir"] / "many"
    many.mkdir()
    for index in range(5001):
        path = many / ("f%05d" % index)
        path.write_bytes(b"")
    scan = _run_helper_request(
        module,
        _retrieval_request(
            cap_fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="many",
            artifact_entry_limit=100,
        ),
    )
    assert scan["status"] == "ok", scan
    scan_record = scan["records"][0]
    assert scan_record["truncated"] is True
    assert scan_record["complete"] is False
    assert scan_record["next_cursor"] is None
    assert len(scan_record["entries"]) == 100
    scan_paths = [item["path"] for item in scan_record["entries"]]
    assert scan_paths == sorted(scan_paths)
    assert all(path.startswith("many/f") for path in scan_paths)


def test_artifact_root_symlink_and_fd_confinement(tmp_path, monkeypatch):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-root")
    workspace = fixture["workspace_dir"]
    (workspace / "file.txt").write_text("data", encoding="utf-8")
    (workspace / "symfile").symlink_to(workspace / "file.txt")
    target = tmp_path / "target-dir"
    target.mkdir()
    (target / "x").write_text("secret", encoding="utf-8")
    (workspace / "symdir").symlink_to(target, target_is_directory=True)
    os.mkfifo(workspace / "pipe")
    for artifact_path, code in (
        ("../etc/passwd", "path_invalid"),
        ("/etc/passwd", "path_invalid"),
        ("a//b", "path_invalid"),
        ("symfile", "symlink_rejected"),
        ("symdir", "symlink_rejected"),
        ("symdir/x", "symlink_rejected"),
        ("missing", "artifact_not_found"),
        ("pipe", "path_invalid"),
    ):
        result = _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                artifact_op="read",
                artifact_mount="workspace",
                artifact_path=artifact_path,
            ),
        )
        _assert_rejected(result, code)

    alias_fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-alias"
    )
    (alias_fixture["workspace_dir"] / "ok.txt").write_text(
        "alias", encoding="utf-8"
    )
    alias = tmp_path / "alias-homes"
    alias.symlink_to(
        alias_fixture["root"] / "homes", target_is_directory=True
    )
    alias_fixture["settings"]["COMPUTEMCP_HOME_BASE"] = str(
        alias / "site" / "queues" / "q1" / "environments" / "dev"
    )
    alias_fixture["settings"]["COMPUTEMCP_WORKSPACE_DIR"] = str(
        alias / "site" / "workspaces" / "agents" / "A"
    )
    _write_frozen_settings(
        alias_fixture["settings_path"],
        alias_fixture["job_id"],
        alias_fixture["settings"],
    )
    alias_result = _run_helper_request(
        module,
        _retrieval_request(
            alias_fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
        ),
    )
    assert alias_result["status"] == "ok", alias_result
    assert [
        item["path"] for item in alias_result["records"][0]["entries"]
    ] == ["ok.txt"]

    dup_root = _retrieval_fixture(
        module, tmp_path, job_id="job-root-dup"
    )
    original_fstat = os.fstat

    def altered_fstat(fd):
        st = original_fstat(fd)
        if stat.S_ISDIR(st.st_mode):
            return types.SimpleNamespace(
                st_mode=st.st_mode,
                st_dev=st.st_dev,
                st_ino=st.st_ino + 1,
                st_uid=st.st_uid,
                st_size=st.st_size,
                st_mtime_ns=st.st_mtime_ns,
                st_ctime_ns=st.st_ctime_ns,
            )
        return st

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "fstat", altered_fstat)
        with pytest.raises(module.RequestRejected) as excinfo:
            module._open_artifact_root(
                str(dup_root["workspace_dir"])
            )
        assert excinfo.value.code == "symlink_rejected"

    file_dup = _retrieval_fixture(
        module, tmp_path, job_id="job-file-dup"
    )
    (file_dup["workspace_dir"] / "f.txt").write_text(
        "dup", encoding="utf-8"
    )

    def altered_file_fstat(fd):
        st = original_fstat(fd)
        try:
            target_path = os.readlink("/proc/self/fd/%d" % fd)
        except OSError:
            target_path = ""
        if stat.S_ISREG(st.st_mode) and target_path.endswith("f.txt"):
            return types.SimpleNamespace(
                st_mode=st.st_mode,
                st_dev=st.st_dev,
                st_ino=st.st_ino + 1,
                st_uid=st.st_uid,
                st_size=st.st_size,
                st_mtime_ns=st.st_mtime_ns,
                st_ctime_ns=st.st_ctime_ns,
            )
        return st

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "fstat", altered_file_fstat)
        result = _run_helper_request(
            module,
            _retrieval_request(
                file_dup,
                artifact_op="read",
                artifact_mount="workspace",
                artifact_path="f.txt",
            ),
        )
        _assert_rejected(result, "artifact_changed")

    fifo_fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-fifo-swap"
    )
    fifo_path = fifo_fixture["workspace_dir"] / "pipe"
    os.mkfifo(fifo_path)
    original_stat = os.stat
    fifo_stat = original_stat(fifo_path)

    def regular_stat(path, *args, **kwargs):
        if str(path) == "pipe":
            return types.SimpleNamespace(
                st_mode=stat.S_IFREG | 0o600,
                st_dev=fifo_stat.st_dev,
                st_ino=fifo_stat.st_ino,
                st_uid=fifo_stat.st_uid,
                st_size=fifo_stat.st_size,
                st_mtime_ns=fifo_stat.st_mtime_ns,
                st_ctime_ns=fifo_stat.st_ctime_ns,
            )
        return original_stat(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "stat", regular_stat)
        result = _run_helper_request(
            module,
            _retrieval_request(
                fifo_fixture,
                artifact_op="read",
                artifact_mount="workspace",
                artifact_path="pipe",
            ),
        )
    _assert_rejected(result, "artifact_changed")

    symlink_root_fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-root-symlink"
    )
    real_workspace = symlink_root_fixture["root"] / "real-workspace"
    symlink_root_fixture["workspace_dir"].rename(real_workspace)
    symlink_root_fixture["workspace_dir"].symlink_to(
        real_workspace, target_is_directory=True
    )
    result = _run_helper_request(
        module,
        _retrieval_request(
            symlink_root_fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
        ),
    )
    _assert_rejected(result, "symlink_rejected")

    for job_id, mutate, code in (
        ("job-root-missing", lambda ws: shutil.rmtree(ws), "mount_unavailable"),
        (
            "job-root-file",
            lambda ws: (
                shutil.rmtree(ws),
                ws.write_text("not dir", encoding="utf-8"),
            ),
            "mount_unavailable",
        ),
    ):
        missing_fixture = _retrieval_fixture(
            module, tmp_path, job_id=job_id
        )
        mutate(missing_fixture["workspace_dir"])
        result = _run_helper_request(
            module,
            _retrieval_request(
                missing_fixture,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path="",
            ),
        )
        _assert_rejected(result, code)


def test_artifact_read_paging_version_mutation_and_no_progress(
    tmp_path, monkeypatch
):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-read")
    workspace = fixture["workspace_dir"]
    content = bytes(range(256)) * 200
    (workspace / "file.bin").write_bytes(content)
    (workspace / "small.bin").write_bytes(b"0123456789abcdef")
    _write_result(fixture["state_dir"], fixture["job_id"])
    base = _retrieval_request(
        fixture,
        artifact_op="read",
        artifact_mount="workspace",
        artifact_path="file.bin",
    )
    full = _run_helper_request(module, base)
    assert full["status"] == "ok", full
    assert (
        full["parser_version"]
        == "computemcp-slurm-artifact-read-v1"
    )
    record = full["records"][0]
    assert record["size"] == len(content)
    assert record["offset"] == 0
    assert record["next_offset"] == len(content)
    assert record["eof"] is True
    assert record["complete"] is True
    assert record["truncated"] is False
    assert record["bytes_read"] == len(content)
    assert record["sha256"] == hashlib.sha256(content).hexdigest()
    assert base64.b64decode(record["data_b64"]) == content
    assert re.match(r"^[0-9a-f]{64}$", record["artifact_version"])
    assert record["result"]["exit_code"] == 3

    chunks = []
    offset = 0
    version = None
    pages = 0
    while True:
        fields = {
            "artifact_offset": offset,
            "artifact_byte_limit": 7000,
        }
        if version is not None:
            fields["artifact_version"] = version
        result = _run_helper_request(
            module, _retrieval_request(fixture, **{**base, **fields})
        )
        assert result["status"] == "ok", result
        page = result["records"][0]
        raw_page = base64.b64decode(page["data_b64"])
        assert page["offset"] == offset
        assert page["next_offset"] == offset + page["bytes_read"]
        assert page["bytes_read"] == len(raw_page) <= 7000
        assert page["size"] == len(content)
        assert page["eof"] == (page["next_offset"] >= page["size"])
        assert page["complete"] is page["eof"]
        assert page["truncated"] == (
            page["next_offset"] < page["size"]
        )
        assert page["sha256"] == hashlib.sha256(raw_page).hexdigest()
        assert page["artifact_version"] == version or version is None
        version = page["artifact_version"]
        assert re.match(r"^[0-9a-f]{64}$", version)
        chunks.append(raw_page)
        if page["complete"]:
            break
        assert page["next_offset"] > page["offset"]
        offset = page["next_offset"]
        pages += 1
        assert pages < 100
    assert b"".join(chunks) == content
    assert pages > 1

    empty_sha = hashlib.sha256(b"").hexdigest()
    for empty_offset in (len(content), len(content) + 10):
        result = _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                **{
                    **base,
                    "artifact_offset": empty_offset,
                    "artifact_byte_limit": 10,
                },
            ),
        )
        assert result["status"] == "ok", result
        page = result["records"][0]
        assert page["offset"] == empty_offset
        assert page["next_offset"] == len(content)
        assert page["bytes_read"] == 0
        assert page["data_b64"] == ""
        assert page["sha256"] == empty_sha
        assert page["eof"] is True
        assert page["complete"] is True
        assert page["truncated"] is False
        assert page["artifact_version"] == version

    result = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            **{**base, "artifact_version": "0" * 64},
        ),
    )
    _assert_rejected(result, "artifact_changed")

    small = _retrieval_request(
        fixture,
        artifact_op="read",
        artifact_mount="workspace",
        artifact_path="small.bin",
        artifact_byte_limit=8,
    )
    original_pread = os.pread
    calls = {"n": 0}

    def slow_pread(fd, count, offset):
        calls["n"] += 1
        if calls["n"] == 1:
            raise InterruptedError()
        return original_pread(fd, min(count, 1), offset)

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "pread", slow_pread)
        result = _run_helper_request(module, small)
    assert result["status"] == "ok", result
    assert calls["n"] > 8
    assert (
        base64.b64decode(result["records"][0]["data_b64"])
        == b"01234567"
    )

    with monkeypatch.context() as patch:
        patch.setattr(
            module.os, "pread", lambda fd, count, offset: b""
        )
        result = _run_helper_request(module, small)
    _assert_rejected(result, "artifact_changed")

    for byte_limit in (4, 10):
        mut_path = workspace / ("mut-%d.bin" % byte_limit)
        mut_path.write_bytes(b"0123456789")
        before = os.stat(mut_path)
        mutated = {"done": False}

        def mutate_once(fd, count, offset):
            chunk = original_pread(fd, count, offset)
            if not mutated["done"]:
                mutated["done"] = True
                with open(mut_path, "r+b") as handle:
                    handle.write(b"9876543210")
                os.utime(
                    mut_path,
                    ns=(
                        before.st_atime_ns,
                        before.st_mtime_ns + 1_000_000_000,
                    ),
                )
            return chunk

        with monkeypatch.context() as patch:
            patch.setattr(module.os, "pread", mutate_once)
            result = _run_helper_request(
                module,
                _retrieval_request(
                    fixture,
                    artifact_op="read",
                    artifact_mount="workspace",
                    artifact_path=mut_path.name,
                    artifact_byte_limit=byte_limit,
                ),
            )
        _assert_rejected(result, "artifact_changed")

    between_path = workspace / "between.bin"
    between_path.write_bytes(b"0123456789")
    first = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="read",
            artifact_mount="workspace",
            artifact_path="between.bin",
            artifact_byte_limit=4,
        ),
    )
    assert first["status"] == "ok", first
    first_version = first["records"][0]["artifact_version"]
    before = os.stat(between_path)
    between_path.write_bytes(b"abcdefghij")
    os.utime(
        between_path,
        ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000),
    )
    second = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="read",
            artifact_mount="workspace",
            artifact_path="between.bin",
            artifact_offset=4,
            artifact_byte_limit=4,
            artifact_version=first_version,
        ),
    )
    _assert_rejected(second, "artifact_changed")


def test_artifact_data_plan_binding_and_protected_root_codes(
    tmp_path, monkeypatch
):
    module = _load_helper_module()
    data_root = tmp_path / "data-source"
    data_root.mkdir()
    (data_root / "f.txt").write_text("data", encoding="utf-8")
    data_settings = {
        "COMPUTEMCP_DEPLOYMENT_GENERATION": "1",
        "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT": "60",
    }
    fixture = _retrieval_fixture(
        module,
        tmp_path,
        job_id="job-data",
        settings_overrides=data_settings,
    )
    handle, digest = _install_retrieval_plan(module, fixture, data_root)
    expected = digest.split(":", 1)[1]
    base = _retrieval_request(
        fixture,
        artifact_op="list",
        artifact_mount=handle,
        artifact_path="",
        expected_data_plan_digest=expected,
    )
    result = _run_helper_request(module, base)
    assert result["status"] == "ok", result
    assert [
        item["path"] for item in result["records"][0]["entries"]
    ] == ["f.txt"]
    read_result = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="read",
            artifact_mount=handle,
            artifact_path="f.txt",
            expected_data_plan_digest=expected,
        ),
    )
    assert read_result["status"] == "ok", read_result
    assert (
        base64.b64decode(read_result["records"][0]["data_b64"])
        == b"data"
    )

    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                artifact_op="list",
                artifact_mount=handle,
                artifact_path="",
                expected_data_plan_digest="f" * 64,
            ),
        ),
        "constraint_mismatch",
    )
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                artifact_op="list",
                artifact_mount="data_ffffffffffffffff",
                artifact_path="",
                expected_data_plan_digest=expected,
            ),
        ),
        "mount_not_selected",
    )
    plan_path = fixture["state_dir"] / "data-plan.json"
    plan_bytes = plan_path.read_bytes()
    plan_path.unlink()
    _assert_rejected(
        _run_helper_request(module, base), "data_plan_missing"
    )
    plan_path.write_bytes(b"{bad")
    _assert_rejected(
        _run_helper_request(module, base), "data_plan_invalid"
    )
    plan_path.unlink()
    real_plan = fixture["state_dir"] / "real-plan.json"
    real_plan.write_bytes(plan_bytes)
    plan_path.symlink_to(real_plan)
    _assert_rejected(
        _run_helper_request(module, base), "data_plan_invalid"
    )
    plan_path.unlink()
    plan_path.write_bytes(plan_bytes)
    original_open = os.open

    def deny_plan_open(path, flags, *args, **kwargs):
        if str(path) == str(plan_path):
            raise PermissionError(13, "denied")
        return original_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "open", deny_plan_open)
        _assert_rejected(
            _run_helper_request(module, base), "job_state_unreadable"
        )

    ws_with_plan = _retrieval_fixture(
        module, tmp_path, job_id="job-ws-plan"
    )
    _install_retrieval_plan(module, ws_with_plan, data_root)
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                ws_with_plan,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path="",
            ),
        ),
        "constraint_mismatch",
    )
    data_no_plan = _retrieval_fixture(
        module,
        tmp_path,
        job_id="job-data-noplan",
        settings_overrides={
            "COMPUTEMCP_DEPLOYMENT_GENERATION": "1"
        },
    )
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                data_no_plan,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path="",
            ),
        ),
        "data_plan_missing",
    )

    missing_root = tmp_path / "missing-data-root"
    fixture_missing = _retrieval_fixture(
        module,
        tmp_path,
        job_id="job-data-missing",
        settings_overrides=data_settings,
    )
    handle_missing, digest_missing = _install_retrieval_plan(
        module, fixture_missing, missing_root
    )
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                fixture_missing,
                artifact_op="list",
                artifact_mount=handle_missing,
                artifact_path="",
                expected_data_plan_digest=digest_missing.split(":", 1)[1],
            ),
        ),
        "mount_unavailable",
    )

    symlink_data_real = tmp_path / "symlink-data-real"
    symlink_data_real.mkdir()
    symlink_data = tmp_path / "symlink-data"
    symlink_data.symlink_to(symlink_data_real, target_is_directory=True)
    fixture_symlink = _retrieval_fixture(
        module,
        tmp_path,
        job_id="job-data-symlink",
        settings_overrides=data_settings,
    )
    handle_symlink, digest_symlink = _install_retrieval_plan(
        module, fixture_symlink, symlink_data
    )
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                fixture_symlink,
                artifact_op="list",
                artifact_mount=handle_symlink,
                artifact_path="",
                expected_data_plan_digest=digest_symlink.split(":", 1)[1],
            ),
        ),
        "symlink_rejected",
    )

    for job_id, native in (
        ("job-data-state-overlap", None),
        ("job-data-workspace-overlap", None),
    ):
        fixture_overlap = _retrieval_fixture(
            module,
            tmp_path,
            job_id=job_id,
            settings_overrides=data_settings,
        )
        target = (
            fixture_overlap["state_dir"]
            if "state" in job_id
            else fixture_overlap["workspace_dir"]
        )
        handle_overlap, digest_overlap = _install_retrieval_plan(
            module, fixture_overlap, target
        )
        _assert_rejected(
            _run_helper_request(
                module,
                _retrieval_request(
                    fixture_overlap,
                    artifact_op="list",
                    artifact_mount=handle_overlap,
                    artifact_path="",
                    expected_data_plan_digest=digest_overlap.split(
                        ":", 1
                    )[1],
                ),
            ),
            "mount_unavailable",
        )

    no_workspace = _retrieval_fixture(
        module, tmp_path, job_id="job-no-workspace", workspace=False
    )
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                no_workspace,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path="",
            ),
        ),
        "mount_not_selected",
    )


def test_artifact_state_and_settings_error_codes(
    tmp_path, monkeypatch
):
    module = _load_helper_module()

    def _list_job(fixture):
        return _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path="",
            ),
        )

    missing_state = _retrieval_fixture(
        module, tmp_path, job_id="job-state-missing"
    )
    shutil.rmtree(missing_state["state_dir"])
    _assert_rejected(_list_job(missing_state), "job_state_missing")

    state_unreadable = _retrieval_fixture(
        module, tmp_path, job_id="job-state-unreadable"
    )
    original_lstat = os.lstat

    def deny_lstat(path, *args, **kwargs):
        if str(path) == str(state_unreadable["state_dir"]):
            raise PermissionError(13, "denied")
        return original_lstat(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "lstat", deny_lstat)
        _assert_rejected(
            _list_job(state_unreadable), "job_state_unreadable"
        )

    state_symlink = _retrieval_fixture(
        module, tmp_path, job_id="job-state-symlink"
    )
    real_state = state_symlink["root"] / "real-state-dir"
    state_symlink["state_dir"].rename(real_state)
    state_symlink["state_dir"].symlink_to(
        real_state, target_is_directory=True
    )
    _assert_rejected(_list_job(state_symlink), "state_dir_invalid")

    state_group = _retrieval_fixture(
        module, tmp_path, job_id="job-state-group"
    )
    os.chmod(state_group["state_dir"], 0o770)
    _assert_rejected(_list_job(state_group), "state_dir_invalid")

    state_shape = _retrieval_fixture(
        module, tmp_path, job_id="job-state-shape"
    )
    state_shape_request = _retrieval_request(
        state_shape,
        artifact_op="list",
        artifact_mount="workspace",
        artifact_path="",
        settings_path=str(tmp_path / "notstate" / "srun-site.settings"),
    )
    _assert_rejected(
        _run_helper_request(module, state_shape_request),
        "state_dir_invalid",
    )

    settings_missing = _retrieval_fixture(
        module, tmp_path, job_id="job-settings-missing"
    )
    settings_missing["settings_path"].unlink()
    _assert_rejected(
        _list_job(settings_missing), "settings_missing"
    )

    settings_insecure = _retrieval_fixture(
        module, tmp_path, job_id="job-settings-mode"
    )
    os.chmod(settings_insecure["settings_path"], 0o644)
    _assert_rejected(
        _list_job(settings_insecure), "settings_insecure"
    )
    settings_symlink = _retrieval_fixture(
        module, tmp_path, job_id="job-settings-symlink"
    )
    real_settings = settings_symlink["state_dir"] / "real.settings"
    settings_symlink["settings_path"].rename(real_settings)
    settings_symlink["settings_path"].symlink_to(real_settings)
    _assert_rejected(
        _list_job(settings_symlink), "settings_insecure"
    )

    settings_corrupt = _retrieval_fixture(
        module, tmp_path, job_id="job-settings-corrupt"
    )
    settings_corrupt["settings_path"].write_text(
        "garbage\n", encoding="utf-8"
    )
    os.chmod(settings_corrupt["settings_path"], 0o600)
    _assert_rejected(
        _list_job(settings_corrupt), "settings_invalid"
    )
    settings_unreadable = _retrieval_fixture(
        module, tmp_path, job_id="job-settings-unreadable"
    )
    original_open = os.open

    def deny_settings_open(path, flags, *args, **kwargs):
        if str(path) == str(settings_unreadable["settings_path"]):
            raise PermissionError(13, "denied")
        return original_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "open", deny_settings_open)
        _assert_rejected(
            _list_job(settings_unreadable), "job_state_unreadable"
        )
    settings_missing_key = _retrieval_fixture(
        module,
        tmp_path,
        job_id="job-settings-missing-key",
        remove_settings_keys=("COMPUTEMCP_SYSTEM",),
    )
    _assert_rejected(
        _list_job(settings_missing_key), "settings_invalid"
    )
    valid_wait = _retrieval_fixture(
        module,
        tmp_path,
        job_id="job-settings-valid-wait",
        settings_overrides={"COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS": "0.5"},
    )
    (valid_wait["workspace_dir"] / "probe.txt").write_text(
        "ok", encoding="utf-8"
    )
    valid_wait_result = _list_job(valid_wait)
    assert valid_wait_result["status"] == "ok", valid_wait_result
    for index, bad_wait in enumerate(("-1", "86401", "abc", "1e3", "1; true")):
        bad_wait_fixture = _retrieval_fixture(
            module,
            tmp_path,
            job_id=f"job-settings-bad-wait-{index}",
            settings_overrides={
                "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS": bad_wait
            },
        )
        _assert_rejected(_list_job(bad_wait_fixture), "settings_invalid")

    shared_kind = _retrieval_fixture(
        module, tmp_path, job_id="job-settings-shared"
    )
    shared_kind["settings"]["COMPUTEMCP_JOB_KIND"] = "shared"
    _write_frozen_settings(
        shared_kind["settings_path"],
        shared_kind["job_id"],
        shared_kind["settings"],
    )
    _assert_rejected(
        _list_job(shared_kind), "constraint_mismatch"
    )
    non_headless = _retrieval_fixture(
        module, tmp_path, job_id="job-settings-nonheadless"
    )
    non_headless["settings"].pop("COMPUTEMCP_RUN_MODE")
    _write_frozen_settings(
        non_headless["settings_path"],
        non_headless["job_id"],
        non_headless["settings"],
    )
    _assert_rejected(
        _list_job(non_headless), "constraint_mismatch"
    )


def test_artifact_and_paging_guarded_result_versus_legacy(
    tmp_path, monkeypatch
):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-result")
    (fixture["workspace_dir"] / "file.txt").write_text(
        "ok", encoding="utf-8"
    )
    state_dir = fixture["state_dir"]
    result_path = state_dir / "result.json"
    _write_result(state_dir, fixture["job_id"], extra_field="drop")
    expected = {
        "version": 1,
        "job_id": fixture["job_id"],
        "slurm_job_id": "42",
        "exit_code": 3,
        "state": "failed",
        "finished_at": 123.5,
    }
    assert module._read_guarded_result(
        str(state_dir), fixture["job_id"], "42"
    ) == expected
    assert module._read_log_result(str(state_dir)) == expected

    _write_result(state_dir, "job-other")
    assert (
        module._read_guarded_result(
            str(state_dir), fixture["job_id"], "42"
        )
        is None
    )
    legacy = module._read_log_result(str(state_dir))
    assert legacy["job_id"] == "job-other"

    _write_result(state_dir, fixture["job_id"], slurm_job_id="999")
    assert (
        module._read_guarded_result(
            str(state_dir), fixture["job_id"], "42"
        )
        is None
    )
    assert (
        module._read_guarded_result(
            str(state_dir), fixture["job_id"], None
        )["slurm_job_id"]
        == "999"
    )
    assert module._read_log_result(str(state_dir))["slurm_job_id"] == "999"

    artifact = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
        ),
    )
    assert artifact["status"] == "ok", artifact
    assert artifact["records"][0]["result"] is None
    artifact_no_scheduler = _retrieval_request(
        fixture,
        artifact_op="list",
        artifact_mount="workspace",
        artifact_path="",
    )
    artifact_no_scheduler.pop("scheduler_id")
    artifact = _run_helper_request(module, artifact_no_scheduler)
    assert artifact["status"] == "ok", artifact
    assert artifact["records"][0]["result"]["slurm_job_id"] == "999"

    _write_result(state_dir, fixture["job_id"])
    real_result = state_dir / "result-real.json"
    real_result.write_bytes(result_path.read_bytes())
    result_path.unlink()
    result_path.symlink_to(real_result)
    assert (
        module._read_guarded_result(
            str(state_dir), fixture["job_id"], "42"
        )
        is None
    )
    with pytest.raises(module.RequestRejected) as excinfo:
        module._read_log_result(str(state_dir))
    assert excinfo.value.code == "invalid_log_file"

    result_path.unlink()
    _write_result(state_dir, fixture["job_id"])
    original_open = os.open

    def deny_result_open(path, flags, *args, **kwargs):
        if str(path) == str(result_path):
            raise PermissionError(13, "denied")
        return original_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "open", deny_result_open)
        assert (
            module._read_guarded_result(
                str(state_dir), fixture["job_id"], "42"
            )
            is None
        )
        with pytest.raises(module.RequestRejected) as excinfo:
            module._read_log_result(str(state_dir))
        assert excinfo.value.code == "logs_unavailable"

    result_path.write_text("{bad", encoding="utf-8")
    assert (
        module._read_guarded_result(
            str(state_dir), fixture["job_id"], "42"
        )
        is None
    )
    assert module._read_log_result(str(state_dir)) is None


def test_guarded_result_rejects_malformed_json_and_types(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-result-bad"
    )
    state_dir = fixture["state_dir"]
    workspace = fixture["workspace_dir"]
    (workspace / "file.txt").write_text("ok", encoding="utf-8")
    (state_dir / "slurm-42.out").write_bytes(b"hello\n")
    result_path = state_dir / "result.json"
    base = (
        b'{"version":1,"job_id":"job-result-bad",'
        b'"slurm_job_id":"42","exit_code":3,'
    )
    malformed_payloads = [
        base + b'"state":"failed","finished_at":NaN}',
        base + b'"state":"failed","finished_at":Infinity}',
        base + b'"state":"\\ud800","finished_at":123.5}',
        (
            base
            + b'"state":"failed","state":"completed","finished_at":123.5}'
        ),
        (
            b'{"version":"1","job_id":"job-result-bad",'
            b'"slurm_job_id":"42","exit_code":true,"state":123,'
            b'"finished_at":false}'
        ),
        (
            b'{"version":1,"job_id":"job-result-bad",'
            b'"slurm_job_id":"42","exit_code":3,"state":["failed"],'
            b'"finished_at":123.5}'
        ),
    ]

    def reject_constant(value):
        raise ValueError(value)

    for raw in malformed_payloads:
        result_path.write_bytes(raw)
        assert (
            module._read_guarded_result(
                str(state_dir), fixture["job_id"], "42"
            )
            is None
        ), raw
        listed = _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                artifact_op="list",
                artifact_mount="workspace",
                artifact_path="",
            ),
        )
        assert listed["status"] == "ok", (raw, listed)
        assert listed["records"][0]["result"] is None, raw
        read = _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                artifact_op="read",
                artifact_mount="workspace",
                artifact_path="file.txt",
            ),
        )
        assert read["status"] == "ok", (raw, read)
        assert read["records"][0]["result"] is None, raw
        paged = _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                include_logs=True,
                log_offset=0,
                log_limit=4,
            ),
        )
        assert paged["status"] == "ok", (raw, paged)
        assert paged["records"][0]["result"] is None, raw
        encoded = module._encode_result(paged)
        json.loads(
            encoded.decode("utf-8"),
            parse_constant=reject_constant,
        )


def test_legacy_result_tolerance_and_guarded_result_strictness(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-result-legacy"
    )
    state_dir = fixture["state_dir"]
    result_path = state_dir / "result.json"
    job_id = fixture["job_id"]
    base = {
        "version": 1,
        "job_id": job_id,
        "slurm_job_id": "42",
        "exit_code": 3,
        "state": "failed",
        "finished_at": 123.5,
    }

    def write(payload):
        result_path.write_text(json.dumps(payload), encoding="utf-8")

    # Wrong-typed fields: legacy keeps the remaining valid fields, guarded
    # rejects the whole result.
    for overrides, dropped in (
        ({"exit_code": "0"}, {"exit_code"}),
        ({"version": True}, {"version"}),
        ({"finished_at": True}, {"finished_at"}),
        ({"state": ["failed"]}, {"state"}),
    ):
        write(dict(base, **overrides))
        expected = {
            key: value for key, value in base.items() if key not in dropped
        }
        assert module._read_log_result(str(state_dir)) == expected
        assert (
            module._read_guarded_result(str(state_dir), job_id, "42")
            is None
        )

    # Overlong string fields are dropped by both while valid fields remain.
    write(dict(base, state="s" * 257))
    expected = {key: value for key, value in base.items() if key != "state"}
    assert module._read_log_result(str(state_dir)) == expected
    assert (
        module._read_guarded_result(str(state_dir), job_id, "42") == expected
    )

    # Legacy base behavior accepts non-finite floats; guarded is strict.
    for nonfinite in (float("nan"), float("inf"), float("-inf")):
        write(dict(base, finished_at=nonfinite))
        legacy = module._read_log_result(str(state_dir))
        assert legacy is not None
        assert set(legacy) == set(base)
        assert legacy["exit_code"] == 3
        if math.isnan(nonfinite):
            assert math.isnan(legacy["finished_at"])
        else:
            assert legacy["finished_at"] == nonfinite
        assert (
            module._read_guarded_result(str(state_dir), job_id, "42")
            is None
        )

    # Legacy base behavior accepts lone surrogates in string fields; guarded
    # rejects them.
    write(dict(base, state="bad\ud800"))
    legacy = module._read_log_result(str(state_dir))
    assert legacy is not None
    assert legacy["state"] == "bad\ud800"
    assert (
        module._read_guarded_result(str(state_dir), job_id, "42") is None
    )

    # Non-object JSON stays None for both.
    result_path.write_text("[]", encoding="utf-8")
    assert module._read_log_result(str(state_dir)) is None
    assert (
        module._read_guarded_result(str(state_dir), job_id, "42") is None
    )


def test_log_paging_reconstruction_and_eof_boundaries(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-logs")
    state_dir = fixture["state_dir"]
    pattern = (
        "héllo\t\x1b[32mgreen\x1b[0m\n".encode("utf-8")
        + b"\x00\x7f\xff\xc3\x28"
        + b"plain text\n"
    )
    out_full = (pattern * 3000)[:45000]
    err_full = (
        ("error é\n".encode("utf-8") * 6000)[:40000]
        + b"\x1b[31merr\x1b[0m"
    )
    (state_dir / "slurm-42.out").write_bytes(out_full)
    (state_dir / "slurm-42.err").write_bytes(err_full)
    _write_result(
        state_dir, fixture["job_id"], exit_code=7, extra_field="drop"
    )
    default_page = _run_helper_request(
        module,
        _retrieval_request(
            fixture, include_logs=True, log_offset=0
        ),
    )
    assert default_page["status"] == "ok", default_page
    default_record = default_page["records"][0]
    assert default_record["log_limit"] == 32768
    assert default_record["paging"] is True
    assert default_record["stdout_offset"] == 0
    assert default_record["stdout_size"] == len(out_full)
    assert default_record["stdout_next_offset"] > 0
    assert (
        default_record["stdout_next_offset"]
        <= 32768 + module.LOG_ANSI_CSI_MAX_BYTES
    )
    assert default_record["stdout_truncated"] == (
        default_record["stdout_next_offset"] < default_record["stdout_size"]
    )
    assert default_record["stdout_eof"] == (
        default_record["stdout_next_offset"] >= default_record["stdout_size"]
    )
    assert default_record["stderr_size"] == len(err_full)
    assert default_record["result"]["exit_code"] == 7
    assert default_record["result"]["state"] == "failed"
    assert "sha256" not in default_record
    assert "stdout_sha256" not in default_record

    for stream, full in (("stdout", out_full), ("stderr", err_full)):
        text, last, pages = _page_log_stream(
            module, fixture, stream, 4096
        )
        assert pages > 1
        assert text == module._sanitize_log_bytes(full)
        assert last["result"]["exit_code"] == 7
        assert last["result"]["state"] == "failed"

    eof_cases = [
        (b"A" * 10 + b"\xc3", "A" * 10 + "\ufffd"),
        (b"B" * 6 + b"\x1b[", "B" * 6 + " ["),
        (b"x" * 3 + "é".encode("utf-8") + b"y" * 5, "xxxéyyyyy"),
        (b"ab\x1b[31mcd", "abcd"),
        (b"\x1b[" + b"1" * 1021 + b"m" + b"tail", "tail"),
        (
            b"\x1b[" + b"1" * 1022 + b"m" + b"tail",
            " [" + "1" * 1022 + "m" + "tail",
        ),
    ]
    for raw, expected_text in eof_cases:
        (state_dir / "slurm-42.out").write_bytes(raw)
        (state_dir / "slurm-42.err").write_bytes(b"")
        assert module._sanitize_log_bytes(raw) == expected_text
        for limit in (4, 7, 32768):
            text, last, _pages = _page_log_stream(
                module, fixture, "stdout", limit
            )
            assert text == expected_text, (raw[:20], limit, text)
            assert last["result"]["exit_code"] == 7

    (state_dir / "slurm-42.out").write_bytes(b"abc")
    (state_dir / "slurm-42.err").unlink()
    for offset in (3, 10):
        result = _run_helper_request(
            module,
            _retrieval_request(
                fixture,
                include_logs=True,
                log_offset=offset,
                log_limit=4,
            ),
        )
        assert result["status"] == "ok", result
        record = result["records"][0]
        assert record["stdout_present"] is True
        assert record["stdout"] == ""
        assert record["stdout_offset"] == offset
        assert record["stdout_next_offset"] == 3
        assert record["stdout_size"] == 3
        assert record["stdout_eof"] is True
        assert record["stdout_complete"] is True
        assert record["stdout_truncated"] is False
        assert record["stderr_present"] is False
        assert record["stderr"] == ""
        assert record["stderr_offset"] == offset
        assert record["stderr_next_offset"] == offset
        assert record["stderr_size"] is None
        assert record["stderr_eof"] is True
        assert record["stderr_complete"] is True
        assert record["stderr_truncated"] is False

    data_settings = {
        "COMPUTEMCP_DEPLOYMENT_GENERATION": "1",
        "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT": "60",
    }
    data_root = tmp_path / "paging-data"
    data_root.mkdir()
    data_fixture = _retrieval_fixture(
        module,
        tmp_path,
        job_id="job-logs-data",
        settings_overrides=data_settings,
    )
    _handle, digest = _install_retrieval_plan(
        module, data_fixture, data_root
    )
    (data_fixture["state_dir"] / "slurm-42.out").write_bytes(b"hello")
    paging_base = _retrieval_request(
        data_fixture, include_logs=True, log_offset=0, log_limit=4
    )
    _assert_rejected(
        _run_helper_request(
            module,
            {
                **paging_base,
                "expected_data_plan_digest": "0" * 64,
            },
        ),
        "constraint_mismatch",
    )
    paging_without_plan = dict(paging_base)
    _assert_rejected(
        _run_helper_request(module, paging_without_plan),
        "constraint_mismatch",
    )
    plan_path = data_fixture["state_dir"] / "data-plan.json"
    plan_path.unlink()
    _assert_rejected(
        _run_helper_request(
            module,
            {
                **paging_base,
                "expected_data_plan_digest": digest.split(":", 1)[1],
            },
        ),
        "data_plan_missing",
    )

    missing_state = _retrieval_fixture(
        module, tmp_path, job_id="job-logs-missing-state"
    )
    shutil.rmtree(missing_state["state_dir"])
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                missing_state,
                include_logs=True,
                log_offset=0,
                log_limit=4,
            ),
        ),
        "job_state_missing",
    )
    missing_settings = _retrieval_fixture(
        module, tmp_path, job_id="job-logs-missing-settings"
    )
    missing_settings["settings_path"].unlink()
    _assert_rejected(
        _run_helper_request(
            module,
            _retrieval_request(
                missing_settings,
                include_logs=True,
                log_offset=0,
                log_limit=4,
            ),
        ),
        "settings_missing",
    )


def test_log_paging_retries_transient_empty_pread(tmp_path, monkeypatch):
    module = _load_helper_module()
    fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-pread-retry"
    )
    payload = b"hello world\n"
    (fixture["state_dir"] / "slurm-42.out").write_bytes(payload)
    real_pread = module._pread_log_bytes
    calls = []

    def flaky_pread(fd, offset, count):
        calls.append((offset, count))
        if len(calls) == 1:
            return b""
        return real_pread(fd, offset, count)

    monkeypatch.setattr(module, "_pread_log_bytes", flaky_pread)
    first = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            include_logs=True,
            log_offset=0,
            log_limit=4,
        ),
    )
    assert first["status"] == "ok", first
    assert len(calls) == 2
    first_record = first["records"][0]
    assert first_record["stdout"] == "hell"
    assert first_record["stdout_offset"] == 0
    assert first_record["stdout_next_offset"] == 4
    assert first_record["stdout_size"] == len(payload)
    assert first_record["stdout_eof"] is False
    assert first_record["stdout_complete"] is False
    assert first_record["stdout_truncated"] is True
    second = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            include_logs=True,
            log_offset=4,
            log_limit=4,
        ),
    )
    assert second["status"] == "ok", second
    second_record = second["records"][0]
    assert second_record["stdout"] == "o wo"
    assert second_record["stdout_next_offset"] == 8
    assert second_record["stdout_complete"] is False


def test_log_paging_rejects_persistent_empty_pread(tmp_path, monkeypatch):
    module = _load_helper_module()
    fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-pread-stuck"
    )
    (fixture["state_dir"] / "slurm-42.out").write_bytes(b"abcdefghij")
    calls = []

    def empty_pread(fd, offset, count):
        calls.append((offset, count))
        return b""

    monkeypatch.setattr(module, "_pread_log_bytes", empty_pread)
    result = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            include_logs=True,
            log_offset=0,
            log_limit=4,
        ),
    )
    assert result["status"] == "rejected", result
    assert result["code"] == "logs_unavailable", result
    assert result["records"] == []
    assert len(calls) == 2


def test_log_paging_truncation_at_or_below_offset_is_eof(
    tmp_path, monkeypatch
):
    module = _load_helper_module()
    fixture = _retrieval_fixture(
        module, tmp_path, job_id="job-pread-truncate"
    )
    out_path = fixture["state_dir"] / "slurm-42.out"
    payload = b"x" * 100
    for new_size in (50, 20):
        out_path.write_bytes(payload)
        calls = []

        def truncating_pread(
            fd, offset, count, target=new_size, path=out_path
        ):
            calls.append((offset, count))
            os.truncate(str(path), target)
            return b""

        with monkeypatch.context() as patch:
            patch.setattr(module, "_pread_log_bytes", truncating_pread)
            result = _run_helper_request(
                module,
                _retrieval_request(
                    fixture,
                    include_logs=True,
                    log_offset=50,
                    log_limit=4,
                ),
            )
        assert result["status"] == "ok", result
        assert len(calls) == 1
        record = result["records"][0]
        assert record["stdout"] == ""
        assert record["stdout_offset"] == 50
        assert record["stdout_size"] == new_size
        assert record["stdout_next_offset"] == new_size
        assert record["stdout_eof"] is True
        assert record["stdout_complete"] is True
        assert record["stdout_truncated"] is False


def test_log_paging_wire_validation_and_legacy_tail_unchanged(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-legacy")
    state_dir = fixture["state_dir"]
    legacy_keys = {
        "managed_job_id",
        "scheduler_id",
        "stdout",
        "stderr",
        "stdout_present",
        "stderr_present",
        "stdout_truncated",
        "stderr_truncated",
        "result",
    }
    out_raw = (
        b"\x1b[31mHEAD\x1b[0m\n"
        + b"x" * 40000
        + b"\x00\xfftail"
    )
    (state_dir / "slurm-42.out").write_bytes(out_raw)
    (state_dir / "slurm-42.err").write_text(
        "err\n", encoding="utf-8"
    )
    legacy = module._handle_logs_read(
        {"settings_path": str(fixture["settings_path"])},
        {"managed_job_id": fixture["job_id"], "scheduler_id": "42"},
    )
    assert legacy["status"] == "ok", legacy
    assert legacy["parser_version"] == "computemcp-slurm-logs-v1"
    legacy_record = legacy["records"][0]
    assert set(legacy_record) == legacy_keys
    assert legacy_record["stdout"] == module._sanitize_log_bytes(
        out_raw[-32768:]
    )
    assert legacy_record["stdout_truncated"] is True
    assert legacy_record["stderr"] == "err\n"
    assert legacy_record["stderr_truncated"] is False
    assert legacy_record["result"] is None

    (state_dir / "slurm-42.out").write_bytes(
        b"\x1b[31mred\x1b[0m\n\x00ok\n"
    )
    short_legacy = module._handle_logs_read(
        {"settings_path": str(fixture["settings_path"])},
        {"managed_job_id": fixture["job_id"], "scheduler_id": "42"},
    )["records"][0]
    assert short_legacy["stdout"] == "red\n ok\n"
    assert short_legacy["stdout_truncated"] is False

    (state_dir / "slurm-42.out").write_bytes(
        b"\x1b[" + b"1" * 1022 + b"m" + b"tail"
    )
    long_csi_legacy = module._handle_logs_read(
        {"settings_path": str(fixture["settings_path"])},
        {"managed_job_id": fixture["job_id"], "scheduler_id": "42"},
    )["records"][0]
    expected_long = " [" + "1" * 1022 + "m" + "tail"
    assert long_csi_legacy["stdout"] == expected_long
    long_csi_paged = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            include_logs=True,
            log_offset=0,
            log_limit=32768,
        ),
    )
    assert long_csi_paged["status"] == "ok", long_csi_paged
    assert long_csi_paged["records"][0]["stdout"] == expected_long

    (state_dir / "slurm-42.out").write_bytes(b"hello")
    (state_dir / "slurm-42.err").unlink()
    _write_result(
        state_dir, "job-other", slurm_job_id="999", exit_code=5
    )
    legacy_mismatch = module._handle_logs_read(
        {"settings_path": str(fixture["settings_path"])},
        {"managed_job_id": fixture["job_id"], "scheduler_id": "42"},
    )["records"][0]
    assert legacy_mismatch["result"]["job_id"] == "job-other"
    paging_mismatch = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            include_logs=True,
            log_offset=0,
            log_limit=4,
        ),
    )
    assert paging_mismatch["status"] == "ok", paging_mismatch
    paging_record = paging_mismatch["records"][0]
    assert paging_record["stdout"] == "hell"
    assert paging_record["stderr_present"] is False
    assert paging_record["result"] is None

    (state_dir / "result.json").unlink()
    (state_dir / "slurm-42.out").unlink()
    legacy_absent = module._handle_logs_read(
        {"settings_path": str(fixture["settings_path"])},
        {"managed_job_id": fixture["job_id"], "scheduler_id": "42"},
    )["records"][0]
    assert legacy_absent["stdout"] == ""
    assert legacy_absent["stderr"] == ""
    assert legacy_absent["stdout_present"] is False
    assert legacy_absent["stderr_present"] is False
    assert legacy_absent["stdout_truncated"] is False
    assert legacy_absent["stderr_truncated"] is False

    validation_cases = [
        (
            {"include_logs": True, "log_limit": 4},
            "invalid_request",
        ),
        (
            {"include_logs": True, "log_offset": -1},
            "invalid_request",
        ),
        (
            {"include_logs": True, "log_offset": True},
            "invalid_request",
        ),
        (
            {"include_logs": True, "log_offset": "0"},
            "invalid_request",
        ),
        (
            {"include_logs": True, "log_offset": 0, "log_limit": 3},
            "invalid_request",
        ),
        (
            {
                "include_logs": True,
                "log_offset": 0,
                "log_limit": 32769,
            },
            "invalid_request",
        ),
        (
            {
                "include_logs": True,
                "log_offset": 0,
                "log_limit": True,
            },
            "invalid_request",
        ),
        (
            {
                "include_logs": True,
                "log_offset": 0,
                "expected_data_plan_digest": "abc",
            },
            "invalid_request",
        ),
        (
            {
                "include_logs": True,
                "expected_data_plan_digest": "0" * 64,
            },
            "unknown_field",
        ),
        (
            {"log_offset": 0},
            "unknown_field",
        ),
        (
            {"include_logs": False, "log_offset": 0},
            "unknown_field",
        ),
        (
            {"include_logs": False, "log_limit": 4},
            "unknown_field",
        ),
    ]
    for fields, code in validation_cases:
        result = _run_helper_request(
            module, _retrieval_request(fixture, **fields)
        )
        _assert_rejected(result, code)
    explicit_null = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            include_logs=True,
            log_offset=0,
            log_limit=4,
            expected_data_plan_digest=None,
        ),
    )
    assert explicit_null["status"] == "ok", explicit_null

    cancel_with_artifact = lifecycle_request(
        "CANCEL",
        managed_job_id=fixture["job_id"],
        scheduler_id="42",
        partition="p1",
        artifact_op="list",
    )
    result = module.run_request(
        json.dumps(cancel_with_artifact).encode("utf-8")
    )
    _assert_rejected(result, "unknown_field")


def test_artifact_observe_wire_validation_and_parser_versions(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-wire")
    workspace = fixture["workspace_dir"]
    (workspace / "file.txt").write_text("data", encoding="utf-8")
    (workspace / "other.txt").write_text("other", encoding="utf-8")
    base_list = _retrieval_request(
        fixture,
        artifact_op="list",
        artifact_mount="workspace",
        artifact_path="",
    )
    list_result = _run_helper_request(module, base_list)
    assert list_result["status"] == "ok", list_result
    assert (
        list_result["parser_version"]
        == "computemcp-slurm-artifact-list-v1"
    )
    base_read = _retrieval_request(
        fixture,
        artifact_op="read",
        artifact_mount="workspace",
        artifact_path="file.txt",
    )
    read_result = _run_helper_request(module, base_read)
    assert read_result["status"] == "ok", read_result
    assert (
        read_result["parser_version"]
        == "computemcp-slurm-artifact-read-v1"
    )

    page = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
            artifact_entry_limit=1,
        ),
    )
    cursor = page["records"][0]["next_cursor"]
    assert cursor is not None
    assert page["records"][0]["complete"] is False
    assert page["records"][0]["truncated"] is False
    next_page = _run_helper_request(
        module,
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
            artifact_entry_limit=1,
            artifact_cursor=cursor,
        ),
    )
    assert next_page["status"] == "ok", next_page
    assert [
        item["path"] for item in next_page["records"][0]["entries"]
    ] == ["other.txt"]

    invalid_cases = [
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "include_logs": True,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "include_data_activation": True,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "log_offset": 0,
            },
            "unknown_field",
        ),
        (
            {"artifact_op": "bad", "artifact_mount": "workspace", "artifact_path": ""},
            "invalid_request",
        ),
        (
            {"artifact_op": "list", "artifact_path": ""},
            "missing_required_filter",
        ),
        (
            {"artifact_op": "list", "artifact_mount": "workspace"},
            "missing_required_filter",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "",
            },
            "path_invalid",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "data_short",
                "artifact_path": "",
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "data:0123456789abcdef",
                "artifact_path": "",
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "../workspace",
                "artifact_path": "",
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "/etc",
            },
            "path_invalid",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "../x",
            },
            "path_invalid",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "a\\b",
            },
            "path_invalid",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "a\x00b",
            },
            "path_invalid",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "a" * 1025,
            },
            "path_invalid",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "a" * 256,
            },
            "path_invalid",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_recursive": False,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_cursor": None,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_entry_limit": 10,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_offset": 0,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_byte_limit": 10,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_version": None,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_offset": -1,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_offset": True,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_byte_limit": 0,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_byte_limit": 65537,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_version": "a" * 63,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "read",
                "artifact_mount": "workspace",
                "artifact_path": "file.txt",
                "artifact_version": "A" * 64,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_recursive": 1,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_entry_limit": 0,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_entry_limit": 101,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_cursor": 123,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_cursor": "not*base64",
            },
            "invalid_cursor",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "artifact_cursor": cursor + "=",
            },
            "invalid_cursor",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "expected_data_plan_digest": "sha256:" + "a" * 64,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "expected_data_plan_digest": "A" * 64,
            },
            "invalid_request",
        ),
        (
            {
                "artifact_op": "list",
                "artifact_mount": "workspace",
                "artifact_path": "",
                "expected_data_plan_digest": "a" * 63,
            },
            "invalid_request",
        ),
    ]
    for fields, code in invalid_cases:
        result = _run_helper_request(
            module, _retrieval_request(fixture, **fields)
        )
        _assert_rejected(result, code)

    no_settings = _retrieval_request(
        fixture,
        artifact_op="list",
        artifact_mount="workspace",
        artifact_path="",
    )
    no_settings.pop("settings_path")
    _assert_rejected(
        _run_helper_request(module, no_settings),
        "missing_required_filter",
    )
    no_job = _retrieval_request(
        fixture,
        artifact_op="list",
        artifact_mount="workspace",
        artifact_path="",
    )
    no_job.pop("managed_job_id")
    _assert_rejected(
        _run_helper_request(module, no_job),
        "missing_required_filter",
    )
    artifact_without_op = _retrieval_request(
        fixture, artifact_mount="workspace"
    )
    _assert_rejected(
        _run_helper_request(module, artifact_without_op),
        "unknown_field",
    )
    cancel_with_new_field = lifecycle_request(
        "CANCEL",
        managed_job_id=fixture["job_id"],
        scheduler_id="42",
        partition="p1",
        log_offset=0,
    )
    _assert_rejected(
        module.run_request(
            json.dumps(cancel_with_new_field).encode("utf-8")
        ),
        "unknown_field",
    )


def test_artifact_fd_cleanup_on_success_and_errors(tmp_path):
    module = _load_helper_module()
    fixture = _retrieval_fixture(module, tmp_path, job_id="job-fd")
    workspace = fixture["workspace_dir"]
    (workspace / "file.txt").write_text("data", encoding="utf-8")
    (workspace / "link").symlink_to(workspace / "file.txt")
    before = len(os.listdir("/proc/self/fd"))
    requests = [
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
        ),
        _retrieval_request(
            fixture,
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="../x",
        ),
        _retrieval_request(
            fixture,
            artifact_op="read",
            artifact_mount="workspace",
            artifact_path="file.txt",
        ),
        _retrieval_request(
            fixture,
            artifact_op="read",
            artifact_mount="workspace",
            artifact_path="link",
        ),
        _retrieval_request(
            fixture,
            artifact_op="read",
            artifact_mount="workspace",
            artifact_path="missing",
        ),
        _retrieval_request(
            fixture,
            artifact_op="read",
            artifact_mount="workspace",
            artifact_path="../escape",
        ),
    ]
    for request in requests:
        _run_helper_request(module, request)
    after = len(os.listdir("/proc/self/fd"))
    assert after == before


def test_placement_helper_full_dispatch_and_srun_rejection(scheduler):
    scheduler.set_behavior("sbatch", stdout="12345;testcluster\n", exit_code=0)
    constraints = {
        **TEST_CONSTRAINTS,
        "constraint": "gpu&v100",
        "exclude": "gv003,gv004",
    }
    base_argv = submit_request()["sbatch_argv"]
    job_name_index = next(
        i for i, arg in enumerate(base_argv) if arg.startswith("--job-name=")
    )
    placement_argv = (
        base_argv[:job_name_index]
        + ["--constraint=gpu&v100", "--exclude=gv003,gv004"]
        + base_argv[job_name_index:]
    )

    _proc, result = scheduler.call(
        submit_request(argv=placement_argv, constraints=constraints)
    )
    assert result["status"] == "ok", result
    assert len(scheduler.invocations("sbatch")) == 1

    # TEST_ONLY with valid placement reaches fixed sbatch --test-only.
    test_argv = TEST_ONLY_ARGV[:-1] + [
        "--constraint=gpu&v100",
        "--exclude=gv003,gv004",
        "--test-only",
    ]
    scheduler.reset_log()
    _proc, result = scheduler.call(
        make_test_only_request(argv=test_argv, constraints=constraints)
    )
    assert result["status"] == "ok", result
    assert len(scheduler.invocations("sbatch")) == 1
    invocation = scheduler.invocations("sbatch")[0]
    assert "--test-only" in invocation["argv"]
    assert "--constraint=gpu&v100" in invocation["argv"]

    # Mutated constraints/argv fail before sbatch.
    bad_cases = [
        (submit_request(argv=placement_argv, constraints={**constraints, "constraint": "gpu"}), "constraint_mismatch"),
        (submit_request(argv=placement_argv, constraints={**constraints, "exclude": "gv003"}), "constraint_mismatch"),
        (
            submit_request(
                argv=[
                    "--constraint=v100" if arg == "--constraint=gpu&v100" else arg
                    for arg in placement_argv
                ],
                constraints=constraints,
            ),
            "constraint_mismatch",
        ),
        (submit_request(argv=base_argv, constraints=constraints), "constraint_mismatch"),
        (
            submit_request(
                argv=placement_argv,
                constraints=TEST_CONSTRAINTS,
            ),
            "constraint_mismatch",
        ),
        (
            submit_request(
                argv=[
                    "--exclude=none" if arg == "--exclude=gv003,gv004" else arg
                    for arg in placement_argv
                ],
                constraints=constraints,
            ),
            "invalid_option_value",
        ),
        (
            make_test_only_request(
                argv=test_argv, constraints={**constraints, "constraint": "gpu"}
            ),
            "constraint_mismatch",
        ),
        (
            make_test_only_request(
                argv=[
                    "--constraint=gpu" if arg == "--constraint=gpu&v100" else arg
                    for arg in test_argv
                ],
                constraints=constraints,
            ),
            "constraint_mismatch",
        ),
        # TEST_ONLY rejects the same srun placement leak as submit.
        (
            make_test_only_request(
                argv=test_argv,
                constraints=constraints,
                settings={
                    "COMPUTEMCP_SRUN_ARGS": (
                        "--ntasks-per-node=1\n--exclude=gv003"
                    )
                },
            ),
            "forbidden_option",
        ),
        (
            make_test_only_request(
                argv=test_argv,
                constraints=constraints,
                settings={
                    "COMPUTEMCP_SRUN_ARGS": (
                        "--ntasks-per-node=1\n--nodelist=gv001"
                    )
                },
            ),
            "forbidden_option",
        ),
        (
            make_test_only_request(
                argv=test_argv,
                constraints=constraints,
                settings={
                    "COMPUTEMCP_SRUN_ARGS": (
                        "--ntasks-per-node=1\n--constraint=gpu&v100"
                    )
                },
            ),
            "constraint_mismatch",
        ),
        (
            make_test_only_request(
                argv=test_argv,
                constraints=constraints,
                settings={
                    "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
                    "COMPUTEMCP_SBATCH_ARGS": "--nodes=1",
                },
            ),
            "invalid_settings",
        ),
        (
            make_test_only_request(
                argv=test_argv,
                constraints=constraints,
                settings={
                    "COMPUTEMCP_SRUN_ARGS": (
                        "--ntasks-per-node=1\n" + "a" * 32768
                    )
                },
            ),
            "request_too_large",
        ),
    ]
    for request, expected_code in bad_cases:
        scheduler.reset_log()
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (request, result)
        assert result["code"] == expected_code, (request, result)
        assert scheduler.invocations("sbatch") == []

    # Old-gateway TEST_ONLY shape (missing, empty or null settings carrier) is
    # rejected before any sbatch argv runs.
    for mutate, expected_code in (
        (lambda r: r.pop("settings"), "missing_field"),
        (lambda r: r.__setitem__("settings", {}), "invalid_settings"),
        (lambda r: r.__setitem__("settings", ""), "invalid_settings"),
        (lambda r: r.__setitem__("settings", None), "invalid_settings"),
    ):
        scheduler.reset_log()
        request = make_test_only_request(argv=test_argv, constraints=constraints)
        mutate(request)
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (request, result)
        assert result["code"] == expected_code, (request, result)
        assert scheduler.invocations("sbatch") == []

    # Placement copied into srun settings is rejected before sbatch.
    for srun_lines, expected_code in (
        ("--ntasks-per-node=1\n--exclude=gv003", "forbidden_option"),
        ("--ntasks-per-node=1\n--nodelist=gv001", "forbidden_option"),
        ("--ntasks-per-node=1\n--constraint=gpu&v100", "constraint_mismatch"),
    ):
        scheduler.reset_log()
        request = submit_request(argv=placement_argv, constraints=constraints)
        scheduler._managed_defaults(request)
        request["settings"]["COMPUTEMCP_SRUN_ARGS"] = srun_lines
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (srun_lines, result)
        assert result["code"] == expected_code, (srun_lines, result)
        assert scheduler.invocations("sbatch") == []


def test_operator_srun_constraint_helper_full_dispatch_and_leak_rejection(scheduler):
    scheduler.set_behavior("sbatch", stdout="12345;testcluster\n", exit_code=0)
    base_argv = submit_request()["sbatch_argv"]
    job_name_index = next(
        i for i, arg in enumerate(base_argv) if arg.startswith("--job-name=")
    )

    def build_request(sbatch_constraint, srun_constraints, constraints):
        argv = (
            base_argv[:job_name_index]
            + [f"--constraint={sbatch_constraint}"]
            + base_argv[job_name_index:]
        )
        request = submit_request(argv=argv, constraints=constraints)
        scheduler._managed_defaults(request)
        if srun_constraints is None:
            request["settings"]["COMPUTEMCP_SRUN_ARGS"] = "--ntasks-per-node=1"
        else:
            request["settings"]["COMPUTEMCP_SRUN_ARGS"] = "\n".join(
                ["--ntasks-per-node=1"] + srun_constraints
            )
        return request

    # Identical operator constraint on sbatch and srun succeeds.
    identical = build_request(
        "gpu",
        ["--constraint=gpu"],
        {
            **TEST_CONSTRAINTS,
            "constraint": "gpu",
            "srun_constraint": "gpu",
        },
    )
    _proc, result = scheduler.call(identical)
    assert result["status"] == "ok", result
    assert len(scheduler.invocations("sbatch")) == 1

    # Composed sbatch constraint with retained operator srun constraint works.
    scheduler.reset_log()
    scheduler.set_behavior("sbatch", stdout="12346;testcluster\n", exit_code=0)
    composed = build_request(
        "(gpu)&(v100)",
        ["--constraint=gpu"],
        {
            **TEST_CONSTRAINTS,
            "constraint": "(gpu)&(v100)",
            "srun_constraint": "gpu",
        },
    )
    _proc, result = scheduler.call(composed)
    assert result["status"] == "ok", result
    assert len(scheduler.invocations("sbatch")) == 1

    # Leaked agent-only/effective expression, duplicate, missing or hostlist
    # placement in srun is rejected before sbatch.
    composed_constraints = {
        **TEST_CONSTRAINTS,
        "constraint": "(gpu)&(v100)",
        "srun_constraint": "gpu",
    }
    rejected_cases = [
        (
            build_request(
                "(gpu)&(v100)",
                ["--constraint=v100"],
                composed_constraints,
            ),
            "constraint_mismatch",
        ),
        (
            build_request(
                "(gpu)&(v100)",
                ["--constraint=(gpu)&(v100)"],
                composed_constraints,
            ),
            "constraint_mismatch",
        ),
        (
            build_request(
                "(gpu)&(v100)",
                ["--constraint=gpu", "--constraint=v100"],
                composed_constraints,
            ),
            "constraint_mismatch",
        ),
        (
            build_request(
                "(gpu)&(v100)",
                None,
                composed_constraints,
            ),
            "constraint_mismatch",
        ),
        (
            build_request(
                "(gpu)&(v100)",
                ["--exclude=gv003"],
                composed_constraints,
            ),
            "forbidden_option",
        ),
        (
            build_request(
                "(gpu)&(v100)",
                ["--nodelist=gv001"],
                composed_constraints,
            ),
            "forbidden_option",
        ),
        (
            build_request(
                "gpu",
                ["--constraint=gpu"],
                {**TEST_CONSTRAINTS, "constraint": "gpu"},
            ),
            "constraint_mismatch",
        ),
    ]
    for request, expected_code in rejected_cases:
        scheduler.reset_log()
        _proc, result = scheduler.call(request)
        assert result["status"] == "rejected", (request, result)
        assert result["code"] == expected_code, (request, result)
        assert scheduler.invocations("sbatch") == []


    # TEST_ONLY verifies the operator srun constraint and rejects the same
    # leaked srun constraint as submit.
    test_argv = TEST_ONLY_ARGV[:-1] + [
        "--constraint=gpu",
        "--test-only",
    ]
    test_constraints = {
        **TEST_CONSTRAINTS,
        "constraint": "gpu",
        "srun_constraint": "gpu",
    }
    scheduler.reset_log()
    scheduler.set_behavior("sbatch", stdout="12347;testcluster\n", exit_code=0)
    _proc, result = scheduler.call(
        make_test_only_request(
            argv=test_argv,
            constraints=test_constraints,
            settings={
                "COMPUTEMCP_SRUN_ARGS": (
                    "--ntasks-per-node=1\n--constraint=gpu"
                )
            },
        )
    )
    assert result["status"] == "ok", result
    assert len(scheduler.invocations("sbatch")) == 1
    for settings, expected_code in (
        (
            {
                "COMPUTEMCP_SRUN_ARGS": (
                    "--ntasks-per-node=1\n--constraint=v100"
                )
            },
            "constraint_mismatch",
        ),
        (
            {"COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1"},
            "constraint_mismatch",
        ),
        (
            {
                "COMPUTEMCP_SRUN_ARGS": (
                    "--ntasks-per-node=1\n--constraint=gpu\n--constraint=gpu"
                )
            },
            "constraint_mismatch",
        ),
    ):
        scheduler.reset_log()
        _proc, result = scheduler.call(
            make_test_only_request(
                argv=test_argv,
                constraints=test_constraints,
                settings=settings,
            )
        )
        assert result["status"] == "rejected", (settings, result)
        assert result["code"] == expected_code, (settings, result)
        assert scheduler.invocations("sbatch") == []
