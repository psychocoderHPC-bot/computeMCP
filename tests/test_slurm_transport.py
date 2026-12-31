# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Direct and single-channel typed Slurm transport tests.

Acceptance coverage: T01 (fixed helper argv/clean env/stdin, no shell), T02
(direct and MaxSessions=1 mux with live PTY, inspect/test/submit/observe/
cancel/disconnect), T03 (old helper/v2 peers return unsupported with zero
remote commands; TEST_ONLY never downgrades to submit), T04 (bundle/helper
revision and fixed path), I04 (malformed/truncated/oversize/timeout fail
closed, no cache, process cleanup) and D04 (TEST_ONLY is distinct and never
touches JobManager).  E01 is covered at the transport boundary: separate
clients never share cached results or data.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import contextlib
import json
import os
import pwd
import re
import shlex
import shutil
import socket
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from compute_mcp import bundle as bundle_module
from compute_mcp import jobs as jobs_module
from compute_mcp.bundle import (
    CapabilitySet,
    InspectFilters,
    InspectRequest,
    LifecycleRequest,
    RemoteResult,
    SlurmOpsTransport,
    TestConstraints,
    TestOnlyRequest,
    TransportClient,
    load_bundle,
    load_bundle_manifest,
    slurm_ops_helper_argv,
)
from compute_mcp.config import (
    BundleConfig,
    ContainerConfig,
    TargetConfig,
    TransportConfig,
    parse_config,
)
from compute_mcp.ssh_backend import (
    HelperTimeout,
    HelperTruncated,
    HelperUnavailable,
    MuxLimits,
    MuxTransportError,
    RouteMuxTransport,
    build_helper_command,
    helper_environment,
    run_helper,
)
from compute_mcp.mux import TYPED_OPERATIONS, Multiplexer
from compute_mcp.tunnel import mux_helper_argv
from fakes.slurm_ops import (
    Barrier,
    DuplicateFrameError,
    HarnessTimeoutError,
    MuxTestHarness,
    SessionLimitExceeded,
)

PLAN_DIGEST = "sha256:" + "a" * 64
RENDERER_REVISION = "computemcp-slurm-renderer-v3"
TRUSTED_SCRIPT = b"#!/bin/bash\necho trusted-test-only-script\n"
TEST_CONSTRAINTS = TestConstraints(
    account="proj",
    partition="gpu-long",
    qos="normal",
    time_minutes=10,
    nodes=1,
    gpus_per_node=1,
    cpus_per_node=24,
    mem_mib_per_node=64000,
)
TEST_ARGV = (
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
)
SUBMIT_ARGV = (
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
)
TEST_ARGV_NO_ACCOUNT = tuple(
    arg for arg in TEST_ARGV if not arg.startswith("--account")
)
TEST_ARGV_NO_QOS = tuple(
    arg for arg in TEST_ARGV if not arg.startswith("--qos")
)
TEST_ARGV_NO_ACCOUNT_QOS = tuple(
    arg
    for arg in TEST_ARGV
    if not arg.startswith("--account") and not arg.startswith("--qos")
)
SUBMIT_ARGV_NO_ACCOUNT_QOS = tuple(
    arg
    for arg in SUBMIT_ARGV
    if not arg.startswith("--account") and not arg.startswith("--qos")
)
SETTINGS_STATE_DIR = "/scratch/agent/rosi/state/jobs/job-1"
SETTINGS_PATH = SETTINGS_STATE_DIR + "/srun-rosi.settings"
SETTINGS_QUEUE = "q1"
SETTINGS_ENVIRONMENT = "dev"
SETTINGS_GENERATION = "a" * 64
SETTINGS_RECIPE_REVISION = "sha256:" + SETTINGS_GENERATION
SETTINGS_DEPLOYMENT_ID = (
    "rosi/queues/" + SETTINGS_QUEUE + "/environments/" + SETTINGS_ENVIRONMENT
)


def _managed_settings_for_storage(
    storage_root: str, job_id: str = "job-1"
) -> dict[str, str]:
    from compute_mcp.slurm_policy import (
        build_helper_revision,
        build_setup_digest_from_hooks,
    )

    state_dir = f"{storage_root}/rosi/state/jobs/{job_id}"
    environment_dir = f"{storage_root}/{SETTINGS_DEPLOYMENT_ID}"
    image_dir = f"{environment_dir}/images/{SETTINGS_GENERATION}"
    return {
        "COMPUTEMCP_SYSTEM": "rosi",
        "COMPUTEMCP_STORAGE_ROOT": storage_root,
        "COMPUTEMCP_STATE_DIR": state_dir,
        "COMPUTEMCP_JOB_ID": job_id,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "agent",
        "COMPUTEMCP_QUEUE": SETTINGS_QUEUE,
        "COMPUTEMCP_ENVIRONMENT": SETTINGS_ENVIRONMENT,
        "COMPUTEMCP_DEPLOYMENT_ID": SETTINGS_DEPLOYMENT_ID,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": SETTINGS_RECIPE_REVISION,
        "COMPUTEMCP_ENVIRONMENT_DIR": environment_dir,
        "COMPUTEMCP_IMAGE_DIR": image_dir,
        "COMPUTEMCP_SANDBOX_DIR": f"{image_dir}/sandbox",
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": (
            f"{environment_dir}/writable/{SETTINGS_GENERATION}/agents/agent/sandbox"
        ),
        "COMPUTEMCP_HOME_BASE": f"{storage_root}-homes/{SETTINGS_DEPLOYMENT_ID}",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_BUILD_REVISION": "0",
        "COMPUTEMCP_BUILD_SETUP_DIGEST": build_setup_digest_from_hooks(
            "login", ()
        ),
        "COMPUTEMCP_BUILD_HELPER_REVISION": build_helper_revision(),
        "COMPUTEMCP_GPU_VENDORS": "",
        "COMPUTEMCP_NODES": "1",
        "COMPUTEMCP_MAX_NODES": "1",
        "COMPUTEMCP_CPUS_PER_NODE": "24",
        "COMPUTEMCP_GPUS_PER_NODE": "1",
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": "64000",
        "COMPUTEMCP_SBATCH_ARGS": "\n".join(
            arg
            for arg in SUBMIT_ARGV
            if not (
                arg.startswith("--job-name=")
                or arg == "--parsable"
            )
        ),
        "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
    }


MANAGED_SETTINGS = _managed_settings_for_storage("/scratch/agent")


def _write_deployment_manifest(settings: dict[str, str]) -> None:
    from compute_mcp.slurm_policy import source_identity_for

    image_dir = Path(settings["COMPUTEMCP_IMAGE_DIR"])
    image_dir.mkdir(parents=True, exist_ok=True)
    runtime = settings.get("COMPUTEMCP_CONTAINER_RUNTIME", "")
    image = settings.get("COMPUTEMCP_IMAGE", "")
    manifest = {
        "format_version": 2,
        "target": settings["COMPUTEMCP_SYSTEM"],
        "queue": settings["COMPUTEMCP_QUEUE"],
        "environment": settings["COMPUTEMCP_ENVIRONMENT"],
        "deployment_id": settings["COMPUTEMCP_DEPLOYMENT_ID"],
        "generation": image_dir.name,
        "recipe_build_revision": settings["COMPUTEMCP_RECIPE_BUILD_REVISION"],
        "root_mode": settings["COMPUTEMCP_ROOT_MODE"],
        "container_user": settings["COMPUTEMCP_SSH_USER"],
        "gpus": [
            value
            for value in settings.get("COMPUTEMCP_GPU_VENDORS", "").split(",")
            if value
        ],
        "runtime": runtime,
        "image": image,
        "architecture": settings.get("COMPUTEMCP_ARCHITECTURE", ""),
        "build_location": settings.get("COMPUTEMCP_BUILD_LOCATION", "login"),
        "build_manifest_version": 2,
        "source_identity": source_identity_for(
            settings["COMPUTEMCP_ROOT_MODE"], image=image
        ),
        "source_identity_verified": False,
        "build_setup_digest": settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        "build_helper_revision": settings["COMPUTEMCP_BUILD_HELPER_REVISION"],
        "build_revision": settings["COMPUTEMCP_BUILD_REVISION"],
    }
    (image_dir / "manifest.json").write_text(
        json.dumps(manifest), encoding="utf-8"
    )


def _target(tmp_path: Path, *, deploy_dir: str = "/scratch/agent/bundle") -> TargetConfig:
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
        bundle=BundleConfig(
            source="computemcp-container", deploy_dir=deploy_dir
        ),
    )


def _inspect(request_id: str = "req-inspect", kind: str = "partitions") -> InspectRequest:
    return InspectRequest(
        request_id=request_id,
        op="INSPECT",
        kind=kind,
        filters=InspectFilters(partition="gpu-long"),
        timeout_s=10,
        max_output_bytes=262144,
    )


def _test_only(request_id: str = "req-test", **overrides) -> TestOnlyRequest:
    values = dict(
        request_id=request_id,
        op="TEST_ONLY",
        plan_digest=PLAN_DIGEST,
        renderer_revision=RENDERER_REVISION,
        sbatch_argv=TEST_ARGV,
        sbatch_script=TRUSTED_SCRIPT,
        constraints=TEST_CONSTRAINTS,
        settings={"COMPUTEMCP_SRUN_ARGS": ""},
    )
    values.update(overrides)
    return TestOnlyRequest(**values)


def _submit(request_id: str = "req-submit", **overrides) -> LifecycleRequest:
    values = dict(
        request_id=request_id,
        op="SUBMIT",
        plan_digest=PLAN_DIGEST,
        managed_job_id="job-1",
        scheduler_id=None,
        rounded_walltime_minutes=10,
        sbatch_argv=SUBMIT_ARGV,
        sbatch_script=TRUSTED_SCRIPT,
        renderer_revision=RENDERER_REVISION,
        constraints=TEST_CONSTRAINTS,
        partition=TEST_CONSTRAINTS.partition,
        settings=MANAGED_SETTINGS,
        settings_path=SETTINGS_PATH,
        timeout_s=30,
    )
    values.update(overrides)
    return LifecycleRequest(**values)


def _observe(request_id: str = "req-observe") -> LifecycleRequest:
    return LifecycleRequest(
        request_id=request_id,
        op="OBSERVE",
        plan_digest=PLAN_DIGEST,
        managed_job_id="job-1",
        scheduler_id="12345",
        partition="gpu-long",
    )


def _cancel(request_id: str = "req-cancel") -> LifecycleRequest:
    return LifecycleRequest(
        request_id=request_id,
        op="CANCEL",
        plan_digest=PLAN_DIGEST,
        managed_job_id="job-1",
        scheduler_id="12345",
        partition="gpu-long",
    )


def _response(result: RemoteResult) -> bytes:
    return json.dumps(result.to_dict(), sort_keys=True).encode("utf-8")


def _ok_response(
    *,
    code: str = "ok",
    records=(),
    parser_version: str = "fake-1",
    remote_cost: int = 1,
) -> bytes:
    return json.dumps(
        {
            "status": "ok",
            "code": code,
            "records": list(records),
            "observed_at": "2023-11-14T22:13:20Z",
            "parser_version": parser_version,
            "remote_cost": remote_cost,
        }
    ).encode("utf-8")


# ---------------------------------------------------------------------------
# Local process/fake connection helpers (no network, no real SSH)
# ---------------------------------------------------------------------------


class _LocalStdin:
    def __init__(self, stream) -> None:
        self._stream = stream

    def write(self, data: bytes) -> None:
        self._stream.write(data)

    async def drain(self) -> None:
        await self._stream.drain()

    def write_eof(self) -> None:
        write_eof = getattr(self._stream, "write_eof", None)
        if callable(write_eof):
            write_eof()
        else:
            self._stream.close()

    def close(self) -> None:
        self._stream.close()

    async def wait_closed(self) -> None:
        with contextlib.suppress(Exception):
            await self._stream.wait_closed()


class _LocalProcess:
    def __init__(self, process) -> None:
        self._process = process
        self.stdin = _LocalStdin(process.stdin)
        self.stdout = process.stdout
        self.stderr = process.stderr
        self.exit_status: int | None = None
        self.terminated = False
        self.killed = False

    def terminate(self) -> None:
        self.terminated = True
        if self._process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                self._process.terminate()

    def kill(self) -> None:
        self.killed = True
        if self._process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                self._process.kill()

    def close(self) -> None:
        self.kill()

    async def wait_closed(self) -> None:
        if self._process.returncode is None:
            await self._process.wait()
        self.exit_status = self._process.returncode


class _LocalHelperConnection:
    """Run the fixed helper command locally with the exact env it requests."""

    def __init__(self) -> None:
        self.commands: list[str] = []
        self.argvs: list[tuple[str, ...]] = []
        self.envs: list[dict[str, str]] = []
        self.processes: list[_LocalProcess] = []
        self.closed = False
        self.channel_error: Exception | None = None

    def is_closed(self) -> bool:
        return self.closed

    async def create_process(self, command, **kwargs):
        self.commands.append(command)
        if self.channel_error is not None:
            raise self.channel_error
        tokens = shlex.split(command)
        if tokens[:2] != ["/usr/bin/env", "-i"]:
            raise AssertionError(f"helper command is not env -i: {tokens}")
        env: dict[str, str] = {}
        index = 2
        while index < len(tokens):
            key, sep, value = tokens[index].partition("=")
            if sep and re.match(r"^[A-Z_][A-Z0-9_]*$", key):
                env[key] = value
                index += 1
                continue
            break
        argv = tuple(tokens[index:])
        self.envs.append(env)
        self.argvs.append(argv)
        process = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        wrapped = _LocalProcess(process)
        self.processes.append(wrapped)
        return wrapped


def _make_t01_tools(tmp_path: Path) -> tuple[Path, Path]:
    """Create fixed fake scheduler tools with a shared deterministic log."""
    tools_dir = tmp_path / "tools"
    tools_dir.mkdir()
    log_path = tmp_path / "tools.log"
    source = f"""#!{sys.executable}
import base64, json, os, sys
LOG = {str(log_path)!r}
TOOL = os.path.basename(sys.argv[0])
ARGV = sys.argv[1:]
STDIN = sys.stdin.buffer.read()
ENTRY = {{
    "tool": TOOL,
    "argv": ARGV,
    "stdin": base64.b64encode(STDIN).decode("ascii"),
    "env": dict(os.environ),
    "cwd": os.getcwd(),
}}
with open(LOG, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(ENTRY, sort_keys=True) + "\\n")
if TOOL == "sinfo":
    sys.stdout.write(
        "gpu-node1|gpu-long*|up|01:00:00|2|idle|96|256000|gpu:a100:4|gpu,volta\\n"
    )
    sys.stdout.flush()
    raise SystemExit(0)
if TOOL == "sbatch":
    if "--test-only" in ARGV:
        sys.stdout.write("sbatch: Job validation passed (test-only)\\n")
        sys.stdout.flush()
        raise SystemExit(0)
    with open(LOG + ".real-submit", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(ARGV) + "\\n")
    raise SystemExit(99)
raise SystemExit(2)
"""
    for tool in ("sinfo", "sbatch", "scancel"):
        path = tools_dir / tool
        path.write_text(source, encoding="utf-8")
        path.chmod(0o755)
    return tools_dir, log_path


def _read_tool_log(log_path: Path) -> list[dict]:
    if not log_path.exists():
        return []
    return [
        json.loads(line)
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


# ---------------------------------------------------------------------------


def _scheduler_env(tools_dir):
    return {
        "PATH": f"{tools_dir}:/usr/local/bin:/usr/bin:/bin",
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
        "HOME": pwd.getpwuid(os.getuid()).pw_dir,
    }

# T01: fixed helper argv, clean env, typed stdin, no shell
# ---------------------------------------------------------------------------


async def test_t01_direct_transport_invokes_fixed_helper_with_clean_env_and_typed_stdin(
    tmp_path,
):
    tools_dir, log_path = _make_t01_tools(tmp_path)
    bundle_dir = (
        Path(bundle_module.__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
    )
    target = _target(tmp_path, deploy_dir=str(bundle_dir))
    connection = _LocalHelperConnection()
    manifest = load_bundle_manifest("computemcp-container")
    client = SlurmOpsTransport(
        target,
        connection=connection,
        tools_dir=str(tools_dir),
        timeout=20.0,
    )
    result = await client.inspect(target, _inspect("t01-inspect"))
    assert result.status == "ok", result
    assert result.code == "ok"
    assert result.parser_version == "sinfo-delimited-v2"
    assert result.records and result.records[0]["partition"] == "gpu-long"

    helper_command = connection.commands[0]
    tokens = shlex.split(helper_command)
    assert tokens[:2] == ["/usr/bin/env", "-i"]
    env_assignments = dict(
        token.split("=", 1) for token in tokens[2:] if "=" in token and token.split("=", 1)[0].isupper()
    )
    assert set(env_assignments) == {
        "PATH",
        "LANG",
        "LC_ALL",
        "COMPUTEMCP_SLURM_TOOLS_DIR",
    }
    assert env_assignments["PATH"] == (
        f"{tools_dir}:/usr/local/bin:/usr/bin:/bin"
    )
    assert env_assignments["LANG"] == "C"
    assert env_assignments["LC_ALL"] == "C"
    assert env_assignments["COMPUTEMCP_SLURM_TOOLS_DIR"] == str(tools_dir)
    assert connection.argvs[0] == (
        "python3",
        str(bundle_dir / "computemcp-slurm-ops.py"),
    )
    # Request data is never interpolated into argv/environment/command text.
    assert "t01-inspect" not in helper_command
    assert "gpu-long" not in helper_command
    assert "bash" not in helper_command
    assert " -c " not in helper_command

    records = _read_tool_log(log_path)
    assert len(records) == 1
    sinfo = records[0]
    assert sinfo["tool"] == "sinfo"
    assert sinfo["argv"] == [
        "-h",
        "-N",
        "-a",
        "-o",
        "%N|%P|%a|%l|%D|%T|%c|%m|%G|%f",
    ]
    assert sinfo["env"] == _scheduler_env(tools_dir)
    assert Path(sinfo["cwd"]).resolve() == bundle_dir.resolve()
    assert sinfo["stdin"] == ""

    # TEST_ONLY uses the same fixed helper and never submits.
    test_result = await client.test_only(target, _test_only("t01-test"))
    assert test_result.status == "ok", test_result
    assert test_result.code == "test_passed"
    assert test_result.records and test_result.records[0]["submitted"] is False
    assert test_result.records[0]["test_only"] is True
    assert test_result.records[0]["plan_digest"] == PLAN_DIGEST
    assert test_result.records[0]["renderer_revision"] == manifest.renderer_revision
    assert not (Path(str(log_path) + ".real-submit")).exists()
    records = _read_tool_log(log_path)
    assert [entry["tool"] for entry in records] == ["sinfo", "sbatch"]
    sbatch = records[1]
    assert sbatch["argv"] == list(TEST_ARGV)
    assert sbatch["env"] == _scheduler_env(tools_dir)
    assert base64.b64decode(sbatch["stdin"]) == TRUSTED_SCRIPT
    assert "--wrap" not in sbatch["argv"]
    assert all("SLURM_" not in key and "SBATCH_" not in key for key in sbatch["env"])


def test_t01_helper_environment_rejects_hostile_overrides(tmp_path):
    tools_dir = tmp_path / "slurm-tools"
    tools_dir.mkdir()
    env = helper_environment(tools_dir=str(tools_dir))
    assert env == {
        "PATH": f"{tools_dir}:/usr/local/bin:/usr/bin:/bin",
        "LANG": "C",
        "LC_ALL": "C",
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools_dir),
    }
    for hostile in (
        {"LD_PRELOAD": "/tmp/x.so"},
        {"SLURM_CONF": "/tmp/x"},
        {"SBATCH_OPTIONS": "--wrap=evil"},
        {"PATH": "/tmp/evil:/usr/bin"},
    ):
        with pytest.raises(HelperUnavailable):
            helper_environment(extra=hostile)
    with pytest.raises(HelperUnavailable):
        helper_environment(tools_dir="relative/path")
    command = build_helper_command(
        ("python3", "/scratch/bundle/computemcp-slurm-ops.py"), env=env
    )
    assert "bash" not in command
    assert "python3" in command and "computemcp-slurm-ops.py" in command


def test_t01_helper_environment_accepts_site_path_and_slurm_conf(tmp_path):
    tools_dir = tmp_path / "slurm-tools"
    site = tmp_path / "site-bin"
    wrappers = tmp_path / "wrappers"
    tools_dir.mkdir()
    site.mkdir()
    wrappers.mkdir()
    site_path = f"{site}:{wrappers}"
    env = helper_environment(
        tools_dir=str(tools_dir),
        extra={
            "COMPUTEMCP_SLURM_PATH": site_path,
            "COMPUTEMCP_SLURM_CONF": "/etc/slurm/site-slurm.conf",
        },
    )
    assert env == {
        "PATH": (
            f"{tools_dir}:{site}:{wrappers}:"
            "/usr/local/bin:/usr/bin:/bin"
        ),
        "LANG": "C",
        "LC_ALL": "C",
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools_dir),
        "COMPUTEMCP_SLURM_PATH": site_path,
        "COMPUTEMCP_SLURM_CONF": "/etc/slurm/site-slurm.conf",
    }
    for bad in (
        {"COMPUTEMCP_SLURM_PATH": "relative/bin"},
        {"COMPUTEMCP_SLURM_PATH": "/opt/a::/opt/b"},
        {"COMPUTEMCP_SLURM_PATH": "/opt/../etc"},
        {"COMPUTEMCP_SLURM_CONF": "slurm.conf"},
        {"COMPUTEMCP_SLURM_CONF": "/etc/../slurm.conf"},
        {"COMPUTEMCP_SLURM_CONF": "/etc/slurm.conf\n"},
    ):
        with pytest.raises(HelperUnavailable):
            helper_environment(extra=bad)


class _EnvironmentCapturingConnection:
    def __init__(self):
        self.commands = []

    def is_closed(self):
        return False

    async def create_process(self, command, **kwargs):
        self.commands.append(command)
        raise OSError("stop after command capture")


async def test_route_mux_transport_launches_helper_with_clean_configured_env(
    tmp_path,
):
    tools_dir = tmp_path / "slurm-tools"
    site = tmp_path / "site-bin"
    tools_dir.mkdir()
    site.mkdir()
    env = helper_environment(
        tools_dir=str(tools_dir),
        extra={
            "COMPUTEMCP_SLURM_PATH": str(site),
            "COMPUTEMCP_SLURM_CONF": "/etc/slurm/site-slurm.conf",
        },
    )
    connection = _EnvironmentCapturingConnection()
    transport = RouteMuxTransport(
        connection, ("python3", "/bundle/computemcp-mux.py"), env=env
    )
    with pytest.raises(MuxTransportError):
        await transport.start()
    assert len(connection.commands) == 1
    command = connection.commands[0]
    tokens = shlex.split(command)
    assert tokens[:2] == ["/usr/bin/env", "-i"]
    assignments = dict(
        token.split("=", 1)
        for token in tokens[2:]
        if "=" in token and token.split("=", 1)[0].isupper()
    )
    assert assignments["PATH"] == (
        f"{tools_dir}:{site}:/usr/local/bin:/usr/bin:/bin"
    )
    assert assignments["COMPUTEMCP_SLURM_TOOLS_DIR"] == str(tools_dir)
    assert assignments["COMPUTEMCP_SLURM_PATH"] == str(site)
    assert assignments["COMPUTEMCP_SLURM_CONF"] == "/etc/slurm/site-slurm.conf"
    assert "SLURM_CONF" not in assignments
    assert "python3" in tokens
    assert "/bundle/computemcp-mux.py" in tokens


# ---------------------------------------------------------------------------
# T02: MaxSessions=1 mux with live PTY and the full typed lifecycle
# ---------------------------------------------------------------------------


async def test_t02_mux_max_sessions_one_full_lifecycle_with_live_pty(mux_harness):
    harness = mux_harness
    helper = harness.helper
    helper.set_result(
        "INSPECT",
        status="ok",
        code="ok",
        records=[{"partition": "gpu-long", "node": "gpu-node1"}],
        observed_at="2023-11-14T22:13:20Z",
        parser_version="sinfo-delimited-v2",
        remote_cost=1,
    )
    helper.set_result(
        "TEST_ONLY",
        status="ok",
        code="test_passed",
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0,
                "plan_digest": PLAN_DIGEST,
                "renderer_revision": RENDERER_REVISION,
                "diagnostics": [],
            }
        ],
        observed_at="2023-11-14T22:13:20Z",
        parser_version="sbatch-delimited-v1",
        remote_cost=1,
    )
    helper.set_result(
        "SUBMIT",
        status="ok",
        code="submitted",
        records=[
            {
                "scheduler_id": "12345",
                "cluster": "testcluster",
                "managed_job_id": "job-1",
                "plan_digest": PLAN_DIGEST,
            }
        ],
        observed_at="2023-11-14T22:13:20Z",
        parser_version="sbatch-delimited-v1",
        remote_cost=1,
    )
    helper.set_result(
        "OBSERVE",
        status="ok",
        code="ok",
        records=[{"scheduler_id": "12345", "state": "RUNNING"}],
        observed_at="2023-11-14T22:13:20Z",
        parser_version="squeue-delimited-v1",
        remote_cost=1,
    )
    helper.set_result(
        "CANCEL",
        status="ok",
        code="cancel_requested",
        records=[{"scheduler_id": "12345", "cancel_requested": True}],
        observed_at="2023-11-14T22:13:20Z",
        parser_version="scancel-v1",
        remote_cost=1,
    )
    await harness.open_route("login")
    mux = await harness.open_mux(route="login")
    assert mux.negotiated_protocol == 3
    client = SlurmOpsTransport("rosi", session=mux)
    target = "rosi"

    inspect_result = await client.inspect(target, _inspect("t02-inspect"))
    assert inspect_result.status == "ok"
    assert helper.real_submissions == 0

    test_result = await client.test_only(target, _test_only("t02-test"))
    assert test_result.status == "ok"
    assert test_result.code == "test_passed"
    assert helper.real_submissions == 0
    assert helper.test_only_requests == 1
    assert helper.test_only_without_flag == 0

    submit_result = await client.lifecycle(target, _submit("t02-submit"))
    assert submit_result.status == "ok"
    assert submit_result.code == "submitted"
    assert helper.real_submissions == 1
    assert helper.submission_requests == 1
    submit_request = [
        req for req in helper.requests if req.get("op") == "SUBMIT"
    ][-1]
    assert set(submit_request) == {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "managed_job_id",
        "scheduler_id",
        "rounded_walltime_minutes",
        "renderer_revision",
        "sbatch_argv",
        "sbatch_script",
        "constraints",
        "settings",
        "settings_path",
        "timeout_s",
        "partition",
        "cluster",
        "site_user",
        "accounting_lookback_seconds",
        "use_site_account",
        "use_site_qos",
    }
    assert submit_request["use_site_account"] is False
    assert submit_request["use_site_qos"] is False
    assert submit_request["partition"] == "gpu-long"
    assert submit_request["constraints"] == {
        "account": "proj",
        "partition": "gpu-long",
        "qos": "normal",
        "time_minutes": 10,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 24,
        "mem_mib_per_node": 64000,
        "use_site_account": False,
        "use_site_qos": False,
    }
    assert submit_request["protocol_version"] == 1
    assert submit_request["sbatch_argv"] == list(SUBMIT_ARGV)
    assert base64.b64decode(submit_request["sbatch_script"]) == TRUSTED_SCRIPT

    observe_result = await client.lifecycle(target, _observe("t02-observe"))
    assert observe_result.status == "ok"
    assert observe_result.records[0]["state"] == "RUNNING"
    cancel_result = await client.lifecycle(target, _cancel("t02-cancel"))
    assert cancel_result.status == "ok"
    assert cancel_result.code == "cancel_requested"

    # A live PTY on a separate container route does not disturb the single
    # login session; the login route still has exactly one session.
    await harness.open_route("container")
    pty = await harness.open_pty(route="container")
    await pty.write("id\n")
    assert await pty.read() == b"id\n"
    assert harness.active_sessions == 2  # one per route, never two on login
    assert harness.second_session_detected is False

    await harness.disconnect("login")
    assert mux.is_open is False
    closed_result = await client.inspect(target, _inspect("t02-after-close"))
    assert closed_result.status == "unavailable"
    assert closed_result.code == "route_not_connected"
    await pty.close()
    await harness.disconnect("container")
    await harness.close()

    assert harness.sessions_opened == 2
    assert harness.sessions_attempted == 2
    assert harness.second_session_detected is False
    assert harness.leaked_streams == 0
    assert harness.leaked_processes == 0
    assert harness.duplicate_frames == 0
    harness.assert_clean()
    assert helper.real_submissions == 1
    assert helper.submission_requests == 1
    assert [cmd.command for cmd in harness.commands] == [
        "INSPECT",
        "TEST_ONLY",
        "SUBMIT",
        "OBSERVE",
        "CANCEL",
    ]
    for command in harness.commands:
        assert command.argv[0] == "computemcp-mux.py"
        assert command.argv[1] == command.command
        assert command.raw["transport"] == "mux"


async def test_t02_direct_max_sessions_one_never_opens_second_session(mux_harness):
    harness = mux_harness
    helper = harness.helper
    helper.set_result(
        "INSPECT",
        status="ok",
        code="ok",
        records=[{"partition": "gpu-long"}],
        parser_version="sinfo-delimited-v2",
        remote_cost=1,
    )
    helper.set_result(
        "TEST_ONLY",
        status="ok",
        code="test_passed",
        records=[{"submitted": False, "test_only": True, "exit_status": 0}],
        parser_version="sbatch-delimited-v1",
        remote_cost=1,
    )
    await harness.open_route("login")
    direct = await harness.open_direct(route="login")
    client = TransportClient("rosi", session=direct)
    inspect_result = await client.inspect("rosi", _inspect("t02-direct-inspect"))
    assert inspect_result.status == "ok"
    test_result = await client.test_only("rosi", _test_only("t02-direct-test"))
    assert test_result.status == "ok"
    assert helper.real_submissions == 0
    # The direct channel holds the route's only session; a second session on
    # the same connection is refused rather than opened.
    with pytest.raises(SessionLimitExceeded):
        await harness.open_pty(route="login")
    assert harness.second_session_detected is True
    # The container route is separate and still works.
    await harness.open_route("container")
    pty = await harness.open_pty(route="container")
    await pty.write("echo ok\n")
    assert await pty.read() == b"echo ok\n"
    await direct.close()
    await harness.disconnect("login")
    assert inspect_result.status == "ok"
    # Direct harness records the fixed helper path and clean env.
    commands = [cmd for cmd in harness.commands if cmd.raw.get("transport") == "direct"]
    assert [cmd.command for cmd in commands] == ["INSPECT", "TEST_ONLY"]
    for command in commands:
        assert command.argv[0] == str(helper.script_path)
        assert command.argv[1] == command.command
        assert command.env.get("LANG") == "C"
        command.assert_clean_env()
    await pty.close()
    await harness.disconnect("container")
    await harness.close()
    harness.assert_clean(allow=("second_session",))
    assert harness.leaked_streams == 0
    assert helper.real_submissions == 0


# ---------------------------------------------------------------------------
# T03: old helper / v2 peers fail closed with no remote command
# ---------------------------------------------------------------------------


async def test_t03_v2_session_is_rejected_without_remote_commands(
    mux_harness_factory,
):
    from fakes.slurm_ops import UnsupportedProtocolError

    harness = mux_harness_factory("old-helper", protocol=2)
    await harness.open_route("login")
    with pytest.raises(UnsupportedProtocolError):
        await harness.open_mux(route="login")
    # Protocol-2 peers are rejected during negotiation: no helper invocation,
    # no typed request and no recorded remote command.
    assert harness.helper.requests == []
    assert harness.helper.real_submissions == 0
    assert harness.helper.submission_requests == 0
    assert harness.commands == []
    await harness.disconnect("login")
    await harness.close()
    harness.assert_clean(allow=("bad_version",))


async def test_t03_direct_old_helper_capability_returns_unsupported_without_call(
    mux_harness_factory,
):
    harness = mux_harness_factory("old-direct", protocol=2)
    await harness.open_route("login")
    direct = await harness.open_direct(route="login")
    client = SlurmOpsTransport("rosi", session=direct)
    caps = client.capabilities("rosi")
    assert caps.operations == frozenset()
    assert caps.reason == "unsupported_capability"
    result = await client.test_only("rosi", _test_only("t03-old-direct"))
    assert result.status == "unsupported"
    assert result.code == "unsupported_capability"
    assert harness.helper.requests == []
    assert harness.helper.real_submissions == 0
    assert harness.commands == []
    await direct.close()
    await harness.disconnect("login")
    await harness.close()
    harness.assert_clean()


async def test_t03_test_only_missing_flag_or_mixed_op_never_downgrades_to_submit(
    mux_harness,
):
    harness = mux_harness
    await harness.open_route("login")
    mux = await harness.open_mux(route="login")
    client = SlurmOpsTransport("rosi", session=mux)
    argv = tuple(arg for arg in TEST_ARGV if arg != "--test-only")
    missing = await client.test_only(
        "rosi",
        _test_only(
            "t03-noflag",
            sbatch_argv=argv,
        ),
    )
    assert missing.status == "rejected"
    assert missing.code == "test_only_required"
    mixed = await client.test_only(
        "rosi", _test_only("t03-mixed", op="SUBMIT")
    )
    assert mixed.status == "unsupported"
    assert mixed.code == "unsupported_operation"
    # A LifecycleRequest claiming TEST_ONLY is rejected before any RPC.
    lifecycle_mixed = await client.lifecycle(
        "rosi",
        LifecycleRequest(request_id="t03-lifecycle-mixed", op="TEST_ONLY"),
    )
    assert lifecycle_mixed.status == "unsupported"
    assert lifecycle_mixed.code == "unsupported_operation"
    assert harness.helper.requests == []
    assert harness.helper.submission_requests == 0
    assert harness.helper.real_submissions == 0
    assert harness.commands == []
    await harness.close()
    harness.assert_clean()


# ---------------------------------------------------------------------------
# Renderer revision alignment (policy / manifest / helper / transport)
# ---------------------------------------------------------------------------


async def test_renderer_revision_alignment_and_rendered_test_only_validates(tmp_path: Path):
    from compute_mcp import slurm_policy
    from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan
    from test_gateway_multijob import managed_raw

    manifest = load_bundle_manifest("computemcp-container")
    helper_source = (
        Path(bundle_module.__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
        / "computemcp-slurm-ops.py"
    ).read_text(encoding="utf-8")
    helper_revision = None
    for node in ast.parse(helper_source).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "RENDERER_REVISION":
                    helper_revision = ast.literal_eval(node.value)
    assert (
        helper_revision
        == manifest.renderer_revision
        == slurm_policy.RENDERER_REVISION
        == "computemcp-slurm-renderer-v3"
    )

    snapshot = parse_config(managed_raw()).policy_snapshot
    assert snapshot is not None
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="A",
            target="rosi",
            queue="long",
            overrides={"gpus-per-node": 2},
            request_id="aligned-test-only",
        ),
        mode="submit",
    )
    rendered = slurm_policy.render_plan(plan, mode="test_only")
    assert rendered.renderer_revision == manifest.renderer_revision

    request = TestOnlyRequest(
        request_id="aligned-test-only",
        op="TEST_ONLY",
        plan_digest=rendered.plan_digest,
        renderer_revision=rendered.renderer_revision,
        sbatch_argv=rendered.sbatch_argv,
        sbatch_script=rendered.sbatch_script,
        constraints=TEST_CONSTRAINTS,
        settings={"COMPUTEMCP_SRUN_ARGS": ""},
    )
    captured: list[dict] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        captured.append(json.loads(bytes(stdin).decode("utf-8")))
        return SimpleNamespace(
            exit_status=0,
            stdout=_ok_response(
                code="test_passed",
                records=[
                    {
                        "submitted": False,
                        "test_only": True,
                        "exit_status": 0,
                        "plan_digest": rendered.plan_digest,
                        "renderer_revision": rendered.renderer_revision,
                        "diagnostics": [],
                    }
                ],
                parser_version="sbatch-delimited-v1",
            ),
            stderr=b"",
        )

    client = TransportClient(
        _target(tmp_path),
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    result = await client.test_only(_target(tmp_path), request)
    assert result.status == "ok", result
    assert result.code == "test_passed"
    assert len(captured) == 1
    assert captured[0]["op"] == "TEST_ONLY"
    assert captured[0]["renderer_revision"] == manifest.renderer_revision


# ---------------------------------------------------------------------------
# T04: client/bundle revision, manifest and fixed helper path
# ---------------------------------------------------------------------------


async def test_t04_bundle_manifest_revision_and_fixed_helper_path():
    manifest = load_bundle_manifest("computemcp-container")
    contents = load_bundle("computemcp-container")
    assert contents.manifest == manifest
    assert manifest.helper == "computemcp-slurm-ops.py"
    assert manifest.helper_protocol == 1
    assert manifest.min_helper_protocol == 1
    assert manifest.renderer_revision == RENDERER_REVISION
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
    names = {name for name, _ in contents.files}
    assert set(manifest.files) == names
    for required in (
        "computemcp-provision.sh",
        "computemcp-container.sh",
        "computemcp-job.sh",
        "computemcp-relay.py",
        "computemcp-mux.py",
        "computemcp-slurm-ops.py",
        "bundle-manifest.json",
    ):
        assert required in names
    assert slurm_ops_helper_argv("/scratch/agent/bundle") == (
        "python3",
        "/scratch/agent/bundle/computemcp-slurm-ops.py",
    )
    with pytest.raises(bundle_module.BundleError):
        slurm_ops_helper_argv("relative/dir")
    with pytest.raises(bundle_module.BundleError):
        slurm_ops_helper_argv("/scratch/bad\ndir")

    target = _target(Path("/tmp"))
    captured: list[tuple] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        captured.append((tuple(helper_argv), bytes(stdin), dict(env)))
        return SimpleNamespace(
            exit_status=0,
            stdout=_ok_response(code="ok", records=[{"partition": "gpu"}], remote_cost=1),
            stderr=b"",
        )

    client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    caps = client.capabilities(target)
    assert isinstance(caps, CapabilitySet)
    assert caps.helper_protocol == 1
    assert caps.renderer_revision == RENDERER_REVISION
    assert caps.parser_version == manifest.parser_version
    assert caps.bundle_revision == manifest.bundle_revision
    assert caps.bundle_digest == contents.digest
    assert "INSPECT" in caps.operations
    assert "TEST_ONLY" in caps.operations
    assert await client.capabilities(target) == caps
    result = await client.inspect(target, _inspect("t04-inspect"))
    assert result.status == "ok"
    assert len(captured) == 1
    helper_argv, stdin_bytes, env = captured[0]
    assert helper_argv == (
        "python3",
        "/scratch/agent/bundle/computemcp-slurm-ops.py",
    )
    assert set(env) == {"PATH", "LANG", "LC_ALL"}
    payload = json.loads(stdin_bytes.decode("utf-8"))
    assert payload["op"] == "INSPECT"
    assert payload["protocol_version"] == 1
    assert payload["request_id"] == "t04-inspect"
    assert payload["filters"]["partition"] == "gpu-long"
    assert payload["filters"]["cluster"] is None


async def test_transport_inspect_honors_manifest_inspect_kinds_and_empty_fails_closed(
    tmp_path,
):
    import dataclasses

    manifest = load_bundle_manifest("computemcp-container")
    target = _target(tmp_path)
    calls: list[dict] = []

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        calls.append(json.loads(bytes(stdin).decode("utf-8")))
        return SimpleNamespace(
            exit_status=0,
            stdout=_ok_response(code="ok", records=[], remote_cost=1),
            stderr=b"",
        )

    restricted = dataclasses.replace(manifest, inspect_kinds=("partitions",))
    client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
        manifest=restricted,
    )
    # Generic INSPECT no longer widens an explicit restricted list.
    denied = await client.inspect(
        target, _inspect("restricted-jobs", kind="jobs")
    )
    assert denied.status == "unsupported"
    assert denied.code == "unsupported_kind"
    assert calls == []
    allowed = await client.inspect(
        target, _inspect("restricted-partitions", kind="partitions")
    )
    assert allowed.status == "ok"
    assert [payload["kind"] for payload in calls] == ["partitions"]

    empty = dataclasses.replace(manifest, inspect_kinds=())
    empty_client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
        manifest=empty,
    )
    blocked = await empty_client.inspect(
        target, _inspect("empty-partitions", kind="partitions")
    )
    assert blocked.status == "unavailable"
    assert blocked.code == "unsupported_capability"
    assert [payload["kind"] for payload in calls] == ["partitions"]


async def test_inspect_filters_cluster_payload_validation(tmp_path):
    captured: list[dict] = []

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        captured.append(json.loads(stdin.decode("utf-8")))
        return SimpleNamespace(
            exit_status=0, stdout=_ok_response(code="ok", records=[]), stderr=b""
        )

    target = _target(tmp_path, deploy_dir="/scratch/agent/bundle")
    client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    scoped = await client.inspect(
        target,
        InspectRequest(
            request_id="federation-scoped",
            op="INSPECT",
            kind="accounting",
            filters=InspectFilters(
                managed_job_id="job-1",
                scheduler_id="12345",
                cluster="testcluster",
            ),
        ),
    )
    assert scoped.status == "ok", scoped
    assert captured[-1]["filters"] == {
        "partition": None,
        "queue": None,
        "managed_job_id": "job-1",
        "scheduler_id": "12345",
        "cluster": "testcluster",
    }
    before = len(captured)
    rejected = await client.inspect(
        target,
        InspectRequest(
            request_id="federation-invalid",
            op="INSPECT",
            kind="accounting",
            filters=InspectFilters(
                managed_job_id="job-1",
                scheduler_id="12345",
                cluster="bad cluster",
            ),
        ),
    )
    assert rejected.status == "rejected"
    assert rejected.code == "invalid_cluster"
    assert len(captured) == before


def test_t04_manifest_validation_rejects_revision_and_file_mismatch():
    manifest = load_bundle_manifest("computemcp-container")
    raw = json.loads(
        (
            Path(bundle_module.__file__).resolve().parent
            / "bundles"
            / "computemcp-slurm"
            / "bundle-manifest.json"
        ).read_text(encoding="utf-8")
    )
    names, data = bundle_module._read_bundle_files("computemcp-container")
    assert bundle_module._parse_manifest("computemcp-container", names, data).helper_protocol == 1
    bad = dict(raw)
    bad["helper_protocol"] = 2
    bad_data = dict(data)
    bad_data["bundle-manifest.json"] = json.dumps(bad).encode("utf-8")
    with pytest.raises(bundle_module.BundleError):
        bundle_module._parse_manifest("computemcp-container", names, bad_data)
    bad_files = dict(raw)
    bad_files["files"] = [name for name in names if name != "computemcp-mux.py"]
    bad_data["bundle-manifest.json"] = json.dumps(bad_files).encode("utf-8")
    with pytest.raises(bundle_module.BundleError):
        bundle_module._parse_manifest("computemcp-container", names, bad_data)
    bad_helper = dict(raw)
    bad_helper["helper"] = "other.py"
    bad_data["bundle-manifest.json"] = json.dumps(bad_helper).encode("utf-8")
    with pytest.raises(bundle_module.BundleError):
        bundle_module._parse_manifest("computemcp-container", names, bad_data)


# ---------------------------------------------------------------------------
# I04: malformed/oversized/timeout fail closed, no cache, cleanup
# ---------------------------------------------------------------------------


async def test_i04_malformed_truncated_oversize_fail_closed_without_cache():
    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    responses = [
        b'{"status": "ok", ',
        b"\x01\x02\x03not-json",
        b'{"status":"ok","status":"ok","code":"","records":[],'
        b'"observed_at":null,"parser_version":"p","remote_cost":0}',
        json.dumps(
            {
                "status": "ok",
                "code": "ok",
                "records": [{"big": "x" * 300}],
                "observed_at": None,
                "parser_version": "p",
                "remote_cost": 1,
            }
        ).encode("utf-8"),
        _ok_response(code="ok", records=[{"partition": "fresh"}], remote_cost=1),
    ]
    calls: list[bytes] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        calls.append(bytes(stdin))
        return SimpleNamespace(
            exit_status=0, stdout=responses.pop(0), stderr=b""
        )

    client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
        max_response_bytes=256,
    )
    malformed = await client.inspect(target, _inspect("i04-malformed"))
    assert malformed.status == "inconclusive"
    assert malformed.code == "malformed_response"
    assert malformed.records == ()
    assert malformed.remote_cost == 0

    control = await client.inspect(target, _inspect("i04-control"))
    assert control.status == "inconclusive"
    assert control.code == "malformed_response"

    duplicate = await client.inspect(target, _inspect("i04-duplicate"))
    assert duplicate.status == "inconclusive"
    assert duplicate.code == "malformed_response"

    oversize = await client.inspect(target, _inspect("i04-oversize"))
    assert oversize.status == "truncated"
    assert oversize.code == "output_truncated"

    fresh = await client.inspect(target, _inspect("i04-fresh"))
    assert fresh.status == "ok"
    assert fresh.records[0]["partition"] == "fresh"
    # Every operation reached the helper: results are never cached.
    assert len(calls) == 5
    assert fresh is not malformed


async def test_i04_malformed_runner_result_returns_remote_result():
    results = [
        object(),
        {"value": object()},
        {"value": float("nan")},
        {"nested": {1: "non-string key", "bad": object()}},
    ]

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        return results.pop(0)

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    for index in range(4):
        result = await client.inspect(target, _inspect(f"i04-bad-result-{index}"))
        assert result.status in ("inconclusive", "unavailable"), (index, result)
        assert result.code in ("malformed_response", "transport_error"), (
            index,
            result,
        )
        assert result.remote_cost == 0
    assert results == []


async def test_i04_missing_helper_stderr_detected_with_stdout_banner():
    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        return SimpleNamespace(
            exit_status=2,
            stdout=b"Welcome to the login node\n",
            stderr=(
                b"python3: can't open file '/bundle/computemcp-slurm-ops.py': "
                b"[Errno 2] No such file or directory\n"
            ),
        )

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    result = await client.inspect(target, _inspect("i04-missing-helper-banner"))
    assert result.status == "unavailable", result
    assert result.code == "operator_action_required", result
    assert result.remote_cost == 0


async def test_i04_timeout_cancel_and_oversize_process_cleanup():
    # Timeout and cancellation terminate the helper process.
    class _HangingReader:
        async def read(self, _n=-1):
            await asyncio.Event().wait()

    class _FakeProcess:
        def __init__(self) -> None:
            self.stdin = None
            self.stdout = _HangingReader()
            self.stderr = _HangingReader()
            self.exit_status = None
            self.calls: list[str] = []
            self._closed = asyncio.Event()

        def terminate(self) -> None:
            self.calls.append("terminate")

        def kill(self) -> None:
            self.calls.append("kill")
            self._closed.set()

        def close(self) -> None:
            self.calls.append("close")

        async def wait_closed(self) -> None:
            if not self._closed.is_set():
                await self._closed.wait()

    class _Conn:
        def __init__(self, process_factory) -> None:
            self.process_factory = process_factory
            self.commands: list[str] = []
            self.processes: list[_FakeProcess] = []
            self.closed = False

        def is_closed(self) -> bool:
            return self.closed

        def close(self) -> None:
            self.closed = True

        async def create_process(self, command, **kwargs):
            self.commands.append(command)
            process = self.process_factory()
            self.processes.append(process)
            return process

    conn = _Conn(_FakeProcess)
    with pytest.raises(HelperTimeout):
        await run_helper(
            conn,
            ("python3", "/bundle/computemcp-slurm-ops.py"),
            stdin=b"{}",
            timeout=0.05,
            kill_grace=0.05,
        )
    assert "terminate" in conn.processes[0].calls
    assert "kill" in conn.processes[0].calls
    assert conn.closed is False  # run_helper never discards/redials the route

    # Cancellation also kills the child process.
    conn2 = _Conn(_FakeProcess)
    task = asyncio.create_task(
        run_helper(
            conn2,
            ("python3", "/bundle/computemcp-slurm-ops.py"),
            stdin=b"{}",
            timeout=30.0,
            kill_grace=0.05,
        )
    )
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert "kill" in conn2.processes[0].calls

    # Oversize combined output is truncated and the process is killed.
    class _BigReader:
        def __init__(self, chunks) -> None:
            self._chunks = list(chunks)

        async def read(self, _n=-1):
            if self._chunks:
                return self._chunks.pop(0)
            return b""

    class _BigProcess:
        def __init__(self) -> None:
            self.stdin = None
            self.stdout = _BigReader([b"x" * 200])
            self.stderr = _BigReader([b"e" * 200])
            self.exit_status = 0
            self.calls: list[str] = []

        def terminate(self) -> None:
            self.calls.append("terminate")

        def kill(self) -> None:
            self.calls.append("kill")

        def close(self) -> None:
            self.calls.append("close")

        async def wait_closed(self) -> None:
            return None

    conn3 = _Conn(_BigProcess)
    with pytest.raises(HelperTruncated):
        await run_helper(
            conn3,
            ("python3", "/bundle/computemcp-slurm-ops.py"),
            stdin=b"{}",
            timeout=2.0,
            max_output_bytes=64,
            kill_grace=0.05,
        )
    assert "kill" in conn3.processes[0].calls

    # A refused channel is unavailable and never redials/discards.
    class _ChannelErr(Exception):
        pass

    class _RefusingConn:
        def __init__(self) -> None:
            self.commands: list[str] = []
            self.closed = False

        def is_closed(self) -> bool:
            return False

        def close(self) -> None:
            self.closed = True

        async def create_process(self, command, **kwargs):
            self.commands.append(command)
            raise _ChannelErr("channel refused")

    refusing = _RefusingConn()
    with pytest.raises(HelperUnavailable):
        await run_helper(
            refusing,
            ("python3", "/bundle/computemcp-slurm-ops.py"),
            timeout=1.0,
        )
    assert refusing.closed is False


async def test_i04_transport_maps_timeout_and_no_cache_across_clients():
    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")

    async def timeout_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        raise HelperTimeout("deadline")

    timeout_client = TransportClient(
        target,
        helper_runner=timeout_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    timed = await timeout_client.inspect(target, _inspect("i04-timeout"))
    assert timed.status == "timeout"
    assert timed.code == "timeout"

    outputs = [
        _ok_response(records=[{"client": "A"}], remote_cost=1),
        _ok_response(records=[{"client": "B"}], remote_cost=1),
    ]
    counters = {"a": 0, "b": 0}
    lock = asyncio.Lock()

    def make_runner(key: str):
        async def runner(
            connection, helper_argv, *, stdin, timeout, env, max_output_bytes
        ):
            async with lock:
                counters[key] += 1
                data = outputs.pop(0)
            return SimpleNamespace(exit_status=0, stdout=data, stderr=b"")

        return runner

    client_a = TransportClient(
        target,
        helper_runner=make_runner("a"),
        deploy_dir="/scratch/agent/bundle",
    )
    client_b = TransportClient(
        target,
        helper_runner=make_runner("b"),
        deploy_dir="/scratch/agent/bundle",
    )
    result_a = await client_a.inspect(target, _inspect("i04-a"))
    result_b = await client_b.inspect(target, _inspect("i04-a"))
    assert result_a.records[0]["client"] == "A"
    assert result_b.records[0]["client"] == "B"
    assert counters == {"a": 1, "b": 1}
    # Same client, second call is a fresh remote operation.
    outputs.append(_ok_response(records=[{"client": "A2"}], remote_cost=1))
    result_a2 = await client_a.inspect(target, _inspect("i04-a2"))
    assert result_a2.records[0]["client"] == "A2"
    assert counters == {"a": 2, "b": 1}


# ---------------------------------------------------------------------------
# Site-default account/QoS propagation and validation
# ---------------------------------------------------------------------------


def _managed_plan(
    *,
    association=None,
    account="proj",
    qos="normal",
    use_site_account=False,
    use_site_qos=False,
    argv=TEST_ARGV,
    mode="test_only",
):
    if association is None:
        association = SimpleNamespace(
            account=account,
            qos=qos,
            use_site_account=use_site_account,
            use_site_qos=use_site_qos,
        )
    return SimpleNamespace(
        plan_digest=PLAN_DIGEST,
        partition="gpu-long",
        walltime_minutes=10,
        resources=SimpleNamespace(nodes=1),
        node_shape=SimpleNamespace(gpus=1, cpus=24, memory_mib=64000),
        association=association,
        rendered=SimpleNamespace(
            sbatch_argv=argv,
            srun_argv=(),
            sbatch_script=TRUSTED_SCRIPT,
            renderer_revision=RENDERER_REVISION,
            plan_digest=PLAN_DIGEST,
            mode=mode,
        ),
    )


def _direct_ops_client(tmp_path: Path):
    tools_dir, log_path = _make_t01_tools(tmp_path)
    bundle_dir = (
        Path(bundle_module.__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
    )
    target = _target(tmp_path, deploy_dir=str(bundle_dir))
    connection = _LocalHelperConnection()
    client = SlurmOpsTransport(
        target,
        connection=connection,
        tools_dir=str(tools_dir),
        timeout=20.0,
    )
    return client, target, tools_dir, log_path


def _assert_test_only_tool_log(log_path, tools_dir, argv):
    records = _read_tool_log(log_path)
    assert [entry["tool"] for entry in records] == ["sbatch"]
    sbatch = records[0]
    assert sbatch["argv"] == list(argv)
    assert "--test-only" in sbatch["argv"]
    assert sbatch["env"] == _scheduler_env(tools_dir)
    assert base64.b64decode(sbatch["stdin"]) == TRUSTED_SCRIPT
    assert not (Path(str(log_path) + ".real-submit")).exists()


async def test_site_default_account_plan_test_only_end_to_end(tmp_path):
    client, target, tools_dir, log_path = _direct_ops_client(tmp_path)
    plan = _managed_plan(
        account=None,
        use_site_account=True,
        argv=TEST_ARGV_NO_ACCOUNT,
    )
    result = await client.test_plan(
        target, plan, request_id="site-default-account"
    )
    assert result.status == "ok", result
    assert result.code == "test_passed"
    assert result.records[0]["submitted"] is False
    assert result.records[0]["test_only"] is True
    _assert_test_only_tool_log(
        log_path, tools_dir, TEST_ARGV_NO_ACCOUNT
    )
    argv = _read_tool_log(log_path)[0]["argv"]
    assert not any(
        arg == "--account" or arg.startswith("--account=") or arg.startswith("-A")
        for arg in argv
    )


async def test_site_default_qos_plan_test_only_end_to_end(tmp_path):
    client, target, tools_dir, log_path = _direct_ops_client(tmp_path)
    plan = _managed_plan(
        qos=None,
        use_site_qos=True,
        argv=TEST_ARGV_NO_QOS,
    )
    result = await client.test_plan(
        target, plan, request_id="site-default-qos"
    )
    assert result.status == "ok", result
    assert result.code == "test_passed"
    _assert_test_only_tool_log(log_path, tools_dir, TEST_ARGV_NO_QOS)
    argv = _read_tool_log(log_path)[0]["argv"]
    assert not any(
        arg == "--qos" or arg.startswith("--qos=") or arg == "-q"
        for arg in argv
    )
    assert "--account=proj" in argv


async def test_site_default_account_and_qos_plan_test_only_end_to_end(
    tmp_path,
):
    client, target, tools_dir, log_path = _direct_ops_client(tmp_path)
    plan = _managed_plan(
        account=None,
        qos=None,
        use_site_account=True,
        use_site_qos=True,
        argv=TEST_ARGV_NO_ACCOUNT_QOS,
    )
    result = await client.test_plan(
        target, plan, request_id="site-default-both"
    )
    assert result.status == "ok", result
    assert result.code == "test_passed"
    _assert_test_only_tool_log(
        log_path, tools_dir, TEST_ARGV_NO_ACCOUNT_QOS
    )
    argv = _read_tool_log(log_path)[0]["argv"]
    assert not any(
        arg.startswith("--account")
        or arg.startswith("--qos")
        or arg.startswith("-A")
        or arg == "-q"
        for arg in argv
    )


async def test_concrete_account_qos_plan_test_only_regression(tmp_path):
    client, target, tools_dir, log_path = _direct_ops_client(tmp_path)
    plan = _managed_plan()
    result = await client.test_plan(
        target, plan, request_id="concrete-account-qos"
    )
    assert result.status == "ok", result
    assert result.code == "test_passed"
    _assert_test_only_tool_log(log_path, tools_dir, TEST_ARGV)


async def test_site_default_plan_rejects_mismatched_constraints_and_argv(
    tmp_path,
):
    client, target, tools_dir, log_path = _direct_ops_client(tmp_path)
    cases = [
        (
            _managed_plan(
                account=None,
                use_site_account=True,
                argv=TEST_ARGV,
            ),
            "constraint_mismatch",
        ),
        (
            _managed_plan(
                account=None,
                use_site_account=True,
                argv=TEST_ARGV_NO_ACCOUNT_QOS,
            ),
            "constraint_mismatch",
        ),
        (
            _managed_plan(
                qos=None,
                use_site_qos=True,
                argv=TEST_ARGV_NO_ACCOUNT,
            ),
            "constraint_mismatch",
        ),
    ]
    for index, (plan, code) in enumerate(cases):
        result = await client.test_plan(
            target, plan, request_id=f"site-mismatch-{index}"
        )
        assert result.status == "rejected", (index, result)
        assert result.code == code, (index, result)
        assert result.remote_cost == 0
        assert result.records == ()
    assert _read_tool_log(log_path) == []


async def test_site_default_plan_constraints_reject_inconsistent_association_before_rpc():
    called: list[int] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        called.append(1)
        raise AssertionError("inconsistent constraints reached the helper")

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    cases = [
        (
            SimpleNamespace(
                account=None,
                qos="normal",
                use_site_account=False,
                use_site_qos=False,
            ),
            "site_account_unresolved",
        ),
        (
            SimpleNamespace(
                account="proj",
                qos="normal",
                use_site_account=True,
                use_site_qos=False,
            ),
            "invalid_constraints",
        ),
        (
            SimpleNamespace(
                account="proj",
                qos=123,
                use_site_account=False,
                use_site_qos=False,
            ),
            "invalid_constraints",
        ),
        (
            SimpleNamespace(
                account="proj",
                qos="normal",
                use_site_account=False,
                use_site_qos=True,
            ),
            "invalid_constraints",
        ),
        (
            SimpleNamespace(
                account="proj",
                qos="normal",
                use_site_account="yes",
                use_site_qos=False,
            ),
            "invalid_constraints",
        ),
    ]
    for index, (association, code) in enumerate(cases):
        plan = _managed_plan(
            association=association,
            argv=TEST_ARGV_NO_ACCOUNT_QOS,
        )
        result = await client.test_plan(
            target, plan, request_id=f"bad-association-{index}"
        )
        assert result.status == "rejected", (index, result)
        assert result.code == code, (index, result)
        assert result.remote_cost == 0
    assert called == []


async def test_managed_plan_rendered_digest_must_be_string_and_match():
    called: list[int] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        called.append(1)
        raise AssertionError("invalid rendered plan reached the helper")

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    cases = [
        (None, PLAN_DIGEST),
        (123, PLAN_DIGEST),
        (PLAN_DIGEST, None),
        (PLAN_DIGEST, 456),
        (PLAN_DIGEST, "sha256:" + "b" * 64),
    ]
    for index, (plan_digest, rendered_digest) in enumerate(cases):
        plan = _managed_plan()
        plan.plan_digest = plan_digest
        plan.rendered.plan_digest = rendered_digest
        result = await client.test_plan(
            target, plan, request_id=f"bad-rendered-digest-{index}"
        )
        assert result.status == "rejected", (index, result)
        assert result.code == "invalid_rendered_plan", (index, result)
        assert result.remote_cost == 0
    submit_plan = _managed_plan(mode="submit", argv=SUBMIT_ARGV)
    submit_plan.rendered.plan_digest = None
    submitted = await client.submit_plan(
        target,
        submit_plan,
        managed_job_id="job-1",
        request_id="bad-rendered-submit-digest",
        settings=MANAGED_SETTINGS,
        settings_path=SETTINGS_PATH,
    )
    assert submitted.status == "rejected"
    assert submitted.code == "invalid_rendered_plan"
    assert called == []


async def test_managed_plan_constraints_require_strict_integers():
    called: list[int] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        called.append(1)
        raise AssertionError("invalid constraints reached the helper")

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )

    def _set(owner: str, attr: str, value):
        def mutate(plan):
            container = plan if owner == "__plan__" else getattr(plan, owner)
            setattr(container, attr, value)

        return mutate

    mutations = []
    for bad in (True, 10.0, "10", None):
        mutations.append(_set("__plan__", "walltime_minutes", bad))
        mutations.append(_set("resources", "nodes", bad))
        mutations.append(_set("node_shape", "gpus", bad))
        mutations.append(_set("node_shape", "cpus", bad))
        mutations.append(_set("node_shape", "memory_mib", bad))
    mutations.append(_set("resources", "gpus", "24"))
    mutations.append(lambda plan: setattr(plan.resources, "cpus", 25.0))
    for index, mutate in enumerate(mutations):
        plan = _managed_plan()
        mutate(plan)
        result = await client.test_plan(
            target, plan, request_id=f"bad-constraints-{index}"
        )
        assert result.status == "rejected", (index, result)
        assert result.code == "invalid_constraints", (index, result)
        assert result.remote_cost == 0
    assert called == []


async def test_managed_plan_rejects_malformed_sbatch_argv_before_helper():
    called: list[int] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        called.append(1)
        raise AssertionError("malformed sbatch_argv reached the helper")

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )

    def _set_argv(argv):
        return lambda plan: setattr(plan.rendered, "sbatch_argv", argv)

    def _delete_argv(plan):
        del plan.rendered.sbatch_argv

    mutations = [
        _set_argv(None),
        _set_argv("--account=proj"),
        _set_argv(("--account=proj", None)),
        _set_argv(("--account=proj", 123)),
        _set_argv(()),
        _delete_argv,
    ]
    for index, mutate in enumerate(mutations):
        plan = _managed_plan()
        mutate(plan)
        result = await client.test_plan(
            target, plan, request_id=f"bad-test-argv-{index}"
        )
        assert result.status == "rejected", (index, result)
        assert result.code == "invalid_sbatch_argv", (index, result)
        assert result.remote_cost == 0
    for index, mutate in enumerate(mutations):
        plan = _managed_plan(mode="submit", argv=SUBMIT_ARGV)
        mutate(plan)
        result = await client.submit_plan(
            target,
            plan,
            managed_job_id="job-1",
            request_id=f"bad-submit-argv-{index}",
            settings=MANAGED_SETTINGS,
            settings_path=SETTINGS_PATH,
        )
        assert result.status == "rejected", (index, result)
        assert result.code == "invalid_sbatch_argv", (index, result)
        assert result.remote_cost == 0
    assert called == []


async def test_site_default_plan_transport_transmits_authorization_bits():
    captured: list[dict] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        payload = json.loads(stdin.decode("utf-8"))
        captured.append(payload)
        if payload["op"] == "TEST_ONLY":
            body = _ok_response(
                code="test_passed",
                records=[
                    {
                        "submitted": False,
                        "test_only": True,
                        "exit_status": 0,
                        "plan_digest": PLAN_DIGEST,
                        "renderer_revision": RENDERER_REVISION,
                        "diagnostics": [],
                    }
                ],
                parser_version="sbatch-delimited-v1",
                remote_cost=1,
            )
        else:
            body = _ok_response(
                code="submitted",
                records=[
                    {
                        "scheduler_id": "12345",
                        "cluster": None,
                        "managed_job_id": "job-1",
                        "plan_digest": PLAN_DIGEST,
                    }
                ],
                parser_version="sbatch-delimited-v1",
                remote_cost=1,
            )
        return SimpleNamespace(exit_status=0, stdout=body, stderr=b"")

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    plan = _managed_plan(
        account=None,
        qos=None,
        use_site_account=True,
        use_site_qos=True,
        argv=TEST_ARGV_NO_ACCOUNT_QOS,
    )
    result = await client.test_plan(target, plan, request_id="wire-test")
    assert result.status == "ok", result
    payload = captured[-1]
    assert payload["op"] == "TEST_ONLY"
    assert payload["constraints"] == {
        "account": None,
        "partition": "gpu-long",
        "qos": None,
        "use_site_account": True,
        "use_site_qos": True,
        "time_minutes": 10,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 24,
        "mem_mib_per_node": 64000,
    }
    assert payload["sbatch_argv"] == list(TEST_ARGV_NO_ACCOUNT_QOS)

    submit_plan = _managed_plan(
        account=None,
        qos=None,
        use_site_account=True,
        use_site_qos=True,
        argv=SUBMIT_ARGV_NO_ACCOUNT_QOS,
        mode="submit",
    )
    submit_result = await client.submit_plan(
        target,
        submit_plan,
        managed_job_id="job-1",
        request_id="wire-submit-test",
        settings=MANAGED_SETTINGS,
        settings_path=SETTINGS_PATH,
    )
    assert submit_result.status == "ok", submit_result
    payload = captured[-1]
    assert payload["op"] == "SUBMIT"
    assert payload["use_site_account"] is True
    assert payload["use_site_qos"] is True
    assert payload["partition"] == "gpu-long"
    assert payload["constraints"] == {
        "account": None,
        "partition": "gpu-long",
        "qos": None,
        "use_site_account": True,
        "use_site_qos": True,
        "time_minutes": 10,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 24,
        "mem_mib_per_node": 64000,
    }
    assert payload["sbatch_argv"] == list(SUBMIT_ARGV_NO_ACCOUNT_QOS)


async def test_pol9_submit_plan_payload_binds_plan_partition_constraints_and_hooks():
    captured: list[dict] = []

    async def fake_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        captured.append(json.loads(bytes(stdin).decode("utf-8")))
        body = _ok_response(
            code="submitted",
            records=[
                {
                    "scheduler_id": "12345",
                    "cluster": "testcluster",
                    "managed_job_id": "job-1",
                    "plan_digest": PLAN_DIGEST,
                }
            ],
            parser_version="sbatch-delimited-v1",
        )
        return SimpleNamespace(exit_status=0, stdout=body, stderr=b"")

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    plan = _managed_plan(mode="submit", argv=SUBMIT_ARGV)
    plan.partition = "gpu-plan"
    settings = dict(MANAGED_SETTINGS)
    settings["COMPUTEMCP_PROVISION_ENV"] = (
        "source /etc/profile.d/modules.sh\nmodule load apptainer"
    )
    settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"] = "module load openmpi"
    from compute_mcp.slurm_policy import build_setup_digest_from_hooks

    settings["COMPUTEMCP_BUILD_SETUP_DIGEST"] = build_setup_digest_from_hooks(
        "login",
        [
            "source /etc/profile.d/modules.sh",
            "module load apptainer",
        ],
    )
    result = await client.submit_plan(
        target,
        plan,
        managed_job_id="job-1",
        request_id="pol9-submit-plan",
        settings=settings,
        settings_path=SETTINGS_PATH,
        cluster="testcluster",
    )
    assert result.status == "ok", result
    payload = captured[-1]
    assert payload["op"] == "SUBMIT"
    assert payload["partition"] == "gpu-plan"
    assert payload["constraints"] == {
        "account": "proj",
        "partition": "gpu-plan",
        "qos": "normal",
        "time_minutes": 10,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 24,
        "mem_mib_per_node": 64000,
        "use_site_account": False,
        "use_site_qos": False,
    }
    assert payload["settings"] == settings
    assert payload["settings"]["COMPUTEMCP_PROVISION_ENV"] == (
        settings["COMPUTEMCP_PROVISION_ENV"]
    )
    assert payload["settings"]["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == (
        settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"]
    )
    assert payload["cluster"] == "testcluster"


# ---------------------------------------------------------------------------
# D04: TEST_ONLY is distinct from submit and never touches JobManager
# ---------------------------------------------------------------------------


async def test_d04_test_only_path_never_touches_job_manager_or_submits(
    mux_harness, monkeypatch
):
    harness = mux_harness
    helper = harness.helper
    helper.set_result(
        "TEST_ONLY",
        status="ok",
        code="test_passed",
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0,
                "plan_digest": PLAN_DIGEST,
                "renderer_revision": RENDERER_REVISION,
                "diagnostics": [],
            }
        ],
        parser_version="sbatch-delimited-v1",
        remote_cost=1,
    )
    called: list[str] = []

    async def forbidden(self, *args, **kwargs):
        called.append("submit")
        raise AssertionError("TEST_ONLY path reached JobManager.submit")

    def forbidden_sync(self, *args, **kwargs):
        called.append("submit_managed")
        raise AssertionError("TEST_ONLY path reached JobManager.submit_managed")

    monkeypatch.setattr(
        jobs_module.JobManager, "submit", forbidden, raising=False
    )
    monkeypatch.setattr(
        jobs_module.JobManager, "submit_managed", forbidden_sync, raising=False
    )
    await harness.open_route("login")
    mux = await harness.open_mux(route="login")
    client = SlurmOpsTransport("rosi", session=mux)
    result = await client.test_only("rosi", _test_only("d04-test"))
    assert result.status == "ok"
    assert result.code == "test_passed"
    assert result.records[0]["submitted"] is False
    assert result.records[0]["test_only"] is True
    assert called == []
    assert helper.requests and helper.requests[-1]["op"] == "TEST_ONLY"
    assert helper.test_only_requests == 1
    assert helper.submission_requests == 0
    assert helper.real_submissions == 0
    assert helper.test_only_without_flag == 0

    # Managed test_plan also uses the dedicated TEST_ONLY op.
    manifest = load_bundle_manifest("computemcp-container")
    plan = SimpleNamespace(
        plan_digest=PLAN_DIGEST,
        partition="gpu-long",
        walltime_minutes=10,
        resources=SimpleNamespace(nodes=1),
        node_shape=SimpleNamespace(
            gpus=1, cpus=24, memory_mib=64000
        ),
        association=SimpleNamespace(account="proj", qos="normal"),
        rendered=SimpleNamespace(
            sbatch_argv=TEST_ARGV,
            srun_argv=(),
            sbatch_script=TRUSTED_SCRIPT,
            renderer_revision=manifest.renderer_revision,
            plan_digest=PLAN_DIGEST,
            mode="test_only",
        ),
    )
    managed = await client.test_plan(
        "rosi", plan, request_id="d04-plan-test"
    )
    assert managed.status == "ok"
    assert helper.submission_requests == 0
    assert helper.real_submissions == 0
    assert [req["op"] for req in helper.requests] == [
        "TEST_ONLY",
        "TEST_ONLY",
    ]
    await harness.close()
    harness.assert_clean()


# ---------------------------------------------------------------------------
# E01 (transport boundary): no cross-principal cache or shared state
# ---------------------------------------------------------------------------


async def test_e01_transport_clients_do_not_share_results_or_submission_state(
    mux_harness_factory,
):
    harness_a = mux_harness_factory("principal-a", protocol=3)
    harness_b = mux_harness_factory("principal-b", protocol=3)
    harness_a.helper.set_result(
        "INSPECT",
        status="ok",
        code="ok",
        records=[{"owner": "A"}],
        parser_version="sinfo-delimited-v2",
        remote_cost=1,
    )
    harness_b.helper.set_result(
        "INSPECT",
        status="ok",
        code="ok",
        records=[{"owner": "B"}],
        parser_version="sinfo-delimited-v2",
        remote_cost=1,
    )
    await harness_a.open_route("login")
    await harness_b.open_route("login")
    mux_a = await harness_a.open_mux(route="login")
    mux_b = await harness_b.open_mux(route="login")
    client_a = SlurmOpsTransport("rosi", session=mux_a)
    client_b = SlurmOpsTransport("rosi", session=mux_b)
    result_a = await client_a.inspect("rosi", _inspect("same-request-id"))
    test_a = await client_a.test_only("rosi", _test_only("a-test"))
    assert test_a.status == "ok"
    result_b = await client_b.inspect("rosi", _inspect("same-request-id"))
    assert result_a.records[0]["owner"] == "A"
    assert result_b.records[0]["owner"] == "B"
    assert result_a.records[0] is not result_b.records[0]
    # A's test-only request is confined to A's helper; B's helper has no
    # submissions and never observed A's command.
    assert harness_a.helper.test_only_requests == 1
    assert harness_a.helper.real_submissions == 0
    assert harness_b.helper.test_only_requests == 0
    assert harness_b.helper.real_submissions == 0
    assert [req["op"] for req in harness_b.helper.requests] == ["INSPECT"]
    await harness_a.close()
    await harness_b.close()
    harness_a.assert_clean()
    harness_b.assert_clean()


async def _socket_mux_pair(left_kwargs=None, right_kwargs=None):
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    left_reader, left_writer = await asyncio.open_connection(sock=left)
    right_reader, right_writer = await asyncio.open_connection(sock=right)
    mux_a = Multiplexer(left_reader, left_writer, initiator=True, **(left_kwargs or {}))
    mux_b = Multiplexer(right_reader, right_writer, initiator=False, **(right_kwargs or {}))
    await asyncio.gather(mux_a.start(), mux_b.start())
    return mux_a, mux_b


async def test_t02_transport_client_uses_v3_mux_typed_streams_end_to_end():
    mux_a, mux_b = await _socket_mux_pair()
    seen: list[tuple[str, str, dict]] = []

    async def serve():
        try:
            while True:
                stream = await mux_b.accept()
                request = b""
                while True:
                    chunk = await stream.read(65536)
                    if not chunk:
                        break
                    request += chunk
                payload = json.loads(request.decode("utf-8"))
                seen.append((stream.kind, stream.request_id, payload))
                if stream.kind == "INSPECT":
                    body = _ok_response(
                        code="ok",
                        records=[{"partition": "gpu-long"}],
                        parser_version="sinfo-delimited-v2",
                        remote_cost=1,
                    )
                elif stream.kind == "TEST_ONLY":
                    body = _ok_response(
                        code="test_passed",
                        records=[{"submitted": False, "test_only": True}],
                        parser_version="sbatch-delimited-v1",
                        remote_cost=1,
                    )
                else:
                    body = _ok_response(
                        code="cancel_requested",
                        records=[{"scheduler_id": "12345", "cancel_requested": True}],
                        parser_version="scancel-v1",
                        remote_cost=1,
                    )
                await stream.write(body)
                await stream.close()
        except asyncio.CancelledError:
            return
        except Exception:
            return

    server = asyncio.create_task(serve())
    try:
        target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
        client = SlurmOpsTransport(target, mux=mux_a)
        caps = client.capabilities(target)
        assert caps.available is True
        assert caps.mux_protocol == 3
        assert "TEST_ONLY" in caps.operations
        inspect_result = await client.inspect(target, _inspect("mux-inspect"))
        assert inspect_result.status == "ok"
        assert inspect_result.records[0]["partition"] == "gpu-long"
        test_result = await client.test_only(target, _test_only("mux-test"))
        assert test_result.status == "ok"
        assert test_result.code == "test_passed"
        cancel_result = await client.lifecycle(target, _cancel("mux-cancel"))
        assert cancel_result.status == "ok"
        await mux_a.ping(timeout=2.0)
        assert [(kind, rid) for kind, rid, _ in seen] == [
            ("INSPECT", "mux-inspect"),
            ("TEST_ONLY", "mux-test"),
            ("CANCEL", "mux-cancel"),
        ]
        assert all(payload["protocol_version"] == 1 for _, _, payload in seen)
        assert [payload["op"] for _, _, payload in seen] == [
            "INSPECT",
            "TEST_ONLY",
            "CANCEL",
        ]
        # No submit occurred on this path.
        assert all(payload["op"] != "SUBMIT" for _, _, payload in seen)
    finally:
        await mux_a.close()
        await mux_b.close()
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await server


async def test_t03_transport_client_v2_mux_peer_is_rejected():
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    left_reader, left_writer = await asyncio.open_connection(sock=left)
    right_reader, right_writer = await asyncio.open_connection(sock=right)
    try:
        with pytest.raises(ValueError, match="protocol version must be >= 3"):
            Multiplexer(
                right_reader,
                right_writer,
                initiator=False,
                version=2,
                min_version=2,
            )
        with pytest.raises(ValueError, match="protocol version must be >= 3"):
            Multiplexer(
                left_reader,
                left_writer,
                initiator=True,
                min_version=2,
            )
    finally:
        left_writer.close()
        right_writer.close()


# ---------------------------------------------------------------------------
# Real bundled mux helper + RouteMuxTransport end-to-end
# ---------------------------------------------------------------------------


def _real_bundle_dir() -> Path:
    return (
        Path(bundle_module.__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
    )


def _real_bundle_with_stub_provision(tmp_path: Path) -> Path:
    """Real mux/helper/job.sh bundle with a deterministic login prepare stub."""
    source = _real_bundle_dir()
    dest = tmp_path / "real-bundle"
    shutil.copytree(source, dest)
    stub = dest / "computemcp-provision.sh"
    managed_keys = " ".join(sorted(bundle_module.MANAGED_SETTINGS_ALLOWED_KEYS))
    stub.write_text(
        f"""#!/usr/bin/env bash
set -euo pipefail
ACTION="${{1:-}}"; JOB_ID="${{2:-}}"
if [ "$ACTION" = prepare ]; then
  STATE="${{COMPUTEMCP_STATE_DIR:?}}"; SYSTEM="${{COMPUTEMCP_SYSTEM:?}}"
  mkdir -p "$STATE"; chmod 700 "$STATE"
  SETTINGS="$STATE/srun-$SYSTEM.settings"
  {{
    printf '# computeMCP per-job settings for job %s (slurm none)\n' "$JOB_ID"
    for key in {managed_keys}; do
      if [ "${{!key+x}}" = x ]; then
        printf 'export %s=%q\n' "$key" "${{!key}}"
      fi
    done
  }} > "$SETTINGS.tmp"
  chmod 600 "$SETTINGS.tmp"
  mv -- "$SETTINGS.tmp" "$SETTINGS"
elif [ "$ACTION" = attach ]; then
  STATE="${{COMPUTEMCP_STATE_DIR:?}}"
  printf 'cn1\n' > "$STATE/ready"
  printf '2345\n' > "$STATE/container.port"
  printf 'ENDPOINT 127.0.0.1:43210\n'
fi
exit 0
""",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return dest


def _managed_settings_for_path(root: Path, job_id: str = "job-1"):
    storage_root = str(root)
    state_dir = f"{storage_root}/rosi/state/jobs/{job_id}"
    settings = _managed_settings_for_storage(storage_root, job_id)
    return settings, state_dir + "/srun-rosi.settings"


def _make_lifecycle_tools(tmp_path: Path, *, barrier_root: Path | None = None):
    """Create fake scheduler tools for the real typed helper lifecycle."""
    tools_dir = tmp_path / "lifecycle-tools"
    tools_dir.mkdir()
    log_path = tmp_path / "lifecycle-tools.log"
    user = pwd.getpwuid(os.getuid()).pw_name
    barrier_path = str(barrier_root) if barrier_root is not None else ""
    tests_dir = str(Path(__file__).resolve().parent)
    source = f"""#!{sys.executable}
import base64
import json
import os
import sys

LOG = {str(log_path)!r}
BARRIER_ROOT = {barrier_path!r}
TESTS_DIR = {tests_dir!r}
TOOL = os.path.basename(sys.argv[0])
ARGV = sys.argv[1:]
STDIN = sys.stdin.buffer.read()
ENTRY = {{
    "tool": TOOL,
    "argv": list(ARGV),
    "stdin": base64.b64encode(STDIN).decode("ascii"),
    "env": dict(os.environ),
    "cwd": os.getcwd(),
}}
with open(LOG, "a", encoding="utf-8") as handle:
    handle.write(json.dumps(ENTRY, sort_keys=True) + "\\n")
    handle.flush()
if TOOL == "sinfo":
    sys.stdout.write(
        "gpu-node1|gpu-long*|up|01:00:00|2|idle|96|256000|gpu:a100:4|gpu,volta\\n"
    )
    sys.stdout.flush()
    raise SystemExit(0)
if TOOL == "sbatch":
    if "--test-only" in ARGV:
        if BARRIER_ROOT:
            sys.path.insert(0, TESTS_DIR)
            from fakes.slurm_ops import Barrier

            Barrier("test_started", 2, root=BARRIER_ROOT, timeout=15).arrive()
            Barrier("test_release", 2, root=BARRIER_ROOT, timeout=15).arrive()
        sys.stdout.write("sbatch: Job validation passed (test-only)\\n")
        sys.stdout.flush()
        raise SystemExit(0)
    sys.stdout.write("12345;testcluster\\n")
    sys.stdout.flush()
    raise SystemExit(0)
if TOOL == "squeue":
    fmt = ""
    if "-o" in ARGV:
        fmt = ARGV[ARGV.index("-o") + 1]
    if fmt == "%i\x1f%T\x1f%P\x1f%j\x1f%u":
        sys.stdout.write(
            "12345\x1fRUNNING\x1fgpu-long\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\\n"
        )
    else:
        sys.stdout.write(
            "12345\x1fRUNNING\x1fgpu-long\x1fcomputemcp-3f780462ba7cf120cccb\x1f{user}\x1f24\x1f1\x1f0:01\x1fNone\x1fgpu-node1\x1f2026-12-17T12:00:00\x1f\\n"
        )
    sys.stdout.flush()
    raise SystemExit(0)
if TOOL == "scancel":
    raise SystemExit(0)
raise SystemExit(2)
"""
    for tool in ("sinfo", "sbatch", "squeue", "scancel"):
        path = tools_dir / tool
        path.write_text(source, encoding="utf-8")
        path.chmod(0o755)
    return tools_dir, log_path


def _read_tool_log(log_path: Path) -> list[dict]:
    if not log_path.exists():
        return []
    return [
        json.loads(line)
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


class _PtyRelay:
    """Loopback relay echoing bytes for a live PTY-like mux stream."""

    def __init__(self):
        self._server = None
        self.port = None
        self._writers = set()

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle, "127.0.0.1", 0
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def _handle(self, reader, writer):
        self._writers.add(writer)
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except (OSError, asyncio.CancelledError):
            pass
        finally:
            self._writers.discard(writer)
            writer.close()

    async def stop(self):
        if self._server is not None:
            self._server.close()
            for writer in list(self._writers):
                writer.close()
            await self._server.wait_closed()


class _LocalMuxProcess:
    def __init__(self, proc, on_close):
        self._proc = proc
        self._on_close = on_close
        self._released = False
        self.stdin = proc.stdin
        self.stdout = proc.stdout
        self.stderr = proc.stderr
        self.exit_status = None

    @property
    def returncode(self):
        return self._proc.returncode

    def _release(self):
        if not self._released:
            self._released = True
            self._on_close()

    def close(self):
        with contextlib.suppress(Exception):
            self._proc.stdin.close()

    async def wait_closed(self):
        try:
            await asyncio.wait_for(self._proc.wait(), 4.5)
        except asyncio.TimeoutError:
            self._proc.kill()
            await self._proc.wait()
        self.exit_status = self._proc.returncode
        self._release()


class _LocalMaxSessionsConnection:
    """AsyncSSH-like connection with MaxSessions accounting and real helper."""

    def __init__(self, *, max_sessions: int = 1, env=None):
        self.max_sessions = int(max_sessions)
        self.env = env
        self._channels = {}
        self.closed = False
        self.commands: list[str] = []
        self.processes: list[_LocalMuxProcess] = []
        self.session_attempts = 0
        self.sessions_opened = 0
        self.active_sessions = 0
        self.second_session = False

    def is_closed(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True

    def _release_session(self) -> None:
        self.active_sessions = max(0, self.active_sessions - 1)

    async def create_process(self, command, **kwargs):
        self.session_attempts += 1
        if self.active_sessions >= self.max_sessions:
            self.second_session = True
            raise RuntimeError(
                "MaxSessions=%d reached; refusing a second session"
                % self.max_sessions
            )
        self.sessions_opened += 1
        self.active_sessions += 1
        self.commands.append(command)
        argv = shlex.split(command)
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.env,
        )
        wrapper = _LocalMuxProcess(proc, self._release_session)
        self.processes.append(wrapper)
        return wrapper


async def _read_stream_exact(stream, size, timeout=5.0):
    received = bytearray()
    while len(received) < size:
        chunk = await asyncio.wait_for(
            stream.read(size - len(received)), timeout
        )
        if not chunk:
            break
        received.extend(chunk)
    return bytes(received)


async def test_t02_real_bundled_mux_helper_max_sessions_one_lifecycle_with_live_pty(
    tmp_path,
):
    bundle_dir = _real_bundle_with_stub_provision(tmp_path)
    mux_helper = bundle_dir / "computemcp-mux.py"
    barrier_root = tmp_path / "barriers"
    barrier_root.mkdir()
    tools_dir, log_path = _make_lifecycle_tools(
        tmp_path, barrier_root=barrier_root
    )
    settings, settings_path = _managed_settings_for_path(
        tmp_path / "store"
    )
    _write_deployment_manifest(settings)
    from compute_mcp.slurm_policy import bind_job_script as _bind_job_script

    bound_submit_script = _bind_job_script(
        (bundle_dir / "computemcp-job.sh").read_bytes(), settings_path
    )
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools_dir),
            "LANG": "fr_FR.UTF-8",
            "LC_ALL": "fr_FR.UTF-8",
            "SLURM_CONF": "/tmp/evil",
            "SBATCH_OPTIONS": "--wrap=evil",
            "PATH": "/tmp/evil:" + env.get("PATH", "/usr/bin:/bin"),
        }
    )
    connection = _LocalMaxSessionsConnection(env=env, max_sessions=1)
    transport = RouteMuxTransport(
        connection,
        (sys.executable, str(mux_helper)),
        limits=MuxLimits(handshake_timeout=10.0),
    )
    relay = _PtyRelay()
    slow_task = None
    try:
        assert await transport.start() == 3
        mux = transport.mux
        assert mux.negotiated_version == 3
        assert mux.negotiated_capabilities == TYPED_OPERATIONS
        target = _target(tmp_path, deploy_dir=str(bundle_dir))
        client = SlurmOpsTransport(target, mux=transport)
        caps = client.capabilities(target)
        assert caps.available is True
        assert caps.mux_protocol == 3
        assert caps.operations == TYPED_OPERATIONS

        await relay.start()
        stream = await transport.open_stream(
            "job-pty", f"127.0.0.1:{relay.port}", timeout=10.0
        )

        async def pty_roundtrip(data):
            await stream.write(data)
            return await _read_stream_exact(stream, len(data))

        assert await pty_roundtrip(b"id\n") == b"id\n"

        started = Barrier("test_started", 2, root=barrier_root, timeout=15)
        release = Barrier("test_release", 2, root=barrier_root, timeout=15)
        slow_task = asyncio.create_task(
            client.test_only(target, _test_only("t02-real-test"))
        )
        await asyncio.wait_for(asyncio.to_thread(started.arrive), 10.0)

        # A slow TEST_ONLY in sbatch must not starve INSPECT or the live PTY
        # relay on the same single mux channel (MaxSessions=1).
        inspect_result = await asyncio.wait_for(
            client.inspect(target, _inspect("t02-real-inspect")), 8.0
        )
        assert inspect_result.status == "ok", inspect_result
        assert inspect_result.records[0]["partition"] == "gpu-long"
        assert await pty_roundtrip(b"still-live\n") == b"still-live\n"
        assert not slow_task.done()

        await asyncio.wait_for(asyncio.to_thread(release.arrive), 10.0)
        test_result = await asyncio.wait_for(slow_task, 10.0)
        slow_task = None
        assert test_result.status == "ok", test_result
        assert test_result.code == "test_passed"
        assert test_result.records[0]["submitted"] is False
        assert test_result.records[0]["test_only"] is True
        entries = _read_tool_log(log_path)
        sbatch_entries = [
            entry for entry in entries if entry["tool"] == "sbatch"
        ]
        assert len(sbatch_entries) == 1
        assert "--test-only" in sbatch_entries[0]["argv"]

        assert await pty_roundtrip(b"mid\n") == b"mid\n"
        submit_result = await client.lifecycle(
            target,
            _submit(
                "t02-real-submit",
                settings=settings,
                settings_path=settings_path,
                sbatch_script=bound_submit_script,
            ),
        )
        assert submit_result.status == "ok", submit_result
        assert submit_result.code == "submitted"
        assert submit_result.records[0]["scheduler_id"] == "12345"
        assert submit_result.records[0]["cluster"] == "testcluster"

        observe_result = await client.lifecycle(
            target, _observe("t02-real-observe")
        )
        assert observe_result.status == "ok", observe_result
        assert observe_result.records[0]["state"] == "RUNNING"

        attach_result = await client.attach_job(
            target,
            request_id="t02-real-attach",
            managed_job_id="job-1",
            scheduler_id="12345",
            plan_digest=PLAN_DIGEST,
            settings=settings,
            settings_path=settings_path,
            timeout_s=10,
        )
        assert attach_result.status == "ok", attach_result
        assert attach_result.code == "attached"
        assert attach_result.records[0]["node"] == "cn1"
        assert attach_result.records[0]["relay_endpoint"] == "127.0.0.1:43210"
        assert attach_result.records[0]["container_endpoint"] == "cn1:2345"
        detach_result = await client.detach_job(
            target,
            request_id="t02-real-detach",
            managed_job_id="job-1",
            plan_digest=PLAN_DIGEST,
            scheduler_id="12345",
            settings=settings,
            settings_path=settings_path,
            timeout_s=10,
        )
        assert detach_result.status == "ok", detach_result
        assert detach_result.code == "detached"

        cancel_result = await client.lifecycle(
            target, _cancel("t02-real-cancel")
        )
        assert cancel_result.status == "ok", cancel_result
        assert cancel_result.code == "cancel_requested"
        assert cancel_result.records[0]["cancel_requested"] is True

        assert await pty_roundtrip(b"final\n") == b"final\n"
        entries = _read_tool_log(log_path)
        tool_names = [entry["tool"] for entry in entries]
        assert tool_names == [
            "sbatch",
            "sinfo",
            "sbatch",
            "squeue",
            "squeue",
            "scancel",
        ]
        test_only_entries = [
            entry
            for entry in entries
            if entry["tool"] == "sbatch" and "--test-only" in entry["argv"]
        ]
        submit_entries = [
            entry
            for entry in entries
            if entry["tool"] == "sbatch" and "--test-only" not in entry["argv"]
        ]
        assert len(test_only_entries) == 1
        assert len(submit_entries) == 1
        assert base64.b64decode(test_only_entries[0]["stdin"]) == TRUSTED_SCRIPT
        assert (
            base64.b64decode(submit_entries[0]["stdin"])
            == bound_submit_script
        )
        for entry in entries:
            assert entry["env"] == _scheduler_env(tools_dir)
            assert Path(entry["cwd"]).resolve() == bundle_dir.resolve()
            assert not any(
                key.startswith("SLURM_")
                or key.startswith("SBATCH_")
                or key in ("PYTHONPATH", "LD_PRELOAD")
                for key in entry["env"]
            )

        # Single session, single invocation, no duplicate frames/streams.
        assert connection.session_attempts == 1
        assert connection.sessions_opened == 1
        assert connection.second_session is False
        assert len(connection.commands) == 1
        assert "t02-real" not in connection.commands[0]
        assert mux.stats.protocol_errors == 0
        assert mux.stats.resets == 0

        await stream.close()
        assert await asyncio.wait_for(stream.read(16), 5.0) == b""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2.0
        while mux.stats.open_streams and loop.time() < deadline:
            await asyncio.sleep(0.01)
        assert mux.stats.open_streams == 0

        await transport.close()
        assert transport.is_alive() is False
        assert transport.mux is None
        assert connection.processes[0].returncode is not None
        log_count = len(_read_tool_log(log_path))
        after_close = await client.inspect(target, _inspect("t02-real-after"))
        assert after_close.status == "unavailable"
        assert after_close.code == "route_not_connected"
        assert len(_read_tool_log(log_path)) == log_count
    finally:
        if slow_task is not None and not slow_task.done():
            slow_task.cancel()
            with contextlib.suppress(
                asyncio.CancelledError, Exception
            ):
                await slow_task
        with contextlib.suppress(Exception):
            await transport.close()
        await relay.stop()


async def test_t03_real_v2_mux_helper_is_rejected_at_handshake(
    tmp_path,
):
    bundle_dir = _real_bundle_dir()
    v2_dir = tmp_path / "v2-bundle"
    v2_dir.mkdir()
    v2_helper = v2_dir / "computemcp-mux.py"
    text = (bundle_dir / "computemcp-mux.py").read_text(encoding="utf-8")
    text = text.replace("PROTOCOL_VERSION = 3\n", "PROTOCOL_VERSION = 2\n", 1)
    v2_helper.write_text(text, encoding="utf-8")
    tools_dir, log_path = _make_lifecycle_tools(tmp_path)
    env = dict(os.environ)
    env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(tools_dir)
    connection = _LocalMaxSessionsConnection(env=env, max_sessions=1)
    transport = RouteMuxTransport(
        connection,
        (sys.executable, str(v2_helper)),
        limits=MuxLimits(handshake_timeout=10.0),
    )
    try:
        with pytest.raises(MuxTransportError):
            await transport.start()
        assert _read_tool_log(log_path) == []
    finally:
        with contextlib.suppress(Exception):
            await transport.close()


def test_t04_bundled_mux_helper_is_v3_python38_and_in_manifest():
    bundle_dir = _real_bundle_dir()
    text = (bundle_dir / "computemcp-mux.py").read_text(encoding="utf-8")
    ast.parse(text, filename="computemcp-mux.py", feature_version=(3, 8))
    assert "PROTOCOL_VERSION = 3" in text
    assert "MIN_PROTOCOL_VERSION = 3" in text
    manifest = load_bundle_manifest("computemcp-container")
    assert "computemcp-mux.py" in manifest.files
    contents = load_bundle("computemcp-container")
    assert dict(contents.files)["computemcp-mux.py"].decode("utf-8") == text


# ---------------------------------------------------------------------------
# Managed binding settings and ATTACH/DETACH typed transport
# ---------------------------------------------------------------------------


class _RecordingSession:
    """Minimal injected session honoring the typed request contract."""

    def __init__(self, *, protocol: int = 3):
        self.negotiated_protocol = protocol
        self.capabilities = (
            TYPED_OPERATIONS if protocol >= 3 else frozenset()
        )
        self.requests: list[tuple[str, dict, str]] = []

    async def request(self, op, payload, *, request_id, timeout=None):
        self.requests.append((op, dict(payload), request_id))
        observed = "2023-11-14T22:13:20Z"
        if op == "ATTACH":
            return {
                "status": "ok",
                "code": "attached",
                "records": [
                    {
                        "managed_job_id": payload.get("managed_job_id"),
                        "scheduler_id": payload.get("scheduler_id"),
                        "node": "cn1",
                        "relay_endpoint": "127.0.0.1:43210",
                        "container_endpoint": "cn1:2345",
                    }
                ],
                "observed_at": observed,
                "parser_version": "computemcp-provision-attach-v1",
                "remote_cost": 1,
            }
        if op == "DETACH":
            return {
                "status": "ok",
                "code": "detached",
                "records": [
                    {
                        "managed_job_id": payload.get("managed_job_id"),
                        "detached": True,
                    }
                ],
                "observed_at": observed,
                "parser_version": "computemcp-provision-detach-v1",
                "remote_cost": 1,
            }
        return {
            "status": "ok",
            "code": "ok",
            "records": [],
            "observed_at": observed,
            "parser_version": "stub",
            "remote_cost": 0,
        }


async def test_cr2_attach_and_detach_transport_payloads():
    session = _RecordingSession()
    client = SlurmOpsTransport("rosi", session=session)
    target = _target(Path("/tmp"))

    attached = await client.attach_job(
        target,
        request_id="attach-1",
        managed_job_id="job-1",
        scheduler_id="12345",
        plan_digest=PLAN_DIGEST,
        settings=MANAGED_SETTINGS,
        settings_path=SETTINGS_PATH,
        timeout_s=30,
    )
    assert attached.status == "ok", attached
    assert attached.code == "attached"
    assert attached.records[0]["relay_endpoint"] == "127.0.0.1:43210"
    op, payload, rid = session.requests[-1]
    assert (op, rid) == ("ATTACH", "attach-1")
    assert payload["op"] == "ATTACH"
    assert payload["managed_job_id"] == "job-1"
    assert payload["scheduler_id"] == "12345"
    assert payload["settings"] == MANAGED_SETTINGS
    assert payload["settings_path"] == SETTINGS_PATH
    assert payload["timeout_s"] == 30
    assert "sbatch_argv" not in payload

    detached = await client.detach_job(
        target,
        request_id="detach-1",
        managed_job_id="job-1",
        plan_digest=PLAN_DIGEST,
        scheduler_id="12345",
        settings=MANAGED_SETTINGS,
        settings_path=SETTINGS_PATH,
        timeout_s=30,
    )
    assert detached.status == "ok", detached
    assert detached.code == "detached"
    op, payload, rid = session.requests[-1]
    assert (op, rid) == ("DETACH", "detach-1")
    assert payload["settings_path"] == SETTINGS_PATH
    assert "sbatch_argv" not in payload


async def test_cr2_transport_rejects_invalid_settings_and_binding():
    session = _RecordingSession()
    client = SlurmOpsTransport("rosi", session=session)
    target = _target(Path("/tmp"))

    # Missing settings on attach/detach/submit_plan never reaches the helper.
    for coro in (
        client.attach_job(
            target,
            request_id="a",
            managed_job_id="job-1",
            scheduler_id="12345",
            plan_digest=PLAN_DIGEST,
            settings=None,
            settings_path=SETTINGS_PATH,
        ),
        client.detach_job(
            target,
            request_id="d",
            managed_job_id="job-1",
            plan_digest=PLAN_DIGEST,
            settings=None,
            settings_path=SETTINGS_PATH,
        ),
    ):
        result = await coro
        assert result.status == "rejected"
        assert result.code == "managed_settings_required"
    assert session.requests == []

    bad_cases = [
        (
            _submit("bad-settings", settings=None),
            "invalid_settings",
        ),
        (
            _submit("bad-path", settings_path=SETTINGS_PATH + ".other"),
            "settings_path_mismatch",
        ),
        (
            _submit(
                "bad-job-name",
                sbatch_argv=tuple(
                    a.replace(
                        "--job-name=computemcp-3f780462ba7cf120cccb",
                        "--job-name=computemcp-job-1",
                    )
                    for a in SUBMIT_ARGV
                ),
            ),
            "constraint_mismatch",
        ),
        (
            _submit(
                "bad-comment-argv",
                sbatch_argv=SUBMIT_ARGV + ("--comment=ignored",),
            ),
            "constraint_mismatch",
        ),
        (
            _submit(
                "missing-job-name",
                sbatch_argv=tuple(
                    a for a in SUBMIT_ARGV if not a.startswith("--job-name=")
                ),
            ),
            "constraint_mismatch",
        ),
        (
            _submit(
                "bad-settings-key",
                settings={**MANAGED_SETTINGS, "UNEXPECTED": "x"},
            ),
            "invalid_settings",
        ),
        (
            _submit("bad-timeout", timeout_s=0),
            "invalid_timeout",
        ),
        (
            _submit("missing-constraints", constraints=None),
            "missing_constraints",
        ),
        (
            _submit("missing-partition", partition=None),
            "partition_required",
        ),
    ]
    for request, code in bad_cases:
        result = await client.lifecycle(target, request)
        assert result.status == "rejected", (code, result)
        assert result.code == code, (code, result)
    assert session.requests == []

    plan = _managed_plan(
        mode="submit", argv=SUBMIT_ARGV
    )
    missing = await client.submit_plan(
        target,
        plan,
        managed_job_id="job-1",
        request_id="plan-no-settings",
    )
    assert missing.status == "rejected"
    assert missing.code == "managed_settings_required"
    assert session.requests == []


async def test_cr2_v2_session_attach_detach_unsupported_without_commands():
    session = _RecordingSession(protocol=2)
    client = SlurmOpsTransport("rosi", session=session)
    target = _target(Path("/tmp"))
    for coro in (
        client.attach_job(
            target,
            request_id="a",
            managed_job_id="job-1",
            scheduler_id="12345",
            plan_digest=PLAN_DIGEST,
            settings=MANAGED_SETTINGS,
            settings_path=SETTINGS_PATH,
        ),
        client.detach_job(
            target,
            request_id="d",
            managed_job_id="job-1",
            plan_digest=PLAN_DIGEST,
            settings=MANAGED_SETTINGS,
            settings_path=SETTINGS_PATH,
        ),
    ):
        result = await coro
        assert result.status == "unsupported"
        assert result.code == "unsupported_protocol"
        assert result.remote_cost == 0
    assert session.requests == []


# ---------------------------------------------------------------------------
# Token/binding-based OBSERVE for managed recovery
# ---------------------------------------------------------------------------

BINDING_RECORD = {
    "source": "squeue",
    "scheduler_id": "55555",
    "state": "PENDING",
    "partition": "gpu-debug",
    "job_name": "computemcp-3f780462ba7cf120cccb",
    "user": "agent",
    "managed_job_id": "job-1",
}


async def test_observe_binding_direct_payload_is_additive_protocol1():
    captured: list[dict] = []

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        payload = json.loads(stdin.decode("utf-8"))
        captured.append(payload)
        return SimpleNamespace(
            exit_status=0,
            stdout=_ok_response(
                code="ok",
                records=[BINDING_RECORD],
                parser_version="squeue-binding-v4",
                remote_cost=1,
            ),
            stderr=b"",
        )

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target, helper_runner=fake_runner, deploy_dir="/scratch/agent/bundle"
    )
    result = await client.observe_binding(
        target,
        request_id="observe-direct",
        managed_job_id="job-1",
        plan_digest=PLAN_DIGEST,
    )
    assert result.status == "ok", result
    assert result.records[0]["scheduler_id"] == "55555"
    payload = captured[-1]
    assert payload == {
        "protocol_version": 1,
        "request_id": "observe-direct",
        "op": "OBSERVE",
        "plan_digest": PLAN_DIGEST,
        "managed_job_id": "job-1",
        "scheduler_id": None,
        "rounded_walltime_minutes": None,
        "partition": None,
        "cluster": None,
        "site_user": None,
        "accounting_lookback_seconds": None,
    }

    captured.clear()
    via_job = await client.observe_job(
        target,
        request_id="observe-direct-job",
        managed_job_id="job-1",
        scheduler_id=None,
        plan_digest=PLAN_DIGEST,
    )
    assert via_job.status == "ok"
    assert captured[-1]["request_id"] == "observe-direct-job"
    assert captured[-1]["scheduler_id"] is None
    assert "correlation_token" not in captured[-1]


async def test_observe_binding_accounting_lookback_payload_and_validation():
    captured: list[dict] = []

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        payload = json.loads(stdin.decode("utf-8"))
        captured.append(payload)
        return SimpleNamespace(
            exit_status=0,
            stdout=_ok_response(
                code="ok",
                records=[BINDING_RECORD],
                parser_version="squeue-binding-v4",
                remote_cost=1,
            ),
            stderr=b"",
        )

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target, helper_runner=fake_runner, deploy_dir="/scratch/agent/bundle"
    )
    result = await client.observe_binding(
        target,
        request_id="observe-lookback",
        managed_job_id="job-1",
        plan_digest=PLAN_DIGEST,
        accounting_lookback_seconds=3600,
    )
    assert result.status == "ok", result
    assert captured[-1]["accounting_lookback_seconds"] == 3600

    before = len(captured)
    for value in (0, -1, True, "3600", 30 * 24 * 60 * 60 + 1):
        rejected = await client.observe_binding(
            target,
            request_id="observe-bad-lookback",
            managed_job_id="job-1",
            accounting_lookback_seconds=value,
        )
        assert rejected.status == "rejected"
        assert rejected.code == "invalid_accounting_lookback"
    # The wire always carries the additive field; CANCEL (non-OBSERVE)
    # rejects a non-null lookback as an unknown field and makes no RPC.
    submit_with_lookback = await client.lifecycle(
        target,
        _submit("observe-lookback-submit", accounting_lookback_seconds=3600),
    )
    assert submit_with_lookback.status == "ok", submit_with_lookback
    assert captured[-1]["accounting_lookback_seconds"] == 3600
    before = len(captured)
    cancel = await client.lifecycle(
        target,
        LifecycleRequest(
            request_id="observe-lookback-cancel",
            op="CANCEL",
            managed_job_id="job-1",
            scheduler_id="55555",
            partition="gpu-debug",
            accounting_lookback_seconds=3600,
        ),
    )
    assert cancel.status == "rejected"
    assert cancel.code == "unknown_field"
    assert len(captured) == before


async def test_observe_binding_mux_stream_carries_token_and_returns_row():
    mux_a, mux_b = await _socket_mux_pair()
    seen: list[tuple[str, str, dict]] = []

    async def serve():
        try:
            while True:
                stream = await mux_b.accept()
                request = b""
                while True:
                    chunk = await stream.read(65536)
                    if not chunk:
                        break
                    request += chunk
                payload = json.loads(request.decode("utf-8"))
                seen.append((stream.kind, stream.request_id, payload))
                await stream.write(
                    _ok_response(
                        code="ok",
                        records=[BINDING_RECORD],
                        parser_version="squeue-binding-v4",
                        remote_cost=1,
                    )
                )
                await stream.close()
        except asyncio.CancelledError:
            return
        except Exception:
            return

    server = asyncio.create_task(serve())
    try:
        target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
        client = SlurmOpsTransport(target, mux=mux_a)
        result = await client.observe_binding(
            target,
            request_id="observe-mux",
            managed_job_id="job-1",
            plan_digest=PLAN_DIGEST,
        )
        assert result.status == "ok", result
        assert result.records[0]["scheduler_id"] == "55555"
        assert [(kind, rid) for kind, rid, _ in seen] == [
            ("OBSERVE", "observe-mux")
        ]
        payload = seen[0][2]
        assert payload["protocol_version"] == 1
        assert payload["op"] == "OBSERVE"
        assert payload["managed_job_id"] == "job-1"
        assert payload["scheduler_id"] is None
        assert "correlation_token" not in payload
    finally:
        await mux_a.close()
        await mux_b.close()
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await server


async def test_observe_binding_rejects_missing_binding_and_v2_peer():
    target = _target(Path("/tmp"))
    session = _RecordingSession()
    client = SlurmOpsTransport("rosi", session=session)

    missing = await client.lifecycle(
        target,
        LifecycleRequest(
            request_id="observe-missing",
            op="OBSERVE",
            managed_job_id=None,
            scheduler_id=None,
        ),
    )
    assert missing.status == "rejected"
    assert missing.code == "missing_required_filter"
    malformed = await client.lifecycle(
        target,
        LifecycleRequest(
            request_id="observe-bad-job-id",
            op="OBSERVE",
            managed_job_id="../job",
            scheduler_id=None,
        ),
    )
    assert malformed.status == "rejected"
    assert malformed.code == "invalid_managed_job_id"
    cancel_missing = await client.lifecycle(
        target,
        LifecycleRequest(
            request_id="observe-cancel-missing",
            op="CANCEL",
            managed_job_id="job-1",
            scheduler_id=None,
        ),
    )
    assert cancel_missing.status == "rejected"
    assert cancel_missing.code == "missing_required_filter"
    assert session.requests == []

    ok = await client.observe_binding(
        target,
        request_id="observe-session",
        managed_job_id="job-1",
        plan_digest=PLAN_DIGEST,
    )
    assert ok.status == "ok"
    op, payload, rid = session.requests[-1]
    assert (op, rid) == ("OBSERVE", "observe-session")
    assert payload["scheduler_id"] is None
    assert "correlation_token" not in payload
    assert payload["managed_job_id"] == "job-1"

    old_session = _RecordingSession(protocol=2)
    old_client = SlurmOpsTransport("rosi", session=old_session)
    unsupported = await old_client.observe_binding(
        target,
        request_id="observe-v2",
        managed_job_id="job-1",
        plan_digest=PLAN_DIGEST,
    )
    assert unsupported.status == "unsupported"
    assert unsupported.code == "unsupported_protocol"
    assert old_session.requests == []


# ---------------------------------------------------------------------------
# Wire/transport binding, capability, state and accounting regressions
# ---------------------------------------------------------------------------


def _wire_response(
    status: str,
    code: str,
    records=(),
    *,
    parser_version: str = "fake-1",
    remote_cost: int = 1,
) -> bytes:
    return json.dumps(
        {
            "status": status,
            "code": code,
            "records": list(records),
            "observed_at": "2023-11-14T22:13:20Z",
            "parser_version": parser_version,
            "remote_cost": remote_cost,
        },
        sort_keys=True,
    ).encode("utf-8")


async def test_transport_observe_cancel_binding_fields_and_legacy_fail_closed(
    tmp_path,
):
    captured: list[dict] = []

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        payload = json.loads(stdin.decode("utf-8"))
        captured.append(payload)
        if payload.get("op") == "CANCEL":
            return SimpleNamespace(
                exit_status=0,
                stdout=_wire_response(
                    "ok",
                    "cancel_requested",
                    [{"scheduler_id": "55555", "cancel_requested": True}],
                    parser_version="scancel-v1",
                ),
                stderr=b"",
            )
        return SimpleNamespace(
            exit_status=0,
            stdout=_wire_response(
                "ok",
                "ok",
                [
                    {
                        "source": "squeue",
                        "scheduler_id": "55555",
                        "state": "PENDING",
                        "normalized_state": "PENDING",
                        "state_class": "pending",
                        "partition": "gpu-debug",
                        "job_name": "computemcp-3f780462ba7cf120cccb",
                        "user": "agent",
                        "cluster": "testcluster",
                        "managed_job_id": "job-1",
                    }
                ],
                parser_version="squeue-binding-v4",
            ),
            stderr=b"",
        )

    target = _target(tmp_path, deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    observed = await client.observe_job(
        target,
        request_id="rem03-observe",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
        cluster="testcluster",
        site_user="agent",
    )
    assert observed.status == "ok", observed
    payload = captured[-1]
    assert payload["op"] == "OBSERVE"
    assert "correlation_token" not in payload
    assert payload["partition"] == "gpu-debug"
    assert payload["cluster"] == "testcluster"
    assert payload["site_user"] == "agent"

    cancelled = await client.cancel_job(
        target,
        request_id="rem03-cancel",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
        cluster="testcluster",
        site_user="agent",
    )
    assert cancelled.status == "ok", cancelled
    assert cancelled.code == "cancel_requested"
    payload = captured[-1]
    assert payload["op"] == "CANCEL"
    assert "correlation_token" not in payload
    assert payload["partition"] == "gpu-debug"
    assert payload["cluster"] == "testcluster"
    assert payload["site_user"] == "agent"

    # Binding recovery without the additive known-ID fields keeps the legacy
    # exact protocol-1 payload.
    await client.observe_binding(
        target,
        request_id="rem03-binding",
        managed_job_id="job-1",
        plan_digest=PLAN_DIGEST,
    )
    payload = captured[-1]
    assert payload["partition"] is None
    assert payload["cluster"] is None
    assert payload["site_user"] is None
    assert payload["accounting_lookback_seconds"] is None

    # Binding fields are carried on every lifecycle wire frame; malformed
    # values never reach the helper.
    before = len(captured)
    submit = await client.lifecycle(
        target, _submit("rem03-submit", partition="gpu-debug")
    )
    assert submit.status == "ok", submit
    assert captured[-1]["partition"] == "gpu-debug"
    before = len(captured)
    for fields, code in (
        ({"partition": "bad partition"}, "invalid_partition"),
        ({"cluster": "bad cluster"}, "invalid_cluster"),
        ({"site_user": "bad user"}, "invalid_site_user"),
    ):
        result = await client.lifecycle(
            target,
            LifecycleRequest(
                request_id="rem03-invalid",
                op="OBSERVE",
                managed_job_id="job-1",
                scheduler_id="55555",
                **fields,
            ),
        )
        assert result.status == "rejected", (fields, result)
        assert result.code == code
    assert len(captured) == before

    old_session = _RecordingSession(protocol=2)
    old_client = SlurmOpsTransport("rosi", session=old_session)
    unsupported = await old_client.observe_job(
        target,
        request_id="rem03-v2",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    assert unsupported.status == "unsupported"
    assert unsupported.code == "unsupported_protocol"
    assert old_session.requests == []


async def test_transport_capabilities_and_v2_nodelist_rows(
    tmp_path,
):
    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.job_name_binding_v1 is True
    assert manifest.stdout_stderr_separated is True
    assert manifest.test_only_estimate is True
    assert manifest.parser_version == "computemcp-slurm-ops-parser-v8"
    assert manifest.parser_versions["squeue"] == "squeue-delimited-v4"
    assert manifest.parser_versions["sacct"] == "sacct-delimited-v4"
    assert manifest.parser_versions["squeue_binding"] == "squeue-binding-v4"
    assert manifest.parser_versions["sacct_binding"] == "sacct-binding-v4"

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        return SimpleNamespace(
            exit_status=0,
            stdout=_wire_response(
                "ok",
                "ok",
                [
                    {
                        "source": "squeue",
                        "scheduler_id": "10002",
                        "state": "RUNNING",
                        "normalized_state": "RUNNING",
                        "state_class": "running",
                        "partition": "gpu-long",
                        "job_name": "compute",
                        "user": "agent",
                        "cpus": 48,
                        "nodes": 2,
                        "time": "0:10",
                        "nodelist": "gpu[01-02,06]",
                        "reason": None,
                        "estimated_start": "2026-12-17T12:00:00Z",
                    }
                ],
                parser_version="squeue-delimited-v4",
            ),
            stderr=b"",
        )

    target = _target(tmp_path, deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    caps = client.capabilities(target)
    assert caps.job_name_binding_v1 is True
    assert caps.stdout_stderr_separated is True
    assert caps.test_only_estimate is True
    assert caps.to_dict()["job_name_binding_v1"] is True
    assert caps.to_dict()["parser_versions"]["squeue_binding"] == (
        "squeue-binding-v4"
    )
    result = await client.inspect(target, _inspect("rem04"))
    assert result.status == "ok", result
    assert result.parser_version == "squeue-delimited-v4"
    assert result.records[0]["nodelist"] == "gpu[01-02,06]"
    assert result.records[0]["normalized_state"] == "RUNNING"


async def test_transport_codes_state_and_accounting_fields(
    tmp_path,
):
    responses = {
        "INSPECT": _wire_response(
            "ok",
            "ok",
            [
                {
                    "source": "sacct",
                    "scheduler_id": "12345",
                    "state": "CANCELLED by 1000",
                    "normalized_state": "CANCELLED",
                    "state_class": "terminal",
                    "partition": "gpu-long",
                    "account": "proj",
                    "user": "agent",
                    "elapsed": "00:01:00",
                    "exit_code": "0:15",
                    "start": None,
                    "end": "2026-12-17T12:01:00Z",
                    "submit": "2026-12-17T11:59:00Z",
                    "job_name": "computemcp-3f780462ba7cf120cccb",
                    "comment": "",
                    "cluster": None,
                }
            ],
            parser_version="sacct-delimited-v4",
        ),
        "OBSERVE": _wire_response(
            "unavailable",
            "permission_denied",
            parser_version="squeue-binding-v4",
        ),
        "CANCEL": _wire_response(
            "inconclusive",
            "accounting_ambiguous",
            parser_version="sacct-binding-v4",
        ),
    }

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        payload = json.loads(stdin.decode("utf-8"))
        return SimpleNamespace(
            exit_status=0, stdout=responses[payload["op"]], stderr=b""
        )

    target = _target(tmp_path, deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    accounting = await client.inspect(
        target,
        _inspect_request_by_kind("rem05-accounting", "accounting", "12345"),
    )
    assert accounting.status == "ok", accounting
    row = accounting.records[0]
    assert row["normalized_state"] == "CANCELLED"
    assert row["state_class"] == "terminal"
    assert row["start"] is None
    assert row["submit"] == "2026-12-17T11:59:00Z"
    assert row["job_name"] == "computemcp-3f780462ba7cf120cccb"
    assert row["comment"] == ""

    permission = await client.observe_job(
        target,
        request_id="rem05-perm",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    assert permission.status == "unavailable"
    assert permission.code == "permission_denied"
    ambiguous = await client.cancel_job(
        target,
        request_id="rem05-ambiguous",
        managed_job_id="job-1",
        scheduler_id="55555",
        partition="gpu-debug",
    )
    assert ambiguous.status == "inconclusive"
    assert ambiguous.code == "accounting_ambiguous"


def _inspect_request_by_kind(request_id: str, kind: str, scheduler_id: str):
    return InspectRequest(
        request_id=request_id,
        op="INSPECT",
        kind=kind,
        filters=InspectFilters(
            partition="gpu-long",
            managed_job_id="job-1",
            scheduler_id=scheduler_id,
        ),
        timeout_s=10,
        max_output_bytes=262144,
    )


@pytest.mark.parametrize(
    "client_cls", (TransportClient, SlurmOpsTransport)
)
@pytest.mark.parametrize(
    "variant,expected_status,expected_variant",
    (
        ("base", "ok", "base"),
        ("timed_out", "ok", "timed_out"),
        ("unknown_variant", "ok", "unknown_variant"),
        (None, "ok", None),
    ),
)
async def test_transport_preserves_accounting_field_variant(
    tmp_path, client_cls, variant, expected_status, expected_variant
):
    body = {
        "status": "ok",
        "code": "ok",
        "records": [],
        "observed_at": "2023-11-14T22:13:20Z",
        "parser_version": "sacct-delimited-v4",
        "remote_cost": 1,
    }
    if variant is not None:
        body["sacct_field_variant"] = variant

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        return SimpleNamespace(
            exit_status=0,
            stdout=json.dumps(body, sort_keys=True).encode("utf-8"),
            stderr=b"",
        )

    target = _target(tmp_path, deploy_dir="/scratch/agent/bundle")
    client = client_cls(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    result = await client.inspect(
        target,
        _inspect_request_by_kind(
            "variant-" + str(variant), "accounting", "12345"
        ),
    )
    assert result.status == expected_status, result
    assert result.sacct_field_variant == expected_variant
    payload = result.to_dict()
    if expected_variant is None:
        assert "sacct_field_variant" not in payload
    else:
        assert payload["sacct_field_variant"] == expected_variant


@pytest.mark.parametrize(
    "client_cls", (TransportClient, SlurmOpsTransport)
)
async def test_transport_rejects_non_string_accounting_field_variant(
    tmp_path, client_cls
):
    body = {
        "status": "ok",
        "code": "ok",
        "records": [],
        "observed_at": "2023-11-14T22:13:20Z",
        "parser_version": "sacct-delimited-v4",
        "remote_cost": 1,
        "sacct_field_variant": 12,
    }

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        return SimpleNamespace(
            exit_status=0,
            stdout=json.dumps(body, sort_keys=True).encode("utf-8"),
            stderr=b"",
        )

    target = _target(tmp_path, deploy_dir="/scratch/agent/bundle")
    client = client_cls(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    result = await client.inspect(
        target,
        _inspect_request_by_kind("variant-bad", "accounting", "12345"),
    )
    assert result.status == "inconclusive"
    assert result.code == "malformed_response"
    assert result.sacct_field_variant is None
    assert "sacct_field_variant" not in result.to_dict()


async def test_transport_estimate_diagnostics_and_stdout_only_ack(
    tmp_path,
):
    responses = {
        "TEST_ONLY": _wire_response(
            "ok",
            "test_passed",
            [
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 0,
                    "plan_digest": PLAN_DIGEST,
                    "renderer_revision": RENDERER_REVISION,
                    "diagnostics": ["warning: wrapper notice"],
                    "estimated_start": 1765972800,
                    "estimate_status": "parsed",
                }
            ],
            parser_version="sbatch-delimited-v1",
        ),
        "SUBMIT": _wire_response(
            "inconclusive",
            "submit_ack_malformed",
            parser_version="sbatch-delimited-v1",
        ),
    }

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        payload = json.loads(stdin.decode("utf-8"))
        return SimpleNamespace(
            exit_status=0, stdout=responses[payload["op"]], stderr=b""
        )

    target = _target(tmp_path, deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    test_result = await client.test_only(target, _test_only("rem12-test"))
    assert test_result.status == "ok", test_result
    record = test_result.records[0]
    assert record["estimated_start"] == 1765972800
    assert record["estimate_status"] == "parsed"
    assert record["diagnostics"] == ["warning: wrapper notice"]
    submit = await client.lifecycle(target, _submit("rem12-submit"))
    assert submit.status == "inconclusive"
    assert submit.code == "submit_ack_malformed"


async def test_lifecycle_default_deadline_matches_mux_900_905(tmp_path):
    seen: list[tuple[str, object, object]] = []

    async def fake_runner(
        connection, helper_argv, *, stdin, timeout, env, max_output_bytes
    ):
        payload = json.loads(stdin.decode("utf-8"))
        seen.append((payload["op"], payload.get("timeout_s"), timeout))
        return SimpleNamespace(
            exit_status=0,
            stdout=_ok_response(
                code="ok",
                records=[BINDING_RECORD],
                parser_version="squeue-binding-v4",
                remote_cost=1,
            ),
            stderr=b"",
        )

    target = _target(Path("/tmp"), deploy_dir="/scratch/agent/bundle")
    client = SlurmOpsTransport(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )
    observed = await client.observe_job(
        target,
        request_id="observe-default-deadline",
        managed_job_id="job-1",
        scheduler_id="55555",
        plan_digest=PLAN_DIGEST,
    )
    assert observed.status == "ok", observed
    assert seen[-1] == ("OBSERVE", None, 905.0)

    cancelled = await client.cancel_job(
        target,
        request_id="cancel-default-deadline",
        managed_job_id="job-1",
        scheduler_id="55555",
        plan_digest=PLAN_DIGEST,
    )
    assert cancelled.status == "ok", cancelled
    assert seen[-1] == ("CANCEL", None, 905.0)

    explicit = _submit(request_id="submit-explicit-deadline", timeout_s=17)
    explicit_result = await client.lifecycle(target, explicit)
    assert explicit_result.status == "ok", explicit_result
    assert seen[-1] == ("SUBMIT", 17, 22.0)

async def test_direct_missing_route_reports_route_not_connected(tmp_path):
    target = _target(tmp_path)
    client = SlurmOpsTransport(target)
    result = await client.inspect(target, _inspect("no-open-route"))
    assert result.status == "unavailable"
    assert result.code == "route_not_connected"


async def test_lifecycle_mapping_rejects_removed_correlation_token_field():
    session = _RecordingSession()
    client = SlurmOpsTransport("rosi", session=session)
    target = _target(Path("/tmp"))
    result = await client.lifecycle(
        target,
        {
            "request_id": "old-wire-token",
            "op": "OBSERVE",
            "managed_job_id": "job-1",
            "correlation_token": "tok-abc123",
        },
    )
    assert result.status == "rejected", result
    assert result.code == "unknown_field", result
    assert session.requests == []
