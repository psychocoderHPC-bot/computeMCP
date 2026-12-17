# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared helpers for the I1 integration/e2e acceptance suite.

No live scheduler, SSH login node, network host or production configuration is
contacted.  Every helper works inside a per-test temporary directory.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import os
import shutil
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Mapping

import aiohttp
from aiohttp.test_utils import TestClient, TestServer

# Make tests/ and tests/fakes importable exactly like the top-level suite.
_TESTS_DIR = Path(__file__).resolve().parents[1]
_INTEGRATION_DIR = Path(__file__).resolve().parent
for _dir in (_TESTS_DIR, _INTEGRATION_DIR):
    if str(_dir) not in sys.path:
        sys.path.insert(0, str(_dir))

from fakes.slurm_ops import (  # noqa: E402
    Barrier,
    FakeClock,
    MuxTestHarness,
    NodeSpec,
    RecordingSlurmHelper,
)
from compute_mcp.bundle import (  # noqa: E402
    InspectFilters,
    InspectRequest,
    LifecycleRequest,
    RemoteResult,
    SlurmOpsTransport,
    TestOnlyRequest,
)
from compute_mcp.config import parse_config, load_config  # noqa: E402
from compute_mcp.gateway import Gateway  # noqa: E402
from compute_mcp.mcp_server import GatewayClient, build_server  # noqa: E402
from compute_mcp.ssh_backend import HelperResult, helper_environment  # noqa: E402

A_TOKEN = "tok-a"
B_TOKEN = "tok-b"
C_TOKEN = "tok-c"
ADMIN_TOKEN = "tok-admin"
BUNDLE_DIR = (
    Path(__file__).resolve().parents[2]
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
)


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


# ---------------------------------------------------------------------------
# Managed raw configuration builder (same shape as the contract tests)
# ---------------------------------------------------------------------------


def managed_raw() -> dict:
    return {
        "clients": {
            "A": {
                "token": A_TOKEN,
                "targets": ["rosi"],
                "job_limits": {"rosi": 2},
                "allowed_queues": {"rosi": ["short", "long"]},
                "slurm_discovery": {"rosi": ["gpu-debug", "gpu-long", "gpu"]},
                "slurm_tests": {"rosi": ["gpu-debug", "gpu-long", "gpu"]},
                "shared_create": {"rosi": True},
            },
            "B": {
                "token": B_TOKEN,
                "targets": ["rosi"],
                "job_limits": {"rosi": 1},
                "allowed_queues": {"rosi": ["short"]},
            },
            "C": {
                "token": C_TOKEN,
                "targets": ["rosi"],
                "job_limits": {"rosi": 1},
                "allowed_queues": {"rosi": ["long"]},
            },
            "admin": {"token": ADMIN_TOKEN, "targets": ["*"]},
        },
        "resource_pools": {
            "rosi-pool": {
                "max-active-jobs": 8,
                "max-total-nodes": 8,
                "max-total-gpus": 32,
                "max-total-cpus": 512,
                "max-total-memory": "1024000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "rosi": {
                "transport": "tunnel",
                "ssh_targets": ["rosi"],
                "user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "cluster_id": "rosi-cluster",
                "node": {"cpus": 64, "gpus": 4, "memory": "64000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "bundle": {
                    "source": "computemcp-slurm",
                    "deploy-dir": "/scratch/agent/bundle",
                },
                "slurm": {
                    "resource-pool": "rosi-pool",
                    "default-queue": "short",
                    "shared-queue": "short",
                    "sbatch": {
                        "partition": "gpu",
                        "account": "proj",
                        "qos": "normal",
                        "time": "01:00:00",
                        "ntasks-per-node": 1,
                    },
                    "sbatch-map": {
                        "nodes": "nodes",
                        "gpus-per-node": "gres",
                        "cpus-per-node": "cpus-per-task",
                        "memory-per-node": "mem",
                    },
                    "srun": {"ntasks-per-node": 1},
                    "srun-map": {
                        "nodes": "nodes",
                        "cpus-per-node": "cpus-per-task",
                    },
                    "inspect": {
                        "operations": [
                            "partitions",
                            "jobs",
                            "accounting",
                            "diagnose",
                        ],
                        "timeout-seconds": 10,
                        "max-output-bytes": 262144,
                        "cache-seconds": 30,
                    },
                    "discovery": {
                        "partitions": ["gpu-debug", "gpu-long", "gpu"],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                            "own-associations",
                        ],
                    },
                    "tests": {
                        "gpu-long": {
                            "pairs": [{"account": "proj-a", "qos": "normal"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "01:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "gpu": {
                            "pairs": [{"account": "proj", "qos": "normal"}],
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "02:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "gpu-debug": {
                            "pairs": [{"account": "proj", "qos": "debug"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                    },
                    "queues": {
                        "short": {
                            "partition": "gpu-debug",
                            "account": "proj",
                            "qos": "debug",
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                            "default-time": "00:10:00",
                        },
                        "long": {
                            "partition": "gpu",
                            "account": "proj",
                            "qos": "normal",
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "08:00:00",
                            "default-time": "01:00:00",
                        },
                    },
                },
            }
        },
    }


def discovery_source_raw() -> dict:
    """An unprofiled discovery-only source target with no queue profile."""

    return {
        "clients": {
            "S": {
                "token": A_TOKEN,
                "targets": ["source"],
                "job_limits": {"source": 0},
                "slurm_discovery": {"source": ["gpu-long"]},
            },
            "B": {
                "token": B_TOKEN,
                "targets": ["source"],
                "job_limits": {"source": 0},
            },
            "admin": {"token": ADMIN_TOKEN, "targets": ["*"]},
        },
        "targets": {
            "source": {
                "transport": "tunnel",
                "ssh_targets": ["source"],
                "job_transport": "mux",
                "user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "cluster_id": "source-cluster",
                "bundle": {
                    "source": "computemcp-slurm",
                    "deploy-dir": "/scratch/agent/bundle",
                },
                "slurm": {
                    "discovery": {
                        "partitions": ["gpu-long"],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                        ],
                    },
                    "sbatch": {"partition": "gpu-debug", "ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                },
            }
        },
    }


def redaction_source_raw() -> dict:
    """Discovery source carrying secrets/pins that must be redacted."""

    raw = discovery_source_raw()
    raw["targets"]["source"] = {
        "ssh_targets": ["source-login"],
        "user": "agent",
        "client_key": "/home/operator/.ssh/secret_key_path",
        "known_hosts": "/home/operator/.ssh/known_hosts_path",
        "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        "route_host_key_sha256": "SHA256:ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
        "host_key_check": "on",
        "cluster_id": "source-cluster",
        "job_transport": "direct",
        "bundle": {
            "source": "computemcp-slurm",
            "deploy-dir": "/scratch/operator/bundle",
            "provision-env": ["module load secretmod"],
        },
        "container": {
            "runtime": "apptainer",
            "storage-root": "/scratch/operator/root",
            "image": "docker://ubuntu:24.04",
            "gpus": ["nvidia"],
            "host-home": "/scratch/operator/home",
            "sandbox": True,
            "build-location": "login",
        },
        "slurm": {
            "discovery": {
                "partitions": ["gpu-long"],
                "fields": ["partition-limits", "node-shapes", "gpu-types"],
            },
            "sbatch": {"partition": "gpu-debug", "ntasks-per-node": 1},
            "srun": {"ntasks-per-node": 1},
        },
    }
    return raw


# ---------------------------------------------------------------------------
# TOML writer (same scalar handling as the gateway tests)
# ---------------------------------------------------------------------------


def _toml_scalar(value) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_toml_scalar(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{ " + ", ".join(
            f"{json.dumps(str(k))} = {_toml_scalar(v)}"
            for k, v in value.items()
        ) + " }"
    raise TypeError(type(value))


def dump_toml(data: dict) -> str:
    lines: list[str] = []

    def emit(prefix: str, table: dict) -> None:
        scalars = {k: v for k, v in table.items() if not isinstance(v, dict)}
        subtables = {k: v for k, v in table.items() if isinstance(v, dict)}
        if prefix:
            lines.append("")
            lines.append(f"[{prefix}]")
        for key, value in scalars.items():
            lines.append(f"{json.dumps(str(key))} = {_toml_scalar(value)}")
        for key, sub in subtables.items():
            part = json.dumps(str(key))
            emit(f"{prefix}.{part}" if prefix else part, sub)

    emit("", data)
    return "\n".join(lines) + "\n"


def write_config(path: Path, raw: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dump_toml(raw), encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# Helper result rows
# ---------------------------------------------------------------------------


def managed_node(
    partition: str = "gpu-long",
    node: str = "n1",
    *,
    state: str = "idle",
    unavailable: bool = False,
    cpus: int = 64,
    gpus: int = 4,
    memory_mib: int | None = 64000,
    gpu_type: str = "a100",
    features: tuple[str, ...] = ("gpu",),
    state_flags: tuple[str, ...] = (),
    partition_node_count: int = 1,
    partition_state: str = "up",
    partition_unavailable: bool = False,
    time_limit_minutes: int = 60,
    gres: str | None = None,
) -> dict:
    if gres is None:
        gres = f"gpu:{gpu_type}:{gpus}" if gpus else ""
    return {
        "partition": partition,
        "node": node,
        "state": state,
        "state_flags": list(state_flags),
        "unavailable": unavailable,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": gres,
        "gpus": [{"type": gpu_type, "count": gpus}] if gpus else [],
        "gpu_count": gpus,
        "features": list(features),
        "partition_state": partition_state,
        "partition_unavailable": partition_unavailable,
        "partition_time_limit_minutes": time_limit_minutes,
        "partition_time_limit_unlimited": False,
        "partition_node_count": partition_node_count,
    }


def job_row(
    scheduler_id: str = "500",
    *,
    state: str = "PENDING",
    partition: str = "gpu",
    job_name: str = "job",
    user: str = "alice",
    reason: str = "Resources",
    estimated_start: str | None = None,
    source: str = "squeue",
) -> dict:
    return {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "partition": partition,
        "job_name": job_name,
        "user": user,
        "cpus": 4,
        "nodes": 1,
        "time": "00:01:00",
        "nodelist": None,
        "reason": reason,
        "estimated_start": estimated_start,
    }


def accounting_row(
    scheduler_id: str = "500",
    *,
    state: str = "COMPLETED",
    partition: str = "gpu",
    account: str = "proj",
    user: str = "alice",
    start: str = "2023-11-14T22:13:20Z",
    end: str = "2023-11-14T22:15:20Z",
    source: str = "sacct",
) -> dict:
    return {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "partition": partition,
        "account": account,
        "user": user,
        "elapsed": "00:01:00",
        "exit_code": "0:0",
        "start": start,
        "end": end,
    }


def assoc_row(
    account: str,
    partition: str = "gpu-long",
    qos: str = "normal",
) -> dict:
    return {
        "source": "sacctmgr",
        "user": "alice",
        "account": account,
        "partition": partition,
        "qos": qos,
        "default_qos": qos,
        "max_nodes": 4,
        "max_nodes_unlimited": False,
    }


def managed_helper_results(
    helper,
    *,
    records=None,
    test_status: str = "ok",
    test_code: str = "test_passed",
) -> None:
    if records is None:
        records = [
            managed_node("gpu-long", "n3"),
            managed_node("gpu", "n2"),
            managed_node("gpu-debug", "n1", cpus=24, gpus=1),
        ]
    helper.set_result(
        "INSPECT",
        status="ok",
        code="ok",
        records=records,
        observed_at="2023-11-14T22:13:20Z",
    )
    helper.set_result(
        "TEST_ONLY",
        status=test_status,
        code=test_code,
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0 if test_status == "ok" else 1,
                "diagnostics": [],
            }
        ],
    )
    helper.set_result(
        "SUBMIT",
        status="ok",
        code="accepted",
        records=[
            {
                "scheduler_id": "55555",
                "cluster": "testcluster",
                "managed_job_id": "job-x",
            }
        ],
    )
    helper.set_result(
        "OBSERVE",
        status="ok",
        code="ok",
        records=[
            {"scheduler_id": "55555", "state": "PENDING", "partition": "gpu"}
        ],
    )
    helper.set_result(
        "CANCEL",
        status="ok",
        code="cancel_requested",
        records=[{"scheduler_id": "55555", "cancel_requested": True}],
    )


# ---------------------------------------------------------------------------
# Managed gateway harness
# ---------------------------------------------------------------------------


class ManagedTunnel:
    def __init__(
        self,
        *,
        mux=None,
        route: str = "rosi",
        deploy_dir: str = "/scratch/agent/bundle",
    ):
        self.connection = object()
        self.route = route
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = mux
        self.deploy_dir = deploy_dir
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


async def open_managed(
    tmp_path: Path,
    *,
    raw: dict | None = None,
    mode: str = "mux",
    helper_protocol: int = 3,
    max_sessions: int = 1,
    configure_helper: bool = True,
    state_name: str = "state",
    open_route: bool = True,
    config_path: Path | None = None,
    target_name: str = "rosi",
    transport=None,
    provisioner=None,
    route_name: str | None = None,
    configure_default_helper: bool = True,
):
    harness = MuxTestHarness(
        max_sessions=max_sessions,
        protocol=3,
        timeout=5.0,
    )
    if helper_protocol != 3:
        harness.helper.set_protocol(helper_protocol)
    route = route_name or target_name
    await harness.open_route(route)
    if mode == "mux":
        session = await harness.open_mux(route=route)
    else:
        session = await harness.open_direct(route=route)
    helper = harness.helper
    if configure_default_helper and configure_helper:
        managed_helper_results(helper)
    if config_path is not None:
        if raw is not None:
            write_config(config_path, raw)
        cfg = load_config(config_path)
    else:
        cfg = parse_config(copy.deepcopy(raw if raw is not None else managed_raw()))
    if transport is None:
        transport = SlurmOpsTransport(session_provider=lambda target: session)
    state_root = tmp_path / state_name
    gw = Gateway(
        cfg,
        state_root=state_root,
        slurm_transport=transport,
        provisioner=provisioner,
    )

    async def opener(target, route_, factor=None, generation=0):
        return ManagedTunnel(
            mux=session if mode == "mux" else None,
            route=route_,
            deploy_dir="/scratch/agent/bundle",
        )

    gw.route_opener = opener
    if open_route:
        await gw.open_target(target_name)
    return SimpleNamespace(
        gw=gw,
        harness=harness,
        helper=helper,
        session=session,
        cfg=cfg,
        transport=transport,
        state_root=state_root,
        tmp_path=tmp_path,
        mode=mode,
    )


@contextlib.asynccontextmanager
async def running_client(gw: Gateway):
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    try:
        yield client
    finally:
        await client.close()


def server_url(client: TestClient) -> str:
    return f"http://127.0.0.1:{client.server.port}"


# ---------------------------------------------------------------------------
# Subprocess CLI / shim / MCP helpers
# ---------------------------------------------------------------------------


def _cli_argv(script: str, module: str) -> list[str]:
    candidate = Path(sys.executable).parent / script
    if candidate.is_file():
        return [str(candidate)]
    return [sys.executable, "-m", module]


async def run_process(
    argv: list[str],
    *,
    env: Mapping[str, str] | None = None,
    cwd: str | Path | None = None,
    timeout: float = 30.0,
) -> SimpleNamespace:
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=dict(env) if env is not None else None,
        cwd=str(cwd) if cwd is not None else None,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise
    return SimpleNamespace(
        returncode=proc.returncode,
        stdout=out.decode("utf-8", "replace"),
        stderr=err.decode("utf-8", "replace"),
    )


async def run_gatewayctl(
    base: str,
    token: str,
    config_path: Path,
    *args: str,
    timeout: float = 30.0,
):
    argv = _cli_argv("computeMCP-gatewayctl", "compute_mcp.control")
    argv += [
        f"--config={config_path}",
        f"--gateway={base}",
        f"--token={token}",
        *args,
    ]
    return await run_process(argv, timeout=timeout)


async def run_shim(
    base: str,
    token: str,
    *args: str,
    timeout: float = 30.0,
    extra_env: Mapping[str, str] | None = None,
):
    argv = _cli_argv("computeMCP-slurm", "compute_mcp.slurm_cli") + list(args)
    env = dict(os.environ)
    env["COMPUTEMCP_GATEWAY"] = base
    env["COMPUTEMCP_TOKEN"] = token
    if extra_env:
        env.update({str(k): str(v) for k, v in extra_env.items()})
    return await run_process(argv, env=env, timeout=timeout)


async def mcp_call(base: str, token: str, name: str, arguments: dict):
    client = GatewayClient(base, token)
    server = build_server(client)
    try:
        result = await server.call_tool(name, arguments)
        return json.loads(result.content[0].text)
    finally:
        await client.close()


async def mcp_call_error(base: str, token: str, name: str, arguments: dict):
    client = GatewayClient(base, token)
    server = build_server(client)
    try:
        await server.call_tool(name, arguments)
    except Exception as exc:  # noqa: BLE001 - tests inspect the tool error
        return exc
    finally:
        await client.close()
    raise AssertionError("expected MCP tool error")


def parse_structured_stderr(text: str) -> dict:
    text = text.strip()
    start = text.find("{")
    assert start >= 0, text
    decoded, _ = json.JSONDecoder().raw_decode(text[start:])
    assert isinstance(decoded, dict)
    return decoded


# ---------------------------------------------------------------------------
# Stub transport for cross-process admission tests
# ---------------------------------------------------------------------------


class StubSlurmTransport:
    """Minimal typed transport backed by a shared append-only submit log."""

    def __init__(
        self,
        *,
        log_path: Path | None = None,
        state: str = "PENDING",
        scheduler_id: str = "500",
        cluster: str = "testcluster",
    ):
        self.log_path = Path(log_path) if log_path is not None else None
        self.state = state
        self.scheduler_id = scheduler_id
        self.cluster = cluster
        self.submissions = 0
        self.cancels = 0
        self.observed = 0

    def capabilities(self, target=None):
        return {
            "available": True,
            "reason": None,
            "operations": [
                "INSPECT",
                "TEST_ONLY",
                "SUBMIT",
                "OBSERVE",
                "CANCEL",
            ],
            "inspect_kinds": [
                "partitions",
                "jobs",
                "accounting",
                "diagnose",
                "discover_partitions",
                "own_associations",
            ],
            "protocol": 1,
            "helper_protocol": 1,
            "min_helper_protocol": 1,
            "mux_protocol": 3,
        }

    def _append(self, payload: Mapping[str, Any]) -> None:
        if self.log_path is None:
            return
        line = json.dumps(dict(payload), sort_keys=True) + "\n"
        fd = os.open(
            self.log_path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600
        )
        try:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX)
            os.write(fd, line.encode("utf-8"))
            os.fsync(fd)
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    async def test_plan(
        self, target, plan, *, request_id: str, rendered=None, timeout=None
    ):
        return RemoteResult(
            status="ok",
            code="test_passed",
            records=(
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 0,
                    "diagnostics": [],
                },
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="stub-1",
            remote_cost=1,
        )

    async def test_only(self, target, request, *, timeout=None):
        return await self.test_plan(target, None, request_id=request.request_id)

    async def submit_plan(
        self,
        target,
        plan,
        *,
        managed_job_id: str,
        correlation_token: str,
        request_id: str,
        rendered=None,
        timeout=None,
    ):
        self.submissions += 1
        self._append(
            {
                "target": getattr(target, "name", str(target)),
                "managed_job_id": managed_job_id,
                "request_id": request_id,
                "plan_digest": getattr(plan, "plan_digest", None),
            }
        )
        return RemoteResult(
            status="ok",
            code="accepted",
            records=(
                {
                    "scheduler_id": self.scheduler_id,
                    "cluster": self.cluster,
                    "managed_job_id": managed_job_id,
                },
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="stub-1",
            remote_cost=1,
        )

    async def observe_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id=None,
        scheduler_id=None,
        plan_digest=None,
        timeout=None,
    ):
        self.observed += 1
        return RemoteResult(
            status="ok",
            code="ok",
            records=(
                {
                    "scheduler_id": scheduler_id or self.scheduler_id,
                    "state": self.state,
                    "partition": "gpu",
                },
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="stub-1",
            remote_cost=1,
        )

    async def cancel_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id=None,
        scheduler_id=None,
        plan_digest=None,
        timeout=None,
    ):
        self.cancels += 1
        return RemoteResult(
            status="ok",
            code="cancel_requested",
            records=(
                {
                    "scheduler_id": scheduler_id or self.scheduler_id,
                    "cancel_requested": True,
                },
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="stub-1",
            remote_cost=1,
        )

    async def inspect(self, target, request, *, timeout=None):
        return RemoteResult(
            status="ok",
            code="ok",
            records=(),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="stub-1",
            remote_cost=1,
        )

    async def lifecycle(self, target, request, *, timeout=None):
        if request.op == "SUBMIT":
            return await self.submit_plan(
                target,
                None,
                managed_job_id=request.managed_job_id or "job",
                correlation_token=request.correlation_token or "tok",
                request_id=request.request_id,
            )
        if request.op == "OBSERVE":
            return await self.observe_job(
                target,
                request_id=request.request_id,
                managed_job_id=request.managed_job_id,
                scheduler_id=request.scheduler_id,
            )
        return await self.cancel_job(
            target,
            request_id=request.request_id,
            managed_job_id=request.managed_job_id,
            scheduler_id=request.scheduler_id,
        )


# ---------------------------------------------------------------------------
# Real bundled helper + FakeSlurm executable wrappers
# ---------------------------------------------------------------------------


def make_clean_tools(tmp_path: Path, fake_slurm) -> Path:
    """Write clean tool wrappers that run the F1 fake Slurm commands.

    The managed helper is executed with a strict clean environment
    (PATH/LANG/LC_ALL/COMPUTEMCP_SLURM_TOOLS_DIR only).  The wrappers supply the
    fake cluster's state/config paths internally so the helper never needs
    inherited FAKE_SLURM_* variables.
    """

    fake_module = _TESTS_DIR / "fakes" / "fake_slurm.py"
    tools_dir = tmp_path / "clean-tools"
    tools_dir.mkdir(parents=True, exist_ok=True)
    state_dir = str(fake_slurm.state_dir)
    log_path = str(fake_slurm.log_path)
    cluster = str(fake_slurm.cluster)
    config_path = str(fake_slurm.config_path)
    for command in (
        "sbatch",
        "squeue",
        "scancel",
        "sinfo",
        "srun",
        "sacct",
        "sacctmgr",
        "scontrol",
    ):
        script = f"""#!/usr/bin/python3
import os, runpy, sys
os.environ["FAKE_SLURM_STATE"] = {state_dir!r}
os.environ["FAKE_SLURM_LOG"] = {log_path!r}
os.environ["FAKE_SLURM_CLUSTER"] = {cluster!r}
os.environ["FAKE_SLURM_CONFIG"] = {config_path!r}
sys.argv = [{str(fake_module)!r}, {command!r}] + sys.argv[1:]
runpy.run_path({str(fake_module)!r}, run_name="__main__")
"""
        path = tools_dir / command
        path.write_text(script, encoding="utf-8")
        path.chmod(0o755)
    return tools_dir


class LocalHelperRunner:
    """Run the fixed helper local argv with clean env, recording exact input."""

    def __init__(self, *, cwd: Path | None = None):
        self.cwd = cwd
        self.calls: list[dict[str, Any]] = []

    async def __call__(
        self,
        connection,
        helper_argv,
        *,
        stdin=b"",
        timeout: float = 15.0,
        env=None,
        max_output_bytes: int = 262144,
        kill_grace: float = 2.0,
    ):
        stdin_bytes = stdin.encode("utf-8") if isinstance(stdin, str) else bytes(stdin or b"")
        call = {
            "argv": tuple(str(item) for item in helper_argv),
            "env": dict(env or {}),
            "stdin": stdin_bytes.decode("utf-8", "replace"),
            "cwd": str(self.cwd or ""),
            "started_at": time.time(),
        }
        self.calls.append(call)
        proc = await asyncio.create_subprocess_exec(
            *call["argv"],
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=call["env"],
            cwd=str(self.cwd) if self.cwd is not None else None,
        )
        try:
            out, err = await asyncio.wait_for(
                proc.communicate(stdin_bytes), timeout=timeout
            )
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            raise
        call["exit_code"] = proc.returncode
        return HelperResult(
            exit_status=proc.returncode,
            stdout=out[:max_output_bytes],
            stderr=err[:max_output_bytes],
        )


def default_fake_slurm_partitions(fake_slurm) -> None:
    fake_slurm.add_partition(
        "gpu-debug",
        nodes=[
            NodeSpec(
                "n1",
                cpus=24,
                gpus=1,
                memory_mib=64000,
                gpu_type="a100",
                features=("gpu", "debug"),
            )
        ],
        max_time_minutes=30,
        gpu_type="a100",
        features=("gpu", "debug"),
    )
    fake_slurm.add_partition(
        "gpu-long",
        nodes=[
            NodeSpec(
                "n3",
                cpus=64,
                gpus=4,
                memory_mib=64000,
                gpu_type="a100",
                features=("gpu",),
            )
        ],
        max_time_minutes=60,
        gpu_type="a100",
        features=("gpu",),
    )
    fake_slurm.add_partition(
        "gpu",
        nodes=[
            NodeSpec(
                "n2",
                cpus=64,
                gpus=4,
                memory_mib=64000,
                gpu_type="a100",
                features=("gpu",),
            )
        ],
        max_time_minutes=480,
        gpu_type="a100",
        features=("gpu",),
    )
    fake_slurm.add_account_qos_pair("proj", "normal")
    fake_slurm.add_account_qos_pair("proj", "debug")
    fake_slurm.add_account_qos_pair("proj-a", "normal")


# ---------------------------------------------------------------------------
# Worked example TOML (C05)
# ---------------------------------------------------------------------------


def worked_example_toml() -> str:
    return """[targets.rosi-long]
ssh_targets = ["rosi"]
job_transport = "mux"
user = "agent"
client_key = "/home/operator/.ssh/computemcp_container"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
host_key_algorithms = ["ssh-ed25519"]
sharing = "exclusive"
auto_connect = false
provision_timeout = 960.0
root_mode = "clean"
home_base = "/scratch/operator/rosi-long/home"

[targets.rosi-long.bundle]
source = "computemcp-container"

[targets.rosi-long.node]
cpus = 96
gpus = 4
memory = "256000M"

[targets.rosi-long.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 1

[targets.rosi-long.slurm.sbatch]
partition = "gpu-long"
account = "proj-a"
qos = "normal"
time = "01:00:00"
ntasks-per-node = 1

[targets.rosi-long.slurm.sbatch-map]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"

[targets.rosi-long.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.rosi-long.slurm.srun-map]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.rosi-long.container]
runtime = "apptainer"
storage-root = "/scratch/operator/rosi-long"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
host-home = "/scratch/operator/rosi-long/home"
sandbox = true
build-location = "compute"
"""
