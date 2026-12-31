# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared helpers for the integration/e2e test suite.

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
import tempfile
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

import fakes.slurm_ops as _fake_ops  # noqa: E402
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
from compute_mcp.jobs import managed_job_name  # noqa: E402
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


def managed_raw(storage_root: str | Path | None = None) -> dict:
    if storage_root is None:
        root = "/scratch/agent/rosi"
    else:
        root = str(storage_root)
    return {
        "config-version": 2,
        "clients": {
            "A": {
                "token": A_TOKEN,
                "access": {
                    "rosi": {
                        "max-jobs": 2,
                        "shared-create": True,
                        "queues": {
                            "short": {
                                "environments": ["development"],
                                "test": True,
                                "associations": True,
                                "shared-use": True,
                            },
                            "long": {
                                "environments": ["development"],
                                "test": True,
                                "associations": True,
                            },
                            "gpu-long": {
                                "environments": ["development"],
                                "test": True,
                                "associations": True,
                            },
                        },
                    }
                },
            },
            "B": {
                "token": B_TOKEN,
                "access": {
                    "rosi": {
                        "max-jobs": 1,
                        "queues": {
                            "short": {
                                "environments": ["development"],
                                "max-jobs": 1,
                            },
                        },
                    }
                },
            },
            "C": {
                "token": C_TOKEN,
                "access": {
                    "rosi": {
                        "max-jobs": 1,
                        "queues": {
                            "long": {
                                "environments": ["development"],
                                "max-jobs": 1,
                            },
                        },
                    }
                },
            },
            "admin": {
                "token": ADMIN_TOKEN,
                "admin": True,
                "access": {
                    "rosi": {
                        "max-jobs": 8,
                        "shared-create": True,
                        "queues": {
                            "short": {
                                "environments": ["development"],
                                "test": True,
                                "associations": True,
                                "shared-use": True,
                            },
                            "long": {
                                "environments": ["development"],
                                "test": True,
                                "associations": True,
                            },
                            "gpu-long": {
                                "environments": ["development"],
                                "test": True,
                                "associations": True,
                            },
                        },
                    }
                },
            },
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
                "cluster_id": "testcluster",
                "home_base": f"{root}-homes",
                "node": {"cpus": 64, "gpus": 4, "memory": "64000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "bundle": {
                    "source": "computemcp-container",
                    "deploy-dir": "/scratch/agent/bundle",
                },
                "container": {
                    "runtime": "apptainer",
                    "storage-root": root,
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "host-home": f"{root}-host-home",
                },
                "slurm": {
                    "resource-pool": "rosi-pool",
                    "default-queue": "short",
                    "shared-queue": "short",
                    "sbatch": {
                        "ntasks-per-node": 1,
                        "mapping": {
                            "nodes": "nodes",
                            "gpus-per-node": "gres",
                            "cpus-per-node": "cpus-per-task",
                            "memory-per-node": "mem",
                        },
                    },
                    "srun": {
                        "ntasks-per-node": 1,
                        "mapping": {
                            "nodes": "nodes",
                            "cpus-per-node": "cpus-per-task",
                        },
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
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                            "own-associations",
                        ],
                    },
                },
                "queues": {
                    "short": {
                        "partition": "gpu-debug",
                        "account": "proj",
                        "qos": "debug",
                        "default-environment": "development",
                        "default-time": "00:10:00",
                        "limits": {
                            "nodes": 1,
                            "gpus-per-node": 1,
                            "cpus-per-node": 24,
                            "mem-per-node": "64000M",
                            "time": "00:30:00",
                        },
                        "test": {
                            "pairs": [
                                {"account": "proj", "qos": "debug"}
                            ],
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "environments": {"development": {}},
                    },
                    "long": {
                        "partition": "gpu",
                        "account": "proj",
                        "qos": "normal",
                        "default-environment": "development",
                        "default-time": "01:00:00",
                        "limits": {
                            "nodes": 2,
                            "gpus-per-node": 4,
                            "cpus-per-node": 64,
                            "mem-per-node": "64000M",
                            "time": "08:00:00",
                        },
                        "test": {
                            "pairs": [
                                {"account": "proj", "qos": "normal"}
                            ],
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "02:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "environments": {"development": {}},
                    },
                    "gpu-long": {
                        "partition": "gpu-long",
                        "account": "proj",
                        "qos": "normal",
                        "default-environment": "development",
                        "default-time": "00:30:00",
                        "limits": {
                            "nodes": 1,
                            "gpus-per-node": 4,
                            "cpus-per-node": 64,
                            "mem-per-node": "64000M",
                            "time": "01:00:00",
                        },
                        "test": {
                            "pairs": [
                                {"account": "proj-a", "qos": "normal"}
                            ],
                            "max-nodes": 1,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "01:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "environments": {"development": {}},
                    },
                },
            }
        },
    }


def discovery_source_raw() -> dict:
    """A discovery-only source target with a single stub queue."""

    return {
        "config-version": 2,
        "resource_pools": {
            "source-pool": {
                "max-active-jobs": 2,
                "max-total-nodes": 1,
                "max-total-gpus": 4,
                "max-total-cpus": 64,
                "max-total-memory": "64000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "clients": {
            "S": {
                "token": A_TOKEN,
                "access": {
                    "source": {
                        "max-jobs": 0,
                        "queues": {"gpu-long": {}},
                    }
                },
            },
            "B": {
                "token": B_TOKEN,
                "access": {},
            },
            "admin": {
                "token": ADMIN_TOKEN,
                "admin": True,
                "access": {
                    "source": {
                        "max-jobs": 0,
                        "queues": {"gpu-long": {}},
                    }
                },
            },
        },
        "targets": {
            "source": {
                "transport": "tunnel",
                "ssh_targets": ["source"],
                "job_transport": "mux",
                "user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "cluster_id": "source-cluster",
                "home_base": "/scratch/agent/source-home",
                "bundle": {
                    "source": "computemcp-container",
                    "deploy-dir": "/scratch/agent/bundle",
                },
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/source-root",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                },
                "slurm": {
                    "resource-pool": "source-pool",
                    "sbatch": {"ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                    "inspect": {
                        "operations": [
                            "partitions",
                            "jobs",
                            "accounting",
                            "diagnose",
                        ],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                        ],
                    },
                },
                "queues": {"gpu-long": {}},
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
            "source": "computemcp-container",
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
            "resource-pool": "source-pool",
            "sbatch": {"ntasks-per-node": 1},
            "srun": {"ntasks-per-node": 1},
            "inspect": {
                "operations": [
                    "partitions",
                    "jobs",
                    "accounting",
                    "diagnose",
                ],
                "fields": [
                    "partition-limits",
                    "node-shapes",
                    "gpu-types",
                ],
            },
        },
        "queues": {"gpu-long": {}},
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


def managed_binding_row(
    record,
    *,
    scheduler_id: str = "55555",
    state: str = "PENDING",
    partition: str | None = None,
    job_name: str | None = None,
    comment: str | None = None,
    user: str | None = "agent",
    managed_job_id: str | None = None,
    source: str = "squeue",
) -> dict:
    """Build a canonical scheduler row proving a persisted managed binding.

    The defaults mirror the helper unit-separated squeue binding
    projection and the persisted record's partition/job id/token.  Callers
    mutate or pass overrides for negative fail-closed coverage.
    """
    return {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "partition": partition if partition is not None else record.partition,
        "job_name": (
            job_name
            if job_name is not None
            else managed_job_name(record.job_id)
        ),
        "comment": (
            comment if comment is not None else "ignored-comment"
        ),
        "user": user,
        "managed_job_id": (
            managed_job_id
            if managed_job_id is not None
            else record.job_id
        ),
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
                "estimated_start": None,
                "estimate_status": "absent",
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
            {
                "source": "squeue",
                "scheduler_id": "55555",
                "state": "PENDING",
                "partition": "gpu-debug",
                "job_name": managed_job_name("job-x"),
                "user": "agent",
                "managed_job_id": "job-x",
            }
        ],
    )
    helper.set_result(
        "CANCEL",
        status="ok",
        code="cancel_requested",
        records=[{"scheduler_id": "55555", "cancel_requested": True}],
    )
    helper.set_result(
        "ATTACH",
        status="ok",
        code="ok",
        records=[
            {
                "managed_job_id": "job-x",
                "scheduler_id": "55555",
                "node": "n1",
                "relay_endpoint": "127.0.0.1:4100",
                "container_endpoint": "127.0.0.1:4101",
            }
        ],
    )
    helper.set_result(
        "DETACH",
        status="ok",
        code="detached",
        records=[{"managed_job_id": "job-x", "detached": True}],
    )


# ---------------------------------------------------------------------------
# Managed-lifecycle-capable fake helper/harness (ADD ATTACH/DETACH without editing fakes)
# ---------------------------------------------------------------------------

_LIFECYCLE_CAPABILITIES = (
    "INSPECT",
    "TEST_ONLY",
    "SUBMIT",
    "OBSERVE",
    "CANCEL",
    "ATTACH",
    "DETACH",
)


class LifecycleRecordingSlurmHelper(RecordingSlurmHelper):
    """Recording helper that also accepts ``ATTACH``/``DETACH`` ops."""

    def __init__(
        self,
        *,
        protocol: int = 3,
        capabilities=_LIFECYCLE_CAPABILITIES,
        **kwargs,
    ) -> None:
        super().__init__(
            protocol=protocol,
            capabilities=tuple(capabilities),
            **kwargs,
        )

    def _evaluate_in_process(self, request):
        op = request.get("op")
        if op not in ("ATTACH", "DETACH"):
            return super()._evaluate_in_process(request)
        request_id = request.get("request_id")
        with self._lock:
            results = dict(self._results)
        result = results.get(str(op), {})
        if not isinstance(result, dict):
            result = {}
        response = {
            "protocol": 1,
            "request_id": request_id,
            "op": op,
            "status": "ok",
            "code": "",
            "records": [],
            "observed_at": self.clock.iso(),
            "parser_version": (
                "computemcp-provision-attach-v1"
                if op == "ATTACH"
                else "computemcp-provision-detach-v1"
            ),
            "remote_cost": 0,
        }
        supported = self.protocol >= 3 and op in self.capabilities
        if not supported:
            response["status"] = "unsupported"
            response["code"] = "unsupported_capability"
        else:
            response["status"] = str(result.get("status", "ok"))
            response["code"] = str(result.get("code", ""))
            response["records"] = list(result.get("records", []))
            for key in ("observed_at", "parser_version", "remote_cost"):
                if key in result:
                    response[key] = result[key]
        raw = json.dumps(response, sort_keys=True).encode("utf-8")
        return raw, response, [], False


async def _lifecycle_request(
    session,
    op_name: str,
    payload: Mapping[str, Any] | None,
    *,
    request_id: str | None,
    timeout: float | None,
):
    session._require_open()
    session._check_fault(op_name)
    req = dict(payload or {})
    req["op"] = op_name
    req_id = request_id or req.get("request_id") or session._next_request_id()
    req["request_id"] = req_id
    stdin = json.dumps(req, sort_keys=True)
    if session._request_unsupported(op_name):
        response = session._unsupported_response(
            op_name, req_id, session._unsupported_code()
        )
    else:
        if req_id in session._typed_request_ids:
            session.harness._violation(
                "duplicate_frame",
                session=session.session_id,
                detail=f"duplicate request_id {req_id}",
            )
            session.harness.duplicate_frames_detected = True
            raise _fake_ops.DuplicateFrameError(
                f"duplicate request_id {req_id}"
            )
        session._typed_request_ids.add(req_id)
        raw = session.harness.helper.handle(req, cwd=session.harness.root)
        response = json.loads(raw.decode("utf-8"))
    if session.transport == "direct":
        argv = (str(session.harness.helper.script_path), op_name, req_id)
    else:
        argv = ("computemcp-mux.py", op_name, req_id)
    session._record_command(
        op_name,
        argv,
        stdin=stdin,
        stdout=json.dumps(response, sort_keys=True),
        exit_code=0,
        extra={"status": response.get("status")},
    )
    return response


class LifecycleMuxSession(_fake_ops.MuxSession):
    async def request(
        self,
        op: str,
        payload: Mapping[str, Any] | None = None,
        *,
        request_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        op_name = str(op).upper()
        if op_name in ("ATTACH", "DETACH"):
            return await _lifecycle_request(
                self,
                op_name,
                payload,
                request_id=request_id,
                timeout=timeout,
            )
        return await super().request(
            op, payload, request_id=request_id, timeout=timeout
        )


class LifecycleDirectSession(_fake_ops.DirectSession):
    async def request(
        self,
        op: str,
        payload: Mapping[str, Any] | None = None,
        *,
        request_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        op_name = str(op).upper()
        if op_name in ("ATTACH", "DETACH"):
            return await _lifecycle_request(
                self,
                op_name,
                payload,
                request_id=request_id,
                timeout=timeout,
            )
        return await super().request(
            op, payload, request_id=request_id, timeout=timeout
        )


class LifecycleMuxTestHarness(MuxTestHarness):
    """MuxTestHarness with a lifecycle-capable helper and direct/mux sessions."""

    def __init__(
        self,
        *,
        max_sessions: int = 1,
        protocol: int = 3,
        timeout: float = 5.0,
        root: str | Path | None = None,
        clock: FakeClock | None = None,
    ) -> None:
        auto_root = root is None
        if auto_root:
            root = tempfile.mkdtemp(prefix="cm-mux-harness-")
        root_path = Path(root)
        helper = LifecycleRecordingSlurmHelper(
            protocol=protocol,
            root=root_path / "helper",
            clock=clock,
        )
        super().__init__(
            max_sessions=max_sessions,
            protocol=protocol,
            timeout=timeout,
            helper=helper,
            root=root_path,
            clock=clock,
        )
        self._owns_root = auto_root

    async def open_mux(self, *, protocol=None, route="default"):
        if route not in self._routes or not self._routes[route].is_open:
            await self.open_route(route)
        route_obj = self._require_route(route)
        client_protocol = self.protocol if protocol is None else int(protocol)
        if client_protocol < self.MIN_PROTOCOL or self.protocol < self.MIN_PROTOCOL:
            self._violation(
                "bad_version", client=client_protocol, server=self.protocol
            )
            raise _fake_ops.UnsupportedProtocolError(
                f"mux protocol negotiation failed: client={client_protocol} "
                f"server={self.protocol} minimum={self.MIN_PROTOCOL}"
            )
        negotiated = min(client_protocol, self.protocol)
        session = self._allocate_session(route_obj, "mux")
        mux = LifecycleMuxSession(
            self,
            route_obj,
            session.session_id,
            negotiated_protocol=negotiated,
        )
        route_obj.sessions.append(mux)
        self.negotiated_protocol = negotiated
        return mux

    async def open_direct(self, *, route="default"):
        if route not in self._routes or not self._routes[route].is_open:
            await self.open_route(route)
        route_obj = self._require_route(route)
        session = self._allocate_session(route_obj, "direct")
        direct = LifecycleDirectSession(self, route_obj, session.session_id)
        route_obj.sessions.append(direct)
        return direct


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
    route_name: str | None = None,
    configure_default_helper: bool = True,
    tunnel_mux: bool | None = None,
):
    harness = LifecycleMuxTestHarness(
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
        cfg = parse_config(
            copy.deepcopy(
                raw if raw is not None else managed_raw(tmp_path / "storage")
            )
        )
    if transport is None:
        transport = SlurmOpsTransport(session_provider=lambda target: session)
    state_root = tmp_path / state_name
    gw = Gateway(
        cfg,
        state_root=state_root,
        slurm_transport=transport,
    )

    tunnel_uses_mux = (mode == "mux") if tunnel_mux is None else bool(tunnel_mux)

    async def opener(target, route_, factor=None, generation=0):
        return ManagedTunnel(
            mux=session if tunnel_uses_mux else None,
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
        self.observe_calls: list[dict[str, Any]] = []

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
                "ATTACH",
                "DETACH",
            ],
            "inspect_kinds": [
                "partitions",
                "jobs",
                "accounting",
                "diagnose",
                "discover_partitions",
                "own_associations",
                "nodes",
            ],
            "protocol": 1,
            "helper_protocol": 1,
            "min_helper_protocol": 1,
            "mux_protocol": 3,
            "environment_support": True,
            "job_name_binding_v1": True,
            "stdout_stderr_separated": True,
            "test_only_estimate": True,
            "build_manifest_v2": True,
            "headless_jobs_v1": True,
            "target_workspace_v1": True,
            "job_artifacts_v1": True,
            "placement_overrides_v1": True,
            "test_only_placement_verify_v1": True,
            "renderer_revision": "computemcp-slurm-renderer-v3",
            "parser_versions": {
                "sinfo": "sinfo-delimited-v2",
                "nodes": "nodes-delimited-v1",
                "squeue": "squeue-delimited-v4",
                "sacct": "sacct-delimited-v4",
                "sacctmgr": "sacctmgr-delimited-v1",
                "squeue_binding": "squeue-binding-v4",
                "sacct_binding": "sacct-binding-v4",
                "sbatch": "sbatch-delimited-v1",
            },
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
                    "estimated_start": None,
                    "estimate_status": "absent",
                },
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="sbatch-delimited-v1",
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
        request_id: str,
        rendered=None,
        settings=None,
        settings_path=None,
        timeout_s=None,
        cluster: str | None = None,
        timeout=None,
    ):
        self.submissions += 1
        resolved_cluster = (
            cluster
            if isinstance(cluster, str) and cluster.strip()
            else self.cluster
        )
        self._append(
            {
                "target": getattr(target, "name", str(target)),
                "managed_job_id": managed_job_id,
                "request_id": request_id,
                "plan_digest": getattr(plan, "plan_digest", None),
                "settings": dict(settings) if settings else None,
                "settings_path": settings_path,
                "cluster": cluster,
            }
        )
        return RemoteResult(
            status="ok",
            code="accepted",
            records=(
                {
                    "scheduler_id": self.scheduler_id,
                    "cluster": resolved_cluster,
                    "managed_job_id": managed_job_id,
                },
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="sbatch-delimited-v1",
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
        partition=None,
        cluster=None,
        site_user=None,
        accounting_lookback_seconds: int | None = None,
        timeout=None,
    ):
        self.observed += 1
        self.observe_calls.append(
            {
                "request_id": request_id,
                "managed_job_id": managed_job_id,
                "scheduler_id": scheduler_id,
                "plan_digest": plan_digest,
                "partition": partition,
                "cluster": cluster,
                "site_user": site_user,
                "accounting_lookback_seconds": accounting_lookback_seconds,
            }
        )
        row = {
            "source": "squeue",
            "scheduler_id": scheduler_id or self.scheduler_id,
            "state": self.state,
            "partition": partition or "gpu",
            "job_name": (
                managed_job_name(managed_job_id)
                if managed_job_id is not None
                else None
            ),
            "user": site_user or getattr(target, "user", None),
            "managed_job_id": managed_job_id,
        }
        if cluster is not None:
            row["cluster"] = cluster
        return RemoteResult(
            status="ok",
            code="ok",
            records=(row,),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="squeue-binding-v4",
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
        partition=None,
        cluster=None,
        site_user=None,
        timeout=None,
    ):
        required = (
            managed_job_id,
            partition,
            scheduler_id,
        )
        if any(not value for value in required):
            return RemoteResult(
                status="rejected",
                code="missing_required_filter",
                records=(),
                observed_at="2023-11-14T22:13:20Z",
                parser_version="stub-1",
                remote_cost=1,
            )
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
            parser_version="scancel-v1",
            remote_cost=1,
        )

    async def attach_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str,
        scheduler_id: str | None,
        plan_digest: str | None = None,
        settings=None,
        settings_path=None,
        timeout_s: int | None = None,
        timeout=None,
    ):
        self._append(
            {
                "op": "ATTACH",
                "target": getattr(target, "name", str(target)),
                "managed_job_id": managed_job_id,
                "scheduler_id": scheduler_id,
                "settings_path": settings_path,
            }
        )
        return RemoteResult(
            status="ok",
            code="ok",
            records=(
                {
                    "managed_job_id": managed_job_id,
                    "scheduler_id": scheduler_id,
                    "node": "n1",
                    "relay_endpoint": "127.0.0.1:4100",
                    "container_endpoint": "127.0.0.1:4101",
                },
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="computemcp-provision-attach-v1",
            remote_cost=1,
        )

    async def detach_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str,
        plan_digest: str | None = None,
        scheduler_id: str | None = None,
        settings=None,
        settings_path=None,
        timeout_s: int | None = None,
        timeout=None,
    ):
        self._append(
            {
                "op": "DETACH",
                "target": getattr(target, "name", str(target)),
                "managed_job_id": managed_job_id,
                "scheduler_id": scheduler_id,
                "settings_path": settings_path,
            }
        )
        return RemoteResult(
            status="ok",
            code="detached",
            records=(
                {"managed_job_id": managed_job_id, "detached": True},
            ),
            observed_at="2023-11-14T22:13:20Z",
            parser_version="computemcp-provision-detach-v1",
            remote_cost=1,
        )

    async def inspect(self, target, request, *, timeout=None):
        kind = getattr(request, "kind", None) or getattr(request, "op", None)
        parser = {
            "partitions": "sinfo-delimited-v2",
            "discover_partitions": "sinfo-delimited-v2",
            "jobs": "squeue-delimited-v4",
            "diagnose": "squeue-delimited-v4",
            "accounting": "sacct-delimited-v4",
            "own_associations": "sacctmgr-delimited-v1",
        }.get(kind, "computemcp-slurm-ops-parser-v8")
        return RemoteResult(
            status="ok",
            code="ok",
            records=(),
            observed_at="2023-11-14T22:13:20Z",
            parser_version=parser,
            remote_cost=1,
        )

    async def lifecycle(self, target, request, *, timeout=None):
        if request.op == "SUBMIT":
            return await self.submit_plan(
                target,
                None,
                managed_job_id=request.managed_job_id or "job",
                request_id=request.request_id,
                cluster=request.cluster,
            )
        if request.op == "OBSERVE":
            return await self.observe_job(
                target,
                request_id=request.request_id,
                managed_job_id=request.managed_job_id,
                scheduler_id=request.scheduler_id,
                partition=request.partition,
                cluster=request.cluster,
                site_user=request.site_user,
                accounting_lookback_seconds=getattr(
                    request, "accounting_lookback_seconds", None
                ),
            )
        return await self.cancel_job(
            target,
            request_id=request.request_id,
            managed_job_id=request.managed_job_id,
            scheduler_id=request.scheduler_id,
            partition=request.partition,
            cluster=request.cluster,
            site_user=request.site_user,
        )


# ---------------------------------------------------------------------------
# Real bundled helper + FakeSlurm executable wrappers
# ---------------------------------------------------------------------------


def make_clean_tools(tmp_path: Path, fake_slurm) -> Path:
    """Write clean tool wrappers that run the fake Slurm commands.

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


def make_managed_bundle_with_stub(
    tmp_path: Path,
    container_port: int = 43210,
    *,
    insecure_settings: bool = False,
    sleep_seconds: float = 0.0,
) -> Path:
    """Copy the shipped bundle and replace its login provision script.

    The stub exercises the managed helper protocol (prepare writes a protected
    per-job settings file; attach publishes ready/container.port and a relay
    ENDPOINT; detach is a no-op) without running a real container runtime.
    """
    dest = tmp_path / "managed-bundle"
    shutil.copytree(BUNDLE_DIR, dest)
    log = str(tmp_path / "provision.log")
    stub = dest / "computemcp-provision.sh"
    stub.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
ACTION="${1:-}"; JOB_ID="${2:-}"
LOG=__LOG__
{
  printf 'ACTION %s\n' "$ACTION"
  printf 'JOB_ID %s\n' "$JOB_ID"
  printf -- '--\n'
} >> "$LOG"
if [ "$ACTION" = prepare ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"; SYSTEM="${COMPUTEMCP_SYSTEM:?}"
  mkdir -p "$STATE"; chmod 700 "$STATE"
  if [ ! -f "$STATE/.slow_prepare_done" ]; then
    sleep __SLEEP__
    : > "$STATE/.slow_prepare_done"
  fi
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
  } > "$SETTINGS.tmp"
  chmod __SETTINGS_MODE__ "$SETTINGS.tmp"
  mv -- "$SETTINGS.tmp" "$SETTINGS"
  IMAGE_DIR="${COMPUTEMCP_IMAGE_DIR:?}"
  mkdir -p "$IMAGE_DIR"
  if [ -n "${COMPUTEMCP_SANDBOX_DIR:-}" ]; then
    mkdir -p "$COMPUTEMCP_SANDBOX_DIR"
  fi
  if [ ! -e "$IMAGE_DIR/manifest.json" ]; then
    python3 - "$IMAGE_DIR/manifest.json" "$IMAGE_DIR" <<'PYMANIFEST'
import json
import os
import re
import sys

dest, image_dir = sys.argv[1], sys.argv[2]
env = os.environ


def source_identity():
    root_mode = env.get("COMPUTEMCP_ROOT_MODE", "")
    if root_mode == "clean":
        ref = env.get("COMPUTEMCP_CLEAN_IMAGE", "") or ""
        digest = env.get("COMPUTEMCP_IMAGE_DIGEST", "") or None
        verified = bool(digest and re.match(r"^sha256:[0-9a-f]{64}$", digest))
        return {
            "kind": "clean-sif",
            "ref": ref,
            "digest": digest if verified else None,
            "verified": verified,
        }
    ref = env.get("COMPUTEMCP_IMAGE", "") or ""
    match = re.search(r"@sha256:([0-9a-f]{64})$", ref)
    if match:
        return {
            "kind": "oci-digest",
            "ref": ref,
            "digest": "sha256:" + match.group(1),
            "verified": True,
        }
    return {
        "kind": "mutable-tag",
        "ref": ref,
        "digest": None,
        "verified": False,
    }


root_mode = env.get("COMPUTEMCP_ROOT_MODE", "")
identity = source_identity()
payload = {
    "format_version": 2,
    "target": env.get("COMPUTEMCP_SYSTEM", ""),
    "queue": env.get("COMPUTEMCP_QUEUE", ""),
    "environment": env.get("COMPUTEMCP_ENVIRONMENT", ""),
    "deployment_id": env.get("COMPUTEMCP_DEPLOYMENT_ID", ""),
    "generation": image_dir.rsplit("/", 1)[-1],
    "recipe_build_revision": env.get("COMPUTEMCP_RECIPE_BUILD_REVISION", ""),
    "root_mode": root_mode,
    "container_user": env.get("COMPUTEMCP_SSH_USER", ""),
    "gpus": [
        value
        for value in env.get("COMPUTEMCP_GPU_VENDORS", "").split(",")
        if value
    ],
    "runtime": env.get("COMPUTEMCP_CONTAINER_RUNTIME", ""),
    "build_manifest_version": 2,
    "source_identity": identity,
    "source_identity_verified": bool(identity["verified"]),
    "build_setup_digest": env.get("COMPUTEMCP_BUILD_SETUP_DIGEST", ""),
    "build_helper_revision": env.get("COMPUTEMCP_BUILD_HELPER_REVISION", ""),
    "build_revision": env.get("COMPUTEMCP_BUILD_REVISION", ""),
}
if root_mode == "clean":
    payload["clean_image"] = env.get("COMPUTEMCP_CLEAN_IMAGE", "")
    payload["image_digest"] = env.get("COMPUTEMCP_IMAGE_DIGEST", "")
else:
    payload["image"] = env.get("COMPUTEMCP_IMAGE", "")
    payload["architecture"] = env.get("COMPUTEMCP_ARCHITECTURE", "")
    payload["build_location"] = env.get("COMPUTEMCP_BUILD_LOCATION", "login")
tmp = dest + ".tmp"
with open(tmp, "w", encoding="utf-8") as handle:
    json.dump(payload, handle, sort_keys=True, separators=(",", ":"))
    handle.write("\\n")
os.chmod(tmp, 0o444)
os.replace(tmp, dest)
PYMANIFEST
  fi
elif [ "$ACTION" = attach ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"
  printf '127.0.0.1\n' > "$STATE/ready"
  printf '%s\n' __PORT__ > "$STATE/container.port"
  printf 'ENDPOINT 127.0.0.1:43210\n'
elif [ "$ACTION" = detach ]; then
  :
else
  exit 2
fi
exit 0
""".replace("__LOG__", repr(log)).replace(
            "__PORT__", str(int(container_port))
        ).replace(
            "__SETTINGS_MODE__", "644" if insecure_settings else "600"
        ).replace(
            "__SLEEP__", str(float(sleep_seconds))
        ),
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return dest


def provision_actions(path: Path) -> list[str]:
    if not path.exists():
        return []
    return [
        line.split(" ", 1)[1]
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.startswith("ACTION ")
    ]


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
    return """[resource_pools.rosi-long-pool]
max-active-jobs = 4
max-total-nodes = 2
max-total-gpus = 8
max-total-cpus = 128
max-total-memory = "512000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.rosi-long]
ssh_targets = ["rosi"]
job_transport = "mux"
user = "agent"
client_key = "/home/operator/.ssh/computemcp_container"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
host_key_algorithms = ["ssh-ed25519"]
sharing = "exclusive"
auto_connect = false
provision_timeout = 960.0
root_mode = "fakeroot"
home_base = "/scratch/operator/rosi-long-homes"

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

[targets.rosi-long.slurm]
resource-pool = "rosi-long-pool"
default-queue = "gpu-long"

[targets.rosi-long.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi-long.slurm.sbatch.mapping]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"

[targets.rosi-long.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.rosi-long.slurm.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.rosi-long.container]
runtime = "apptainer"
storage-root = "/scratch/operator/rosi-long"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
host-home = "/scratch/operator/rosi-long-host-home"
sandbox = true
build-location = "login"

[targets.rosi-long.queues.gpu-long]
partition = "gpu-long"
account = "proj-a"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"

[targets.rosi-long.queues.gpu-long.limits]
nodes = 1
time = "01:00:00"
gpus-per-node = 4
cpus-per-node = 96
mem-per-node = "256000M"

[targets.rosi-long.queues.gpu-long.environments.development]
architecture = "x86_64"
root_mode = "fakeroot"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
"""
