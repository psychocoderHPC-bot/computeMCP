# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Gateway route/job split, shared/private jobs, quota and detach (T6a).

The durable scheduler is a stateful Slurm stand-in (submit/observe/attach/
cancel/detach) injected through the typed Slurm helper transport, so these
tests never touch a real cluster.  One focused pair also drives the real typed
helper argv through the stateful fake Slurm harness.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs
from compute_mcp.auth import hash_token
from compute_mcp.config import (
    BundleConfig,
    ClientConfig,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SSHConfig,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
)
from compute_mcp.gateway import (
    JOB_NOT_FOUND_TEXT,
    Gateway,
    JobNotReady,
)

_TEST_DIR = Path(__file__).resolve().parent
if str(_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(_TEST_DIR))

from fakes.conftest import fake_slurm_env  # noqa: E402,F401

FINGERPRINT = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"


# ---------------------------------------------------------------------------
# Fake scheduler + route
# ---------------------------------------------------------------------------
class _FakeTunnel:
    def __init__(self, target, route):
        self.target = target
        self.route = route
        self.connection = object()
        self.local_port = None
        self.provisioned_endpoint = None
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


async def _offline_route_opener(target, route, factor):
    return _FakeTunnel(target, route)


def _target(name="frontier", *, auto_connect=False):
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=(name,)),
        host_key_sha256=FINGERPRINT,
        client_key="/tmp/does-not-exist-key",
        auto_connect=auto_connect,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"ntasks-per-node": 1}),
            srun=SlurmStageConfig(),
        ),
        bundle=BundleConfig(source="computemcp-container", deploy_dir="/tmp/cmcp"),
    )


def make_gateway(
    tmp_path,
    *,
    targets=None,
    job_poll_interval=0.02,
    job_poll_steady_interval=60.0,
):
    targets = targets or {"frontier": _target()}
    clients = {
        "agent": ClientConfig(
            client_id="agent",
            token_sha256=hash_token("agent-token"),
            targets=tuple(targets),
        ),
        "other": ClientConfig(
            client_id="other",
            token_sha256=hash_token("other-token"),
            targets=tuple(targets),
        ),
        "admin": ClientConfig(
            client_id="admin",
            token_sha256=hash_token("admin-token"),
            allow_all=True,
            admin=True,
        ),
    }
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets=targets,
        clients=clients,
    )
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        job_poll_interval=job_poll_interval,
        job_poll_steady_interval=job_poll_steady_interval,
    )
    gw.route_opener = _offline_route_opener
    return gw


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


async def make_client(gw: Gateway) -> TestClient:
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return client


def agent(gw: Gateway):
    return gw.auth.authenticate_bearer("Bearer agent-token")


def agent_for(gw: Gateway, name: str):
    return gw.auth.authenticate_bearer(f"Bearer {name}-token")


# ---------------------------------------------------------------------------
# (a) open / auto_connect never submit
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# (b) shared reuse and settings conflict
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# target-connect == open + shared, may return pending
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# (c) quota last-slot race, 0 disables, default 1
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# (d) pending -> ready via the fake scheduler
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# (e) cancel pending; a late ready must not resurrect it
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# (f) outage: shutdown detaches, restart restores ids and quota
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# (g) two clients: visibility and identical foreign/unknown errors
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# (h) non-Slurm direct-Docker keeps the legacy connect path
# ---------------------------------------------------------------------------
async def test_non_multijob_direct_regression(tmp_path, monkeypatch):
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256=FINGERPRINT,
    )
    gw = make_gateway(tmp_path, targets={"hal": target})

    class _DirectTunnel:
        route = None
        local_port = 9
        provisioned_endpoint = None

        def is_alive(self):
            return True

        async def stop(self):
            return None

    async def fake_connect(target, on_route=None, factor=None, **kwargs):
        return _DirectTunnel()

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    result = await gw.connect_target("hal")
    assert result["state"] == "connected"
    # The non-Slurm path never creates the durable job registry.
    assert gw.jobs is None
    await gw.stop()


# ---------------------------------------------------------------------------
# Real adapter: exact scheduler argv and token reconciliation
# ---------------------------------------------------------------------------
def test_default_job_poll_intervals_are_conservative():
    from compute_mcp.gateway import (
        DEFAULT_JOB_POLL_INTERVAL,
        DEFAULT_JOB_POLL_STEADY_INTERVAL,
    )

    assert DEFAULT_JOB_POLL_INTERVAL == 30.0
    assert DEFAULT_JOB_POLL_STEADY_INTERVAL == 120.0


# ---------------------------------------------------------------------------
# (i) direct job transport: relay forward on the shared route, per-job cleanup
# ---------------------------------------------------------------------------
async def test_target_changed_detects_job_transport_mode(tmp_path):
    """Reload refreshes a connected route whose live transport mode differs."""
    gw = make_gateway(tmp_path)
    await gw.open_target("frontier")
    runtime = gw.runtimes["frontier"]
    direct_target = _target()
    assert direct_target.job_transport == "direct"
    assert not gw._target_changed(runtime, direct_target)
    mux_target = dataclasses.replace(direct_target, job_transport="mux")
    assert gw._target_changed(runtime, mux_target)

    class _MuxFakeTunnel(_FakeTunnel):
        def __init__(self, target, route):
            super().__init__(target, route)
            self.mux = object()

    runtime.tunnel = _MuxFakeTunnel(mux_target, "frontier")
    runtime.applied_target = mux_target
    assert not gw._target_changed(runtime, mux_target)
    assert gw._target_changed(runtime, direct_target)
    await gw.stop()


async def test_mark_lost_stops_non_login_route_tunnel(tmp_path):
    gw = make_gateway(tmp_path)
    await gw.open_target("frontier")
    tunnel = gw.runtimes["frontier"].tunnel
    assert tunnel is not None and tunnel.is_alive()
    gw._mark_lost(gw.runtimes["frontier"], "route connection closed")
    await asyncio.sleep(0)
    assert gw.runtimes["frontier"].tunnel is None
    assert not tunnel.is_alive()
    await gw.stop()


async def test_refresh_multijob_requires_live_route_and_reuses_it(tmp_path, monkeypatch):
    """Multi-job refresh reattaches jobs on the live route and never reopens it."""
    from compute_mcp.tunnel import TunnelError

    gw = make_gateway(tmp_path)
    await gw.open_target("frontier")
    runtime = gw.runtimes["frontier"]
    tunnel = runtime.tunnel
    assert tunnel is not None and tunnel.is_alive()

    calls = []

    async def fake_reattach(name):
        calls.append(name)

    async def fail_open(*args, **kwargs):
        pytest.fail("refresh must not open a route")

    monkeypatch.setattr(gw, "_reattach_ready_jobs", fake_reattach)
    monkeypatch.setattr(gw, "_open_route_transport", fail_open)
    result = await gw.refresh_target("frontier")
    assert result["state"] == "connected"
    assert calls == ["frontier"]
    assert runtime.tunnel is tunnel
    assert not getattr(tunnel, "stopped", False)

    # Without the live route, refresh refuses and points to target-open.
    runtime.tunnel = None
    runtime.state = "disconnected"
    with pytest.raises(TunnelError, match="live route connection.*target-open frontier") as excinfo:
        await gw.refresh_target("frontier")
    assert "target-open frontier" in str(excinfo.value)
    assert calls == ["frontier"]
    await gw.stop()


# ---------------------------------------------------------------------------
# Managed Slurm gateway integration (policy resolver, routes, audit)
# ---------------------------------------------------------------------------
import copy  # noqa: E402
from types import SimpleNamespace  # noqa: E402

from compute_mcp.bundle import SlurmOpsTransport  # noqa: E402
from compute_mcp.config import parse_config  # noqa: E402
from compute_mcp.slurm_policy import PolicyError  # noqa: E402
from fakes.slurm_ops import MuxTestHarness  # noqa: E402


def managed_raw() -> dict:
    pin = "SHA256:" + "A" * 43
    queue_env = {
        "architecture": "x86_64",
        "root_mode": "fakeroot",
        "host_key_sha256": pin,
        "gpus-per-node": 1,
    }
    return {
        "config-version": 2,
        "clients": {
            "A": {
                "token": "tok-a",
                "access": {
                    "rosi": {
                        "max-jobs": 2,
                        "shared-create": True,
                        "queues": {
                            "short": {
                                "environments": ["development"],
                                "test": True,
                                "shared-use": True,
                            },
                            "long": {
                                "environments": ["development"],
                                "test": True,
                            },
                            "gpu-long": {"test": True},
                        },
                    }
                },
            },
            "B": {
                "token": "tok-b",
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
                "token": "tok-c",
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
                "token": "tok-admin",
                "admin": True,
                "access": {"rosi": {"max-jobs": 0}},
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
                "container_user": "ubuntu",
                "client_key": "/tmp/does-not-exist-key",
                "cluster_id": "testcluster",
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
                    "storage-root": "/scratch/agent/rosi",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "host-home": "/scratch/agent/rosi-host-home",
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
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                            "own-associations",
                        ],
                        "timeout-seconds": 10,
                        "max-output-bytes": 262144,
                        "cache-seconds": 30,
                    },
                },
                "queues": {
                    "short": {
                        "partition": "gpu-debug",
                        "account": "proj",
                        "qos": "debug",
                        "default-environment": "development",
                        "limits": {
                            "nodes": 1,
                            "gpus-per-node": 1,
                            "cpus-per-node": 24,
                            "mem-per-node": "64000M",
                            "time": "00:30:00",
                        },
                        "default-time": "00:10:00",
                        "test": {
                            "pairs": [{"account": "proj", "qos": "debug"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "environments": {
                            "development": dict(
                                queue_env, walltime="00:10:00"
                            )
                        },
                    },
                    "long": {
                        "partition": "gpu",
                        "account": "proj",
                        "qos": "normal",
                        "default-environment": "development",
                        "limits": {
                            "nodes": 2,
                            "gpus-per-node": 4,
                            "cpus-per-node": 64,
                            "mem-per-node": "64000M",
                            "time": "08:00:00",
                        },
                        "default-time": "01:00:00",
                        "test": {
                            "pairs": [{"account": "proj", "qos": "normal"}],
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "02:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "environments": {
                            "development": dict(
                                queue_env, walltime="01:00:00"
                            )
                        },
                    },
                    "gpu-long": {
                        "partition": "gpu-long",
                        "test": {
                            "pairs": [{"account": "proj-a", "qos": "normal"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "01:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                    },
                },
            }
        },
    }


def managed_node(
    partition: str = "gpu-long",
    node: str = "n1",
    *,
    cpus: int = 64,
    gpus: int = 4,
    memory_mib: int = 64000,
) -> dict:
    return {
        "partition": partition,
        "node": node,
        "state": "idle",
        "state_flags": [],
        "unavailable": False,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": f"gpu:a100:{gpus}" if gpus else "",
        "gpus": [{"type": "a100", "count": gpus}] if gpus else [],
        "gpu_count": gpus,
        "features": ["gpu"] if gpus else [],
        "partition_state": "up",
        "partition_unavailable": False,
        "partition_time_limit_minutes": 60,
        "partition_time_limit_unlimited": False,
        "partition_node_count": 1,
    }


def managed_helper_results(helper, *, test_status="ok", test_code="test_passed"):
    helper.set_result(
        "INSPECT",
        status="ok",
        code="ok",
        records=[
            managed_node("gpu-long", "n3"),
            managed_node("gpu", "n2"),
            managed_node("gpu-debug", "n1", cpus=24, gpus=1),
        ],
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
        records=[{"scheduler_id": "55555", "state": "PENDING", "partition": "gpu"}],
    )
    helper.set_result(
        "CANCEL",
        status="ok",
        code="cancel_requested",
        records=[{"scheduler_id": "55555", "cancel_requested": True}],
    )


class ManagedTunnel:
    def __init__(self, *, mux=None, deploy_dir="/scratch/agent/bundle"):
        self.connection = object()
        self.route = "rosi"
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = mux
        self.deploy_dir = deploy_dir
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


async def open_managed_gateway(
    tmp_path,
    *,
    raw=None,
    mode="mux",
    helper_protocol=3,
    max_sessions=1,
    configure_helper=True,
    state_name="state",
    open_route=True,
):
    harness = MuxTestHarness(
        max_sessions=max_sessions, protocol=3, timeout=5.0
    )
    if helper_protocol != 3:
        harness.helper.set_protocol(helper_protocol)
    await harness.open_route("rosi")
    if mode == "mux":
        session = await harness.open_mux(route="rosi")
    else:
        session = await harness.open_direct(route="rosi")
    helper = harness.helper
    if configure_helper:
        managed_helper_results(helper)
    cfg = parse_config(copy.deepcopy(raw if raw is not None else managed_raw()))
    transport = SlurmOpsTransport(session_provider=lambda target: session)
    gw = Gateway(
        cfg,
        state_root=tmp_path / state_name,
        slurm_transport=transport,
    )

    async def opener(target, route, factor):
        return ManagedTunnel(mux=session if mode == "mux" else None)

    gw.route_opener = opener
    if open_route:
        await gw.open_target("rosi")
    return SimpleNamespace(
        gw=gw,
        harness=harness,
        helper=helper,
        session=session,
        cfg=cfg,
        transport=transport,
    )


async def managed_client(gw):
    return await make_client(gw)


# ---------------------------------------------------------------------------
# C04: shared resolver in gateway preview (CPU replacement, no GPU leakage)
# ---------------------------------------------------------------------------


async def test_c04_gateway_preview_cpu_queue_no_gpu_flags_and_rejects_gpu_override(
    tmp_path,
):
    raw = managed_raw()
    pin = raw["targets"]["rosi"]["queues"]["short"]["environments"][
        "development"
    ]["host_key_sha256"]
    for client_id in ("A", "B", "C"):
        raw["clients"][client_id]["access"]["rosi"]["queues"] = {
            "cpu": {"environments": ["development"]}
        }
    raw["clients"]["A"]["access"]["rosi"]["shared-create"] = False
    raw["resource_pools"]["rosi-pool"]["max-total-gpus"] = 0
    raw["targets"]["rosi"]["slurm"]["default-queue"] = "cpu"
    raw["targets"]["rosi"]["slurm"].pop("shared-queue", None)
    raw["targets"]["rosi"]["queues"] = {
        "cpu": {
            "partition": "cpu",
            "account": "proj",
            "qos": "normal",
            "default-environment": "development",
            "limits": {
                "nodes": 1,
                "gpus-per-node": 0,
                "cpus-per-node": 64,
                "mem-per-node": "64000M",
                "time": "02:00:00",
            },
            "default-time": "00:20:00",
            "node": {"cpus": 64, "gpus": 0, "memory": "64000M"},
            "allocation": {
                "single-node": "cpu-proportional",
                "multi-node": "full",
                "max-nodes": 1,
            },
            "stages": {
                "sbatch": {
                    "ntasks-per-node": 1,
                    "mapping": {
                        "nodes": "nodes",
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
            },
            "environments": {
                "development": {
                    "architecture": "x86_64",
                    "root_mode": "fakeroot",
                    "host_key_sha256": pin,
                    "gpus": [],
                    "walltime": "00:20:00",
                }
            },
        }
    }
    env = await open_managed_gateway(tmp_path, raw=raw, open_route=False)
    try:
        client = await managed_client(env.gw)
        headers = auth("tok-a")
        resp = await client.post(
            "/v1/targets/rosi/preview", headers=headers, json={"queue": "cpu"}
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["queue"] == "cpu"
        assert body["resources"]["gpus"] == 0
        assert body["resources"]["cpus"] > 0
        assert body["quota_remaining"]["pool"]["remaining"]["gpus"] == 0
        assert "--gres" not in " ".join(body["sbatch_args"])
        assert "--gpus-per-node" not in " ".join(body["sbatch_args"])
        # A typed CPU request cannot fall through to a GPU queue.
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=headers,
            json={"queue": "cpu", "overrides": {"gpus-per-node": 1}},
        )
        assert resp.status == 400 or resp.status == 422
        # Legacy/raw parameter spelling is rejected before any RPC.
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=headers,
            json={"parameters": {"wrap": "true"}},
        )
        assert resp.status == 400
        assert env.helper.requests == []
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# P02 / P04: shared creation, implicit paths, raw HTTP bypasses
# ---------------------------------------------------------------------------


async def test_p02_p04_shared_create_grants_implicit_paths_and_raw_bypasses(tmp_path):
    env = await open_managed_gateway(tmp_path)
    try:
        client = await managed_client(env.gw)
        # B lacks shared_create and cannot create the shared job.
        resp = await client.post(
            "/v1/targets/rosi/shared", headers=auth("tok-b"), json={}
        )
        assert resp.status == 403, await resp.text()
        assert (await resp.json())["code"] == "operation_denied"
        assert env.helper.submission_requests == 0

        # connect/refresh must not implicitly create a shared job.
        resp = await client.post("/v1/targets/rosi/connect", headers=auth("tok-a"), json={})
        assert resp.status == 200, await resp.text()
        resp = await client.post(
            "/v1/targets/rosi/refresh", headers=auth("tok-admin"), json={}
        )
        assert resp.status == 200, await resp.text()
        assert env.gw._active_shared_records("rosi") == []
        assert env.helper.submission_requests == 0

        # Raw HTTP bypasses on /sbatch: forbidden parameters, nested/unknown
        # fields, conflicting override sources, oversized/duplicate JSON.
        bypasses = [
            {"parameters": {"wrap": "true"}},
            {"parameters": {"sbatch_script": "#!/bin/sh"}},
            {"parameters": {"set": {"nodes": 1}, "extra": 1}},
            {"set": {"nodes": True}},
            {"set": {"nodes": {"nested": 1}}},
            {"set": {}, "overrides": {}},
            {"overrides": {"account": "proj"}},
            {"overrides": {"partition": "cpu"}},
            {"sbatch_script": "#!/bin/sh"},
            {"unknown": 1},
        ]
        for payload in bypasses:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json=payload,
            )
            assert resp.status == 400, (payload, resp.status, await resp.text())
            body = await resp.json()
            assert body["code"] == "invalid_request"
        # Duplicate JSON keys rejected.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers={**auth("tok-a"), "Content-Type": "application/json"},
            data='{"request_id":"x","request_id":"y"}',
        )
        assert resp.status == 400
        # Oversized body rejected (65536 byte cap).
        big = json.dumps({"request_id": "a" * 70000})
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers={**auth("tok-a"), "Content-Type": "application/json"},
            data=big,
        )
        assert resp.status == 413
        assert env.helper.submission_requests == 0
        assert env.helper.requests == []
        assert env.gw.job_store is not None
        assert env.gw.job_store.scan() == []

        # Shared creation by an allowed client, then queue switching/overrides
        # are rejected and non-authorized principals cannot use it implicitly.
        resp = await client.post(
            "/v1/targets/rosi/shared", headers=auth("tok-a"), json={}
        )
        assert resp.status == 200, await resp.text()
        shared = await resp.json()
        shared_id = shared["job_id"]
        assert shared["job"]["kind"] == "shared"
        assert shared["job"]["queue"] == "short"
        assert env.helper.submission_requests == 1
        resp = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-a"),
            json={"set": {"nodes": 2}},
        )
        assert resp.status == 400
        resp = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-a"),
            json={"root_mode": "clean"},
        )
        assert resp.status == 400
        with pytest.raises(PolicyError) as switch:
            await env.gw.target_shared("rosi", env.gw.auth.authenticate_bearer("Bearer tok-a"), queue="long")
        assert switch.value.code == "operation_denied"
        # C has only queue long -> no shared-use capability on shared queue
        # short: explicit job lookup, no-ID exec/PTY/files all look absent.
        resp = await client.get(f"/v1/jobs/{shared_id}", headers=auth("tok-c"))
        assert resp.status == 404
        resp = await client.post(
            "/v1/exec",
            headers=auth("tok-c"),
            json={"target": "rosi", "command": "true"},
        )
        assert resp.status == 404
        resp = await client.post(
            "/v1/sessions",
            headers=auth("tok-c"),
            json={"target": "rosi"},
        )
        assert resp.status == 404
        resp = await client.get(
            "/v1/files/list",
            headers=auth("tok-c"),
            params={"target": "rosi", "path": "/"},
        )
        assert resp.status == 404
        resp = await client.get("/v1/jobs", headers=auth("tok-c"))
        assert resp.status == 200
        assert [j["job_id"] for j in (await resp.json())["jobs"]] == []

        # Revocation: reload config removing A's queue grants.  New use is
        # blocked for A, while operator cleanup still cancels the shared job.
        revoked_raw = managed_raw()
        revoked_raw["clients"]["A"]["access"]["rosi"].pop("queues", None)
        revoked_raw["clients"]["A"]["access"]["rosi"].pop(
            "shared-create", None
        )
        import compute_mcp.config as config_mod

        new_cfg = config_mod.parse_config(revoked_raw)
        await env.gw.apply_config(new_cfg)
        resp = await client.get(f"/v1/jobs/{shared_id}", headers=auth("tok-a"))
        assert resp.status == 404
        resp = await client.post(
            "/v1/exec",
            headers=auth("tok-a"),
            json={"target": "rosi", "command": "true"},
        )
        assert resp.status == 404
        resp = await client.post(
            f"/v1/jobs/{shared_id}/cancel", headers=auth("tok-admin")
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["state"] == "stopping"
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# Q02 / P05: replay after default change, stale policy and cache isolation
# ---------------------------------------------------------------------------


async def test_q02_p05_gateway_replay_default_change_and_stale_policy(
    tmp_path, monkeypatch, caplog
):
    import logging
    import time as time_module

    env = await open_managed_gateway(tmp_path)
    try:
        client = await managed_client(env.gw)
        headers = auth("tok-a")
        # Submit once with omitted queue -> default short.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers,
            json={"request_id": "q02", "overrides": {"gpus-per-node": 1}},
        )
        assert resp.status == 200, await resp.text()
        first = await resp.json()
        assert first["queue"] == "short"
        assert first["plan_digest"].startswith("sha256:")
        assert env.helper.submission_requests == 1

        # Operator changes default-queue to long and reloads atomically.
        changed = managed_raw()
        changed["targets"]["rosi"]["slurm"]["default-queue"] = "long"
        import compute_mcp.config as config_mod

        new_cfg = config_mod.parse_config(changed)
        await env.gw.apply_config(new_cfg)

        # Same request id with omitted queue replays the original job (short),
        # never relabeling or submitting again.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers,
            json={"request_id": "q02", "overrides": {"gpus-per-node": 1}},
        )
        assert resp.status == 200, await resp.text()
        replay = await resp.json()
        assert replay["job_id"] == first["job_id"]
        assert replay["queue"] == "short"
        assert env.helper.submission_requests == 1
        assert len(env.gw.job_store.scan()) == 1

        # Changed explicit intent under the same request id conflicts.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers,
            json={"request_id": "q02", "queue": "long"},
        )
        assert resp.status == 409
        assert (await resp.json())["code"] == "request_id_conflict"
        assert env.helper.submission_requests == 1

        # Inspection cache is per principal and invalidated on reload/revocation.
        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert resp.headers.get("X-Correlation-ID")
        calls_after_first = len(env.helper.requests)
        # Cache hit for the identical principal/filter/revision query.
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.helper.requests) == calls_after_first
        # B is restricted to short: a different principal never reads A's
        # cached rows (it triggers its own remote call) and cannot ask long.
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-b"),
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.helper.requests) == calls_after_first + 1
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-b"),
            json={"operation": "partitions", "queue": "long"},
        )
        assert resp.status == 404
        # Narrow A's queue grants; cache for the old revision cannot be read.
        narrowed = copy.deepcopy(changed)
        narrowed["clients"]["A"]["access"]["rosi"] = {
            "max-jobs": 2,
            "queues": {
                "long": {
                    "environments": ["development"],
                    "test": True,
                }
            },
        }
        await env.gw.apply_config(config_mod.parse_config(narrowed))
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status in (403, 404)

        # Draft created once; after a policy reload the stale export is rejected.
        full = managed_raw()
        await env.gw.apply_config(config_mod.parse_config(full))
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=headers,
            json={
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
            },
        )
        assert resp.status == 200, await resp.text()
        draft = await resp.json()
        changed2 = copy.deepcopy(full)
        changed2["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 3
        await env.gw.apply_config(config_mod.parse_config(changed2))
        resp = await client.post(
            f"/v1/targets/rosi/drafts/{draft['draft_id']}/export",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert resp.status == 409
        assert (await resp.json())["code"] == "stale_policy"
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# D03 / E01: test-only lifecycle, grants, three identities
# ---------------------------------------------------------------------------


async def test_d03_e01_draft_test_only_grants_and_three_identities(tmp_path):
    initial = managed_raw()
    initial["clients"]["A"]["access"]["rosi"]["queues"] = {
        "short": {
            "environments": ["development"],
            "test": True,
            "shared-use": True,
        },
        "gpu-long": {"test": True},
    }
    env = await open_managed_gateway(tmp_path, raw=initial)
    try:
        client = await managed_client(env.gw)
        headers_a = auth("tok-a")
        # B has no test grant -> denied before any remote test.
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-b"),
            json={"queue": "short"},
        )
        assert resp.status == 403
        assert env.helper.test_only_requests == 0
        assert env.helper.submission_requests == 0

        # Invalid association pair fails at draft creation before any RPC.
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=headers_a,
            json={
                "partition": "gpu-long",
                "name": "bad-long",
                "association": {"account": "proj-x", "qos": "normal"},
            },
        )
        assert resp.status == 403
        assert env.helper.test_only_requests == 0

        # A creates a draft for the discoverable physical partition and tests
        # it through the dedicated TEST_ONLY path (never submit).
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=headers_a,
            json={
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
            },
        )
        assert resp.status == 200, await resp.text()
        draft = await resp.json()
        did = draft["draft_id"]
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=headers_a,
            json={"draft_id": did, "revision": 1},
        )
        assert resp.status == 200, await resp.text()
        tested = await resp.json()
        assert tested["status"] == "passed"
        assert tested["submitted"] is False
        assert tested["resources_allocated"] is False
        assert tested["authorization_guaranteed"] is False
        assert "job_id" not in tested
        assert env.helper.test_only_requests == 1
        assert env.helper.submission_requests == 0
        assert env.helper.real_submissions == 0
        assert env.gw.job_store.scan() == []

        # Mixed selectors/unknown fields rejected 400 without RPC.
        for bad in (
            {"draft_id": did, "revision": 1, "queue": "short"},
            {"queue": "short", "unknown": 1},
            {},
        ):
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test", headers=headers_a, json=bad
            )
            assert resp.status == 400, (bad, resp.status)
        assert env.helper.test_only_requests == 1

        # Edited/stale draft revision is rejected.
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=headers_a,
            json={
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
                "previous": did,
            },
        )
        assert resp.status == 200, await resp.text()
        rev2 = await resp.json()
        assert rev2["revision"] == 2
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=headers_a,
            json={"draft_id": did, "revision": 1},
        )
        assert resp.status == 409
        assert (await resp.json())["code"] == "stale_draft"

        # A does not have queue long yet: no live submission grant.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers_a,
            json={"queue": "long", "request_id": "e01-long"},
        )
        assert resp.status == 404
        assert env.helper.submission_requests == 0

        # Operator separately approves queue long for A via reload.
        approved = managed_raw()
        import compute_mcp.config as config_mod

        await env.gw.apply_config(config_mod.parse_config(approved))
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers_a,
            json={
                "queue": "long",
                "overrides": {"gpus-per-node": 2},
                "request_id": "e01-long",
            },
        )
        assert resp.status == 200, await resp.text()
        job = await resp.json()
        assert job["state"] == "pending"
        assert job["queue"] == "long"
        assert env.helper.submission_requests == 1
        assert env.helper.real_submissions == 1
        assert len(env.gw.job_store.scan()) == 1

        # B cannot see, list, or cancel A's private job or select long.
        resp = await client.get(f"/v1/jobs/{job['job_id']}", headers=auth("tok-b"))
        assert resp.status == 404
        resp = await client.post(
            f"/v1/jobs/{job['job_id']}/cancel", headers=auth("tok-b")
        )
        assert resp.status == 404
        resp = await client.get("/v1/jobs", headers=auth("tok-b"))
        assert (await resp.json())["jobs"] == []
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-b"),
            json={"queue": "long", "request_id": "b-long"},
        )
        assert resp.status == 404
        resp = await client.get("/v1/targets/rosi/slurm-capabilities", headers=auth("tok-b"))
        caps = await resp.json()
        assert "long" not in caps["queue_profiles"]
        assert "submit" in caps["operations"]
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# D03 unsupported site + direct/mux v3 transport scenarios
# ---------------------------------------------------------------------------


async def test_d03_unsupported_site_never_falls_back_and_direct_mux_v3(tmp_path):
    # Old helper protocol (2) -> capabilities unavailable, zero RPC.
    old = await open_managed_gateway(tmp_path, mode="direct", helper_protocol=2, state_name="state-old")
    try:
        client = await managed_client(old.gw)
        resp = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-a")
        )
        assert resp.status == 200
        caps = await resp.json()
        assert caps["helper_available"] is False
        assert caps["helper"]["reason"] in ("unsupported_protocol", "unsupported_capability")
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-a"),
            json={"queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["status"] == "unsupported"
        assert body["submitted"] is False
        assert old.helper.requests == []
        assert old.helper.real_submissions == 0
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-a"),
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200
        assert (await resp.json())["unavailable"] is True
        assert old.helper.requests == []
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "old-helper"},
        )
        assert resp.status in (409, 502, 503)
        assert old.helper.submission_requests == 0
        assert old.helper.real_submissions == 0
        await client.close()
    finally:
        await old.gw.stop()
        await old.harness.close()

    # Direct session and MaxSessions=1 mux v3 both work over one session.
    for mode, state_name in (("direct", "state-direct"), ("mux", "state-mux")):
        env = await open_managed_gateway(
            tmp_path, mode=mode, max_sessions=1, state_name=state_name
        )
        try:
            client = await managed_client(env.gw)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=auth("tok-a"),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            assert page["zero_capacity"] is False
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=auth("tok-a"),
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] == "passed"
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": f"{mode}-req"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            assert job["job_id"]
            assert env.helper.submission_requests == 1
            assert env.harness.sessions_opened == 1
            assert env.harness.second_session_detected is False
            assert env.harness.violations == []
            await client.close()
        finally:
            await env.gw.stop()
            await env.harness.close()


async def test_console_operator_identity_configured_admin_full_access(
    tmp_path,
):
    env = await open_managed_gateway(tmp_path)
    try:
        operator = env.gw._operator_client()
        assert operator.client_id == "admin"
        assert operator.is_admin
        # Explicit admin bypasses queue/shared and client resource ceilings
        # (managed_raw explicitly sets admin access max-jobs = 0).
        assert operator.job_limit("rosi") == 2147483647
        result = await env.gw.target_shared("rosi", operator)
        record = env.gw.job_store.load_record(result["job_id"])
        assert record.owner_client_id == "admin"
        # A configured administrator is still an ordinary creating principal
        # for shared work: its jobs stay in its own pool bucket.
        assert record.owner_bucket == "admin"
        cancelled = await env.gw.cancel_job(operator, result["job_id"])
        assert cancelled["state"] == "stopping"
    finally:
        await env.gw.stop()
        await env.harness.close()


def test_operator_client_fallback_uses_operator_principal(tmp_path):
    targets = {"frontier": _target()}
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets=targets,
        clients={
            "agent": ClientConfig(
                client_id="agent",
                token_sha256=hash_token("agent-token"),
                targets=("frontier",),
            )
        },
    )
    gw = Gateway(cfg, state_root=tmp_path / "state")
    assert gw._operator_client().client_id == jobs.OPERATOR_PRINCIPAL
    assert gw._operator_client().is_admin is True


async def test_managed_job_refuses_legacy_attach_and_keeps_charge(tmp_path):
    env = await open_managed_gateway(tmp_path)
    try:
        client = await managed_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "attach-guard"},
        )
        assert resp.status == 200, await resp.text()
        job_id = (await resp.json())["job_id"]
        record = env.gw.job_store.load_record(job_id)
        assert record.slurm_job_id == "55555"
        env.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[
                {
                    "scheduler_id": "55555",
                    "state": "RUNNING",
                    "partition": "gpu-debug",
                    "job_name": jobs.managed_job_name(record.job_id),
                    "comment": record.correlation_token,
                    "user": "agent",
                    "managed_job_id": record.job_id,
                }
            ],
        )

        class AttachSpy:
            def __init__(self) -> None:
                self.calls = 0

            async def attach(self, record):
                self.calls += 1
                return {
                    "node": "n1",
                    "relay_endpoint": "127.0.0.1:4100",
                }

        spy = AttachSpy()
        env.gw.provisioner = spy
        await env.gw.poll_jobs_once()
        updated = env.gw.job_store.load_record(job_id)
        assert updated.state == jobs.STARTING
        assert updated.charged is True
        assert updated.relay_endpoint is None
        assert spy.calls == 0
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_l2_diagnose_http_owned_job_projection_and_foreign_isolation(tmp_path):
    env = await open_managed_gateway(tmp_path)
    try:
        env.helper.set_result(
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
        client = await managed_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "diag-job"},
        )
        assert resp.status == 200, await resp.text()
        job = await resp.json()
        record = env.gw.job_store.load_record(job["job_id"])
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=[
                {
                    "source": "squeue",
                    "scheduler_id": "55555",
                    "state": "PENDING",
                    "partition": "gpu-debug",
                    "job_name": jobs.managed_job_name(record.job_id),
                    "managed_job_id": record.job_id,
                    "comment": record.correlation_token,
                    "cluster": "testcluster",
                    "user": "agent",
                    "cpus": 1,
                    "nodes": 1,
                    "time": "0:00",
                    "nodelist": None,
                    "reason": "Resources",
                    "estimated_start": None,
                }
            ],
            observed_at="2023-11-14T22:13:20Z",
        )
        resp = await client.post(
            f"/v1/jobs/{job['job_id']}/diagnose",
            headers=auth("tok-a"),
            json={},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["job_id"] == job["job_id"]
        assert body["state"] == "PENDING"
        assert body["reason"] == "Resources"
        assert body["suggestion"]
        assert "SECRET" not in json.dumps(body)
        assert record.correlation_token not in json.dumps(body)
        # Foreign/unknown ids produce identical 404s and no remote call.
        before = len(env.helper.requests)
        resp = await client.post(
            f"/v1/jobs/{job['job_id']}/diagnose",
            headers=auth("tok-b"),
            json={},
        )
        assert resp.status == 404
        resp = await client.post(
            "/v1/jobs/job-" + "0" * 32 + "/diagnose",
            headers=auth("tok-a"),
            json={},
        )
        assert resp.status == 404
        assert len(env.helper.requests) == before
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_incomplete_managed_binding_fails_closed_without_duplicate_submit(
    tmp_path,
):
    from compute_mcp import jobs as jobs_mod
    from compute_mcp.slurm_policy import ResourceVector

    env = await open_managed_gateway(tmp_path)
    try:
        gw = env.gw
        gw._ensure_jobs()
        store = gw.job_store
        incomplete = jobs_mod.JobRecord(
            job_id=jobs_mod.new_job_id(),
            request_id="incomplete-ready",
            owner_client_id="A",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobs_mod.READY,
            slurm_job_id="55555",
            queue="short",
            partition="gpu-debug",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=24, memory_mib=64000
            ),
            walltime_minutes=10,
            plan_digest="sha256:" + "b" * 64,
            policy_revision="sha256:" + "c" * 64,
            correlation_token="cmcp-broken",
            scheduler_binding="cmcp-broken",
        )
        store.save_record(incomplete)
        assert incomplete.has_managed_binding is False
        assert gw._managed_record_complete(incomplete) is False

        class NeverLegacy:
            def __init__(self):
                self.calls = 0

            async def attach(self, record):
                self.calls += 1
                raise AssertionError("legacy attach must never run")

        spy = NeverLegacy()
        gw.provisioner = spy
        env.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[{"scheduler_id": "55555", "state": "RUNNING"}],
        )
        assert await gw._managed_attach_dispatch(incomplete) is None
        assert await gw._managed_detach_dispatch(incomplete) is False
        await gw._reattach_ready_jobs("rosi")
        assert spy.calls == 0
        assert store.load_record(incomplete.job_id).state == jobs_mod.READY
        assert store.load_record(incomplete.job_id).charged is True

        client = await managed_client(gw)
        try:
            resp = await client.post(
                "/v1/exec",
                headers=auth("tok-a"),
                json={
                    "target": "rosi",
                    "job_id": incomplete.job_id,
                    "command": "id",
                },
            )
            assert resp.status == 409, await resp.text()

            try:
                await gw._managed_submit_dispatch(incomplete)
            except jobs_mod.SchedulerRejected as exc:
                assert str(exc) == "managed_binding_missing"
            else:
                raise AssertionError("expected SchedulerRejected")
            assert env.helper.submission_requests == 0
        finally:
            await client.close()

        # A STARTING record with an incomplete binding is not attached and
        # keeps its full charge.
        starting = jobs_mod.JobRecord(
            job_id=jobs_mod.new_job_id(),
            request_id="incomplete-starting",
            owner_client_id="A",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobs_mod.STARTING,
            slurm_job_id="55555",
            queue="short",
            partition="gpu-debug",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=24, memory_mib=64000
            ),
            walltime_minutes=10,
            plan_digest="sha256:" + "d" * 64,
            policy_revision="sha256:" + "e" * 64,
            correlation_token="cmcp-broken2",
            scheduler_binding="cmcp-broken2",
        )
        store.save_record(starting)
        await gw.poll_jobs_once()
        after = store.load_record(starting.job_id)
        assert after.state == jobs_mod.STARTING
        assert after.charged is True
        assert after.relay_endpoint is None
        assert spy.calls == 0
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_managed_submit_without_settings_source_fails_closed(
    tmp_path, monkeypatch
):
    env = await open_managed_gateway(tmp_path)
    try:
        def missing_settings_source(record, plan):
            raise RuntimeError("managed settings source unavailable")

        monkeypatch.setattr(
            env.gw, "_managed_settings_factory", missing_settings_source
        )
        client = await managed_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "no-settings-source"},
        )
        assert resp.status == 422, await resp.text()
        body = await resp.json()
        assert body["code"] in (
            "managed_settings_invalid",
            "plan_invalid",
        )
        assert env.helper.submission_requests == 0
        assert env.gw.job_store.scan() == []
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# Managed submission uncertainty recovery by stable token binding
# ---------------------------------------------------------------------------

BINDING_SCHEDULER_ID = "55555"


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )


def _sacct_timing():
    now = time.time()
    return {
        "source": "sacct",
        "submit": _iso(now - 20.0),
        "start": _iso(now - 10.0),
        "end": _iso(now - 1.0),
    }


def _binding_row(record, *, scheduler_id=BINDING_SCHEDULER_ID, state="PENDING",
                     partition="gpu-debug", job_name=None, comment=None,
                     user="agent", managed_job_id=None, source="squeue",
                     **overrides):
    row = {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "partition": partition,
        "job_name": job_name if job_name is not None else jobs.managed_job_name(record.job_id),
        "comment": comment if comment is not None else "ignored-comment",
        "user": user,
        "managed_job_id": managed_job_id if managed_job_id is not None else record.job_id,
    }
    row.update(overrides)
    return row


def _observe_binding_requests(helper, record):
    return [
        req
        for req in helper.requests
        if isinstance(req, dict)
        and req.get("op") == "OBSERVE"
        and req.get("managed_job_id") == record.job_id
        and "correlation_token" not in req
        and req.get("scheduler_id") is None
    ]


async def _crash_managed_submit(
    tmp_path, *, mode, phase, state_name="state"
):
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    env = await open_managed_gateway(tmp_path, raw=raw, mode=mode)
    request_id = f"recovery-{phase}"
    try:
        client = await managed_client(env.gw)
        env.gw._ensure_jobs()
        if phase == "after_accept":
            def hook(name, record):
                if name == "after_submit_accept":
                    raise RuntimeError("simulated crash after accept")
            env.gw.jobs._phase_hook = hook
        else:
            env.helper.set_result(
                "SUBMIT", status="timeout", code="timeout", records=[]
            )
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": request_id},
        )
        assert resp.status >= 500, (phase, resp.status, await resp.text())
        env.gw.jobs._phase_hook = None
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()
    records = jobs.JobStore(tmp_path / state_name).scan()
    assert len(records) == 1
    crashed = records[0]
    assert crashed.charged is True
    assert crashed.slurm_job_id is None
    if phase == "after_accept":
        assert crashed.state == jobs.SUBMITTING
    else:
        assert crashed.state == jobs.SUBMISSION_UNKNOWN
    return raw, crashed, request_id


@pytest.mark.parametrize("mode", ["direct", "mux"])
@pytest.mark.parametrize("phase", ["after_accept", "lost_reply"])
async def test_managed_recovery_by_binding_direct_and_mux(
    tmp_path, mode, phase
):
    raw, crashed, request_id = await _crash_managed_submit(
        tmp_path, mode=mode, phase=phase
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode=mode,
        open_route=False,
        configure_helper=False,
    )
    try:
        env2.helper.set_result(
            "SUBMIT",
            status="ok",
            code="accepted",
            records=[
                {
                    "scheduler_id": BINDING_SCHEDULER_ID,
                    "cluster": "testcluster",
                    "managed_job_id": crashed.job_id,
                }
            ],
        )
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_binding_row(crashed)],
        )
        await env2.gw.open_target("rosi")
        recovered = env2.gw.job_store.load_record(crashed.job_id)
        assert recovered.slurm_job_id == BINDING_SCHEDULER_ID
        assert recovered.state == jobs.PENDING
        assert recovered.charged is True
        assert recovered.uncertainty_code is None
        assert env2.helper.submission_requests == 0
        binding_requests = _observe_binding_requests(env2.helper, crashed)
        assert len(binding_requests) == 1
        assert env2.helper.submission_requests == 0

        # Replay by request id returns the recovered record, no resubmit.
        client = await managed_client(env2.gw)
        try:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": request_id},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["job_id"] == crashed.job_id
            assert body["slurm_job_id"] == BINDING_SCHEDULER_ID
        finally:
            await client.close()
        assert env2.helper.submission_requests == 0

        # A terminal squeue row without accounting timing must not terminalize
        # or release the charge.
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_binding_row(crashed, state="COMPLETED")],
        )
        await env2.gw.poll_jobs_once()
        held = env2.gw.job_store.load_record(crashed.job_id)
        assert held.state == jobs.PENDING
        assert held.charged is True
        assert held.scheduler_status == "unavailable"
        assert held.scheduler_code == "accounting_unavailable"

        # Authoritative accounting evidence with strict submit/start/end
        # timing releases the charge exactly once.
        releases = []
        original_release = env2.gw.quota.release

        async def counting_release(job_id, *, definitive=False):
            if definitive:
                releases.append(job_id)
            return await original_release(job_id, definitive=definitive)

        env2.gw.quota.release = counting_release
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[
                _binding_row(
                    crashed, state="COMPLETED", **_sacct_timing()
                )
            ],
        )
        await env2.gw.poll_jobs_once()
        terminal = env2.gw.job_store.load_record(crashed.job_id)
        assert terminal.state == jobs.TERMINAL
        assert terminal.charged is False
        await env2.gw.poll_jobs_once()
        await env2.gw.jobs.reconcile_all()
        assert env2.gw.job_store.load_record(crashed.job_id).charged is False
        assert releases == [crashed.job_id]
        assert env2.helper.submission_requests == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_no_match_ambiguity_and_retry_keep_charge_without_submit(
    tmp_path,
):
    raw, crashed, _request_id = await _crash_managed_submit(
        tmp_path, mode="direct", phase="after_accept"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        # Zero matches: binding_not_found is inconclusive -> uncertainty stays.
        env2.helper.set_result(
            "OBSERVE",
            status="inconclusive",
            code="binding_not_found",
            records=[],
        )
        await env2.gw.open_target("rosi")
        held = env2.gw.job_store.load_record(crashed.job_id)
        assert held.slurm_job_id is None
        assert held.state == jobs.SUBMISSION_UNKNOWN
        assert held.charged is True
        assert held.uncertainty_code == "reconcile_no_scheduler_record"
        assert env2.helper.submission_requests == 0

        # Multiple matching scheduler ids: gateway fail-closed even if a
        # helper returned both; charge retained and no guess.
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[
                _binding_row(crashed, scheduler_id="55555"),
                _binding_row(crashed, scheduler_id="55556", state="RUNNING"),
            ],
        )
        await env2.gw.poll_jobs_once()
        ambiguous = env2.gw.job_store.load_record(crashed.job_id)
        assert ambiguous.slurm_job_id is None
        assert ambiguous.charged is True
        assert ambiguous.state == jobs.SUBMISSION_UNKNOWN
        assert env2.helper.submission_requests == 0

        # A later reconcile/poll retries and recovers the unique match.
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_binding_row(crashed)],
        )
        await env2.gw.poll_jobs_once()
        recovered = env2.gw.job_store.load_record(crashed.job_id)
        assert recovered.slurm_job_id == BINDING_SCHEDULER_ID
        assert recovered.state == jobs.PENDING
        assert recovered.charged is True
        assert env2.helper.submission_requests == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


@pytest.mark.parametrize(
    "overrides",
    [
        {"partition": "gpu-long"},
        {"job_name": "computemcp-job-deadbeef"},
        {"user": ""},
    ],
)
async def test_mismatched_binding_evidence_never_binds_scheduler_id(
    tmp_path, overrides
):
    raw, crashed, _request_id = await _crash_managed_submit(
        tmp_path, mode="direct", phase="after_accept"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        bad = _binding_row(crashed, **overrides)
        env2.helper.set_result(
            "OBSERVE", status="ok", code="ok", records=[bad]
        )
        await env2.gw.open_target("rosi")
        held = env2.gw.job_store.load_record(crashed.job_id)
        assert held.slurm_job_id is None
        assert held.state == jobs.SUBMISSION_UNKNOWN
        assert held.charged is True
        assert env2.helper.submission_requests == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


# ---------------------------------------------------------------------------
# Restart re-dispatch revalidates the durable managed binding
# ---------------------------------------------------------------------------


async def _authorized_managed_record(
    tmp_path, *, state_name, request_id, queue=None, overrides=None
):
    from compute_mcp.slurm_policy import resolve_effective_plan

    env = await open_managed_gateway(
        tmp_path, state_name=state_name, open_route=False
    )
    try:
        gw = env.gw
        client = gw.auth.authenticate_bearer("Bearer tok-a")
        plan_input = gw._managed_plan_input(
            "rosi",
            client,
            kind="private",
            queue=queue,
            overrides=overrides,
            request_id=request_id,
        )
        snapshot = gw._policy_snapshot()
        plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
        manager = gw._ensure_jobs()
        admission = manager.store.reserve_intent(
            snapshot,
            plan_input,
            plan,
            now=manager._now(),
            settings_factory=gw._managed_settings_factory,
        )
        assert admission.status == "reserved"
        record = admission.record
        decision = manager.store.authorize_dispatch(
            record.job_id,
            admission.dispatch_token or "",
            snapshot,
            now=manager._now(),
        )
        assert decision.status == "reserved"
        assert decision.record is not None
        # Simulate a gateway restart with an in-flight SUBMIT whose outcome is
        # uncertain: durable intent/binding/charge stay, no acknowledgment was
        # recorded and the in-memory plan cache is gone.
        uncertain = manager.store.record_uncertain(
            record.job_id,
            code="submit_uncertain",
            reason="simulated restart lost ack",
            now=manager._now(),
        )
        assert uncertain.state == jobs.SUBMISSION_UNKNOWN
        assert uncertain.charged is True
        assert uncertain.slurm_job_id is None
        assert gw._managed_plans == {}
        return uncertain
    finally:
        await env.gw.stop()
        await env.harness.close()


async def _replay_does_not_resubmit(tmp_path, env, *,
                                        request_id, queue=None, overrides=None):
    from compute_mcp.slurm_policy import resolve_effective_plan

    gw = env.gw
    client = gw.auth.authenticate_bearer("Bearer tok-a")
    plan_input = gw._managed_plan_input(
        "rosi",
        client,
        kind="private",
        queue=queue,
        overrides=overrides,
        request_id=request_id,
    )
    snapshot = gw._policy_snapshot()
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    replay = await gw._ensure_jobs().submit_managed(
        plan,
        plan_input,
        snapshot,
        settings_factory=gw._managed_settings_factory,
    )
    assert gw._managed_plans == {}
    return replay


@pytest.mark.parametrize(
    "request_kwargs",
    [
        {"queue": None, "overrides": None},
        {"queue": "long", "overrides": {"gpus-per-node": 2}},
    ],
    ids=["default-queue", "explicit-overrides"],
)
async def test_restart_redispatch_allows_revalidated_durable_binding(
    tmp_path, request_kwargs
):
    state_name = "state-valid-" + (
        "default" if request_kwargs["queue"] is None else "overrides"
    )
    request_id = "binding-valid-" + state_name
    record = await _authorized_managed_record(
        tmp_path, state_name=state_name, request_id=request_id, **request_kwargs
    )
    env2 = await open_managed_gateway(
        tmp_path, state_name=state_name, open_route=False
    )
    try:
        # A restart replay must never dispatch on its own.
        replay = await _replay_does_not_resubmit(
            tmp_path,
            env2,
            request_id=request_id,
            **request_kwargs,
        )
        assert replay.job_id == record.job_id
        assert env2.helper.submission_requests == 0

        # Explicit re-dispatch with the in-memory plan cache empty rebuilds
        # and verifies the plan from the durable record before submitting.
        fresh = env2.gw.job_store.load_record(record.job_id)
        assert env2.gw._managed_plans == {}
        result = await env2.gw._managed_submit_dispatch(fresh)
        assert result.split(";", 1)[0] == "55555"
        assert env2.helper.submission_requests == 1
        # A second replay still does not submit again.
        replay2 = await _replay_does_not_resubmit(
            tmp_path,
            env2,
            request_id=request_id,
            **request_kwargs,
        )
        assert replay2.job_id == record.job_id
        assert env2.helper.submission_requests == 1
    finally:
        await env2.gw.stop()
        await env2.harness.close()


@pytest.mark.parametrize("tamper", ["tampered_argv", "incomplete_binding"])
async def test_restart_redispatch_rejects_tampered_or_incomplete_binding(
    tmp_path, tamper
):
    state_name = f"state-{tamper}"
    request_id = f"binding-{tamper}"
    record = await _authorized_managed_record(
        tmp_path,
        state_name=state_name,
        request_id=request_id,
    )
    store = jobs.JobStore(tmp_path / state_name)
    stored = store.load_record(record.job_id)
    if tamper == "tampered_argv":
        argv = list(stored.rendered_sbatch_argv)
        changed = False
        for index, arg in enumerate(argv):
            if arg.startswith("--partition="):
                argv[index] = "--partition=gpu-long"
                changed = True
                break
        assert changed, argv
        stored.rendered_sbatch_argv = tuple(argv)
        store.save_record(stored)
        assert stored.has_managed_binding is True
    else:
        stored.settings = {}
        store.save_record(stored)
        assert stored.has_managed_binding is False

    env2 = await open_managed_gateway(
        tmp_path, state_name=state_name, open_route=False
    )
    try:
        replay = await _replay_does_not_resubmit(
            tmp_path, env2, request_id=request_id
        )
        assert replay.job_id == record.job_id
        assert env2.helper.submission_requests == 0

        fresh = env2.gw.job_store.load_record(record.job_id)
        with pytest.raises(jobs.JobError):
            await env2.gw._managed_submit_dispatch(fresh)
        assert env2.helper.submission_requests == 0
        held = env2.gw.job_store.load_record(record.job_id)
        assert held.state == jobs.SUBMISSION_UNKNOWN
        assert held.charged is True
        assert held.slurm_job_id is None
    finally:
        await env2.gw.stop()
        await env2.harness.close()


# Managed intent reservation, cancellation and replay regressions
# ---------------------------------------------------------------------------


async def test_job2_reserved_intent_cancel_and_replay_are_terminal_not_409(
    tmp_path,
):
    from compute_mcp.slurm_policy import resolve_effective_plan

    env = await open_managed_gateway(tmp_path)
    try:
        gw = env.gw
        auth_client = gw.auth.authenticate_bearer("Bearer tok-a")
        http = await managed_client(gw)
        try:
            plan_input = gw._managed_plan_input(
                "rosi",
                auth_client,
                kind="private",
                queue="short",
                request_id="unsent-cancel",
            )
            snapshot = gw._policy_snapshot()
            plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
            manager = gw._ensure_jobs()
            admission = manager.store.reserve_intent(
                snapshot,
                plan_input,
                plan,
                now=manager._now(),
                settings_factory=gw._managed_settings_factory,
            )
            assert admission.status == "reserved"
            job_id = admission.record.job_id
            resp = await http.post(
                f"/v1/jobs/{job_id}/cancel", headers=auth("tok-a")
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["state"] == "terminal"
            assert (
                body["terminal_reason"]
                == "dispatch_aborted: cancelled_before_dispatch"
            )
            record = gw.job_store.load_record(job_id)
            assert record.charged is False
            assert env.helper.submission_requests == 0

            replay = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "unsent-cancel"},
            )
            assert replay.status == 200, await replay.text()
            replayed = await replay.json()
            assert replayed["job_id"] == job_id
            assert replayed["state"] == "terminal"
            assert env.helper.submission_requests == 0
            assert len(gw.job_store.scan()) == 1
        finally:
            await http.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_job2_operator_release_endpoint_guards_and_records_evidence(
    tmp_path, caplog
):
    raw, crashed, request_id = await _crash_managed_submit(
        tmp_path, mode="direct", phase="lost_reply"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        env2.helper.set_result(
            "OBSERVE",
            status="inconclusive",
            code="binding_not_found",
            records=[],
        )
        await env2.gw.open_target("rosi")
        http = await managed_client(env2.gw)
        try:
            denied = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-a"),
                json={"reason": "not admin"},
            )
            assert denied.status == 403
            missing = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-admin"),
                json={"reason": "operator checked"},
            )
            assert missing.status == 400
            assert (await missing.json())["code"] == "invalid_request"
            no_evidence = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-admin"),
                json={"reason": "operator checked", "confirm_absent": True},
            )
            assert no_evidence.status == 400
            assert (await no_evidence.json())["code"] == "invalid_request"

            release_evidence = (
                "squeue -u agent: no row\nsacct: empty " + ("z" * 600)
            )
            caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
            caplog.clear()
            released = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "operator verified absent",
                    "confirm_absent": True,
                    "scheduler_evidence": release_evidence,
                },
            )
            assert released.status == 200, await released.text()
            body = await released.json()
            assert body["state"] == "terminal"
            assert body["terminal_reason"] == "operator_released_absent"
            record = env2.gw.job_store.load_record(crashed.job_id)
            assert record.charged is False
            terminal = env2.gw.job_store.load_terminal(crashed.job_id)
            assert terminal["operator_released"] is True
            assert terminal["operator"] == "admin"
            assert terminal["release_reason"] == "operator verified absent"
            assert "no row" in terminal["scheduler_evidence"]
            assert env2.helper.submission_requests == 0
            release_audits = []
            for rec in caplog.records:
                message = rec.getMessage()
                if not message.startswith("slurm_audit "):
                    continue
                payload = json.loads(message.split(" ", 1)[1])
                if (
                    payload.get("operation") == "job-release"
                    and payload.get("outcome") == "success"
                ):
                    release_audits.append(payload)
            assert release_audits
            audit = release_audits[-1]
            assert audit["job_id"] == crashed.job_id
            assert audit["operator"] == "admin"
            assert audit["reason"] == "operator verified absent"
            assert audit["confirm_absent"] is True
            assert audit["unsent_before_dispatch"] is False
            assert audit["unsent"] is False
            assert len(audit["scheduler_evidence"]) <= 512
            assert audit["scheduler_evidence"].endswith("...")
            assert "\n" not in audit["scheduler_evidence"]
            assert audit["scheduler_evidence"].startswith(
                "squeue -u agent: no row sacct: empty"
            )

            replay = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": request_id},
            )
            assert replay.status == 200, await replay.text()
            replayed = await replay.json()
            assert replayed["job_id"] == crashed.job_id
            assert replayed["state"] == "terminal"
            assert env2.helper.submission_requests == 0

            # A proven-unsent release is audited as unsent without evidence.
            from compute_mcp.slurm_policy import resolve_effective_plan

            auth_client = env2.gw.auth.authenticate_bearer("Bearer tok-a")
            plan_input = env2.gw._managed_plan_input(
                "rosi",
                auth_client,
                kind="private",
                queue="short",
                request_id="release-unsent-audit",
            )
            snapshot = env2.gw._policy_snapshot()
            plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
            manager = env2.gw._ensure_jobs()
            admission = manager.store.reserve_intent(
                snapshot,
                plan_input,
                plan,
                now=manager._now(),
                settings_factory=env2.gw._managed_settings_factory,
            )
            assert admission.status == "reserved"
            caplog.clear()
            unsent_release = await http.post(
                f"/v1/jobs/{admission.record.job_id}/release",
                headers=auth("tok-admin"),
                json={"reason": "reserved intent audit"},
            )
            assert unsent_release.status == 200, await unsent_release.text()
            unsent_body = await unsent_release.json()
            assert unsent_body["state"] == "terminal"
            assert (
                unsent_body["terminal_reason"]
                == "dispatch_aborted: operator_released_unsent"
            )
            unsent_audits = [
                json.loads(rec.getMessage().split(" ", 1)[1])
                for rec in caplog.records
                if rec.getMessage().startswith("slurm_audit ")
            ]
            unsent_audit = unsent_audits[-1]
            assert unsent_audit["operation"] == "job-release"
            assert unsent_audit["job_id"] == admission.record.job_id
            assert unsent_audit["reason"] == "reserved intent audit"
            assert unsent_audit["operator"] == "admin"
            assert unsent_audit["confirm_absent"] is False
            assert unsent_audit["unsent_before_dispatch"] is True
            assert unsent_audit["unsent"] is True
            assert "scheduler_evidence" not in unsent_audit
        finally:
            await http.close()
    finally:
        await env2.gw.stop()
        await env2.harness.close()

    # A fresh binding check refuses release when a scheduler match exists.
    bound_root = tmp_path / "bound"
    raw_b, crashed_b, _ = await _crash_managed_submit(
        bound_root, mode="direct", phase="lost_reply"
    )
    env3 = await open_managed_gateway(
        bound_root,
        raw=raw_b,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        env3.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_binding_row(crashed_b)],
        )
        http = await managed_client(env3.gw)
        try:
            refused = await http.post(
                f"/v1/jobs/{crashed_b.job_id}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "operator claims absent",
                    "confirm_absent": True,
                    "scheduler_evidence": "claimed empty",
                },
            )
            assert refused.status == 409, await refused.text()
            assert (await refused.json())["code"] == "conflict"
            bounded = env3.gw.job_store.load_record(crashed_b.job_id)
            assert bounded.slurm_job_id == BINDING_SCHEDULER_ID
            assert bounded.state == jobs.PENDING
            assert bounded.charged is True
            assert env3.helper.submission_requests == 0
        finally:
            await http.close()
    finally:
        await env3.gw.stop()
        await env3.harness.close()


async def test_job_release_conflicts_while_dispatch_lease_is_live(tmp_path):
    env = await open_managed_gateway(tmp_path, open_route=False)
    try:
        gw = env.gw
        auth_client = gw.auth.authenticate_bearer("Bearer tok-a")
        plan_input = gw._managed_plan_input(
            "rosi",
            auth_client,
            kind="private",
            queue="short",
            request_id="release-inflight",
        )
        snapshot = gw._policy_snapshot()
        from compute_mcp.slurm_policy import resolve_effective_plan

        plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
        manager = gw._ensure_jobs()
        admission = manager.store.reserve_intent(
            snapshot,
            plan_input,
            plan,
            now=manager._now(),
            settings_factory=gw._managed_settings_factory,
        )
        assert admission.status == "reserved"
        decision = manager.store.authorize_dispatch(
            admission.record.job_id,
            admission.dispatch_token or "",
            snapshot,
            now=manager._now(),
        )
        assert decision.status == jobs.ADMISSION_RESERVED
        job_id = admission.record.job_id
        before = manager.store.load_submission(job_id)
        assert jobs._submission_dispatch_in_flight(before) is True
        http = await managed_client(gw)
        try:
            conflict = await http.post(
                f"/v1/jobs/{job_id}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "operator claims absent",
                    "confirm_absent": True,
                    "scheduler_evidence": "squeue/sacct: no row",
                },
            )
            assert conflict.status == 409, await conflict.text()
            assert (await conflict.json())["code"] == "conflict"
            record = gw.job_store.load_record(job_id)
            assert record.state == jobs.SUBMITTING
            assert record.slurm_job_id is None
            assert record.charged is True
            after = manager.store.load_submission(job_id)
            assert after["dispatch_lease"]["dispatch_owner"] == (
                before["dispatch_lease"]["dispatch_owner"]
            )
            assert env.helper.submission_requests == 0
        finally:
            await http.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_job4_uncertain_submit_wakes_monitor_for_lone_no_id_record(
    tmp_path,
):
    env = await open_managed_gateway(tmp_path)
    try:
        gw = env.gw
        gw._ensure_jobs()
        recoveries = []
        original = gw._managed_recover_binding

        async def tracking(record):
            recoveries.append(record.job_id)
            return None

        gw._managed_recover_binding = tracking
        env.helper.set_result(
            "SUBMIT", status="timeout", code="timeout", records=[]
        )
        gw._start_job_monitor()
        await asyncio.sleep(0.05)
        http = await managed_client(gw)
        try:
            resp = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "lone-wake"},
            )
            assert resp.status == 503, await resp.text()
        finally:
            await http.close()
        record = gw.job_store.scan()[0]
        assert record.state == jobs.SUBMISSION_UNKNOWN
        assert record.slurm_job_id is None
        assert record.charged is True
        for _ in range(100):
            if recoveries:
                break
            await asyncio.sleep(0.01)
        assert recoveries == [record.job_id]
        assert env.helper.submission_requests == 1
        assert [item.job_id for item in gw.job_store.scan()] == [record.job_id]
        assert gw._job_poll_interval() == gw.job_poll_steady_interval
        assert original is not None
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_job4_lone_no_id_unknown_record_monitor_reconciles_without_other_jobs(
    tmp_path,
):
    raw, crashed, _request_id = await _crash_managed_submit(
        tmp_path, mode="direct", phase="lost_reply"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_binding_row(crashed)],
        )
        gw = env2.gw
        gw._ensure_jobs()
        current = gw.job_store.load_record(crashed.job_id)
        assert current.state == jobs.SUBMISSION_UNKNOWN
        assert current.slurm_job_id is None
        assert gw._job_poll_interval() == gw.job_poll_steady_interval
        original_clock = gw._job_clock
        clock = {"now": 1000.0}
        gw._job_clock = lambda: clock["now"]
        gw._job_last_cycle = None
        assert gw._next_job_poll_delay() == 0.0
        gw._job_last_cycle = 1000.0
        assert gw._next_job_poll_delay() == pytest.approx(
            gw.job_poll_steady_interval
        )
        clock["now"] = 1001.0
        assert gw._next_job_poll_delay() == pytest.approx(
            gw.job_poll_steady_interval - 1.0
        )
        gw._job_clock = original_clock
        gw._job_last_cycle = None

        gw._start_job_monitor()
        for _ in range(100):
            current = gw.job_store.load_record(crashed.job_id)
            if current.state == jobs.PENDING:
                break
            await asyncio.sleep(0.01)
        assert current.state == jobs.PENDING
        assert current.slurm_job_id == BINDING_SCHEDULER_ID
        assert current.charged is True
        assert env2.helper.submission_requests == 0
        assert [item.job_id for item in gw.job_store.scan()] == [
            crashed.job_id
        ]
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_job9_signal_or_unknown_sbatch_is_uncertain_and_reconciles(
    tmp_path,
):
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    env = await open_managed_gateway(tmp_path, raw=raw)
    try:
        env.helper.set_result(
            "SUBMIT",
            status="inconclusive",
            code="submit_outcome_uncertain",
            records=[
                {
                    "test_only": False,
                    "exit_status": -9,
                    "plan_digest": "sha256:" + "a" * 64,
                    "renderer_revision": "computemcp-slurm-renderer-v3",
                    "diagnostics": [],
                }
            ],
        )
        http = await managed_client(env.gw)
        try:
            resp = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "uncertain-signal"},
            )
            assert resp.status == 503, await resp.text()
            record = next(
                item
                for item in env.gw.job_store.scan()
                if item.request_id == "uncertain-signal"
            )
            assert record.state == jobs.SUBMISSION_UNKNOWN
            assert record.slurm_job_id is None
            assert record.charged is True
            assert env.helper.submission_requests == 1
            blocked = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "after-uncertain"},
            )
            assert blocked.status == 409, await blocked.text()
            assert env.helper.submission_requests == 1

            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[_binding_row(record)],
            )
            await env.gw.poll_jobs_once()
            recovered = env.gw.job_store.load_record(record.job_id)
            assert recovered.state == jobs.PENDING
            assert recovered.slurm_job_id == BINDING_SCHEDULER_ID
            assert recovered.charged is True
            assert env.helper.submission_requests == 1
        finally:
            await http.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_job9_proven_rejection_and_prepare_failure_release_once(
    tmp_path,
):
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    env = await open_managed_gateway(tmp_path, raw=raw)
    try:
        http = await managed_client(env.gw)
        try:
            for code, reason, expected in (
                (
                    "scheduler_rejected",
                    "scheduler_rejected",
                    "sbatch: error: Invalid partition",
                ),
                (
                    "prepare_failed",
                    "prepare_failed",
                    "injected prepare failure",
                ),
            ):
                request_id = f"reject-{code}"
                env.helper.set_result(
                    "SUBMIT",
                    status="rejected",
                    code=code,
                    records=[
                        {
                            "exit_status": 1,
                            "plan_digest": "sha256:" + "a" * 64,
                            "renderer_revision": "computemcp-slurm-renderer-v3",
                            "diagnostics": [expected],
                        }
                    ],
                )
                before = env.helper.submission_requests
                resp = await http.post(
                    "/v1/targets/rosi/sbatch",
                    headers=auth("tok-a"),
                    json={"queue": "short", "request_id": request_id},
                )
                assert resp.status == 502, await resp.text()
                record = next(
                    item
                    for item in env.gw.job_store.scan()
                    if item.request_id == request_id
                )
                assert record.state == jobs.TERMINAL
                assert record.charged is False
                assert reason in record.terminal_reason
                terminal = env.gw.job_store.load_terminal(record.job_id)
                submission = env.gw.job_store.load_submission(record.job_id)
                assert terminal["rejected"] is True
                assert terminal["failure_diagnostics"] == [expected]
                assert submission["failure_diagnostics"] == [expected]
                assert env.helper.submission_requests == before + 1

                # Replay returns the terminal record and never resubmits.
                replay = await http.post(
                    "/v1/targets/rosi/sbatch",
                    headers=auth("tok-a"),
                    json={"queue": "short", "request_id": request_id},
                )
                assert replay.status == 200, await replay.text()
                assert (await replay.json())["state"] == "terminal"
                assert env.helper.submission_requests == before + 1

            # Helper "unsupported" submit rejections also carry diagnostics.
            env.helper.set_result(
                "SUBMIT",
                status="unsupported",
                code="unsupported_capability",
                records=[
                    {
                        "exit_status": 1,
                        "diagnostics": ["unsupported helper diagnostic"],
                    }
                ],
            )
            before = env.helper.submission_requests
            resp = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "reject-unsupported"},
            )
            assert resp.status == 409, await resp.text()
            unsupported = next(
                item
                for item in env.gw.job_store.scan()
                if item.request_id == "reject-unsupported"
            )
            assert unsupported.state == jobs.TERMINAL
            assert unsupported.charged is False
            assert "unsupported_capability" in unsupported.terminal_reason
            assert env.gw.job_store.load_terminal(
                unsupported.job_id
            )["failure_diagnostics"] == ["unsupported helper diagnostic"]
            assert env.gw.job_store.load_submission(
                unsupported.job_id
            )["failure_diagnostics"] == ["unsupported helper diagnostic"]
            assert env.helper.submission_requests == before + 1

            # The released single slot is reusable (no double charge/release).
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="submitted",
                records=[
                    {
                        "scheduler_id": "77777",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "after-rejection"},
            )
            assert resp.status == 200, await resp.text()
            live = env.gw.job_store.load_record((await resp.json())["job_id"])
            assert live.state == jobs.PENDING
            assert live.charged is True
            active = [
                item
                for item in env.gw.job_store.scan()
                if item.state != jobs.TERMINAL and item.charged
            ]
            assert [item.job_id for item in active] == [live.job_id]
        finally:
            await http.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


class _LocalSessionProcess:
    def __init__(self):
        self._closed = asyncio.Event()
        self._stdout_wait = asyncio.Event()
        self.terminated = 0
        self.written = []
        self.sizes = []
        self.exit_status = None


    @property
    def stdout(self):
        return self

    async def read(self, size=-1):
        await self._stdout_wait.wait()
        return b""

    @property
    def stdin(self):
        return self

    def write(self, data):
        self.written.append(bytes(data))

    @property
    def channel(self):
        return self

    def change_terminal_size(self, columns, rows):
        self.sizes.append((columns, rows))

    def terminate(self):
        self.terminated += 1
        self._closed.set()
        self._stdout_wait.set()

    async def wait_closed(self):
        await self._closed.wait()


async def test_prepare_failure_diagnostics_surface_owner_only(
    tmp_path, caplog
):
    env = await open_managed_gateway(tmp_path)
    try:
        env.helper.set_result(
            "SUBMIT",
            status="rejected",
            code="prepare_failed",
            records=[
                {
                    "exit_status": 1,
                    "diagnostics": [
                        "Prepared clean image lacks /computemcp/workspace/input",
                        "Reused derived clean base /scratch/base; digest sha256:"
                        + "b" * 64
                        + " recorded.",
                        "Bearer tok-a COMPUTEMCP_AUTH_TOKEN=env-secret",
                        "sbatch: error: Invalid partition \x1b[31mred\x07",
                        "Authorization: Basic dXNlcjpwYXNz X-Api-Key: abc123secret",
                        "password: hunter2 declare -x VAR=\"a b tail\"",
                        "-----BEGIN OPENSSH PRIVATE KEY-----",
                        "secretkeybody",
                        "-----END OPENSSH PRIVATE KEY-----",
                        "x" * 400,
                    ],
                }
            ],
        )
        client = await managed_client(env.gw)
        try:
            caplog.clear()
            with caplog.at_level(logging.DEBUG):
                resp = await client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=auth("tok-a"),
                    json={"queue": "short", "request_id": "prep-diagnostic"},
                )
                body_502 = await resp.text()
            assert resp.status == 502, body_502
            for marker in (
                "tok-a",
                "env-secret",
                "dXNlcjpwYXNz",
                "abc123secret",
                "hunter2",
                "a b tail",
                "secretkeybody",
            ):
                assert marker not in body_502
                assert marker not in caplog.text
            assert "failure_diagnostics" not in body_502
            rejected = next(
                item
                for item in env.gw.job_store.scan()
                if item.request_id == "prep-diagnostic"
            )
            assert rejected.terminal_reason == (
                "scheduler_rejected: prepare_failed"
            )
            terminal = env.gw.job_store.load_terminal(rejected.job_id)
            submission = env.gw.job_store.load_submission(rejected.job_id)
            diagnostics = terminal["failure_diagnostics"]
            assert diagnostics == submission["failure_diagnostics"]
            assert 1 <= len(diagnostics) <= 10
            assert all(len(line) <= 240 for line in diagnostics)
            joined = "\n".join(diagnostics)
            for marker in (
                "tok-a",
                "env-secret",
                "\x1b",
                "\x07",
                "dXNlcjpwYXNz",
                "abc123secret",
                "hunter2",
                "a b tail",
                "secretkeybody",
            ):
                assert marker not in joined
            assert "Prepared clean image lacks /computemcp/workspace/input" in joined
            assert "Reused derived clean base /scratch/base; digest sha256:" in joined
            assert "sbatch: error: Invalid partition red" in joined
            assert "[redacted-key-block]" in diagnostics
            assert len(diagnostics[-1]) == 240

            status_resp = await client.get(
                f"/v1/jobs/{rejected.job_id}", headers=auth("tok-a")
            )
            assert status_resp.status == 200, await status_resp.text()
            status_body = await status_resp.json()
            assert status_body["failure_diagnostics"] == diagnostics
            assert "tok-a" not in json.dumps(status_body)

            list_resp = await client.get(
                "/v1/jobs", headers=auth("tok-a")
            )
            assert list_resp.status == 200, await list_resp.text()
            listed = next(
                item
                for item in (await list_resp.json())["jobs"]
                if item["job_id"] == rejected.job_id
            )
            assert listed["failure_diagnostics"] == diagnostics

            diag_resp = await client.post(
                f"/v1/jobs/{rejected.job_id}/diagnose",
                headers=auth("tok-a"),
                json={},
            )
            assert diag_resp.status == 200, await diag_resp.text()
            diag_body = await diag_resp.json()
            assert diag_body["unavailable"] is True
            assert diag_body["failure_diagnostics"] == diagnostics
            assert "tok-a" not in json.dumps(diag_body)

            admin_diag = await client.post(
                f"/v1/jobs/{rejected.job_id}/diagnose",
                headers=auth("tok-admin"),
                json={},
            )
            assert admin_diag.status == 200, await admin_diag.text()
            admin_diag_body = await admin_diag.json()
            assert admin_diag_body["unavailable"] is True
            assert admin_diag_body["failure_diagnostics"] == diagnostics
            assert "tok-a" not in json.dumps(admin_diag_body)

            # Headless rejected jobs expose the same diagnostics on the
            # job_not_started logs envelope (legacy and paged).
            headless_id = jobs.new_job_id()
            token = jobs.job_name_token(headless_id)
            headless = jobs.JobRecord(
                job_id=headless_id,
                request_id="prep-headless",
                owner_client_id="A",
                target="rosi",
                kind="private",
                schema_version=7,
                queue="short",
                environment="development",
                charged=True,
                correlation_token=token,
                scheduler_binding=token,
                run_mode="headless",
                run_command=("/bin/true",),
            )
            env.gw.job_store.save_record(headless)
            env.gw.job_store.record_rejection(
                headless_id,
                "scheduler_rejected: prepare_failed",
                failure_diagnostics=[
                    "prepare stderr: missing image",
                    "token=" + token,
                ],
            )
            for suffix in ("", "?offset=0&limit=16", "?offset=3&limit=16"):
                logs_resp = await client.get(
                    f"/v1/jobs/{headless_id}/logs{suffix}",
                    headers=auth("tok-a"),
                )
                assert logs_resp.status == 200, await logs_resp.text()
                logs_body = await logs_resp.json()
                assert logs_body["available"] is False
                assert logs_body["code"] == "job_not_started"
                assert logs_body["failure_diagnostics"] == [
                    "prepare stderr: missing image",
                    "[redacted]",
                ]
                assert token not in json.dumps(logs_body)

            # Headless logs remain owner-only: admin gets 404 and no
            # diagnostics even though the rejected record carries them.
            for suffix in ("", "?offset=0&limit=16"):
                admin_logs = await client.get(
                    f"/v1/jobs/{headless_id}/logs{suffix}",
                    headers=auth("tok-admin"),
                )
                assert admin_logs.status == 404
                admin_logs_text = await admin_logs.text()
                assert "failure_diagnostics" not in admin_logs_text
                assert "prepare stderr" not in admin_logs_text

            # A job without diagnostics keeps the old response shape.
            plain_id = jobs.new_job_id()
            plain = jobs.JobRecord(
                job_id=plain_id,
                request_id="plain-pending",
                owner_client_id="A",
                target="rosi",
                kind="private",
                schema_version=7,
                queue="short",
                environment="development",
                charged=True,
            )
            env.gw.job_store.save_record(plain)
            plain_resp = await client.get(
                f"/v1/jobs/{plain_id}", headers=auth("tok-a")
            )
            assert plain_resp.status == 200, await plain_resp.text()
            assert "failure_diagnostics" not in await plain_resp.json()

            # Foreign and unknown jobs stay indistinguishable with no data.
            for job_id in (rejected.job_id, "job-" + "0" * 32):
                foreign = await client.get(
                    f"/v1/jobs/{job_id}", headers=auth("tok-b")
                )
                assert foreign.status == 404
                foreign_diag = await client.post(
                    f"/v1/jobs/{job_id}/diagnose",
                    headers=auth("tok-b"),
                    json={},
                )
                assert foreign_diag.status == 404
                foreign_logs = await client.get(
                    f"/v1/jobs/{job_id}/logs", headers=auth("tok-b")
                )
                assert foreign_logs.status == 404
                for body in (
                    await foreign.text(),
                    await foreign_diag.text(),
                    await foreign_logs.text(),
                ):
                    assert "failure_diagnostics" not in body
                    assert "Prepared clean image" not in body
        finally:
            await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_shared_failure_diagnostics_owner_and_admin_only(tmp_path):
    raw = managed_raw()
    raw["clients"]["B"]["access"]["rosi"]["queues"]["short"][
        "shared-use"
    ] = True
    env = await open_managed_gateway(tmp_path, raw=raw)
    try:
        client = await managed_client(env.gw)
        try:
            env.gw._ensure_jobs()
            store = env.gw.job_store
            shared_id = jobs.new_job_id()
            token = jobs.job_name_token(shared_id)
            shared = jobs.JobRecord(
                job_id=shared_id,
                request_id="shared-prep-failed",
                owner_client_id="A",
                target="rosi",
                kind="shared",
                schema_version=7,
                queue="short",
                environment="development",
                charged=False,
                correlation_token=token,
                scheduler_binding=token,
            )
            store.save_record(shared)
            store.record_rejection(
                shared_id,
                "scheduler_rejected: prepare_failed",
                failure_diagnostics=["shared prepare diagnostic"],
            )

            owner = await client.get(
                f"/v1/jobs/{shared_id}", headers=auth("tok-a")
            )
            assert owner.status == 200, await owner.text()
            assert (await owner.json())["failure_diagnostics"] == [
                "shared prepare diagnostic"
            ]
            non_owner = await client.get(
                f"/v1/jobs/{shared_id}", headers=auth("tok-b")
            )
            assert non_owner.status == 200, await non_owner.text()
            non_owner_body = await non_owner.json()
            assert "failure_diagnostics" not in non_owner_body
            admin = await client.get(
                f"/v1/jobs/{shared_id}", headers=auth("tok-admin")
            )
            assert admin.status == 200, await admin.text()
            assert (await admin.json())["failure_diagnostics"] == [
                "shared prepare diagnostic"
            ]

            non_owner_list = await client.get(
                "/v1/jobs", headers=auth("tok-b")
            )
            assert non_owner_list.status == 200
            listed = next(
                item
                for item in (await non_owner_list.json())["jobs"]
                if item["job_id"] == shared_id
            )
            assert "failure_diagnostics" not in listed
            admin_list = await client.get(
                "/v1/jobs", headers=auth("tok-admin")
            )
            assert admin_list.status == 200
            admin_listed = next(
                item
                for item in (await admin_list.json())["jobs"]
                if item["job_id"] == shared_id
            )
            assert admin_listed["failure_diagnostics"] == [
                "shared prepare diagnostic"
            ]

            non_owner_diag = await client.post(
                f"/v1/jobs/{shared_id}/diagnose",
                headers=auth("tok-b"),
                json={},
            )
            assert non_owner_diag.status == 200, await non_owner_diag.text()
            assert "failure_diagnostics" not in await non_owner_diag.json()
            owner_diag = await client.post(
                f"/v1/jobs/{shared_id}/diagnose",
                headers=auth("tok-a"),
                json={},
            )
            assert owner_diag.status == 200, await owner_diag.text()
            assert (await owner_diag.json())["failure_diagnostics"] == [
                "shared prepare diagnostic"
            ]
        finally:
            await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_paused_session_create_revocation_during_backend_create(
    tmp_path,
):
    env = await open_managed_gateway(tmp_path)
    client = await managed_client(env.gw)
    entered = asyncio.Event()
    release = asyncio.Event()
    processes = []

    async def fake_create_session(conn, cwd, columns, rows):
        process = _LocalSessionProcess()
        processes.append(process)
        entered.set()
        await release.wait()
        return process

    async def fake_job_provider(name, job_id):
        assert job_id == shared_id
        return env.gw.config.targets[name], object()

    try:
        resp = await client.post(
            "/v1/targets/rosi/shared", headers=auth("tok-a"), json={}
        )
        assert resp.status == 200, await resp.text()
        shared_id = (await resp.json())["job_id"]
        env.gw.backend.create_session = fake_create_session
        env.gw.sessions.job_provider = fake_job_provider
        create_task = asyncio.create_task(
            client.post(
                "/v1/sessions",
                headers=auth("tok-a"),
                json={"target": "rosi"},
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=5)
        revoked = managed_raw()
        revoked["clients"]["A"]["access"]["rosi"].pop("queues", None)
        revoked["clients"]["A"]["access"]["rosi"].pop("shared-create", None)
        await env.gw.apply_config(parse_config(revoked))
        # Target access is retained; only the queue grant was removed.
        assert "rosi" in env.gw.config.clients["A"].slurm_policy.access
        release.set()
        resp = await asyncio.wait_for(create_task, timeout=5)
        assert resp.status == 404, await resp.text()
        assert env.gw.sessions.count_for_client("A") == 0
        assert len(processes) == 1
        assert processes[0].terminated >= 1
    finally:
        release.set()
        await client.close()
        await env.gw.stop()
        await env.harness.close()


async def test_session_rechecks_job_grant_after_revocation_and_during_read(
    tmp_path,
):
    from compute_mcp.ssh_backend import ManagedSession

    env = await open_managed_gateway(tmp_path)
    client = await managed_client(env.gw)
    try:
        resp = await client.post(
            "/v1/targets/rosi/shared", headers=auth("tok-a"), json={}
        )
        assert resp.status == 200, await resp.text()
        shared_id = (await resp.json())["job_id"]
        processes = []

        async def fake_create_session(conn, cwd, columns, rows):
            process = _LocalSessionProcess()
            processes.append(process)
            return process

        async def fake_job_provider(name, job_id):
            return env.gw.config.targets[name], object()

        env.gw.backend.create_session = fake_create_session
        env.gw.sessions.job_provider = fake_job_provider
        resp = await client.post(
            "/v1/sessions",
            headers=auth("tok-a"),
            json={"target": "rosi"},
        )
        assert resp.status == 200, await resp.text()
        session_id = (await resp.json())["session_id"]

        # A waiting read must be denied, not return buffered data, when the
        # queue grant is revoked while the request is awaiting output.
        read_task = asyncio.create_task(
            client.post(
                f"/v1/sessions/{session_id}/read",
                headers=auth("tok-a"),
                json={"max_bytes": 0, "wait": 2.0},
            )
        )
        await asyncio.sleep(0.05)
        assert not read_task.done()
        revoked = managed_raw()
        revoked["clients"]["A"]["access"]["rosi"].pop("queues", None)
        revoked["clients"]["A"]["access"]["rosi"].pop("shared-create", None)
        await env.gw.apply_config(parse_config(revoked))
        read_resp = await asyncio.wait_for(read_task, timeout=5)
        assert read_resp.status == 404, await read_resp.text()
        assert env.gw.sessions.count_for_client("A") == 0

        # Simulate a session that escaped synchronous detachment: target ACL
        # is still valid but the shared job queue grant is gone.  Every PTY
        # operation and the list view must recheck the job authorization.
        escaped_process = _LocalSessionProcess()
        escaped = ManagedSession(
            id="escaped-session",
            client_id="A",
            target="rosi",
            process=escaped_process,
            created_at=0.0,
            last_activity=0.0,
            job_id=shared_id,
        )
        env.gw.sessions._sessions[escaped.id] = escaped
        for method, path, payload in (
            ("GET", f"/v1/sessions/{escaped.id}", None),
            (
                "POST",
                f"/v1/sessions/{escaped.id}/write",
                {"data": "echo leaked\n"},
            ),
            (
                "POST",
                f"/v1/sessions/{escaped.id}/read",
                {"max_bytes": 0},
            ),
            (
                "POST",
                f"/v1/sessions/{escaped.id}/resize",
                {"columns": 80, "rows": 24},
            ),
            ("DELETE", f"/v1/sessions/{escaped.id}", None),
        ):
            if method == "GET":
                response = await client.get(path, headers=auth("tok-a"))
            elif method == "DELETE":
                response = await client.delete(path, headers=auth("tok-a"))
            else:
                response = await client.post(
                    path, headers=auth("tok-a"), json=payload
                )
            assert response.status == 404, (
                path,
                response.status,
                await response.text(),
            )
        listed = await client.get("/v1/sessions", headers=auth("tok-a"))
        assert listed.status == 200
        assert (await listed.json())["sessions"] == []
        assert escaped.id in env.gw.sessions._sessions
        assert escaped_process.written == []
        assert escaped_process.sizes == []
    finally:
        await client.close()
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# Managed settings rejection and observation failure diagnostics
# ---------------------------------------------------------------------------


async def test_managed_settings_rejection_logs_safe_warning(
    tmp_path, monkeypatch, caplog
):
    env = await open_managed_gateway(tmp_path)
    try:
        monkeypatch.setattr(
            env.gw, "_provision_env_from_plan", lambda *args, **kwargs: {}
        )
        client = await managed_client(env.gw)
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="compute_mcp.gateway"):
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "settings-rejected"},
            )
        assert resp.status == 422, await resp.text()
        body = await resp.json()
        assert body["code"] == "managed_settings_invalid"
        messages = [
            record.getMessage()
            for record in caplog.records
            if record.name == "compute_mcp.gateway"
        ]
        assert any(
            "target rosi: managed job settings rejected" in message
            and "managed provisioning environment is incomplete" in message
            for message in messages
        ), messages
        assert "tok-a" not in caplog.text
        assert "cmcp-" not in caplog.text
        assert env.helper.submission_requests == 0
        assert env.gw.job_store.scan() == []
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_managed_observe_failure_logs_bounded_redacted_warning(
    tmp_path, monkeypatch, caplog
):
    env = await open_managed_gateway(tmp_path)
    try:
        client = await managed_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "observe-failure"},
        )
        assert resp.status == 200, await resp.text()
        job_id = (await resp.json())["job_id"]
        record = env.gw.job_store.load_record(job_id)
        secret = record.correlation_token
        assert secret == jobs.job_name_token(job_id)

        async def failing_observe(*args, **kwargs):
            raise RuntimeError(
                f"transport exploded token={secret} legacy=cmcp-legacy-token "
                f"Bearer tok-a " + ("z" * 600)
            )

        monkeypatch.setattr(env.transport, "observe_job", failing_observe)
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="compute_mcp.gateway"):
            await env.gw.poll_jobs_once()
        after = env.gw.job_store.load_record(job_id)
        assert after.charged is True
        assert after.slurm_job_id == "55555"
        messages = [
            record.getMessage()
            for record in caplog.records
            if record.name == "compute_mcp.gateway"
        ]
        prefix = f"job {job_id}: scheduler observation failed: RuntimeError"
        failed = [message for message in messages if prefix in message]
        assert failed, messages
        message = failed[0]
        assert "transport exploded" in message
        assert secret not in message
        assert "tok-a" not in message
        assert "cmcp-" not in message
        detail = message.split("RuntimeError: ", 1)[1]
        assert len(detail) <= 256
        assert "z" * 300 not in message
        assert detail.endswith("...")
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_observe_incomplete_managed_binding_fails_closed_before_transport(
    tmp_path,
):
    from compute_mcp.slurm_policy import ResourceVector

    env = await open_managed_gateway(tmp_path)
    try:
        gw = env.gw
        gw._ensure_jobs()
        incomplete = jobs.JobRecord(
            job_id=jobs.new_job_id(),
            request_id="incomplete-observe-binding",
            owner_client_id="A",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobs.PENDING,
            slurm_job_id="55555",
            charged=True,
            queue="short",
            partition="gpu-debug",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=24, memory_mib=64000
            ),
            walltime_minutes=10,
            plan_digest="sha256:" + "f" * 64,
            policy_revision="sha256:" + "e" * 64,
            correlation_token="cmcp-incomplete-observe",
            scheduler_binding="cmcp-incomplete-observe",
        )
        assert gw._managed_record_complete(incomplete) is False
        before = len(env.helper.requests)
        observation = await gw._managed_observe_dispatch(incomplete)
        assert observation.status == "inconclusive"
        assert observation.code == "incomplete_binding"
        assert observation.state is None
        assert jobs.scheduler_observation_state(observation) is None
        assert len(env.helper.requests) == before
        assert incomplete.state == jobs.PENDING
        assert incomplete.charged is True
    finally:
        await env.gw.stop()
        await env.harness.close()
