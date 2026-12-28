# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
import asyncio
import base64
import dataclasses
import json
import posixpath
import time
from types import SimpleNamespace

import asyncssh
import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp.auth import AuthError, hash_token
from compute_mcp.config import (
    ClientConfig,
    ConfigError,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
    parse_config,
)
from compute_mcp.gateway import Gateway, TargetRuntime
from compute_mcp.session_markers import make_marker


def make_gateway():
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    target2 = TargetConfig(
        name="gpu03",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target, "gpu03": target2},
        clients={
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("hal",),
                label="alpaka project",
            ),
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                admin=True,
            ),
        },
    )
    return Gateway(cfg)


async def make_client(gateway):
    client = TestClient(TestServer(gateway.create_app()))
    await client.start_server()
    return client


def _live_shape_two_target_gateway(tmp_path):
    """Gateway matching the measured live two-target discovery shape.

    The 2026-12-22 live call returned 2443 characters of compact JSON for hal
    (connected, with resolved allocation plan bookkeeping plus usage and
    rights) and rosi (multi-job queue target with gpu-h100/gpu-v100 usage and
    rights). This fixture reconstructs the same structural fields with
    synthetic timestamps only; the route aliases and loopback ports match the
    saved live capture. The unpatched gateway response is 2443 B compact full
    and 196 B compact minimal (~12.5x).
    """
    from datetime import datetime, timezone
    from types import MappingProxyType

    from compute_mcp.allocation import plan_summary
    from compute_mcp.config import (
        BundleConfig,
        ContainerConfig,
        SlurmConfig,
        SlurmStageConfig,
    )
    from compute_mcp.slurm_policy import (
        AllocationConfig,
        Association,
        ClientSlurmPolicy,
        InspectionPolicy,
        NodeShape,
        QueueAccess,
        QueueEnvironment,
        QueueProfile,
        QueueProvisionEnv,
        TargetAccess,
        TargetSlurmPolicy,
    )

    def queue_profile(name):
        return QueueProfile(
            name=name,
            partition=name,
            association=Association(
                account=None,
                use_site_account=True,
                qos=None,
                use_site_qos=True,
            ),
            node=NodeShape(cpus=8, gpus=1, memory_mib=16000),
            allocation=AllocationConfig(single_node="gpu-proportional"),
            stages={},
            max_nodes=2,
            max_gpus_per_node=1,
            max_cpus_per_node=8,
            max_mem_mib_per_node=16000,
            max_time_minutes=240,
            default_time_minutes=30,
            environments=MappingProxyType(
                {"development": QueueEnvironment(name="development")}
            ),
            default_environment="development",
            provision_env=QueueProvisionEnv(),
        )

    queues = ("gpu-h100", "gpu-v100")
    target_policy = TargetSlurmPolicy(
        default_queue="gpu-v100",
        shared_queue="gpu-v100",
        inspect=InspectionPolicy(
            operations=frozenset(
                {"partitions", "jobs", "accounting", "diagnose"}
            ),
            timeout_seconds=10,
            max_output_bytes=262144,
            cache_seconds=30,
            fields=frozenset({"own-associations"}),
        ),
        queues=MappingProxyType(
            {name: queue_profile(name) for name in queues}
        ),
    )
    hal = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=("ex_hal",)),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
    )
    rosi = TargetConfig(
        name="rosi",
        user="agent",
        client_key="/home/operator/.ssh/computemcp",
        transport=TransportConfig(kind="tunnel", ssh_targets=("ex_rosi",)),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(), srun=SlurmStageConfig()
        ),
        bundle=BundleConfig(source="computemcp-container"),
        slurm_policy=target_policy,
    )
    queue_access = QueueAccess(
        environments=frozenset({"development"}),
        max_jobs=2,
        shared_use=True,
        associations=True,
    )
    admin_policy = ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "hal": TargetAccess(max_jobs=1),
                "rosi": TargetAccess(
                    max_jobs=2,
                    shared_create=True,
                    queues=MappingProxyType(
                        {name: queue_access for name in queues}
                    ),
                ),
            }
        )
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": hal, "rosi": rosi},
        clients={
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                admin=True,
                slurm_policy=admin_policy,
            )
        },
    )
    gw = Gateway(cfg, state_root=tmp_path / "state")
    hal_runtime = gw.runtimes["hal"]
    hal_runtime.state = "connected"
    hal_runtime.active_route = "ex_hal"
    hal_runtime.local_port = 31000
    hal_runtime.connected_since = datetime(
        2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc
    )
    hal_runtime.provisioned_endpoint = "127.0.0.1:32768"
    plan, _ = gw._resolve_allocation(hal, None)
    hal_runtime.resolved_plan = plan_summary(hal, plan)
    hal_runtime.resolved_overrides = dict(plan.overrides)
    rosi_runtime = gw.runtimes["rosi"]
    rosi_runtime.state = "connected"
    rosi_runtime.active_route = "ex_rosi"
    rosi_runtime.connected_since = datetime(
        2026, 1, 2, 3, 4, 6, 654321, tzinfo=timezone.utc
    )
    return gw


def _heavy_target_row(
    name,
    *,
    state="connected",
    sharing="exclusive",
    remaining=1,
    usage=None,
):
    if usage is None:
        usage = {
            "target": {
                "max_jobs": 8,
                "effective_max_jobs": 4,
                "used": 3,
                "remaining": remaining,
            },
            "queues": {
                "q-v100": {
                    "max_jobs": 8,
                    "effective_max_jobs": 4,
                    "used": 3,
                    "remaining": remaining,
                    "runnable": remaining > 0,
                    "reasons": [] if remaining > 0 else ["max_jobs_zero"],
                },
                "q-h100": {
                    "max_jobs": 4,
                    "effective_max_jobs": 2,
                    "used": 1,
                    "remaining": 1,
                    "runnable": True,
                    "reasons": [],
                },
            },
            "environments": {
                "development": {"limit": 2, "used": 1, "remaining": 1},
                "production": {"limit": 4, "used": 2, "remaining": 2},
            },
        }
    return {
        "name": name,
        "state": state,
        "active_route": "jump-host" if state == "connected" else None,
        "local_port": 2222 if name == "hal" else 2223,
        "last_error": None,
        "connected_since": (
            "2026-01-01T00:00:00Z" if state == "connected" else None
        ),
        "clients": 1,
        "needs_refresh": False,
        "provisioned_endpoint": (
            "127.0.0.1:2201" if state == "connected" else None
        ),
        "awaiting_factor": False,
        "resolved_plan": {
            "emitted": [
                "--nodes=2",
                "--nodelist=node[01-02]",
                "--gpus-per-node=4",
            ],
            "mapped": {
                "nodes": 2,
                "gpus-per-node": 4,
                "cpus-per-node": 32,
            },
            "defaulted": ["walltime"],
            "suppressed": ["--exclusive"],
            "not_emitted": ["--partition"],
            "plan": {
                "queue": "q-v100",
                "environment": "development",
                "walltime": "04:00:00",
                "root_mode": "fakeroot",
                "clean_home": "/home/agent",
                "resources": {
                    "nodes": 2,
                    "gpus": 8,
                    "cpus": 64,
                    "memory_mib": 262144,
                },
            },
            "defaults_used": {
                "walltime": "04:00:00",
                "root_mode": "fakeroot",
            },
            "overrides": {"gpus-per-node": 4, "cpus-per-node": 32},
            "manual": {"account": "project-a", "qos": "normal"},
            "account": "project-a",
            "args": [
                "--nodes=2",
                "--gpus-per-node=4",
                "--cpus-per-node=32",
            ],
        },
        "resolved_overrides": {
            "gpus-per-node": 4,
            "cpus-per-node": 32,
            "mem-per-node": 131072,
            "mode": "managed",
        },
        "environment_of": None,
        "container_limits": {"cpus": 64, "memory_mib": 262144},
        "sharing": sharing,
        "node_info": ["GPU nvidia", "x86 CPU", "NVLink 4"],
        "agent": [
            {"agent": "opencode", "model": "GWen 3.5"},
            {"agent": "codex", "model": "Sole"},
        ],
        "job_transport": "mux",
        "shared_job_id": "job-" + "a" * 32,
        "usage": usage,
        "effective_rights": {
            "target": {
                "max_jobs": 8,
                "effective_max_jobs": 4,
                "reasons": [],
            },
            "queues": {
                "q-v100": {"max_jobs": 8, "effective_max_jobs": 4},
                "q-h100": {"max_jobs": 4, "effective_max_jobs": 2},
            },
            "environments": {
                "development": {"limit": 2},
                "production": {"limit": 4},
            },
            "shared_use": True,
        },
    }


def test_transport_override_tunnel_from_direct_target_supplies_ssh_target():
    gw = Gateway(make_gateway().config, transport_override="tunnel")
    for name in ("hal", "gpu03"):
        transport = gw.config.targets[name].transport
        assert transport.kind == "tunnel"
        assert transport.ssh_targets == (name,)
        assert transport.proxy_jump is None


def test_transport_override_direct_from_tunnel_clears_proxy_jump():
    base = make_gateway().config
    tunnel_target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="tunnel",
            ssh_targets=("login",),
            proxy_jump="jump",
        ),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    cfg = dataclasses.replace(base, targets={"hal": tunnel_target})
    gw = Gateway(cfg, transport_override="direct")
    transport = gw.config.targets["hal"].transport
    assert transport.kind == "direct"
    assert transport.ssh_targets == ("login",)
    assert transport.proxy_jump is None


def auth(token):
    return {"Authorization": f"Bearer {token}"}


async def test_missing_token_rejected():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets")
        assert resp.status == 401
    finally:
        await client.close()


async def test_wrong_token_rejected():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets", headers=auth("nope"))
        assert resp.status == 401
    finally:
        await client.close()


async def test_discovery_hides_unauthorized_targets():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets", headers=auth("alpaka-token"))
        assert resp.status == 200
        body = await resp.json()
        names = {t["name"] for t in body["targets"]}
        assert names == {"hal"}

        resp = await client.get("/v1/targets", headers=auth("admin-token"))
        body = await resp.json()
        names = {t["name"] for t in body["targets"]}
        assert names == {"hal", "gpu03"}
    finally:
        await client.close()


async def test_unauthorized_target_is_forbidden_not_leaked():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets/gpu03", headers=auth("alpaka-token"))
        assert resp.status == 404
        # unknown target behaves the same for a legit client of its own ACL
        resp = await client.get("/v1/targets/does-not-exist", headers=auth("alpaka-token"))
        assert resp.status == 404
    finally:
        await client.close()


async def test_gateway_list_targets_default_payload_is_pinned_byte_compatible(
    tmp_path,
):
    # Unpatched gateway response for the live-shaped two-target fixture,
    # captured verbatim: 2697 B spaced JSON (2443 B compact). Pinning the full
    # literal bytes proves default GET /v1/targets is unchanged and that
    # detail=full is text-identical to the omitted query.
    expected = (
        '{"targets": [{"name": "hal", "state": "connected", "active_route": '
        '"ex_hal", "local_port": 31000, "last_error": null, "connected_since": '
        '"2026-01-02T03:04:05.123456+00:00", "clients": 0, "needs_refresh": '
        'false, "provisioned_endpoint": "127.0.0.1:32768", "awaiting_factor": '
        'false, "resolved_plan": {"target": "hal", "plan": {"nodes": 1, '
        '"cpus_per_node": null, "gpus_per_node": 1, "memory_per_node_mib": '
        'null, "exclusive": false, "mode": "gpu-proportional"}, '
        '"defaults_used": true, "overrides": {}, "manual": {"sbatch": {}, '
        '"srun": {}}, "account": {"sbatch": null, "srun": null}, "args": '
        '{"sbatch": [], "srun": []}, "emitted": {"sbatch": [], "srun": []}, '
        '"mapped": {"sbatch": [], "srun": []}, "defaulted": {"sbatch": [], '
        '"srun": []}, "suppressed": {"sbatch": {}, "srun": {}}, "not_emitted": '
        '["nodes", "gpus-per-node"]}, "resolved_overrides": {}, '
        '"enabled": true, "environment_of": null, "container_limits": {"cpus": null, '
        '"memory_mib": null}, "sharing": "unknown", "data": {"supported": false, '
        '"request": false, "mounts": false, "job_kinds": [], "max_handles": 0, '
        '"capability": "data_mounts_v1"}, "node_info": [], "agent": '
        '[], "usage": {"target": {"max_jobs": 1, "effective_max_jobs": 1, '
        '"used": 0, "remaining": 1, "writable_concurrency": null, '
        '"active_writers": 0, "queued_writers": 0}, "queues": {}, '
        '"environments": {}}, '
        '"effective_rights": {"max_jobs": 1, "effective_max_jobs": 1, '
        '"shared_create": false, "environment_limits": {}, "queues": {}, '
        '"presets": {}}}, {"name": "rosi", "state": "connected", '
        '"active_route": "ex_rosi", "local_port": null, "last_error": null, '
        '"connected_since": "2026-01-02T03:04:06.654321+00:00", "clients": 0, '
        '"needs_refresh": false, "provisioned_endpoint": null, '
        '"awaiting_factor": false, "resolved_plan": null, '
        '"resolved_overrides": {}, "enabled": true, "environment_of": null, '
        '"container_limits": {"cpus": null, "memory_mib": null}, "sharing": "unknown", '
        '"data": {"supported": true, "request": true, "mounts": true, '
        '"job_kinds": ["private", "shared"], "max_handles": 32, '
        '"capability": "data_mounts_v1"}, '
        '"node_info": [], "agent": [], "job_transport": "direct", '
        '"shared_job_id": null, "usage": {"target": {"max_jobs": 2, '
        '"effective_max_jobs": 2, "used": 0, "remaining": 2, '
        '"writable_concurrency": 1, "active_writers": 0, "queued_writers": 0}, '
        '"queues": {"gpu-h100": {"max_jobs": 2, "effective_max_jobs": 2, '
        '"used": 0, "remaining": 2, "runnable": true, "reasons": [], '
        '"writable_concurrency": 1, "active_writers": 0, "queued_writers": 0}, '
        '"gpu-v100": {"max_jobs": 2, "effective_max_jobs": 2, "used": 0, '
        '"remaining": 2, "runnable": true, "reasons": [], '
        '"writable_concurrency": 1, "active_writers": 0, "queued_writers": 0}}, '
        '"environments": {}}, '
        '"effective_rights": {"max_jobs": 2, "effective_max_jobs": 2, '
        '"shared_create": true, "environment_limits": {}, "queues": '
        '{"gpu-h100": {"max_jobs": 2, "effective_max_jobs": 2, "environments": '
        '["development"], "default_environment": "development", "runnable": '
        'true, "can_submit": true, "can_test": false, "can_associate": true, '
        '"shared_use": true, "reasons": []}, "gpu-v100": {"max_jobs": 2, '
        '"effective_max_jobs": 2, "environments": ["development"], '
        '"default_environment": "development", "runnable": true, "can_submit": '
        'true, "can_test": false, "can_associate": true, "shared_use": true, '
        '"reasons": []}}, "presets": {}}}]}'
    )
    gw = _live_shape_two_target_gateway(tmp_path)
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets", headers=auth("admin-token"))
        assert resp.status == 200
        default_text = await resp.text()
        assert default_text == expected
        explicit = await client.get(
            "/v1/targets?detail=full", headers=auth("admin-token")
        )
        assert explicit.status == 200
        assert await explicit.text() == expected
        body = json.loads(default_text)
        assert [row["name"] for row in body["targets"]] == ["hal", "rosi"]
        hal_row, rosi_row = body["targets"]
        assert hal_row["resolved_plan"]["plan"]["gpus_per_node"] == 1
        assert set(hal_row["resolved_plan"]) >= {
            "emitted",
            "mapped",
            "defaulted",
            "suppressed",
            "not_emitted",
        }
        assert set(rosi_row["usage"]["queues"]) == {"gpu-h100", "gpu-v100"}
        assert "environment_limits" in rosi_row["effective_rights"]
        for row in body["targets"]:
            assert "connected" not in row
            assert "remaining_jobs" not in row
    finally:
        await client.close()


async def test_gateway_list_targets_detail_minimal_shrinks_two_targets_by_10x(
    tmp_path,
):
    gw = _live_shape_two_target_gateway(tmp_path)
    client = await make_client(gw)
    try:
        full_resp = await client.get(
            "/v1/targets", headers=auth("admin-token")
        )
        assert full_resp.status == 200
        full = await full_resp.json()
        hal_row, rosi_row = full["targets"]
        assert hal_row["resolved_plan"]["plan"]["gpus_per_node"] == 1
        assert set(hal_row["resolved_plan"]) >= {
            "emitted",
            "mapped",
            "defaulted",
            "suppressed",
            "not_emitted",
        }
        assert "environment_limits" in hal_row["effective_rights"]
        assert set(rosi_row["usage"]["queues"]) == {"gpu-h100", "gpu-v100"}
        assert set(rosi_row["effective_rights"]["queues"]) == {
            "gpu-h100",
            "gpu-v100",
        }
        assert "environment_limits" in rosi_row["effective_rights"]
        assert rosi_row["job_transport"] == "direct"
        assert "shared_job_id" in rosi_row
        minimal_resp = await client.get(
            "/v1/targets?detail=minimal", headers=auth("admin-token")
        )
        assert minimal_resp.status == 200
        minimal = await minimal_resp.json()
        assert minimal == {
            "targets": [
                {
                    "name": "hal",
                    "state": "connected",
                    "sharing": "unknown",
                    "remaining_jobs": 1,
                    "connected": True,
                },
                {
                    "name": "rosi",
                    "state": "connected",
                    "sharing": "unknown",
                    "remaining_jobs": 2,
                    "connected": True,
                },
            ]
        }
        for row in minimal["targets"]:
            assert list(row.keys()) == [
                "name",
                "state",
                "sharing",
                "remaining_jobs",
                "connected",
            ]
        full_size = len(
            json.dumps(full, separators=(",", ":")).encode("utf-8")
        )
        minimal_size = len(
            json.dumps(minimal, separators=(",", ":")).encode("utf-8")
        )
        # Live-shaped fixture: 2443 B full vs 196 B minimal (~12.5x).
        assert full_size >= 2400
        assert minimal_size <= 240
        assert minimal_size * 10 <= full_size
    finally:
        await client.close()


async def test_gateway_list_targets_detail_minimal_field_derivation(
    monkeypatch,
):
    gw = make_gateway()
    connected = _heavy_target_row(
        "hal", state="connected", sharing="exclusive", remaining=3
    )
    disconnected = _heavy_target_row(
        "gpu03", state="disconnected", sharing="unknown", remaining=0
    )
    unavailable = _heavy_target_row(
        "unavailable",
        state="connecting",
        sharing="shared",
        usage={"unavailable": True, "code": "state_corrupt"},
    )
    missing_usage = _heavy_target_row(
        "missing", state="failed", sharing="unknown", remaining=7
    )
    del missing_usage["usage"]
    malformed = _heavy_target_row(
        "malformed",
        state="connected",
        sharing="exclusive",
        usage={"target": {"remaining": "3"}},
    )
    bool_usage = _heavy_target_row(
        "boolrow",
        state="connected",
        sharing="exclusive",
        usage={"target": {"remaining": True}},
    )
    rows = [
        connected,
        disconnected,
        unavailable,
        missing_usage,
        malformed,
        bool_usage,
    ]
    monkeypatch.setattr(gw, "list_targets", lambda client: rows)
    client = await make_client(gw)
    try:
        resp = await client.get(
            "/v1/targets?detail=minimal", headers=auth("admin-token")
        )
        assert resp.status == 200
        body = await resp.json()
        by_name = {row["name"]: row for row in body["targets"]}
        assert by_name["hal"] == {
            "name": "hal",
            "state": "connected",
            "sharing": "exclusive",
            "remaining_jobs": 3,
            "connected": True,
        }
        assert by_name["gpu03"] == {
            "name": "gpu03",
            "state": "disconnected",
            "sharing": "unknown",
            "remaining_jobs": 0,
            "connected": False,
        }
        assert by_name["unavailable"]["remaining_jobs"] is None
        assert by_name["missing"]["remaining_jobs"] is None
        assert by_name["malformed"]["remaining_jobs"] is None
        assert by_name["boolrow"]["remaining_jobs"] is None
        for row in body["targets"]:
            assert row["connected"] is (row["state"] == "connected")
        full_resp = await client.get(
            "/v1/targets?detail=full", headers=auth("admin-token")
        )
        default_resp = await client.get(
            "/v1/targets", headers=auth("admin-token")
        )
        assert await full_resp.text() == await default_resp.text()
    finally:
        await client.close()


async def test_gateway_list_targets_invalid_detail_is_invalid_request():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        unauth = await client.get("/v1/targets?detail=bogus")
        assert unauth.status == 401
        for query in ("?detail=bogus", "?detail="):
            resp = await client.get(
                "/v1/targets" + query, headers=auth("admin-token")
            )
            assert resp.status == 400, query
            body = await resp.json()
            assert body["code"] == "invalid_request", body
            message = body["message"]
            assert isinstance(message, str) and "detail" in message, body
            assert "hal" not in message and "gpu03" not in message, body
    finally:
        await client.close()


async def test_gateway_list_targets_detail_minimal_hides_restricted_targets():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        restricted = await client.get(
            "/v1/targets?detail=minimal", headers=auth("alpaka-token")
        )
        assert restricted.status == 200
        restricted_text = await restricted.text()
        assert restricted_text == (
            '{"targets": [{"name": "hal", "state": "disconnected", '
            '"sharing": "unknown", "remaining_jobs": 0, "connected": false}]}'
        )
        assert "gpu03" not in restricted_text
        admin = await client.get(
            "/v1/targets?detail=minimal", headers=auth("admin-token")
        )
        assert admin.status == 200
        admin_body = await admin.json()
        assert [row["name"] for row in admin_body["targets"]] == [
            "hal",
            "gpu03",
        ]
    finally:
        await client.close()


async def test_gateway_list_targets_detail_minimal_empty_for_no_visible_targets():
    cfg = make_gateway().config
    clients = dict(cfg.clients)
    clients["nobody"] = ClientConfig(
        client_id="nobody",
        token_sha256=hash_token("nobody-token"),
        targets=(),
    )
    gw = Gateway(dataclasses.replace(cfg, clients=clients))
    client = await make_client(gw)
    try:
        resp = await client.get(
            "/v1/targets?detail=minimal", headers=auth("nobody-token")
        )
        assert resp.status == 200
        assert await resp.text() == '{"targets": []}'
    finally:
        await client.close()


async def test_gateway_list_targets_detail_minimal_uses_client_private_usage(
    tmp_path,
):
    from types import MappingProxyType

    from compute_mcp import jobs as jobcore
    from compute_mcp.slurm_policy import ClientSlurmPolicy, TargetAccess

    base = make_gateway().config
    clients = dict(base.clients)
    clients["alpaka"] = dataclasses.replace(
        base.clients["alpaka"],
        slurm_policy=ClientSlurmPolicy(
            access=MappingProxyType(
                {"hal": TargetAccess(max_jobs=4)}
            )
        ),
    )
    gw = Gateway(
        dataclasses.replace(base, clients=clients),
        state_root=tmp_path / "state",
    )
    store = gw._ensure_jobs().store
    for owner, kind in (
        ("alpaka", "private"),
        ("alpaka", "shared"),
        ("admin", "private"),
    ):
        job_id = jobcore.new_job_id()
        store.save_record(
            jobcore.JobRecord(
                job_id=job_id,
                request_id="req-" + job_id,
                owner_client_id=owner,
                target="hal",
                kind=kind,
                state=jobcore.READY,
            )
        )
    client = await make_client(gw)
    try:
        full_resp = await client.get(
            "/v1/targets", headers=auth("alpaka-token")
        )
        assert full_resp.status == 200
        full = await full_resp.json()
        assert full["targets"][0]["usage"]["target"] == {
            "max_jobs": 4,
            "effective_max_jobs": 4,
            "used": 1,
            "remaining": 3,
            "writable_concurrency": None,
            "active_writers": 0,
            "queued_writers": 0,
        }
        minimal_resp = await client.get(
            "/v1/targets?detail=minimal", headers=auth("alpaka-token")
        )
        assert minimal_resp.status == 200
        assert await minimal_resp.json() == {
            "targets": [
                {
                    "name": "hal",
                    "state": "disconnected",
                    "sharing": "unknown",
                    "remaining_jobs": 3,
                    "connected": False,
                }
            ]
        }
    finally:
        await client.close()


async def test_gateway_list_targets_detail_minimal_ignores_extra_query_keys():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        minimal = await client.get(
            "/v1/targets?detail=minimal", headers=auth("admin-token")
        )
        minimal_extra = await client.get(
            "/v1/targets?detail=minimal&extra=1",
            headers=auth("admin-token"),
        )
        assert minimal_extra.status == 200
        assert await minimal_extra.text() == await minimal.text()
        default = await client.get(
            "/v1/targets", headers=auth("admin-token")
        )
        default_extra = await client.get(
            "/v1/targets?extra=1", headers=auth("admin-token")
        )
        assert default_extra.status == 200
        assert await default_extra.text() == await default.text()
    finally:
        await client.close()


async def test_mcp_targets_detail_matches_http_route(monkeypatch):
    from compute_mcp.mcp_server import GatewayClient, build_server

    class RecordingGatewayClient(GatewayClient):
        def __init__(self, base_url, token):
            super().__init__(base_url, token)
            self.calls = []

        async def request(
            self, method, path, *, json=None, params=None, timeout=None
        ):
            self.calls.append((method, path, json, params, timeout))
            return await super().request(
                method, path, json=json, params=params, timeout=timeout
            )

    gw = make_gateway()
    rows = [
        _heavy_target_row(
            "hal", state="connected", sharing="exclusive", remaining=1
        ),
        _heavy_target_row(
            "gpu03", state="disconnected", sharing="shared", remaining=0
        ),
    ]
    monkeypatch.setattr(gw, "list_targets", lambda client: rows)
    client = await make_client(gw)
    base = str(client.make_url("/")).rstrip("/")
    gateway_client = RecordingGatewayClient(base, "admin-token")
    try:
        default_resp = await client.get(
            "/v1/targets", headers=auth("admin-token")
        )
        default_http = await default_resp.json()
        minimal_resp = await client.get(
            "/v1/targets?detail=minimal", headers=auth("admin-token")
        )
        minimal_http = await minimal_resp.json()
        mcp = build_server(gateway_client)
        default_result = await mcp.call_tool("computeMCP_targets", {})
        default_mcp = json.loads(default_result.content[0].text)
        assert default_mcp == default_http
        assert gateway_client.calls[-1] == (
            "GET",
            "/v1/targets",
            None,
            None,
            None,
        )
        minimal_result = await mcp.call_tool(
            "computeMCP_targets", {"detail": "minimal"}
        )
        minimal_mcp = json.loads(minimal_result.content[0].text)
        assert minimal_mcp == minimal_http
        assert gateway_client.calls[-1] == (
            "GET",
            "/v1/targets",
            None,
            {"detail": "minimal"},
            None,
        )
        full_result = await mcp.call_tool(
            "computeMCP_targets", {"detail": "full"}
        )
        full_mcp = json.loads(full_result.content[0].text)
        assert full_mcp == default_http
        assert gateway_client.calls[-1] == (
            "GET",
            "/v1/targets",
            None,
            None,
            None,
        )
    finally:
        await gateway_client.close()
        await client.close()


async def test_exec_uses_backend(monkeypatch):
    gw = make_gateway()

    class FakeResult:
        exit_status = 0
        stdout = b"container-host\n"
        stderr = b""

    seen = {}

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        seen.update(command=command, cwd=cwd, env=env, stdin=stdin)
        return FakeResult()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw, "_connection_provider", fake_provider)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "hal", "command": "hostname"},
        )
        assert resp.status == 200
        body = await resp.json()
        assert body["exit_status"] == 0
        assert body["stdout"] == "container-host\n"

        # env and stdin are forwarded to the backend
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={
                "target": "hal",
                "command": "cat",
                "env": {"FOO": "bar"},
                "stdin": "hello\n",
            },
        )
        assert resp.status == 200
        assert seen["env"] == {"FOO": "bar"}
        assert seen["stdin"] == "hello\n"

        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "gpu03", "command": "hostname"},
        )
        assert resp.status == 403

        # a malformed env is rejected
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "hal", "command": "x", "env": "not-an-object"},
        )
        assert resp.status == 400
    finally:
        await client.close()


async def test_mcp_exec_omitted_timeout_uses_gateway_exec_timeout(monkeypatch):
    from compute_mcp.mcp_server import GatewayClient, build_server

    gw = make_gateway()
    gw.config = dataclasses.replace(
        gw.config,
        server=dataclasses.replace(gw.config.server, exec_timeout=1200.0),
    )

    class FakeResult:
        exit_status = 0
        stdout = b"ok\n"
        stderr = b""

    seen = {}

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        seen["timeout"] = timeout
        return FakeResult()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw, "_connection_provider", fake_provider)

    server = TestServer(gw.create_app())
    await server.start_server()
    base = str(server.make_url("/")).rstrip("/")

    class RecordingGatewayClient(GatewayClient):
        def __init__(self, base_url, token):
            super().__init__(base_url, token)
            self.timeouts = []

        async def request(self, method, path, *, json=None, params=None, timeout=None):
            self.timeouts.append(timeout)
            return await super().request(
                method, path, json=json, params=params, timeout=timeout
            )

    client = RecordingGatewayClient(base, "alpaka-token")
    try:
        mcp = build_server(client)
        await mcp.call_tool(
            "computeMCP_exec", {"target": "hal", "command": "true"}
        )
        assert client.timeouts == [None]
        assert seen["timeout"] == 1200.0
    finally:
        await client.close()
        await server.close()
        await gw.stop()


async def test_mcp_exec_boundary_explicit_small_timeout_success(monkeypatch):
    from compute_mcp.mcp_server import EXEC_TIMEOUT_PADDING, GatewayClient, build_server

    gw = make_gateway()

    class FakeResult:
        exit_status = 0
        stdout = b"small-timeout-ok\n"
        stderr = b""

    seen = {}

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        seen["command"] = command
        seen["timeout"] = timeout
        return FakeResult()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw, "_connection_provider", fake_provider)

    server = TestServer(gw.create_app())
    await server.start_server()
    base = str(server.make_url("/")).rstrip("/")

    class RecordingGatewayClient(GatewayClient):
        def __init__(self, base_url, token):
            super().__init__(base_url, token)
            self.timeouts = []

        async def request(self, method, path, *, json=None, params=None, timeout=None):
            self.timeouts.append(timeout)
            return await super().request(
                method, path, json=json, params=params, timeout=timeout
            )

    client = RecordingGatewayClient(base, "alpaka-token")
    try:
        mcp = build_server(client)
        result = await mcp.call_tool(
            "computeMCP_exec",
            {"target": "hal", "command": "true", "timeout": 5},
        )
        assert client.timeouts == [5.0 + EXEC_TIMEOUT_PADDING]
        assert seen == {"command": "true", "timeout": 5.0}
        assert result.is_error is False
        payload = json.loads(result.content[0].text)
        assert payload == {
            "target": "hal",
            "exit_status": 0,
            "stdout": "small-timeout-ok\n",
            "stderr": "",
        }
    finally:
        await client.close()
        await server.close()
        await gw.stop()


async def test_mcp_exec_boundary_timeout_fails_without_result_fields(monkeypatch):
    from compute_mcp.mcp_server import (
        EXEC_TIMEOUT_PADDING,
        GatewayClient,
        GatewayToolError,
        build_server,
    )
    from compute_mcp.ssh_backend import SSHError

    gw = make_gateway()
    seen = {}

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        seen["timeout"] = timeout
        raise SSHError("remote command timed out")

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw, "_connection_provider", fake_provider)

    server = TestServer(gw.create_app())
    await server.start_server()
    base = str(server.make_url("/")).rstrip("/")

    class RecordingGatewayClient(GatewayClient):
        def __init__(self, base_url, token):
            super().__init__(base_url, token)
            self.timeouts = []

        async def request(self, method, path, *, json=None, params=None, timeout=None):
            self.timeouts.append(timeout)
            return await super().request(
                method, path, json=json, params=params, timeout=timeout
            )

    client = RecordingGatewayClient(base, "alpaka-token")
    try:
        mcp = build_server(client)
        with pytest.raises(Exception) as excinfo:
            await mcp.call_tool(
                "computeMCP_exec",
                {"target": "hal", "command": "sleep 999", "timeout": 5},
            )
        assert client.timeouts == [5.0 + EXEC_TIMEOUT_PADDING]
        assert seen["timeout"] == 5.0
        text = str(excinfo.value)
        assert text.startswith("Error executing tool computeMCP_exec"), text
        assert "http_502" in text, text
        assert "remote command timed out" in text, text
        for field in ("exit_status", "stdout", "stderr"):
            assert field not in text, text
        cause = excinfo.value.__cause__
        assert isinstance(cause, GatewayToolError)
        assert cause.code == "http_502"
        assert cause.message == "remote command timed out"
    finally:
        await client.close()
        await server.close()
        await gw.stop()


async def test_exec_explicit_timeout_reaches_backend(monkeypatch):
    gw = make_gateway()

    class FakeResult:
        exit_status = 0
        stdout = b"container-host\n"
        stderr = b""

    seen = {}

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        seen["timeout"] = timeout
        return FakeResult()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw, "_connection_provider", fake_provider)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "hal", "command": "true", "timeout": 120},
        )
        assert resp.status == 200
        body = await resp.json()
        assert seen["timeout"] == 120.0
        assert set(body) == {"target", "exit_status", "stdout", "stderr"}
        assert body["stdout"] == "container-host\n"
    finally:
        await client.close()


async def test_exec_timeout_returns_502_without_partial_output(monkeypatch):
    from compute_mcp.ssh_backend import SSHError

    gw = make_gateway()
    seen = {}

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        seen["timeout"] = timeout
        raise SSHError("remote command timed out")

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw, "_connection_provider", fake_provider)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "hal", "command": "sleep 999", "timeout": 5},
        )
        assert resp.status == 502
        text = await resp.text()
        assert "remote command timed out" in text
        assert seen["timeout"] == 5.0
        for field in ("exit_status", "stdout", "stderr"):
            assert field not in text
    finally:
        await client.close()


async def test_session_isolation_between_clients(monkeypatch):
    gw = make_gateway()

    class FakeProcess:
        stdin = type("S", (), {"write": lambda self, d: None})()
        channel = type("C", (), {"change_terminal_size": lambda self, c, r: None})()
        exit_status = None

        async def wait_closed(self):
            return None

        def terminate(self):
            return None

    async def fake_provider(name):
        return gw.config.targets[name], object()

    async def fake_create(conn, cwd, columns, rows, term="xterm-256color"):
        return FakeProcess()

    monkeypatch.setattr(gw.sessions, "provider", fake_provider)
    monkeypatch.setattr(gw.backend, "create_session", fake_create)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/sessions",
            headers=auth("admin-token"),
            json={"target": "hal"},
        )
        assert resp.status == 200
        sid = (await resp.json())["session_id"]

        # Another client must not see or use it.
        resp = await client.get(f"/v1/sessions/{sid}", headers=auth("alpaka-token"))
        assert resp.status == 404
        resp = await client.post(
            f"/v1/sessions/{sid}/write",
            headers=auth("alpaka-token"),
            json={"data": "x"},
        )
        assert resp.status == 404

        # Owner can.
        resp = await client.get(f"/v1/sessions/{sid}", headers=auth("admin-token"))
        assert resp.status == 200

        # A legacy session has no job; supplying job_id is a client error, not
        # silently ignored.
        job_id = "job-" + "0" * 32
        for resp in (
            await client.post(
                f"/v1/sessions/{sid}/write",
                headers=auth("admin-token"),
                json={"data": "x", "job_id": job_id},
            ),
            await client.post(
                f"/v1/sessions/{sid}/resize",
                headers=auth("admin-token"),
                json={"columns": 80, "rows": 24, "job_id": job_id},
            ),
            await client.get(
                f"/v1/sessions/{sid}",
                headers=auth("admin-token"),
                params={"job_id": job_id},
            ),
            await client.delete(
                f"/v1/sessions/{sid}",
                headers=auth("admin-token"),
                params={"job_id": job_id},
            ),
            await client.get(
                "/v1/sessions",
                headers=auth("admin-token"),
                params={"target": "hal", "job_id": job_id},
            ),
        ):
            assert resp.status == 400, await resp.text()
            assert "'job_id' is only valid on a Slurm job target" in await resp.text()
    finally:
        await client.close()


async def test_session_read_wait_blocks_then_returns(monkeypatch):
    gw = make_gateway()

    class _NeverEndingStdout:
        async def read(self, n):
            await asyncio.sleep(3600)

    class FakeProcess:
        stdin = type("S", (), {"write": lambda self, d: None})()
        channel = type("C", (), {"change_terminal_size": lambda self, c, r: None})()
        exit_status = None
        stdout = _NeverEndingStdout()

        async def wait_closed(self):
            return None

        def terminate(self):
            return None

    async def fake_provider(name):
        return gw.config.targets[name], object()

    async def fake_create(conn, cwd, columns, rows, term="xterm-256color"):
        return FakeProcess()

    monkeypatch.setattr(gw.sessions, "provider", fake_provider)
    monkeypatch.setattr(gw.backend, "create_session", fake_create)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/sessions", headers=auth("alpaka-token"), json={"target": "hal"}
        )
        sid = (await resp.json())["session_id"]

        # simulate output arriving shortly after the waiting read starts
        async def produce():
            await asyncio.sleep(0.3)
            session = gw.sessions._sessions[sid]
            session.output_buffer.extend(b"late output\n")
            session.updated_at = time.time()

        producer = asyncio.create_task(produce())

        # non-waiting read returns immediately and empty
        resp = await client.post(
            f"/v1/sessions/{sid}/read",
            headers=auth("alpaka-token"),
            json={"max_bytes": 0, "wait": 0},
        )
        assert (await resp.json())["data"] == ""

        # waiting read blocks until the output appears
        resp = await client.post(
            f"/v1/sessions/{sid}/read",
            headers=auth("alpaka-token"),
            json={"max_bytes": 0, "wait": 2.0},
        )
        assert "late output" in (await resp.json())["data"]
        await producer

        raw = b"$ echo hi\r\n\x1b[?2004h\x1b[32mhi\x1b[0m\r\n\x1b[?2004l"
        raw_data = "$ echo hi\r\n\x1b[?2004h\x1b[32mhi\x1b[0m\r\n\x1b[?2004l"
        session = gw.sessions._sessions[sid]
        session.output_buffer.extend(raw)
        resp = await client.post(
            f"/v1/sessions/{sid}/read",
            headers=auth("alpaka-token"),
            json={"max_bytes": 0, "wait": 0},
        )
        default_body = await resp.json()
        assert set(default_body) == {
            "session_id",
            "data",
            "encoding",
            "exit_status",
            "closed",
            "buffered_bytes",
            "running",
            "command_exit_status",
            "shell_integration",
        }
        assert default_body["data"] == raw_data
        assert default_body["encoding"] == "utf-8-replace"
        assert "text" not in default_body

        session.output_buffer.extend(raw)
        resp = await client.post(
            f"/v1/sessions/{sid}/read",
            headers=auth("alpaka-token"),
            json={"clean": True},
        )
        clean_body = await resp.json()
        assert set(clean_body) == set(default_body) | {"text"}
        assert clean_body["data"] == raw_data
        assert clean_body["text"] == "$ echo hi\nhi\n"

        session.output_buffer.extend(raw)
        direct = await gw.sessions.read(sid, "alpaka", 0, clean=True)
        assert direct == clean_body

        resp = await client.post(
            f"/v1/sessions/{sid}/read",
            headers=auth("alpaka-token"),
            json={"clean": "yes"},
        )
        assert resp.status == 400
        error_body = await resp.json()
        assert error_body["code"] == "invalid_request"
        assert "clean" in error_body["message"]
    finally:
        await client.close()


async def test_session_api_reports_foreground_completion_through_http(
    monkeypatch,
):
    gw = make_gateway()
    token = "0123456789abcdef01234567"

    class _Stdout:
        def __init__(self):
            self.queue: asyncio.Queue[bytes | None] = asyncio.Queue()

        async def read(self, n):
            item = await self.queue.get()
            return b"" if item is None else item

    class _Stdin:
        def __init__(self, owner):
            self.owner = owner

        def write(self, data):
            payload = bytes(data)
            if b"\n" in payload or b"\r" in payload:
                self.owner.tasks.append(
                    asyncio.create_task(self.owner.complete())
                )

    class FakeProcess:
        def __init__(self):
            self.computemcp_shell_marker = token
            self.stdout = _Stdout()
            self.stdin = _Stdin(self)
            self.channel = type(
                "C", (), {"change_terminal_size": lambda self, c, r: None}
            )()
            self.exit_status = None
            self.delay = 0.05
            self.tasks = []
            self._closed = asyncio.Event()
            self.stdout.queue.put_nowait(
                make_marker(token, "I") + make_marker(token, "D", 0)
            )

        async def complete(self):
            self.stdout.queue.put_nowait(make_marker(token, "B"))
            await asyncio.sleep(self.delay)
            self.stdout.queue.put_nowait(make_marker(token, "D", 0))

        def terminate(self):
            self._closed.set()
            for task in self.tasks:
                task.cancel()

        async def wait_closed(self):
            await self._closed.wait()

    process = FakeProcess()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    async def fake_create(conn, cwd, columns, rows, term="xterm-256color"):
        return process

    monkeypatch.setattr(gw.sessions, "provider", fake_provider)
    monkeypatch.setattr(gw.backend, "create_session", fake_create)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/sessions", headers=auth("alpaka-token"), json={"target": "hal"}
        )
        assert resp.status == 200, await resp.text()
        sid = (await resp.json())["session_id"]

        async def session_state():
            response = await client.get(
                f"/v1/sessions/{sid}", headers=auth("alpaka-token")
            )
            assert response.status == 200, await response.text()
            return await response.json()

        for _ in range(100):
            state = await session_state()
            if state.get("shell_integration") is True:
                break
            await asyncio.sleep(0.01)
        assert state["shell_integration"] is True
        assert state["running"] is False
        assert state["command_exit_status"] is None

        # Short command with redirected output completes silently.
        resp = await client.post(
            f"/v1/sessions/{sid}/write",
            headers=auth("alpaka-token"),
            json={"data": "true >/dev/null\n"},
        )
        assert resp.status == 200, await resp.text()
        resp = await client.post(
            f"/v1/sessions/{sid}/read",
            headers=auth("alpaka-token"),
            json={"max_bytes": 0, "wait": 2.0},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["data"] == ""
        assert body["running"] is False
        assert body["command_exit_status"] == 0
        assert body["shell_integration"] is True
        assert body["closed"] is False

        # Long command with redirected output keeps running=true and wakes
        # the waiting read on completion.
        process.delay = 0.6
        resp = await client.post(
            f"/v1/sessions/{sid}/write",
            headers=auth("alpaka-token"),
            json={"data": "sleep 1 >/dev/null\n"},
        )
        assert resp.status == 200, await resp.text()
        state = await session_state()
        assert state["running"] is True
        assert state["command_exit_status"] == 0

        started = time.monotonic()
        resp = await client.post(
            f"/v1/sessions/{sid}/read",
            headers=auth("alpaka-token"),
            json={"max_bytes": 0, "wait": 3.0},
        )
        elapsed = time.monotonic() - started
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert elapsed < 2.0
        assert body["data"] == ""
        assert body["running"] is False
        assert body["command_exit_status"] == 0
        assert body["closed"] is False

        resp = await client.get(
            "/v1/sessions", headers=auth("alpaka-token")
        )
        assert resp.status == 200
        sessions = (await resp.json())["sessions"]
        assert len(sessions) == 1
        assert sessions[0]["running"] is False
        assert sessions[0]["command_exit_status"] == 0
        assert sessions[0]["shell_integration"] is True
    finally:
        await client.close()


async def test_file_chmod_endpoint(monkeypatch):
    gw = make_gateway()

    class FakeSFTP:
        def __init__(self):
            self.calls = []

        def exit(self):
            pass

        async def chmod(self, path, mode):
            self.calls.append((path, mode))

    holder = {}

    class FakeSftpCtx:
        def __init__(self, conn):
            self._sftp = FakeSFTP()
            holder["sftp"] = self._sftp

        async def __aenter__(self):
            return self._sftp

        async def __aexit__(self, *a):
            return False

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "sftp_client", lambda conn: FakeSftpCtx(conn))

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/files/chmod",
            headers=auth("alpaka-token"),
            params={"target": "hal"},
            json={"path": "/work/x.sh", "mode": "755"},
        )
        assert resp.status == 200, await resp.text()
        assert holder["sftp"].calls == [("/work/x.sh", 0o755)]

        # invalid mode rejected
        resp = await client.post(
            "/v1/files/chmod",
            headers=auth("alpaka-token"),
            params={"target": "hal"},
            json={"path": "/work/x.sh", "mode": "99z"},
        )
        assert resp.status == 502
    finally:
        await client.close()


async def test_reload_add_remove_unchanged(tmp_path):
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    from compute_mcp.config import load_config

    cfg = load_config(cfg_file)
    gw = Gateway(cfg)
    assert set(gw.runtimes) == {"hal"}

    # add gpu03, remove hal
    cfg_file.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "gpu03" = {} }
        admin = true

        [targets.gpu03]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    report = await gw.reload()
    assert report["added"] == ["gpu03"]
    assert report["removed"] == ["hal"]
    assert set(gw.runtimes) == {"gpu03"}


async def test_reload_versionless_legacy_config_rejected(tmp_path):
    from compute_mcp.config import ConfigError, load_config

    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        [clients.admin]
        token = "admin-token"
        targets = ["*"]
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    good = cfg_file.read_text().replace(
        "[clients.admin]",
        "config-version = 2\n\n[clients.admin]",
    ).replace(
        'targets = ["*"]',
        'access = { "hal" = {} }',
    )
    cfg_file.write_text(good)
    gw = Gateway(load_config(cfg_file))
    cfg_file.write_text(
        """
        [clients.admin]
        token = "admin-token"
        targets = ["*"]
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    with pytest.raises(ConfigError, match="config-version"):
        await gw.reload()
    assert "hal" in gw.config.targets


async def test_reload_unchanged_keeps_direct_cached_connection(tmp_path):
    from compute_mcp.config import load_config

    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        container_user = "agent"
        client_key = "/tmp/key-a"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg_file))
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"

    class FakeConn:
        def __init__(self):
            self.closed = False

        def is_closed(self):
            return self.closed

        def close(self):
            self.closed = True

        async def wait_closed(self):
            return None

    cached = FakeConn()
    gw.backend._connections["hal"] = (cached, "127.0.0.1:9")
    try:
        report = await gw.reload()
        assert report["changed"] == []
        assert report["unchanged"] == ["hal"]
        assert cached.closed is False
        assert gw.backend.has_connection("hal")
    finally:
        await gw.backend.close_all()


@pytest.mark.parametrize(
    "field,old,new",
    [
        ("client_key", "/tmp/key-a", "/tmp/key-b"),
        ("container_user", "agent", "builder"),
        ("user", "agent", "operator"),
        ("remote_host", "127.0.0.1", "127.0.0.2"),
    ],
)
async def test_reload_detects_direct_target_credential_account_host_edits(
    tmp_path, field, old, new
):
    from compute_mcp.config import load_config

    home = tmp_path
    cfg_file = home / "config.toml"
    base = """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        container_user = "agent"
        client_key = "/tmp/key-a"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    cfg_file.write_text(base)
    gw = Gateway(load_config(cfg_file))
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"

    class FakeConn:
        def __init__(self):
            self.closed = False

        def is_closed(self):
            return self.closed

        def close(self):
            self.closed = True

        async def wait_closed(self):
            return None

    cached = FakeConn()
    gw.backend._connections["hal"] = (cached, "127.0.0.1:9")
    edited = base
    if field in ("user", "container_user", "remote_host"):
        edited = base.replace(f'{field} = "{old}"', f'{field} = "{new}"')
    else:
        edited = base.replace(f'{field} = "{old}"', f'{field} = "{new}"')
    assert edited != base
    cfg_file.write_text(edited)
    try:
        report = await gw.reload()
        assert report["changed"] == ["hal"], report
        assert report["unchanged"] == []
        assert cached.closed is True
        assert "hal" not in gw.backend.known_targets()
        assert runtime.needs_refresh is True
        if field == "remote_host":
            assert runtime.applied_target.transport.remote_host == new
        else:
            assert getattr(runtime.applied_target, field) == new

        # The next direct dial uses the reloaded credential/account/host.
        dialed = []

        async def fake_dial(target, host, port, *args, **kwargs):
            dialed.append((target, host, port))
            return FakeConn()

        monkeypatch = pytest.MonkeyPatch()
        monkeypatch.setattr(gw.backend, "_dial", fake_dial)
        try:
            target, conn = await gw._open_container_conn("hal")
            assert dialed, "direct target did not redial after reload"
            target_arg, host_arg, port_arg = dialed[-1]
            if field == "remote_host":
                assert target_arg.transport.remote_host == new
            else:
                assert getattr(target_arg, field) == new
            expected_host = new if field == "remote_host" else "127.0.0.1"
            assert host_arg == expected_host
            assert port_arg == 9
        finally:
            monkeypatch.undo()
            await gw.backend.close_all()
            await gw.stop()
    finally:
        await gw.stop()


async def test_direct_native_exec_honors_container_user_and_client_key(
    tmp_path, monkeypatch
):
    from compute_mcp import ssh_backend
    from compute_mcp.config import load_config

    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 2222
        user = "route-user"
        container_user = "nativeuser"
        client_key = "/tmp/native-host-key"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg_file))
    gw.runtimes["hal"].state = "connected"

    class FakeConn:
        def __init__(self):
            self.closed = False

        def is_closed(self):
            return self.closed

        def close(self):
            self.closed = True

        async def wait_closed(self):
            return None

    connect_calls = []

    async def fake_connect_ssh(host, **kwargs):
        connect_calls.append((host, kwargs))
        return FakeConn()

    class FakeResult:
        exit_status = 0
        stdout = b"native-ok\n"
        stderr = b""

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        return FakeResult()

    monkeypatch.setattr(ssh_backend, "connect_ssh", fake_connect_ssh)
    monkeypatch.setattr(gw.backend, "run", fake_run)
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("admin-token"),
            json={"target": "hal", "command": "id"},
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["stdout"] == "native-ok\n"
    finally:
        await client.close()
        await gw.backend.close_all()
        await gw.stop()
    assert connect_calls
    host, kwargs = connect_calls[-1]
    assert host == "127.0.0.1"
    assert kwargs["port"] == 2222
    assert kwargs["username"] == "nativeuser"
    assert kwargs["client_keys"] == ["/tmp/native-host-key"]


async def test_reload_malformed_keeps_old_config(tmp_path):
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    from compute_mcp.config import ConfigError, load_config

    cfg = load_config(cfg_file)
    gw = Gateway(cfg)
    cfg_file.write_text("this is = = not toml")
    with pytest.raises(ConfigError):
        await gw.reload()
    assert set(gw.runtimes) == {"hal"}


def _write_token_file_reload_config(
    path, *, token_file=None, inline_token=None
) -> None:
    auth = f'\n[auth]\ntoken_file = "{token_file}"\n' if token_file is not None else ""
    token = f'token = "{inline_token}"\n' if inline_token is not None else ""
    path.write_text(
        f"""
config-version = 2
{auth}
[clients.ci]
{token}
[clients.ci.access.hal]
max-jobs = 1

[targets.hal]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 9
user = "agent"
host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
native_access = true
"""
    )


async def test_reload_rereads_auth_token_file_reference(tmp_path):
    from compute_mcp.config import load_config

    old_tokens = tmp_path / "old-tokens.toml"
    new_tokens = tmp_path / "new-tokens.toml"
    old_tokens.write_text(f'[tokens]\nci = "{hash_token("old-secret")}"\n')
    new_tokens.write_text(f'[tokens]\nci = "{hash_token("new-secret")}"\n')
    cfg_file = tmp_path / "config.toml"
    _write_token_file_reload_config(cfg_file, token_file=old_tokens)
    gw = Gateway(load_config(cfg_file))
    assert gw.config.token_file == str(old_tokens)
    assert gw.auth.authenticate_bearer("Bearer old-secret").client_id == "ci"

    _write_token_file_reload_config(cfg_file, token_file=new_tokens)
    await gw.reload()

    assert gw.config.token_file == str(new_tokens)
    assert gw.config.clients["ci"].token_sha256 == hash_token("new-secret")
    assert gw.auth.authenticate_bearer("Bearer new-secret").client_id == "ci"
    with pytest.raises(AuthError):
        gw.auth.authenticate_bearer("Bearer old-secret")


async def test_reload_allows_removing_auto_detected_token_file(tmp_path):
    from compute_mcp.config import load_config

    cfgdir = tmp_path / "gateway"
    cfgdir.mkdir()
    cfg_file = cfgdir / "config.toml"
    tokens = cfgdir / "tokens.toml"
    tokens.write_text(f'[tokens]\nci = "{hash_token("external-secret")}"\n')
    _write_token_file_reload_config(cfg_file)
    gw = Gateway(load_config(cfg_file))
    assert gw.config.token_file == str(tokens)
    assert gw.auth.authenticate_bearer("Bearer external-secret").client_id == "ci"

    _write_token_file_reload_config(cfg_file, inline_token="inline-secret")
    tokens.unlink()
    await gw.reload()

    assert gw.config.token_file is None
    assert gw.config.clients["ci"].token_sha256 == hash_token("inline-secret")
    assert gw.auth.authenticate_bearer("Bearer inline-secret").client_id == "ci"
    with pytest.raises(AuthError):
        gw.auth.authenticate_bearer("Bearer external-secret")


async def test_reload_keeps_explicit_cli_token_file_override(tmp_path):
    from compute_mcp.config import load_config
    from compute_mcp.gateway import build_production_gateway

    config_tokens = tmp_path / "config-tokens.toml"
    cli_tokens = tmp_path / "cli-tokens.toml"
    config_tokens.write_text(f'[tokens]\nci = "{hash_token("config-secret")}"\n')
    cli_tokens.write_text(f'[tokens]\nci = "{hash_token("cli-secret")}"\n')
    cfg_file = tmp_path / "config.toml"
    _write_token_file_reload_config(cfg_file, token_file=config_tokens)

    gw = build_production_gateway(
        load_config(cfg_file, token_file=str(cli_tokens)),
        token_file_override=str(cli_tokens),
        state_root=tmp_path / "state",
    )
    assert gw.config.token_file == str(cli_tokens)
    assert gw.auth.authenticate_bearer("Bearer cli-secret").client_id == "ci"

    await gw.reload()

    assert gw.config.token_file == str(cli_tokens)
    assert gw.auth.authenticate_bearer("Bearer cli-secret").client_id == "ci"
    with pytest.raises(AuthError):
        gw.auth.authenticate_bearer("Bearer config-secret")


async def test_health_no_auth_required():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/health")
        assert resp.status == 200
    finally:
        await client.close()


def test_file_helpers_base64_roundtrip():
    data = bytes(range(256))
    encoded = base64.b64encode(data).decode("ascii")
    assert base64.b64decode(encoded) == data


def make_dedicated_gateway():
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        connect_mode="dedicated",
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                admin=True,
            ),
        },
    )
    return Gateway(cfg)


async def test_dedicated_exec_opens_and_closes_connection(monkeypatch):
    gw = make_dedicated_gateway()
    opened = []
    closed = []

    class FakeResult:
        exit_status = 0
        stdout = b"ok\n"
        stderr = b""

    async def fake_open(target, host, port, prompter=None):
        opened.append(target.name)
        return object()

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        return FakeResult()

    async def fake_close(conn):
        closed.append(True)

    monkeypatch.setattr(gw.backend, "open_connection", fake_open)
    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw.backend, "close_connection", fake_close)
    monkeypatch.setattr(gw, "ensure_connected", lambda name: _noop())
    monkeypatch.setattr(gw, "_endpoint", lambda rt: ("127.0.0.1", 9))

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("admin-token"),
            json={"target": "hal", "command": "hostname"},
        )
        assert resp.status == 200
        assert opened == ["hal"], opened
        assert closed == [True], closed
    finally:
        await client.close()


async def _noop():
    return None


async def test_dedicated_session_closes_connection_on_close(monkeypatch):
    gw = make_dedicated_gateway()
    opened = []
    closed = []
    dedicated = []

    class FakeProcess:
        stdin = type("S", (), {"write": lambda self, d: None})()
        channel = type("C", (), {"change_terminal_size": lambda self, c, r: None})()
        exit_status = None

        async def wait_closed(self):
            return None

        def terminate(self):
            return None

    async def fake_dedicated_provider(name):
        opened.append(name)
        conn = object()
        dedicated.append(conn)
        return gw.config.targets[name], conn

    async def fake_close(conn):
        closed.append(conn)

    async def fake_create(conn, cwd, columns, rows, term="xterm-256color"):
        return FakeProcess()

    monkeypatch.setattr(gw.sessions, "dedicated_provider", fake_dedicated_provider)
    monkeypatch.setattr(gw.backend, "create_session", fake_create)
    monkeypatch.setattr(gw.backend, "close_connection", fake_close)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/sessions", headers=auth("admin-token"), json={"target": "hal"}
        )
        assert resp.status == 200, await resp.text()
        sid = (await resp.json())["session_id"]
        assert opened == ["hal"]

        resp = await client.get("/v1/sessions", headers=auth("admin-token"))
        sessions = (await resp.json())["sessions"]
        assert sessions[0]["connection"] == "dedicated"

        resp = await client.delete(f"/v1/sessions/{sid}", headers=auth("admin-token"))
        assert resp.status == 200
        assert closed == dedicated, (closed, dedicated)
    finally:
        await client.close()


async def test_session_close_timeout_returns_502_not_closed(monkeypatch):
    from compute_mcp import sessions as sessions_module

    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_TIMEOUT", 0.05, raising=False
    )
    monkeypatch.setattr(
        sessions_module, "SESSION_CLOSE_ABORT_TIMEOUT", 0.05, raising=False
    )
    gw = make_gateway()

    class StuckStdout:
        async def read(self, size=-1):
            await asyncio.Event().wait()

    class StuckProcess:
        stdin = type("S", (), {"write": lambda self, d: None})()
        channel = type("C", (), {"change_terminal_size": lambda self, c, r: None})()
        exit_status = None
        stdout = StuckStdout()

        def terminate(self):
            return None

        async def wait_closed(self):
            await asyncio.Event().wait()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    async def fake_create(conn, cwd, columns, rows, term="xterm-256color"):
        return StuckProcess()

    monkeypatch.setattr(gw.sessions, "provider", fake_provider)
    monkeypatch.setattr(gw.backend, "create_session", fake_create)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/sessions",
            headers=auth("alpaka-token"),
            json={"target": "hal"},
        )
        assert resp.status == 200, await resp.text()
        sid = (await resp.json())["session_id"]

        resp = await asyncio.wait_for(
            client.delete(
                f"/v1/sessions/{sid}", headers=auth("alpaka-token")
            ),
            timeout=5,
        )
        assert resp.status == 502, await resp.text()
        assert "timed out" in (await resp.text()).lower()
        assert gw.sessions.list("alpaka") == []

        resp = await client.delete(
            f"/v1/sessions/{sid}", headers=auth("alpaka-token")
        )
        assert resp.status == 404
    finally:
        await client.close()


class _UploadAttrs:
    def __init__(self, size=0, permissions=0o100644):
        self.size = size
        self.permissions = permissions
        self.uid = 1
        self.gid = 1
        self.mtime = 0


class _UploadHandle:
    def __init__(self, sftp, path, mode):
        self.sftp = sftp
        self.path = path
        self.mode = mode
        self.pos = 0
        self.data = bytearray()

    async def __aenter__(self):
        self.sftp.calls.append(("open", self.path, self.mode))
        if "a" in self.mode or "r" in self.mode:
            self.data.extend(self.sftp.files.get(self.path, b""))
        return self

    async def __aexit__(self, *exc):
        if exc[0] is None and ("w" in self.mode or "a" in self.mode):
            self.sftp.files[self.path] = bytes(self.data)
        return False

    async def write(self, data):
        self.data.extend(data)
        return len(data)

    async def read(self, size=-1):
        if size is None or size < 0:
            chunk = bytes(self.data[self.pos:])
        else:
            chunk = bytes(self.data[self.pos:self.pos + size])
        self.pos += len(chunk)
        return chunk


class _UploadSFTP:
    def __init__(self, files=None):
        self.files = dict(files or {})
        self.dirs = {"/", "/tmp", "/work"}
        self.calls = []
        self.exited = 0

    def exit(self):
        self.exited += 1

    async def stat(self, path):
        self.calls.append(("stat", path))
        if path in self.dirs:
            return _UploadAttrs(permissions=0o040755)
        if path in self.files:
            return _UploadAttrs(size=len(self.files[path]))
        raise asyncssh.SFTPNoSuchFile(path)

    def open(self, path, mode="rb"):
        parent = posixpath.dirname(path) or "/"
        if parent not in self.dirs:
            raise asyncssh.SFTPNoSuchFile(path)
        return _UploadHandle(self, path, mode)

    async def makedirs(self, path, exist_ok=False):
        self.calls.append(("makedirs", path, exist_ok))
        parts = path.split("/")
        current = ""
        for part in parts:
            if not part:
                continue
            current += "/" + part
            self.dirs.add(current)

    async def remove(self, path):
        self.calls.append(("remove", path))
        self.files.pop(path, None)

    async def rename(self, source, destination):
        self.calls.append(("rename", source, destination))
        if source not in self.files:
            raise asyncssh.SFTPNoSuchFile(source)
        self.files[destination] = self.files.pop(source)

    async def chmod(self, path, mode):
        self.calls.append(("chmod", path, mode))


class _UploadSftpContext:
    def __init__(self, sftp, holder):
        self._sftp = sftp
        self._holder = holder

    async def __aenter__(self):
        self._holder["opens"] += 1
        return self._sftp

    async def __aexit__(self, *a):
        return False


def _install_upload_sftp(gw, monkeypatch, *, files=None):
    sftp = _UploadSFTP(files=files)
    holder = {"opens": 0}

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(
        gw.backend,
        "sftp_client",
        lambda conn: _UploadSftpContext(sftp, holder),
    )
    return sftp, holder


async def test_upload_endpoint_streams_body_to_sftp(monkeypatch):
    gw = make_gateway()
    sftp, _ = _install_upload_sftp(gw, monkeypatch)

    client = await make_client(gw)
    try:
        payload = bytes(range(256)) * 32
        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/tmp/x.bin"},
            data=payload,
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["written"] == len(payload)
        assert sftp.files["/tmp/x.bin"] == payload
    finally:
        await client.close()


async def test_upload_endpoint_enforces_max_body_bytes_without_partial(monkeypatch):
    gw = make_gateway()
    limit = 64
    gw.config = dataclasses.replace(
        gw.config,
        server=dataclasses.replace(gw.config.server, max_body_bytes=limit),
    )
    sftp, holder = _install_upload_sftp(
        gw, monkeypatch, files={"/existing": b"keep-me"}
    )

    client = await make_client(gw)
    try:
        # Exact boundary passes for a known Content-Length.
        exact = b"a" * limit
        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/boundary"},
            data=exact,
        )
        assert resp.status == 200, await resp.text()
        assert sftp.files["/boundary"] == exact

        # Content-Length over the limit is rejected before opening SFTP.
        opens = holder["opens"]
        calls = list(sftp.calls)
        for path in ("/too-big", "/existing"):
            resp = await client.put(
                "/v1/files/upload",
                headers=auth("alpaka-token"),
                params={"target": "hal", "path": path},
                data=b"b" * (limit + 1),
            )
            assert resp.status == 413
            body = await resp.json()
            assert body["code"] == "request_too_large"
            assert body["message"] == "request body exceeds the permitted size"
            assert path not in sftp.files or sftp.files[path] == b"keep-me"
        assert holder["opens"] == opens
        assert sftp.calls == calls

        # Chunked/unknown length under the limit succeeds.
        async def chunks(pieces):
            for piece in pieces:
                yield piece

        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/chunked"},
            data=chunks([b"c" * 20, b"d" * 20, b"e" * 24]),
        )
        assert resp.status == 200, await resp.text()
        assert sftp.files["/chunked"] == b"c" * 20 + b"d" * 20 + b"e" * 24

        # Chunked overflow leaves existing files untouched and cleans temp.
        for append, path in ((False, "/existing"), (True, "/existing")):
            resp = await client.put(
                "/v1/files/upload",
                headers=auth("alpaka-token"),
                params={
                    "target": "hal",
                    "path": path,
                    "append": "true" if append else "false",
                },
                data=chunks([b"x" * 40, b"y" * 30]),
            )
            assert resp.status == 413, await resp.text()
            assert sftp.files["/existing"] == b"keep-me"
        assert not any(
            ".computeMCP-upload-" in path for path in sftp.files
        )

        # Nested chunked overflow creates no target and leaves no temp file.
        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={
                "target": "hal",
                "path": "/work/new/nested.bin",
                "parents": "true",
            },
            data=chunks([b"z" * 40, b"z" * 25]),
        )
        assert resp.status == 413, await resp.text()
        assert "/work/new/nested.bin" not in sftp.files
        assert not any(
            ".computeMCP-upload-" in path for path in sftp.files
        )

        # Valid nested and append uploads keep working.
        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={
                "target": "hal",
                "path": "/work/new/ok.bin",
                "parents": "true",
            },
            data=chunks([b"ok"]),
        )
        assert resp.status == 200, await resp.text()
        assert sftp.files["/work/new/ok.bin"] == b"ok"

        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={
                "target": "hal",
                "path": "/existing",
                "append": "true",
            },
            data=chunks([b"plus"]),
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["written"] == 4
        assert sftp.files["/existing"] == b"keep-meplus"
        assert not any(
            ".computeMCP-upload-" in path for path in sftp.files
        )
    finally:
        await client.close()


async def test_mcp_file_upload_surfaces_structured_request_too_large(
    monkeypatch, tmp_path
):
    from compute_mcp.mcp_server import GatewayClient, build_server

    gw = make_gateway()
    gw.config = dataclasses.replace(
        gw.config,
        server=dataclasses.replace(gw.config.server, max_body_bytes=64),
    )
    sftp, _ = _install_upload_sftp(gw, monkeypatch)
    server = TestServer(gw.create_app())
    await server.start_server()
    base = str(server.make_url("/")).rstrip("/")
    client = GatewayClient(base, "alpaka-token")
    try:
        small = tmp_path / "small.bin"
        small.write_bytes(b"s" * 64)
        with open(small, "rb") as handle:
            body = await client.upload("hal", "/mcp-small", handle, 64)
        assert body["written"] == 64
        assert sftp.files["/mcp-small"] == b"s" * 64

        big = tmp_path / "big.bin"
        big.write_bytes(b"b" * 65)
        with pytest.raises(RuntimeError) as excinfo:
            with open(big, "rb") as handle:
                await client.upload("hal", "/mcp-big", handle, 65)
        assert "413" in str(excinfo.value)
        assert "request_too_large" in str(excinfo.value)
        assert "/mcp-big" not in sftp.files

        mcp = build_server(client)
        with pytest.raises(Exception) as excinfo:
            await mcp.call_tool(
                "computeMCP_file_upload",
                {
                    "target": "hal",
                    "local_path": str(big),
                    "remote_path": "/mcp-big2",
                },
            )
        text = str(excinfo.value)
        assert "request_too_large" in text
        assert "request body exceeds the permitted size" in text
        assert "/mcp-big2" not in sftp.files
        assert not any(
            ".computeMCP-upload-" in path for path in sftp.files
        )
    finally:
        await client.close()
        await server.close()
        await gw.stop()


async def test_upload_endpoint_honors_configured_limit_above_json_cap(monkeypatch):
    gw = make_gateway()
    limit = 80_000
    gw.config = dataclasses.replace(
        gw.config,
        server=dataclasses.replace(gw.config.server, max_body_bytes=limit),
    )
    sftp, _ = _install_upload_sftp(gw, monkeypatch)

    client = await make_client(gw)
    try:
        payload = b"p" * 70_000
        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/large-ok"},
            data=payload,
        )
        assert resp.status == 200, await resp.text()
        assert sftp.files["/large-ok"] == payload

        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/large-too-big"},
            data=b"q" * (limit + 1),
        )
        assert resp.status == 413
        assert (await resp.json())["code"] == "request_too_large"
        assert "/large-too-big" not in sftp.files
    finally:
        await client.close()


async def test_file_read_client_disconnect_mid_stream_is_not_500(monkeypatch, caplog):
    """An aborted streamed download is client behaviour, not a server fault.

    aiohttp raises ClientConnectionResetError (a subclass of the stdlib
    ConnectionResetError) from ``resp.write()`` once the client transport is
    closing.  The handler must log that at DEBUG and return the already
    prepared response instead of letting the reset reach the generic 500 path.
    """
    import logging

    import aiohttp
    from aiohttp import web

    gw = make_gateway()
    payload = b"x" * (256 * 1024)

    class FakeHandle:
        def __init__(self):
            self.reads = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def read(self, size):
            self.reads += 1
            return payload if self.reads == 1 else b""

    class FakeSFTP:
        def exit(self):
            pass

        def open(self, path, mode):
            return FakeHandle()

        async def stat(self, path):
            return type(
                "A",
                (),
                {
                    "permissions": 0o100644,
                    "size": len(payload),
                    "uid": 1,
                    "gid": 1,
                    "mtime": 0,
                },
            )()

    class FakeSftpCtx:
        def __init__(self, conn):
            self._sftp = FakeSFTP()

        async def __aenter__(self):
            return self._sftp

        async def __aexit__(self, *args):
            return False

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "sftp_client", lambda conn: FakeSftpCtx(conn))

    streams = []

    class DisconnectStreamResponse(web.StreamResponse):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.write_attempted = False
            streams.append(self)

        async def write(self, data):
            self.write_attempted = True
            raise aiohttp.ClientConnectionResetError(
                "Cannot write to closing transport"
            )

    monkeypatch.setattr(
        "compute_mcp.gateway.web.StreamResponse", DisconnectStreamResponse
    )

    caplog.set_level(logging.DEBUG)
    client = await make_client(gw)
    try:
        resp = await client.get(
            "/v1/files/read",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/work/x.bin", "encoding": "stream"},
        )
        assert resp.status == 200, resp.status
        assert streams, "streamed handler did not create a StreamResponse"
        assert streams[0].write_attempted
        assert streams[0].prepared
        assert not [
            record
            for record in caplog.records
            if record.levelno >= logging.ERROR
            and "Error handling request" in record.getMessage()
        ]
        assert any(
            "client disconnected mid-stream" in record.getMessage()
            for record in caplog.records
        )
    finally:
        await client.close()


async def test_file_read_sftp_error_mid_stream_is_not_swallowed(monkeypatch, caplog):
    """A genuine remote SFTP read fault mid-stream must stay a server error.

    The client-disconnect guard in ``h_file_read`` only catches
    ConnectionResetError/BrokenPipeError.  This test drives a real asyncssh
    fault out of ``handle.read()`` after headers are already on the wire and
    pins that the guard does not mistake it for a disconnect: no DEBUG
    "client disconnected mid-stream" record, and the fault still surfaces as a
    server-side 502 completion in aiohttp's access log rather than a clean 200.
    """
    import logging

    gw = make_gateway()
    payload = b"x" * (256 * 1024)

    class FakeHandle:
        def __init__(self):
            self.reads = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def read(self, size):
            self.reads += 1
            if self.reads == 1:
                return payload
            # The fault a real remote read raises when the SFTP subsystem
            # dies: an asyncssh error, not a client transport error.
            raise asyncssh.SFTPConnectionLost("connection lost")

    class FakeSFTP:
        def exit(self):
            pass

        def open(self, path, mode):
            return FakeHandle()

        async def stat(self, path):
            return type(
                "A",
                (),
                {
                    "permissions": 0o100644,
                    "size": len(payload),
                    "uid": 1,
                    "gid": 1,
                    "mtime": 0,
                },
            )()

    class FakeSftpCtx:
        def __init__(self, conn):
            self._sftp = FakeSFTP()

        async def __aenter__(self):
            return self._sftp

        async def __aexit__(self, *args):
            return False

    async def fake_provider(name):
        return gw.config.targets[name], object()

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "sftp_client", lambda conn: FakeSftpCtx(conn))

    caplog.set_level(logging.DEBUG)
    client = await make_client(gw)
    try:
        resp = await client.get(
            "/v1/files/read",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/work/x.bin", "encoding": "stream"},
        )
        # Headers went out before the fault, so resp.status stays 200 on the
        # wire and a 502 is not observable there (the pre-prepare 502 mapping
        # is covered by test_file_read_channel_open_error_maps_to_502).  The
        # payload chunk was already written, so the client body is complete;
        # the signal that the fault was not swallowed as success is the
        # server-side completion: aiohttp maps the escaped asyncssh error to
        # 502 in its access log instead of closing the request as a clean 200.
        body = await resp.read()
        assert resp.status == 200, resp.status
        assert body == payload

        assert not any(
            "client disconnected mid-stream" in record.getMessage()
            for record in caplog.records
        ), "SFTP fault was misclassified as a client disconnect"
        assert any(
            " 502 " in record.getMessage()
            for record in caplog.records
            if record.name == "aiohttp.access"
        ), "SFTP fault was swallowed as a clean 200 completion"
    finally:
        await client.close()


def test_parse_provision_endpoint():
    from compute_mcp.tunnel import parse_provision_endpoint

    assert parse_provision_endpoint("cn123:2345\n") == ("cn123", 2345)
    assert parse_provision_endpoint("ENDPOINT 10.0.0.5:2222\n") == ("10.0.0.5", 2222)
    assert parse_provision_endpoint("job 123 running\nENDPOINT cn1:9\n") == ("cn1", 9)
    assert parse_provision_endpoint("no endpoint here\n") is None
    assert parse_provision_endpoint("host:99999\n") is None
    # the first valid line wins
    assert parse_provision_endpoint("a:1\nb:2\n") == ("a", 1)


async def test_provision_runs_command_and_overrides_endpoint(monkeypatch):
    """Provisioning now happens inside tunnel.connect; the gateway stores it."""
    gw = make_gateway()
    target = _tunnel_target(provision_command=("printf", "cmd01:2200\n"))
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    seen = {}

    async def fake_connect(target, on_route=None, factor=None, **kwargs):
        seen["kwargs"] = kwargs
        return _FakeTunnel(
            target, route="rosi5", local_port=30000,
            provisioned_endpoint=("cmd01", 2200),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    runtime = gw.runtimes["hal"]
    await gw._connect_locked(gw.config.targets["hal"], runtime)
    # No transport override: a non-None transport would make TunnelManager skip
    # provisioning (provision=False) and the provision_command would never run.
    assert "transport" not in seen["kwargs"]
    assert runtime.provisioned_endpoint == "cmd01:2200"


async def test_provision_failure_raises(monkeypatch):
    from compute_mcp.tunnel import TunnelError

    gw = make_gateway()
    target = _tunnel_target(provision_command=("printf", "no endpoint\n"))
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )

    async def fake_connect(target, on_route=None, transport=None, factor=None):
        raise TunnelError("provisioning printed no host:port endpoint")

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    runtime = gw.runtimes["hal"]
    with pytest.raises(TunnelError):
        await gw._connect_locked(gw.config.targets["hal"], runtime)
    assert runtime.state == "failed"
    assert "no host:port endpoint" in runtime.last_error


async def test_connect_uses_provisioned_transport(monkeypatch):
    gw = make_gateway()
    target = _tunnel_target(provision_command=("printf", "cn9:3210\n"))
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    seen = {}

    async def fake_connect(target, on_route=None, factor=None, **kwargs):
        seen["kwargs"] = kwargs
        return _FakeTunnel(
            target, route="rosi5", local_port=30001,
            provisioned_endpoint=("cn9", 3210),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    runtime = gw.runtimes["hal"]
    await gw._connect_locked(gw.config.targets["hal"], runtime)
    # Provisioning lives inside tunnel.connect: the gateway must NOT pass a
    # transport override, otherwise TunnelManager.connect would skip
    # provision_command (provision=False) and the static endpoint would win.
    assert "transport" not in seen["kwargs"]
    assert runtime.provisioned_endpoint == "cn9:3210"
    assert gw.public_status("hal")["provisioned_endpoint"] == "cn9:3210"


async def test_tunnel_connect_provision_flag_depends_on_override(monkeypatch):
    """TunnelManager provisions only when no transport override is supplied."""
    from compute_mcp.config import SSHConfig
    from compute_mcp.tunnel import TunnelManager

    mgr = TunnelManager(SSHConfig(internal_port_min=31700, internal_port_max=31710))
    target = _tunnel_target(provision_command=("printf", "cn:1\n"))
    flags = []

    async def fake_open_for_route(
        self, target, route, local_port, transport=None, *, factor=None,
        prompter=None, provision=True, force_route=False
    ):
        flags.append(provision)
        return _FakeTunnel(target, route=route, local_port=local_port)

    monkeypatch.setattr(TunnelManager, "open_for_route", fake_open_for_route)

    # No override: the target's provision_command must run.
    await mgr.connect(target)
    assert flags == [True]

    # Explicit override: the endpoint is already known, provisioning is skipped.
    override = dataclasses.replace(
        target.transport, remote_host="cn", remote_port=2222
    )
    await mgr.connect(target, transport=override)
    assert flags == [True, False]


async def test_connect_target_does_not_suppress_provisioning(monkeypatch):
    """connect_target must let TunnelManager run provision_command.

    Regression guard: passing ``transport=target.transport`` made
    ``TunnelManager.connect`` treat the endpoint as already discovered and call
    ``open_for_route(..., provision=False)``, so provisioning never ran.
    """
    gw = make_gateway()
    target = _tunnel_target(provision_command=("printf", "127.0.0.1:2224\n"))
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    seen = {}

    async def fake_connect(target, on_route=None, transport=None, factor=None, **kwargs):
        seen["transport"] = transport
        seen["kwargs"] = kwargs
        return _FakeTunnel(
            target, route="r", local_port=1234,
            provisioned_endpoint=("127.0.0.1", 2224), connection=None,
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    result = await gw.connect_target("hal")
    # No transport override: provisioning is not suppressed.
    assert seen["transport"] is None
    assert "transport" not in seen["kwargs"]
    assert gw.runtimes["hal"].provisioned_endpoint == "127.0.0.1:2224"
    assert result["state"] == "connected"


class _FakeTunnel:
    """Stand-in for tunnel.RouteTunnel with the attributes the gateway reads."""

    def __init__(
        self,
        target,
        route="direct",
        local_port=9,
        provisioned_endpoint=None,
        connection=None,
        alive=True,
    ):
        self.target = target
        self.route = route
        self.local_port = local_port
        self.provisioned_endpoint = provisioned_endpoint
        self.connection = connection
        self.process = None
        self._alive = alive
        self.stopped = False
        self.fenced = False
        self.drained = False
        self.waited_idle = False

    def is_alive(self):
        return self._alive

    async def fence_forward(self):
        self.fenced = True

    async def drain_forwarded_channels(self, timeout=5.0, *, close=True):
        self.drained = True

    async def wait_forward_idle(self, timeout=2.0):
        self.waited_idle = True

    async def stop(self):
        self.stopped = True
        self._alive = False


async def test_interactive_prompter_prompts_when_console_active(monkeypatch):
    gw = make_gateway()
    gw._interactive = True
    prompts = []

    async def fake_prompt_line(prompt, echo):
        prompts.append((prompt, echo))
        return "otp-123"

    monkeypatch.setattr(gw, "_prompt_line", fake_prompt_line)
    result = await gw._prompter("hal", "Password: ", False)
    assert result == "otp-123"
    assert prompts == [("[hal] Password: ", False)]


async def test_prompter_caps_attempts(monkeypatch):
    gw = make_gateway()
    gw._interactive = True
    prompts = []

    async def fake_prompt_line(prompt, echo):
        prompts.append(prompt)
        return "bad"

    monkeypatch.setattr(gw, "_prompt_line", fake_prompt_line)
    prompter = gw._make_prompter("hal")
    results = [await prompter("Password: ", False) for _ in range(5)]
    assert results[:3] == ["bad", "bad", "bad"]
    assert results[3:] == [None, None]
    assert len(prompts) == 3


async def test_interactive_prompter_returns_none_when_headless(monkeypatch):
    gw = make_gateway()
    gw._interactive = False

    async def fail_line(prompt, echo):
        raise AssertionError("must not prompt when headless")

    monkeypatch.setattr(gw, "_prompt_line", fail_line)
    assert await gw._prompter("hal", "Password: ", False) is None


async def test_headless_interactive_target_raises_clear_error(monkeypatch):
    from compute_mcp.gateway import InteractiveAuthRequired
    from compute_mcp.ssh_backend import SSHError

    gw = make_gateway()
    gw._interactive = False
    # mark the target as requiring interactive auth
    target = gw.config.targets["hal"]
    import dataclasses

    gw.config = dataclasses.replace(
        gw.config,
        targets={
            **gw.config.targets,
            "hal": dataclasses.replace(target, interactive_auth=True),
        },
    )

    async def boom(target, host, port, prompter=None):
        raise SSHError("Permission denied")

    async def no_connect(name):
        return object()

    monkeypatch.setattr(gw.backend, "connection", boom)
    monkeypatch.setattr(gw, "ensure_connected", no_connect)
    monkeypatch.setattr(gw, "_endpoint", lambda rt: ("127.0.0.1", 9))
    # A dial failure while a factor is still outstanding stays a 2FA error.
    gw.runtimes["hal"].awaiting_factor = True

    with pytest.raises(InteractiveAuthRequired):
        await gw._open_container_conn("hal")


async def test_connected_target_with_stale_factor_surfaces_real_dial_error(monkeypatch):
    """A stale awaiting_factor on a live target must not mask a real dial error.

    The invariant after a successful connect is ``state == "connected"`` and
    ``awaiting_factor is False`` together.  If a stale flag remains (e.g. from a
    failed interactive attempt), a container-dial ``SSHError`` must surface as-is
    rather than being mapped to the 2FA 503.
    """
    from compute_mcp.ssh_backend import SSHError

    gw, target = _interactive_gateway()
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.tunnel = _FakeTunnel(target, route="hal", local_port=2222, alive=True)
    # Simulate the stale window: connected + live tunnel, flag still set.
    runtime.awaiting_factor = True

    async def fake_ensure(name):
        return runtime

    async def boom(target, host, port):
        raise SSHError("container dial refused")

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", lambda rt: ("127.0.0.1", 2222))
    monkeypatch.setattr(gw.backend, "connection", boom)

    with pytest.raises(SSHError, match="container dial refused"):
        await gw._open_container_conn("hal")


async def test_genuinely_awaiting_factor_still_yields_2fa_503(monkeypatch):
    """A factor that is genuinely outstanding (target not connected) stays a 503."""
    from compute_mcp.gateway import InteractiveAuthRequired
    from compute_mcp.ssh_backend import SSHError

    gw, target = _interactive_gateway()
    runtime = gw.runtimes["hal"]
    runtime.state = "disconnected"
    runtime.awaiting_factor = True

    async def fake_ensure(name):
        return runtime

    async def boom(target, host, port):
        raise SSHError("container dial refused")

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", lambda rt: ("127.0.0.1", 2222))
    monkeypatch.setattr(gw.backend, "connection", boom)

    with pytest.raises(InteractiveAuthRequired):
        await gw._open_container_conn("hal")
    """An interactive target dials the route with the supplied factor."""
    import dataclasses

    gw = make_gateway()
    target = gw.config.targets["hal"]
    gw.config = dataclasses.replace(
        gw.config,
        targets={
            **gw.config.targets,
            "hal": dataclasses.replace(target, interactive_auth=True),
        },
    )
    seen = {}

    async def fake_connect(target, on_route=None, transport=None, factor=None):
        seen["factor"] = factor
        return _FakeTunnel(target, route="hal", local_port=31000)

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    result = await gw.connect_target("hal", factor="SECRET")
    assert seen["factor"] == "SECRET"
    assert result["state"] == "connected"
    assert "warning" not in result
    # the factor must never be exposed in the public status
    assert "SECRET" not in json.dumps(result)


async def test_interactive_target_without_factor_warns_and_skips(monkeypatch):
    import dataclasses

    gw = make_gateway()
    target = gw.config.targets["hal"]
    gw.config = dataclasses.replace(
        gw.config,
        targets={
            **gw.config.targets,
            "hal": dataclasses.replace(target, interactive_auth=True),
        },
    )
    called = []

    async def fake_connect(target, on_route=None, transport=None, factor=None):
        called.append(factor)
        return _FakeTunnel(target)

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    result = await gw.connect_target("hal", factor=None)
    assert called == []  # never dialled without a factor
    assert result["state"] == "disconnected"
    assert "warning" in result
    assert "interactive authentication" in result["warning"]


async def test_sharing_exposed_in_target_status_and_discovery(monkeypatch):
    import dataclasses

    gw = make_gateway()
    hal = gw.config.targets["hal"]
    gw.config = dataclasses.replace(
        gw.config,
        targets={**gw.config.targets, "hal": dataclasses.replace(hal, sharing="exclusive")},
    )
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets/hal", headers=auth("alpaka-token"))
        assert (await resp.json())["sharing"] == "exclusive"

        resp = await client.get("/v1/targets", headers=auth("admin-token"))
        body = await resp.json()
        by_name = {t["name"]: t for t in body["targets"]}
        assert by_name["hal"]["sharing"] == "exclusive"
        assert by_name["gpu03"]["sharing"] == "unknown"
    finally:
        await client.close()


def test_public_status_node_info_empty_for_runtime_without_target():
    gw = make_gateway()
    gw.runtimes["orphan"] = TargetRuntime(name="orphan")
    assert "orphan" not in gw.config.targets
    assert gw.public_status("orphan")["node_info"] == []


async def test_node_info_exposed_in_target_status_and_discovery(monkeypatch):
    import dataclasses

    gw = make_gateway()
    hal = gw.config.targets["hal"]
    gw.config = dataclasses.replace(
        gw.config,
        targets={
            **gw.config.targets,
            "hal": dataclasses.replace(hal, node_info=("GPU nvidia", "x86 CPU")),
        },
    )
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets/hal", headers=auth("alpaka-token"))
        assert (await resp.json())["node_info"] == ["GPU nvidia", "x86 CPU"]

        resp = await client.get("/v1/targets", headers=auth("admin-token"))
        body = await resp.json()
        by_name = {t["name"]: t for t in body["targets"]}
        assert by_name["hal"]["node_info"] == ["GPU nvidia", "x86 CPU"]
        assert by_name["gpu03"]["node_info"] == []
        assert "node_info" in by_name["gpu03"]
    finally:
        await client.close()


def test_public_status_agent_empty_for_runtime_without_target():
    gw = make_gateway()
    gw.runtimes["orphan"] = TargetRuntime(name="orphan")
    assert "orphan" not in gw.config.targets
    assert gw.public_status("orphan")["agent"] == []


async def test_agent_exposed_in_target_status_and_discovery(monkeypatch):
    import dataclasses

    gw = make_gateway()
    hal = gw.config.targets["hal"]
    gw.config = dataclasses.replace(
        gw.config,
        targets={
            **gw.config.targets,
            "hal": dataclasses.replace(
                hal, agent=(("opencode", "GWen 3.5"), ("codex", "Sole"))
            ),
        },
    )
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets/hal", headers=auth("alpaka-token"))
        assert (await resp.json())["agent"] == [
            {"agent": "opencode", "model": "GWen 3.5"},
            {"agent": "codex", "model": "Sole"},
        ]

        resp = await client.get("/v1/targets", headers=auth("admin-token"))
        body = await resp.json()
        assert isinstance(body["targets"], list)
        by_name = {t["name"]: t for t in body["targets"]}
        assert by_name["hal"]["agent"] == [
            {"agent": "opencode", "model": "GWen 3.5"},
            {"agent": "codex", "model": "Sole"},
        ]
        assert by_name["gpu03"]["agent"] == []
        assert "agent" in by_name["gpu03"]
    finally:
        await client.close()


async def test_clients_endpoint_admin_only_and_lists_acl(monkeypatch):
    gw = make_gateway()
    client = await make_client(gw)
    try:
        # non-admin denied
        resp = await client.get("/v1/clients", headers=auth("alpaka-token"))
        assert resp.status == 403

        resp = await client.get("/v1/clients", headers=auth("admin-token"))
        assert resp.status == 200
        body = await resp.json()
        by_name = {c["name"]: c for c in body["clients"]}
        assert set(by_name) == {"alpaka", "admin"}
        assert by_name["alpaka"]["label"] == "alpaka project"
        assert by_name["alpaka"]["targets"] == ["hal"]
        assert by_name["alpaka"]["allow_all"] is False
        assert by_name["admin"]["allow_all"] is True
        assert by_name["admin"]["targets"] == ["gpu03", "hal"]
        assert by_name["alpaka"]["token_fingerprint"].startswith("sha256:")
        assert "alpaka-token" not in json.dumps(body)

        resp = await client.get("/v1/clients/alpaka", headers=auth("admin-token"))
        assert resp.status == 200
        assert (await resp.json())["name"] == "alpaka"

        resp = await client.get("/v1/clients/nope", headers=auth("admin-token"))
        assert resp.status == 404
    finally:
        await client.close()


async def test_admin_without_explicit_access_gets_full_policy():
    raw = {
        "config-version": 2,
        "clients": {
            "admin": {"token": "admin-token", "admin": True, "access": {}},
        },
        "targets": {
            "hal": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 9,
                "user": "agent",
                "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
                "native_access": True,
            }
        },
    }
    gw = Gateway(parse_config(raw))
    client = await make_client(gw)
    try:
        # Admin authorization still works for admin-only routes.
        resp = await client.get("/v1/clients", headers=auth("admin-token"))
        assert resp.status == 200
        # Admin identity grants target-level access to all configured targets.
        resp = await client.get("/v1/targets", headers=auth("admin-token"))
        assert resp.status == 200
        assert [t["name"] for t in (await resp.json())["targets"]] == ["hal"]
        resp = await client.get("/v1/targets/hal", headers=auth("admin-token"))
        assert resp.status == 200, await resp.text()
        resp = await client.get("/v1/targets/unknown", headers=auth("admin-token"))
        assert resp.status == 404
        principal = gw.auth.authenticate_bearer("Bearer admin-token")
        assert principal.is_admin is True
        assert gw._client_may_access_target(principal, "hal") is True
        # Admin bypasses client private-job slots; this non-Slurm target has
        # no queue grants, and client resource ceilings are cleared.
        assert principal.job_limit("hal") == 2147483647
        assert set(principal.slurm_policy.access) == {"hal"}
        assert principal.slurm_policy.access["hal"].queues == {}
        assert dict(principal.slurm_policy.resource_limits) == {}
        assert gw.config.clients["admin"].may_access("hal") is True
        assert gw.config.clients["admin"].job_limit("hal") == 2147483647
    finally:
        await client.close()


async def test_admin_sees_all_sessions_but_client_only_own(monkeypatch):
    gw = make_gateway()

    class FakeProcess:
        stdin = type("S", (), {"write": lambda self, d: None})()
        channel = type("C", (), {"change_terminal_size": lambda self, c, r: None})()
        exit_status = None

        async def wait_closed(self):
            return None

        def terminate(self):
            return None

    async def fake_provider(name):
        return gw.config.targets[name], object()

    async def fake_create(conn, cwd, columns, rows, term="xterm-256color"):
        return FakeProcess()

    monkeypatch.setattr(gw.sessions, "provider", fake_provider)
    monkeypatch.setattr(gw.backend, "create_session", fake_create)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/sessions", headers=auth("alpaka-token"), json={"target": "hal"}
        )
        sid = (await resp.json())["session_id"]

        # owner sees one
        resp = await client.get("/v1/sessions", headers=auth("alpaka-token"))
        assert len((await resp.json())["sessions"]) == 1

        # non-admin cannot ask for the all view
        resp = await client.get("/v1/sessions?all=true", headers=auth("alpaka-token"))
        assert resp.status == 403

        # admin sees it and the owner field
        resp = await client.get("/v1/sessions?all=true", headers=auth("admin-token"))
        sessions = (await resp.json())["sessions"]
        assert len(sessions) == 1
        assert sessions[0]["client"] == "alpaka"

        # admin can fetch and close another client's session
        resp = await client.get(f"/v1/sessions/{sid}", headers=auth("admin-token"))
        assert resp.status == 200
        assert (await resp.json())["client"] == "alpaka"

        resp = await client.get(f"/v1/clients/alpaka/sessions", headers=auth("admin-token"))
        assert len((await resp.json())["sessions"]) == 1

        resp = await client.delete(f"/v1/sessions/{sid}", headers=auth("admin-token"))
        assert resp.status == 200

        resp = await client.delete(
            "/v1/clients/alpaka/sessions", headers=auth("admin-token")
        )
        assert (await resp.json())["closed"] == 0
    finally:
        await client.close()


async def test_clients_kill_closes_sessions(monkeypatch):
    gw = make_gateway()

    class FakeProcess:
        stdin = type("S", (), {"write": lambda self, d: None})()
        channel = type("C", (), {"change_terminal_size": lambda self, c, r: None})()
        exit_status = None

        async def wait_closed(self):
            return None

        def terminate(self):
            return None

    async def fake_provider(name):
        return gw.config.targets[name], object()

    async def fake_create(conn, cwd, columns, rows, term="xterm-256color"):
        return FakeProcess()

    monkeypatch.setattr(gw.sessions, "provider", fake_provider)
    monkeypatch.setattr(gw.backend, "create_session", fake_create)

    client = await make_client(gw)
    try:
        for _ in range(2):
            await client.post(
                "/v1/sessions", headers=auth("alpaka-token"), json={"target": "hal"}
            )
        resp = await client.delete(
            "/v1/clients/alpaka/sessions", headers=auth("admin-token")
        )
        assert (await resp.json())["closed"] == 2
        resp = await client.get("/v1/clients/alpaka", headers=auth("admin-token"))
        assert (await resp.json())["session_count"] == 0
    finally:
        await client.close()


async def test_reload_endpoint_admin_only(tmp_path):
    from compute_mcp.config import load_config

    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg_file))
    client = await make_client(gw)
    try:
        resp = await client.post("/v1/reload", headers=auth("admin-token"))
        assert resp.status == 200
        assert (await resp.json())["reloaded"] is True
    finally:
        await client.close()


async def test_console_clients_and_actions(monkeypatch):
    gw = make_gateway()
    import io
    import contextlib

    # console listing
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command("clients")
    out = buf.getvalue()
    assert "alpaka" in out and "admin" in out and "alpaka project" in out

    # client-refresh only touches allowed targets of that client
    calls = []

    async def fake_refresh(target):
        calls.append(target)
        return {"state": "connected", "active_route": target}

    monkeypatch.setattr(gw, "refresh_target", fake_refresh)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command("client-refresh alpaka")
    assert calls == ["hal"], calls


async def test_console_enrollments_and_approve_print_explicit_command():
    import contextlib
    import io
    import shlex

    raw = {
        "config-version": 2,
        "server": {"allow_enrollment": True},
        "clients": {
            "admin": {"token": "admin-token", "admin": True, "access": {"hal": {}}},
        },
        "targets": {
            "hal": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 9,
                "user": "agent",
                "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
                "native_access": True,
            }
        },
    }
    gw = Gateway(parse_config(raw))
    pending, _ = gw.enrollments.create("newci", ("hal",), None, "127.0.0.1")
    empty, _ = gw.enrollments.create("wildci", ("*",), None, "127.0.0.1")

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command("enrollments")
    out = buf.getvalue()
    assert "REQUEST" in out and "STATUS" in out
    assert pending.request_id in out
    commands = [
        line[len("approve: "):]
        for line in out.splitlines()
        if line.startswith("approve: ")
    ]
    parsed = {tuple(shlex.split(command)) for command in commands}
    assert (
        "computeMCP-gatewayctl",
        "approve",
        pending.request_id,
        "--access-target",
        "hal",
    ) in parsed
    assert (
        "computeMCP-gatewayctl",
        "approve",
        pending.request_id,
        "--access-target",
        "hal=max-jobs=1",
    ) in parsed
    assert (
        "computeMCP-gatewayctl",
        "approve",
        empty.request_id,
        "--access-target",
        "<target>",
    ) in parsed
    assert (
        "computeMCP-gatewayctl",
        "approve",
        empty.request_id,
        "--access-target",
        "<target>=max-jobs=1",
    ) in parsed

    def _parse_console_approve(
        output: str,
    ) -> tuple[list[str], list[str], str]:
        lines = [line for line in output.strip().splitlines() if line.strip()]
        line = lines[0]
        prefix = "approval requires an access tree; run "
        suffix = " (the console does not grant access itself)"
        assert line.startswith(prefix), line
        assert line.endswith(suffix), line
        second_prefix = "  or with explicit default limits: "
        assert len(lines) == 2 and lines[1].startswith(second_prefix), lines
        return (
            shlex.split(line[len(prefix): -len(suffix)]),
            shlex.split(lines[1][len(second_prefix):]),
            line,
        )

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command(f"approve {pending.request_id}")
    out = buf.getvalue()
    tokens, explicit, line = _parse_console_approve(out)
    assert tokens == [
        "computeMCP-gatewayctl",
        "approve",
        pending.request_id,
        "--access-target",
        "hal",
    ]
    assert explicit == [
        "computeMCP-gatewayctl",
        "approve",
        pending.request_id,
        "--access-target",
        "hal=max-jobs=1",
    ]
    assert "does not grant access" in line
    assert pending.status == "pending"

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command("approve")
    out = buf.getvalue()
    tokens, explicit, _ = _parse_console_approve(out)
    assert tokens == [
        "computeMCP-gatewayctl",
        "approve",
        "<request-id>",
        "--access-target",
        "<target>",
    ]
    assert explicit == [
        "computeMCP-gatewayctl",
        "approve",
        "<request-id>",
        "--access-target",
        "<target>=max-jobs=1",
    ]

    # A request id with a shell quote still roundtrips via shlex.
    quoted_id = "req'x"
    gw.enrollments._requests[quoted_id] = gw.enrollments._requests.pop(
        pending.request_id
    )
    pending.request_id = quoted_id
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command(f"approve {quoted_id}")
    tokens, explicit, _ = _parse_console_approve(buf.getvalue())
    assert tokens == [
        "computeMCP-gatewayctl",
        "approve",
        quoted_id,
        "--access-target",
        "hal",
    ]
    assert explicit == [
        "computeMCP-gatewayctl",
        "approve",
        quoted_id,
        "--access-target",
        "hal=max-jobs=1",
    ]


async def test_console_target_commands_without_argument_print_usage():
    """Bare connect/refresh/reconnect/stop/client must not raise IndexError."""
    import io
    import contextlib

    gw = make_gateway()
    for cmd in ("connect", "refresh", "reconnect", "stop", "client"):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            keep_going = await gw._console_command(cmd)
        out = buf.getvalue()
        assert keep_going is True
        assert out.startswith(f"usage: {cmd} <"), (cmd, out)


async def test_generate_tokens_writes_hashes_and_authenticates(tmp_path):
    from compute_mcp.auth import hash_token
    from compute_mcp.gateway import generate_tokens
    import io
    import contextlib as _ctx

    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        config-version = 2
        [clients.alpaka]
        access = { "hal" = {} }

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    out = tmp_path / "tokens.toml"
    buf = io.StringIO()
    with _ctx.redirect_stdout(buf):
        rc = generate_tokens(str(cfg_file), str(out), None)
    assert rc == 0
    text = out.read_text()
    assert "sha256:" in text and "alpaka" in text
    # extract plaintext token from printed output and check it hashes to stored
    import re

    match = re.search(r"alpaka:\s+(\S+)", buf.getvalue())
    assert match
    assert hash_token(match.group(1)) in text
    # token file mode must be restrictive
    assert (out.stat().st_mode & 0o077) == 0


async def test_generate_tokens_preserves_existing_file_mode(tmp_path):
    from compute_mcp.gateway import generate_tokens
    import contextlib as _ctx
    import io
    import stat

    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        """
        config-version = 2
        [clients.alpaka]
        access = { "hal" = {} }

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    out = tmp_path / "tokens.toml"
    out.write_text("[tokens]\n")
    out.chmod(0o640)
    with _ctx.redirect_stdout(io.StringIO()):
        assert generate_tokens(str(cfg_file), str(out), None) == 0
    assert stat.S_IMODE(out.stat().st_mode) == 0o640
    assert "alpaka" in out.read_text()


async def test_generate_tokens_validates_v2_includes_and_rejects_legacy(tmp_path):
    from compute_mcp.config import load_config
    from compute_mcp.gateway import generate_tokens
    import contextlib
    import io

    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir()
    (cfg_dir / "clients.toml").write_text(
        """
[clients.alpha]
access = { "hal" = {} }

[clients.beta]
access = { "hal" = {} }
"""
    )
    (cfg_dir / "targets.toml").write_text(
        """
[targets.hal]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 9
user = "agent"
host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
native_access = true
"""
    )
    entry = cfg_dir / "config.toml"
    entry.write_text(
        """
include = ["clients.toml", "targets.toml"]
config-version = 2

[clients.admin]
access = { "hal" = {} }
admin = true
"""
    )
    out = tmp_path / "tokens.toml"
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        assert generate_tokens(str(entry), str(out), None) == 0
    text = out.read_text()
    for client_id in ("admin", "alpha", "beta"):
        assert f'"{client_id}" = "sha256:' in text
        assert f"{client_id}:" in buf.getvalue()
    assert (out.stat().st_mode & 0o077) == 0

    # Versionless and explicit v1 files are rejected before any output is
    # written, even though a raw tomllib scan would see their clients.
    for name, header in (("versionless", ""), ("v1", "config-version = 1\n")):
        legacy = tmp_path / f"{name}.toml"
        legacy.write_text(
            header
            + """
[clients.old]
token = "old-token"
targets = ["hal"]
admin = true

[targets.hal]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 9
user = "agent"
host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
native_access = true
"""
        )
        bad_out = tmp_path / f"{name}-tokens.toml"
        with pytest.raises(ConfigError, match="config-version"):
            generate_tokens(str(legacy), str(bad_out), None)
        assert not bad_out.exists()


async def test_generate_tokens_skips_clients_with_inline_credentials(tmp_path):
    from compute_mcp.auth import hash_token
    from compute_mcp.gateway import generate_tokens
    import contextlib as _ctx
    import io
    import re

    inline_hash = hash_token("inline-hash-secret")
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text(
        f"""
        config-version = 2
        [clients.admin]
        token_hash = "{inline_hash}"
        access = {{ "hal" = {{}} }}
        admin = true

        [clients.bot]
        token = "inline-plain-secret"
        access = {{ "hal" = {{}} }}

        [clients.ci]
        access = {{ "hal" = {{}} }}

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    out = tmp_path / "tokens.toml"
    buf = io.StringIO()
    with _ctx.redirect_stdout(buf):
        rc = generate_tokens(str(cfg_file), str(out), None)
    assert rc == 0
    text = out.read_text()
    # Only the client relying on the tokens file gets an entry and token.
    assert '"ci" = "sha256:' in text
    assert '"admin"' not in text
    assert '"bot"' not in text
    printed = buf.getvalue()
    assert re.search(r"ci:\s+\S+", printed)
    assert "admin:" not in printed
    assert "bot:" not in printed
    assert "Skipped 2 client(s)" in printed
    assert "admin" in printed and "bot" in printed

    # Inline credentials still authenticate; generated entry does not shadow.
    from compute_mcp.config import load_config

    cfg = load_config(str(cfg_file), token_file=str(out))
    assert cfg.clients["admin"].token_sha256 == inline_hash
    assert cfg.clients["bot"].token_sha256 == hash_token("inline-plain-secret")
    assert cfg.clients["ci"].token_sha256 in text

    # A config where every client is inline produces nothing, not bogus tokens.
    all_inline = tmp_path / "all-inline.toml"
    all_inline.write_text(
        f"""
        config-version = 2
        [clients.admin]
        token_hash = "{inline_hash}"
        access = {{ "hal" = {{}} }}
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    bad_out = tmp_path / "should-not-exist.toml"
    with pytest.raises(ConfigError, match="inline token/token_hash"):
        generate_tokens(str(all_inline), str(bad_out), None)
    assert not bad_out.exists()


async def test_upload_requires_target_acl(monkeypatch):
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.put(
            "/v1/files/upload",
            headers=auth("alpaka-token"),
            params={"target": "gpu03", "path": "/tmp/x"},
            data=b"data",
        )
        assert resp.status == 403
    finally:
        await client.close()


async def _enroll_flow(tmp_path, monkeypatch):
    """Build a gateway backed by real files so enrollment can persist."""
    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway

    cfg = tmp_path / "config.toml"
    cfg.write_text(
        """
        config-version = 2
        [server]
        allow_enrollment = true

        [clients.ci]
        token = "ci-secret"
        access = { "hal" = {} }

        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg))
    return gw, cfg


async def test_enroll_request_approve_delivers_token(tmp_path, monkeypatch):
    gw, cfg = await _enroll_flow(tmp_path, monkeypatch)
    client = await make_client(gw)
    try:
        # Unauthenticated request to enroll.
        resp = await client.post(
            "/v1/enroll",
            json={"client_id": "picongpu-bot-dev2", "targets": ["hal"], "label": "PIC"},
        )
        assert resp.status == 200, await resp.text()
        created = await resp.json()
        rid, secret = created["request_id"], created["poll_secret"]

        # Pending until approved.
        resp = await client.get(f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": secret})
        assert (await resp.json())["status"] == "pending"

        # Admin can see it and approve it.
        resp = await client.get("/v1/enroll-requests", headers=auth("admin-token"))
        assert [r["client_id"] for r in (await resp.json())["pending"]] == [
            "picongpu-bot-dev2"
        ]
        resp = await client.post(
            f"/v1/enroll-requests/{rid}/approve",
            headers=auth("admin-token"),
            json={"access": {"hal": {}}},
        )
        assert resp.status == 200, await resp.text()

        # The requester now receives the token exactly once.
        resp = await client.get(f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": secret})
        body = await resp.json()
        assert body["status"] == "approved" and body["token"]
        token = body["token"]

        # And the delivered token authenticates against the live gateway.
        resp = await client.get("/v1/targets", headers=auth(token))
        assert resp.status == 200
        names = [t["name"] for t in (await resp.json())["targets"]]
        assert names == ["hal"]

        # Second poll: token already consumed.
        resp = await client.get(f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": secret})
        assert (await resp.json())["status"] == "consumed"

        # Config file gained the client, comment-free but parseable.
        assert "[clients.picongpu-bot-dev2]" in cfg.read_text()
    finally:
        await client.close()


async def test_enroll_poll_requires_secret(tmp_path, monkeypatch):
    gw, _ = await _enroll_flow(tmp_path, monkeypatch)
    client = await make_client(gw)
    try:
        resp = await client.post("/v1/enroll", json={"client_id": "x", "targets": []})
        rid = (await resp.json())["request_id"]
        resp = await client.get(f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": "nope"})
        assert resp.status == 404
    finally:
        await client.close()


async def test_enroll_rejects_existing_client_and_unknown_target(tmp_path, monkeypatch):
    gw, _ = await _enroll_flow(tmp_path, monkeypatch)
    client = await make_client(gw)
    try:
        resp = await client.post("/v1/enroll", json={"client_id": "ci", "targets": []})
        assert resp.status == 409
        resp = await client.post(
            "/v1/enroll", json={"client_id": "newci", "targets": ["nope"]}
        )
        assert resp.status == 400
        body = await resp.text()
        assert body.strip() == "unknown target"
        assert "hal" not in body
        # A mixed known/unknown list returns the same uniform error without
        # naming the configured targets or the requested selector.
        mixed = await client.post(
            "/v1/enroll",
            json={"client_id": "newci2", "targets": ["hal", "nope"]},
        )
        assert mixed.status == 400
        assert (await mixed.text()).strip() == "unknown target"
    finally:
        await client.close()


async def test_enroll_approve_include_based_config_succeeds(tmp_path, monkeypatch):
    """Targets living in an included file must approve through /enroll."""
    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway

    cfg = tmp_path / "config.toml"
    included = tmp_path / "systems" / "hal.toml"
    included.parent.mkdir(parents=True, exist_ok=True)
    included.write_text(
        """
        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    cfg.write_text(
        """
        config-version = 2
        include = ["systems/hal.toml"]

        [server]
        allow_enrollment = true

        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true
        """
    )
    gw = Gateway(load_config(cfg))
    before_included = included.read_text()
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/enroll", json={"client_id": "newci", "targets": ["hal"]}
        )
        assert resp.status == 200, await resp.text()
        rid = (await resp.json())["request_id"]
        resp = await client.post(
            f"/v1/enroll-requests/{rid}/approve",
            headers=auth("admin-token"),
            json={"access": {"hal": {}}},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["client_id"] == "newci"
        assert body["targets"] == ["hal"]
        assert "[clients.newci]" in cfg.read_text()
        # Only the entry file was written to; the include file is untouched.
        assert included.read_text() == before_included
        loaded = load_config(cfg)
        assert loaded.clients["newci"].may_access("hal")
    finally:
        await client.close()


async def test_enroll_approve_unknown_request_id_returns_404(tmp_path, monkeypatch):
    """A stale/unknown id must yield 404, not a 500 from the middleware."""
    gw, _ = await _enroll_flow(tmp_path, monkeypatch)
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/enroll-requests/00000000000/approve",
            headers=auth("admin-token"),
            json={"access": {}},
        )
        assert resp.status == 404
        assert resp.status != 500
        assert "unknown enrollment request" in await resp.text()
    finally:
        await client.close()


async def test_enroll_disabled_returns_403(tmp_path):
    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway

    cfg = tmp_path / "config.toml"
    cfg.write_text(
        """
        config-version = 2
        [server]
        allow_enrollment = false

        [clients.ci]
        token = "ci-secret"
        access = { "hal" = {} }

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg))
    client = await make_client(gw)
    try:
        resp = await client.post("/v1/enroll", json={"client_id": "x", "targets": []})
        assert resp.status == 403
    finally:
        await client.close()


def _colliding_gateway():
    """Two clients share a token: a limited one and an admin one."""
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "limited": ClientConfig(
                client_id="limited",
                token_sha256=hash_token("shared-token"),
                targets=("hal",),
            ),
            "extra": ClientConfig(
                client_id="extra",
                token_sha256=hash_token("shared-token"),
                allow_all=True,
                admin=True,
            ),
        },
    )
    return Gateway(cfg)


async def test_second_client_with_duplicate_token_cannot_overreach():
    gw = _colliding_gateway()
    client = await make_client(gw)
    try:
        # The colliding token must not authenticate at all: no union/upgrade.
        resp = await client.get("/v1/targets", headers=auth("shared-token"))
        assert resp.status == 401
    finally:
        await client.close()


async def test_admin_acl_not_widened_by_token_collision():
    gw = _colliding_gateway()
    client = await make_client(gw)
    try:
        # A request that the admin ACL would allow still fails closed.
        resp = await client.get("/v1/clients", headers=auth("shared-token"))
        assert resp.status == 401
    finally:
        await client.close()


async def test_enroll_disabled_by_default_returns_403():
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                admin=True,
            ),
        },
    )
    gw = Gateway(cfg)
    client = await make_client(gw)
    try:
        resp = await client.post("/v1/enroll", json={"client_id": "x", "targets": []})
        assert resp.status == 403
    finally:
        await client.close()


async def test_enroll_deny_is_reported(tmp_path, monkeypatch):
    gw, _ = await _enroll_flow(tmp_path, monkeypatch)
    client = await make_client(gw)
    try:
        resp = await client.post("/v1/enroll", json={"client_id": "x", "targets": []})
        created = await resp.json()
        rid, secret = created["request_id"], created["poll_secret"]
        await client.post(f"/v1/enroll-requests/{rid}/deny", headers=auth("admin-token"))
        resp = await client.get(f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": secret})
        assert (await resp.json())["status"] == "denied"
    finally:
        await client.close()


async def test_approve_rolls_back_token_when_config_append_fails(tmp_path, monkeypatch):
    """A failed config append must not leave an orphan token hash behind."""
    from compute_mcp.config import load_config, load_tokens
    from compute_mcp.gateway import Gateway
    import compute_mcp.gateway as gwmod

    cfg = tmp_path / "config.toml"
    cfg.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg))
    pending, _ = gw.enrollments.create("newci", ("hal",), None, None)

    def boom(*a, **k):
        raise RuntimeError("simulated append failure")

    # Fail only the config append, after the token hash was already written.
    monkeypatch.setattr(gwmod, "append_client", boom)
    with pytest.raises(RuntimeError):
        await gw.approve_enrollment(pending.request_id, access={"hal": {}})

    tokens = tmp_path / "tokens.toml"
    # Exact pre-approval snapshot: append_token_hash created the file, so a
    # compensating rollback removes it again (no orphan credential file).
    assert not tokens.exists()


async def test_approve_reload_failure_restores_exact_files_and_request(
    tmp_path, monkeypatch
):
    """A reload failure after both writes restores config, token and pending."""
    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway

    cfg = tmp_path / "config.toml"
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '# operator comment\n[ "tokens" ]\n"existing-ci" = "plain-old"\n',
        encoding="utf-8",
    )
    tokens.chmod(0o640)
    cfg.write_text(
        f"""
        config-version = 2
        [auth]
        token_file = "{tokens}"

        [clients.admin]
        token = "admin-token"
        access = {{ "hal" = {{}} }}
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    original_config = cfg.read_text()
    original_tokens = tokens.read_text()
    gw = Gateway(load_config(cfg))
    pending, _ = gw.enrollments.create("newci", ("hal",), None, None)

    async def broken_reload():
        raise RuntimeError("simulated reload failure")

    monkeypatch.setattr(gw, "reload", broken_reload)
    with pytest.raises(RuntimeError, match="simulated reload failure"):
        await gw.approve_enrollment(pending.request_id, access={"hal": {}})

    assert cfg.read_text() == original_config
    assert tokens.read_text() == original_tokens
    assert tokens.stat().st_mode & 0o777 == 0o640
    assert "newci" not in gw.config.clients
    assert pending.status == "pending"
    assert pending.token is None
    assert pending.request_id not in gw.enrollments._claimed
    # The request stays approvable after the compensating rollback.
    monkeypatch.undo()
    await gw.approve_enrollment(pending.request_id, access={"hal": {}})
    assert pending.status == "approved"
    assert "newci" in load_config(cfg).clients


@pytest.mark.parametrize(
    "token_text",
    [
        # Non-canonical header + spacing
        '# comment\n[ "tokens" ]\n"other" = "sha256:' + 'a' * 64 + '"\n',
        # Inline tokens table
        'tokens = { "other" = "sha256:' + 'b' * 64 + '" }\n',
        # Same key name in another table must survive rollback
        '[other]\nnewci = "keep-me"\n[tokens]\n"existing" = "old"\n',
    ],
    ids=["noncanonical", "inline", "other-table"],
)
async def test_approve_failure_restores_noncanonical_token_file(
    tmp_path, monkeypatch, token_text
):
    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway
    import compute_mcp.gateway as gwmod

    cfg = tmp_path / "config.toml"
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(token_text, encoding="utf-8")
    tokens.chmod(0o600)
    cfg.write_text(
        f"""
        config-version = 2
        [auth]
        token_file = "{tokens}"

        [clients.admin]
        token = "admin-token"
        access = {{ "hal" = {{}} }}
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    original_config = cfg.read_text()
    original_tokens = tokens.read_text()
    gw = Gateway(load_config(cfg))
    pending, _ = gw.enrollments.create("newci", ("hal",), None, None)

    def boom(*args, **kwargs):
        raise RuntimeError("simulated append failure")

    monkeypatch.setattr(gwmod, "append_client", boom)
    with pytest.raises(RuntimeError, match="simulated append failure"):
        await gw.approve_enrollment(pending.request_id, access={"hal": {}})

    assert tokens.read_text() == original_tokens
    assert cfg.read_text() == original_config
    assert pending.status == "pending"
    assert pending.request_id not in gw.enrollments._claimed


def test_remove_appended_client_preserves_explicit_empty_clients_header(tmp_path):
    import tomllib

    from compute_mcp.gateway import _remove_appended_client

    path = tmp_path / "config.toml"
    path.write_text(
        'config-version = 2\n'
        'include = ["clients.toml"]\n'
        "[clients]\n"
        "[targets.rosi]\n"
        'transport = "direct"\n'
        "[clients.denyci]\n"
        'access = { "rosi" = {} }\n',
        encoding="utf-8",
    )
    assert _remove_appended_client(path, "denyci") is True
    updated = path.read_text(encoding="utf-8")
    assert "denyci" not in updated
    assert "[clients]" in updated
    parsed = tomllib.loads(updated)
    assert parsed["clients"] == {}
    assert parsed["targets"]["rosi"]["transport"] == "direct"


@pytest.mark.parametrize(
    "token_text, expected",
    [
        (
            'tokens.denyci = "sha256:' + "a" * 64 + '"\n',
            {},
        ),
        (
            "# operator token store\n"
            'tokens.denyci = "sha256:' + "a" * 64 + '"\n',
            {},
        ),
        (
            'tokens.other = "sha256:' + "b" * 64 + '"\n'
            'tokens.denyci = "sha256:' + "a" * 64 + '"\n',
            {"tokens": {"other": "sha256:" + "b" * 64}},
        ),
    ],
    ids=["last-dotted-key", "commented-dotted-key", "sibling-dotted-key"],
)
def test_remove_token_entry_handles_dotted_key_layout(
    tmp_path, token_text, expected
):
    import tomllib

    from compute_mcp.gateway import _remove_token_entry

    path = tmp_path / "tokens.toml"
    path.write_text(token_text, encoding="utf-8")
    assert _remove_token_entry(path, "denyci") is True
    updated = path.read_text(encoding="utf-8")
    assert "denyci" not in updated
    assert tomllib.loads(updated) == expected


async def test_two_concurrent_enroll_approvals_rollback_preserves_first(
    tmp_path, monkeypatch
):
    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway

    cfg = tmp_path / "config.toml"
    tokens = tmp_path / "tokens.toml"
    cfg.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg))
    first, _ = gw.enrollments.create("first-ci", ("hal",), None, None)
    second, _ = gw.enrollments.create("second-ci", ("hal",), None, None)
    original_reload = gw.reload
    first_reload_started = asyncio.Event()
    release_first = asyncio.Event()
    reload_calls = 0

    async def controlled_reload():
        nonlocal reload_calls
        reload_calls += 1
        if reload_calls == 1:
            first_reload_started.set()
            await release_first.wait()
            return await original_reload()
        raise RuntimeError("forced second approval reload failure")

    monkeypatch.setattr(gw, "reload", controlled_reload)
    task1 = asyncio.create_task(
        gw.approve_enrollment(first.request_id, access={"hal": {}})
    )
    await first_reload_started.wait()
    task2 = asyncio.create_task(
        gw.approve_enrollment(second.request_id, access={"hal": {}})
    )
    for _ in range(100):
        if second.request_id in gw.enrollments._claimed:
            break
        await asyncio.sleep(0.01)
    assert second.request_id in gw.enrollments._claimed
    release_first.set()
    approved_first = await task1
    assert approved_first.status == "approved"
    with pytest.raises(RuntimeError, match="forced second approval"):
        await task2

    # The failed second approval must roll back only its own writes; the first
    # approval's client and token hash survive in files and active auth.
    assert "first-ci" in load_config(cfg).clients
    assert "second-ci" not in load_config(cfg).clients
    token_text = tokens.read_text()
    assert 'first-ci' in token_text
    assert 'second-ci' not in token_text
    assert "first-ci" in gw.config.clients
    assert "second-ci" not in gw.config.clients
    assert (
        gw.auth.authenticate_bearer(
            f"Bearer {approved_first.token}"
        ).client_id
        == "first-ci"
    )
    assert first.status == "approved"
    assert second.status == "pending"
    assert second.token is None
    assert second.request_id not in gw.enrollments._claimed

    monkeypatch.undo()
    retried = await gw.approve_enrollment(second.request_id, access={"hal": {}})
    assert retried.status == "approved"
    assert {"first-ci", "second-ci"} <= set(load_config(cfg).clients)


async def test_concurrent_deny_while_approve_claimed_is_rejected(
    tmp_path, monkeypatch
):
    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway

    cfg = tmp_path / "config.toml"
    cfg.write_text(
        """
        config-version = 2
        [clients.admin]
        token = "admin-token"
        access = { "hal" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg))
    pending, _ = gw.enrollments.create("newci", ("hal",), None, None)
    started = asyncio.Event()
    release = asyncio.Event()
    original_reload = gw.reload

    async def slow_reload():
        started.set()
        await release.wait()
        return await original_reload()

    monkeypatch.setattr(gw, "reload", slow_reload)
    client = await make_client(gw)
    try:
        task = asyncio.create_task(gw.approve_enrollment(pending.request_id, access={"hal": {}}))
        await started.wait()
        # The in-flight approval already wrote the token/client files; a
        # concurrent deny must be refused while the request is claimed.
        denied = await client.post(
            f"/v1/enroll-requests/{pending.request_id}/deny",
            headers=auth("admin-token"),
        )
        assert denied.status == 409, await denied.text()
        # A second approve also fails rather than racing the first.
        with pytest.raises(Exception):
            await gw.approve_enrollment(pending.request_id, access={"hal": {}})
        assert pending.status == "pending"
        release.set()
        await task
        assert pending.status == "approved"
        assert "newci" in gw.config.clients
    finally:
        release.set()
        await client.close()


# -- connect_command recovery ------------------------------------------------

def _tunnel_target(name="hal", **overrides):
    import dataclasses

    base = TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=("hal",)),
        client_key="/tmp/key",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    if overrides:
        base = dataclasses.replace(base, **overrides)
    return base


async def test_connect_command_on_failure_runs_and_retries(monkeypatch):
    from compute_mcp.ssh_backend import SSHError

    gw = make_gateway()
    import dataclasses

    target = _tunnel_target(connect_command=("/bin/up.sh",))
    gw.config = dataclasses.replace(gw.config, targets={**gw.config.targets, "hal": target})

    calls = {"connect_cmd": 0, "attempt": 0}
    route_conn = object()

    async def fake_ensure(name):
        # Simulate an existing live tunnel whose route connection is used for
        # the recovery command.
        gw.runtimes[name].tunnel = _FakeTunnel(
            target, route="hal", local_port=2222, connection=route_conn
        )
        return gw.runtimes[name]

    def fake_endpoint(runtime):
        return "127.0.0.1", 2222

    async def fake_run_connect_command(t, route, connection=None):
        calls["connect_cmd"] += 1
        calls["route"] = route
        calls["connection"] = connection

    async def fake_connection(t, host, port, prompter=None):
        calls["attempt"] += 1
        if calls["attempt"] == 1:
            raise SSHError("container down")
        return "CONN"

    async def fake_disconnect(name):
        return None

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", fake_endpoint)
    monkeypatch.setattr(gw.tunnels, "run_connect_command", fake_run_connect_command)
    monkeypatch.setattr(gw.backend, "connection", fake_connection)
    monkeypatch.setattr(gw.backend, "disconnect", fake_disconnect)

    t, conn = await gw._open_container_conn("hal")
    assert conn == "CONN"
    assert calls["connect_cmd"] == 1
    assert calls["attempt"] == 2
    assert calls["route"] == "hal"
    assert calls["connection"] is route_conn


async def test_connect_command_on_failure_not_run_on_success(monkeypatch):
    gw = make_gateway()
    import dataclasses

    target = _tunnel_target(connect_command=("/bin/up.sh",))
    gw.config = dataclasses.replace(gw.config, targets={**gw.config.targets, "hal": target})
    calls = {"connect_cmd": 0}

    async def fake_ensure(name):
        return gw.runtimes[name]

    def fake_endpoint(runtime):
        return "127.0.0.1", 2222

    async def fake_run_connect_command(t, route):
        calls["connect_cmd"] += 1

    async def fake_connection(t, host, port, prompter=None):
        return "CONN"

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", fake_endpoint)
    monkeypatch.setattr(gw.tunnels, "run_connect_command", fake_run_connect_command)
    monkeypatch.setattr(gw.backend, "connection", fake_connection)

    t, conn = await gw._open_container_conn("hal")
    assert conn == "CONN"
    assert calls["connect_cmd"] == 0


async def test_connect_command_always_runs_before_open(monkeypatch):
    gw = make_gateway()
    import dataclasses

    target = _tunnel_target(
        connect_command=("/bin/up.sh",), connect_command_mode="always"
    )
    gw.config = dataclasses.replace(gw.config, targets={**gw.config.targets, "hal": target})
    calls = {"connect_cmd": 0}
    route_conn = object()

    async def fake_ensure(name):
        gw.runtimes[name].tunnel = _FakeTunnel(
            target, route="hal", local_port=2222, connection=route_conn
        )
        return gw.runtimes[name]

    def fake_endpoint(runtime):
        return "127.0.0.1", 2222

    async def fake_run_connect_command(t, route, connection=None):
        calls["connect_cmd"] += 1
        calls["connection"] = connection

    async def fake_connection(t, host, port, prompter=None):
        return "CONN"

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", fake_endpoint)
    monkeypatch.setattr(gw.tunnels, "run_connect_command", fake_run_connect_command)
    monkeypatch.setattr(gw.backend, "connection", fake_connection)

    t, conn = await gw._open_container_conn("hal")
    assert conn == "CONN"
    assert calls["connect_cmd"] == 1
    assert calls["connection"] is route_conn


# ============================================================================
# 2FA factor matrix and auto-connect / route-loss guards (fake route tunnel)
# ============================================================================

def _interactive_gateway(**target_overrides):
    """A gateway whose `hal` target is interactive_auth with tunnel transport."""
    gw = make_gateway()
    target = _tunnel_target(interactive_auth=True, **target_overrides)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    return gw, target


def _install_fake_connect(monkeypatch, gw, recorder):
    async def fake_connect(target, on_route=None, transport=None, factor=None):
        recorder["calls"].append({"target": target.name, "factor": factor})
        return _FakeTunnel(
            target, route=target.transport.ssh_targets[0], local_port=31000,
            provisioned_endpoint=None,
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)


def _install_fake_reprovision(monkeypatch, gw, recorder, endpoint=None):
    async def fake_reprovision(
        target, route, local_port, transport, connection, provision_env=None
    ):
        recorder["calls"].append(
            {
                "target": target.name,
                "route": route,
                "local_port": local_port,
                "connection": connection,
                "provision_env": provision_env,
            }
        )
        return _FakeTunnel(
            target,
            route=route,
            local_port=local_port,
            provisioned_endpoint=endpoint,
            connection=connection,
        )

    monkeypatch.setattr(gw.tunnels, "reprovision_on_route", fake_reprovision)


async def test_factor_matrix_interactive_with_factor(monkeypatch):
    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    result = await gw.connect_target("hal", factor="SECRET")
    assert rec["calls"] == [{"target": "hal", "factor": "SECRET"}]
    assert result["state"] == "connected"
    assert "warning" not in result


async def test_factor_matrix_interactive_without_factor(monkeypatch):
    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    result = await gw.connect_target("hal", factor=None)
    assert rec["calls"] == []  # no dial
    assert result["state"] == "disconnected"
    assert result["warning"]
    assert "interactive authentication" in result["warning"]


async def test_factor_matrix_non_interactive_with_factor(monkeypatch):
    gw = make_gateway()
    target = _tunnel_target(interactive_auth=False)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    result = await gw.connect_target("hal", factor="SECRET")
    # The ignored factor must not be forwarded downstream (key-only connect).
    assert rec["calls"] == [{"target": "hal", "factor": None}]
    assert result["state"] == "connected"
    assert "warning" in result
    assert "does not use interactive_auth" in result["warning"]


async def test_factor_matrix_non_interactive_without_factor(monkeypatch):
    gw = make_gateway()
    target = _tunnel_target(interactive_auth=False)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    result = await gw.connect_target("hal", factor=None)
    assert rec["calls"] == [{"target": "hal", "factor": None}]
    assert result["state"] == "connected"
    assert "warning" not in result


async def test_ensure_connected_refuses_interactive_target_without_factor(monkeypatch):
    """The exec/file path must not dial a disconnected interactive target.

    connect_target() already refuses without a factor.  ensure_connected() is
    reached from _open_container_conn() for exec/session/file calls and used to
    dial anyway, which produced a factor-less login attempt that the site can
    count as a failure.
    """
    from compute_mcp.gateway import InteractiveAuthRequired

    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    with pytest.raises(InteractiveAuthRequired):
        await gw.ensure_connected("hal")

    assert rec["calls"] == []
    runtime = gw.runtimes["hal"]
    assert runtime.awaiting_factor is True
    assert "interactive authentication required" in runtime.last_error


async def test_ensure_connected_live_interactive_target_does_not_dial(monkeypatch):
    gw, target = _interactive_gateway()
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.tunnel = _FakeTunnel(target, route="hal", local_port=2222, alive=True)
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    returned = await gw.ensure_connected("hal")

    assert returned is runtime
    assert rec["calls"] == []


async def test_refresh_interactive_live_no_factor_reuses_connection(monkeypatch):
    """A live interactive refresh must work without --2fa.

    The authenticated route connection is retained: no dial, no factor, no
    full stop.  The old forward is fenced/drained and the same connection is
    re-provisioned.
    """
    gw, _ = _interactive_gateway()
    connect_rec = {"calls": []}
    reprovision_rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, connect_rec)
    _install_fake_reprovision(monkeypatch, gw, reprovision_rec)

    disconnected = []
    stopped = []

    async def fake_disconnect(name):
        disconnected.append(name)

    async def fake_stop():
        stopped.append("tunnel")

    gw.runtimes["hal"].state = "connected"
    conn = object()
    live = _FakeTunnel(
        gw.config.targets["hal"], route="hal", local_port=31000, connection=conn
    )
    live.stop = fake_stop
    gw.runtimes["hal"].tunnel = live
    gw.runtimes["hal"].active_route = "hal"
    gw.runtimes["hal"].local_port = 31000

    monkeypatch.setattr(gw.backend, "disconnect", fake_disconnect)
    result = await gw.refresh_target("hal")

    assert connect_rec["calls"] == []  # no fresh dial
    assert reprovision_rec["calls"] == [
        {
            "target": "hal",
            "route": "hal",
            "local_port": 31000,
            "connection": conn,
            "provision_env": None,
        }
    ]
    assert disconnected == ["hal"]
    assert stopped == []  # the retained connection is not stopped
    assert live.fenced is True
    assert live.drained is True
    assert result["state"] == "connected"
    assert result["awaiting_factor"] is False
    assert "warning" not in result


# -- auto_connect guard -----------------------------------------------------

async def test_start_skips_auto_connect_for_interactive(monkeypatch):
    gw, _ = _interactive_gateway(auto_connect=True)
    scheduled = []

    def fake_safe_connect(name):
        scheduled.append(name)

        async def _done():
            return None

        return _done()

    monkeypatch.setattr(gw, "_safe_connect", fake_safe_connect)
    monkeypatch.setattr(gw.sessions, "start", lambda: None)

    async def fake_watch():
        return None

    monkeypatch.setattr(gw, "_watch_tunnels", fake_watch)
    await gw.start()
    # The interactive target must not be auto-connected.
    assert scheduled == []
    assert gw.runtimes["hal"].state != "connecting"


async def test_apply_config_skips_auto_connect_for_interactive(monkeypatch):
    gw, target = _interactive_gateway(auto_connect=True)
    target2 = dataclasses.replace(
        gw.config.targets["gpu03"], auto_connect=True, interactive_auth=False
    )
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "gpu03": target2}
    )
    # Remove all runtimes so both targets are "added".
    gw.runtimes.clear()
    scheduled = []

    def fake_safe_connect(name):
        scheduled.append(name)

        async def _done():
            return None

        return _done()

    monkeypatch.setattr(gw, "_safe_connect", fake_safe_connect)

    report = await gw.apply_config(gw.config)
    assert set(report["added"]) == {"hal", "gpu03"}
    # Only the non-interactive target got a scheduled connect.
    assert scheduled == ["gpu03"]


# -- route loss behaviour ---------------------------------------------------

async def test_route_loss_non_interactive_schedules_reconnect(monkeypatch):
    gw = make_gateway()
    target = _tunnel_target(interactive_auth=False)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].tunnel = _FakeTunnel(target, route="hal", local_port=31000)

    scheduled = []

    def fake_backoff(name):
        scheduled.append(name)

        async def _done():
            return None

        return _done()

    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    monkeypatch.setattr(gw, "_reconnect_with_backoff", fake_backoff)

    await gw._handle_loss("hal", "tunnel connection closed")
    runtime = gw.runtimes["hal"]
    assert runtime.needs_refresh is True
    assert runtime.state == "disconnected"
    assert scheduled == ["hal"]


async def test_route_loss_interactive_fails_closed(monkeypatch):
    gw, target = _interactive_gateway()
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].tunnel = _FakeTunnel(target, route="hal", local_port=31000)

    scheduled = []
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    monkeypatch.setattr(
        gw,
        "_reconnect_with_backoff",
        lambda name: scheduled.append(name) or _noop(),
    )

    await gw._handle_loss("hal", "tunnel connection closed")
    runtime = gw.runtimes["hal"]
    assert runtime.needs_refresh is False
    assert runtime.state == "disconnected"
    assert runtime.last_error
    assert "second factor" in runtime.last_error
    # Fail closed: no backoff/reconnect scheduled.
    assert scheduled == []


async def test_watch_tunnels_survives_scan_error(monkeypatch):
    import compute_mcp.gateway as gateway_module

    gw = make_gateway()
    monkeypatch.setattr(gateway_module, "RECOVERY_POLL_SECONDS", 0)
    scans = 0

    async def flaky_scan():
        nonlocal scans
        scans += 1
        if scans == 1:
            raise KeyError("hal")
        if scans >= 2:
            gw._stopping = True

    monkeypatch.setattr(gw, "_recover_tunnels_once", flaky_scan)
    await asyncio.wait_for(gw._watch_tunnels(), timeout=5.0)
    assert scans >= 2


async def test_handle_loss_returns_when_runtime_removed_while_waiting_for_lock(
    monkeypatch,
):
    gw, _ = _non_interactive_tunnel_gateway()
    disconnected = []

    async def fake_disconnect(name):
        disconnected.append(name)

    monkeypatch.setattr(gw.backend, "disconnect", fake_disconnect)
    lock = gw._lock("hal")
    await lock.acquire()
    try:
        task = asyncio.create_task(
            gw._handle_loss("hal", "tunnel connection closed")
        )
        await asyncio.sleep(0)
        assert not task.done()
        gw.runtimes.pop("hal")
        lock.release()
    finally:
        if lock.locked():
            lock.release()
    await asyncio.wait_for(task, timeout=5.0)
    assert disconnected == []


async def test_stop_continues_after_failed_watch_task(monkeypatch):
    gw = make_gateway()
    stopped = []

    async def fake_stop_target(name):
        stopped.append(name)
        return {"state": "disconnected"}

    async def fail_watch():
        raise KeyError("hal")

    monkeypatch.setattr(gw, "stop_target", fake_stop_target)
    monkeypatch.setattr(gw.sessions, "stop", _async_noop)
    monkeypatch.setattr(gw.backend, "close_all", _async_noop)
    task = asyncio.create_task(fail_watch())
    gw._watch_task = task
    with pytest.raises(KeyError):
        await task
    assert task.done()
    await asyncio.wait_for(gw.stop(), timeout=5.0)
    assert sorted(stopped) == ["gpu03", "hal"]


async def _async_noop(*a, **k):
    return None


async def _async_noop_kw(*a, **k):
    return None


async def test_console_stop_cancels_blocked_input_and_shutdown_completes(monkeypatch):
    import threading

    gw = make_gateway()
    started = threading.Event()
    release = threading.Event()

    def blocking_input(prompt=""):
        started.set()
        release.wait(timeout=2)
        raise EOFError

    monkeypatch.setattr("builtins.input", blocking_input)
    task = asyncio.create_task(gw.run_console())
    try:
        for _ in range(200):
            if started.is_set():
                break
            await asyncio.sleep(0.005)
        assert started.is_set()
        assert gw._interactive is True

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2)
        assert gw._interactive is False
        loop = asyncio.get_running_loop()
        shutdown = loop.shutdown_default_executor()
        await asyncio.wait_for(shutdown, timeout=1)
    finally:
        release.set()


# -- console 2FA parsing -----------------------------------------------------

async def test_console_connect_factor_before_and_after_target(monkeypatch):
    gw = make_gateway()
    seen = []
    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", lambda: "SECRET")

    async def fake_connect(name, factor=None):
        seen.append((name, factor))
        return {"state": "connected"}

    monkeypatch.setattr(gw, "connect_target", fake_connect)
    import io
    import contextlib

    for line in ("connect --2fa t", "connect t --2fa"):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            await gw._console_command(line)
        assert "SECRET" not in buf.getvalue()
    assert seen == [("t", "SECRET"), ("t", "SECRET")]


async def test_console_refresh_rejects_2fa_and_sends_no_factor(monkeypatch):
    gw = make_gateway()
    seen = []
    prompts = []

    def fail_prompt():
        prompts.append("prompt")
        raise AssertionError("refresh must not prompt for a second factor")

    async def fake_refresh(name):
        seen.append(name)
        return {"state": "connected"}

    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", fail_prompt)
    monkeypatch.setattr(gw, "refresh_target", fake_refresh)
    import io
    import contextlib

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command("refresh --2fa t")
    assert buf.getvalue().startswith("usage: refresh")
    assert seen == []
    assert prompts == []

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command("refresh t")
    assert seen == ["t"]


async def test_console_2fa_without_target_is_usage_error(monkeypatch, capsys):
    gw = make_gateway()

    def fail_prompt():
        raise AssertionError("prompt must not run without a target")

    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", fail_prompt)
    keep_going = await gw._console_command("connect --2fa")
    out = capsys.readouterr().out
    assert keep_going is True
    assert out.startswith("usage: connect")


async def test_console_2fa_rejects_old_value_form(monkeypatch, capsys):
    gw = make_gateway()
    called = []

    def fail_prompt():
        raise AssertionError("prompt must not run for the old value form")

    async def fake_connect(name, factor=None):
        called.append(name)
        return {"state": "connected"}

    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", fail_prompt)
    monkeypatch.setattr(gw, "connect_target", fake_connect)
    await gw._console_command("connect --2fa SECRET t")
    out = capsys.readouterr().out
    assert out.startswith("usage: connect")
    assert called == []


async def test_console_2fa_prompt_error_keeps_console(monkeypatch, capsys):
    from compute_mcp.factor import FactorPromptError

    gw = make_gateway()

    def fail_prompt():
        raise FactorPromptError("no tty")

    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", fail_prompt)
    keep_going = await gw._console_command("connect --2fa t")
    out = capsys.readouterr().out
    assert keep_going is True
    assert "no tty" in out


async def test_console_2fa_prompt_does_not_block_event_loop(monkeypatch):
    import contextlib
    import io
    import threading

    gw = make_gateway()
    started = threading.Event()
    release = threading.Event()
    prompt_finished = threading.Event()

    def blocking_prompt():
        started.set()
        try:
            release.wait(timeout=5)
            return "SECRET"
        finally:
            prompt_finished.set()

    async def fake_connect(name, factor=None):
        return {"state": "connected", "name": name, "factor": factor}

    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", blocking_prompt)
    monkeypatch.setattr(gw, "connect_target", fake_connect)
    client = await make_client(gw)
    try:
        task = asyncio.create_task(
            gw._console_command("connect --2fa t")
        )
        try:
            await asyncio.wait_for(
                asyncio.to_thread(started.wait, 5), timeout=2
            )
            assert started.is_set()
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                resp = await asyncio.wait_for(
                    client.get("/v1/targets/hal", headers=auth("alpaka-token")),
                    timeout=2,
                )
            assert resp.status == 200, await resp.text()
            assert not prompt_finished.is_set()
        finally:
            release.set()
        with contextlib.redirect_stdout(io.StringIO()):
            assert await asyncio.wait_for(task, timeout=2) is True
        assert prompt_finished.is_set()
    finally:
        release.set()
        await client.close()


async def test_console_2fa_prompt_cancel_lets_shutdown_complete(monkeypatch):
    import threading

    gw = make_gateway()
    started = threading.Event()
    release = threading.Event()
    prompt_finished = threading.Event()

    def blocking_prompt():
        started.set()
        try:
            release.wait(timeout=5)
            return "SECRET"
        finally:
            prompt_finished.set()

    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", blocking_prompt)
    task = asyncio.create_task(gw._console_command("connect --2fa t"))
    try:
        for _ in range(200):
            if started.is_set():
                break
            await asyncio.sleep(0.005)
        assert started.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2)
        assert not prompt_finished.is_set()
        loop = asyncio.get_running_loop()
        shutdown = loop.shutdown_default_executor()
        await asyncio.wait_for(shutdown, timeout=1)
    finally:
        release.set()


async def test_console_2fa_prompt_cancel_restores_terminal_echo(monkeypatch):
    import threading
    import termios

    import compute_mcp.factor as factor_mod

    def clone_attrs(value):
        return [
            value[0],
            value[1],
            value[2],
            value[3],
            value[4],
            value[5],
            list(value[6]),
        ]

    attrs = clone_attrs(
        [0, 0, 0, termios.ECHO | termios.ECHONL | termios.ICANON, 0, 0, []]
    )
    writes = []
    closed = []
    read_fds = []
    read_state = {"wake_drained": False}
    blocking_state = {"blocking": True}
    tcset_whens = []
    wake = threading.Event()

    def fake_write(fd, data):
        if fd == 41:
            writes.append(data)
        elif fd == 101:
            wake.set()
        return len(data)

    def fake_read(fd, size):
        read_fds.append(fd)
        if fd == 100:
            if read_state["wake_drained"]:
                raise BlockingIOError
            read_state["wake_drained"] = True
            return b"\0"
        if fd == 41:
            raise AssertionError("cancelled prompt must not read the tty")
        raise AssertionError(f"unexpected read from fd {fd}")

    def fake_select(rlist, wlist, xlist, timeout=None):
        if 41 in wlist:
            return [], [41], []
        if 41 in rlist:
            assert wake.wait(timeout=5)
            assert 100 in rlist
            return [100], [], []
        if 100 in rlist and wake.is_set():
            return [100], [], []
        return [], [], []

    def fake_tcsetattr(fd, when, new_attrs):
        assert fd == 41
        tcset_whens.append(when)
        attrs[:] = clone_attrs(new_attrs)

    def fake_get_blocking(fd):
        assert fd == 41
        return blocking_state["blocking"]

    def fake_set_blocking(fd, blocking):
        assert fd == 41
        blocking_state["blocking"] = blocking

    monkeypatch.setattr(factor_mod, "_open_controlling_terminal", lambda: 41)
    monkeypatch.setattr(factor_mod.os, "pipe", lambda: (100, 101))
    monkeypatch.setattr(factor_mod.os, "write", fake_write)
    monkeypatch.setattr(factor_mod.os, "read", fake_read)
    monkeypatch.setattr(factor_mod.os, "close", lambda fd: closed.append(fd))
    monkeypatch.setattr(factor_mod.os, "get_blocking", fake_get_blocking)
    monkeypatch.setattr(factor_mod.os, "set_blocking", fake_set_blocking)
    monkeypatch.setattr(factor_mod.select, "select", fake_select)
    monkeypatch.setattr(factor_mod.termios, "tcgetattr", lambda fd: clone_attrs(attrs))
    monkeypatch.setattr(factor_mod.termios, "tcsetattr", fake_tcsetattr)

    gw = make_gateway()
    task = asyncio.create_task(gw._console_command("connect --2fa t"))
    for _ in range(200):
        if not attrs[3] & termios.ECHO:
            break
        await asyncio.sleep(0.005)
    assert not attrs[3] & termios.ECHO

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2)

    assert attrs[3] & termios.ECHO
    assert 41 not in read_fds
    assert read_state["wake_drained"] is True
    assert tcset_whens[-1] == termios.TCSANOW
    assert blocking_state["blocking"] is True
    assert set(closed) == {41, 100, 101}


async def test_factor_never_in_status_or_logs(monkeypatch, caplog):
    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    with caplog.at_level("DEBUG"):
        result = await gw.connect_target("hal", factor="TOP-SECRET")
    assert "TOP-SECRET" not in json.dumps(result)
    assert "TOP-SECRET" not in caplog.text
    assert "TOP-SECRET" not in json.dumps(gw.public_status("hal"))


# -- HTTP factor body --------------------------------------------------------

async def test_http_connect_factor_accepted(monkeypatch):
    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/targets/hal/connect",
            headers=auth("alpaka-token"),
            json={"factor": "SECRET"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert rec["calls"] == [{"target": "hal", "factor": "SECRET"}]
        assert "SECRET" not in json.dumps(body)
    finally:
        await client.close()


async def test_http_refresh_factor_rejected(monkeypatch):
    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/targets/hal/refresh",
            headers=auth("alpaka-token"),
            json={"factor": "SECRET"},
        )
        assert resp.status == 400
        assert "factor" in await resp.text()
        assert rec["calls"] == []
    finally:
        await client.close()


async def test_http_malformed_factor_body_rejected():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/targets/hal/connect",
            headers={**auth("alpaka-token"), "Content-Type": "application/json"},
            data="not json",
        )
        assert resp.status == 400
        resp = await client.post(
            "/v1/targets/hal/connect",
            headers=auth("alpaka-token"),
            json={"factor": 1234},
        )
        assert resp.status == 400
        resp = await client.post(
            "/v1/targets/hal/refresh",
            headers=auth("alpaka-token"),
            json={"factor": ["x"]},
        )
        assert resp.status == 400
    finally:
        await client.close()


async def test_http_factor_not_echoed_on_warning(monkeypatch):
    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    client = await make_client(gw)
    try:
        # interactive + no factor -> warning response, factor absent everywhere.
        resp = await client.post(
            "/v1/targets/hal/connect", headers=auth("alpaka-token"), json={}
        )
        assert resp.status == 200
        body = await resp.json()
        assert "warning" in body
        assert rec["calls"] == []
    finally:
        await client.close()


# ============================================================================
# Real tunnel errors vs InteractiveAuthRequired; awaiting_factor lifecycle
# ============================================================================

async def test_open_container_conn_reraises_real_tunnel_error(monkeypatch):
    from compute_mcp.gateway import InteractiveAuthRequired
    from compute_mcp.tunnel import TunnelError

    gw, _ = _interactive_gateway()

    async def boom(name):
        raise TunnelError("dial exploded")

    monkeypatch.setattr(gw, "ensure_connected", boom)
    assert gw.runtimes["hal"].awaiting_factor is False
    with pytest.raises(TunnelError) as excinfo:
        await gw._open_container_conn("hal")
    # The original error must survive; it must not be masked as 2FA-needed.
    assert type(excinfo.value) is TunnelError
    assert not isinstance(excinfo.value, InteractiveAuthRequired)


async def test_open_container_conn_reraises_real_ssh_error(monkeypatch):
    from compute_mcp.ssh_backend import SSHError

    gw, _ = _interactive_gateway()

    async def boom(name):
        raise SSHError("host key mismatch")

    monkeypatch.setattr(gw, "ensure_connected", boom)
    assert gw.runtimes["hal"].awaiting_factor is False
    with pytest.raises(SSHError) as excinfo:
        await gw._open_container_conn("hal")
    assert type(excinfo.value) is SSHError


async def test_open_container_conn_maps_to_interactive_when_awaiting(monkeypatch):
    from compute_mcp.gateway import InteractiveAuthRequired
    from compute_mcp.tunnel import TunnelError

    gw, _ = _interactive_gateway()
    gw.runtimes["hal"].awaiting_factor = True

    async def boom(name):
        raise TunnelError("dial exploded")

    monkeypatch.setattr(gw, "ensure_connected", boom)
    with pytest.raises(InteractiveAuthRequired):
        await gw._open_container_conn("hal")


async def test_http_exec_surfaces_real_dial_error_not_2fa(monkeypatch):
    """Regression: a connected interactive target whose container hop fails
    must return the real dial error (502), never the misleading 2FA 503."""
    from compute_mcp.ssh_backend import SSHError

    gw, _ = _interactive_gateway()
    # Connected, factor already satisfied -> awaiting_factor stays False.  The
    # container dial itself then fails for an unrelated reason.
    gw.runtimes["hal"].state = "connected"
    assert gw.runtimes["hal"].awaiting_factor is False

    async def fake_ensure(name):
        return gw.runtimes[name]

    async def boom(t, host, port, prompter=None):
        raise SSHError("container hop refused: connection reset by peer")

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", lambda rt: ("127.0.0.1", 9))
    monkeypatch.setattr(gw.backend, "connection", boom)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "hal", "command": "hostname"},
        )
        assert resp.status == 502
        text = await resp.text()
        assert "connection reset by peer" in text
        assert "requires interactive authentication" not in text
    finally:
        await client.close()


async def test_http_exec_still_returns_2fa_when_awaiting(monkeypatch):
    """The complementary case: while a factor is genuinely outstanding the
    actionable 2FA 503 is still returned."""
    from compute_mcp.ssh_backend import SSHError

    gw, _ = _interactive_gateway()
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].awaiting_factor = True

    async def fake_ensure(name):
        return gw.runtimes[name]

    async def boom(t, host, port, prompter=None):
        raise SSHError("container hop refused")

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", lambda rt: ("127.0.0.1", 9))
    monkeypatch.setattr(gw.backend, "connection", boom)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "hal", "command": "hostname"},
        )
        assert resp.status == 503
        text = await resp.text()
        assert "requires interactive authentication" in text
        assert "--2fa" in text
        # The underlying dial error is included so the operator sees why the
        # container hop failed even in the awaiting-factor case.
        assert "container hop refused" in text
    finally:
        await client.close()


async def test_http_exec_disconnected_interactive_no_factor_does_not_dial(monkeypatch):
    """A disconnected 2FA target must fail closed from the exec path.

    The host gateway guard in ``_connect_locked`` rejects the request before the
    route dial.  This pins the user-facing /v1/exec path, which is the one the
    container-side computeMCP uses for commands and file access.
    """
    gw, _ = _interactive_gateway()
    gw.runtimes["hal"].state = "disconnected"
    gw.runtimes["hal"].awaiting_factor = False
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)

    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=auth("alpaka-token"),
            json={"target": "hal", "command": "hostname"},
        )
        assert resp.status == 503
        text = await resp.text()
        assert "requires interactive authentication" in text
        assert "--2fa" in text
        assert rec["calls"] == []
    finally:
        await client.close()


def test_public_status_exposes_awaiting_factor():
    gw, _ = _interactive_gateway()
    assert gw.public_status("hal")["awaiting_factor"] is False
    gw.runtimes["hal"].awaiting_factor = True
    assert gw.public_status("hal")["awaiting_factor"] is True


async def test_awaiting_factor_set_on_skip_cleared_on_success_and_stop(monkeypatch):
    gw, _ = _interactive_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)

    # skip without a factor -> awaiting_factor set and exposed
    result = await gw.connect_target("hal", factor=None)
    assert gw.runtimes["hal"].awaiting_factor is True
    assert result["awaiting_factor"] is True

    # stop -> cleared
    stopped = await gw.stop_target("hal")
    assert gw.runtimes["hal"].awaiting_factor is False
    assert stopped["awaiting_factor"] is False

    # skip again -> set again (not connected, so the fail-closed path runs)
    await gw.connect_target("hal", factor=None)
    assert gw.runtimes["hal"].awaiting_factor is True

    # successful connect with a factor -> cleared
    await gw.connect_target("hal", factor="SECRET")
    assert gw.runtimes["hal"].awaiting_factor is False


# ============================================================================
# Reconnect task dedup / cancellation / obsolete runtime
# ============================================================================

def _non_interactive_tunnel_gateway(**overrides):
    gw = make_gateway()
    target = _tunnel_target(interactive_auth=False, **overrides)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    return gw, target


async def test_schedule_recovery_is_deduplicated(monkeypatch):
    import contextlib

    gw, _ = _non_interactive_tunnel_gateway()
    started = []

    async def slow(name):
        started.append(name)
        await asyncio.sleep(30)

    monkeypatch.setattr(gw, "_reconnect_with_backoff", slow)
    runtime = gw.runtimes["hal"]
    gw._schedule_recovery("hal", runtime)
    first = runtime.recovery_task
    gw._schedule_recovery("hal", runtime)
    assert runtime.recovery_task is first
    await asyncio.sleep(0)  # let the single task start
    assert started == ["hal"]
    first.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await first


async def test_stop_target_cancels_recovery_and_loop_does_not_dial(monkeypatch):
    gw, _ = _non_interactive_tunnel_gateway(connect_backoff_initial=30.0)
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    runtime = gw.runtimes["hal"]
    gw._schedule_recovery("hal", runtime)
    task = runtime.recovery_task
    await asyncio.sleep(0)  # task captures the runtime and starts sleeping
    assert task is not None and not task.done()
    await gw.stop_target("hal")
    assert task.cancelled() or task.done()
    await asyncio.sleep(0.05)
    assert dials == []


async def _loss_stop_race_schedules_nothing(monkeypatch, block_phase):
    gw, target = _non_interactive_tunnel_gateway()
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.tunnel = _FakeTunnel(target, route="hal", local_port=31000)
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def gated_disconnect(name):
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await release.wait()

    async def gated_close_for_target(name, *, reason=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await release.wait()

    if block_phase == "disconnect":
        monkeypatch.setattr(gw.backend, "disconnect", gated_disconnect)
        monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    else:
        monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
        monkeypatch.setattr(gw.sessions, "close_for_target", gated_close_for_target)

    scheduled = []

    def fake_backoff(name):
        scheduled.append(name)

        async def _done():
            return None

        return _done()

    monkeypatch.setattr(gw, "_reconnect_with_backoff", fake_backoff)
    loss = asyncio.create_task(gw._handle_loss("hal", "tunnel connection closed"))
    await asyncio.wait_for(entered.wait(), timeout=2.0)
    await gw.stop_target("hal")
    release.set()
    await asyncio.wait_for(loss, timeout=2.0)
    assert scheduled == []
    assert runtime.recovery_task is None
    assert runtime.needs_refresh is False
    assert runtime.recoverable is False
    assert runtime.state == "disconnected"


async def test_handle_loss_stop_race_during_disconnect_schedules_no_recovery(
    monkeypatch,
):
    await _loss_stop_race_schedules_nothing(monkeypatch, "disconnect")


async def test_handle_loss_stop_race_during_session_close_schedules_no_recovery(
    monkeypatch,
):
    await _loss_stop_race_schedules_nothing(monkeypatch, "close")


async def test_reconnect_skips_dial_when_runtime_replaced(monkeypatch):
    gw, _ = _non_interactive_tunnel_gateway(connect_backoff_initial=0.05)
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    task = asyncio.create_task(gw._reconnect_with_backoff("hal"))
    await asyncio.sleep(0)  # task captures the old runtime and starts sleeping
    gw.runtimes["hal"] = TargetRuntime(name="hal")  # replacement
    await asyncio.wait_for(task, timeout=5.0)
    assert dials == []


async def test_reconnect_skips_dial_when_stopping(monkeypatch):
    gw, _ = _non_interactive_tunnel_gateway(connect_backoff_initial=0.0)
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    gw._stopping = True
    await asyncio.wait_for(gw._reconnect_with_backoff("hal"), timeout=5.0)
    assert dials == []


async def test_interactive_loss_no_recovery_task_and_actionable_error(monkeypatch):
    gw, target = _interactive_gateway()
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].tunnel = _FakeTunnel(target, route="hal", local_port=31000)
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)

    await gw._handle_loss("hal", "tunnel connection closed")
    runtime = gw.runtimes["hal"]
    assert runtime.recovery_task is None
    assert runtime.awaiting_factor is True
    assert runtime.needs_refresh is False
    assert "target-connect --2fa" in runtime.last_error
    assert gw.public_status("hal")["awaiting_factor"] is True


# ============================================================================
# Console --2fa missing value (refresh variant) and factor leakage
# ============================================================================

async def test_console_refresh_2fa_without_target_is_usage(monkeypatch, capsys):
    gw = make_gateway()
    called = []

    def fail_prompt():
        raise AssertionError("prompt must not run without a target")

    async def fake_refresh(name):
        called.append(name)
        return {"state": "connected"}

    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", fail_prompt)
    monkeypatch.setattr(gw, "refresh_target", fake_refresh)
    for line in ("refresh --2fa", "refresh --2fa t"):
        keep_going = await gw._console_command(line)
        out = capsys.readouterr().out
        assert keep_going is True
        assert out.startswith("usage: refresh")
    assert called == []


# ============================================================================
# close_command: release on stop/shutdown/refresh, not on config-reload removal
# ============================================================================

def _close_gateway(close_command=("scancel", "--name", "terok-dev")):
    gw = make_gateway()
    target = _tunnel_target(close_command=close_command)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    return gw, target


def _record_close(gw, monkeypatch, calls=None, *, boom=False):
    calls = calls if calls is not None else []

    async def fake_run_close_command(target, route, connection=None, **kwargs):
        calls.append(
            {
                "target": target.name,
                "route": route,
                "connection": connection,
                "tunnel_alive": gw.runtimes[target.name].tunnel is not None,
                "provision_env": kwargs.get("provision_env"),
            }
        )
        if boom:
            raise RuntimeError("close boom")

    monkeypatch.setattr(gw.tunnels, "run_close_command", fake_run_close_command)
    return calls


def _connect_fake_tunnel(gw, target, connection):
    live = _FakeTunnel(target, route="hal", local_port=31000, connection=connection)
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.tunnel = live
    return live


async def test_stop_target_runs_close_command_before_teardown(monkeypatch):
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    conn = object()
    live = _connect_fake_tunnel(gw, target, conn)
    calls = _record_close(gw, monkeypatch)

    await gw.stop_target("hal")

    assert len(calls) == 1
    assert calls[0]["route"] == "hal"
    assert calls[0]["connection"] is conn
    # It ran while the route connection was still alive, before teardown.
    assert calls[0]["tunnel_alive"] is True
    # A non-bundle close_command carries no derived provision env.
    assert calls[0]["provision_env"] is None
    assert gw.runtimes["hal"].tunnel is None
    assert live.stopped is True


async def test_refresh_target_runs_close_command(monkeypatch):
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    rec = {"calls": []}
    _install_fake_reprovision(monkeypatch, gw, rec)
    conn = object()
    _connect_fake_tunnel(gw, target, conn)
    calls = _record_close(gw, monkeypatch)

    result = await gw.refresh_target("hal")

    assert len(calls) == 1
    assert calls[0]["connection"] is conn
    assert calls[0]["tunnel_alive"] is True
    # The retained connection was re-provisioned, not dialed again.
    assert [c["connection"] for c in rec["calls"]] == [conn]
    assert result["state"] == "connected"


async def test_refresh_interactive_no_factor_does_not_run_close_without_route(
    monkeypatch,
):
    """A lost route cannot confirm cleanup merely by requesting another factor."""
    from compute_mcp.tunnel import TunnelError

    gw = make_gateway()
    target = _tunnel_target(interactive_auth=True, close_command=("scancel",))
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    # Connected state but no usable tunnel connection: not live.
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].active_route = "hal"
    gw.runtimes["hal"].tunnel = None
    calls = _record_close(gw, monkeypatch)
    reprovision_rec = {"calls": []}
    _install_fake_reprovision(monkeypatch, gw, reprovision_rec)

    with pytest.raises(TunnelError, match="requires an existing live connection") as excinfo:
        await gw.refresh_target("hal")

    # A refused refresh must not release or redial anything.
    assert calls == []
    assert reprovision_rec["calls"] == []
    assert "target-connect hal --2fa" in str(excinfo.value)
    assert gw.runtimes["hal"].tunnel is None


async def test_stop_target_runs_bundle_stop_when_close_command_unset(monkeypatch):
    """A bundle target with no close_command still releases on stop.

    Regression: `_run_close_command` used to return early when close_command was
    empty, so a deployed-bundle allocation leaked on stop/refresh.
    """
    from compute_mcp.config import BundleConfig, ContainerConfig

    gw = make_gateway()
    target = _tunnel_target(
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(source="computemcp-container"),
    )
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    conn = object()
    _connect_fake_tunnel(gw, target, conn)
    calls = _record_close(gw, monkeypatch)

    await gw.stop_target("hal")

    assert len(calls) == 1
    assert calls[0]["route"] == "hal"
    assert calls[0]["tunnel_alive"] is True
    assert gw.runtimes["hal"].tunnel is None
    # The bundle close must carry the COMPUTEMCP_* contract, not an empty env:
    # without it the helper exits "must be apptainer or docker".
    env = calls[0]["provision_env"]
    assert env is not None
    assert env["COMPUTEMCP_CONTAINER_RUNTIME"] == "apptainer"
    assert env["COMPUTEMCP_STORAGE_ROOT"] == "/scratch/agent/computemcp"
    assert env["COMPUTEMCP_SYSTEM"] == "hal"


async def test_gateway_stop_runs_close_command_for_connected_target(monkeypatch):
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    monkeypatch.setattr(gw.sessions, "stop", _async_noop)
    monkeypatch.setattr(gw.backend, "close_all", _async_noop)
    conn = object()
    _connect_fake_tunnel(gw, target, conn)
    calls = _record_close(gw, monkeypatch)

    await gw.stop()

    assert len(calls) == 1
    assert calls[0]["connection"] is conn


async def test_stop_target_releases_when_tunnel_already_gone(monkeypatch):
    """A lost tunnel still releases the allocation on stop/shutdown.

    Regression: at gateway shutdown ``runtime.tunnel`` is ``None``, so
    ``_run_close_command`` skipped the close entirely and the Slurm job kept
    running until its wall clock expired.  The fix dials a short-lived route.
    """
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    # Tunnel already gone, exactly as during shutdown after a lost route.
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.tunnel = None
    calls = _record_close(gw, monkeypatch)
    fresh = _FakeTunnel(target, route="hal", local_port=0, connection=object())
    dialed = []

    async def fake_open_route_connection(t, route, connection_timeout=None):
        dialed.append((t.name, route, connection_timeout))
        return fresh

    monkeypatch.setattr(
        gw.tunnels, "open_route_connection", fake_open_route_connection
    )

    await gw.stop_target("hal")

    # The close ran even though no live tunnel connection existed.
    assert dialed == [("hal", "hal", 15.0)]
    assert len(calls) == 1
    assert calls[0]["connection"] is fresh
    assert calls[0]["tunnel_alive"] is False
    assert gw.runtimes["hal"].tunnel is None
    assert gw.runtimes["hal"].state == "disconnected"


async def test_stop_target_does_not_dial_interactive_auth_route(
    monkeypatch, caplog
):
    """An interactive_auth target is never dialed without a factor.

    The key-only route connection cannot supply the second factor, so dialing
    it would only produce a guaranteed login failure that can trip fail2ban /
    account lockout policies.  The gateway must skip the factor-less reconnect
    for such targets without raising, and log the manual cleanup hint.
    """
    import logging

    gw = make_gateway()
    target = _tunnel_target(interactive_auth=True, close_command=("scancel",))
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    # Tunnel already gone, exactly as during shutdown after a lost route.
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.tunnel = None
    calls = _record_close(gw, monkeypatch)

    dialed = []

    async def fake_open_route_connection(t, route, connection_timeout=None):
        dialed.append((t.name, route, connection_timeout))
        return _FakeTunnel(t, route=route, local_port=0, connection=object())

    monkeypatch.setattr(
        gw.tunnels, "open_route_connection", fake_open_route_connection
    )

    with caplog.at_level(logging.WARNING, logger="compute_mcp.gateway"):
        # Must not raise, and must not attempt the factor-less dial at all.
        await gw.stop_target("hal")

    assert dialed == []
    assert calls == []
    assert gw.runtimes["hal"].tunnel is None
    assert gw.runtimes["hal"].state == "disconnected"
    messages = [r.getMessage() for r in caplog.records]
    assert any(
        "needs a live authenticated route" in m
        and "manual cleanup required" in m
        for m in messages
    )


async def test_stop_target_swallows_failed_short_route_dial(monkeypatch):
    """A failing fresh-route dial is advisory: teardown still completes."""
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.tunnel = None
    calls = _record_close(gw, monkeypatch)

    async def fake_open_route_connection(t, route, connection_timeout=None):
        raise RuntimeError("login node unreachable")

    monkeypatch.setattr(
        gw.tunnels, "open_route_connection", fake_open_route_connection
    )

    # Must not raise even though the route dial failed.
    await gw.stop_target("hal")

    assert calls == []
    assert gw.runtimes["hal"].tunnel is None
    assert gw.runtimes["hal"].state == "disconnected"


async def test_stop_target_closes_short_route_when_close_command_raises(
    monkeypatch,
):
    """A short-lived route connection is still closed when the close raises.

    Regression: the ``finally`` path in ``_run_close_command`` closes the
    dialled short-lived route even when the close command itself raises.  This
    is the only path that used to leave the route connection open.
    """
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.tunnel = None

    class _RecordingConnection:
        def __init__(self):
            self.closed = False
            self.wait_closed_called = False

        def close(self):
            self.closed = True

        async def wait_closed(self):
            self.wait_closed_called = True

    conn = _RecordingConnection()
    dialed = []

    async def fake_open_route_connection(t, route, connection_timeout=None):
        dialed.append((t.name, route, connection_timeout))
        return conn

    monkeypatch.setattr(
        gw.tunnels, "open_route_connection", fake_open_route_connection
    )

    async def boom_close_command(target, route, connection=None, **kwargs):
        raise RuntimeError("close boom")

    monkeypatch.setattr(gw.tunnels, "run_close_command", boom_close_command)

    # Must not raise even though the close command itself raised.
    await gw.stop_target("hal")

    assert dialed == [("hal", "hal", 15.0)]
    assert conn.closed is True
    assert conn.wait_closed_called is True
    assert gw.runtimes["hal"].tunnel is None
    assert gw.runtimes["hal"].state == "disconnected"


async def test_apply_config_removal_does_not_run_close_command(monkeypatch):
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    conn = object()
    _connect_fake_tunnel(gw, target, conn)
    calls = _record_close(gw, monkeypatch)

    new_config = dataclasses.replace(
        gw.config, targets={"gpu03": gw.config.targets["gpu03"]}
    )
    report = await gw.apply_config(new_config)

    assert report["removed"] == ["hal"]
    # Removing a target by config reload must not release the allocation.
    assert calls == []


async def test_close_command_skipped_without_live_connection(monkeypatch, caplog):
    """Without a live tunnel the gateway attempts a short-lived route.

    On main ``_run_close_command`` returned immediately when ``tunnel`` was
    ``None``, leaking the allocation at shutdown.  The fix dials a fresh route;
    here that dial fails (bogus key), so the close is still skipped but only
    because the advisory dial failed, and teardown completes.
    """
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].tunnel = None
    calls = _record_close(gw, monkeypatch)

    with caplog.at_level("WARNING"):
        result = await gw.stop_target("hal")

    # The close was not invoked because the short-lived route dial failed.
    assert calls == []
    assert "close_command route failed" in caplog.text
    assert result["state"] == "disconnected"


async def test_failing_close_command_still_stops(monkeypatch, caplog):
    gw, target = _close_gateway()
    monkeypatch.setattr(gw.backend, "disconnect", _async_noop)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)
    _connect_fake_tunnel(gw, target, object())
    calls = _record_close(gw, monkeypatch, boom=True)

    with caplog.at_level("WARNING"):
        result = await gw.stop_target("hal")

    assert len(calls) == 1
    assert "close_command failed" in caplog.text
    assert result["state"] == "disconnected"


async def test_failing_close_command_aborts_refresh(monkeypatch):
    from compute_mcp.tunnel import TunnelError

    gw, target = _close_gateway()
    rec = {"calls": []}
    _install_fake_reprovision(monkeypatch, gw, rec)
    live = _connect_fake_tunnel(gw, target, object())
    _record_close(gw, monkeypatch, boom=True)

    with pytest.raises(TunnelError, match="close_command failed: close boom"):
        await gw.refresh_target("hal")

    assert rec["calls"] == []
    assert gw.runtimes["hal"].tunnel is None
    assert live.stopped
    assert gw.runtimes["hal"].state == "failed"
    assert "close boom" in gw.runtimes["hal"].last_error


async def test_factor_not_leaked_on_route_dial_failure(monkeypatch, caplog):
    from compute_mcp.tunnel import TunnelError

    gw, _ = _interactive_gateway()

    async def boom(target, on_route=None, transport=None, factor=None):
        raise TunnelError("all routes failed")

    monkeypatch.setattr(gw.tunnels, "connect", boom)
    with caplog.at_level("DEBUG"):
        with pytest.raises(TunnelError):
            await gw.connect_target("hal", factor="TOP-SECRET")
    assert "TOP-SECRET" not in caplog.text
    assert gw.runtimes["hal"].last_error is not None
    assert "TOP-SECRET" not in gw.runtimes["hal"].last_error
    assert "TOP-SECRET" not in json.dumps(gw.public_status("hal"))


# ============================================================================
# Slurm allocation: provision env, plan signature, preview, refresh gating
# ============================================================================

def _allocation_target(name="hal", **overrides):
    from compute_mcp.config import (
        AllocationConfig,
        ContainerConfig,
        NodeConfig,
        SlurmConfig,
        SlurmStageConfig,
    )

    kwargs = {
        "name": name,
        "user": "agent",
        "transport": TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        ),
        "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        "node": NodeConfig(cpus=24, gpus=4, memory="378000M"),
        "allocation": AllocationConfig(single_node="gpu-proportional"),
        "slurm": SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"ntasks-per-node": 1},
                mapping={"nodes": "nodes", "gpus-per-node": "gres"},
            ),
            srun=SlurmStageConfig(),
        ),
        "container": ContainerConfig(
            runtime="apptainer",
            image="docker://ubuntu:24.04",
            gpus=("nvidia",),
            sandbox=True,
        ),
    }
    kwargs.update(overrides)
    return TargetConfig(**kwargs)


def _allocation_gateway(**target_overrides):
    """Gateway whose `hal` carries a full allocation/container description."""
    gw = make_gateway()
    target = _allocation_target(**target_overrides)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    return gw, target


def test_build_provision_env_includes_derived_public_key_for_bundle(tmp_path):
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.config import BundleConfig, ContainerConfig
    from compute_mcp.config import TransportConfig as TR
    from compute_mcp.gateway import build_provision_env

    key = tmp_path / "id_ed25519"
    key.write_text("PRIVATE\n")
    (tmp_path / "id_ed25519.pub").write_text("ssh-ed25519 AAAA test@host\n")
    target = _allocation_target(
        client_key=str(key),
        transport=TR(kind="tunnel", ssh_targets=("hal",), remote_port=2222),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(source="computemcp-container"),
    )
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert env["COMPUTEMCP_SSH_PUBLIC_KEY"] == "ssh-ed25519 AAAA test@host"


def test_build_provision_env_omits_public_key_without_bundle(tmp_path):
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.gateway import build_provision_env

    key = tmp_path / "id_ed25519"
    key.write_text("PRIVATE\n")
    (tmp_path / "id_ed25519.pub").write_text("ssh-ed25519 AAAA test@host\n")
    target = _allocation_target(client_key=str(key))
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert "COMPUTEMCP_SSH_PUBLIC_KEY" not in env


def test_build_provision_env_joins_bundle_provision_env(tmp_path):
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.config import BundleConfig, ContainerConfig
    from compute_mcp.config import TransportConfig as TR
    from compute_mcp.gateway import build_provision_env

    key = tmp_path / "id_ed25519"
    key.write_text("PRIVATE\n")
    (tmp_path / "id_ed25519.pub").write_text("ssh-ed25519 AAAA test@host\n")
    target = _allocation_target(
        client_key=str(key),
        transport=TR(kind="tunnel", ssh_targets=("hal",), remote_port=2222),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(
            source="computemcp-container",
            provision_env=("module load apptainer", "source /etc/profile.d/spack.sh"),
        ),
    )
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert env["COMPUTEMCP_PROVISION_ENV"] == (
        "module load apptainer\nsource /etc/profile.d/spack.sh"
    )


def test_build_provision_env_provision_env_absent_without_bundle():
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.gateway import build_provision_env

    target = _allocation_target()
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert "COMPUTEMCP_PROVISION_ENV" not in env


def test_env_configured_includes_bundle_only_target():
    from compute_mcp.config import BundleConfig, ContainerConfig
    from compute_mcp.config import TargetConfig as TC
    from compute_mcp.config import TransportConfig as TR

    target = TC(
        name="b",
        user="agent",
        transport=TR(kind="tunnel", ssh_targets=("b",)),
        client_key="/home/user/.ssh/key",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        container=ContainerConfig(runtime="apptainer", storage_root="/scratch/b"),
        bundle=BundleConfig(source="computemcp-container"),
    )
    assert Gateway._env_configured(target) is True


def test_build_provision_env_exact_contract():
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.gateway import build_provision_env

    target = _allocation_target()
    plan = compute_plan(target, {"gpus-per-node": 2})
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert env["COMPUTEMCP_SYSTEM"] == "hal"
    assert env["COMPUTEMCP_NODES"] == "1"
    assert env["COMPUTEMCP_MAX_NODES"] == "1"
    assert env["COMPUTEMCP_CPUS_PER_NODE"] == "12"
    assert env["COMPUTEMCP_GPUS_PER_NODE"] == "2"
    assert env["COMPUTEMCP_MEMORY_PER_NODE_MIB"] == "189000"
    assert env["COMPUTEMCP_EXCLUSIVE"] == "false"
    assert env["COMPUTEMCP_MODE"] == "gpu-proportional"
    assert env["COMPUTEMCP_SBATCH_ARGS"] == "\n".join(sbatch)
    assert env["COMPUTEMCP_SRUN_ARGS"] == ""
    assert env["COMPUTEMCP_CONTAINER_RUNTIME"] == "apptainer"
    assert env["COMPUTEMCP_IMAGE"] == "docker://ubuntu:24.04"
    assert env["COMPUTEMCP_STORAGE_ROOT"] == ""
    assert env["COMPUTEMCP_GPU_VENDORS"] == "nvidia"
    assert env["COMPUTEMCP_HOST_HOME"] == ""
    assert env["COMPUTEMCP_SANDBOX"] == "true"
    # The build location defaults to the login/head node.
    assert env["COMPUTEMCP_BUILD_LOCATION"] == "login"
    # The container hop dials this account; the helper creates/AllowUsers it.
    assert env["COMPUTEMCP_SSH_USER"] == "ubuntu"


def test_build_provision_env_carries_explicit_max_nodes():
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.config import AllocationConfig
    from compute_mcp.gateway import build_provision_env

    target = _allocation_target(
        allocation=AllocationConfig(
            single_node="gpu-proportional", max_nodes=4
        )
    )
    plan = compute_plan(target, {"nodes": 2})
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert env["COMPUTEMCP_NODES"] == "2"
    assert env["COMPUTEMCP_MAX_NODES"] == "4"


def test_build_provision_env_emits_container_user_override():
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.gateway import build_provision_env

    target = _allocation_target(container_user="dev")
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert env["COMPUTEMCP_SSH_USER"] == "dev"


def test_build_provision_env_emits_compute_build_location():
    """An explicit compute-node build location reaches the provisioner."""
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.config import ContainerConfig
    from compute_mcp.gateway import build_provision_env

    target = _allocation_target(
        container=ContainerConfig(
            runtime="apptainer",
            storage_root="/scratch/agent/computemcp",
            build_location="compute",
        )
    )
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert env["COMPUTEMCP_BUILD_LOCATION"] == "compute"


def test_build_provision_env_build_location_defaults_to_login():
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.gateway import build_provision_env

    target = _allocation_target()
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    env = build_provision_env(target, plan, sbatch, srun)
    assert env["COMPUTEMCP_BUILD_LOCATION"] == "login"


def test_build_provision_env_omits_container_user_without_container():
    """A plain target with no container/bundle does not emit the key."""
    from compute_mcp.allocation import ResolvedPlan
    from compute_mcp.config import TargetConfig, TransportConfig
    from compute_mcp.gateway import build_provision_env

    target = TargetConfig(
        name="bare",
        user="rwidera",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    env = build_provision_env(target, ResolvedPlan(nodes=1), (), ())
    assert "COMPUTEMCP_SSH_USER" not in env


def test_target_provision_env_emits_container_user():
    """The fallback helper emits the same key/value as build_provision_env."""
    gw = make_gateway()

    def _boom(target, overrides):
        raise ValueError("no allocation")

    gw._resolve_allocation = _boom
    assert (
        gw._target_provision_env(_allocation_target(container_user="dev"))[
            "COMPUTEMCP_SSH_USER"
        ]
        == "dev"
    )
    assert (
        gw._target_provision_env(_allocation_target())["COMPUTEMCP_SSH_USER"]
        == "ubuntu"
    )


def test_build_provision_env_empty_args_and_missing_plan_values():
    from compute_mcp.allocation import ResolvedPlan
    from compute_mcp.config import TargetConfig, TransportConfig
    from compute_mcp.gateway import build_provision_env

    target = TargetConfig(
        name="bare",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    plan = ResolvedPlan(nodes=1)
    env = build_provision_env(target, plan, (), ())
    assert env["COMPUTEMCP_SYSTEM"] == "bare"
    assert env["COMPUTEMCP_NODES"] == "1"
    assert env["COMPUTEMCP_CPUS_PER_NODE"] == ""
    assert env["COMPUTEMCP_GPUS_PER_NODE"] == ""
    assert env["COMPUTEMCP_MEMORY_PER_NODE_MIB"] == ""
    assert env["COMPUTEMCP_EXCLUSIVE"] == "false"
    assert env["COMPUTEMCP_SBATCH_ARGS"] == ""
    assert env["COMPUTEMCP_SRUN_ARGS"] == ""
    assert env["COMPUTEMCP_CONTAINER_RUNTIME"] == ""
    assert env["COMPUTEMCP_STORAGE_ROOT"] == ""
    assert env["COMPUTEMCP_IMAGE"] == ""
    assert env["COMPUTEMCP_GPU_VENDORS"] == ""
    assert env["COMPUTEMCP_HOST_HOME"] == ""
    assert env["COMPUTEMCP_SANDBOX"] == "false"


def test_build_provision_env_docker_cpu_default_and_explicit():
    """Unconfigured Docker omits the CPU cap; explicit and Slurm values remain."""
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.config import ContainerConfig
    from compute_mcp.gateway import build_provision_env

    unconfigured = _allocation_target(
        node=None,
        allocation=None,
        slurm=None,
        container=ContainerConfig(
            runtime="docker", storage_root="/scratch/agent/computemcp"
        ),
    )
    plan = compute_plan(unconfigured)
    assert plan.cpus_per_node is None
    sbatch, srun = render_args(unconfigured, plan)
    env = build_provision_env(unconfigured, plan, sbatch, srun)
    assert env["COMPUTEMCP_CPUS_PER_NODE"] == ""
    assert env["COMPUTEMCP_CONTAINER_CPUS"] == ""

    limited = _allocation_target(
        node=None,
        allocation=None,
        slurm=None,
        container=ContainerConfig(
            runtime="docker",
            storage_root="/scratch/agent/computemcp",
            cpus=8,
        ),
    )
    plan = compute_plan(limited)
    sbatch, srun = render_args(limited, plan)
    env = build_provision_env(limited, plan, sbatch, srun)
    assert env["COMPUTEMCP_CPUS_PER_NODE"] == ""
    assert env["COMPUTEMCP_CONTAINER_CPUS"] == "8"

    slurm_target = _allocation_target(
        container=ContainerConfig(
            runtime="docker",
            storage_root="/scratch/agent/computemcp",
            cpus=8,
        ),
    )
    plan = compute_plan(slurm_target)
    assert plan.cpus_per_node is not None
    sbatch, srun = render_args(slurm_target, plan)
    env = build_provision_env(slurm_target, plan, sbatch, srun)
    assert env["COMPUTEMCP_CONTAINER_CPUS"] == ""
    assert env["COMPUTEMCP_CPUS_PER_NODE"] == str(plan.cpus_per_node)


def test_build_provision_env_rejects_null_and_carriage_return_in_values():
    """CR must be refused alongside NUL in every provision-env value (the
    NUL-only check left a CR-in-value shell-line-smuggling hole)."""
    from compute_mcp.allocation import ResolvedPlan
    from compute_mcp.config import ConfigError, TargetConfig, TransportConfig
    from compute_mcp.gateway import build_provision_env

    target = TargetConfig(
        name="bare",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    plan = ResolvedPlan(nodes=1)
    for bad_sbatch, bad_srun in (
        ("x\0y", ()),
        ("x\ry", ()),
    ):
        with pytest.raises(ConfigError, match="COMPUTEMCP_SBATCH_ARGS"):
            build_provision_env(target, plan, bad_sbatch, bad_srun)
    # A CR smuggled into the srun deck is refused just as thoroughly.
    with pytest.raises(ConfigError, match="COMPUTEMCP_SRUN_ARGS"):
        build_provision_env(target, plan, (), ("x\ry",))


def test_build_provision_env_allows_newlines_in_arg_decks():
    """Newlines are the intentional delimiter of the two ARGS decks and must
    NOT be refused; only NUL and CR are."""
    from compute_mcp.allocation import ResolvedPlan
    from compute_mcp.config import TargetConfig, TransportConfig
    from compute_mcp.gateway import build_provision_env

    target = TargetConfig(
        name="bare",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    plan = ResolvedPlan(nodes=1)
    env = build_provision_env(target, plan, ("--nodes=2", "--gres=gpu:1"), ("--overlap",))
    assert env["COMPUTEMCP_SBATCH_ARGS"] == "--nodes=2\n--gres=gpu:1"
    assert env["COMPUTEMCP_SRUN_ARGS"] == "--overlap"


async def test_connect_with_invalid_override_leaves_state_failed_not_connecting():
    """A connect with a bad --set override on an allocation target must not
    leave the runtime wedged in state=='connecting'; last_error records what
    failed and the exception propagates (mapped to 400 at the HTTP layer)."""
    gw, target = _allocation_gateway()
    rt = gw.runtimes["hal"]
    assert rt.state == "disconnected"
    with pytest.raises(ConfigError, match="unknown --set key"):
        await gw.connect_target("hal", overrides={"bogus": 1})
    # The regression: state must NOT be "connecting" after a failed connect.
    assert rt.state != "connecting"
    assert rt.state in ("failed", "disconnected")
    assert "unknown --set key" in (rt.last_error or "")


async def test_connect_with_invalid_override_propagates_on_http_endpoint(monkeypatch):
    """The HTTP edge maps the same ConfigError to a 400 and leaves the
    runtime in a terminal error state, not "connecting"."""
    gw, target = _allocation_gateway()
    rt = gw.runtimes["hal"]
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/targets/hal/connect", headers=auth("alpaka-token"),
            json={"set": {"bogus": 1}},
        )
        assert resp.status == 400
    finally:
        await client.close()
    assert rt.state != "connecting"
    assert rt.state in ("failed", "disconnected")
    assert rt.last_error and "unknown --set key" in rt.last_error


def test_plan_signature_stability_and_none():
    from compute_mcp.gateway import plan_signature

    summary = {
        "plan": {
            "nodes": 2,
            "cpus_per_node": 16,
            "gpus_per_node": 1,
            "memory_per_node_mib": 94500,
            "exclusive": False,
            "mode": "full",
        }
    }
    assert plan_signature(summary) == (2, 16, 1, 94500, False, "full")
    assert plan_signature(summary) == plan_signature(dict(summary))
    assert plan_signature(None) is None
    assert plan_signature({"plan": {}}) == (None, None, None, None, None, None)


def test_preview_target_without_override_on_disconnected_target():
    gw, target = _allocation_gateway()
    assert gw.runtimes["hal"].state == "disconnected"
    result = gw.preview_target("hal")
    assert result["target"] == "hal"
    assert result["connected"] is False
    assert "needs_refresh" not in result
    planned = result["planned"]["plan"]
    assert planned["gpus_per_node"] == 1
    assert planned["cpus_per_node"] == 6
    assert planned["memory_per_node_mib"] == 94500
    assert result["sbatch_args"]
    assert result["srun_args"] == []
    assert result["provision_env"]["COMPUTEMCP_NODES"] == "1"


def test_preview_connected_target_with_differing_override_needs_refresh():
    """A preview that differs from the active allocation requires a refresh."""
    gw, target = _allocation_gateway()

    # Manually wire a connected runtime via the real resolution path:
    rt = gw.runtimes["hal"]
    from compute_mcp.allocation import plan_summary

    plan, _ = gw._resolve_allocation(target, None)
    rt.state = "connected"
    rt.resolved_plan = plan_summary(target, plan)
    rt.resolved_overrides = dict(plan.overrides)

    # Same effective settings: no refresh flag.
    result = gw.preview_target("hal")
    assert result["connected"] is True
    assert "needs_refresh" not in result

    # Differing settings: flagged.
    result = gw.preview_target("hal", overrides={"gpus-per-node": 2})
    assert result["needs_refresh"] is True
    assert "target-refresh" in result["warning"]
    assert result["planned"]["plan"]["gpus_per_node"] == 2

    # The preview must never disturb the retained allocation.
    assert rt.state == "connected"
    assert rt.resolved_plan["plan"]["gpus_per_node"] == 1

def test_validate_config_allocations_rejects_conflicting_config():
    """A gateway must not start with a mapping/manual conflict in any target."""
    from compute_mcp.config import ConfigError
    from compute_mcp.config import (
        GatewayConfig as GwCfg,
        ServerConfig,
        SessionConfig,
        SSHConfig as SshCfg,
        SlurmConfig,
        SlurmStageConfig,
    )
    from compute_mcp.gateway import validate_config_allocations

    base = GwCfg(
        server=ServerConfig(),
        ssh=SshCfg(),
        sessions=SessionConfig(),
        targets={
            "hal": TargetConfig(
                name="hal",
                user="agent",
                transport=TransportConfig(
                    kind="direct", remote_host="127.0.0.1", remote_port=9
                ),
                host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
            )
        },
        clients={
            "admin": ClientConfig(
                client_id="admin", token_sha256=hash_token("admin-token"),
                allow_all=True, admin=True,
            )
        },
    )
    validate_config_allocations(base)

    bad_target = dataclasses.replace(
        base.targets["hal"],
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"mem": "64G"}, mapping={"memory-per-node": "mem"}
            ),
            srun=SlurmStageConfig(),
        ),
    )
    bad = dataclasses.replace(base, targets={"hal": bad_target})
    with pytest.raises(ConfigError, match="conflicts"):
        validate_config_allocations(bad)
    # Gateway construction fails closed on the same config.
    with pytest.raises(ConfigError, match="conflicts"):
        Gateway(bad)


async def test_http_preview_endpoint_returns_plan_and_needs_refresh(monkeypatch):
    gw, target = _allocation_gateway()
    rt = gw.runtimes["hal"]
    from compute_mcp.allocation import plan_summary

    plan, _ = gw._resolve_allocation(target, None)
    rt.state = "connected"
    rt.resolved_plan = plan_summary(target, plan)
    rt.resolved_overrides = dict(plan.overrides)

    client = await make_client(gw)
    try:
        # Plain preview of the active settings: no refresh required.
        resp = await client.post(
            "/v1/targets/hal/preview", headers=auth("alpaka-token"), json={
                "set": {"gpus-per-node": 1}
            }
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["connected"] is True
        assert "needs_refresh" not in body
        assert body["planned"]["plan"]["gpus_per_node"] == 1

        # A different effective request flags the refresh.
        resp = await client.post(
            "/v1/targets/hal/preview", headers=auth("alpaka-token"), json={
                "set": {"gpus-per-node": 2}
            }
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["needs_refresh"] is True
        assert "COMPUTEMCP_SBATCH_ARGS" in body["provision_env"]

        # Unknown override keys are a 400 (allocation layer validation).
        resp = await client.post(
            "/v1/targets/hal/preview", headers=auth("alpaka-token"), json={
                "set": {"bogus": 1}
            }
        )
        assert resp.status == 400

        # A non-object "set" is a 400.
        resp = await client.post(
            "/v1/targets/hal/preview", headers=auth("alpaka-token"), json={
                "set": [1]
            }
        )
        assert resp.status == 400
    finally:
        await client.close()


async def test_connect_with_overrides_on_connected_target_warns_and_keeps_allocation(monkeypatch):
    """connect with differing overrides on a live target must not swap it."""
    gw, target = _allocation_gateway()
    rec = {"dials": 0, "teardowns": 0}

    class _Tunnel:
        def __init__(self, connection):
            self.connection = connection

        def is_alive(self):
            return True

        async def stop(self):
            rec["teardowns"] += 1

    async def fake_connect(t, on_route=None, transport=None, factor=None, **kwargs):
        rec["dials"] += 1
        raise AssertionError("a connect on a live target must not dial")

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    rt = gw.runtimes["hal"]
    rt.tunnel = _Tunnel(connection=object())
    rt.active_route = "hal"
    rt.local_port = 31990
    from compute_mcp.allocation import plan_summary

    plan, _ = gw._resolve_allocation(target, None)
    rt.state = "connected"
    rt.resolved_plan = plan_summary(target, plan)
    rt.resolved_overrides = dict(plan.overrides)

    # Same effective settings: plain no-op (defaults_used is not stable per
    # request, but the effective request tuple is, so no refresh is flagged).
    result = await gw.connect_target("hal", overrides={"gpus-per-node": 1})
    assert result["state"] == "connected"
    assert result["needs_refresh"] is False

    # Different settings: warning, no dial, no teardown.
    result = await gw.connect_target("hal", overrides={"gpus-per-node": 2})
    assert result["state"] == "connected"
    assert result["needs_refresh"] is True
    assert "target-refresh" in result.get("warning", "")
    assert rec == {"dials": 0, "teardowns": 0}



# ============================================================================
# --bootstrap dispatch (setup wizard, no server start)
# ============================================================================

def test_parser_accepts_bootstrap_flags():
    from compute_mcp.gateway import build_parser

    parser = build_parser()
    args = parser.parse_args(["--bootstrap", "--config-dir", "/tmp/cfg", "--force"])
    assert args.bootstrap is True
    assert args.config_dir == "/tmp/cfg"
    assert args.force is True
    args = parser.parse_args(["--bootstrap", "--non-interactive"])
    assert args.non_interactive is True
    assert args.config_version == 2
    args = parser.parse_args(["--bootstrap", "--config-version", "2"])
    assert args.config_version == 2
    for bad in ("1", "3"):
        with pytest.raises(SystemExit):
            parser.parse_args(["--bootstrap", "--config-version", bad])


def test_bootstrap_dispatches_to_setup(monkeypatch, tmp_path):
    import compute_mcp.gateway as gateway_mod
    import compute_mcp.setup as setup_mod

    seen = {}

    def fake_run_bootstrap(
        config_path, *, force=False, wizard=None, config_version=None
    ):
        seen["path"] = str(config_path)
        seen["force"] = force
        seen["terminal"] = wizard.terminal if wizard is not None else None
        seen["config_version"] = config_version
        return 0

    def explode(*a, **k):  # the server must never start
        raise AssertionError("gateway server must not start during --bootstrap")

    monkeypatch.setattr(setup_mod, "run_bootstrap", fake_run_bootstrap)
    monkeypatch.setattr(gateway_mod, "_amain", explode)

    rc = gateway_mod.main(["--bootstrap", "--config-dir", str(tmp_path)])
    assert rc == 0
    assert seen["path"] == str(tmp_path / "config.toml")
    assert seen["force"] is False
    assert seen["config_version"] == 2
    # Without --non-interactive the wizard's terminal state follows isatty().
    assert seen["terminal"] in (True, False)

    rc = gateway_mod.main(
        ["--bootstrap", "--config-dir", str(tmp_path), "--config-version", "2"]
    )
    assert rc == 0
    assert seen["config_version"] == 2


def test_bootstrap_non_interactive_disables_terminal(monkeypatch, tmp_path):
    import compute_mcp.gateway as gateway_mod
    import compute_mcp.setup as setup_mod

    seen = {}

    def fake_run_bootstrap(
        config_path, *, force=False, wizard=None, config_version=None
    ):
        seen["terminal"] = wizard.terminal
        seen["config_version"] = config_version
        return 0

    monkeypatch.setattr(setup_mod, "run_bootstrap", fake_run_bootstrap)
    rc = gateway_mod.main(
        ["--bootstrap", "--config-dir", str(tmp_path), "--non-interactive"]
    )
    assert rc == 0
    assert seen["terminal"] is False
    assert seen["config_version"] == 2


def test_bootstrap_abort_returns_2(monkeypatch, tmp_path):
    import compute_mcp.gateway as gateway_mod
    import compute_mcp.setup as setup_mod

    def fake_run_bootstrap(
        config_path, *, force=False, wizard=None, config_version=None
    ):
        raise setup_mod.WizardAbort("stop")

    monkeypatch.setattr(setup_mod, "run_bootstrap", fake_run_bootstrap)
    rc = gateway_mod.main(["--bootstrap", "--config-dir", str(tmp_path)])
    assert rc == 2


def test_bootstrap_config_version_2_generates_loadable_v2_config(
    monkeypatch, tmp_path
):
    import compute_mcp.gateway as gateway_mod
    import compute_mcp.setup as setup_mod
    from compute_mcp.config import load_config

    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps(["127.0.0.1", "2222", "n", "n"]))
    monkeypatch.setenv(setup_mod.SETUP_ANSWERS_ENV, str(answers))
    rc = gateway_mod.main(
        [
            "--bootstrap",
            "--config-dir",
            str(tmp_path),
            "--non-interactive",
            "--config-version",
            "2",
        ]
    )
    assert rc == 0
    config_path = tmp_path / "config.toml"
    assert "config-version = 2" in config_path.read_text()
    cfg = load_config(config_path)
    assert cfg.config_version == 2


def test_bootstrap_malformed_answers_file_returns_2_without_writes(
    monkeypatch, tmp_path, capsys
):
    import compute_mcp.gateway as gateway_mod
    import compute_mcp.setup as setup_mod

    bad = tmp_path / "bad-answers.json"
    bad.write_text('{"answers": [', encoding="utf-8")
    monkeypatch.setenv(setup_mod.SETUP_ANSWERS_ENV, str(bad))
    out_dir = tmp_path / "out"
    rc = gateway_mod.main(
        [
            "--bootstrap",
            "--config-dir",
            str(out_dir),
            "--non-interactive",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 2
    assert "bootstrap:" in captured.err
    assert "not valid JSON" in captured.err
    assert not (out_dir / "config.toml").exists()
    assert not (out_dir / "tokens.toml").exists()


# ============================================================================
# Bundle target provisioning idempotency ("setup if needed / start if not
# running / connect")
# ============================================================================
def _bundle_target(**overrides):
    """A bundle-only target with a container block: no provision_command."""
    from compute_mcp.config import BundleConfig, ContainerConfig

    base = _tunnel_target(
        container=ContainerConfig(runtime="docker", storage_root="/scratch/hal"),
        bundle=BundleConfig(source="computemcp-container"),
    )
    if overrides:
        base = dataclasses.replace(base, **overrides)
    return base


def test_bundle_target_without_provision_command_uses_helper_argv():
    """A bundle target needs no provision_command: the argv is the deployed helper."""
    from compute_mcp.bundle import provision_argv, public_key_for

    target = _bundle_target()
    assert target.provision_command == ()
    argv = provision_argv(target, "provision")
    assert argv and argv[0] == "bash"
    assert argv[-1] == "submit"
    assert "computemcp-provision.sh" in argv[1]
    # It is the helper, not an empty argv, that makes the tunnel gate run.
    assert argv != (
        target.provision_command
    )


def test_bundle_only_target_resolves_allocation_without_node_block():
    """Container+bundle with no node/allocation/slurm still resolves an env."""
    from compute_mcp.gateway import Gateway, build_provision_env

    gw = make_gateway()
    target = _bundle_target()
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    assert Gateway._env_configured(target) is True
    plan, env = gw._resolve_allocation(target, None)
    assert plan is not None
    # An empty provision-env is a no-op, but the key is present for a bundle.
    assert env["COMPUTEMCP_PROVISION_ENV"] == ""
    assert env["COMPUTEMCP_CONTAINER_RUNTIME"] == "docker"


async def test_target_connect_provisions_then_reuses(monkeypatch):
    """connect_target provisions once; a second call reuses the live tunnel.

    This is the build-if-needed / start-if-not-running / connect contract: the
    first connect goes through the provision path (which runs the helper), a
    second connect while still connected must not re-run provisioning.
    """
    gw = make_gateway()
    target = _bundle_target()
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    calls = {"connect": 0}

    async def fake_connect(target, on_route=None, factor=None, **kwargs):
        calls["connect"] += 1
        return _FakeTunnel(
            target, route="hal", local_port=32000,
            provisioned_endpoint=("127.0.0.1", 2222),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)

    first = await gw.connect_target("hal")
    assert first["state"] == "connected"
    assert calls["connect"] == 1

    second = await gw.connect_target("hal")
    assert second["state"] == "connected"
    # Reuse: an already-connected target must not be provisioned again.
    assert calls["connect"] == 1

    assert gw.public_status("hal")["provisioned_endpoint"] == "127.0.0.1:2222"


# ============================================================================
# Endpoint lifecycle hardening on connect/refresh.  A container restart can
# change the published SSH port; a refresh re-provisions to the new endpoint.
# The runtime must track the latest successful provision and a reconnect must
# dial the NEW port, not the cached connection's stale one.
# ============================================================================


def _endpoint_gateway(kind="tunnel", **target_overrides):
    """A provision-capable target (non-Slurm docker shape) wired into the gw."""
    gw = make_gateway()
    if kind == "tunnel":
        base = _tunnel_target(provision_command=("printf", "127.0.0.1:3010\n"))
    elif kind == "direct":
        base = TargetConfig(
            name="hal",
            user="agent",
            transport=TransportConfig(
                kind="direct", remote_host="127.0.0.1", remote_port=3010
            ),
            provision_command=("printf", "127.0.0.1:3010\n"),
            host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        )
    else:
        raise ValueError(kind)
    final = dataclasses.replace(base, **target_overrides) if target_overrides else base
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": final}
    )
    return gw, final


def _wire_refresh_noops(gw, monkeypatch):
    """Null out close_command / sessions during a refresh so it stays pure.

    ``backend.disconnect`` is deliberately left real: dropping the cached
    container connection is part of the live-refresh contract these tests pin.
    """
    monkeypatch.setattr(gw.tunnels, "run_close_command", _async_noop_kw)
    monkeypatch.setattr(gw.sessions, "close_for_target", _async_noop_kw)


async def test_stop_locked_clears_provisioned_endpoint(monkeypatch):
    """Tearing down a connected tunnel drops the retained endpoint.

    A later reconnect that skips re-provision must not dial the previous
    (possibly re-published) container port.
    """
    gw, _ = _endpoint_gateway()
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].active_route = "hal"
    gw.runtimes["hal"].local_port = 31000
    gw.runtimes["hal"].provisioned_endpoint = "127.0.0.1:3010"
    gw.runtimes["hal"].tunnel = _FakeTunnel(
        gw.config.targets["hal"], route="hal", local_port=31000,
        provisioned_endpoint=("127.0.0.1", 3010),
    )

    await gw._stop_locked("hal")

    assert gw.runtimes["hal"].state == "disconnected"
    assert gw.runtimes["hal"].provisioned_endpoint is None
    assert gw.runtimes["hal"].local_port is None


async def test_connect_locked_reprovisions_and_updates_endpoint(monkeypatch):
    """A re-connect / re-provision overwrites a stale runtime.endpoint with
    the fresh tunnel endpoints, even when the old one was non-None."""
    gw, target = _endpoint_gateway()
    # A previous provision left this endpoint behind.
    gw.runtimes["hal"].provisioned_endpoint = "127.0.0.1:3010"
    runtime = gw.runtimes["hal"]

    async def fake_connect(target2, on_route=None, factor=None, **kwargs):
        return _FakeTunnel(
            target2, route="hal", local_port=31000,
            provisioned_endpoint=("10.0.0.9", 9001),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    await gw._connect_locked(target, runtime)

    # The freshly resolved endpoint is authoritative.
    assert runtime.provisioned_endpoint == "10.0.0.9:9001"
    assert runtime.state == "connected"


async def test_refresh_reprovisions_and_dials_new_tunnel_forward(monkeypatch):
    """Tunnel target: an endpoint-changing refresh reuses the old loopback
    forward port while re-provisioning the NEW published endpoint on the
    retained connection.
    """
    gw, target = _endpoint_gateway(kind="tunnel")

    async def fake_connect(t2, on_route=None, factor=None, **kwargs):
        return _FakeTunnel(
            t2, route="hal", local_port=31000,
            provisioned_endpoint=("127.0.0.1", 3010), connection=object(),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    _wire_refresh_noops(gw, monkeypatch)

    result1 = await gw.connect_target("hal")
    assert result1["provisioned_endpoint"] == "127.0.0.1:3010"
    assert gw.runtimes["hal"].local_port == 31000

    dialed = []

    async def fake_conn(t, host, port, prompter=None):
        dialed.append((host, port))
        return f"CONN-{host}-{port}"

    monkeypatch.setattr(gw.backend, "connection", fake_conn)
    await gw._open_container_conn("hal")
    assert dialed == [("127.0.0.1", 31000)]
    dialed.clear()

    rec = {"calls": []}
    _install_fake_reprovision(
        monkeypatch, gw, rec, endpoint=("127.0.0.1", 9501)
    )
    result2 = await gw.refresh_target("hal")
    assert result2["state"] == "connected"
    assert result2["provisioned_endpoint"] == "127.0.0.1:9501"
    # The old loopback port is reused; the forward now targets the new port.
    assert gw.runtimes["hal"].local_port == 31000
    assert rec["calls"][0]["local_port"] == 31000
    await gw._open_container_conn("hal")
    assert dialed == [("127.0.0.1", 31000)]


async def test_refresh_drops_cached_container_conn_real_backend(monkeypatch):
    """502 guard, tunnel target, production cache.

    After an exec caches a container connection on the current loopback
    forward, a refresh re-provisions to a NEW published port on the retained
    connection.  The next exec must NOT be handed the cached connection dialled
    through the old destination: the live refresh drops it explicitly, so the
    next exec dials the re-established forward.
    """
    from compute_mcp.ssh_backend import SSHBackend

    gw, target = _endpoint_gateway(kind="tunnel")

    async def fake_connect(t2, on_route=None, factor=None, **kwargs):
        return _FakeTunnel(
            t2, route="hal", local_port=31000,
            provisioned_endpoint=("127.0.0.1", 3010), connection=object(),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    _wire_refresh_noops(gw, monkeypatch)

    # Track each real dial through the production SSHBackend._dial.
    dialed = []
    minted = []

    class _ConnStub:
        def __init__(self, n):
            self.n = n
            self._closed = False

        def is_closed(self):
            return self._closed

        def close(self):
            self._closed = True

        async def wait_closed(self):
            return None

    async def fake_dial(self, tgt, host, port, prompter=None, passphrase=None, username=None):
        dialed.append((host, port))
        conn = _ConnStub(len(minted))
        minted.append(conn)
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    assert isinstance(gw.backend, SSHBackend)  # exercise the real cache

    result1 = await gw.connect_target("hal")
    assert result1["provisioned_endpoint"] == "127.0.0.1:3010"

    # First exec opens+gates the cached container connection on forward 31000.
    _, first_conn = await gw._open_container_conn("hal")
    assert dialed == [("127.0.0.1", 31000)]
    assert first_conn is minted[0]

    # Refresh while the cached connection is still "live": the retained
    # connection re-provisions to published port 3500.  The old cache entry
    # must be dropped so the next exec cannot reuse it.
    rec = {"calls": []}
    _install_fake_reprovision(
        monkeypatch, gw, rec, endpoint=("127.0.0.1", 3500)
    )
    result2 = await gw.refresh_target("hal")
    assert result2["state"] == "connected"
    assert result2["provisioned_endpoint"] == "127.0.0.1:3500"

    # Second exec: a fresh dial on the reused loopback port, and a NEW
    # connection object (the cached one was invalidated, not returned).
    _, second_conn = await gw._open_container_conn("hal")
    assert dialed == [("127.0.0.1", 31000), ("127.0.0.1", 31000)]
    assert second_conn is minted[1]
    assert second_conn is not first_conn
    # The STALE connection was closed by the invalidation.
    assert first_conn.is_closed()


async def test_connect_target_early_return_keeps_endpoint(monkeypatch):
    """A plain connect while connected does NOT re-provision (idempotency);
    an explicit refresh DOES re-provision and updates the endpoint."""
    gw, target = _endpoint_gateway(kind="tunnel")
    # Already connected with a previously resolved endpoint.
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].active_route = "hal"
    gw.runtimes["hal"].local_port = 31000
    gw.runtimes["hal"].provisioned_endpoint = "127.0.0.1:3010"
    gw.runtimes["hal"].tunnel = _FakeTunnel(
        target, route="hal", local_port=31000,
        provisioned_endpoint=("127.0.0.1", 3010),
        connection=object(),
    )

    connect_calls = 0

    async def fake_connect(t2, on_route=None, factor=None, **kwargs):
        nonlocal connect_calls
        connect_calls += 1
        # If a plain connect sneaked past the early return, we would re-provision.
        return _FakeTunnel(
            t2, route="hal", local_port=31000,
            provisioned_endpoint=("127.0.0.1", 3010),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)

    # Plain connect: returns early, no re-provision, keeps the endpoint it
    # already holds.
    result = await gw.connect_target("hal")
    assert result["state"] == "connected"
    assert result["provisioned_endpoint"] == "127.0.0.1:3010"
    assert connect_calls == 0, "plain connect while connected must not re-provision"

    # Explicit refresh re-provisions over the retained connection and moves the
    # endpoint.
    _wire_refresh_noops(gw, monkeypatch)
    rec = {"calls": []}
    _install_fake_reprovision(
        monkeypatch, gw, rec, endpoint=("127.0.0.1", 9501)
    )
    result = await gw.refresh_target("hal")
    assert result["state"] == "connected"
    assert result["provisioned_endpoint"] == "127.0.0.1:9501"


# -- files: SFTP channel-open failures ------------------------------------


class _GatewayAttrs:
    permissions = 0o100644
    size = 4
    uid = 1
    gid = 1
    mtime = 0


class _GatewayHandle:
    def __init__(self, data=b"data") -> None:
        self._data = data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def read(self, *_args):
        data, self._data = self._data, b""
        return data


class _GatewaySftp:
    def exit(self) -> None:
        pass

    async def stat(self, _path):
        return _GatewayAttrs()

    def open(self, _path, _mode):
        return _GatewayHandle()


class _GatewaySftpConn:
    """Connection whose SFTP opens follow a failure schedule (int codes)."""

    def __init__(self, failures=()) -> None:
        self.failures = list(failures)
        self.attempts = 0
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None

    async def start_sftp_client(self):
        self.attempts += 1
        if self.failures:
            raise asyncssh.ChannelOpenError(
                self.failures.pop(0), "Session request failed"
            )
        return _GatewaySftp()


async def test_file_read_channel_open_error_maps_to_502(monkeypatch):
    gw = make_gateway()
    conn = _GatewaySftpConn([0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF])

    async def fake_provider(name):
        return gw.config.targets[name], conn

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    # Zero backoff keeps the retry test deterministic without patching
    # asyncio.sleep, which the gateway's background reaper also uses.
    monkeypatch.setattr("compute_mcp.ssh_backend.SFTP_OPEN_BACKOFF_BASE", 0.0)
    # Cache the connection so discard_connection actually drops it.
    gw.backend._connections["hal"] = (conn, "127.0.0.1:9")

    client = await make_client(gw)
    try:
        resp = await client.get(
            "/v1/files/read",
            headers=auth("alpaka-token"),
            params={"target": "hal", "path": "/work/x"},
        )
        assert resp.status == 502, (resp.status, await resp.text())
        body = await resp.text()
        assert "SFTP subsystem" in body
        assert "MaxSessions" in body
        assert conn.attempts == 3
        assert conn.closed is True
        assert "hal" not in gw.backend.known_targets()
    finally:
        await client.close()


async def test_concurrent_file_reads_retry_without_500(monkeypatch):
    gw = make_gateway()
    # The first two channel opens fail, the following ones succeed.
    conn = _GatewaySftpConn([0xFFFFFFFF, 0xFFFFFFFF])

    async def fake_provider(name):
        return gw.config.targets[name], conn

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr("compute_mcp.ssh_backend.SFTP_OPEN_BACKOFF_BASE", 0.0)

    client = await make_client(gw)
    try:
        responses = await asyncio.gather(
            *[
                client.get(
                    "/v1/files/read",
                    headers=auth("alpaka-token"),
                    params={"target": "hal", "path": f"/work/{i}"},
                )
                for i in range(3)
            ]
        )
        statuses = [resp.status for resp in responses]
        bodies = [await resp.text() for resp in responses]
        assert statuses == [200, 200, 200], bodies
        assert all('"data"' in body for body in bodies)
    finally:
        await client.close()


async def test_error_middleware_passes_http_exceptions_through():
    """Handler-owned HTTP errors (400/404, ...) must not become 502."""
    from aiohttp import web

    from compute_mcp.gateway import _error_middleware

    async def handler(_request):
        raise web.HTTPNotFound(text="missing")

    with pytest.raises(web.HTTPNotFound) as excinfo:
        await _error_middleware(object(), handler)
    assert excinfo.value.status == 404
    assert excinfo.value.text == "missing"


async def test_connect_command_serializes_on_the_route_connection(monkeypatch):
    """Two container dials must not run connect_command concurrently.

    The command opens a session channel on the route connection, and the login
    node may allow only one at a time.
    """
    gw = make_gateway()
    target = _tunnel_target(
        connect_command=("/bin/up.sh",), connect_command_mode="always"
    )
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    route_conn = object()

    async def fake_ensure(name):
        gw.runtimes[name].tunnel = _FakeTunnel(
            target, route="hal", local_port=2222, connection=route_conn
        )
        return gw.runtimes[name]

    inflight = 0
    max_inflight = 0
    started = asyncio.Event()
    release = asyncio.Event()

    async def fake_run_connect_command(t, route, connection=None):
        nonlocal inflight, max_inflight
        inflight += 1
        max_inflight = max(max_inflight, inflight)
        started.set()
        await release.wait()
        inflight -= 1

    async def fake_connection(t, host, port, prompter=None):
        return "CONN"

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_endpoint", lambda runtime: ("127.0.0.1", 2222))
    monkeypatch.setattr(gw.tunnels, "run_connect_command", fake_run_connect_command)
    monkeypatch.setattr(gw.backend, "connection", fake_connection)

    first = asyncio.create_task(gw._open_container_conn("hal"))
    await started.wait()
    second = asyncio.create_task(gw._open_container_conn("hal"))
    await asyncio.sleep(0.05)
    assert max_inflight == 1
    release.set()
    await asyncio.gather(first, second)
    assert max_inflight == 1


# ============================================================================
# Live target-refresh: retained authenticated connection, fence/drain ordering,
# unused factor, validation before disruption, and recoverable failures.
# ============================================================================

async def test_refresh_live_interactive_reuses_connection_without_factor(monkeypatch):
    gw, _ = _interactive_gateway()
    connect_rec = {"calls": []}
    reprovision_rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, connect_rec)
    _install_fake_reprovision(monkeypatch, gw, reprovision_rec)

    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].active_route = "hal"
    gw.runtimes["hal"].local_port = 31000
    live = _FakeTunnel(
        gw.config.targets["hal"], route="hal", local_port=31000, connection=object()
    )
    gw.runtimes["hal"].tunnel = live

    result = await gw.refresh_target("hal")

    assert connect_rec["calls"] == []  # no new login
    assert len(reprovision_rec["calls"]) == 1
    assert result["state"] == "connected"


async def test_refresh_invalid_override_leaves_healthy_target_untouched(
    monkeypatch,
):
    gw, target = _allocation_gateway(
        transport=TransportConfig(kind="tunnel", ssh_targets=("hal",))
    )
    reprovision_rec = {"calls": []}
    _install_fake_reprovision(monkeypatch, gw, reprovision_rec)

    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.local_port = 31000
    runtime.provisioned_endpoint = "127.0.0.1:2222"
    live = _FakeTunnel(
        target, route="hal", local_port=31000,
        provisioned_endpoint=("127.0.0.1", 2222), connection=object(),
    )
    runtime.tunnel = live

    epoch = runtime.route_epoch
    disrupted = []

    async def fake_disconnect(name):
        disrupted.append(("disconnect", name))

    async def fake_close_for_target(name, reason="refresh"):
        disrupted.append(("sessions", name))

    async def fake_close(name):
        disrupted.append(("close", name))

    monkeypatch.setattr(gw.backend, "disconnect", fake_disconnect)
    monkeypatch.setattr(gw.sessions, "close_for_target", fake_close_for_target)
    monkeypatch.setattr(gw, "_run_close_command", fake_close)

    with pytest.raises(ConfigError, match="unknown --set key"):
        await gw.refresh_target("hal", overrides={"unknown": 1})

    # Validation ran before any disruption.
    assert runtime.state == "connected"
    assert runtime.tunnel is live
    assert runtime.local_port == 31000
    assert runtime.provisioned_endpoint == "127.0.0.1:2222"
    assert live.fenced is False
    assert reprovision_rec["calls"] == []
    assert runtime.route_epoch == epoch
    assert disrupted == []


async def test_refresh_missing_route_refuses_new_login(monkeypatch):
    from compute_mcp.tunnel import TunnelError

    gw, _ = _interactive_gateway()
    connect_rec = {"calls": []}
    reprovision_rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, connect_rec)
    _install_fake_reprovision(monkeypatch, gw, reprovision_rec)

    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.local_port = 31000
    runtime.tunnel = None  # route already gone

    with pytest.raises(TunnelError, match="requires an existing live connection") as excinfo:
        await gw.refresh_target("hal")

    assert connect_rec["calls"] == []
    assert reprovision_rec["calls"] == []
    assert "target-connect hal --2fa" in str(excinfo.value)


async def test_refresh_live_mid_stage_failure_is_recoverable(monkeypatch):
    from compute_mcp.tunnel import TunnelError

    gw, _ = _interactive_gateway()
    connect_rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, connect_rec)

    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.local_port = 31000
    runtime.provisioned_endpoint = "127.0.0.1:2222"
    live = _FakeTunnel(
        gw.config.targets["hal"], route="hal", local_port=31000,
        provisioned_endpoint=("127.0.0.1", 2222), connection=object(),
    )
    runtime.tunnel = live

    calls = []

    async def boom(target, route, local_port, transport, connection, provision_env=None):
        calls.append(local_port)
        raise TunnelError("route dropped during provisioning")

    monkeypatch.setattr(gw.tunnels, "reprovision_on_route", boom)

    with pytest.raises(TunnelError, match="refresh provision stage failed"):
        await gw.refresh_target("hal")

    # Exactly one provision attempt: no OTP replay and no second allocation.
    assert calls == [31000]
    assert connect_rec["calls"] == []
    assert runtime.state == "failed"
    assert "provision" in (runtime.last_error or "")
    assert runtime.active_route is None
    assert runtime.local_port is None
    assert runtime.provisioned_endpoint is None
    assert runtime.connected_since is None
    assert runtime.tunnel is None
    assert live.stopped is True
    # Recoverable: a later explicit refresh may retry.
    assert runtime.awaiting_factor is True


async def test_open_container_conn_discards_dial_that_raced_a_refresh(monkeypatch):
    gw = make_gateway()
    target = _tunnel_target()
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.local_port = 31000
    runtime.tunnel = _FakeTunnel(target, route="hal", local_port=31000)

    async def fake_ensure(name):
        return runtime

    dialed = []
    discarded = []
    closed = []

    async def fake_connection(t, host, port, prompter=None):
        dialed.append((host, port))
        if len(dialed) == 1:
            # A refresh completed while this dial was in flight.  The local
            # port is reused by refresh, so only the epoch can invalidate it.
            runtime.route_epoch += 1
            return "OLD"
        return "NEW"

    async def fake_discard(conn):
        discarded.append(conn)

    async def fake_close(conn):
        closed.append(conn)

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw.backend, "connection", fake_connection)
    monkeypatch.setattr(gw.backend, "discard_connection", fake_discard)
    monkeypatch.setattr(gw.backend, "close_connection", fake_close)

    _, conn = await gw._open_container_conn("hal")

    assert conn == "NEW"
    assert dialed == [("127.0.0.1", 31000), ("127.0.0.1", 31000)]
    assert discarded == ["OLD"]
    assert closed == ["OLD"]


async def test_refresh_live_forward_failure_reports_forward_stage(monkeypatch):
    from compute_mcp.tunnel import ForwardError, TunnelError

    gw, _ = _interactive_gateway()
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    runtime.active_route = "hal"
    runtime.local_port = 31000
    runtime.tunnel = _FakeTunnel(
        gw.config.targets["hal"], route="hal", local_port=31000,
        connection=object(),
    )

    async def boom(*args, **kwargs):
        raise ForwardError("route could not establish forwarding")

    monkeypatch.setattr(gw.tunnels, "reprovision_on_route", boom)

    with pytest.raises(TunnelError, match="refresh forward stage failed"):
        await gw.refresh_target("hal")

    assert runtime.state == "failed"
    assert "forward" in (runtime.last_error or "")
    assert runtime.tunnel is None
    assert runtime.awaiting_factor is True


async def test_refresh_without_live_connection_does_not_dial_or_close(monkeypatch):
    from compute_mcp.tunnel import TunnelError

    gw, _ = _close_gateway()
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)
    calls = _record_close(gw, monkeypatch)

    async def no_dial(*args, **kwargs):
        pytest.fail("refresh without a live connection must not dial")

    monkeypatch.setattr(gw.tunnels, "open_route_connection", no_dial)
    with pytest.raises(TunnelError, match="requires an existing live connection"):
        await gw.refresh_target("hal")
    assert rec["calls"] == []
    assert calls == []


async def test_refresh_lost_interactive_route_refuses_with_connect_hint(monkeypatch):
    from compute_mcp.tunnel import TunnelError

    gw, target = _close_gateway()
    target = dataclasses.replace(target, interactive_auth=True)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "hal": target}
    )
    rec = {"calls": []}
    _install_fake_connect(monkeypatch, gw, rec)
    calls = _record_close(gw, monkeypatch)

    async def no_dial(*args, **kwargs):
        pytest.fail("must not dial a fresh route for interactive cleanup")

    monkeypatch.setattr(gw.tunnels, "open_route_connection", no_dial)
    with pytest.raises(TunnelError, match="requires an existing live connection") as excinfo:
        await gw.refresh_target("hal")
    assert rec["calls"] == []
    assert calls == []
    assert gw.runtimes["hal"].state == "disconnected"
    assert "target-connect hal --2fa" in str(excinfo.value)


async def test_refresh_direct_target_requires_live_connection(monkeypatch):
    from compute_mcp.tunnel import TunnelError

    gw = make_gateway()
    rec = {"calls": []}

    # A disconnected direct target cannot be refreshed; connect first.
    with pytest.raises(TunnelError, match="requires an existing live connection") as excinfo:
        await gw.refresh_target("hal")
    assert "target-connect hal" in str(excinfo.value)
    assert rec["calls"] == []

    # An already connected direct target may refresh its container directly.
    async def fake_connect(t2, on_route=None, factor=None, **kwargs):
        rec["calls"].append({"target": t2.name, "factor": factor})
        return _FakeTunnel(
            t2, route="direct", local_port=9,
            provisioned_endpoint=("127.0.0.1", 9501),
        )

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    _wire_refresh_noops(gw, monkeypatch)
    gw.runtimes["hal"].state = "connected"
    result = await gw.refresh_target("hal")
    assert result["state"] == "connected"
    assert result["provisioned_endpoint"] == "127.0.0.1:9501"
    assert rec["calls"] == [{"target": "hal", "factor": None}]


async def test_console_open_accepts_2fa_and_job_commands_reject_it(monkeypatch):
    gw = make_gateway()
    seen = []
    monkeypatch.setattr("compute_mcp.gateway.prompt_factor", lambda: "SECRET")

    async def fake_open(name, factor=None):
        seen.append((name, factor))
        return {"state": "connected"}

    async def fake_refresh(name):
        seen.append(("refresh", name))
        return {"state": "connected"}

    async def fake_shared(name, client):
        seen.append(("shared", name))
        return {"name": name, "state": "connected"}

    async def fake_sbatch(name, client):
        seen.append(("sbatch", name))
        return {"state": "pending"}

    monkeypatch.setattr(gw, "open_target", fake_open)
    monkeypatch.setattr(gw, "refresh_target", fake_refresh)
    monkeypatch.setattr(gw, "target_shared", fake_shared)
    monkeypatch.setattr(gw, "target_sbatch", fake_sbatch)
    import contextlib
    import io

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await gw._console_command("open --2fa t")
    assert "SECRET" not in buf.getvalue()
    assert seen == [("t", "SECRET")]

    for line, cmd in (("refresh --2fa t", "refresh"), ("shared --2fa t", "shared"), ("sbatch --2fa t", "sbatch")):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            await gw._console_command(line)
        assert buf.getvalue().startswith(f"usage: {cmd}")
    assert len(seen) == 1


# ---------------------------------------------------------------------------
# Legacy C01 regression, enrollment grant wiring, audit (E03)
# ---------------------------------------------------------------------------
async def test_c01_legacy_target_routes_payloads_and_preview_unchanged():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        resp = await client.get("/v1/targets/hal", headers=auth("alpaka-token"))
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        for key in ("name", "state", "node_info", "agent", "sharing"):
            assert key in body
        assert "slurm_capabilities" in body
        assert body["slurm_capabilities"]["queue_profiles"] == {}
        assert "usage" in body and "effective_rights" in body
        # Legacy preview ignores unknown body fields and keeps its old fields.
        resp = await client.post(
            "/v1/targets/hal/preview",
            headers=auth("alpaka-token"),
            json={"unknown_legacy_key": 1},
        )
        assert resp.status == 200, await resp.text()
        preview = await resp.json()
        for key in (
            "target",
            "connected",
            "planned",
            "sbatch_args",
            "srun_args",
            "provision_env",
            "root_mode",
            "home",
            "clean_home",
            "shared_reuse",
            "settings_conflict",
            "quota_available",
            "would_emit",
        ):
            assert key in preview, key
        # Policy-only flags fail closed on non-policy targets instead of
        # being silently dropped.
        resp = await client.post(
            "/v1/targets/hal/preview",
            headers=auth("alpaka-token"),
            json={"queue": "long"},
        )
        assert resp.status == 400
        body = await resp.json()
        assert body["code"] == "invalid_request"
        assert "config-version" not in body["message"]
        assert "managed Slurm target" in body["message"]
        assert resp.headers.get("X-Correlation-ID")
    finally:
        await client.close()


async def test_c02_l2_enroll_approval_persists_grants_atomically(tmp_path):
    from test_gateway_multijob import managed_raw
    from test_gateway_production import _dump_toml
    from compute_mcp.config import load_config, load_tokens

    raw = managed_raw()
    raw["clients"] = {
        "admin": {"token": "tok-admin", "admin": True, "access": {}}
    }
    raw["server"] = {"allow_enrollment": True}
    path = tmp_path / "config.toml"
    path.write_text(_dump_toml(raw))
    gw = Gateway(load_config(path))
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/enroll",
            json={"client_id": "newci", "targets": ["rosi"], "label": "new"},
        )
        assert resp.status == 200, await resp.text()
        rid = (await resp.json())["request_id"]
        grants = {
            "access": {
                "rosi": {
                    "max-jobs": 2,
                    "shared-create": True,
                    "queues": {
                        "short": {
                            "environments": ["development"],
                            "max-jobs": 1,
                            "shared-use": True,
                        },
                        "long": {"environments": ["development"]},
                    },
                }
            },
            "resource_limits": {"rosi-pool": {"max-active-jobs": 2}},
        }
        resp = await client.post(
            f"/v1/enroll-requests/{rid}/approve",
            headers=auth("tok-admin"),
            json=grants,
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["access"] == grants["access"]
        assert body["resource_limits"] == grants["resource_limits"]
        reloaded = load_config(path)
        policy = reloaded.clients["newci"].slurm_policy
        access = policy.access["rosi"]
        assert access.max_jobs == 2
        assert access.shared_create is True
        assert set(access.queues) == {"short", "long"}
        assert access.queues["short"].max_jobs == 1
        assert dict(policy.resource_limits["rosi-pool"]) == {
            "max-active-jobs": 2
        }
        # Pending list exposes the approved v2 access grants additively.
        resp = await client.get(
            "/v1/enroll-requests", headers=auth("tok-admin")
        )
        assert resp.status == 200
        pending = (await resp.json())["pending"]
        assert pending and pending[0]["access"] == grants["access"]
        assert pending[0]["resource_limits"] == grants["resource_limits"]

        # Removed v1 grant fields are rejected 400 before any pending mutation.
        resp = await client.post(
            "/v1/enroll", json={"client_id": "badci", "targets": ["rosi"]}
        )
        rid2 = (await resp.json())["request_id"]
        resp = await client.post(
            f"/v1/enroll-requests/{rid2}/approve",
            headers=auth("tok-admin"),
            json={"allowed_queues": {"rosi": ["short"]}},
        )
        assert resp.status == 400
        assert "badci" not in gw.config.clients
        assert "badci" not in load_config(path).clients
        # Invalid v2 access shape is rejected 400 before any pending mutation.
        resp = await client.post(
            f"/v1/enroll-requests/{rid2}/approve",
            headers=auth("tok-admin"),
            json={
                "access": {
                    "rosi": {"queues": {"no-such-queue": {}}}
                }
            },
        )
        assert resp.status == 400
        assert "badci" not in load_config(path).clients
        tokens = tmp_path / "tokens.toml"
        if tokens.exists():
            assert "badci" not in load_tokens(tokens)
        # Config v2 approval requires an access tree; the failed approvals did
        # not consume or deny the request.
        resp = await client.post(
            f"/v1/enroll-requests/{rid2}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert resp.status == 400
        resp = await client.post(
            f"/v1/enroll-requests/{rid2}/approve",
            headers=auth("tok-admin"),
            json={"access": {}},
        )
        assert resp.status == 200, await resp.text()
        assert "badci" in load_config(path).clients
    finally:
        await client.close()


async def test_e03_audit_records_success_rejection_timeout_malformed_rate_limit(
    tmp_path, monkeypatch, fake_clock, caplog
):
    import logging
    from test_gateway_multijob import managed_raw, open_managed_gateway

    monkeypatch.setattr("time.time", fake_clock.now)
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 1
    raw["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 10
    for queue in raw["targets"]["rosi"]["queues"].values():
        if isinstance(queue.get("test"), dict):
            queue["test"]["min-interval-seconds"] = 0
    env = await open_managed_gateway(tmp_path, raw=raw)
    audited = {}

    def audit_for(correlation_id):
        return audited.get(correlation_id)

    def remember(response):
        cid = response.headers.get("X-Correlation-ID")
        assert cid
        record = audit_for(cid)
        assert record is not None, cid
        return record

    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    try:
        client = await make_client(env.gw)
        headers_a = auth("tok-a")
        # Success: preview is pure and audited with correlation ID.
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=headers_a,
            json={"queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        cids = []
        cids.append(resp.headers["X-Correlation-ID"])
        # Rate-limit setup: first inspection succeeds, next exceeds 1/min.
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers_a,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        cids.append(resp.headers["X-Correlation-ID"])
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers_a,
            json={"operation": "partitions", "queue": "long"},
        )
        assert resp.status == 429, await resp.text()
        assert int(resp.headers["Retry-After"]) >= 1
        cids.append(resp.headers["X-Correlation-ID"])
        # Rejection: B cannot submit long (no queue grant).
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-b"),
            json={"queue": "long", "request_id": "e03-b"},
        )
        assert resp.status == 404
        body = await resp.text()
        assert "tok-a" not in body and "tok-b" not in body
        cids.append(resp.headers["X-Correlation-ID"])
        # Malformed request (duplicate JSON keys / unknown field).
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers={**headers_a, "Content-Type": "application/json"},
            data='{"request_id":"x","request_id":"y"}',
        )
        assert resp.status == 400
        cids.append(resp.headers["X-Correlation-ID"])

        # Timeout and malformed scheduler output on the dedicated test path.
        env.helper.set_result("TEST_ONLY", status="timeout")
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=headers_a,
            json={"queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        timeout_body = await resp.json()
        assert timeout_body["status"] in ("inconclusive", "rejected", "unsupported")
        cids.append(resp.headers["X-Correlation-ID"])

        env.helper.set_result("TEST_ONLY", status="malformed")
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=headers_a,
            json={"queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        cids.append(resp.headers["X-Correlation-ID"])

        # A scheduler rejection with a secret/raw marker must be sanitized.
        env.helper.set_result(
            "TEST_ONLY",
            status="rejected",
            code="unsupported_gres",
            records=[
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 1,
                    "diagnostics": [
                        "SECRET_RAW_MARKER gpu:a100:2 tok-a"
                    ],
                }
            ],
        )
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=headers_a,
            json={"queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        rejected_body = await resp.text()
        assert "SECRET_RAW_MARKER" not in rejected_body
        assert "tok-a" not in rejected_body
        cids.append(resp.headers["X-Correlation-ID"])

        # Parse structured audit records and verify fields/outcomes.
        for record in caplog.records:
            message = record.getMessage()
            if message.startswith("slurm_audit "):
                payload = json.loads(message[len("slurm_audit ") :])
                audited[payload["correlation_id"]] = payload
        assert "SECRET_RAW_MARKER" not in caplog.text
        assert "tok-a" not in caplog.text
        assert "tok-b" not in caplog.text
        assert "tok-admin" not in caplog.text
        assert "#!/usr/bin/env" not in caplog.text
        outcomes = [audited[cid]["outcome"] for cid in cids]
        assert "success" in outcomes
        assert "rate_limited" in outcomes
        assert "rejected" in outcomes
        assert "malformed" in outcomes
        assert "timeout" in outcomes
        for cid in cids:
            payload = audited[cid]
            assert payload["correlation_id"] == cid
            assert payload["principal"] in ("A", "B", None)
            assert payload["target"] == "rosi"
            assert payload["operation"] in (
                "preview",
                "slurm",
                "sbatch",
                "sbatch-test",
            )
        # Bookkeeping: zero real submissions in inspect/draft/test paths.
        assert env.helper.submission_requests == 0
        assert env.helper.real_submissions == 0
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# Legacy regression: v1/unprofiled routes keep old contracts
# ---------------------------------------------------------------------------


async def test_f2_legacy_preview_contract_and_environment_selector_rejected():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        status = await client.get(
            "/v1/targets/hal", headers=auth("alpaka-token")
        )
        assert status.status == 200, await status.text()
        body = await status.json()
        assert "usage" in body
        assert "effective_rights" in body
        assert body["slurm_capabilities"]["version"] == 1
        assert body["slurm_capabilities"]["config_versions"] == [2]

        caps = await client.get(
            "/v1/targets/hal/slurm-capabilities",
            headers=auth("alpaka-token"),
        )
        assert caps.status == 200
        caps_body = await caps.json()
        assert caps_body["version"] == 1
        assert caps_body["queue_profiles"] == {}

        # Unknown legacy preview fields are still ignored.
        preview = await client.post(
            "/v1/targets/hal/preview",
            headers=auth("alpaka-token"),
            json={"unknown_legacy_key": 1},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        for key in (
            "target",
            "connected",
            "planned",
            "sbatch_args",
            "srun_args",
            "provision_env",
            "root_mode",
            "home",
            "clean_home",
            "shared_reuse",
            "settings_conflict",
            "quota_available",
            "would_emit",
        ):
            assert key in preview_body, key
        assert "environment" not in preview_body

        # The new environment selector fails closed on a non-canonical target.
        rejected = await client.post(
            "/v1/targets/hal/preview",
            headers=auth("alpaka-token"),
            json={"environment": "development"},
        )
        assert rejected.status == 400
        assert (await rejected.json())["code"] == "invalid_request"
    finally:
        await client.close()
        await gw.stop()


# ---------------------------------------------------------------------------
# Issue #22: explicit admin independent of wildcard target access
# ---------------------------------------------------------------------------


async def test_wildcard_target_access_without_admin_denies_operator_routes(tmp_path):
    from compute_mcp.config import load_config

    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        """
        config-version = 2
        [server]
        allow_enrollment = true

        [clients.wild]
        token = "wild-token"
        access = { "hal" = {}, "gpu03" = {} }

        [clients.scoped-admin]
        token = "scoped-admin-token"
        access = { "hal" = {} }
        admin = true

        [clients.operator]
        token = "operator-token"
        access = { "hal" = {}, "gpu03" = {} }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true

        [targets.gpu03]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg_path))
    client = await make_client(gw)
    try:
        # The wildcard client reaches every configured target ...
        resp = await client.get("/v1/targets", headers=auth("wild-token"))
        assert resp.status == 200, await resp.text()
        names = {t["name"] for t in (await resp.json())["targets"]}
        assert names == {"hal", "gpu03"}
        resp = await client.get("/v1/targets/gpu03", headers=auth("wild-token"))
        assert resp.status == 200, await resp.text()

        # ... but no administrator route accepts it.
        admin_requests = (
            ("GET", "/v1/clients", None),
            ("GET", "/v1/clients/wild", None),
            ("GET", "/v1/clients/wild/sessions", None),
            ("DELETE", "/v1/clients/wild/sessions", None),
            ("POST", "/v1/reload", None),
            ("GET", "/v1/sessions?all=true", None),
            ("GET", "/v1/sessions?client=wild", None),
            ("GET", "/v1/enroll-requests", None),
            ("POST", "/v1/enroll-requests/00000000000/approve", {}),
            ("POST", "/v1/enroll-requests/00000000000/deny", None),
            (
                "POST",
                "/v1/targets/hal/drafts/draft-does-not-exist/export",
                {},
            ),
            (
                "POST",
                "/v1/targets/hal/drafts/draft-does-not-exist/installer-preview",
                {},
            ),
        )
        for method, path, body in admin_requests:
            resp = await client.request(
                method,
                path,
                headers=auth("wild-token"),
                json=body,
            )
            assert resp.status == 403, (method, path, resp.status, await resp.text())
            payload = await resp.json()
            assert payload["code"] == "operation_denied", (method, path, payload)
            assert payload["message"] == "forbidden", (method, path, payload)

        # Explicit admin keeps administration; a client with every target
        # access grant is still non-admin.
        resp = await client.get("/v1/clients", headers=auth("operator-token"))
        assert resp.status == 200, await resp.text()
        by_name = {item["name"]: item for item in (await resp.json())["clients"]}
        assert by_name["wild"]["admin"] is False
        assert by_name["wild"]["allow_all"] is False
        assert set(by_name["wild"]["targets"]) == {"hal", "gpu03"}
        assert by_name["operator"]["admin"] is True
        assert by_name["scoped-admin"]["admin"] is True
        assert set(by_name["scoped-admin"]["targets"]) == {"hal", "gpu03"}
        reloaded = await client.post("/v1/reload", headers=auth("operator-token"))
        assert reloaded.status == 200, await reloaded.text()

        # A scoped administrator can administer and has target-level access to
        # all configured targets regardless of its explicit access tree.
        resp = await client.get("/v1/clients", headers=auth("scoped-admin-token"))
        assert resp.status == 200, await resp.text()
        resp = await client.get("/v1/targets", headers=auth("scoped-admin-token"))
        names = {t["name"] for t in (await resp.json())["targets"]}
        assert names == {"hal", "gpu03"}
        resp = await client.get("/v1/targets/gpu03", headers=auth("scoped-admin-token"))
        assert resp.status == 200, await resp.text()
        # Draft operator routes now reach target validation for admins; these
        # non-Slurm targets still fail closed as unsupported rather than 404.
        for suffix in ("export", "installer-preview", "installer-apply"):
            path = f"/v1/targets/gpu03/drafts/draft-x/{suffix}"
            rejected = await client.post(
                path, headers=auth("scoped-admin-token"), json={"revision": 1}
            )
            assert rejected.status == 409, (path, await rejected.text())
            assert (await rejected.json())["code"] == "unsupported"
            malformed = await client.post(
                path,
                headers={
                    **auth("scoped-admin-token"),
                    "Content-Type": "application/json",
                },
                data="{not-json",
            )
            assert malformed.status == 409, (path, await malformed.text())
            assert (await malformed.json())["code"] == "unsupported"
    finally:
        await client.close()


async def test_wildcard_enrollment_stays_non_admin_and_cannot_elevate(tmp_path):
    from compute_mcp.config import load_config

    gw, cfg_path = await _enroll_flow(tmp_path, None)
    client = await make_client(gw)
    try:
        # A requester cannot ask for admin at creation or approval.
        resp = await client.post(
            "/v1/enroll",
            json={"client_id": "wild", "targets": ["hal"], "admin": True},
        )
        assert resp.status == 400
        assert "admin" in await resp.text()
        resp = await client.post(
            "/v1/enroll", json={"client_id": "wild", "targets": ["hal"]}
        )
        assert resp.status == 200, await resp.text()
        created = await resp.json()
        rid, secret = created["request_id"], created["poll_secret"]

        resp = await client.post(
            f"/v1/enroll-requests/{rid}/approve",
            headers=auth("admin-token"),
            json={"admin": True},
        )
        assert resp.status == 400
        assert "admin" in await resp.text()
        resp = await client.post(
            f"/v1/enroll-requests/{rid}/approve",
            headers=auth("admin-token"),
            json={"access": {"hal": {}}},
        )
        assert resp.status == 200, await resp.text()

        resp = await client.get(
            f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": secret}
        )
        body = await resp.json()
        assert body["status"] == "approved" and body["token"]
        token = body["token"]

        loaded = load_config(cfg_path)
        assert loaded.clients["wild"].allow_all is False
        assert loaded.clients["wild"].admin is False
        assert loaded.clients["wild"].may_access("hal")

        # The approved non-admin token reaches its granted target but no admin route.
        resp = await client.get("/v1/targets", headers=auth(token))
        assert resp.status == 200, await resp.text()
        assert {t["name"] for t in (await resp.json())["targets"]} == {"hal"}
        for method, path in (
            ("GET", "/v1/clients"),
            ("POST", "/v1/reload"),
            ("GET", "/v1/enroll-requests"),
            ("GET", "/v1/sessions?all=true"),
        ):
            resp = await client.request(method, path, headers=auth(token))
            assert resp.status == 403, (method, path, resp.status)
    finally:
        await client.close()


def test_internal_operator_selection_uses_explicit_admin_not_wildcard(tmp_path):
    from compute_mcp import jobs as jobcore
    from compute_mcp.slurm_policy import PolicyError

    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    wild_cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "wild": ClientConfig(
                client_id="wild",
                token_sha256=hash_token("wild-token"),
                allow_all=True,
                admin=False,
            )
        },
    )
    wild_gw = Gateway(wild_cfg)
    operator = wild_gw._operator_client()
    assert operator.client_id == jobcore.OPERATOR_PRINCIPAL
    assert operator.is_admin is True
    assert operator.allow_all is True
    with pytest.raises(PolicyError) as denied:
        wild_gw._principal_for_managed(None)
    assert denied.value.code == "operation_denied"

    admin_cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "wild": wild_cfg.clients["wild"],
            "operator": ClientConfig(
                client_id="operator",
                token_sha256=hash_token("operator-token"),
                targets=("hal",),
                admin=True,
            ),
        },
    )
    admin_gw = Gateway(admin_cfg)
    selected = admin_gw._operator_client()
    assert selected.client_id == "operator"
    assert selected.is_admin is True
    assert selected.allow_all is False
    assert admin_gw._principal_for_managed(None) == "operator"
    assert admin_gw._client_public(admin_cfg.clients["wild"])["admin"] is False
    assert admin_gw._client_public(admin_cfg.clients["operator"])["admin"] is True


def test_gateway_wires_slurm_tools_path_and_conf_from_environment(
    monkeypatch, tmp_path
):
    tools = tmp_path / "tools"
    tools.mkdir()
    site = tmp_path / "site-bin"
    site.mkdir()
    conf = tmp_path / "slurm.conf"
    conf.write_text("ClusterName=site\n", encoding="utf-8")
    monkeypatch.setenv("COMPUTEMCP_SLURM_TOOLS_DIR", str(tools))
    monkeypatch.setenv("COMPUTEMCP_SLURM_PATH", str(site))
    monkeypatch.setenv("COMPUTEMCP_SLURM_CONF", str(conf))
    monkeypatch.setenv("SLURM_CONF", "/hostile/inherited-slurm.conf")
    gw = make_gateway()
    transport = gw._slurm_transport()
    assert transport._tools_dir == str(tools)
    assert transport._helper_env == {
        "COMPUTEMCP_SLURM_PATH": str(site),
        "COMPUTEMCP_SLURM_CONF": str(conf),
    }
    helper_env = gw._slurm_tunnel_helper_env()
    assert helper_env is not None
    assert helper_env["PATH"].startswith(f"{tools}:{site}:")
    assert helper_env["COMPUTEMCP_SLURM_PATH"] == str(site)
    assert helper_env["COMPUTEMCP_SLURM_CONF"] == str(conf)
    assert "SLURM_CONF" not in helper_env


def test_gateway_without_slurm_helper_env_keeps_default_transport_env(
    monkeypatch
):
    for name in (
        "COMPUTEMCP_SLURM_TOOLS_DIR",
        "COMPUTEMCP_SLURM_PATH",
        "COMPUTEMCP_SLURM_HELPER_PATH",
        "COMPUTEMCP_SLURM_CONF",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SLURM_CONF", "/hostile/inherited-slurm.conf")
    gw = make_gateway()
    transport = gw._slurm_transport()
    assert transport._tools_dir is None
    assert transport._helper_env is None
    assert gw._slurm_tunnel_helper_env() is None


def test_gateway_rejects_removed_slurm_helper_path_alias(monkeypatch):
    from compute_mcp.ssh_backend import HelperUnavailable

    monkeypatch.setenv("COMPUTEMCP_SLURM_HELPER_PATH", "/opt/site/bin")
    gw = make_gateway()
    with pytest.raises(HelperUnavailable, match="COMPUTEMCP_SLURM_HELPER_PATH"):
        gw._slurm_transport()


async def test_job_release_admin_full_target_access_and_foreign_404(tmp_path):
    from compute_mcp import jobs as jobcore

    pin = "SHA256:" + "A" * 43
    raw = {
        "config-version": 2,
        "targets": {
            "frontier": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 9,
                "user": "agent",
                "host_key_sha256": pin,
                "native_access": True,
            },
            "gpu03": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 9,
                "user": "agent",
                "host_key_sha256": pin,
                "native_access": True,
            },
        },
        "clients": {
            "agent": {
                "token": "agent-token",
                "access": {"frontier": {}, "gpu03": {}},
            },
            "outsider": {
                "token": "outsider-token",
                "access": {"frontier": {}},
            },
            "scoped-admin": {
                "token": "scoped-token",
                "access": {"frontier": {}},
                "admin": True,
            },
            "target-admin": {
                "token": "target-admin-token",
                "access": {"frontier": {}, "gpu03": {}},
                "admin": True,
            },
        },
    }
    gw = Gateway(parse_config(raw), state_root=tmp_path / "state")
    store = gw._ensure_jobs().store

    def _seed(job_id, target="gpu03"):
        record = jobcore.JobRecord(
            job_id=job_id,
            request_id="req-" + job_id,
            owner_client_id="agent",
            target=target,
            kind="private",
        )
        store.save_record(record)
        store.save_submission(
            job_id, {"status": "intent", "dispatch_state": "reserved"}
        )
        return record

    job_id = "job-" + "a" * 32
    _seed(job_id)
    client = await make_client(gw)
    try:
        # Non-admin foreign-job lookups stay indistinguishable from unknown.
        foreign = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("outsider-token")
        )
        missing = await client.get(
            "/v1/jobs/job-" + "0" * 32, headers=auth("outsider-token")
        )
        assert foreign.status == 404
        assert missing.status == 404
        assert await foreign.text() == await missing.text()

        # Explicit admin has target access to every configured target; body
        # validation is reached before any mutation.
        json_headers = {**auth("scoped-token"), "Content-Type": "application/json"}
        malformed = await client.post(
            f"/v1/jobs/{job_id}/release",
            headers=json_headers,
            data="{not-json",
        )
        assert malformed.status == 400, await malformed.text()
        assert (await malformed.json())["code"] == "invalid_request"
        non_object = await client.post(
            f"/v1/jobs/{job_id}/release",
            headers=auth("scoped-token"),
            json=[],
        )
        assert non_object.status == 400, await non_object.text()
        for payload in ({}, {"reason": "   "}, {"reason": None}):
            bad_reason = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=auth("scoped-token"),
                json=payload,
            )
            assert bad_reason.status == 400, await bad_reason.text()
            assert (await bad_reason.json())["code"] == "invalid_request"
        assert store.load_record(job_id).state != jobcore.TERMINAL
        assert store.load_submission(job_id)["status"] == "intent"

        # Scoped admin (explicit access only frontier) releases gpu03 job.
        allowed = await client.post(
            f"/v1/jobs/{job_id}/release",
            headers=auth("scoped-token"),
            json={"reason": "operator cleanup"},
        )
        assert allowed.status == 200, await allowed.text()
        assert store.load_record(job_id).state == jobcore.TERMINAL

        # Removed-target cleanup still succeeds for an admin.
        removed_job = "job-" + "b" * 32
        _seed(removed_job)
        gw.config = dataclasses.replace(
            gw.config,
            targets={
                name: target
                for name, target in gw.config.targets.items()
                if name != "gpu03"
            },
        )
        removed = await client.post(
            f"/v1/jobs/{removed_job}/release",
            headers=auth("target-admin-token"),
            json={"reason": "removed target cleanup"},
        )
        assert removed.status == 200, await removed.text()
        assert store.load_record(removed_job).state == jobcore.TERMINAL
    finally:
        await client.close()
        await gw.stop()


async def test_malformed_json_missing_params_and_bad_ints_are_400():
    gw = make_gateway()
    client = await make_client(gw)
    try:
        cases = (
            ("POST", "/v1/exec", auth("alpaka-token"), {"json": []}),
            (
                "POST",
                "/v1/exec",
                {**auth("alpaka-token"), "Content-Type": "application/json"},
                {"data": "not-json"},
            ),
            ("POST", "/v1/exec", auth("alpaka-token"), {"json": {}}),
            (
                "GET",
                "/v1/files/stat?target=hal",
                auth("alpaka-token"),
                {},
            ),
            (
                "GET",
                "/v1/files/list?target=hal&path=",
                auth("alpaka-token"),
                {},
            ),
            (
                "PUT",
                "/v1/files/upload?target=hal",
                auth("alpaka-token"),
                {"data": b"payload"},
            ),
            (
                "PUT",
                "/v1/files/write?target=hal",
                auth("alpaka-token"),
                {"json": []},
            ),
            (
                "PUT",
                "/v1/files/write?target=hal",
                auth("alpaka-token"),
                {"json": {"content": "x"}},
            ),
            (
                "POST",
                "/v1/files/mkdir?target=hal",
                auth("alpaka-token"),
                {"json": {}},
            ),
            (
                "POST",
                "/v1/sessions/session-x/resize",
                auth("alpaka-token"),
                {"json": {}},
            ),
            (
                "POST",
                "/v1/sessions/session-x/resize",
                auth("alpaka-token"),
                {"json": {"columns": "80", "rows": 24}},
            ),
            (
                "POST",
                "/v1/sessions/session-x/read",
                auth("alpaka-token"),
                {"json": {"max_bytes": "lots"}},
            ),
            (
                "POST",
                "/v1/sessions/session-x/write",
                auth("alpaka-token"),
                {"json": {"data": ["x"]}},
            ),
        )
        for method, path, headers, kwargs in cases:
            response = await client.request(method, path, headers=headers, **kwargs)
            assert response.status == 400, (
                method,
                path,
                response.status,
                await response.text(),
            )
            body = await response.json()
            assert body["code"] == "invalid_request", (path, body)
    finally:
        await client.close()


async def test_enrollment_rejects_invalid_resource_limits_before_mutation(
    tmp_path,
):
    from compute_mcp.config import load_config, load_tokens
    from test_gateway_multijob import managed_raw
    from test_gateway_production import _dump_toml

    raw = managed_raw()
    raw["clients"] = {
        "admin": {"token": "tok-admin", "admin": True, "access": {}}
    }
    raw["server"] = {"allow_enrollment": True}
    path = tmp_path / "config.toml"
    path.write_text(_dump_toml(raw))
    gw = Gateway(load_config(path))
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/enroll",
            json={"client_id": "limitci", "targets": ["rosi"]},
        )
        assert resp.status == 200, await resp.text()
        rid = (await resp.json())["request_id"]
        for limits in (
            {"rosi-pool": {"max-active-job": 1}},
            {"rosi-pool": {"max-active-jobs": 2**31}},
            {"rosi-pool": {"max-total-memory": "1.5M"}},
        ):
            resp = await client.post(
                f"/v1/enroll-requests/{rid}/approve",
                headers=auth("tok-admin"),
                json={
                    "access": {"rosi": {"max-jobs": 1}},
                    "resource_limits": limits,
                },
            )
            assert resp.status == 400, (limits, await resp.text())
            assert "limitci" not in load_config(path).clients
            tokens = tmp_path / "tokens.toml"
            if tokens.exists():
                assert "limitci" not in load_tokens(tokens)
            assert "limitci" not in path.read_text()
        # Request is still pending and approvable with valid limits.
        resp = await client.post(
            f"/v1/enroll-requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={
                "access": {"rosi": {"max-jobs": 1}},
                "resource_limits": {"rosi-pool": {"max-active-jobs": 1}},
            },
        )
        assert resp.status == 200, await resp.text()
    finally:
        await client.close()


async def test_detach_and_cancel_after_restart_reconnect_route_and_dispatch(
    tmp_path,
):
    from test_gateway_v2 import FakeTunnel, _ready_managed_record, gateway_raw, open_gateway

    env = await open_gateway(tmp_path, raw=gateway_raw(), admin=True)
    gw = env.gw
    transport = env.transport
    client = await make_client(gw)
    try:
        detach_submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "detach-restart",
            },
        )
        assert detach_submit.status == 200, await detach_submit.text()
        detach_job_id = (await detach_submit.json())["job_id"]
        _ready_managed_record(gw._ensure_jobs().store, detach_job_id)
        cancel_submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "cancel-restart",
            },
        )
        assert cancel_submit.status == 200, await cancel_submit.text()
        cancel_job_id = (await cancel_submit.json())["job_id"]

        # Simulate restart with auto_connect=false: runtime is disconnected and
        # there is no live tunnel; route_opener counts explicit reconnects.
        runtime = gw.runtimes["rosi"]
        runtime.state = "disconnected"
        runtime.tunnel = None
        runtime.active_route = None
        reconnects = {"count": 0}

        async def opener(target, route, factor):
            reconnects["count"] += 1
            return FakeTunnel()

        gw.route_opener = opener
        detach_calls = []
        cancel_calls = []

        async def fake_detach(target, **kwargs):
            detach_calls.append(kwargs)
            return SimpleNamespace(status="ok", code="ok", records=())

        async def fake_cancel(target, **kwargs):
            cancel_calls.append(kwargs)
            return SimpleNamespace(status="ok", code="ok", records=())

        transport.detach_job = fake_detach
        transport.cancel_job = fake_cancel

        detached = await client.post(
            f"/v1/jobs/{detach_job_id}/detach",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert detached.status == 200, await detached.text()
        assert reconnects["count"] == 1
        assert len(detach_calls) == 1
        assert (await detached.json())["detached"] is True

        runtime.state = "disconnected"
        runtime.tunnel = None
        runtime.active_route = None
        cancelled = await client.post(
            f"/v1/jobs/{cancel_job_id}/cancel",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert cancelled.status == 200, await cancelled.text()
        assert reconnects["count"] == 2
        assert len(cancel_calls) == 1
    finally:
        await client.close()
        await gw.stop()


async def test_detach_and_cancel_surface_route_not_connected_and_helper_errors(
    tmp_path,
):
    from test_gateway_v2 import _ready_managed_record, gateway_raw, open_gateway

    raw = gateway_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 8
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "max-jobs"
    ] = 8
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    gw = env.gw
    transport = env.transport
    client = await make_client(gw)
    try:
        submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "route-error-detach",
            },
        )
        assert submit.status == 200, await submit.text()
        detach_id = (await submit.json())["job_id"]
        _ready_managed_record(gw._ensure_jobs().store, detach_id)

        async def route_error_detach(target, **kwargs):
            return SimpleNamespace(
                status="unavailable",
                code="route_not_connected",
                records=(),
            )

        transport.detach_job = route_error_detach
        response = await client.post(
            f"/v1/jobs/{detach_id}/detach",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert response.status == 409, await response.text()
        body = await response.json()
        assert body["code"] == "route_not_connected"
        assert "managed detach is unavailable" not in body["message"]

        submit2 = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "route-error-cancel",
            },
        )
        assert submit2.status == 200, await submit2.text()
        cancel_id = (await submit2.json())["job_id"]

        async def route_error_cancel(target, **kwargs):
            return SimpleNamespace(
                status="unavailable",
                code="route_not_connected",
                records=(),
            )

        transport.cancel_job = route_error_cancel
        response2 = await client.post(
            f"/v1/jobs/{cancel_id}/cancel",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert response2.status == 409, await response2.text()
        body2 = await response2.json()
        assert body2["code"] == "route_not_connected"
        assert "unsupported_capability" not in body2["message"]

        # A distinct real helper failure is surfaced in the message rather
        # than collapsed to the generic capability-unavailable message.
        submit3 = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "helper-error-detach",
            },
        )
        assert submit3.status == 200, await submit3.text()
        detach3 = (await submit3.json())["job_id"]
        _ready_managed_record(gw._ensure_jobs().store, detach3)

        async def helper_error_detach(target, **kwargs):
            return SimpleNamespace(
                status="rejected", code="relay_state_missing", records=()
            )

        transport.detach_job = helper_error_detach
        response3 = await client.post(
            f"/v1/jobs/{detach3}/detach",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert response3.status == 400, await response3.text()
        body3 = await response3.json()
        assert "relay_state_missing" in body3["message"]
        assert "managed detach is unavailable" not in body3["message"]
    finally:
        await client.close()
        await gw.stop()
