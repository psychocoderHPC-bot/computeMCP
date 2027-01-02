# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Gateway HTTP coverage for config v2 queue-local environments.

Covers loader/capability/status, HTTP preview/render, policy HTTP isolation,
concurrent gateway admission, replay and uncertainty, parity and audit, legacy
contracts, account/root identity, discovery stubs, drafts and test-only
grants, quota caps, split includes and enrollment approval.  Everything is
offline: temporary configs/stores, synthetic fixtures and a fake typed Slurm
transport.  No real scheduler, container, SSH route or network is contacted.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import logging
import textwrap
import threading
from pathlib import Path
from types import SimpleNamespace

import asyncssh
import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs as jobcore
from compute_mcp.auth import hash_token
from compute_mcp.config import (
    ClientConfig,
    ConfigError,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
    load_config,
    parse_config,
)
from compute_mcp.gateway import Gateway, JobNotReady
from compute_mcp.slurm_draft import _render_generic_toml
from compute_mcp.ssh_backend import StaleConnectionError
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    ResourceVector,
    deployment_identity_for,
    plan_summary as slurm_plan_summary,
    resolve_effective_plan,
)
from test_slurm_draft_v2 import (
    base_v2_raw,
    node_record,
    raw_with_next_runnable,
    raw_without_hooks,
)

OBSERVED = "2023-11-14T22:13:20Z"
PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_C = "SHA256:" + "C" * 43
PIN_D = "SHA256:" + "D" * 43
IMAGE_DIGEST = "sha256:" + "0123456789abcdef" * 4
CLEAN_IMAGE = "/scratch/operator/prepared/benchmark.sif"
STORAGE_ROOT = "/scratch/operator/computemcp"
HOME_BASE = "/scratch/operator/homes"
CLIENT_KEY_PATH = "/home/operator/.ssh/computemcp"

PARTITION_SHAPES = {
    "gpu-v100-int": (48, 300000, 4),
    "gpu-h100": (128, 1024000, 8),
    "gpu-next": (48, 300000, 1),
    "cpu-new": (48, 300000, 0),
}


def nodes_record(partition, node):
    return {
        "partition": partition,
        "node": node,
        "state": "mixed" if partition == "gpu-v100-int" else "idle",
        "state_flags": ["drain"] if partition == "gpu-v100-int" else [],
        "unavailable": partition == "gpu-v100-int",
        "reason": "Incorrect node config" if partition == "gpu-v100-int" else None,
        "cpus": 48,
        "memory_mib": 300000,
        "gres": "",
        "gpus": [],
        "gpu_count": 0,
        "features": ["v100"],
        "partition_state": "up",
        "partition_unavailable": False,
    }

LEGACY_PREVIEW_KEYS = (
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
)


def _modernize_fixture(raw: dict) -> dict:
    """Adapt the shared draft fixture to the canonical stage/limits schema."""
    for target in raw.get("targets", {}).values():
        if not isinstance(target, dict):
            continue
        slurm = target.get("slurm")
        if isinstance(slurm, dict):
            for stage, map_key in (("sbatch", "sbatch-map"), ("srun", "srun-map")):
                if map_key in slurm:
                    mapping = slurm.pop(map_key)
                    stage_value = slurm.get(stage)
                    if not isinstance(stage_value, dict):
                        stage_value = {}
                    nested = stage_value.setdefault("mapping", {})
                    if isinstance(nested, dict) and isinstance(mapping, dict):
                        nested.update(mapping)
                    slurm[stage] = stage_value
        queues = target.get("queues")
        if not isinstance(queues, dict):
            continue
        for queue in queues.values():
            if not isinstance(queue, dict):
                continue
            if "limits" not in queue:
                limits = {}
                for old_key, new_key in (
                    ("max-nodes", "nodes"),
                    ("max-gpus-per-node", "gpus-per-node"),
                    ("max-cpus-per-node", "cpus-per-node"),
                    ("max-mem-per-node", "mem-per-node"),
                    ("max-time", "time"),
                ):
                    if old_key in queue:
                        limits[new_key] = queue.pop(old_key)
                if limits:
                    queue["limits"] = limits
            stages = queue.get("stages")
            if isinstance(stages, dict):
                for stage, map_key in (("sbatch", "sbatch-map"), ("srun", "srun-map")):
                    if map_key in stages:
                        mapping = stages.pop(map_key)
                        stage_value = stages.get(stage)
                        if not isinstance(stage_value, dict):
                            stage_value = {}
                        nested = stage_value.setdefault("mapping", {})
                        if isinstance(nested, dict) and isinstance(mapping, dict):
                            nested.update(mapping)
                        stages[stage] = stage_value
    return raw


def gateway_raw() -> dict:
    """Complete v2 fixture including the two-line queue compute hook."""
    return _modernize_fixture(copy.deepcopy(base_v2_raw()))


def shared_raw() -> dict:
    raw = gateway_raw()
    raw["targets"]["rosi"]["slurm"]["shared-queue"] = "q-v100"
    raw["clients"]["alpaka"]["access"]["rosi"]["shared-create"] = True
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "shared-use"
    ] = True
    raw["clients"]["restricted"]["access"]["rosi"]["queues"]["q-v100"][
        "shared-use"
    ] = True
    return raw


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


class FakeTunnel:
    def __init__(self) -> None:
        self.connection = object()
        self.route = "rosi"
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = None
        self.deploy_dir = "/scratch/operator/bundle"
        self._alive = True

    def is_alive(self) -> bool:
        return self._alive

    async def stop(self, *, close_connection: bool = True) -> None:
        self._alive = False


class FakeTransport:
    """Typed transport double: records every call and never submits to Slurm."""

    def __init__(
        self,
        *,
        env_support: bool = True,
        delay: float = 0.0,
        fail_submit: object = None,
        placement_overrides_v1: bool = True,
        derived_clean_v1: bool = True,
    ) -> None:
        self.env_support = env_support
        self.placement_overrides_v1 = placement_overrides_v1
        self.derived_clean_v1 = derived_clean_v1
        self.delay = delay
        self.fail_submit = fail_submit
        self.submits: list[tuple[object, object, str, str]] = []
        self.submit_settings: list[dict[str, str]] = []
        self.test_calls: list[object] = []
        self.inspect_calls: list[object] = []
        self.attach_calls: list[dict[str, object]] = []
        self.observe_calls: list[dict[str, object]] = []
        self.cancel_calls: list[dict[str, object]] = []
        self._seq = 55554

    def capabilities(self, target=None) -> dict[str, object]:
        return {
            "available": True,
            "operations": [
                "INSPECT",
                "TEST_ONLY",
                "SUBMIT",
                "ATTACH",
                "DETACH",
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
                "nodes",
            ],
            "protocol": 1,
            "helper_protocol": 1,
            "min_helper_protocol": 1,
            "mux_protocol": 1,
            "environment_support": self.env_support,
            "job_name_binding_v1": True,
            "stdout_stderr_separated": True,
            "test_only_estimate": True,
            "build_manifest_v2": True,
            "headless_jobs_v1": True,
            "target_workspace_v1": True,
            "job_artifacts_v1": True,
            "placement_overrides_v1": self.placement_overrides_v1,
            "test_only_placement_verify_v1": True,
            "derived_clean_v1": self.derived_clean_v1,
            "renderer_revision": "computemcp-slurm-renderer-v3",
            "parser_version": "computemcp-slurm-ops-parser-v8",
            "bundle_revision": 8,
            "parser_versions": {
                "sinfo": "fake-v2",
                "nodes": "nodes-delimited-v1",
                "squeue": "fake-v2",
                "sacct": "sacct-delimited-v4",
                "sacctmgr": "fake-v2",
                "squeue_binding": "squeue-binding-v4",
                "sacct_binding": "sacct-binding-v4",
                "sbatch": "sbatch-delimited-v1",
            },
        }

    async def inspect(self, target, request, *, timeout=None):
        self.inspect_calls.append(request)
        kind = getattr(request, "kind", None) or getattr(request, "op", None)
        filters = getattr(request, "filters", None)
        partition = getattr(filters, "partition", None) if filters is not None else None
        records = []
        parser_version = "fake-v2"
        if kind in ("partitions", "discover_partitions"):
            for name, (cpus, memory_mib, gpus) in PARTITION_SHAPES.items():
                if partition and partition != name:
                    continue
                records.append(
                    node_record(
                        name,
                        f"node-{name}",
                        cpus=cpus,
                        memory_mib=memory_mib,
                        gpus=gpus,
                    )
                )
        elif kind == "nodes":
            # Intentionally over-broad: the gateway must retain only rows of
            # the authorized queue partition.
            for name in ("gpu-v100-int", "gpu-h100", "hidden-part"):
                records.append(nodes_record(name, f"node-{name}"))
            parser_version = "nodes-delimited-v1"
        elif kind == "accounting":
            parser_version = "sacct-delimited-v4"
        variant = None
        if kind == "accounting":
            variant = (
                "timed_out"
                if any(
                    isinstance(row, dict) and "timed_out" in row
                    for row in records
                )
                else "base"
            )
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=tuple(records),
            observed_at=OBSERVED,
            parser_version=parser_version,
            remote_cost=1,
            sacct_field_variant=variant,
        )

    async def test_only(self, target, request, *, timeout=None):
        self.test_calls.append(request)
        return SimpleNamespace(
            status="ok",
            code="test_passed",
            records=[
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 0,
                    "diagnostics": [],
                }
            ],
            observed_at=OBSERVED,
            parser_version="sbatch-delimited-v1",
            remote_cost=1,
        )

    async def submit_plan(self, target, plan, **kwargs):
        if self.delay:
            await asyncio.sleep(self.delay)
        settings = kwargs.get("settings")
        if isinstance(self.fail_submit, tuple):
            status, code = self.fail_submit
            self.submits.append((plan, settings, status, code))
            return SimpleNamespace(status=status, code=code, records=())
        if self.fail_submit == "raise":
            self.submits.append((plan, settings, "raise", ""))
            raise RuntimeError("simulated lost submit acknowledgment")
        self._seq += 1
        self.submits.append((plan, settings, "ok", "accepted"))
        if isinstance(settings, dict):
            self.submit_settings.append(dict(settings))
        return SimpleNamespace(
            status="ok",
            code="accepted",
            records=[
                {
                    "scheduler_id": str(self._seq),
                    "cluster": "testcluster",
                }
            ],
        )

    async def attach_job(self, target, **kwargs):
        self.attach_calls.append(kwargs)
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=[
                {
                    "relay_endpoint": "127.0.0.1:4567",
                    "node": "node-1",
                    "container_endpoint": "127.0.0.1:2222",
                }
            ],
        )

    async def detach_job(self, target, **kwargs):
        return SimpleNamespace(status="ok", code="ok", records=())

    async def observe_job(self, target, **kwargs):
        self.observe_calls.append(kwargs)
        scheduler_id = kwargs.get("scheduler_id")
        records = (
            ()
            if scheduler_id is None
            else (
                {
                    "scheduler_id": str(scheduler_id),
                    "state": "PENDING",
                },
            )
        )
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=records,
            parser_version="squeue-binding-v4",
        )

    async def cancel_job(self, target, **kwargs):
        self.cancel_calls.append(kwargs)
        return SimpleNamespace(status="ok", code="ok", records=())


def _with_admin(cfg: GatewayConfig) -> GatewayConfig:
    admin = ClientConfig(
        client_id="admin",
        token_sha256=hash_token("tok-admin"),
        allow_all=True,
        targets=frozenset(cfg.targets),
        admin=True,
    )
    return dataclasses.replace(cfg, clients={**cfg.clients, "admin": admin})


async def open_gateway(
    tmp_path: Path,
    *,
    raw: dict | None = None,
    cfg: GatewayConfig | None = None,
    transport: FakeTransport | None = None,
    admin: bool = False,
    state_name: str = "state",
    open_route: bool = True,
    config_path: Path | None = None,
):
    if cfg is None:
        cfg = parse_config(copy.deepcopy(raw if raw is not None else gateway_raw()))
    if admin:
        cfg = _with_admin(cfg)
    transport = transport or FakeTransport()
    gw = Gateway(
        cfg,
        state_root=tmp_path / state_name,
        slurm_transport=transport,
    )

    async def opener(target, route, factor):
        return FakeTunnel()

    gw.route_opener = opener
    if open_route:
        await gw.open_target("rosi")
    return SimpleNamespace(
        gw=gw,
        cfg=cfg,
        raw=raw,
        transport=transport,
        config_path=config_path,
    )


async def http_client(gw: Gateway, factory):
    client = TestClient(TestServer(factory))
    await client.start_server()
    return client


def _jsonable(value):
    return json.loads(json.dumps(value, default=dict, sort_keys=True))


# ---------------------------------------------------------------------------
# loader, capabilities, status, default environment
# ---------------------------------------------------------------------------


async def test_gateway_capabilities_status_default_env_and_hidden_names(
    tmp_path,
):
    raw = gateway_raw()
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    assert cfg.config_version == 2
    # loader round-trips every grant and limit.
    assert cfg.clients["alpaka"].slurm_policy.access["rosi"].max_jobs == 2
    q_v100 = cfg.clients["alpaka"].slurm_policy.access["rosi"].queues["q-v100"]
    assert set(q_v100.environments) == {"development", "benchmark"}
    assert q_v100.max_jobs == 2
    assert cfg.clients["restricted"].slurm_policy.access["rosi"].max_jobs == 1
    env = await open_gateway(tmp_path, cfg=cfg, config_path=config_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-alpaka")
        )
        assert caps.status == 200, await caps.text()
        body = await caps.json()
        assert body["version"] == 1
        assert body["capability_version"] == 2
        assert body["queue_environments"] is True
        assert body["config_versions"] == [2]
        assert body["environment_support"] is True
        assert body["helper_protocol_capabilities"]["placement_overrides_v1"] is True
        assert body["helper_protocol_capabilities"]["derived_clean_v1"] is True
        assert body["helper"]["derived_clean_v1"] is True
        assert set(body["queue_profiles"]) == {
            "q-v100",
            "q-h100",
            "cpu-new",
            "next",
        }
        dev_caps = body["queue_profiles"]["q-v100"]["environments"]["development"]
        assert dev_caps["gpus_per_node"] == 1
        assert dev_caps["nodes"] == 1
        assert dev_caps["walltime_minutes"] == 120
        bench_caps = body["queue_profiles"]["q-v100"]["environments"]["benchmark"]
        assert bench_caps["gpus_per_node"] == 4
        assert bench_caps["walltime_minutes"] == 360
        assert body["queue_profiles"]["q-v100"]["default_environment"] == "development"
        text = json.dumps(body)
        for secret in (
            PIN_A,
            PIN_B,
            PIN_C,
            PIN_D,
            CLEAN_IMAGE,
            HOME_BASE,
            STORAGE_ROOT,
            CLIENT_KEY_PATH,
            "host_key_sha256",
        ):
            assert secret not in text

        # Status is environment aware and hidden names never leak.
        status_resp = await client.get(
            "/v1/targets/rosi", headers=auth("tok-restricted")
        )
        assert status_resp.status == 200, await status_resp.text()
        status = await status_resp.json()
        assert "usage" in status and "effective_rights" in status
        assert set(status["usage"]["queues"]) == {"q-v100"}
        assert set(status["slurm_capabilities"]["queue_profiles"]) == {"q-v100"}
        assert list(status["slurm_capabilities"]["queue_profiles"]["q-v100"]["environments"]) == [
            "development"
        ]
        restricted_text = json.dumps(status)
        for hidden in ("benchmark", "q-h100", "cpu-new", "next"):
            assert hidden not in restricted_text
        assert "usage" in status and status["usage"]["target"]["max_jobs"] == 1

        # Default selection resolves the queue default environment.
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100"},
        )
        assert preview.status == 200, await preview.text()
        plan = await preview.json()
        assert plan["environment"] == "development"
        assert plan["deployment_id"] == "rosi/queues/q-v100/environments/development"
        assert plan["resources"] == {
            "nodes": 1,
            "gpus": 1,
            "cpus": 12,
            "memory_mib": 75000,
        }
        assert plan["walltime_minutes"] == 120
        assert plan["defaults_origin"]["gpus_per_node"] == "local"
        assert plan["requested_selectors"] == {
            "queue": {"named": "q-v100"},
            "environment": {"omitted": True},
        }
        assert "usage" in plan and plan["usage"]["target"]["max_jobs"] == 2
        preview_text = json.dumps(plan)
        for secret in (
            PIN_A,
            PIN_B,
            CLEAN_IMAGE,
            HOME_BASE,
            STORAGE_ROOT,
            CLIENT_KEY_PATH,
            "site-login",
        ):
            assert secret not in preview_text
        provision = plan["provision_env"]
        assert provision["COMPUTEMCP_ENVIRONMENT"] == "development"
        assert provision["COMPUTEMCP_DEPLOYMENT_ID"].endswith(
            "rosi/queues/q-v100/environments/development"
        )
        assert provision["COMPUTEMCP_SSH_USER"] == "developer"
        assert provision["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
        assert provision["COMPUTEMCP_ENVIRONMENT_DIR"] == ""
        assert provision["COMPUTEMCP_HOME_BASE"] == ""
        assert provision["COMPUTEMCP_STORAGE_ROOT"] == ""
        assert provision["COMPUTEMCP_PROVISION_ENV"] == ""
        assert provision["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == ""

        listed = await client.get("/v1/targets", headers=auth("tok-restricted"))
        assert listed.status == 200
        for item in (await listed.json())["targets"]:
            assert set(item["usage"]["queues"]) == {"q-v100"}
    finally:
        await client.close()
        await env.gw.stop()

    # exactly one local environment is the implicit default.
    single = gateway_raw()
    del single["targets"]["rosi"]["queues"]["q-h100"]["default-environment"]
    single_env = await open_gateway(tmp_path, raw=single, state_name="state-single")
    single_client = await http_client(single_env.gw, single_env.gw.create_app())
    try:
        resp = await single_client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-h100"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["environment"] == "development"
    finally:
        await single_client.close()
        await single_env.gw.stop()

    # an unauthorized default fails closed and never falls back.
    unauthorized = gateway_raw()
    unauthorized["clients"]["restricted"]["access"]["rosi"]["queues"]["q-v100"] = {
        "environments": ["benchmark"],
        "max-jobs": 1,
    }
    unauth_env = await open_gateway(
        tmp_path, raw=unauthorized, state_name="state-unauth"
    )
    unauth_client = await http_client(unauth_env.gw, unauth_env.gw.create_app())
    try:
        resp = await unauth_client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100"},
        )
        assert resp.status == 403, await resp.text()
        body = await resp.json()
        assert body["code"] == "operation_denied"
        assert "default environment" in body["message"]

        explicit = await unauth_client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100", "environment": "benchmark"},
        )
        assert explicit.status == 200, await explicit.text()
        assert (await explicit.json())["environment"] == "benchmark"
    finally:
        await unauth_client.close()
        await unauth_env.gw.stop()

    # multiple environments without a default are rejected at load.
    missing_default = gateway_raw()
    del missing_default["targets"]["rosi"]["queues"]["q-v100"][
        "default-environment"
    ]
    with pytest.raises(ConfigError):
        parse_config(missing_default)
    # A default naming a missing local environment is also rejected.
    bad_default = gateway_raw()
    bad_default["targets"]["rosi"]["queues"]["q-v100"][
        "default-environment"
    ] = "ghost"
    with pytest.raises(ConfigError):
        parse_config(bad_default)


# ---------------------------------------------------------------------------
# HTTP preview/render table, CPU-only, over-cap, full-node conflicts
# ---------------------------------------------------------------------------


async def test_preview_render_table_cpu_only_caps_and_full_node_conflicts_http(
    tmp_path,
):
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        cases = [
            (
                {"queue": "q-v100", "environment": "development"},
                (1, 1, 12, 75000, 120, "--time=02:00:00", "--gres=gpu:1"),
            ),
            (
                {
                    "queue": "q-v100",
                    "environment": "development",
                    "overrides": {"gpus-per-node": 2},
                },
                (1, 2, 24, 150000, 120, "--time=02:00:00", "--gres=gpu:2"),
            ),
            (
                {"queue": "q-v100", "environment": "benchmark"},
                (1, 4, 48, 300000, 360, "--time=06:00:00", "--gres=gpu:4"),
            ),
        ]
        for payload, expected in cases:
            resp = await client.post(
                "/v1/targets/rosi/preview", headers=auth("tok-alpaka"), json=payload
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            nodes, gpus, cpus, mem, walltime, time_arg, gres_arg = expected
            assert body["resources"] == {
                "nodes": nodes,
                "gpus": gpus,
                "cpus": cpus,
                "memory_mib": mem,
            }
            assert body["walltime_minutes"] == walltime
            joined = " ".join(body["sbatch_args"])
            assert time_arg in joined
            assert gres_arg in joined
            assert body["rendered"]["sbatch_argv"][: len(body["sbatch_args"])] == body["sbatch_args"]
            assert "--parsable" in body["rendered"]["sbatch_argv"]
            assert body["rendered"]["mode"] == "submit"

        # Two full nodes clear inherited partial defaults and charge full shape.
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"nodes": 2},
            },
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["resources"] == {
            "nodes": 2,
            "gpus": 8,
            "cpus": 96,
            "memory_mib": 600000,
        }
        joined = " ".join(body["sbatch_args"])
        assert "--nodes=2" in joined
        assert "--gres=gpu:4" in joined
        assert "--time=02:00:00" in joined

        # Over-cap overrides and full-node partial conflicts fail before submit.
        for bad in (
            {
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"gpus-per-node": 99},
            },
            {
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"nodes": 2, "gpus-per-node": 1},
            },
            {
                "queue": "q-v100",
                "environment": "development",
                "walltime": "13:00:00",
            },
        ):
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json=bad,
            )
            assert resp.status == 422, (bad, await resp.text())
            assert (await resp.json())["code"] == "plan_invalid"
        submit_bad = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "over-cap",
                "overrides": {"gpus-per-node": 99},
            },
        )
        assert submit_bad.status == 422
        assert (await submit_bad.json())["code"] == "plan_invalid"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()

    # CPU-only queue: no GPU flags and explicit GPU override rejected.
    cpu_raw = gateway_raw()
    q_h100 = cpu_raw["targets"]["rosi"]["queues"]["q-h100"]
    q_h100.update(
        {
            "partition": "cpu",
            "node": {"cpus": 64, "gpus": 0, "memory": "64000M"},
            "allocation": {
                "single-node": "cpu-proportional",
                "multi-node": "full",
                "max-nodes": 1,
            },
        }
    )
    q_h100["limits"].update(
        {
            "gpus-per-node": 0,
            "cpus-per-node": 64,
            "mem-per-node": "64000M",
        }
    )
    q_h100["environments"]["development"] = {
        "gpus": [],
        "gpus-per-node": 4,
        "architecture": "x86_64",
        "build-location": "compute",
        "host_key_sha256": PIN_C,
        "walltime": "01:00:00",
    }
    # Remove the partial GPU default so the CPU environment is coherent.
    q_h100["environments"]["development"].pop("gpus-per-node")
    # Replace the queue tests partition reference with the new physical name.
    cpu_env = await open_gateway(
        tmp_path, raw=cpu_raw, transport=FakeTransport(), state_name="state-cpu"
    )
    cpu_client = await http_client(cpu_env.gw, cpu_env.gw.create_app())
    try:
        resp = await cpu_client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-h100", "environment": "development"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["resources"]["gpus"] == 0
        assert body["resources"]["cpus"] > 0
        assert "--gres" not in " ".join(body["sbatch_args"])
        assert "--gpus-per-node" not in " ".join(body["sbatch_args"])
        resp = await cpu_client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-h100",
                "environment": "development",
                "overrides": {"gpus-per-node": 1},
            },
        )
        assert resp.status == 422, await resp.text()
        assert cpu_env.transport.submits == []
    finally:
        await cpu_client.close()
        await cpu_env.gw.stop()


# ---------------------------------------------------------------------------
# policy HTTP isolation, cache, wildcard and hidden disclosure
# ---------------------------------------------------------------------------


async def test_policy_http_two_users_environment_isolation_cache_and_no_disclosure(
    tmp_path,
):
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        hidden_env = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100", "environment": "benchmark"},
        )
        unknown_env = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100", "environment": "ghost"},
        )
        assert hidden_env.status == 404
        assert unknown_env.status == 404
        hidden_body = await hidden_env.json()
        unknown_body = await unknown_env.json()
        assert hidden_body["code"] == unknown_body["code"] == "not_found"
        assert hidden_body["message"] == unknown_body["message"]

        hidden_queue = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-h100", "environment": "development"},
        )
        unknown_queue = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "ghost", "environment": "development"},
        )
        assert hidden_queue.status == 404
        assert unknown_queue.status == 404
        assert (await hidden_queue.json())["message"] == (
            await unknown_queue.json()
        )["message"]
        # No hidden-name disclosure in any error message or capability view.
        hidden_text = await hidden_env.text() + await hidden_queue.text()
        assert "benchmark" not in hidden_text
        assert "q-h100" not in hidden_text

        # The additive draft environment selector is forwarded and hidden
        # environments fail closed before any draft is stored.
        hidden_draft = await client.post(
            "/v1/targets/rosi/drafts",
            headers=auth("tok-restricted"),
            json={
                "partition": "gpu-v100-int",
                "environment": "benchmark",
                "name": "hidden-env-draft",
            },
        )
        assert hidden_draft.status in (403, 404), await hidden_draft.text()
        if hidden_draft.status == 404:
            assert (await hidden_draft.json())["code"] == "not_found"

        # Wildcard selectors are rejected.
        for payload in (
            {"queue": "q-v100", "environment": "*"},
            {"queue": "*", "environment": "development"},
        ):
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json=payload,
            )
            assert resp.status == 400, (payload, await resp.text())
            assert (await resp.json())["code"] == "invalid_request"

        # Inventory cache is per principal and never leaks cached rows.
        calls_before = len(env.transport.inspect_calls)
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.transport.inspect_calls) == calls_before + 1
        first = await resp.json()
        assert set(first["selection"]["queues"]) == {"q-h100", "q-v100"}
        assert {row["partition"] for row in first["rows"]} == {
            "gpu-v100-int",
            "gpu-h100",
        }
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert resp.status == 200
        assert len(env.transport.inspect_calls) == calls_before + 1

        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-restricted"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.transport.inspect_calls) == calls_before + 2
        restricted_body = await resp.json()
        assert set(restricted_body["selection"]["queues"]) == {"q-v100"}
        assert {row["partition"] for row in restricted_body["rows"]} == {
            "gpu-v100-int"
        }
        restricted_text = json.dumps(restricted_body)
        assert "q-h100" not in restricted_text
        assert "gpu-h100" not in restricted_text
        assert "benchmark" not in restricted_text
        # Hidden environment filter is identical not_found with no RPC.
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-restricted"),
            json={"operation": "partitions", "environment": "benchmark"},
        )
        assert resp.status == 404
        assert len(env.transport.inspect_calls) == calls_before + 2
    finally:
        await client.close()
        await env.gw.stop()


async def test_gateway_http_slurm_nodes_requires_queue_and_filters_partition(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["slurm"]["inspect"]["operations"].append("nodes")
    env = await open_gateway(tmp_path, raw=raw)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "nodes", "queue": "q-v100"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["operation"] == "nodes"
        assert [row["node"] for row in body["rows"]] == ["node-gpu-v100-int"]
        assert [row["partition"] for row in body["rows"]] == ["gpu-v100-int"]
        assert body["rows"][0]["queues"] == ["q-v100"]
        assert body["rows"][0]["reason"] == "Incorrect node config"
        assert set(body["selection"]["queues"]) == {"q-v100"}
        dumped = json.dumps(body, sort_keys=True)
        for hidden in ("gpu-h100", "hidden-part", "node-gpu-h100", "node-hidden-part"):
            assert hidden not in dumped
        request = env.transport.inspect_calls[-1]
        assert request.kind == "nodes"
        assert request.filters.partition == "gpu-v100-int"
        assert request.filters.queue == "q-v100"

        calls = len(env.transport.inspect_calls)
        unauthorized = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-restricted"),
            json={"operation": "nodes", "queue": "q-h100"},
        )
        assert unauthorized.status == 404, await unauthorized.text()
        assert (await unauthorized.json())["code"] == "not_found"
        missing_queue = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "nodes"},
        )
        assert missing_queue.status in (400, 422), await missing_queue.text()
        assert (await missing_queue.json())["code"] == "invalid_request"
        assert len(env.transport.inspect_calls) == calls
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# concurrent gateway admission for the last queue slot
# ---------------------------------------------------------------------------


async def test_gateway_concurrent_environment_admission_one_dispatch_after_restart(
    tmp_path,
):
    raw = gateway_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "max-jobs"
    ] = 1
    transport = FakeTransport(delay=0.05)
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        async def submit(environment: str, request_id: str):
            return await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-alpaka"),
                json={
                    "queue": "q-v100",
                    "environment": environment,
                    "request_id": request_id,
                },
            )

        first, second = await asyncio.gather(
            submit("benchmark", "race-benchmark"),
            submit("development", "race-development"),
        )
        statuses = sorted((first.status, second.status))
        assert statuses == [200, 409], (first.status, second.status)
        denied = second if second.status == 409 else first
        assert (await denied.json())["code"] == "queue_quota_exceeded"
        assert len(transport.submits) == 1
        winner_resp = first if first.status == 200 else second
        winner = await winner_resp.json()
        assert winner["environment"] in {"benchmark", "development"}
        winner_request = (
            "race-benchmark" if first.status == 200 else "race-development"
        )
        # Replay of the winning request is idempotent and does not dispatch.
        replay = await submit(winner["environment"], winner_request)
        assert replay.status == 200
        assert (await replay.json())["job_id"] == winner["job_id"]
        assert len(transport.submits) == 1
        # Exactly one durable bucket is charged.
        records = env.gw.job_store.scan()
        assert len(records) == 1
        assert records[0].schema_version == 3
        assert records[0].environment == winner["environment"]
        assert records[0].deployment_identity
    finally:
        await client.close()
        await env.gw.stop()

    # Same pool/charge after a gateway restart.
    restarted = await open_gateway(
        tmp_path,
        raw=raw,
        transport=FakeTransport(),
        state_name="state",
    )
    restarted_client = await http_client(restarted.gw, restarted.gw.create_app())
    try:
        resp = await restarted_client.get(
            "/v1/targets/rosi", headers=auth("tok-alpaka")
        )
        assert resp.status == 200
        status = await resp.json()
        assert status["usage"]["target"]["used"] == 1
        assert status["usage"]["queues"]["q-v100"]["remaining"] == 0
        denied = await restarted_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "after-restart",
            },
        )
        assert denied.status == 409
        assert (await denied.json())["code"] == "queue_quota_exceeded"
        assert restarted.transport.submits == []
    finally:
        await restarted_client.close()
        await restarted.gw.stop()


# ---------------------------------------------------------------------------
# caps inheritance, zero disables starts, lower caps, V100/H100 race
# ---------------------------------------------------------------------------


async def test_gateway_caps_inheritance_zero_lower_caps_and_h100_limit(
    tmp_path,
):
    raw = gateway_raw()
    # q-v100 omits max-jobs -> inherits target max-jobs 2.
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"].pop(
        "max-jobs", None
    )
    env = await open_gateway(tmp_path, raw=raw)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        status = await client.get("/v1/targets/rosi", headers=auth("tok-alpaka"))
        usage = (await status.json())["usage"]
        assert usage["queues"]["q-v100"]["max_jobs"] is None
        assert usage["queues"]["q-v100"]["effective_max_jobs"] == 2

        # Two V100 environment jobs fit under the inherited target cap.
        for env_name, rid in (
            ("development", "v100-dev"),
            ("benchmark", "v100-bench"),
        ):
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-alpaka"),
                json={
                    "queue": "q-v100",
                    "environment": env_name,
                    "request_id": rid,
                },
            )
            assert resp.status == 200, await resp.text()
        # A third private job (H100) hits the target cap.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-h100",
                "environment": "development",
                "request_id": "h100-over",
            },
        )
        assert resp.status == 409
        assert (await resp.json())["code"] == "job_limit_exceeded"
    finally:
        await client.close()
        await env.gw.stop()

    # Two H100 jobs on the same queue: the queue cap of one rejects the second.
    h100 = await open_gateway(
        tmp_path, raw=raw, transport=FakeTransport(), state_name="state-h100"
    )
    h100_client = await http_client(h100.gw, h100.gw.create_app())
    try:
        first = await h100_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-h100",
                "environment": "development",
                "request_id": "h100-1",
            },
        )
        assert first.status == 200, await first.text()
        second = await h100_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-h100",
                "environment": "development",
                "request_id": "h100-2",
            },
        )
        assert second.status == 409
        assert (await second.json())["code"] == "queue_quota_exceeded"
        assert len(h100.transport.submits) == 1
    finally:
        await h100_client.close()
        await h100.gw.stop()

    # Zero queue max-jobs disables new starts, but existing charges remain.
    zero_raw = gateway_raw()
    zero_raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "max-jobs"
    ] = 0
    zero = await open_gateway(tmp_path, raw=zero_raw, state_name="state-zero")
    zero_client = await http_client(zero.gw, zero.gw.create_app())
    try:
        resp = await zero_client.get(
            "/v1/targets/rosi", headers=auth("tok-alpaka")
        )
        usage = (await resp.json())["usage"]
        assert usage["queues"]["q-v100"]["effective_max_jobs"] == 0
        assert "max_jobs_zero" in usage["queues"]["q-v100"]["reasons"]
        denied = await zero_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "zero-1",
            },
        )
        assert denied.status == 409
        assert (await denied.json())["code"] == "queue_quota_exceeded"
        assert zero.transport.submits == []
    finally:
        await zero_client.close()
        await zero.gw.stop()

    # Lowering a cap after starts blocks new work but keeps existing jobs.
    lowered = gateway_raw()
    lowered["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "max-jobs"
    ] = 1
    active = await open_gateway(
        tmp_path, raw=gateway_raw(), transport=FakeTransport(), state_name="state-lower"
    )
    active_client = await http_client(active.gw, active.gw.create_app())
    try:
        first = await active_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "lower-1",
            },
        )
        assert first.status == 200
        second = await active_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "lower-2",
            },
        )
        assert second.status == 200
        await active.gw.apply_config(parse_config(copy.deepcopy(lowered)))
        status = await active_client.get(
            "/v1/targets/rosi", headers=auth("tok-alpaka")
        )
        usage = (await status.json())["usage"]
        assert usage["target"]["used"] == 2
        assert usage["queues"]["q-v100"]["remaining"] == 0
        denied = await active_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "lower-3",
            },
        )
        assert denied.status == 409
        assert (await denied.json())["code"] in (
            "queue_quota_exceeded",
            "job_limit_exceeded",
        )
        assert len(active.transport.submits) == 2
    finally:
        await active_client.close()
        await active.gw.stop()


# ---------------------------------------------------------------------------
# replay across reload, uncertainty, revocation and operator cleanup
# ---------------------------------------------------------------------------


async def test_gateway_replay_reload_uncertainty_revocation_and_cleanup(
    tmp_path,
):
    raw = gateway_raw()
    raw["server"] = {"allow_enrollment": True}
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    env = await open_gateway(
        tmp_path, cfg=cfg, transport=FakeTransport(), config_path=config_path
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        first = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "r1",
            },
        )
        assert first.status == 200, await first.text()
        record = await first.json()
        assert record["environment"] == "development"
        assert len(env.transport.submits) == 1

        replay = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "r1",
            },
        )
        assert replay.status == 200
        assert (await replay.json())["job_id"] == record["job_id"]
        assert len(env.transport.submits) == 1
        conflict = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "request_id": "r1",
            },
        )
        assert conflict.status == 409
        assert (await conflict.json())["code"] == "request_id_conflict"
        assert len(env.transport.submits) == 1

        # Reload changing the default environment keeps the original replay.
        changed = gateway_raw()
        changed["server"] = {"allow_enrollment": True}
        changed["targets"]["rosi"]["queues"]["q-v100"][
            "default-environment"
        ] = "benchmark"
        old_revision = env.gw.policy_snapshot.revision
        await env.gw.apply_config(parse_config(changed))
        assert env.gw.policy_snapshot.revision != old_revision
        replay = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "r1",
            },
        )
        assert replay.status == 200
        assert (await replay.json())["job_id"] == record["job_id"]
        assert len(env.transport.submits) == 1
        # Changed intent under the same id still conflicts.
        conflict = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "request_id": "r1",
            },
        )
        assert conflict.status == 409
        assert (await conflict.json())["code"] == "request_id_conflict"

        # Invalid reload preserves config, grants and inspection cache.
        calls = len(env.transport.inspect_calls)
        inspect = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert inspect.status == 200
        calls_after = len(env.transport.inspect_calls)
        assert calls_after == calls + 1
        good_text = config_path.read_text(encoding="utf-8")
        config_path.write_text("config-version = 2\n[broken\n", encoding="utf-8")
        with pytest.raises(ConfigError):
            await env.gw.reload()
        inspect = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert inspect.status == 200
        assert len(env.transport.inspect_calls) == calls_after
        config_path.write_text(good_text, encoding="utf-8")

        # Lost acknowledgment: uncertainty retains the charge and never retries.
        env.transport.fail_submit = "raise"
        uncertain = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "r-uncertain",
            },
        )
        assert uncertain.status == 503, await uncertain.text()
        assert "submission outcome unknown" in await uncertain.text()
        store = env.gw.job_store
        records = {r.request_id: r for r in store.scan()}
        uncertain_record = records["r-uncertain"]
        assert uncertain_record.state == jobcore.SUBMISSION_UNKNOWN
        assert uncertain_record.charged is True
        env.transport.fail_submit = None
        # Quota is still consumed by the uncertainty (target cap 2).
        status = await client.get("/v1/targets/rosi", headers=auth("tok-alpaka"))
        usage = (await status.json())["usage"]
        assert usage["target"]["used"] == 2
        denied = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "r-third",
            },
        )
        assert denied.status == 409

        # Revoke alpaka access: hidden target, no new use, operator cleanup works.
        revoked = gateway_raw()
        revoked["server"] = {"allow_enrollment": True}
        revoked["clients"]["alpaka"]["access"] = {}
        await env.gw.apply_config(parse_config(revoked))
        hidden = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert hidden.status == 404
        assert (await hidden.json())["code"] == "not_found"
        # Existing records remain durable and operator cleanup succeeds.
        operator = env.gw._operator_client()
        cancelled = await env.gw.cancel_job(operator, record["job_id"])
        assert cancelled["state"] in (jobcore.TERMINAL, jobcore.STOPPING)
        assert env.transport.cancel_calls
        assert env.gw.job_store.load_record(record["job_id"]).state == (
            jobcore.STOPPING
        )

        # A fresh gateway reconstructs the frozen 3-schema identity and rejects
        # tampered deployment identity.
        restarted = await open_gateway(
            tmp_path,
            cfg=load_config(config_path),
            transport=FakeTransport(),
            state_name="state",
        )
        restarted.gw._ensure_jobs()
        restored = restarted.gw.job_store.load_record(record["job_id"])
        plan = restarted.gw._reconstruct_managed_plan_from_record(restored)
        assert plan is not None
        assert plan.environment == "development"
        assert plan.deployment_id == record["deployment_id"]
        assert restored.settings["COMPUTEMCP_ENVIRONMENT"] == "development"
        assert restored.settings["COMPUTEMCP_SSH_USER"] == "developer"
        assert "deployment_identity" not in _jsonable(record)
        tampered = restarted.gw.job_store.load_record(record["job_id"])
        tampered.deployment_identity["container_user"] = "attacker"
        assert restarted.gw._reconstruct_managed_plan_from_record(tampered) is None
        await restarted.gw.stop()
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.parametrize("nodes", [1, 2])
async def test_gateway_reconstructs_multi_node_private_plan(tmp_path, nodes):
    raw = gateway_raw()
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    env = await open_gateway(
        tmp_path,
        cfg=load_config(config_path),
        transport=FakeTransport(),
        config_path=config_path,
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        response = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": f"reconstruct-{nodes}",
                "overrides": {"nodes": nodes},
            },
        )
        assert response.status == 200, await response.text()
        record = await response.json()
        assert record["resources"]["nodes"] == nodes
    finally:
        await client.close()
        await env.gw.stop()

    restarted = await open_gateway(
        tmp_path,
        cfg=load_config(config_path),
        transport=FakeTransport(),
        state_name="state",
    )
    try:
        restarted.gw._ensure_jobs()
        restored = restarted.gw.job_store.load_record(record["job_id"])
        plan = restarted.gw._reconstruct_managed_plan_from_record(restored)
        assert plan is not None
        assert plan.resources.nodes == nodes
        assert plan.plan_digest == restored.plan_digest
        assert plan.intent_digest == restored.intent_digest
    finally:
        await restarted.gw.stop()


# ---------------------------------------------------------------------------
# HTTP parity with the resolver/inspection services and structured audit
# ---------------------------------------------------------------------------


async def test_gateway_http_parity_filtered_inventory_and_audit(
    tmp_path, caplog
):
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        snapshot = env.gw.policy_snapshot
        for payload, overrides in (
            (
                {
                    "queue": "q-v100",
                    "environment": "development",
                    "overrides": {"gpus-per-node": 2},
                },
                {"gpus-per-node": 2},
            ),
            ({"queue": "q-v100", "environment": "benchmark"}, {}),
            (
                {
                    "queue": "q-v100",
                    "environment": "development",
                    "overrides": {"nodes": 2},
                },
                {"nodes": 2},
            ),
        ):
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json=payload,
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            expected = resolve_effective_plan(
                snapshot,
                PlanInput(
                    principal="alpaka",
                    target="rosi",
                    kind="private",
                    queue="q-v100",
                    environment=payload["environment"],
                    overrides=overrides,
                ),
                mode="preview",
            )
            summary = _jsonable(slurm_plan_summary(expected))
            assert body["planned"] == summary
            assert body["effective_plan"] == summary
            assert body["plan_digest"] == expected.plan_digest
            assert body["resources"] == summary["resources"]
            assert body["node_shape"] == summary["node_shape"]
            assert body["walltime_minutes"] == expected.walltime_minutes
            assert body["sbatch_args"] == summary["args"]["sbatch"]
            assert body["srun_args"] == summary["args"]["srun"]
            assert body["environment"] == expected.environment
            assert body["deployment_id"] == expected.deployment_id
            assert body["defaults_origin"] == _jsonable(expected.defaults_origin)
            assert body["usage"]["target"]["max_jobs"] == 2

        # Equal error semantics for hidden and unknown environments/queues.
        responses = []
        for body in (
            {"queue": "q-v100", "environment": "benchmark"},
            {"queue": "q-v100", "environment": "ghost"},
        ):
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-restricted"),
                json=body,
            )
            responses.append((resp.status, await resp.json()))
        assert responses[0][0] == responses[1][0] == 404
        assert responses[0][1]["code"] == responses[1][1]["code"]
        assert responses[0][1]["message"] == responses[1][1]["message"]

        # HTTP inventory equals the inspection service payload.
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-restricted"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert resp.status == 200, await resp.text()
        http_payload = await resp.json()
        service_payload = (
            await env.gw.inspection_service.inspect(
                snapshot,
                "restricted",
                "rosi",
                "partitions",
                environment="development",
            )
        ).to_dict()
        assert http_payload == _jsonable(service_payload)
        assert {row["partition"] for row in http_payload["rows"]} == {
            "gpu-v100-int"
        }
        assert set(http_payload["selection"]["queues"]) == {"q-v100"}

        # Structured audit carries safe environment/deployment identifiers and
        # the caller correlation ID, without secrets, scripts or protected paths.
        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        caplog.clear()
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers={
                **auth("tok-alpaka"),
                "X-Correlation-ID": "corr-1",
            },
            json={"queue": "q-v100", "environment": "development"},
        )
        assert resp.status == 200
        assert resp.headers.get("X-Correlation-ID") == "corr-1"
        records = [
            json.loads(rec.getMessage().split(" ", 1)[1])
            for rec in caplog.records
            if rec.getMessage().startswith("slurm_audit ")
        ]
        assert records
        audit = records[-1]
        assert audit["event"] == "slurm_audit"
        assert audit["correlation_id"] == "corr-1"
        assert audit["operation"] == "preview"
        assert audit["environment"] == "development"
        assert audit["deployment_id"].endswith(
            "rosi/queues/q-v100/environments/development"
        )
        audit_text = json.dumps(audit)
        for forbidden in (
            PIN_A,
            CLEAN_IMAGE,
            HOME_BASE,
            STORAGE_ROOT,
            "#!/usr/bin/env bash",
            "tok-alpaka",
        ):
            assert forbidden not in audit_text

        submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers={
                **auth("tok-alpaka"),
                "X-Correlation-ID": "corr-submit",
            },
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "request_id": "audit-submit",
            },
        )
        assert submit.status == 200, await submit.text()
        submitted = await submit.json()
        records = [
            json.loads(rec.getMessage().split(" ", 1)[1])
            for rec in caplog.records
            if rec.getMessage().startswith("slurm_audit ")
        ]
        audit = records[-1]
        assert audit["correlation_id"] == "corr-submit"
        assert audit["operation"] == "sbatch"
        assert audit["environment"] == "benchmark"
        assert audit["deployment_id"] == submitted["deployment_id"]
        assert audit["job_id"] == submitted["job_id"]
        audit_text = json.dumps(audit)
        assert CLEAN_IMAGE not in audit_text
        assert IMAGE_DIGEST not in audit_text
        assert PIN_B not in audit_text
        assert "#!/usr/bin/env bash" not in audit_text
    finally:
        await client.close()
        await env.gw.stop()


async def test_target_sbatch_disconnected_canonical_route_returns_route_closed(
    tmp_path,
):
    transport = FakeTransport(env_support=True)
    original_capabilities = transport.capabilities

    def capabilities_without_build_manifest(target=None):
        caps = original_capabilities(target)
        caps["build_manifest_v2"] = False
        return caps

    transport.capabilities = capabilities_without_build_manifest
    env = await open_gateway(
        tmp_path,
        raw=gateway_raw(),
        open_route=False,
        transport=transport,
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "disconnected-route",
            },
        )
        assert resp.status == 409, await resp.text()
        body = await resp.json()
        assert body["code"] == "route_closed"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# legacy v1 / unprofiled gateway contract and environment rejection
# ---------------------------------------------------------------------------


def _legacy_unprofiled_gateway() -> Gateway:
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
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("tok-alpaka"),
                targets=("hal",),
            ),
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("tok-admin"),
                allow_all=True,
                admin=True,
            ),
        },
    )
    return Gateway(cfg, state_root=None)


async def test_preview_reports_fakeroot_writable_serialization_without_admission_change(
    tmp_path,
):
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["root_mode"] == "fakeroot"
        assert body["environment"] == "development"
        assert body["writable_concurrency"] == 1
        assert body["queue_behavior"] == "serialized"
        assert body["budgets"]["writable_concurrency"] == 1
        assert body["budgets"]["queue_behavior"] == "serialized"
        # max_jobs admission stays the in-flight quota (2 here); concurrency
        # reporting is additive and does not reject the second job.
        assert body["usage"]["target"]["max_jobs"] == 2
        assert body["quota_remaining"]["job_slots"] == 2
        assert body["quota_available"] is True

        clean_resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "benchmark"},
        )
        assert clean_resp.status == 200, await clean_resp.text()
        clean_body = await clean_resp.json()
        assert clean_body["root_mode"] == "clean"
        assert clean_body["writable_concurrency"] is None
        assert clean_body["queue_behavior"] == "parallel"
        assert clean_body["budgets"]["writable_concurrency"] is None
        assert clean_body["budgets"]["queue_behavior"] == "parallel"
        parallel_budget = env.gw._preview_budgets({}, None, None)
        assert parallel_budget["writable_concurrency"] is None
        assert parallel_budget["queue_behavior"] == "parallel"
    finally:
        await client.close()
        await env.gw.stop()


def test_frozen_identity_mismatch_accepts_clean_sources_and_rejects_drift():
    """Operator/legacy/derived clean settings match frozen identities."""
    from compute_mcp.bundle import environment_settings_for_plan

    def identity_and_settings(raw):
        cfg = parse_config(raw)
        target = cfg.targets["rosi"]
        profile = cfg.policy_snapshot.targets["rosi"].queues["q-v100"]
        plan = resolve_effective_plan(
            cfg.policy_snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi",
                kind="private",
                queue="q-v100",
                environment="benchmark",
            ),
            mode="preview",
        )
        settings = dict(environment_settings_for_plan(target, plan))
        identity = dict(deployment_identity_for(target, profile, "benchmark"))
        return identity, settings

    def record_for(identity, settings, job_id="job-" + "1" * 32):
        settings = dict(settings)
        settings["COMPUTEMCP_JOB_ID"] = job_id
        return SimpleNamespace(
            settings=settings,
            target=identity["target"],
            queue=identity["queue"],
            environment=identity["environment"],
            partition=identity["partition"],
            deployment_id=identity["deployment_id"],
            recipe_build_revision=identity["recipe_build_revision"],
            job_id=job_id,
            root_mode=identity["root_mode"],
        )

    operator_identity, operator_settings = identity_and_settings(gateway_raw())
    assert "clean_source" not in operator_identity
    assert operator_settings["COMPUTEMCP_CLEAN_SOURCE"] == "operator"
    assert (
        Gateway._frozen_identity_mismatch(
            record_for(operator_identity, operator_settings),
            operator_identity,
        )
        is False
    )

    legacy_settings = dict(operator_settings)
    legacy_settings.pop("COMPUTEMCP_CLEAN_SOURCE")
    legacy_settings.pop("COMPUTEMCP_DERIVED_SOURCE_REVISION", None)
    assert (
        Gateway._frozen_identity_mismatch(
            record_for(operator_identity, legacy_settings),
            operator_identity,
        )
        is False
    )

    bad_source_settings = dict(operator_settings)
    bad_source_settings["COMPUTEMCP_CLEAN_SOURCE"] = "derived"
    assert (
        Gateway._frozen_identity_mismatch(
            record_for(operator_identity, bad_source_settings),
            operator_identity,
        )
        is True
    )
    bad_revision_settings = dict(operator_settings)
    bad_revision_settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"] = (
        "sha256:" + "a" * 64
    )
    assert (
        Gateway._frozen_identity_mismatch(
            record_for(operator_identity, bad_revision_settings),
            operator_identity,
        )
        is True
    )

    derived_raw = gateway_raw()
    bench_raw = derived_raw["targets"]["rosi"]["queues"]["q-v100"][
        "environments"
    ]["benchmark"]
    bench_raw.pop("clean-image", None)
    bench_raw.pop("image-digest", None)
    bench_raw.pop("host_key_sha256", None)
    derived_identity, derived_settings = identity_and_settings(derived_raw)
    assert derived_identity["clean_source"] == "derived"
    assert derived_settings["COMPUTEMCP_CLEAN_SOURCE"] == "derived"
    assert (
        Gateway._frozen_identity_mismatch(
            record_for(derived_identity, derived_settings),
            derived_identity,
        )
        is False
    )
    derived_bad_source = dict(derived_settings)
    derived_bad_source["COMPUTEMCP_CLEAN_SOURCE"] = "operator"
    assert (
        Gateway._frozen_identity_mismatch(
            record_for(derived_identity, derived_bad_source),
            derived_identity,
        )
        is True
    )
    derived_bad_revision = dict(derived_settings)
    derived_bad_revision["COMPUTEMCP_DERIVED_SOURCE_REVISION"] = (
        "sha256:" + "f" * 64
    )
    assert (
        Gateway._frozen_identity_mismatch(
            record_for(derived_identity, derived_bad_revision),
            derived_identity,
        )
        is True
    )


async def test_legacy_gateway_preview_unknown_fields_and_environment_selector(
    tmp_path,
):
    gw = _legacy_unprofiled_gateway()
    gw.state_root = tmp_path / "state"
    gw.slurm_transport = FakeTransport(env_support=False)
    client = await http_client(gw, gw.create_app())
    try:
        status = await client.get("/v1/targets/hal", headers=auth("tok-alpaka"))
        assert status.status == 200
        body = await status.json()
        assert "usage" in body
        assert "effective_rights" in body
        assert body["slurm_capabilities"]["version"] == 1
        assert body["slurm_capabilities"]["config_versions"] == [2]

        caps = await client.get(
            "/v1/targets/hal/slurm-capabilities", headers=auth("tok-alpaka")
        )
        assert caps.status == 200
        caps_body = await caps.json()
        assert caps_body["version"] == 1
        assert caps_body["queue_profiles"] == {}
        assert caps_body["environment_support"] is False

        # Legacy unprofiled preview still ignores unknown keys.
        preview = await client.post(
            "/v1/targets/hal/preview",
            headers=auth("tok-alpaka"),
            json={"unknown_legacy_key": 1},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        for key in LEGACY_PREVIEW_KEYS:
            assert key in preview_body, key
        assert "environment" not in preview_body

        # The new environment selector fails explicitly instead of being ignored.
        rejected = await client.post(
            "/v1/targets/hal/preview",
            headers=auth("tok-alpaka"),
            json={"environment": "development"},
        )
        assert rejected.status == 400
        assert (await rejected.json())["code"] == "invalid_request"
        assert rejected.status == 400
    finally:
        await client.close()
        await gw.stop()


# ---------------------------------------------------------------------------
# accounts, clean/fakeroot fixed identity, fail-closed reattach
# ---------------------------------------------------------------------------


async def test_gateway_account_precedence_clean_fakeroot_and_reattach(
    tmp_path,
):
    raw = gateway_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 5
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "max-jobs"
    ] = 3
    env = await open_gateway(tmp_path, raw=raw)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        # Route login user stays site-login; container accounts resolve with
        # local > recipe > target precedence.
        dev = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert dev.status == 200, await dev.text()
        dev_body = await dev.json()
        assert dev_body["root_mode"] == "fakeroot"
        assert dev_body["provision_env"]["COMPUTEMCP_SSH_USER"] == "developer"
        assert dev_body["provision_env"]["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
        assert dev_body["provision_env"]["COMPUTEMCP_CLEAN_IMAGE"] == ""
        assert "site-login" not in json.dumps(dev_body)

        bench = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "benchmark"},
        )
        assert bench.status == 200, await bench.text()
        bench_body = await bench.json()
        assert bench_body["root_mode"] == "clean"
        assert bench_body["provision_env"]["COMPUTEMCP_SSH_USER"] == "runner"
        assert bench_body["provision_env"]["COMPUTEMCP_ROOT_MODE"] == "clean"
        assert bench_body["provision_env"]["COMPUTEMCP_CLEAN_IMAGE"] == ""
        assert bench_body["provision_env"]["COMPUTEMCP_IMAGE_DIGEST"] == IMAGE_DIGEST
        assert CLEAN_IMAGE not in json.dumps(bench_body)

        # A conflicting root_mode override cannot downgrade clean or select
        # derived clean on development (explicit recipe image/build-location
        # provenance and host pin); the eligible inherited-mode case is
        # covered by test_request_clean_derived_preview_start_digest_consistency.
        for queue_env, override in (
            ("benchmark", "fakeroot"),
            ("development", "clean"),
        ):
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json={
                    "queue": "q-v100",
                    "environment": queue_env,
                    "root_mode": override,
                },
            )
            assert resp.status == 422, await resp.text()
            assert (await resp.json())["code"] == "plan_invalid"

        # Fixed modes cannot be changed through submit either.
        denied = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "request_id": "downgrade",
                "root_mode": "fakeroot",
            },
        )
        assert denied.status == 422
        assert env.transport.submits == []

        # Submit clean benchmark and fakeroot development: internal settings
        # carry the fixed mode, account, artifact/digest and isolated paths.
        bench_submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "request_id": "clean-1",
            },
        )
        assert bench_submit.status == 200, await bench_submit.text()
        clean_record = await bench_submit.json()
        clean_settings = env.transport.submit_settings[-1]
        assert clean_settings["COMPUTEMCP_ROOT_MODE"] == "clean"
        assert clean_settings["COMPUTEMCP_SSH_USER"] == "runner"
        assert clean_settings["COMPUTEMCP_CLEAN_IMAGE"] == CLEAN_IMAGE
        assert clean_settings["COMPUTEMCP_IMAGE_DIGEST"] == IMAGE_DIGEST
        assert clean_settings["COMPUTEMCP_ENVIRONMENT_DIR"] == (
            f"{STORAGE_ROOT}/rosi/queues/q-v100/environments/benchmark"
        )
        assert clean_settings["COMPUTEMCP_HOME_BASE"] == (
            f"{HOME_BASE}/rosi/queues/q-v100/environments/benchmark"
        )
        assert clean_settings["COMPUTEMCP_WRITABLE_SANDBOX_DIR"].startswith(
            f"{STORAGE_ROOT}/rosi/queues/q-v100/environments/benchmark/writable/"
        )
        assert "/agents/alpaka/" in clean_settings["COMPUTEMCP_WRITABLE_SANDBOX_DIR"]

        dev_submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "fake-1",
            },
        )
        assert dev_submit.status == 200, await dev_submit.text()
        dev_record = await dev_submit.json()
        dev_settings = env.transport.submit_settings[-1]
        assert dev_settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
        assert dev_settings["COMPUTEMCP_SSH_USER"] == "developer"
        assert dev_settings["COMPUTEMCP_CLEAN_IMAGE"] == ""
        assert dev_settings["COMPUTEMCP_IMAGE_DIGEST"] == ""
        assert dev_settings["COMPUTEMCP_PROVISION_ENV"] == "module load apptainer"
        assert dev_settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == (
            "module load apptainer\nmodule load openmpi/4.1"
        )
        assert dev_settings["COMPUTEMCP_ENVIRONMENT_DIR"] == (
            f"{STORAGE_ROOT}/rosi/queues/q-v100/environments/development"
        )
        assert dev_settings["COMPUTEMCP_WRITABLE_SANDBOX_DIR"] == (
            f"{STORAGE_ROOT}/rosi/queues/q-v100/environments/development/"
            f"writable/{dev_settings['COMPUTEMCP_RECIPE_BUILD_REVISION'].split(':', 1)[1]}"
            "/agents/alpaka/sandbox"
        )
        assert clean_record["environment"] == "benchmark"
        assert dev_record["environment"] == "development"
        assert "deployment_identity" not in json.dumps(dev_record)

        # Diagnose accepts the additive environment selector and hides a
        # different environment identically to an unknown object.
        mismatch = await client.post(
            f"/v1/jobs/{dev_record['job_id']}/diagnose",
            headers=auth("tok-alpaka"),
            json={"environment": "benchmark"},
        )
        assert mismatch.status == 404, await mismatch.text()
        assert (await mismatch.json())["code"] == "not_found"
        matching = await client.post(
            f"/v1/jobs/{dev_record['job_id']}/diagnose",
            headers=auth("tok-alpaka"),
            json={"environment": "development"},
        )
        assert matching.status == 200, await matching.text()
        assert (await matching.json())["job_id"] == dev_record["job_id"]

        # Same recipe on another queue uses a distinct deployment path/identity.
        h100 = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-h100",
                "environment": "development",
                "request_id": "h100-dev",
            },
        )
        assert h100.status == 200, await h100.text()
        h100_settings = env.transport.submit_settings[-1]
        assert h100_settings["COMPUTEMCP_ENVIRONMENT_DIR"] == (
            f"{STORAGE_ROOT}/rosi/queues/q-h100/environments/development"
        )
        assert h100_settings["COMPUTEMCP_ENVIRONMENT_DIR"] != dev_settings[
            "COMPUTEMCP_ENVIRONMENT_DIR"
        ]
        assert h100_settings["COMPUTEMCP_SSH_USER"] == "developer"

        # Helper rejections (missing manifest / mismatched SIF) fail closed with
        # no legacy fallback and no retry as a different mode/account.
        rejected_transport = env.transport
        rejected_transport.fail_submit = ("rejected", "manifest_missing")
        rejected = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "request_id": "mismatch-1",
            },
        )
        assert rejected.status == 502, await rejected.text()
        assert "manifest_missing" in await rejected.text()
        rejected_transport.fail_submit = None

        # Reattach uses the stored frozen identity/settings even after a reload
        # changes the current environment account/image; stale reconstruction
        # for new dispatch fails closed.
        stored = env.gw.job_store.load_record(dev_record["job_id"])
        reloaded = copy.deepcopy(raw)
        reloaded["targets"]["rosi"]["queues"]["q-v100"]["environments"][
            "development"
        ]["container_user"] = "newdev"
        await env.gw.apply_config(parse_config(reloaded))
        payload = await env.gw._managed_attach_dispatch(stored)
        assert payload is not None
        attach_kwargs = env.transport.attach_calls[-1]
        assert attach_kwargs["settings"]["COMPUTEMCP_SSH_USER"] == "developer"
        assert attach_kwargs["settings"]["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
        # New dispatch under the changed policy fails closed for the old record.
        assert env.gw._reconstruct_managed_plan_from_record(stored) is None
    finally:
        await client.close()
        await env.gw.stop()

    # Invalid root container user cannot load.
    bad_user = gateway_raw()
    bad_user["targets"]["rosi"]["queues"]["q-v100"]["environments"][
        "development"
    ]["container_user"] = "root"
    with pytest.raises(ConfigError):
        parse_config(bad_user)


# ---------------------------------------------------------------------------
# stubs, discovery, offline drafts, test-only grants, promotion
# ---------------------------------------------------------------------------


async def test_gateway_stub_rights_draft_test_only_and_promotion(
    tmp_path,
):
    raw = gateway_raw()
    env = await open_gateway(tmp_path, raw=raw)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-cpuonly")
        )
        assert caps.status == 200
        caps_body = await caps.json()
        assert "preview" not in caps_body["operations"]
        assert "submit" not in caps_body["operations"]
        assert "test" not in caps_body["operations"]
        assert set(caps_body["queue_profiles"]) == {"cpu-new"}
        stub = caps_body["queue_profiles"]["cpu-new"]
        assert stub["stub"] is True
        assert stub["runnable"] is False
        assert stub["discovery_only"] is True
        assert stub["environments"] == {}

        # Stub preview/default/shared/start fail closed before any dispatch.
        for payload in (
            {"queue": "cpu-new"},
            {},
            {"queue": "cpu-new", "environment": "development"},
        ):
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-cpuonly"),
                json=payload,
            )
            assert resp.status in (403, 404), (payload, await resp.text())
        guessed = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-cpuonly"),
            json={"queue": "gpu-next"},
        )
        assert guessed.status == 404
        assert (await guessed.json())["code"] == "not_found"
        shared = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert shared.status in (403, 404)
        start = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-cpuonly"),
            json={
                "queue": "cpu-new",
                "request_id": "stub-start",
            },
        )
        assert start.status in (403, 404)
        assert env.transport.submits == []

        # Filtered inventory only exposes the authorized stub partition.
        inventory = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-cpuonly"),
            json={"operation": "partitions"},
        )
        assert inventory.status == 200, await inventory.text()
        inventory_body = await inventory.json()
        assert set(inventory_body["selection"]["queues"]) == {"cpu-new"}
        assert {row["partition"] for row in inventory_body["rows"]} == {"cpu-new"}
        assert "gpu-next" not in json.dumps(inventory_body)
        assert "gpu-v100-int" not in json.dumps(inventory_body)

        # Offline stub draft: canonical local config with pending trust, no
        # installer artifact and no grants.
        draft = await client.post(
            "/v1/targets/rosi/drafts",
            headers=auth("tok-cpuonly"),
            json={"partition": "cpu-new", "name": "cpu-new-copy"},
        )
        assert draft.status == 200, await draft.text()
        draft_body = await draft.json()
        artifacts = draft_body["artifacts"]
        assert artifacts["trust_status"] == "pending"
        assert "installer" not in artifacts or artifacts.get("installer") is None
        fragment = artifacts["toml_fragment"]
        assert "config-version" not in fragment
        assert "[clients." not in fragment
        assert PIN_A not in fragment
        assert PIN_B not in fragment
        assert "cpu-new" in fragment
        assert env.transport.submits == []

        # Stub test grant: test-only probe passes through the fake helper and
        # never submits or creates a job record.
        tested = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-stubtest"),
            json={"queue": "next"},
        )
        assert tested.status == 200, await tested.text()
        tested_body = await tested.json()
        assert tested_body["submitted"] is False
        assert tested_body["resources_allocated"] is False
        assert len(env.transport.test_calls) == 1
        # Full-queue test-only request forwards the additive environment selector
        # and still never creates a job record or submits.
        full_tested = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert full_tested.status == 200, await full_tested.text()
        assert len(env.transport.test_calls) == 2
        assert env.transport.submits == []
        assert env.gw.job_store is not None
        assert env.gw.job_store.scan() == []
        # Explicit environment on a stub test probe fails closed.
        bad_env_test = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-stubtest"),
            json={"queue": "next", "environment": "development"},
        )
        assert bad_env_test.status in (403, 422), await bad_env_test.text()
        assert len(env.transport.test_calls) == 2
        # Submission on a stub is still denied to the test-granted client.
        denied_start = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-stubtest"),
            json={"queue": "next", "request_id": "stub-test-start"},
        )
        assert denied_start.status in (403, 404)
        assert env.transport.submits == []

        # Hidden association flag: no own_associations RPC is made.
        calls_before = len(env.transport.inspect_calls)
        assoc = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-stubtest"),
            json={"operation": "own_associations"},
        )
        assert assoc.status == 403, await assoc.text()
        assert (await assoc.json())["code"] == "operation_denied"
        assert len(env.transport.inspect_calls) == calls_before
    finally:
        await client.close()
        await env.gw.stop()

    # promoting the stub to a full queue grants no client submission.
    promoted_raw = _modernize_fixture(raw_with_next_runnable())
    promoted_raw["targets"]["rosi"]["queues"]["q-v100"]["provision-env"][
        "compute"
    ] = ["module load openmpi/4.1"]
    promoted = await open_gateway(
        tmp_path,
        raw=promoted_raw,
        transport=FakeTransport(),
        state_name="state-promoted",
    )
    promoted_client = await http_client(promoted.gw, promoted.gw.create_app())
    try:
        submit = await promoted_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-stubtest"),
            json={
                "queue": "next",
                "environment": "runtime",
                "request_id": "promoted-start",
            },
        )
        assert submit.status in (403, 404), await submit.text()
        preview = await promoted_client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "next", "environment": "runtime"},
        )
        # Promotion grants no environment/submission rights to existing stubs.
        assert preview.status in (403, 404), await preview.text()
        assert promoted.transport.submits == []
        assert promoted.transport.submits == []
    finally:
        await promoted_client.close()
        await promoted.gw.stop()


# ---------------------------------------------------------------------------
# split includes, secrets, ambiguous alias, wildcard and unpriced history
# ---------------------------------------------------------------------------


async def test_gateway_split_includes_no_secret_disclosure_and_unpriced_history(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["queues"]["q-v100-alias"] = copy.deepcopy(
        raw["targets"]["rosi"]["queues"]["q-v100"]
    )
    system_fragment = {"targets": {"rosi": copy.deepcopy(raw["targets"]["rosi"])}}
    clients_fragment = {
        "resource_pools": copy.deepcopy(raw["resource_pools"]),
        "clients": copy.deepcopy(raw["clients"]),
    }
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "rosi.toml").write_text(
        _render_generic_toml(system_fragment), encoding="utf-8"
    )
    (systems / "clients.toml").write_text(
        _render_generic_toml(clients_fragment), encoding="utf-8"
    )
    entry = tmp_path / "config.toml"
    entry.write_text(
        "config-version = 2\n"
        'include = ["systems/rosi.toml", "systems/clients.toml"]\n',
        encoding="utf-8",
    )
    entry.chmod(0o600)
    cfg = load_config(entry)
    env = await open_gateway(
        tmp_path, cfg=cfg, transport=FakeTransport(), config_path=entry
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        # Duplicate physical aliases are never unioned across grants.
        caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-restricted")
        )
        caps_body = await caps.json()
        assert set(caps_body["queue_profiles"]) == {"q-v100"}
        assert "q-v100-alias" not in json.dumps(caps_body)
        hidden_alias = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100-alias", "environment": "development"},
        )
        assert hidden_alias.status == 404
        assert (await hidden_alias.json())["code"] == "not_found"
        # Logical alias scopes to its own metadata, never the sibling alias.
        inspect = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-restricted"),
            json={
                "operation": "discover_partitions",
                "environment": "development",
            },
        )
        assert inspect.status == 200, await inspect.text()
        inspect_body = await inspect.json()
        assert set(inspect_body["selection"]["queues"]) == {"q-v100"}
        assert "q-v100-alias" not in json.dumps(inspect_body)

        wildcard = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-*", "environment": "development"},
        )
        assert wildcard.status == 400
        assert (await wildcard.json())["code"] == "invalid_request"

        # Responses never disclose credentials, pins or protected paths.
        for path, payload in (
            (
                "/v1/targets/rosi/slurm-capabilities",
                None,
            ),
            ("/v1/targets/rosi", None),
            (
                "/v1/targets/rosi/preview",
                {"queue": "q-v100", "environment": "benchmark"},
            ),
        ):
            if payload is None:
                resp = await client.get(path, headers=auth("tok-alpaka"))
            else:
                resp = await client.post(
                    path, headers=auth("tok-alpaka"), json=payload
                )
            assert resp.status == 200, (path, await resp.text())
            text = await resp.text()
            for secret in (
                "tok-alpaka",
                "tok-restricted",
                PIN_A,
                PIN_B,
                PIN_C,
                CLEAN_IMAGE,
                HOME_BASE,
                STORAGE_ROOT,
                CLIENT_KEY_PATH,
            ):
                assert secret not in text, (path, secret)

        # Unpriced pre-v3 history on a canonical pool blocks new admissions
        # with a stable 503 and no dispatch.
        store = env.gw.job_store
        legacy_record = jobcore.JobRecord(
            job_id="job-" + "0" * 32,
            request_id="legacy-history",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobcore.PENDING,
            pool_id="rosi-site",
            partition="gpu-v100-int",
            queue="q-v100",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=12, memory_mib=75000
            ),
            walltime_minutes=120,
            charged=True,
        )
        store.save_record(legacy_record)
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert preview.status == 200
        preview_body = await preview.json()
        assert preview_body["quota_remaining"]["pool"]["unavailable"] is True
        assert preview_body["quota_available"] is False
        submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "unpriced-new",
            },
        )
        assert submit.status == 503, await submit.text()
        assert (await submit.json())["code"] == "pool_state_unpriced"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# v2 enrollment approval round-trip, mixing rejection and atomic reload
# ---------------------------------------------------------------------------


async def test_gateway_enrollment_access_roundtrip_mixing_and_reload(
    tmp_path,
):
    raw = gateway_raw()
    raw["server"] = {"allow_enrollment": True}
    tokens = tmp_path / "tokens.toml"
    tokens.write_text("[tokens]\n", encoding="utf-8")
    raw["auth"] = {"token_file": str(tokens)}
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    env = await open_gateway(
        tmp_path,
        cfg=cfg,
        transport=FakeTransport(),
        admin=True,
        config_path=config_path,
        open_route=False,
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        created = await client.post(
            "/v1/enroll",
            json={"client_id": "newci", "label": "New CI"},
        )
        assert created.status == 200, await created.text()
        enrollment = await created.json()
        request_id = enrollment["request_id"]
        secret = enrollment["poll_secret"]

        mixing = await client.post(
            f"/v1/enroll-requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={
                "access": {
                    "rosi": {
                        "max-jobs": 1,
                        "queues": {
                            "q-v100": {
                                "environments": ["development"],
                                "max-jobs": 1,
                            }
                        },
                    }
                },
                "allowed_queues": {"rosi": ["q-v100"]},
            },
        )
        assert mixing.status == 400, await mixing.text()
        mixing_text = await mixing.text()
        assert "unsupported enrollment approval field" in mixing_text
        assert "config-version" not in mixing_text
        mixing_limits = await client.post(
            f"/v1/enroll-requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={
                "access": {"rosi": {"max-jobs": 1}},
                "job_limits": {"rosi": 1},
            },
        )
        assert mixing_limits.status == 400, await mixing_limits.text()
        # No token or client was written by the rejected attempts.
        assert "newci" not in config_path.read_text(encoding="utf-8")
        assert "newci" not in tokens.read_text(encoding="utf-8")

        approved = await client.post(
            f"/v1/enroll-requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={
                "access": {
                    "rosi": {
                        "max-jobs": 1,
                        "queues": {
                            "q-v100": {
                                "environments": ["development"],
                                "max-jobs": 1,
                            }
                        },
                    }
                }
            },
        )
        assert approved.status == 200, await approved.text()
        approved_body = await approved.json()
        assert approved_body["status"] == "approved"
        approved_rosi = approved_body["access"]["rosi"]
        assert approved_rosi.get("max-jobs", approved_rosi.get("max_jobs")) == 1
        approved_queue = approved_rosi["queues"]["q-v100"]
        assert approved_queue["environments"] == ["development"]
        assert "newci" in config_path.read_text(encoding="utf-8")

        polled = await client.get(
            f"/v1/enroll/{request_id}",
            headers={"X-Enroll-Secret": secret},
        )
        assert polled.status == 200, await polled.text()
        token = (await polled.json())["token"]
        new_status = await client.get(
            "/v1/targets/rosi", headers=auth(token)
        )
        assert new_status.status == 200, await new_status.text()
        rights = (await new_status.json())["effective_rights"]
        assert rights["queues"]["q-v100"]["environments"] == ["development"]
        assert rights["max_jobs"] == 1
        hidden = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth(token),
            json={"queue": "q-v100", "environment": "benchmark"},
        )
        assert hidden.status == 404

        # Reload takes the approved access tree/limits from disk and rejects a
        # mixed/invalid config atomically while preserving grants and cache.
        reloaded_cfg = load_config(config_path)
        assert reloaded_cfg.clients["newci"].slurm_policy.access["rosi"].max_jobs == 1
        env.transport.inspect_calls.clear()
        inspect = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert inspect.status == 200
        assert len(env.transport.inspect_calls) == 1
        good = config_path.read_text(encoding="utf-8")
        config_path.write_text(
            good + "\n[clients.mixed]\ntargets = [\"rosi\"]\n",
            encoding="utf-8",
        )
        with pytest.raises(ConfigError):
            await env.gw.reload()
        # Old config, grants and inspection cache remain active.
        inspect = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert inspect.status == 200
        assert len(env.transport.inspect_calls) == 1
        still_ok = await client.get("/v1/targets/rosi", headers=auth(token))
        assert still_ok.status == 200
        assert (
            env.gw.config.clients["newci"].slurm_policy.access["rosi"].max_jobs
            == 1
        )
        config_path.write_text(good, encoding="utf-8")
    finally:
        await client.close()
        await env.gw.stop()

    # Direct approval wiring rejects v2 approval without access and v1 access.
    raw2 = gateway_raw()
    raw2["server"] = {"allow_enrollment": True}
    raw2["auth"] = {"token_file": str(tokens)}
    path2 = tmp_path / "config2.toml"
    path2.write_text(_render_generic_toml(raw2), encoding="utf-8")
    path2.chmod(0o600)
    env2 = await open_gateway(
        tmp_path,
        cfg=load_config(path2),
        transport=FakeTransport(),
        state_name="state-direct",
        open_route=False,
    )
    try:
        pending, _secret = env2.gw.enrollments.create("direct", (), None, "local")
        with pytest.raises(Exception):
            await env2.gw.approve_enrollment(pending.request_id)
        with pytest.raises(Exception):
            await env2.gw.approve_enrollment(
                pending.request_id,
                access={"rosi": {"max-jobs": 1}},
                job_limits={"rosi": 1},
            )
    finally:
        await env2.gw.stop()


# ---------------------------------------------------------------------------
# Shared v2 jobs: fixed plan, grants, physical accounting and no implicit create
# ---------------------------------------------------------------------------


async def test_gateway_v2_shared_grant_fixed_plan_and_physical_accounting(
    tmp_path,
):
    raw = shared_raw()
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-alpaka")
        )
        caps_body = await caps.json()
        assert "shared_use" in caps_body["operations"]
        assert "shared_create" in caps_body["operations"]
        assert caps_body["shared_create"] is True
        assert caps_body["shared_queue"] == "q-v100"

        restricted_caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-restricted")
        )
        restricted_body = await restricted_caps.json()
        assert "shared_use" in restricted_body["operations"]
        assert "shared_create" not in restricted_body["operations"]

        # Route open/connect/refresh never create a shared job implicitly.
        for path, token, payload in (
            ("/v1/targets/rosi/open", "tok-alpaka", {}),
            ("/v1/targets/rosi/connect", "tok-alpaka", {}),
            ("/v1/targets/rosi/refresh", "tok-admin", {}),
        ):
            resp = await client.post(
                path, headers=auth(token), json=payload
            )
            assert resp.status == 200, (path, await resp.text())
        assert env.gw._active_shared_records("rosi") == []
        assert env.transport.submits == []

        # Preview shared pins the fixed queue default environment.
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body["environment"] == "development"
        assert preview_body["root_mode"] == "fakeroot"
        other_env = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared", "environment": "benchmark"},
        )
        assert other_env.status == 403
        assert (await other_env.json())["code"] == "operation_denied"

        # Creation requires shared-create and permits no overrides/settings.
        for payload in (
            {"environment": "benchmark"},
            {"overrides": {"nodes": 1}},
            {"root_mode": "clean"},
        ):
            resp = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json=payload,
            )
            assert resp.status in (400, 403, 422), (payload, await resp.text())
            assert env.transport.submits == []
        denied = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-restricted"),
            json={},
        )
        assert denied.status == 403, await denied.text()
        assert env.transport.submits == []

        created = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert created.status == 200, await created.text()
        created_body = await created.json()
        shared_job_id = created_body["job_id"]
        assert created_body["job"]["kind"] == "shared"
        assert created_body["job"]["environment"] == "development"
        assert len(env.transport.submits) == 1
        assert env.transport.submits[0][0].kind == "shared"
        shared_settings = env.transport.submit_settings[-1]
        assert "/shared/sandbox" in shared_settings[
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR"
        ]

        # Reuse of the existing fixed shared plan does not dispatch again.
        reused = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert reused.status == 200, await reused.text()
        assert (await reused.json())["job_id"] == shared_job_id
        assert len(env.transport.submits) == 1

        # Shared is counted physically once and stays separate from displayed
        # private max-jobs (usage target used 0, private slots remain 2).
        status = await client.get(
            "/v1/targets/rosi", headers=auth("tok-alpaka")
        )
        status_body = await status.json()
        assert status_body["usage"]["target"]["used"] == 0
        assert status_body["usage"]["queues"]["q-v100"]["remaining"] == 2
        private_preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert private_preview.status == 200
        pool_remaining = (await private_preview.json())["quota_remaining"][
            "pool"
        ]["remaining"]
        # Base pool max-active-jobs is 8; one shared physical job is charged.
        assert pool_remaining["active_jobs"] == 7
        private_submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "private-after-shared",
            },
        )
        assert private_submit.status == 200, await private_submit.text()
        assert len(env.transport.submits) == 2
    finally:
        await client.close()
        await env.gw.stop()


async def test_gateway_v2_agent_only_shared_job_is_reused_while_its_key_can_open_it(
    tmp_path,
):
    raw = shared_raw()
    rosi = raw["targets"]["rosi"]
    rosi.pop("client_key", None)
    rosi["agent_path"] = "/run/agent.sock"
    submitted, later = (asyncssh.generate_private_key("ssh-ed25519") for _ in range(2))
    login = {"agent_public_key": submitted}
    env = await open_gateway(tmp_path, raw=raw)
    env.gw.runtimes["rosi"].tunnel.connection = SimpleNamespace(get_extra_info=login.get)
    client = await http_client(env.gw, env.gw.create_app())

    async def post(action, **body):
        resp = await client.post(
            f"/v1/targets/rosi/{action}", headers=auth("tok-alpaka"), json=body
        )
        return resp.status, await resp.json()

    try:
        status, created = await post("shared")
        assert status == 200, created

        # The dial selects the key of the job, whichever key the login accepted.
        for login["agent_public_key"] in (submitted, later):
            status, reused = await post("shared")
            assert (status, reused.get("job_id")) == (200, created["job_id"]), reused
            status, preview = await post("preview", kind="shared")
            assert preview["shared_reuse"] == created["job_id"], preview

        # A selected key that the job does not authorize cannot open it.
        rosi["client_key_sha256"] = later.get_fingerprint()
        await env.gw.apply_config(parse_config(raw))
        status, refused = await post("shared")
        assert (status, refused["code"]) == (409, "shared_profile_conflict")
        assert len(env.transport.submits) == 1
    finally:
        await client.close()
        await env.gw.stop()


async def test_gateway_v2_shared_reuse_checks_deployment_identity_rotation(
    tmp_path,
):
    async def run_case(name, mutate):
        raw = shared_raw()
        env = await open_gateway(
            tmp_path,
            raw=raw,
            admin=True,
            state_name=f"state-rot-{name}",
        )
        client = await http_client(env.gw, env.gw.create_app())
        try:
            created = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json={},
            )
            assert created.status == 200, await created.text()
            job_id = (await created.json())["job_id"]
            assert len(env.transport.submits) == 1

            preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json={"kind": "shared"},
            )
            assert preview.status == 200, await preview.text()
            preview_body = await preview.json()
            assert preview_body["shared_reuse"] == job_id
            assert preview_body["settings_conflict"] is False
            old_digest = preview_body["deployment_digest"]
            assert isinstance(old_digest, str)
            record = env.gw.job_store.load_record(job_id)
            assert (
                jobcore.deployment_identity_binding_digest(
                    record.deployment_identity
                )
                == old_digest
            )

            reused = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json={},
            )
            assert reused.status == 200, await reused.text()
            assert (await reused.json())["job_id"] == job_id
            assert len(env.transport.submits) == 1

            rotated = copy.deepcopy(raw)
            mutate(rotated)
            rotated_cfg = parse_config(rotated)
            await env.gw.apply_config(rotated_cfg)

            rotated_preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json={"kind": "shared"},
            )
            assert rotated_preview.status == 200, await rotated_preview.text()
            rotated_body = await rotated_preview.json()
            assert rotated_body["shared_reuse"] is False
            assert rotated_body["settings_conflict"] is True
            assert rotated_body["deployment_digest"] != old_digest
            rotated_target = rotated_cfg.targets["rosi"]
            assert (
                jobcore.deployment_identity_binding_digest(
                    deployment_identity_for(
                        rotated_target,
                        rotated_target.slurm_policy.queues["q-v100"],
                        "development",
                    )
                )
                == rotated_body["deployment_digest"]
            )

            conflict = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json={},
            )
            assert conflict.status == 409, await conflict.text()
            assert (await conflict.json())["code"] == "shared_profile_conflict"
            assert len(env.transport.submits) == 1

            store = env.gw.job_store
            latest = store.load_record(job_id)
            store.save_record(
                dataclasses.replace(
                    latest,
                    state=jobcore.TERMINAL,
                    terminal_at=latest.updated_at,
                    updated_at=latest.updated_at,
                )
            )
            new_response = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json={},
            )
            assert new_response.status == 200, await new_response.text()
            new_body = await new_response.json()
            assert new_body["job_id"] != job_id
            assert len(env.transport.submits) == 2
            new_record = store.load_record(new_body["job_id"])
            assert (
                jobcore.deployment_identity_binding_digest(
                    new_record.deployment_identity
                )
                == rotated_body["deployment_digest"]
            )
        finally:
            await client.close()
            await env.gw.stop()

    def rotate_pin(raw):
        raw["targets"]["rosi"]["queues"]["q-v100"]["environments"][
            "development"
        ]["host_key_sha256"] = PIN_C

    def rotate_home(raw):
        raw["targets"]["rosi"]["home_base"] = (
            "/scratch/operator/homes-rotated"
        )

    def rotate_storage(raw):
        raw["targets"]["rosi"]["container"]["storage-root"] = (
            "/scratch/operator/computemcp-rotated"
        )

    def rotate_host_home(raw):
        raw["targets"]["rosi"]["container"]["host-home"] = (
            "/scratch/operator/rotated-host-home"
        )

    def rotate_clean_home(raw):
        raw["targets"]["rosi"]["clean_home"] = "work/clean-rotated"

    await run_case("pin", rotate_pin)
    await run_case("home", rotate_home)
    await run_case("storage", rotate_storage)
    await run_case("host_home", rotate_host_home)
    await run_case("clean_home", rotate_clean_home)


@pytest.mark.parametrize("rotation", ["in_place", "config_reload"])
async def test_gateway_v2_shared_reuse_checks_ssh_public_key_rotation(
    tmp_path, rotation
):
    import asyncssh

    first_key = asyncssh.generate_private_key("ssh-ed25519")
    second_key = asyncssh.generate_private_key("ssh-ed25519")
    first_public = first_key.export_public_key().decode("ascii").strip()
    second_public = second_key.export_public_key().decode("ascii").strip()
    assert first_public != second_public
    public_key_path = tmp_path / "container_public_key.pub"
    public_key_path.write_text(first_public + "\n", encoding="ascii")
    rotated_path = tmp_path / "container_public_key_rotated.pub"
    rotated_path.write_text(second_public + "\n", encoding="ascii")

    raw = shared_raw()
    raw["targets"]["rosi"]["client_public_key"] = str(public_key_path)
    env = await open_gateway(
        tmp_path,
        raw=raw,
        admin=True,
        state_name=f"state-key-{rotation}",
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        created = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert created.status == 200, await created.text()
        job_id = (await created.json())["job_id"]
        assert len(env.transport.submits) == 1
        record = env.gw.job_store.load_record(job_id)
        assert record.settings["COMPUTEMCP_SSH_PUBLIC_KEY"] == first_public

        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body["shared_reuse"] == job_id
        assert preview_body["settings_conflict"] is False

        if rotation == "in_place":
            public_key_path.write_text(
                second_public + "\n", encoding="ascii"
            )
        else:
            rotated_raw = copy.deepcopy(raw)
            rotated_raw["targets"]["rosi"]["client_public_key"] = str(
                rotated_path
            )
            await env.gw.apply_config(parse_config(rotated_raw))
            await env.gw.open_target("rosi")

        rotated_preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert rotated_preview.status == 200, await rotated_preview.text()
        rotated_body = await rotated_preview.json()
        assert rotated_body["shared_reuse"] is False
        assert rotated_body["settings_conflict"] is True

        conflict = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert conflict.status == 409, await conflict.text()
        assert (await conflict.json())["code"] == "shared_profile_conflict"
        assert len(env.transport.submits) == 1

        store = env.gw.job_store
        latest = store.load_record(job_id)
        store.save_record(
            dataclasses.replace(
                latest,
                state=jobcore.TERMINAL,
                terminal_at=latest.updated_at,
                updated_at=latest.updated_at,
            )
        )
        new_response = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert new_response.status == 200, await new_response.text()
        new_body = await new_response.json()
        assert new_body["job_id"] != job_id
        assert len(env.transport.submits) == 2
        new_record = store.load_record(new_body["job_id"])
        assert new_record.settings["COMPUTEMCP_SSH_PUBLIC_KEY"] == second_public
    finally:
        await client.close()
        await env.gw.stop()


async def test_gateway_v2_managed_preview_clean_home_symlink_escape(tmp_path):
    home_base = tmp_path / "homes"
    raw = gateway_raw()
    raw["targets"]["rosi"]["home_base"] = str(home_base)
    env = await open_gateway(tmp_path, raw=raw, state_name="state-home")
    client = await http_client(env.gw, env.gw.create_app())
    try:
        private = home_base / "agents" / "restricted"
        private.mkdir(parents=True)
        outside = tmp_path / "outside"
        outside.mkdir()
        (private / "escape").symlink_to(outside)

        rejected = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "clean_home": "escape/run",
            },
        )
        assert rejected.status == 400, await rejected.text()
        assert "symlink" in (await rejected.text())

        accepted = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "clean_home": "safe/run",
            },
        )
        assert accepted.status == 200, await accepted.text()
        accepted_body = await accepted.json()
        assert accepted_body["home"] == "safe/run"
        assert accepted_body["clean_home"] == "safe/run"
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Old helper / unsupported environment_support fails closed
# ---------------------------------------------------------------------------


async def test_gateway_v2_old_helper_environment_support_fails_closed(
    tmp_path,
):
    transport = FakeTransport(env_support=False)
    env = await open_gateway(
        tmp_path, raw=gateway_raw(), transport=transport
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-alpaka")
        )
        assert caps.status == 200
        assert (await caps.json())["environment_support"] is False
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert preview.status == 200
        submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "old-helper",
            },
        )
        assert submit.status == 409, await submit.text()
        assert (await submit.json())["code"] == "unsupported"
        assert transport.submits == []
        shared = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        # No shared queue in this fixture: denied before any creation.
        assert shared.status in (403, 409)
        assert transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Retry-After preservation on rate limiting
# ---------------------------------------------------------------------------


async def test_gateway_v2_rate_limit_preserves_retry_after_header(tmp_path):
    raw = gateway_raw()
    raw["resource_pools"]["rosi-site"]["max-inspections-per-minute"] = 1
    env = await open_gateway(tmp_path, raw=raw)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        first = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "development"},
        )
        assert first.status == 200, await first.text()
        second = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-alpaka"),
            json={"operation": "partitions", "environment": "benchmark"},
        )
        assert second.status == 429, await second.text()
        body = await second.json()
        assert body["code"] == "rate_limited"
        assert "retry_after" in body and body["retry_after"] >= 1
        assert second.headers.get("Retry-After") == str(body["retry_after"])
    finally:
        await client.close()
        await env.gw.stop()


async def test_v2_scoped_admin_draft_routes_hide_foreign_target_before_body(
    tmp_path,
):
    raw = gateway_raw()
    raw["clients"]["scoped-admin"] = {
        "token": "tok-scoped-admin",
        "label": "Scoped operator",
        "admin": True,
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "q-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                    }
                },
            }
        },
    }
    env = await open_gateway(tmp_path, raw=raw, open_route=False)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        # Operator admin can administer, but a target outside the access tree
        # is hidden as 404 on draft export/installer routes before body parse.
        for suffix in ("export", "installer-preview", "installer-apply"):
            path = f"/v1/targets/gpu03/drafts/draft-x/{suffix}"
            hidden = await client.post(
                path,
                headers=auth("tok-scoped-admin"),
                json={"revision": 1},
            )
            assert hidden.status == 404, (path, await hidden.text())
            assert (await hidden.json())["code"] == "not_found"
            malformed = await client.post(
                path,
                headers={
                    **auth("tok-scoped-admin"),
                    "Content-Type": "application/json",
                },
                data="{not-json",
            )
            assert malformed.status == 404, (path, await malformed.text())
            # Unknown and forbidden targets are indistinguishable for v2.
            unknown = await client.post(
                f"/v1/targets/absent/drafts/draft-x/{suffix}",
                headers=auth("tok-scoped-admin"),
                json={"revision": 1},
            )
            assert unknown.status == 404
            hidden_body = await hidden.json()
            unknown_body = await unknown.json()
            hidden_body.pop("correlation_id", None)
            unknown_body.pop("correlation_id", None)
            assert unknown_body == hidden_body
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Explicit v2 admin identity and accept-new queue-local pin write-back
# ---------------------------------------------------------------------------


async def test_v2_explicit_admin_client_http_operator_routes_and_full_access(
    tmp_path,
):
    raw = gateway_raw()
    raw["server"] = {"allow_enrollment": True}
    tokens = tmp_path / "tokens.toml"
    tokens.write_text("[tokens]\n", encoding="utf-8")
    raw["auth"] = {"token_file": str(tokens)}
    raw["clients"]["operator"] = {
        "token": "tok-operator",
        "label": "Operator",
        "admin": True,
        "access": {},
    }
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    assert cfg.clients["operator"].admin is True
    assert cfg.clients["operator"].allow_all is False
    assert cfg.clients["operator"].targets == ()
    env = await open_gateway(
        tmp_path,
        cfg=cfg,
        config_path=config_path,
        transport=FakeTransport(),
        open_route=False,
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        # Admin-only client listing is reachable with the configured operator
        # identity, which has full access to every configured target.
        listed = await client.get("/v1/clients", headers=auth("tok-operator"))
        assert listed.status == 200, await listed.text()
        by_name = {item["name"]: item for item in (await listed.json())["clients"]}
        assert by_name["operator"]["admin"] is True
        assert by_name["operator"]["allow_all"] is False
        assert by_name["operator"]["targets"] == ["rosi"]
        denied = await client.get("/v1/clients", headers=auth("tok-alpaka"))
        assert denied.status == 403
        denied_body = await denied.json()
        assert denied_body["code"] == "operation_denied"
        assert denied_body["message"] == "forbidden"
        # Admin full policy grants preview/submit rights on configured targets
        # even with an empty explicit access tree.
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-operator"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert preview.status == 200, await preview.text()
        operator = env.gw._operator_client()
        assert operator.client_id == "operator"
        assert operator.is_admin is True and operator.allow_all is False
        assert operator.may_access("rosi") is True
        assert operator.job_limit("rosi") == 2147483647
        # Reload admin route works from the real v2 config file.
        reloaded = await client.post("/v1/reload", headers=auth("tok-operator"))
        assert reloaded.status == 200, await reloaded.text()
        assert (await reloaded.json())["reloaded"] is True
        # Enrollment approval admin route works from the same config file.
        created = await client.post(
            "/v1/enroll", json={"client_id": "newci", "label": "New CI"}
        )
        assert created.status == 200, await created.text()
        enrollment = await created.json()
        request_id = enrollment["request_id"]
        secret = enrollment["poll_secret"]
        approve_body = {
            "access": {
                "rosi": {
                    "max-jobs": 1,
                    "queues": {
                        "q-v100": {
                            "environments": ["development"],
                            "max-jobs": 1,
                        }
                    },
                }
            }
        }
        denied_approve = await client.post(
            f"/v1/enroll-requests/{request_id}/approve",
            headers=auth("tok-alpaka"),
            json=approve_body,
        )
        assert denied_approve.status == 403
        approved = await client.post(
            f"/v1/enroll-requests/{request_id}/approve",
            headers=auth("tok-operator"),
            json=approve_body,
        )
        assert approved.status == 200, await approved.text()
        polled = await client.get(
            f"/v1/enroll/{request_id}", headers={"X-Enroll-Secret": secret}
        )
        assert polled.status == 200, await polled.text()
        assert "newci" in config_path.read_text(encoding="utf-8")
        # Draft export/installer admin routes reach their draft lookup instead
        # of rejecting the operator identity with 403.
        for route in (
            "/v1/targets/rosi/drafts/draft-does-not-exist/export",
            "/v1/targets/rosi/drafts/draft-does-not-exist/installer-preview",
        ):
            response = await client.post(
                route, headers=auth("tok-operator"), json={}
            )
            assert response.status in (400, 404, 409), (route, await response.text())
            forbidden = await client.post(
                route, headers=auth("tok-alpaka"), json={}
            )
            assert forbidden.status == 403
            forbidden_body = await forbidden.json()
            assert forbidden_body["code"] == "operation_denied"
            assert forbidden_body["message"] == "forbidden"
    finally:
        await client.close()
        await env.gw.stop()


async def test_accept_new_host_key_writes_only_selected_queue_environment(
    tmp_path,
):
    import asyncssh

    from compute_mcp.gateway import Gateway
    from compute_mcp.ssh_backend import HostKeyError
    from test_host_keys import LOCALHOST, RouteServer

    key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[key]
    ) as server:
        raw = gateway_raw()
        target_raw = raw["targets"]["rosi"]
        target_raw.pop("known_hosts", None)
        target_raw.pop("route_host_key_sha256", None)
        target_raw["host_key_check"] = "accept-new"
        target_raw["user"] = "tester"
        for queue in ("q-v100", "q-h100"):
            for env_table in (
                raw["targets"]["rosi"]["queues"][queue]["environments"].values()
            ):
                env_table.pop("host_key_sha256", None)
        config_path = tmp_path / "config.toml"
        config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
        config_path.chmod(0o600)
        cfg = load_config(config_path)
        gw = Gateway(
            cfg,
            state_root=tmp_path / "state",
            slurm_transport=FakeTransport(),
        )
        # The canonical target keeps tunnel transport plus its required bundle;
        # point the tunnel endpoint at the local key-exchange server.
        gw.runtimes["rosi"].local_port = server.get_port()
        try:
            before = config_path.read_text(encoding="utf-8")
            # Missing or ambiguous context fails closed and writes nothing.
            for kwargs in ({}, {"queue": "q-v100"}, {"environment": "development"}):
                with pytest.raises(HostKeyError):
                    await gw._accept_new_host_key("rosi", **kwargs)
            # Unknown, stub and recipe-only selectors fail closed too.
            with pytest.raises(HostKeyError):
                await gw._accept_new_host_key(
                    "rosi", queue="q-v100", environment="ghost"
                )
            with pytest.raises(HostKeyError):
                await gw._accept_new_host_key(
                    "rosi", queue="cpu-new", environment="development"
                )
            # Unauthorized clients cannot trigger pin write-back.
            outsider = gw.auth.authenticate_bearer("Bearer tok-cpuonly")
            with pytest.raises(HostKeyError):
                await gw._accept_new_host_key(
                    "rosi",
                    queue="q-v100",
                    environment="development",
                    client=outsider,
                )
            assert config_path.read_text(encoding="utf-8") == before
            assert gw.config.targets["rosi"].host_key_sha256 is None

            # Authorized accept-new writes only the selected local env table.
            alpaka = gw.auth.authenticate_bearer("Bearer tok-alpaka")
            fingerprint = key.get_fingerprint("sha256")
            effective = await gw._accept_new_host_key(
                "rosi",
                queue="q-v100",
                environment="development",
                client=alpaka,
            )
            assert effective.host_key_sha256 == fingerprint
            updated_text = config_path.read_text(encoding="utf-8")
            assert updated_text.count(fingerprint) == 1
            reloaded = load_config(config_path)
            rosi = reloaded.policy_snapshot.targets["rosi"]
            assert (
                rosi.queues["q-v100"].environments["development"].host_key_sha256
                == fingerprint
            )
            assert (
                rosi.queues["q-v100"].environments["benchmark"].host_key_sha256
                is None
            )
            assert (
                rosi.queues["q-h100"].environments["development"].host_key_sha256
                is None
            )
            assert reloaded.targets["rosi"].host_key_sha256 is None
            recipe = reloaded.targets["rosi"].environment_recipes["development"]
            assert getattr(recipe, "host_key_sha256", None) is None
            assert gw.config.targets["rosi"].host_key_sha256 is None
            assert (
                gw.policy_snapshot.targets["rosi"]
                .queues["q-v100"].environments["development"].host_key_sha256
                == fingerprint
            )
            # Reusing an existing pin returns the effective dial target without
            # rewriting the file.
            persisted = config_path.read_text(encoding="utf-8")
            reused = await gw._accept_new_host_key(
                "rosi",
                queue="q-v100",
                environment="development",
                client=alpaka,
            )
            assert reused.host_key_sha256 == fingerprint
            assert config_path.read_text(encoding="utf-8") == persisted
            # The same recipe name on another queue is an isolated table.
            other = await gw._accept_new_host_key(
                "rosi",
                queue="q-h100",
                environment="development",
                client=alpaka,
            )
            assert other.host_key_sha256 == fingerprint
            reloaded2 = load_config(config_path)
            rosi2 = reloaded2.policy_snapshot.targets["rosi"]
            assert (
                rosi2.queues["q-v100"].environments["development"].host_key_sha256
                == fingerprint
            )
            assert (
                rosi2.queues["q-h100"].environments["development"].host_key_sha256
                == fingerprint
            )
            assert (
                rosi2.queues["q-v100"].environments["benchmark"].host_key_sha256
                is None
            )
            assert reloaded2.targets["rosi"].host_key_sha256 is None
        finally:
            await gw.backend.close_all()
            await gw.stop()


async def test_accept_new_host_key_noncanonical_target_unchanged(tmp_path):
    import asyncssh

    from compute_mcp.gateway import Gateway
    from test_host_keys import LOCALHOST, RouteServer

    key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[key]
    ) as server:
        config_path = tmp_path / "native.toml"
        config_path.write_text(
            f'''config-version = 2

[clients.local]
token = "test-token"
access = {{ "test" = {{}} }}

[targets.test]
remote_host = "{LOCALHOST}"
remote_port = {server.get_port()}
host_key_algorithms = ["ssh-ed25519"]
host_key_check = "accept-new"
native_access = true
''',
            encoding="utf-8",
        )
        config_path.chmod(0o600)
        gw = Gateway(load_config(config_path))
        try:
            effective = await gw._accept_new_host_key("test")
            fingerprint = key.get_fingerprint("sha256")
            assert effective.host_key_sha256 == fingerprint
            assert gw.config.targets["test"].host_key_sha256 == fingerprint
            assert load_config(config_path).targets["test"].host_key_sha256 == (
                fingerprint
            )
        finally:
            await gw.backend.close_all()
            await gw.stop()


async def test_operator_named_pending_host_key_binding_requires_explicit_admin(
    tmp_path,
):
    from compute_mcp.auth import Client
    from compute_mcp.ssh_backend import HostKeyError

    cfg = parse_config(copy.deepcopy(gateway_raw()))
    gw = Gateway(cfg, state_root=tmp_path / "state")
    non_admin = Client(
        client_id=jobcore.OPERATOR_PRINCIPAL,
        allow_all=True,
        targets=frozenset({"rosi"}),
        admin=False,
    )
    with pytest.raises(HostKeyError, match="operator/admin client"):
        await gw.adopt_pending_job_host_key(
            "rosi",
            "q-v100",
            "development",
            "job-" + "0" * 32,
            "SHA256:" + "A" * 43,
            client=non_admin,
        )
    explicit_admin = Client(
        client_id=jobcore.OPERATOR_PRINCIPAL,
        allow_all=True,
        targets=frozenset({"rosi"}),
        admin=True,
    )
    # The explicit admin identity passes the operator gate and reaches the
    # fingerprint validation instead.
    with pytest.raises(jobcore.ManagedBindingError) as invalid:
        await gw.adopt_pending_job_host_key(
            "rosi",
            "q-v100",
            "development",
            "job-" + "0" * 32,
            "not-a-fingerprint",
            client=explicit_admin,
        )
    assert invalid.value.code == "invalid_fingerprint"


async def test_adopt_pending_job_host_key_uses_frozen_root_mode_override(
    tmp_path, monkeypatch
):
    """Adoption recomputes the identity with the job's frozen root_mode."""
    from compute_mcp import gateway as gateway_module
    from compute_mcp.auth import Client
    from compute_mcp.gateway import Gateway

    raw = gateway_raw()
    target_raw = raw["targets"]["rosi"]
    target_raw.pop("known_hosts", None)
    target_raw.pop("route_host_key_sha256", None)
    target_raw["host_key_check"] = "accept-new"
    target_raw["user"] = "tester"
    # The target default is fakeroot and this queue-local environment omits
    # root_mode, so the job's frozen request override must be forwarded when
    # adoption reconstructs the deployment identity.
    raw["targets"]["rosi"]["queues"]["q-v100"]["environments"]["flex"] = {
        "architecture": "x86_64",
        "container_user": "runner",
    }
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    try:
        policy = cfg.policy_snapshot.targets["rosi"]
        profile = policy.queues["q-v100"]
        identity = dict(
            deployment_identity_for(
                cfg.targets["rosi"],
                profile,
                "flex",
                root_mode="fakeroot",
            )
        )
        assert identity["root_mode"] == "fakeroot"
        assert identity["host_key_sha256"] is None
        record = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="pending-root-mode-override",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            root_mode="fakeroot",
            schema_version=3,
            pool_id="rosi-site",
            partition=profile.partition,
            queue="q-v100",
            environment="flex",
            deployment_id=str(identity["deployment_id"]),
            deployment_identity=identity,
            recipe_build_revision=str(identity["recipe_build_revision"]),
            plan_digest="sha256:" + "4" * 64,
            policy_revision=str(cfg.policy_snapshot.revision),
            correlation_token="cmcp-pending-root-mode-override",
            slurm_job_id="45",
            state=jobcore.PENDING,
            created_at=1.0,
            updated_at=1.0,
        )
        jobcore.JobStore(tmp_path / "state").save_record(record)
        seen_root_modes = []
        original_identity = gateway_module.deployment_identity_for

        def recording_identity(*args, **kwargs):
            seen_root_modes.append(kwargs.get("root_mode"))
            return original_identity(*args, **kwargs)

        monkeypatch.setattr(
            gateway_module, "deployment_identity_for", recording_identity
        )
        fingerprint = "SHA256:" + "F" * 43
        admin = Client(
            client_id=jobcore.OPERATOR_PRINCIPAL,
            allow_all=True,
            targets=frozenset({"rosi"}),
            admin=True,
        )
        updated = await gw.adopt_pending_job_host_key(
            "rosi",
            "q-v100",
            "flex",
            record.job_id,
            fingerprint,
            client=admin,
        )
        assert seen_root_modes == ["fakeroot"]
        assert updated.deployment_identity["root_mode"] == "fakeroot"
        assert updated.deployment_identity["host_key_sha256"] == fingerprint
        assert updated.host_key_adopted_fingerprint == fingerprint
        assert updated.root_mode == "fakeroot"
        assert config_path.read_text(encoding="utf-8").count(fingerprint) == 1
        reloaded = load_config(config_path)
        assert (
            reloaded.policy_snapshot.targets["rosi"]
            .queues["q-v100"].environments["flex"].host_key_sha256
            == fingerprint
        )
    finally:
        await gw.stop()


async def test_adopt_pending_job_host_key_keeps_other_queue_env_job(
    tmp_path, monkeypatch
):
    """Adoption invalidates only the adopted job, never sibling queue-env jobs."""
    from compute_mcp.auth import Client
    from compute_mcp.gateway import Gateway
    from compute_mcp.ssh_backend import SSHBackend

    raw = gateway_raw()
    target_raw = raw["targets"]["rosi"]
    target_raw.pop("known_hosts", None)
    target_raw.pop("route_host_key_sha256", None)
    target_raw["host_key_check"] = "accept-new"
    target_raw["user"] = "tester"
    # Queue A keeps its pin; queue B's environment is pending trust.
    raw["targets"]["rosi"]["queues"]["q-v100"]["environments"]["development"][
        "host_key_sha256"
    ] = PIN_A
    raw["targets"]["rosi"]["queues"]["q-h100"]["environments"][
        "development"
    ].pop("host_key_sha256", None)
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )

    class _FakeConn:
        def __init__(self) -> None:
            self._closed = False

        def is_closed(self) -> bool:
            return self._closed

        def close(self) -> None:
            self._closed = True

        async def wait_closed(self) -> None:
            return None

    class _BlockingStdout:
        async def read(self, _size: int = -1) -> bytes:
            await asyncio.Event().wait()
            return b""

    class _FakeProcess:
        def __init__(self) -> None:
            self.stdout = _BlockingStdout()
            self.stdin = SimpleNamespace(write=lambda _data: None)
            self.channel = SimpleNamespace(
                change_terminal_size=lambda _c, _r: None
            )
            self.exit_status = None
            self.terminated = 0
            self._closed = asyncio.Event()

        def terminate(self) -> None:
            self.terminated += 1
            self._closed.set()

        async def wait_closed(self) -> None:
            await self._closed.wait()

    async def fake_dial(self, tgt, host, port, *args, **kwargs):
        return _FakeConn()

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    try:
        policy = cfg.policy_snapshot.targets["rosi"]
        profile_a = policy.queues["q-v100"]
        profile_b = policy.queues["q-h100"]
        identity_a = dict(
            deployment_identity_for(
                cfg.targets["rosi"], profile_a, "development"
            )
        )
        identity_b = dict(
            deployment_identity_for(
                cfg.targets["rosi"], profile_b, "development"
            )
        )
        assert identity_a["host_key_sha256"] == PIN_A
        assert identity_b["host_key_sha256"] is None
        record_a = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="pending-scope-a",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            pool_id="rosi-site",
            partition=profile_a.partition,
            queue="q-v100",
            environment="development",
            deployment_id=str(identity_a["deployment_id"]),
            deployment_identity=identity_a,
            recipe_build_revision=str(identity_a["recipe_build_revision"]),
            plan_digest="sha256:" + "4" * 64,
            policy_revision=str(cfg.policy_snapshot.revision),
            correlation_token="cmcp-pending-scope-a",
            slurm_job_id="45",
            state=jobcore.READY,
            created_at=1.0,
            updated_at=1.0,
        )
        record_b = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="pending-scope-b",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            pool_id="rosi-site",
            partition=profile_b.partition,
            queue="q-h100",
            environment="development",
            deployment_id=str(identity_b["deployment_id"]),
            deployment_identity=identity_b,
            recipe_build_revision=str(identity_b["recipe_build_revision"]),
            plan_digest="sha256:" + "5" * 64,
            policy_revision=str(cfg.policy_snapshot.revision),
            correlation_token="cmcp-pending-scope-b",
            slurm_job_id="46",
            state=jobcore.PENDING,
            created_at=1.0,
            updated_at=1.0,
        )
        store = jobcore.JobStore(tmp_path / "state")
        store.save_record(record_a)
        store.save_record(record_b)

        dial_target_a = dataclasses.replace(
            cfg.targets["rosi"],
            container_user=identity_a["container_user"],
            host_key_sha256=PIN_A,
            host_key_check="on",
            known_hosts=None,
        )
        legacy_conn = await gw.backend.connection(
            dial_target_a, "127.0.0.1", 2222
        )
        job_conn_a = await gw.backend.job_connection(
            dial_target_a,
            record_a.job_id,
            "127.0.0.1",
            2222,
            generation=1,
        )

        process_a = _FakeProcess()

        async def create_session(conn, cwd, columns, rows):
            return process_a

        async def job_provider(name, job_id):
            assert job_id == record_a.job_id
            return dial_target_a, job_conn_a

        async def job_authorizer(target, job_id):
            return job_id == record_a.job_id

        gw.backend.create_session = create_session
        gw.sessions.job_provider = job_provider
        gw.sessions.job_authorizer = job_authorizer
        session_a = await gw.sessions.create(
            "alpaka",
            dial_target_a,
            None,
            80,
            24,
            job_id=record_a.job_id,
        )
        generation_before = gw.backend.target_generation("rosi")
        fingerprint = "SHA256:" + "H" * 43
        admin = Client(
            client_id=jobcore.OPERATOR_PRINCIPAL,
            allow_all=True,
            targets=frozenset({"rosi"}),
            admin=True,
        )
        updated = await gw.adopt_pending_job_host_key(
            "rosi",
            "q-h100",
            "development",
            record_b.job_id,
            fingerprint,
            client=admin,
        )
        assert updated.deployment_identity["host_key_sha256"] == fingerprint
        # The adopted job's policy update drops only the legacy target-keyed
        # entry; the target generation/sibling job/session stay intact.
        assert legacy_conn.is_closed() is True
        assert gw.backend.known_targets() == []
        assert gw.backend.target_generation("rosi") == generation_before
        assert job_conn_a.is_closed() is False
        assert gw.backend.known_jobs() == [(record_a.job_id, 1)]
        assert session_a.id in gw.sessions._sessions
        assert process_a.terminated == 0
    finally:
        await gw.stop()


async def test_adopt_pending_job_host_key_rolls_back_pin_on_bind_race(
    tmp_path, monkeypatch
):
    """A concurrent terminal transition after the config pin rolls it back."""
    from compute_mcp.auth import Client
    from compute_mcp.gateway import Gateway

    raw = gateway_raw()
    target_raw = raw["targets"]["rosi"]
    target_raw.pop("known_hosts", None)
    target_raw.pop("route_host_key_sha256", None)
    target_raw["host_key_check"] = "accept-new"
    target_raw["user"] = "tester"
    for queue in ("q-v100", "q-h100"):
        for env_table in (
            raw["targets"]["rosi"]["queues"][queue]["environments"].values()
        ):
            env_table.pop("host_key_sha256", None)
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    try:
        policy = cfg.policy_snapshot.targets["rosi"]
        profile = policy.queues["q-v100"]
        identity = dict(
            deployment_identity_for(
                cfg.targets["rosi"], profile, "development"
            )
        )
        assert identity["host_key_sha256"] is None
        record = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="pending-rollback",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            pool_id="rosi-site",
            partition=profile.partition,
            queue="q-v100",
            environment="development",
            deployment_id=str(identity["deployment_id"]),
            deployment_identity=identity,
            recipe_build_revision=str(identity["recipe_build_revision"]),
            plan_digest="sha256:" + "1" * 64,
            policy_revision=str(cfg.policy_snapshot.revision),
            correlation_token="cmcp-pending-rollback",
            slurm_job_id="42",
            state=jobcore.PENDING,
            created_at=1.0,
            updated_at=1.0,
        )
        jobcore.JobStore(tmp_path / "state").save_record(record)
        before_bytes = config_path.read_bytes()
        fingerprint = "SHA256:" + "E" * 43
        original_bind = jobcore.JobManager.bind_pending_host_key

        async def racing_bind(manager, job_id, **kwargs):
            def terminal(current):
                current.state = jobcore.TERMINAL
                return current

            manager.store.mutate_record(
                job_id, expected_revision=None, mutate=terminal
            )
            return await original_bind(manager, job_id, **kwargs)

        monkeypatch.setattr(
            jobcore.JobManager, "bind_pending_host_key", racing_bind
        )
        admin = Client(
            client_id=jobcore.OPERATOR_PRINCIPAL,
            allow_all=True,
            targets=frozenset({"rosi"}),
            admin=True,
        )
        with pytest.raises(jobcore.ManagedBindingError) as excinfo:
            await gw.adopt_pending_job_host_key(
                "rosi",
                "q-v100",
                "development",
                record.job_id,
                fingerprint,
                client=admin,
            )
        assert excinfo.value.code == "not_pending"
        assert fingerprint not in config_path.read_text(encoding="utf-8")
        assert config_path.read_bytes() == before_bytes
        reloaded = load_config(config_path)
        assert (
            reloaded.policy_snapshot.targets["rosi"]
            .queues["q-v100"].environments["development"].host_key_sha256
            is None
        )
        assert (
            gw.policy_snapshot.targets["rosi"]
            .queues["q-v100"].environments["development"].host_key_sha256
            is None
        )
        current = gw.job_store.load_record(record.job_id)
        assert current.state == jobcore.TERMINAL
        assert current.deployment_identity["host_key_sha256"] is None
        assert current.host_key_adopted_fingerprint is None
    finally:
        await gw.stop()


async def test_adopt_pending_job_host_key_prewrite_pin_failure_preserves_concurrent_edit(
    tmp_path, monkeypatch
):
    """A failed pin write rollback must not revert a concurrent config edit."""
    from compute_mcp import gateway as gateway_module
    from compute_mcp.auth import Client
    from compute_mcp.gateway import Gateway
    from compute_mcp.ssh_backend import HostKeyError

    raw = gateway_raw()
    target_raw = raw["targets"]["rosi"]
    target_raw.pop("known_hosts", None)
    target_raw.pop("route_host_key_sha256", None)
    target_raw["host_key_check"] = "accept-new"
    target_raw["user"] = "tester"
    for queue in ("q-v100", "q-h100"):
        for env_table in (
            raw["targets"]["rosi"]["queues"][queue]["environments"].values()
        ):
            env_table.pop("host_key_sha256", None)
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    try:
        policy = cfg.policy_snapshot.targets["rosi"]
        profile = policy.queues["q-v100"]
        identity = dict(
            deployment_identity_for(
                cfg.targets["rosi"], profile, "development"
            )
        )
        record = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="pending-prewrite-failure",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            pool_id="rosi-site",
            partition=profile.partition,
            queue="q-v100",
            environment="development",
            deployment_id=str(identity["deployment_id"]),
            deployment_identity=identity,
            recipe_build_revision=str(identity["recipe_build_revision"]),
            plan_digest="sha256:" + "2" * 64,
            policy_revision=str(cfg.policy_snapshot.revision),
            correlation_token="cmcp-pending-prewrite",
            slurm_job_id="43",
            state=jobcore.PENDING,
            created_at=1.0,
            updated_at=1.0,
        )
        jobcore.JobStore(tmp_path / "state").save_record(record)
        fingerprint = "SHA256:" + "F" * 43
        original_pin = gateway_module._pin_queue_environment_host_key

        def concurrent_edit_pin(config, target_name, queue, environment, pin):
            # An operator edit lands after the rollback snapshot was read but
            # before the pin writer validates the configuration, forcing the
            # raw-mismatch ConfigError path.
            text = config_path.read_text(encoding="utf-8")
            config_path.write_text(
                text + "\n[concurrent]\nvalue = 1\n", encoding="utf-8"
            )
            return original_pin(
                config, target_name, queue, environment, pin
            )

        monkeypatch.setattr(
            gateway_module,
            "_pin_queue_environment_host_key",
            concurrent_edit_pin,
        )
        admin = Client(
            client_id=jobcore.OPERATOR_PRINCIPAL,
            allow_all=True,
            targets=frozenset({"rosi"}),
            admin=True,
        )
        with pytest.raises(
            HostKeyError, match="cannot pin queue-local host key"
        ):
            await gw.adopt_pending_job_host_key(
                "rosi",
                "q-v100",
                "development",
                record.job_id,
                fingerprint,
                client=admin,
            )
        import tomllib

        text = config_path.read_text(encoding="utf-8")
        assert fingerprint not in text
        assert tomllib.loads(text)["concurrent"]["value"] == 1
    finally:
        await gw.stop()


async def test_adopt_pending_job_host_key_bind_rollback_uses_root_config_lock(
    tmp_path, monkeypatch
):
    """Bind-failure rollback blocks on the root config lock for included pins."""
    from compute_mcp.auth import Client
    from compute_mcp.config import _config_file_lock
    from compute_mcp.gateway import Gateway

    raw = gateway_raw()
    target_raw = raw["targets"]["rosi"]
    target_raw.pop("known_hosts", None)
    target_raw.pop("route_host_key_sha256", None)
    target_raw["host_key_check"] = "accept-new"
    target_raw["user"] = "tester"
    for queue in ("q-v100", "q-h100"):
        for env_table in (
            raw["targets"]["rosi"]["queues"][queue]["environments"].values()
        ):
            env_table.pop("host_key_sha256", None)
    systems = tmp_path / "systems"
    systems.mkdir()
    pin_path = systems / "rosi.toml"
    pin_path.write_text(
        _render_generic_toml(
            {"targets": {"rosi": copy.deepcopy(target_raw)}}
        ),
        encoding="utf-8",
    )
    pin_path.chmod(0o600)
    (systems / "clients.toml").write_text(
        _render_generic_toml(
            {
                "resource_pools": copy.deepcopy(raw["resource_pools"]),
                "clients": copy.deepcopy(raw["clients"]),
            }
        ),
        encoding="utf-8",
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        "config-version = 2\n"
        'include = ["systems/rosi.toml", "systems/clients.toml"]\n',
        encoding="utf-8",
    )
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    policy = cfg.policy_snapshot.targets["rosi"]
    profile = policy.queues["q-v100"]
    identity = dict(
        deployment_identity_for(cfg.targets["rosi"], profile, "development")
    )
    record = jobcore.JobRecord(
        job_id=jobcore.new_job_id(),
        request_id="pending-root-lock",
        owner_client_id="alpaka",
        target="rosi",
        kind="private",
        schema_version=3,
        pool_id="rosi-site",
        partition=profile.partition,
        queue="q-v100",
        environment="development",
        deployment_id=str(identity["deployment_id"]),
        deployment_identity=identity,
        recipe_build_revision=str(identity["recipe_build_revision"]),
        plan_digest="sha256:" + "3" * 64,
        policy_revision=str(cfg.policy_snapshot.revision),
        correlation_token="cmcp-pending-root-lock",
        slurm_job_id="44",
        state=jobcore.PENDING,
        created_at=1.0,
        updated_at=1.0,
    )
    jobcore.JobStore(tmp_path / "state").save_record(record)
    before_bytes = pin_path.read_bytes()
    fingerprint = "SHA256:" + "G" * 43
    bind_reached = threading.Event()
    root_locked = threading.Event()
    release_root = threading.Event()

    def hold_root_lock():
        bind_reached.wait(timeout=10)
        with _config_file_lock(config_path):
            root_locked.set()
            release_root.wait(timeout=10)

    holder = threading.Thread(target=hold_root_lock, daemon=True)
    holder.start()
    original_bind = jobcore.JobManager.bind_pending_host_key

    async def racing_bind(manager, job_id, **kwargs):
        bind_reached.set()
        assert await asyncio.to_thread(root_locked.wait, 10)

        def terminal(current):
            current.state = jobcore.TERMINAL
            return current

        manager.store.mutate_record(
            job_id, expected_revision=None, mutate=terminal
        )
        return await original_bind(manager, job_id, **kwargs)

    monkeypatch.setattr(jobcore.JobManager, "bind_pending_host_key", racing_bind)
    admin = Client(
        client_id=jobcore.OPERATOR_PRINCIPAL,
        allow_all=True,
        targets=frozenset({"rosi"}),
        admin=True,
    )
    outcome = {}

    def run_adopt():
        async def call():
            try:
                await gw.adopt_pending_job_host_key(
                    "rosi",
                    "q-v100",
                    "development",
                    record.job_id,
                    fingerprint,
                    client=admin,
                )
            except BaseException as exc:  # noqa: BLE001
                outcome["exc"] = exc
            finally:
                await gw.stop()

        asyncio.run(call())

    worker = threading.Thread(target=run_adopt, daemon=True)
    worker.start()
    try:
        assert root_locked.wait(10)
        await asyncio.sleep(0.2)
        # With the root config lock held, rollback must not complete.  The old
        # pin_file lock let rollback finish while the root writer held its lock.
        assert worker.is_alive()
        release_root.set()
        worker.join(timeout=10)
        holder.join(timeout=10)
        assert not worker.is_alive()
        assert isinstance(outcome.get("exc"), jobcore.ManagedBindingError)
        assert outcome["exc"].code == "not_pending"
        assert fingerprint not in pin_path.read_text(encoding="utf-8")
        assert pin_path.read_bytes() == before_bytes
    finally:
        release_root.set()
        worker.join(timeout=10)
        holder.join(timeout=10)


async def test_route_only_managed_stop_refresh_operator_only_and_hidden(tmp_path):
    from compute_mcp.gateway import Gateway

    raw = {
        "config-version": 2,
        "resource_pools": {
            "pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 4,
                "max-total-cpus": 16,
                "max-total-memory": "64000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "site": {
                "ssh_targets": ["site"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "route_host_key_sha256": PIN_A,
                "host_key_check": "on",
                "job_transport": "mux",
                "home_base": HOME_BASE,
                "root_mode": "fakeroot",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": STORAGE_ROOT,
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "build-location": "login",
                },
                "slurm": {
                    "resource-pool": "pool",
                    "sbatch": {"ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                },
                "queues": {"q-stub": {}},
            }
        },
        "clients": {
            "ci": {
                "token": "ci-token",
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q-stub": {}},
                    }
                },
            },
            "outsider": {"token": "outsider-token", "access": {}},
            "admin": {
                "token": "admin-token",
                "admin": True,
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q-stub": {}},
                    }
                },
            },
        },
    }
    gw = Gateway(parse_config(raw), state_root=tmp_path / "state")
    target = gw.config.targets["site"]
    assert gw._is_multijob(target) is False
    assert gw._route_only_slurm_target(target) is True
    called = []

    async def fake_stop(name, **kwargs):
        called.append(("stop", name))
        return {"name": name, "state": "disconnected"}

    async def fake_refresh(name, **kwargs):
        called.append(("refresh", name))
        return {"name": name, "state": "connected"}

    gw.stop_target = fake_stop  # type: ignore[assignment]
    gw.refresh_target = fake_refresh  # type: ignore[assignment]
    client = await http_client(gw, gw.create_app())
    try:
        for path in ("stop", "refresh"):
            denied = await client.post(
                f"/v1/targets/site/{path}",
                headers=auth("ci-token"),
                json={},
            )
            # A target-authorized non-admin receives operation_denied (403)
            # under the unified route-control gate; an outsider without
            # target access still receives the hidden-target 404.
            assert denied.status == 403, await denied.text()
            denied_body = await denied.json()
            assert denied_body["code"] == "operation_denied"
            assert "route is operator-managed" in denied_body["message"]
            assert "target-connect site" in denied_body["message"]
            hidden = await client.post(
                f"/v1/targets/site/{path}",
                headers=auth("outsider-token"),
                json={},
            )
            assert hidden.status == 404, await hidden.text()
            hidden_body = await hidden.json()
            assert hidden_body["code"] == "not_found"
            assert called == []
        # Direct locked paths enforce the same unified route-control gate.
        ci = gw.auth.authenticate_bearer("Bearer ci-token")
        with pytest.raises(PolicyError) as locked_stop:
            await Gateway.stop_target(gw, "site", client=ci)
        assert locked_stop.value.code == "operation_denied"
        assert "route is operator-managed" in str(locked_stop.value)
        with pytest.raises(PolicyError) as locked_refresh:
            await Gateway.refresh_target(gw, "site", client=ci)
        assert locked_refresh.value.code == "operation_denied"
        assert "route is operator-managed" in str(locked_refresh.value)
        assert called == []
        allowed_stop = await client.post(
            "/v1/targets/site/stop",
            headers=auth("admin-token"),
        )
        assert allowed_stop.status == 200, await allowed_stop.text()
        allowed_refresh = await client.post(
            "/v1/targets/site/refresh",
            headers=auth("admin-token"),
            json={},
        )
        assert allowed_refresh.status == 200, await allowed_refresh.text()
        assert ("stop", "site") in called
        assert ("refresh", "site") in called
    finally:
        await client.close()
        await gw.stop()


async def test_operator_job_diagnose_uses_caller_principal_and_admin(tmp_path):
    env = await open_gateway(
        tmp_path, raw=gateway_raw(), transport=FakeTransport(), admin=True
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        submitted = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "diag-operator",
            },
        )
        assert submitted.status == 200, await submitted.text()
        job_id = (await submitted.json())["job_id"]

        # Revoke the owner's target access while retaining the explicit admin.
        revoked = gateway_raw()
        revoked["clients"]["alpaka"]["access"] = {}
        await env.gw.apply_config(_with_admin(parse_config(revoked)))

        # The operator admin can diagnose a job whose owner lost access.
        operator = await client.post(
            f"/v1/jobs/{job_id}/diagnose",
            headers=auth("tok-admin"),
            json={},
        )
        assert operator.status == 200, await operator.text()
        assert (await operator.json())["job_id"] == job_id

        # The revoked owner is denied with the same response as unknown.
        denied = await client.post(
            f"/v1/jobs/{job_id}/diagnose",
            headers=auth("tok-alpaka"),
            json={},
        )
        missing = await client.post(
            "/v1/jobs/job-" + "0" * 32 + "/diagnose",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert denied.status == 404
        assert missing.status == 404
        denied_text = (await denied.text()).strip()
        missing_text = (await missing.text()).strip()
        assert denied_text == missing_text
        assert job_id not in denied_text
    finally:
        await client.close()
        await env.gw.stop()


async def test_gateway_v2_stale_dispatch_rejected_after_host_home_and_clean_home_rotation(
    tmp_path,
):
    async def run_case(name, mutate):
        transport = FakeTransport()
        env = await open_gateway(
            tmp_path,
            raw=gateway_raw(),
            transport=transport,
            admin=True,
            state_name=f"state-stale-rot-{name}",
        )
        client = await http_client(env.gw, env.gw.create_app())
        started = asyncio.Event()
        release = asyncio.Event()
        original_caps = transport.capabilities

        async def slow_caps(target=None):
            started.set()
            await release.wait()
            return original_caps(target)

        transport.capabilities = slow_caps
        try:
            task = asyncio.create_task(
                client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=auth("tok-alpaka"),
                    json={
                        "queue": "q-v100",
                        "environment": "development",
                        "request_id": f"rot-stale-{name}",
                    },
                )
            )
            await asyncio.wait_for(started.wait(), 5.0)
            rotated = copy.deepcopy(gateway_raw())
            mutate(rotated)
            await env.gw.apply_config(parse_config(rotated))
            release.set()
            response = await task
            assert response.status == 409, await response.text()
            assert (await response.json())["code"] == "stale_policy"
            assert transport.submits == []
        finally:
            release.set()
            await client.close()
            await env.gw.stop()

    def rotate_host_home(raw):
        raw["targets"]["rosi"]["container"]["host-home"] = (
            "/scratch/operator/rotated-host-home"
        )

    def rotate_clean_home(raw):
        raw["targets"]["rosi"]["clean_home"] = "work/clean-rotated"

    await run_case("host_home", rotate_host_home)
    await run_case("clean_home", rotate_clean_home)


async def test_gateway_v2_preview_pool_fails_closed_on_uncharged_and_mismatched_pool(
    tmp_path,
):
    raw = gateway_raw()
    env = await open_gateway(
        tmp_path, raw=raw, admin=True, state_name="state-pool-uncharged"
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        uncharged = jobcore.JobRecord(
            job_id="job-" + "d" * 32,
            request_id="uncharged-active",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobcore.PENDING,
            charged=False,
            pool_id="rosi-site",
            partition="gpu-v100-int",
            queue="q-v100",
            environment="development",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=12, memory_mib=75000
            ),
            walltime_minutes=120,
        )
        env.gw.job_store.save_record(uncharged)
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert preview.status == 200, await preview.text()
        body = await preview.json()
        assert body["quota_available"] is False
        assert body["quota_remaining"] == {
            "unavailable": True,
            "code": "state_inconsistent",
        }
    finally:
        await client.close()
        await env.gw.stop()

    env2 = await open_gateway(
        tmp_path, raw=raw, admin=True, state_name="state-pool-mismatch"
    )
    client2 = await http_client(env2.gw, env2.gw.create_app())
    try:
        mismatch = jobcore.JobRecord(
            job_id="job-" + "e" * 32,
            request_id="mismatched-pool",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobcore.PENDING,
            charged=True,
            pool_id="other-pool",
            partition="gpu-v100-int",
            queue="q-v100",
            environment="development",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=12, memory_mib=75000
            ),
            walltime_minutes=120,
        )
        env2.gw.job_store.save_record(mismatch)
        preview = await client2.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert preview.status == 200, await preview.text()
        body = await preview.json()
        assert body["quota_available"] is False
        assert body["quota_remaining"]["pool"]["unavailable"] is True
    finally:
        await client2.close()
        await env2.gw.stop()


async def test_gateway_v2_refresh_stop_revalidate_operator_gate_after_reload(
    tmp_path,
):
    raw_a = {
        "config-version": 2,
        "targets": {
            "site": {
                "ssh_targets": ["site"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "host_key_check": "off",
                "transport": "direct",
                "container": {
                    "runtime": "docker",
                    "storage-root": "/tmp/site",
                    "image": "docker://ubuntu:24.04",
                },
            }
        },
        "clients": {
            "ci": {
                "token": "ci-token",
                "access": {"site": {"max-jobs": 1}},
            },
            "admin": {"token": "admin-token", "admin": True, "access": {}},
        },
    }
    raw_b = {
        "config-version": 2,
        "resource_pools": {
            "pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 4,
                "max-total-cpus": 16,
                "max-total-memory": "64000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "site": {
                "ssh_targets": ["site"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "route_host_key_sha256": PIN_A,
                "host_key_check": "on",
                "job_transport": "mux",
                "home_base": HOME_BASE,
                "root_mode": "fakeroot",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": STORAGE_ROOT,
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "build-location": "login",
                },
                "slurm": {
                    "resource-pool": "pool",
                    "sbatch": {"ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                },
                "queues": {"q-stub": {}},
            }
        },
        "clients": {
            "ci": {
                "token": "ci-token",
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q-stub": {}},
                    }
                },
            },
            "admin": {"token": "admin-token", "admin": True, "access": {}},
        },
    }

    for action in ("refresh", "stop"):
        gw = Gateway(
            parse_config(copy.deepcopy(raw_a)),
            state_root=tmp_path / f"state-race-{action}",
        )
        original_stop_locked = gw._stop_locked
        touched = []

        async def record_stop_locked(name, *, _orig=original_stop_locked):
            touched.append(("stop_locked", name))
            await _orig(name)

        gw._stop_locked = record_stop_locked  # type: ignore[assignment]
        client = await http_client(gw, gw.create_app())
        lock = gw._lock("site")
        await lock.acquire()
        try:
            task = asyncio.create_task(
                client.post(
                    f"/v1/targets/site/{action}",
                    headers=auth("ci-token"),
                    json={},
                )
            )
            await asyncio.sleep(0.05)
            assert not task.done()
            await gw.apply_config(parse_config(copy.deepcopy(raw_b)))
            lock.release()
            response = await task
            assert response.status == 403, (action, await response.text())
            body = await response.json()
            assert body["code"] == "operation_denied"
            assert "route is operator-managed" in body["message"]
            assert touched == []
        finally:
            if lock.locked():
                lock.release()
            gw._stop_locked = original_stop_locked  # type: ignore[assignment]
            await client.close()
            await gw.stop()

async def test_gateway_v2_preview_submit_parity_nonmember_legacy_pool_record(
    tmp_path,
):
    raw = gateway_raw()
    raw["resource_pools"]["other-site"] = copy.deepcopy(
        raw["resource_pools"]["rosi-site"]
    )
    other_target = copy.deepcopy(raw["targets"]["rosi"])
    other_target["slurm"]["resource-pool"] = "other-site"
    other_target["container"]["storage-root"] = (
        "/scratch/operator/computemcp-other"
    )
    raw["targets"]["other"] = other_target
    env = await open_gateway(
        tmp_path, raw=raw, admin=True, state_name="state-stale-pool-member"
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        stale = jobcore.JobRecord(
            job_id="job-" + "f" * 32,
            request_id="stale-pool-member",
            owner_client_id="alpaka",
            target="other",
            kind="private",
            schema_version=3,
            state=jobcore.PENDING,
            charged=True,
            pool_id="rosi-site",
            partition="gpu-v100-int",
            queue="q-v100",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=12, memory_mib=75000
            ),
            walltime_minutes=120,
        )
        env.gw.job_store.save_record(stale)
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body["quota_remaining"]["pool"]["unavailable"] is True
        assert preview_body["quota_available"] is False
        submit = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "nonmember-pool",
            },
        )
        assert submit.status == 503, await submit.text()
        assert (await submit.json())["code"] == "pool_state_unpriced"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Gateway and enrollment hardening regressions
# ---------------------------------------------------------------------------


def _route_only_stub_raw() -> dict:
    return {
        "config-version": 2,
        "resource_pools": {
            "pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 4,
                "max-total-cpus": 16,
                "max-total-memory": "64000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "site": {
                "ssh_targets": ["site"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "route_host_key_sha256": PIN_A,
                "host_key_check": "on",
                "job_transport": "mux",
                "home_base": HOME_BASE,
                "root_mode": "fakeroot",
                "provision_command": ["/bin/sh", "-c", "echo legacy-provision"],
                "container": {
                    "runtime": "apptainer",
                    "storage-root": STORAGE_ROOT,
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "build-location": "login",
                },
                "slurm": {
                    "resource-pool": "pool",
                    "sbatch": {"ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                },
                "queues": {"q-stub": {}},
            }
        },
        "clients": {
            "ci": {
                "token": "ci-token",
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q-stub": {}},
                    }
                },
            },
            "admin": {
                "token": "admin-token",
                "admin": True,
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q-stub": {}},
                    }
                },
            },
        },
    }


async def test_canonical_stub_provision_command_never_runs_legacy_path(
    tmp_path,
):
    raw = _route_only_stub_raw()
    with pytest.raises(ConfigError, match="provision_command"):
        parse_config(copy.deepcopy(raw))
    raw["targets"]["site"].pop("provision_command")
    env = await open_gateway(
        tmp_path, raw=raw, transport=FakeTransport(), open_route=False
    )
    target = env.gw.config.targets["site"]
    assert env.gw._is_multijob(target) is False
    assert env.gw._route_only_slurm_target(target) is True
    legacy_calls = []

    async def forbidden_connect(*args, **kwargs):
        legacy_calls.append(("legacy_connect", args, kwargs))
        raise AssertionError("legacy provisioning path must not run")

    env.gw._connect_locked = forbidden_connect
    runtime = await env.gw.ensure_connected("site")
    assert runtime.state == "connected"
    assert legacy_calls == []

    client = await http_client(env.gw, env.gw.create_app())
    try:
        # HTTP exec/session/file routes also stay on the route-open path and
        # never touch the legacy connect/provision command.
        for path, payload in (
            ("/v1/exec", {"target": "site", "command": "true"}),
            ("/v1/sessions", {"target": "site"}),
        ):
            resp = await client.post(
                path, headers=auth("ci-token"), json=payload
            )
            assert resp.status != 200
        resp = await client.get(
            "/v1/files/list",
            headers=auth("ci-token"),
            params={"target": "site", "path": "/"},
        )
        assert resp.status != 200
        assert legacy_calls == []
    finally:
        await client.close()
        await env.gw.stop()


def _route_only_failover_raw(
    ssh_targets, *, interactive_auth: bool = False
) -> dict:
    raw = _route_only_stub_raw()
    raw["targets"]["site"].pop("provision_command")
    raw["targets"]["site"]["ssh_targets"] = list(ssh_targets)
    raw["targets"]["site"]["interactive_auth"] = interactive_auth
    return raw


async def test_route_only_slurm_open_fails_over_to_second_ssh_target(tmp_path):
    from compute_mcp.tunnel import TunnelError

    raw = _route_only_failover_raw(["broken-route", "working-route"])
    gw = Gateway(
        parse_config(copy.deepcopy(raw)),
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    dialed: list[str] = []

    async def opener(target, route, factor):
        dialed.append(route)
        if route == "broken-route":
            raise TunnelError("route broken-route failed")
        tunnel = FakeTunnel()
        tunnel.route = route
        tunnel.target = target
        return tunnel

    gw.route_opener = opener
    try:
        result = await gw.open_target("site")
        assert dialed == ["broken-route", "working-route"]
        runtime = gw.runtimes["site"]
        assert runtime.state == "connected"
        assert runtime.active_route == "working-route"
        assert runtime.tunnel is not None
        assert runtime.tunnel.route == "working-route"
        assert result["active_route"] == "working-route"
    finally:
        await gw.stop()


async def test_route_only_slurm_open_reports_last_route_error(tmp_path):
    from compute_mcp.tunnel import TunnelError

    raw = _route_only_failover_raw(["first-route", "second-route"])
    gw = Gateway(
        parse_config(copy.deepcopy(raw)),
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    dialed: list[str] = []

    async def opener(target, route, factor):
        dialed.append(route)
        raise TunnelError(f"failure from {route}")

    gw.route_opener = opener
    try:
        with pytest.raises(TunnelError, match="failure from second-route"):
            await gw.open_target("site")
        assert dialed == ["first-route", "second-route"]
        runtime = gw.runtimes["site"]
        assert runtime.state == "failed"
        assert runtime.tunnel is None
        assert runtime.last_error is not None
        assert "failure from second-route" in runtime.last_error
        assert "failure from first-route" not in runtime.last_error
    finally:
        await gw.stop()


async def test_route_only_slurm_open_never_replays_consumed_factor_on_next_route(
    tmp_path,
):
    from compute_mcp.tunnel import TunnelError

    raw = _route_only_failover_raw(
        ["first-route", "second-route"], interactive_auth=True
    )
    gw = Gateway(
        parse_config(copy.deepcopy(raw)),
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    dialed: list[str] = []
    prompters = []

    async def opener(target, route, factor, *, prompter=None):
        dialed.append(route)
        prompters.append(prompter)
        assert prompter is not None
        assert await prompter("Password:", False) == "SECRET"
        raise TunnelError(f"authentication failed on {route}")

    gw.route_opener = opener
    try:
        with pytest.raises(
            TunnelError, match="already used|refusing to replay"
        ) as exc_info:
            await gw.open_target("site", factor="SECRET")
        assert dialed == ["first-route"]
        assert len(prompters) == 1
        assert "SECRET" not in str(exc_info.value)
        runtime = gw.runtimes["site"]
        assert runtime.state == "failed"
        assert runtime.tunnel is None
        assert "SECRET" not in (runtime.last_error or "")
    finally:
        await gw.stop()


async def test_route_only_slurm_open_shares_prompter_before_factor_used(
    tmp_path,
):
    from compute_mcp.tunnel import TunnelError

    raw = _route_only_failover_raw(
        ["unreachable-route", "working-route"], interactive_auth=True
    )
    gw = Gateway(
        parse_config(copy.deepcopy(raw)),
        state_root=tmp_path / "state",
        slurm_transport=FakeTransport(),
    )
    prompters = []

    async def opener(target, route, factor, *, prompter=None):
        prompters.append(prompter)
        if route == "unreachable-route":
            raise TunnelError("route unreachable before prompt")
        assert prompter is not None
        assert await prompter("Password:", False) == "SECRET"
        assert await prompter("Password:", False) is None
        tunnel = FakeTunnel()
        tunnel.route = route
        tunnel.target = target
        return tunnel

    gw.route_opener = opener
    try:
        await gw.open_target("site", factor="SECRET")
        assert len(prompters) == 2
        assert prompters[0] is not None
        assert prompters[0] is prompters[1]
        runtime = gw.runtimes["site"]
        assert runtime.state == "connected"
        assert runtime.active_route == "working-route"
    finally:
        await gw.stop()


async def test_shared_profile_fingerprint_detects_association_and_stage_conflict(
    tmp_path, monkeypatch
):
    cases = []

    def mutate_account(raw):
        raw["targets"]["rosi"]["queues"]["q-v100"]["account"] = "project456"

    def mutate_qos(raw):
        raw["targets"]["rosi"]["queues"]["q-v100"]["qos"] = "debug"

    def mutate_stage(raw):
        raw["targets"]["rosi"]["slurm"]["sbatch"]["constraint"] = "gpu"

    def mutate_compute_hook(raw):
        raw["targets"]["rosi"]["queues"]["q-v100"]["provision-env"][
            "compute"
        ].append("module load hdf5")

    def mutate_login_hook(raw):
        raw["targets"]["rosi"]["queues"]["q-v100"]["provision-env"][
            "login"
        ].append("module load cmake")

    cases = [
        ("account", mutate_account),
        ("qos", mutate_qos),
        ("stage", mutate_stage),
        ("compute-hook", mutate_compute_hook),
        ("login-hook", mutate_login_hook),
    ]
    for label, mutate in cases:
        raw = shared_raw()
        env = await open_gateway(
            tmp_path, raw=raw, admin=True, state_name=f"state-j12-{label}"
        )
        client = await http_client(env.gw, env.gw.create_app())
        try:
            created = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json={},
            )
            assert created.status == 200, await created.text()
            job_id = (await created.json())["job_id"]
            preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json={"kind": "shared"},
            )
            assert preview.status == 200, await preview.text()
            assert (await preview.json())["shared_reuse"] == job_id

            mutated = copy.deepcopy(raw)
            mutate(mutated)
            await env.gw.apply_config(parse_config(mutated))

            changed = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json={"kind": "shared"},
            )
            assert changed.status == 200, (label, await changed.text())
            changed_body = await changed.json()
            assert changed_body["shared_reuse"] is False, label
            assert changed_body["settings_conflict"] is True, label
            conflict = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json={},
            )
            assert conflict.status == 409, (label, await conflict.text())
            assert (await conflict.json())["code"] == "shared_profile_conflict"
            assert len(env.transport.submits) == 1
        finally:
            await client.close()
            await env.gw.stop()


async def test_shared_profile_lease_renews_during_remote_submit(
    tmp_path, monkeypatch
):
    from compute_mcp import jobs as jobcore

    raw = shared_raw()
    transport = FakeTransport()
    env = await open_gateway(tmp_path, raw=raw, admin=True, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    renewals = []
    renewed = asyncio.Event()
    loop = asyncio.get_running_loop()
    original_renew = jobcore._FileLock.renew

    def spy_renew(self, lease_seconds=60.0):
        renewals.append((self.path.name, lease_seconds))
        result = original_renew(self, lease_seconds)
        loop.call_soon_threadsafe(renewed.set)
        return result

    original_submit_plan = transport.submit_plan

    async def submit_after_renewal(*args, **kwargs):
        await asyncio.wait_for(renewed.wait(), timeout=5.0)
        return await original_submit_plan(*args, **kwargs)

    monkeypatch.setattr(jobcore._FileLock, "renew", spy_renew)
    monkeypatch.setattr(transport, "submit_plan", submit_after_renewal)
    monkeypatch.setattr(Gateway, "SHARED_LOCK_RENEW_INTERVAL_S", 0.02)
    try:
        resp = await client.post(
            "/v1/targets/rosi/shared", headers=auth("tok-alpaka"), json={}
        )
        assert resp.status == 200, await resp.text()
        assert renewals, "shared profile lease was not renewed during submit"
        assert all(seconds == 60.0 for _name, seconds in renewals)
        store = env.gw._ensure_jobs().store
        assert not store.shared_lock_path("rosi").exists()
    finally:
        await client.close()
        await env.gw.stop()


def _ready_managed_record(store, job_id: str, *, generation: int = 0):
    record = store.load_record(job_id)
    ready = dataclasses.replace(
        record,
        state=jobcore.READY,
        slurm_job_id=record.slurm_job_id or "55554",
        relay_endpoint="127.0.0.1:43210",
        relay_host="127.0.0.1",
        relay_port=43210,
        container_endpoint="127.0.0.1:2222",
        node="n1",
        generation=generation,
        ready_at=record.updated_at,
    )
    store.save_record(ready)
    return ready


@pytest.mark.parametrize(
    ("mutation", "expected_error"),
    [
        ("stale_generation", StaleConnectionError),
        ("terminal", JobNotReady),
    ],
)
async def test_rejected_authenticated_cas_is_a_failed_job_dial(
    tmp_path, mutation, expected_error
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["queues"]["q-v100"]["environments"]["development"][
        "host_key_sha256"
    ] = PIN_A
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        submitted = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": f"cas-reject-{mutation}",
            },
        )
        assert submitted.status == 200, await submitted.text()
        job_id = (await submitted.json())["job_id"]
        store = env.gw._ensure_jobs().store
        record = _ready_managed_record(store, job_id, generation=1)

        def bump_generation(current):
            current.generation += 1
            return current

        def mark_terminal(current):
            current.state = jobcore.TERMINAL
            current.container_endpoint = None
            current.relay_endpoint = None
            return current

        dialed = []

        class _Conn:
            def __init__(self):
                self.closed = False

            def is_closed(self):
                return self.closed

            def close(self):
                self.closed = True

            async def wait_closed(self):
                return None

        async def fake_job_connection(*args, **kwargs):
            if mutation == "stale_generation":
                store.mutate_record(
                    job_id, expected_revision=None, mutate=bump_generation
                )
            else:
                store.mutate_record(
                    job_id, expected_revision=None, mutate=mark_terminal
                )
            conn = _Conn()
            dialed.append(conn)
            return conn

        env.gw.backend.job_connection = fake_job_connection
        with pytest.raises(expected_error):
            await env.gw._job_connection(record)
        assert dialed and all(conn.closed for conn in dialed)
    finally:
        await client.close()
        await env.gw.stop()


async def test_detached_substate_and_reattach_on_next_use(tmp_path, caplog):
    raw = gateway_raw()
    raw["targets"]["rosi"]["queues"]["q-v100"]["environments"]["development"][
        "host_key_sha256"
    ] = PIN_A
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        submitted = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "detach-reattach",
            },
        )
        assert submitted.status == 200, await submitted.text()
        job_id = (await submitted.json())["job_id"]
        store = env.gw._ensure_jobs().store
        record = _ready_managed_record(store, job_id)

        detach = await client.post(
            f"/v1/jobs/{job_id}/detach", headers=auth("tok-alpaka")
        )
        assert detach.status == 200, await detach.text()
        detached_body = await detach.json()
        assert detached_body["state"] == "ready"
        assert detached_body["detached"] is True
        status = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("tok-alpaka")
        )
        assert (await status.json())["detached"] is True

        class _Conn:
            pass

        async def fake_job_connection(*args, **kwargs):
            return _Conn()

        async def fake_run(conn, command, **kwargs):
            return SimpleNamespace(exit_status=0, stdout=b"ok\n", stderr=b"")

        env.gw.backend.job_connection = fake_job_connection
        env.gw.backend.run = fake_run
        executes_before = len(env.transport.attach_calls)
        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        caplog.clear()
        exec_resp = await client.post(
            "/v1/exec",
            headers={
                **auth("tok-alpaka"),
                "X-Correlation-ID": "corr-reattach-exec",
            },
            json={
                "target": "rosi",
                "job_id": job_id,
                "command": "true",
            },
        )
        assert exec_resp.status == 200, await exec_resp.text()
        assert (await exec_resp.json())["stdout"] == "ok\n"
        assert len(env.transport.attach_calls) == executes_before + 1
        current = store.load_record(job_id)
        assert current.generation == record.generation + 1
        after = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("tok-alpaka")
        )
        assert (await after.json())["detached"] is False

        audits = [
            json.loads(rec.getMessage().split(" ", 1)[1])
            for rec in caplog.records
            if rec.getMessage().startswith("slurm_audit ")
        ]
        exec_audit = [
            item
            for item in audits
            if item.get("correlation_id") == "corr-reattach-exec"
            and item.get("operation") == "exec"
        ]
        assert exec_audit, audits
        assert exec_audit[-1]["target"] == "rosi"
        assert exec_audit[-1]["job_id"] == job_id
        assert isinstance(exec_audit[-1].get("duration_ms"), int)
        assert exec_audit[-1]["duration_ms"] >= 0
    finally:
        await client.close()
        await env.gw.stop()


async def test_three_stalled_detaches_are_concurrent_and_bounded(
    tmp_path, monkeypatch
):
    raw = gateway_raw()
    raw["resource_pools"]["rosi-site"]["max-active-jobs"] = 8
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 4
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"]["max-jobs"] = 4
    transport = FakeTransport()
    env = await open_gateway(tmp_path, raw=raw, admin=True, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    started = 0
    never = asyncio.Event()

    async def stalled_detach(target, **kwargs):
        nonlocal started
        started += 1
        await never.wait()
        return SimpleNamespace(status="ok", code="detached", records=())

    transport.detach_job = stalled_detach
    monkeypatch.setattr(Gateway, "SHUTDOWN_DETACH_TIMEOUT_S", 0.2)
    try:
        job_ids = []
        for i in range(3):
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-alpaka"),
                json={
                    "queue": "q-v100",
                    "environment": "development",
                    "request_id": f"detach-stall-{i}",
                },
            )
            assert resp.status == 200, await resp.text()
            job_ids.append((await resp.json())["job_id"])
        store = env.gw._ensure_jobs().store
        for job_id in job_ids:
            _ready_managed_record(store, job_id)

        loop = asyncio.get_running_loop()
        started_at = loop.time()
        await env.gw.stop()
        elapsed = loop.time() - started_at
        assert started == 3, "detaches did not start concurrently"
        assert elapsed < 1.5, elapsed
        never.set()
    finally:
        never.set()
        await client.close()


async def test_disconnected_route_returns_route_not_connected_code(
    tmp_path,
):
    raw = gateway_raw()
    cfg = parse_config(raw)
    gw = Gateway(cfg, state_root=tmp_path / "state")
    client = await http_client(gw, gw.create_app())
    try:
        for operation, body in (
            ("partitions", {"operation": "partitions", "environment": "development"}),
            ("jobs", {"operation": "jobs", "environment": "development"}),
        ):
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=auth("tok-alpaka"),
                json=body,
            )
            assert resp.status == 200, (operation, await resp.text())
            payload = await resp.json()
            assert payload["unavailable"] is True, operation
            assert payload["code"] == "route_not_connected", operation
    finally:
        await client.close()
        await gw.stop()


async def test_scheduler_cluster_mismatch_rejected_at_submit(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()
    original_submit = transport.submit_plan
    seen_clusters = []

    async def mismatched_submit(target, plan, **kwargs):
        seen_clusters.append(kwargs.get("cluster"))
        outcome = await original_submit(target, plan, **kwargs)
        outcome.records[0]["cluster"] = "othercluster"
        return outcome

    async def proven_cancel(target, **kwargs):
        transport.cancel_calls.append(kwargs)
        return SimpleNamespace(
            status="ok",
            code="cancel_requested",
            records=[
                {
                    "scheduler_id": kwargs["scheduler_id"],
                    "cluster": kwargs.get("cluster"),
                    "cancel_requested": True,
                    "cancel_status": "ok",
                    "cancel_code": "cancel_requested",
                    "cancel_unproven": False,
                }
            ],
        )

    transport.submit_plan = mismatched_submit
    transport.cancel_job = proven_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "cluster-mismatch",
            },
        )
        assert resp.status == 409, await resp.text()
        body = await resp.json()
        assert body["code"] == "cluster_mismatch"
        assert seen_clusters == ["testcluster"]
        assert len(transport.submits) == 1
        assert len(transport.cancel_calls) == 1
        assert transport.cancel_calls[0]["cluster"] == "othercluster"
        assert transport.cancel_calls[0]["timeout"] == 905.0
        records = env.gw.job_store.scan()
        assert all(record.charged is False for record in records)
    finally:
        await client.close()
        await env.gw.stop()


async def test_scheduler_cluster_mismatch_lifecycle_cancel_uses_905_deadline(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    seen: list[tuple[str, object]] = []

    class LifecycleOnlyTransport(FakeTransport):
        cancel_job = None

        async def lifecycle(self, target, request, *, timeout=None):
            seen.append((request.op, timeout))
            return SimpleNamespace(
                status="ok",
                code="cancel_requested",
                records=[
                    {
                        "scheduler_id": request.scheduler_id,
                        "cluster": request.cluster,
                        "cancel_requested": True,
                        "cancel_status": "ok",
                        "cancel_code": "cancel_requested",
                        "cancel_unproven": False,
                    }
                ],
            )

    transport = LifecycleOnlyTransport()
    original_submit = transport.submit_plan

    async def mismatched_submit(target, plan, **kwargs):
        outcome = await original_submit(target, plan, **kwargs)
        outcome.records[0]["cluster"] = "othercluster"
        return outcome

    transport.submit_plan = mismatched_submit
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "cluster-mismatch-lifecycle",
            },
        )
        assert resp.status == 409, await resp.text()
        body = await resp.json()
        assert body["code"] == "cluster_mismatch"
        assert seen == [("CANCEL", 905.0)]
        records = env.gw.job_store.scan()
        assert all(record.charged is False for record in records)
    finally:
        await client.close()
        await env.gw.stop()


async def test_scheduler_cluster_mismatch_generic_cancel_response_keeps_charged(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()
    original_submit = transport.submit_plan

    async def mismatched_submit(target, plan, **kwargs):
        outcome = await original_submit(target, plan, **kwargs)
        outcome.records[0]["cluster"] = "othercluster"
        return outcome

    async def generic_cancel(target, **kwargs):
        # Exact shape returned by the real bundled helper CANCEL op: status ok
        # plus cancel_requested=True is only scancel acceptance, not proof.
        transport.cancel_calls.append(kwargs)
        return SimpleNamespace(
            status="ok",
            code="cancel_requested",
            records=[
                {
                    "scheduler_id": kwargs["scheduler_id"],
                    "cancel_requested": True,
                }
            ],
        )

    transport.submit_plan = mismatched_submit
    transport.cancel_job = generic_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "mismatch-generic-cancel",
            },
        )
        assert resp.status == 503, await resp.text()
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.slurm_job_id == "55555"
        assert record.cluster == "othercluster"
        assert record.uncertainty_code == "cluster_mismatch"
        assert record.state != jobcore.TERMINAL
        assert len(transport.cancel_calls) == 1
        assert transport.cancel_calls[0]["cluster"] == "othercluster"
    finally:
        await client.close()
        await env.gw.stop()


async def test_scheduler_cluster_mismatch_cancel_retry_generic_still_unproven(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()
    original_submit = transport.submit_plan

    async def mismatched_submit(target, plan, **kwargs):
        outcome = await original_submit(target, plan, **kwargs)
        outcome.records[0]["cluster"] = "othercluster"
        return outcome

    def retry_generic_cancel(target, **kwargs):
        transport.cancel_calls.append(kwargs)
        if len(transport.cancel_calls) == 1:
            raise TypeError("legacy adapter signature")
        return SimpleNamespace(
            status="ok",
            code="cancel_requested",
            records=[
                {
                    "scheduler_id": kwargs["scheduler_id"],
                    "cancel_requested": True,
                }
            ],
        )

    transport.submit_plan = mismatched_submit
    transport.cancel_job = retry_generic_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "mismatch-retry-generic",
            },
        )
        assert resp.status == 503, await resp.text()
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.slurm_job_id == "55555"
        assert record.cluster == "othercluster"
        assert record.uncertainty_code == "cluster_mismatch"
        assert record.state != jobcore.TERMINAL
        assert len(transport.cancel_calls) == 2
    finally:
        await client.close()
        await env.gw.stop()


async def test_partition_pool_cap_http_denial_zero_helper_calls(
    tmp_path,
):
    raw = gateway_raw()
    raw["resource_pools"]["rosi-site"]["partitions"] = {
        "gpu-v100-int": {"max-active-jobs": 1}
    }
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 2
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "max-jobs"
    ] = 2
    env = await open_gateway(tmp_path, raw=raw)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        first = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "part-cap-1",
            },
        )
        assert first.status == 200, await first.text()
        assert len(env.transport.submits) == 1
        denied = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "part-cap-2",
            },
        )
        assert denied.status == 409, await denied.text()
        assert (await denied.json())["code"] == "partition_quota_exceeded"
        assert len(env.transport.submits) == 1
    finally:
        await client.close()
        await env.gw.stop()


class _DummyProcess:
    def __init__(self):
        self.stdout = self
        self.stdin = self
        self.channel = self
        self.exit_status = None
        self.terminated = 0
        self._event = asyncio.Event()

    async def read(self, size=-1):
        await self._event.wait()
        return b""

    def write(self, data):
        return None

    def change_terminal_size(self, columns, rows):
        return None

    def terminate(self):
        self.terminated += 1
        self._event.set()

    async def wait_closed(self):
        await self._event.wait()


async def test_open_session_closed_and_file_requests_refused_after_revoke(
    tmp_path,
):
    raw = gateway_raw()
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        async def fake_create_session(conn, cwd, columns, rows):
            return _DummyProcess()

        async def fake_provider(name):
            return env.gw.config.targets[name], object()

        env.gw.backend.create_session = fake_create_session
        env.gw.sessions.provider = fake_provider
        session = await env.gw.sessions.create(
            "alpaka",
            env.gw.config.targets["rosi"],
            None,
            80,
            24,
        )
        assert not session.closed
        session_id = session.id

        revoked = copy.deepcopy(raw)
        revoked["clients"]["alpaka"]["access"]["rosi"].pop("queues", None)
        await env.gw.apply_config(parse_config(revoked))
        assert session.closed is True
        assert env.gw.sessions.count_for_client("alpaka") == 0
        with pytest.raises(Exception):
            await env.gw.sessions.write(session_id, "alpaka", "echo hi\n")

        # New session/file/exec requests are refused with hidden 404s.
        for method, path, payload in (
            ("POST", "/v1/sessions", {"target": "rosi"}),
            ("POST", "/v1/exec", {"target": "rosi", "command": "true"}),
            ("GET", "/v1/files/list?target=rosi&path=/", None),
        ):
            if method == "GET":
                resp = await client.get(path, headers=auth("tok-alpaka"))
            else:
                resp = await client.post(
                    path, headers=auth("tok-alpaka"), json=payload
                )
            assert resp.status == 404, (path, resp.status, await resp.text())
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.parametrize(
    "past_ttl",
    [False, True],
    ids=["immediate", "past_ttl"],
)
async def test_enrollment_deny_approved_uncollected_removes_client_and_token(
    tmp_path,
    past_ttl,
):
    raw = gateway_raw()
    raw["server"] = {"allow_enrollment": True}
    tokens = tmp_path / "tokens.toml"
    tokens.write_text("[tokens]\n", encoding="utf-8")
    raw["auth"] = {"token_file": str(tokens)}
    raw["clients"]["admin"] = {
        "token": "tok-admin",
        "admin": True,
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "q-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                    }
                },
            }
        },
    }
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    env = await open_gateway(
        tmp_path,
        cfg=cfg,
        admin=True,
        config_path=config_path,
        open_route=False,
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        created = await client.post(
            "/v1/enroll",
            json={"client_id": "denyci", "label": "Deny CI"},
        )
        assert created.status == 200, await created.text()
        enrollment = await created.json()
        request_id = enrollment["request_id"]
        secret = enrollment["poll_secret"]
        approved = await client.post(
            f"/v1/enroll-requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={
                "access": {
                    "rosi": {
                        "max-jobs": 1,
                        "queues": {
                            "q-v100": {
                                "environments": ["development"],
                                "max-jobs": 1,
                            }
                        },
                    }
                }
            },
        )
        assert approved.status == 200, await approved.text()
        pending = env.gw.enrollments.get_by_id(request_id)
        token = pending.token
        assert token
        assert "denyci" in config_path.read_text(encoding="utf-8")
        assert "denyci" in tokens.read_text(encoding="utf-8")
        accepted = await client.get(
            "/v1/targets/rosi", headers=auth(token)
        )
        assert accepted.status == 200, await accepted.text()
        if past_ttl:
            # Simulate the request aging past enroll_ttl while uncollected;
            # approval must keep it APPROVED and revocable by deny.
            pending.expires_at = 0.0

        denied = await client.post(
            f"/v1/enroll-requests/{request_id}/deny",
            headers=auth("tok-admin"),
        )
        assert denied.status == 200, await denied.text()
        assert (await denied.json())["status"] == "denied"

        assert "denyci" not in config_path.read_text(encoding="utf-8")
        assert "denyci" not in tokens.read_text(encoding="utf-8")
        reloaded = load_config(config_path)
        assert "denyci" not in reloaded.clients
        from compute_mcp.config import load_tokens

        assert "denyci" not in load_tokens(tokens)
        rejected = await client.get(
            "/v1/targets/rosi", headers=auth(token)
        )
        assert rejected.status == 401
        polled = await client.get(
            f"/v1/enroll/{request_id}",
            headers={"X-Enroll-Secret": secret},
        )
        assert (await polled.json())["status"] == "denied"
        # Cleanup removed the client id, so the same client can enroll again.
        again = await client.post(
            "/v1/enroll",
            json={"client_id": "denyci", "label": "Deny CI"},
        )
        assert again.status == 200, await again.text()
        assert (await again.json())["status"] == "pending"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.parametrize(
    "layout",
    ["explicit-empty-clients-header", "dotted-key-token-file"],
)
async def test_enrollment_deny_rolls_back_supported_toml_layouts(
    tmp_path, layout
):
    from compute_mcp.config import load_tokens

    raw = gateway_raw()
    raw["server"] = {"allow_enrollment": True}
    tokens = tmp_path / "tokens.toml"
    raw["auth"] = {"token_file": str(tokens)}
    raw["clients"]["admin"] = {
        "token": "tok-admin",
        "admin": True,
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "q-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                    }
                },
            }
        },
    }
    config_path = tmp_path / "config.toml"
    if layout == "explicit-empty-clients-header":
        tokens.write_text("[tokens]\n", encoding="utf-8")
        (tmp_path / "clients.toml").write_text(
            _render_generic_toml({"clients": raw["clients"]}),
            encoding="utf-8",
        )
        entry_body = {key: value for key, value in raw.items() if key != "clients"}
        config_path.write_text(
            "config-version = 2\n"
            'include = ["clients.toml"]\n'
            + _render_generic_toml(entry_body).replace(
                "config-version = 2\n", "", 1
            )
            + "[clients]\n",
            encoding="utf-8",
        )
    else:
        tokens.write_text(
            'tokens.denyci = "sha256:' + "0" * 64 + '"\n',
            encoding="utf-8",
        )
        config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    gw = Gateway(cfg)
    pending, _ = gw.enrollments.create("denyci", ("rosi",), None, None)
    access = {
        "rosi": {
            "max-jobs": 1,
            "queues": {
                "q-v100": {
                    "environments": ["development"],
                    "max-jobs": 1,
                }
            },
        }
    }
    approved = await gw.approve_enrollment(pending.request_id, access=access)
    assert approved.status == "approved"
    assert approved.token
    assert "denyci" in config_path.read_text(encoding="utf-8")
    assert "denyci" in tokens.read_text(encoding="utf-8")
    assert gw.auth.known_client(approved.token) is not None

    denied = await gw.deny_enrollment(pending.request_id)
    assert denied.status == "denied"
    assert "denyci" not in config_path.read_text(encoding="utf-8")
    assert "denyci" not in tokens.read_text(encoding="utf-8")
    reloaded = load_config(config_path)
    assert "denyci" not in reloaded.clients
    assert "denyci" not in load_tokens(tokens)
    assert gw.auth.known_client(approved.token) is None


async def test_http_installer_apply_requires_expected_revision_and_unresolved_artifact(
    tmp_path,
):
    env = await open_gateway(
        tmp_path, raw=gateway_raw(), admin=True, open_route=False
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        missing = await client.post(
            "/v1/targets/rosi/drafts/draft-missing/installer-apply",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert missing.status == 400, await missing.text()
        assert (await missing.json())["code"] == "expected_revision_required"

        class _FakeDraft:
            def export_artifacts(
                self, draft_id, *, revision=None, source_target=None, snapshot=None
            ):
                rev = SimpleNamespace(
                    name="rosi",
                    source_target="rosi",
                    policy_revision="sha256:" + "a" * 64,
                )
                artifacts = SimpleNamespace(
                    unresolved=("client_proposed_association",),
                    toml_fragment="[targets.rosi]\n",
                )
                return rev, artifacts

        env.gw.inspection_service = object()
        env.gw.draft_service = _FakeDraft()
        blocked = await client.post(
            "/v1/targets/rosi/drafts/draft-x/installer-preview",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert blocked.status == 409, await blocked.text()
        assert (await blocked.json())["code"] == "unresolved_artifact"
    finally:
        await client.close()
        await env.gw.stop()


async def test_structured_errors_on_new_routes(tmp_path):
    env = await open_gateway(tmp_path, raw=gateway_raw(), admin=True)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        unauthenticated = await client.post(
            "/v1/targets/rosi/slurm",
            json={"operation": "partitions", "environment": "development"},
        )
        assert unauthenticated.status == 401
        body = await unauthenticated.json()
        assert body["code"] == "unauthorized"
        assert body["message"]
        assert unauthenticated.headers.get("X-Correlation-ID")

        missing_job = "/v1/jobs/job-" + "0" * 32
        first = await client.post(
            f"{missing_job}/diagnose",
            headers=auth("tok-admin"),
            json={},
        )
        second = await client.post(
            f"{missing_job}/diagnose",
            headers=auth("tok-admin"),
            json={},
        )
        assert first.status == second.status == 404
        first_body = await first.json()
        second_body = await second.json()
        assert first_body == second_body
        assert first_body["code"] == "not_found"
        assert first_body["message"] == "job not found"

        unauth_logs = await client.get(f"{missing_job}/logs")
        assert unauth_logs.status == 401
        unauth_logs_body = await unauth_logs.json()
        assert unauth_logs_body["code"] == "unauthorized"
        assert unauth_logs_body["message"]
        assert unauth_logs.headers.get("X-Correlation-ID")

        unknown_logs = await client.get(
            f"{missing_job}/logs", headers=auth("tok-admin")
        )
        assert unknown_logs.status == 404
        unknown_logs_body = await unknown_logs.json()
        assert unknown_logs_body["code"] == "not_found"
        assert unknown_logs_body["message"] == "job not found"

        submitted = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "ui4-wait-job",
            },
        )
        assert submitted.status == 200, await submitted.text()
        job_id = (await submitted.json())["job_id"]
        foreign_logs = await client.get(
            f"/v1/jobs/{job_id}/logs", headers=auth("tok-restricted")
        )
        assert foreign_logs.status == 404
        foreign_logs_body = await foreign_logs.json()
        assert foreign_logs_body == unknown_logs_body
        bad_wait = await client.get(
            f"/v1/jobs/{job_id}?wait=true&timeout=inf",
            headers=auth("tok-alpaka"),
        )
        assert bad_wait.status == 400
        assert (await bad_wait.json())["code"] == "invalid_request"
        conflict = await client.post(
            f"/v1/jobs/{job_id}/detach", headers=auth("tok-alpaka")
        )
        assert conflict.status == 409, await conflict.text()
        conflict_body = await conflict.json()
        assert conflict_body["code"] == "conflict"
        assert "not ready" in conflict_body["message"]
    finally:
        await client.close()
        await env.gw.stop()


async def test_json_overflow_number_rejected_as_400(tmp_path):
    env = await open_gateway(tmp_path, raw=gateway_raw())
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers={
                **auth("tok-alpaka"),
                "Content-Type": "application/json",
            },
            data='{"queue":"q-v100","walltime":1e400}',
        )
        assert resp.status == 400, await resp.text()
        assert (await resp.json())["code"] == "invalid_request"
    finally:
        await client.close()
        await env.gw.stop()


async def test_audit_route_duration_resources_and_state_changes(
    tmp_path, caplog
):
    raw = gateway_raw()
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    env = await open_gateway(
        tmp_path,
        cfg=cfg,
        config_path=config_path,
        admin=True,
        transport=FakeTransport(),
    )
    client = await http_client(env.gw, env.gw.create_app())
    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    caplog.clear()

    def audit_for(cid):
        for rec in caplog.records:
            message = rec.getMessage()
            if not message.startswith("slurm_audit "):
                continue
            payload = json.loads(message.split(" ", 1)[1])
            if payload.get("correlation_id") == cid:
                return payload
        raise AssertionError(cid)

    try:
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers={**auth("tok-alpaka"), "X-Correlation-ID": "c-audit-preview"},
            json={"queue": "q-v100", "environment": "development"},
        )
        assert preview.status == 200, await preview.text()
        body = await preview.json()
        audit = audit_for("c-audit-preview")
        assert audit["operation"] == "preview"
        assert audit["principal"] == "alpaka"
        assert audit["resources"] == body["resources"]
        assert isinstance(audit.get("duration_ms"), int)
        assert audit["duration_ms"] >= 0

        reloaded = await client.post(
            "/v1/reload",
            headers={**auth("tok-admin"), "X-Correlation-ID": "c-audit-reload"},
        )
        assert reloaded.status == 200, await reloaded.text()
        audit = audit_for("c-audit-reload")
        assert audit["operation"] == "reload"
        assert audit["principal"] == "admin"

        sessions = await client.get(
            "/v1/sessions",
            headers={**auth("tok-alpaka"), "X-Correlation-ID": "c-audit-sessions"},
        )
        assert sessions.status == 200, await sessions.text()
        assert audit_for("c-audit-sessions")["operation"] == "sessions"

        files = await client.get(
            "/v1/files/list",
            headers={**auth("tok-alpaka"), "X-Correlation-ID": "c-audit-files"},
            params={"target": "rosi", "path": "/"},
        )
        assert files.status in (404, 409, 502, 503)
        assert audit_for("c-audit-files")["operation"] == "files"

        exec_resp = await client.post(
            "/v1/exec",
            headers={**auth("tok-alpaka"), "X-Correlation-ID": "c-audit-exec"},
            json={"target": "rosi", "command": "true"},
        )
        assert exec_resp.status in (404, 409, 502, 503)
        assert audit_for("c-audit-exec")["operation"] == "exec"

        submitted = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "audit-cancel",
            },
        )
        assert submitted.status == 200, await submitted.text()
        job_id = (await submitted.json())["job_id"]
        cancelled = await client.post(
            f"/v1/jobs/{job_id}/cancel",
            headers={
                **auth("tok-alpaka"),
                "X-Correlation-ID": "c-audit-cancel",
            },
        )
        assert cancelled.status == 200, await cancelled.text()
        cancel_audit = audit_for("c-audit-cancel")
        assert cancel_audit["operation"] == "cancel"
        assert cancel_audit["job_id"] == job_id
        assert cancel_audit["target"] == "rosi"
        assert isinstance(cancel_audit.get("duration_ms"), int)

        detached = await client.post(
            f"/v1/jobs/{job_id}/detach",
            headers={
                **auth("tok-alpaka"),
                "X-Correlation-ID": "c-audit-detach",
            },
        )
        assert detached.status in (200, 409)
        detach_audit = audit_for("c-audit-detach")
        assert detach_audit["operation"] == "detach"
        assert isinstance(detach_audit.get("duration_ms"), int)
    finally:
        await client.close()
        await env.gw.stop()


async def test_shared_route_rejects_queue_and_walltime_fields(tmp_path):
    raw = shared_raw()
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        for payload in (
            {"queue": "q-v100"},
            {"walltime": "01:00:00"},
        ):
            resp = await client.post(
                "/v1/targets/rosi/shared",
                headers=auth("tok-alpaka"),
                json=payload,
            )
            assert resp.status == 400, (payload, await resp.text())
            assert (await resp.json())["code"] == "invalid_request"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()

class _QueueAwareTransport(FakeTransport):
    async def inspect(self, target, request, *, timeout=None):
        filters = getattr(request, "filters", None)
        if filters is not None and getattr(filters, "partition", None) == "q-v100":
            request = dataclasses.replace(
                request,
                filters=dataclasses.replace(filters, partition="gpu-v100-int"),
            )
        return await super().inspect(target, request, timeout=timeout)


async def test_http_client_proposed_association_requires_admin_confirmation(
    tmp_path,
):
    raw = raw_without_hooks()
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    env = await open_gateway(
        tmp_path,
        cfg=cfg,
        transport=_QueueAwareTransport(),
        admin=True,
        config_path=config_path,
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        # A non-admin cannot self-confirm a proposed association on create.
        denied = await client.post(
            "/v1/targets/rosi/drafts",
            headers=auth("tok-alpaka"),
            json={
                "partition": "gpu-v100-int",
                "name": "client-assoc-denied",
                "association": {"account": "project123", "qos": "normal"},
                "association_confirmed": True,
            },
        )
        assert denied.status == 403, await denied.text()
        assert (await denied.json())["code"] == "operation_denied"

        created = await client.post(
            "/v1/targets/rosi/drafts",
            headers=auth("tok-alpaka"),
            json={
                "partition": "gpu-v100-int",
                "name": "client-assoc",
                "association": {"account": "project123", "qos": "normal"},
            },
        )
        assert created.status == 200, await created.text()
        draft = await created.json()
        draft_id = draft["draft_id"]
        assert draft["status"] == "incomplete"
        assert "association_operator_confirmation_required" in draft["unresolved"]
        assert draft["artifacts"]["installer"] is None
        assert "association_source=client-proposed" in draft["artifacts"]["report"]

        # Export and installer stay blocked until an operator confirms.
        export_blocked = await client.post(
            f"/v1/targets/rosi/drafts/{draft_id}/export",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert export_blocked.status == 409, await export_blocked.text()
        assert (await export_blocked.json())["code"] == "unresolved_artifact"
        preview_blocked = await client.post(
            f"/v1/targets/rosi/drafts/{draft_id}/installer-preview",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert preview_blocked.status == 409, await preview_blocked.text()
        assert (await preview_blocked.json())["code"] == "unresolved_artifact"
        non_admin_confirm = await client.post(
            f"/v1/targets/rosi/drafts/{draft_id}/confirm",
            headers=auth("tok-alpaka"),
            json={"revision": 1},
        )
        assert non_admin_confirm.status == 403, await non_admin_confirm.text()

        confirmed = await client.post(
            f"/v1/targets/rosi/drafts/{draft_id}/confirm",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert confirmed.status == 200, await confirmed.text()
        confirmed_body = await confirmed.json()
        assert (
            "association_operator_confirmation_required"
            not in confirmed_body["unresolved"]
        )
        assert (
            "association_source=client-proposed-operator-confirmed"
            in confirmed_body["artifacts"]["report"]
        )

        exported = await client.post(
            f"/v1/targets/rosi/drafts/{draft_id}/export",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert exported.status == 200, await exported.text()
        exported_body = await exported.json()
        assert exported_body["installer"] is not None
        assert (
            "association_operator_confirmation_required"
            not in exported_body["unresolved"]
        )
        assert (
            "association_source=client-proposed-operator-confirmed"
            in exported_body["report"]
        )
        preview = await client.post(
            f"/v1/targets/rosi/drafts/{draft_id}/installer-preview",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert preview.status == 200, await preview.text()
        assert (await preview.json())["status"] == "ready"
    finally:
        await client.close()
        await env.gw.stop()


async def test_http_draft_create_admin_confirmed_association_field(tmp_path):
    raw = raw_without_hooks()
    raw["clients"]["admin"] = {
        "token": "tok-admin",
        "admin": True,
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "q-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                        "test": True,
                    }
                },
            }
        },
    }
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    cfg = load_config(config_path)
    env = await open_gateway(
        tmp_path,
        cfg=cfg,
        transport=_QueueAwareTransport(),
        config_path=config_path,
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        created = await client.post(
            "/v1/targets/rosi/drafts",
            headers=auth("tok-admin"),
            json={
                "partition": "gpu-v100-int",
                "name": "admin-assoc",
                "association": {"account": "project123", "qos": "normal"},
                "association_confirmed": True,
            },
        )
        assert created.status == 200, await created.text()
        draft = await created.json()
        assert (
            "association_operator_confirmation_required"
            not in draft["unresolved"]
        )
        exported = await client.post(
            f"/v1/targets/rosi/drafts/{draft['draft_id']}/export",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert exported.status == 200, await exported.text()
        assert (await exported.json())["installer"] is not None
    finally:
        await client.close()
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Regressions: revocation window, shared-lock cancel, SUBMIT payload,
# helper cluster-mismatch responses
# ---------------------------------------------------------------------------


class _BlockingCloseProcess(_DummyProcess):
    def __init__(self, entered: asyncio.Event, release: asyncio.Event):
        super().__init__()
        self._wait_entered = entered
        self._wait_release = release

    async def wait_closed(self):
        self._wait_entered.set()
        await self._wait_release.wait()


async def test_concurrent_revocation_blocks_other_client_during_close_wait(
    tmp_path,
):
    raw = gateway_raw()
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    client = await http_client(env.gw, env.gw.create_app())
    entered = asyncio.Event()
    release = asyncio.Event()
    try:
        processes = []

        async def fake_create_session(conn, cwd, columns, rows):
            if not processes:
                process = _BlockingCloseProcess(entered, release)
            else:
                process = _DummyProcess()
            processes.append(process)
            return process

        async def fake_provider(name):
            return env.gw.config.targets[name], object()

        env.gw.backend.create_session = fake_create_session
        env.gw.sessions.provider = fake_provider
        target = env.gw.config.targets["rosi"]
        session_a = await env.gw.sessions.create(
            "alpaka", target, None, 80, 24
        )
        session_b = await env.gw.sessions.create(
            "restricted", target, None, 80, 24
        )
        assert isinstance(processes[0], _BlockingCloseProcess)

        revoked = copy.deepcopy(raw)
        for client_id in ("alpaka", "restricted"):
            revoked["clients"][client_id]["access"]["rosi"].pop(
                "queues", None
            )
        apply_task = asyncio.create_task(
            env.gw.apply_config(parse_config(revoked))
        )
        await asyncio.wait_for(entered.wait(), timeout=5)
        # Both revoked sessions were detached synchronously before the first
        # close began waiting on remote I/O; the still-valid restricted token
        # cannot read/write its PTY while alpaka's close awaits.
        assert session_b.id not in env.gw.sessions._sessions
        for path, payload in (
            (
                f"/v1/sessions/{session_b.id}/write",
                {"data": "echo leaked\n"},
            ),
            (f"/v1/sessions/{session_b.id}/read", {"max_bytes": 0}),
            (
                f"/v1/sessions/{session_b.id}/resize",
                {"columns": 80, "rows": 24},
            ),
        ):
            resp = await client.post(
                path, headers=auth("tok-restricted"), json=payload
            )
            assert resp.status == 404, (path, resp.status, await resp.text())
        getter = await client.get(
            f"/v1/sessions/{session_b.id}",
            headers=auth("tok-restricted"),
        )
        assert getter.status == 404
        release.set()
        await asyncio.wait_for(apply_task, timeout=5)
        assert session_a.closed is True
        assert session_b.closed is True
        assert session_a.id not in env.gw.sessions._sessions
        assert session_b.id not in env.gw.sessions._sessions
        assert env.gw.sessions.count_for_client("alpaka") == 0
        assert env.gw.sessions.count_for_client("restricted") == 0
    finally:
        release.set()
        await client.close()
        await env.gw.stop()


async def test_cancelled_shared_lock_acquisition_releases_late_lock(
    tmp_path, monkeypatch
):
    raw = shared_raw()
    env = await open_gateway(tmp_path, raw=raw, admin=True)
    try:
        client_obj = env.gw.auth.authenticate_bearer("Bearer tok-alpaka")
        manager = env.gw._ensure_jobs()
        store = manager.store
        real_shared_lock = store.shared_lock
        started = threading.Event()
        allow = threading.Event()
        acquired = threading.Event()
        seen_auto_renew = []

        def delayed_shared_lock(target, owner, **kwargs):
            seen_auto_renew.append(kwargs.get("auto_renew"))
            started.set()
            assert allow.wait(timeout=5.0)
            lock = real_shared_lock(target, owner, **kwargs)
            acquired.set()
            return lock

        monkeypatch.setattr(store, "shared_lock", delayed_shared_lock)
        task = asyncio.create_task(
            env.gw._target_shared_managed(
                "rosi",
                client_obj,
                overrides=None,
                parameters=None,
                root_mode=None,
                clean_home=None,
                queue=None,
            )
        )
        while not started.is_set():
            await asyncio.sleep(0.005)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # Let the acquisition thread complete after the waiter was cancelled;
        # the late lock must be released, not left renewed forever.
        allow.set()
        while not acquired.is_set():
            await asyncio.sleep(0.005)
        for _ in range(300):
            if not store.shared_lock_path("rosi").exists():
                break
            await asyncio.sleep(0.01)
        assert not store.shared_lock_path("rosi").exists()
        assert seen_auto_renew == [False]
        lock = real_shared_lock(
            "rosi", "other-client", timeout=1.0, auto_renew=False
        )
        lock.release()
    finally:
        allow.set()
        await env.gw.stop()


async def test_scheduler_cluster_mismatch_cancel_unavailable_keeps_charged(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()
    original_submit = transport.submit_plan

    async def mismatched_submit(target, plan, **kwargs):
        outcome = await original_submit(target, plan, **kwargs)
        outcome.records[0]["cluster"] = "othercluster"
        return outcome

    async def unavailable_cancel(target, **kwargs):
        transport.cancel_calls.append(kwargs)
        return SimpleNamespace(
            status="unavailable", code="scancel_unavailable", records=()
        )

    transport.submit_plan = mismatched_submit
    transport.cancel_job = unavailable_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "mismatch-cancel-unavailable",
            },
        )
        assert resp.status == 503, await resp.text()
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.slurm_job_id == "55555"
        assert record.cluster == "othercluster"
        assert record.uncertainty_code == "cluster_mismatch"
        assert record.state != jobcore.TERMINAL
        assert len(transport.cancel_calls) == 1
        assert transport.cancel_calls[0]["cluster"] == "othercluster"
        # Safe reconciliation keeps the accepted binding and charge.
        report = await env.gw._ensure_jobs().reconcile_job(record.job_id)
        assert report.total == 1
        still = env.gw.job_store.load_record(record.job_id)
        assert still.charged is True
        assert still.slurm_job_id == "55555"
        assert still.state != jobcore.TERMINAL
    finally:
        await client.close()
        await env.gw.stop()


async def test_helper_inconclusive_cluster_mismatch_retains_charged_binding(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()

    async def inconclusive_submit(target, plan, **kwargs):
        return SimpleNamespace(
            status="inconclusive",
            code="cluster_mismatch",
            records=[
                {"scheduler_id": "77777", "cluster": "othercluster"}
            ],
        )

    async def unavailable_cancel(target, **kwargs):
        transport.cancel_calls.append(kwargs)
        return SimpleNamespace(
            status="unavailable", code="scancel_unavailable", records=()
        )

    transport.submit_plan = inconclusive_submit
    transport.cancel_job = unavailable_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "helper-inconclusive-mismatch",
            },
        )
        assert resp.status == 503, await resp.text()
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.slurm_job_id == "77777"
        assert record.cluster == "othercluster"
        assert record.uncertainty_code == "cluster_mismatch"
        assert transport.cancel_calls
        assert transport.cancel_calls[0]["cluster"] == "othercluster"
        await env.gw._ensure_jobs().reconcile_job(record.job_id)
        still = env.gw.job_store.load_record(record.job_id)
        assert still.charged is True
        assert still.slurm_job_id == "77777"
        assert still.state != jobcore.TERMINAL
    finally:
        await client.close()
        await env.gw.stop()


async def test_helper_inconclusive_cluster_mismatch_proven_cancel_rejects(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()

    async def inconclusive_submit(target, plan, **kwargs):
        return SimpleNamespace(
            status="inconclusive",
            code="cluster_mismatch",
            records=[
                {
                    "scheduler_id": "77778",
                    "cluster": "othercluster",
                    "cancel_requested": True,
                    "cancel_status": "ok",
                    "cancel_code": "cancel_requested",
                    "cancel_unproven": False,
                }
            ],
        )

    async def unexpected_cancel(target, **kwargs):
        transport.cancel_calls.append(kwargs)
        raise AssertionError("helper-reported cancel must not be re-run")

    transport.submit_plan = inconclusive_submit
    transport.cancel_job = unexpected_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "helper-proven-cancel",
            },
        )
        assert resp.status == 409, await resp.text()
        assert (await resp.json())["code"] == "cluster_mismatch"
        assert transport.cancel_calls == []
        records = env.gw.job_store.scan()
        assert all(record.charged is False for record in records)
        assert all(record.state == jobcore.TERMINAL for record in records)
    finally:
        await client.close()
        await env.gw.stop()


async def test_helper_inconclusive_cluster_mismatch_unproven_cancel_keeps_charged(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()

    async def inconclusive_submit(target, plan, **kwargs):
        # Exact shape returned by the real helper's safe scancel attempt:
        # scancel was accepted, but acceptance is not terminal proof.
        return SimpleNamespace(
            status="inconclusive",
            code="cluster_mismatch",
            records=[
                {
                    "scheduler_id": "77779",
                    "cluster": "othercluster",
                    "cancel_attempted": True,
                    "cancel_requested": True,
                    "cancel_status": "ok",
                    "cancel_code": "cancel_requested",
                    "cancel_unproven": True,
                    "charged": True,
                    "uncertain": True,
                }
            ],
        )

    async def unavailable_cancel(target, **kwargs):
        transport.cancel_calls.append(kwargs)
        return SimpleNamespace(
            status="unavailable", code="scancel_unavailable", records=()
        )

    transport.submit_plan = inconclusive_submit
    transport.cancel_job = unavailable_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "helper-unproven-cancel",
            },
        )
        assert resp.status == 503, await resp.text()
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.slurm_job_id == "77779"
        assert record.cluster == "othercluster"
        assert record.uncertainty_code == "cluster_mismatch"
        assert record.state != jobcore.TERMINAL
        assert transport.cancel_calls
        assert transport.cancel_calls[0]["cluster"] == "othercluster"
    finally:
        await client.close()
        await env.gw.stop()


async def test_helper_inconclusive_cluster_mismatch_without_id_marks_uncertain(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()

    async def inconclusive_submit(target, plan, **kwargs):
        return SimpleNamespace(
            status="inconclusive", code="cluster_mismatch", records=()
        )

    transport.submit_plan = inconclusive_submit
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "helper-mismatch-no-id",
            },
        )
        assert resp.status == 503, await resp.text()
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.slurm_job_id is None
        assert record.uncertainty_code == "cluster_mismatch"
        assert record.state == jobcore.SUBMISSION_UNKNOWN
    finally:
        await client.close()
        await env.gw.stop()


async def test_gateway_lifecycle_submit_payload_carries_partition_constraints(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    queue = raw["targets"]["rosi"]["queues"]["q-v100"]
    queue.pop("account", None)
    queue.pop("qos", None)
    queue["use-site-account"] = True
    queue["use-site-qos"] = True

    class _LifecycleOnlyTransport(FakeTransport):
        submit_plan = None

        def __init__(self):
            super().__init__()
            self.lifecycle_requests = []

        async def lifecycle(self, target, request, *, timeout=None):
            self.lifecycle_requests.append(request)
            if request.op == "SUBMIT":
                return SimpleNamespace(
                    status="ok",
                    code="submitted",
                    records=[
                        {"scheduler_id": "61001", "cluster": "testcluster"}
                    ],
                )
            if request.op == "OBSERVE":
                return SimpleNamespace(
                    status="ok",
                    code="ok",
                    records=[
                        {
                            "scheduler_id": request.scheduler_id,
                            "cluster": "testcluster",
                            "state": "PENDING",
                        }
                    ],
                )
            if request.op == "CANCEL":
                return SimpleNamespace(
                    status="ok",
                    code="cancel_requested",
                    records=[
                        {
                            "scheduler_id": request.scheduler_id,
                            "cancel_requested": True,
                        }
                    ],
                )
            return SimpleNamespace(status="ok", code="ok", records=())

    transport = _LifecycleOnlyTransport()
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "lifecycle-payload",
            },
        )
        assert resp.status == 200, await resp.text()
        submits = [
            request
            for request in transport.lifecycle_requests
            if request.op == "SUBMIT"
        ]
        assert len(submits) == 1
        request = submits[0]
        assert request.partition == "gpu-v100-int"
        assert request.cluster == "testcluster"
        constraints = request.constraints
        assert isinstance(constraints, dict)
        assert constraints["partition"] == "gpu-v100-int"
        assert constraints["use_site_account"] is True
        assert constraints["use_site_qos"] is True
        assert constraints["account"] is None
        assert constraints["qos"] is None
        assert constraints["nodes"] == 1
        assert constraints["gpus_per_node"] == 1
        assert constraints["cpus_per_node"] == 12
        assert constraints["mem_mib_per_node"] == 75000
        assert constraints["time_minutes"] == 120
    finally:
        await client.close()
        await env.gw.stop()


def test_managed_submit_constraints_keeps_node_shape_for_partial_multi_node():
    plan = SimpleNamespace(
        association=SimpleNamespace(
            account="proj",
            qos="normal",
            use_site_account=False,
            use_site_qos=False,
        ),
        partition="gpu-v100-int",
        walltime_minutes=120,
        resources=SimpleNamespace(nodes=2, gpus=2),
        node_shape=SimpleNamespace(gpus=4, cpus=48, memory_mib=300000),
    )
    constraints = Gateway._managed_submit_constraints(plan)
    assert constraints is not None
    assert (
        constraints["nodes"],
        constraints["gpus_per_node"],
        constraints["cpus_per_node"],
        constraints["mem_mib_per_node"],
    ) == (2, 1, 48, 300000)
    assert Gateway._managed_submit_constraints(SimpleNamespace()) is None


def test_managed_submit_constraints_rejects_malformed_plan_fields():
    def _plan(partial: bool = False):
        resources = SimpleNamespace(nodes=2)
        if not partial:
            resources.gpus = 2
            resources.cpus = 24
            resources.memory_mib = 150000
        return SimpleNamespace(
            association=SimpleNamespace(
                account="proj",
                qos="normal",
                use_site_account=False,
                use_site_qos=False,
            ),
            partition="gpu-v100-int",
            walltime_minutes=120,
            resources=resources,
            node_shape=SimpleNamespace(gpus=1, cpus=12, memory_mib=75000),
        )

    plans = []
    for bad in (True, 10.0, "10", None):
        plan = _plan()
        plan.walltime_minutes = bad
        plans.append(plan)
        plan = _plan()
        plan.resources.nodes = bad
        plans.append(plan)
        if bad is not None:
            # A missing total resource intentionally falls back to node_shape.
            for attr in ("gpus", "cpus", "memory_mib"):
                plan = _plan()
                setattr(plan.resources, attr, bad)
                plans.append(plan)
        for attr in ("gpus", "cpus", "memory_mib"):
            plan = _plan(partial=True)
            setattr(plan.node_shape, attr, bad)
            plans.append(plan)
    missing_nodes = _plan()
    del missing_nodes.resources.nodes
    plans.append(missing_nodes)
    missing_walltime = _plan()
    del missing_walltime.walltime_minutes
    plans.append(missing_walltime)

    for plan in plans:
        assert Gateway._managed_submit_constraints(plan) is None


# ---------------------------------------------------------------------------
# managed locked-preset alias admission fail-closed regressions
# ---------------------------------------------------------------------------

_PRESET_DEFINITIONS = {
    "rosi-short": {
        "target": "rosi",
        "queue": "q-v100",
        "environment": "development",
        "slurm": {"sbatch": {"time": "00:30:00"}},
        "allocation": {"nodes": 1, "gpus-per-node": 1},
    },
    "rosi-open-short": {
        "target": "rosi",
        "slurm": {"sbatch": {"time": "00:15:00"}},
        "allocation": {"nodes": 1, "gpus-per-node": 1},
    },
}


async def _open_locked_alias_gateway(tmp_path):
    from compute_mcp import presets

    env = await open_gateway(tmp_path)
    snapshot = env.gw._policy_snapshot()
    definitions = presets.parse_preset_definitions_v2(
        copy.deepcopy(_PRESET_DEFINITIONS),
        real_target_names=frozenset(snapshot.config.targets),
    )
    grants = {
        ("restricted", alias): presets.PresetGrant(
            "restricted",
            alias,
            1,
            f"clients.restricted.presets.{alias}",
        )
        for alias in ("rosi-short", "rosi-open-short")
    }
    policy = presets.resolve_preset_policy(snapshot, definitions, grants)
    object.__setattr__(snapshot, "presets", policy)
    env.gw.policy_snapshot = snapshot
    return env, policy


async def test_managed_alias_selector_unknown_or_mismatched_rejected(tmp_path):
    env, policy = await _open_locked_alias_gateway(tmp_path)
    try:
        snapshot = env.gw._policy_snapshot()
        restricted = env.gw.auth.authenticate_bearer("Bearer tok-restricted")
        valid = env.gw._resolve_alias_selector(
            snapshot,
            restricted,
            "rosi-short",
            kind="private",
            mode="submit",
            operation="submit",
        )
        assert valid.preset_alias == "rosi-short"
        assert valid.binding is not None and valid.resolved_preset is not None

        # A resolution that claims an alias but lacks the frozen locked preset
        # must never fall through to a physical-target plan.
        unbounded = SimpleNamespace(
            selector="rosi-short",
            physical_target="rosi",
            preset_alias="rosi-short",
            resolved_preset=None,
            binding=None,
            grant=valid.grant,
            fixed_pair=True,
        )
        with pytest.raises(PolicyError) as missing:
            env.gw._resolve_plan_for_selector(
                snapshot,
                PlanInput(
                    principal="restricted",
                    target="rosi-short",
                    kind="private",
                    request_id="alias-missing-binding",
                ),
                "submit",
                unbounded,
            )
        assert missing.value.code in ("not_found", "plan_invalid")

        # Resolution for alias A cannot admit raw target or alias B.
        with pytest.raises(PolicyError) as raw_fallback:
            env.gw._resolve_plan_for_selector(
                snapshot,
                PlanInput(
                    principal="restricted",
                    target="rosi",
                    kind="private",
                    request_id="alias-raw-fallback",
                ),
                "submit",
                valid,
            )
        assert raw_fallback.value.code == "not_found"
        open_preset = policy.definitions["rosi-open-short"]
        from compute_mcp import presets

        mismatched = SimpleNamespace(
            selector="rosi-open-short",
            physical_target="rosi",
            preset_alias="rosi-open-short",
            resolved_preset=open_preset,
            binding=presets.make_preset_binding(open_preset),
            grant=None,
            fixed_pair=False,
        )
        with pytest.raises(PolicyError) as alias_mismatch:
            env.gw._resolve_plan_for_selector(
                snapshot,
                PlanInput(
                    principal="restricted",
                    target="rosi-short",
                    kind="private",
                    request_id="alias-mismatch",
                ),
                "submit",
                mismatched,
            )
        assert alias_mismatch.value.code == "not_found"

        # Unknown preset resolution also fails closed instead of treating the
        # selector as a raw target.
        unknown = SimpleNamespace(
            selector="missing-alias",
            physical_target="rosi",
            preset_alias="missing-alias",
            resolved_preset=None,
            binding=None,
            grant=None,
            fixed_pair=False,
        )
        with pytest.raises(PolicyError) as unknown_error:
            env.gw._resolve_plan_for_selector(
                snapshot,
                PlanInput(
                    principal="restricted",
                    target="missing-alias",
                    kind="private",
                    request_id="alias-unknown",
                ),
                "submit",
                unknown,
            )
        assert unknown_error.value.code == "not_found"

        # Plan input construction also rejects a selector/resolution mismatch.
        with pytest.raises(PolicyError) as input_mismatch:
            env.gw._managed_plan_input(
                "rosi",
                restricted,
                kind="private",
                request_id="alias-input-mismatch",
                snapshot=snapshot,
                resolution=valid,
            )
        assert input_mismatch.value.code == "not_found"

        # HTTP unknown alias stays a non-enumerating 404 and never dispatches.
        client = await http_client(env.gw, env.gw.create_app())
        try:
            resp = await client.post(
                "/v1/targets/missing-alias/sbatch",
                headers=auth("tok-restricted"),
                json={"request_id": "alias-http-unknown"},
            )
            assert resp.status == 404
            assert (await resp.json())["code"] == "not_found"
        finally:
            await client.close()
        assert env.transport.submits == []
    finally:
        await env.gw.stop()


async def test_managed_locked_alias_admission_preserved(tmp_path):
    env, policy = await _open_locked_alias_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        # Conflicting locked value still rejects before dispatch.
        conflict = await client.post(
            "/v1/targets/rosi-short/sbatch",
            headers=auth("tok-restricted"),
            json={
                "request_id": "alias-conflict",
                "walltime": "00:10:00",
            },
        )
        assert conflict.status == 422
        assert (await conflict.json())["code"] == "preset_locked"
        assert env.transport.submits == []

        # Valid locked alias admission resolves to its physical deployment and
        # carries the frozen preset binding on the admitted record.
        submitted = await client.post(
            "/v1/targets/rosi-short/sbatch",
            headers=auth("tok-restricted"),
            json={"request_id": "alias-valid"},
        )
        assert submitted.status == 200, await submitted.text()
        job = await submitted.json()
        binding = policy.definitions["rosi-short"]
        from compute_mcp import presets

        expected_binding = presets.make_preset_binding(binding)
        assert job["target"] == "rosi"
        assert job["selector"] == "rosi-short"
        assert job["preset"] == "rosi-short"
        assert job["queue"] == "q-v100"
        assert job["environment"] == "development"
        assert job["walltime_minutes"] == 30
        assert len(env.transport.submits) == 1
        assert env.transport.submits[0][0].target == "rosi"
        record = env.gw.job_store.load_record(job["job_id"])
        assert record.schema_version == 4
        assert record.preset_alias == "rosi-short"
        assert record.selector == "rosi-short"
        assert record.requested_selectors["target"] == {
            "named": "rosi-short"
        }
        assert record.preset_binding_digest == expected_binding.binding_digest
        assert record.preset_lock_digest == expected_binding.lock_digest
    finally:
        await client.close()
        await env.gw.stop()


async def test_managed_submit_type_error_after_invocation_is_ambiguous_not_retried(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()
    calls = []

    async def post_submit_type_error(target, plan, **kwargs):
        calls.append(kwargs)
        raise TypeError("response decode failed after successful submission")

    transport.submit_plan = post_submit_type_error
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "type-error-no-retry",
            },
        )
        assert resp.status == 503, await resp.text()
        assert len(calls) == 1
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.state == jobcore.SUBMISSION_UNKNOWN
    finally:
        await client.close()
        await env.gw.stop()


async def test_managed_submit_legacy_signature_selected_before_invocation(
    tmp_path,
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()
    calls = []

    async def legacy_submit(target, plan, *, managed_job_id, request_id):
        calls.append((managed_job_id, request_id))
        return SimpleNamespace(
            status="ok",
            code="accepted",
            records=[
                {"scheduler_id": "88888", "cluster": "testcluster"}
            ],
        )

    transport.submit_plan = legacy_submit
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "legacy-submit-signature",
            },
        )
        assert resp.status == 200, await resp.text()
        assert len(calls) == 1
        record = env.gw.job_store.load_record((await resp.json())["job_id"])
        assert record.slurm_job_id == "88888"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.parametrize("proof_sid", [None, "99999"])
async def test_helper_inconclusive_cluster_mismatch_cancel_proof_bound_to_scheduler_id(
    tmp_path, proof_sid
):
    raw = gateway_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    transport = FakeTransport()

    async def inconclusive_submit(target, plan, **kwargs):
        proof = {
            "cancel_requested": True,
            "cancel_status": "ok",
            "cancel_code": "cancel_requested",
            "cancel_unproven": False,
        }
        if proof_sid is not None:
            proof["scheduler_id"] = proof_sid
        return SimpleNamespace(
            status="inconclusive",
            code="cluster_mismatch",
            records=[
                {"scheduler_id": "77780", "cluster": "othercluster"},
                proof,
            ],
        )

    async def unavailable_cancel(target, **kwargs):
        transport.cancel_calls.append(kwargs)
        return SimpleNamespace(
            status="unavailable", code="scancel_unavailable", records=()
        )

    transport.submit_plan = inconclusive_submit
    transport.cancel_job = unavailable_cancel
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": f"cancel-proof-unbound-{proof_sid}",
            },
        )
        assert resp.status == 503, await resp.text()
        assert len(transport.cancel_calls) == 1
        records = env.gw.job_store.scan()
        assert len(records) == 1
        record = env.gw.job_store.load_record(records[0].job_id)
        assert record.charged is True
        assert record.slurm_job_id == "77780"
        assert record.cluster == "othercluster"
        assert record.uncertainty_code == "cluster_mismatch"
    finally:
        await client.close()
        await env.gw.stop()


def _placement_gateway_raw():
    raw = gateway_raw()
    raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {
        "allowed-constraints": ["gpu", "v100"],
        "nodelist-nodes": ["gv001", "gv002"],
        "excludable-nodes": ["gv001", "gv003", "gv004"],
    }
    return raw


async def test_gateway_placement_preview_start_parity_replay_and_restart(tmp_path):
    from compute_mcp.control import _parse_overrides
    from compute_mcp.slurm_cli import build_plan_body

    raw = _placement_gateway_raw()
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    env = await open_gateway(
        tmp_path,
        cfg=load_config(config_path),
        transport=FakeTransport(),
        config_path=config_path,
    )
    client = await http_client(env.gw, env.gw.create_app())
    overrides = {
        "constraint": "gpu&v100",
        "exclude": "gv[003-004]",
    }
    try:
        base_preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert base_preview.status == 200, await base_preview.text()
        base_body = await base_preview.json()
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": overrides,
            },
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body["resources"] == base_body["resources"]
        assert preview_body["queue_limits"] == base_body["queue_limits"]
        assert "--constraint=gpu&v100" in preview_body["sbatch_args"]
        assert "--exclude=gv003,gv004" in preview_body["sbatch_args"]
        assert all(
            "constraint" not in arg
            and "exclude" not in arg
            and "nodelist" not in arg
            for arg in preview_body["srun_args"]
        )
        assert "--constraint=gpu&v100" in preview_body["rendered"]["sbatch_argv"]
        assert preview_body["plan_digest"] != base_body["plan_digest"]

        # CLI --set parsing and build_plan_body produce the same closed body
        # and render forwarding across preview/start.
        cli_overrides = _parse_overrides(
            ["constraint=gpu&v100", "exclude=gv[003-004]"]
        )
        cli_body = build_plan_body(
            overrides=cli_overrides,
            queue="q-v100",
            environment="development",
            request_id="placement-http-1",
            preserve_overrides=True,
        )
        assert cli_body is not None
        assert cli_body["set"] == overrides
        cli_preview_body = build_plan_body(
            overrides=cli_overrides,
            queue="q-v100",
            environment="development",
            preserve_overrides=True,
        )
        assert cli_preview_body is not None
        cli_preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json=cli_preview_body,
        )
        assert cli_preview.status == 200, await cli_preview.text()
        assert (await cli_preview.json())["plan_digest"] == preview_body["plan_digest"]

        started = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json=cli_body,
        )
        assert started.status == 200, await started.text()
        job = await started.json()
        assert len(env.transport.submits) == 1
        plan, settings, status, code = env.transport.submits[0]
        assert (status, code) == ("ok", "accepted")
        assert plan.plan_digest == preview_body["plan_digest"]
        assert "--constraint=gpu&v100" in plan.rendered.sbatch_argv
        assert "--exclude=gv003,gv004" in plan.rendered.sbatch_argv
        assert settings["COMPUTEMCP_SBATCH_ARGS"].split("\n") == list(
            preview_body["sbatch_args"]
        )
        assert "constraint" not in settings["COMPUTEMCP_SRUN_ARGS"]
        assert "exclude" not in settings["COMPUTEMCP_SRUN_ARGS"]
        assert settings["COMPUTEMCP_NODES"] == "1"
        preview_env = env.gw._sanitized_preview_env(env.cfg.targets["rosi"], plan)
        assert preview_body["provision_env"] == preview_env
        record = env.gw.job_store.load_record(job["job_id"])
        assert record.schema_version == 7
        assert record.placement_overrides == {
            "constraint": "gpu&v100",
            "exclude": "gv003,gv004",
        }
        assert [
            arg
            for arg in record.rendered_sbatch_argv
            if arg != "--parsable" and not arg.startswith("--job-name=")
        ] == [
            arg for arg in plan.rendered.sbatch_argv if arg != "--parsable"
        ]
        assert record.plan_digest == plan.plan_digest
        assert Gateway._managed_submit_constraints(plan)["constraint"] == "gpu&v100"
        assert Gateway._managed_submit_constraints(plan)["exclude"] == "gv003,gv004"

        # Same request_id and placement replays the durable record without a
        # second submit; changed placement conflicts.
        replay = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json=cli_body,
        )
        assert replay.status == 200, await replay.text()
        assert (await replay.json())["job_id"] == job["job_id"]
        assert len(env.transport.submits) == 1
        conflict = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                **cli_body,
                "set": {"constraint": "v100", "exclude": "gv003"},
            },
        )
        assert conflict.status == 409, await conflict.text()
        assert (await conflict.json())["code"] == "request_id_conflict"
        assert len(env.transport.submits) == 1
    finally:
        await client.close()
        await env.gw.stop()

    # Restart reconstructs the identical plan, argv, digests, constraints and
    # placement capability signal; an old helper fails closed before dispatch.
    restarted = await open_gateway(
        tmp_path,
        cfg=load_config(config_path),
        transport=FakeTransport(),
        state_name="state",
    )
    try:
        restarted.gw._ensure_jobs()
        restored = restarted.gw.job_store.load_record(job["job_id"])
        assert restored.schema_version == 7
        assert restored.placement_overrides == {
            "constraint": "gpu&v100",
            "exclude": "gv003,gv004",
        }
        rebuilt = restarted.gw._reconstruct_managed_plan_from_record(restored)
        assert rebuilt is not None
        assert rebuilt.placement_overrides == restored.placement_overrides
        assert rebuilt.plan_digest == restored.plan_digest
        assert rebuilt.intent_digest == restored.intent_digest
        assert Gateway._managed_submit_constraints(rebuilt)["constraint"] == "gpu&v100"
        tampered_clear = dataclasses.replace(restored, placement_overrides={})
        assert restarted.gw._reconstruct_managed_plan_from_record(
            tampered_clear
        ) is None
        tampered_change = dataclasses.replace(
            restored, placement_overrides={"constraint": "gpu"}
        )
        assert restarted.gw._reconstruct_managed_plan_from_record(
            tampered_change
        ) is None
        await restarted.gw._require_placement_capability("rosi", rebuilt)
        restarted.transport.placement_overrides_v1 = False
        with pytest.raises(jobcore.SchedulerRejected) as rejected:
            await restarted.gw._dispatch_managed_submit_plan(restored, rebuilt)
        assert str(rejected.value) == "operator_action_required"
        assert restarted.transport.submits == []
    finally:
        await restarted.gw.stop()


async def test_gateway_placement_absent_table_defaults_allow(tmp_path):
    from compute_mcp.control import _parse_overrides
    from compute_mcp.slurm_cli import build_plan_body

    raw = gateway_raw()
    assert "placement" not in raw["targets"]["rosi"]["queues"]["q-v100"]
    env = await open_gateway(tmp_path, raw=raw, transport=FakeTransport())
    client = await http_client(env.gw, env.gw.create_app())
    overrides = {"constraint": "gpu|v100", "exclude": "gv003"}
    try:
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": overrides,
            },
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert "--constraint=gpu|v100" in preview_body["rendered"]["sbatch_argv"]
        assert "--exclude=gv003" in preview_body["rendered"]["sbatch_argv"]

        body = build_plan_body(
            overrides=_parse_overrides(
                ["constraint=gpu|v100", "exclude=gv003"]
            ),
            queue="q-v100",
            environment="development",
            request_id="placement-default-allow",
            preserve_overrides=True,
        )
        assert body is not None
        started = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json=body,
        )
        assert started.status == 200, await started.text()
        assert len(env.transport.submits) == 1
        plan, settings, status, code = env.transport.submits[0]
        assert (status, code) == ("ok", "accepted")
        assert plan.plan_digest == preview_body["plan_digest"]
        assert "--constraint=gpu|v100" in plan.rendered.sbatch_argv
        assert "--exclude=gv003" in plan.rendered.sbatch_argv
        assert "constraint" not in settings["COMPUTEMCP_SRUN_ARGS"]
        record = env.gw.job_store.load_record((await started.json())["job_id"])
        assert record.schema_version == 7
        assert record.placement_overrides == overrides
    finally:
        await client.close()
        await env.gw.stop()


async def test_gateway_sbatch_test_queue_placement_policy(tmp_path):
    env = await open_gateway(
        tmp_path / "accepted",
        raw=_placement_gateway_raw(),
        transport=FakeTransport(),
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        accepted = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"constraint": "gpu", "exclude": "gv003"},
            },
        )
        assert accepted.status == 200, await accepted.text()
        accepted_body = await accepted.json()
        assert accepted_body["status"] == "passed"
        assert accepted_body["submitted"] is False
        assert accepted_body["resources_allocated"] is False
        assert len(env.transport.test_calls) == 1
        request = env.transport.test_calls[0]
        assert request.constraints.constraint == "gpu"
        assert request.constraints.exclude == "gv003"
        assert "--constraint=gpu" in request.sbatch_argv
        assert "--exclude=gv003" in request.sbatch_argv

        # Allowlist membership is enforced end-to-end and never dispatches.
        disallowed = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"constraint": "cpu"},
            },
        )
        assert disallowed.status in (400, 403, 409, 422), await disallowed.text()
        assert (await disallowed.json())["code"] in (
            "plan_invalid",
            "invalid_request",
        )
        assert len(env.transport.test_calls) == 1
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()

    deny_raw = _placement_gateway_raw()
    deny_raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {
        "mode": "deny"
    }
    denied_env = await open_gateway(
        tmp_path / "denied", raw=deny_raw, transport=FakeTransport()
    )
    denied_client = await http_client(denied_env.gw, denied_env.gw.create_app())
    try:
        denied = await denied_client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"constraint": "gpu"},
            },
        )
        assert denied.status in (400, 403, 409, 422), await denied.text()
        assert (await denied.json())["code"] in (
            "plan_invalid",
            "invalid_request",
        )
        assert denied_env.transport.test_calls == []
        assert denied_env.transport.submits == []
    finally:
        await denied_client.close()
        await denied_env.gw.stop()


async def test_gateway_placement_submit_fails_closed_without_helper_capability(
    tmp_path,
):
    raw = _placement_gateway_raw()
    env = await open_gateway(
        tmp_path, raw=raw, transport=FakeTransport(placement_overrides_v1=False)
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "placement-old-helper",
                "overrides": {"constraint": "gpu"},
            },
        )
        assert resp.status == 409, await resp.text()
        assert (await resp.json())["code"] == "unsupported_capability"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()


async def test_request_clean_derived_preview_start_digest_consistency(tmp_path):
    raw = gateway_raw()
    bench = raw["targets"]["rosi"]["queues"]["q-v100"]["environments"][
        "benchmark"
    ]
    for key in (
        "root_mode",
        "clean-image",
        "image-digest",
        "host_key_sha256",
    ):
        bench.pop(key, None)
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    env = await open_gateway(
        tmp_path,
        cfg=load_config(config_path),
        transport=FakeTransport(),
        config_path=config_path,
    )
    client = await http_client(env.gw, env.gw.create_app())
    body = {
        "queue": "q-v100",
        "environment": "benchmark",
        "root_mode": "clean",
    }
    try:
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json=body,
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body["root_mode"] == "clean"
        assert preview_body["effective_plan"]["clean_source"] == "derived"
        derived_revision = preview_body["effective_plan"][
            "derived_source_revision"
        ]
        assert derived_revision.startswith("sha256:")
        assert preview_body["writable_concurrency"] is None
        assert preview_body["queue_behavior"] == "parallel"
        preview_env = preview_body["provision_env"]
        assert preview_env["COMPUTEMCP_ROOT_MODE"] == "clean"
        assert preview_env["COMPUTEMCP_CLEAN_SOURCE"] == "derived"
        assert preview_env["COMPUTEMCP_DERIVED_SOURCE_REVISION"] == (
            derived_revision
        )
        assert preview_env["COMPUTEMCP_CLEAN_IMAGE"] == ""
        assert preview_env["COMPUTEMCP_IMAGE_DIGEST"] == ""

        started = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={**body, "request_id": "derived-clean-1"},
        )
        assert started.status == 200, await started.text()
        job = await started.json()
        assert len(env.transport.submits) == 1
        plan, settings, status, code = env.transport.submits[0]
        assert (status, code) == ("ok", "accepted")
        assert plan.plan_digest == preview_body["plan_digest"]
        assert plan.root_mode == "clean"
        assert plan.clean_source == "derived"
        assert plan.derived_source_revision == derived_revision
        assert settings["COMPUTEMCP_ROOT_MODE"] == "clean"
        assert settings["COMPUTEMCP_CLEAN_SOURCE"] == "derived"
        assert settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"] == (
            derived_revision
        )
        assert settings["COMPUTEMCP_CLEAN_IMAGE"] == ""
        assert settings["COMPUTEMCP_IMAGE_DIGEST"] == ""
        record = env.gw.job_store.load_record(job["job_id"])
        assert record.plan_digest == preview_body["plan_digest"]
        assert record.root_mode == "clean"
        profile = env.cfg.policy_snapshot.targets["rosi"].queues["q-v100"]
        identity = dict(
            deployment_identity_for(
                env.cfg.targets["rosi"],
                profile,
                "benchmark",
                root_mode="clean",
            )
        )
        assert dict(record.deployment_identity) == identity
        assert (
            Gateway._frozen_identity_mismatch(record, identity) is False
        )
        drifted = {
            **identity,
            "derived_source_revision": "sha256:" + "f" * 64,
        }
        assert Gateway._frozen_identity_mismatch(record, drifted) is True
        tampered_settings = dataclasses.replace(
            record,
            settings={
                **record.settings,
                "COMPUTEMCP_DERIVED_SOURCE_REVISION": "sha256:" + "e" * 64,
            },
        )
        assert (
            Gateway._frozen_identity_mismatch(
                tampered_settings, identity
            )
            is True
        )
        job_id = job["job_id"]
    finally:
        await client.close()
        await env.gw.stop()

    restarted = await open_gateway(
        tmp_path,
        cfg=load_config(config_path),
        transport=FakeTransport(),
        state_name="state",
        config_path=config_path,
    )
    try:
        restarted.gw._ensure_jobs()
        restored = restarted.gw.job_store.load_record(job_id)
        rebuilt = restarted.gw._reconstruct_managed_plan_from_record(restored)
        assert rebuilt is not None
        assert rebuilt.root_mode == "clean"
        assert rebuilt.clean_source == "derived"
        assert rebuilt.derived_source_revision == derived_revision
        assert rebuilt.plan_digest == restored.plan_digest
        assert rebuilt.plan_digest == preview_body["plan_digest"]
        assert rebuilt.deployment_digest == (
            preview_body["effective_plan"]["deployment_digest"]
        )
        assert rebuilt.recipe_build_revision == restored.recipe_build_revision
        tampered = restarted.gw.job_store.load_record(job_id)
        tampered.deployment_identity["derived_source_revision"] = (
            "sha256:" + "f" * 64
        )
        assert (
            restarted.gw._reconstruct_managed_plan_from_record(tampered)
            is None
        )
    finally:
        await restarted.gw.stop()


async def test_derived_clean_submit_fails_closed_without_helper_capability(
    tmp_path,
):
    raw = gateway_raw()
    bench = raw["targets"]["rosi"]["queues"]["q-v100"]["environments"][
        "benchmark"
    ]
    for key in (
        "root_mode",
        "clean-image",
        "image-digest",
        "host_key_sha256",
    ):
        bench.pop(key, None)
    env = await open_gateway(
        tmp_path,
        raw=raw,
        transport=FakeTransport(derived_clean_v1=False),
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-alpaka")
        )
        assert caps.status == 200, await caps.text()
        caps_body = await caps.json()
        assert (
            caps_body["helper_protocol_capabilities"]["derived_clean_v1"]
            is False
        )
        assert caps_body["helper"]["derived_clean_v1"] is False
        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "root_mode": "clean",
            },
        )
        assert preview.status == 200, await preview.text()
        assert (await preview.json())["effective_plan"]["clean_source"] == (
            "derived"
        )
        rejected = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "benchmark",
                "root_mode": "clean",
                "request_id": "derived-old-helper",
            },
        )
        assert rejected.status == 409, await rejected.text()
        assert (await rejected.json())["code"] == "unsupported_capability"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()


async def test_preview_available_root_modes_surface(tmp_path):
    async def request_preview(name, raw, payload):
        env = await open_gateway(
            tmp_path / name, raw=raw, transport=FakeTransport()
        )
        client = await http_client(env.gw, env.gw.create_app())
        try:
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=auth("tok-alpaka"),
                json=payload,
            )
            try:
                body = await resp.json()
            except Exception:  # noqa: BLE001 - non-JSON error body
                body = await resp.text()
            return resp.status, body
        finally:
            await client.close()
            await env.gw.stop()

    inherited_raw = gateway_raw()
    bench = inherited_raw["targets"]["rosi"]["queues"]["q-v100"][
        "environments"
    ]["benchmark"]
    for key in (
        "root_mode",
        "clean-image",
        "image-digest",
        "host_key_sha256",
    ):
        bench.pop(key, None)
    payload = {"queue": "q-v100", "environment": "benchmark"}
    status, body = await request_preview(
        "inherited-fakeroot", inherited_raw, payload
    )
    assert status == 200, body
    assert body["root_mode"] == "fakeroot"
    assert body["available_root_modes"] == {
        "fakeroot": "target",
        "clean": "derived",
    }
    assert body["effective_plan"]["available_root_modes"] == {
        "fakeroot": "target",
        "clean": "derived",
    }
    assert body["defaults_origin"]["root_mode"] == "target"
    status, body = await request_preview(
        "inherited-clean",
        inherited_raw,
        {**payload, "root_mode": "clean"},
    )
    assert status == 200, body
    assert body["root_mode"] == "clean"
    assert body["available_root_modes"] == {
        "fakeroot": "target",
        "clean": "derived",
    }
    assert body["effective_plan"]["available_root_modes"] == {
        "fakeroot": "target",
        "clean": "derived",
    }
    assert body["defaults_origin"]["root_mode"] == "request"

    pinned_raw = gateway_raw()
    pinned_bench = pinned_raw["targets"]["rosi"]["queues"]["q-v100"][
        "environments"
    ]["benchmark"]
    for key in ("clean-image", "image-digest"):
        pinned_bench.pop(key, None)
    pinned_bench["root_mode"] = "fakeroot"
    pinned_bench["host_key_sha256"] = PIN_B
    status, body = await request_preview(
        "pinned", pinned_raw, payload
    )
    assert status == 200, body
    assert body["root_mode"] == "fakeroot"
    assert body["available_root_modes"] == {"fakeroot": "local"}
    assert body["effective_plan"]["available_root_modes"] == {
        "fakeroot": "local"
    }
    status, body = await request_preview(
        "pinned-clean", pinned_raw, {**payload, "root_mode": "clean"}
    )
    assert status == 422, body
    assert body["code"] == "plan_invalid"

    provenance_raw = gateway_raw()
    provenance_bench = provenance_raw["targets"]["rosi"]["queues"][
        "q-v100"
    ]["environments"]["benchmark"]
    for key in (
        "clean-image",
        "image-digest",
        "host_key_sha256",
    ):
        provenance_bench.pop(key, None)
    provenance_bench["root_mode"] = "fakeroot"
    provenance_bench["build-location"] = "compute"
    status, body = await request_preview(
        "provenance", provenance_raw, payload
    )
    assert status == 200, body
    assert body["available_root_modes"] == {"fakeroot": "local"}
    assert body["effective_plan"]["available_root_modes"] == {
        "fakeroot": "local"
    }

    status, body = await request_preview(
        "operator", gateway_raw(), payload
    )
    assert status == 200, body
    assert body["root_mode"] == "clean"
    assert body["available_root_modes"] == {"clean": "operator"}
    assert body["effective_plan"]["available_root_modes"] == {
        "clean": "operator"
    }

    docker_raw = gateway_raw()
    docker_target = docker_raw["targets"]["rosi"]
    docker_target["container"]["runtime"] = "docker"
    for queue_name in ("q-h100", "cpu-new", "next"):
        docker_target["queues"].pop(queue_name, None)
    for client in docker_raw["clients"].values():
        queue_access = (
            client.get("access", {}).get("rosi", {}).get("queues", {})
        )
        for queue_name in ("q-h100", "cpu-new", "next"):
            queue_access.pop(queue_name, None)
    docker_dev = docker_target["queues"]["q-v100"]["environments"][
        "development"
    ]
    docker_dev.pop("root_mode", None)
    for key in (
        "root_mode",
        "clean-image",
        "image-digest",
        "host_key_sha256",
    ):
        docker_target["queues"]["q-v100"]["environments"]["benchmark"].pop(
            key, None
        )
    status, body = await request_preview("docker", docker_raw, payload)
    assert status == 200, body
    assert body["root_mode"] == "fakeroot"
    assert body["available_root_modes"] == {"fakeroot": "target"}
    assert body["effective_plan"]["available_root_modes"] == {
        "fakeroot": "target"
    }
    status, body = await request_preview(
        "docker-clean", docker_raw, {**payload, "root_mode": "clean"}
    )
    assert status == 422, body
    assert body["code"] == "plan_invalid"
