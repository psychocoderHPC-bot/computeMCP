# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared offline fixtures for the managed gateway integration regressions.

The transport double models the typed helper contract (complete binding rows,
known-ID binding verification, capability advertisement) and lets tests inject
deterministic observations/barriers while every request still travels through
the real Gateway HTTP/CLI/MCP surfaces and the real TOML config loader.
"""

from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timezone
from types import SimpleNamespace

import i1_helpers as H
from compute_mcp.config import load_config
from compute_mcp.jobs import managed_job_name

OBSERVED_AT = "2023-11-14T22:13:20Z"


def result(
    status: str = "ok",
    code: str = "ok",
    records=(),
    *,
    parser_version: str = "squeue-binding-v4",
    sacct_field_variant: str | None = None,
):
    return SimpleNamespace(
        status=status,
        code=code,
        records=tuple(records),
        observed_at=OBSERVED_AT,
        parser_version=parser_version,
        remote_cost=0,
        sacct_field_variant=sacct_field_variant,
    )


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )


def binding_row(
    target,
    kwargs,
    *,
    state: str = "PENDING",
    source: str = "squeue",
    scheduler_id: str | None = None,
    **overrides,
):
    sid = scheduler_id
    if sid is None:
        sid = kwargs.get("scheduler_id")
    managed = kwargs.get("managed_job_id")
    row = {
        "source": source,
        "scheduler_id": str(sid) if sid is not None else "42",
        "state": state,
        "partition": kwargs.get("partition"),
        "job_name": (
            managed_job_name(managed) if managed is not None else None
        ),
        "comment": "ignored-comment",
        "user": kwargs.get("site_user")
        or getattr(target, "user", None),
        "managed_job_id": managed,
    }
    cluster = kwargs.get("cluster")
    if cluster is not None:
        row["cluster"] = cluster
    row.update(overrides)
    return row


def v2_row(row: dict) -> dict:
    """Attach the additive v2 normalized state fields for inspection rows."""
    from compute_mcp.jobs import normalize_scheduler_state, scheduler_state_class

    data = dict(row)
    state = data.get("state")
    data["normalized_state"] = normalize_scheduler_state(state)
    data["state_class"] = scheduler_state_class(state)
    return data


class ScriptedManagedTransport:
    """Typed transport double with complete binding rows and cancel verification."""

    def __init__(self, *, scheduler_id: str = "42", cluster: str | None = None):
        self.scheduler_id = scheduler_id
        self.cluster = cluster
        self.calls: list[tuple[str, str, dict]] = []
        self.states: dict[str, str] = {}
        self.observe_result = None
        self.attach_result = None
        self.cancel_refuse = False
        self.job_name_binding_v1 = True
        self.scancel_calls: list[tuple[str, str]] = []
        self.submit_sequence: dict[str, list[str]] = {}
        self.inspect_records: dict[str, list[dict]] = {}
        self.inspect_calls: list[tuple[str, object]] = []

    def capabilities(self, target=None):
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
            "mux_protocol": 3,
            "environment_support": True,
            "job_name_binding_v1": self.job_name_binding_v1,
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

    @staticmethod
    def _name(target) -> str:
        return getattr(target, "name", str(target))

    async def inspect(self, target, request, *, timeout=None):
        name = self._name(target)
        self.inspect_calls.append((name, request))
        kind = getattr(request, "kind", None) or getattr(request, "op", None)
        records = list(self.inspect_records.get(kind, ()))
        parser = {
            "partitions": "sinfo-delimited-v2",
            "discover_partitions": "sinfo-delimited-v2",
            "jobs": "squeue-delimited-v4",
            "diagnose": "squeue-delimited-v4",
            "accounting": "sacct-delimited-v4",
            "own_associations": "sacctmgr-delimited-v1",
        }.get(kind, "computemcp-slurm-ops-parser-v8")
        variant = None
        if kind == "accounting":
            variant = (
                "timed_out"
                if any("timed_out" in row for row in records)
                else "base"
            )
        return result(
            "ok",
            "ok",
            records,
            parser_version=parser,
            sacct_field_variant=variant,
        )

    async def test_only(self, target, request, *, timeout=None):
        return result(
            "ok",
            "test_passed",
            [
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 0,
                    "diagnostics": [],
                    "estimated_start": None,
                    "estimate_status": "absent",
                }
            ],
            parser_version="sbatch-delimited-v1",
        )

    async def submit_plan(self, target, plan, **kwargs):
        name = self._name(target)
        seq = self.submit_sequence.get(name)
        sid = seq.pop(0) if seq else self.scheduler_id
        self.calls.append(("SUBMIT", name, dict(kwargs)))
        record = {
            "scheduler_id": str(sid),
            "cluster": self.cluster
            or getattr(target, "cluster_id", None)
            or "testcluster",
            "managed_job_id": kwargs.get("managed_job_id"),
        }
        return result(
            "ok", "accepted", [record], parser_version="sbatch-delimited-v1"
        )

    async def attach_job(self, target, **kwargs):
        self.calls.append(("ATTACH", self._name(target), dict(kwargs)))
        if self.attach_result is not None:
            value = self.attach_result(target, kwargs)
            if asyncio.iscoroutine(value):
                value = await value
            if value is not None:
                return value
        return result(
            "ok",
            "ok",
            [
                {
                    "relay_endpoint": "127.0.0.1:4100",
                    "node": "n1",
                    "container_endpoint": "127.0.0.1:4101",
                }
            ],
            parser_version="computemcp-provision-attach-v1",
        )

    async def detach_job(self, target, **kwargs):
        self.calls.append(("DETACH", self._name(target), dict(kwargs)))
        return result(
            "ok", "detached", (), parser_version="computemcp-provision-detach-v1"
        )

    async def observe_job(self, target, **kwargs):
        name = self._name(target)
        self.calls.append(("OBSERVE", name, dict(kwargs)))
        if self.observe_result is not None:
            value = self.observe_result(target, kwargs)
            if asyncio.iscoroutine(value):
                value = await value
            return value
        state = self.states.get(name, "PENDING")
        return result(
            "ok",
            "ok",
            [binding_row(target, kwargs, state=state)],
            parser_version="squeue-binding-v4",
        )

    async def cancel_job(self, target, **kwargs):
        name = self._name(target)
        self.calls.append(("CANCEL", name, dict(kwargs)))
        if not self.job_name_binding_v1:
            return result("rejected", "unsupported_capability", ())
        if self.cancel_refuse:
            return result("inconclusive", "binding_mismatch", ())
        required = (
            "managed_job_id",
            "partition",
            "site_user",
            "scheduler_id",
        )
        if any(not kwargs.get(key) for key in required):
            return result("rejected", "missing_required_filter", ())
        self.scancel_calls.append((name, str(kwargs["scheduler_id"])))
        return result(
            "ok",
            "cancel_requested",
            [{"scheduler_id": kwargs["scheduler_id"]}],
            parser_version="scancel-v1",
        )

    def ops(self, op: str, target: str | None = None) -> list[dict]:
        return [
            kwargs
            for name, tname, kwargs in self.calls
            if name == op and (target is None or target == tname)
        ]

    def clear(self) -> None:
        self.calls.clear()
        self.inspect_calls.clear()


def managed_raw(tmp_path, *, pool_limit: int = 8) -> dict:
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = pool_limit
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 200
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 200
    raw["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 50
    raw["clients"]["A"]["access"]["rosi"]["max-jobs"] = max(pool_limit, 8)
    return raw


def two_target_raw(tmp_path, *, pool_limit: int = 8) -> dict:
    raw = managed_raw(tmp_path, pool_limit=pool_limit)
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    second = copy.deepcopy(raw["targets"]["rosi"])
    second["ssh_targets"] = ["rosi2"]
    second["cluster_id"] = "testcluster"
    raw["targets"]["rosi2"] = second
    for client_id in ("A", "B", "C", "admin"):
        client = raw["clients"][client_id]
        access = client["access"]
        if "rosi" in access:
            access["rosi2"] = copy.deepcopy(access["rosi"])
    return raw


async def open_gateway(
    tmp_path,
    raw: dict,
    transport,
    *,
    config_path=None,
    state_name: str = "state",
    open_targets=("rosi",),
    monitor_quiet: bool = True,
):
    if config_path is None:
        config_path = tmp_path / "config.toml"
        H.write_config(config_path, raw)
    cfg = load_config(config_path)
    from compute_mcp.gateway import Gateway

    state_root = tmp_path / state_name
    gw = Gateway(
        cfg,
        state_root=state_root,
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
    )

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route)

    gw.route_opener = opener
    for name in open_targets:
        await gw.open_target(name)
    # Keep the background monitor out of deterministic HTTP/CLI assertions:
    # explicit poll_jobs_once()/status reads still exercise the real gateway
    # poll path without racing test-injected observations.
    gw._start_job_monitor = lambda: None  # type: ignore[assignment]
    if monitor_quiet:
        gw._job_last_cycle = gw._job_clock() + 10**6
    return SimpleNamespace(
        gw=gw,
        cfg=cfg,
        config_path=config_path,
        state_root=state_root,
        tmp_path=tmp_path,
    )


async def submit(client, target: str, request_id: str, *, queue: str = "short"):
    return await client.post(
        f"/v1/targets/{target}/sbatch",
        headers=H.auth(H.A_TOKEN),
        json={"queue": queue, "request_id": request_id},
    )
