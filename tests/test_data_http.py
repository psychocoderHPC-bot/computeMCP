# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Focused HTTP/gateway tests for operator-approved data directory grants."""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import time
from types import SimpleNamespace

import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs
from compute_mcp import presets
from compute_mcp.config import parse_config
from compute_mcp.gateway import Gateway
from compute_mcp.schemas.data import DataActivationRequest
from test_jobs_v2 import v2_raw


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


class FakeTunnel:
    def __init__(self) -> None:
        self.connection = object()
        self.route = "site"
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = None
        self.deploy_dir = "/scratch/operator/bundle"
        self._alive = True

    def is_alive(self) -> bool:
        return self._alive

    async def stop(self, *, close_connection: bool = True) -> None:
        self._alive = False


class DataFakeTransport:
    """Offline typed transport double for data grants, preview and activation."""

    def __init__(
        self,
        *,
        data_mounts_v1: bool = True,
        data_source_create_v1: bool = True,
        create_source_operation: bool = True,
    ) -> None:
        self.data_mounts_v1 = data_mounts_v1
        self.data_source_create_v1 = data_source_create_v1
        self.create_source_operation = create_source_operation
        self.deployed_source_create_v1: bool | None = None
        self.submit_calls: list[dict] = []
        self.submits: list[tuple] = []
        self.probe_calls: list[object] = []
        self.activate_calls: list[object] = []
        self.cancel_calls: list[dict] = []
        self.cancel_fail: str | None = None
        self.create_calls: list[object] = []
        self.observe_calls: list[dict] = []
        self.probe_responses: dict[str, dict] = {}
        self.create_post_probe_responses: dict[str, dict] = {}
        self.pending_activation: dict | None = None
        self.pending_activation_by_job: dict[str, dict] = {}
        self.capability_calls = 0
        self.capabilities_unavailable = False
        self.activate_fail: str | None = None
        self.probe_fail: str | None = None
        self.create_fail: str | None = None
        self.create_status: str = "ok"
        self.create_code: str | None = "ok"
        self.create_records: tuple | list | None = None
        self.default_nested_mounts = False
        self.default_parent_trusted = True
        self._seq = 9000

    def capabilities(self, target=None) -> dict[str, object]:
        self.capability_calls += 1
        if self.capabilities_unavailable:
            return {
                "available": False,
                "reason": "route_not_connected",
                "operations": [],
                "inspect_kinds": [],
                "protocol": None,
                "helper_protocol": 1,
                "min_helper_protocol": 1,
                "mux_protocol": None,
                "environment_support": False,
                "job_name_binding_v1": False,
                "stdout_stderr_separated": False,
                "test_only_estimate": False,
                "build_manifest_v2": False,
                "headless_jobs_v1": False,
                "target_workspace_v1": False,
                "data_mounts_v1": False,
                "job_artifacts_v1": False,
                "data_source_create_v1": False,
                "placement_overrides_v1": False,
                "test_only_placement_verify_v1": False,
                "parser_versions": {},
            }
        operations = [
            "INSPECT",
            "TEST_ONLY",
            "SUBMIT",
            "ATTACH",
            "DETACH",
            "OBSERVE",
            "CANCEL",
            "DATA_PROBE",
            "DATA_ACTIVATE",
        ]
        if self.create_source_operation:
            operations.append("DATA_CREATE_SOURCE")
        return {
            "available": True,
            "operations": operations,
            "inspect_kinds": ["partitions", "jobs"],
            "protocol": 1,
            "helper_protocol": 1,
            "min_helper_protocol": 1,
            "mux_protocol": 1,
            "environment_support": True,
            "job_name_binding_v1": True,
            "stdout_stderr_separated": True,
            "test_only_estimate": True,
            "build_manifest_v2": True,
            "headless_jobs_v1": True,
            "target_workspace_v1": True,
            "data_mounts_v1": self.data_mounts_v1,
            "job_artifacts_v1": True,
            "data_source_create_v1": self.data_source_create_v1,
            "placement_overrides_v1": True,
            "test_only_placement_verify_v1": True,
            "parser_versions": {
                "squeue_binding": "squeue-binding-v4",
                "sacct_binding": "sacct-binding-v2",
            },
        }

    async def deployed_capabilities(self, target=None) -> dict[str, object]:
        caps = self.capabilities(target)
        if self.deployed_source_create_v1 is not None:
            caps["data_source_create_v1"] = self.deployed_source_create_v1
            if not self.deployed_source_create_v1:
                caps["operations"] = [
                    op
                    for op in caps["operations"]
                    if op != "DATA_CREATE_SOURCE"
                ]
        return caps

    def default_probe(self, path: str) -> dict:
        parent = path.rsplit("/", 1)[0] or "/"
        return {
            "exists": True,
            "is_directory": True,
            "is_symlink": False,
            "canonical_path": path,
            "account_home": "/home/rosi",
            "readable": True,
            "writable": True,
            "parent_chain_trusted": self.default_parent_trusted,
            "nested_mounts": self.default_nested_mounts,
            "parent_canonical_path": parent,
            "parent_exists": True,
            "parent_is_directory": True,
            "parent_writable": True,
            "uid": 1000,
            "gid": 1000,
            "mode": "0755",
            "code": None,
        }

    async def submit_plan(self, target, plan, **kwargs):
        self.submits.append((target, plan, kwargs))
        self.submit_calls.append(dict(kwargs))
        self._seq += 1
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

    async def observe_job(self, target, **kwargs):
        self.observe_calls.append(dict(kwargs))
        sid = kwargs.get("scheduler_id")
        records = ()
        if sid is not None:
            record = {"scheduler_id": str(sid), "state": "RUNNING"}
            managed_job_id = kwargs.get("managed_job_id")
            by_job = self.pending_activation_by_job.get(managed_job_id)
            if by_job is not None:
                record["data_activation_request"] = copy.deepcopy(by_job)
            elif (
                self.pending_activation is not None
                and self.pending_activation.get("job_id")
                == managed_job_id
            ):
                record["data_activation_request"] = copy.deepcopy(
                    self.pending_activation
                )
            records = (record,)
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=records,
            parser_version="squeue-binding-v4",
            observed_at="2026-01-01T00:00:00+00:00",
            remote_cost=1,
        )

    async def data_probe(self, target, request, **kwargs):
        self.probe_calls.append(request)
        if self.probe_fail == "timeout":
            raise asyncio.TimeoutError()
        if self.probe_fail == "transport":
            raise ConnectionError("route transport reset")
        if self.probe_fail == "status":
            return SimpleNamespace(
                status="unavailable",
                code="route_unavailable",
                records=(),
            )
        path = request.target_path
        record = copy.deepcopy(
            self.probe_responses.get(path, self.default_probe(path))
        )
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=(record,),
            parser_version="computemcp-data-probe-v1",
            remote_cost=0,
        )

    async def cancel_job(self, target, **kwargs):
        self.cancel_calls.append(dict(kwargs))
        if self.cancel_fail == "error":
            raise ConnectionError("cancel transport reset")
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=(),
            parser_version="cancel-scancel-v1",
        )

    async def data_activate(self, target, request, **kwargs):
        self.activate_calls.append(request)
        if self.activate_fail == "timeout":
            raise asyncio.TimeoutError()
        if self.activate_fail == "unavailable":
            return SimpleNamespace(
                status="unavailable",
                code="operator_action_required",
                records=(),
            )
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=({"ok": True},),
            parser_version="computemcp-data-activation-v1",
            remote_cost=0,
        )

    async def data_create_source(self, target, request, **kwargs):
        self.create_calls.append(request)
        if self.create_fail == "timeout":
            raise asyncio.TimeoutError()
        if self.create_fail == "transport":
            raise ConnectionError("route transport reset")
        if self.create_fail == "status":
            return SimpleNamespace(
                status="unavailable",
                code="route_unavailable",
                records=(),
            )
        if self.create_records is not None or self.create_status != "ok":
            records = (
                tuple(copy.deepcopy(self.create_records))
                if self.create_records is not None
                else ()
            )
            return SimpleNamespace(
                status=self.create_status,
                code=self.create_code,
                records=records,
            )
        path = request.target_path
        basename = path.rsplit("/", 1)[-1]
        record = {
            "path": path,
            "basename": basename,
            "created": True,
            "code": None,
        }
        post_probe = self.create_post_probe_responses.get(path)
        self.probe_responses[path] = copy.deepcopy(
            post_probe if post_probe is not None else self.default_probe(path)
        )
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=(record,),
            parser_version="computemcp-data-create-source-v1",
            remote_cost=0,
        )


def make_raw(tmp_path):
    raw = copy.deepcopy(v2_raw())
    target = raw["targets"]["site"]
    target["container"]["storage-root"] = str(tmp_path / "store")
    target["home_base"] = str(tmp_path / "homes")
    raw["clients"] = {
        "alice": {
            "token": "tok-alice",
            "access": {
                "site": {
                    "max-jobs": 8,
                    "shared-create": True,
                    "queues": {
                        "q1": {
                            "environments": ["dev"],
                            "max-jobs": 8,
                            "shared-use": True,
                        }
                    },
                }
            },
        },
        "bob": {
            "token": "tok-bob",
            "access": {
                "site": {
                    "max-jobs": 8,
                    "shared-create": True,
                    "queues": {
                        "q1": {
                            "environments": ["dev"],
                            "max-jobs": 8,
                            "shared-use": True,
                        }
                    },
                }
            },
        },
        "carol": {
            "token": "tok-carol",
            "access": {
                "site": {
                    "max-jobs": 8,
                    "shared-create": True,
                    "queues": {
                        "q1": {
                            "environments": ["dev"],
                            "max-jobs": 8,
                            "shared-use": True,
                        }
                    },
                }
            },
        },
        "aliasonly": {
            "token": "tok-aliasonly",
            "access": {"site": {"max-jobs": 1}},
        },
        "admin": {
            "token": "tok-admin",
            "admin": True,
            "access": {},
        },
    }
    return raw


async def make_gateway(
    tmp_path,
    *,
    data_mounts_v1: bool = True,
    connected: bool = True,
    raw: dict | None = None,
):
    cfg = parse_config(copy.deepcopy(raw) if raw is not None else make_raw(tmp_path))
    transport = DataFakeTransport(data_mounts_v1=data_mounts_v1)
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
        data_activation_interval=3600.0,
    )
    async def opener(target, route, factor):
        return FakeTunnel()
    gw.route_opener = opener
    if connected:
        runtime = gw.runtimes["site"]
        runtime.state = "connected"
        runtime.active_route = "ex-site"
        runtime.tunnel = FakeTunnel()
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return gw, transport, client


async def close_gateway(gw, client):
    try:
        await client.close()
    finally:
        await gw.stop()


async def wait_for_request_decision_waiter(
    gw, request_id: str, *, timeout: float = 5.0
) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        entry = gw._data_request_decision_locks.get(request_id)
        if entry is not None:
            waiters = getattr(entry[0], "_waiters", None)
            if waiters and len(waiters) >= 1:
                return
        await asyncio.sleep(0.01)
    raise AssertionError(
        "same-request data decision did not wait on the decision lock"
    )


async def admin_grant(
    transport: DataFakeTransport,
    client: TestClient,
    *,
    target: str = "site",
    for_client: str = "alice",
    path: str = "/project/input",
    access: str = "ro",
    mount_at: str | None = None,
    label: str | None = None,
):
    body = {
        "target": target,
        "for_client": for_client,
        "path": path,
        "access": access,
    }
    if mount_at is not None:
        body["mount_at"] = mount_at
    if label is not None:
        body["label"] = label
    resp = await client.post(
        "/v1/data/grants", headers=auth("tok-admin"), json=body
    )
    assert resp.status == 200, await resp.text()
    return await resp.json()


def install_preset_alias(
    gw,
    *,
    alias: str,
    target: str,
    queue: str,
    environment: str,
    client_id: str,
    max_jobs: int = 1,
):
    snapshot = gw._policy_snapshot()
    defs = presets.parse_preset_definitions_v2(
        {
            alias: {
                "target": target,
                "queue": queue,
                "environment": environment,
            }
        },
        real_target_names=frozenset(snapshot.config.targets),
    )
    grant_map = {
        (client_id, alias): presets.PresetGrant(
            client_id,
            alias,
            max_jobs,
            f"clients.{client_id}.presets.{alias}",
        )
    }
    policy = presets.resolve_preset_policy(snapshot, defs, grant_map)
    object.__setattr__(snapshot, "presets", policy)
    gw.policy_snapshot = snapshot


# ---------------------------------------------------------------------------
# HTTP routes, auth, filters, lifecycle and source verification
# ---------------------------------------------------------------------------


async def test_data_routes_auth_validation_and_lifecycle(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        # Unknown field rejects with the uniform structured invalid_request.
        bad = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/input",
                "access": "ro",
                "reason": "need",
                "raw_mounts": [],
            },
        )
        assert bad.status == 400
        assert (await bad.json())["code"] == "invalid_request"

        # Non-admin cannot list with admin-only filters.
        denied_filter = await client.get(
            "/v1/data/requests?client_regex=.*",
            headers=auth("tok-alice"),
        )
        assert denied_filter.status == 403
        assert (await denied_filter.json())["code"] == "data_access_denied"

        # Unknown and duplicate query parameters are rejected.
        unknown = await client.get(
            "/v1/data/requests?bogus=1", headers=auth("tok-alice")
        )
        assert unknown.status == 400
        dup = await client.get(
            "/v1/data/requests?status=pending&status=all",
            headers=auth("tok-alice"),
        )
        assert dup.status == 400

        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/input",
                "access": "ro",
                "reason": "analysis",
                "request_id": "idem-1",
            },
        )
        assert created.status == 200, await created.text()
        req = await created.json()
        assert req["state"] == "pending"
        request_id = req["request_id"]
        assert req["requested_access"] == "ro"
        assert req["grant_state"] is None
        # Idempotency replay returns the same request.
        replay = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/input",
                "access": "ro",
                "reason": "analysis",
                "request_id": "idem-1",
            },
        )
        assert (await replay.json())["request_id"] == request_id

        # Foreign request collapses to the same 404 as an unknown id.
        foreign = await client.get(
            f"/v1/data/requests/{request_id}", headers=auth("tok-bob")
        )
        missing = await client.get(
            "/v1/data/requests/dreq_" + "z" * 20, headers=auth("tok-bob")
        )
        assert foreign.status == missing.status == 404
        assert (await foreign.json())["code"] == "data_not_found"
        assert (await foreign.json())["message"] == (
            await missing.json()
        )["message"]

        # Caller lists only own requests; admin sees all with filters.
        listed = await client.get(
            "/v1/data/requests", headers=auth("tok-alice")
        )
        assert listed.status == 200
        assert [item["request_id"] for item in (await listed.json())["items"]] == [
            request_id
        ]
        admin_list = await client.get(
            "/v1/data/requests?status=all&client_regex=^alice$&limit=1",
            headers=auth("tok-admin"),
        )
        assert admin_list.status == 200
        assert len((await admin_list.json())["items"]) == 1

        # Approval requires administrator privileges.
        non_admin = await client.post(
            f"/v1/data/requests/{request_id}/approve",
            headers=auth("tok-alice"),
            json={},
        )
        assert non_admin.status == 403
        assert (await non_admin.json())["code"] == "data_access_denied"

        # Approve inherits requested ro and uses the canonical route probe path.
        transport.probe_responses["/project/input"] = {
            **transport.default_probe("/project/real"),
            "is_symlink": True,
            "canonical_path": "/project/real",
        }
        approved = await client.post(
            f"/v1/data/requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200, await approved.text()
        body = await approved.json()
        assert body["state"] == "approved"
        assert body["approved_path"] == "/project/real"
        assert body["requested_path"] == "/project/input"
        assert body["approved_access"] == "ro"
        assert body["grant_state"] == "active"
        assert body["handle"].startswith("data_")
        assert body["grant_id"].startswith("dgrant_")
        assert len(transport.probe_calls) == 1

        # Identical repeat decision is idempotent; differing decision conflicts.
        repeat = await client.post(
            f"/v1/data/requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert repeat.status == 200
        assert (await repeat.json())["grant_id"] == body["grant_id"]
        conflict = await client.post(
            f"/v1/data/requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={"access": "rw"},
        )
        assert conflict.status == 409
        assert (await conflict.json())["code"] == "request_state_conflict"
        cancel_approved = await client.post(
            f"/v1/data/requests/{request_id}/cancel",
            headers=auth("tok-alice"),
            json={"reason": "done"},
        )
        assert cancel_approved.status == 409
        assert (await cancel_approved.json())["code"] == "request_state_conflict"

        # Pending cancel and deny lifecycles.
        pending = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/cancel",
                "access": "ro",
                "reason": "later",
            },
        )
        pending_id = (await pending.json())["request_id"]
        cancelled = await client.post(
            f"/v1/data/requests/{pending_id}/cancel",
            headers=auth("tok-alice"),
            json={"reason": "not needed"},
        )
        assert cancelled.status == 200
        assert (await cancelled.json())["state"] == "cancelled"

        others = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/deny",
                "access": "rw",
                "reason": "maybe",
            },
        )
        others_id = (await others.json())["request_id"]
        denied = await client.post(
            f"/v1/data/requests/{others_id}/deny",
            headers=auth("tok-admin"),
            json={"reason": "no"},
        )
        assert denied.status == 200
        assert (await denied.json())["state"] == "denied"
    finally:
        await close_gateway(gw, client)


async def test_repeat_approval_with_symlink_path_override_is_idempotent(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        transport.probe_responses["/project/input"] = {
            **transport.default_probe("/project/real"),
            "is_symlink": True,
            "canonical_path": "/project/real",
        }

        async def pending(path: str, reason: str) -> str:
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": "ro",
                    "reason": reason,
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        request_id = await pending("/project/input", "symlink repeat")
        # First approval uses the explicit symlink override; the route probe
        # persists the canonical source path.
        first = await client.post(
            f"/v1/data/requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={"path": "/project/input"},
        )
        assert first.status == 200, await first.text()
        body = await first.json()
        assert body["requested_path"] == "/project/input"
        assert body["approved_path"] == "/project/real"
        assert body["approved_mount_path"] == "/project/real"

        # Identical explicit repeat resolves the same symlink override and is
        # idempotent instead of comparing raw and canonical paths lexically.
        repeat = await client.post(
            f"/v1/data/requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={"path": "/project/input"},
        )
        assert repeat.status == 200, await repeat.text()
        assert (await repeat.json())["grant_id"] == body["grant_id"]

        # A different path, including a symlink to another directory, conflicts.
        transport.probe_responses["/project/other-link"] = {
            **transport.default_probe("/project/other"),
            "is_symlink": True,
            "canonical_path": "/project/other",
        }
        for different in ("/project/other", "/project/other-link"):
            conflict = await client.post(
                f"/v1/data/requests/{request_id}/approve",
                headers=auth("tok-admin"),
                json={"path": different},
            )
            assert conflict.status == 409, (different, await conflict.text())
            assert (await conflict.json())["code"] == "request_state_conflict"

        # Empty-body repeat stays idempotent without probing again.
        probes_before = len(transport.probe_calls)
        bare_repeat = await client.post(
            f"/v1/data/requests/{request_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert bare_repeat.status == 200, await bare_repeat.text()
        assert (await bare_repeat.json())["grant_id"] == body["grant_id"]
        assert len(transport.probe_calls) == probes_before

        # A retry using the original requested path must not match an approval
        # that intentionally overrode the source to a different directory.
        overridden_id = await pending("/project/input", "override then requested")
        overridden = await client.post(
            f"/v1/data/requests/{overridden_id}/approve",
            headers=auth("tok-admin"),
            json={"path": "/project/corrected"},
        )
        assert overridden.status == 200, await overridden.text()
        assert (await overridden.json())["approved_path"] == "/project/corrected"
        conflict = await client.post(
            f"/v1/data/requests/{overridden_id}/approve",
            headers=auth("tok-admin"),
            json={"path": "/project/input"},
        )
        assert conflict.status == 409, await conflict.text()
        assert (await conflict.json())["code"] == "request_state_conflict"
    finally:
        await close_gateway(gw, client)


async def test_route_required_probe_validation_and_destination_rules(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def req(path):
            return {
                "target": "site",
                "path": path,
                "access": "ro",
                "reason": "need",
            }

        # Missing, file, nested mountpoint and untrusted helper ancestry fail closed.
        transport.probe_responses["/project/missing"] = {
            **transport.default_probe("/project/missing"),
            "exists": False,
            "is_directory": False,
            "code": "data_source_missing",
        }
        transport.probe_responses["/project/file"] = {
            **transport.default_probe("/project/file"),
            "is_directory": False,
            "code": "data_source_not_directory",
        }
        transport.probe_responses["/project/nested"] = {
            **transport.default_probe("/project/nested"),
            "nested_mounts": True,
        }
        transport.probe_responses["/project/untrusted"] = {
            **transport.default_probe("/project/untrusted"),
            "parent_chain_trusted": False,
        }
        transport.probe_responses["/project/unsearchable"] = {
            **transport.default_probe("/project/unsearchable"),
            "readable": False,
            "mode": "0444",
        }
        # Protected source paths are rejected before any probe/route call.
        protected = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json=req("/etc/shadow"),
        )
        protected_id = (await protected.json())["request_id"]
        probes_before = len(transport.probe_calls)
        resp = await client.post(
            f"/v1/data/requests/{protected_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert resp.status == 422
        assert (await resp.json())["code"] == "data_source_protected"
        assert len(transport.probe_calls) == probes_before
        assert transport.create_calls == []

        # Pending approval of a missing path with a valid writable parent now
        # creates the single directory over the route and approves normally.
        missing_created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json=req("/project/missing"),
        )
        missing_id = (await missing_created.json())["request_id"]
        missing_approved = await client.post(
            f"/v1/data/requests/{missing_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert missing_approved.status == 200, await missing_approved.text()
        missing_body = await missing_approved.json()
        assert missing_body["state"] == "approved"
        assert missing_body["approved_path"] == "/project/missing"
        assert missing_body["grant_state"] == "active"
        assert len(transport.create_calls) == 1
        assert transport.create_calls[0].target_path == "/project/missing"
        assert transport.create_calls[0].expected_parent == "/project"

        for path, code in (
            ("/project/file", "data_source_not_directory"),
            ("/project/nested", "data_source_unavailable"),
            ("/project/untrusted", "data_source_unavailable"),
            ("/project/unsearchable", "data_source_unavailable"),
        ):
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json=req(path),
            )
            rid = (await created.json())["request_id"]
            denied = await client.post(
                f"/v1/data/requests/{rid}/approve",
                headers=auth("tok-admin"),
                json={},
            )
            assert denied.status == 422, (path, await denied.text())
            assert (await denied.json())["code"] == code
        assert len(transport.create_calls) == 1

        # Credential/control components inside an otherwise allowed home path.
        cred = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json=req("/home/alice/.ssh"),
        )
        cid = (await cred.json())["request_id"]
        response = await client.post(
            f"/v1/data/requests/{cid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert response.status == 422
        assert (await response.json())["code"] == "data_source_protected"

        # Route must already be open: never opens or prompts for 2FA.
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json=req("/project/input"),
        )
        rid = (await created.json())["request_id"]
        gw.runtimes["site"].tunnel._alive = False
        route = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert route.status == 409
        assert (await route.json())["code"] == "route_required"
        gw.runtimes["site"].tunnel._alive = True

        # Explicit mode elevation and source override relocates default mount.
        elevated = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"access": "rw", "path": "/project/corrected"},
        )
        assert elevated.status == 200, await elevated.text()
        ebody = await elevated.json()
        assert ebody["requested_access"] == "ro"
        assert ebody["approved_access"] == "rw"
        assert ebody["approved_path"] == "/project/corrected"
        assert ebody["approved_mount_path"] == "/project/corrected"

        # Protected destination reports mount_path_conflict with a suggestion.
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json=req("/project/dest"),
        )
        rid = (await created.json())["request_id"]
        dest = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"mount_at": "/home/ubuntu/hidden"},
        )
        assert dest.status == 409
        body = await dest.json()
        assert body["code"] == "mount_path_conflict"
        assert "such as" in body["message"]

        # Proactive grant requires explicit admin and dedupes/revisions.
        non_admin = await client.post(
            "/v1/data/grants",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/project/proactive",
                "access": "ro",
            },
        )
        assert non_admin.status == 403
        grant = await admin_grant(
            transport,
            client,
            path="/project/proactive",
            access="ro",
            label="input",
        )
        same = await admin_grant(
            transport, client, path="/project/proactive", access="ro"
        )
        assert same["grant_id"] == grant["grant_id"]
        assert same["revision"] == 1
        elevated_grant = await admin_grant(
            transport, client, path="/project/proactive", access="rw"
        )
        assert elevated_grant["grant_id"] == grant["grant_id"]
        assert elevated_grant["revision"] == 2
    finally:
        await close_gateway(gw, client)


async def test_missing_source_approval_creates_directory_and_is_idempotent(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def missing_probe(path: str) -> dict:
            return {
                **transport.default_probe(path),
                "exists": False,
                "is_directory": False,
                "canonical_path": None,
                "code": "data_source_missing",
                "parent_canonical_path": path.rsplit("/", 1)[0],
                "parent_exists": True,
                "parent_is_directory": True,
                "parent_writable": True,
            }

        async def pending(path: str, access: str) -> str:
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": access,
                    "reason": "create missing source",
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        transport.probe_responses["/project/new-ro"] = missing_probe(
            "/project/new-ro"
        )
        rid = await pending("/project/new-ro", "ro")
        probes_before = len(transport.probe_calls)
        approved = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200, await approved.text()
        body = await approved.json()
        assert body["state"] == "approved"
        assert body["requested_path"] == "/project/new-ro"
        assert body["approved_path"] == "/project/new-ro"
        assert body["approved_access"] == "ro"
        assert body["grant_state"] == "active"
        assert body["handle"].startswith("data_")
        assert body["grant_id"].startswith("dgrant_")
        assert len(transport.create_calls) == 1
        create_request = transport.create_calls[0]
        assert create_request.op == "DATA_CREATE_SOURCE"
        assert create_request.request_id.startswith("create-")
        assert create_request.target_path == "/project/new-ro"
        assert create_request.expected_parent == "/project"
        # Missing probe followed by the non-creating confirmation probe.
        assert len(transport.probe_calls) == probes_before + 2
        assert transport.probe_responses["/project/new-ro"]["exists"] is True

        resources = await client.get(
            "/v1/data/resources?target=site&path=/project/new-ro",
            headers=auth("tok-alice"),
        )
        assert resources.status == 200, await resources.text()
        items = (await resources.json())["items"]
        assert len(items) == 1
        assert items[0]["native_path"] == "/project/new-ro"
        assert items[0]["availability"] == "verified_on_route"
        assert items[0]["verified_at"] is not None

        # Identical repeat approval is idempotent and never probes or creates.
        probes_after = len(transport.probe_calls)
        repeat = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert repeat.status == 200, await repeat.text()
        assert (await repeat.json())["grant_id"] == body["grant_id"]
        assert len(transport.create_calls) == 1
        assert len(transport.probe_calls) == probes_after

        # rw approval also creates the single missing directory and grants rw.
        transport.probe_responses["/project/new-rw"] = missing_probe(
            "/project/new-rw"
        )
        rw_id = await pending("/project/new-rw", "rw")
        rw = await client.post(
            f"/v1/data/requests/{rw_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert rw.status == 200, await rw.text()
        rw_body = await rw.json()
        assert rw_body["approved_path"] == "/project/new-rw"
        assert rw_body["approved_access"] == "rw"
        assert rw_body["grant"]["access"] == "rw"
        assert len(transport.create_calls) == 2
        assert transport.create_calls[-1].target_path == "/project/new-rw"
    finally:
        await close_gateway(gw, client)


async def test_missing_source_approval_fails_closed_before_create(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def missing(path: str, **overrides) -> dict:
            return {
                **transport.default_probe(path),
                "exists": False,
                "is_directory": False,
                "canonical_path": None,
                "code": "data_source_missing",
                "parent_canonical_path": path.rsplit("/", 1)[0],
                "parent_exists": True,
                "parent_is_directory": True,
                "parent_writable": True,
                **overrides,
            }

        cases = (
            (
                "/project/no-parent/item",
                missing(
                    "/project/no-parent/item",
                    parent_canonical_path=None,
                    parent_exists=False,
                    parent_is_directory=False,
                    parent_writable=False,
                ),
                "data_source_missing",
            ),
            (
                "/project/file-parent/item",
                missing(
                    "/project/file-parent/item",
                    parent_canonical_path="/project/file-parent",
                    parent_is_directory=False,
                    parent_writable=False,
                ),
                "data_source_not_directory",
            ),
            (
                "/project/ro-parent/item",
                missing(
                    "/project/ro-parent/item",
                    parent_canonical_path="/project/ro-parent",
                    parent_writable=False,
                ),
                "data_source_unavailable",
            ),
            (
                "/project/dangling-link",
                missing(
                    "/project/dangling-link",
                    exists=True,
                    is_symlink=True,
                ),
                "data_source_missing",
            ),
            (
                "/project/existing-file",
                {
                    **transport.default_probe("/project/existing-file"),
                    "is_directory": False,
                    "code": "data_source_not_directory",
                },
                "data_source_not_directory",
            ),
        )
        for path, probe, code in cases:
            transport.probe_responses[path] = probe
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": "ro",
                    "reason": "fail closed",
                },
            )
            assert created.status == 200, await created.text()
            rid = (await created.json())["request_id"]
            denied = await client.post(
                f"/v1/data/requests/{rid}/approve",
                headers=auth("tok-admin"),
                json={},
            )
            assert denied.status == 422, (path, await denied.text())
            assert (await denied.json())["code"] == code
            assert transport.create_calls == []
            detail = await client.get(
                f"/v1/data/requests/{rid}", headers=auth("tok-admin")
            )
            assert (await detail.json())["state"] == "pending"
    finally:
        await close_gateway(gw, client)


async def test_missing_source_create_protected_candidate_and_canonical_mismatch(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def missing(path: str, parent: str) -> dict:
            return {
                **transport.default_probe(path),
                "exists": False,
                "is_directory": False,
                "canonical_path": None,
                "code": "data_source_missing",
                "parent_canonical_path": parent,
                "parent_exists": True,
                "parent_is_directory": True,
                "parent_writable": True,
            }

        async def pending(path: str) -> str:
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": "ro",
                    "reason": "candidate checks",
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        # The canonical parent-derived candidate is protected even though the
        # requested spelling itself passed static validation.
        transport.probe_responses["/project/protected-candidate"] = missing(
            "/project/protected-candidate", "/home/alice/.ssh"
        )
        rid = await pending("/project/protected-candidate")
        probes_before = len(transport.probe_calls)
        protected = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert protected.status == 422, await protected.text()
        assert (await protected.json())["code"] == "data_source_protected"
        assert transport.create_calls == []
        assert len(transport.probe_calls) == probes_before + 1
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "pending"

        # A canonical path differing after creation fails closed as changed.
        transport.probe_responses["/project/mismatch"] = missing(
            "/project/mismatch", "/project"
        )
        transport.create_post_probe_responses["/project/mismatch"] = (
            transport.default_probe("/project/elsewhere")
        )
        rid = await pending("/project/mismatch")
        mismatch = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert mismatch.status == 422, await mismatch.text()
        assert (await mismatch.json())["code"] == "data_source_changed"
        assert len(transport.create_calls) == 1
        assert transport.create_calls[0].target_path == "/project/mismatch"
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "pending"
    finally:
        await close_gateway(gw, client)


async def test_missing_source_pre_create_preflight_rejections_leave_target_and_request(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def missing(path: str) -> dict:
            return {
                **transport.default_probe(path),
                "exists": False,
                "is_directory": False,
                "canonical_path": None,
                "code": "data_source_missing",
                "parent_canonical_path": "/project",
                "parent_exists": True,
                "parent_is_directory": True,
                "parent_writable": True,
            }

        async def pending(path: str) -> str:
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": "ro",
                    "reason": "pre-create preflight",
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        # Protected mount_at is rejected by pre_create before creating source.
        protected_path = "/project/precreate-mount"
        transport.probe_responses[protected_path] = missing(protected_path)
        rid = await pending(protected_path)
        probes_before = len(transport.probe_calls)
        protected = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"mount_at": "/etc"},
        )
        assert protected.status == 409, await protected.text()
        protected_body = await protected.json()
        assert protected_body["code"] == "mount_path_conflict"
        assert "such as" in protected_body["message"]
        assert transport.create_calls == []
        assert len(transport.probe_calls) == probes_before + 1
        assert transport.probe_responses[protected_path]["exists"] is False
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "pending"

        # Existing resource label conflict fails preflight before creation.
        label_path = "/project/precreate-label"
        await admin_grant(
            transport,
            client,
            for_client="bob",
            path=label_path,
            access="ro",
            label="existing-label",
        )
        transport.probe_responses[label_path] = missing(label_path)
        rid = await pending(label_path)
        probes_before = len(transport.probe_calls)
        conflict = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"label": "different-label"},
        )
        assert conflict.status == 409, await conflict.text()
        conflict_body = await conflict.json()
        assert conflict_body["code"] == "request_state_conflict"
        assert transport.create_calls == []
        assert len(transport.probe_calls) == probes_before + 1
        assert transport.probe_responses[label_path]["exists"] is False
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "pending"
    finally:
        await close_gateway(gw, client)


async def test_missing_source_create_helper_failures_and_capability_gate(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def missing(path: str) -> dict:
            return {
                **transport.default_probe(path),
                "exists": False,
                "is_directory": False,
                "canonical_path": None,
                "code": "data_source_missing",
                "parent_canonical_path": "/project",
                "parent_exists": True,
                "parent_is_directory": True,
                "parent_writable": True,
            }

        async def pending(path: str) -> str:
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": "ro",
                    "reason": "helper failure",
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        transport.probe_responses["/project/helper-fail"] = missing(
            "/project/helper-fail"
        )
        rid = await pending("/project/helper-fail")
        for code in (
            "data_source_missing",
            "data_source_not_directory",
            "data_source_changed",
            "data_source_unavailable",
            "data_source_protected",
        ):
            transport.create_records = (
                {
                    "path": "/project/helper-fail",
                    "basename": "helper-fail",
                    "created": False,
                    "code": code,
                },
            )
            denied = await client.post(
                f"/v1/data/requests/{rid}/approve",
                headers=auth("tok-admin"),
                json={},
            )
            assert denied.status == 422, (code, await denied.text())
            assert (await denied.json())["code"] == code
            detail = await client.get(
                f"/v1/data/requests/{rid}", headers=auth("tok-admin")
            )
            assert (await detail.json())["state"] == "pending"
        assert len(transport.create_calls) == 5

        transport.create_records = None
        transport.create_status = "unsupported"
        transport.create_code = "data_capability_missing"
        missing_capability = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert missing_capability.status == 409, await missing_capability.text()
        assert (await missing_capability.json())["code"] == (
            "data_capability_missing"
        )
        assert len(transport.create_calls) == 6
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "pending"

        # A transport without the create method also fails closed at 409.
        transport.create_status = "ok"
        transport.create_code = "ok"
        transport.probe_responses["/project/no-create-op"] = missing(
            "/project/no-create-op"
        )
        no_op_id = await pending("/project/no-create-op")
        transport.data_create_source = None
        no_method = await client.post(
            f"/v1/data/requests/{no_op_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert no_method.status == 409, await no_method.text()
        assert (await no_method.json())["code"] == "data_capability_missing"
        assert len(transport.create_calls) == 6
    finally:
        await close_gateway(gw, client)


async def test_missing_source_capability_gate_precedes_parent_metadata_checks(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def missing_without_parent(path: str) -> dict:
            return {
                **transport.default_probe(path),
                "exists": False,
                "is_directory": False,
                "canonical_path": None,
                "code": "data_source_missing",
                "parent_canonical_path": None,
                "parent_exists": False,
                "parent_is_directory": False,
                "parent_writable": False,
            }

        async def pending(path: str) -> str:
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": "ro",
                    "reason": "capability gate precedence",
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        async def expect_missing_capability(path: str) -> None:
            transport.probe_responses[path] = missing_without_parent(path)
            rid = await pending(path)
            response = await client.post(
                f"/v1/data/requests/{rid}/approve",
                headers=auth("tok-admin"),
                json={},
            )
            assert response.status == 409, await response.text()
            assert (await response.json())["code"] == "data_capability_missing"
            assert transport.create_calls == []
            assert transport.probe_responses[path]["exists"] is False
            detail = await client.get(
                f"/v1/data/requests/{rid}", headers=auth("tok-admin")
            )
            assert (await detail.json())["state"] == "pending"

        # Deployed capability flag false rejects before parent metadata checks.
        transport.data_source_create_v1 = False
        await expect_missing_capability("/project/no-cap-flag")
        transport.data_source_create_v1 = True

        # Missing DATA_CREATE_SOURCE operation also rejects before parent checks.
        transport.create_source_operation = False
        await expect_missing_capability("/project/no-cap-op")
        transport.create_source_operation = True

        # A deployed manifest without the capability overrides the local view.
        transport.deployed_source_create_v1 = False
        await expect_missing_capability("/project/no-deployed-cap")
        transport.deployed_source_create_v1 = None

        # Missing callable transport method rejects before parent checks too.
        original_create = transport.data_create_source
        transport.data_create_source = None
        try:
            await expect_missing_capability("/project/no-cap-method")
        finally:
            transport.data_create_source = original_create
    finally:
        await close_gateway(gw, client)


async def test_missing_source_create_transport_exception_maps_unavailable(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        path = "/project/transport-fail"
        transport.probe_responses[path] = {
            **transport.default_probe(path),
            "exists": False,
            "is_directory": False,
            "canonical_path": None,
            "code": "data_source_missing",
            "parent_canonical_path": "/project",
            "parent_exists": True,
            "parent_is_directory": True,
            "parent_writable": True,
        }
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": path,
                "access": "ro",
                "reason": "transport exception",
            },
        )
        rid = (await created.json())["request_id"]
        transport.create_fail = "transport"
        failed = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert failed.status == 422, await failed.text()
        assert (await failed.json())["code"] == "data_source_unavailable"
        assert len(transport.create_calls) == 1

        transport.create_fail = "timeout"
        timeout = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert timeout.status == 422, await timeout.text()
        assert (await timeout.json())["code"] == "data_source_unavailable"
        assert len(transport.create_calls) == 2
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "pending"
    finally:
        await close_gateway(gw, client)


@pytest.mark.parametrize("action", ["deny", "cancel"])
async def test_same_request_decision_lock_serializes_approve_with_deny_or_cancel(
    tmp_path, action
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        path = f"/project/decision-{action}"
        transport.probe_responses[path] = {
            **transport.default_probe(path),
            "exists": False,
            "is_directory": False,
            "canonical_path": None,
            "code": "data_source_missing",
            "parent_canonical_path": "/project",
            "parent_exists": True,
            "parent_is_directory": True,
            "parent_writable": True,
        }
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": path,
                "access": "ro",
                "reason": "serialize decision",
            },
        )
        assert created.status == 200, await created.text()
        rid = (await created.json())["request_id"]

        original_create = transport.data_create_source
        entered = asyncio.Event()
        release = asyncio.Event()

        async def gated_create(target, request, **kwargs):
            entered.set()
            await release.wait()
            return await original_create(target, request, **kwargs)

        transport.data_create_source = gated_create
        approve_task = None
        action_task = None
        try:
            approve_task = asyncio.create_task(
                client.post(
                    f"/v1/data/requests/{rid}/approve",
                    headers=auth("tok-admin"),
                    json={},
                )
            )
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            if action == "deny":
                action_task = asyncio.create_task(
                    client.post(
                        f"/v1/data/requests/{rid}/deny",
                        headers=auth("tok-admin"),
                        json={"reason": "race"},
                    )
                )
            else:
                action_task = asyncio.create_task(
                    client.post(
                        f"/v1/data/requests/{rid}/cancel",
                        headers=auth("tok-alice"),
                        json={"reason": "race"},
                    )
                )
            await wait_for_request_decision_waiter(gw, rid)
            assert not action_task.done()
            release.set()
            approve_response = await asyncio.wait_for(approve_task, timeout=5.0)
            action_response = await asyncio.wait_for(action_task, timeout=5.0)
        finally:
            release.set()
            for task in (approve_task, action_task):
                if task is not None and not task.done():
                    task.cancel()
            for task in (approve_task, action_task):
                if task is not None:
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        pass
            transport.data_create_source = original_create

        assert approve_response.status == 200, await approve_response.text()
        assert action_response.status == 409, await action_response.text()
        assert (await action_response.json())["code"] == "request_state_conflict"
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "approved"
        assert len(transport.create_calls) == 1
        assert transport.create_calls[0].target_path == path
        assert transport.probe_responses[path]["exists"] is True
    finally:
        await close_gateway(gw, client)


async def test_grant_and_activation_never_create_missing_source(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        def missing(path: str) -> dict:
            return {
                **transport.default_probe(path),
                "exists": False,
                "is_directory": False,
                "canonical_path": None,
                "code": "data_source_missing",
                "parent_canonical_path": "/project",
                "parent_exists": True,
                "parent_is_directory": True,
                "parent_writable": True,
            }

        transport.probe_responses["/project/grant-missing"] = missing(
            "/project/grant-missing"
        )
        grant = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/project/grant-missing",
                "access": "ro",
            },
        )
        assert grant.status == 422, await grant.text()
        assert (await grant.json())["code"] == "data_source_missing"
        assert transport.create_calls == []

        grant = await admin_grant(
            transport,
            client,
            path="/project/activation-missing",
            access="ro",
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "activation-no-create",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "activation-no-create-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.probe_responses["/project/activation-missing"] = missing(
            "/project/activation-missing"
        )
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert denied[0]["reason_code"] == "data_source_missing"
        assert transport.create_calls == []
    finally:
        await close_gateway(gw, client)


async def test_rw_approval_and_grant_require_writable_final_directory(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        transport.probe_responses["/project/readable-only"] = {
            **transport.default_probe("/project/readable-only"),
            "readable": True,
            "writable": False,
            "mode": "0555",
        }

        async def pending(path: str, access: str, reason: str) -> str:
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": access,
                    "reason": reason,
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        # ro accepts a readable/searchable final directory without write access.
        rid = await pending("/project/readable-only", "ro", "ro-readable-only")
        ro = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert ro.status == 200, await ro.text()
        assert (await ro.json())["approved_access"] == "ro"

        # Bare rw approval inherits requested rw and rejects non-writable dir.
        rid = await pending("/project/readable-only", "rw", "rw-readable-only")
        rw = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert rw.status == 422, await rw.text()
        rw_body = await rw.json()
        assert rw_body["code"] == "data_source_unavailable"
        assert "writable" in rw_body["message"]

        # Explicit rw elevation on a ro request enforces writability too.
        rid = await pending(
            "/project/readable-only", "ro", "ro-elevated-readable-only"
        )
        elevated = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"access": "rw"},
        )
        assert elevated.status == 422, await elevated.text()
        assert (await elevated.json())["code"] == "data_source_unavailable"

        # Explicit ro approval of a rw request keeps ro behavior.
        rid = await pending(
            "/project/readable-only", "rw", "rw-downgraded-readable-only"
        )
        downgraded = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"access": "ro"},
        )
        assert downgraded.status == 200, await downgraded.text()
        assert (await downgraded.json())["approved_access"] == "ro"

        # Proactive rw grant rejects non-writable dir; ro grant accepts.
        rw_grant = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "bob",
                "path": "/project/readable-only",
                "access": "rw",
            },
        )
        assert rw_grant.status == 422, await rw_grant.text()
        rw_grant_body = await rw_grant.json()
        assert rw_grant_body["code"] == "data_source_unavailable"
        assert "writable" in rw_grant_body["message"]
        ro_grant = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "bob",
                "path": "/project/readable-only",
                "access": "ro",
            },
        )
        assert ro_grant.status == 200, await ro_grant.text()

        # Writable fixtures still approve rw normally.
        transport.probe_responses["/project/writable"] = {
            **transport.default_probe("/project/writable"),
            "writable": True,
            "mode": "0755",
        }
        rid = await pending("/project/writable", "rw", "rw-writable")
        writable = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert writable.status == 200, await writable.text()
        assert (await writable.json())["approved_access"] == "rw"
    finally:
        await close_gateway(gw, client)


# ---------------------------------------------------------------------------
# Capability/status advertising and alias projection
# ---------------------------------------------------------------------------


async def test_data_capability_status_and_alias_hiding(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        status = await client.get("/v1/targets/site", headers=auth("tok-admin"))
        assert status.status == 200
        status_body = await status.json()
        assert status_body["data"]["supported"] is True
        assert status_body["data"]["job_kinds"] == ["private", "shared"]
        caps = await client.get(
            "/v1/targets/site/slurm-capabilities", headers=auth("tok-admin")
        )
        caps_body = await caps.json()
        assert caps_body["data"]["mounts"] is True
        assert (
            caps_body["helper_protocol_capabilities"]["data_mounts_v1"]
            is True
        )
        assert (
            caps_body["helper_protocol_capabilities"]["data_source_create_v1"]
            is True
        )
        assert (
            caps_body["helper_protocol_capabilities"]["placement_overrides_v1"]
            is True
        )
        transport.data_source_create_v1 = False
        caps_no_create = await client.get(
            "/v1/targets/site/slurm-capabilities", headers=auth("tok-admin")
        )
        assert (
            (await caps_no_create.json())["helper_protocol_capabilities"][
                "data_source_create_v1"
            ]
            is False
        )
        transport.data_source_create_v1 = True
        transport.data_mounts_v1 = False
        caps_old = await client.get(
            "/v1/targets/site/slurm-capabilities", headers=auth("tok-admin")
        )
        assert (await caps_old.json())["data"]["mounts"] is False
        transport.data_mounts_v1 = True

        # Install a granted preset alias for an alias-only client.
        snapshot = gw._policy_snapshot()
        defs = presets.parse_preset_definitions_v2(
            {
                "site-short": {
                    "target": "site",
                    "queue": "q1",
                    "environment": "dev",
                }
            },
            real_target_names=frozenset(snapshot.config.targets),
        )
        grant_map = {
            ("aliasonly", "site-short"): presets.PresetGrant(
                "aliasonly",
                "site-short",
                1,
                "clients.aliasonly.presets.site-short",
            )
        }
        policy = presets.resolve_preset_policy(snapshot, defs, grant_map)
        object.__setattr__(snapshot, "presets", policy)
        gw.policy_snapshot = snapshot

        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-aliasonly"),
            json={
                "target": "site-short",
                "path": "/project/alias",
                "access": "ro",
                "reason": "alias",
            },
        )
        assert created.status == 200, await created.text()
        req = await created.json()
        assert req["target"] == "site-short"
        assert req["requested_selector"] == "site-short"
        rid = req["request_id"]
        approved = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200, await approved.text()
        admin_view = await approved.json()
        assert admin_view["target"] == "site"
        assert admin_view["physical_target"] == "site"
        assert admin_view["grant"]["target"] == "site"
        assert admin_view["grant"]["physical_target"] == "site"
        owner_view = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-aliasonly")
        )
        owner_body = await owner_view.json()
        assert owner_body["target"] == "site-short"
        assert "physical_target" not in owner_body
        assert owner_body["grant"]["target"] == "site-short"
        assert "physical_target" not in owner_body["grant"]
        owner_list = await client.get(
            "/v1/data/requests?status=all", headers=auth("tok-aliasonly")
        )
        assert owner_list.status == 200
        owner_items = (await owner_list.json())["items"]
        owner_item = next(
            item for item in owner_items if item["request_id"] == rid
        )
        assert owner_item["target"] == "site-short"
        assert "physical_target" not in owner_item
        assert owner_item["grant"]["target"] == "site-short"
        assert "physical_target" not in owner_item["grant"]
        admin_list = await client.get(
            "/v1/data/requests?status=all&for_client=aliasonly",
            headers=auth("tok-admin"),
        )
        assert admin_list.status == 200
        admin_item = next(
            item
            for item in (await admin_list.json())["items"]
            if item["request_id"] == rid
        )
        assert admin_item["target"] == "site"
        assert admin_item["physical_target"] == "site"
        assert admin_item["grant"]["target"] == "site"
        assert admin_item["grant"]["physical_target"] == "site"
        pending_alias = await client.post(
            "/v1/data/requests",
            headers=auth("tok-aliasonly"),
            json={
                "target": "site-short",
                "path": "/project/alias-cancel",
                "access": "ro",
                "reason": "alias cancel",
            },
        )
        assert pending_alias.status == 200, await pending_alias.text()
        pending_alias_id = (await pending_alias.json())["request_id"]
        cancelled_alias = await client.post(
            f"/v1/data/requests/{pending_alias_id}/cancel",
            headers=auth("tok-aliasonly"),
            json={"reason": "not needed"},
        )
        assert cancelled_alias.status == 200, await cancelled_alias.text()
        cancelled_alias_body = await cancelled_alias.json()
        assert cancelled_alias_body["target"] == "site-short"
        assert "physical_target" not in cancelled_alias_body
        assert cancelled_alias_body["grant"] is None
        grants = await client.get(
            "/v1/data/grants", headers=auth("tok-aliasonly")
        )
        assert grants.status == 200
        grant_items = (await grants.json())["items"]
        assert grant_items
        assert grant_items[0]["target"] == "site-short"
        resources = await client.get(
            "/v1/data/resources?target=site-short",
            headers=auth("tok-aliasonly"),
        )
        assert resources.status == 200
        res_items = (await resources.json())["items"]
        assert res_items[0]["target"] == "site-short"
        # Alias-only client cannot address the hidden physical target directly.
        hidden = await client.get(
            "/v1/data/resources?target=site",
            headers=auth("tok-aliasonly"),
        )
        assert hidden.status == 404
    finally:
        await close_gateway(gw, client)


async def test_admin_data_request_resolves_preset_alias_without_grant(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        install_preset_alias(
            gw,
            alias="site-short",
            target="site",
            queue="q1",
            environment="dev",
            client_id="aliasonly",
        )
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-admin"),
            json={
                "target": "site-short",
                "path": "/project/admin-alias",
                "access": "ro",
                "reason": "admin alias",
            },
        )
        assert created.status == 200, await created.text()
        req = await created.json()
        assert req["target"] == "site"
        assert req["physical_target"] == "site"
        assert req["requested_selector"] == "site-short"
    finally:
        await close_gateway(gw, client)


# ---------------------------------------------------------------------------
# Preview/start propagation, capability gates and idempotency
# ---------------------------------------------------------------------------


async def test_preview_start_private_and_capability_gates(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant_a = await admin_grant(
            transport, client, path="/project/input", access="ro"
        )
        grant_b = await admin_grant(
            transport, client, path="/project/output", access="rw"
        )
        handle_a = grant_a["handle"]
        handle_b = grant_b["handle"]
        probes_before = len(transport.probe_calls)

        preview = await client.post(
            "/v1/targets/site/preview",
            headers=auth("tok-alice"),
            json={
                "kind": "private",
                "queue": "q1",
                "environment": "dev",
                "data_handles": [handle_b, handle_a],
            },
        )
        assert preview.status == 200, await preview.text()
        pbody = await preview.json()
        assert pbody["data_handles"] == sorted([handle_a, handle_b])
        assert [m["handle"] for m in pbody["data_mounts"]] == sorted(
            [handle_a, handle_b]
        )
        assert all(
            m["availability"] == "unchecked" for m in pbody["data_mounts"]
        )
        assert len(transport.probe_calls) == probes_before
        assert not transport.submits

        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "run-1",
                "data_handles": [handle_b, handle_a],
            },
        )
        assert start.status == 200, await start.text()
        job = await start.json()
        assert job["data_handles"] == sorted([handle_a, handle_b])
        assert len(job["data_mounts"]) == 2
        assert all(
            m["availability"] == "unchecked" for m in job["data_mounts"]
        )
        assert len(transport.submits) == 1
        submit_kwargs = transport.submit_calls[0]
        assert submit_kwargs["data_mounts"]["shared"] is False
        assert submit_kwargs["data_mounts"]["handles"] == sorted(
            [handle_a, handle_b]
        )
        assert submit_kwargs["data_mounts"]["audience"] == []
        assert [
            m["handle"] for m in submit_kwargs["data_mounts"]["mounts"]
        ] == sorted([handle_a, handle_b])
        settings = submit_kwargs["settings"]
        assert settings["COMPUTEMCP_DEPLOYMENT_GENERATION"] == "0"
        assert "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" in settings
        record = gw.job_store.load_record(job["job_id"])
        assert record.schema_version == 6
        assert record.data_handles == tuple(sorted([handle_a, handle_b]))
        assert record.deployment_identity["data_plan_digest"] == (
            record.data_plan_digest
        )

        # Reordered identical selection reuses the request id; changed mounts conflict.
        replay = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "run-1",
                "data_handles": [handle_a, handle_b],
            },
        )
        assert replay.status == 200
        assert (await replay.json())["job_id"] == job["job_id"]
        conflict = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "run-1",
                "data_handles": [handle_a],
            },
        )
        assert conflict.status == 409
        assert (await conflict.json())["code"] == "request_id_conflict"

        # Headless cwd may be inside the selected mount destination.
        headless = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "run-headless",
                "run_mode": "headless",
                "command": ["true"],
                "cwd": "/project/input",
                "data_handles": [handle_a],
            },
        )
        assert headless.status == 200, await headless.text()

        # Old helper rejects nonempty selections and never receives baseline changes.
        transport.data_mounts_v1 = False
        missing_cap = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "run-old-helper",
                "data_handles": [handle_a],
            },
        )
        assert missing_cap.status == 409
        assert (await missing_cap.json())["code"] == "data_capability_missing"
        before_submits = len(transport.submits)
        baseline = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "run-baseline",
            },
        )
        assert baseline.status == 200, await baseline.text()
        assert len(transport.submits) == before_submits + 1
        base_kwargs = transport.submit_calls[-1]
        assert "data_mounts" not in base_kwargs
        assert "COMPUTEMCP_DEPLOYMENT_GENERATION" not in base_kwargs["settings"]
        assert "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" not in base_kwargs["settings"]
        assert "data_handles" not in (await baseline.json())
    finally:
        await close_gateway(gw, client)


# ---------------------------------------------------------------------------
# Shared jobs: audience intersection, reuse, access guards and revocation
# ---------------------------------------------------------------------------


async def test_shared_audience_intersection_reuse_conflict_and_guards(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        # Same resource for A/B/C: A rw, B rw, C ro => effective shared mode ro.
        ga = await admin_grant(
            transport, client, for_client="alice", path="/shared/data", access="rw"
        )
        gb = await admin_grant(
            transport, client, for_client="bob", path="/shared/data", access="rw"
        )
        gc = await admin_grant(
            transport, client, for_client="carol", path="/shared/data", access="ro"
        )
        assert ga["handle"] == gb["handle"] == gc["handle"]
        assert ga["grant_id"] != gb["grant_id"]
        handle = ga["handle"]

        preview = await client.post(
            "/v1/targets/site/preview",
            headers=auth("tok-alice"),
            json={
                "kind": "shared",
                "queue": "q1",
                "environment": "dev",
                "data_handles": [handle],
            },
        )
        assert preview.status == 200, await preview.text()
        pbody = await preview.json()
        assert pbody["data_mounts"][0]["access"] == "ro"
        assert pbody["data_mounts"][0]["grant_id"] == ga["grant_id"]
        assert pbody["planned"]["data_mounts"][0]["grant_id"] == ga["grant_id"]

        bob_preview = await client.post(
            "/v1/targets/site/preview",
            headers=auth("tok-bob"),
            json={
                "kind": "shared",
                "queue": "q1",
                "environment": "dev",
                "data_handles": [handle],
            },
        )
        assert bob_preview.status == 200, await bob_preview.text()
        bpreview = await bob_preview.json()
        assert bpreview["data_mounts"][0]["grant_id"] == gb["grant_id"]
        assert bpreview["planned"]["data_mounts"][0]["grant_id"] == gb["grant_id"]

        start = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={"environment": "dev", "data_handles": [handle]},
        )
        assert start.status == 200, await start.text()
        shared_job = await start.json()
        job_id = shared_job["job_id"]
        job = shared_job["job"]
        assert job["data_mounts"][0]["access"] == "ro"
        assert job["data_mounts"][0]["grant_id"] == ga["grant_id"]
        shared_submit = [
            call
            for call in transport.submit_calls
            if call.get("data_mounts")
            and call["data_mounts"].get("shared") is True
        ][-1]
        assert shared_submit["data_mounts"]["handles"] == [handle]
        assert shared_submit["data_mounts"]["audience"] == [
            "alice",
            "bob",
            "carol",
        ]
        record = gw.job_store.load_record(job_id)
        assert record.kind == "shared"
        assert record.data_audience == ("alice", "bob", "carol")
        assert record.data_audience_grants
        assert jobs.shared_client_attached(record, "alice")

        # Bob reuses via exact selection and sees his own grant identity only.
        reuse = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-bob"),
            json={"environment": "dev", "data_handles": [handle]},
        )
        assert reuse.status == 200, await reuse.text()
        reuse_body = await reuse.json()
        assert reuse_body["job_id"] == job_id
        assert reuse_body["job"]["data_mounts"][0]["grant_id"] == gb["grant_id"]
        assert jobs.shared_client_attached(
            gw.job_store.load_record(job_id), "bob"
        )

        # Empty/different selection conflicts and never replaces the job.
        mismatch = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-bob"),
            json={"environment": "dev"},
        )
        assert mismatch.status == 409
        assert (await mismatch.json())["code"] == "shared_profile_conflict"

        # Jobless operations require a prior attach ledger entry.
        carol_exec = await client.post(
            "/v1/exec",
            headers=auth("tok-carol"),
            json={"target": "site", "command": "true"},
        )
        assert carol_exec.status == 409
        assert (await carol_exec.json())["code"] == "shared_data_access_conflict"
        # Explicit job-id access establishes the attach after authorization.
        carol_status = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("tok-carol")
        )
        assert carol_status.status == 200, await carol_status.text()
        assert jobs.shared_client_attached(
            gw.job_store.load_record(job_id), "carol"
        )
        # Carol's explicit job view also shows Carol's grant ID.
        assert (await carol_status.json())["data_mounts"][0]["grant_id"] == [
            gc["grant_id"]
        ][0]
        # After attach, jobless resolution passes the data guard (then fails on
        # the not-ready job state rather than on shared data access).
        session_jobless = await client.post(
            "/v1/sessions",
            headers=auth("tok-carol"),
            json={"target": "site", "job_id": "job-" + "0" * 32},
        )
        # Explicit foreign/unknown id stays indistinguishable 404.
        assert session_jobless.status == 404

        # Bob jobless exec before any jobless attach? Bob reused selection so
        # attach exists; jobless resolution reaches job-not-ready instead.
        bob_exec = await client.post(
            "/v1/exec",
            headers=auth("tok-bob"),
            json={"target": "site", "command": "true"},
        )
        assert bob_exec.status != 404
        assert "shared data access" not in (await bob_exec.text())

        # Newly granted shared-use client without data grants gains no access
        # through the existing container (and the audience change also blocks
        # further reuse).
        raw_with_dave = make_raw(tmp_path)
        raw_with_dave["clients"]["dave"] = {
            "token": "tok-dave",
            "access": {
                "site": {
                    "max-jobs": 8,
                    "queues": {
                        "q1": {
                            "environments": ["dev"],
                            "max-jobs": 8,
                            "shared-use": True,
                        }
                    },
                }
            },
        }
        await gw.apply_config(parse_config(raw_with_dave))
        dave_status = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("tok-dave")
        )
        assert dave_status.status == 409
        assert (await dave_status.json())["code"] == "shared_data_access_conflict"
        dave_list = await client.get(
            "/v1/jobs?target=site", headers=auth("tok-dave")
        )
        assert all(
            item["job_id"] != job_id
            for item in (await dave_list.json())["jobs"]
        )

        # Revoking one audience grant denies reuse and all shared access paths.
        revoke = await client.post(
            f"/v1/data/grants/{gc['grant_id']}/revoke",
            headers=auth("tok-carol"),
            json={"reason": "left project"},
        )
        assert revoke.status == 200, await revoke.text()
        rbody = await revoke.json()
        assert rbody["grant"]["state"] == "revoked"
        assert "notice" in rbody
        assert "affected" in rbody
        denied = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("tok-alice")
        )
        assert denied.status == 409
        assert (await denied.json())["code"] == "shared_data_access_conflict"
        reuse_after = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={"environment": "dev", "data_handles": [handle]},
        )
        assert reuse_after.status == 409
        assert (await reuse_after.json())["code"] == "shared_profile_conflict"
        # Other users' work was not cancelled.
        current = gw.job_store.load_record(job_id)
        assert current.state != jobs.TERMINAL
    finally:
        await close_gateway(gw, client)


async def test_session_list_hides_shared_job_session_after_data_access_invalidates(
    tmp_path,
):
    from compute_mcp.ssh_backend import ManagedSession

    gw, transport, client = await make_gateway(tmp_path)
    try:
        grants = {}
        for name in ("alice", "bob", "carol"):
            grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/session-list",
                access="ro",
            )
        handle = grants["alice"]["handle"]
        start = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={"environment": "dev", "data_handles": [handle]},
        )
        assert start.status == 200, await start.text()
        shared_job_id = (await start.json())["job_id"]
        private = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "visible-session-job",
            },
        )
        assert private.status == 200, await private.text()
        visible_job_id = (await private.json())["job_id"]

        revoke = await client.post(
            f"/v1/data/grants/{grants['carol']['grant_id']}/revoke",
            headers=auth("tok-carol"),
            json={"reason": "left"},
        )
        assert revoke.status == 200, await revoke.text()

        # Simulate PTY sessions left behind after the shared-job data
        # eligibility changed; the private-job session stays visible.
        for session_id, job_id in (
            ("visible-session", visible_job_id),
            ("hidden-session", shared_job_id),
        ):
            gw.sessions._sessions[session_id] = ManagedSession(
                id=session_id,
                client_id="alice",
                target="site",
                process=object(),
                created_at=0.0,
                last_activity=0.0,
                job_id=job_id,
            )

        listed = await client.get("/v1/sessions", headers=auth("tok-alice"))
        assert listed.status == 200, await listed.text()
        sessions = (await listed.json())["sessions"]
        assert [item["session_id"] for item in sessions] == [
            "visible-session"
        ]

        # Single-session endpoints still report the data-access conflict.
        single = await client.get(
            "/v1/sessions/hidden-session", headers=auth("tok-alice")
        )
        assert single.status == 409, await single.text()
        assert (await single.json())["code"] == "shared_data_access_conflict"
    finally:
        await close_gateway(gw, client)


# ---------------------------------------------------------------------------
# Revocation effects and startup activation coordinator
# ---------------------------------------------------------------------------


def test_revocation_matches_private_jobs_by_frozen_grant_id():
    from compute_mcp import gateway_data as gd

    handle = "data_" + "a" * 16
    retargeted_handle = "data_" + "b" * 16
    old_grant_id = "dgrant_" + "1" * 16
    new_grant_id = "dgrant_" + "2" * 16

    def make_record(grant_id: str, job_handle: str):
        mount = {
            "handle": job_handle,
            "grant_id": grant_id,
            "native_path": "/project/data",
            "mount_path": "/project/data",
            "access": "ro",
            "resource_revision": 1,
            "grant_revision": 1,
        }
        return jobs.JobRecord(
            job_id=jobs.new_job_id(),
            request_id="req-" + grant_id[-4:] + job_handle[-4:],
            owner_client_id="alice",
            target="site",
            kind="private",
            state="ready",
            schema_version=6,
            data_handles=(job_handle,),
            data_mounts=(mount,),
            data_plan_digest="sha256:" + "1" * 64,
            data_activated_at=10.0,
            auth_verified=True,
            node="n1",
            container_endpoint="127.0.0.1:2222",
            relay_endpoint="127.0.0.1:3333",
        )

    old_job = make_record(old_grant_id, handle)
    new_job = make_record(new_grant_id, handle)
    # The grant keeps its ID while create_grant retargets it to a new handle.
    retargeted_job = make_record(old_grant_id, retargeted_handle)

    class Store:
        def scan(self):
            return (old_job, new_job, retargeted_job)

    gw = SimpleNamespace(
        job_store=Store(), jobs=None, _data_access=lambda: None
    )
    old_grant = SimpleNamespace(
        grant_id=old_grant_id, client="alice", resource_id=handle
    )
    new_grant = SimpleNamespace(
        grant_id=new_grant_id, client="alice", resource_id=handle
    )
    affected_old, _ = gd.revoked_job_effects(gw, old_grant)
    assert affected_old["running"] == sorted(
        [old_job.job_id, retargeted_job.job_id]
    )
    affected_new, _ = gd.revoked_job_effects(gw, new_grant)
    assert affected_new["running"] == [new_job.job_id]


async def test_revocation_effect_classification_and_private_running_retention(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/run", access="ro"
        )
        handle = grant["handle"]
        queued = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "queued-1",
                "data_handles": [handle],
            },
        )
        queued_id = (await queued.json())["job_id"]
        inflight = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "inflight-1",
                "data_handles": [handle],
            },
        )
        inflight_id = (await inflight.json())["job_id"]
        running = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "running-1",
                "data_handles": [handle],
            },
        )
        running_id = (await running.json())["job_id"]
        # Mark one activated-in-flight and one running/ready.
        gw.job_store.mutate_record(
            inflight_id,
            expected_revision=None,
            mutate=lambda current: jobs.dataclasses.replace(
                current, data_activated_at=time.time()
            )
            if False
            else current,
            now=time.time(),
        )
        # Use dataclasses.replace via a small helper mutation.
        import dataclasses

        gw.job_store.mutate_record(
            inflight_id,
            expected_revision=None,
            mutate=lambda current: dataclasses.replace(
                current, state="starting", data_activated_at=10.0
            ),
            now=time.time(),
        )
        gw.job_store.mutate_record(
            running_id,
            expected_revision=None,
            mutate=lambda current: dataclasses.replace(
                current,
                state="ready",
                data_activated_at=10.0,
                auth_verified=True,
                node="n1",
                container_endpoint="127.0.0.1:2222",
                relay_endpoint="127.0.0.1:3333",
            ),
            now=time.time(),
        )

        revoke = await client.post(
            f"/v1/data/grants/{grant['grant_id']}/revoke",
            headers=auth("tok-alice"),
            json={"reason": "done"},
        )
        assert revoke.status == 200, await revoke.text()
        body = await revoke.json()
        affected = body["affected"]
        assert queued_id in affected["queued"]
        assert inflight_id in affected["in_flight"]
        assert running_id in affected["running"]
        assert "retain" in body["notice"] or "keep" in body["notice"]
        # Running private job keeps its frozen mounts and is not cancelled.
        record = gw.job_store.load_record(running_id)
        assert record.state != jobs.TERMINAL
        assert record.data_mounts
        assert not any(call for call in transport.activate_calls)
        # Future submissions with the revoked handle fail closed.
        rejected = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "after-revoke",
                "data_handles": [handle],
            },
        )
        assert rejected.status == 409
        assert (await rejected.json())["code"] == "data_grant_revoked"
    finally:
        await close_gateway(gw, client)


async def test_activation_rejects_non_writable_rw_source(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/act-rw", access="rw"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "act-rw-readonly",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "rw-readonly-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.probe_responses["/project/act-rw"] = {
            **transport.default_probe("/project/act-rw"),
            "readable": True,
            "writable": False,
            "mode": "0555",
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert denied[0]["reason_code"] == "data_source_unavailable"
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].reason_code == "data_source_unavailable"
        assert gw.job_store.load_record(job_id).data_activated_at is None
    finally:
        await close_gateway(gw, client)


@pytest.mark.parametrize("failure", ["timeout", "transport", "status"])
async def test_activation_transient_probe_failure_is_deferred(tmp_path, failure):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/act-probe-transient", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "act-probe-transient",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "probe-transient-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        service = gw._data_access()
        transport.probe_fail = failure
        deferred = await gw.process_data_activations_once()
        assert deferred == []
        assert transport.activate_calls == []
        assert service.stored_activation_decision(job_id) is None
        assert gw.job_store.load_record(job_id).data_activated_at is None

        transport.probe_fail = None
        retried = await gw.process_data_activations_once()
        assert retried and retried[0]["outcome"] == "activated"
        assert transport.activate_calls[-1].allowed is True
        assert gw.job_store.load_record(job_id).data_activated_at is not None
        stored = service.stored_activation_decision(job_id)
        assert stored is not None and stored.allowed is True
    finally:
        await close_gateway(gw, client)


async def test_activation_monitor_allow_deny_restart_and_timeout(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/act", access="ro"
        )
        handle = grant["handle"]
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "act-1",
                "data_handles": [handle],
            },
        )
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        nonce = "nonce-allow-1"
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": nonce,
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }

        # First activation send times out: no activation recorded, retry is safe.
        transport.activate_fail = "timeout"
        first = await gw.process_data_activations_once()
        assert first and first[0]["outcome"] == "error"
        assert gw.job_store.load_record(job_id).data_activated_at is None
        assert transport.activate_calls

        # Retry resends the identical persisted one-use decision.
        first_decision = transport.activate_calls[0]
        transport.activate_fail = None
        second = await gw.process_data_activations_once()
        assert second and second[0]["outcome"] == "activated"
        assert len(transport.activate_calls) == 2
        resent = transport.activate_calls[1]
        assert resent.job_id == first_decision.job_id
        assert resent.nonce == first_decision.nonce
        assert resent.plan_digest == first_decision.plan_digest
        assert resent.allowed is True
        activated = gw.job_store.load_record(job_id)
        assert activated.data_activated_at is not None
        view = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("tok-alice")
        )
        view_body = await view.json()
        assert view_body["data_mounts"][0]["availability"] == "verified_at_start"

        # Already activated jobs are not re-observed/reselected.
        calls = len(transport.activate_calls)
        assert await gw.process_data_activations_once() == []
        assert len(transport.activate_calls) == calls

        # A mismatched digest/nonce request is denied and never activates.
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "act-2",
                "data_handles": [handle],
            },
        )
        job2 = (await start2.json())["job_id"]
        record2 = gw.job_store.load_record(job2)
        transport.pending_activation = {
            "job_id": job2,
            "deployment_generation": record2.generation,
            "nonce": "bad-digest",
            "plan_digest": "sha256:" + "0" * 64,
            "target": "site",
            "shared": False,
            "handles": list(record2.data_handles),
            "requested_at": time.time(),
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].reason_code == "data_access_denied"
        assert gw.job_store.load_record(job2).data_activated_at is None

        # Revocation before activation blocks startup with a denied decision.
        start3 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "act-3",
                "data_handles": [handle],
            },
        )
        assert start3.status == 200, await start3.text()
        job3 = (await start3.json())["job_id"]
        record3 = gw.job_store.load_record(job3)
        transport.pending_activation = {
            "job_id": job3,
            "deployment_generation": record3.generation,
            "nonce": "revoked-nonce",
            "plan_digest": record3.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record3.data_handles),
            "requested_at": time.time(),
        }
        revoke = await client.post(
            f"/v1/data/grants/{grant['grant_id']}/revoke",
            headers=auth("tok-alice"),
            json={},
        )
        assert revoke.status == 200
        blocked = await gw.process_data_activations_once()
        assert blocked and blocked[0]["outcome"] == "denied"
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].reason_code == "data_grant_revoked"
        assert gw.job_store.load_record(job3).data_activated_at is None
    finally:
        await close_gateway(gw, client)


async def test_activation_retry_reevaluates_revocation_and_source_failure(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/retry-revoke", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "retry-revoke",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "retry-revoke-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.activate_fail = "timeout"
        first = await gw.process_data_activations_once()
        assert first and first[0]["outcome"] == "error"
        service = gw._data_access()
        stored = service.stored_activation_decision(job_id)
        assert stored is not None and stored.allowed is True

        # Revocation inside the retry window must not replay the allowed decision.
        revoke = await client.post(
            f"/v1/data/grants/{grant['grant_id']}/revoke",
            headers=auth("tok-alice"),
            json={},
        )
        assert revoke.status == 200
        transport.activate_fail = None
        retry = await gw.process_data_activations_once()
        denied = [item for item in retry if item["job_id"] == job_id]
        assert denied and denied[0]["outcome"] == "denied"
        assert denied[0]["reason_code"] == "data_grant_revoked"
        job_calls = [
            call for call in transport.activate_calls if call.job_id == job_id
        ]
        assert len(job_calls) == 2
        assert job_calls[0].allowed is True
        assert job_calls[-1].allowed is False
        assert job_calls[-1].reason_code == "data_grant_revoked"
        assert gw.job_store.load_record(job_id).data_activated_at is None
        stored = service.stored_activation_decision(job_id)
        assert stored is not None and stored.allowed is False

        # A source-failure retry must also replace a persisted allowed decision
        # instead of auditing rejected while sending allowed to the helper.
        grant2 = await admin_grant(
            transport, client, path="/project/retry-source", access="ro"
        )
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "retry-source",
                "data_handles": [grant2["handle"]],
            },
        )
        assert start2.status == 200, await start2.text()
        job2 = (await start2.json())["job_id"]
        record2 = gw.job_store.load_record(job2)
        transport.pending_activation = {
            "job_id": job2,
            "deployment_generation": record2.generation,
            "nonce": "retry-source-nonce",
            "plan_digest": record2.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record2.data_handles),
            "requested_at": time.time(),
        }
        transport.activate_fail = "timeout"
        failed = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job2 and item["outcome"] == "error"
            for item in failed
        )
        transport.probe_responses["/project/retry-source"] = {
            **transport.default_probe("/project/retry-source"),
            "exists": False,
            "is_directory": False,
            "code": "data_source_missing",
        }
        transport.activate_fail = None
        source_retry = await gw.process_data_activations_once()
        source_denied = [
            item for item in source_retry if item["job_id"] == job2
        ]
        assert source_denied and source_denied[0]["outcome"] == "denied"
        assert source_denied[0]["reason_code"] == "data_source_missing"
        job2_calls = [
            call for call in transport.activate_calls if call.job_id == job2
        ]
        assert len(job2_calls) == 2
        assert job2_calls[0].allowed is True
        assert job2_calls[-1].allowed is False
        assert job2_calls[-1].reason_code == "data_source_missing"
        assert gw.job_store.load_record(job2).data_activated_at is None
        stored2 = service.stored_activation_decision(job2)
        assert stored2 is not None and stored2.allowed is False
    finally:
        await close_gateway(gw, client)


async def test_activation_reactivates_after_requeue_with_fresh_nonce(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/requeue", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "requeue-1",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        first_request = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "nonce-attempt-1",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.pending_activation = first_request
        first = await gw.process_data_activations_once()
        assert first and first[0]["outcome"] == "activated"
        assert gw.job_store.load_record(job_id).data_activated_at is not None
        assert len(transport.activate_calls) == 1

        # The already activated request is not resent.
        assert await gw.process_data_activations_once() == []
        assert len(transport.activate_calls) == 1

        # Slurm requeue re-runs the gate on the same job with a fresh nonce.
        transport.pending_activation = {
            **first_request,
            "nonce": "nonce-attempt-2",
            "requested_at": time.time() + 1.0,
        }
        second = await gw.process_data_activations_once()
        assert second and second[0]["outcome"] == "activated"
        assert len(transport.activate_calls) == 2
        reactivated = transport.activate_calls[-1]
        assert reactivated.nonce == "nonce-attempt-2"
        assert reactivated.allowed is True
        assert reactivated.plan_digest == record.data_plan_digest
        assert gw.job_store.load_record(job_id).data_activated_at is not None

        # The new attempt is one-use as well.
        assert await gw.process_data_activations_once() == []
        assert len(transport.activate_calls) == 2

        # A superseded attempt request is rejected, never resurrected.
        transport.pending_activation = first_request
        stale = await gw.process_data_activations_once()
        assert stale and stale[0]["outcome"] == "error"
        assert stale[0]["reason_code"] == "request_state_conflict"
        assert len(transport.activate_calls) == 2
        assert gw.job_store.load_record(job_id).data_activated_at is not None
    finally:
        await close_gateway(gw, client)


async def test_activation_survives_ready_generation_bump_and_requeue(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/ready-generation", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "ready-generation-1",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        frozen_generation = record.generation
        assert (
            record.settings["COMPUTEMCP_DEPLOYMENT_GENERATION"]
            == str(frozen_generation)
        )
        first_request = {
            "job_id": job_id,
            "deployment_generation": frozen_generation,
            "nonce": "ready-generation-nonce-1",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.pending_activation = first_request
        first = await gw.process_data_activations_once()
        assert first and first[0]["outcome"] == "activated"
        assert transport.activate_calls[-1].allowed is True
        assert transport.activate_calls[-1].deployment_generation == (
            frozen_generation
        )

        # READY advances the connection-fencing generation while the frozen
        # settings and published request keep the submit-time generation.
        ready = await gw._ensure_jobs().mark_ready(
            job_id,
            node="n1",
            container_endpoint="127.0.0.1:2222",
            relay_endpoint="127.0.0.1:3333",
            generation=frozen_generation + 1,
        )
        assert ready.state == jobs.READY
        assert ready.generation == frozen_generation + 1

        # The accepted decision and marker survive the READY bump without a
        # repeated denial or DATA_ACTIVATE RPC.
        calls_before = len(transport.activate_calls)
        assert await gw.process_data_activations_once() == []
        assert len(transport.activate_calls) == calls_before
        current = gw.job_store.load_record(job_id)
        assert current.data_activated_at is not None
        stored = gw._data_access().stored_activation_decision(job_id)
        assert stored is not None
        assert stored.allowed is True
        assert stored.nonce == "ready-generation-nonce-1"

        # A Slurm requeue after READY with a fresh nonce and the same frozen
        # generation is activated.
        transport.pending_activation = {
            **first_request,
            "nonce": "ready-generation-nonce-2",
            "requested_at": time.time() + 1.0,
        }
        requeued = await gw.process_data_activations_once()
        assert requeued and requeued[0]["outcome"] == "activated"
        assert len(transport.activate_calls) == calls_before + 1
        reactivated = transport.activate_calls[-1]
        assert reactivated.allowed is True
        assert reactivated.nonce == "ready-generation-nonce-2"
        assert reactivated.deployment_generation == frozen_generation
        assert gw.job_store.load_record(job_id).data_activated_at is not None

        # A request carrying a genuinely different generation is still denied,
        # even when it matches the live connection-fencing generation.
        transport.pending_activation = {
            **first_request,
            "deployment_generation": frozen_generation + 1,
            "nonce": "ready-generation-nonce-3",
            "requested_at": time.time() + 2.0,
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert denied[0]["reason_code"] == "data_access_denied"
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].nonce == (
            "ready-generation-nonce-3"
        )
        assert gw.job_store.load_record(job_id).data_activated_at is None
    finally:
        await close_gateway(gw, client)


async def test_activation_restart_window_clears_stale_marker_for_new_decision(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/restart-window", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "restart-window-1",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        first_request = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "restart-nonce-1",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.pending_activation = first_request
        first = await gw.process_data_activations_once()
        assert first and first[0]["outcome"] == "activated"
        first_marker = gw.job_store.load_record(job_id).data_activated_at
        assert first_marker is not None

        # Crash after persisting the allowed N2 decision, before the stale N1
        # marker is cleared or the N2 decision is sent.
        second_request = {
            **first_request,
            "nonce": "restart-nonce-2",
            "requested_at": time.time() + 1.0,
        }
        service = gw._data_access()
        allowed, second_decision = service.record_activation_request(
            DataActivationRequest.model_validate(second_request),
            authorized=True,
        )
        assert allowed is True and second_decision is not None
        assert gw.job_store.load_record(job_id).data_activated_at == first_marker
        transport.pending_activation = second_request
        restarted = await gw.process_data_activations_once()
        assert restarted and restarted[0]["outcome"] == "activated"
        assert transport.activate_calls[-1].nonce == "restart-nonce-2"
        assert transport.activate_calls[-1].allowed is True
        assert (
            gw.job_store.load_record(job_id).data_activated_at
            == second_decision.issued_at
        )

        # Crash after persisting a denied N3 decision must also clear the stale
        # N2 activation marker.
        third_request = {
            **second_request,
            "nonce": "restart-nonce-3",
            "requested_at": time.time() + 2.0,
        }
        denied_ok, denied_decision = service.record_activation_request(
            DataActivationRequest.model_validate(third_request),
            authorized=False,
            reason_code="data_access_denied",
        )
        assert denied_ok is False and denied_decision is not None
        assert (
            gw.job_store.load_record(job_id).data_activated_at
            == second_decision.issued_at
        )
        transport.pending_activation = third_request
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert transport.activate_calls[-1].nonce == "restart-nonce-3"
        assert transport.activate_calls[-1].allowed is False
        assert gw.job_store.load_record(job_id).data_activated_at is None
    finally:
        await close_gateway(gw, client)


async def test_activation_source_failure_and_shared_audience_denial(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        ga = await admin_grant(
            transport, client, for_client="alice", path="/shared/act", access="ro"
        )
        await admin_grant(
            transport, client, for_client="bob", path="/shared/act", access="ro"
        )
        await admin_grant(
            transport, client, for_client="carol", path="/shared/act", access="ro"
        )
        handle = ga["handle"]
        start = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={"environment": "dev", "data_handles": [handle]},
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "shared-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": True,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        # Route-visible source disappearance denies with the source code.
        transport.probe_responses["/shared/act"] = {
            **transport.default_probe("/shared/act"),
            "exists": False,
            "is_directory": False,
            "code": "data_source_missing",
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].reason_code == "data_source_missing"
        final = gw.job_store.load_record(job_id)
        assert final.data_activated_at is None
        assert final.state == jobs.TERMINAL
        assert final.terminal_reason is not None
        assert "data_source_missing" in final.terminal_reason
        assert transport.cancel_calls
        assert transport.create_calls == []
    finally:
        await close_gateway(gw, client)


async def test_revocation_closes_only_affected_client_shared_sessions(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grants = {}
        for client_name in ("alice", "bob", "carol"):
            grants[client_name] = await admin_grant(
                transport,
                client,
                for_client=client_name,
                path="/shared/sessions",
                access="ro",
            )
        handle = grants["alice"]["handle"]
        start = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={"environment": "dev", "data_handles": [handle]},
        )
        job_id = (await start.json())["job_id"]
        closed: list[str] = []

        async def fake_close(session_id, owner, reason="closed", recheck=None):
            closed.append(f"{owner}:{session_id}:{reason}")

        def fake_list(client_id, target=None, *, job_id=None):
            if client_id == "bob":
                return [{"session_id": "s-bob", "client": "bob"}]
            if client_id == "alice":
                return [{"session_id": "s-alice", "client": "alice"}]
            return []

        gw.sessions.list = fake_list
        gw.sessions.close = fake_close
        revoke = await client.post(
            f"/v1/data/grants/{grants['bob']['grant_id']}/revoke",
            headers=auth("tok-bob"),
            json={"reason": "left"},
        )
        assert revoke.status == 200, await revoke.text()
        body = await revoke.json()
        assert body["closed_shared_sessions"] == 1
        assert closed == ["bob:s-bob:data grant revoked"]
        assert body["affected"]["queued"] == [job_id] or job_id in (
            body["affected"]["queued"]
            + body["affected"]["in_flight"]
            + body["affected"]["running"]
        )
    finally:
        await close_gateway(gw, client)


async def test_data_audit_entries_exclude_tokens(tmp_path, caplog):
    import logging

    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    gw, transport, client = await make_gateway(tmp_path)
    try:
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/audit",
                "access": "ro",
                "reason": "audit",
            },
        )
        rid = (await created.json())["request_id"]
        approved = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200
        text = "\n".join(record.getMessage() for record in caplog.records)
        assert "slurm_audit" in text
        assert "tok-alice" not in text and "tok-admin" not in text
        assert rid in text
        audit_payloads = []
        for record in caplog.records:
            message = record.getMessage()
            if message.startswith("slurm_audit "):
                audit_payloads.append(json.loads(message.split(" ", 1)[1]))
        assert audit_payloads
        http_events = [
            payload
            for payload in audit_payloads
            if payload.get("operation") in ("data-request", "data-approve")
        ]
        assert http_events
        for payload in http_events:
            assert payload["event"] == "slurm_audit"
            assert payload["principal"] in ("alice", "admin")
            assert payload["http_status"] == 200
            assert payload.get("principal") != "gateway"
    finally:
        await close_gateway(gw, client)


async def test_data_audit_records_unauthenticated_and_early_denied_requests(
    tmp_path, caplog
):
    import logging

    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    gw, _transport, client = await make_gateway(tmp_path)
    try:
        def audit_for(cid):
            for record in caplog.records:
                message = record.getMessage()
                if not message.startswith("slurm_audit "):
                    continue
                payload = json.loads(message.split(" ", 1)[1])
                if payload.get("correlation_id") == cid:
                    return payload
            raise AssertionError(cid)

        unauth = await client.get(
            "/v1/data/requests",
            headers={"X-Correlation-ID": "c-data-unauth-list"},
        )
        assert unauth.status == 401
        audit = audit_for("c-data-unauth-list")
        assert audit["operation"] == "data-requests"
        assert audit["principal"] is None
        assert audit["outcome"] == "rejected"
        assert audit["code"] == "unauthorized"
        assert audit["http_status"] == 401

        unauth_action = await client.post(
            "/v1/data/requests/dreq_example/approve",
            headers={"X-Correlation-ID": "c-data-unauth-approve"},
            json={},
        )
        assert unauth_action.status == 401
        audit = audit_for("c-data-unauth-approve")
        assert audit["operation"] == "data-approve"
        assert audit["outcome"] == "rejected"

        denied = await client.post(
            "/v1/data/grants",
            headers={
                **auth("tok-alice"),
                "X-Correlation-ID": "c-data-denied-grant",
            },
            json={},
        )
        assert denied.status == 403
        audit = audit_for("c-data-denied-grant")
        assert audit["operation"] == "data-grants"
        assert audit["principal"] == "alice"
        assert audit["outcome"] == "rejected"
        assert audit["code"] == "data_access_denied"
        assert audit["http_status"] == 403
    finally:
        await close_gateway(gw, client)


async def test_internal_activation_audit_uses_distinct_event_and_http_audit_intact(
    tmp_path, caplog
):
    import logging

    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/audit-activation", access="ro"
        )
        handle = grant["handle"]
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "audit-activation",
                "data_handles": [handle],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "audit-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        results = await gw.process_data_activations_once()
        assert results and results[0]["outcome"] == "activated"

        activation_payloads = []
        slurm_payloads = []
        for item in caplog.records:
            message = item.getMessage()
            if message.startswith("data_activation_audit "):
                activation_payloads.append(json.loads(message.split(" ", 1)[1]))
            elif message.startswith("slurm_audit "):
                slurm_payloads.append(json.loads(message.split(" ", 1)[1]))
        assert activation_payloads
        event = activation_payloads[-1]
        assert event["event"] == "data_activation_audit"
        assert event["principal"] == "gateway"
        assert event["target"] == "site"
        assert event["operation"] == "data-activation"
        assert event["job_id"] == job_id
        assert "allowed" in event
        # No internal event masquerades as the HTTP slurm_audit contract.
        assert not any(
            payload.get("event") == "slurm_audit"
            and payload.get("principal") == "gateway"
            for payload in slurm_payloads
        )
        assert any(
            payload.get("event") == "slurm_audit"
            and payload.get("principal") == "alice"
            and payload.get("http_status") == 200
            and payload.get("operation") == "sbatch"
            for payload in slurm_payloads
        )
    finally:
        await close_gateway(gw, client)


async def test_baseline_submit_keeps_legacy_reserve_intent_hook_signature(tmp_path):
    """Regression: hooks wrapping the historical 5-kwarg reserve_intent signature."""
    gw, transport, client = await make_gateway(tmp_path)
    try:
        store = gw._ensure_jobs().store
        original = store.reserve_intent
        calls = {"count": 0}

        def hooked(snapshot, request, plan, *, now=None, settings_factory=None):
            calls["count"] += 1
            return original(
                snapshot,
                request,
                plan,
                now=now,
                settings_factory=settings_factory,
            )

        store.reserve_intent = hooked
        response = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "legacy-hook",
            },
        )
        assert response.status == 200, await response.text()
        assert calls["count"] == 1
        assert not transport.submit_calls[0].get("data_mounts")
    finally:
        await close_gateway(gw, client)


async def test_preview_offline_with_closed_route_and_submission_capability_gate(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        private_grant = await admin_grant(
            transport, client, path="/project/offline", access="ro"
        )
        shared_grants = {}
        for name in ("alice", "bob", "carol"):
            shared_grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/offline",
                access="ro",
            )
        handle = private_grant["handle"]
        shared_handle = shared_grants["alice"]["handle"]
        install_preset_alias(
            gw,
            alias="site-short",
            target="site",
            queue="q1",
            environment="dev",
            client_id="alice",
        )
        # Close the route and record that preview must not touch any remote op.
        gw.runtimes["site"].tunnel._alive = False
        probes_before = len(transport.probe_calls)
        capabilities_before = transport.capability_calls
        submits_before = len(transport.submits)

        previews = (
            (
                "/v1/targets/site/preview",
                {
                    "kind": "private",
                    "queue": "q1",
                    "environment": "dev",
                    "data_handles": [handle],
                },
                handle,
            ),
            (
                "/v1/targets/site/preview",
                {
                    "kind": "private",
                    "queue": "q1",
                    "environment": "dev",
                    "run_mode": "headless",
                    "command": ["true"],
                    "cwd": "/project/offline",
                    "data_handles": [handle],
                },
                handle,
            ),
            (
                "/v1/targets/site/preview",
                {
                    "kind": "shared",
                    "queue": "q1",
                    "environment": "dev",
                    "data_handles": [shared_handle],
                },
                shared_handle,
            ),
            (
                "/v1/targets/site-short/preview",
                {"data_handles": [handle]},
                handle,
            ),
        )
        for url, body, expected_handle in previews:
            resp = await client.post(url, headers=auth("tok-alice"), json=body)
            assert resp.status == 200, (url, await resp.text())
            payload = await resp.json()
            assert payload["data_handles"] == [expected_handle]
            assert payload["data_mounts"][0]["handle"] == expected_handle
            assert payload["data_mounts"][0]["availability"] == "unchecked"
        assert len(transport.probe_calls) == probes_before
        assert transport.capability_calls == capabilities_before
        assert len(transport.submits) == submits_before

        # Missing helper capability still fails closed on start/submit even
        # while the route is closed; handles are never silently dropped.
        transport.data_mounts_v1 = False
        for url, body in (
            (
                "/v1/targets/site/sbatch",
                {
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "closed-cap",
                    "data_handles": [handle],
                },
            ),
            (
                "/v1/targets/site-short/sbatch",
                {
                    "request_id": "closed-alias-cap",
                    "data_handles": [handle],
                },
            ),
            (
                "/v1/targets/site/shared",
                {"environment": "dev", "data_handles": [shared_handle]},
            ),
        ):
            resp = await client.post(url, headers=auth("tok-alice"), json=body)
            assert resp.status == 409, (url, await resp.text())
            assert (await resp.json())["code"] == "data_capability_missing"
        assert len(transport.submits) == submits_before
    finally:
        await close_gateway(gw, client)


async def test_protected_destinations_and_home_sources(tmp_path):
    raw = make_raw(tmp_path)
    raw["targets"]["site"]["container"]["host-home"] = "/home/alice"
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        # Newly aligned destination roots are rejected at approval and grant.
        for bad_dest in (
            "/computemcp-runtime",
            "/computemcp-runtime/run",
            "/libx32",
            "/libx32/lib",
        ):
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": "/project/dest-probe",
                    "access": "ro",
                    "reason": "need",
                },
            )
            rid = (await created.json())["request_id"]
            denied = await client.post(
                f"/v1/data/requests/{rid}/approve",
                headers=auth("tok-admin"),
                json={"mount_at": bad_dest},
            )
            assert denied.status == 409, (bad_dest, await denied.text())
            assert (await denied.json())["code"] == "mount_path_conflict"
            denied_grant = await client.post(
                "/v1/data/grants",
                headers=auth("tok-admin"),
                json={
                    "target": "site",
                    "for_client": "alice",
                    "path": "/project/dest-probe",
                    "access": "ro",
                    "mount_at": bad_dest,
                },
            )
            assert denied_grant.status == 409, (bad_dest, await denied_grant.text())
            assert (await denied_grant.json())["code"] == "mount_path_conflict"

        # Protected source roots also fail before probing.
        probes_before = len(transport.probe_calls)
        for bad_source in (
            "/computemcp-runtime",
            "/libx32",
            "/home/alice",
            "/home",
            "/home/alice/.ssh",
        ):
            resp = await client.post(
                "/v1/data/grants",
                headers=auth("tok-admin"),
                json={
                    "target": "site",
                    "for_client": "alice",
                    "path": bad_source,
                    "access": "rw",
                },
            )
            assert resp.status == 422, (bad_source, await resp.text())
            assert (await resp.json())["code"] == "data_source_protected"
        assert len(transport.probe_calls) == probes_before

        # A research subdirectory under the personal home is allowed when the
        # mode does not contradict the read-write home bind.
        allowed = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/home/alice/project",
                "access": "rw",
            },
        )
        assert allowed.status == 200, await allowed.text()
        # A read-only grant under the read-write home bind is contradictory.
        contradictory = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/home/alice/project-ro",
                "access": "ro",
            },
        )
        assert contradictory.status == 409, await contradictory.text()
        assert (await contradictory.json())["code"] == "mount_path_conflict"
    finally:
        await close_gateway(gw, client)


@pytest.mark.parametrize(
    "symbolic_root",
    ["$HOME", "~"],
)
async def test_symbolic_target_roots_support_approval_and_grants(
    tmp_path, symbolic_root
):
    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = (
        f"{symbolic_root}/computemcp/bundle"
    )
    raw["targets"]["site"]["container"]["host-home"] = (
        f"{symbolic_root}/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        gw.runtimes["site"].tunnel.deploy_dir = "/home/rosi/computemcp/bundle"

        async def pending(path="/project/input", access="ro"):
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": path,
                    "access": access,
                    "reason": "need",
                },
            )
            assert created.status == 200, await created.text()
            return (await created.json())["request_id"]

        # Bare approval inherits the absolute requested path and mode when
        # target layout roots use $HOME/~ spellings.
        rid = await pending()
        approved = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200, await approved.text()
        body = await approved.json()
        assert body["state"] == "approved"
        assert body["requested_path"] == "/project/input"
        assert body["approved_path"] == "/project/input"
        assert body["approved_access"] == "ro"
        assert body["grant_state"] == "active"

        # Explicit --path override remains valid and may elevate mode.
        rid = await pending()
        override = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"path": "/project/corrected", "access": "rw"},
        )
        assert override.status == 200, await override.text()
        obody = await override.json()
        assert obody["approved_path"] == "/project/corrected"
        assert obody["approved_access"] == "rw"

        # Relative explicit source override is rejected before any probe.
        probes_before = len(transport.probe_calls)
        rid = await pending()
        relative = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"path": "relative/path"},
        )
        assert relative.status == 400, await relative.text()
        assert (await relative.json())["code"] == "invalid_request"
        assert len(transport.probe_calls) == probes_before

        # Protected resolved host-home ancestors and symbolic deploy roots
        # still reject overlap before probing.
        for protected_source in (
            "/home/rosi",
            "/home/rosi/computemcp/bundle/input",
        ):
            rid = await pending(protected_source)
            overlap = await client.post(
                f"/v1/data/requests/{rid}/approve",
                headers=auth("tok-admin"),
                json={},
            )
            assert overlap.status == 422, await overlap.text()
            assert (await overlap.json())["code"] == "data_source_protected"
            assert len(transport.probe_calls) == probes_before

        # Canonical probe path entering a symbolic protected root must fail
        # closed after one probe (no symlink/canonical alias bypass).
        symlink_target = "/home/rosi/computemcp/bundle/input"
        transport.probe_responses["/project/symlink"] = {
            **transport.default_probe(symlink_target),
            "is_symlink": True,
            "canonical_path": symlink_target,
        }
        rid = await pending("/project/symlink")
        symlinked = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert symlinked.status == 422, await symlinked.text()
        assert (await symlinked.json())["code"] == "data_source_protected"
        assert len(transport.probe_calls) == probes_before + 1
        probes_after_symlink = probes_before + 1

        # Gateway destination checks receive symbolic protected roots through
        # both approval and proactive grant wiring.
        rid = await pending("/project/mount-target")
        mount_conflict = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={"mount_at": "/home/rosi/computemcp/bundle/input"},
        )
        assert mount_conflict.status == 409, await mount_conflict.text()
        assert (await mount_conflict.json())["code"] == "mount_path_conflict"
        assert len(transport.probe_calls) == probes_after_symlink + 1
        grant_mount_conflict = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/project/symbolic-mount",
                "access": "ro",
                "mount_at": "/home/rosi/computemcp/bundle/input",
            },
        )
        assert grant_mount_conflict.status == 409, await grant_mount_conflict.text()
        assert (await grant_mount_conflict.json())["code"] == "mount_path_conflict"
        assert len(transport.probe_calls) == probes_after_symlink + 2
        probes_after_mounts = probes_after_symlink + 2

        # Proactive grant uses the same protected symbolic roots.
        granted = await admin_grant(
            transport,
            client,
            path="/project/symbolic-grant",
            access="ro",
        )
        assert granted["native_path"] == "/project/symbolic-grant"
        denied_grant = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/home/rosi/computemcp/bundle/input",
                "access": "ro",
            },
        )
        assert denied_grant.status == 422, await denied_grant.text()
        assert (await denied_grant.json())["code"] == "data_source_protected"
        assert len(transport.probe_calls) == probes_after_mounts + 1

        # A research subdirectory beneath the resolved host home is allowed by
        # the equal/ancestor rule, but a read-only grant under the rw host-home
        # bind is still contradictory.
        descendant_grant = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/home/rosi/computemcp-homes/rosi/home/input",
                "access": "ro",
            },
        )
        assert descendant_grant.status == 409, await descendant_grant.text()
        assert (await descendant_grant.json())["code"] == "mount_path_conflict"
    finally:
        await close_gateway(gw, client)


async def test_symbolic_host_home_rejects_ancestor_with_disjoint_deploy(tmp_path):
    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    raw["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        gw.runtimes["site"].tunnel.deploy_dir = "/scratch/operator/bundle"

        safe = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/input",
                "access": "ro",
                "reason": "need",
            },
        )
        assert safe.status == 200, await safe.text()
        rid = (await safe.json())["request_id"]
        approved = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200, await approved.text()

        # Once the remote route account home is resolved to /home/rosi, the
        # symbolic host home is checked by its absolute equal/ancestor
        # boundary: unrelated paths that merely contain the symbolic suffix
        # components are no longer treated as the home.
        for allowed_path in (
            "/project/computemcp-homes",
            "/project/computemcp-homes/rosi",
        ):
            allowed = await admin_grant(
                transport, client, path=allowed_path, access="ro"
            )
            assert allowed["native_path"] == allowed_path
        descendant = await admin_grant(
            transport,
            client,
            path="/home/rosi/computemcp-homes/rosi/home/project",
            access="rw",
        )
        assert descendant["native_path"] == (
            "/home/rosi/computemcp-homes/rosi/home/project"
        )
        probes_before = len(transport.probe_calls)

        # With the remote route account home resolved to /home/rosi, the
        # absolute host_home is /home/rosi/computemcp-homes/rosi/home.  Both
        # the whole home and its ancestor are rejected at approval and grant.
        for bad_source in ("/home", "/home/rosi"):
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": bad_source,
                    "access": "ro",
                    "reason": "need",
                },
            )
            bad_id = (await created.json())["request_id"]
            denied = await client.post(
                f"/v1/data/requests/{bad_id}/approve",
                headers=auth("tok-admin"),
                json={},
            )
            assert denied.status == 422, (bad_source, await denied.text())
            assert (await denied.json())["code"] == "data_source_protected"
            denied_grant = await client.post(
                "/v1/data/grants",
                headers=auth("tok-admin"),
                json={
                    "target": "site",
                    "for_client": "alice",
                    "path": bad_source,
                    "access": "rw",
                },
            )
            assert denied_grant.status == 422, (
                bad_source,
                await denied_grant.text(),
            )
            assert (await denied_grant.json())["code"] == (
                "data_source_protected"
            )

        # A research subdirectory under the home remains valid when it does
        # not overlap credentials/control paths or the host_home bind.
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/home/rosi/project",
                "access": "ro",
                "reason": "need",
            },
        )
        assert created.status == 200, await created.text()
        allowed_id = (await created.json())["request_id"]
        approved = await client.post(
            f"/v1/data/requests/{allowed_id}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200, await approved.text()
        granted = await admin_grant(
            transport,
            client,
            path="/home/rosi/project",
            access="ro",
        )
        assert granted["native_path"] == "/home/rosi/project"
    finally:
        await close_gateway(gw, client)


@pytest.mark.parametrize("symbolic_root", ["$HOME", "~"])
async def test_symbolic_host_home_resolved_allows_descendant_research_subdirectory(
    tmp_path, symbolic_root
):
    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    raw["targets"]["site"]["container"]["host-home"] = (
        f"{symbolic_root}/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        gw.runtimes["site"].tunnel.deploy_dir = "/scratch/operator/bundle"
        research_path = "/home/rosi/computemcp-homes/rosi/home/project"

        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": research_path,
                "access": "rw",
                "reason": "need",
            },
        )
        assert created.status == 200, await created.text()
        rid = (await created.json())["request_id"]
        approved = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert approved.status == 200, await approved.text()
        body = await approved.json()
        assert body["approved_path"] == research_path
        assert body["grant_state"] == "active"

        grant_path = f"{research_path}-grant"
        granted = await admin_grant(
            transport,
            client,
            path=grant_path,
            access="rw",
        )
        assert granted["native_path"] == grant_path

        probes_before = len(transport.probe_calls)
        for bad_source in (
            "/home/rosi",
            "/home/rosi/computemcp-homes/rosi/home",
        ):
            created = await client.post(
                "/v1/data/requests",
                headers=auth("tok-alice"),
                json={
                    "target": "site",
                    "path": bad_source,
                    "access": "rw",
                    "reason": "need",
                },
            )
            bad_id = (await created.json())["request_id"]
            denied = await client.post(
                f"/v1/data/requests/{bad_id}/approve",
                headers=auth("tok-admin"),
                json={},
            )
            assert denied.status == 422, (bad_source, await denied.text())
            assert (await denied.json())["code"] == "data_source_protected"
            denied_grant = await client.post(
                "/v1/data/grants",
                headers=auth("tok-admin"),
                json={
                    "target": "site",
                    "for_client": "alice",
                    "path": bad_source,
                    "access": "rw",
                },
            )
            assert denied_grant.status == 422, (
                bad_source,
                await denied_grant.text(),
            )
            assert (await denied_grant.json())["code"] == (
                "data_source_protected"
            )
        assert len(transport.probe_calls) == probes_before
    finally:
        await close_gateway(gw, client)


async def test_symbolic_host_home_fails_closed_without_route_account_home(
    tmp_path,
):
    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    raw["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        transport.probe_responses["/project/input"] = {
            **transport.default_probe("/project/input"),
            "account_home": None,
        }
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/input",
                "access": "ro",
                "reason": "need",
            },
        )
        rid = (await created.json())["request_id"]
        denied = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert denied.status == 422, await denied.text()
        assert (await denied.json())["code"] == "data_source_protected"
        denied_grant = await client.post(
            "/v1/data/grants",
            headers=auth("tok-admin"),
            json={
                "target": "site",
                "for_client": "alice",
                "path": "/project/input",
                "access": "ro",
            },
        )
        assert denied_grant.status == 422, await denied_grant.text()
        assert (await denied_grant.json())["code"] == "data_source_protected"
    finally:
        await close_gateway(gw, client)


async def _open_symbolic_max_sessions_mux_route(
    gw, monkeypatch, *, home_result: str | None
):
    from compute_mcp import bundle as bundle_module
    from compute_mcp.config import SSHConfig
    from compute_mcp.tunnel import TunnelManager

    target = gw.config.targets["site"]
    commands: list[str] = []
    after_start: list[str] = []

    class RouteConn:
        def __init__(self) -> None:
            self._closed = False
            self.mux_started = False

        def is_closed(self) -> bool:
            return self._closed

        def close(self) -> None:
            self._closed = True

        async def wait_closed(self) -> None:
            return None

        async def run(self, command, **kwargs):
            commands.append(command)
            if self.mux_started:
                after_start.append(command)
                raise RuntimeError("MaxSessions=1 route already has mux")
            if command == bundle_module.HOME_COMMAND:
                if home_result is None:
                    return SimpleNamespace(
                        exit_status=1, stdout=b"", stderr=b"probe failed"
                    )
                return SimpleNamespace(
                    exit_status=0,
                    stdout=(home_result + "\n").encode(),
                    stderr=b"",
                )
            return SimpleNamespace(exit_status=1, stdout=b"", stderr=b"")

    conn = RouteConn()

    class FakeMux:
        def __init__(self, connection, helper_argv, **kwargs) -> None:
            self.connection = connection
            self.helper_argv = helper_argv

        async def start(self) -> int:
            conn.mux_started = True
            return 3

        def is_alive(self) -> bool:
            return not conn.is_closed()

        async def close(self) -> None:
            return None

    async def fake_deploy(connection, target_, **kwargs):
        return target_.bundle.deploy_dir

    async def fake_manifest(connection, deploy_dir):
        return None

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", FakeMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.read_deployed_manifest", fake_manifest
    )
    mgr = TunnelManager(SSHConfig())
    tunnel = await mgr.open_job_route(
        target, "site", connection=conn, provision=False
    )
    return tunnel, commands, after_start


async def test_symbolic_host_home_mux_route_serves_existing_grant_with_route_probe(
    tmp_path, monkeypatch
):
    from compute_mcp import gateway_data as gd

    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    raw["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        target = gw.config.targets["site"]
        existing = gw._data_access().create_grant(
            actor="admin",
            target="site",
            path="/project/input",
            client="alice",
            access="ro",
        )
        tunnel, commands, after_start = await _open_symbolic_max_sessions_mux_route(
            gw, monkeypatch, home_result="/home/rosi"
        )
        assert tunnel.account_home == "/home/rosi"
        assert after_start == []
        assert commands[0] == "cd -P -- \"$HOME\" && pwd -P"
        assert commands.count("cd -P -- \"$HOME\" && pwd -P") == 1
        gw.runtimes["site"].tunnel = tunnel
        assert gw.runtimes["site"].tunnel.account_home == "/home/rosi"

        plan = SimpleNamespace(
            principal="alice",
            kind="private",
            queue="q1",
            environment="dev",
            workspace_scope=None,
            workspace_mode=None,
        )
        assert (
            "/home/rosi/computemcp-homes/rosi/home",
            "rw",
        ) in gd.other_binds_for_plan(gw, target, plan)

        probes_before = len(transport.probe_calls)
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "symbolic-mux-existing-grant",
                "data_handles": [existing.resource_id],
            },
        )
        assert start.status == 200, await start.text()
        # Submission verifies the granted source on the live route directly
        # without opening another route operation; the cached account home is
        # still used for bind checks.
        assert len(transport.probe_calls) == probes_before + 1
        assert transport.probe_calls[-1].target_path == "/project/input"
    finally:
        await close_gateway(gw, client)


async def test_symbolic_host_home_mux_route_unresolved_fails_closed(
    tmp_path, monkeypatch
):
    from compute_mcp import gateway_data as gd
    from compute_mcp.data_access import DataAccessError

    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    raw["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        target = gw.config.targets["site"]
        existing = gw._data_access().create_grant(
            actor="admin",
            target="site",
            path="/project/input",
            client="alice",
            access="ro",
        )
        tunnel, commands, after_start = await _open_symbolic_max_sessions_mux_route(
            gw, monkeypatch, home_result=None
        )
        assert tunnel.account_home is None
        assert after_start == []
        assert commands.count("cd -P -- \"$HOME\" && pwd -P") == 1
        gw.runtimes["site"].tunnel = tunnel

        plan = SimpleNamespace(
            principal="alice",
            kind="private",
            queue="q1",
            environment="dev",
            workspace_scope=None,
            workspace_mode=None,
        )
        with pytest.raises(DataAccessError) as excinfo:
            gd.other_binds_for_plan(gw, target, plan)
        assert excinfo.value.code == "data_source_protected"

        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "symbolic-mux-unresolved-grant",
                "data_handles": [existing.resource_id],
            },
        )
        assert start.status == 422, await start.text()
        assert (await start.json())["code"] == "data_source_protected"
    finally:
        await close_gateway(gw, client)


async def test_symbolic_host_home_route_invalidation_clears_cached_account_home(
    tmp_path, monkeypatch
):
    """A prior cached home must not survive invalidation or a failed new probe."""
    from compute_mcp import gateway_data as gd
    from compute_mcp.data_access import DataAccessError

    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    raw["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        target = gw.config.targets["site"]
        existing = gw._data_access().create_grant(
            actor="admin",
            target="site",
            path="/project/input",
            client="alice",
            access="ro",
        )
        runtime = gw.runtimes["site"]
        assert (
            gd._remember_account_home(gw, target, "/home/rosi")
            == "/home/rosi"
        )
        assert runtime.account_home == "/home/rosi"
        assert gd._runtime_account_home(gw, target) == "/home/rosi"

        # Route invalidation drops the cached home from both tunnel and runtime.
        gw._clear_runtime_route(runtime)
        assert runtime.tunnel is None
        assert runtime.account_home is None
        assert gd._runtime_account_home(gw, target) is None

        # A fresh route whose HOME probe fails must fail closed, not reuse it.
        tunnel, _commands, _after_start = (
            await _open_symbolic_max_sessions_mux_route(
                gw, monkeypatch, home_result=None
            )
        )
        assert tunnel.account_home is None
        runtime.tunnel = tunnel
        assert runtime.account_home is None
        assert gd._runtime_account_home(gw, target) is None

        plan = SimpleNamespace(
            principal="alice",
            kind="private",
            queue="q1",
            environment="dev",
            workspace_scope=None,
            workspace_mode=None,
        )
        with pytest.raises(DataAccessError) as excinfo:
            gd.other_binds_for_plan(gw, target, plan)
        assert excinfo.value.code == "data_source_protected"

        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "symbolic-mux-stale-cache",
                "data_handles": [existing.resource_id],
            },
        )
        assert start.status == 422, await start.text()
        assert (await start.json())["code"] == "data_source_protected"
    finally:
        await close_gateway(gw, client)


async def test_symbolic_host_home_activation_and_other_binds_use_route_home(
    tmp_path,
):
    from compute_mcp import gateway_data as gd
    from compute_mcp.data_access import DataAccessError

    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    raw["targets"]["site"]["container"]["host-home"] = (
        "$HOME/computemcp-homes/rosi/home"
    )
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        gw.runtimes["site"].tunnel.deploy_dir = "/scratch/operator/bundle"
        gw.runtimes["site"].tunnel.account_home = "/home/rosi"
        target = gw.config.targets["site"]
        approval_binds = gd.other_binds_for_target_approval(gw, target)
        assert (
            "/home/rosi/computemcp-homes/rosi/home",
            "rw",
        ) in approval_binds
        plan = SimpleNamespace(
            principal="alice",
            kind="private",
            queue="q1",
            environment="dev",
            workspace_scope=None,
            workspace_mode=None,
        )
        plan_binds = gd.other_binds_for_plan(gw, target, plan)
        assert ("/home/rosi/computemcp-homes/rosi/home", "rw") in plan_binds

        # Without a resolved route home the bind check fails closed.
        gw.runtimes["site"].tunnel.account_home = None
        with pytest.raises(DataAccessError) as excinfo:
            gd.other_binds_for_target_approval(gw, target)
        assert excinfo.value.code == "data_source_protected"
        gw.runtimes["site"].tunnel.account_home = "/home/rosi"

        # A legacy grant exposing the whole home bypasses approval protection
        # only in this direct service setup; activation must still reject it.
        service = gw._data_access()
        legacy = service.create_grant(
            actor="admin",
            target="site",
            path="/home/rosi",
            client="alice",
            access="rw",
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "act-symbolic-home",
                "data_handles": [legacy.resource_id],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "symbolic-home-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert denied[0]["reason_code"] == "data_source_protected"
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].reason_code == "data_source_protected"
        assert gw.job_store.load_record(job_id).data_activated_at is None
    finally:
        await close_gateway(gw, client)


@pytest.mark.parametrize("symbolic_root", ["$HOME", "~"])
def test_bare_symbolic_host_home_rejects_ancestor_with_disjoint_deploy(
    tmp_path, symbolic_root
):
    from dataclasses import replace

    from compute_mcp import gateway_data as gd
    from compute_mcp.data_access import DataAccessError

    raw = make_raw(tmp_path)
    raw["targets"]["site"]["bundle"]["deploy-dir"] = "/scratch/operator/bundle"
    cfg = parse_config(raw)
    target = replace(
        cfg.targets["site"],
        container=replace(
            cfg.targets["site"].container, host_home=symbolic_root
        ),
    )
    gw = SimpleNamespace(
        config=cfg,
        state_root=tmp_path / "state",
        runtimes={
            "site": SimpleNamespace(
                tunnel=SimpleNamespace(deploy_dir="/scratch/operator/bundle")
            )
        },
    )
    # Bare $HOME/~ has an unknown absolute root; with a disjoint live deploy
    # path, fail-closed host-home protection rejects ancestors and all source
    # paths.
    for bad_source in ("/home", "/home/rosi", "/home/rosi/project"):
        with pytest.raises(DataAccessError) as excinfo:
            gd.validate_protected_source(gw, target, bad_source)
        assert excinfo.value.code == "data_source_protected"
    assert symbolic_root not in gd.target_protected_source_paths(gw, target)

    # With the resolved route account home the raw symbolic root must not be
    # passed through protected_paths (which would reject every absolute
    # source); the equal/ancestor boundary allows research subdirectories.
    gw.runtimes["site"].tunnel.account_home = "/home/rosi"
    assert symbolic_root not in gd.target_protected_source_paths(gw, target)
    assert (
        gd.validate_protected_source(gw, target, "/home/rosi/project")
        == "/home/rosi/project"
    )
    for bad_source in ("/home", "/home/rosi"):
        with pytest.raises(DataAccessError) as excinfo:
            gd.validate_protected_source(gw, target, bad_source)
        assert excinfo.value.code == "data_source_protected"


def test_relative_control_paths_are_canonicalized_for_protection(
    tmp_path, monkeypatch
):
    from dataclasses import replace
    from pathlib import Path

    from compute_mcp import gateway_data as gd
    from compute_mcp.data_access import DataAccessError

    monkeypatch.chdir(tmp_path)
    (tmp_path / "tokens.toml").write_text("[tokens]\n", encoding="utf-8")
    cfg = parse_config(
        make_raw(tmp_path),
        config_path="config.toml",
        token_file="tokens.toml",
    )
    target = replace(
        cfg.targets["site"],
        client_key="keys/id_client",
        client_public_key="keys/id_client.pub",
        known_hosts="keys/known_hosts",
    )
    gw = SimpleNamespace(
        config=cfg,
        state_root=Path("relative-state"),
        runtimes={},
    )
    protected = gd.target_protected_source_paths(gw, target)
    for relative in (
        "config.toml",
        "tokens.toml",
        "keys/id_client",
        "keys/id_client.pub",
        "keys/known_hosts",
        "relative-state",
    ):
        assert relative not in protected
        assert str((tmp_path / relative).resolve()) in protected
    assert gd.validate_protected_source(gw, target, "/project/input") == (
        "/project/input"
    )
    with pytest.raises(DataAccessError) as excinfo:
        gd.validate_protected_source(gw, target, str(tmp_path))
    assert excinfo.value.code == "data_source_protected"


def test_unresolvable_control_path_fails_closed(tmp_path, monkeypatch):
    from pathlib import Path

    from compute_mcp import gateway_data as gd
    from compute_mcp.data_access import DataAccessError

    cfg = parse_config(
        make_raw(tmp_path), config_path="broken/config.toml"
    )
    target = cfg.targets["site"]
    gw = SimpleNamespace(
        config=cfg, state_root=tmp_path / "state", runtimes={}
    )
    original_resolve = Path.resolve

    def fail_broken(self, *args, **kwargs):
        if str(self) == "broken/config.toml":
            raise RuntimeError("symlink loop")
        return original_resolve(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fail_broken)
    with pytest.raises(DataAccessError) as excinfo:
        gd.validate_protected_source(gw, target, "/project/input")
    assert excinfo.value.code == "data_source_protected"


async def test_preview_preset_quota_counts_schema6_data_job(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/quota", access="ro"
        )
        handle = grant["handle"]
        install_preset_alias(
            gw,
            alias="site-short",
            target="site",
            queue="q1",
            environment="dev",
            client_id="alice",
            max_jobs=1,
        )
        start = await client.post(
            "/v1/targets/site-short/sbatch",
            headers=auth("tok-alice"),
            json={"request_id": "alias-data-quota", "data_handles": [handle]},
        )
        assert start.status == 200, await start.text()
        record = gw.job_store.load_record((await start.json())["job_id"])
        assert record.schema_version == 6
        assert record.preset_alias == "site-short"
        preview = await client.post(
            "/v1/targets/site-short/preview",
            headers=auth("tok-alice"),
            json={"data_handles": [handle]},
        )
        assert preview.status == 200, await preview.text()
        body = await preview.json()
        preset_budget = body["budgets"]["preset"]
        assert preset_budget is not None
        assert preset_budget["used"] == 1
        assert preset_budget["remaining"] == 0
    finally:
        await close_gateway(gw, client)


async def test_activation_skips_stopping_jobs_and_preserves_markers(tmp_path):
    import dataclasses

    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/stopping", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "stopping-1",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "stopping-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        gw.job_store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=lambda current: dataclasses.replace(
                current, state="stopping"
            ),
            now=time.time(),
        )
        # A STOPPING job is not selected and receives no activation decision.
        assert await gw.process_data_activations_once() == []
        assert not transport.activate_calls
        service = gw._data_access()
        assert service.stored_activation_decision(job_id) is None
        assert gw.job_store.load_record(job_id).data_activated_at is None

        # Direct mutators also refuse to write or clear markers on STOPPING.
        gw.job_store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=lambda current: dataclasses.replace(
                current, state="stopping", data_activated_at=10.0
            ),
            now=time.time(),
        )
        stopping = gw.job_store.load_record(job_id)
        coordinator = gw._data_activation
        coordinator._mark_activated(stopping, 20.0)
        assert gw.job_store.load_record(job_id).data_activated_at == 10.0
        coordinator._clear_activation_for_new_attempt(
            stopping, "fresh-nonce", None
        )
        assert gw.job_store.load_record(job_id).data_activated_at == 10.0
    finally:
        await close_gateway(gw, client)


async def test_activation_foreign_job_id_does_not_poison_other_job(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/activation", access="ro"
        )
        handle = grant["handle"]
        jobs_created = []
        for request_id in ("act-poison-1", "act-poison-2"):
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=auth("tok-alice"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": request_id,
                    "data_handles": [handle],
                },
            )
            assert resp.status == 200, await resp.text()
            jobs_created.append(gw.job_store.load_record((await resp.json())["job_id"]))
        first, second = jobs_created
        # An activation file observed for the first job claims the second job's
        # identity. It must not create/cache a decision under the second job.
        transport.pending_activation_by_job[first.job_id] = {
            "job_id": second.job_id,
            "deployment_generation": first.generation,
            "nonce": "poison-nonce",
            "plan_digest": first.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(first.data_handles),
            "requested_at": time.time(),
        }
        poisoned = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == first.job_id
            and item["reason_code"] == "data_activation_mismatch"
            for item in poisoned
        )
        service = gw._data_access()
        assert service.stored_activation_decision(second.job_id) is None
        assert gw.job_store.load_record(first.job_id).data_activated_at is None
        assert gw.job_store.load_record(second.job_id).data_activated_at is None
        assert not transport.activate_calls

        # The second job's own valid activation still succeeds afterwards.
        del transport.pending_activation_by_job[first.job_id]
        transport.pending_activation_by_job[second.job_id] = {
            "job_id": second.job_id,
            "deployment_generation": second.generation,
            "nonce": "valid-nonce",
            "plan_digest": second.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(second.data_handles),
            "requested_at": time.time(),
        }
        valid = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == second.job_id
            and item["outcome"] == "activated"
            for item in valid
        )
        assert transport.activate_calls
        assert transport.activate_calls[-1].allowed is True
        assert transport.activate_calls[-1].job_id == second.job_id
        assert (
            gw.job_store.load_record(second.job_id).data_activated_at
            is not None
        )
    finally:
        await close_gateway(gw, client)


async def test_restart_replay_schema6_data_job_without_route_or_capability(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    replay_cases = {}
    try:
        grant = await admin_grant(
            transport, client, path="/project/replay", access="ro"
        )
        handle = grant["handle"]
        install_preset_alias(
            gw,
            alias="site-short",
            target="site",
            queue="q1",
            environment="dev",
            client_id="alice",
        )
        private_body = {
            "queue": "q1",
            "environment": "dev",
            "request_id": "restart-replay-private",
            "data_handles": [handle],
        }
        private_resp = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json=private_body,
        )
        assert private_resp.status == 200, await private_resp.text()
        private_job = await private_resp.json()
        replay_cases["private"] = (
            "/v1/targets/site/sbatch",
            private_body,
            private_job,
        )

        headless_body = {
            "queue": "q1",
            "environment": "dev",
            "request_id": "restart-replay-headless",
            "run_mode": "headless",
            "command": ["true"],
            "cwd": "/project/replay",
            "data_handles": [handle],
        }
        headless_resp = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json=headless_body,
        )
        assert headless_resp.status == 200, await headless_resp.text()
        replay_cases["headless"] = (
            "/v1/targets/site/sbatch",
            headless_body,
            await headless_resp.json(),
        )

        alias_body = {
            "request_id": "restart-replay-alias",
            "data_handles": [handle],
        }
        alias_resp = await client.post(
            "/v1/targets/site-short/sbatch",
            headers=auth("tok-alice"),
            json=alias_body,
        )
        assert alias_resp.status == 200, await alias_resp.text()
        replay_cases["alias"] = (
            "/v1/targets/site-short/sbatch",
            alias_body,
            await alias_resp.json(),
        )

        shared_grants = {}
        for name in ("alice", "bob", "carol"):
            shared_grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/replay",
                access="ro",
            )
        shared_handle = shared_grants["alice"]["handle"]
        shared_body = {
            "environment": "dev",
            "data_handles": [shared_handle],
        }
        shared_resp = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json=shared_body,
        )
        assert shared_resp.status == 200, await shared_resp.text()
        shared_result = await shared_resp.json()
        replay_cases["shared"] = (
            "/v1/targets/site/shared",
            shared_body,
            shared_result,
        )
    finally:
        await close_gateway(gw, client)

    # Restart with auto_connect=false: no route, no capability cache, and an
    # opener that fails if replay ever tries to dial a route.
    raw = make_raw(tmp_path)
    cfg = parse_config(raw)
    transport2 = DataFakeTransport()
    transport2.capabilities_unavailable = True
    gw2 = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=transport2,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
        data_activation_interval=3600.0,
    )

    async def forbidden_opener(target, route, factor):
        raise AssertionError("data replay must not open the route")

    gw2.route_opener = forbidden_opener
    install_preset_alias(
        gw2,
        alias="site-short",
        target="site",
        queue="q1",
        environment="dev",
        client_id="alice",
    )
    client2 = TestClient(TestServer(gw2.create_app()))
    await client2.start_server()
    try:
        original_record = gw2._ensure_jobs().store.load_record(
            replay_cases["private"][2]["job_id"]
        )
        for name, (url, body, expected) in replay_cases.items():
            response = await client2.post(
                url, headers=auth("tok-alice"), json=body
            )
            assert response.status == 200, (name, await response.text())
            payload = await response.json()
            if name == "shared":
                assert payload["job_id"] == expected["job_id"]
                assert (
                    payload["job"]["data_mounts"]
                    == expected["job"]["data_mounts"]
                )
            else:
                assert payload["job_id"] == expected["job_id"]
                assert payload["data_handles"] == expected["data_handles"]
                assert payload["data_mounts"] == expected["data_mounts"]
        assert transport2.submits == []
        assert (
            gw2._ensure_jobs().store.load_record(original_record.job_id)
            .data_mounts
            == original_record.data_mounts
        )

        # A genuinely new data submission with missing capability still fails
        # closed, even though replay was allowed offline.
        new_response = await client2.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "after-restart-new",
                "data_handles": [replay_cases["private"][2]["data_handles"][0]],
            },
        )
        assert new_response.status == 409, await new_response.text()
        assert (await new_response.json())["code"] == "data_capability_missing"
        assert transport2.submits == []
    finally:
        await close_gateway(gw2, client2)


def _missing_probe(transport, path: str) -> dict:
    return {
        **transport.default_probe(path),
        "exists": False,
        "is_directory": False,
        "canonical_path": None,
        "code": "data_source_missing",
        "parent_canonical_path": path.rsplit("/", 1)[0],
        "parent_exists": True,
        "parent_is_directory": True,
        "parent_writable": True,
    }


async def test_rw_missing_source_auto_created_on_start_and_activation_audited(
    tmp_path, caplog
):
    import logging

    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/auto-create", access="rw"
        )
        before_list = await client.get(
            "/v1/data/resources?target=site&path=/project/auto-create",
            headers=auth("tok-alice"),
        )
        revision_before = (await before_list.json())["items"][0][
            "resource_revision"
        ]
        transport.probe_responses["/project/auto-create"] = _missing_probe(
            transport, "/project/auto-create"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "auto-create-start",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        assert len(transport.create_calls) == 1
        create_request = transport.create_calls[0]
        assert create_request.op == "DATA_CREATE_SOURCE"
        assert create_request.target_path == "/project/auto-create"
        assert create_request.expected_parent == "/project"
        assert transport.probe_responses["/project/auto-create"]["exists"] is True
        after_list = await client.get(
            "/v1/data/resources?target=site&path=/project/auto-create",
            headers=auth("tok-alice"),
        )
        after_item = (await after_list.json())["items"][0]
        assert after_item["resource_revision"] == revision_before
        assert after_item["availability"] == "verified_on_route"
        assert after_item["auto_created"] is True

        # Creation is audited with the granted path and grant handle.
        audit_payloads = []
        for record in caplog.records:
            message = record.getMessage()
            if message.startswith("data_activation_audit "):
                audit_payloads.append(json.loads(message.split(" ", 1)[1]))
        created_events = [
            payload
            for payload in audit_payloads
            if payload.get("operation") == "data-source-create"
            and payload.get("code") == "data_source_created"
        ]
        assert created_events
        assert created_events[-1]["native_path"] == "/project/auto-create"
        assert created_events[-1]["handle"] == grant["handle"]

        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "auto-create-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        activated = await gw.process_data_activations_once()
        assert activated and activated[0]["outcome"] == "activated"
        assert transport.activate_calls[-1].allowed is True
        assert gw.job_store.load_record(job_id).data_activated_at is not None

        # The activation path also auto-creates when the directory disappears
        # after submission but before the compute-node gate.
        grant2 = await admin_grant(
            transport, client, path="/project/auto-activate", access="rw"
        )
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "auto-create-activation",
                "data_handles": [grant2["handle"]],
            },
        )
        assert start2.status == 200, await start2.text()
        transport.probe_responses["/project/auto-activate"] = _missing_probe(
            transport, "/project/auto-activate"
        )
        job2 = (await start2.json())["job_id"]
        record2 = gw.job_store.load_record(job2)
        transport.pending_activation = {
            "job_id": job2,
            "deployment_generation": record2.generation,
            "nonce": "auto-activate-nonce",
            "plan_digest": record2.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record2.data_handles),
            "requested_at": time.time(),
        }
        activated2 = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job2 and item["outcome"] == "activated"
            for item in activated2
        )
        assert len(transport.create_calls) == 2
        assert transport.create_calls[-1].target_path == "/project/auto-activate"
        assert transport.activate_calls[-1].allowed is True
        assert gw.job_store.load_record(job2).data_activated_at is not None
    finally:
        await close_gateway(gw, client)


async def test_ro_missing_source_activation_fails_cleanly_terminal(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/ro-gone", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "ro-gone",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/ro-gone"] = _missing_probe(
            transport, "/project/ro-gone"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "ro-gone-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert denied[0]["reason_code"] == "data_source_missing"
        assert transport.activate_calls[-1].allowed is False
        assert transport.create_calls == []
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        assert final.terminal_reason is not None
        assert "data_source_missing" in final.terminal_reason
        assert final.data_activated_at is None
        assert final.charged is False
        assert transport.cancel_calls
    finally:
        await close_gateway(gw, client)


async def test_missing_source_without_create_capability_keeps_operator_path(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        transport.data_source_create_v1 = False
        path = "/project/capability-approval"
        transport.probe_responses[path] = _missing_probe(transport, path)
        created = await client.post(
            "/v1/data/requests",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": path,
                "access": "rw",
                "reason": "needs operator approval",
            },
        )
        assert created.status == 200, await created.text()
        rid = (await created.json())["request_id"]
        denied = await client.post(
            f"/v1/data/requests/{rid}/approve",
            headers=auth("tok-admin"),
            json={},
        )
        assert denied.status == 409, await denied.text()
        assert (await denied.json())["code"] == "data_capability_missing"
        detail = await client.get(
            f"/v1/data/requests/{rid}", headers=auth("tok-admin")
        )
        assert (await detail.json())["state"] == "pending"
        assert transport.create_calls == []

        # A previously approved rw grant whose directory vanished fails closed
        # before submitting when the helper cannot create it.
        grant = await admin_grant(
            transport,
            client,
            path="/project/capability-grant",
            access="rw",
        )
        transport.probe_responses["/project/capability-grant"] = _missing_probe(
            transport, "/project/capability-grant"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "capability-absent",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 409, await start.text()
        assert (await start.json())["code"] == "data_capability_missing"
        assert transport.submits == []
    finally:
        await close_gateway(gw, client)


async def test_interactive_activation_failure_regression_terminal_failed(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/stuck", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "stuck-submitting",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/stuck"] = _missing_probe(
            transport, "/project/stuck"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "stuck-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        assert final.terminal_reason is not None
        assert "data_source_missing" in final.terminal_reason
        assert final.container_endpoint is None
        assert final.ready_at is None
        assert transport.cancel_calls
        assert transport.cancel_calls[-1]["scheduler_id"] == record.slurm_job_id

        # A later unavailable scheduler observation must not revive or leave
        # the job active after the activation failure.
        async def unavailable_observe(target, **kwargs):
            return SimpleNamespace(
                status="unavailable", code="route_unavailable", records=()
            )

        transport.observe_job = unavailable_observe
        await gw.poll_jobs_once()
        still = gw.job_store.load_record(job_id)
        assert still.state == jobs.TERMINAL
        assert still.charged is False
    finally:
        await close_gateway(gw, client)


async def test_data_list_and_resolve_report_missing_then_fresh_after_create(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/list-state", access="rw"
        )
        resources = await client.get(
            "/v1/data/resources?target=site&path=/project/list-state",
            headers=auth("tok-alice"),
        )
        assert resources.status == 200, await resources.text()
        item = (await resources.json())["items"][0]
        assert item["availability"] == "verified_on_route"
        first_verified_at = item["verified_at"]
        assert first_verified_at is not None

        transport.probe_responses["/project/list-state"] = _missing_probe(
            transport, "/project/list-state"
        )
        missing_items = await client.get(
            "/v1/data/resources?target=site&path=/project/list-state",
            headers=auth("tok-alice"),
        )
        assert missing_items.status == 200
        missing_item = (await missing_items.json())["items"][0]
        assert missing_item["availability"] == "missing"
        assert missing_item["verified_at"] == first_verified_at
        resolved_missing = await client.post(
            "/v1/data/resolve",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/list-state/file",
                "access": "rw",
            },
        )
        assert resolved_missing.status == 200
        resolved_missing_body = await resolved_missing.json()
        assert resolved_missing_body["availability"] == "missing"
        assert resolved_missing_body["verified_at"] == first_verified_at

        # Starting a job on the rw grant recreates the directory; listings then
        # report fresh verified state and that the source was auto-created.
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "list-state-create",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        assert len(transport.create_calls) == 1
        fresh = await client.get(
            "/v1/data/resources?target=site&path=/project/list-state",
            headers=auth("tok-alice"),
        )
        fresh_item = (await fresh.json())["items"][0]
        assert fresh_item["availability"] == "verified_on_route"
        assert fresh_item["verified_at"] >= first_verified_at
        assert fresh_item["auto_created"] is True
        assert fresh_item["auto_created_at"] is not None
        resolved_fresh = await client.post(
            "/v1/data/resolve",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/list-state/file",
                "access": "rw",
            },
        )
        assert resolved_fresh.status == 200, await resolved_fresh.text()
        fresh_resolve_body = await resolved_fresh.json()
        assert fresh_resolve_body["availability"] == "verified_on_route"
        assert fresh_resolve_body["auto_created"] is True
    finally:
        await close_gateway(gw, client)


async def test_data_list_resolve_stale_and_transient_availability(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/state-probe", access="ro"
        )
        first = await client.get(
            "/v1/data/resources?target=site&path=/project/state-probe",
            headers=auth("tok-alice"),
        )
        first_item = (await first.json())["items"][0]
        verified_at = first_item["verified_at"]
        revision = first_item["resource_revision"]
        assert first_item["availability"] == "verified_on_route"
        assert verified_at is not None

        # A genuine source-state failure reports stale and keeps verified_at.
        transport.probe_responses["/project/state-probe"] = {
            **transport.default_probe("/project/state-probe"),
            "is_directory": False,
            "code": "data_source_not_directory",
        }
        stale = await client.get(
            "/v1/data/resources?target=site&path=/project/state-probe",
            headers=auth("tok-alice"),
        )
        assert stale.status == 200
        stale_item = (await stale.json())["items"][0]
        assert stale_item["availability"] == "stale"
        assert stale_item["availability_code"] == "data_source_not_directory"
        assert stale_item["verified_at"] == verified_at
        assert stale_item["resource_revision"] == revision
        resolved_stale = await client.post(
            "/v1/data/resolve",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/state-probe/file",
                "access": "ro",
            },
        )
        stale_resolve = await resolved_stale.json()
        assert stale_resolve["availability"] == "stale"
        assert stale_resolve["availability_code"] == "data_source_not_directory"
        assert stale_resolve["verified_at"] == verified_at
        assert transport.create_calls == []

        # A transient probe timeout must not mark the resource stale.
        transport.probe_responses.pop("/project/state-probe", None)
        transport.probe_fail = "timeout"
        transient = await client.get(
            "/v1/data/resources?target=site&path=/project/state-probe",
            headers=auth("tok-alice"),
        )
        transient_item = (await transient.json())["items"][0]
        assert transient_item["availability"] == "verified_on_route"
        assert transient_item["availability_code"] == "data_source_unavailable"
        assert transient_item["verified_at"] == verified_at
        resolved_transient = await client.post(
            "/v1/data/resolve",
            headers=auth("tok-alice"),
            json={
                "target": "site",
                "path": "/project/state-probe/file",
                "access": "ro",
            },
        )
        transient_resolve = await resolved_transient.json()
        assert transient_resolve["availability"] == "verified_on_route"
        assert (
            transient_resolve["availability_code"] == "data_source_unavailable"
        )
        assert transient_resolve["verified_at"] == verified_at

        # A closed route keeps the previous availability, never stale.
        transport.probe_fail = None
        gw.runtimes["site"].tunnel._alive = False
        closed = await client.get(
            "/v1/data/resources?target=site&path=/project/state-probe",
            headers=auth("tok-alice"),
        )
        closed_item = (await closed.json())["items"][0]
        assert closed_item["availability"] == "verified_on_route"
        assert closed_item["availability_code"] == "route_required"
        assert closed_item["verified_at"] == verified_at
        assert closed_item["resource_revision"] == revision
        assert transport.create_calls == []
    finally:
        await close_gateway(gw, client)


async def test_shared_rw_missing_source_auto_created_before_submit(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grants = {}
        for name in ("alice", "bob", "carol"):
            grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/auto-create",
                access="rw",
            )
        transport.probe_responses["/shared/auto-create"] = _missing_probe(
            transport, "/shared/auto-create"
        )
        start = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={
                "environment": "dev",
                "data_handles": [grants["alice"]["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        assert len(transport.create_calls) == 1
        assert transport.create_calls[0].target_path == "/shared/auto-create"
        assert len(transport.submits) == 1
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "shared-auto-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": True,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        activated = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job_id and item["outcome"] == "activated"
            for item in activated
        )
        assert transport.activate_calls[-1].allowed is True
        assert gw.job_store.load_record(job_id).data_activated_at is not None
    finally:
        await close_gateway(gw, client)


async def test_activation_auto_create_denied_after_revocation_or_downgrade(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        # Private grant revoked after submit: no create, terminal denial.
        revoked = await admin_grant(
            transport, client, path="/project/revoke-create", access="rw"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "revoke-create",
                "data_handles": [revoked["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/revoke-create"] = _missing_probe(
            transport, "/project/revoke-create"
        )
        revoke = await client.post(
            f"/v1/data/grants/{revoked['grant_id']}/revoke",
            headers=auth("tok-alice"),
            json={},
        )
        assert revoke.status == 200
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "revoke-create-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        denied = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job_id and item["outcome"] == "denied"
            for item in denied
        )
        assert transport.create_calls == []
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        assert "data_grant_revoked" in (final.terminal_reason or "")
        metadata = gw._data_access().resource_source_metadata(
            revoked["handle"]
        )
        assert metadata is not None
        assert metadata.get("availability") not in ("missing", "stale")

        # Private rw downgraded to ro after submit: no create, terminal denial.
        downgraded = await admin_grant(
            transport, client, path="/project/downgrade-create", access="rw"
        )
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "downgrade-create",
                "data_handles": [downgraded["handle"]],
            },
        )
        assert start2.status == 200, await start2.text()
        job2 = (await start2.json())["job_id"]
        record2 = gw.job_store.load_record(job2)
        await admin_grant(
            transport, client, path="/project/downgrade-create", access="ro"
        )
        transport.probe_responses["/project/downgrade-create"] = (
            _missing_probe(transport, "/project/downgrade-create")
        )
        transport.pending_activation = {
            "job_id": job2,
            "deployment_generation": record2.generation,
            "nonce": "downgrade-create-nonce",
            "plan_digest": record2.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record2.data_handles),
            "requested_at": time.time(),
        }
        denied2 = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job2 and item["outcome"] == "denied"
            for item in denied2
        )
        assert len(transport.create_calls) == 0
        final2 = gw.job_store.load_record(job2)
        assert final2.state == jobs.TERMINAL
        assert final2.terminal_reason

        # Shared participant losing rw: no create, terminal denial.
        shared_grants = {}
        for name in ("alice", "bob", "carol"):
            shared_grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/downgrade-create",
                access="rw",
            )
        start3 = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={
                "environment": "dev",
                "data_handles": [shared_grants["alice"]["handle"]],
            },
        )
        assert start3.status == 200, await start3.text()
        job3 = (await start3.json())["job_id"]
        record3 = gw.job_store.load_record(job3)
        await admin_grant(
            transport,
            client,
            for_client="carol",
            path="/shared/downgrade-create",
            access="ro",
        )
        transport.probe_responses["/shared/downgrade-create"] = (
            _missing_probe(transport, "/shared/downgrade-create")
        )
        transport.pending_activation = {
            "job_id": job3,
            "deployment_generation": record3.generation,
            "nonce": "shared-downgrade-nonce",
            "plan_digest": record3.data_plan_digest,
            "target": "site",
            "shared": True,
            "handles": list(record3.data_handles),
            "requested_at": time.time(),
        }
        denied3 = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job3 and item["outcome"] == "denied"
            for item in denied3
        )
        assert len(transport.create_calls) == 0
        final3 = gw.job_store.load_record(job3)
        assert final3.state == jobs.TERMINAL
        assert final3.terminal_reason
    finally:
        await close_gateway(gw, client)


async def test_activation_cancel_failure_diagnostic_quota_and_retry(
    tmp_path, caplog
):
    import logging

    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/cancel-fail", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "cancel-fail",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/cancel-fail"] = _missing_probe(
            transport, "/project/cancel-fail"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "cancel-fail-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        manager = gw._ensure_jobs()
        release_calls: list[tuple[str, bool]] = []
        original_release = manager.quota.release

        async def tracked_release(call_job_id, *, definitive, **kwargs):
            release_calls.append((call_job_id, definitive))
            return await original_release(
                call_job_id, definitive=definitive, **kwargs
            )

        manager.quota.release = tracked_release
        transport.cancel_fail = "error"
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        assert final.terminal_reason is not None
        assert "uncancelled_scheduler:" in final.terminal_reason
        assert record.slurm_job_id in final.terminal_reason
        assert not any(
            call_job_id == job_id for call_job_id, _ in release_calls
        )
        audit_payloads = []
        for log_record in caplog.records:
            message = log_record.getMessage()
            if message.startswith("data_activation_audit "):
                audit_payloads.append(json.loads(message.split(" ", 1)[1]))
        failed = [
            payload
            for payload in audit_payloads
            if payload.get("code") == "activation_cancel_failed"
        ]
        assert failed and failed[-1]["slurm_job_id"] == record.slurm_job_id

        # Next pass retries cancellation and releases the retained quota.
        transport.cancel_fail = None
        before_cancels = len(transport.cancel_calls)
        await gw.process_data_activations_once()
        assert len(transport.cancel_calls) > before_cancels
        assert (job_id, True) in release_calls
        retried = [
            payload
            for payload in audit_payloads
            if payload.get("code") == "activation_cancel_retried"
        ]
        # Re-read audit logs emitted during the retry pass.
        for log_record in caplog.records:
            message = log_record.getMessage()
            if message.startswith("data_activation_audit "):
                payload = json.loads(message.split(" ", 1)[1])
                if payload.get("code") == "activation_cancel_retried":
                    retried.append(payload)
        assert retried and retried[-1]["slurm_job_id"] == record.slurm_job_id

        # Missing slurm_job_id means no scheduler allocation exists; quota is
        # released immediately with no pending-cancel marker.
        grant2 = await admin_grant(
            transport, client, path="/project/no-sid", access="ro"
        )
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "no-sid",
                "data_handles": [grant2["handle"]],
            },
        )
        assert start2.status == 200, await start2.text()
        job2 = (await start2.json())["job_id"]
        record2 = gw.job_store.load_record(job2)
        coordinator = gw._data_activation
        if coordinator is None:
            from compute_mcp.data_activation import DataActivationCoordinator

            coordinator = DataActivationCoordinator(gw)
        await coordinator._fail_job_activation(
            dataclasses.replace(record2, slurm_job_id=None),
            "data_source_missing",
        )
        final2 = gw.job_store.load_record(job2)
        assert final2.state == jobs.TERMINAL
        assert "uncancelled_scheduler" not in (final2.terminal_reason or "")
        assert final2.charged is False
        assert (job2, True) in release_calls

        # A helper without a cancel transport also records the uncancelled
        # scheduler diagnostic instead of releasing quota silently.
        grant3 = await admin_grant(
            transport, client, path="/project/no-cancel-transport", access="ro"
        )
        start3 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "no-cancel-transport",
                "data_handles": [grant3["handle"]],
            },
        )
        assert start3.status == 200, await start3.text()
        job3 = (await start3.json())["job_id"]
        record3 = gw.job_store.load_record(job3)
        transport.probe_responses["/project/no-cancel-transport"] = (
            _missing_probe(transport, "/project/no-cancel-transport")
        )
        transport.pending_activation = {
            "job_id": job3,
            "deployment_generation": record3.generation,
            "nonce": "no-cancel-transport-nonce",
            "plan_digest": record3.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record3.data_handles),
            "requested_at": time.time(),
        }
        original_cancel_job = transport.cancel_job
        transport.cancel_job = None
        denied3 = await gw.process_data_activations_once()
        transport.cancel_job = original_cancel_job
        assert any(
            item["job_id"] == job3 and item["outcome"] == "denied"
            for item in denied3
        )
        final3 = gw.job_store.load_record(job3)
        assert final3.state == jobs.TERMINAL
        assert "uncancelled_scheduler:" in (final3.terminal_reason or "")
        assert record3.slurm_job_id in (final3.terminal_reason or "")
        assert not any(
            call_job_id == job3 for call_job_id, _ in release_calls
        )
    finally:
        await close_gateway(gw, client)


async def test_activation_malformed_request_terminal_failed(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/malformed", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "malformed-activation",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        transport.pending_activation = {
            "job_id": job_id,
            "malformed": True,
        }
        rejected = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job_id
            and item["reason_code"] == "data_activation_mismatch"
            for item in rejected
        )
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        assert "data_activation_mismatch" in (final.terminal_reason or "")
        assert transport.cancel_calls
    finally:
        await close_gateway(gw, client)


async def test_headless_activation_failure_terminal_path(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/headless-gone", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "headless-gone",
                "run_mode": "headless",
                "command": ["true"],
                "cwd": "/project/headless-gone",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        assert record.run_mode == "headless"
        transport.probe_responses["/project/headless-gone"] = _missing_probe(
            transport, "/project/headless-gone"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "headless-gone-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        assert "data_source_missing" in (final.terminal_reason or "")
        assert transport.cancel_calls
    finally:
        await close_gateway(gw, client)


async def test_submit_probe_transport_and_helper_unavailable_fail_closed(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/submit-probe", access="ro"
        )
        before = gw._data_access().resource_source_metadata(grant["handle"])
        transport.probe_fail = "timeout"
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "submit-probe-timeout",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 422, await start.text()
        assert (await start.json())["code"] == "data_source_unavailable"
        assert transport.submits == []
        after = gw._data_access().resource_source_metadata(grant["handle"])
        assert after == before
        assert after is not None and after.get("availability") not in (
            "missing",
            "stale",
        )

        transport.probe_fail = None
        grant2 = await admin_grant(
            transport, client, path="/project/no-probe", access="ro"
        )
        transport.data_probe = None
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "submit-no-probe",
                "data_handles": [grant2["handle"]],
            },
        )
        assert start2.status == 409, await start2.text()
        assert (await start2.json())["code"] == "data_capability_missing"
        assert transport.submits == []
    finally:
        await close_gateway(gw, client)


async def test_submit_missing_source_parent_invalid_and_protected_split(
    tmp_path, caplog
):
    import logging

    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/parent-unwritable", access="rw"
        )
        transport.probe_responses["/project/parent-unwritable"] = {
            **_missing_probe(transport, "/project/parent-unwritable"),
            "parent_writable": False,
        }
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "parent-unwritable",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 422, await start.text()
        assert (await start.json())["code"] == "data_source_unavailable"
        assert transport.create_calls == []
        assert transport.submits == []

        grant2 = await admin_grant(
            transport, client, path="/project/protected-candidate", access="rw"
        )
        transport.probe_responses["/project/protected-candidate"] = {
            **_missing_probe(transport, "/project/protected-candidate"),
            "parent_canonical_path": "/etc",
        }
        protected = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "protected-candidate",
                "data_handles": [grant2["handle"]],
            },
        )
        assert protected.status == 422, await protected.text()
        assert (await protected.json())["code"] == "data_source_protected"
        assert transport.create_calls == []
        audit_payloads = []
        for log_record in caplog.records:
            message = log_record.getMessage()
            if message.startswith("data_activation_audit "):
                audit_payloads.append(json.loads(message.split(" ", 1)[1]))
        failed_creates = [
            payload
            for payload in audit_payloads
            if payload.get("operation") == "data-source-create"
            and payload.get("outcome") == "failed"
        ]
        assert len(failed_creates) >= 2
    finally:
        await close_gateway(gw, client)


async def test_data_list_large_page_probe_budget(tmp_path):
    from compute_mcp import gateway_data as gd

    gw, transport, client = await make_gateway(tmp_path)
    old_budget = gd.DATA_REQUEST_PROBE_BUDGET_SECONDS
    original_probe = transport.data_probe
    try:
        service = gw._data_access()
        for index in range(40):
            service.create_grant(
                actor="admin",
                target="site",
                path=f"/project/batch-{index:02d}",
                client="alice",
                access="ro",
            )

        async def slow_probe(target, request, **kwargs):
            await asyncio.sleep(5)
            return await original_probe(target, request, **kwargs)

        gd.DATA_REQUEST_PROBE_BUDGET_SECONDS = 0.3
        transport.data_probe = slow_probe
        started = time.monotonic()
        response = await client.get(
            "/v1/data/resources?target=site&limit=40",
            headers=auth("tok-alice"),
        )
        elapsed = time.monotonic() - started
        assert response.status == 200, await response.text()
        assert elapsed < 2.0, elapsed
        items = (await response.json())["items"]
        assert len(items) == 40
        assert all(
            item["availability"] not in ("missing", "stale") for item in items
        )
        assert transport.create_calls == []
    finally:
        gd.DATA_REQUEST_PROBE_BUDGET_SECONDS = old_budget
        transport.data_probe = original_probe
        await close_gateway(gw, client)


async def test_uncancelled_activation_failure_retains_charge_across_restart(
    tmp_path,
):
    from compute_mcp.data_activation import DataActivationCoordinator

    raw = make_raw(tmp_path)
    raw["clients"]["alice"]["access"]["site"]["max-jobs"] = 1
    raw["clients"]["alice"]["access"]["site"]["queues"]["q1"]["max-jobs"] = 1
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        grant = await admin_grant(
            transport, client, path="/project/retain-charge", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "retain-charge",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/retain-charge"] = _missing_probe(
            transport, "/project/retain-charge"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "retain-charge-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        failed = gw.job_store.load_record(job_id)
        assert failed.state == jobs.TERMINAL
        assert failed.charged is True
        assert "uncancelled_scheduler:" in (failed.terminal_reason or "")

        # Quota restore after a gateway restart still counts the retained job.
        restored = jobs.QuotaManager(
            {},
            default_limit=8,
            snapshot=gw.job_store.scan,
            guard=gw.job_store.quota_lock,
        )
        await restored.restore(gw.job_store.scan())
        assert restored.usage("alice", "site").counted == 1
        assert restored.category_of(job_id) == "cancelling"

        # poll/accounting must never release retained quota without confirmed
        # cancellation.
        manager = gw._ensure_jobs()
        await manager.quota.restore(gw.job_store.scan())
        assert manager.quota.category_of(job_id) == "cancelling"
        polled = await manager.poll(job_id)
        assert polled.charged is True
        assert manager.quota.category_of(job_id) == "cancelling"
        assert gw.job_store.load_record(job_id).charged is True

        # Reservation arithmetic also charges the pending-cancel terminal job.
        transport.probe_responses.pop("/project/retain-charge", None)
        second = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "retain-charge-second",
                "data_handles": [grant["handle"]],
            },
        )
        assert second.status != 200, await second.text()
        assert len(transport.submits) == 1

        # A fresh coordinator retries cancellation, persists confirmation,
        # clears the pending marker, and releases the restored quota.
        transport.cancel_fail = None
        before = len(transport.cancel_calls)
        gw._data_activation = DataActivationCoordinator(gw)
        await gw.process_data_activations_once()
        assert len(transport.cancel_calls) == before + 1
        confirmed = gw.job_store.load_record(job_id)
        assert confirmed.charged is False
        assert "uncancelled_scheduler:" not in (confirmed.terminal_reason or "")
        assert "scheduler_cancelled" in (confirmed.terminal_reason or "")
        await restored.restore(gw.job_store.scan())
        assert restored.category_of(job_id) is None
        assert restored.usage("alice", "site").counted == 0

        # Another restart must not retry an already-confirmed terminal id.
        again = len(transport.cancel_calls)
        gw._data_activation = DataActivationCoordinator(gw)
        await gw.process_data_activations_once()
        assert len(transport.cancel_calls) == again
    finally:
        await close_gateway(gw, client)


async def test_submit_auto_create_rechecks_live_grant_and_audience(
    tmp_path, monkeypatch
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        # Private grant revoked after authorization but before creation.
        revoked = await admin_grant(
            transport, client, path="/project/window-revoke", access="rw"
        )
        transport.probe_responses["/project/window-revoke"] = _missing_probe(
            transport, "/project/window-revoke"
        )
        original_check = gw._require_stdout_stderr_capability
        fired = {"done": False}

        async def revoke_before_prepare(name):
            if not fired["done"]:
                fired["done"] = True
                gw._data_access().revoke_grant(
                    revoked["grant_id"], actor="admin"
                )
            return await original_check(name)

        monkeypatch.setattr(
            gw, "_require_stdout_stderr_capability", revoke_before_prepare
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "window-revoke",
                "data_handles": [revoked["handle"]],
            },
        )
        assert start.status != 200, await start.text()
        assert (await start.json())["code"] in (
            "data_grant_revoked",
            "data_access_denied",
        )
        assert transport.create_calls == []
        assert transport.submits == []
        revoked_meta = gw._data_access().resource_source_metadata(
            revoked["handle"]
        )
        assert revoked_meta is not None
        assert revoked_meta.get("availability") not in ("missing", "stale")

        # Shared participant loses rw after authorization but before creation.
        grants = {}
        for name in ("alice", "bob", "carol"):
            grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/window-rw",
                access="rw",
            )
        transport.probe_responses["/shared/window-rw"] = _missing_probe(
            transport, "/shared/window-rw"
        )
        fired["done"] = False

        async def downgrade_before_prepare(name):
            if not fired["done"]:
                fired["done"] = True
                gw._data_access().create_grant(
                    actor="admin",
                    target="site",
                    path="/shared/window-rw",
                    client="carol",
                    access="ro",
                )
            return await original_check(name)

        monkeypatch.setattr(
            gw, "_require_stdout_stderr_capability", downgrade_before_prepare
        )
        shared = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={
                "environment": "dev",
                "data_handles": [grants["alice"]["handle"]],
            },
        )
        assert shared.status != 200, await shared.text()
        assert (await shared.json())["code"] == (
            "shared_data_access_conflict"
        )
        assert transport.create_calls == []
        assert transport.submits == []
        shared_meta = gw._data_access().resource_source_metadata(
            grants["alice"]["handle"]
        )
        assert shared_meta is not None
        assert shared_meta.get("availability") not in ("missing", "stale")

        # Non-anchor participant grant id/revision change with unchanged rw
        # mode must be detected through full audience grant evidence.
        id_grants = {}
        for name in ("alice", "bob", "carol"):
            id_grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/window-evidence",
                access="rw",
            )
        transport.probe_responses["/shared/window-evidence"] = _missing_probe(
            transport, "/shared/window-evidence"
        )
        fired["done"] = False

        async def replace_participant_grant(name):
            if not fired["done"]:
                fired["done"] = True
                service = gw._data_access()
                service.revoke_grant(
                    id_grants["bob"]["grant_id"], actor="admin"
                )
                service.create_grant(
                    actor="admin",
                    target="site",
                    path="/shared/window-evidence",
                    client="bob",
                    access="rw",
                )
            return await original_check(name)

        monkeypatch.setattr(
            gw, "_require_stdout_stderr_capability", replace_participant_grant
        )
        changed = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={
                "environment": "dev",
                "data_handles": [id_grants["alice"]["handle"]],
            },
        )
        assert changed.status != 200, await changed.text()
        assert (await changed.json())["code"] == (
            "shared_data_access_conflict"
        )
        assert transport.create_calls == []
        assert transport.submits == []
    finally:
        await close_gateway(gw, client)


async def test_second_auto_creation_keeps_fresh_auto_created_at(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/two-creates", access="rw"
        )
        transport.probe_responses["/project/two-creates"] = _missing_probe(
            transport, "/project/two-creates"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "two-creates-start",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        assert len(transport.create_calls) == 1
        first_metadata = gw._data_access().resource_source_metadata(
            grant["handle"]
        )
        assert first_metadata is not None
        first_created_at = first_metadata["auto_created_at"]
        await asyncio.sleep(0.02)

        # The directory vanishes again before activation; the second creation
        # must persist its fresh timestamp rather than the prior snapshot.
        transport.probe_responses["/project/two-creates"] = _missing_probe(
            transport, "/project/two-creates"
        )
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "two-creates-activation",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        activated = await gw.process_data_activations_once()
        assert activated and activated[0]["outcome"] == "activated"
        assert len(transport.create_calls) == 2
        second_metadata = gw._data_access().resource_source_metadata(
            grant["handle"]
        )
        assert second_metadata is not None
        assert second_metadata["auto_created_at"] > first_created_at
        assert second_metadata["verified_on_route"] is True
    finally:
        await close_gateway(gw, client)


async def test_operator_release_clears_pending_activation_cancel(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/operator-release", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "operator-release",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/operator-release"] = _missing_probe(
            transport, "/project/operator-release"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "operator-release-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        pending = gw.job_store.load_record(job_id)
        assert pending.state == jobs.TERMINAL
        assert pending.charged is True
        assert "uncancelled_scheduler:" in (pending.terminal_reason or "")

        async def unavailable_observation(rec):
            return jobs.SchedulerObservation(
                state=None, status="unavailable", code="route_unavailable"
            )

        original_observe = gw._managed_observe_dispatch
        gw._managed_observe_dispatch = unavailable_observation
        try:
            # Without scheduler proof or explicit operator confirmation,
            # release fails closed.
            refused = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=auth("tok-admin"),
                json={"reason": "operator release"},
            )
            assert refused.status != 200, await refused.text()

            confirmed = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "operator confirmed scheduler absence",
                    "confirm_absent": True,
                    "scheduler_evidence": "sacct: job CANCELLED",
                },
            )
        finally:
            gw._managed_observe_dispatch = original_observe
        assert confirmed.status == 200, await confirmed.text()
        released = gw.job_store.load_record(job_id)
        assert released.charged is False
        assert "uncancelled_scheduler:" not in (
            released.terminal_reason or ""
        )
        assert "scheduler_absent_confirmed" in (
            released.terminal_reason or ""
        )
        assert "scheduler_cancelled" not in (released.terminal_reason or "")
        assert released.operator_released is True
        assert released.operator == "admin"
        assert released.release_reason == (
            "operator confirmed scheduler absence"
        )
        assert released.scheduler_evidence == "sacct: job CANCELLED"
        assert released.confirmed_absent is True
        terminal_payload = gw.job_store.load_terminal(job_id)
        assert terminal_payload is not None
        assert terminal_payload["operator_released"] is True
        assert terminal_payload["operator"] == "admin"
        assert terminal_payload["release_reason"] == (
            "operator confirmed scheduler absence"
        )
        assert terminal_payload["scheduler_evidence"] == (
            "sacct: job CANCELLED"
        )
        assert terminal_payload["confirmed_absent"] is True
        assert terminal_payload["scheduler_absent"] is False
        assert terminal_payload["cancel_confirmed"] is True
        submission_payload = gw.job_store.load_submission(job_id)
        assert submission_payload is not None
        assert submission_payload["operator_released"] is True
        assert submission_payload["release_reason"] == (
            "operator confirmed scheduler absence"
        )

        # A fresh scheduler observation proving terminal state also clears the
        # retained charge without operator evidence.
        grant2 = await admin_grant(
            transport, client, path="/project/operator-release-observed", access="ro"
        )
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "operator-release-observed",
                "data_handles": [grant2["handle"]],
            },
        )
        assert start2.status == 200, await start2.text()
        job2 = (await start2.json())["job_id"]
        record2 = gw.job_store.load_record(job2)
        transport.probe_responses[
            "/project/operator-release-observed"
        ] = _missing_probe(transport, "/project/operator-release-observed")
        transport.pending_activation = {
            "job_id": job2,
            "deployment_generation": record2.generation,
            "nonce": "operator-release-observed-nonce",
            "plan_digest": record2.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record2.data_handles),
            "requested_at": time.time(),
        }
        denied2 = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job2 and item["outcome"] == "denied"
            for item in denied2
        )
        assert gw.job_store.load_record(job2).charged is True

        async def live_observation(rec):
            return jobs.SchedulerObservation(state="RUNNING", status="ok")

        original_observe = gw._managed_observe_dispatch
        gw._managed_observe_dispatch = live_observation
        try:
            live_refused = await client.post(
                f"/v1/jobs/{job2}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "operator confirms absence despite live job",
                    "confirm_absent": True,
                    "scheduler_evidence": "operator text",
                },
            )
        finally:
            gw._managed_observe_dispatch = original_observe
        assert live_refused.status == 409, await live_refused.text()
        still_live = gw.job_store.load_record(job2)
        assert still_live.charged is True
        assert "uncancelled_scheduler:" in (still_live.terminal_reason or "")

        async def terminal_observation(rec):
            return jobs.SchedulerObservation(state="COMPLETED", status="ok")

        gw._managed_observe_dispatch = terminal_observation
        try:
            observed = await client.post(
                f"/v1/jobs/{job2}/release",
                headers=auth("tok-admin"),
                json={"reason": "scheduler terminal observation"},
            )
        finally:
            gw._managed_observe_dispatch = original_observe
        assert observed.status == 200, await observed.text()
        released2 = gw.job_store.load_record(job2)
        assert released2.charged is False
        assert "uncancelled_scheduler:" not in (
            released2.terminal_reason or ""
        )
        assert ":scheduler_completed" in (released2.terminal_reason or "")
        assert ":scheduler_cancelled" not in (released2.terminal_reason or "")
        assert released2.operator_released is True
        assert released2.operator == "admin"
        terminal2 = gw.job_store.load_terminal(job2)
        assert terminal2 is not None
        assert terminal2["scheduler_absent"] is True
        assert terminal2["operator_released"] is True
    finally:
        await close_gateway(gw, client)


async def test_pending_cancel_capacity_reporting_matches_admission(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        install_preset_alias(
            gw,
            alias="site-short",
            target="site",
            queue="q1",
            environment="dev",
            client_id="alice",
            max_jobs=2,
        )
        grant = await admin_grant(
            transport, client, path="/project/capacity", access="ro"
        )
        before = await client.post(
            "/v1/targets/site-short/preview",
            headers=auth("tok-alice"),
            json={"data_handles": [grant["handle"]]},
        )
        assert before.status == 200, await before.text()
        before_remaining = (await before.json())["quota_remaining"]
        before_report = jobs.usage_report(
            gw._policy_snapshot(), gw.job_store.scan(), "alice", "site"
        )
        assert before_remaining["preset_slots"]["used"] == 0
        assert before_report["preset_slots"]["site-short"]["used"] == 0

        start = await client.post(
            "/v1/targets/site-short/sbatch",
            headers=auth("tok-alice"),
            json={
                "request_id": "capacity-pending-cancel",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/capacity"] = _missing_probe(
            transport, "/project/capacity"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "capacity-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert gw.job_store.load_record(job_id).charged is True

        after = await client.post(
            "/v1/targets/site-short/preview",
            headers=auth("tok-alice"),
            json={"data_handles": [grant["handle"]]},
        )
        assert after.status == 200, await after.text()
        after_remaining = (await after.json())["quota_remaining"]
        assert after_remaining["job_slots"] == (
            before_remaining["job_slots"] - 1
        )
        assert after_remaining["queue_slots"] == (
            before_remaining["queue_slots"] - 1
        )
        assert after_remaining["preset_slots"]["used"] == 1
        assert after_remaining["preset_slots"]["remaining"] == 1
        after_report = jobs.usage_report(
            gw._policy_snapshot(), gw.job_store.scan(), "alice", "site"
        )
        assert after_report["target"]["used"] == (
            before_report["target"]["used"] + 1
        )
        assert after_report["preset_slots"]["site-short"] == {
            "alias": "site-short",
            "max_jobs": 2,
            "used": 1,
            "remaining": 1,
        }
    finally:
        await close_gateway(gw, client)


async def test_pre_create_authorization_denial_not_persisted_as_stale(
    tmp_path, monkeypatch
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/precreate-auth", access="rw"
        )
        transport.probe_responses["/project/precreate-auth"] = _missing_probe(
            transport, "/project/precreate-auth"
        )
        original_probe = transport.data_probe
        calls = {"count": 0}

        async def revoke_on_creation_probe(target, request, **kwargs):
            calls["count"] += 1
            if calls["count"] == 2:
                gw._data_access().revoke_grant(
                    grant["grant_id"], actor="admin"
                )
            return await original_probe(target, request, **kwargs)

        transport.data_probe = revoke_on_creation_probe
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "precreate-auth",
                "data_handles": [grant["handle"]],
            },
        )
        transport.data_probe = original_probe
        assert start.status != 200, await start.text()
        assert (await start.json())["code"] in (
            "data_grant_revoked",
            "data_access_denied",
        )
        assert transport.create_calls == []
        metadata = gw._data_access().resource_source_metadata(
            grant["handle"]
        )
        assert metadata is not None
        assert metadata.get("availability") not in ("missing", "stale")
        assert metadata.get("availability_code") in (
            None,
            "data_grant_revoked",
            "data_access_denied",
        )
    finally:
        await close_gateway(gw, client)


async def test_activation_auto_create_rechecks_authorization_before_create(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/activation-race", access="rw"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "activation-race",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/activation-race"] = _missing_probe(
            transport, "/project/activation-race"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "activation-race-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        original_probe = transport.data_probe
        calls = {"count": 0}

        async def revoke_on_activation_probe(target, request, **kwargs):
            calls["count"] += 1
            if calls["count"] == 2:
                gw._data_access().revoke_grant(
                    grant["grant_id"], actor="admin"
                )
            return await original_probe(target, request, **kwargs)

        transport.data_probe = revoke_on_activation_probe
        denied = await gw.process_data_activations_once()
        transport.data_probe = original_probe
        assert any(
            item["job_id"] == job_id and item["outcome"] == "denied"
            for item in denied
        )
        assert transport.create_calls == []
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].reason_code in (
            "data_grant_revoked",
            "data_access_denied",
        )
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        metadata = gw._data_access().resource_source_metadata(
            grant["handle"]
        )
        assert metadata is not None
        assert metadata.get("availability") not in ("missing", "stale")
    finally:
        await close_gateway(gw, client)


async def test_confirm_terminal_cancellation_race_blocks_quota_release(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/cancel-race", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "cancel-race",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/cancel-race"] = _missing_probe(
            transport, "/project/cancel-race"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "cancel-race-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert gw.job_store.load_record(job_id).charged is True

        manager = gw._ensure_jobs()
        release_calls: list[str] = []
        original_release = manager.quota.release

        async def tracked_release(call_job_id, *, definitive, **kwargs):
            release_calls.append(call_job_id)
            return await original_release(
                call_job_id, definitive=definitive, **kwargs
            )

        manager.quota.release = tracked_release

        # Simulate a late acknowledgement reopening the record concurrently
        # with the retry cancellation confirmation.
        transport.cancel_fail = None
        original_cancel = transport.cancel_job

        async def cancel_and_reopen(target, **kwargs):
            def reopen(current):
                return dataclasses.replace(
                    current,
                    state=jobs.SUBMISSION_UNKNOWN,
                    terminal_reason=None,
                    terminal_at=None,
                    charged=True,
                    uncertainty_code="accepted_after_terminal",
                )

            gw.job_store.mutate_record(
                job_id,
                expected_revision=None,
                mutate=reopen,
                now=time.time(),
            )
            return await original_cancel(target, **kwargs)

        transport.cancel_job = cancel_and_reopen
        from compute_mcp.data_activation import DataActivationCoordinator

        gw._data_activation = DataActivationCoordinator(gw)
        await gw.process_data_activations_once()
        transport.cancel_job = original_cancel
        reopened = gw.job_store.load_record(job_id)
        assert reopened.state == jobs.SUBMISSION_UNKNOWN
        assert reopened.charged is True
        assert job_id not in release_calls

        # The operator release path also refuses to release quota when the
        # record is reopened before confirmation applies.
        grant2 = await admin_grant(
            transport, client, path="/project/operator-race", access="ro"
        )
        start2 = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "operator-race",
                "data_handles": [grant2["handle"]],
            },
        )
        assert start2.status == 200, await start2.text()
        job2 = (await start2.json())["job_id"]
        record2 = gw.job_store.load_record(job2)
        transport.probe_responses["/project/operator-race"] = _missing_probe(
            transport, "/project/operator-race"
        )
        transport.pending_activation = {
            "job_id": job2,
            "deployment_generation": record2.generation,
            "nonce": "operator-race-nonce",
            "plan_digest": record2.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record2.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"
        denied2 = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job2 and item["outcome"] == "denied"
            for item in denied2
        )
        assert gw.job_store.load_record(job2).charged is True

        async def observe_and_reopen(rec):
            def reopen(current):
                return dataclasses.replace(
                    current,
                    state=jobs.SUBMISSION_UNKNOWN,
                    terminal_reason=None,
                    terminal_at=None,
                    charged=True,
                    uncertainty_code="accepted_after_terminal",
                )

            gw.job_store.mutate_record(
                job2,
                expected_revision=None,
                mutate=reopen,
                now=time.time(),
            )
            return jobs.SchedulerObservation(state="CANCELLED", status="ok")

        original_observe = gw._managed_observe_dispatch
        gw._managed_observe_dispatch = observe_and_reopen
        try:
            raced = await client.post(
                f"/v1/jobs/{job2}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "raced operator release",
                    "confirm_absent": True,
                    "scheduler_evidence": "sacct raced",
                },
            )
        finally:
            gw._managed_observe_dispatch = original_observe
        assert raced.status != 200, await raced.text()
        reopened2 = gw.job_store.load_record(job2)
        assert reopened2.state == jobs.SUBMISSION_UNKNOWN
        assert reopened2.charged is True
        assert job2 not in release_calls
    finally:
        await close_gateway(gw, client)


async def test_activation_auto_create_rechecks_fresh_shared_audience(
    tmp_path, monkeypatch
):
    from compute_mcp import gateway_data as gd

    gw, transport, client = await make_gateway(tmp_path)
    try:
        grants = {}
        for name in ("alice", "bob", "carol"):
            grants[name] = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/audience-race",
                access="rw",
            )
        start = await client.post(
            "/v1/targets/site/shared",
            headers=auth("tok-alice"),
            json={
                "environment": "dev",
                "data_handles": [grants["alice"]["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/shared/audience-race"] = _missing_probe(
            transport, "/shared/audience-race"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "audience-race-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": True,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        original_audience = gd.current_shared_audience
        calls = {"count": 0}

        def changed_audience(gw_arg, record_arg):
            calls["count"] += 1
            if calls["count"] >= 2:
                return ("alice", "bob")
            return original_audience(gw_arg, record_arg)

        monkeypatch.setattr(gd, "current_shared_audience", changed_audience)
        denied = await gw.process_data_activations_once()
        assert any(
            item["job_id"] == job_id and item["outcome"] == "denied"
            for item in denied
        )
        assert transport.create_calls == []
        assert transport.activate_calls[-1].allowed is False
        assert transport.activate_calls[-1].reason_code == (
            "shared_data_access_conflict"
        )
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
    finally:
        await close_gateway(gw, client)


async def test_post_confirm_reopen_blocks_atomic_quota_release(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/post-confirm-race", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "post-confirm-race",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/post-confirm-race"] = _missing_probe(
            transport, "/project/post-confirm-race"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "post-confirm-race-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"
        denied = await gw.process_data_activations_once()
        assert denied and denied[0]["outcome"] == "denied"
        assert gw.job_store.load_record(job_id).charged is True

        manager = gw._ensure_jobs()
        original_release = manager.quota.release
        release_results: list[bool] = []

        async def reopen_on_release(call_job_id, *, definitive, **kwargs):
            def reopen(current):
                return dataclasses.replace(
                    current,
                    state=jobs.SUBMISSION_UNKNOWN,
                    terminal_reason=None,
                    terminal_at=None,
                    charged=True,
                    uncertainty_code="accepted_after_terminal",
                )

            gw.job_store.mutate_record(
                job_id,
                expected_revision=None,
                mutate=reopen,
                now=time.time(),
            )
            result = await original_release(
                call_job_id, definitive=definitive, **kwargs
            )
            release_results.append(result)
            return result

        manager.quota.release = reopen_on_release
        async def terminal_observation(rec):
            return jobs.SchedulerObservation(state="CANCELLED", status="ok")

        original_observe = gw._managed_observe_dispatch
        gw._managed_observe_dispatch = terminal_observation
        try:
            raced = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=auth("tok-admin"),
                json={"reason": "racing post-confirm release"},
            )
        finally:
            gw._managed_observe_dispatch = original_observe
            manager.quota.release = original_release
        assert raced.status == 409, await raced.text()
        reopened = gw.job_store.load_record(job_id)
        assert reopened.state == jobs.SUBMISSION_UNKNOWN
        assert reopened.charged is True
        assert release_results and release_results[-1] is False
    finally:
        await close_gateway(gw, client)


async def test_activation_cancel_failure_observed_terminal_releases_charge(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/observed-gone", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "observed-gone",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/observed-gone"] = _missing_probe(
            transport, "/project/observed-gone"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "observed-gone-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"

        async def failed_observation(rec):
            return jobs.SchedulerObservation(state="FAILED", status="ok")

        original_observe = gw._managed_observe_dispatch
        gw._managed_observe_dispatch = failed_observation
        try:
            denied = await gw.process_data_activations_once()
        finally:
            gw._managed_observe_dispatch = original_observe
        assert denied and denied[0]["outcome"] == "denied"
        final = gw.job_store.load_record(job_id)
        assert final.state == jobs.TERMINAL
        assert final.charged is False
        assert final.scheduler_state == "FAILED"
        assert not jobs.terminal_activation_cancel_pending(final)
        assert "uncancelled_scheduler" not in (final.terminal_reason or "")
        assert "data_source_missing" in (final.terminal_reason or "")
        assert ":scheduler_failed" in (final.terminal_reason or "")
        terminal_payload = gw.job_store.load_terminal(job_id)
        assert terminal_payload is not None
        assert terminal_payload["reason"] == final.terminal_reason
        assert terminal_payload["scheduler_state"] == "FAILED"
        assert terminal_payload["scheduler_absent"] is True
        assert transport.create_calls == []
    finally:
        await close_gateway(gw, client)


async def test_activation_retry_confirms_terminal_by_observation(tmp_path):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        grant = await admin_grant(
            transport, client, path="/project/retry-observe", access="ro"
        )
        start = await client.post(
            "/v1/targets/site/sbatch",
            headers=auth("tok-alice"),
            json={
                "queue": "q1",
                "environment": "dev",
                "request_id": "retry-observe",
                "data_handles": [grant["handle"]],
            },
        )
        assert start.status == 200, await start.text()
        job_id = (await start.json())["job_id"]
        record = gw.job_store.load_record(job_id)
        transport.probe_responses["/project/retry-observe"] = _missing_probe(
            transport, "/project/retry-observe"
        )
        transport.pending_activation = {
            "job_id": job_id,
            "deployment_generation": record.generation,
            "nonce": "retry-observe-nonce",
            "plan_digest": record.data_plan_digest,
            "target": "site",
            "shared": False,
            "handles": list(record.data_handles),
            "requested_at": time.time(),
        }
        transport.cancel_fail = "error"

        async def unavailable_observation(rec):
            return jobs.SchedulerObservation(
                state=None, status="unavailable", code="accounting_unavailable"
            )

        original_observe = gw._managed_observe_dispatch
        gw._managed_observe_dispatch = unavailable_observation
        try:
            denied = await gw.process_data_activations_once()
        finally:
            gw._managed_observe_dispatch = original_observe
        assert denied and denied[0]["outcome"] == "denied"
        pending = gw.job_store.load_record(job_id)
        assert pending.charged is True
        assert jobs.terminal_activation_cancel_pending(pending)

        async def terminal_observation(rec):
            return jobs.SchedulerObservation(state="CANCELLED", status="ok")

        gw._managed_observe_dispatch = terminal_observation
        try:
            from compute_mcp.data_activation import DataActivationCoordinator

            gw._data_activation = DataActivationCoordinator(gw)
            await gw.process_data_activations_once()
        finally:
            gw._managed_observe_dispatch = original_observe
        confirmed = gw.job_store.load_record(job_id)
        assert confirmed.state == jobs.TERMINAL
        assert confirmed.charged is False
        assert not jobs.terminal_activation_cancel_pending(confirmed)
        assert ":scheduler_cancelled" in (confirmed.terminal_reason or "")
    finally:
        await close_gateway(gw, client)


async def test_repeated_activation_denials_do_not_leak_quota(tmp_path):
    raw = make_raw(tmp_path)
    raw["clients"]["alice"]["access"]["site"]["max-jobs"] = 1
    raw["clients"]["alice"]["access"]["site"]["queues"]["q1"]["max-jobs"] = 1
    gw, transport, client = await make_gateway(tmp_path, raw=raw)
    try:
        grant = await admin_grant(
            transport, client, path="/project/repeat-denied", access="ro"
        )
        transport.probe_responses["/project/repeat-denied"] = _missing_probe(
            transport, "/project/repeat-denied"
        )

        async def terminal_observation(rec):
            return jobs.SchedulerObservation(state="FAILED", status="ok")

        original_observe = gw._managed_observe_dispatch
        for index in range(3):
            start = await client.post(
                "/v1/targets/site/sbatch",
                headers=auth("tok-alice"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": f"repeat-denied-{index}",
                    "data_handles": [grant["handle"]],
                },
            )
            assert start.status == 200, await start.text()
            job_id = (await start.json())["job_id"]
            record = gw.job_store.load_record(job_id)
            transport.pending_activation = {
                "job_id": job_id,
                "deployment_generation": record.generation,
                "nonce": f"repeat-denied-{index}",
                "plan_digest": record.data_plan_digest,
                "target": "site",
                "shared": False,
                "handles": list(record.data_handles),
                "requested_at": time.time(),
            }
            transport.cancel_fail = "error"
            gw._managed_observe_dispatch = terminal_observation
            try:
                denied = await gw.process_data_activations_once()
            finally:
                gw._managed_observe_dispatch = original_observe
            assert any(
                item["job_id"] == job_id and item["outcome"] == "denied"
                for item in denied
            ), denied
            final = gw.job_store.load_record(job_id)
            assert final.state == jobs.TERMINAL
            assert final.charged is False
            report = jobs.usage_report(
                gw._policy_snapshot(),
                gw.job_store.scan(),
                "alice",
                "site",
            )
            assert report["target"]["used"] == 0
    finally:
        await close_gateway(gw, client)
