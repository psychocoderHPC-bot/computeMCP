# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Managed gateway reconciliation and terminal-state regression tests."""

from __future__ import annotations

import asyncio
import copy
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs
from compute_mcp.config import parse_config
from compute_mcp.gateway import Gateway, JobNotReady

from test_gateway_multijob import managed_raw


def _result(status="ok", code="ok", records=()):
    return SimpleNamespace(
        status=status,
        code=code,
        records=tuple(records),
        observed_at="2023-11-14T22:13:20Z",
        parser_version="squeue-binding-v4",
        remote_cost=0,
    )


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )


def _sacct_timing():
    """Valid sacct submit/start/end bounds for a live test job."""
    now = time.time()
    return {
        "source": "sacct",
        "submit": _iso(now - 20.0),
        "start": _iso(now - 10.0),
        "end": _iso(now - 1.0),
    }


def _binding_row(target, kwargs, *, state="PENDING", source="squeue", **overrides):
    sid = kwargs.get("scheduler_id")
    row = {
        "source": source,
        "scheduler_id": str(sid) if sid is not None else "42",
        "state": state,
        "partition": kwargs.get("partition"),
        "job_name": jobs.managed_job_name(kwargs.get("managed_job_id")),
        "comment": "ignored-comment",
        "user": kwargs.get("site_user") or getattr(target, "user", None),
        "managed_job_id": kwargs.get("managed_job_id"),
    }
    cluster = kwargs.get("cluster")
    if cluster is not None:
        row["cluster"] = cluster
    row.update(overrides)
    return row


class ScriptedManagedTransport:
    """Typed transport double that refuses mismatched cancel bindings."""

    def __init__(self, *, scheduler_id: str = "42", cluster: str = "testcluster"):
        self.scheduler_id = scheduler_id
        self.cluster = cluster
        self.calls: list[tuple[str, str, dict]] = []
        self.states: dict[str, str] = {}
        self.observe_result = None  # callable(target, kwargs) -> result
        self.cancel_refuse = False
        self.scancel_calls: list[tuple[str, str]] = []
        self.submit_sequence: dict[str, list[str]] = {}
        self.job_name_binding_v1 = True

    def capabilities(self, target=None):
        return {
            "available": True,
            "operations": ["INSPECT", "SUBMIT", "ATTACH", "DETACH", "OBSERVE", "CANCEL"],
            "inspect_kinds": [],
            "protocol": 1,
            "helper_protocol": 1,
            "min_helper_protocol": 1,
            "mux_protocol": 1,
            "environment_support": True,
            "job_name_binding_v1": self.job_name_binding_v1,
            "stdout_stderr_separated": True,
            "test_only_estimate": True,
            "build_manifest_v2": True,
            "headless_jobs_v1": True,
            "target_workspace_v1": True,
            "job_artifacts_v1": True,
            "parser_versions": {
                "sinfo": "sinfo-delimited-v2",
                "squeue": "squeue-delimited-v4",
                "sacct": "sacct-delimited-v3",
                "sacctmgr": "sacctmgr-delimited-v1",
                "squeue_binding": "squeue-binding-v4",
                "sacct_binding": "sacct-binding-v4",
                "sbatch": "sbatch-delimited-v1",
            },
        }

    def _name(self, target):
        return getattr(target, "name", str(target))

    async def submit_plan(self, target, plan, **kwargs):
        name = self._name(target)
        seq = self.submit_sequence.get(name)
        sid = seq.pop(0) if seq else self.scheduler_id
        self.calls.append(("SUBMIT", name, dict(kwargs)))
        return _result(
            "ok",
            "accepted",
            [
                {
                    "scheduler_id": str(sid),
                    "cluster": self.cluster,
                    "managed_job_id": kwargs.get("managed_job_id"),
                }
            ],
        )

    async def attach_job(self, target, **kwargs):
        self.calls.append(("ATTACH", self._name(target), dict(kwargs)))
        return _result(
            "ok",
            "ok",
            [
                {
                    "relay_endpoint": "127.0.0.1:4100",
                    "node": "n1",
                    "container_endpoint": "127.0.0.1:4101",
                }
            ],
        )

    async def detach_job(self, target, **kwargs):
        self.calls.append(("DETACH", self._name(target), dict(kwargs)))
        return _result("ok", "detached", ())

    async def observe_job(self, target, **kwargs):
        name = self._name(target)
        self.calls.append(("OBSERVE", name, dict(kwargs)))
        if self.observe_result is not None:
            value = self.observe_result(target, kwargs)
            if asyncio.iscoroutine(value):
                value = await value
            return value
        state = self.states.get(name, "PENDING")
        return _result("ok", "ok", [_binding_row(target, kwargs, state=state)])

    async def cancel_job(self, target, **kwargs):
        name = self._name(target)
        self.calls.append(("CANCEL", name, dict(kwargs)))
        if self.cancel_refuse:
            return _result("inconclusive", "binding_mismatch", ())
        # The real helper verifies the complete binding before scancel; the
        # double mirrors that contract so mismatches never count as a cancel.
        required = (
            "managed_job_id",
            "partition",
            "site_user",
            "scheduler_id",
        )
        if any(not kwargs.get(key) for key in required):
            return _result("rejected", "missing_required_filter", ())
        self.scancel_calls.append((name, str(kwargs["scheduler_id"])))
        return _result(
            "ok", "cancel_requested", [{"scheduler_id": kwargs["scheduler_id"]}]
        )

    def ops(self, op: str, target: str | None = None) -> list[dict]:
        return [
            kwargs
            for name, tname, kwargs in self.calls
            if name == op and (target is None or target == tname)
        ]


class _Tunnel:
    def __init__(self, target, route):
        self.target = target
        self.route = route
        self.connection = object()
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = None
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


def _two_target_raw(*, pool_limit: int = 8) -> dict:
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = pool_limit
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 100
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    second = copy.deepcopy(raw["targets"]["rosi"])
    second["ssh_targets"] = ["rosi2"]
    second["cluster_id"] = "testcluster"
    raw["targets"]["rosi2"] = second
    for client_id in ("A", "B", "C"):
        access = raw["clients"][client_id]["access"]
        if "rosi" in access:
            access["rosi2"] = copy.deepcopy(access["rosi"])
    return raw


async def _new_gateway(tmp_path, raw, transport):
    gw = Gateway(
        parse_config(copy.deepcopy(raw)),
        state_root=tmp_path / "state",
        slurm_transport=transport,
    )

    async def opener(target, route, factor=None, generation=0):
        return _Tunnel(target, route)

    gw.route_opener = opener
    for target in raw["targets"]:
        await gw.open_target(target)
    return gw


async def _client(gw: Gateway):
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return client


def _auth(client_id: str = "A") -> dict[str, str]:
    return {"Authorization": f"Bearer tok-{client_id.lower()}"}


def _submit(client, target, request_id):
    return client.post(
        f"/v1/targets/{target}/sbatch",
        headers=_auth(),
        json={"queue": "short", "request_id": request_id},
    )


@pytest.mark.parametrize("order", ["forward", "reversed"])
async def test_http_query_reconcile_cancel_exact_job_identity_restart(
    tmp_path, order
):
    raw = _two_target_raw()
    transport1 = ScriptedManagedTransport()
    gw1 = await _new_gateway(tmp_path, raw, transport1)
    try:
        client1 = await _client(gw1)
        try:
            resp_a = await _submit(client1, "rosi", f"a-{order}")
            assert resp_a.status == 200, await resp_a.text()
            job_a = await resp_a.json()
            resp_b = await _submit(client1, "rosi2", f"b-{order}")
            assert resp_b.status == 200, await resp_b.text()
            job_b = await resp_b.json()
        finally:
            await client1.close()
        store = gw1.job_store
        # Older terminal history record reusing the same numeric scheduler id.
        terminal = jobs.JobRecord(
            job_id=jobs.new_job_id(),
            request_id="old-terminal",
            owner_client_id="A",
            target="rosi",
            kind="private",
            state=jobs.TERMINAL,
            slurm_job_id="42",
            cluster="testcluster",
            terminal_reason="completed",
            charged=False,
            created_at=1.0,
            updated_at=2.0,
        )
        store.save_record(terminal)
        rec_a = store.load_record(job_a["job_id"])
        rec_b = store.load_record(job_b["job_id"])
        # Control persisted creation order (restart scans sorted by created_at).
        if order == "forward":
            rec_a.created_at, rec_b.created_at = 10.0, 20.0
        else:
            rec_a.created_at, rec_b.created_at = 20.0, 10.0
        store.save_record(rec_a)
        store.save_record(rec_b)
    finally:
        await gw1.stop()

    # Restart over the same durable state with a fresh transport.
    transport2 = ScriptedManagedTransport()
    gw2 = await _new_gateway(tmp_path, raw, transport2)
    # Keep the background monitor's immediate startup pass out of the
    # per-job assertions; reconcile_job/stop are driven explicitly below.
    gw2._job_last_cycle = gw2._job_clock() + 10**6
    transport2.calls.clear()
    try:
        client = await _client(gw2)
        try:
            # Query the second live job through HTTP: only its target is asked.
            queried = await client.get(
                f"/v1/jobs/{job_b['job_id']}", headers=_auth()
            )
            assert queried.status == 200, await queried.text()
            assert transport2.ops("OBSERVE", "rosi2")
            assert transport2.ops("OBSERVE", "rosi") == []

            # Reconcile exactly the second job: still only its own transport.
            report = await gw2.jobs.reconcile_job(job_b["job_id"])
            assert report.total == 1
            assert transport2.ops("OBSERVE", "rosi2")
            assert transport2.ops("OBSERVE", "rosi") == []

            # Legacy numeric scheduler string refuses ambiguity (never first-match).
            with pytest.raises(jobs.AmbiguousJobMatch):
                await gw2.jobs.scheduler.query("42")
            with pytest.raises(jobs.AmbiguousJobMatch):
                await gw2.jobs.scheduler.cancel("42")
            assert transport2.ops("CANCEL") == []

            # Stop through HTTP: only rosi2 cancel/detach, never rosi.
            cancelled = await client.post(
                f"/v1/jobs/{job_b['job_id']}/cancel", headers=_auth()
            )
            assert cancelled.status == 200, await cancelled.text()
            body = await cancelled.json()
            assert body["state"] == jobs.STOPPING
            assert transport2.scancel_calls == [("rosi2", "42")]
            assert transport2.ops("CANCEL", "rosi") == []
            assert transport2.ops("DETACH", "rosi") == []

            store = gw2.job_store
            final_a = store.load_record(job_a["job_id"])
            final_b = store.load_record(job_b["job_id"])
            final_t = store.load_record(terminal.job_id)
            assert final_a.state == jobs.PENDING
            assert final_a.charged is True
            assert final_a.slurm_job_id == "42"
            assert final_b.state == jobs.STOPPING
            assert final_b.charged is True
            assert final_t.state == jobs.TERMINAL
            assert final_t.charged is False
            assert gw2.quota.counted("A", "rosi") == 1
            assert gw2.quota.counted("A", "rosi2") == 1
        finally:
            await client.close()
    finally:
        await gw2.stop()


def test_single_target_scheduler_resolution_uses_policy_cluster(tmp_path):
    raw = managed_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    cfg = parse_config(raw)
    target_cfg = cfg.targets["rosi"]
    assert target_cfg.cluster_id == "testcluster"
    assert target_cfg.slurm_policy is not None
    assert target_cfg.slurm_policy.cluster_id == "testcluster"
    gw = Gateway(cfg, state_root=tmp_path / "scope-state")
    gw._ensure_jobs()
    store = gw.job_store
    wrong_cluster = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="wrong-cluster",
        owner_client_id="A",
        target="rosi",
        kind="private",
        state=jobs.PENDING,
        slurm_job_id="42",
        cluster="other-cluster",
        created_at=1.0,
        updated_at=1.0,
    )
    matching = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="matching-cluster",
        owner_client_id="A",
        target="rosi",
        kind="private",
        state=jobs.PENDING,
        slurm_job_id="43",
        cluster="testcluster",
        created_at=2.0,
        updated_at=2.0,
    )
    store.save_record(wrong_cluster)
    store.save_record(matching)
    # Numeric lookup is scoped by the route policy cluster; a same-target
    # record from another cluster is not resolved.
    assert gw._resolve_scheduler_record("42") is None
    assert gw._resolve_scheduler_record("43").job_id == matching.job_id
    # Managed job id lookup also validates the route policy cluster.
    with pytest.raises(jobs.ManagedBindingError) as excinfo:
        gw._resolve_scheduler_record(wrong_cluster.job_id)
    assert excinfo.value.code == "cluster_mismatch"


async def test_mismatched_recycled_duplicate_binding_and_cancel(
    tmp_path,
):
    raw = _two_target_raw(pool_limit=2)
    transport = ScriptedManagedTransport()
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            resp = await _submit(client, "rosi", "mismatch-1")
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            record = gw.job_store.load_record(job["job_id"])
            token = record.correlation_token

            # Same number/user/partition but foreign managed name/comment is
            # rejected: no metadata applied, no terminal transition, no release.
            bad = _binding_row(
                gw.config.targets["rosi"],
                {
                    "scheduler_id": "42",
                    "managed_job_id": record.job_id,
                    "partition": record.partition,
                    "site_user": "agent",
                    "cluster": record.cluster,
                },
                state="COMPLETED",
                job_name="computemcp-foreign",
            )
            transport.observe_result = lambda target, kwargs: _result(
                "ok", "ok", [bad]
            )
            await gw.poll_jobs_once()
            held = gw.job_store.load_record(record.job_id)
            assert held.state != jobs.TERMINAL
            assert held.charged is True
            assert held.scheduler_code == "binding_mismatch"

            # Duplicate contradictory rows also fail closed.
            good = _binding_row(
                gw.config.targets["rosi"],
                {
                    "scheduler_id": "42",
                    "managed_job_id": record.job_id,
                    "partition": record.partition,
                    "site_user": "agent",
                    "cluster": record.cluster,
                },
                state="COMPLETED",
            )
            second = dict(good, state="RUNNING")
            transport.observe_result = lambda target, kwargs: _result(
                "ok", "ok", [good, second]
            )
            await gw.poll_jobs_once()
            held = gw.job_store.load_record(record.job_id)
            assert held.state != jobs.TERMINAL
            assert held.charged is True

            # Stale accounting with a definitive terminal state is unavailable,
            # not a guessed terminal transition/release.
            stale = dict(
                good,
                source="sacct",
                state="CANCELLED",
                submit="2000-01-01T00:00:00Z",
                start="2000-01-01T00:00:01Z",
                end="2000-01-01T00:00:02Z",
            )
            transport.observe_result = lambda target, kwargs: _result(
                "ok", "ok", [stale]
            )
            await gw.poll_jobs_once()
            held = gw.job_store.load_record(record.job_id)
            assert held.state != jobs.TERMINAL
            assert held.charged is True
            assert held.scheduler_status == "unavailable"
            assert held.scheduler_code == "accounting_unavailable"

            # Cancel with a mismatched binding never reaches scancel and keeps
            # the charge; helper fields are passed from the persisted record.
            transport.cancel_refuse = True
            refused = await client.post(
                f"/v1/jobs/{record.job_id}/cancel", headers=_auth()
            )
            assert refused.status != 200
            assert transport.scancel_calls == []
            assert "correlation_token" not in transport.ops("CANCEL", "rosi")[-1]
            assert transport.ops("CANCEL", "rosi")[-1]["partition"] == record.partition
            assert transport.ops("CANCEL", "rosi")[-1]["site_user"] == "agent"
            assert transport.ops("CANCEL", "rosi")[-1]["managed_job_id"] == record.job_id
            stopped = gw.job_store.load_record(record.job_id)
            assert stopped.state == jobs.STOPPING
            assert stopped.charged is True

            # Positive matching evidence cancels and then terminals exactly once.
            resp2 = await _submit(client, "rosi", "match-2")
            assert resp2.status == 200, await resp2.text()
            job2 = await resp2.json()
            record2 = gw.job_store.load_record(job2["job_id"])
            transport.cancel_refuse = False
            transport.observe_result = lambda target, kwargs: _result(
                "ok",
                "ok",
                [
                    _binding_row(
                        target,
                        kwargs,
                        state="RUNNING",
                        scheduler_id="42",
                        job_name=jobs.managed_job_name(record2.job_id),
                        comment=record2.correlation_token,
                    )
                ],
            )
            await gw.poll_jobs_once()
            okay = await client.post(
                f"/v1/jobs/{record2.job_id}/cancel", headers=_auth()
            )
            assert okay.status == 200, await okay.text()
            assert transport.scancel_calls == [("rosi", "42")]
            pub = await client.get(
                f"/v1/jobs/{record2.job_id}", headers=_auth()
            )
            assert pub.status == 200
            text = await pub.text()
            assert record2.correlation_token not in text
            assert "comment" not in text

            terminal_kwargs = {
                "scheduler_id": "42",
                "managed_job_id": record2.job_id,
                "partition": record2.partition,
                "site_user": "agent",
                "cluster": record2.cluster,
            }
            # A terminal squeue row without accounting timing must not
            # terminalize or release the charge.
            terminal_squeue_row = _binding_row(
                gw.config.targets["rosi"],
                terminal_kwargs,
                state="CANCELLED by 1000",
            )
            transport.observe_result = lambda target, kwargs: _result(
                "ok", "ok", [terminal_squeue_row]
            )
            await gw.poll_jobs_once()
            held = gw.job_store.load_record(record2.job_id)
            assert held.state == jobs.STOPPING
            assert held.charged is True
            assert held.scheduler_status == "unavailable"
            assert held.scheduler_code == "accounting_unavailable"

            releases = []
            original_release = gw.quota.release

            async def counting_release(job_id, *, definitive=False):
                if definitive:
                    releases.append(job_id)
                return await original_release(job_id, definitive=definitive)

            gw.quota.release = counting_release
            terminal_row = _binding_row(
                gw.config.targets["rosi"],
                terminal_kwargs,
                state="CANCELLED by 1000",
                **_sacct_timing(),
            )
            transport.observe_result = lambda target, kwargs: _result(
                "ok", "ok", [terminal_row]
            )
            await gw.poll_jobs_once()
            done = gw.job_store.load_record(record2.job_id)
            assert done.state == jobs.TERMINAL
            assert done.charged is False
            assert releases == [record2.job_id]
            await gw.poll_jobs_once()
            assert releases == [record2.job_id]
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_managed_lifecycle_forwards_provision_timeout_above_15s_to_transport(
    tmp_path,
):
    raw = _two_target_raw()
    raw["targets"]["rosi"]["provision_timeout"] = 17.0
    transport = ScriptedManagedTransport()
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            resp = await _submit(client, "rosi", "timeout-17")
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            record = gw.job_store.load_record(job_id)
            submit_kwargs = transport.ops("SUBMIT", "rosi")[-1]
            assert submit_kwargs["timeout_s"] == 17
            assert submit_kwargs["timeout"] == 27.0

            transport.observe_result = lambda target, kwargs: _result(
                "ok",
                "ok",
                [
                    _binding_row(
                        target,
                        kwargs,
                        state="RUNNING",
                        scheduler_id=record.slurm_job_id,
                        job_name=jobs.managed_job_name(record.job_id),
                        comment=record.correlation_token,
                    )
                ],
            )
            await gw.poll_jobs_once()
            assert gw.job_store.load_record(job_id).state == jobs.READY
            attach_kwargs = transport.ops("ATTACH", "rosi")[-1]
            assert attach_kwargs["timeout_s"] == 17
            assert attach_kwargs["timeout"] == 27.0

            detached = await client.post(
                f"/v1/jobs/{job_id}/detach", headers=_auth()
            )
            assert detached.status == 200, await detached.text()
            detach_kwargs = transport.ops("DETACH", "rosi")[-1]
            assert detach_kwargs["timeout_s"] == 17
            assert detach_kwargs["timeout"] == 27.0
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_binding_recovery_forwards_configured_accounting_lookback(tmp_path):
    raw = _two_target_raw(pool_limit=2)
    raw["targets"]["rosi"]["slurm"]["inspect"][
        "accounting-lookback-seconds"
    ] = 3600
    transport = ScriptedManagedTransport()
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            def hook(name, record):
                if name == "after_submit_accept":
                    raise RuntimeError("simulated crash after accept")

            gw.jobs._phase_hook = hook
            resp = await _submit(client, "rosi", "lookback-crash")
            assert resp.status >= 500, (resp.status, await resp.text())
            gw.jobs._phase_hook = None
            crashed = gw.job_store.scan()[0]
            assert crashed.slurm_job_id is None

            transport.observe_result = lambda target, kwargs: _result(
                "ok",
                "ok",
                [
                    _binding_row(
                        target,
                        kwargs,
                        state="PENDING",
                        job_name=jobs.managed_job_name(crashed.job_id),
                        comment=crashed.correlation_token,
                    )
                ],
            )
            await gw.jobs.reconcile_job(crashed.job_id)
            recovered = gw.job_store.load_record(crashed.job_id)
            assert recovered.slurm_job_id == "42"
            assert recovered.state == jobs.PENDING
            binding_observes = [
                kwargs
                for kwargs in transport.ops("OBSERVE", "rosi")
                if kwargs.get("scheduler_id") is None
            ]
            assert binding_observes
            assert all(
                kwargs.get("accounting_lookback_seconds") == 3600
                for kwargs in binding_observes
            )
            # Known-id observation does not carry the binding lookback field.
            assert all(
                "accounting_lookback_seconds" not in kwargs
                for kwargs in transport.ops("OBSERVE", "rosi")
                if kwargs.get("scheduler_id") is not None
            )
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_terminal_states_unavailable_codes_release_once_next_slot(
    tmp_path,
):
    raw = _two_target_raw(pool_limit=1)
    transport = ScriptedManagedTransport()
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            async def submit(request_id):
                resp = await _submit(client, "rosi", request_id)
                return resp, (await resp.json())

            resp, job = await submit("state-0")
            assert resp.status == 200, await resp.text()
            record = gw.job_store.load_record(job["job_id"])

            # CANCELLED by UID, DEADLINE, BOOT_FAIL, REVOKED (including
            # mixed case/spacing) all terminate and release exactly once,
            # freeing the single pool slot for the next submit.
            for index, raw_state in enumerate(
                (
                    "CANCELLED by 1000",
                    "DEADLINE",
                    "BOOT_FAIL",
                    "REVOKED",
                    "  revoked  ",
                )
            ):
                transport.observe_result = lambda target, kwargs, s=raw_state: _result(
                    "ok",
                    "ok",
                    [
                        _binding_row(
                            target,
                            kwargs,
                            state=s,
                            scheduler_id=record.slurm_job_id,
                            job_name=jobs.managed_job_name(record.job_id),
                            comment=record.correlation_token,
                            **_sacct_timing(),
                        )
                    ],
                )
                await gw.poll_jobs_once()
                done = gw.job_store.load_record(record.job_id)
                assert done.state == jobs.TERMINAL, raw_state
                assert done.charged is False
                assert gw.quota.counted("A", "rosi") == 0
                # Repeated terminal observation never double-releases or
                # reopens the slot accounting.
                await gw.poll_jobs_once()
                assert gw.job_store.load_record(record.job_id).charged is False
                resp, job = await submit(f"state-{index + 1}")
                assert resp.status == 200, await resp.text()
                record = gw.job_store.load_record(job["job_id"])

            # Requeue stays charged; unavailable accounting and controller
            # failures are distinct codes and never release quota.
            transport.observe_result = lambda target, kwargs: _result(
                "ok",
                "ok",
                [
                    _binding_row(
                        target,
                        kwargs,
                        state="REQUEUED",
                        scheduler_id=record.slurm_job_id,
                        job_name=jobs.managed_job_name(record.job_id),
                        comment=record.correlation_token,
                    )
                ],
            )
            await gw.poll_jobs_once()
            requeued = gw.job_store.load_record(record.job_id)
            assert requeued.state != jobs.TERMINAL
            assert requeued.charged is True
            denied = await _submit(client, "rosi", "blocked-requeue")
            assert denied.status == 409

            for status_code in (
                ("unavailable", "accounting_unavailable"),
                ("unavailable", "scheduler_unavailable"),
                ("unavailable", "permission_denied"),
            ):
                transport.observe_result = (
                    lambda target, kwargs, sc=status_code: _result(
                        sc[0], sc[1], []
                    )
                )
                await gw.poll_jobs_once()
                held = gw.job_store.load_record(record.job_id)
                assert held.state != jobs.TERMINAL
                assert held.charged is True
                assert held.scheduler_status == status_code[0]
                assert held.scheduler_code == status_code[1]
                denied = await _submit(client, "rosi", f"blocked-{status_code[1]}")
                assert denied.status == 409

            # Definitive terminal evidence later releases the slot once.
            transport.observe_result = lambda target, kwargs: _result(
                "ok",
                "ok",
                [
                    _binding_row(
                        target,
                        kwargs,
                        state="CANCELED",
                        scheduler_id=record.slurm_job_id,
                        job_name=jobs.managed_job_name(record.job_id),
                        comment=record.correlation_token,
                        **_sacct_timing(),
                    )
                ],
            )
            await gw.poll_jobs_once()
            terminal = gw.job_store.load_record(record.job_id)
            assert terminal.state == jobs.TERMINAL
            assert terminal.charged is False
            assert gw.quota.counted("A", "rosi") == 0
            final, _ = await submit("after-release")
            assert final.status == 200, await final.text()
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_poll_stop_attach_barriers_never_revert_or_publish(
    tmp_path,
):
    raw = _two_target_raw(pool_limit=3)
    raw["clients"]["A"]["access"]["rosi"]["max-jobs"] = 3
    raw["clients"]["A"]["access"]["rosi2"]["max-jobs"] = 3
    transport = ScriptedManagedTransport()
    observe_entered = asyncio.Event()
    observe_release = asyncio.Event()
    mode = {"observe": "block", "attach": "ok"}
    attach_entered = asyncio.Event()
    attach_release = asyncio.Event()

    def observe_result(target, kwargs):
        return _result(
            "ok",
            "ok",
            [_binding_row(target, kwargs, state="PENDING")],
        )

    async def blocking_observe(target, kwargs):
        name = getattr(target, "name", str(target))
        transport.calls.append(("OBSERVE", name, dict(kwargs)))
        if mode["observe"] == "block":
            observe_entered.set()
            await observe_release.wait()
            state = mode.get("block_state", "RUNNING")
        else:
            state = mode["observe"]
        row_overrides = (
            _sacct_timing()
            if jobs.scheduler_state_is_terminal(state)
            else {}
        )
        return _result(
            "ok",
            "ok",
            [
                _binding_row(
                    target,
                    kwargs,
                    state=state,
                    scheduler_id=kwargs.get("scheduler_id") or "42",
                    job_name=jobs.managed_job_name(kwargs.get("managed_job_id")),
                    comment="ignored-comment",
                    **row_overrides,
                )
            ],
        )

    async def blocking_attach(target, **kwargs):
        name = getattr(target, "name", str(target))
        transport.calls.append(("ATTACH", name, dict(kwargs)))
        attach_entered.set()
        await attach_release.wait()
        return _result(
            "ok",
            "ok",
            [
                {
                    "relay_endpoint": "127.0.0.1:4100",
                    "node": "n1",
                    "container_endpoint": "127.0.0.1:4101",
                }
            ],
        )

    transport.observe_result = blocking_observe
    transport.attach_job = blocking_attach
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            resp = await _submit(client, "rosi", "race-1")
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]

            # Poll awaits scheduler RUNNING; stop wins; late reply must not
            # revert STOPPING or publish an endpoint.
            poll_task = asyncio.create_task(gw._poll_one(job_id))
            await observe_entered.wait()
            cancelled = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=_auth()
            )
            assert cancelled.status == 200, await cancelled.text()
            assert (await cancelled.json())["state"] == jobs.STOPPING
            observe_release.set()
            result = await poll_task
            current = gw.job_store.load_record(job_id)
            assert current.state == jobs.STOPPING
            assert result.state == jobs.STOPPING
            assert current.charged is True
            assert current.relay_endpoint is None
            assert transport.ops("ATTACH") == []
            assert transport.ops("CANCEL")[-1]["managed_job_id"] == job_id
            assert transport.scancel_calls == [("rosi", "42")]

            # A second job: poll reaches STARTING, attach blocks, stop wins
            # during attach; mark_ready must reject and publish no endpoint.
            mode["observe"] = "RUNNING"
            transport.observe_result = blocking_observe
            resp2 = await _submit(client, "rosi", "race-2")
            assert resp2.status == 200, await resp2.text()
            job2 = (await resp2.json())["job_id"]
            poll_task2 = asyncio.create_task(gw._poll_one(job2))
            # First poll (PENDING -> STARTING -> attach) blocks in attach.
            # Use a bounded wait loop driven by the event, no sleeps.
            for _ in range(50):
                if attach_entered.is_set():
                    break
                await asyncio.sleep(0)
            assert attach_entered.is_set()
            cancelled2 = await client.post(
                f"/v1/jobs/{job2}/cancel", headers=_auth()
            )
            assert cancelled2.status == 200, await cancelled2.text()
            attach_release.set()
            returned = await poll_task2
            current2 = gw.job_store.load_record(job2)
            assert current2.state == jobs.STOPPING
            assert returned.state == jobs.STOPPING
            assert current2.relay_endpoint is None
            assert current2.ready_at is None
            assert current2.charged is True
            active = [
                record
                for record in gw.job_store.scan()
                if record.state != jobs.TERMINAL
            ]
            assert len(active) == 2
            assert all(record.charged for record in active)

            # Poll awaits scheduler success while stop sets STOPPING, then a
            # late terminal observation arrives.  The stale CAS reply cannot
            # transition or release; a fresh poll with terminal evidence does
            # so exactly once.
            resp3 = await _submit(client, "rosi", "race-3")
            assert resp3.status == 200, await resp3.text()
            job3 = (await resp3.json())["job_id"]
            mode["observe"] = "block"
            mode["block_state"] = "CANCELLED by 1000"
            observe_entered.clear()
            observe_release.clear()
            poll_task3 = asyncio.create_task(gw._poll_one(job3))
            await observe_entered.wait()
            cancelled3 = await client.post(
                f"/v1/jobs/{job3}/cancel", headers=_auth()
            )
            assert cancelled3.status == 200, await cancelled3.text()
            observe_release.set()
            await poll_task3
            held3 = gw.job_store.load_record(job3)
            assert held3.state == jobs.STOPPING
            assert held3.charged is True
            mode["observe"] = "CANCELLED by 1000"
            transport.observe_result = blocking_observe
            await gw._poll_one(job3)
            done3 = gw.job_store.load_record(job3)
            assert done3.state == jobs.TERMINAL
            assert done3.charged is False
            assert done3.scheduler_state == "CANCELLED"
            # Terminal is absorbing: another pass does not double-release.
            await gw._poll_one(job3)
            assert gw.job_store.load_record(job3).charged is False
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_old_helper_capability_fails_closed_without_numeric_cancel(
    tmp_path,
):
    raw = _two_target_raw(pool_limit=2)
    transport = ScriptedManagedTransport()
    transport.job_name_binding_v1 = False
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            resp = await _submit(client, "rosi", "old-helper")
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            await gw.poll_jobs_once()
            record = gw.job_store.load_record(job["job_id"])
            assert record.state == jobs.PENDING
            assert record.charged is True
            assert record.scheduler_code == "unsupported_capability"
            cancelled = await client.post(
                f"/v1/jobs/{job['job_id']}/cancel", headers=_auth()
            )
            assert cancelled.status != 200
            assert transport.scancel_calls == []
            assert gw.job_store.load_record(job["job_id"]).charged is True
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_managed_observe_cancel_forward_lifecycle_timeout(tmp_path):
    raw = _two_target_raw()
    transport = ScriptedManagedTransport()
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            resp = await _submit(client, "rosi", "observe-cancel-deadline")
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            record = gw.job_store.load_record(job_id)
            transport.observe_result = lambda target, kwargs: _result(
                "ok",
                "ok",
                [
                    _binding_row(
                        target,
                        kwargs,
                        state="PENDING",
                        scheduler_id=record.slurm_job_id,
                        job_name=jobs.managed_job_name(record.job_id),
                        comment=record.correlation_token,
                    )
                ],
            )
            await gw.poll_jobs_once()
            observe_calls = [
                kwargs
                for kwargs in transport.ops("OBSERVE", "rosi")
                if kwargs.get("scheduler_id") is not None
            ]
            assert observe_calls
            for kwargs in observe_calls:
                assert 25.0 <= kwargs["timeout"] <= 905.0
            assert observe_calls[-1]["timeout"] == 905.0

            cancelled = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=_auth()
            )
            assert cancelled.status == 200, await cancelled.text()
            cancel_calls = transport.ops("CANCEL", "rosi")
            assert cancel_calls
            assert cancel_calls[-1]["timeout"] == 905.0
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_managed_observe_cancel_lifecycle_fallback_timeout(tmp_path):
    class _LifecycleOnlyManagedTransport(ScriptedManagedTransport):
        observe_job = None
        cancel_job = None

        def __init__(self):
            super().__init__()
            self.lifecycle_calls: list[tuple[str, object, object]] = []

        async def lifecycle(self, target, request, *, timeout=None):
            self.lifecycle_calls.append(
                (request.op, request.timeout_s, timeout)
            )
            if request.op == "OBSERVE":
                row = _binding_row(
                    target,
                    {
                        "scheduler_id": request.scheduler_id,
                        "managed_job_id": request.managed_job_id,
                        "partition": request.partition,
                        "cluster": request.cluster,
                        "site_user": request.site_user,
                    },
                    state="PENDING",
                    source="squeue",
                )
                return _result("ok", "ok", [row])
            if request.op == "CANCEL":
                return _result(
                    "ok",
                    "cancel_requested",
                    [{"scheduler_id": request.scheduler_id}],
                )
            return _result("ok", "ok", ())

    raw = _two_target_raw()
    transport = _LifecycleOnlyManagedTransport()
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            resp = await _submit(client, "rosi", "lifecycle-fallback-deadline")
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await gw.poll_jobs_once()
            observes = [
                call for call in transport.lifecycle_calls if call[0] == "OBSERVE"
            ]
            assert observes
            assert observes[-1] == ("OBSERVE", None, 905.0)

            cancelled = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=_auth()
            )
            assert cancelled.status == 200, await cancelled.text()
            cancels = [
                call for call in transport.lifecycle_calls if call[0] == "CANCEL"
            ]
            assert cancels
            assert cancels[-1] == ("CANCEL", None, 905.0)
        finally:
            await client.close()
    finally:
        await gw.stop()


async def test_legacy_adapter_observe_and_cancel_retry_without_timeout(
    tmp_path,
):
    """Adapters that predate the timeout kwarg still observe and cancel."""

    class _NoTimeoutAdapter(ScriptedManagedTransport):
        def __init__(self):
            super().__init__()
            self.observe_without_timeout = []
            self.cancel_without_timeout = []

        async def observe_job(
            self,
            target,
            *,
            request_id,
            scheduler_id,
            plan_digest,
            managed_job_id,
            partition,
            site_user,
            cluster=None,
        ):
            kwargs = {
                "request_id": request_id,
                "scheduler_id": scheduler_id,
                "plan_digest": plan_digest,
                "managed_job_id": managed_job_id,
                "partition": partition,
                "site_user": site_user,
                "cluster": cluster,
            }
            self.observe_without_timeout.append(kwargs)
            row = _binding_row(
                target,
                kwargs,
                state="PENDING",
                source="squeue",
            )
            return _result("ok", "ok", [row])

        async def cancel_job(
            self,
            target,
            *,
            request_id,
            scheduler_id,
            plan_digest,
            managed_job_id,
            partition,
            site_user,
            cluster=None,
        ):
            kwargs = {
                "request_id": request_id,
                "scheduler_id": scheduler_id,
                "plan_digest": plan_digest,
                "managed_job_id": managed_job_id,
                "partition": partition,
                "site_user": site_user,
                "cluster": cluster,
            }
            if any(
                not kwargs.get(key)
                for key in (
                    "scheduler_id",
                    "managed_job_id",
                    "partition",
                    "site_user",
                )
            ):
                return _result("rejected", "missing_required_filter", ())
            self.cancel_without_timeout.append(kwargs)
            self.scancel_calls.append(
                (self._name(target), str(scheduler_id))
            )
            return _result(
                "ok",
                "cancel_requested",
                [{"scheduler_id": scheduler_id}],
            )

    raw = _two_target_raw()
    transport = _NoTimeoutAdapter()
    gw = await _new_gateway(tmp_path, raw, transport)
    try:
        client = await _client(gw)
        try:
            resp = await _submit(client, "rosi", "legacy-adapter-timeout")
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await gw.poll_jobs_once()
            assert transport.observe_without_timeout
            record = gw.job_store.load_record(job_id)
            assert record.scheduler_code != "unsupported_capability"
            assert record.state == jobs.PENDING
            cancelled = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=_auth()
            )
            assert cancelled.status == 200, await cancelled.text()
            assert transport.cancel_without_timeout
            assert transport.scancel_calls == [("rosi", str(record.slurm_job_id))]
        finally:
            await client.close()
    finally:
        await gw.stop()


async def _submitted_managed_record(tmp_path, transport, request_id):
    raw = _two_target_raw()
    gw = await _new_gateway(tmp_path, raw, transport)
    client = await _client(gw)
    try:
        resp = await _submit(client, "rosi", request_id)
        assert resp.status == 200, await resp.text()
        job_id = (await resp.json())["job_id"]
    finally:
        await client.close()
    return gw, gw.job_store.load_record(job_id)


@pytest.mark.parametrize("capability_case", ["missing", "empty", "malformed", "fallback"])
async def test_binding_parser_gate_missing_or_malformed_capability_fails_closed(
    tmp_path, capability_case
):
    transport = ScriptedManagedTransport()
    gw, record = await _submitted_managed_record(
        tmp_path, transport, f"parser-gate-{capability_case}"
    )
    try:
        original_capabilities = transport.capabilities

        def broken_capabilities(target=None):
            if capability_case == "fallback":
                raise RuntimeError("capability lookup failed")
            raw = original_capabilities(target)
            if capability_case == "missing":
                raw.pop("parser_versions", None)
            elif capability_case == "empty":
                raw["parser_versions"] = {}
            else:
                raw["parser_versions"] = {
                    "squeue_binding": "squeue-binding-v4"
                }
            return raw

        transport.capabilities = broken_capabilities
        observes_before = len(transport.ops("OBSERVE"))
        observation = await gw._managed_observe_dispatch(record)
        assert observation.status == "unavailable"
        assert observation.code == "unsupported_capability"
        assert observation.state is None
        assert len(transport.ops("OBSERVE")) == observes_before

        recover_record = copy.deepcopy(record)
        recover_record.slurm_job_id = None
        recover_record.state = jobs.SUBMISSION_UNKNOWN
        assert await gw._managed_recover_binding(recover_record) is None
        assert len(transport.ops("OBSERVE")) == observes_before
    finally:
        await gw.stop()


@pytest.mark.parametrize(
    "bad_value",
    [None, 1, ["squeue-binding-v4"]],
    ids=["none", "int", "list"],
)
async def test_binding_parser_gate_rejects_non_string_advertised_versions(
    tmp_path, bad_value
):
    transport = ScriptedManagedTransport()
    gw, record = await _submitted_managed_record(
        tmp_path, transport, f"parser-non-string-{type(bad_value).__name__}"
    )
    try:
        original_capabilities = transport.capabilities

        def malformed_capabilities(target=None):
            raw = original_capabilities(target)
            raw["parser_versions"] = {
                "squeue_binding": bad_value,
                "sacct_binding": "sacct-binding-v4",
            }
            return raw

        transport.capabilities = malformed_capabilities
        observes_before = len(transport.ops("OBSERVE"))
        observation = await gw._managed_observe_dispatch(record)
        assert observation.status == "unavailable"
        assert observation.code == "unsupported_capability"
        assert observation.state is None
        assert len(transport.ops("OBSERVE")) == observes_before
    finally:
        await gw.stop()


async def test_binding_parser_gate_rejects_stale_parser_with_single_capability_fetch(
    tmp_path,
):
    transport = ScriptedManagedTransport()
    gw, record = await _submitted_managed_record(
        tmp_path, transport, "parser-gate-stale"
    )
    try:
        capability_calls = []
        original_capabilities = transport.capabilities

        def counting_capabilities(target=None):
            capability_calls.append(getattr(target, "name", None))
            return original_capabilities(target)

        transport.capabilities = counting_capabilities

        def stale_observe(target, kwargs):
            return SimpleNamespace(
                status="ok",
                code="ok",
                records=[_binding_row(target, kwargs, state="PENDING")],
                parser_version="squeue-binding-v1",
            )

        transport.observe_result = stale_observe
        observation = await gw._managed_observe_dispatch(record)
        assert observation.status == "unavailable"
        assert observation.code == "unsupported_capability"
        assert len(capability_calls) == 1

        recover_record = copy.deepcopy(record)
        recover_record.slurm_job_id = None
        recover_record.state = jobs.SUBMISSION_UNKNOWN
        capability_calls.clear()
        assert await gw._managed_recover_binding(recover_record) is None
        assert len(capability_calls) == 1

        transport.observe_result = None
        capability_calls.clear()
        fresh = await gw._managed_observe_dispatch(record)
        assert fresh.status == "ok"
        assert fresh.state == "PENDING"
        assert len(capability_calls) == 1
    finally:
        await gw.stop()
