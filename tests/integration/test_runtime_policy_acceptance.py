# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""HTTP acceptance for runtime policy, draft, enrollment and timeout fixes.

Exercises the real Gateway HTTP surface, real config loader, real shell
helpers where applicable and the shared fake transports with temporary state.
"""

from __future__ import annotations

import asyncio
import copy
import json
import time

import pytest

from compute_mcp import jobs as jobcore
from compute_mcp.config import ConfigError, load_config
from compute_mcp.gateway import Gateway
from compute_mcp.slurm_policy import deployment_digest_for, deployment_identity_for

import i1_helpers as H
import managed_regression_helpers as R
import qe_helpers as Q


def _admin_access():
    return {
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
    }


async def test_http_inspect_cluster_threading_and_non_federated_sinfo_squeue(
    tmp_path,
):
    raw = Q.v2_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    raw["targets"]["rosi"]["slurm"]["inspect"]["cache-seconds"] = 0
    written = Q.write_v2_config(tmp_path / "cfg", raw)
    transport = Q.QETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            headers = Q.auth("token-alpaka")
            submitted = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={
                    "queue": "gpu-v100",
                    "environment": "development",
                    "request_id": "cluster-thread",
                },
            )
            assert submitted.status == 200, await submitted.text()
            job_id = (await submitted.json())["job_id"]
            store = env.gw.job_store
            assert store.load_record(job_id).cluster == "testcluster"

            # A configured route cluster never scopes sinfo/squeue partitions,
            # while an observed durable record cluster scopes jobs/diagnose and
            # accounting retains its db-backed cluster scope.
            async def inspect(operation, expected_cluster, *, body=None):
                transport.inspect_calls.clear()
                response = await client.post(
                    "/v1/targets/rosi/slurm",
                    headers=headers,
                    json=body or {"operation": operation},
                )
                assert response.status == 200, (
                    operation,
                    await response.text(),
                )
                assert transport.inspect_calls, operation
                request = transport.inspect_calls[-1]
                assert request.kind == operation
                assert request.filters.cluster == expected_cluster, operation

            await inspect("partitions", None)
            await inspect("jobs", "testcluster")
            await inspect(
                "accounting",
                "testcluster",
                body={"operation": "accounting", "job_id": job_id},
            )

            transport.inspect_calls.clear()
            diagnosed = await client.post(
                f"/v1/jobs/{job_id}/diagnose", headers=headers
            )
            assert transport.inspect_calls, await diagnosed.text()
            assert transport.inspect_calls[-1].kind == "diagnose"
            assert (
                transport.inspect_calls[-1].filters.cluster == "testcluster"
            )

            # Non-federated site: a plain local scheduler id (no observed
            # cluster) keeps sinfo/squeue operations local; accounting still
            # uses the configured route cluster for sacct storage selection.
            record = store.load_record(job_id)
            record.cluster = None
            store.save_record(record)
            await inspect("partitions", None)
            await inspect("jobs", None)
            await inspect(
                "accounting",
                "testcluster",
                body={"operation": "accounting", "job_id": job_id},
            )
            transport.inspect_calls.clear()
            diagnosed = await client.post(
                f"/v1/jobs/{job_id}/diagnose", headers=headers
            )
            assert transport.inspect_calls, await diagnosed.text()
            assert transport.inspect_calls[-1].kind == "diagnose"
            assert transport.inspect_calls[-1].filters.cluster is None
    finally:
        await env.gw.stop()


async def test_http_job_release_acl_body_order_and_conflicts(tmp_path):
    raw = R.two_target_raw(tmp_path)
    raw["clients"]["scoped"] = {
        "token": "tok-scoped",
        "label": "Scoped admin",
        "admin": True,
        "access": {"rosi": copy.deepcopy(raw["clients"]["admin"]["access"]["rosi"])},
    }
    transport = R.ScriptedManagedTransport(
        scheduler_id="42", cluster="testcluster"
    )
    env = await R.open_gateway(
        tmp_path, raw, transport, open_targets=("rosi", "rosi2")
    )
    try:
        store = env.gw._ensure_jobs().store
        job_id = "job-" + "a" * 32

        def seed():
            record = jobcore.JobRecord(
                job_id=job_id,
                request_id="seed-release",
                owner_client_id="A",
                target="rosi2",
                kind="private",
                state=jobcore.SUBMITTING,
            )
            store.save_record(record)
            store.save_submission(
                job_id, {"status": "intent", "dispatch_state": "reserved"}
            )
            return record

        seed()
        async with H.running_client(env.gw) as client:
            # Non-admin control routes are forbidden.
            non_admin = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=H.auth(H.A_TOKEN),
                json={"reason": "operator cleanup"},
            )
            assert non_admin.status == 403, await non_admin.text()

            # Scoped admin cannot touch a target outside its ACL. Foreign and
            # unknown ids look identical, and ACL already wins over body parse.
            for kwargs in (
                {"json": {"reason": "operator cleanup"}},
                {"data": "{not-json", "headers": {
                    **H.auth("tok-scoped"),
                    "Content-Type": "application/json",
                }},
            ):
                request_kwargs = dict(kwargs)
                request_headers = request_kwargs.pop(
                    "headers", H.auth("tok-scoped")
                )
                denied = await client.post(
                    f"/v1/jobs/{job_id}/release",
                    headers=request_headers,
                    **request_kwargs,
                )
                assert denied.status == 404, await denied.text()
            missing = await client.post(
                "/v1/jobs/" + "job-" + "0" * 32 + "/release",
                headers=H.auth("tok-scoped"),
                json={"reason": "operator cleanup"},
            )
            assert missing.status == 404
            assert store.load_record(job_id).state != jobcore.TERMINAL

            # In-ACL admin reaches body validation.
            admin = H.auth(H.ADMIN_TOKEN)
            malformed = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers={
                    **admin,
                    "Content-Type": "application/json",
                },
                data="{not-json",
            )
            assert malformed.status == 400, await malformed.text()
            assert (await malformed.json())["code"] == "invalid_request"
            for payload in ({}, {"reason": "   "}):
                invalid = await client.post(
                    f"/v1/jobs/{job_id}/release",
                    headers=admin,
                    json=payload,
                )
                assert invalid.status == 400, await invalid.text()
                assert (await invalid.json())["code"] == "invalid_request"

            # A scheduler id refuses operator release.
            record = store.load_record(job_id)
            record.slurm_job_id = "123"
            store.save_record(record)
            conflict = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=admin,
                json={"reason": "operator cleanup"},
            )
            assert conflict.status == 409, await conflict.text()
            assert (await conflict.json())["code"] == "conflict"
            record = store.load_record(job_id)
            record.slurm_job_id = None
            store.save_record(record)

            # A live dispatch lease is in flight and blocks release with 409.
            lease_submission = {
                "status": "submitting",
                "dispatch_state": "submitting",
                "authorized_at": time.time(),
                "dispatch_lease": jobcore._new_dispatch_lease(),
            }
            store.save_submission(job_id, lease_submission)
            in_flight = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=admin,
                json={
                    "reason": "operator claims absent",
                    "confirm_absent": True,
                    "scheduler_evidence": "squeue -u agent: no row",
                },
            )
            assert in_flight.status == 409, await in_flight.text()
            assert (await in_flight.json())["code"] == "conflict"
            owner = store.load_submission(job_id)["dispatch_lease"]["dispatch_owner"]
            assert owner == lease_submission["dispatch_lease"]["dispatch_owner"]
            assert store.load_record(job_id).state != jobcore.TERMINAL

            # A reserved unsent intent is released once with audit evidence.
            store.save_submission(
                job_id, {"status": "intent", "dispatch_state": "reserved"}
            )
            allowed = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=admin,
                json={"reason": "operator cleanup"},
            )
            assert allowed.status == 200, await allowed.text()
            assert store.load_record(job_id).state == jobcore.TERMINAL
            terminal = store.load_terminal(job_id)
            assert terminal is not None
            assert terminal.get("operator_released") is True
    finally:
        await env.gw.stop()


async def test_http_cli_mcp_job_wait_timeout_bounds(tmp_path):
    raw = Q.v2_raw()
    written = Q.write_v2_config(tmp_path / "cfg", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            headers = Q.auth("token-alpaka")
            submitted = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={
                    "queue": "gpu-v100",
                    "environment": "development",
                    "request_id": "wait-bounds",
                },
            )
            assert submitted.status == 200, await submitted.text()
            job_id = (await submitted.json())["job_id"]

            for bad in ("inf", "-inf", "nan", "1e309", "1e9", "86401", "-1"):
                response = await client.get(
                    f"/v1/jobs/{job_id}",
                    headers=headers,
                    params={"wait": "true", "timeout": bad},
                )
                assert response.status == 400, (
                    bad,
                    response.status,
                    await response.text(),
                )
                assert "timeout" in (await response.text()).lower()

            for bad in ("inf", "nan", "86401", "-1"):
                cli = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    "job-wait",
                    job_id,
                    "--timeout",
                    bad,
                )
                assert cli.returncode != 0, (bad, cli.stdout, cli.stderr)
                combined = (cli.stdout + cli.stderr).lower()
                assert "timeout" in combined or "invalid" in combined

            for bad in (float("inf"), 1e9, 86401, -1):
                err = await H.mcp_call_error(
                    base,
                    "token-alpaka",
                    "computeMCP_job_wait",
                    {"job_id": job_id, "timeout": bad},
                )
                assert err is not None
                assert "error" in type(err).__name__.lower() or "error" in str(err).lower()

            # The inclusive upper bound is accepted and an already terminal
            # job returns immediately.
            env.gw.job_store.record_terminal(
                job_id, "scheduler_completed", scheduler_state="COMPLETED"
            )
            ok = await client.get(
                f"/v1/jobs/{job_id}",
                headers=headers,
                params={"wait": "true", "timeout": "86400"},
            )
            assert ok.status == 200, await ok.text()
    finally:
        await env.gw.stop()


async def test_http_observe_cancel_905_deadline_and_legacy_timeout_fallback(
    tmp_path,
):
    raw = R.managed_raw(tmp_path)
    transport = R.ScriptedManagedTransport(
        scheduler_id="42", cluster="testcluster"
    )
    env = await R.open_gateway(tmp_path, raw, transport)
    try:
        async with H.running_client(env.gw) as client:
            submitted = await R.submit(client, "rosi", "deadline-1")
            assert submitted.status == 200, await submitted.text()
            job_id = (await submitted.json())["job_id"]
            await env.gw.poll_jobs_once()
            observes = [
                kwargs
                for kwargs in transport.ops("OBSERVE", "rosi")
                if kwargs.get("scheduler_id") is not None
            ]
            assert observes
            assert observes[-1]["timeout"] == 905.0

            cancelled = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=H.auth(H.A_TOKEN)
            )
            assert cancelled.status == 200, await cancelled.text()
            cancels = transport.ops("CANCEL", "rosi")
            assert cancels
            assert cancels[-1]["timeout"] == 905.0
    finally:
        await env.gw.stop()

    class NoTimeoutAdapter(R.ScriptedManagedTransport):
        def __init__(self):
            super().__init__(scheduler_id="43", cluster="testcluster")
            self.observed: list[dict] = []
            self.cancelled: list[dict] = []

        async def observe_job(
            self,
            target,
            *,
            request_id,
            scheduler_id,
            plan_digest,
            managed_job_id,
            correlation_token,
            partition,
            site_user,
            cluster=None,
        ):
            kwargs = {
                "request_id": request_id,
                "scheduler_id": scheduler_id,
                "plan_digest": plan_digest,
                "managed_job_id": managed_job_id,
                "correlation_token": correlation_token,
                "partition": partition,
                "site_user": site_user,
                "cluster": cluster,
            }
            self.observed.append(kwargs)
            return R.result(
                "ok",
                "ok",
                [
                    R.binding_row(
                        target, kwargs, state="PENDING", source="squeue"
                    )
                ],
                parser_version="squeue-binding-v3",
            )

        async def cancel_job(
            self,
            target,
            *,
            request_id,
            scheduler_id,
            plan_digest,
            managed_job_id,
            correlation_token,
            partition,
            site_user,
            cluster=None,
        ):
            kwargs = {
                "request_id": request_id,
                "scheduler_id": scheduler_id,
                "plan_digest": plan_digest,
                "managed_job_id": managed_job_id,
                "correlation_token": correlation_token,
                "partition": partition,
                "site_user": site_user,
                "cluster": cluster,
            }
            self.cancelled.append(kwargs)
            self.scancel_calls.append((self._name(target), str(scheduler_id)))
            return R.result(
                "ok",
                "cancel_requested",
                [{"scheduler_id": scheduler_id}],
                parser_version="scancel-v1",
            )

    adapter_root = tmp_path / "adapter"
    adapter_root.mkdir()
    adapter = NoTimeoutAdapter()
    env2 = await R.open_gateway(adapter_root, R.managed_raw(adapter_root), adapter)
    try:
        async with H.running_client(env2.gw) as client:
            submitted = await R.submit(client, "rosi", "adapter-timeout")
            assert submitted.status == 200, await submitted.text()
            job_id = (await submitted.json())["job_id"]
            await env2.gw.poll_jobs_once()
            assert adapter.observed
            record = env2.gw.job_store.load_record(job_id)
            assert record.scheduler_code != "unsupported_capability"
            cancelled = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=H.auth(H.A_TOKEN)
            )
            assert cancelled.status == 200, await cancelled.text()
            assert adapter.cancelled
            assert adapter.scancel_calls
    finally:
        await env2.gw.stop()


async def test_http_enrollment_approval_rollback_live_list_cli_and_deny_409(
    tmp_path, monkeypatch
):
    written = Q.write_example_config(
        tmp_path / "cfg", admin=True, allow_enrollment=True
    )
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            admin = Q.auth("token-operator")

            async def create(client_id):
                response = await client.post(
                    "/v1/enroll",
                    json={"client_id": client_id, "label": client_id},
                )
                assert response.status == 200, await response.text()
                return await response.json()

            async def approve(client_id):
                return await client.post(
                    f"/v1/enroll-requests/{client_id}/approve",
                    headers=admin,
                    json={
                        "access": {
                            "rosi": {
                                "max-jobs": 1,
                                "queues": {
                                    "gpu-v100": {
                                        "environments": ["development"],
                                        "max-jobs": 1,
                                    }
                                },
                            }
                        }
                    },
                )

            first = await create("newci")
            first_id = first["request_id"]
            config_before = written.config_path.read_text(encoding="utf-8")
            tokens_before = written.tokens_path.read_text(encoding="utf-8")
            mode_before = written.tokens_path.stat().st_mode & 0o777
            original_reload = env.gw.reload

            async def broken_reload():
                raise RuntimeError("simulated reload failure")

            monkeypatch.setattr(env.gw, "reload", broken_reload)
            failed = await approve(first_id)
            monkeypatch.setattr(env.gw, "reload", original_reload)
            assert failed.status >= 400, await failed.text()
            assert written.config_path.read_text(encoding="utf-8") == config_before
            assert written.tokens_path.read_text(encoding="utf-8") == tokens_before
            assert (written.tokens_path.stat().st_mode & 0o777) == mode_before
            listed = await client.get("/v1/enroll-requests", headers=admin)
            assert listed.status == 200, await listed.text()
            pending = {item["request_id"]: item for item in (await listed.json())["pending"]}
            assert pending[first_id]["status"] == "pending"

            approved = await approve(first_id)
            assert approved.status == 200, await approved.text()
            assert (await approved.json())["status"] == "approved"
            assert "newci" in load_config(
                written.config_path, token_file=str(written.tokens_path)
            ).clients

            denied_req = await create("denyci")
            denied_id = denied_req["request_id"]
            denied = await client.post(
                f"/v1/enroll-requests/{denied_id}/deny", headers=admin
            )
            assert denied.status == 200, await denied.text()

            listed = await client.get("/v1/enroll-requests", headers=admin)
            pending = {
                item["request_id"]: item
                for item in (await listed.json())["pending"]
            }
            assert first_id in pending
            assert pending[first_id]["status"] == "approved"
            assert denied_id not in pending

            cli = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "enrollments",
            )
            assert cli.returncode == 0, cli.stderr
            assert "STATUS" in cli.stdout
            assert "approved" in cli.stdout
            assert "newci" in cli.stdout
            assert denied_id not in cli.stdout

            race = await create("raceci")
            race_id = race["request_id"]
            started = asyncio.Event()
            release = asyncio.Event()

            async def slow_reload():
                started.set()
                await release.wait()
                return await original_reload()

            monkeypatch.setattr(env.gw, "reload", slow_reload)
            try:
                task = asyncio.create_task(approve(race_id))
                await asyncio.wait_for(started.wait(), timeout=5)
                denied_race = await client.post(
                    f"/v1/enroll-requests/{race_id}/deny", headers=admin
                )
                assert denied_race.status == 409, await denied_race.text()
                second = await approve(race_id)
                assert second.status == 409, await second.text()
                release.set()
                race_done = await asyncio.wait_for(task, timeout=10)
                assert race_done.status == 200, await race_done.text()
            finally:
                release.set()
                monkeypatch.setattr(env.gw, "reload", original_reload)
            listed = await client.get("/v1/enroll-requests", headers=admin)
            pending = {
                item["request_id"]: item
                for item in (await listed.json())["pending"]
            }
            assert pending[race_id]["status"] == "approved"
    finally:
        await env.gw.stop()


async def test_http_draft_zero_memory_preview_export_installer(tmp_path):
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["partitions"] = {
        "gpu-long": {"max-total-memory": "0"}
    }
    config_path = tmp_path / "config.toml"
    H.write_config(config_path, raw)
    env = await H.open_managed(
        tmp_path, raw=raw, config_path=config_path, mode="direct"
    )
    try:
        async with H.running_client(env.gw) as client:
            created = await client.post(
                "/v1/targets/rosi/drafts",
                headers=H.auth(H.A_TOKEN),
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "association": {"account": "proj-a", "qos": "normal"},
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                },
            )
            assert created.status == 200, await created.text()
            draft = await created.json()
            did = draft["draft_id"]
            fragment = draft["artifacts"]["toml_fragment"]
            assert "inherited resource-pool 'rosi-pool'" in fragment
            assert (
                "accepted by real loader" in draft["artifacts"]["report"]
            ), draft["artifacts"]["report"]

            exported = await client.post(
                f"/v1/targets/rosi/drafts/{did}/export",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert exported.status == 200, await exported.text()
            exported_body = await exported.json()
            assert (
                "inherited resource-pool 'rosi-pool'"
                in exported_body["toml_fragment"]
            )
            assert (
                "accepted by real loader" in exported_body["report"]
            ), exported_body["report"]

            before = config_path.read_bytes()
            preview = await client.post(
                f"/v1/targets/rosi/drafts/{did}/installer-preview",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert preview.status == 200, await preview.text()
            preview_body = await preview.json()
            assert preview_body["status"] == "ready"
            assert preview_body["validated"] is True
            assert config_path.read_bytes() == before
            assert not (config_path.parent / "systems").exists()

            applied = await client.post(
                f"/v1/targets/rosi/drafts/{did}/installer-apply",
                headers=H.auth(H.ADMIN_TOKEN),
                json={
                    "revision": 1,
                    "expected_revision": preview_body["config_revision_before"],
                    "confirm_digest": preview_body["fragment_digest"],
                },
            )
            assert applied.status == 200, await applied.text()
            assert (await applied.json())["status"] == "installed"
            loaded = load_config(config_path)
            assert "rosi-long" in loaded.targets
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_http_scoped_admin_draft_routes_acl_before_body(tmp_path):
    raw = Q.v2_raw()
    raw["targets"]["rosi2"] = copy.deepcopy(raw["targets"]["rosi"])
    raw["targets"]["rosi2"]["ssh_targets"] = ["rosi2"]
    raw["clients"]["scoped-admin"] = {
        "token": "tok-scoped-admin",
        "label": "Scoped operator",
        "admin": True,
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "gpu-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                    }
                },
            }
        },
    }
    tokens = {**Q.DEFAULT_TOKENS, "scoped-admin": "tok-scoped-admin"}
    written = Q.write_v2_config(tmp_path / "v2", raw, tokens=tokens)
    env = await Q.open_qe_gateway(
        tmp_path / "v2",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            for suffix in ("export", "installer-preview", "installer-apply"):
                path = f"/v1/targets/rosi2/drafts/draft-x/{suffix}"
                hidden = await client.post(
                    path,
                    headers=Q.auth("tok-scoped-admin"),
                    json={"revision": 1},
                )
                assert hidden.status == 404, (path, await hidden.text())
                assert (await hidden.json())["code"] == "not_found"
                malformed = await client.post(
                    path,
                    headers={
                        **Q.auth("tok-scoped-admin"),
                        "Content-Type": "application/json",
                    },
                    data="{not-json",
                )
                assert malformed.status == 404, (path, await malformed.text())
                unknown = await client.post(
                    f"/v1/targets/absent/drafts/draft-x/{suffix}",
                    headers=Q.auth("tok-scoped-admin"),
                    json={"revision": 1},
                )
                assert unknown.status == 404
    finally:
        await env.gw.stop()

    pin = "SHA256:" + "A" * 43
    scoped_raw = {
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
                "access": {
                    "frontier": {"max-jobs": 1},
                    "gpu03": {"max-jobs": 1},
                },
            },
            "scoped-admin": {
                "token": "scoped-token",
                "admin": True,
                "access": {"frontier": {"max-jobs": 1}},
            },
        },
    }
    legacy_path = tmp_path / "scoped.toml"
    H.write_config(legacy_path, scoped_raw)
    gateway = Gateway(load_config(legacy_path), state_root=tmp_path / "legacy-state")
    try:
        async with H.running_client(gateway) as client:
            for suffix in ("export", "installer-preview", "installer-apply"):
                path = f"/v1/targets/gpu03/drafts/draft-x/{suffix}"
                denied = await client.post(
                    path,
                    headers=H.auth("scoped-token"),
                    json={"revision": 1},
                )
                assert denied.status == 404, (path, await denied.text())
                assert (await denied.json())["code"] == "not_found"
                malformed = await client.post(
                    path,
                    headers={
                        **H.auth("scoped-token"),
                        "Content-Type": "application/json",
                    },
                    data="{not-json",
                )
                assert malformed.status == 404, (path, await malformed.text())
    finally:
        await gateway.stop()


async def test_canonical_clean_home_and_host_home_paths_stable_identity_and_preview(
    tmp_path,
):
    def raw_with(clean_home: str, host_home: str) -> dict:
        raw = Q.v2_raw()
        raw["targets"]["rosi"]["clean_home"] = clean_home
        raw["targets"]["rosi"]["container"]["host-home"] = host_home
        return raw

    def identity(config):
        target = config.targets["rosi"]
        profile = config.policy_snapshot.targets["rosi"].queues["gpu-v100"]
        return (
            config.policy_snapshot.revision,
            deployment_identity_for(target, profile, "development"),
            deployment_digest_for(target, profile, "development"),
        )

    base_written = Q.write_v2_config(
        tmp_path / "base", raw_with("work/clean", "/srv/home")
    )
    base_cfg = load_config(
        base_written.config_path, token_file=str(base_written.tokens_path)
    )
    base_rev, base_identity, base_digest = identity(base_cfg)
    assert base_cfg.targets["rosi"].clean_home == "work/clean"
    assert base_cfg.targets["rosi"].container.host_home == "/srv/home"

    variant_written = Q.write_v2_config(
        tmp_path / "variant", raw_with("/work/./clean/", "/srv/home/")
    )
    variant_cfg = load_config(
        variant_written.config_path, token_file=str(variant_written.tokens_path)
    )
    assert variant_cfg.targets["rosi"].clean_home == "work/clean"
    assert variant_cfg.targets["rosi"].container.host_home == "/srv/home"
    variant_rev, variant_identity, variant_digest = identity(variant_cfg)
    assert variant_rev == base_rev
    assert variant_identity["clean_home"] == base_identity["clean_home"]
    assert variant_identity["host_home"] == base_identity["host_home"]
    assert variant_digest == base_digest

    previews = []
    for root, written in (
        (tmp_path / "base", base_written),
        (tmp_path / "variant", variant_written),
    ):
        env = await Q.open_qe_gateway(
            root,
            config_path=written.config_path,
            tokens_path=written.tokens_path,
            transport=Q.QETransport(),
        )
        try:
            async with Q.running_client(env.gw) as client:
                response = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=Q.auth("token-alpaka"),
                    json={
                        "queue": "gpu-v100",
                        "environment": "development",
                    },
                )
                assert response.status == 200, await response.text()
                body = await response.json()
                previews.append(
                    (body["policy_revision"], body["plan_digest"])
                )
        finally:
            await env.gw.stop()
    assert previews[0] == previews[1]

    for clean_home, host_home in (
        ("../escape", "/srv/home"),
        ("work/clean", "/srv/../home"),
    ):
        bad = Q.write_v2_config(
            tmp_path / f"bad-{len(clean_home)}",
            raw_with(clean_home, host_home),
        )
        with pytest.raises(ConfigError):
            load_config(
                bad.config_path, token_file=str(bad.tokens_path)
            )
