# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Gateway/draft acceptance coverage for locked preset aliases (Task E).

All fixtures are synthetic and offline: temporary configs/stores, injected
Task A preset policies, fake transports and no live cluster/credentials.
"""

from __future__ import annotations

import asyncio
import copy
from types import SimpleNamespace

import pytest
from aiohttp import web

from compute_mcp import jobs as jobcore
from compute_mcp import presets
from compute_mcp.slurm_draft import (
    SlurmDraftService,
    _candidate_config_raw_v2,
    _require_source_access,
)
from compute_mcp.slurm_policy import (
    PlanInvalid,
    PolicyDenied,
    PolicyError,
    ResourceVector,
)
from test_gateway_v2 import (
    FakeTransport,
    auth,
    gateway_raw,
    http_client,
    open_gateway,
)

DEFINITIONS = {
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
    "rosi-bare": {
        "target": "rosi",
        "queue": "q-v100",
        "environment": "development",
    },
    "rosi-ungranted": {
        "target": "rosi",
        "queue": "q-v100",
        "environment": "development",
    },
}

GRANTS = {
    ("restricted", "rosi-short"): 1,
    ("restricted", "rosi-open-short"): 1,
    ("restricted", "rosi-bare"): 1,
}


def install_presets(gw, definitions_raw=None, grants=None):
    snapshot = gw._policy_snapshot()
    defs = presets.parse_preset_definitions_v2(
        copy.deepcopy(definitions_raw or DEFINITIONS),
        real_target_names=frozenset(snapshot.config.targets),
    )
    grant_map = {
        (client_id, alias): presets.PresetGrant(
            client_id,
            alias,
            max_jobs,
            f"clients.{client_id}.presets.{alias}",
        )
        for (client_id, alias), max_jobs in (grants or GRANTS).items()
    }
    policy = presets.resolve_preset_policy(snapshot, defs, grant_map)
    object.__setattr__(snapshot, "presets", policy)
    gw.policy_snapshot = snapshot
    return policy


async def open_alias_gateway(
    tmp_path,
    *,
    raw=None,
    state_name="state",
    admin=False,
    transport=None,
):
    raw_value = copy.deepcopy(raw if raw is not None else gateway_raw())
    env = await open_gateway(
        tmp_path,
        raw=raw_value,
        transport=transport,
        admin=admin,
        state_name=state_name,
    )
    policy = install_presets(env.gw)
    return env, policy


def _binding(policy, alias):
    return presets.make_preset_binding(policy.definitions[alias])


class FakeStore:
    def __init__(self, records=()):
        self._records = list(records)

    def snapshot(self):
        return SimpleNamespace(records=list(self._records), complete=True)

    def scan(self):
        return list(self._records)

    def try_load_record(self, job_id):
        for record in self._records:
            if record.job_id == job_id:
                return record
        return None


def _synthetic_preset_record(*, job_id, owner="restricted", alias="rosi-short"):
    record = jobcore.JobRecord(
        job_id=job_id,
        request_id="req-" + job_id,
        owner_client_id=owner,
        target="rosi",
        kind="private",
        schema_version=4,
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        deployment_id="rosi/queues/q-v100/environments/development",
        deployment_identity={
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
            "partition": "gpu-v100-int",
            "deployment_id": "rosi/queues/q-v100/environments/development",
        },
        recipe_build_revision="sha256:" + "5" * 64,
        requested_selectors={
            "queue": {"named": "q-v100"},
            "environment": {"named": "development"},
            "target": {"named": alias},
        },
        resources=ResourceVector(
            nodes=1, gpus=1, cpus=12, memory_mib=75000
        ),
        walltime_minutes=30,
        intent_digest="sha256:" + "1" * 64,
        plan_digest="sha256:" + "2" * 64,
        policy_revision="rev-test",
        state=jobcore.PENDING,
        charged=True,
        selector=alias,
        preset_alias=alias,
        preset_binding_digest="sha256:" + "3" * 64,
        preset_lock_digest="sha256:" + "4" * 64,
        preset_parent_chain=(alias,),
    )
    return record


async def test_alias_preview_additive_fields_discovery_and_physical_stability(
    tmp_path,
):
    env, policy = await open_alias_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        binding = _binding(policy, "rosi-short")
        assert body["target"] == "rosi"
        assert body["physical_target"] == "rosi"
        assert body["selector"] == "rosi-short"
        assert body["preset"] == "rosi-short"
        assert body["queue"] == "q-v100"
        assert body["environment"] == "development"
        assert body["walltime_minutes"] == 30
        assert body["resources"] == {
            "nodes": 1,
            "gpus": 1,
            "cpus": 12,
            "memory_mib": 75000,
        }
        assert body["preset_locks"] == {
            "allocation.gpus-per-node": 1,
            "allocation.nodes": 1,
            "environment": "development",
            "queue": "q-v100",
            "slurm.sbatch.time": 30,
        }
        assert body["preset_binding_digest"] == binding.binding_digest
        assert body["preset_lock_digest"] == binding.lock_digest
        assert body["planned"]["selector"] == "rosi-short"
        assert body["planned"]["preset"] == "rosi-short"
        assert body["planned"]["preset_locks"] == body["preset_locks"]
        assert body["planned"]["preset_binding_digest"] == binding.binding_digest
        assert body["planned"]["preset_lock_digest"] == binding.lock_digest
        assert set(body["rendered"]) == {
            "sbatch_argv",
            "srun_argv",
            "renderer_revision",
            "plan_digest",
            "mode",
            "sbatch_script_sha256",
        }
        expected_preset = {
            "alias": "rosi-short",
            "max_jobs": 1,
            "used": 0,
            "remaining": 1,
        }
        assert body["quota_remaining"]["preset_slots"] == expected_preset
        assert body["budgets"]["preset"] == expected_preset
        assert body["budgets"]["preset_slots"] == expected_preset
        assert body["budgets"]["target"] == body["quota_remaining"]["job_slots"]
        assert body["quota_available"] is True

        # The physical target preview keeps its established fields and identity.
        direct = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert direct.status == 200, await direct.text()
        direct_body = await direct.json()
        assert direct_body["target"] == "rosi"
        assert direct_body["physical_target"] == "rosi"
        assert direct_body["selector"] == "rosi"
        assert direct_body["preset"] is None
        assert direct_body["preset_locks"] == {}
        assert direct_body["preset_binding_digest"] is None
        assert direct_body["preset_lock_digest"] is None
        assert direct_body["budgets"]["preset"] is None
        assert "preset_slots" not in direct_body["quota_remaining"]

        # Discovery exposes granted aliases only through preset maps.
        target_list = await client.get(
            "/v1/targets", headers=auth("tok-restricted")
        )
        assert target_list.status == 200
        listed = (await target_list.json())["targets"]
        names = [item["name"] for item in listed]
        assert "rosi-short" not in names
        rosi_item = next(item for item in listed if item["name"] == "rosi")
        assert set(rosi_item["effective_rights"]["presets"]) == {
            "rosi-short",
            "rosi-open-short",
            "rosi-bare",
        }
        status_resp = await client.get(
            "/v1/targets/rosi", headers=auth("tok-restricted")
        )
        status = await status_resp.json()
        assert set(status["effective_rights"]["presets"]) == {
            "rosi-short",
            "rosi-open-short",
            "rosi-bare",
        }
        assert "rosi-ungranted" not in status["effective_rights"]["presets"]
        assert set(status["slurm_capabilities"]["presets"]) == {
            "rosi-short",
            "rosi-open-short",
            "rosi-bare",
        }

        outside = await client.get(
            "/v1/targets", headers=auth("tok-outsider")
        )
        assert outside.status == 200
        assert (await outside.json())["targets"] == []
    finally:
        await client.close()
        await env.gw.stop()


async def test_alias_open_pair_locks_error_codes_and_submit(tmp_path):
    transport = FakeTransport()
    env, _policy = await open_alias_gateway(tmp_path, transport=transport)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        open_preview = await client.post(
            "/v1/targets/rosi-open-short/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert open_preview.status == 200, await open_preview.text()
        open_body = await open_preview.json()
        assert open_body["target"] == "rosi"
        assert open_body["selector"] == "rosi-open-short"
        assert open_body["preset"] == "rosi-open-short"
        assert open_body["walltime_minutes"] == 15
        assert set(open_body["preset_locks"]) == {
            "allocation.gpus-per-node",
            "allocation.nodes",
            "slurm.sbatch.time",
        }

        # Conflicting locked walltime -> 422 preset_locked with safe path only.
        conflict = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"walltime": "00:10:00"},
        )
        assert conflict.status == 422, await conflict.text()
        conflict_body = await conflict.json()
        assert conflict_body["code"] == "preset_locked"
        assert conflict_body["path"] == "slurm.sbatch.time"
        assert "slurm.sbatch.time" in conflict_body["message"]
        assert "00:10:00" not in conflict_body["message"]

        equal = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"walltime": "00:30:00"},
        )
        assert equal.status == 200, await equal.text()
        assert (await equal.json())["walltime_minutes"] == 30

        null_time = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"walltime": None},
        )
        assert null_time.status == 422, await null_time.text()
        assert (await null_time.json())["path"] == "slurm.sbatch.time"

        node_conflict = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"overrides": {"nodes": 2}},
        )
        assert node_conflict.status == 422, await node_conflict.text()
        node_body = await node_conflict.json()
        assert node_body["code"] == "preset_locked"
        assert node_body["path"] == "allocation.nodes"

        equal_nodes = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"overrides": {"nodes": 1}},
        )
        assert equal_nodes.status == 200, await equal_nodes.text()

        # Planner cap failure stays plan_invalid, distinct from preset_locked.
        cap = await client.post(
            "/v1/targets/rosi-bare/preview",
            headers=auth("tok-restricted"),
            json={"overrides": {"gpus-per-node": 99}},
        )
        assert cap.status == 422, await cap.text()
        cap_body = await cap.json()
        assert cap_body["code"] == "plan_invalid"
        assert "path" not in cap_body

        # Alias submit uses the physical target and dispatches once.
        assert transport.submits == []
        submitted = await client.post(
            "/v1/targets/rosi-short/sbatch",
            headers=auth("tok-restricted"),
            json={"request_id": "alias-submit-1"},
        )
        assert submitted.status == 200, await submitted.text()
        job = await submitted.json()
        assert job["target"] == "rosi"
        assert len(transport.submits) == 1
        assert transport.submits[0][0].target == "rosi"

        denied_submit = await client.post(
            "/v1/targets/rosi-short/sbatch",
            headers=auth("tok-restricted"),
            json={"request_id": "alias-submit-2", "walltime": "00:10:00"},
        )
        assert denied_submit.status == 422
        assert (await denied_submit.json())["code"] == "preset_locked"
        assert len(transport.submits) == 1
    finally:
        await client.close()
        await env.gw.stop()


async def test_alias_denied_surfaces_acl_admin_and_legacy_markers(tmp_path):
    admin_env, _ = await open_alias_gateway(
        tmp_path, state_name="state-admin", admin=True
    )
    env, _ = await open_alias_gateway(tmp_path, state_name="state-main")
    client = await http_client(env.gw, env.gw.create_app())
    admin_client = await http_client(admin_env.gw, admin_env.gw.create_app())
    try:
        denied = [
            ("POST", "/v1/targets/rosi-short/open", {"factor": None}),
            ("POST", "/v1/targets/rosi-short/connect", {}),
            ("POST", "/v1/targets/rosi-short/refresh", {}),
            ("POST", "/v1/targets/rosi-short/stop", {}),
            ("POST", "/v1/targets/rosi-short/shared", {}),
            ("POST", "/v1/targets/rosi-short/slurm", {"operation": "partitions"}),
            ("POST", "/v1/targets/rosi-short/sbatch-test", {}),
            ("GET", "/v1/targets/rosi-short", None),
            ("GET", "/v1/targets/rosi-short/slurm-capabilities", None),
            ("POST", "/v1/targets/rosi-short/drafts", {}),
            ("GET", "/v1/targets/rosi-short/drafts/draft-x", None),
            ("POST", "/v1/targets/rosi-short/drafts/draft-x/revoke", {}),
            ("POST", "/v1/targets/rosi-short/drafts/draft-x/export", {}),
            (
                "POST",
                "/v1/targets/rosi-short/drafts/draft-x/installer-preview",
                {},
            ),
            (
                "POST",
                "/v1/targets/rosi-short/drafts/draft-x/installer-apply",
                {},
            ),
        ]
        for method, path, payload in denied:
            kwargs = {"headers": auth("tok-restricted")}
            if payload is not None:
                kwargs["json"] = payload
            response = await client.request(method, path, **kwargs)
            assert response.status == 403, (path, response.status, await response.text())
            body = await response.json()
            assert body["code"] == "operation_denied", path

        # Unknown/ungranted aliases collapse to not_found.
        for token in ("tok-cpuonly", "tok-outsider"):
            response = await client.get(
                "/v1/targets/rosi-short", headers=auth(token)
            )
            assert response.status == 404, (token, response.status)
            assert (await response.json())["code"] == "not_found"
            preview = await client.post(
                "/v1/targets/rosi-short/preview",
                headers=auth(token),
                json={},
            )
            assert preview.status == 404
            assert (await preview.json())["code"] == "not_found"
        unknown_preview = await client.post(
            "/v1/targets/ghost-short/preview",
            headers=auth("tok-restricted"),
            json={},
        )
        assert unknown_preview.status == 404
        assert (await unknown_preview.json())["code"] == "not_found"

        # Shared preview kind with an authorized alias is denied.
        shared_preview = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"kind": "shared"},
        )
        assert shared_preview.status == 403
        assert (await shared_preview.json())["code"] == "operation_denied"

        # Alias selectors on job-scoped routes require an explicit matching id.
        exec_no_id = await client.post(
            "/v1/exec",
            headers=auth("tok-restricted"),
            json={"target": "rosi-short", "command": "true"},
        )
        assert exec_no_id.status == 403
        assert (await exec_no_id.json())["code"] == "operation_denied"
        files_no_id = await client.get(
            "/v1/files/stat?target=rosi-short&path=/tmp/x",
            headers=auth("tok-restricted"),
        )
        assert files_no_id.status == 403
        exec_bad_id = await client.post(
            "/v1/exec",
            headers=auth("tok-restricted"),
            json={
                "target": "rosi-short",
                "command": "true",
                "job_id": "job-" + "f" * 32,
            },
        )
        assert exec_bad_id.status == 404
        session_no_id = await client.post(
            "/v1/sessions",
            headers=auth("tok-restricted"),
            json={"target": "rosi-short"},
        )
        assert session_no_id.status == 403
        assert (await session_no_id.json())["code"] == "operation_denied"

        # Legacy preset markers are still rejected on canonical and alias paths.
        legacy_alias = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"preset": "rosi-short"},
        )
        assert legacy_alias.status == 400
        assert (await legacy_alias.json())["code"] == "invalid_request"
        legacy_physical = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"preset": "rosi-short"},
        )
        assert legacy_physical.status == 400
        assert (await legacy_physical.json())["code"] == "invalid_request"

        # Explicit admin/wildcard still gets no alias rights.
        admin_preview = await admin_client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-admin"),
            json={},
        )
        assert admin_preview.status == 404
        assert (await admin_preview.json())["code"] == "not_found"
        admin_open = await admin_client.post(
            "/v1/targets/rosi-short/open",
            headers=auth("tok-admin"),
            json={},
        )
        assert admin_open.status == 404
        admin_targets = await admin_client.get(
            "/v1/targets", headers=auth("tok-admin")
        )
        assert admin_targets.status == 200
        admin_list = (await admin_targets.json())["targets"]
        assert "rosi-short" not in [item["name"] for item in admin_list]
        rosi_admin = next(
            item for item in admin_list if item["name"] == "rosi"
        )
        assert rosi_admin["effective_rights"].get("presets", {}) == {}
    finally:
        await client.close()
        await admin_client.close()
        await env.gw.stop()
        await admin_env.gw.stop()


async def test_alias_job_visibility_job_scoped_access_and_quota_slots(
    tmp_path,
):
    env, policy = await open_alias_gateway(tmp_path)
    gw = env.gw
    record = _synthetic_preset_record(job_id="job-" + "a" * 32)
    store = FakeStore([record])
    gw.job_store = store
    gw.jobs = SimpleNamespace()
    client = await http_client(gw, gw.create_app())
    try:
        restricted = gw.auth.authenticate_bearer("Bearer tok-restricted")
        alpaka = gw.auth.authenticate_bearer("Bearer tok-alpaka")
        assert gw._job_record_visible(restricted, record) is True
        assert gw._job_record_visible(alpaka, record) is False
        assert (
            gw._authorized_alias_job(restricted, "rosi-short", record.job_id)
            is record
        )
        assert gw.resolve_job(restricted, "rosi-short", record.job_id) is record
        with pytest.raises(PolicyDenied):
            gw._authorized_alias_job(restricted, "rosi-short", None)
        with pytest.raises(web.HTTPNotFound):
            gw._authorized_alias_job(
                restricted, "rosi-short", "job-" + "b" * 32
            )

        # File selector helper resolves only the matching stored job.
        query_request = SimpleNamespace(
            query={"target": "rosi-short", "job_id": record.job_id}
        )
        assert gw._file_job_id(restricted, query_request) == record.job_id
        missing_request = SimpleNamespace(query={"target": "rosi-short"})
        with pytest.raises(PolicyDenied):
            gw._file_job_id(restricted, missing_request)

        # list_jobs filters by stored alias identity and owner visibility.
        jobs = gw.list_jobs(restricted, "rosi-short")
        assert [job["job_id"] for job in jobs] == [record.job_id]
        assert jobs[0]["target"] == "rosi"
        assert jobs[0]["selector"] == "rosi-short"
        assert jobs[0]["preset"] == "rosi-short"
        assert [job["job_id"] for job in gw.list_jobs(restricted, "rosi")] == [
            record.job_id
        ]
        with pytest.raises(PolicyError):
            gw.list_jobs(alpaka, "rosi-short")

        # Job-scoped /jobs/{id} accepts the owner's stored alias job.
        async def _refresh(job_id):
            return record

        gw.refresh_job_if_stale = _refresh  # type: ignore[assignment]
        own_job = await client.get(
            f"/v1/jobs/{record.job_id}", headers=auth("tok-restricted")
        )
        assert own_job.status == 200, await own_job.text()
        assert (await own_job.json())["target"] == "rosi"
        sibling_job = await client.get(
            f"/v1/jobs/{record.job_id}", headers=auth("tok-alpaka")
        )
        assert sibling_job.status == 404

        # Preview budgets include the alias grant slots from the durable store.
        preview = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body["quota_remaining"]["preset_slots"] == {
            "alias": "rosi-short",
            "max_jobs": 1,
            "used": 1,
            "remaining": 0,
        }
        assert preview_body["budgets"]["preset"]["remaining"] == 0
        assert preview_body["budgets"]["preset_slots"]["used"] == 1
        assert preview_body["quota_available"] is False

        # Revocation does not hide an already stored job from its owner.
        revoked_policy = presets.ResolvedPresetPolicy(
            definitions=policy.definitions,
            grants={},
            revision="",
        )
        object.__setattr__(gw._policy_snapshot(), "presets", revoked_policy)
        assert gw._job_record_visible(restricted, record) is True
        assert gw._authorized_job(restricted, record.job_id) is record
        assert gw._authorized_alias_job(
            restricted, "rosi-short", record.job_id
        ) is record
    finally:
        await client.close()
        await env.gw.stop()


async def test_alias_only_owner_diagnosis_active_grant_and_revoked(tmp_path):
    from compute_mcp import jobs as jobcore

    raw = gateway_raw()
    raw["clients"]["aliasonly"] = {
        "token": "tok-alias-only",
        "label": "Alias only",
        "access": {"rosi": {"max-jobs": 1}},
    }
    env = await open_gateway(
        tmp_path, raw=raw, state_name="state-alias-diagnose"
    )
    policy = install_presets(env.gw, grants={("aliasonly", "rosi-short"): 1})
    record = _synthetic_preset_record(
        job_id="job-" + "d" * 32, owner="aliasonly"
    )
    manager = env.gw._ensure_jobs()
    manager.store.save_record(record)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        # Alias-only owner (no direct queue grant) is authorized through its
        # stored schema-4 identity plus the active preset grant.
        resp = await client.post(
            f"/v1/jobs/{record.job_id}/diagnose",
            headers=auth("tok-alias-only"),
            json={},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["job_id"] == record.job_id
        assert body["stale"] is False

        # Revoking both direct visibility and the active preset grant hides
        # the job again identically to an unknown/foreign job.
        snapshot = env.gw._policy_snapshot()
        revoked_policy = presets.ResolvedPresetPolicy(
            definitions=policy.definitions,
            grants={},
            revision="",
        )
        object.__setattr__(snapshot, "presets", revoked_policy)
        denied = await client.post(
            f"/v1/jobs/{record.job_id}/diagnose",
            headers=auth("tok-alias-only"),
            json={},
        )
        missing = await client.post(
            "/v1/jobs/job-" + "0" * 32 + "/diagnose",
            headers=auth("tok-alias-only"),
            json={},
        )
        assert denied.status == 404
        assert missing.status == 404
        denied_text = (await denied.text()).strip()
        missing_text = (await missing.text()).strip()
        assert denied_text == missing_text
        assert record.job_id not in denied_text
    finally:
        await client.close()
        await env.gw.stop()


async def test_alias_submit_preset_quota_exceeded_maps_409(tmp_path):
    class DenyManager:
        async def submit_managed(self, *args, **kwargs):
            raise jobcore.AdmissionDenied("preset_quota_exceeded")

    env, _ = await open_alias_gateway(tmp_path)
    env.gw.jobs = DenyManager()
    env.gw.job_store = FakeStore()
    client = await http_client(env.gw, env.gw.create_app())
    try:
        response = await client.post(
            "/v1/targets/rosi-short/sbatch",
            headers=auth("tok-restricted"),
            json={"request_id": "quota-denied"},
        )
        assert response.status == 409, await response.text()
        body = await response.json()
        assert body["code"] == "preset_quota_exceeded"
    finally:
        await client.close()
        await env.gw.stop()


async def test_alias_preview_coexists_with_queue_limits(tmp_path):
    from test_queue_limits_v2 import _nested_raw

    env, _ = await open_alias_gateway(
        tmp_path, raw=_nested_raw(), state_name="state-ql"
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        alias = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={},
        )
        assert alias.status == 200, await alias.text()
        alias_body = await alias.json()
        assert alias_body["preset"] == "rosi-short"
        assert "queue_limits" in alias_body
        assert "queue_limits" in alias_body["planned"]
        direct = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert direct.status == 200, await direct.text()
        direct_body = await direct.json()
        assert alias_body["queue_limits"] == direct_body["queue_limits"]
        assert alias_body["budgets"]["preset"] == {
            "alias": "rosi-short",
            "max_jobs": 1,
            "used": 0,
            "remaining": 1,
        }
    finally:
        await client.close()
        await env.gw.stop()


async def test_alias_only_client_capabilities_omit_inspection(tmp_path):
    raw = gateway_raw()
    raw["clients"]["aliasonly"] = {
        "token": "tok-alias-only",
        "label": "Alias only",
        "access": {"rosi": {"max-jobs": 1}},
    }
    env = await open_gateway(
        tmp_path, raw=raw, state_name="state-alias-only"
    )
    install_presets(
        env.gw, grants={("aliasonly", "rosi-short"): 1}
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        caps = await client.get(
            "/v1/targets/rosi/slurm-capabilities",
            headers=auth("tok-alias-only"),
        )
        assert caps.status == 200, await caps.text()
        body = await caps.json()
        assert body["queue_profiles"] == {}
        assert set(body["presets"]) == {"rosi-short"}
        assert body["presets"]["rosi-short"]["can_submit"] is True
        assert "preview" in body["operations"]
        assert "submit" in body["operations"]
        assert "inspect" not in body["operations"]
        assert body["inspect_operations"] == []
        assert body["drafts"] is False
        assert "discover_partitions" not in body["operations"]
        assert "own_associations" not in body["operations"]

        status = await client.get(
            "/v1/targets/rosi", headers=auth("tok-alias-only")
        )
        assert status.status == 200, await status.text()
        status_body = await status.json()
        assert status_body["effective_rights"]["queues"] == {}
        assert set(status_body["effective_rights"]["presets"]) == {
            "rosi-short"
        }
    finally:
        await client.close()
        await env.gw.stop()


async def test_draft_service_rejects_alias_selectors_and_presets_fragments(
    tmp_path,
):
    env, _ = await open_alias_gateway(tmp_path, state_name="state-draft")
    snapshot = env.gw._policy_snapshot()
    draft = SlurmDraftService(state_root=tmp_path / "draft-state")
    try:
        with pytest.raises(PolicyDenied) as exc_info:
            await draft.create(
                snapshot,
                "restricted",
                "rosi-short",
                "gpu-v100-int",
                "new-target",
            )
        assert exc_info.value.code == "operation_denied"

        with pytest.raises(PolicyError) as exc_info:
            await draft.create(
                snapshot,
                "restricted",
                "rosi-ungranted",
                "gpu-v100-int",
                "new-target",
            )
        assert exc_info.value.code == "not_found"

        with pytest.raises(PolicyDenied):
            _require_source_access(snapshot, "restricted", "rosi-short")
        assert _require_source_access(snapshot, "restricted", "rosi").name == "rosi"

        with pytest.raises(PlanInvalid):
            _candidate_config_raw_v2(
                fragment_text=(
                    '[targets.rosi]\npresets = {}\n'
                ),
                target_name="rosi",
                queue_alias="q-v100",
                principal="restricted",
                environment="development",
                pool_name=None,
                pool_raw=None,
            )
    finally:
        await env.gw.stop()


async def test_alias_dispatch_rechecks_snapshot_after_capability_awaits(tmp_path):
    """A reload during awaited capability reads cannot dispatch an old plan."""
    from compute_mcp.config import parse_config

    transport = FakeTransport()
    env, _policy = await open_alias_gateway(tmp_path, transport=transport)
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
                "/v1/targets/rosi-short/sbatch",
                headers=auth("tok-restricted"),
                json={"request_id": "reload-race"},
            )
        )
        await asyncio.wait_for(started.wait(), 5.0)
        # Apply a config without the preset grant/definitions while the
        # capability await is still in flight.
        await env.gw.apply_config(parse_config(gateway_raw()))
        release.set()
        response = await task
        assert response.status == 409, await response.text()
        assert (await response.json())["code"] == "stale_policy"
        assert transport.submits == []
        assert env.gw.job_store is not None
        assert all(not record.charged for record in env.gw.job_store.scan())
    finally:
        release.set()
        await client.close()
        await env.gw.stop()


async def test_retargeted_alias_jobs_use_stored_schema4_identity_gateway(
    tmp_path, monkeypatch
):
    """Gateway paths key retargeted aliases by the stored schema-4 identity."""
    import dataclasses

    env, policy = await open_alias_gateway(tmp_path)
    gw = env.gw
    record = _synthetic_preset_record(job_id="job-" + "c" * 32)
    gw.job_store = FakeStore([record])
    gw.jobs = SimpleNamespace()

    # The jobs stored-target identity helper authorizes owner/operator access
    # from the frozen schema-4 identity after the alias is retargeted.
    assert jobcore._preset_record_stored_target_identity_valid(record)
    # Retarget the alias definition to a different physical target while the
    # durable record still points at "rosi".
    snapshot = gw._policy_snapshot()
    retargeted_definition = dataclasses.replace(
        policy.definitions["rosi-short"], target="other"
    )
    retargeted_policy = presets.ResolvedPresetPolicy(
        definitions={"rosi-short": retargeted_definition},
        grants=policy.grants,
        revision=policy.revision,
    )
    object.__setattr__(snapshot, "presets", retargeted_policy)

    client = await http_client(gw, gw.create_app())
    try:
        restricted = gw.auth.authenticate_bearer("Bearer tok-restricted")
        listed = gw.list_jobs(restricted, "rosi-short")
        assert [job["job_id"] for job in listed] == [record.job_id]
        assert listed[0]["target"] == "rosi"
        assert listed[0]["selector"] == "rosi-short"
        assert listed[0]["preset"] == "rosi-short"
        async def _refresh(job_id):
            return record

        gw.refresh_job_if_stale = _refresh  # type: ignore[assignment]
        # Stored identity also resolves refresh/list visibility and explicit
        # job-scoped alias selectors.
        await gw.refresh_jobs_if_stale(restricted, "rosi-short")
        assert (
            gw._authorized_alias_job(restricted, "rosi-short", record.job_id)
            is record
        )
        assert gw.resolve_job(restricted, "rosi-short", record.job_id) is record
        assert (
            gw._file_job_id(
                restricted,
                SimpleNamespace(
                    query={"target": "rosi-short", "job_id": record.job_id}
                ),
            )
            == record.job_id
        )
        get_resp = await client.get(
            f"/v1/jobs/{record.job_id}",
            headers=auth("tok-restricted"),
        )
        assert get_resp.status == 200, await get_resp.text()
        assert (await get_resp.json())["target"] == "rosi"

        routed = []

        async def fake_job_provider(name, job_id):
            routed.append((name, job_id))
            return gw.config.targets[name], object()

        class _ExecResult:
            exit_status = 0
            stdout = b"ok\n"
            stderr = b""

        async def fake_run(conn, command, **kwargs):
            return _ExecResult()

        monkeypatch.setattr(gw, "_job_connection_provider", fake_job_provider)
        monkeypatch.setattr(gw.backend, "run", fake_run)
        exec_resp = await client.post(
            "/v1/exec",
            headers=auth("tok-restricted"),
            json={
                "target": "rosi-short",
                "command": "true",
                "job_id": record.job_id,
            },
        )
        assert exec_resp.status == 200, await exec_resp.text()
        assert routed == [("rosi", record.job_id)]
    finally:
        await client.close()
        await env.gw.stop()


async def test_alias_preview_preset_slots_filter_physical_target_and_schema4(
    tmp_path,
):
    import dataclasses

    raw = gateway_raw()
    raw["clients"]["restricted"]["access"]["rosi"]["max-jobs"] = 10
    raw["clients"]["restricted"]["access"]["rosi"]["queues"]["q-v100"][
        "max-jobs"
    ] = 10
    env, _ = await open_alias_gateway(tmp_path, raw=raw)
    policy = install_presets(
        env.gw,
        grants={
            ("restricted", "rosi-short"): 3,
            ("restricted", "rosi-open-short"): 1,
            ("restricted", "rosi-bare"): 1,
        },
    )
    assert policy.get_grant("restricted", "rosi-short").max_jobs == 3
    gw = env.gw
    valid = dataclasses.replace(
        _synthetic_preset_record(job_id="job-" + "a" * 32),
        pool_id="rosi-site",
    )
    phantom_schema3 = SimpleNamespace(
        job_id="job-" + "b" * 32,
        request_id="req-b",
        owner_client_id="restricted",
        owner_bucket="restricted",
        target="rosi",
        kind="private",
        state=jobcore.PENDING,
        charged=True,
        schema_version=3,
        preset_alias="rosi-short",
        selector="rosi-short",
        queue="q-v100",
        environment="development",
        partition="gpu-v100-int",
        pool_id="rosi-site",
        resources=ResourceVector(
            nodes=1, gpus=1, cpus=12, memory_mib=75000
        ),
        legacy=False,
        slurm_job_id=None,
        created_at=1.0,
        updated_at=1.0,
    )
    phantom_other_target = SimpleNamespace(
        job_id="job-" + "c" * 32,
        request_id="req-c",
        owner_client_id="restricted",
        owner_bucket="restricted",
        target="other",
        kind="private",
        state=jobcore.PENDING,
        charged=True,
        schema_version=4,
        preset_alias="rosi-short",
        selector="rosi-short",
        queue="q-v100",
        environment="development",
        partition="gpu-v100-int",
        pool_id=None,
        resources=None,
        legacy=False,
        slurm_job_id=None,
        created_at=2.0,
        updated_at=2.0,
    )
    store = FakeStore([valid, phantom_schema3, phantom_other_target])
    gw.job_store = store
    gw.jobs = SimpleNamespace()
    client = await http_client(gw, gw.create_app())
    try:
        preview = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={},
        )
        assert preview.status == 200, await preview.text()
        body = await preview.json()
        expected = {
            "alias": "rosi-short",
            "max_jobs": 3,
            "used": 1,
            "remaining": 2,
        }
        assert body["quota_remaining"]["preset_slots"] == expected
        assert body["budgets"]["preset_slots"] == expected
        assert body["quota_available"] is True

        # The gateway preview matches the durable jobs usage report filters.
        report = jobcore.usage_report(
            gw._policy_snapshot(),
            store.scan(),
            "restricted",
            "rosi",
        )
        assert report["preset_slots"]["rosi-short"] == expected
    finally:
        await client.close()
        await env.gw.stop()


async def test_ungranted_alias_malformed_body_is_non_enumerating_404(tmp_path):
    env, _ = await open_alias_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        for endpoint, raw_body in (
            ("preview", b"{not-json"),
            ("sbatch", b"{not-json"),
            ("preview", b'{"queue": 123}'),
            ("sbatch", b'{"set": "not-an-object"}'),
        ):
            responses = {}
            for selector in ("rosi-ungranted", "ghost-short"):
                resp = await client.post(
                    f"/v1/targets/{selector}/{endpoint}",
                    headers={
                        **auth("tok-restricted"),
                        "Content-Type": "application/json",
                    },
                    data=raw_body,
                )
                payload = await resp.json()
                responses[selector] = (
                    resp.status,
                    payload.get("code"),
                    payload.get("message"),
                )
            assert responses["rosi-ungranted"] == (404, "not_found",
                "the requested object is not available"), responses
            assert responses["ghost-short"] == responses["rosi-ungranted"], (
                endpoint,
                raw_body,
                responses,
            )

        # An authorized alias still validates its body normally (400).
        malformed = await client.post(
            "/v1/targets/rosi-short/preview",
            headers=auth("tok-restricted"),
            json={"queue": 123},
        )
        assert malformed.status == 400, await malformed.text()
    finally:
        await client.close()
        await env.gw.stop()
