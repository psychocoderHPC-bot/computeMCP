# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""D01-D05 offline drafts, TEST_ONLY validation, installer and redaction via HTTP.

Acceptance IDs: D01, D02, D03, D04, D05.
"""

from __future__ import annotations

import copy
import json
import struct
import sys
from pathlib import Path

import pytest

from compute_mcp import jobs as jobs_module
from compute_mcp import slurm_draft as draft_module
from compute_mcp.config import load_config, parse_config

import i1_helpers as H


def _inspect_calls(helper):
    return [
        r
        for r in helper.requests
        if isinstance(r, dict) and r.get("op") == "INSPECT"
    ]


def _test_calls(helper):
    return [
        r
        for r in helper.requests
        if isinstance(r, dict) and r.get("op") == "TEST_ONLY"
    ]


def _submit_calls(helper):
    return [
        r
        for r in helper.requests
        if isinstance(r, dict) and r.get("op") == "SUBMIT"
    ]


async def test_d01_discover_only_source_offline_draft_no_test_submit_second_client_denied_http_cli_mcp(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.discovery_source_raw()
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(
        tmp_path,
        raw=raw,
        target_name="source",
        route_name="source",
        config_path=config_path,
    )
    try:
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=[
                H.managed_node("gpu-long", "n1", cpus=64, gpus=4, memory_mib=64000)
            ],
            observed_at="2023-11-14T22:13:20Z",
        )
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            revision_before = env.gw.policy_snapshot.revision
            targets_before = set(env.gw.config.targets)
            resp = await client.post(
                "/v1/targets/source/drafts",
                headers=H.auth(H.A_TOKEN),
                json={"partition": "gpu-long", "name": "source-long"},
            )
            assert resp.status == 200, await resp.text()
            draft = await resp.json()
            did = draft["draft_id"]
            assert did.startswith("draft-")
            assert "source-long" not in did and "gpu-long" not in did
            assert draft["source_target"] == "source"
            assert draft["partition"] == "gpu-long"
            assert draft["name"] == "source-long"
            assert draft["status"] == "incomplete"
            assert "missing_association" in draft["unresolved"]
            assert "stub_partition_not_runnable" in draft["unresolved"]
            fragment = draft["artifacts"]["toml_fragment"]
            assert "[targets.source-long]" in fragment
            assert "[targets.source-long.queues.gpu-long]" in fragment
            assert draft["artifacts"]["acl_patch"]
            assert draft["artifacts"]["report"]
            assert _test_calls(env.helper) == []
            assert _submit_calls(env.helper) == []
            assert env.helper.real_submissions == 0
            assert all(
                r.get("op") in ("INSPECT",) for r in env.helper.requests
            )
            assert env.gw.job_store.scan() == []
            assert env.gw.policy_snapshot.revision == revision_before
            assert set(env.gw.config.targets) == targets_before

            # Second client cannot read/export/test the draft; identical 404
            # to an unknown draft.
            foreign = await client.get(
                f"/v1/targets/source/drafts/{did}", headers=H.auth(H.B_TOKEN)
            )
            missing = await client.get(
                "/v1/targets/source/drafts/draft-" + "0" * 24,
                headers=H.auth(H.B_TOKEN),
            )
            assert foreign.status == missing.status == 404
            fa = await foreign.json()
            fb = await missing.json()
            fa.pop("correlation_id", None)
            fb.pop("correlation_id", None)
            assert fa == fb
            calls_before = len(env.helper.requests)
            denied = await client.post(
                "/v1/targets/source/drafts",
                headers=H.auth(H.B_TOKEN),
                json={"partition": "gpu-long", "name": "b-long"},
            )
            assert denied.status == 404
            assert (await denied.json())["code"] == "not_found"
            assert len(env.helper.requests) == calls_before

            # CLI and MCP draft generation also stay offline.
            fake_clock.advance(16)
            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "--json",
                "target-draft",
                "source",
                "--partition",
                "gpu-long",
                "--name",
                "source-long-cli",
            )
            assert cli.returncode == 0, cli.stderr
            cli_draft = json.loads(cli.stdout)
            assert cli_draft["name"] == "source-long-cli"
            assert cli_draft["status"] == "incomplete"
            fake_clock.advance(16)
            mcp_draft = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_target_draft",
                {
                    "source_target": "source",
                    "partition": "gpu-long",
                    "name": "source-long-mcp",
                },
            )
            assert mcp_draft["name"] == "source-long-mcp"
            assert mcp_draft["status"] == "incomplete"
            assert _test_calls(env.helper) == []
            assert _submit_calls(env.helper) == []
            assert env.helper.real_submissions == 0
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_multi_node_scope_from_real_gateway_draft_and_test(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            draft_multi = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_target_draft",
                {
                    "source_target": "rosi",
                    "partition": "gpu",
                    "name": "rosi-multi",
                    "overrides": {"nodes": 2},
                },
            )
            assert draft_multi["resources"]["nodes"] == 2
            assert draft_multi["nodes"] == 2
            assert "reserves 2 nodes" in draft_multi["multi_node_scope"]
            assert "first allocated node only" in draft_multi["multi_node_scope"]

            test_draft = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_test",
                {
                    "target": "rosi",
                    "draft_id": draft_multi["draft_id"],
                    "revision": draft_multi["revision"],
                },
            )
            assert test_draft["status"] == "passed"
            assert test_draft["nodes"] == 2
            assert test_draft["resources"]["nodes"] == 2
            assert "reserves 2 nodes" in test_draft["multi_node_scope"]

            fake_clock.advance(16)
            test_queue = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_test",
                {
                    "target": "rosi",
                    "queue": "long",
                    "environment": "development",
                    "overrides": {"nodes": 2},
                },
            )
            assert test_queue["status"] == "passed"
            assert test_queue["nodes"] == 2
            assert test_queue["resources"]["nodes"] == 2
            assert "first allocated node only" in test_queue["multi_node_scope"]

            draft_single = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_target_draft",
                {
                    "source_target": "rosi",
                    "partition": "gpu",
                    "name": "rosi-single",
                },
            )
            assert draft_single["nodes"] == 1
            assert "multi_node_scope" not in draft_single

            fake_clock.advance(16)
            test_single = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_test",
                {
                    "target": "rosi",
                    "queue": "long",
                    "environment": "development",
                },
            )
            assert test_single["status"] == "passed"
            assert test_single["nodes"] == 1
            assert "multi_node_scope" not in test_single
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_d02_reject_first_gpu_accept_second_roundtrip_digest_zero_submissions(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=H.auth(H.A_TOKEN),
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                },
            )
            assert resp.status == 200, await resp.text()
            first = await resp.json()
            assert first["status"] == "incomplete"
            assert any(
                item.startswith("redacted:") for item in first["unresolved"]
            )
            assert 'gpus-per-node = "gres"' in first["artifacts"]["toml_fragment"]
            assert first["artifacts"]["installer"] is None
            assert first["artifacts"]["trust_status"] == "pending"

            # First representation rejected by the fake scheduler.
            env.helper.set_result(
                "TEST_ONLY",
                status="rejected",
                code="unsupported_gres",
                records=[
                    {
                        "submitted": False,
                        "test_only": True,
                        "exit_status": 1,
                        "diagnostics": ["unsupported gres gpu:a100:2"],
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.A_TOKEN),
                json={"draft_id": first["draft_id"], "revision": 1},
            )
            assert resp.status == 200, await resp.text()
            rejected = await resp.json()
            assert rejected["status"] == "rejected"
            assert rejected["policy_valid"] is True
            assert rejected["submitted"] is False
            assert rejected["resources_allocated"] is False
            assert rejected["authorization_guaranteed"] is False
            assert "job_id" not in rejected
            assert any(
                d.get("code") == "unsupported_gres"
                for d in rejected["diagnostics"]
            )
            assert len(_test_calls(env.helper)) == 1
            assert len(_submit_calls(env.helper)) == 0
            assert env.helper.real_submissions == 0
            assert env.gw.job_store.scan() == []
            req = _test_calls(env.helper)[-1]
            assert "--test-only" in req["sbatch_argv"]
            assert "--parsable" not in req["sbatch_argv"]
            # Rejected revision is invalidated and cannot be re-tested.
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.A_TOKEN),
                json={"draft_id": first["draft_id"], "revision": 1},
            )
            assert resp.status == 409
            assert (await resp.json())["code"] == "draft_invalidated"
            assert len(_test_calls(env.helper)) == 1

            # Second revision switches to the alternate representation.
            fake_clock.advance(16)
            H.managed_helper_results(env.helper)
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=H.auth(H.A_TOKEN),
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                    "previous": first["draft_id"],
                },
            )
            assert resp.status == 200, await resp.text()
            second = await resp.json()
            assert second["revision"] == 2
            assert second["digest"] != first["digest"]
            assert (
                'gpus-per-node = "gpus-per-node"'
                in second["artifacts"]["toml_fragment"]
            )
            assert "switched GPU representation" in second["artifacts"]["report"]
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.A_TOKEN),
                json={"draft_id": second["draft_id"], "revision": 2},
            )
            assert resp.status == 200, await resp.text()
            passed = await resp.json()
            assert passed["status"] == "passed"
            assert passed["submitted"] is False
            assert passed["resources_allocated"] is False
            assert passed["authorization_guaranteed"] is False
            assert "job_id" not in passed
            assert len(_test_calls(env.helper)) == 2
            assert len(_submit_calls(env.helper)) == 0
            assert env.helper.real_submissions == 0
            req2 = _test_calls(env.helper)[-1]
            assert "--gpus-per-node=2" in req2["sbatch_argv"]
            assert req2["sbatch_argv"][-1] == "--test-only"
            assert "--parsable" not in req2["sbatch_argv"]
            view = await client.get(
                f"/v1/targets/rosi/drafts/{second['draft_id']}",
                headers=H.auth(H.A_TOKEN),
            )
            assert view.status == 200
            view_body = await view.json()
            assert view_body["status"] == "incomplete"
            assert len(view_body["tested_shapes"]) == 1
            assert "gpus=2" in view_body["tested_shapes"][0]
            # Final TOML round-trips through the real loader and policy
            # resolver to the tested digest.
            fragment = view_body["artifacts"]["toml_fragment"]
            cand_root = tmp_path / "candidate"
            (cand_root / "systems").mkdir(parents=True)
            (cand_root / "systems" / "rosi-long.toml").write_text(
                fragment, encoding="utf-8"
            )
            root_cfg = cand_root / "gateway.toml"
            cand_tables = {
                "config-version": 2,
                "resource_pools": copy.deepcopy(raw["resource_pools"]),
                "clients": {
                    "A": {
                        "token": "cand-token",
                        "access": {
                            "rosi-long": {
                                "max-jobs": 1,
                                "queues": {
                                    "gpu-long": {
                                        "environments": ["default"],
                                        "max-jobs": 1,
                                    }
                                },
                            }
                        },
                    }
                },
            }
            root_cfg.write_text(
                'include = ["systems/rosi-long.toml"]\n'
                + H.dump_toml(cand_tables),
                encoding="utf-8",
            )
            loaded = load_config(root_cfg)
            assert "rosi-long" in loaded.targets
            # The gateway's offline validation re-parses the final TOML and
            # confirms the plan digest equals the scheduler-tested digest.
            rev_obj = env.gw.draft_service.get(
                "A", second["draft_id"], 2, snapshot=env.gw.policy_snapshot
            )
            validation = await env.gw.draft_service.validate_offline(
                rev_obj, principal="A", snapshot=env.gw.policy_snapshot
            )
            assert validation["syntax_ok"] is True
            assert validation["plan_valid"] is True
            assert validation["toml_round_trip"] is True
            # The public view redacts protected paths, so only the full
            # operator export is directly deployable; offline validation of
            # the redacted view still proves syntax, plan and tested digest.
            assert validation["deployable"] is False
            assert validation["tested_match"] is True
            assert validation["plan_digest"] == validation["tested_digest"]
            assert validation["plan_digest"] == passed["plan_digest"]
            assert env.gw.job_store.scan() == []
            assert env.helper.real_submissions == 0
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_d03_missing_test_grant_revoked_account_invalid_pair_edited_expired_unsupported_no_fallback(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            headers_a = H.auth(H.A_TOKEN)
            # B has no test grant for the physical partition.
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.B_TOKEN),
                json={"queue": "short"},
            )
            assert resp.status == 403
            assert (await resp.json())["code"] == "operation_denied"
            assert _test_calls(env.helper) == []

            # Invalid association pair is rejected before any RPC.
            before = len(env.helper.requests)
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
            assert (await resp.json())["code"] == "operation_denied"
            assert len(env.helper.requests) == before

            # Create and pass a draft revision.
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
            assert (await resp.json())["status"] == "passed"
            assert len(_test_calls(env.helper)) == 1

            # Narrowed policy (pair removed) invalidates the earlier success.
            narrow = copy.deepcopy(raw)
            narrow["targets"]["rosi"]["queues"]["gpu-long"]["test"]["pairs"] = [
                {"account": "proj-z", "qos": "normal"}
            ]
            await env.gw.apply_config(parse_config(narrow))
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"draft_id": did, "revision": 1},
            )
            assert resp.status == 403
            assert (await resp.json())["code"] == "operation_denied"
            assert len(_test_calls(env.helper)) == 1
            resp = await client.get(
                f"/v1/targets/rosi/drafts/{did}", headers=headers_a
            )
            assert (await resp.json())["tested_shapes"] == []
            # Restore full policy for the remaining cases.
            await env.gw.apply_config(parse_config(raw))

            # Edited stored revision is detected before any RPC.
            store_file = env.state_root / "drafts" / f"{did}.json"
            payload = json.loads(store_file.read_text(encoding="utf-8"))
            for rev in payload["revisions"].values():
                render = rev.get("render") or {}
                if "fragment_public" in render:
                    render["fragment_public"] = render[
                        "fragment_public"
                    ].replace("nodes = 1", "nodes = 2")
            store_file.write_text(json.dumps(payload), encoding="utf-8")
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"draft_id": did, "revision": 1},
            )
            assert resp.status == 409
            assert (await resp.json())["code"] == "stale_draft"
            assert len(_test_calls(env.helper)) == 1

            # A fresh draft revision expires after 30 minutes.
            fake_clock.advance(16)
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=headers_a,
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long-exp",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                },
            )
            assert resp.status == 200, await resp.text()
            exp = await resp.json()
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"draft_id": exp["draft_id"], "revision": 1},
            )
            assert resp.status == 200
            assert (await resp.json())["status"] == "passed"
            fake_clock.advance(30 * 60 + 1)
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"draft_id": exp["draft_id"], "revision": 1},
            )
            assert resp.status == 409
            assert (await resp.json())["code"] == "draft_expired"
            resp = await client.get(
                f"/v1/targets/rosi/drafts/{exp['draft_id']}",
                headers=headers_a,
            )
            assert (await resp.json())["status"] == "expired"
            assert (await resp.json())["tested_shapes"] == []

            # Revoked draft cannot be tested/exported.
            fake_clock.advance(16)
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=headers_a,
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long-rev",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                },
            )
            assert resp.status == 200, await resp.text()
            rev = await resp.json()
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{rev['draft_id']}/revoke",
                headers=headers_a,
                json={},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] == "revoked"
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"draft_id": rev["draft_id"], "revision": 1},
            )
            assert resp.status == 409
            assert (await resp.json())["code"] == "draft_revoked"

            # Unsupported site (TEST_ONLY capability removed) returns an
            # explicit unsupported result and never falls back to a submit.
            fake_clock.advance(16)
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=headers_a,
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long-unsupported",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                },
            )
            assert resp.status == 200, await resp.text()
            uns = await resp.json()
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"draft_id": uns["draft_id"], "revision": 1},
            )
            assert resp.status == 200
            assert (await resp.json())["status"] == "passed"
            calls = len(_test_calls(env.helper))
            env.session.capabilities = frozenset({"INSPECT"})
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"draft_id": uns["draft_id"], "revision": 1},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["status"] == "unsupported"
            assert body["submitted"] is False
            assert len(_test_calls(env.helper)) == calls
            assert _submit_calls(env.helper) == []
            assert env.helper.real_submissions == 0
            resp = await client.get(
                f"/v1/targets/rosi/drafts/{uns['draft_id']}",
                headers=headers_a,
            )
            assert (await resp.json())["tested_shapes"] == []
    finally:
        await env.gw.stop()
        await env.harness.close()


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_d04_configured_queue_and_draft_gatewayctl_mcp_only_test_only_mixed_rejected_no_job(
    tmp_path, monkeypatch, mode
):
    raw = H.managed_raw(tmp_path)
    for queue in raw["targets"]["rosi"]["queues"].values():
        test_policy = queue.get("test")
        if isinstance(test_policy, dict):
            test_policy["min-interval-seconds"] = 0
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(
        tmp_path, raw=raw, config_path=config_path, mode=mode
    )
    # Any admission/submission path is forbidden on the test-only routes.
    def boom(*_args, **_kwargs):
        raise AssertionError("TEST_ONLY reached JobManager/JobStore admission")

    monkeypatch.setattr(jobs_module.JobManager, "submit", boom, raising=False)
    monkeypatch.setattr(
        jobs_module.JobManager, "submit_managed", boom, raising=False
    )
    monkeypatch.setattr(
        jobs_module.JobStore, "reserve_intent", boom, raising=False
    )
    monkeypatch.setattr(
        jobs_module.JobStore, "authorize_dispatch", boom, raising=False
    )
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            queue_result = await resp.json()
            assert queue_result["status"] == "passed"
            assert "job_id" not in queue_result
            assert len(_test_calls(env.helper)) == 1
            assert _submit_calls(env.helper) == []
            assert env.helper.real_submissions == 0

            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "--json",
                "target-sbatch-test",
                "rosi",
                "--queue",
                "short",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["status"] == "passed"
            assert "job_id" not in cli_body
            assert len(_test_calls(env.helper)) == 2

            # Draft selector through MCP.
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=H.auth(H.A_TOKEN),
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                },
            )
            assert resp.status == 200, await resp.text()
            draft = await resp.json()
            mcp = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_test",
                {
                    "target": "rosi",
                    "draft_id": draft["draft_id"],
                    "revision": 1,
                },
            )
            assert mcp["status"] == "passed"
            assert "job_id" not in mcp
            assert len(_test_calls(env.helper)) == 3

            # Mixed selector payloads rejected at every interface.
            did = draft["draft_id"]
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "draft_id": did, "revision": 1},
            )
            assert resp.status == 400
            assert (await resp.json())["code"] == "invalid_request"
            cli_bad = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "target-sbatch-test",
                "rosi",
                "--queue",
                "short",
                "--draft-id",
                did,
                "--revision",
                "1",
            )
            assert cli_bad.returncode == 2
            assert (
                H.parse_structured_stderr(cli_bad.stderr)["code"]
                == "invalid_request"
            )
            err = await H.mcp_call_error(
                base,
                H.A_TOKEN,
                "computeMCP_job_test",
                {
                    "target": "rosi",
                    "queue": "short",
                    "draft_id": did,
                    "revision": 1,
                },
            )
            assert (
                H.parse_structured_stderr(str(err))["code"]
                == "invalid_request"
            )
            assert len(_test_calls(env.helper)) == 3
            assert _submit_calls(env.helper) == []
            assert env.helper.test_only_without_flag == 0
            assert all(
                "--test-only" in r["sbatch_argv"]
                and "--parsable" not in r["sbatch_argv"]
                for r in _test_calls(env.helper)
            )
            assert env.gw.job_store.scan() == []
            # No job directories were created on disk.
            jobs_dir = env.gw.job_store.jobs_dir
            if jobs_dir.exists():
                assert not any(
                    p.name.startswith("job-") for p in jobs_dir.iterdir()
                )
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_d05_installer_preview_apply_redaction_invalid_include_symlink_conflict_interrupted_rerun(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)

    # --- Part A: redaction and no secret export ---------------------------
    red_root = tmp_path / "redaction"
    red_root.mkdir()
    raw_red = H.redaction_source_raw()
    red_cfg_path = H.write_config(red_root / "config.toml", raw_red)
    red_env = await H.open_managed(
        tmp_path,
        raw=raw_red,
        target_name="source",
        route_name="source",
        config_path=red_cfg_path,
        state_name="state-red",
    )
    try:
        red_env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=[
                H.managed_node(
                    "gpu-long", "n1", cpus=64, gpus=4, memory_mib=64000
                )
            ],
            observed_at="2023-11-14T22:13:20Z",
        )
        async with H.running_client(red_env.gw) as client:
            headers_a = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/source/drafts",
                headers=headers_a,
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                },
            )
            assert resp.status == 200, await resp.text()
            draft = await resp.json()
            did = draft["draft_id"]
            public_blob = json.dumps(draft)
            assert draft["status"] == "incomplete"
            assert draft["artifacts"]["installer"] is None
            assert any(
                item.startswith("redacted:") for item in draft["unresolved"]
            )
            for secret in (
                "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
                "SHA256:ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
                "/home/operator/.ssh/secret_key_path",
                "/home/operator/.ssh/known_hosts_path",
                "module load secretmod",
                H.A_TOKEN,
            ):
                assert secret not in public_blob
            assert "SHA256:REDACTED" in draft["artifacts"]["toml_fragment"]
            assert "REDACTED_CLIENT_KEY" in draft["artifacts"]["toml_fragment"]
            # Non-admin cannot export full artifacts.
            resp = await client.post(
                f"/v1/targets/source/drafts/{did}/export",
                headers=headers_a,
                json={"revision": 1},
            )
            assert resp.status == 403
            # Operator export restores host references but never tokens or
            # raw provision hooks.
            resp = await client.post(
                f"/v1/targets/source/drafts/{did}/export",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert resp.status == 200, await resp.text()
            exported = await resp.json()
            exported_blob = json.dumps(exported)
            assert (
                "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
                in exported["toml_fragment"]
            )
            assert "module load secretmod" not in exported_blob
            assert H.A_TOKEN not in exported_blob
            assert "tok-admin" not in exported_blob
            # An unresolved/redacted draft artifact is refused by the
            # installer; preview leaves the config bytes untouched.
            before_bytes = red_cfg_path.read_bytes()
            resp = await client.post(
                f"/v1/targets/source/drafts/{did}/installer-preview",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert resp.status == 409, await resp.text()
            assert (await resp.json())["code"] == "unresolved_artifact"
            assert red_cfg_path.read_bytes() == before_bytes
            assert not (red_root / "systems").exists()
    finally:
        await red_env.gw.stop()
        await red_env.harness.close()

    # --- Part B: complete draft installer preview/apply/rerun/conflict ----
    def complete_raw():
        raw = H.managed_raw(tmp_path)
        for queue in raw["targets"]["rosi"]["queues"].values():
            test_policy = queue.get("test")
            if isinstance(test_policy, dict):
                test_policy["min-interval-seconds"] = 0
        return raw

    async def prepare_complete_env(root: Path, state_name: str):
        root.mkdir(parents=True, exist_ok=True)
        cfg_path = H.write_config(root / "config.toml", complete_raw())
        env = await H.open_managed(
            tmp_path,
            raw=complete_raw(),
            target_name="rosi",
            config_path=cfg_path,
            state_name=state_name,
        )
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=[
                H.managed_node(
                    "gpu-long", "n1", cpus=64, gpus=4, memory_mib=64000
                )
            ],
            observed_at="2023-11-14T22:13:20Z",
        )
        return env, cfg_path

    async def create_complete_draft(client):
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=H.auth(H.A_TOKEN),
            json={
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
            },
        )
        assert resp.status == 200, await resp.text()
        draft = await resp.json()
        assert draft["status"] == "incomplete", draft
        assert any(
            item.startswith("redacted:") for item in draft["unresolved"]
        )
        assert draft["artifacts"]["installer"] is None
        assert draft["artifacts"]["trust_status"] == "pending"
        return draft

    inst_env, inst_cfg = await prepare_complete_env(
        tmp_path / "installer", "state-inst"
    )
    try:
        async with H.running_client(inst_env.gw) as client:
            draft = await create_complete_draft(client)
            did = draft["draft_id"]
            before_bytes = inst_cfg.read_bytes()
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{did}/installer-preview",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert resp.status == 200, await resp.text()
            preview = await resp.json()
            assert preview["status"] == "ready"
            assert preview["validated"] is True
            assert inst_cfg.read_bytes() == before_bytes
            assert not (inst_cfg.parent / "systems").exists()
            assert H.A_TOKEN not in json.dumps(preview)
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{did}/installer-apply",
                headers=H.auth(H.ADMIN_TOKEN),
                json={
                    "revision": 1,
                    "expected_revision": preview["config_revision_before"],
                    "confirm_digest": preview["fragment_digest"],
                },
            )
            assert resp.status == 200, await resp.text()
            applied = await resp.json()
            assert applied["status"] == "installed"
            destination = inst_cfg.parent / "systems" / "rosi-long.toml"
            assert destination.is_file()
            assert destination.stat().st_mode & 0o777 == 0o600
            loaded = load_config(inst_cfg)
            assert "rosi-long" in loaded.targets
            after_bytes = inst_cfg.read_bytes()
            # Rerun is idempotent.
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{did}/installer-apply",
                headers=H.auth(H.ADMIN_TOKEN),
                json={
                    "revision": 1,
                    "expected_revision": applied["config_revision_after"],
                    "confirm_digest": preview["fragment_digest"],
                },
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] == "already_installed"
            assert inst_cfg.read_bytes() == after_bytes
            # Conflicting destination content is rejected without writes.
            destination.write_text("# different content\n", encoding="utf-8")
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{did}/installer-apply",
                headers=H.auth(H.ADMIN_TOKEN),
                json={
                    "revision": 1,
                    "expected_revision": applied["config_revision_after"],
                    "confirm_digest": preview["fragment_digest"],
                },
            )
            assert resp.status in (400, 409), await resp.text()
            assert (await resp.json())["code"] in (
                "conflict",
                "stale_revision",
                "validation_failed",
            )
            assert inst_cfg.read_bytes() == after_bytes
    finally:
        await inst_env.gw.stop()
        await inst_env.harness.close()

    # Symlinked include/destination is rejected; outside file untouched.
    sym_root = tmp_path / "symlink-case"
    sym_env, sym_cfg = await prepare_complete_env(sym_root, "state-sym")
    try:
        outside = tmp_path / "outside.toml"
        outside.write_text("# outside\n", encoding="utf-8")
        systems = sym_root / "systems"
        systems.mkdir(exist_ok=True)
        (systems / "rosi-long.toml").symlink_to(outside)
        async with H.running_client(sym_env.gw) as client:
            draft = await create_complete_draft(client)
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{draft['draft_id']}/installer-preview",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert resp.status in (400, 409), await resp.text()
            body = await resp.json()
            assert body["code"] in (
                "symlink_rejected",
                "invalid_include_path",
                "conflict",
                "digest_mismatch",
                "unresolved_artifact",
            )
            assert outside.read_text(encoding="utf-8") == "# outside\n"
            assert sym_cfg.read_bytes() == H.dump_toml(complete_raw()).encode()
    finally:
        await sym_env.gw.stop()
        await sym_env.harness.close()

    # Interrupted apply rolls back; unpatched rerun succeeds.
    int_env, int_cfg = await prepare_complete_env(
        tmp_path / "interrupted", "state-int"
    )
    try:
        async with H.running_client(int_env.gw) as client:
            draft = await create_complete_draft(client)
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{draft['draft_id']}/installer-preview",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert resp.status == 200, await resp.text()
            preview = await resp.json()
            original_bytes = int_cfg.read_bytes()
            real_atomic = draft_module._atomic_write_text

            def failing_atomic(path, text, *, mode=0o600, on_replace=None):
                if Path(path) == int_cfg:
                    raise OSError(struct.error("injected write failure"))
                return real_atomic(path, text, mode=mode, on_replace=on_replace)

            monkeypatch.setattr(
                draft_module, "_atomic_write_text", failing_atomic
            )
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{draft['draft_id']}/installer-apply",
                headers=H.auth(H.ADMIN_TOKEN),
                json={
                    "revision": 1,
                    "expected_revision": preview["config_revision_before"],
                    "confirm_digest": preview["fragment_digest"],
                },
            )
            monkeypatch.setattr(
                draft_module, "_atomic_write_text", real_atomic
            )
            assert resp.status >= 400, await resp.text()
            assert (await resp.json())["code"] == "apply_failed"
            assert int_cfg.read_bytes() == original_bytes
            assert not (int_cfg.parent / "systems" / "rosi-long.toml").exists()
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{draft['draft_id']}/installer-apply",
                headers=H.auth(H.ADMIN_TOKEN),
                json={
                    "revision": 1,
                    "expected_revision": preview["config_revision_before"],
                    "confirm_digest": preview["fragment_digest"],
                },
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] == "installed"
            assert "rosi-long" in load_config(int_cfg).targets
    finally:
        await int_env.gw.stop()
        await int_env.harness.close()
