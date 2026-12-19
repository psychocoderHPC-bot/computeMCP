# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Discovery-stub, offline draft and test-only tests.

The real loader, a real Gateway TestServer, gatewayctl subprocesses and MCP
tools all run against a fake typed Slurm transport.  Stub drafts never emit a
staged installer or grants, scheduler tests never submit or allocate, and
promoting a stub to a full queue grants no submission/test/environment rights.
"""

from __future__ import annotations

import copy
import json

import pytest

import qe_helpers as Q
from compute_mcp.config import ConfigError, load_config

H = Q.H


def _stub_raw() -> dict:
    raw = Q.v2_raw()
    raw["targets"]["rosi"]["queues"]["next"]["test"][
        "min-interval-seconds"
    ] = 0
    raw["targets"]["rosi"]["queues"]["next"]["test"][
        "max-attempts-per-draft"
    ] = 20
    raw["clients"]["cpuonly"] = {
        "label": "CPU only",
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {"cpu-new": {}},
            }
        },
    }
    raw["clients"]["stubtest"] = {
        "label": "Stub test",
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "cpu-new": {},
                    "next": {"test": True},
                },
            }
        },
    }
    raw["clients"]["assoconly"] = {
        "label": "Assoc only",
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {"next": {"associations": True}},
            }
        },
    }
    raw["clients"]["outsider"] = {"label": "Outsider", "access": {}}
    return raw


def _assert_draft_artifacts(artifacts: dict, *, destination: str | None = None):
    assert artifacts["trust_status"] == "pending"
    assert artifacts.get("installer") is None
    fragment = artifacts["toml_fragment"]
    acl = artifacts["acl_patch"]
    report = artifacts["report"]
    blob = "\n".join((fragment, acl, report, artifacts.get("installer") or ""))
    assert "config-version" not in fragment
    assert "[clients." not in fragment
    assert not any(
        line.lstrip().startswith("host_key_sha256 =")
        for line in fragment.splitlines()
    )
    assert "provision_env_omitted" in report
    assert "pending trust" in report.lower() or "trust_status: pending" in report
    assert "max-jobs = 0" in acl
    for legacy in (
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "job_limits",
    ):
        assert legacy not in acl
    parsed_fragment = __import__("tomllib").loads(fragment)
    target_name = next(iter(parsed_fragment["targets"]))
    if destination is not None:
        assert target_name == destination
    queue_tables = parsed_fragment["targets"][target_name]["queues"]
    queue = next(iter(queue_tables.values()))
    assert "slurm.queues" not in parsed_fragment["targets"][target_name].get(
        "slurm", {}
    )
    assert "default" in queue.get("environments", {})
    assert "default" in parsed_fragment["targets"][target_name].get(
        "environments", {}
    )
    Q.assert_no_secrets(blob)
    return parsed_fragment, queue


# ---------------------------------------------------------------------------
# Discovery stubs, drafts and pending trust
# ---------------------------------------------------------------------------


async def test_discoverable_non_submittable_draft_canonical_pending_trust_no_install_grants(
    tmp_path,
):
    raw = _stub_raw()
    written = Q.write_v2_config(tmp_path / "cfg", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    config_before = written.config_path.read_bytes()
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            caps = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=Q.auth("token-cpuonly"),
            )
            assert caps.status == 200, await caps.text()
            caps_body = await caps.json()
            assert "preview" not in caps_body["operations"]
            assert "submit" not in caps_body["operations"]
            assert "test" not in caps_body["operations"]
            assert set(caps_body["queue_profiles"]) == {"cpu-new"}
            cpu_new = caps_body["queue_profiles"]["cpu-new"]
            assert cpu_new["stub"] is True
            assert cpu_new["runnable"] is False
            assert cpu_new["discovery_only"] is True
            assert cpu_new["environments"] == {}
            Q.assert_no_secrets(json.dumps(caps_body))

            # Discoverable through filtered inventory only.
            inventory = await client.post(
                "/v1/targets/rosi/slurm",
                headers=Q.auth("token-cpuonly"),
                json={"operation": "partitions"},
            )
            assert inventory.status == 200, await inventory.text()
            inv_body = await inventory.json()
            assert set(inv_body["selection"]["queues"]) == {"cpu-new"}
            assert {row["partition"] for row in inv_body["rows"]} == {"cpu-new"}
            assert "gpu-next" not in json.dumps(inv_body)
            assert "gpu-v100-int" not in json.dumps(inv_body)

            # Offline draft via HTTP, CLI and MCP.
            draft = await client.post(
                "/v1/targets/rosi/drafts",
                headers=Q.auth("token-cpuonly"),
                json={"partition": "cpu-new", "name": "cpu-copy"},
            )
            assert draft.status == 200, await draft.text()
            draft_body = await draft.json()
            artifacts = draft_body["artifacts"]
            _assert_draft_artifacts(artifacts, destination="cpu-copy")
            assert draft_body["status"] == "incomplete"
            assert "stub_partition_not_runnable" in draft_body["unresolved"]
            assert "missing_association" in draft_body["unresolved"]

            cli = await H.run_gatewayctl(
                base,
                "token-cpuonly",
                written.config_path,
                "--json",
                "target-draft",
                "rosi",
                "--partition",
                "cpu-new",
                "--name",
                "cpu-cli",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            _assert_draft_artifacts(cli_body["artifacts"], destination="cpu-cli")
            assert cli_body["artifacts"]["trust_status"] == "pending"
            assert "token-cpuonly" not in cli.stdout

            mcp = await H.mcp_call(
                base,
                "token-cpuonly",
                "computeMCP_target_draft",
                {
                    "source_target": "rosi",
                    "partition": "cpu-new",
                    "name": "cpu-mcp",
                },
            )
            _assert_draft_artifacts(mcp["artifacts"], destination="cpu-mcp")
            assert mcp["artifacts"]["trust_status"] == "pending"

            # No grants/config changes and no installation artifact were created.
            assert written.config_path.read_bytes() == config_before
            assert "cpu-copy" not in written.config_path.read_text(encoding="utf-8")
            assert not list((tmp_path / "cfg").glob("*cpu-copy*"))
            assert env.transport.submits == []
            assert env.transport.test_calls == []
            assert env.gw.job_store.scan() == []

            # Discoverable but non-submittable: preview/start/test fail closed.
            for path, body in (
                ("preview", {"queue": "cpu-new"}),
                ("sbatch", {"queue": "cpu-new", "request_id": "stub-start"}),
                ("sbatch-test", {"queue": "cpu-new"}),
            ):
                resp = await client.post(
                    f"/v1/targets/rosi/{path}",
                    headers=Q.auth("token-cpuonly"),
                    json=body,
                )
                assert resp.status in (403, 404, 422), (path, await resp.text())
            assert env.transport.submits == []
            assert env.transport.test_calls == []
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Empty stubs and environment selection
# ---------------------------------------------------------------------------


async def test_empty_stub_with_without_client_entry_no_allocation_test_implicit_env(
    tmp_path,
):
    raw = _stub_raw()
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

            # Without a matching client queue entry the stub is invisible.
            restricted_caps = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=Q.auth("token-restricted"),
            )
            assert restricted_caps.status == 200
            restricted_caps_body = await restricted_caps.json()
            assert set(restricted_caps_body["queue_profiles"]) == {"gpu-v100"}
            for hidden in ("cpu-new", "next", "gpu-next"):
                assert hidden not in json.dumps(restricted_caps_body)

            for payload in (
                {"queue": "cpu-new"},
                {"queue": "cpu-new", "environment": "development"},
                {"queue": "next"},
                {"queue": "gpu-next"},
            ):
                resp = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=Q.auth("token-restricted"),
                    json=payload,
                )
                assert resp.status == 404, (payload, await resp.text())
                assert (await resp.json())["code"] == "not_found"
            calls_before = len(env.transport.inspect_calls)
            hidden_inspect = await client.post(
                "/v1/targets/rosi/slurm",
                headers=Q.auth("token-restricted"),
                json={"operation": "partitions", "queue": "cpu-new"},
            )
            assert hidden_inspect.status == 404
            assert (await hidden_inspect.json())["code"] == "not_found"
            assert len(env.transport.inspect_calls) == calls_before
            hidden_draft = await client.post(
                "/v1/targets/rosi/drafts",
                headers=Q.auth("token-restricted"),
                json={"partition": "cpu-new", "name": "hidden-copy"},
            )
            assert hidden_draft.status == 404
            assert (await hidden_draft.json())["code"] == "not_found"
            assert len(env.transport.inspect_calls) == calls_before

            # Matching empty client entry: two empty entries stay distinct.
            cpu_draft = await client.post(
                "/v1/targets/rosi/drafts",
                headers=Q.auth("token-cpuonly"),
                json={"partition": "cpu-new", "name": "cpu-only-copy"},
            )
            assert cpu_draft.status == 200, await cpu_draft.text()
            _assert_draft_artifacts(
                (await cpu_draft.json())["artifacts"],
                destination="cpu-only-copy",
            )
            alpaka_draft = await client.post(
                "/v1/targets/rosi/drafts",
                headers=Q.auth("token-alpaka"),
                json={"partition": "cpu-new", "name": "alpaka-cpu-copy"},
            )
            assert alpaka_draft.status == 200, await alpaka_draft.text()
            _assert_draft_artifacts(
                (await alpaka_draft.json())["artifacts"],
                destination="alpaka-cpu-copy",
            )
            assert env.transport.submits == []
            assert env.transport.test_calls == []

            # Empty stub inspection only exposes authorized physical rows.
            inv = await client.post(
                "/v1/targets/rosi/slurm",
                headers=Q.auth("token-cpuonly"),
                json={"operation": "partitions"},
            )
            assert inv.status == 200, await inv.text()
            inv_body = await inv.json()
            assert set(inv_body["selection"]["queues"]) == {"cpu-new"}
            assert {row["partition"] for row in inv_body["rows"]} == {"cpu-new"}
            assert inv_body["rows"][0]["queue_metadata"]["cpu-new"]["stub"] is True
            assert inv_body["rows"][0]["queue_metadata"]["cpu-new"][
                "runnable"
            ] is False

            # Defaults, guessed aliases, shared, direct HTTP and tests all fail.
            for token in ("token-cpuonly", "token-stubtest", "token-alpaka"):
                for payload in (
                    {"queue": "cpu-new"},
                    {"queue": "cpu-new", "request_id": "stub-start"},
                    {"queue": "cpu-new", "environment": "development"},
                ):
                    endpoint = (
                        "sbatch" if "request_id" in payload else "preview"
                    )
                    resp = await client.post(
                        f"/v1/targets/rosi/{endpoint}",
                        headers=Q.auth(token),
                        json=payload,
                    )
                    assert resp.status in (403, 404, 422), (
                        token,
                        payload,
                        await resp.text(),
                    )
            guessed = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-cpuonly"),
                json={"queue": "gpu-next"},
            )
            assert guessed.status == 404
            assert (await guessed.json())["code"] == "not_found"
            physical_guess = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-cpuonly"),
                json={"queue": "gpu-v100-int"},
            )
            assert physical_guess.status == 404
            shared = await client.post(
                "/v1/targets/rosi/shared",
                headers=Q.auth("token-alpaka"),
                json={},
            )
            assert shared.status in (403, 404)
            test_without_grant = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=Q.auth("token-cpuonly"),
                json={"queue": "cpu-new"},
            )
            assert test_without_grant.status in (403, 404, 422)
            # Direct HTTP raw/closed-field injection fails before dispatch.
            raw_inject = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=Q.auth("token-cpuonly"),
                json={
                    "queue": "cpu-new",
                    "request_id": "inject",
                    "account": "attacker",
                    "partition": "evil",
                },
            )
            assert raw_inject.status == 400
            assert (await raw_inject.json())["code"] == "invalid_request"

            # CLI and MCP agree on stub denial; nothing is allocated/tested.
            cli = await H.run_gatewayctl(
                base,
                "token-cpuonly",
                written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "cpu-new",
                "--dry-run",
            )
            assert cli.returncode != 0
            assert "operation_denied" in cli.stderr or "not_found" in cli.stderr
            mcp_preview = await H.mcp_call_error(
                base,
                "token-cpuonly",
                "computeMCP_job_preview",
                {"target": "rosi", "queue": "cpu-new"},
            )
            assert "operation_denied" in str(mcp_preview) or "not" in str(
                mcp_preview
            ).lower()
            mcp_start = await H.mcp_call_error(
                base,
                "token-stubtest",
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "next",
                    "request_id": "stub-mcp-start",
                },
            )
            assert "operation_denied" in str(mcp_start) or "not" in str(
                mcp_start
            ).lower()

            # Outsider with an empty access tree sees nothing.
            outsider = await client.get(
                "/v1/targets/rosi", headers=Q.auth("token-outsider")
            )
            assert outsider.status == 404
            assert (await outsider.json())["code"] == "not_found"
            outsider_preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-outsider"),
                json={"queue": "cpu-new"},
            )
            assert outsider_preview.status == 404
            assert env.transport.submits == []
            assert env.transport.test_calls == []
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Stub test grants and activation
# ---------------------------------------------------------------------------


async def test_stub_test_grant_missing_pair_hidden_assoc_activation_no_submit_grant(
    tmp_path,
):
    raw = _stub_raw()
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

            # Authorized test-only probe via HTTP.
            tested = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=Q.auth("token-stubtest"),
                json={"queue": "next"},
            )
            assert tested.status == 200, await tested.text()
            tested_body = await tested.json()
            assert tested_body["status"] == "passed"
            assert tested_body["submitted"] is False
            assert tested_body["resources_allocated"] is False
            assert tested_body["authorization_guaranteed"] is False
            assert len(env.transport.test_calls) == 1
            request = env.transport.test_calls[0]
            argv = list(getattr(request, "sbatch_argv", ()) or ())
            assert "--test-only" in argv
            assert "--parsable" not in argv
            constraints = getattr(request, "constraints", None)
            if constraints is not None:
                assert getattr(constraints, "partition", None) == "gpu-next"
                assert getattr(constraints, "account", None) == "project123"
                assert getattr(constraints, "qos", None) == "normal"
                assert getattr(constraints, "nodes", None) == 1
                assert getattr(constraints, "gpus_per_node", None) == 1
                assert getattr(constraints, "cpus_per_node", None) == 16
                assert getattr(constraints, "mem_mib_per_node", None) == 64000
                assert getattr(constraints, "time_minutes", None) == 10
            assert env.transport.submits == []
            assert env.gw.job_store.scan() == []

            # CLI and MCP test-only probes work and never submit/create jobs.
            cli = await H.run_gatewayctl(
                base,
                "token-stubtest",
                written.config_path,
                "--json",
                "target-sbatch-test",
                "rosi",
                "--queue",
                "next",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["status"] == "passed"
            assert cli_body["submitted"] is False
            assert len(env.transport.test_calls) == 2
            mcp = await H.mcp_call(
                base,
                "token-stubtest",
                "computeMCP_job_test",
                {"target": "rosi", "queue": "next"},
            )
            assert mcp["status"] == "passed"
            assert mcp["submitted"] is False
            assert len(env.transport.test_calls) == 3
            assert env.transport.submits == []
            assert env.gw.job_store.scan() == []

            # Out-of-bounds override on the stub rejects before any RPC.
            oob = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=Q.auth("token-stubtest"),
                json={"queue": "next", "overrides": {"nodes": 2}},
            )
            assert oob.status in (400, 422), await oob.text()
            assert len(env.transport.test_calls) == 3

            # Hidden association: without the flag no own-associations RPC.
            calls_before = len(env.transport.inspect_calls)
            hidden_assoc = await client.post(
                "/v1/targets/rosi/slurm",
                headers=Q.auth("token-stubtest"),
                json={"operation": "own_associations"},
            )
            assert hidden_assoc.status == 403, await hidden_assoc.text()
            assert (await hidden_assoc.json())["code"] == "operation_denied"
            assert len(env.transport.inspect_calls) == calls_before
            # Explicit association grant is still scoped/no submission.
            assoc = await client.post(
                "/v1/targets/rosi/slurm",
                headers=Q.auth("token-assoconly"),
                json={"operation": "own_associations"},
            )
            assert assoc.status == 200, await assoc.text()
            assoc_body = await assoc.json()
            assert set(assoc_body["selection"]["queues"]) == {"next"}
            assert env.transport.submits == []

            # A client without a next entry cannot test the stub at all.
            restricted_test = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=Q.auth("token-restricted"),
                json={"queue": "next"},
            )
            assert restricted_test.status == 404
            assert (await restricted_test.json())["code"] == "not_found"
            assert len(env.transport.test_calls) == 3

            # A stub test-only probe never grants submission rights.
            submit = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=Q.auth("token-stubtest"),
                json={"queue": "next", "request_id": "stub-submit"},
            )
            assert submit.status in (403, 404), await submit.text()
            assert env.transport.submits == []
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()

    # Missing test policy pair fails closed at load (never invents a pair).
    raw_missing = _stub_raw()
    raw_missing["targets"]["rosi"]["queues"]["next"]["test"].pop("pairs")
    bad = Q.write_v2_config(tmp_path / "missing-pair", raw_missing)
    with pytest.raises(ConfigError):
        load_config(bad.config_path)

    # Activation: promoting the stub to a full runnable queue grants no
    # submission/test/environment rights to existing stub-only clients.
    raw_promoted = _stub_raw()
    raw_promoted["targets"]["rosi"]["queues"]["next"] = {
        "partition": "gpu-next",
        "account": "project123",
        "qos": "normal",
        "default-environment": "runtime",
        "default-time": "00:10:00",
        "limits": {
            "nodes": 1,
            "time": "00:10:00",
            "gpus-per-node": 1,
            "cpus-per-node": 16,
            "mem-per-node": "64000M",
        },
        "allocation": {
            "single-node": "gpu-proportional",
            "multi-node": "full",
            "max-nodes": 1,
        },
        "node": {"cpus": 16, "gpus": 1, "memory": "64000M"},
        "environments": {
            "runtime": {
                "image": "docker://ubuntu:24.04",
                "gpus": ["nvidia"],
                "architecture": "x86_64",
                "build-location": "compute",
                "host_key_sha256": Q.PIN_C,
                "gpus-per-node": 1,
                "walltime": "00:10:00",
            }
        },
        "test": {
            "pairs": [{"account": "project123", "qos": "normal"}],
            "max-nodes": 1,
            "max-gpus-per-node": 1,
            "max-cpus-per-node": 16,
            "max-mem-per-node": "64000M",
            "max-time": "00:10:00",
            "max-attempts-per-draft": 5,
            "min-interval-seconds": 0,
        },
    }
    promoted = Q.write_v2_config(tmp_path / "promoted", raw_promoted)
    env2 = await Q.open_qe_gateway(
        tmp_path / "promoted",
        config_path=promoted.config_path,
        tokens_path=promoted.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env2.gw) as client:
            caps = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=Q.auth("token-stubtest"),
            )
            assert caps.status == 200
            caps_body = await caps.json()
            next_caps = caps_body["queue_profiles"]["next"]
            assert next_caps["runnable"] is False
            assert next_caps["can_submit"] is False
            assert next_caps["can_test"] is False
            assert "submit" not in caps_body["operations"]
            assert "preview" not in caps_body["operations"]

            for token in ("token-stubtest", "token-assoconly", "token-alpaka"):
                preview = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=Q.auth(token),
                    json={"queue": "next", "environment": "runtime"},
                )
                assert preview.status in (403, 404), (
                    token,
                    await preview.text(),
                )
                submit = await client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=Q.auth(token),
                    json={
                        "queue": "next",
                        "environment": "runtime",
                        "request_id": f"promoted-{token}",
                    },
                )
                assert submit.status in (403, 404), (
                    token,
                    await submit.text(),
                )
                test = await client.post(
                    "/v1/targets/rosi/sbatch-test",
                    headers=Q.auth(token),
                    json={"queue": "next", "environment": "runtime"},
                )
                assert test.status in (403, 404, 422), (
                    token,
                    await test.text(),
                )
            assert env2.transport.submits == []
            assert env2.transport.test_calls == []
            assert env2.gw.job_store.scan() == []
    finally:
        await env2.gw.stop()
