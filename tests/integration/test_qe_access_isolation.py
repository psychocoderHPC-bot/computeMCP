# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Access isolation, dotted aliases, wildcard and cache/pagination tests.

Two principals share one real Gateway TestServer backed by a real config file
loader.  Queue-local and inherited environments, hidden names, dotted aliases,
wildcard selectors, principal-scoped inspection caches and pagination cursors
are all asserted across HTTP, gatewayctl and MCP.  Zero remote scheduler calls
are made on any denied path.
"""

from __future__ import annotations

import copy
import json

import qe_helpers as Q

H = Q.H


async def test_two_users_inherited_dotted_wildcard_cache_pagination_no_disclosure(
    tmp_path,
):
    raw = Q.v2_raw()
    raw["pagination"] = {
        "default": 1,
        "max": 2,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 100,
    }
    # Smaller synthetic partition inventory covering the example partitions.
    transport = Q.QETransport(
        partitions={
            "gpu-v100-int": Q.PARTITION_SHAPES["gpu-v100-int"],
            "gpu-h100": Q.PARTITION_SHAPES["gpu-h100"],
            "gpu-next": Q.PARTITION_SHAPES["gpu-next"],
            "cpu-new": Q.PARTITION_SHAPES["cpu-new"],
        }
    )
    written = Q.write_v2_config(tmp_path / "cfg", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            alpaka = Q.auth("token-alpaka")
            restricted = Q.auth("token-restricted")

            # --- no access through a second entry point --------------------
            hidden_env = await client.post(
                "/v1/targets/rosi/preview",
                headers=restricted,
                json={"queue": "gpu-v100", "environment": "benchmark"},
            )
            unknown_env = await client.post(
                "/v1/targets/rosi/preview",
                headers=restricted,
                json={"queue": "gpu-v100", "environment": "ghost"},
            )
            assert hidden_env.status == unknown_env.status == 404
            hidden_body = await hidden_env.json()
            unknown_body = await unknown_env.json()
            assert hidden_body["code"] == unknown_body["code"] == "not_found"
            assert hidden_body["message"] == unknown_body["message"]

            hidden_queue = await client.post(
                "/v1/targets/rosi/preview",
                headers=restricted,
                json={"queue": "gpu-h100", "environment": "development"},
            )
            unknown_queue = await client.post(
                "/v1/targets/rosi/preview",
                headers=restricted,
                json={"queue": "ghost-queue", "environment": "development"},
            )
            assert hidden_queue.status == unknown_queue.status == 404
            assert (await hidden_queue.json())["message"] == (
                await unknown_queue.json()
            )["message"]
            # The same queue-local environment name on another queue is hidden.
            assert "benchmark" not in await hidden_env.text()
            assert "gpu-h100" not in await hidden_queue.text()

            # Dotted compatibility selectors / synthetic target paths grant no
            # second access path.
            for selector in (
                {"queue": "gpu-v100.benchmark"},
                {"queue": "gpu-v100", "environment": "development.benchmark"},
                {"queue": "rosi.benchmark", "environment": "development"},
            ):
                dotted = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=restricted,
                    json=selector,
                )
                assert dotted.status in (400, 404), (selector, await dotted.text())
                dotted_body = await dotted.json()
                assert dotted_body["code"] in ("not_found", "invalid_request")
                assert "benchmark" not in dotted_body.get("message", "")
            for path in (
                "/v1/targets/rosi.benchmark/preview",
                "/v1/targets/rosi.development/preview",
            ):
                dotted_target = await client.post(
                    path,
                    headers=restricted,
                    json={"queue": "gpu-v100", "environment": "development"},
                )
                assert dotted_target.status == 404, (path, await dotted_target.text())
                assert (await dotted_target.json())["code"] == "not_found"

            # The restricted user can still use its one granted environment,
            # including the inherited recipe view on the first queue.
            allowed = await client.post(
                "/v1/targets/rosi/preview",
                headers=restricted,
                json={"queue": "gpu-v100"},
            )
            assert allowed.status == 200, await allowed.text()
            allowed_body = await allowed.json()
            assert allowed_body["environment"] == "development"
            assert allowed_body["deployment_id"] == (
                "rosi/queues/gpu-v100/environments/development"
            )
            # Alpaka can use the same-named inherited environment on gpu-h100.
            h100 = await client.post(
                "/v1/targets/rosi/preview",
                headers=alpaka,
                json={"queue": "gpu-h100", "environment": "development"},
            )
            assert h100.status == 200, await h100.text()
            assert (await h100.json())["deployment_id"] == (
                "rosi/queues/gpu-h100/environments/development"
            )

            # Wildcard selectors are rejected before any lookup/RPC.
            for payload in (
                {"queue": "*", "environment": "development"},
                {"queue": "gpu-v100", "environment": "*"},
            ):
                wildcard = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=alpaka,
                    json=payload,
                )
                assert wildcard.status == 400, (payload, await wildcard.text())
                assert (await wildcard.json())["code"] == "invalid_request"

            cli_wild = await H.run_gatewayctl(
                base,
                "token-alpaka",
                written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "*",
                "--dry-run",
            )
            assert cli_wild.returncode == 2
            assert "environment" in cli_wild.stderr.lower()
            mcp_wild = await H.mcp_call_error(
                base,
                "token-restricted",
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "gpu-v100",
                    "environment": "*",
                },
            )
            mcp_wild_text = str(mcp_wild)
            assert "invalid_request" in mcp_wild_text
            assert "environment" in mcp_wild_text.lower()
            mcp_hidden = await H.mcp_call_error(
                base,
                "token-restricted",
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "gpu-v100",
                    "environment": "benchmark",
                },
            )
            mcp_hidden_text = str(mcp_hidden)
            assert "not_found" in mcp_hidden_text
            assert "the requested object is not available" in mcp_hidden_text
            assert "benchmark" not in mcp_hidden_text

            # CLI/MCP hidden-name behavior matches HTTP and never submits.
            cli_hidden = await H.run_gatewayctl(
                base,
                "token-restricted",
                written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "benchmark",
                "--dry-run",
            )
            # Either the CLI rejects the hidden name locally or the gateway
            # returns not_found; the command never succeeds or names the env.
            assert cli_hidden.returncode != 0
            assert env.transport.submits == []
            assert env.transport.test_calls == []

            # --- per-principal cache and pagination binding -----------------
            calls_before = len(env.transport.inspect_calls)
            first_resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=alpaka,
                json={"operation": "partitions", "environment": "development"},
            )
            assert first_resp.status == 200, await first_resp.text()
            assert len(env.transport.inspect_calls) == calls_before + 1
            first = await first_resp.json()
            assert set(first["selection"]["queues"]) == {"gpu-v100", "gpu-h100"}
            assert len(first["rows"]) == 1
            cursor = first["next_cursor"]
            assert cursor is not None
            first_row_partition = first["rows"][0]["partition"]
            assert first_row_partition in {"gpu-v100-int", "gpu-h100"}

            # Cache hit for the same principal/query: no second RPC.
            repeat = await client.post(
                "/v1/targets/rosi/slurm",
                headers=alpaka,
                json={"operation": "partitions", "environment": "development"},
            )
            assert repeat.status == 200
            assert (await repeat.json())["rows"] == first["rows"]
            assert len(env.transport.inspect_calls) == calls_before + 1

            # Next page from the same principal uses the same cached fetch.
            second_resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=alpaka,
                json={
                    "operation": "partitions",
                    "environment": "development",
                    "cursor": cursor,
                },
            )
            assert second_resp.status == 200, await second_resp.text()
            second = await second_resp.json()
            assert len(second["rows"]) == 1
            assert second["rows"][0]["partition"] != first_row_partition
            assert {first_row_partition, second["rows"][0]["partition"]} == {
                "gpu-v100-int",
                "gpu-h100",
            }
            assert len(env.transport.inspect_calls) == calls_before + 1

            # Restricted has a separate cache entry and filtered rows only.
            restricted_resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=restricted,
                json={"operation": "partitions", "environment": "development"},
            )
            assert restricted_resp.status == 200, await restricted_resp.text()
            assert len(env.transport.inspect_calls) == calls_before + 2
            restricted_page = await restricted_resp.json()
            assert set(restricted_page["selection"]["queues"]) == {"gpu-v100"}
            assert {row["partition"] for row in restricted_page["rows"]} == {
                "gpu-v100-int"
            }
            restricted_text = json.dumps(restricted_page)
            for hidden in ("benchmark", "gpu-h100", "gpu-next", "cpu-new"):
                assert hidden not in restricted_text

            # A cursor is bound to the principal and selector: foreign reuse is
            # identical invalid_request and performs no RPC.
            calls_now = len(env.transport.inspect_calls)
            foreign_cursor = await client.post(
                "/v1/targets/rosi/slurm",
                headers=restricted,
                json={
                    "operation": "partitions",
                    "environment": "development",
                    "cursor": cursor,
                },
            )
            assert foreign_cursor.status == 400, await foreign_cursor.text()
            foreign_body = await foreign_cursor.json()
            assert foreign_body["code"] == "invalid_request"
            env_changed = await client.post(
                "/v1/targets/rosi/slurm",
                headers=alpaka,
                json={
                    "operation": "partitions",
                    "environment": "benchmark",
                    "cursor": cursor,
                },
            )
            assert env_changed.status == 400, await env_changed.text()
            changed_body = await env_changed.json()
            assert changed_body["code"] == "invalid_request"
            assert changed_body["message"] == foreign_body["message"]
            assert len(env.transport.inspect_calls) == calls_now

            # Hidden environment filter is identical not_found with no RPC.
            hidden_filter = await client.post(
                "/v1/targets/rosi/slurm",
                headers=restricted,
                json={"operation": "partitions", "environment": "benchmark"},
            )
            assert hidden_filter.status == 404, await hidden_filter.text()
            assert (await hidden_filter.json())["code"] == "not_found"
            assert len(env.transport.inspect_calls) == calls_now

            # CLI and MCP inspection parity for the restricted environment.
            cli_inspect = await H.run_gatewayctl(
                base,
                "token-restricted",
                written.config_path,
                "--json",
                "slurm-inspect",
                "rosi",
                "partitions",
                "--environment",
                "development",
            )
            assert cli_inspect.returncode == 0, cli_inspect.stderr
            cli_page = json.loads(cli_inspect.stdout)
            mcp_page = await H.mcp_call(
                base,
                "token-restricted",
                "computeMCP_slurm",
                {
                    "target": "rosi",
                    "operation": "partitions",
                    "environment": "development",
                },
            )
            assert {row["partition"] for row in cli_page["rows"]} == {
                "gpu-v100-int"
            }
            assert {row["partition"] for row in mcp_page["rows"]} == {
                "gpu-v100-int"
            }
            assert "gpu-h100" not in json.dumps(cli_page)
            assert "benchmark" not in json.dumps(mcp_page)
            assert env.transport.submits == []
            assert env.transport.test_calls == []
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()
