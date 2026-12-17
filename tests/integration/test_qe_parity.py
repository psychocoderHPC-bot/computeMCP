# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""QE14 CLI/HTTP/MCP parity, filtered inventory and packaged help surface.

A single real config file and real Gateway TestServer are exercised through
the HTTP client, the gatewayctl subprocess, the computeMCP-slurm shim and the
in-process MCP server.  Plans, costs, error semantics, filtered inventory and
the documented CLI/MCP help surface must agree.  Everything is offline.
"""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import qe_helpers as Q
from compute_mcp.config import load_config

H = Q.H
REPO = Path(__file__).resolve().parents[2]


async def test_qe14_cli_http_mcp_equal_plans_costs_errors_inventory_help_docs(
    tmp_path,
):
    written = Q.write_v2_config(tmp_path / "cfg", Q.v2_raw())
    transport = Q.QETransport(
        partitions={
            "gpu-v100-int": Q.PARTITION_SHAPES["gpu-v100-int"],
            "gpu-h100": Q.PARTITION_SHAPES["gpu-h100"],
            "gpu-next": Q.PARTITION_SHAPES["gpu-next"],
            "cpu-new": Q.PARTITION_SHAPES["cpu-new"],
        }
    )
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=transport,
        target="rosi",
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            parity_keys = (
                "target",
                "planned",
                "effective_plan",
                "resources",
                "node_shape",
                "walltime_minutes",
                "plan_digest",
                "environment",
                "deployment_id",
                "defaults_origin",
                "usage",
                "quota_remaining",
                "sbatch_args",
                "srun_args",
                "rendered",
            )
            cases = (
                ({}, []),
                (
                    {
                        "queue": "gpu-v100",
                        "environment": "development",
                        "overrides": {"gpus-per-node": 2},
                    },
                    [
                        "--queue",
                        "gpu-v100",
                        "--environment",
                        "development",
                        "--set",
                        "gpus-per-node=2",
                    ],
                ),
                (
                    {"queue": "gpu-v100", "environment": "benchmark"},
                    [
                        "--queue",
                        "gpu-v100",
                        "--environment",
                        "benchmark",
                    ],
                ),
                (
                    {
                        "queue": "gpu-v100",
                        "environment": "development",
                        "overrides": {"nodes": 2},
                    },
                    [
                        "--queue",
                        "gpu-v100",
                        "--environment",
                        "development",
                        "--set",
                        "nodes=2",
                    ],
                ),
            )
            for body, cli_selectors in cases:
                http_resp = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=Q.auth("token-alpaka"),
                    json=body,
                )
                assert http_resp.status == 200, (body, await http_resp.text())
                http_body = await http_resp.json()
                cli = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    "--json",
                    "target-sbatch",
                    "rosi",
                    *cli_selectors,
                    "--dry-run",
                )
                assert cli.returncode == 0, cli.stderr
                cli_body = json.loads(cli.stdout)
                mcp_body = await H.mcp_call(
                    base,
                    "token-alpaka",
                    "computeMCP_job_preview",
                    {"target": "rosi", **body},
                )
                for key in parity_keys:
                    assert cli_body.get(key) == http_body.get(key), (body, key)
                    assert mcp_body.get(key) == http_body.get(key), (body, key)
                assert http_body["planned"] == http_body["effective_plan"]
                assert "token-alpaka" not in cli.stdout
                assert "token-alpaka" not in cli.stderr
                Q.assert_no_secrets(json.dumps(http_body))
                Q.assert_no_secrets(json.dumps(cli_body))
                Q.assert_no_secrets(json.dumps(mcp_body))
            assert transport.submits == []
            assert transport.test_calls == []
            assert env.gw.job_store.scan() == []

            # --- identical error semantics across HTTP, CLI and MCP ---------
            hidden_body = {
                "queue": "gpu-v100",
                "environment": "benchmark",
            }
            http_hidden = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-restricted"),
                json=hidden_body,
            )
            assert http_hidden.status == 404
            http_hidden_json = await http_hidden.json()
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
            assert cli_hidden.returncode != 0
            cli_hidden_json = H.parse_structured_stderr(cli_hidden.stderr)
            mcp_hidden = await H.mcp_call_error(
                base,
                "token-restricted",
                "computeMCP_job_preview",
                {"target": "rosi", **hidden_body},
            )
            mcp_hidden_json = H.parse_structured_stderr(str(mcp_hidden))
            assert http_hidden_json["code"] == "not_found"
            assert (
                cli_hidden_json["code"],
                cli_hidden_json["message"],
            ) == (
                mcp_hidden_json["code"],
                mcp_hidden_json["message"],
            ) == (
                http_hidden_json["code"],
                http_hidden_json["message"],
            )
            assert "benchmark" not in cli_hidden.stderr
            assert "benchmark" not in str(mcp_hidden)
            # Guessed name has the identical error.
            http_ghost = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-restricted"),
                json={"queue": "gpu-v100", "environment": "ghost"},
            )
            ghost_json = await http_ghost.json()
            assert http_ghost.status == 404
            assert (ghost_json["code"], ghost_json["message"]) == (
                http_hidden_json["code"],
                http_hidden_json["message"],
            )

            # Over-cap denial: plan_invalid across all three entry points.
            bad_body = {
                "queue": "gpu-v100",
                "environment": "development",
                "overrides": {"gpus-per-node": 5},
            }
            http_bad = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json=bad_body,
            )
            assert http_bad.status == 422
            http_bad_json = await http_bad.json()
            cli_bad = await H.run_gatewayctl(
                base,
                "token-alpaka",
                written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "development",
                "--set",
                "gpus-per-node=5",
                "--dry-run",
            )
            assert cli_bad.returncode != 0
            cli_bad_json = H.parse_structured_stderr(cli_bad.stderr)
            mcp_bad = await H.mcp_call_error(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {"target": "rosi", **bad_body},
            )
            mcp_bad_json = H.parse_structured_stderr(str(mcp_bad))
            assert http_bad_json["code"] == "plan_invalid"
            assert (
                cli_bad_json["code"],
                mcp_bad_json["code"],
            ) == ("plan_invalid", "plan_invalid")
            assert transport.submits == []

            # --- filtered inventory parity --------------------------------
            http_inv = await client.post(
                "/v1/targets/rosi/slurm",
                headers=Q.auth("token-restricted"),
                json={
                    "operation": "partitions",
                    "environment": "development",
                },
            )
            assert http_inv.status == 200, await http_inv.text()
            http_page = await http_inv.json()
            cli_inv = await H.run_gatewayctl(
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
            assert cli_inv.returncode == 0, cli_inv.stderr
            cli_page = json.loads(cli_inv.stdout)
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
            assert cli_page == mcp_page == http_page
            assert {row["partition"] for row in http_page["rows"]} == {
                "gpu-v100-int"
            }
            assert set(http_page["selection"]["queues"]) == {"gpu-v100"}
            for hidden in ("gpu-h100", "benchmark", "gpu-next", "cpu-new"):
                assert hidden not in json.dumps(http_page)
                assert hidden not in cli_inv.stdout
            assert transport.submits == []
            assert transport.test_calls == []

            # Shim sinfo uses the same filtered endpoint and never leaks tokens.
            shim = await H.run_shim(
                base,
                "token-restricted",
                "--target",
                "rosi",
                "sinfo",
                "--environment",
                "development",
            )
            assert shim.returncode == 0, shim.stderr
            assert "gpu-v100-int" in shim.stdout
            assert "gpu-h100" not in shim.stdout
            assert "token-restricted" not in shim.stdout
            assert "token-restricted" not in shim.stderr
    finally:
        await env.gw.stop()

    # --- packaged CLI/MCP/shim help surface ------------------------------
    async def _help(script: str, module: str, *extra: str):
        argv = H._cli_argv(script, module) + list(extra) + ["--help"]
        return await H.run_process(argv, timeout=30.0)

    gateway_help = await _help("computeMCP-gatewayctl", "compute_mcp.control")
    assert gateway_help.returncode == 0
    for command in (
        "target-sbatch",
        "target-sbatch-test",
        "target-draft",
        "slurm-inspect",
        "approve",
        "config-migrate-environments",
    ):
        assert command in gateway_help.stdout
    for subcommand, flags in (
        ("target-sbatch", ("--queue", "--environment", "--set", "--preset", "--dry-run")),
        (
            "target-sbatch-test",
            ("--queue", "--environment", "--draft-id", "--revision"),
        ),
        (
            "target-draft",
            ("--partition", "--name", "--environment", "--set", "--walltime"),
        ),
        ("slurm-inspect", ("--queue", "--environment", "--partition", "--cursor")),
        (
            "approve",
            (
                "--access-target",
                "--access-environment",
                "--access-queue-max-jobs",
                "--access-environment-limit",
            ),
        ),
        ("config-migrate-environments", ("--config", "--output", "--json")),
    ):
        sub = await H.run_process(
            H._cli_argv("computeMCP-gatewayctl", "compute_mcp.control")
            + [subcommand, "--help"],
            timeout=30.0,
        )
        assert sub.returncode == 0, (subcommand, sub.stderr)
        for flag in flags:
            assert flag in sub.stdout, (subcommand, flag)

    mcp_help = await _help("computeMCP-mcp", "compute_mcp.mcp_server")
    assert mcp_help.returncode == 0
    for tool in (
        "computeMCP_job_start",
        "computeMCP_job_preview",
        "computeMCP_job_test",
        "computeMCP_job_diagnose",
        "computeMCP_slurm",
        "computeMCP_target_draft",
    ):
        assert tool in mcp_help.stdout

    shim_help = await _help("computeMCP-slurm", "compute_mcp.slurm_cli")
    assert shim_help.returncode == 0
    for view in ("sinfo", "squeue", "sacct"):
        assert view in shim_help.stdout
    for view in ("sinfo", "squeue", "sacct"):
        view_help = await H.run_process(
            H._cli_argv("computeMCP-slurm", "compute_mcp.slurm_cli")
            + [view, "--help"],
            timeout=30.0,
        )
        assert view_help.returncode == 0, (view, view_help.stderr)
        assert "--environment" in view_help.stdout, view

    # Existing documentation contract fixture still loads through the real
    # loader, and the acceptance matrix documents both legacy and QE IDs.
    example_cfg = load_config(REPO / "config.example.toml")
    assert example_cfg.clients and example_cfg.targets
    assert example_cfg.policy_snapshot is not None
    matrix = (REPO / "docs" / "acceptance-matrix.md").read_text(encoding="utf-8")
    for qe in (f"QE{i:02d}" for i in range(1, 24)):
        assert qe in matrix, qe
    for legacy_id in (
        "C01",
        "C02",
        "C03",
        "C04",
        "C05",
        "P01",
        "P02",
        "P03",
        "P04",
        "P05",
        "Q01",
        "Q02",
        "Q03",
        "Q04",
        "Q05",
        "Q06",
        "I01",
        "I02",
        "I03",
        "I04",
        "D01",
        "D02",
        "D03",
        "D04",
        "D05",
        "T01",
        "T02",
        "T03",
        "T04",
        "E01",
        "E02",
        "E03",
    ):
        assert legacy_id in matrix, legacy_id
