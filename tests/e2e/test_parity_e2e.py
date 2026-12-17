# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""E02 CLI/HTTP/MCP parity and documented command parsing.

Acceptance IDs: E02, P04, E03.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from compute_mcp import control as control_mod
from compute_mcp.mcp_server import build_server

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
import i1_helpers as H


async def test_e02_cli_http_mcp_same_fixture_plan_costs_denial_redaction_documented_commands(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            headers = H.auth(H.A_TOKEN)
            # Same plan through HTTP, MCP and gatewayctl dry-run.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers,
                json={
                    "queue": "short",
                    "walltime": "00:10:00",
                    "overrides": {"gpus-per-node": 1},
                },
            )
            assert resp.status == 200, await resp.text()
            http_body = await resp.json()
            mcp_body = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "short",
                    "walltime": "00:10:00",
                    "overrides": {"gpus-per-node": 1},
                },
            )
            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "--json",
                "target-sbatch",
                "rosi",
                "--queue",
                "short",
                "--walltime",
                "00:10:00",
                "--set",
                "gpus-per-node=1",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            for key in (
                "queue",
                "partition",
                "resources",
                "node_shape",
                "association",
                "walltime_minutes",
                "plan_digest",
                "policy_revision",
                "sbatch_args",
                "srun_args",
                "quota_remaining",
            ):
                assert mcp_body[key] == http_body[key], key
                assert cli_body[key] == http_body[key], key
            assert http_body["resources"]["gpus"] == 1
            assert http_body["resources"]["cpus"] == 16
            assert H.A_TOKEN not in cli.stdout
            assert H.A_TOKEN not in cli.stderr
            assert "tok-a" not in json.dumps(mcp_body)
            assert env.helper.requests == []
            assert env.gw.job_store.scan() == []

            # Same diagnostic denial across HTTP, MCP and CLI.
            over = {"queue": "short", "overrides": {"gpus-per-node": 2}}
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test", headers=headers, json=over
            )
            assert resp.status in (400, 422), await resp.text()
            http_err = await resp.json()
            mcp_err_obj = await H.mcp_call_error(
                base,
                H.A_TOKEN,
                "computeMCP_job_test",
                {
                    "target": "rosi",
                    "queue": "short",
                    "overrides": {"gpus-per-node": 2},
                },
            )
            mcp_err = H.parse_structured_stderr(str(mcp_err_obj))
            cli_err = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "target-sbatch-test",
                "rosi",
                "--queue",
                "short",
                "--set",
                "gpus-per-node=2",
            )
            assert cli_err.returncode == 1
            cli_payload = H.parse_structured_stderr(cli_err.stderr)
            assert http_err["code"] == mcp_err["code"] == cli_payload["code"]
            assert http_err["message"] == mcp_err["message"] == cli_payload["message"]
            for blob in (
                await resp.text(),
                str(mcp_err_obj),
                cli_err.stdout,
                cli_err.stderr,
            ):
                assert H.A_TOKEN not in blob
                assert "secret" not in blob.lower()
            assert env.helper.test_only_requests == 0
            assert env.helper.submission_requests == 0
            assert env.gw.job_store.scan() == []

            # Documented command registrations parse through the real parser.
            parser = control_mod.build_parser()
            documented = [
                ["targets"],
                ["status"],
                ["target-open", "rosi"],
                ["target-shared", "rosi"],
                ["target-sbatch", "rosi", "--queue", "short", "--dry-run"],
                ["slurm-inspect", "rosi", "partitions", "--queue", "short"],
                ["target-draft", "rosi", "--partition", "gpu-long", "--name", "x"],
                [
                    "target-sbatch-test",
                    "rosi",
                    "--queue",
                    "short",
                ],
                [
                    "target-sbatch-test",
                    "rosi",
                    "--draft-id",
                    "draft-x",
                    "--revision",
                    "1",
                ],
                ["job-list"],
                ["job-status", "job-x"],
                ["job-stop", "job-x"],
                ["job-diagnose", "job-x"],
                ["draft-export", "draft-x"],
                [
                    "installer-preview",
                    "config.toml",
                    "--fragment",
                    "f.toml",
                    "--target",
                    "rosi-long",
                ],
                [
                    "installer-apply",
                    "config.toml",
                    "--fragment",
                    "f.toml",
                    "--target",
                    "rosi-long",
                    "--expected-revision",
                    "sha256:x",
                    "--confirm-digest",
                    "sha256:y",
                ],
                [
                    "approve",
                    "req-x",
                    "--job-limit",
                    "rosi=2",
                    "--allowed-queue",
                    "rosi=short",
                    "--queue-limit",
                    "rosi=short:1",
                    "--slurm-discovery",
                    "rosi=gpu-long",
                    "--slurm-test",
                    "rosi=gpu-long",
                    "--shared-create",
                    "rosi=true",
                    "--resource-limit",
                    "rosi-pool:max-active-jobs=2",
                ],
            ]
            for argv in documented:
                parsed = parser.parse_args(["--config", "config.toml", *argv])
                assert parsed.command == argv[0]
            help_cli = await H.run_gatewayctl(base, H.A_TOKEN, config_path, "--help")
            assert help_cli.returncode == 0
            help_text = help_cli.stdout + help_cli.stderr
            for name in (
                "slurm-inspect",
                "target-draft",
                "target-sbatch-test",
                "job-diagnose",
                "draft-export",
                "installer-preview",
                "installer-apply",
            ):
                assert name in help_text
            shim_help = await H.run_shim(base, H.A_TOKEN, "--help")
            assert shim_help.returncode == 0
            assert "sinfo" in shim_help.stdout
            assert "squeue" in shim_help.stdout
            assert "sacct" in shim_help.stdout
            assert H.A_TOKEN not in shim_help.stdout
            # MCP registers the documented closed tools and no install/raw
            # config-write tool.
            tools = {tool.name for tool in await build_server(None).list_tools()}
            for name in (
                "computeMCP_job_start",
                "computeMCP_job_preview",
                "computeMCP_slurm",
                "computeMCP_target_draft",
                "computeMCP_job_test",
                "computeMCP_job_diagnose",
                "computeMCP_status",
            ):
                assert name in tools
            for forbidden in tools:
                assert "install" not in forbidden.lower()
                assert "config_write" not in forbidden.lower()
                assert "raw" not in forbidden.lower()
    finally:
        await env.gw.stop()
        await env.harness.close()
