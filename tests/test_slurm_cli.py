# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""CLI, MCP, gateway HTTP and computeMCP-slurm shim interface tests.

All tests use an in-process fake gateway and fake scheduler executables under
``tmp_path``.  No live cluster, SSH login node, network host or production
configuration is contacted.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import zipfile
from pathlib import Path

import aiohttp
from aiohttp import web
import pytest

from compute_mcp import control as control_mod
from compute_mcp import slurm_cli
from compute_mcp.config import parse_config
from compute_mcp.mcp_server import GatewayClient, build_server


# ---------------------------------------------------------------------------
# Fake gateway HTTP server
# ---------------------------------------------------------------------------


class FakeGateway:
    def __init__(self) -> None:
        self.requests: list[dict] = []
        self.responses: dict[tuple[str, str], dict] = {}
        self.raw_responses: dict[tuple[str, str], tuple[int, str]] = {}
        self.errors: dict[tuple[str, str], tuple[int, dict, dict]] = {}
        self.default_response: dict = {"ok": True}
        self.default_error: tuple[int, dict] | None = None

    def set_response(self, method: str, path: str, body: dict) -> None:
        self.responses[(method, path)] = body

    def set_raw_response(
        self, method: str, path: str, text: str, status: int = 200
    ) -> None:
        self.raw_responses[(method, path)] = (status, text)

    def set_error(
        self,
        method: str,
        path: str,
        status: int,
        body: dict,
        headers: dict | None = None,
    ) -> None:
        self.errors[(method, path)] = (status, body, headers or {})

    def set_default_error(self, status: int, body: dict) -> None:
        self.default_error = (status, body)

    async def handle(self, request: web.Request) -> web.Response:
        raw = await request.text() if request.can_read_body else ""
        body = json.loads(raw) if raw else None
        self.requests.append(
            {
                "method": request.method,
                "path": request.path,
                "body": body,
                "headers": dict(request.headers),
            }
        )
        key = (request.method, request.path)
        if key in self.raw_responses:
            status, text = self.raw_responses[key]
            return web.Response(
                text=text, status=status, content_type="application/json"
            )
        if key in self.errors:
            status, payload, headers = self.errors[key]
            return web.json_response(payload, status=status, headers=headers)
        if self.default_error is not None:
            status, payload = self.default_error
            return web.json_response(payload, status=status)
        if key in self.responses:
            return web.json_response(self.responses[key])
        return web.json_response(self.default_response)


@contextlib.asynccontextmanager
async def running_gateway():
    gateway = FakeGateway()
    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", gateway.handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield gateway, f"http://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


def _config():
    return parse_config(
        {
            "config-version": 2,
            "server": {"listen": "127.0.0.1", "port": 2222},
            "clients": {
                "admin": {
                    "token": "x",
                    "admin": True,
                    "access": {"rosi": {"max-jobs": 1}},
                }
            },
            "targets": {
                "rosi": {
                    "transport": "direct",
                    "remote_host": "127.0.0.1",
                    "remote_port": 2222,
                    "user": "agent",
                    "native_access": True,
                }
            },
        }
    )


async def _run_cli(monkeypatch, base: str, argv: list[str]) -> int:
    cfg = _config()
    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: cfg)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: base)
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok-secret-xyz")
    args = control_mod.build_parser().parse_args(["--config", "x.toml"] + argv)
    return await control_mod._run(args)


async def _call_mcp(base: str, name: str, arguments: dict):
    token = "tok-secret-xyz"
    client = GatewayClient(base, token)
    server = build_server(client)
    try:
        result = await server.call_tool(name, arguments)
        return json.loads(result.content[0].text)
    finally:
        await client.close()


async def _call_mcp_error(base: str, name: str, arguments: dict) -> Exception:
    token = "tok-secret-xyz"
    client = GatewayClient(base, token)
    server = build_server(client)
    try:
        await server.call_tool(name, arguments)
    except Exception as exc:  # noqa: BLE001 - tests inspect the tool error
        return exc
    finally:
        await client.close()
    raise AssertionError("expected tool error")


async def _raw_post(base: str, path: str, body: dict | None) -> tuple[int, dict]:
    async with aiohttp.ClientSession() as session:
        async with session.post(f"{base}{path}", json=body) as response:
            text = await response.text()
            return response.status, (json.loads(text) if text else {})


def _extract_json_object(text: str) -> dict:
    start = text.find("{")
    assert start >= 0, text
    decoded, _ = json.JSONDecoder().raw_decode(text[start:])
    assert isinstance(decoded, dict)
    return decoded


# ---------------------------------------------------------------------------
# E02: CLI / HTTP / MCP parity and documented command parsing
# ---------------------------------------------------------------------------


async def test_e02_cli_http_mcp_same_request_and_diagnostic_error(monkeypatch, capsys):
    async with running_gateway() as (gateway, base):
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/preview",
            {
                "target": "rosi",
                "connected": False,
                "planned": {
                    "plan": {
                        "queue": "long",
                        "nodes": 1,
                        "gpus_per_node": 2,
                        "walltime_minutes": 60,
                    }
                },
                "queue": "long",
                "resources": {"nodes": 1, "gpus": 2, "cpus": 48, "memory_mib": 128000},
                "walltime": "01:00:00",
                "quota_remaining": 1,
            },
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/sbatch-test",
            {
                "status": "passed",
                "policy_valid": True,
                "submitted": False,
                "resources_allocated": False,
                "authorization_guaranteed": False,
                "tested_at": "2026-12-17T12:00:00Z",
                "estimated_start": None,
                "plan_digest": "sha256:example",
                "diagnostics": [],
            },
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/slurm",
            {
                "operation": "partitions",
                "observed_at": "2026-12-17T12:00:00Z",
                "stale": False,
                "policy_revision": "sha256:rev",
                "rows": [],
                "next_cursor": None,
                "unavailable": False,
                "zero_capacity": False,
            },
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/drafts",
            {
                "draft_id": "draft-" + "a" * 24,
                "revision": 1,
                "status": "complete",
                "source_target": "rosi",
                "partition": "gpu-long",
                "name": "rosi-long",
                "artifacts": {"toml_fragment": "[targets.rosi-long]\n"},
            },
        )

        # 1. Preview: CLI dry-run, MCP preview and direct HTTP send the same body.
        gw_before = len(gateway.requests)
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-sbatch", "rosi", "--queue", "long",
                "--walltime", "01:00:00", "--set", "gpus-per-node=2", "--dry-run",
            ],
        )
        cli_preview_body = gateway.requests[-1]["body"]
        await _call_mcp(
            base,
            "computeMCP_job_preview",
            {
                "target": "rosi",
                "queue": "long",
                "walltime": "01:00:00",
                "overrides": {"gpus-per-node": 2},
            },
        )
        mcp_preview_body = gateway.requests[-1]["body"]
        raw_status, _ = await _raw_post(
            base, "/v1/targets/rosi/preview", {"set": {"gpus-per-node": 2}, "queue": "long", "walltime": "01:00:00"}
        )
        assert raw_status == 200
        raw_preview_body = gateway.requests[-1]["body"]
        assert cli_preview_body == mcp_preview_body == raw_preview_body == {
            "set": {"gpus-per-node": 2},
            "queue": "long",
            "walltime": "01:00:00",
        }
        assert len(gateway.requests) == gw_before + 3

        # 2. sbatch-test configured queue selector is identical across interfaces.
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-sbatch-test", "rosi", "--queue", "long",
                "--walltime", "00:10:00", "--set", "gpus-per-node=2",
            ],
        )
        cli_test_body = gateway.requests[-1]["body"]
        mcp_result = await _call_mcp(
            base,
            "computeMCP_job_test",
            {
                "target": "rosi",
                "queue": "long",
                "walltime": "00:10:00",
                "overrides": {"gpus-per-node": 2},
            },
        )
        mcp_test_body = gateway.requests[-1]["body"]
        status, raw_test_result = await _raw_post(
            base,
            "/v1/targets/rosi/sbatch-test",
            {"queue": "long", "walltime": "00:10:00", "overrides": {"gpus-per-node": 2}},
        )
        assert status == 200
        raw_test_body = gateway.requests[-1]["body"]
        assert cli_test_body == mcp_test_body == raw_test_body == {
            "queue": "long",
            "walltime": "00:10:00",
            "overrides": {"gpus-per-node": 2},
        }
        assert mcp_result == raw_test_result

        # 3. Draft selector body parity.
        draft_ref = "draft-" + "b" * 24
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-sbatch-test", "rosi", "--draft-id", draft_ref,
                "--revision", "1",
            ],
        )
        cli_draft_test_body = gateway.requests[-1]["body"]
        await _call_mcp(
            base,
            "computeMCP_job_test",
            {"target": "rosi", "draft_id": draft_ref, "revision": 1},
        )
        mcp_draft_test_body = gateway.requests[-1]["body"]
        assert cli_draft_test_body == mcp_draft_test_body == {
            "draft_id": draft_ref,
            "revision": 1,
        }

        # 4. Inspection and draft bodies are identical across CLI/MCP/HTTP.
        await _run_cli(
            monkeypatch, base, ["slurm-inspect", "rosi", "partitions", "--queue", "long"]
        )
        cli_inspect_body = gateway.requests[-1]["body"]
        await _call_mcp(
            base,
            "computeMCP_slurm",
            {"target": "rosi", "operation": "partitions", "queue": "long"},
        )
        mcp_inspect_body = gateway.requests[-1]["body"]
        status, _ = await _raw_post(
            base,
            "/v1/targets/rosi/slurm",
            {"operation": "partitions", "queue": "long"},
        )
        assert status == 200
        raw_inspect_body = gateway.requests[-1]["body"]
        assert cli_inspect_body == mcp_inspect_body == raw_inspect_body == {
            "operation": "partitions",
            "queue": "long",
        }

        await _run_cli(
            monkeypatch,
            base,
            [
                "target-draft", "rosi", "--partition", "gpu-long",
                "--name", "rosi-long", "--set", "gpus-per-node=2",
                "--walltime", "00:10:00", "--account", "proj-a", "--qos", "normal",
            ],
        )
        cli_draft_body = gateway.requests[-1]["body"]
        await _call_mcp(
            base,
            "computeMCP_target_draft",
            {
                "source_target": "rosi",
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
                "association": {"account": "proj-a", "qos": "normal"},
            },
        )
        mcp_draft_body = gateway.requests[-1]["body"]
        status, _ = await _raw_post(
            base,
            "/v1/targets/rosi/drafts",
            {
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
                "association": {"account": "proj-a", "qos": "normal"},
            },
        )
        assert status == 200
        raw_draft_body = gateway.requests[-1]["body"]
        assert cli_draft_body == mcp_draft_body == raw_draft_body

        # 5. Same diagnostic error from CLI, MCP and raw HTTP, same redaction.
        error_payload = {
            "code": "plan_invalid",
            "message": "requested resources exceed the configured queue cap",
        }
        gateway.default_error = (422, error_payload)
        with pytest.raises(SystemExit) as cli_err:
            await _run_cli(
                monkeypatch,
                base,
                [
                    "target-sbatch-test", "rosi", "--queue", "long",
                    "--set", "gpus-per-node=2",
                ],
            )
        assert cli_err.value.code == 1
        cli_payload = json.loads(capsys.readouterr().err)
        mcp_err = await _call_mcp_error(
            base,
            "computeMCP_job_test",
            {"target": "rosi", "queue": "long", "overrides": {"gpus-per-node": 2}},
        )
        mcp_payload = _extract_json_object(str(mcp_err))
        status, raw_payload = await _raw_post(
            base,
            "/v1/targets/rosi/sbatch-test",
            {"queue": "long", "overrides": {"gpus-per-node": 2}},
        )
        assert status == 422
        assert cli_payload == mcp_payload == raw_payload == error_payload
        assert "tok-secret-xyz" not in json.dumps(cli_payload)

        # 6. Rejected diagnostics stay sanitized and identical across interfaces.
        gateway.default_error = None
        rejected = {
            "status": "rejected",
            "policy_valid": True,
            "submitted": False,
            "resources_allocated": False,
            "authorization_guaranteed": False,
            "tested_at": "2026-12-17T12:00:00Z",
            "estimated_start": None,
            "plan_digest": "sha256:example",
            "diagnostics": [{"code": "unsupported_gres"}],
        }
        gateway.set_response("POST", "/v1/targets/rosi/sbatch-test", rejected)
        rc = await _run_cli(
            monkeypatch, base, ["target-sbatch-test", "rosi", "--queue", "long"]
        )
        assert rc == 1
        mcp_rejected = await _call_mcp(
            base, "computeMCP_job_test", {"target": "rosi", "queue": "long"}
        )
        status, raw_rejected = await _raw_post(
            base, "/v1/targets/rosi/sbatch-test", {"queue": "long"}
        )
        assert status == 200
        assert mcp_rejected == raw_rejected == rejected


def test_e02_all_documented_commands_parse_with_help(capsys):
    parser = control_mod.build_parser()
    documented = (
        ["slurm-inspect", "rosi", "partitions"],
        ["target-draft", "rosi", "--partition", "gpu-long", "--name", "rosi-long"],
        ["target-sbatch-test", "rosi", "--queue", "short"],
        ["target-sbatch", "rosi", "--queue", "short", "--walltime", "00:10:00"],
        ["job-diagnose", "job-example"],
        ["draft-export", "draft-" + "a" * 24],
        ["installer-preview", "--fragment", "f.toml", "--target", "t"],
        [
            "installer-apply", "--fragment", "f.toml", "--target", "t",
            "--expected-revision", "rev", "--confirm-digest", "digest",
        ],
    )
    for argv in documented:
        args = parser.parse_args(["--config", "x.toml"] + argv)
        assert args.command == argv[0]
    # Existing commands remain registered.
    for argv in (
        ["status"], ["targets"], ["clients"], ["sessions"], ["reload"],
        ["target-connect", "rosi"], ["target-shared", "rosi"],
        ["job-list"], ["job-status", "J"], ["job-wait", "J"], ["job-stop", "J"],
    ):
        assert parser.parse_args(["--config", "x.toml"] + argv).command == argv[0]

    with pytest.raises(SystemExit) as help_exit:
        control_mod.main(["--help"])
    assert help_exit.value.code == 0
    help_text = capsys.readouterr().out
    for needle in (
        "slurm-inspect", "target-draft", "target-sbatch-test",
        "target-sbatch", "job-diagnose", "installer-preview", "installer-apply",
    ):
        assert needle in help_text

    # Shim help parses and lists only supported views/flags.
    assert slurm_cli.main(["--help"]) == 0
    shim_help = capsys.readouterr().out
    for needle in ("--target", "sinfo", "squeue", "sacct", "--queue", "--job-id"):
        assert needle in shim_help
    assert "no native" in shim_help.lower() or "never runs a shell" in shim_help.lower()


# ---------------------------------------------------------------------------
# Shim behavior: flags, formatting, rejected commands, no shell/fallback
# ---------------------------------------------------------------------------


def test_render_test_result_renders_exit_status_diagnostic():
    text = slurm_cli.render_test_result(
        {
            "status": "rejected",
            "diagnostics": [{"exit_status": "1"}, {"code": "unsupported_gres"}],
        }
    )
    assert "diagnostic: exit_status: 1" in text
    assert "diagnostic: unsupported_gres" in text
    assert "diagnostic: -" not in text


async def test_shim_sinfo_squeue_sacct_use_gateway_bodies_and_local_formatting(
    capsys,
):
    async with running_gateway() as (gateway, base):
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/slurm",
            {
                "operation": "partitions",
                "observed_at": "2026-12-17T12:00:00Z",
                "stale": False,
                "policy_revision": "sha256:rev",
                "rows": [
                    {
                        "partition": "gpu-long",
                        "queues": ["long"],
                        "partition_state": "up",
                        "total_nodes": 2,
                        "idle_nodes": 1,
                        "mixed_nodes": 0,
                        "allocated_nodes": 1,
                        "unavailable_nodes": 0,
                        "unknown_nodes": 0,
                        "total_cpus": 128,
                        "total_gpus": 8,
                        "total_memory_mib": 128000,
                        "time_limit_minutes": 60,
                        "time_limit_unlimited": False,
                    }
                ],
                "next_cursor": None,
                "unavailable": False,
                "zero_capacity": False,
            },
        )
        args = slurm_cli.build_shim_parser().parse_args(
            ["--target", "rosi", "sinfo", "--queue", "long"]
        )
        assert await slurm_cli._execute_view(args, base=base, token="tok") == 0
        out = capsys.readouterr().out
        assert "gpu-long" in out
        assert "PARTITION" in out
        assert "unavailable: false" in out
        assert gateway.requests[-1]["body"] == {
            "operation": "partitions",
            "queue": "long",
        }
        # The bearer token travels only in the gateway Authorization header.
        assert gateway.requests[-1]["headers"]["Authorization"] == "Bearer tok"
        assert "tok" not in json.dumps(gateway.requests[-1]["body"])

        # squeue -> jobs, with malicious control characters sanitized locally.
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/slurm",
            {
                "operation": "jobs",
                "observed_at": "2026-12-17T12:00:00Z",
                "stale": False,
                "policy_revision": "sha256:rev",
                "rows": [
                    {
                        "managed_job_id": "job-1",
                        "scheduler_id": "500",
                        "state": "PENDING",
                        "partition": "gpu",
                        "queue": "long",
                        "job_name": "\x1b[31mjob\x07",
                        "nodes": 1,
                        "cpus": 24,
                        "time": "00:10:00",
                        "nodelist": None,
                        "reason": "Resources",
                        "estimated_start": None,
                    }
                ],
                "next_cursor": None,
                "unavailable": False,
                "zero_capacity": False,
            },
        )
        args = slurm_cli.build_shim_parser().parse_args(
            ["squeue", "--target", "rosi", "--queue", "long"]
        )
        assert await slurm_cli._execute_view(args, base=base, token="tok") == 0
        out = capsys.readouterr().out
        assert "job-1" in out
        assert "PENDING" in out
        assert "\x1b" not in out and "\x07" not in out
        assert gateway.requests[-1]["body"] == {
            "operation": "jobs",
            "queue": "long",
        }

        # sacct -> accounting for an owned managed id.
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/slurm",
            {
                "operation": "accounting",
                "observed_at": "2026-12-17T12:00:00Z",
                "stale": False,
                "policy_revision": "sha256:rev",
                "rows": [
                    {
                        "managed_job_id": "job-1",
                        "scheduler_id": "500",
                        "state": "COMPLETED",
                        "partition": "gpu",
                        "account": "proj",
                        "elapsed": "00:00:05",
                        "exit_code": "0:0",
                        "start": "2026-12-17T12:00:00Z",
                        "end": "2026-12-17T12:00:05Z",
                    }
                ],
                "next_cursor": None,
                "unavailable": False,
                "zero_capacity": False,
            },
        )
        args = slurm_cli.build_shim_parser().parse_args(
            ["--target", "rosi", "sacct", "--job-id", "job-1"]
        )
        assert await slurm_cli._execute_view(args, base=base, token="tok") == 0
        out = capsys.readouterr().out
        assert "COMPLETED" in out
        assert "proj" in out
        assert gateway.requests[-1]["body"] == {
            "operation": "accounting",
            "job_id": "job-1",
        }

        # --json emits the sanitized page as JSON.
        args = slurm_cli.build_shim_parser().parse_args(
            ["--target", "rosi", "--json", "sacct", "--job-id", "job-1"]
        )
        assert await slurm_cli._execute_view(args, base=base, token="tok") == 0
        page = json.loads(capsys.readouterr().out)
        assert page["operation"] == "accounting"
        assert page["rows"][0]["managed_job_id"] == "job-1"


async def test_shim_malformed_json_http_200_maps_to_invalid_response(capsys):
    async with running_gateway() as (gateway, base):
        gateway.set_raw_response(
            "POST", "/v1/targets/rosi/slurm", '{"operation": "partitions"'
        )
        args = slurm_cli.build_shim_parser().parse_args(
            ["--target", "rosi", "sinfo"]
        )
        assert await slurm_cli._execute_view(args, base=base, token="tok") == 1
        err = json.loads(capsys.readouterr().err)
        assert err["code"] == "invalid_response"
        assert err["code"] != "gateway_unavailable"
        assert "gateway_unavailable" not in json.dumps(err)


def test_shim_rejects_sbatch_srun_salloc_and_unknown_flags_no_fallback_shell(
    tmp_path, monkeypatch, capsys
):
    # Native-looking executables on PATH must never be executed.
    marker = tmp_path / "native-called"
    for name in ("sbatch", "srun", "salloc", "scancel", "scontrol"):
        script = tmp_path / name
        script.write_text(
            f"#!/bin/sh\necho {name} > {marker}\nexit 0\n", encoding="utf-8"
        )
        script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ.get('PATH', '')}")
    monkeypatch.setenv("COMPUTEMCP_GATEWAY", "http://127.0.0.1:1")
    monkeypatch.setenv("COMPUTEMCP_TOKEN", "tok")

    async def explode(*a, **k):
        raise AssertionError("gateway must not be called for rejected commands")

    monkeypatch.setattr(slurm_cli, "_post_gateway", explode)

    for command, alternatives in (
        ("sbatch", ("target-sbatch", "computeMCP")),
        ("srun", ("computeMCP_job_start", "managed")),
        ("salloc", ("managed private job", "sessions")),
    ):
        rc = slurm_cli.main(["--target", "rosi", command, "job.sh"])
        assert rc == 2
        err = capsys.readouterr().err.lower()
        assert "not available" in err or "not supported" in err
        for word in alternatives:
            assert word.lower() in err
    for command in ("scancel", "scontrol", "sacctmgr"):
        assert slurm_cli.main(["--target", "rosi", command]) == 2
        assert "no native" in capsys.readouterr().err.lower()

    # Unknown flags/format strings are parser errors, never passed on/fallback.
    assert slurm_cli.main(["--target", "rosi", "sinfo", "--format", "%N"]) == 2
    capsys.readouterr()
    assert slurm_cli.main(["--target", "rosi", "sinfo", "-o", "%N"]) == 2
    capsys.readouterr()
    assert slurm_cli.main(["--target", "rosi", "sbatch-test", "x"]) == 2
    capsys.readouterr()
    assert slurm_cli.main(["sinfo"]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "invalid_request"
    assert slurm_cli.main(["--target", "rosi", "sacct"]) == 2
    capsys.readouterr()
    assert not marker.exists()

    source = Path(slurm_cli.__file__).read_text(encoding="utf-8")
    assert "subprocess" not in source
    assert "os.system" not in source
    assert "shutil.which" not in source
    assert "shell=True" not in source


# ---------------------------------------------------------------------------
# T04: wheel packaging, entry points and packaged helpers/manifest
# ---------------------------------------------------------------------------


def test_scancel_rejection_names_mcp_job_stop_tool(capsys):
    from compute_mcp import slurm_cli

    assert slurm_cli.main(["--target", "rosi", "scancel", "123"]) == 2
    err = capsys.readouterr().err
    assert "computeMCP_job_stop" in err
    assert "computeMCP-gatewayctl" not in err
    assert "no native scancel" in err.lower()


def test_shim_symlink_argv0_infers_view_and_rejects_native_names(
    tmp_path, monkeypatch, capsys
):
    seen = []

    async def capture(args, **kwargs):
        seen.append(args)
        return 0

    async def explode_gateway(*args, **kwargs):
        raise AssertionError("shim must not call the gateway in this test")

    monkeypatch.setattr(slurm_cli, "_execute_view", capture)
    monkeypatch.setattr(slurm_cli, "_post_gateway", explode_gateway)
    monkeypatch.setenv("COMPUTEMCP_GATEWAY", "http://127.0.0.1:1")
    monkeypatch.setenv("COMPUTEMCP_TOKEN", "tok")

    cases = (
        ("sinfo", ["--target", "rosi", "--queue", "short"], "sinfo", {}),
        ("squeue", ["--target", "rosi", "--json"], "squeue", {}),
        (
            "sacct",
            ["--target", "rosi", "--job-id", "job-example"],
            "sacct",
            {"job_id": "job-example"},
        ),
    )
    for name, argv, expected_view, expected_attrs in cases:
        seen.clear()
        monkeypatch.setattr(
            sys, "argv", [str(tmp_path / name), *argv]
        )
        assert slurm_cli.main() == 0, name
        assert len(seen) == 1
        assert seen[0].view == expected_view
        assert seen[0].target == "rosi"
        for attr, value in expected_attrs.items():
            assert getattr(seen[0], attr) == value

    # Symlink invocation still requires --target and never contacts the gateway.
    seen.clear()
    monkeypatch.setattr(sys, "argv", [str(tmp_path / "sinfo")])
    assert slurm_cli.main() == 2
    assert json.loads(capsys.readouterr().err)["code"] == "invalid_request"
    assert seen == []

    # Native Slurm command names as argv[0] are rejected with managed
    # alternatives before parsing or any gateway call.
    for name, alternative in (
        ("sbatch", "target-sbatch"),
        ("srun", "managed"),
        ("salloc", "managed private job"),
        ("scancel", "no native"),
        ("scontrol", "no native"),
        ("sacctmgr", "no native"),
    ):
        seen.clear()
        monkeypatch.setattr(
            sys, "argv", [str(tmp_path / name), "--target", "rosi"]
        )
        assert slurm_cli.main() == 2, name
        err = capsys.readouterr().err.lower()
        assert alternative in err
        assert seen == []

    # Explicit argv is unaffected by sys.argv[0] inference.
    seen.clear()
    monkeypatch.setattr(sys, "argv", [str(tmp_path / "sinfo")])
    assert slurm_cli.main(["--target", "rosi", "squeue"]) == 0
    assert seen[0].view == "squeue"


def test_t04_wheel_entry_points_manifest_package_data_and_help(tmp_path):
    pytest.importorskip("setuptools")
    pytest.importorskip("wheel")
    repo = Path(__file__).resolve().parent.parent
    root = tmp_path / "wheel-src"
    root.mkdir()
    shutil.copy2(repo / "pyproject.toml", root / "pyproject.toml")
    shutil.copytree(
        repo / "src",
        root / "src",
        ignore=shutil.ignore_patterns(
            "__pycache__", "*.pyc", "*.pyo", "*.egg-info", "build"
        ),
    )
    wheel_dir = root / "dist"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            str(root),
            "--no-deps",
            "--no-build-isolation",
            "--wheel-dir",
            str(wheel_dir),
        ],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert result.returncode == 0, result.stderr[-1000:]
    wheels = sorted(wheel_dir.glob("*.whl"))
    assert len(wheels) == 1
    with zipfile.ZipFile(wheels[0]) as archive:
        names = set(archive.namelist())
        entry_points_name = next(
            name for name in names if name.endswith(".dist-info/entry_points.txt")
        )
        entry_points = archive.read(entry_points_name).decode("utf-8")
        manifest = json.loads(
            archive.read(
                "compute_mcp/bundles/computemcp-slurm/bundle-manifest.json"
            )
        )
    base = "compute_mcp/bundles/computemcp-slurm/"
    for helper in (
        "computemcp-provision.sh",
        "computemcp-container.sh",
        "computemcp-job.sh",
        "computemcp-relay.py",
        "computemcp-mux.py",
        "computemcp-slurm-ops.py",
        "bundle-manifest.json",
        "README.md",
    ):
        assert base + helper in names, (helper, sorted(names))
    assert "compute_mcp/slurm_cli.py" in names
    for entry in (
        "computeMCP-gateway = compute_mcp.gateway:main",
        "computeMCP-mcp = compute_mcp.mcp_server:main",
        "computeMCP-gatewayctl = compute_mcp.control:main",
        "computeMCP-handshake = compute_mcp.handshake:main",
        "computeMCP-slurm = compute_mcp.slurm_cli:main",
        "computeMCP-vault-signer = compute_mcp.vault_signer:main",
    ):
        assert entry in entry_points, entry
    assert manifest["helper"] == "computemcp-slurm-ops.py"
    assert manifest["helper_protocol"] == 1
    assert "INSPECT" in manifest["operations"]
    assert "TEST_ONLY" in manifest["operations"]

    # Installed help surface is derivable from the packaged parser.
    help_text = slurm_cli.build_shim_parser().format_help()
    for needle in ("--target", "sinfo", "squeue", "sacct"):
        assert needle in help_text


def test_t04_console_scripts_help_non_empty():
    repo = Path(__file__).resolve().parent.parent
    scripts = {
        "computeMCP-gateway": "compute_mcp.gateway",
        "computeMCP-mcp": "compute_mcp.mcp_server",
        "computeMCP-gatewayctl": "compute_mcp.control",
        "computeMCP-handshake": "compute_mcp.handshake",
        "computeMCP-slurm": "compute_mcp.slurm_cli",
        "computeMCP-vault-signer": "compute_mcp.vault_signer",
    }
    bin_dir = Path(sys.executable).parent
    env = dict(os.environ)
    env.pop("COMPUTEMCP_GATEWAY", None)
    env.pop("COMPUTEMCP_TOKEN", None)
    for script, module in scripts.items():
        installed = bin_dir / script
        argv = (
            [str(installed), "--help"]
            if installed.is_file()
            else [sys.executable, "-m", module, "--help"]
        )
        result = subprocess.run(
            argv,
            cwd=str(repo),
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, (script, result.stdout, result.stderr)
        assert result.stdout.strip(), (script, "empty help output")
        assert "usage:" in result.stdout.lower(), (script, result.stdout)

    # The MCP stdio bridge help is non-empty and names its tools.
    mcp_help = subprocess.run(
        [sys.executable, "-m", "compute_mcp.mcp_server", "--help"],
        cwd=str(repo),
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert mcp_help.returncode == 0, mcp_help.stderr
    for needle in (
        "computeMCP-mcp",
        "stdio",
        "computeMCP_targets",
        "computeMCP_slurm",
    ):
        assert needle in mcp_help.stdout


def test_t04_mcp_help_entry_point_unknown_args_fail_clearly():
    bin_dir = Path(sys.executable).parent
    installed = bin_dir / "computeMCP-mcp"
    argv = (
        [str(installed), "--bogus"]
        if installed.is_file()
        else [sys.executable, "-m", "compute_mcp.mcp_server", "--bogus"]
    )
    result = subprocess.run(
        argv,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 2, (result.stdout, result.stderr)
    assert "unrecognized arguments: --bogus" in result.stderr


# ---------------------------------------------------------------------------
# P03: two principals / foreign vs unknown remain indistinguishable
# ---------------------------------------------------------------------------


async def test_p03_foreign_and_unknown_responses_identical_no_leakage_across_cli_mcp_shim(
    monkeypatch, capsys
):
    not_found = {
        "code": "not_found",
        "message": "the requested object is not available",
    }
    async with running_gateway() as (gateway, base):
        gateway.set_error("POST", "/v1/targets/rosi/slurm", 404, not_found)
        gateway.set_error("POST", "/v1/targets/rosi/drafts", 404, not_found)
        gateway.set_default_error(404, not_found)

        # CLI job-diagnose: foreign and unknown produce the identical payload.
        cli_errors = []
        for job_id in ("job-" + "a" * 32, "job-" + "b" * 32):
            with pytest.raises(SystemExit) as excinfo:
                await _run_cli(monkeypatch, base, ["job-diagnose", job_id])
            assert excinfo.value.code == 1
            cli_errors.append(json.loads(capsys.readouterr().err))
        assert cli_errors[0] == cli_errors[1] == not_found

        # MCP job-diagnose: identical tool error text for both ids.
        mcp_errors = []
        for job_id in ("job-" + "a" * 32, "job-" + "b" * 32):
            exc = await _call_mcp_error(
                base, "computeMCP_job_diagnose", {"job_id": job_id}
            )
            mcp_errors.append(str(exc))
        assert mcp_errors[0] == mcp_errors[1]
        assert "not_found" in mcp_errors[0]
        assert "tok-secret-xyz" not in mcp_errors[0]

        # CLI target-draft: hidden/absent partition errors are identical.
        cli_draft_errors = []
        for partition in ("gpu-hidden", "gpu-absent"):
            with pytest.raises(SystemExit) as excinfo:
                await _run_cli(
                    monkeypatch,
                    base,
                    [
                        "target-draft", "rosi", "--partition", partition,
                        "--name", "rosi-long",
                    ],
                )
            assert excinfo.value.code == 1
            cli_draft_errors.append(json.loads(capsys.readouterr().err))
        assert cli_draft_errors[0] == cli_draft_errors[1] == not_found

        # Shim sacct: identical structured error for both readable IDs.
        shim_outputs = []
        for job_id in ("job-" + "a" * 32, "job-" + "b" * 32):
            args = slurm_cli.build_shim_parser().parse_args(
                ["--target", "rosi", "sacct", "--job-id", job_id]
            )
            rc = await slurm_cli._execute_view(args, base=base, token="tok-secret-xyz")
            assert rc == 1
            shim_outputs.append(capsys.readouterr().err)
        assert shim_outputs[0] == shim_outputs[1]
        assert json.loads(shim_outputs[0]) == not_found
        assert "tok-secret-xyz" not in shim_outputs[0]

        # No request body or recorded header defaults leaks the token to output.
        for record in gateway.requests:
            assert record["headers"].get("Authorization") == "Bearer tok-secret-xyz"
            assert "tok-secret-xyz" not in json.dumps(record["body"])

        # Closed schemas never expose a principal/owner selector to agents.
        tools = {
            tool.name: tool for tool in await build_server(None).list_tools()
        }
        for name in (
            "computeMCP_slurm",
            "computeMCP_job_preview",
            "computeMCP_target_draft",
            "computeMCP_job_test",
            "computeMCP_job_diagnose",
        ):
            properties = tools[name].input_schema["properties"]
            assert "principal" not in properties, name
            assert "owner" not in properties, name


# ---------------------------------------------------------------------------
# P04: unknown/mixed/raw arguments denied before any scheduler/launcher call
# ---------------------------------------------------------------------------


async def test_p04_raw_mixed_and_unknown_inputs_rejected_by_cli_mcp_shim_zero_launcher_calls(
    tmp_path, monkeypatch, capsys
):
    gateway_calls = []

    def explode_gateway(*a, **k):
        gateway_calls.append((a, k))
        raise AssertionError("gateway must not be called")

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: _config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://127.0.0.1:1")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")

    control_calls = []

    class NeverControl:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            control_calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "Control", NeverControl)

    # CLI: mixed/raw/nested/unknown inputs are rejected locally with exit 2.
    for argv in (
        [
            "target-sbatch-test", "rosi",
            "--draft-id", "draft-" + "a" * 24, "--revision", "1",
            "--queue", "short",
        ],
        [
            "target-sbatch-test", "rosi", "--queue", "short",
            "--set", "wrap=true",
        ],
        [
            "target-sbatch", "rosi", "--set", "sbatch_script=evil.sh",
        ],
        [
            "target-draft", "rosi", "--partition", "gpu-long", "--name", "n",
            "--set", "partition=gpu",
        ],
        [
            "target-draft", "rosi", "--partition", "gpu-long", "--name", "n",
            "--account", "proj", "--use-site-account", "--qos", "normal",
        ],
        ["slurm-inspect", "rosi", "partitions", "--partition", "gpu"],
        ["slurm-inspect", "rosi", "accounting"],
    ):
        args = control_mod.build_parser().parse_args(["--config", "x.toml"] + argv)
        with pytest.raises(SystemExit) as excinfo:
            await control_mod._run(args)
        assert excinfo.value.code == 2
        payload = json.loads(capsys.readouterr().err)
        assert payload["code"] == "invalid_request"
    for unknown_argv in (
        ["target-sbatch", "rosi", "--raw", "--set", "x=1"],
        ["slurm-inspect", "rosi", "bogus-operation"],
    ):
        with pytest.raises(SystemExit) as excinfo:
            control_mod.build_parser().parse_args(["--config", "x.toml"] + unknown_argv)
        assert excinfo.value.code == 2

    # MCP: schema and local validators reject before any client request.
    class CountingClient:
        def __init__(self) -> None:
            self.calls = 0

        async def request(self, *a, **k):
            self.calls += 1
            return {}

    counting = CountingClient()
    server = build_server(counting)
    for name, arguments in (
        ("computeMCP_slurm", {"target": "rosi", "operation": "partitions", "raw": True}),
        ("computeMCP_slurm", {"target": "rosi", "operation": "partitions", "partition": "gpu"}),
        ("computeMCP_slurm", {"target": "rosi", "operation": "accounting", "queue": "q"}),
        ("computeMCP_job_test", {"target": "rosi", "queue": "short", "overrides": {"wrap": "true"}}),
        (
            "computeMCP_job_test",
            {"target": "rosi", "draft_id": "draft-" + "a" * 24, "revision": 1, "queue": "short"},
        ),
        ("computeMCP_target_draft", {"source_target": "rosi", "partition": "gpu", "name": "n", "overrides": {"nested": {"x": 1}}}),
        ("computeMCP_job_preview", {"target": "rosi", "overrides": {"qos": "normal"}}),
        ("computeMCP_job_start", {"target": "rosi", "queue": "short", "overrides": {"container": "evil"}}),
        ("computeMCP_job_diagnose", {"job_id": "J", "extra": 1}),
    ):
        with pytest.raises(Exception):
            await server.call_tool(name, arguments)
    assert counting.calls == 0

    # Shim: unknown flags, unsupported views and native commands never launch
    # a fallback binary, a shell or a gateway request.
    marker = tmp_path / "native-called"
    for name in ("sbatch", "srun", "salloc", "sinfo", "squeue", "sacct"):
        script = tmp_path / name
        script.write_text(
            f"#!/bin/sh\necho called > {marker}\nexit 0\n", encoding="utf-8"
        )
        script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ.get('PATH', '')}")
    monkeypatch.setenv("COMPUTEMCP_GATEWAY", "http://127.0.0.1:1")
    monkeypatch.setenv("COMPUTEMCP_TOKEN", "tok")

    async def explode_shim(*a, **k):
        gateway_calls.append((a, k))
        raise AssertionError("shim gateway must not be called")

    monkeypatch.setattr(slurm_cli, "_post_gateway", explode_shim)
    for argv in (
        ["--target", "rosi", "sbatch", "job.sh"],
        ["--target", "rosi", "srun", "true"],
        ["--target", "rosi", "salloc", "-n", "1"],
        ["--target", "rosi", "sinfo", "--raw"],
        ["--target", "rosi", "sinfo", "--format", "%N"],
        ["--target", "rosi", "unknown-view"],
    ):
        rc = slurm_cli.main(argv)
        assert rc == 2, argv
    assert not marker.exists()
    assert gateway_calls == []
    assert control_calls == []


# ---------------------------------------------------------------------------
# D04: configured queue and draft tests use only the TEST_ONLY route
# ---------------------------------------------------------------------------


async def test_d04_configured_and_draft_tests_only_dedicated_route_no_job_manager(
    monkeypatch, capsys
):
    import compute_mcp.jobs as jobs_mod

    def forbidden(*a, **k):
        raise AssertionError("scheduler test path must never reach JobManager/JobStore")

    monkeypatch.setattr(jobs_mod.JobManager, "submit", forbidden)
    monkeypatch.setattr(jobs_mod.JobManager, "submit_managed", forbidden)
    monkeypatch.setattr(jobs_mod.JobStore, "reserve_intent", forbidden)
    monkeypatch.setattr(jobs_mod.JobStore, "authorize_dispatch", forbidden)

    passed = {
        "status": "passed",
        "policy_valid": True,
        "submitted": False,
        "resources_allocated": False,
        "authorization_guaranteed": False,
        "tested_at": "2026-12-17T12:00:00Z",
        "estimated_start": None,
        "plan_digest": "sha256:example",
        "diagnostics": [],
    }
    async with running_gateway() as (gateway, base):
        gateway.set_response("POST", "/v1/targets/rosi/sbatch-test", passed)
        draft_ref = "draft-" + "c" * 24

        # gatewayctl configured queue and draft tests.
        rc = await _run_cli(
            monkeypatch,
            base,
            ["target-sbatch-test", "rosi", "--queue", "short", "--walltime", "00:10:00"],
        )
        assert rc == 0
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/sbatch-test"
        assert gateway.requests[-1]["body"] == {
            "queue": "short",
            "walltime": "00:10:00",
        }
        rc = await _run_cli(
            monkeypatch,
            base,
            ["target-sbatch-test", "rosi", "--draft-id", draft_ref, "--revision", "1"],
        )
        assert rc == 0
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/sbatch-test"
        assert gateway.requests[-1]["body"] == {
            "draft_id": draft_ref,
            "revision": 1,
        }

        # MCP configured queue and draft tests.
        result = await _call_mcp(
            base,
            "computeMCP_job_test",
            {"target": "rosi", "queue": "short", "walltime": "00:10:00"},
        )
        assert result == passed
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/sbatch-test"
        result = await _call_mcp(
            base,
            "computeMCP_job_test",
            {"target": "rosi", "draft_id": draft_ref, "revision": 1},
        )
        assert result == passed
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/sbatch-test"

        # Every request in this test stayed on the dedicated test-only route;
        # no /sbatch, /shared or /drafts request and no job id was returned.
        assert {record["path"] for record in gateway.requests} == {
            "/v1/targets/rosi/sbatch-test"
        }
        assert all(record["method"] == "POST" for record in gateway.requests)
        assert result["submitted"] is False
        assert "job_id" not in result

        # Mixed payload rejected before any HTTP request, on both surfaces.
        before = len(gateway.requests)
        with pytest.raises(SystemExit) as cli_mixed:
            await _run_cli(
                monkeypatch,
                base,
                [
                    "target-sbatch-test", "rosi",
                    "--draft-id", draft_ref, "--revision", "1",
                    "--queue", "short",
                ],
            )
        assert cli_mixed.value.code == 2
        assert json.loads(capsys.readouterr().err)["code"] == "invalid_request"
        with pytest.raises(Exception) as mcp_mixed:
            await server_call(base, {
                "target": "rosi",
                "draft_id": draft_ref,
                "revision": 1,
                "queue": "short",
            })
        assert "mixed" in str(mcp_mixed.value)
        assert len(gateway.requests) == before


async def server_call(base: str, arguments: dict):
    token = "tok-secret-xyz"
    client = GatewayClient(base, token)
    server = build_server(client)
    try:
        return await server.call_tool("computeMCP_job_test", arguments)
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# Operator draft export (local, operator-only) success path
# ---------------------------------------------------------------------------


def test_draft_export_writes_operator_artifacts_and_refuses_overwrite(
    tmp_path, monkeypatch, capsys
):
    import compute_mcp.slurm_draft as draft_mod

    config = tmp_path / "config.toml"
    config.write_text(
        'config-version = 2\nclients = { admin = { token = "x", admin = true, access = { rosi = { max-jobs = 1 } } } }\n'
        '[targets.rosi]\ntransport = "direct"\nremote_host = "127.0.0.1"\n'
        'remote_port = 2222\nuser = "agent"\nnative_access = true\n',
        encoding="utf-8",
    )
    config.chmod(0o600)
    artifacts = draft_mod.DraftArtifacts(
        toml_fragment="[targets.rosi-long]\n",
        acl_patch="[clients.alpaka]\n",
        report="report body",
        digest="sha256:frag",
        installer="#!/bin/sh\necho preview\n",
        installer_filename="configure-rosi-long.sh",
        toml_filename="rosi-long.toml",
    )
    revision = draft_mod.DraftRevision(
        draft_id="draft-" + "d" * 24,
        revision=2,
        expires_at=1_900_000_000.0,
        source_target="rosi",
        partition="gpu-long",
        name="rosi-long",
        observed_at="2026-12-17T12:00:00Z",
        source_revision="src",
        policy_revision="sha256:rev",
        digest="sha256:draft",
        artifacts=artifacts,
        status="complete",
    )

    class FakeService:
        def __init__(self, *, state_root=None, **kwargs) -> None:
            self.state_root = state_root

        def get(self, principal, draft_id, revision=None, *, snapshot=None):
            assert principal == "admin"
            assert draft_id == "draft-" + "d" * 24
            assert revision == 2
            assert snapshot is not None
            return revision_obj

        def render_installer_artifacts(
            self, rev, *, redact=True, principal=None, snapshot=None
        ):
            assert rev is revision_obj
            assert redact is False
            assert principal == "admin"
            return rev.artifacts

    monkeypatch.setattr(draft_mod, "SlurmDraftService", FakeService)
    revision_obj = revision

    out_dir = tmp_path / "export"
    rc = control_mod.main([
        "--config", str(config), "draft-export", revision.draft_id,
        "--revision", "2", "--output-dir", str(out_dir),
    ])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["draft_id"] == revision.draft_id
    assert payload["artifacts"]["toml_fragment"] == "[targets.rosi-long]\n"
    written = sorted(Path(path).name for path in payload["written_files"])
    assert written == [
        "acl-patch.toml",
        "configure-rosi-long.sh",
        "report.txt",
        "rosi-long.toml",
    ]
    assert (out_dir / "rosi-long.toml").read_text() == "[targets.rosi-long]\n"
    mode = stat.S_IMODE((out_dir / "rosi-long.toml").stat().st_mode)
    assert mode == 0o600
    installer_mode = stat.S_IMODE(
        (out_dir / "configure-rosi-long.sh").stat().st_mode
    )
    assert installer_mode == 0o700

    # Existing artifact files are never overwritten.
    rc = control_mod.main([
        "--config", str(config), "draft-export", revision.draft_id,
        "--revision", "2", "--output-dir", str(out_dir),
    ])
    assert rc == 1
    err = json.loads(capsys.readouterr().err)
    assert err["error"]["code"] == "conflict"


def test_legacy_builder_payloads_unchanged_when_v2_arguments_omitted():
    """C01 regression: v2 selectors are strictly additive."""
    from compute_mcp.slurm_cli import (
        build_draft_body,
        build_inspection_body,
        build_plan_body,
        build_sbatch_test_body,
    )

    assert build_plan_body() is None
    assert build_plan_body(
        overrides={"gpus-per-node": 2}, queue="long", walltime="01:00:00"
    ) == {
        "set": {"gpus-per-node": 2},
        "queue": "long",
        "walltime": "01:00:00",
    }
    assert build_inspection_body("partitions", queue="long") == {
        "operation": "partitions",
        "queue": "long",
    }
    assert build_draft_body(
        "gpu-long", "rosi-long", overrides={"nodes": 2}
    ) == {
        "partition": "gpu-long",
        "name": "rosi-long",
        "overrides": {"nodes": 2},
    }
    assert build_sbatch_test_body(queue="short") == {"queue": "short"}


def test_zero_gpu_override_accepts_cpu_only_and_rejects_bad_counts():
    from compute_mcp.slurm_cli import (
        InterfaceError,
        build_draft_body,
        build_plan_body,
        build_sbatch_test_body,
    )
    from compute_mcp.slurm_policy import PolicyError

    assert build_sbatch_test_body(
        queue="short", overrides={"gpus-per-node": 0}
    ) == {"queue": "short", "overrides": {"gpus-per-node": 0}}
    assert build_plan_body(overrides={"gpus-per-node": 0}) == {
        "set": {"gpus-per-node": 0}
    }
    assert build_draft_body(
        "cpu", "rosi-cpu", overrides={"gpus-per-node": 0}
    ) == {
        "partition": "cpu",
        "name": "rosi-cpu",
        "overrides": {"gpus-per-node": 0},
    }
    for bad in (
        {"gpus-per-node": -1},
        {"gpus-per-node": True},
        {"nodes": 0},
        {"cpus-per-node": 0},
    ):
        with pytest.raises((InterfaceError, PolicyError)) as excinfo:
            build_sbatch_test_body(queue="short", overrides=bad)
        assert excinfo.value.code == "invalid_request"


def test_render_inspection_page_diagnose_includes_stale_column():
    from compute_mcp.slurm_cli import render_inspection_page

    page = {
        "observed_at": "2026-12-17T12:00:00Z",
        "stale": False,
        "unavailable": False,
        "zero_capacity": False,
        "rows": [
            {
                "job_id": "J1",
                "state": "PENDING",
                "reason": "Resources",
                "estimated_start": None,
                "observed_at": "2026-12-17T12:00:00Z",
                "unavailable": False,
                "suggestion": "wait",
                "stale": True,
            },
            {
                "job_id": "J2",
                "state": "RUNNING",
            },
        ],
    }
    lines = render_inspection_page("diagnose", page).splitlines()
    header = lines[0].split()
    assert header == [
        "JOB_ID",
        "STATE",
        "REASON",
        "ESTIMATED_START",
        "OBSERVED_AT",
        "UNAVAILABLE",
        "STALE",
        "SUGGESTION",
    ]
    # A row carrying the mapping's stale flag renders it; a legacy/partial row
    # without the key falls back to the empty placeholder instead of failing.
    assert lines[1].split() == [
        "J1", "PENDING", "Resources", "-", "2026-12-17T12:00:00Z",
        "false", "true", "wait",
    ]
    assert lines[2].split() == [
        "J2", "RUNNING", "-", "-", "-", "-", "-", "-",
    ]


def test_render_diagnosis_includes_code_only_when_present():
    from compute_mcp.slurm_cli import render_diagnosis

    body = {
        "job_id": "J1",
        "state": "PENDING",
        "reason": "Resources",
        "estimated_start": None,
        "observed_at": "2026-12-17T12:00:00Z",
        "unavailable": True,
        "stale": False,
        "suggestion": "wait",
    }
    assert "code:" not in render_diagnosis(body)
    with_code = render_diagnosis({**body, "code": "route_not_connected"})
    assert "code: route_not_connected" in with_code.splitlines()


def test_render_inspection_page_reports_incomplete_and_cursor_markers():
    from compute_mcp.slurm_cli import render_inspection_page

    page = {
        "operation": "partitions",
        "observed_at": "2026-12-17T12:00:00Z",
        "stale": False,
        "unavailable": False,
        "zero_capacity": False,
        "rows": [],
        "next_cursor": None,
        "incomplete": True,
        "code": "cursor_max_offset_exceeded",
    }
    text = render_inspection_page("partitions", page)
    assert "incomplete: true" in text
    assert "code: cursor_max_offset_exceeded" in text
    assert "next_cursor: null" in text
    complete = dict(page)
    complete.pop("incomplete")
    complete.pop("code")
    complete_text = render_inspection_page("partitions", complete)
    assert "incomplete: false" in complete_text
    assert "code:" not in complete_text
    assert "next_cursor:" not in complete_text


async def test_shim_text_inspection_marks_truncated_but_incomplete_page(capsys):
    async with running_gateway() as (gateway, base):
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/slurm",
            {
                "operation": "partitions",
                "observed_at": "2026-12-17T12:00:00Z",
                "stale": False,
                "policy_revision": "sha256:rev",
                "rows": [],
                "next_cursor": None,
                "unavailable": False,
                "zero_capacity": False,
                "incomplete": True,
                "code": "cursor_max_offset_exceeded",
            },
        )
        args = slurm_cli.build_shim_parser().parse_args(
            ["--target", "rosi", "sinfo"]
        )
        assert await slurm_cli._execute_view(args, base=base, token="tok") == 0
        out = capsys.readouterr().out
        assert "incomplete: true" in out
        assert "code: cursor_max_offset_exceeded" in out
        assert "next_cursor: null" in out
        args = slurm_cli.build_shim_parser().parse_args(
            ["--target", "rosi", "--json", "sinfo"]
        )
        assert await slurm_cli._execute_view(args, base=base, token="tok") == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["incomplete"] is True
        assert payload["code"] == "cursor_max_offset_exceeded"
        assert payload["next_cursor"] is None
