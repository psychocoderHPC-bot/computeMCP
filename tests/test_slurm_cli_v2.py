# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Config v2 interfaces: CLI/MCP/shim selectors, migration and approvals.

Acceptance mapping: QE12 (legacy compatibility, canonical preset rejection,
unsupported gateway fail-closed), QE14 (CLI/HTTP/MCP parity and documented
help), migration CLI report-only/output/json/exit-status/no-overwrite coverage,
config v2 access approval flags/JSON, environment/override validation and shim
environment filtering.  Everything runs against in-process fake gateways or a
real gateway with a fake Slurm transport; no live cluster or network host is
contacted.
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import json
import os
import stat
from pathlib import Path

import aiohttp
from aiohttp import web
import pytest

from compute_mcp import control as control_mod
from compute_mcp import slurm_cli
from compute_mcp.config import parse_config
from compute_mcp.mcp_server import GatewayClient, build_server
from compute_mcp.slurm_policy import PolicyError

TOKEN = "tok-secret-xyz"


# ---------------------------------------------------------------------------
# Small self-contained helpers
# ---------------------------------------------------------------------------


class FakeGateway:
    def __init__(self) -> None:
        self.requests: list[dict] = []
        self.responses: dict[tuple[str, str], dict] = {}
        self.errors: dict[tuple[str, str], tuple[int, dict]] = {}
        self.default_response: dict = {"ok": True}

    def set_response(self, method: str, path: str, body: dict) -> None:
        self.responses[(method, path)] = body

    def set_error(self, method: str, path: str, status: int, body: dict) -> None:
        self.errors[(method, path)] = (status, body)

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
        if key in self.errors:
            status, payload = self.errors[key]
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


@contextlib.asynccontextmanager
async def real_gateway(tmp_path):
    from test_gateway_v2 import open_gateway

    env = await open_gateway(tmp_path)
    app = env.gw.create_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield env, f"http://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


def legacy_config():
    return parse_config(
        {
            "server": {"listen": "127.0.0.1", "port": 2222},
            "clients": {
                "admin": {"token": "x", "targets": ["*"], "admin": True}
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


def canonical_v2_config():
    from test_slurm_draft_v2 import base_v2_raw

    return parse_config(copy.deepcopy(base_v2_raw()))


async def _run_cli(
    monkeypatch,
    base: str,
    argv: list[str],
    *,
    cfg=None,
    token: str = TOKEN,
) -> int:
    config = cfg if cfg is not None else legacy_config()
    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: config)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: base)
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: token)
    args = control_mod.build_parser().parse_args(["--config", "x.toml"] + argv)
    return await control_mod._run(args)


async def _call_mcp(
    base: str, name: str, arguments: dict, *, token: str = TOKEN
):
    client = GatewayClient(base, token)
    server = build_server(client)
    try:
        result = await server.call_tool(name, arguments)
        return json.loads(result.content[0].text)
    finally:
        await client.close()


async def _call_mcp_error(
    base: str, name: str, arguments: dict, *, token: str = TOKEN
) -> BaseException:
    client = GatewayClient(base, token)
    server = build_server(client)
    try:
        await server.call_tool(name, arguments)
    except Exception as exc:  # noqa: BLE001 - tests inspect the tool error
        return exc
    finally:
        await client.close()
    raise AssertionError("expected tool error")


async def _raw_post(
    base: str, path: str, body: dict, *, token: str
) -> tuple[int, dict]:
    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{base}{path}",
            json=body,
            headers={"Authorization": f"Bearer {token}"},
        ) as response:
            text = await response.text()
            return response.status, (json.loads(text) if text else {})


def _extract_json_object(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        return {"text": text}
    try:
        decoded, _ = json.JSONDecoder().raw_decode(text[start:])
        if isinstance(decoded, dict):
            return decoded
    except ValueError:
        pass
    return {"text": text}


def _subparser_help(command: str) -> str:
    parser = control_mod.build_parser()
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action.choices[command].format_help()
    raise AssertionError("no subparsers")


class RecordingClient:
    def __init__(self, response=None):
        self.response = response if response is not None else {"ok": True}
        self.calls = []

    async def request(self, method, path, *, json=None, params=None, timeout=None):
        self.calls.append((method, path, json, params, timeout))
        return self.response

    async def job_request(self, method, path, *, json=None, params=None, timeout=None):
        return await self.request(method, path, json=json, params=params, timeout=timeout)


async def _run_control(monkeypatch, argv: list[str], response: dict):
    calls = []

    class FakeControl:
        def __init__(self, base, token, timeout):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, method, path, json_body=None, timeout=None):
            calls.append((method, path, json_body))
            return response

        async def job_request(self, method, path, json_body=None, timeout=None):
            return await self.request(
                method, path, json_body=json_body, timeout=timeout
            )

        async def slurm_request(self, method, path, json_body=None, timeout=None):
            return await self.request(
                method, path, json_body=json_body, timeout=timeout
            )

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: legacy_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", FakeControl)
    args = control_mod.build_parser().parse_args(["--config", "x.toml"] + argv)
    rc = await control_mod._run(args)
    return rc, calls


# ---------------------------------------------------------------------------
# QE12: legacy preservation, canonical preset rejection, unsupported gateway
# ---------------------------------------------------------------------------


async def test_qe12_legacy_cli_preset_preserved_and_canonical_preset_rejected_before_http(
    monkeypatch, capsys
):
    async with running_gateway() as (gateway, base):
        job = {"job_id": "job-1", "target": "rosi", "state": "pending"}
        gateway.set_response("POST", "/v1/targets/rosi/sbatch", job)
        # Legacy target: --preset is forwarded with a deprecation notice and
        # never silently replaced by a default submission.
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-sbatch", "rosi", "--queue", "long",
                "--set", "gpus-per-node=2", "--preset", "legacy-a",
            ],
        )
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/sbatch"
        assert gateway.requests[-1]["body"] == {
            "set": {"gpus-per-node": 2},
            "queue": "long",
            "preset": "legacy-a",
        }
        err = capsys.readouterr().err
        assert "deprecated" in err.lower()

        # Legacy target without new selectors keeps the exact old payload.
        await _run_cli(
            monkeypatch, base, ["target-sbatch", "rosi", "--set", "nodes=2"]
        )
        assert gateway.requests[-1]["body"] == {"set": {"nodes": 2}}

        # Canonical v2 target: preset rejected locally before any HTTP call.
        before = len(gateway.requests)
        v2 = canonical_v2_config()
        for argv in (
            [
                "target-sbatch", "rosi", "--queue", "q-v100",
                "--environment", "development", "--preset", "legacy-a",
            ],
            [
                "target-sbatch", "rosi", "--environment", "development",
                "--preset", "legacy-a", "--dry-run",
            ],
            [
                "target-shared", "rosi", "--environment", "development",
                "--preset", "legacy-a", "--dry-run",
            ],
        ):
            with pytest.raises(SystemExit) as excinfo:
                await _run_cli(monkeypatch, base, argv, cfg=v2)
            assert excinfo.value.code == 2
            payload = json.loads(capsys.readouterr().err)
            assert payload["code"] == "invalid_request"
            assert "preset" in payload["message"]
            assert "canonical" in payload["message"]
        assert len(gateway.requests) == before

        # MCP has no preset selector; passing one fails closed locally (schema).
        client = RecordingClient()
        server = build_server(client)
        for tool, args in (
            ("computeMCP_job_start", {"target": "rosi", "preset": "legacy-a"}),
            ("computeMCP_job_preview", {"target": "rosi", "preset": "legacy-a"}),
        ):
            with pytest.raises(Exception) as excinfo:
                await server.call_tool(tool, args)
            assert "preset" in str(excinfo.value)
        assert client.calls == []


async def test_qe12_unsupported_gateway_fails_closed_never_drops_flags_and_submits(
    monkeypatch, capsys
):
    async with running_gateway() as (gateway, base):
        gateway.set_error(
            "POST",
            "/v1/targets/rosi/sbatch",
            409,
            {
                "code": "unsupported",
                "message": "target helper does not support queue-local environments",
            },
        )
        with pytest.raises(SystemExit) as excinfo:
            await _run_cli(
                monkeypatch,
                base,
                [
                    "target-sbatch", "rosi", "--queue", "q-v100",
                    "--environment", "development",
                ],
            )
        assert excinfo.value.code == 1
        err = json.loads(capsys.readouterr().err)
        assert err["code"] == "unsupported"
        assert len(gateway.requests) == 1
        assert gateway.requests[0]["path"] == "/v1/targets/rosi/sbatch"
        assert gateway.requests[0]["body"] == {
            "queue": "q-v100",
            "environment": "development",
        }

        # A failing preview (dry-run) never falls back to /sbatch.
        gateway.requests.clear()
        gateway.set_error(
            "POST",
            "/v1/targets/rosi/preview",
            400,
            {"code": "invalid_request", "message": "environment unsupported"},
        )
        with pytest.raises(SystemExit):
            await _run_cli(
                monkeypatch,
                base,
                [
                    "target-sbatch", "rosi", "--queue", "q-v100",
                    "--environment", "development", "--dry-run",
                ],
            )
        capsys.readouterr()
        assert [r["path"] for r in gateway.requests] == [
            "/v1/targets/rosi/preview"
        ]
        assert gateway.requests[0]["body"] == {
            "queue": "q-v100",
            "environment": "development",
        }

        # MCP: the structured error is propagated and no retry happens.
        gateway.requests.clear()
        gateway.set_error(
            "POST",
            "/v1/targets/rosi/sbatch",
            409,
            {"code": "unsupported", "message": "environment unsupported"},
        )
        exc = await _call_mcp_error(
            base,
            "computeMCP_job_start",
            {
                "target": "rosi",
                "kind": "private",
                "queue": "q-v100",
                "environment": "development",
            },
        )
        text = str(exc)
        assert "unsupported" in text
        assert "environment unsupported" in text
        assert len(gateway.requests) == 1
        assert gateway.requests[0]["body"] == {
            "queue": "q-v100",
            "environment": "development",
        }

        # MCP preview error: single /preview request, never /sbatch.
        gateway.requests.clear()
        gateway.set_error(
            "POST",
            "/v1/targets/rosi/preview",
            400,
            {"code": "invalid_request", "message": "environment unsupported"},
        )
        exc = await _call_mcp_error(
            base,
            "computeMCP_job_preview",
            {
                "target": "rosi",
                "queue": "q-v100",
                "environment": "development",
            },
        )
        assert "invalid_request" in str(exc)
        assert [r["path"] for r in gateway.requests] == [
            "/v1/targets/rosi/preview"
        ]


# ---------------------------------------------------------------------------
# QE14: CLI/HTTP/MCP parity, filtered inventory and documented help
# ---------------------------------------------------------------------------


async def test_qe14_cli_http_mcp_parity_plans_costs_errors_and_filtered_inventory(
    tmp_path, monkeypatch, capsys
):
    async with real_gateway(tmp_path) as (env, base):
        cfg = env.cfg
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
        )
        cases = (
            (
                ["--queue", "q-v100", "--environment", "development",
                 "--set", "gpus-per-node=2", "--dry-run"],
                {
                    "kind": "private",
                    "queue": "q-v100",
                    "environment": "development",
                    "overrides": {"gpus-per-node": 2},
                },
                {
                    "queue": "q-v100",
                    "environment": "development",
                    "overrides": {"gpus-per-node": 2},
                },
            ),
            (
                ["--queue", "q-v100", "--environment", "benchmark", "--dry-run"],
                {
                    "kind": "private",
                    "queue": "q-v100",
                    "environment": "benchmark",
                },
                {"queue": "q-v100", "environment": "benchmark"},
            ),
            (
                ["--queue", "q-v100", "--environment", "development",
                 "--set", "nodes=2", "--dry-run"],
                {
                    "kind": "private",
                    "queue": "q-v100",
                    "environment": "development",
                    "overrides": {"nodes": 2},
                },
                {
                    "queue": "q-v100",
                    "environment": "development",
                    "overrides": {"nodes": 2},
                },
            ),
        )
        for cli_args, mcp_args, http_body in cases:
            capsys.readouterr()
            await _run_cli(
                monkeypatch,
                base,
                ["--json", "target-sbatch", "rosi", *cli_args],
                cfg=cfg,
                token="tok-alpaka",
            )
            cli_result = json.loads(capsys.readouterr().out)
            mcp_result = await _call_mcp(
                base, "computeMCP_job_preview", {"target": "rosi", **mcp_args},
                token="tok-alpaka",
            )
            status, http_result = await _raw_post(
                base, "/v1/targets/rosi/preview", http_body,
                token="tok-alpaka",
            )
            assert status == 200
            for key in parity_keys:
                assert cli_result.get(key) == mcp_result.get(key) == http_result.get(key), key
            assert cli_result["planned"] == cli_result["effective_plan"]

        # Hidden and unknown environments produce the same structured error on
        # CLI, MCP and HTTP (no name disclosure, no fallback).
        capsys.readouterr()
        with pytest.raises(SystemExit) as excinfo:
            await _run_cli(
                monkeypatch,
                base,
                [
                    "--json", "target-sbatch", "rosi",
                    "--queue", "q-v100", "--environment", "benchmark",
                    "--dry-run",
                ],
                cfg=cfg,
                token="tok-restricted",
            )
        cli_error = _extract_json_object(str(excinfo.value))

        status, http_error = await _raw_post(
            base,
            "/v1/targets/rosi/preview",
            {"queue": "q-v100", "environment": "benchmark"},
            token="tok-restricted",
        )
        mcp_exc = await _call_mcp_error(
            base,
            "computeMCP_job_preview",
            {
                "target": "rosi",
                "queue": "q-v100",
                "environment": "benchmark",
            },
            token="tok-restricted",
        )
        mcp_error = _extract_json_object(str(mcp_exc))
        assert status == 404
        assert (cli_error["code"], cli_error["message"]) == (
            http_error["code"], http_error["message"]
        ) == (mcp_error["code"], mcp_error["message"])
        assert http_error["code"] == "not_found"

        # A guessed environment name has identical semantics.
        capsys.readouterr()
        with pytest.raises(SystemExit) as ghost_exc:
            await _run_cli(
                monkeypatch,
                base,
                [
                    "target-sbatch", "rosi", "--queue", "q-v100",
                    "--environment", "ghost", "--dry-run",
                ],
                cfg=cfg,
                token="tok-restricted",
            )
        ghost_error = _extract_json_object(str(ghost_exc.value))
        assert (ghost_error["code"], ghost_error["message"]) == (
            http_error["code"], http_error["message"]
        )

        # Filtered inventory parity for the same environment.
        capsys.readouterr()
        await _run_cli(
            monkeypatch,
            base,
            [
                "--json", "slurm-inspect", "rosi", "partitions",
                "--environment", "development",
            ],
            cfg=cfg,
            token="tok-restricted",
        )
        cli_page = json.loads(capsys.readouterr().out)
        mcp_page = await _call_mcp(
            base,
            "computeMCP_slurm",
            {
                "target": "rosi",
                "operation": "partitions",
                "environment": "development",
            },
            token="tok-restricted",
        )
        status, http_page = await _raw_post(
            base,
            "/v1/targets/rosi/slurm",
            {"operation": "partitions", "environment": "development"},
            token="tok-restricted",
        )
        assert status == 200
        assert cli_page == mcp_page == http_page
        assert {row["partition"] for row in cli_page["rows"]} == {"gpu-v100-int"}



def test_qe14_documented_help_surface_lists_v2_commands_flags_and_tools(capsys):
    for command, needles in (
        (
            "slurm-inspect",
            ("--queue", "--environment", "--job-id", "--partition", "--cursor"),
        ),
        (
            "target-draft",
            ("--partition", "--name", "--set", "--environment", "--walltime"),
        ),
        (
            "target-sbatch-test",
            ("--draft-id", "--revision", "--queue", "--environment", "--set"),
        ),
        ("target-sbatch", ("--queue", "--environment", "--preset", "--dry-run")),
        ("target-shared", ("--environment", "--preset", "--dry-run")),
        ("job-diagnose", ("job_id", "--environment")),
        (
            "config-migrate-environments",
            ("--config", "--output", "--json"),
        ),
        (
            "approve",
            (
                "--request-id",
                "--access-json",
                "--access-target",
                "--access-environment",
                "--access-queue-max-jobs",
                "--access-queue-test",
                "--access-queue-associations",
                "--access-queue-shared-use",
                "--access-environment-limit",
            ),
        ),
    ):
        help_text = _subparser_help(command)
        for needle in needles:
            assert needle in help_text, (command, needle)
    parse = lambda argv: control_mod.build_parser().parse_args(argv)
    args = parse(
        ["--config", "x.toml", "target-sbatch", "rosi", "--environment", "benchmark"]
    )
    assert args.environment == "benchmark"
    assert parse(
        ["--config", "x.toml", "target-sbatch", "rosi", "--preset", "old"]
    ).preset == "old"

    assert slurm_cli.main(["--help"]) == 0
    shim_help = capsys.readouterr().out
    for needle in (
        "--target", "--environment", "sinfo", "squeue", "sacct",
        "--queue", "--job-id",
    ):
        assert needle in shim_help, needle


async def test_qe14_mcp_schemas_expose_environment_additively():
    from compute_mcp.mcp_server import MCP_TOOL_NAMES

    server = build_server(None)
    tools = {tool.name: tool for tool in await server.list_tools()}
    assert set(tools) == set(MCP_TOOL_NAMES)
    for name in (
        "computeMCP_job_start",
        "computeMCP_job_preview",
        "computeMCP_slurm",
        "computeMCP_target_draft",
        "computeMCP_job_test",
        "computeMCP_job_diagnose",
    ):
        schema = tools[name].input_schema
        assert schema.get("additionalProperties") is False, name
        assert "environment" in schema["properties"], name
        assert schema["properties"]["environment"]["default"] is None
    # No policy/config write, install or migration tool is exposed.
    for name in tools:
        lowered = name.lower()
        assert "migrate" not in lowered
        assert "install" not in lowered
        assert "config" not in lowered


# ---------------------------------------------------------------------------
# config-migrate-environments CLI
# ---------------------------------------------------------------------------


def _legacy_entry(tmp_path: Path) -> Path:
    from test_slurm_migrate import _managed_raw, _write_single

    return _write_single(tmp_path, _managed_raw())


def test_config_migrate_environments_report_only_output_json_and_exit_statuses(
    tmp_path, capsys, monkeypatch
):
    from test_slurm_migrate import CANDIDATE_FILENAME

    entry = _legacy_entry(tmp_path)
    before = entry.read_bytes()

    # Prove the local migration command never builds a gateway client/token.
    def forbidden(*args, **kwargs):
        raise AssertionError("config-migrate-environments must stay offline")

    monkeypatch.setattr(control_mod, "load_config", forbidden)
    monkeypatch.setattr(control_mod, "_resolve_token", forbidden)
    monkeypatch.setattr(control_mod, "Control", forbidden)

    # Default report-only (human output), no writes, global --config.
    rc = control_mod.main(
        ["--config", str(entry), "config-migrate-environments"]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "status: ok" in out
    assert "writes_performed: false" in out
    assert "generated_files: -" in out
    assert "comparisons:" in out
    assert entry.read_bytes() == before
    assert not (tmp_path / CANDIDATE_FILENAME).exists()

    # Report-only --json after the subcommand with subcommand --config.
    rc = control_mod.main(
        ["config-migrate-environments", "--config", str(entry), "--json"]
    )
    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "ok"
    assert report["writes_performed"] is False
    assert report["generated_files"] == []
    assert report["output_directory"] is None
    assert report["source_config"] == str(entry)
    assert any(
        issue["code"] == "path_relocation" and issue["severity"] == "warning"
        for issue in report["issues"]
    )
    assert "secret-a" not in json.dumps(report)
    assert entry.read_bytes() == before

    # --output writes a new private directory/candidate via the M1F safe write.
    out_dir = tmp_path / "migrated"
    rc = control_mod.main(
        [
            "config-migrate-environments",
            "--config", str(entry),
            "--output", str(out_dir),
            "--json",
        ]
    )
    assert rc == 0
    written = json.loads(capsys.readouterr().out)
    candidate = out_dir / CANDIDATE_FILENAME
    assert written["status"] == "ok"
    assert written["writes_performed"] is True
    assert written["generated_files"] == [str(candidate)]
    assert candidate.is_file()
    assert stat.S_IMODE(candidate.stat().st_mode) == 0o600
    assert entry.read_bytes() == before
    candidate_text = candidate.read_text(encoding="utf-8")
    assert "config-version = 2" in candidate_text
    assert "secret-a" not in candidate_text

    # Existing output directory/file is never overwritten.
    candidate_before = candidate.read_bytes()
    rc = control_mod.main(
        [
            "config-migrate-environments",
            "--config", str(entry),
            "--output", str(out_dir),
            "--json",
        ]
    )
    assert rc == 1
    refused = json.loads(capsys.readouterr().out)
    assert refused["status"] == "blocked"
    assert refused["writes_performed"] is False
    assert "unsafe_output_directory" in {
        issue["code"] for issue in refused["issues"]
    }
    assert candidate.read_bytes() == candidate_before

    file_target = tmp_path / "not-a-directory"
    file_target.write_text("keep", encoding="utf-8")
    rc = control_mod.main(
        [
            "config-migrate-environments",
            "--config", str(entry),
            "--output", str(file_target),
        ]
    )
    assert rc == 1
    assert file_target.read_text(encoding="utf-8") == "keep"
    assert "status: blocked" in capsys.readouterr().out

    # Blocking input: report-only exits nonzero; --output creates nothing.
    from test_slurm_migrate import _managed_raw
    import tomlkit

    blocked_raw = _managed_raw()
    blocked_raw["clients"]["alpaka"]["targets"] = ["*"]
    blocked = tmp_path / "blocked.toml"
    blocked.write_text(tomlkit.dumps(blocked_raw), encoding="utf-8")
    rc = control_mod.main(
        ["config-migrate-environments", "--config", str(blocked), "--json"]
    )
    assert rc == 1
    blocked_report = json.loads(capsys.readouterr().out)
    assert blocked_report["status"] == "blocked"
    assert blocked_report["writes_performed"] is False
    assert "wildcard_client_targets" in {
        issue["code"] for issue in blocked_report["issues"]
    }
    assert "secret-a" not in json.dumps(blocked_report)

    blocked_out = tmp_path / "blocked-out"
    rc = control_mod.main(
        [
            "config-migrate-environments",
            "--config", str(blocked),
            "--output", str(blocked_out),
        ]
    )
    assert rc == 1
    out_text = capsys.readouterr().out
    assert "status: blocked" in out_text
    assert "wildcard_client_targets" in out_text
    assert not blocked_out.exists()

    # Unreadable input path returns a blocked report (nonzero, no traceback).
    rc = control_mod.main(
        [
            "config-migrate-environments",
            "--config", str(tmp_path / "missing.toml"),
            "--json",
        ]
    )
    assert rc == 1
    missing_report = json.loads(capsys.readouterr().out)
    assert missing_report["status"] == "blocked"
    assert missing_report["writes_performed"] is False
    assert "config_load_failed" in {
        issue["code"] for issue in missing_report["issues"]
    }


# ---------------------------------------------------------------------------
# Config v2 access approval flags/JSON and effective-rights display
# ---------------------------------------------------------------------------


async def test_approve_v2_access_flags_build_normalized_payload(monkeypatch):
    rc, calls = await _run_control(
        monkeypatch,
        [
            "approve", "req",
            "--access-target", "rosi=max-jobs=2,shared-create=true",
            "--access-environment", "rosi:q-v100:development",
            "--access-environment", "rosi:q-v100:benchmark",
            "--access-queue-max-jobs", "rosi:q-v100=2",
            "--access-queue-test", "rosi:q-v100=true",
            "--access-queue-associations", "rosi:q-v100=false",
            "--access-queue-shared-use", "rosi:q-v100=false",
            "--access-environment-limit", "rosi:development=1",
            "--resource-limit", "pool:max-active-jobs=2",
        ],
        {"request_id": "req", "client_id": "alpaka"},
    )
    assert rc == 0
    assert calls == [
        (
            "POST",
            "/v1/enroll-requests/req/approve",
            {
                "access": {
                    "rosi": {
                        "max-jobs": 2,
                        "shared-create": True,
                        "queues": {
                            "q-v100": {
                                "environments": ["development", "benchmark"],
                                "max-jobs": 2,
                                "test": True,
                                "associations": False,
                                "shared-use": False,
                            }
                        },
                        "environment-limits": {"development": 1},
                    }
                },
                "resource_limits": {"pool": {"max-active-jobs": 2}},
            },
        )
    ]


async def test_approve_v2_access_flags_with_leading_dash_request_id(
    monkeypatch,
):
    rc, calls = await _run_control(
        monkeypatch,
        [
            "approve", "-req_v2_id",
            "--access-target", "rosi=max-jobs=2",
        ],
        {"request_id": "-req_v2_id", "client_id": "alpaka"},
    )
    assert rc == 0
    assert calls == [
        (
            "POST",
            "/v1/enroll-requests/-req_v2_id/approve",
            {"access": {"rosi": {"max-jobs": 2}}},
        )
    ]


async def test_approve_v2_access_json_and_legacy_mixing_rejected(monkeypatch):
    rc, calls = await _run_control(
        monkeypatch,
        [
            "approve", "req",
            "--access-json",
            '{"rosi": {"max-jobs": 1, "queues": '
            '{"q-h100": {"environments": ["development"]}}}}',
        ],
        {"request_id": "req", "client_id": "alpaka"},
    )
    assert rc == 0
    assert calls[-1][2] == {
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "q-h100": {"environments": ["development"]}
                },
            }
        }
    }

    for argv in (
        [
            "approve", "req",
            "--job-limit", "rosi=2",
            "--access-environment", "rosi:q-v100:development",
        ],
        [
            "approve", "req",
            "--shared-create", "rosi=true",
            "--access-target", "rosi=max-jobs=1",
        ],
        [
            "approve", "req",
            "--allowed-queue", "rosi=q-v100",
            "--access-json", '{"rosi": {}}',
        ],
        [
            "approve", "req",
            "--access-json", '{"rosi": {}}',
            "--access-environment", "rosi:q-v100:development",
        ],
    ):
        with pytest.raises(SystemExit):
            await _run_control(
                monkeypatch, argv, {"request_id": "req", "client_id": "alpaka"}
            )

    for argv in (
        ["approve", "req", "--access-json", "not-json"],
        ["approve", "req", "--access-json", "[]"],
        ["approve", "req", "--access-target", "rosi=bogus=1"],
        ["approve", "req", "--access-target", "rossi"],
        ["approve", "req", "--access-target", "rosi=max-jobs=-1"],
        ["approve", "req", "--access-target", "rosi=shared-create=maybe"],
        ["approve", "req", "--access-environment", "rosi:q-v100"],
        ["approve", "req", "--access-environment", "*:q:development"],
        ["approve", "req", "--access-queue-max-jobs", "rosi:q-v100"],
        ["approve", "req", "--access-queue-test", "rosi:q-v100=maybe"],
        ["approve", "req", "--access-queue-associations", "rosi:q"],
        ["approve", "req", "--access-environment-limit", "rosi:development=-1"],
        [
            "approve", "req",
            "--access-target", "rosi=max-jobs=1",
            "--access-target", "rosi=max-jobs=2",
        ],
    ):
        with pytest.raises(SystemExit):
            await _run_control(
                monkeypatch, argv, {"request_id": "req", "client_id": "alpaka"}
            )


def test_control_effective_rights_and_status_output_is_sanitized(capsys):
    body = {
        "name": "alpaka",
        "label": "Alpaka development",
        "token_fingerprint": "sha256:abc",
        "allow_all": False,
        "targets": ["rosi"],
        "session_count": 0,
        "sessions": [],
        "config_version": 2,
        "effective_rights": {
            "rosi": {
                "max_jobs": 2,
                "effective_max_jobs": 2,
                "shared_create": False,
                "environment_limits": {"development": 1},
                "queues": {
                    "q-v100": {
                        "max_jobs": 2,
                        "effective_max_jobs": 2,
                        "environments": ["development", "benchmark"],
                        "default_environment": "development",
                        "runnable": True,
                        "can_submit": True,
                        "can_test": True,
                        "can_associate": False,
                        "shared_use": False,
                        "reasons": [],
                    }
                },
                # Unknown fields never reach the renderer.
                "deployment_identity": {"host_key_sha256": "SECRETPIN"},
            }
        },
    }
    control_mod._emit_client(argparse.Namespace(json=False), body)
    out = capsys.readouterr().out
    assert "effective_rights:" in out
    assert "target rosi: max-jobs=2" in out
    assert "queue q-v100:" in out
    assert "environments=development, benchmark" in out
    assert "SECRETPIN" not in out

    status = {
        "targets": [
            {
                "name": "rosi",
                "state": "connected",
                "active_route": "rosi",
                "local_port": 2222,
                "sharing": "unknown",
                "node_info": [],
                "agent": [],
                "clients": 1,
                "effective_rights": body["effective_rights"]["rosi"],
                "usage": {
                    "target": {
                        "max_jobs": 2,
                        "effective_max_jobs": 2,
                        "used": 0,
                        "remaining": 2,
                    },
                    "queues": {
                        "q-v100": {
                            "max_jobs": 2,
                            "effective_max_jobs": 2,
                            "used": 0,
                            "remaining": 2,
                            "runnable": True,
                            "reasons": [],
                        }
                    },
                    "environments": {
                        "development": {
                            "limit": 1,
                            "used": 0,
                            "remaining": 1,
                        }
                    },
                },
            }
        ]
    }
    control_mod._emit_status(argparse.Namespace(json=False), status)
    out = capsys.readouterr().out
    assert "effective_rights (rosi):" in out
    assert "usage (rosi):" in out
    assert "environment development: limit=1 used=0 remaining=1" in out
    assert "SECRETPIN" not in out

    # Legacy payload without v2 fields keeps the exact table-only rendering.
    legacy_status = {
        "targets": [
            {
                "name": "short",
                "state": "disconnected",
                "active_route": None,
                "local_port": None,
                "sharing": "unknown",
                "node_info": [],
                "agent": [],
                "clients": 0,
            }
        ]
    }
    control_mod._emit_status(argparse.Namespace(json=False), legacy_status)
    assert len(capsys.readouterr().out.splitlines()) == 2

    unavailable_status = {
        "targets": [
            {
                "name": "rosi",
                "state": "connected",
                "active_route": "rosi",
                "local_port": 2222,
                "sharing": "unknown",
                "node_info": [],
                "agent": [],
                "clients": 1,
                "usage": {
                    "unavailable": True,
                    "code": "state_corrupt",
                },
            }
        ]
    }
    control_mod._emit_status(
        argparse.Namespace(json=False), unavailable_status
    )
    out = capsys.readouterr().out
    assert "usage (rosi):" in out
    assert "unavailable: true code=state_corrupt" in out


# ---------------------------------------------------------------------------
# Environment/override selector validation and unknown-field rejection
# ---------------------------------------------------------------------------


def test_environment_selector_validation_and_unknown_override_rejection():
    assert slurm_cli.validate_environment_name("development") == "development"
    assert slurm_cli.validate_environment_name(None) is None
    for bad in ("", "*", "bad name", "bad/name", "-leading"):
        with pytest.raises(slurm_cli.InterfaceError) as excinfo:
            slurm_cli.validate_environment_name(bad)
        assert excinfo.value.code == "invalid_request"

    assert slurm_cli.build_plan_body(environment="benchmark") == {
        "environment": "benchmark"
    }
    assert slurm_cli.build_inspection_body(
        "partitions", environment="development"
    ) == {"operation": "partitions", "environment": "development"}
    assert slurm_cli.build_draft_body(
        "gpu-v100-int", "rosi-draft", environment="development"
    ) == {
        "partition": "gpu-v100-int",
        "name": "rosi-draft",
        "environment": "development",
    }
    assert slurm_cli.build_sbatch_test_body(
        queue="q-v100", environment="development"
    ) == {"queue": "q-v100", "environment": "development"}
    assert slurm_cli.build_diagnose_body(environment="development") == {
        "environment": "development"
    }
    assert slurm_cli.build_diagnose_body() is None

    with pytest.raises(slurm_cli.InterfaceError):
        slurm_cli.validate_overrides({"bogus": 1})
    with pytest.raises(slurm_cli.InterfaceError):
        slurm_cli.validate_overrides({"nodes": True})
    with pytest.raises((slurm_cli.InterfaceError, PolicyError)):
        slurm_cli.build_sbatch_test_body(
            draft_id="draft-" + "a" * 24,
            revision=1,
            environment="development",
        )


async def test_cli_and_mcp_reject_invalid_selectors_before_gateway(
    monkeypatch, capsys
):
    async with running_gateway() as (gateway, base):
        for argv in (
            ["target-sbatch", "rosi", "--environment", "bad name"],
            ["target-sbatch", "rosi", "--environment", "*"],
            ["target-sbatch", "rosi", "--set", "bogus=1"],
            ["target-sbatch", "rosi", "--set", "nodes=0"],
            ["target-sbatch", "rosi", "--set", "nodes=true"],
            ["target-shared", "rosi", "--environment", "*"],
            ["target-sbatch-test", "rosi", "--queue", "short", "--environment", "*"],
            [
                "target-sbatch-test", "rosi",
                "--draft-id", "draft-" + "a" * 24, "--revision", "1",
                "--environment", "development",
            ],
            [
                "target-draft", "rosi", "--partition", "gpu-long",
                "--name", "rosi-long", "--environment", "*",
            ],
            [
                "slurm-inspect", "rosi", "partitions",
                "--environment", "bad name",
            ],
            ["job-diagnose", "job-1", "--environment", "*"],
        ):
            capsys.readouterr()
            with pytest.raises(SystemExit) as excinfo:
                await _run_cli(monkeypatch, base, argv)
            assert excinfo.value.code == 2, argv
            payload = json.loads(capsys.readouterr().err)
            assert payload["code"] == "invalid_request", argv
        assert gateway.requests == []

    client = RecordingClient()
    server = build_server(client)
    for tool, arguments in (
        (
            "computeMCP_job_start",
            {"target": "rosi", "environment": "bad name"},
        ),
        (
            "computeMCP_job_preview",
            {"target": "rosi", "overrides": {"bogus": 1}},
        ),
        (
            "computeMCP_slurm",
            {"target": "rosi", "operation": "partitions", "environment": "*"},
        ),
        (
            "computeMCP_target_draft",
            {
                "source_target": "rosi",
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"bogus": 1},
            },
        ),
        (
            "computeMCP_job_test",
            {"target": "rosi", "queue": "short", "overrides": {"bogus": 1}},
        ),
        (
            "computeMCP_job_diagnose",
            {"job_id": "job-1", "environment": "*"},
        ),
    ):
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(tool, arguments)
        text = str(excinfo.value)
        assert "invalid_request" in text or "Extra inputs" in text, tool
    assert client.calls == []


async def test_mcp_tools_forward_environment_selectors_additively():
    client = RecordingClient({"ok": True})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "private",
            "queue": "q-v100",
            "environment": "development",
            "overrides": {"gpus-per-node": 2},
            "walltime": "02:00:00",
            "request_id": "req-1",
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/sbatch",
        {
            "set": {"gpus-per-node": 2},
            "queue": "q-v100",
            "environment": "development",
            "walltime": "02:00:00",
            "request_id": "req-1",
        },
    )
    await server.call_tool(
        "computeMCP_job_start",
        {"target": "rosi", "kind": "shared", "environment": "development"},
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/shared",
        {"environment": "development"},
    )
    await server.call_tool(
        "computeMCP_job_preview",
        {
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
            "overrides": {"nodes": 2},
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/preview",
        {
            "set": {"nodes": 2},
            "queue": "q-v100",
            "environment": "development",
        },
    )
    await server.call_tool(
        "computeMCP_slurm",
        {
            "target": "rosi",
            "operation": "partitions",
            "environment": "development",
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/slurm",
        {"operation": "partitions", "environment": "development"},
    )
    await server.call_tool(
        "computeMCP_target_draft",
        {
            "source_target": "rosi",
            "partition": "gpu-v100-int",
            "name": "rosi-draft",
            "environment": "development",
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/drafts",
        {
            "partition": "gpu-v100-int",
            "name": "rosi-draft",
            "environment": "development",
        },
    )
    await server.call_tool(
        "computeMCP_job_test",
        {
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/sbatch-test",
        {"queue": "q-v100", "environment": "development"},
    )
    await server.call_tool(
        "computeMCP_job_diagnose",
        {"job_id": "job-1", "environment": "development"},
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/jobs/job-1/diagnose",
        {"environment": "development"},
    )
    await server.call_tool("computeMCP_job_diagnose", {"job_id": "job-1"})
    assert client.calls[-1][:3] == ("POST", "/v1/jobs/job-1/diagnose", None)


async def test_cli_environment_selector_bodies_and_offline_dry_run(
    monkeypatch, capsys
):
    async with running_gateway() as (gateway, base):
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/sbatch",
            {"job_id": "job-1", "target": "rosi", "state": "pending"},
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/shared",
            {
                "name": "rosi",
                "state": "connected",
                "job": {"job_id": "job-s", "state": "pending"},
            },
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/preview",
            {"target": "rosi", "connected": False, "planned": {"plan": {}}},
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/slurm",
            {
                "operation": "partitions",
                "rows": [],
                "observed_at": "2026-12-17T12:00:00Z",
                "stale": False,
                "unavailable": False,
                "zero_capacity": False,
            },
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/sbatch-test",
            {"status": "passed", "submitted": False, "diagnostics": []},
        )
        gateway.set_response(
            "POST",
            "/v1/targets/rosi/drafts",
            {"draft_id": "draft-" + "a" * 24, "revision": 1},
        )
        gateway.set_response(
            "POST",
            "/v1/jobs/job-1/diagnose",
            {"job_id": "job-1", "state": "PENDING"},
        )
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-sbatch", "rosi", "--queue", "q-v100",
                "--environment", "development", "--set", "gpus-per-node=2",
            ],
        )
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/sbatch"
        assert gateway.requests[-1]["body"] == {
            "set": {"gpus-per-node": 2},
            "queue": "q-v100",
            "environment": "development",
        }
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-sbatch", "rosi", "--queue", "q-v100",
                "--environment", "development", "--dry-run",
            ],
        )
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/preview"
        assert gateway.requests[-1]["body"] == {
            "queue": "q-v100",
            "environment": "development",
        }
        await _run_cli(
            monkeypatch,
            base,
            ["target-shared", "rosi", "--environment", "development"],
        )
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/shared"
        assert gateway.requests[-1]["body"] == {"environment": "development"}
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-sbatch-test", "rosi", "--queue", "q-v100",
                "--environment", "development",
            ],
        )
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/sbatch-test"
        assert gateway.requests[-1]["body"] == {
            "queue": "q-v100",
            "environment": "development",
        }
        await _run_cli(
            monkeypatch,
            base,
            [
                "target-draft", "rosi", "--partition", "gpu-v100-int",
                "--name", "rosi-draft", "--environment", "development",
            ],
        )
        assert gateway.requests[-1]["path"] == "/v1/targets/rosi/drafts"
        assert gateway.requests[-1]["body"] == {
            "partition": "gpu-v100-int",
            "name": "rosi-draft",
            "environment": "development",
        }
        await _run_cli(
            monkeypatch,
            base,
            [
                "slurm-inspect", "rosi", "jobs",
                "--environment", "development",
            ],
        )
        assert gateway.requests[-1]["body"] == {
            "operation": "jobs",
            "environment": "development",
        }
        await _run_cli(
            monkeypatch,
            base,
            ["job-diagnose", "job-1", "--environment", "development"],
        )
        assert gateway.requests[-1]["path"] == "/v1/jobs/job-1/diagnose"
        assert gateway.requests[-1]["body"] == {"environment": "development"}
        capsys.readouterr()


# ---------------------------------------------------------------------------
# Shim --environment filtering, argv[0] inference and native rejection
# ---------------------------------------------------------------------------


async def test_shim_environment_filter_for_sinfo_squeue_sacct(monkeypatch, capsys):
    page = {
        "operation": "partitions",
        "observed_at": "2026-12-17T12:00:00Z",
        "stale": False,
        "unavailable": False,
        "zero_capacity": False,
        "rows": [],
    }
    async with running_gateway() as (gateway, base):
        monkeypatch.setenv("COMPUTEMCP_GATEWAY", base)
        monkeypatch.setenv("COMPUTEMCP_TOKEN", TOKEN)
        for view, argv, expected in (
            (
                "sinfo",
                ["--target", "rosi", "sinfo", "--queue", "q-v100",
                 "--environment", "development"],
                {"operation": "partitions", "queue": "q-v100",
                 "environment": "development"},
            ),
            (
                "squeue",
                ["--target", "rosi", "squeue", "--environment", "development"],
                {"operation": "jobs", "environment": "development"},
            ),
            (
                "sacct",
                ["--target", "rosi", "sacct", "--job-id", "job-1",
                 "--environment", "development"],
                {"operation": "accounting", "job_id": "job-1",
                 "environment": "development"},
            ),
        ):
            gateway.requests.clear()
            gateway.set_response("POST", "/v1/targets/rosi/slurm", page)
            args = slurm_cli.build_shim_parser().parse_args(argv)
            rc = await slurm_cli._execute_view(args, base=base, token=TOKEN)
            assert rc == 0, view
            assert gateway.requests[-1]["body"] == expected, view
            capsys.readouterr()

        # Invalid environment is rejected before HTTP.
        gateway.requests.clear()
        args = slurm_cli.build_shim_parser().parse_args(
            ["--target", "rosi", "sinfo", "--environment", "*"]
        )
        rc = await slurm_cli._execute_view(args, base=base, token=TOKEN)
        assert rc == 2
        err_text = capsys.readouterr().err
        err = json.loads(err_text[err_text.find("{"):])
        assert err["code"] == "invalid_request"
        assert gateway.requests == []

    # Native commands are still rejected; an environment value equal to a
    # native command name is parsed as a value, not as a forbidden command.
    assert slurm_cli._forbidden_command(
        ["--target", "rosi", "sinfo", "--environment", "sbatch"]
    ) is None
    for argv in (
        ["--target", "rosi", "sbatch", "--environment", "development"],
        ["--target", "rosi", "srun", "--environment", "development"],
        ["--target", "rosi", "salloc", "--environment", "development"],
    ):
        assert slurm_cli.main(argv) == 2
        err = capsys.readouterr()
        assert "not available" in err.err.lower()


def test_shim_argv0_inference_preserves_environment_filter(monkeypatch):
    seen = []

    async def capture(args, **kwargs):
        seen.append(args)
        return 0

    monkeypatch.setattr(slurm_cli, "_execute_view", capture)
    monkeypatch.setattr("sys.argv", [
        "sinfo", "--target", "rosi", "--environment", "development",
    ])
    assert slurm_cli.main() == 0
    assert len(seen) == 1
    assert seen[0].view == "sinfo"
    assert seen[0].target == "rosi"
    assert seen[0].environment == "development"


def test_release_multi_node_scope_rendering_helper_and_cli_outputs(capsys):
    from compute_mcp import slurm_cli

    assert slurm_cli.multi_node_scope_notice(1) is None
    assert slurm_cli.multi_node_scope_notice(True) is None
    notice = slurm_cli.multi_node_scope_notice(2)
    assert notice is not None
    assert "reserves 2 nodes" in notice
    assert "first allocated node only" in notice
    assert "system MPI" in notice

    test_text = slurm_cli.render_test_result(
        {"status": "passed", "resources": {"nodes": 2}}
    )
    assert "multi_node_scope:" in test_text
    assert "first allocated node only" in test_text
    artifacts = slurm_cli.render_artifacts(
        {"draft_id": "draft-1", "revision": 1, "nodes": 4}
    )
    assert "multi_node_scope:" in artifacts
    assert "reserves 4 nodes" in artifacts
    single = slurm_cli.render_test_result(
        {"status": "passed", "resources": {"nodes": 1}}
    )
    assert "multi_node_scope" not in single


# ---------------------------------------------------------------------------
# R7 Task F: preset selector/presence/error-path surfaces
# ---------------------------------------------------------------------------


def _alias_v2_config():
    from types import SimpleNamespace

    cfg = canonical_v2_config()
    definitions = {
        "rosi-short": SimpleNamespace(
            alias="rosi-short",
            target="rosi",
            explicit_locks={"slurm.sbatch.time": 30},
        )
    }
    object.__setattr__(cfg, "preset_definitions", definitions)
    for client_id, client in cfg.clients.items():
        grants = (
            {"rosi-short": SimpleNamespace(max_jobs=1)}
            if client_id == "alpaka"
            else {}
        )
        object.__setattr__(client, "preset_grants", grants)
    return cfg


def test_parse_gateway_error_payload_preserves_safe_preset_fields():
    payload = slurm_cli.parse_gateway_error_payload(
        422,
        json.dumps(
            {
                "code": "preset_locked",
                "message": "request conflicts with a locked preset value at slurm.sbatch.time",
                "path": "slurm.sbatch.time",
                "reason": "value_conflict",
                "correlation_id": "corr-1",
            }
        ),
    )
    assert payload == {
        "code": "preset_locked",
        "message": "request conflicts with a locked preset value at slurm.sbatch.time",
        "path": "slurm.sbatch.time",
        "reason": "value_conflict",
        "correlation_id": "corr-1",
    }
    # Nested error object and non-string additive values stay bounded/safe.
    nested = slurm_cli.parse_gateway_error_payload(
        422,
        json.dumps(
            {"error": {"code": "preset_locked", "message": "m", "path": 5}}
        ),
    )
    assert nested == {"code": "preset_locked", "message": "m"}


def test_validate_overrides_and_build_plan_body_presence_contract():
    for overrides in (
        {"nodes": None},
        {"gpus-per-node": None},
        {"mem-per-node": None},
        {"mode": None},
        {"nodes": False},
        {"nodes": []},
    ):
        with pytest.raises(slurm_cli.InterfaceError) as excinfo:
            slurm_cli.validate_overrides(overrides)
        assert excinfo.value.code == "invalid_request"

    # Legacy callers (no supplied set) still omit unset fields.
    assert slurm_cli.build_plan_body(queue=None, walltime=None) is None
    # Presence-aware callers forward explicit nulls, never silently omitting.
    assert slurm_cli.build_plan_body(
        queue=None,
        environment=None,
        walltime=None,
        root_mode=None,
        clean_home=None,
        request_id=None,
        supplied={
            "queue",
            "environment",
            "walltime",
            "root_mode",
            "clean_home",
            "request_id",
        },
    ) == {
        "queue": None,
        "environment": None,
        "walltime": None,
        "root_mode": None,
        "clean_home": None,
        "request_id": None,
    }
    with pytest.raises(slurm_cli.InterfaceError):
        slurm_cli.build_plan_body(
            overrides=None, supplied={"overrides"}
        )
    assert slurm_cli.build_plan_body(
        overrides={}, supplied={"overrides"}
    ) == {"set": {}}
    # Legacy preset forwarding remains opt-in only for legacy callers.
    assert slurm_cli.build_plan_body(preset="legacy-a") == {
        "preset": "legacy-a"
    }


def test_target_selector_validation_accepts_alias_names_rejects_junk():
    assert slurm_cli.validate_target_selector("rosi-short") == "rosi-short"
    assert slurm_cli.validate_target_selector("rosi.quick") == "rosi.quick"
    for bad in ("", "*", "bad/name", "bad name", "-leading", None):
        with pytest.raises(slurm_cli.InterfaceError) as excinfo:
            slurm_cli.validate_target_selector(bad)
        assert excinfo.value.code == "invalid_request"


async def test_alias_preview_submit_cli_mcp_http_parity_and_preset_locked_path(
    monkeypatch, capsys
):
    cfg = _alias_v2_config()
    async with running_gateway() as (gateway, base):
        preview = {
            "target": "rosi",
            "selector": "rosi-short",
            "physical_target": "rosi",
            "preset": "rosi-short",
            "preset_locks": {"slurm.sbatch.time": 30},
            "planned": {"plan": {"nodes": 1}},
            "budgets": {"preset": {"alias": "rosi-short", "remaining": 1}},
        }
        gateway.set_response("POST", "/v1/targets/rosi-short/preview", preview)

        capsys.readouterr()
        await _run_cli(
            monkeypatch,
            base,
            [
                "--json", "target-sbatch", "rosi-short",
                "--set", "nodes=1", "--walltime", "00:30:00", "--dry-run",
            ],
            cfg=cfg,
        )
        cli_preview = json.loads(capsys.readouterr().out)
        mcp_preview = await _call_mcp(
            base,
            "computeMCP_job_preview",
            {
                "target": "rosi-short",
                "kind": "private",
                "overrides": {"nodes": 1},
                "walltime": "00:30:00",
            },
        )
        status, http_preview = await _raw_post(
            base,
            "/v1/targets/rosi-short/preview",
            {"set": {"nodes": 1}, "walltime": "00:30:00"},
            token=TOKEN,
        )
        assert status == 200
        assert cli_preview == mcp_preview == http_preview
        preview_requests = [
            req["body"]
            for req in gateway.requests
            if req["path"] == "/v1/targets/rosi-short/preview"
        ]
        assert preview_requests == [
            {"set": {"nodes": 1}, "walltime": "00:30:00"},
        ] * 3

        job = {"job_id": "J7", "target": "rosi", "selector": "rosi-short", "state": "pending"}
        gateway.set_response("POST", "/v1/targets/rosi-short/sbatch", job)
        gateway.requests.clear()
        capsys.readouterr()
        await _run_cli(
            monkeypatch,
            base,
            ["--json", "target-sbatch", "rosi-short", "--set", "nodes=1"],
            cfg=cfg,
        )
        cli_job = json.loads(capsys.readouterr().out)
        mcp_job = await _call_mcp(
            base,
            "computeMCP_job_start",
            {
                "target": "rosi-short",
                "kind": "private",
                "overrides": {"nodes": 1},
            },
        )
        status, http_job = await _raw_post(
            base,
            "/v1/targets/rosi-short/sbatch",
            {"set": {"nodes": 1}},
            token=TOKEN,
        )
        assert status == 200
        assert cli_job == mcp_job == http_job
        submit_requests = [
            req["body"]
            for req in gateway.requests
            if req["path"] == "/v1/targets/rosi-short/sbatch"
        ]
        assert submit_requests == [{"set": {"nodes": 1}}] * 3

        # Conflict: gateway 422 preset_locked with canonical path; CLI, MCP
        # and HTTP all surface the same code/path (no value leak).
        error = {
            "code": "preset_locked",
            "message": "request conflicts with a locked preset value at slurm.sbatch.time",
            "path": "slurm.sbatch.time",
            "reason": "value_conflict",
            "correlation_id": "corr-42",
        }
        gateway.set_error("POST", "/v1/targets/rosi-short/preview", 422, error)
        capsys.readouterr()
        with pytest.raises(SystemExit) as excinfo:
            await _run_cli(
                monkeypatch,
                base,
                [
                    "target-sbatch", "rosi-short",
                    "--walltime", "00:10:00", "--dry-run",
                ],
                cfg=cfg,
            )
        assert excinfo.value.code == 1
        cli_error = json.loads(capsys.readouterr().err)
        mcp_exc = await _call_mcp_error(
            base,
            "computeMCP_job_preview",
            {
                "target": "rosi-short",
                "kind": "private",
                "walltime": "00:10:00",
            },
        )
        mcp_error = _extract_json_object(str(mcp_exc))
        status, http_error = await _raw_post(
            base,
            "/v1/targets/rosi-short/preview",
            {"walltime": "00:10:00"},
            token=TOKEN,
        )
        assert status == 422
        for surface in (cli_error, mcp_error, http_error):
            assert surface["code"] == "preset_locked"
            assert surface["path"] == "slurm.sbatch.time"
            assert surface["reason"] == "value_conflict"
            assert surface["correlation_id"] == "corr-42"
            assert "00:10:00" not in json.dumps(surface)

        # Alias submit without queue/env/walltime flags still uses the
        # structured error path so the path is surfaced.
        gateway.set_error("POST", "/v1/targets/rosi-short/sbatch", 422, error)
        capsys.readouterr()
        with pytest.raises(SystemExit) as excinfo:
            await _run_cli(
                monkeypatch,
                base,
                ["target-sbatch", "rosi-short", "--set", "nodes=2"],
                cfg=cfg,
            )
        assert excinfo.value.code == 1
        submit_error = json.loads(capsys.readouterr().err)
        assert submit_error["code"] == "preset_locked"
        assert submit_error["path"] == "slurm.sbatch.time"


async def test_mcp_presence_forwards_explicit_null_and_rejects_null_overrides():
    client = RecordingClient({"target": "rosi", "planned": {"plan": {}}})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_job_preview",
        {
            "target": "rosi-short",
            "kind": "private",
            "queue": None,
            "environment": None,
            "walltime": None,
            "root_mode": None,
            "clean_home": None,
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi-short/preview",
        {
            "queue": None,
            "environment": None,
            "walltime": None,
            "root_mode": None,
            "clean_home": None,
        },
    )
    # Omitted fields stay omitted (legacy byte-for-byte payload).
    client.calls.clear()
    await server.call_tool("computeMCP_job_preview", {"target": "rosi-short"})
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi-short/preview",
        None,
    )
    # Start forwards explicit nulls too; shared still ignores clean_home and
    # request_id from the shared payload contract.
    client.calls.clear()
    client.response = {"job_id": "J1", "state": "pending"}
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi-short",
            "kind": "private",
            "queue": None,
            "walltime": None,
            "clean_home": None,
            "request_id": None,
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi-short/sbatch",
        {
            "queue": None,
            "walltime": None,
            "clean_home": None,
            "request_id": None,
        },
    )
    client.calls.clear()
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "shared",
            "queue": None,
            "clean_home": None,
            "request_id": None,
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/shared",
        {"queue": None},
    )

    # Null/false/zero/raw override values fail locally before any request.
    client.calls.clear()
    for arguments in (
        {"target": "rosi", "kind": "private", "overrides": None},
        {"target": "rosi", "kind": "private", "overrides": {"nodes": None}},
        {"target": "rosi", "kind": "private", "overrides": {"nodes": False}},
        {"target": "rosi", "kind": "private", "overrides": {"nodes": 0}},
        {"target": "rosi", "kind": "private", "overrides": {"walltime": "00:30:00"}},
        {"target": "bad/name", "kind": "private"},
    ):
        with pytest.raises(Exception):
            await server.call_tool("computeMCP_job_start", arguments)
    assert client.calls == []


async def test_shim_rejects_invalid_target_before_http(monkeypatch, capsys):
    seen = []

    async def post(*a, **k):
        seen.append((a, k))
        raise AssertionError("gateway must not be contacted")

    monkeypatch.setattr(slurm_cli, "_post_gateway", post)
    args = slurm_cli.build_shim_parser().parse_args(
        ["--target", "bad/name", "sinfo"]
    )
    rc = await slurm_cli._execute_view(args, base="http://x", token="t")
    assert rc == 2
    err = json.loads(capsys.readouterr().err)
    assert err["code"] == "invalid_request"
    assert seen == []


async def test_http_duplicate_json_keys_rejected_before_preview(tmp_path):
    async with real_gateway(tmp_path) as (_env, base):
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{base}/v1/targets/rosi/preview",
                data=b'{"queue":"q-v100","queue":"q-v100"}',
                headers={
                    "Authorization": "Bearer tok-alpaka",
                    "Content-Type": "application/json",
                },
            ) as response:
                assert response.status == 400
                payload = await response.json()
                assert payload["code"] == "invalid_request"
