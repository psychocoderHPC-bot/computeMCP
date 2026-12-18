# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""End-to-end config v2 workflow: config -> HTTP/CLI/MCP -> submit -> shell deploy.

Builds a real temporary config tree, runs the real Gateway behind an in-process
aiohttp TestServer, drives preview/test/submit through gatewayctl, MCP and
HTTP, then feeds the gateway-produced internal settings into the shipped shell
helpers with fake apptainer/module/sbatch executables.  No live cluster, SSH
route, container runtime or network host is contacted.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))

import qe_helpers as Q  # noqa: E402
from compute_mcp.config import load_config  # noqa: E402

H = Q.H
B = Q.bundle_fixture_support()
D = Q.deployment_support()


def _write_workflow_config(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    path = B._write_config(root)
    text = path.read_text(encoding="utf-8")
    text += """
[targets.site.queues.q1.test]
pairs = [{account = "project123", qos = "normal"}]
max-nodes = 1
max-gpus-per-node = 4
max-cpus-per-node = 48
max-mem-per-node = "300000M"
max-time = "06:00:00"
max-attempts-per-draft = 5
min-interval-seconds = 0
"""
    client_q1 = (
        '[clients.alpaka.access.site.queues.q1]\n'
        'environments = ["dev", "bench"]\n'
        'max-jobs = 2\n'
    )
    assert client_q1 in text
    text = text.replace(client_q1, client_q1 + "test = true\n", 1)
    path.write_text(text, encoding="utf-8")
    tokens = root / "tokens.toml"
    return path, tokens, load_config(path, token_file=str(tokens))


def _shell_env(settings: dict, tools) -> dict:
    env = dict(os.environ)
    env.update({str(k): str(v) for k, v in settings.items()})
    env.setdefault("COMPUTEMCP_CONTAINER_PORT", "0")
    env.setdefault("COMPUTEMCP_SSH_WAIT_SECONDS", "10")
    env.setdefault("COMPUTEMCP_WAIT_SECONDS", "30")
    env.setdefault("COMPUTEMCP_SSH_PUBLIC_KEY", "ssh-ed25519 AAAATEST fixture@test")
    env["PATH"] = str(tools["bindir"]) + os.pathsep + os.environ.get("PATH", "")
    return env


async def test_qe_workflow_config_http_cli_mcp_submit_shell_deploy_reattach(
    tmp_path,
):
    root = tmp_path / "cfg"
    config_path, tokens, cfg = _write_workflow_config(root)
    env = await Q.open_qe_gateway(
        root,
        config_path=config_path,
        tokens_path=tokens,
        target="site",
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            alpaka = Q.auth("token-alpaka")

            # 1. Capabilities advertise the queue-local environment surface.
            caps_resp = await client.get(
                "/v1/targets/site/slurm-capabilities", headers=alpaka
            )
            assert caps_resp.status == 200, await caps_resp.text()
            caps = await caps_resp.json()
            assert caps["capability_version"] == 2
            assert caps["queue_environments"] is True
            assert caps["config_versions"] == [1, 2]
            assert caps["environment_support"] is True
            assert set(caps["queue_profiles"]["q1"]["environments"]) == {
                "dev",
                "bench",
            }

            # 2. Equal preview across HTTP/CLI/MCP (sanitized, zero side effects).
            http_preview = await client.post(
                "/v1/targets/site/preview",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "overrides": {"gpus-per-node": 2},
                },
            )
            assert http_preview.status == 200, await http_preview.text()
            http_body = await http_preview.json()
            cli_preview = await H.run_gatewayctl(
                base,
                "token-alpaka",
                config_path,
                "--json",
                "target-sbatch",
                "site",
                "--queue",
                "q1",
                "--environment",
                "dev",
                "--set",
                "gpus-per-node=2",
                "--dry-run",
            )
            assert cli_preview.returncode == 0, cli_preview.stderr
            cli_body = json.loads(cli_preview.stdout)
            mcp_preview = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {
                    "target": "site",
                    "queue": "q1",
                    "environment": "dev",
                    "overrides": {"gpus-per-node": 2},
                },
            )
            for key in (
                "planned",
                "resources",
                "walltime_minutes",
                "plan_digest",
                "environment",
                "deployment_id",
                "defaults_origin",
                "sbatch_args",
                "srun_args",
            ):
                assert cli_body[key] == http_body[key] == mcp_preview[key], key
            assert http_body["environment"] == "dev"
            assert http_body["resources"]["gpus"] == 2
            Q.assert_no_secrets(json.dumps(http_body))
            assert "login-hook" not in cli_preview.stdout
            assert env.transport.submits == []
            assert env.gw.job_store.scan() == []

            # 3. Dedicated scheduler-only test across HTTP/MCP/CLI never submits.
            http_test = await client.post(
                "/v1/targets/site/sbatch-test",
                headers=alpaka,
                json={"queue": "q1", "environment": "dev"},
            )
            assert http_test.status == 200, await http_test.text()
            assert (await http_test.json())["submitted"] is False
            mcp_test = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_test",
                {"target": "site", "queue": "q1", "environment": "dev"},
            )
            assert mcp_test["submitted"] is False
            cli_test = await H.run_gatewayctl(
                base,
                "token-alpaka",
                config_path,
                "--json",
                "target-sbatch-test",
                "site",
                "--queue",
                "q1",
                "--environment",
                "dev",
            )
            assert cli_test.returncode == 0, cli_test.stderr
            assert json.loads(cli_test.stdout)["submitted"] is False
            assert len(env.transport.test_calls) == 3
            assert env.transport.submits == []
            assert env.gw.job_store.scan() == []

            # 4. Submit fakeroot dev via CLI; idempotent MCP replay returns same
            # job without another dispatch.
            cli_submit = await H.run_gatewayctl(
                base,
                "token-alpaka",
                config_path,
                "--json",
                "target-sbatch",
                "site",
                "--queue",
                "q1",
                "--environment",
                "dev",
                "--request-id",
                "workflow-dev",
            )
            assert cli_submit.returncode == 0, cli_submit.stderr
            submitted = json.loads(cli_submit.stdout)
            assert submitted["environment"] == "dev"
            assert submitted["deployment_id"] == (
                "site/queues/q1/environments/dev"
            )
            assert len(env.transport.submits) == 1
            dev_settings = env.transport.submit_settings[-1]
            replay = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_start",
                {
                    "target": "site",
                    "kind": "private",
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "workflow-dev",
                },
            )
            assert replay["job_id"] == submitted["job_id"]
            assert len(env.transport.submits) == 1
            assert len(env.gw.job_store.scan()) == 1

            # 5. Deploy the gateway-produced settings through the shipped shell
            # helpers with fake apptainer/module/sbatch tools.
            tools = D._make_tools(tmp_path / "deploy")
            shell_env = _shell_env(dev_settings, tools)
            prepared = D._prepare(shell_env, root, "workflow-dev")
            assert prepared.returncode == 0, prepared.stderr
            settings_file = D._settings_path_from(prepared)
            login_marker = root / "login-hook"
            compute_marker = root / "compute-hook"
            assert login_marker.exists()
            assert not compute_marker.exists()
            layout = Q_deployment_layout(cfg, "q1", "dev", "alpaka")
            assert Path(layout.sandbox_template).is_dir()
            assert Path(layout.private_sandbox).is_dir()
            expected_home = Path(layout.private_home)
            assert expected_home.is_dir()
            assert (expected_home.stat().st_mode & 0o777) == 0o700
            (expected_home / "e2e-data.txt").write_text(
                "kept\n", encoding="utf-8"
            )
            started = D._start_container(settings_file, shell_env, root)
            assert started.returncode == 0, started.stderr
            try:
                start_line = [
                    line
                    for line in tools["log"].read_text(encoding="utf-8").splitlines()
                    if "instance start" in line
                ][-1]
                assert f"{expected_home.resolve()}:/home/developer" in start_line
                assert f"{expected_home.resolve()}:/root" in start_line
                assert layout.private_sandbox in start_line
            finally:
                D._kill_banner(settings_file.parent)

            # 6. Submit fixed clean benchmark; shell materializes the immutable
            # SIF and uses --writable-tmpfs, never a writable sandbox.
            clean_resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "bench",
                    "request_id": "workflow-bench",
                },
            )
            assert clean_resp.status == 200, await clean_resp.text()
            clean_body = await clean_resp.json()
            assert clean_body["environment"] == "bench"
            clean_settings = env.transport.submit_settings[-1]
            assert clean_settings["COMPUTEMCP_ROOT_MODE"] == "clean"
            assert clean_settings["COMPUTEMCP_SSH_USER"] == "runner"
            clean_env = _shell_env(clean_settings, tools)
            clean_prepared = D._prepare(clean_env, root, "workflow-bench")
            assert clean_prepared.returncode == 0, clean_prepared.stderr
            clean_file = D._settings_path_from(clean_prepared)
            clean_layout = Q_deployment_layout(cfg, "q1", "bench", "alpaka")
            base_sif = Path(clean_layout.clean_image_target)
            assert base_sif.is_file()
            assert (base_sif.stat().st_mode & 0o777) == 0o444
            base_bytes = base_sif.read_bytes()
            assert clean_layout.private_sandbox is None or not Path(
                clean_layout.private_sandbox
            ).exists()
            clean_started = D._start_container(clean_file, clean_env, root)
            assert clean_started.returncode == 0, clean_started.stderr
            try:
                clean_line = [
                    line
                    for line in tools["log"].read_text(encoding="utf-8").splitlines()
                    if "instance start" in line
                ][-1]
                assert "--fakeroot" in clean_line
                assert "--writable-tmpfs" in clean_line
                assert " --writable " not in clean_line
                assert str(clean_layout.clean_image_target) in clean_line
            finally:
                D._kill_banner(clean_file.parent)
            assert base_sif.read_bytes() == base_bytes

            # 7. Reload changing the current account: old job reattaches with
            # its frozen identity; persistent home data is still present.
            reload_text = config_path.read_text(encoding="utf-8").replace(
                'container_user = "developer"', 'container_user = "newdev"'
            )
            config_path.write_text(reload_text, encoding="utf-8")
            await env.gw.apply_config(
                load_config(config_path, token_file=str(tokens))
            )
            stored = env.gw.job_store.load_record(submitted["job_id"])
            payload = await env.gw._managed_attach_dispatch(stored)
            assert payload is not None
            attach_settings = env.transport.attach_calls[-1]["settings"]
            assert attach_settings["COMPUTEMCP_SSH_USER"] == "developer"
            assert attach_settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
            assert env.gw._reconstruct_managed_plan_from_record(stored) is None
            assert len(env.transport.submits) == 2
            assert (expected_home / "e2e-data.txt").read_text(
                encoding="utf-8"
            ) == "kept\n"
            new_preview = await client.post(
                "/v1/targets/site/preview",
                headers=alpaka,
                json={"queue": "q1", "environment": "dev"},
            )
            assert new_preview.status == 200
            assert (
                (await new_preview.json())["provision_env"][
                    "COMPUTEMCP_SSH_USER"
                ]
                == "newdev"
            )
            Q.assert_no_secrets(await new_preview.text())
    finally:
        await env.gw.stop()


def Q_deployment_layout(cfg, queue, environment, principal):
    from compute_mcp.bundle import environment_deployment_layout

    return environment_deployment_layout(
        cfg.targets["site"],
        queue,
        environment,
        principal=principal,
        kind="private",
    )
