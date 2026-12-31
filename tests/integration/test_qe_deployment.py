# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Deployment path, account, root and home tests.

Combines the real config loader, a real Gateway TestServer (HTTP, gatewayctl
MCP surfaces), the direct/mux managed transport harness and the shipped
shell helpers executed against fake apptainer/module/sbatch executables under
temporary roots.  Nothing contacts a real SSH host, scheduler or container
runtime.
"""

from __future__ import annotations

import asyncio
import base64
import copy
import dataclasses
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import asyncssh
import pytest

import qe_helpers as Q
import compute_mcp.ssh_backend as ssh_backend
from compute_mcp import bundle as bundle_module
from compute_mcp import jobs as jobcore
from compute_mcp.auth import Client
from compute_mcp.bundle import (
    environment_deployment_layout,
    environment_settings_for_plan,
)
from compute_mcp.config import ConfigError, load_config
from compute_mcp.gateway import JobNotReady
from compute_mcp.ssh_backend import HostKeyError

H = Q.H
B = Q.bundle_fixture_support()
D = Q.deployment_support()


def _fixture(tmp_path: Path, **kwargs):
    path, config, target = B._load(tmp_path, **kwargs)
    tokens = tmp_path / "tokens.toml"
    return path, config, target, tokens


def _set_route_cluster(config_path: Path, cluster_id: str) -> None:
    text = config_path.read_text(encoding="utf-8")
    marker = "[targets.site]\n"
    assert marker in text
    config_path.write_text(
        text.replace(marker, marker + f'cluster_id = "{cluster_id}"\n', 1),
        encoding="utf-8",
    )


def _fixture_with_q1_test(tmp_path: Path, **kwargs):
    path = B._write_config(tmp_path, **kwargs)
    text = path.read_text(encoding="utf-8")
    addition = textwrap.dedent(
        """\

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
    )
    text = text + addition
    client_q1 = (
        '[clients.alpaka.access.site.queues.q1]\n'
        'environments = ["dev", "bench"]\n'
        'max-jobs = 2\n'
    )
    assert client_q1 in text
    text = text.replace(client_q1, client_q1 + "test = true\n", 1)
    path.write_text(text, encoding="utf-8")
    tokens = tmp_path / "tokens.toml"
    config = load_config(path, token_file=str(tokens))
    return path, config, config.targets["site"], tokens


class _BindingQETransport(Q.QETransport):
    """QETransport that returns complete helper binding rows for observe."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.observe_state = "RUNNING"

    def capabilities(self, target=None) -> dict[str, object]:
        caps = super().capabilities(target)
        caps["job_name_binding_v1"] = True
        return caps

    async def observe_job(self, target, **kwargs):
        self.observe_calls.append(dict(kwargs))
        scheduler_id = kwargs.get("scheduler_id")
        if scheduler_id is None:
            return SimpleNamespace(
                status="ok",
                code="ok",
                records=(),
                observed_at=Q.OBSERVED_AT,
                parser_version="squeue-binding-v4",
                remote_cost=0,
            )
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=(
                {
                    "source": "squeue",
                    "scheduler_id": str(scheduler_id),
                    "state": self.observe_state,
                    "partition": kwargs.get("partition"),
                    "job_name": jobcore.managed_job_name(kwargs.get("managed_job_id")),
                    "user": kwargs.get("site_user"),
                    "managed_job_id": kwargs.get("managed_job_id"),
                },
            ),
            observed_at=Q.OBSERVED_AT,
            parser_version="squeue-binding-v4",
            remote_cost=0,
        )


class _FakeSSHConn:
    def is_closed(self):
        return False

    def close(self):
        return None

    async def wait_closed(self):
        return None


class _BlockingMuxStream:
    def __init__(self):
        self._released = asyncio.Event()
        self.reset_reasons: list[str] = []

    async def read(self, n: int = -1) -> bytes:
        await self._released.wait()
        return b""

    async def write(self, data: bytes) -> None:
        return None

    async def close(self) -> None:
        self._released.set()

    async def reset(self, reason: str = "reset") -> None:
        self.reset_reasons.append(reason)
        self._released.set()


class _FakeMux:
    def __init__(self):
        self.opened: list[tuple[str, str]] = []
        self.streams: list[_BlockingMuxStream] = []

    async def open_stream(self, job_id: str, endpoint: str):
        self.opened.append((job_id, endpoint))
        stream = _BlockingMuxStream()
        self.streams.append(stream)
        return stream


def _capture_final_ssh_connector(monkeypatch):
    calls: list[dict] = []

    async def fake_connect(
        host,
        *,
        port,
        name,
        username=None,
        client_factory=None,
        **kwargs,
    ):
        pin = None
        accept_any = None
        if client_factory is not None:
            client = client_factory()
            pin = getattr(client, "_pin", None)
            accept_any = getattr(client, "_accept_any", None)
        calls.append(
            {
                "host": host,
                "port": port,
                "name": name,
                "username": username,
                "pin": pin,
                "accept_any": accept_any,
                "sock": kwargs.get("sock"),
                "known_hosts": kwargs.get("known_hosts"),
            }
        )
        return _FakeSSHConn()

    monkeypatch.setattr(ssh_backend, "connect_ssh", fake_connect)
    return calls


def _norm_pin(pin: str) -> str:
    raw = pin[len("SHA256:") :] if pin.startswith("SHA256:") else pin
    return ssh_backend._b64_normalize(raw)


def _admin_client(gw, target: str = "site") -> Client:
    return Client(
        client_id="operator",
        allow_all=False,
        targets=frozenset({target}),
        admin=True,
    )


def _install_backend_spies(gw):
    calls: list[dict] = []
    disconnected: list[str] = []

    async def fake_job_connection(
        target,
        job_id,
        host,
        port,
        *,
        generation=0,
        transport=None,
        prompter=None,
    ):
        calls.append(
            {
                "target": target,
                "job_id": job_id,
                "host": host,
                "port": port,
                "generation": generation,
                "transport": transport,
            }
        )
        return _FakeSSHConn()

    async def fake_disconnect_job(job_id, *, generation=None):
        disconnected.append(job_id)

    gw.backend.job_connection = fake_job_connection
    gw.backend.disconnect_job = fake_disconnect_job
    return calls, disconnected


def _shell_env_from_settings(settings: dict, tools, tmp_path: Path) -> dict:
    env = dict(os.environ)
    env.update({str(k): str(v) for k, v in settings.items()})
    env.setdefault("COMPUTEMCP_CONTAINER_PORT", "0")
    env.setdefault("COMPUTEMCP_SSH_WAIT_SECONDS", "10")
    env.setdefault("COMPUTEMCP_WAIT_SECONDS", "30")
    env.setdefault("COMPUTEMCP_SSH_PUBLIC_KEY", "ssh-ed25519 AAAATEST fixture@test")
    env["PATH"] = str(tools["bindir"]) + os.pathsep + os.environ.get("PATH", "")
    return env


# ---------------------------------------------------------------------------
# Isolated deployments, pin rotation, reattach
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_same_recipe_two_queues_pin_rotation_generation_reattach_direct_mux(
    tmp_path, mode
):
    path, _cfg, _target, tokens = _fixture(tmp_path)
    env = await H.open_managed(
        tmp_path / "state",
        mode=mode,
        config_path=path,
        target_name="site",
        route_name="site",
    )
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            q1 = await client.post(
                "/v1/targets/site/sbatch",
                headers=H.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "q1-job",
                },
            )
            assert q1.status == 200, await q1.text()
            q1_record = await q1.json()
            q2 = await client.post(
                "/v1/targets/site/sbatch",
                headers=H.auth("token-alpaka"),
                json={
                    "queue": "q2",
                    "environment": "dev",
                    "request_id": "q2-job",
                },
            )
            assert q2.status == 200, await q2.text()
            q2_record = await q2.json()
            assert q1_record["deployment_id"] == (
                "site/queues/q1/environments/dev"
            )
            assert q2_record["deployment_id"] == (
                "site/queues/q2/environments/dev"
            )
            assert len(
                [r for r in env.helper.requests if r.get("op") == "SUBMIT"]
            ) == 2
            records = env.gw.job_store.scan()
            stored_q1 = next(
                r for r in records if r.request_id == "q1-job"
            )
            stored_q2 = next(
                r for r in records if r.request_id == "q2-job"
            )
            q1_env_dir = stored_q1.settings["COMPUTEMCP_ENVIRONMENT_DIR"]
            q2_env_dir = stored_q2.settings["COMPUTEMCP_ENVIRONMENT_DIR"]
            assert q1_env_dir.endswith("/site/queues/q1/environments/dev")
            assert q2_env_dir.endswith("/site/queues/q2/environments/dev")
            assert q1_env_dir != q2_env_dir
            assert stored_q1.deployment_identity["deployment_id"] == (
                "site/queues/q1/environments/dev"
            )
            assert stored_q2.deployment_identity["deployment_id"] == (
                "site/queues/q2/environments/dev"
            )
            assert stored_q1.deployment_identity["host_key_sha256"] == Q.PIN_A
            assert stored_q2.deployment_identity["host_key_sha256"] == Q.PIN_A
            assert stored_q1.recipe_build_revision != stored_q2.recipe_build_revision
            original_env_dir = stored_q1.settings["COMPUTEMCP_ENVIRONMENT_DIR"]
            original_revision = stored_q1.recipe_build_revision
            original_identity = dict(stored_q1.deployment_identity)

            preview_before = await client.post(
                "/v1/targets/site/preview",
                headers=H.auth("token-alpaka"),
                json={"queue": "q1", "environment": "dev"},
            )
            assert preview_before.status == 200
            before_body = await preview_before.json()
            assert before_body["environment"] == "dev"
            assert before_body["deployment_id"] == (
                "site/queues/q1/environments/dev"
            )
            before_digest = before_body["deployment_digest"]

            # Rotate only the q1 local environment pin; sibling q2 keeps its
            # own pin and the recipe image/generation stays unchanged.
            text = path.read_text(encoding="utf-8")
            marker = "[targets.site.queues.q2"
            split_at = text.index(marker)
            prefix, suffix = text[:split_at], text[split_at:]
            assert prefix.count(Q.PIN_A) == 1
            rotated = prefix.replace(Q.PIN_A, Q.PIN_E, 1) + suffix
            path.write_text(rotated, encoding="utf-8")
            new_cfg = load_config(path, token_file=str(tokens))
            await env.gw.apply_config(new_cfg)
            assert env.gw.policy_snapshot.revision != before_body["policy_revision"]
            assert (
                env.gw.policy_snapshot.targets["site"]
                .queues["q1"]
                .environments["dev"]
                .host_key_sha256
                == Q.PIN_E
            )
            assert (
                env.gw.policy_snapshot.targets["site"]
                .queues["q2"]
                .environments["dev"]
                .host_key_sha256
                == Q.PIN_A
            )
            preview_after_pin = await client.post(
                "/v1/targets/site/preview",
                headers=H.auth("token-alpaka"),
                json={"queue": "q1", "environment": "dev"},
            )
            assert preview_after_pin.status == 200, await preview_after_pin.text()
            after_pin = await preview_after_pin.json()
            assert after_pin["deployment_digest"] != before_digest
            assert after_pin["recipe_build_revision"] == original_revision
            # Old job keeps its frozen original pin/deployment identity.
            frozen = env.gw.job_store.load_record(stored_q1.job_id)
            assert frozen.deployment_identity == original_identity
            assert env.gw._reconstruct_managed_plan_from_record(frozen) is None
            attached_old = await env.gw._managed_attach_dispatch(frozen)
            assert attached_old is not None
            assert frozen.settings["COMPUTEMCP_ENVIRONMENT_DIR"] == original_env_dir
            assert frozen.settings["COMPUTEMCP_SSH_USER"] == "developer"
            assert len(
                [r for r in env.helper.requests if r.get("op") == "SUBMIT"]
            ) == 2
            assert [r.get("op") for r in env.helper.requests].count("ATTACH") >= 1

            # Change the recipe image: a new generation is planned for new
            # jobs, while the old job still reattaches to its original path.
            new_path = B._write_config(
                tmp_path, dev_image="docker://ubuntu:24.04-v2"
            )
            new_cfg2 = load_config(
                new_path, token_file=str(tokens)
            )
            await env.gw.apply_config(new_cfg2)
            preview_new = await client.post(
                "/v1/targets/site/preview",
                headers=H.auth("token-alpaka"),
                json={"queue": "q1", "environment": "dev"},
            )
            assert preview_new.status == 200, await preview_new.text()
            new_body = await preview_new.json()
            assert new_body["recipe_build_revision"] != original_revision
            assert new_body["deployment_id"] == (
                "site/queues/q1/environments/dev"
            )
            # The old stored job still points to its original generation path.
            frozen2 = env.gw.job_store.load_record(stored_q1.job_id)
            assert frozen2.settings["COMPUTEMCP_ENVIRONMENT_DIR"] == original_env_dir
            assert (
                frozen2.settings["COMPUTEMCP_RECIPE_BUILD_REVISION"]
                == original_revision
            )
            assert env.gw._reconstruct_managed_plan_from_record(frozen2) is None
            attached_old2 = await env.gw._managed_attach_dispatch(frozen2)
            assert attached_old2 is not None
            assert len(
                [r for r in env.helper.requests if r.get("op") == "SUBMIT"]
            ) == 2
            assert env.gw.job_store.load_record(stored_q2.job_id).settings[
                "COMPUTEMCP_ENVIRONMENT_DIR"
            ] == q2_env_dir
            # Agent-visible responses never disclose pins or protected paths.
            Q.assert_no_secrets(
                json.dumps(before_body) + json.dumps(after_pin) + json.dumps(new_body)
            )
            assert base
    finally:
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Hooks, build separation and side-effect freedom
# ---------------------------------------------------------------------------


async def test_login_compute_hooks_build_paths_preview_test_never_runs_hooks(
    tmp_path,
):
    path, cfg, target, tokens = _fixture_with_q1_test(tmp_path / "cfg")
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=Q.QETransport(),
    )
    login_marker = tmp_path / "cfg" / "login-hook"
    compute_marker = tmp_path / "cfg" / "compute-hook"
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            alpaka = Q.auth("token-alpaka")

            # Offline preview across HTTP/CLI/MCP is sanitized and side-effect free.
            preview = await client.post(
                "/v1/targets/site/preview",
                headers=alpaka,
                json={"queue": "q1", "environment": "dev"},
            )
            assert preview.status == 200, await preview.text()
            preview_body = await preview.json()
            assert preview_body["environment"] == "dev"
            assert preview_body["root_mode"] == "fakeroot"
            provision = preview_body["provision_env"]
            assert provision["COMPUTEMCP_SSH_USER"] == "developer"
            assert provision["COMPUTEMCP_PROVISION_ENV"] == ""
            assert provision["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == ""
            assert provision["COMPUTEMCP_ENVIRONMENT_DIR"] == ""
            assert provision["COMPUTEMCP_STORAGE_ROOT"] == ""
            assert provision["COMPUTEMCP_HOME_BASE"] == ""
            Q.assert_no_secrets(json.dumps(preview_body))
            assert "login-hook" not in json.dumps(preview_body)
            assert "compute-hook" not in json.dumps(preview_body)
            assert not login_marker.exists()
            assert not compute_marker.exists()

            cli = await H.run_gatewayctl(
                base,
                "token-alpaka",
                path,
                "--json",
                "target-sbatch",
                "site",
                "--queue",
                "q1",
                "--environment",
                "dev",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["provision_env"]["COMPUTEMCP_PROVISION_ENV"] == ""
            assert "login-hook" not in cli.stdout
            mcp = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {"target": "site", "queue": "q1", "environment": "dev"},
            )
            assert mcp["plan_digest"] == preview_body["plan_digest"]
            assert mcp["provision_env"]["COMPUTEMCP_PROVISION_ENV"] == ""
            assert env.transport.submits == []
            assert env.transport.test_calls == []
            assert env.gw.job_store.scan() == []
            assert not login_marker.exists()
            assert not compute_marker.exists()

            # A real submit freezes both hooks separately in internal settings
            # without executing any hook.
            submit = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "submit-1",
                },
            )
            assert submit.status == 200, await submit.text()
            settings = env.transport.submit_settings[-1]
            assert "login-hook" in settings["COMPUTEMCP_PROVISION_ENV"]
            assert "compute-hook" not in settings["COMPUTEMCP_PROVISION_ENV"]
            assert "compute-hook" in settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"]
            assert "login-hook" not in settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"]
            assert not login_marker.exists()
            assert not compute_marker.exists()
            assert len(env.transport.submits) == 1

            # Dedicated scheduler-only TEST_ONLY path via HTTP, CLI and MCP.
            http_test = await client.post(
                "/v1/targets/site/sbatch-test",
                headers=alpaka,
                json={"queue": "q1", "environment": "dev"},
            )
            assert http_test.status == 200, await http_test.text()
            http_test_body = await http_test.json()
            assert http_test_body["status"] == "passed"
            assert http_test_body["submitted"] is False
            assert http_test_body["resources_allocated"] is False
            cli_test = await H.run_gatewayctl(
                base,
                "token-alpaka",
                path,
                "--json",
                "target-sbatch-test",
                "site",
                "--queue",
                "q1",
                "--environment",
                "dev",
            )
            assert cli_test.returncode == 0, cli_test.stderr
            cli_test_body = json.loads(cli_test.stdout)
            assert cli_test_body["submitted"] is False
            mcp_test = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_test",
                {"target": "site", "queue": "q1", "environment": "dev"},
            )
            assert mcp_test["submitted"] is False
            assert len(env.transport.test_calls) == 3
            assert len(env.transport.submits) == 1
            assert len(env.gw.job_store.scan()) == 1
            assert not login_marker.exists()
            assert not compute_marker.exists()
    finally:
        await env.gw.stop()

    # Shipped helper INSPECT/TEST_ONLY never run the provision bundle or build.
    bundle_dir = tmp_path / "bundle"
    shutil.copytree(D.BUNDLE_DIR, bundle_dir)
    marker = tmp_path / "validation-provision-called"
    (bundle_dir / "computemcp-provision.sh").write_text(
        f"#!/usr/bin/env bash\ntouch {marker}\nexit 0\n", encoding="utf-8"
    )
    (bundle_dir / "computemcp-provision.sh").chmod(0o755)
    tools_dir = tmp_path / "validation-tools"
    tools_dir.mkdir()
    sbatch_log = tmp_path / "validation-sbatch.log"
    for tool in ("sinfo", "sbatch", "srun", "squeue", "scancel", "sacct"):
        if tool == "sbatch":
            body = (
                "#!/bin/sh\n"
                f"printf '%s\\n' \"$*\" >> {sbatch_log}\n"
                "echo 'sbatch: Job validation passed (test-only)'\n"
                "exit 0\n"
            )
        else:
            body = "#!/bin/sh\nexit 0\n"
        D._write_tool(tools_dir / tool, body)
    inspect_result = D._helper_run(
        bundle_dir,
        tools_dir,
        {
            "protocol_version": 1,
            "request_id": "inspect-1",
            "op": "INSPECT",
            "kind": "partitions",
            "filters": {
                "partition": None,
                "queue": None,
                "managed_job_id": None,
                "scheduler_id": None,
            },
            "timeout_s": 5,
            "max_output_bytes": 10000,
        },
    )
    assert inspect_result["status"] == "ok", inspect_result
    test_result = D._helper_run(
        bundle_dir,
        tools_dir,
        {
            "protocol_version": 1,
            "request_id": "test-1",
            "op": "TEST_ONLY",
            "plan_digest": D.PLAN_DIGEST,
            "renderer_revision": "computemcp-slurm-renderer-v3",
            "sbatch_argv": list(D.TEST_ONLY_ARGV),
            "sbatch_script": base64.b64encode(b"#!/bin/bash\ntrue\n").decode(
                "ascii"
            ),
            "constraints": dict(D.TEST_CONSTRAINTS),
            "settings": {"COMPUTEMCP_SRUN_ARGS": ""},
        },
    )
    assert test_result["status"] == "ok", test_result
    assert test_result["code"] == "test_passed"
    assert not marker.exists()
    assert not (tmp_path / "storage").exists()
    sbatch_lines = sbatch_log.read_text(encoding="utf-8").splitlines()
    assert len(sbatch_lines) == 1
    assert "--test-only" in sbatch_lines[0]
    assert "--parsable" not in sbatch_lines[0]
    caps = subprocess.run(
        [sys.executable, str(bundle_dir / "computemcp-slurm-ops.py"), "--capabilities"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert caps.returncode == 0
    assert json.loads(caps.stdout)["environment_support"] is True

    # Distinct login/compute hooks apply only in their own stage with distinct
    # stage paths/build locations.
    plan_q1 = B._plan(cfg, queue="q1")
    tools = D._make_tools(tmp_path / "hooks-tools")
    env_q1, settings_q1, _state = D._env_for(
        target, plan_q1, tmp_path / "cfg", tools, job_id="job-hook"
    )
    login_marker.unlink(missing_ok=True)
    compute_marker.unlink(missing_ok=True)
    prepared = D._prepare(env_q1, tmp_path / "cfg", "job-hook")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = D._settings_path_from(prepared)
    assert login_marker.exists()
    assert not compute_marker.exists()
    settings_text = settings_file.read_text(encoding="utf-8")
    assert "COMPUTEMCP_PROVISION_ENV" in settings_text
    assert "COMPUTEMCP_COMPUTE_PROVISION_ENV" in settings_text
    roundtrip = subprocess.run(
        [
            "bash",
            "-c",
            f"source {settings_file}; printf '%s|%s' "
            '"$COMPUTEMCP_PROVISION_ENV" "$COMPUTEMCP_COMPUTE_PROVISION_ENV"',
        ],
        capture_output=True,
        text=True,
        timeout=30,
        env=env_q1,
    )
    assert roundtrip.returncode == 0, roundtrip.stderr
    login_val, compute_val = roundtrip.stdout.split("|", 1)
    assert "login-hook" in login_val and "compute-hook" not in login_val
    assert "compute-hook" in compute_val and "login-hook" not in compute_val
    plan_q2 = B._plan(cfg, queue="q2")
    env_q2, settings_q2, _state2 = D._env_for(
        target, plan_q2, tmp_path / "cfg", tools, job_id="job-q2"
    )
    assert settings_q2["COMPUTEMCP_IMAGE_DIR"] != settings_q1["COMPUTEMCP_IMAGE_DIR"]
    assert settings_q2["COMPUTEMCP_BUILD_LOCATION"] == "compute"
    assert "q2-login" in settings_q2["COMPUTEMCP_PROVISION_ENV"]
    assert "login-hook" not in settings_q2["COMPUTEMCP_PROVISION_ENV"]

    # job.sh applies the compute hook (not the login hook) on the compute node.
    job_bundle = tmp_path / "job-bundle"
    job_bundle.mkdir()
    D._write_tool(
        job_bundle / "computemcp-container.sh", "#!/usr/bin/env bash\nexit 1\n"
    )
    login_marker.unlink(missing_ok=True)
    job_settings = tmp_path / "job-settings"
    job_settings.write_text(
        settings_text.rstrip("\n")
        + f"\nexport COMPUTEMCP_BUNDLE_DIR={job_bundle}\n",
        encoding="utf-8",
    )
    job_env = dict(env_q1)
    job_env["SLURM_JOB_ID"] = "12345"
    ran = subprocess.run(
        ["bash", str(D.JOB), str(job_settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env=job_env,
        cwd=tmp_path,
    )
    assert ran.returncode != 0
    assert compute_marker.exists()
    assert not login_marker.exists()


# ---------------------------------------------------------------------------
# Account precedence and manifest binding
# ---------------------------------------------------------------------------


async def test_container_account_precedence_two_accounts_route_unchanged_fail_closed(
    tmp_path, monkeypatch
):
    path, cfg, target, tokens = _fixture(tmp_path / "cfg")
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            alpaka = Q.auth("token-alpaka")
            assert cfg.targets["site"].user == "site-login"

            # Two container accounts behind one route; route user unchanged.
            for queue_env, user, mode in (
                ("dev", "developer", "fakeroot"),
                ("bench", "runner", "clean"),
            ):
                resp = await client.post(
                    "/v1/targets/site/preview",
                    headers=alpaka,
                    json={"queue": "q1", "environment": queue_env},
                )
                assert resp.status == 200, await resp.text()
                body = await resp.json()
                assert body["root_mode"] == mode
                assert body["provision_env"]["COMPUTEMCP_SSH_USER"] == user
                assert "site-login" not in json.dumps(body)
                # CLI and MCP agree on the effective container identity.
                cli = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    path,
                    "--json",
                    "target-sbatch",
                    "site",
                    "--queue",
                    "q1",
                    "--environment",
                    queue_env,
                    "--dry-run",
                )
                assert cli.returncode == 0, cli.stderr
                cli_body = json.loads(cli.stdout)
                assert cli_body["provision_env"]["COMPUTEMCP_SSH_USER"] == user
                mcp = await H.mcp_call(
                    base,
                    "token-alpaka",
                    "computeMCP_job_preview",
                    {
                        "target": "site",
                        "queue": "q1",
                        "environment": queue_env,
                    },
                )
                assert mcp["provision_env"]["COMPUTEMCP_SSH_USER"] == user

            # Invalid/root container users fail at load.
            for bad_user in ("root", "Bad User", ""):
                bad_dir = tmp_path / f"bad-{bad_user or 'empty'}"
                bad_path = B._write_config(bad_dir, dev_user=bad_user)
                with pytest.raises(ConfigError):
                    load_config(
                        bad_path,
                        token_file=str(bad_dir / "tokens.toml"),
                    )

            # Precedence fallback: remove recipe container_user => target ubuntu.
            text = B._config_text(tmp_path / "target-fallback")
            text = text.replace('container_user = "developer"\n', "", 1)
            target_fb = tmp_path / "target-fallback"
            target_fb.mkdir(parents=True, exist_ok=True)
            B._write_config(target_fb)
            (target_fb / "config.toml").write_text(text, encoding="utf-8")
            cfg_fb = load_config(
                target_fb / "config.toml",
                token_file=str(target_fb / "tokens.toml"),
            )
            env_fb = await Q.open_qe_gateway(
                target_fb / "gw",
                config_path=target_fb / "config.toml",
                tokens_path=target_fb / "tokens.toml",
                target="site",
            )
            try:
                async with Q.running_client(env_fb.gw) as c2:
                    resp = await c2.post(
                        "/v1/targets/site/preview",
                        headers=alpaka,
                        json={"queue": "q1", "environment": "dev"},
                    )
                    assert resp.status == 200, await resp.text()
                    assert (
                        (await resp.json())["provision_env"][
                            "COMPUTEMCP_SSH_USER"
                        ]
                        == "ubuntu"
                    )
            finally:
                await env_fb.gw.stop()

            # Gateway trusted environment fallback when target user is absent.
            env_name_dir = tmp_path / "envname-fallback"
            env_name_dir.mkdir(parents=True, exist_ok=True)
            text2 = B._config_text(env_name_dir)
            text2 = text2.replace('container_user = "developer"\n', "", 1)
            text2 = text2.replace('container_user = "ubuntu"\n', "", 1)
            (env_name_dir / "config.toml").write_text(text2, encoding="utf-8")
            B._write_config(env_name_dir)
            (env_name_dir / "config.toml").write_text(text2, encoding="utf-8")
            monkeypatch.setenv("COMPUTEMCP_SSH_USER", "gwuser")
            load_config(
                env_name_dir / "config.toml",
                token_file=str(env_name_dir / "tokens.toml"),
            )
            env_name = await Q.open_qe_gateway(
                env_name_dir / "gw",
                config_path=env_name_dir / "config.toml",
                tokens_path=env_name_dir / "tokens.toml",
                target="site",
            )
            try:
                async with Q.running_client(env_name.gw) as c3:
                    resp = await c3.post(
                        "/v1/targets/site/preview",
                        headers=alpaka,
                        json={"queue": "q1", "environment": "dev"},
                    )
                    assert resp.status == 200, await resp.text()
                    assert (
                        (await resp.json())["provision_env"][
                            "COMPUTEMCP_SSH_USER"
                        ]
                        == "gwuser"
                    )
            finally:
                await env_name.gw.stop()
                monkeypatch.delenv("COMPUTEMCP_SSH_USER", raising=False)

            # Helper mismatch / missing manifest fails closed with no fallback.
            env.transport.fail_submit = ("rejected", "deployment_mismatch")
            rejected = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "bench",
                    "request_id": "mismatch-1",
                },
            )
            assert rejected.status == 502, await rejected.text()
            assert "deployment_mismatch" in await rejected.text()
            env.transport.fail_submit = ("rejected", "manifest_missing")
            missing = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "bench",
                    "request_id": "mismatch-2",
                },
            )
            assert missing.status == 502, await missing.text()
            assert "manifest_missing" in await missing.text()
            env.transport.fail_submit = None

            # Submit both accounts and verify frozen identities/settings.
            dev_sub = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "dev-1",
                },
            )
            assert dev_sub.status == 200, await dev_sub.text()
            dev_record = await dev_sub.json()
            dev_settings = env.transport.submit_settings[-1]
            assert dev_settings["COMPUTEMCP_SSH_USER"] == "developer"
            assert dev_settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
            bench_sub = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "bench",
                    "request_id": "bench-1",
                },
            )
            assert bench_sub.status == 200, await bench_sub.text()
            bench_record = await bench_sub.json()
            bench_settings = env.transport.submit_settings[-1]
            assert bench_settings["COMPUTEMCP_SSH_USER"] == "runner"
            assert bench_settings["COMPUTEMCP_ROOT_MODE"] == "clean"
            assert bench_settings["COMPUTEMCP_CLEAN_IMAGE"] == (
                str(tmp_path / "cfg" / "prepared" / "benchmark.sif")
            )
            assert bench_settings["COMPUTEMCP_IMAGE_DIGEST"].startswith("sha256:")

            # Reload changes the current account, but the old job reattaches
            # using its frozen original identity; new previews use the new one.
            reload_text = path.read_text(encoding="utf-8").replace(
                'container_user = "developer"', 'container_user = "newdev"'
            )
            path.write_text(reload_text, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            assert cfg.targets["site"].user == "site-login"
            stored = env.gw.job_store.load_record(dev_record["job_id"])
            assert (
                env.gw._reconstruct_managed_plan_from_record(stored) is None
            )
            attach_payload = await env.gw._managed_attach_dispatch(stored)
            assert attach_payload is not None
            attach_settings = env.transport.attach_calls[-1]["settings"]
            assert attach_settings["COMPUTEMCP_SSH_USER"] == "developer"
            assert attach_settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
            new_preview = await client.post(
                "/v1/targets/site/preview",
                headers=alpaka,
                json={"queue": "q1", "environment": "dev"},
            )
            assert new_preview.status == 200, await new_preview.text()
            assert (
                (await new_preview.json())["provision_env"][
                    "COMPUTEMCP_SSH_USER"
                ]
                == "newdev"
            )
            assert env.gw.config.targets["site"].user == "site-login"
            for job_data, account in (
                (dev_record, "developer"),
                (bench_record, "runner"),
            ):
                stored_job = env.gw.job_store.load_record(job_data["job_id"])
                dial = await env.gw._job_dial_target(stored_job)
                assert dial.container_user == account
                assert dial.host_key_sha256 == (
                    stored_job.deployment_identity["host_key_sha256"]
                )
                assert dial.host_key_check == "on"
                assert dial.known_hosts is None
                assert dial.user == "site-login"
                assert (
                    dial.route_host_key_sha256
                    == cfg.targets["site"].route_host_key_sha256
                )
            Q.assert_no_secrets(json.dumps(await new_preview.json()))
    finally:
        await env.gw.stop()

    # Real helper manifest/account mismatch and detach cleanup.
    fixture_dir = tmp_path / "helper"
    plan = B._plan(cfg, queue="q1")
    settings = environment_settings_for_plan(target, plan)
    wire_settings, _ = B._validated_settings(settings, job_id="job-1")
    wire_settings["COMPUTEMCP_CPUS_PER_NODE"] = "24"
    wire_settings["COMPUTEMCP_MEMORY_PER_NODE_MIB"] = "64000"
    fixture_dir.mkdir(parents=True, exist_ok=True)
    layout, manifest_payload = D._write_manifest_for_settings(
        fixture_dir,
        target,
        plan,
        wire_settings,
        client="alpaka",
        kind="private",
    )
    bundle_dir, tools, provision_log, sbatch_log = D._helper_bundle(
        fixture_dir
    )
    submitted = D._helper_run(
        bundle_dir,
        tools,
        D._submit_request(bundle_dir, wire_settings, "job-1"),
    )
    assert submitted["status"] == "ok", submitted
    assert submitted["code"] == "submitted"
    assert D._provision_log(provision_log) == ["ACTION prepare"]
    assert len(sbatch_log.read_text().splitlines()) == 1

    def attach(request_id, settings_obj):
        return D._helper_run(
            bundle_dir,
            tools,
            {
                "protocol_version": 1,
                "request_id": request_id,
                "op": "ATTACH",
                "plan_digest": D.PLAN_DIGEST,
                "managed_job_id": "job-1",
                "scheduler_id": "9001",
                "rounded_walltime_minutes": 10,
                "settings": settings_obj,
                "settings_path": (
                    f"{settings_obj['COMPUTEMCP_STATE_DIR']}/srun-"
                    f"{settings_obj['COMPUTEMCP_SYSTEM']}.settings"
                ),
                "timeout_s": 30,
            },
        )

    attached = attach("attach-ok", wire_settings)
    assert attached["status"] == "ok", attached
    assert attached["code"] == "attached"
    tampered = dict(manifest_payload)
    tampered["container_user"] = "ubuntu"
    Path(layout.manifest_path).write_text(
        json.dumps(tampered, sort_keys=True) + "\n", encoding="utf-8"
    )
    mismatched = attach("attach-tampered", wire_settings)
    assert mismatched["status"] == "unavailable", mismatched
    assert mismatched["code"] == "deployment_mismatch"
    Path(layout.manifest_path).write_text(
        json.dumps(manifest_payload, sort_keys=True) + "\n", encoding="utf-8"
    )
    other_account = dict(wire_settings)
    other_account["COMPUTEMCP_SSH_USER"] = "runner"
    account_mismatch = attach("attach-account", other_account)
    assert account_mismatch["status"] == "unavailable", account_mismatch
    assert account_mismatch["code"] == "deployment_mismatch"
    Path(layout.manifest_path).unlink()
    detached = D._helper_run(
        bundle_dir,
        tools,
        {
            "protocol_version": 1,
            "request_id": "detach-1",
            "op": "DETACH",
            "plan_digest": D.PLAN_DIGEST,
            "managed_job_id": "job-1",
            "scheduler_id": "9001",
            "settings": wire_settings,
            "settings_path": (
                f"{wire_settings['COMPUTEMCP_STATE_DIR']}/srun-site.settings"
            ),
            "timeout_s": 30,
        },
    )
    assert detached["status"] == "ok", detached
    assert "ACTION detach" in D._provision_log(provision_log)
    assert D._provision_log(provision_log).count("ACTION attach") == 1


# ---------------------------------------------------------------------------
# home_base, clean_home, shared, traversal and rebuild
# ---------------------------------------------------------------------------


async def test_home_base_clean_home_shared_clean_home_traversal_rebuild(
    tmp_path,
):
    path, cfg, target, tokens = _fixture(tmp_path / "cfg")
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=Q.QETransport(),
    )
    tools = D._make_tools(tmp_path / "tools")
    try:
        async with Q.running_client(env.gw) as client:
            alpaka = Q.auth("token-alpaka")
            submit = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "clean_home": "benchmarks/run-42",
                    "request_id": "home-a",
                },
            )
            assert submit.status == 200, await submit.text()
            settings = env.transport.submit_settings[-1]
            expected_base = (
                tmp_path / "cfg" / "homes" / "site" / "queues" / "q1" / "environments" / "dev"
            )
            assert settings["COMPUTEMCP_HOME_BASE"] == str(expected_base)
            assert settings["COMPUTEMCP_CLEAN_HOME"] == "benchmarks/run-42"
            assert "/agents/alpaka/" in settings["COMPUTEMCP_WRITABLE_SANDBOX_DIR"]
            assert settings["COMPUTEMCP_ENVIRONMENT_DIR"].endswith(
                "/site/queues/q1/environments/dev"
            )
            env_a = _shell_env_from_settings(settings, tools, tmp_path)
            prepared = D._prepare(env_a, tmp_path / "cfg", "home-a")
            assert prepared.returncode == 0, prepared.stderr
            settings_file = D._settings_path_from(prepared)
            resolved = subprocess.run(
                [
                    "bash",
                    "-c",
                    f"source {settings_file}; printf '%s' \"$COMPUTEMCP_HOST_HOME\"",
                ],
                capture_output=True,
                text=True,
                timeout=30,
                env=env_a,
            )
            assert resolved.returncode == 0, resolved.stderr
            home_path = Path(resolved.stdout)
            assert home_path == (
                expected_base
                / "agents"
                / "alpaka"
                / "benchmarks"
                / "run-42"
            ).resolve()
            assert home_path.is_dir()
            assert (home_path.stat().st_mode & 0o777) == 0o700
            assert "developer" not in str(home_path)
            (home_path / "data.txt").write_text("persistent\n", encoding="utf-8")

            started = D._start_container(settings_file, env_a, tmp_path / "cfg")
            assert started.returncode == 0, started.stderr
            try:
                log_text = tools["log"].read_text(encoding="utf-8")
                start_line = [
                    line
                    for line in log_text.splitlines()
                    if "instance start" in line
                ][-1]
                assert f"{home_path}:/home/developer" in start_line
                assert f"{home_path}:/root" in start_line
            finally:
                D._kill_banner(settings_file.parent)

            # Separate client has a distinct client-keyed home/writable root.
            restricted = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-restricted"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "clean_home": "benchmarks/run-42",
                    "request_id": "home-b",
                },
            )
            assert restricted.status == 200, await restricted.text()
            restricted_settings = env.transport.submit_settings[-1]
            assert "/agents/restricted/" in restricted_settings[
                "COMPUTEMCP_WRITABLE_SANDBOX_DIR"
            ]
            env_b = _shell_env_from_settings(
                restricted_settings, tools, tmp_path
            )
            prepared_b = D._prepare(env_b, tmp_path / "cfg", "home-b")
            assert prepared_b.returncode == 0, prepared_b.stderr
            resolved_b = subprocess.run(
                [
                    "bash",
                    "-c",
                    f"source {D._settings_path_from(prepared_b)}; "
                    'printf \'%s\' "$COMPUTEMCP_HOST_HOME"',
                ],
                capture_output=True,
                text=True,
                timeout=30,
                env=env_b,
            )
            home_b = Path(resolved_b.stdout)
            assert home_b == (
                expected_base
                / "agents"
                / "restricted"
                / "benchmarks"
                / "run-42"
            ).resolve()
            assert not (home_b / "data.txt").exists()

            # Same environment name on another queue has a separate home base.
            q2 = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q2",
                    "environment": "dev",
                    "request_id": "home-q2",
                },
            )
            assert q2.status == 200, await q2.text()
            q2_settings = env.transport.submit_settings[-1]
            assert q2_settings["COMPUTEMCP_HOME_BASE"] == str(
                tmp_path
                / "cfg"
                / "homes"
                / "site"
                / "queues"
                / "q2"
                / "environments"
                / "dev"
            )
            assert q2_settings["COMPUTEMCP_HOME_BASE"] != settings[
                "COMPUTEMCP_HOME_BASE"
            ]

            # Traversal clean_home is rejected before shell use (or by shell).
            for bad_home in ("../escape", "a/../../escape"):
                resp = await client.post(
                    "/v1/targets/site/preview",
                    headers=alpaka,
                    json={
                        "queue": "q1",
                        "environment": "dev",
                        "clean_home": bad_home,
                    },
                )
                assert resp.status in (200, 400, 422)
                if resp.status == 200:
                    bad_settings = env.transport.submit_settings[-1]
                else:
                    bad_settings = dict(settings)
            traversal_env, _, _ = D._env_for(
                target,
                B._plan(cfg, queue="q1"),
                tmp_path / "cfg",
                tools,
                job_id="home-trav",
                clean_home="../escape",
            )
            traversal = D._prepare(traversal_env, tmp_path / "cfg", "home-trav")
            assert traversal.returncode != 0

            # Shared layout uses home_base/shared and rejects clean_home.
            shared_layout = environment_deployment_layout(
                target, "q1", "dev", principal="alpaka", kind="shared"
            )
            assert shared_layout.shared_home == str(
                expected_base / "shared"
            )
            assert shared_layout.private_sandbox is None
            shared_env, _shared_settings, _ = D._env_for(
                target,
                B._plan(cfg, queue="q1"),
                tmp_path / "cfg",
                tools,
                job_id="home-shared",
                kind="shared",
            )
            shared_prepared = D._prepare(
                shared_env, tmp_path / "cfg", "home-shared"
            )
            assert shared_prepared.returncode == 0, shared_prepared.stderr
            shared_file = D._settings_path_from(shared_prepared)
            shared_home = subprocess.run(
                [
                    "bash",
                    "-c",
                    f"source {shared_file}; printf '%s' \"$COMPUTEMCP_HOST_HOME\"",
                ],
                capture_output=True,
                text=True,
                timeout=30,
                env=shared_env,
            )
            assert Path(shared_home.stdout) == (expected_base / "shared").resolve()
            bad_shared = D._prepare(
                {**shared_env, "COMPUTEMCP_CLEAN_HOME": "x"},
                tmp_path / "cfg",
                "home-shared-bad",
            )
            assert bad_shared.returncode != 0

            # Symlink escape is rejected.
            outside = tmp_path / "outside"
            outside.mkdir()
            link_parent = expected_base / "agents" / "alpaka"
            link_parent.mkdir(parents=True, exist_ok=True)
            (link_parent / "link").symlink_to(outside, target_is_directory=True)
            symlink_env, _, _ = D._env_for(
                target,
                B._plan(cfg, queue="q1"),
                tmp_path / "cfg",
                tools,
                job_id="home-link",
                clean_home="link",
            )
            symlink = D._prepare(symlink_env, tmp_path / "cfg", "home-link")
            assert symlink.returncode != 0
            assert "symlink" in symlink.stderr.lower()

            # Rebuild keeps persistent home data under the same home path.
            for record in env.gw.job_store.scan():
                env.gw.job_store.record_terminal(
                    record.job_id, "cleanup-1"
                )
            rebuild_text = B._config_text(
                tmp_path / "cfg", dev_image="docker://ubuntu:24.04-v2"
            )
            path.write_text(rebuild_text, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            rebuild_submit = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "clean_home": "benchmarks/run-42",
                    "request_id": "home-a2",
                },
            )
            assert rebuild_submit.status == 200, await rebuild_submit.text()
            settings2 = env.transport.submit_settings[-1]
            assert (
                settings2["COMPUTEMCP_IMAGE_DIR"]
                != settings["COMPUTEMCP_IMAGE_DIR"]
            )
            assert settings2["COMPUTEMCP_HOME_BASE"] == settings[
                "COMPUTEMCP_HOME_BASE"
            ]
            env_a2 = _shell_env_from_settings(settings2, tools, tmp_path)
            prepared2 = D._prepare(env_a2, tmp_path / "cfg", "home-a2")
            assert prepared2.returncode == 0, prepared2.stderr
            assert (home_path / "data.txt").read_text(
                encoding="utf-8"
            ) == "persistent\n"
    finally:
        await env.gw.stop()

    # Fallback without explicit home_base uses a safe sibling root outside
    # the storage/environment tree.
    fallback_dir = tmp_path / "fallback"
    fallback_text = B._config_text(fallback_dir).replace(
        f'home_base = "{fallback_dir / "homes"}"\n', ""
    )
    fallback_dir.mkdir(parents=True, exist_ok=True)
    fallback_path = B._write_config(fallback_dir)
    fallback_path.write_text(fallback_text, encoding="utf-8")
    fallback_tokens = fallback_dir / "tokens.toml"
    env_fb = await Q.open_qe_gateway(
        fallback_dir / "gw",
        config_path=fallback_path,
        tokens_path=fallback_tokens,
        target="site",
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env_fb.gw) as client:
            submit = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "clean_home": "run-1",
                    "request_id": "home-fallback",
                },
            )
            assert submit.status == 200, await submit.text()
            fallback_settings = env_fb.transport.submit_settings[-1]
            assert fallback_settings["COMPUTEMCP_HOME_BASE"] == str(
                fallback_dir
                / "storage-homes"
                / "site"
                / "queues"
                / "q1"
                / "environments"
                / "dev"
            )
    finally:
        await env_fb.gw.stop()


# ---------------------------------------------------------------------------
# Clean vs fakeroot, digest and isolation
# ---------------------------------------------------------------------------


async def test_clean_fakeroot_override_digest_immutable_isolation_concurrency(
    tmp_path,
):
    path, cfg, target, tokens = _fixture(tmp_path / "cfg")
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            alpaka = Q.auth("token-alpaka")

            for queue_env, user, mode in (
                ("dev", "developer", "fakeroot"),
                ("bench", "runner", "clean"),
            ):
                # HTTP, CLI and MCP all expose the fixed mode.
                resp = await client.post(
                    "/v1/targets/site/preview",
                    headers=alpaka,
                    json={"queue": "q1", "environment": queue_env},
                )
                assert resp.status == 200, await resp.text()
                body = await resp.json()
                assert body["root_mode"] == mode
                assert body["provision_env"]["COMPUTEMCP_ROOT_MODE"] == mode
                cli = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    path,
                    "--json",
                    "target-sbatch",
                    "site",
                    "--queue",
                    "q1",
                    "--environment",
                    queue_env,
                    "--dry-run",
                )
                assert cli.returncode == 0, cli.stderr
                assert json.loads(cli.stdout)["root_mode"] == mode
                mcp = await H.mcp_call(
                    base,
                    "token-alpaka",
                    "computeMCP_job_preview",
                    {
                        "target": "site",
                        "queue": "q1",
                        "environment": queue_env,
                    },
                )
                assert mcp["root_mode"] == mode

                # Conflicting root_mode override fails across all surfaces.
                override = "clean" if mode == "fakeroot" else "fakeroot"
                http_bad = await client.post(
                    "/v1/targets/site/preview",
                    headers=alpaka,
                    json={
                        "queue": "q1",
                        "environment": queue_env,
                        "root_mode": override,
                    },
                )
                assert http_bad.status == 422, await http_bad.text()
                assert (await http_bad.json())["code"] == "plan_invalid"
                cli_bad = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    path,
                    "target-sbatch",
                    "site",
                    "--queue",
                    "q1",
                    "--environment",
                    queue_env,
                    "--root-mode",
                    override,
                    "--dry-run",
                )
                assert cli_bad.returncode != 0
                assert "plan_invalid" in cli_bad.stderr
                mcp_bad = await H.mcp_call_error(
                    base,
                    "token-alpaka",
                    "computeMCP_job_start",
                    {
                        "target": "site",
                        "kind": "private",
                        "queue": "q1",
                        "environment": queue_env,
                        "root_mode": override,
                        "request_id": f"override-{queue_env}",
                    },
                )
                assert "plan_invalid" in str(mcp_bad)
                assert env.transport.submits == []

            # Helper rejection (missing manifest / mismatched SIF) fails closed
            # and never retries as a downgraded mode.
            env.transport.fail_submit = ("rejected", "deployment_mismatch")
            rejected = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "bench",
                    "request_id": "clean-mismatch",
                },
            )
            assert rejected.status == 502, await rejected.text()
            assert "deployment_mismatch" in await rejected.text()
            env.transport.fail_submit = None
            assert len(env.transport.submits) == 1

            clean_submit = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "bench",
                    "request_id": "clean-ok",
                },
            )
            assert clean_submit.status == 200, await clean_submit.text()
            clean_settings = env.transport.submit_settings[-1]
            assert clean_settings["COMPUTEMCP_ROOT_MODE"] == "clean"
            assert clean_settings["COMPUTEMCP_SSH_USER"] == "runner"
            assert clean_settings["COMPUTEMCP_CLEAN_IMAGE"].endswith(
                "/prepared/benchmark.sif"
            )
            assert clean_settings["COMPUTEMCP_IMAGE_DIGEST"].startswith("sha256:")
            fakeroot_submit = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "fake-ok",
                },
            )
            assert fakeroot_submit.status == 200, await fakeroot_submit.text()
            fake_settings = env.transport.submit_settings[-1]
            assert fake_settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
            assert fake_settings["COMPUTEMCP_CLEAN_IMAGE"] == ""
            assert fake_settings["COMPUTEMCP_IMAGE_DIGEST"] == ""
            assert fake_settings["COMPUTEMCP_IMAGE"].startswith("docker://")
    finally:
        await env.gw.stop()

    # Shipped shell helpers: fakeroot private isolation, immutable template and
    # concurrent-writer lock.
    tools = D._make_tools(tmp_path / "shell")
    plan_dev = B._plan(cfg, queue="q1", environment="dev")
    env_a, settings_a, _ = D._env_for(
        target,
        plan_dev,
        tmp_path / "shell",
        tools,
        job_id="fake-a",
        client="alpaka",
    )
    prep_a = D._prepare(env_a, tmp_path / "shell", "fake-a")
    assert prep_a.returncode == 0, prep_a.stderr
    settings_file_a = D._settings_path_from(prep_a)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    template = Path(layout.sandbox_template)
    writable_a = Path(layout.private_sandbox)
    manifest = Path(layout.manifest_path)
    assert template.is_dir() and writable_a.is_dir() and manifest.is_file()
    manifest_before = manifest.read_bytes()
    template_before = (template / "etc/passwd").read_bytes()
    (writable_a / "etc/agent-marker").write_text("A\n", encoding="utf-8")
    env_b, settings_b, _ = D._env_for(
        target,
        plan_dev,
        tmp_path / "shell",
        tools,
        job_id="fake-b",
        client="restricted",
    )
    prep_b = D._prepare(env_b, tmp_path / "shell", "fake-b")
    assert prep_b.returncode == 0, prep_b.stderr
    settings_file_b = D._settings_path_from(prep_b)
    layout_b = environment_deployment_layout(
        target, "q1", "dev", principal="restricted"
    )
    writable_b = Path(layout_b.private_sandbox)
    assert writable_a != writable_b
    assert not (writable_b / "etc/agent-marker").exists()
    assert not (template / "etc/agent-marker").exists()
    assert (writable_a / "etc/agent-marker").exists()
    assert manifest.read_bytes() == manifest_before
    assert (template / "etc/passwd").read_bytes() == template_before
    builds = [
        line
        for line in tools["log"].read_text().splitlines()
        if line.startswith("apptainer build")
    ]
    assert len(builds) == 1

    lock_path = Path(str(writable_a) + ".lock")
    lock_file = open(lock_path, "a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        refused = D._start_container(
            settings_file_a, env_a, tmp_path / "shell"
        )
        assert refused.returncode == 75, (refused.returncode, refused.stderr)
        assert "already in use" in refused.stderr
        started_b = D._start_container(
            settings_file_b, env_b, tmp_path / "shell"
        )
        assert started_b.returncode == 0, started_b.stderr
        D._kill_banner(settings_file_b.parent)
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()
    started_a = D._start_container(settings_file_a, env_a, tmp_path / "shell")
    assert started_a.returncode == 0, started_a.stderr
    D._kill_banner(settings_file_a.parent)
    arch = D._start_container(
        settings_file_a,
        env_a,
        tmp_path / "shell",
        overrides={
            "COMPUTEMCP_ARCHITECTURE": "aarch64",
            "COMPUTEMCP_NODE_ARCH": "x86_64",
        },
    )
    assert arch.returncode != 0
    assert "architecture" in arch.stderr.lower()

    # Clean SIF strictness: immutable materialized base, no writable sandbox,
    # missing/wrong digest fails closed, base unchanged and no downgrade.
    plan_clean = B._plan(cfg, queue="q1", environment="bench")
    env_c, settings_c, _ = D._env_for(
        target,
        plan_clean,
        tmp_path / "shell",
        tools,
        job_id="clean-1",
        client="alpaka",
    )
    builds_before = len(
        [
            line
            for line in tools["log"].read_text().splitlines()
            if line.startswith("apptainer build")
        ]
    )
    prep_c = D._prepare(env_c, tmp_path / "shell", "clean-1")
    assert prep_c.returncode == 0, prep_c.stderr
    settings_file_c = D._settings_path_from(prep_c)
    clean_layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    base_sif = Path(clean_layout.clean_image_target)
    manifest_c = Path(clean_layout.manifest_path)
    writable_c = clean_layout.private_sandbox
    source = Path(settings_c["COMPUTEMCP_CLEAN_IMAGE"])
    assert base_sif.is_file()
    assert base_sif.read_bytes() == source.read_bytes()
    assert (base_sif.stat().st_mode & 0o777) == 0o444
    manifest_payload = json.loads(manifest_c.read_text(encoding="utf-8"))
    assert manifest_payload["root_mode"] == "clean"
    assert manifest_payload["container_user"] == "runner"
    assert manifest_payload["image_digest"] == settings_c[
        "COMPUTEMCP_IMAGE_DIGEST"
    ]
    assert writable_c is None or not Path(writable_c).exists()
    builds_after = len(
        [
            line
            for line in tools["log"].read_text().splitlines()
            if line.startswith("apptainer build")
        ]
    )
    assert builds_after == builds_before
    base_bytes = base_sif.read_bytes()
    base_mtime = base_sif.stat().st_mtime_ns
    started_c = D._start_container(
        settings_file_c, env_c, tmp_path / "shell"
    )
    assert started_c.returncode == 0, started_c.stderr
    try:
        start_line = [
            line
            for line in tools["log"].read_text().splitlines()
            if "instance start" in line
        ][-1]
        assert "--writable-tmpfs" in start_line
        assert "--fakeroot" in start_line
        assert " --writable " not in start_line
        assert f"{clean_layout.clean_image_target}" in start_line
        assert f"{clean_layout.private_home}:/home/runner" in start_line
    finally:
        D._kill_banner(settings_file_c.parent)
    assert base_sif.read_bytes() == base_bytes
    assert base_sif.stat().st_mtime_ns == base_mtime

    source.write_bytes(b"tampered clean sif\n")
    env_wrong, _, _ = D._env_for(
        target,
        plan_clean,
        tmp_path / "shell",
        tools,
        job_id="clean-wrong",
        client="restricted",
    )
    wrong = D._prepare(env_wrong, tmp_path / "shell", "clean-wrong")
    assert wrong.returncode != 0
    assert "digest mismatch" in wrong.stderr.lower()
    source.unlink()
    missing = D._prepare(env_wrong, tmp_path / "shell", "clean-missing")
    assert missing.returncode != 0
    assert "missing" in missing.stderr.lower()
    source.write_bytes(base_bytes)
    os.chmod(base_sif, 0o644)
    base_sif.write_bytes(base_bytes + b"tamper")
    os.chmod(base_sif, 0o444)
    tampered_base = D._prepare(env_wrong, tmp_path / "shell", "clean-base")
    assert tampered_base.returncode != 0
    assert base_sif.read_bytes() == base_bytes + b"tamper"
    source.write_bytes(base_bytes)
    os.chmod(base_sif, 0o644)
    base_sif.write_bytes(base_bytes)
    os.chmod(base_sif, 0o444)
    no_digest = dict(B._validated_settings(settings_c, job_id="clean-1")[0])
    no_digest["COMPUTEMCP_IMAGE_DIGEST"] = ""
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=no_digest,
            settings_path=(
                f"{no_digest['COMPUTEMCP_STATE_DIR']}/srun-site.settings"
            ),
            managed_job_id="clean-1",
        )



# ---------------------------------------------------------------------------
# Job dial target, pending pin binding and route-cluster drift
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["direct", "mux"])
@pytest.mark.parametrize("policy_line", ["explicit-off", "default-off"])
async def test_job_dial_target_host_key_off_skips_verification_and_stays_frozen(
    tmp_path, monkeypatch, mode, policy_line
):
    path, cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="off",
        target_pin=False,
        local_dev_pin=False,
    )
    text = path.read_text(encoding="utf-8")
    if policy_line == "default-off":
        text = text.replace('host_key_check = "off"\n', "", 1)
    text = text.replace(
        "[targets.site]\n",
        '[targets.site]\nhost_key_algorithms = ["ssh-ed25519"]\n',
        1,
    )
    path.write_text(text, encoding="utf-8")
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    calls = _capture_final_ssh_connector(monkeypatch)
    route_pin = cfg.targets["site"].route_host_key_sha256
    try:
        if mode == "mux":
            env.gw.runtimes["site"].tunnel.mux = _FakeMux()
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": f"host-key-off-{policy_line}",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert record.state == jobcore.READY
            assert record.deployment_identity["host_key_sha256"] is None
            assert record.deployment_identity["host_key_check"] == "off"

            dial = await env.gw._job_dial_target(record)
            assert dial.host_key_check == "off"
            assert dial.host_key_sha256 is None
            assert dial.known_hosts is None
            assert dial.host_key_algorithms == ("ssh-ed25519",)
            assert dial.user == "site-login"
            assert dial.route_host_key_sha256 == route_pin

            await env.gw._job_connection(record)
            captured = calls[-1]
            assert captured["username"] == "developer"
            assert captured["pin"] is None
            assert captured["accept_any"] is True
            assert captured["name"] == "site"
            await env.gw.backend.disconnect_job(job_id)

            # A later target policy change cannot retroactively make the
            # admitted off job verify or make an on job skip verification.
            changed = path.read_text(encoding="utf-8")
            if 'host_key_check = "off"' in changed:
                changed = changed.replace(
                    'host_key_check = "off"',
                    'host_key_check = "on"',
                    1,
                )
            else:
                changed = changed.replace(
                    "[targets.site]\n",
                    '[targets.site]\nhost_key_check = "on"\n',
                    1,
                )
            path.write_text(changed, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            frozen = env.gw.job_store.load_record(job_id)
            frozen_dial = await env.gw._job_dial_target(frozen)
            assert frozen_dial.host_key_check == "off"
            assert frozen_dial.host_key_sha256 is None
            assert frozen_dial.known_hosts is None
    finally:
        await env.gw.stop()


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_job_dial_target_explicit_environment_pin_wins_over_target_off(
    tmp_path, monkeypatch, mode
):
    path, cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="off",
        target_pin=False,
        local_dev_pin=True,
    )
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    calls = _capture_final_ssh_connector(monkeypatch)
    try:
        if mode == "mux":
            env.gw.runtimes["site"].tunnel.mux = _FakeMux()
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "pin-wins-over-off",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert record.deployment_identity["host_key_sha256"] == B.PIN_A
            assert record.deployment_identity["host_key_check"] == "off"
            dial = await env.gw._job_dial_target(record)
            assert dial.host_key_check == "on"
            assert dial.host_key_sha256 == B.PIN_A
            assert dial.known_hosts is None
            await env.gw._job_connection(record)
            captured = calls[-1]
            assert captured["pin"] == _norm_pin(B.PIN_A)
            assert captured["accept_any"] is False
            await env.gw.backend.disconnect_job(job_id)
    finally:
        await env.gw.stop()


async def test_agent_only_job_keeps_the_key_its_submission_provisioned(tmp_path):
    path, _cfg, _target, tokens = _fixture(tmp_path / "cfg", host_key_check="off")
    text, count = re.subn(
        r'^client_key = .*$', 'agent_path = "/run/agent.sock"',
        path.read_text(encoding="utf-8"), count=1, flags=re.MULTILINE,
    )
    assert count == 1
    path.write_text(text, encoding="utf-8")
    env = await Q.open_qe_gateway(
        tmp_path / "cfg", config_path=path, tokens_path=tokens, target="site",
        transport=_BindingQETransport(),
    )
    submitted, later = (asyncssh.generate_private_key("ssh-ed25519") for _ in range(2))
    login = {}
    env.gw.runtimes["site"].tunnel.connection = SimpleNamespace(get_extra_info=login.get)

    async def submit(client, request_id):
        return await client.post(
            "/v1/targets/site/sbatch",
            headers=Q.auth("token-alpaka"),
            json={"queue": "q1", "environment": "dev", "request_id": request_id},
        )

    try:
        async with Q.running_client(env.gw) as client:
            # No accepted key: nothing to authorize in the container.
            refused = await submit(client, "no-key")
            assert refused.status != 200
            assert "managed_settings_invalid" in await refused.text()

            login["agent_public_key"] = submitted
            resp = await submit(client, "with-key")
            assert resp.status == 200, await resp.text()
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record((await resp.json())["job_id"])
            assert record.settings["COMPUTEMCP_SSH_PUBLIC_KEY"] == (
                submitted.export_public_key().decode().strip()
            )

            login["agent_public_key"] = later
            dial = await env.gw._job_dial_target(record)
            assert dial.client_key_sha256 == submitted.get_fingerprint()

            # A selected key that the job does not authorize is no fallback.
            targets = env.gw.config.targets
            env.gw.config = dataclasses.replace(
                env.gw.config,
                targets={
                    **targets,
                    "site": dataclasses.replace(
                        targets["site"], client_key_sha256=later.get_fingerprint()
                    ),
                },
            )
            with pytest.raises(JobNotReady, match="identity_mismatch"):
                await env.gw._job_dial_target(record)
    finally:
        await env.gw.stop()


async def test_job_dial_target_explicit_on_without_pin_stays_pending_trust(
    tmp_path,
):
    path, _cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="on",
        target_pin=False,
        local_dev_pin=False,
    )
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "explicit-on-no-pin",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert "host_key_check" not in record.deployment_identity
            with pytest.raises(JobNotReady) as excinfo:
                await env.gw._job_dial_target(record)
            assert excinfo.value.state == "pending_trust"
    finally:
        await env.gw.stop()


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_job_dial_target_captures_final_ssh_username_direct_mux_reload_evict_reconnect(
    tmp_path, monkeypatch, mode
):
    path, cfg, _target, tokens = _fixture(tmp_path / "cfg")
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    calls = _capture_final_ssh_connector(monkeypatch)
    route_pin = cfg.targets["site"].route_host_key_sha256
    try:
        if mode == "mux":
            env.gw.runtimes["site"].tunnel.mux = _FakeMux()
        async with Q.running_client(env.gw) as client:
            async def submit(environment, request_id):
                resp = await client.post(
                    "/v1/targets/site/sbatch",
                    headers=Q.auth("token-alpaka"),
                    json={
                        "queue": "q1",
                        "environment": environment,
                        "request_id": request_id,
                    },
                )
                assert resp.status == 200, await resp.text()
                job_id = (await resp.json())["job_id"]
                await env.gw.poll_jobs_once()
                record = env.gw.job_store.load_record(job_id)
                assert record.state == jobcore.READY
                return record

            dev = await submit("dev", "dial-dev")
            bench = await submit("bench", "dial-bench")

            async def dial(record, *, username, pin):
                await env.gw._job_connection(record)
                captured = calls[-1]
                assert captured["username"] == username
                assert captured["pin"] == _norm_pin(pin)
                assert captured["accept_any"] is False
                assert captured["name"] == "site"
                # Route login identity is never replaced by the job account.
                assert env.gw.config.targets["site"].user == "site-login"
                assert (
                    env.gw.config.targets["site"].route_host_key_sha256
                    == route_pin
                )
                assert record.deployment_identity["container_user"] == username
                assert record.deployment_identity["host_key_sha256"] == pin
                await env.gw.backend.disconnect_job(record.job_id)

            await dial(dev, username="developer", pin=B.PIN_A)
            # Cache eviction + reconnect of the same job keeps its frozen
            # account and pin.
            await dial(dev, username="developer", pin=B.PIN_A)
            await dial(bench, username="runner", pin=B.PIN_B)

            # Reload changes the current dev account; the old job keeps its
            # frozen identity and a newly submitted job uses the new one.
            old_identity = dict(dev.deployment_identity)
            reload_text = (
                path.read_text(encoding="utf-8")
                .replace('container_user = "developer"', 'container_user = "newdev"')
                .replace("max-jobs = 2", "max-jobs = 3")
            )
            path.write_text(reload_text, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            old_after_reload = env.gw.job_store.load_record(dev.job_id)
            assert old_after_reload.deployment_identity == old_identity
            await dial(old_after_reload, username="developer", pin=B.PIN_A)
            new_dev = await submit("dev", "dial-new-dev")
            assert new_dev.job_id != dev.job_id
            assert new_dev.deployment_identity["container_user"] == "newdev"
            assert new_dev.recipe_build_revision != dev.recipe_build_revision
            await dial(new_dev, username="newdev", pin=B.PIN_A)

            # Restart over the same state root: the old job still resolves to
            # its original frozen account/pin without resubmission.
            env2 = await Q.open_qe_gateway(
                tmp_path / "cfg",
                config_path=path,
                tokens_path=tokens,
                target="site",
                transport=_BindingQETransport(),
            )
            try:
                env2.transport.observe_calls.clear()
                if mode == "mux":
                    env2.gw.runtimes["site"].tunnel.mux = _FakeMux()
                restarted = env2.gw.job_store.load_record(dev.job_id)
                await env2.gw._job_connection(restarted)
                captured = calls[-1]
                assert captured["username"] == "developer"
                assert captured["pin"] == _norm_pin(B.PIN_A)
                assert env2.transport.submits == []
                assert env2.transport.observe_calls == []
                await env2.gw.backend.disconnect_job(dev.job_id)
            finally:
                await env2.gw.stop()
    finally:
        await env.gw.stop()


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_pending_trust_job_refused_then_operator_binds_once_direct_mux_restart(
    tmp_path, mode
):
    path, cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="accept-new",
        target_pin=False,
        local_dev_pin=False,
        accept_new_env_pin=True,
    )
    fingerprint = "SHA256:" + "E" * 43
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    backend_calls, disconnected = _install_backend_spies(env.gw)
    try:
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "pending-trust",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert record.state == jobcore.READY
            assert record.deployment_identity["host_key_sha256"] is None
            # Scheduler-running and endpoint-published are distinct from
            # authenticated-ready; access is refused pending the pin.
            readiness = jobcore.job_readiness(record)
            assert readiness.scheduler_running is True
            assert readiness.endpoint_published is True
            assert readiness.authenticated_ready is False
            with pytest.raises(JobNotReady) as excinfo:
                await env.gw._job_connection(record)
            assert excinfo.value.state == "pending_trust"
            assert backend_calls == []

            before_config = path.read_text(encoding="utf-8")
            agent = env.gw.auth.authenticate_bearer("Bearer token-alpaka")
            with pytest.raises(HostKeyError):
                await env.gw.adopt_pending_job_host_key(
                    "site",
                    "q1",
                    "dev",
                    job_id,
                    fingerprint,
                    client=agent,
                )
            assert path.read_text(encoding="utf-8") == before_config
            assert env.gw.job_store.load_record(
                job_id
            ).deployment_identity["host_key_sha256"] is None

            if mode == "mux":
                env.gw.runtimes["site"].tunnel.mux = _FakeMux()
            updated = await env.gw.adopt_pending_job_host_key(
                "site",
                "q1",
                "dev",
                job_id,
                fingerprint,
                client=_admin_client(env.gw),
            )
            assert updated.deployment_identity["host_key_sha256"] == fingerprint
            assert updated.deployment_binding_digest.startswith("sha256:")
            assert updated.host_key_adopted_fingerprint == fingerprint
            assert updated.revision > record.revision
            assert updated.auth_verified is False
            assert updated.settings["COMPUTEMCP_SSH_USER"] == "developer"
            assert path.read_text(encoding="utf-8").count(fingerprint) == 1
            assert cfg.targets["site"].host_key_sha256 is None
            assert disconnected == [job_id]
            assert transport.submits and len(transport.submits) == 1
            assert transport.cancel_calls == []

            # Same job connects without resubmission using the bound pin/account.
            await env.gw._job_connection(updated)
            call = backend_calls[-1]
            assert call["target"].container_user == "developer"
            assert call["target"].host_key_sha256 == fingerprint
            assert call["target"].host_key_check == "on"
            assert call["target"].known_hosts is None
            assert call["target"].user == "site-login"
            assert call["target"].route_host_key_sha256 == (
                cfg.targets["site"].route_host_key_sha256
            )
            after_dial = env.gw.job_store.load_record(job_id)
            assert after_dial.auth_verified is True
            assert jobcore.job_readiness(after_dial).authenticated_ready is True
            assert len(transport.submits) == 1
            await env.gw.backend.disconnect_job(job_id)

            # Restart over the same durable state keeps the bound identity;
            # retry is idempotent for the same fingerprint and conflicts on a
            # different one.
            env2 = await Q.open_qe_gateway(
                tmp_path / "cfg",
                config_path=path,
                tokens_path=tokens,
                target="site",
                transport=_BindingQETransport(),
            )
            backend_calls2, _ = _install_backend_spies(env2.gw)
            try:
                if mode == "mux":
                    env2.gw.runtimes["site"].tunnel.mux = _FakeMux()
                persisted = env2.gw.job_store.load_record(job_id)
                assert persisted.deployment_identity["host_key_sha256"] == fingerprint
                await env2.gw._job_connection(persisted)
                assert backend_calls2[-1]["target"].container_user == "developer"
                assert backend_calls2[-1]["target"].host_key_sha256 == fingerprint
                assert env2.transport.submits == []
                retried = await env2.gw.adopt_pending_job_host_key(
                    "site",
                    "q1",
                    "dev",
                    job_id,
                    fingerprint,
                    client=_admin_client(env2.gw),
                )
                assert retried.deployment_identity["host_key_sha256"] == fingerprint
                assert path.read_text(encoding="utf-8").count(fingerprint) == 1
                with pytest.raises(jobcore.ManagedBindingError) as exc:
                    await env2.gw.adopt_pending_job_host_key(
                        "site",
                        "q1",
                        "dev",
                        job_id,
                        "SHA256:" + "F" * 43,
                        client=_admin_client(env2.gw),
                    )
                assert exc.value.code == "binding_conflict"
                await env2.gw.backend.disconnect_job(job_id)
            finally:
                await env2.gw.stop()
    finally:
        await env.gw.stop()


async def test_pending_pin_binding_exact_generation_stale_conflict_rejected(
    tmp_path,
):
    path, cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="accept-new",
        target_pin=False,
        local_dev_pin=False,
        accept_new_env_pin=True,
    )
    fingerprint = "SHA256:" + "E" * 43
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "stale-pending",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            before = path.read_text(encoding="utf-8")

            # Changed config generation (different container_user) is stale
            # evidence: refuse without committing the pin.
            stale_text = before.replace(
                'container_user = "developer"', 'container_user = "newdev"'
            )
            path.write_text(stale_text, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            with pytest.raises(jobcore.ManagedBindingError) as exc:
                await env.gw.adopt_pending_job_host_key(
                    "site",
                    "q1",
                    "dev",
                    job_id,
                    fingerprint,
                    client=_admin_client(env.gw),
                )
            assert exc.value.code == "stale_generation"
            assert fingerprint not in path.read_text(encoding="utf-8")
            assert env.gw.job_store.load_record(
                job_id
            ).deployment_identity["host_key_sha256"] is None

            # A conflicting configured environment pin is refused as well.
            conflict_dir = tmp_path / "conflict"
            cpath, ccfg, _ctarget, ctokens = _fixture(
                conflict_dir,
                host_key_check="accept-new",
                target_pin=False,
                local_dev_pin=False,
                accept_new_env_pin=True,
            )
            env2 = await Q.open_qe_gateway(
                conflict_dir,
                config_path=cpath,
                tokens_path=ctokens,
                target="site",
                transport=_BindingQETransport(),
            )
            try:
                async with Q.running_client(env2.gw) as client2:
                    resp2 = await client2.post(
                        "/v1/targets/site/sbatch",
                        headers=Q.auth("token-alpaka"),
                        json={
                            "queue": "q1",
                            "environment": "dev",
                            "request_id": "conflict-pending",
                        },
                    )
                    assert resp2.status == 200, await resp2.text()
                    job2 = (await resp2.json())["job_id"]
                    await env2.gw.poll_jobs_once()
                    assert env2.gw.job_store.load_record(job2).state == jobcore.READY
                    # Rewrite the same config with a different configured pin.
                    B._write_config(
                        conflict_dir,
                        host_key_check="accept-new",
                        target_pin=False,
                        local_dev_pin=True,
                    )
                    await env2.gw.apply_config(
                        load_config(cpath, token_file=str(ctokens))
                    )
                    with pytest.raises(jobcore.ManagedBindingError) as exc2:
                        await env2.gw.adopt_pending_job_host_key(
                            "site",
                            "q1",
                            "dev",
                            job2,
                            fingerprint,
                            client=_admin_client(env2.gw),
                        )
                    assert exc2.value.code == "binding_conflict"
                    assert fingerprint not in cpath.read_text(encoding="utf-8")
                    assert env2.gw.job_store.load_record(
                        job2
                    ).deployment_identity["host_key_sha256"] is None
            finally:
                await env2.gw.stop()
    finally:
        await env.gw.stop()


async def test_pending_adoption_rejects_stale_record_cluster_without_writes(
    tmp_path,
):
    path, _cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="accept-new",
        target_pin=False,
        local_dev_pin=False,
        accept_new_env_pin=True,
    )
    _set_route_cluster(path, "testcluster")
    fingerprint = "SHA256:" + "E" * 43
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "cluster-mismatch-pending",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert record.state == jobcore.READY
            assert record.cluster == "testcluster"
            assert record.deployment_identity["host_key_sha256"] is None

            def _stale_cluster(current):
                current.cluster = "foreign-cluster"
                return current

            stale_update = env.gw.job_store.mutate_record(
                job_id,
                expected_revision=record.revision,
                mutate=_stale_cluster,
            )
            assert stale_update.applied
            assert stale_update.record.cluster == "foreign-cluster"

            record_path = env.gw.job_store.job_dir(job_id) / "job.json"
            before_config = path.read_bytes()
            before_record = record_path.read_bytes()
            with pytest.raises(jobcore.ManagedBindingError) as exc:
                await env.gw.adopt_pending_job_host_key(
                    "site",
                    "q1",
                    "dev",
                    job_id,
                    fingerprint,
                    client=_admin_client(env.gw),
                )
            assert exc.value.code == "cluster_mismatch"
            assert path.read_bytes() == before_config
            assert record_path.read_bytes() == before_record
            assert fingerprint.encode() not in before_config
            unchanged = env.gw.job_store.load_record(job_id)
            assert unchanged.deployment_identity["host_key_sha256"] is None
            assert unchanged.host_key_adopted_fingerprint is None
            assert unchanged.cluster == "foreign-cluster"
            assert transport.cancel_calls == []
            observation = await env.gw._managed_observe_dispatch(unchanged)
            assert observation.code == "cluster_mismatch"
    finally:
        await env.gw.stop()


@pytest.mark.parametrize("frozen_cluster", ["testcluster", None])
async def test_pending_adoption_matching_or_absent_record_cluster_succeeds(
    tmp_path, frozen_cluster
):
    path, _cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="accept-new",
        target_pin=False,
        local_dev_pin=False,
        accept_new_env_pin=True,
    )
    _set_route_cluster(path, "testcluster")
    fingerprint = "SHA256:" + "E" * 43
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    backend_calls, _disconnected = _install_backend_spies(env.gw)
    try:
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "cluster-compatible-pending",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert record.state == jobcore.READY
            assert record.cluster == "testcluster"
            if frozen_cluster is None:
                def _absent_cluster(current):
                    current.cluster = None
                    return current

                dropped = env.gw.job_store.mutate_record(
                    job_id,
                    expected_revision=record.revision,
                    mutate=_absent_cluster,
                )
                assert dropped.applied
                record = dropped.record
                assert record.cluster is None
            else:
                assert record.cluster == frozen_cluster

            env.gw.runtimes["site"].tunnel.mux = _FakeMux()
            bound = await env.gw.adopt_pending_job_host_key(
                "site",
                "q1",
                "dev",
                job_id,
                fingerprint,
                client=_admin_client(env.gw),
            )
            assert bound.deployment_identity["host_key_sha256"] == fingerprint
            assert bound.host_key_adopted_fingerprint == fingerprint
            assert bound.cluster == record.cluster
            assert path.read_text(encoding="utf-8").count(fingerprint) == 1
            assert env.cfg.targets["site"].host_key_sha256 is None
            await env.gw._job_connection(bound)
            call = backend_calls[-1]
            assert call["target"].container_user == "developer"
            assert call["target"].host_key_sha256 == fingerprint
            dialed = env.gw.job_store.load_record(job_id)
            assert dialed.auth_verified is True
            assert jobcore.job_readiness(dialed).authenticated_ready is True
            assert len(transport.submits) == 1
            await env.gw.backend.disconnect_job(job_id)
    finally:
        await env.gw.stop()


async def test_pending_adoption_route_cluster_stale_and_conflict_intact(
    tmp_path,
):
    path, _cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="accept-new",
        target_pin=False,
        local_dev_pin=False,
        accept_new_env_pin=True,
    )
    _set_route_cluster(path, "testcluster")
    fingerprint = "SHA256:" + "E" * 43
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "cluster-stale-conflict",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert record.state == jobcore.READY
            assert record.cluster == "testcluster"
            record_path = env.gw.job_store.job_dir(job_id) / "job.json"
            original_config = path.read_text(encoding="utf-8")

            stale_config = original_config.replace(
                'container_user = "developer"', 'container_user = "newdev"'
            )
            path.write_text(stale_config, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            record_before = record_path.read_bytes()
            with pytest.raises(jobcore.ManagedBindingError) as exc:
                await env.gw.adopt_pending_job_host_key(
                    "site",
                    "q1",
                    "dev",
                    job_id,
                    fingerprint,
                    client=_admin_client(env.gw),
                )
            assert exc.value.code == "stale_generation"
            assert path.read_text(encoding="utf-8") == stale_config
            assert fingerprint not in stale_config
            assert record_path.read_bytes() == record_before

            dev_env_marker = (
                '[targets.site.queues.q1.environments.dev]\n'
                'architecture = "x86_64"\n'
            )
            assert dev_env_marker in original_config
            conflict_config = original_config.replace(
                dev_env_marker,
                dev_env_marker + f'host_key_sha256 = "{Q.PIN_A}"\n',
                1,
            )
            path.write_text(conflict_config, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            record_before = record_path.read_bytes()
            with pytest.raises(jobcore.ManagedBindingError) as exc2:
                await env.gw.adopt_pending_job_host_key(
                    "site",
                    "q1",
                    "dev",
                    job_id,
                    fingerprint,
                    client=_admin_client(env.gw),
                )
            assert exc2.value.code == "binding_conflict"
            assert path.read_text(encoding="utf-8") == conflict_config
            assert fingerprint not in conflict_config
            assert record_path.read_bytes() == record_before
            assert env.gw.job_store.load_record(
                job_id
            ).deployment_identity["host_key_sha256"] is None
    finally:
        await env.gw.stop()


async def test_route_cluster_drift_fails_closed_on_dial_and_attach(
    tmp_path,
):
    path, _cfg, _target, tokens = _fixture(
        tmp_path / "cfg",
        host_key_check="accept-new",
        target_pin=False,
        local_dev_pin=False,
        accept_new_env_pin=True,
    )
    _set_route_cluster(path, "testcluster")
    fingerprint = "SHA256:" + "E" * 43
    transport = _BindingQETransport()
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=path,
        tokens_path=tokens,
        target="site",
        transport=transport,
    )
    backend_calls, _disconnected = _install_backend_spies(env.gw)
    try:
        async with Q.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "cluster-drift-dial",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            await env.gw.poll_jobs_once()
            record = env.gw.job_store.load_record(job_id)
            assert record.state == jobcore.READY
            assert record.cluster == "testcluster"
            env.gw.runtimes["site"].tunnel.mux = _FakeMux()
            bound = await env.gw.adopt_pending_job_host_key(
                "site",
                "q1",
                "dev",
                job_id,
                fingerprint,
                client=_admin_client(env.gw),
            )
            assert bound.cluster == "testcluster"
            assert bound.deployment_identity["host_key_sha256"] == fingerprint
            await env.gw._job_connection(bound)
            assert backend_calls[-1]["target"].host_key_sha256 == fingerprint
            await env.gw.backend.disconnect_job(job_id)

            original_config = path.read_text(encoding="utf-8")
            assert '[targets.site]\ncluster_id = "testcluster"\n' in original_config
            record_path = env.gw.job_store.job_dir(job_id) / "job.json"
            attach_before = len(transport.attach_calls)
            submit_before = len(transport.submits)
            backend_before = len(backend_calls)
            drifted_config = original_config.replace(
                'cluster_id = "testcluster"', 'cluster_id = "drifted-cluster"', 1
            )
            path.write_text(drifted_config, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            drift_record = env.gw.job_store.load_record(job_id)
            drifted_bytes = path.read_bytes()
            record_bytes = record_path.read_bytes()

            with pytest.raises(JobNotReady) as exc:
                await env.gw._job_dial_target(drift_record)
            assert exc.value.state == "cluster_mismatch"
            with pytest.raises(JobNotReady) as exc2:
                await env.gw._job_connection(drift_record)
            assert exc2.value.state == "cluster_mismatch"
            with pytest.raises(JobNotReady) as exc3:
                await env.gw._job_connection_provider("site", job_id)
            assert exc3.value.state == "cluster_mismatch"
            exec_resp = await client.post(
                "/v1/exec",
                headers=Q.auth("token-alpaka"),
                json={
                    "target": "site",
                    "job_id": job_id,
                    "command": "true",
                },
            )
            assert exec_resp.status == 409
            assert "cluster_mismatch" in await exec_resp.text()
            assert await env.gw._managed_attach_dispatch(drift_record) is None

            assert path.read_bytes() == drifted_bytes
            assert record_path.read_bytes() == record_bytes
            assert fingerprint in path.read_text(encoding="utf-8")
            assert len(transport.attach_calls) == attach_before
            assert len(transport.submits) == submit_before
            assert len(backend_calls) == backend_before
            assert transport.cancel_calls == []
            unchanged = env.gw.job_store.load_record(job_id)
            assert unchanged.cluster == "testcluster"
            assert unchanged.deployment_identity["host_key_sha256"] == fingerprint

            # Restoring the matching route cluster makes the same job dialable
            # again; the failed drift attempts wrote nothing.
            path.write_text(original_config, encoding="utf-8")
            await env.gw.apply_config(
                load_config(path, token_file=str(tokens))
            )
            restored = env.gw.job_store.load_record(job_id)
            restored_target = await env.gw._job_dial_target(restored)
            assert restored_target.host_key_sha256 == fingerprint
            await env.gw._job_connection(restored)
            assert len(backend_calls) == backend_before + 1
            await env.gw.backend.disconnect_job(job_id)
    finally:
        await env.gw.stop()
