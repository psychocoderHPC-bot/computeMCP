# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Managed-lifecycle alignment for the integration test suite.

Covers the managed canonical binding, typed SUBMIT/ATTACH/DETACH over direct
and mux sessions, job-scoped exec/PTY/files on a real in-process container,
restart/reattach from the persisted binding, fail-closed incomplete
settings/bindings, manifest ATTACH/DETACH capabilities and detach ownership.

Acceptance IDs: P02, P03, Q03, Q04, T01, T02, T04, D02, D04.
"""

from __future__ import annotations

import base64
import copy
import json
import re
import stat
from pathlib import Path
from types import SimpleNamespace

import asyncssh
import pytest

from compute_mcp import jobs as jobs_mod
from compute_mcp.bundle import (
    SlurmOpsTransport,
    load_bundle_manifest,
)
from compute_mcp.session_markers import make_marker
from compute_mcp.config import ConfigError, parse_config
from compute_mcp.gateway import Gateway
from compute_mcp.slurm_policy import ResourceVector

import i1_helpers as H


# ---------------------------------------------------------------------------
# Local in-process container (exec + PTY + SFTP) used only on loopback
# ---------------------------------------------------------------------------


class _ContainerServer(asyncssh.SSHServer):
    def __init__(self) -> None:
        self.commands: list[str] = []

    def begin_auth(self, username: str) -> bool:
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username: str, key) -> bool:
        return True


def _bootstrap_session_token(command: str) -> str | None:
    """Return the marker token when *command* starts the marker bash shell.

    The SSH session bootstrap ships its POSIX script as a base64 payload
    inside a ``/bin/sh -c`` wrapper, so the marker bytes only appear after
    decoding the payload.  Other exec commands return ``None``.
    """
    match = re.search(r" sh '([A-Za-z0-9+/=]+)'$", command)
    if match is None:
        return None
    try:
        script = base64.b64decode(match.group(1), validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return None
    if (
        "COMPUTEMCP_RC" not in script
        or '--rcfile /dev/fd/3 -i' not in script
        or "6973;" not in script
    ):
        return None
    token = re.search(r"6973;([0-9A-Za-z_-]+);B", script)
    return token.group(1) if token is not None else None


async def _start_container(tmp_path: Path, files: dict | None = None):
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_key_path = tmp_path / "container_host_key"
    host_key.write_private_key(str(host_key_path))
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key_path = tmp_path / "container_client_key"
    client_key.write_private_key(str(client_key_path))
    client_key_path.with_name(client_key_path.name + ".pub").write_text(
        client_key.export_public_key().decode(), encoding="utf-8"
    )
    root = tmp_path / "container-root"
    root.mkdir()
    for name, content in (files or {}).items():
        path = root / name.lstrip("/")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    state = {"commands": []}

    async def process_factory(process):
        command = process.command
        token = (
            _bootstrap_session_token(command)
            if isinstance(command, str)
            else None
        )
        if command is not None and token is None:
            state["commands"].append(command)
            process.stdout.write(f"M:{command}\n".encode())
            process.exit(0)
            return
        if token is not None:
            process.stdout.write(
                make_marker(token, "I") + make_marker(token, "D", 0)
            )
        else:
            process.stdout.write(b"ready\n")
        while True:
            data = await process.stdin.read(65536)
            if not data:
                break
            if token is not None and (b"\n" in data or b"\r" in data):
                process.stdout.write(make_marker(token, "B"))
                process.stdout.write(data)
                process.stdout.write(make_marker(token, "D", 0))
            else:
                process.stdout.write(data)

    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[str(host_key_path)],
        server_factory=lambda: _ContainerServer(),
        process_factory=process_factory,
        sftp_factory=lambda chan: asyncssh.SFTPServer(
            chan, chroot=str(root).encode()
        ),
        encoding=None,
    )
    return SimpleNamespace(
        server=server,
        port=server.get_port(),
        root=root,
        state=state,
        host_key_pin=host_key.get_fingerprint("sha256"),
        client_key_path=client_key_path,
        host_key_path=host_key_path,
    )


def _container_raw(
    tmp_path: Path,
    container,
    *,
    storage_root: Path | str | None = None,
) -> dict:
    raw = H.managed_raw(storage_root if storage_root is not None else tmp_path)
    target = raw["targets"]["rosi"]
    target["client_key"] = str(container.client_key_path)
    target["host_key_sha256"] = container.host_key_pin
    target["host_key_algorithms"] = ["ssh-ed25519"]
    for queue in target["queues"].values():
        for environment in queue.get("environments", {}).values():
            environment["host_key_sha256"] = container.host_key_pin
    return raw


# ---------------------------------------------------------------------------
# Real bundled helper copy with a stub login provision script
# ---------------------------------------------------------------------------


class _LegacySpy:
    def __init__(self) -> None:
        self.calls = 0

    async def attach(self, record):
        self.calls += 1
        return None

    async def detach(self, record):
        self.calls += 1
        return None

    async def find_by_token(self, token):
        self.calls += 1
        return None


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_managed_submit_attach_exec_pty_files_detach_cancel(
    tmp_path, mode
):
    container = await _start_container(tmp_path, {"/greet.txt": b"hello"})
    raw = _container_raw(tmp_path, container)
    env = await H.open_managed(
        tmp_path, raw=raw, mode=mode, tunnel_mux=False
    )
    try:
        env.helper.set_result(
            "ATTACH",
            status="ok",
            code="attached",
            records=[
                {
                    "managed_job_id": "job-x",
                    "scheduler_id": "55555",
                    "node": "127.0.0.1",
                    "relay_endpoint": "127.0.0.1:43210",
                    "container_endpoint": f"127.0.0.1:{container.port}",
                }
            ],
        )
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": f"lifecycle-{mode}"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            job_id = job["job_id"]
            assert job["state"] == "pending"
            assert env.helper.submission_requests == 1
            assert env.helper.real_submissions == 1
            record = env.gw.job_store.load_record(job_id)
            assert record.has_managed_binding is True
            assert record.settings_path == (
                f"{tmp_path}/rosi/state/jobs/{job_id}/srun-rosi.settings"
            )
            assert record.settings["COMPUTEMCP_STORAGE_ROOT"] == str(tmp_path)
            assert not any(
                arg.split("=", 1)[0] == "--comment"
                for arg in record.rendered_sbatch_argv
            )
            assert (
                f"--job-name={jobs_mod.managed_job_name(job_id)}"
                in record.rendered_sbatch_argv
            )
            assert "--parsable" in record.rendered_sbatch_argv
            assert "--test-only" not in record.rendered_sbatch_argv

            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    H.managed_binding_row(
                        record,
                        scheduler_id=record.slurm_job_id,
                        state="RUNNING",
                        partition=record.partition,
                    )
                ],
            )
            await env.gw.poll_jobs_once()
            ready = env.gw.job_store.load_record(job_id)
            assert ready.state == jobs_mod.READY
            assert ready.charged is True
            assert ready.node == "127.0.0.1"
            assert ready.relay_endpoint == "127.0.0.1:43210"
            assert ready.container_endpoint == (
                f"127.0.0.1:{container.port}"
            )
            attach = [
                r for r in env.helper.requests if r.get("op") == "ATTACH"
            ][-1]
            assert attach["managed_job_id"] == job_id
            assert attach["scheduler_id"] == "55555"
            assert attach["settings_path"] == record.settings_path
            assert (
                attach["settings"]["COMPUTEMCP_STORAGE_ROOT"]
                == str(tmp_path)
            )

            # exec uses the job-scoped container connection.
            resp = await client.post(
                "/v1/exec",
                headers=headers,
                json={
                    "target": "rosi",
                    "job_id": job_id,
                    "command": "whoami",
                },
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["stdout"] == "M:whoami\n"

            # PTY is scoped to the same job connection.
            resp = await client.post(
                "/v1/sessions",
                headers=headers,
                json={"target": "rosi", "job_id": job_id},
            )
            assert resp.status == 200, await resp.text()
            sid = (await resp.json())["session_id"]
            resp = await client.post(
                f"/v1/sessions/{sid}/write",
                headers=headers,
                json={"data": "echo managed\n"},
            )
            assert resp.status == 200, await resp.text()
            resp = await client.post(
                f"/v1/sessions/{sid}/read",
                headers=headers,
                json={"wait": 0.2},
            )
            assert resp.status == 200, await resp.text()
            assert "echo managed" in (await resp.json())["data"]
            await client.delete(f"/v1/sessions/{sid}", headers=headers)

            # Files are scoped to the job's container root.
            resp = await client.get(
                "/v1/files/read",
                headers=headers,
                params={
                    "target": "rosi",
                    "job_id": job_id,
                    "path": "/greet.txt",
                },
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["content"] == "hello"
            resp = await client.put(
                "/v1/files/upload",
                headers=headers,
                params={
                    "target": "rosi",
                    "job_id": job_id,
                    "path": "/written.txt",
                },
                data=b"managed",
            )
            assert resp.status == 200, await resp.text()
            assert (container.root / "written.txt").read_bytes() == b"managed"

            # Foreign client sees the private job as unknown on every route.
            other = H.auth(H.B_TOKEN)
            for response in (
                await client.get(f"/v1/jobs/{job_id}", headers=other),
                await client.post(
                    "/v1/exec",
                    headers=other,
                    json={
                        "target": "rosi",
                        "job_id": job_id,
                        "command": "id",
                    },
                ),
                await client.get(
                    "/v1/files/read",
                    headers=other,
                    params={
                        "target": "rosi",
                        "job_id": job_id,
                        "path": "/greet.txt",
                    },
                ),
                await client.post(
                    f"/v1/jobs/{job_id}/detach", headers=other
                ),
            ):
                assert response.status == 404, await response.text()

            # Detach route: owner and admin succeed; never cancels the job.
            detaches_before = sum(
                1 for r in env.helper.requests if r.get("op") == "DETACH"
            )
            resp = await client.post(
                f"/v1/jobs/{job_id}/detach", headers=headers
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "ready"
            resp = await client.post(
                f"/v1/jobs/{job_id}/detach",
                headers=H.auth(H.ADMIN_TOKEN),
            )
            assert resp.status == 200, await resp.text()
            assert (
                sum(
                    1
                    for r in env.helper.requests
                    if r.get("op") == "DETACH"
                )
                == detaches_before + 2
            )
            assert not [
                r for r in env.helper.requests if r.get("op") == "CANCEL"
            ]
            assert env.gw.job_store.load_record(job_id).charged is True

            # Explicit cancel invokes exactly one typed CANCEL; no duplicate
            # submit occurs.
            resp = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=headers
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "stopping"
            assert env.helper.submission_requests == 1
            assert (
                sum(
                    1
                    for r in env.helper.requests
                    if r.get("op") == "CANCEL"
                )
                == 1
            )
            assert env.harness.second_session_detected is False
            assert env.harness.violations == []
            env.harness.assert_clean()
    finally:
        await env.gw.stop()
        await env.harness.close()
        container.server.close()
        await container.server.wait_closed()


async def test_real_helper_submit_prepare_settings_attach_files_detach_cancel(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    H.default_fake_slurm_partitions(fake_slurm)
    tools_dir = H.make_clean_tools(tmp_path, fake_slurm)
    container = await _start_container(tmp_path, {"/greet.txt": b"real"})
    bundle_dir = H.make_managed_bundle_with_stub(tmp_path, container.port)
    raw = _container_raw(
        tmp_path, container, storage_root=tmp_path / "store"
    )
    import getpass

    target = raw["targets"]["rosi"]
    target["user"] = getpass.getuser()
    target["bundle"]["deploy-dir"] = str(bundle_dir)
    target["job_transport"] = "direct"
    cfg = parse_config(raw)
    runner = H.LocalHelperRunner(cwd=bundle_dir)
    transport = SlurmOpsTransport(
        cfg.targets["rosi"],
        helper_runner=runner,
        deploy_dir=str(bundle_dir),
        tools_dir=str(tools_dir),
        timeout=30.0,
    )
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
    )

    async def opener(target_cfg, route, factor=None, generation=0):
        return H.ManagedTunnel(
            mux=None, route=route, deploy_dir=str(bundle_dir)
        )

    gw.route_opener = opener
    await gw.open_target("rosi")
    provision_log = tmp_path / "provision.log"
    try:
        async with H.running_client(gw) as client:
            headers = H.auth(H.A_TOKEN)
            fake_slurm.forbid_real_submissions()
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            tested = await resp.json()
            assert tested["status"] == "passed", tested
            assert tested["submitted"] is False
            assert fake_slurm.test_only_calls == 1
            assert fake_slurm.real_submissions == 0
            # TEST_ONLY never prepares managed settings; it carries only the
            # bounded operator srun carrier (no settings_path, no placement).
            assert H.provision_actions(provision_log) == []
            test_reqs = [
                json.loads(call["stdin"])
                for call in runner.calls
                if json.loads(call["stdin"]).get("op") == "TEST_ONLY"
            ]
            assert len(test_reqs) == 1
            assert set(test_reqs[0]) == {
                "protocol_version",
                "request_id",
                "op",
                "plan_digest",
                "renderer_revision",
                "sbatch_argv",
                "sbatch_script",
                "constraints",
                "settings",
            }
            assert set(test_reqs[0]["settings"]) == {"COMPUTEMCP_SRUN_ARGS"}
            assert all(
                not arg.startswith(
                    ("--constraint=", "--exclude=", "--nodelist=")
                )
                for arg in test_reqs[0]["settings"][
                    "COMPUTEMCP_SRUN_ARGS"
                ].split("\n")
                if arg
            )
            assert "settings_path" not in test_reqs[0]

            fake_slurm.forbid_real_submissions(False)
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "lifecycle-real"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            job_id = job["job_id"]
            assert job["state"] == "pending"
            assert fake_slurm.real_submissions == 1
            record = gw.job_store.load_record(job_id)
            assert record.has_managed_binding is True
            assert record.settings_path == (
                f"{tmp_path}/store/rosi/state/jobs/{job_id}"
                "/srun-rosi.settings"
            )
            settings_file = Path(record.settings_path)
            assert settings_file.is_file()
            assert stat.S_IMODE(settings_file.stat().st_mode) == 0o600
            assert settings_file.read_text(encoding="utf-8").splitlines()[
                0
            ].startswith(
                f"# computeMCP per-job settings for job {job_id} ("
            )
            assert (
                record.settings["COMPUTEMCP_STORAGE_ROOT"]
                == str(tmp_path / "store")
            )
            assert not any(
                arg.split("=", 1)[0] == "--comment"
                for arg in record.rendered_sbatch_argv
            )
            assert (
                f"--job-name={jobs_mod.managed_job_name(job_id)}"
                in record.rendered_sbatch_argv
            )
            assert "--parsable" in record.rendered_sbatch_argv
            assert "--test-only" not in record.rendered_sbatch_argv

            real = [
                r for r in fake_slurm.records("sbatch") if not r.test_only
            ]
            assert len(real) == 1
            assert real[0].has_flag("--parsable")
            assert not any(
                arg.split("=", 1)[0] == "--comment" for arg in real[0].argv
            )
            assert (
                f"--job-name={jobs_mod.managed_job_name(job_id)}" in real[0].argv
            )
            assert "--test-only" not in real[0].argv
            assert not real[0].has_flag("--wrap")
            cluster_state = fake_slurm.read_state()
            scheduler_key = record.slurm_job_id.split(";")[0]
            scheduler_job = cluster_state["jobs"][scheduler_key]
            assert scheduler_job.get("comment") in (None, "")
            assert scheduler_job["name"] == jobs_mod.managed_job_name(job_id)
            assert H.provision_actions(provision_log) == ["prepare"]

            # Observe RUNNING and attach via the real bundled helper.
            result = fake_slurm.run(
                "slurmctl", "set-state", scheduler_key, "RUNNING"
            )
            assert result.returncode == 0, result.stderr
            await gw.poll_jobs_once()
            ready = gw.job_store.load_record(job_id)
            assert ready.state == jobs_mod.READY
            assert ready.charged is True
            assert ready.node == "127.0.0.1"
            assert ready.relay_endpoint == "127.0.0.1:43210"
            assert ready.container_endpoint == (
                f"127.0.0.1:{container.port}"
            )
            assert H.provision_actions(provision_log) == [
                "prepare",
                "attach",
            ]

            resp = await client.post(
                "/v1/exec",
                headers=headers,
                json={
                    "target": "rosi",
                    "job_id": job_id,
                    "command": "whoami",
                },
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["stdout"] == "M:whoami\n"
            resp = await client.get(
                "/v1/files/read",
                headers=headers,
                params={
                    "target": "rosi",
                    "job_id": job_id,
                    "path": "/greet.txt",
                },
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["content"] == "real"

            # Detach through the owner route; never scancel.
            resp = await client.post(
                f"/v1/jobs/{job_id}/detach", headers=headers
            )
            assert resp.status == 200, await resp.text()
            assert H.provision_actions(provision_log) == [
                "prepare",
                "attach",
                "detach",
            ]
            assert fake_slurm.count("scancel") == 0

            resp = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=headers
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "stopping"
            assert fake_slurm.count("scancel") == 1
            assert fake_slurm.real_submissions == 1
            fake_slurm.run(
                "slurmctl", "set-state", scheduler_key, "COMPLETED"
            )
            await gw.poll_jobs_once()
            terminal = gw.job_store.load_record(job_id)
            assert terminal.state == jobs_mod.TERMINAL
            assert terminal.charged is False
            assert fake_slurm.real_submissions == 1
    finally:
        await gw.stop()
        container.server.close()
        await container.server.wait_closed()


async def test_real_helper_insecure_settings_rejected_without_sbatch(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    H.default_fake_slurm_partitions(fake_slurm)
    tools_dir = H.make_clean_tools(tmp_path, fake_slurm)
    container = await _start_container(tmp_path)
    bundle_dir = H.make_managed_bundle_with_stub(
        tmp_path, container.port, insecure_settings=True
    )
    raw = _container_raw(
        tmp_path, container, storage_root=tmp_path / "store"
    )
    raw["targets"]["rosi"]["bundle"]["deploy-dir"] = str(bundle_dir)
    raw["targets"]["rosi"]["job_transport"] = "direct"
    cfg = parse_config(raw)
    runner = H.LocalHelperRunner(cwd=bundle_dir)
    transport = SlurmOpsTransport(
        cfg.targets["rosi"],
        helper_runner=runner,
        deploy_dir=str(bundle_dir),
        tools_dir=str(tools_dir),
        timeout=30.0,
    )
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
    )

    async def opener(target_cfg, route, factor=None, generation=0):
        return H.ManagedTunnel(
            mux=None, route=route, deploy_dir=str(bundle_dir)
        )

    gw.route_opener = opener
    await gw.open_target("rosi")
    try:
        async with H.running_client(gw) as client:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "request_id": "lifecycle-insecure"},
            )
            assert resp.status == 502, await resp.text()
            assert "settings_insecure" in await resp.text()
            assert fake_slurm.real_submissions == 0
            assert [
                r for r in fake_slurm.records("sbatch") if not r.test_only
            ] == []
            assert H.provision_actions(tmp_path / "provision.log") == [
                "prepare"
            ]
    finally:
        await gw.stop()
        container.server.close()
        await container.server.wait_closed()


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_managed_restart_reattaches_via_persisted_binding(
    tmp_path, mode
):
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 2
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(
        tmp_path,
        raw=raw,
        config_path=config_path,
        mode=mode,
        state_name="state",
    )
    job_id = None
    settings_path = None
    settings = None
    generation = None
    try:
        async with H.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={
                    "queue": "short",
                    "request_id": f"lifecycle-restart-{mode}",
                },
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
        submitted_record = env.gw.job_store.load_record(job_id)
        env.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[
                H.managed_binding_row(
                    submitted_record,
                    scheduler_id=submitted_record.slurm_job_id,
                    state="RUNNING",
                    partition=submitted_record.partition,
                )
            ],
        )
        await env.gw.poll_jobs_once()
        ready = env.gw.job_store.load_record(job_id)
        assert ready.state == jobs_mod.READY
        assert ready.charged is True
        assert env.helper.submission_requests == 1
        generation = ready.generation
        settings_path = ready.settings_path
        settings = dict(ready.settings)
    finally:
        await env.gw.stop()
        await env.harness.close()

    env2 = await H.open_managed(
        tmp_path,
        raw=raw,
        config_path=config_path,
        mode=mode,
        state_name="state",
    )
    try:
        reloaded = env2.gw.job_store.load_record(job_id)
        assert reloaded.state == jobs_mod.READY
        assert reloaded.charged is True
        assert reloaded.owner_client_id == "A"
        assert reloaded.generation > generation
        assert reloaded.settings_path == settings_path
        assert reloaded.settings == settings
        assert env2.helper.submission_requests == 0
        assert env2.helper.real_submissions == 0
        attach_reqs = [
            r for r in env2.helper.requests if r.get("op") == "ATTACH"
        ]
        assert len(attach_reqs) == 1
        assert attach_reqs[0]["managed_job_id"] == job_id
        assert attach_reqs[0]["scheduler_id"] == "55555"
        assert attach_reqs[0]["settings_path"] == settings_path
        assert (
            attach_reqs[0]["settings"]["COMPUTEMCP_STORAGE_ROOT"]
            == str(tmp_path)
        )
        async with H.running_client(env2.gw) as client2:
            resp = await client2.post(
                f"/v1/jobs/{job_id}/cancel",
                headers=H.auth(H.A_TOKEN),
            )
            assert resp.status == 200, await resp.text()
            assert env2.helper.submission_requests == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_incomplete_binding_and_missing_settings_fail_closed(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    env = await H.open_managed(tmp_path, raw=raw)
    try:
        gw = env.gw
        gw._ensure_jobs()
        store = gw.job_store
        incomplete = jobs_mod.JobRecord(
            job_id=jobs_mod.new_job_id(),
            request_id="incomplete-ready",
            owner_client_id="A",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobs_mod.READY,
            slurm_job_id="55555",
            queue="short",
            partition="gpu-debug",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=24, memory_mib=64000
            ),
            walltime_minutes=10,
            plan_digest="sha256:" + "b" * 64,
            policy_revision="sha256:" + "c" * 64,
            correlation_token="cmcp-broken",
            scheduler_binding="cmcp-broken",
        )
        store.save_record(incomplete)
        assert incomplete.has_managed_binding is False
        assert gw._managed_record_complete(incomplete) is False
        spy = _LegacySpy()
        gw.provisioner = spy
        env.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[{"scheduler_id": "55555", "state": "RUNNING"}],
        )
        assert await gw._managed_attach_dispatch(incomplete) is None
        assert await gw._managed_detach_dispatch(incomplete) is False
        await gw._reattach_ready_jobs("rosi")
        assert spy.calls == 0
        assert not [
            r
            for r in env.helper.requests
            if r.get("op") in ("ATTACH", "DETACH")
        ]
        kept = store.load_record(incomplete.job_id)
        assert kept.state == jobs_mod.READY
        assert kept.charged is True
        async with H.running_client(gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/exec",
                headers=headers,
                json={
                    "target": "rosi",
                    "job_id": incomplete.job_id,
                    "command": "id",
                },
            )
            assert resp.status == 409, await resp.text()
            try:
                await gw._managed_submit_dispatch(incomplete)
            except jobs_mod.SchedulerRejected as exc:
                assert str(exc) == "managed_binding_missing"
            else:
                raise AssertionError("expected SchedulerRejected")
            assert env.helper.submission_requests == 0

        starting = jobs_mod.JobRecord(
            job_id=jobs_mod.new_job_id(),
            request_id="incomplete-starting",
            owner_client_id="A",
            target="rosi",
            kind="private",
            schema_version=3,
            state=jobs_mod.STARTING,
            slurm_job_id="55555",
            queue="short",
            partition="gpu-debug",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=24, memory_mib=64000
            ),
            walltime_minutes=10,
            plan_digest="sha256:" + "d" * 64,
            policy_revision="sha256:" + "e" * 64,
            correlation_token="cmcp-broken2",
            scheduler_binding="cmcp-broken2",
        )
        store.save_record(starting)
        await gw.poll_jobs_once()
        after = store.load_record(starting.job_id)
        assert after.state == jobs_mod.STARTING
        assert after.charged is True
        assert after.relay_endpoint is None
        assert spy.calls == 0
    finally:
        await env.gw.stop()
        await env.harness.close()

    # Missing, relative and $HOME storage-root values fail at config load
    # before any scheduler helper call or job record can be created.
    for bad_root in (None, "$HOME/store", "relative/store"):
        bad_raw = H.managed_raw(tmp_path)
        container = bad_raw["targets"]["rosi"]["container"]
        if bad_root is None:
            container.pop("storage-root")
        else:
            container["storage-root"] = bad_root
        with pytest.raises(ConfigError, match="storage-root"):
            parse_config(copy.deepcopy(bad_raw))


async def test_manifest_and_capabilities_expose_attach_detach(tmp_path):
    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.bundle_revision == 8
    assert manifest.helper_protocol == 1
    assert "ATTACH" in manifest.operations
    assert "DETACH" in manifest.operations
    assert "DATA_CREATE_SOURCE" in manifest.operations
    assert manifest.data_source_create_v1 is True
    assert manifest.remote_costs.get("ATTACH") == 1
    assert manifest.remote_costs.get("DETACH") == 1
    assert manifest.remote_costs.get("DATA_CREATE_SOURCE") == 0
    env = await H.open_managed(tmp_path)
    try:
        async with H.running_client(env.gw) as client:
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=H.auth(H.A_TOKEN),
            )
            assert resp.status == 200, await resp.text()
            caps = await resp.json()
            assert caps["helper_available"] is True
            assert "ATTACH" in caps["helper_operations"]
            assert "DETACH" in caps["helper_operations"]
    finally:
        await env.gw.stop()
        await env.harness.close()
