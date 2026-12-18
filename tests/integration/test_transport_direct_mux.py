# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""T01-T03 fixed helper argv, direct/mux MaxSessions=1 lifecycle and downgrades.

Acceptance IDs: T01, T02, T03.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

import pytest

from compute_mcp.config import parse_config
from compute_mcp.gateway import Gateway
from compute_mcp.bundle import SlurmOpsTransport
from fakes.slurm_ops import (
    DuplicateFrameError,
    MuxTestHarness,
    NodeSpec,
    UnsupportedProtocolError,
)

import i1_helpers as H


def _managed_raw(tmp_path, *, real_helper: bool = False) -> dict:
    raw = H.managed_raw(tmp_path)
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    if real_helper:
        import getpass

        raw["targets"]["rosi"]["user"] = getpass.getuser()
    return raw


def _assert_fake_record_clean(record):
    record.assert_no_host_shell()
    record.assert_no_injected_flags()
    for token in record.argv:
        text = str(token)
        for bad in (";", "&&", "||", "$(", "`", "\n", "\r"):
            # Fixed sinfo/squeue projection formats legitimately contain '|'.
            assert bad not in text or (
                record.command in ("sinfo", "squeue") and bad == "|"
            ), (record.command, token)
        assert text not in ("bash", "sh", "dash", "zsh")
    hostile_prefixes = ("SLURM_", "SBATCH_")
    hostile_keys = {
        "BASH_ENV",
        "ENV",
        "LD_PRELOAD",
        "LD_LIBRARY_PATH",
        "PYTHONPATH",
        "PYTHONSTARTUP",
    }
    for key in record.env:
        assert not key.startswith(hostile_prefixes), (record.command, key)
        assert key not in hostile_keys, (record.command, key)


async def test_t01_fake_executables_exact_argv_stdin_env_direct_and_mux_no_shell_hostile_env(
    tmp_path, fake_slurm_env, monkeypatch
):
    fake_slurm = fake_slurm_env
    H.default_fake_slurm_partitions(fake_slurm)
    tools_dir = H.make_clean_tools(tmp_path, fake_slurm)
    runner = H.LocalHelperRunner(cwd=H.BUNDLE_DIR)
    # Hostile parent environment must never reach the helper or scheduler.
    monkeypatch.setenv("SLURM_CONF", "/tmp/evil-slurm.conf")
    monkeypatch.setenv("SBATCH_OPTIONS", "--wrap=evil")
    monkeypatch.setenv("BASH_ENV", "/tmp/evil-bash-env")
    monkeypatch.setenv("PYTHONPATH", "/tmp/evil-python")
    monkeypatch.setenv("LD_PRELOAD", "/tmp/evil.so")
    transport = SlurmOpsTransport(
        deploy_dir=str(H.BUNDLE_DIR),
        tools_dir=str(tools_dir),
        helper_runner=runner,
    )
    raw = _managed_raw(tmp_path)
    cfg = parse_config(raw)
    gw = Gateway(cfg, state_root=tmp_path / "state", slurm_transport=transport)

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route)

    gw.route_opener = opener
    await gw.open_target("rosi")
    try:
        async with H.running_client(gw) as client:
            headers = H.auth(H.A_TOKEN)
            # (1) Inspection runs the fixed helper with clean env and typed
            # stdin; no shell/hostile variables reach the fake sinfo tool.
            fake_slurm.forbid_real_submissions()
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            assert page["rows"] and page["rows"][0]["partition"] == "gpu-debug"
            assert runner.calls
            first_call = runner.calls[0]
            assert first_call["argv"] == (
                "python3",
                str(H.BUNDLE_DIR / "computemcp-slurm-ops.py"),
            )
            assert set(first_call["env"]) <= {
                "PATH",
                "LANG",
                "LC_ALL",
                "COMPUTEMCP_SLURM_TOOLS_DIR",
            }
            assert first_call["env"]["LANG"] == "C"
            assert first_call["env"]["LC_ALL"] == "C"
            assert (
                first_call["env"]["COMPUTEMCP_SLURM_TOOLS_DIR"]
                == str(tools_dir)
            )
            request = json.loads(first_call["stdin"])
            assert request["op"] == "INSPECT"
            assert request["kind"] == "partitions"
            assert request["filters"]["partition"] == "gpu-debug"
            sinfo = fake_slurm.records("sinfo")
            assert len(sinfo) == 1
            _assert_fake_record_clean(sinfo[0])
            assert sinfo[0].argv[0] == "sinfo"
            assert "--format" in sinfo[0].argv or "-o" in sinfo[0].argv
            # No request-derived data in the fixed helper argv.
            assert "partition" not in " ".join(first_call["argv"])

            # Every helper invocation carries the clean env and fixed argv;
            # the inspected fake sinfo invocation contains no injected flags.
            for call in runner.calls:
                assert set(call["env"]) <= {
                    "PATH",
                    "LANG",
                    "LC_ALL",
                    "COMPUTEMCP_SLURM_TOOLS_DIR",
                }
            for rec in fake_slurm.records():
                _assert_fake_record_clean(rec)
    finally:
        await gw.stop()


async def test_t01_real_helper_submit_protocol_flags_effective_argv(
    tmp_path, fake_slurm_env
):
    """T01 real bundled helper SUBMIT carries CR2 protocol flags and binding.

    The shipped helper enforces the canonical --comment/--job-name/--parsable
    argv and a prepare-created protected settings file before invoking sbatch.
    """

    fake_slurm = fake_slurm_env
    H.default_fake_slurm_partitions(fake_slurm)
    tools_dir = H.make_clean_tools(tmp_path, fake_slurm)
    bundle_dir = H.make_managed_bundle_with_stub(tmp_path)
    runner = H.LocalHelperRunner(cwd=bundle_dir)
    transport = SlurmOpsTransport(
        deploy_dir=str(bundle_dir),
        tools_dir=str(tools_dir),
        helper_runner=runner,
    )
    raw = _managed_raw(tmp_path, real_helper=True)
    raw["targets"]["rosi"]["bundle"]["deploy-dir"] = str(bundle_dir)
    cfg = parse_config(raw)
    gw = Gateway(cfg, state_root=tmp_path / "state-sub", slurm_transport=transport)

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route)

    gw.route_opener = opener
    await gw.open_target("rosi")
    try:
        async with H.running_client(gw) as client:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "request_id": "t01-submit"},
            )
            if resp.status != 200:
                reqs = [json.loads(call["stdin"]) for call in runner.calls]
                submit_reqs = [r for r in reqs if r.get("op") == "SUBMIT"]
                detail = submit_reqs[-1] if submit_reqs else {}
                raise AssertionError(
                    "real helper rejected managed SUBMIT: "
                    f"http={resp.status} body={await resp.text()} "
                    f"argv={detail.get('sbatch_argv')} "
                    f"correlation_token={detail.get('correlation_token')}"
                )
            job = await resp.json()
            job_id = job["job_id"]
            assert job["state"] == "pending"
            assert job["slurm_job_id"]
            assert fake_slurm.real_submissions == 1
            record = gw.job_store.load_record(job_id)
            assert record.has_managed_binding is True
            assert record.settings_path == (
                f"{tmp_path}/rosi/state/jobs/{job_id}/srun-rosi.settings"
            )
            settings_file = Path(record.settings_path)
            assert settings_file.is_file()
            assert settings_file.stat().st_mode & 0o077 == 0
            real_sbatch = [
                r for r in fake_slurm.records("sbatch")
                if not r.test_only
            ][-1]
            assert real_sbatch.has_flag("--parsable")
            assert f"--comment={record.correlation_token}" in real_sbatch.argv
            assert (
                f"--job-name=computemcp-{job_id}" in real_sbatch.argv
            )
            assert any(a.startswith("--account=proj") for a in real_sbatch.argv)
            assert any(a.startswith("--gres=gpu:") for a in real_sbatch.argv)
            assert "--test-only" not in real_sbatch.argv
            assert "--wrap" not in real_sbatch.argv
            _assert_fake_record_clean(real_sbatch)
            scheduler_key = record.slurm_job_id.split(";")[0]
            scheduler_job = fake_slurm.read_state()["jobs"][scheduler_key]
            assert scheduler_job["comment"] == record.correlation_token
            assert scheduler_job["name"] == f"computemcp-{job_id}"
            assert H.provision_actions(tmp_path / "provision.log") == [
                "prepare"
            ]
            # Observe through the typed helper never uses a shell.
            await gw.poll_jobs_once()
            for rec in fake_slurm.records("squeue"):
                _assert_fake_record_clean(rec)
            # Cancel uses fixed scancel on the managed scheduler id.
            resp = await client.post(
                f"/v1/jobs/{job['job_id']}/cancel",
                headers=H.auth(H.A_TOKEN),
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "stopping"
            assert fake_slurm.cancel_calls == 1
            scancel = fake_slurm.records("scancel")[-1]
            _assert_fake_record_clean(scancel)
            assert scancel.argv[0] == "scancel"
            assert job["slurm_job_id"] in scancel.argv
    finally:
        await gw.stop()


async def test_t01_real_helper_test_only_constraints_effective_plan(
    tmp_path, fake_slurm_env
):
    """T01 real bundled helper TEST_ONLY accepts effective proportional argv.

    The helper constraint check enforces the effective plan; the dedicated
    TEST_ONLY path passes
    with zero real submissions and records exactly one --test-only sbatch.
    """

    fake_slurm = fake_slurm_env
    H.default_fake_slurm_partitions(fake_slurm)
    tools_dir = H.make_clean_tools(tmp_path, fake_slurm)
    runner = H.LocalHelperRunner(cwd=H.BUNDLE_DIR)
    transport = SlurmOpsTransport(
        deploy_dir=str(H.BUNDLE_DIR),
        tools_dir=str(tools_dir),
        helper_runner=runner,
    )
    cfg = parse_config(_managed_raw(tmp_path))
    gw = Gateway(cfg, state_root=tmp_path / "state-to", slurm_transport=transport)

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route)

    gw.route_opener = opener
    await gw.open_target("rosi")
    try:
        fake_slurm.forbid_real_submissions()
        async with H.running_client(gw) as client:
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            tested = await resp.json()
            # The sbatch argv and constraints must agree; the rendered request
            # is for 1 GPU/16 CPUs/16000M (gpu-proportional) while the helper
            # received the base node shape (4 GPUs/64 CPUs/64000M).
            if tested["status"] != "passed":
                reqs = [
                    json.loads(call["stdin"]) for call in runner.calls
                ]
                test_reqs = [r for r in reqs if r.get("op") == "TEST_ONLY"]
                detail = test_reqs[-1] if test_reqs else {}
                raise AssertionError(
                    "real helper rejected a valid TEST_ONLY request: "
                    f"status={tested['status']} diagnostics={tested['diagnostics']} "
                    f"constraints={detail.get('constraints')} "
                    f"argv={detail.get('sbatch_argv')}"
                )
            assert tested["submitted"] is False
            assert fake_slurm.test_only_calls == 1
            assert fake_slurm.real_submissions == 0
            sbatch_test = fake_slurm.records("sbatch")
            assert len(sbatch_test) == 1
            assert sbatch_test[0].has_flag("--test-only")
            assert not sbatch_test[0].has_flag("--parsable")
            _assert_fake_record_clean(sbatch_test[0])
            fake_slurm.assert_no_real_submissions()
    finally:
        await gw.stop()


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_t02_gateway_direct_and_max_sessions_one_mux_full_lifecycle_with_pty(
    tmp_path, mode
):
    env = await H.open_managed(
        tmp_path, raw=_managed_raw(tmp_path / "storage"), mode=mode, max_sessions=1
    )
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["unavailable"] is False
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] == "passed"
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": f"t02-{mode}"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            job_id = job["job_id"]
            assert job["state"] == "pending"
            assert env.helper.real_submissions == 1
            assert env.helper.submission_requests == 1
            # CR2: the persisted binding carries canonical protocol flags and
            # frozen per-job settings under the target storage root.
            record = env.gw.job_store.load_record(job_id)
            assert record.has_managed_binding is True
            assert record.settings["COMPUTEMCP_JOB_ID"] == job_id
            assert record.settings["COMPUTEMCP_STORAGE_ROOT"] == str(
                tmp_path / "storage"
            )
            assert record.settings_path == (
                f"{tmp_path}/storage/rosi/state/jobs/{job_id}"
                "/srun-rosi.settings"
            )
            assert "--parsable" in record.rendered_sbatch_argv
            assert (
                "--comment=" + record.correlation_token
                in record.rendered_sbatch_argv
            )
            assert (
                "--job-name=computemcp-" + job_id
                in record.rendered_sbatch_argv
            )
            assert "--test-only" not in record.rendered_sbatch_argv
            # Observe RUNNING, attach through the same typed session, and
            # publish readiness (node/endpoints/generation).
            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    H.managed_binding_row(
                        record,
                        scheduler_id="55555",
                        state="RUNNING",
                        partition=record.partition,
                    )
                ],
            )
            await env.gw.poll_jobs_once()
            ready = env.gw.job_store.load_record(job_id)
            assert ready.state == "ready"
            assert ready.charged is True
            assert ready.node == "n1"
            assert ready.relay_endpoint == "127.0.0.1:4100"
            assert ready.container_endpoint == "127.0.0.1:4101"
            attach_req = [
                r for r in env.helper.requests if r.get("op") == "ATTACH"
            ][-1]
            assert attach_req["managed_job_id"] == job_id
            assert attach_req["scheduler_id"] == "55555"
            assert attach_req["settings_path"] == record.settings_path
            # A live PTY on the separate container route must not open a
            # second session on the MaxSessions=1 login route.
            await env.harness.open_route("container")
            pty = await env.harness.open_pty(route="container")
            await pty.write("id\n")
            assert await pty.read() == b"id\n"
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            await pty.write("still-live\n")
            assert await pty.read() == b"still-live\n"
            # Cancel then disconnect: subsequent operations fail closed.
            resp = await client.post(
                f"/v1/jobs/{job['job_id']}/cancel", headers=headers
            )
            assert resp.status == 200, await resp.text()
            await pty.close()
            await env.harness.disconnect("container")
            before_requests = len(env.helper.requests)
            await env.harness.disconnect("rosi")
            # Use an uncached filter so the closed session is exercised.
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "long"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["unavailable"] is True
            assert len(env.helper.requests) == before_requests
            # Single channel accounting: no second session, leaks or
            # duplicate frames, and exactly one helper call per typed op.
            assert env.harness.second_session_detected is False
            assert env.harness.leaked_streams == 0
            assert env.harness.leaked_processes == 0
            assert env.harness.duplicate_frames == 0
            assert env.harness.violations == []
            assert env.harness.sessions_opened == 2
            assert env.harness.sessions_attempted == 2
            ops = [cmd.command for cmd in env.harness.commands]
            assert ops[:3] == ["INSPECT", "TEST_ONLY", "SUBMIT"]
            assert "OBSERVE" in ops
            assert "ATTACH" in ops
            assert ops[-2:] == ["CANCEL", "DETACH"]
            assert set(ops) == {
                "INSPECT",
                "TEST_ONLY",
                "SUBMIT",
                "OBSERVE",
                "ATTACH",
                "CANCEL",
                "DETACH",
            }
            request_ids = [cmd.argv[2] for cmd in env.harness.commands]
            assert len(set(request_ids)) == len(request_ids)
            for cmd in env.harness.commands:
                assert cmd.argv[1] == cmd.command
                if mode == "mux":
                    assert cmd.argv[0] == "computemcp-mux.py"
                else:
                    assert cmd.argv[0] == str(env.helper.script_path)
                    assert cmd.env.get("LANG") == "C"
                    cmd.assert_clean_env()
            env.harness.assert_clean()
            _ = base
    finally:
        await env.gw.stop()
        await env.harness.close()


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_t03_old_helper_v2_new_ops_unsupported_legacy_works_never_downgrade_to_submit(
    tmp_path, mode
):
    env = await H.open_managed(tmp_path, mode=mode, helper_protocol=2)
    try:
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities", headers=headers
            )
            assert resp.status == 200, await resp.text()
            caps = await resp.json()
            assert caps["helper_available"] is False
            assert caps["helper"]["reason"] in (
                "unsupported_protocol",
                "unsupported_capability",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["unavailable"] is True
            assert env.helper.requests == []
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["status"] == "unsupported"
            assert body["submitted"] is False
            assert env.helper.requests == []
            assert env.helper.real_submissions == 0
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "t03-old"},
            )
            assert resp.status in (409, 502, 503), await resp.text()
            assert env.helper.requests == []
            assert env.helper.submission_requests == 0
            assert env.helper.real_submissions == 0
            # Legacy PTY relay remains usable on the same MaxSessions=1 setup.
            await env.harness.open_route("container")
            pty = await env.harness.open_pty(route="container")
            await pty.write("legacy\n")
            assert await pty.read() == b"legacy\n"
            await pty.close()
            await env.harness.disconnect("container")
            assert env.harness.second_session_detected is False
            assert env.harness.leaked_streams == 0
            assert env.harness.leaked_processes == 0
            assert env.harness.violations == []
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_t03_v2_gateway_v3_helper_bad_version_unknown_frame_timeout_cancel(
    tmp_path,
):
    # (a) v2 gateway peer + v3 helper negotiates 2: legacy relay works, new
    # typed ops are explicitly unsupported without calling the helper.
    harness = MuxTestHarness(max_sessions=1, protocol=3, timeout=5.0)
    await harness.open_route("rosi")
    session = await harness.open_mux(route="rosi", protocol=2)
    H.managed_helper_results(harness.helper)
    transport = SlurmOpsTransport(session_provider=lambda target: session)
    cfg = parse_config(_managed_raw(tmp_path))
    gw = Gateway(cfg, state_root=tmp_path / "state", slurm_transport=transport)

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=session, route=route)

    gw.route_opener = opener
    await gw.open_target("rosi")
    try:
        async with H.running_client(gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["unavailable"] is True
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] == "unsupported"
            assert harness.helper.requests == []
            assert harness.helper.real_submissions == 0
            # Legacy relay stream still opens and echoes through the same mux.
            stream = session.open_stream(kind="legacy", request_id="legacy-1")
            stream.send(b"relay")
            assert stream.recv() == b"relay"
            stream.close()
            assert harness.second_session_detected is False
            assert harness.leaked_streams == 0
    finally:
        await gw.stop()
        await harness.close()

    # (b) Bad version handshake fails closed without invoking the helper.
    bad = MuxTestHarness(max_sessions=1, protocol=1, timeout=5.0)
    await bad.open_route("rosi")
    with pytest.raises(UnsupportedProtocolError):
        await bad.open_mux(route="rosi")
    assert bad.helper.requests == []
    assert bad.sessions_opened == 0
    assert bad.commands == []
    await bad.close()

    # (c) Unknown/duplicate frame detection is explicit and fail-closed.
    dup = MuxTestHarness(max_sessions=1, protocol=3, timeout=5.0)
    await dup.open_route("rosi")
    dup_session = await dup.open_mux(route="rosi")
    dup_session.send_frame("PING", b"", request_id="p1", seq=0)
    with pytest.raises(DuplicateFrameError):
        dup_session.send_frame("PING", b"", request_id="p1", seq=0)
    assert dup.duplicate_frames_detected is True
    assert dup.helper.requests == []
    await dup.close()

    # (d) Timeout / cancellation through Gateway fails closed without a hang
    # and does not poison later operations.
    env = await H.open_managed(tmp_path, mode="mux", state_name="state-to")
    try:
        env.harness.schedule_fault("deadlock", op="INSPECT")
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            async def timed_request():
                return await client.post(
                    "/v1/targets/rosi/slurm",
                    headers=headers,
                    json={"operation": "partitions", "queue": "short"},
                )

            resp = await asyncio.wait_for(timed_request(), 5.0)
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["unavailable"] is True
            # The next request succeeds; the timeout did not block the session.
            resp = await asyncio.wait_for(timed_request(), 5.0)
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["unavailable"] is False
            assert env.harness.deadlock_detected is True
            assert env.harness.second_session_detected is False
            assert env.harness.leaked_streams == 0
            assert env.helper.submission_requests == 0
            assert env.helper.real_submissions == 0
    finally:
        await env.gw.stop()
        await env.harness.close()
