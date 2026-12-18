# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""R3 release-check and migration regressions through gateway/CLI/MCP/shell.

Covers finding 10 (build manifest v2/generation inputs, running job original
image, atomic generation publication, protected host key, module preflight),
finding 09 (two-writer migration ownership and mode preservation via CLI/API)
and the multi-node admission wording across CLI/MCP.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import threading
from pathlib import Path

import pytest

import i1_helpers as H
import qe_helpers as Q
from compute_mcp import slurm_migrate
from compute_mcp.bundle import environment_deployment_layout
from compute_mcp.config import load_config
from compute_mcp.slurm_migrate import migrate_config

B = Q.bundle_fixture_support()
D = Q.deployment_support()


def _build_calls(tools) -> list[str]:
    log = Path(tools["log"])
    if not log.exists():
        return []
    return [
        line
        for line in log.read_text(encoding="utf-8").splitlines()
        if line.startswith("apptainer build")
    ]


def _manifest(layout) -> dict:
    return json.loads(Path(layout.manifest_path).read_text(encoding="utf-8"))


async def _run_migrate_cli(*args: str):
    argv = H._cli_argv("computeMCP-gatewayctl", "compute_mcp.control") + [
        "config-migrate-environments",
        *args,
    ]
    return await H.run_process(argv, timeout=30.0)


async def test_remediation_10_build_stage_generation_runtime_rules_preview_http_cli_mcp(
    tmp_path,
):
    root = tmp_path / "cfg"
    path, cfg, target = B._load(root)
    transport = Q.QETransport()
    env = await Q.open_qe_gateway(
        root,
        config_path=path,
        tokens_path=root / "tokens.toml",
        target="site",
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            alpaka = Q.auth("token-alpaka")

            async def preview(queue: str, environment: str = "dev"):
                resp = await client.post(
                    "/v1/targets/site/preview",
                    headers=alpaka,
                    json={"queue": queue, "environment": environment},
                )
                assert resp.status == 200, await resp.text()
                return await resp.json()

            q1_initial = await preview("q1")
            q2_initial = await preview("q2")
            rev_q1 = q1_initial["recipe_build_revision"]
            rev_q2 = q2_initial["recipe_build_revision"]

            # A real submit freezes the versioned build inputs in settings.
            resp = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "build-1",
                },
            )
            assert resp.status == 200, await resp.text()
            submitted = await resp.json()
            record = env.gw.job_store.load_record(submitted["job_id"])
            settings = transport.submit_settings[-1]
            assert settings["COMPUTEMCP_BUILD_REVISION"] == "0"
            assert settings["COMPUTEMCP_BUILD_SETUP_DIGEST"]
            assert settings["COMPUTEMCP_BUILD_HELPER_REVISION"]
            assert (
                record.deployment_identity["host_key_sha256"] == Q.PIN_A
            )
            frozen_image_dir = record.settings["COMPUTEMCP_IMAGE_DIR"]
            frozen_revision = record.settings[
                "COMPUTEMCP_RECIPE_BUILD_REVISION"
            ]
            assert frozen_revision == rev_q1

            # Runtime-only edit for a login build (compute hook) changes the
            # plan but not the generation/build revision.
            B._write_config(
                root, compute_hook="touch {tmp}/compute-runtime-edit"
            )
            await env.gw.apply_config(
                load_config(path, token_file=str(root / "tokens.toml"))
            )
            q1_runtime = await preview("q1")
            assert q1_runtime["recipe_build_revision"] == rev_q1

            # Selected login build-stage setup changes the generation and CLI/
            # MCP previews agree.
            B._write_config(
                root, login_hook="touch {tmp}/login-build-stage-edit"
            )
            await env.gw.apply_config(
                load_config(path, token_file=str(root / "tokens.toml"))
            )
            q1_rebuilt = await preview("q1")
            assert q1_rebuilt["recipe_build_revision"] != rev_q1
            cli_preview = await H.run_gatewayctl(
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
            assert cli_preview.returncode == 0, cli_preview.stderr
            cli_body = json.loads(cli_preview.stdout)
            assert (
                cli_body["recipe_build_revision"]
                == q1_rebuilt["recipe_build_revision"]
            )
            mcp_preview = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {"target": "site", "queue": "q1", "environment": "dev"},
            )
            assert (
                mcp_preview["recipe_build_revision"]
                == q1_rebuilt["recipe_build_revision"]
            )

            # The existing job keeps its original frozen image directory and
            # revision while a new submission resolves the new generation.
            old_record = env.gw.job_store.load_record(submitted["job_id"])
            assert old_record.settings["COMPUTEMCP_IMAGE_DIR"] == frozen_image_dir
            assert (
                old_record.settings["COMPUTEMCP_RECIPE_BUILD_REVISION"]
                == frozen_revision
            )
            attached = await env.gw._managed_attach_dispatch(old_record)
            assert attached is not None
            assert transport.attach_calls[-1]["settings"][
                "COMPUTEMCP_IMAGE_DIR"
            ] == frozen_image_dir
            resp_new = await client.post(
                "/v1/targets/site/sbatch",
                headers=alpaka,
                json={
                    "queue": "q1",
                    "environment": "dev",
                    "request_id": "build-2",
                },
            )
            assert resp_new.status == 200, await resp_new.text()
            new_record = env.gw.job_store.load_record(
                (await resp_new.json())["job_id"]
            )
            assert new_record.settings["COMPUTEMCP_IMAGE_DIR"] != frozen_image_dir
            assert new_record.recipe_build_revision != frozen_revision
    finally:
        await env.gw.stop()

    # Compute build stage: compute hook edit changes the generation while the
    # non-selected login hook (runtime-only for a compute build) does not.
    root2 = tmp_path / "cfg-q2"
    path2, cfg2, target2 = B._load(root2)
    env2 = await Q.open_qe_gateway(
        root2,
        config_path=path2,
        tokens_path=root2 / "tokens.toml",
        target="site",
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env2.gw) as client2:
            alpaka2 = Q.auth("token-alpaka")
            resp = await client2.post(
                "/v1/targets/site/preview",
                headers=alpaka2,
                json={"queue": "q2", "environment": "dev"},
            )
            assert resp.status == 200, await resp.text()
            rev_q2_initial = (await resp.json())["recipe_build_revision"]
            text = path2.read_text(encoding="utf-8")
            assert 'compute = ["true"]' in text
            path2.write_text(
                text.replace(
                    'compute = ["true"]',
                    'compute = ["touch {}/q2-compute-edit"]'.format(root2),
                    1,
                ),
                encoding="utf-8",
            )
            await env2.gw.apply_config(
                load_config(path2, token_file=str(root2 / "tokens.toml"))
            )
            resp = await client2.post(
                "/v1/targets/site/preview",
                headers=alpaka2,
                json={"queue": "q2", "environment": "dev"},
            )
            assert resp.status == 200, await resp.text()
            rev_q2_compute = (await resp.json())["recipe_build_revision"]
            assert rev_q2_compute != rev_q2_initial

            # Editing q2's non-selected login hook does not rotate the compute
            # build generation.
            text = path2.read_text(encoding="utf-8")
            text = text.replace(
                f'login = ["touch {root2}/q2-login"]',
                f'login = ["touch {root2}/q2-login-runtime-edit"]',
                1,
            )
            path2.write_text(text, encoding="utf-8")
            await env2.gw.apply_config(
                load_config(path2, token_file=str(root2 / "tokens.toml"))
            )
            resp = await client2.post(
                "/v1/targets/site/preview",
                headers=alpaka2,
                json={"queue": "q2", "environment": "dev"},
            )
            assert resp.status == 200, await resp.text()
            assert (
                (await resp.json())["recipe_build_revision"]
                == rev_q2_compute
            )
    finally:
        await env2.gw.stop()


def test_remediation_release_real_shell_manifest_v2_host_key_interrupted_module(
    tmp_path,
):
    root = tmp_path / "shell"
    path, cfg, target = D._load(root)
    plan = D._plan(cfg, queue="q1")
    tools = D._make_tools(root / "tools")
    env_a, settings_a, _ = D._env_for(
        target, plan, root, tools, job_id="build-a"
    )
    prepared = D._prepare(env_a, root, "build-a")
    assert prepared.returncode == 0, prepared.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    manifest = _manifest(layout)
    assert manifest["format_version"] == 2
    assert manifest["build_manifest_version"] == 2
    assert manifest["recipe_build_revision"] == settings_a[
        "COMPUTEMCP_RECIPE_BUILD_REVISION"
    ]
    assert manifest["generation"] == layout.generation
    assert manifest["build_setup_digest"] == settings_a[
        "COMPUTEMCP_BUILD_SETUP_DIGEST"
    ]
    assert manifest["build_helper_revision"] == settings_a[
        "COMPUTEMCP_BUILD_HELPER_REVISION"
    ]
    assert manifest["build_revision"] == "0"
    assert manifest["source_identity"]["kind"] == "mutable-tag"
    assert manifest["source_identity"]["verified"] is False
    assert manifest["source_identity_verified"] is False

    identity_dir = Path(layout.image_dir) / "identity"
    key = identity_dir / "dropbear_ed25519_host_key"
    template_key = (
        Path(layout.sandbox_template)
        / "etc/dropbear/dropbear_ed25519_host_key"
    )
    writable_key = (
        Path(layout.private_sandbox)
        / "etc/dropbear/dropbear_ed25519_host_key"
    )
    assert key.is_file()
    assert (key.stat().st_mode & 0o777) == 0o600
    assert (identity_dir.stat().st_mode & 0o777) == 0o700
    assert not template_key.exists()
    assert not writable_key.exists()

    settings_file = D._settings_path_from(prepared)
    started = D._start_container(settings_file, env_a, root)
    assert started.returncode == 0, started.stderr
    D._kill_banner(settings_file.parent)
    start_line = [
        line
        for line in Path(tools["log"]).read_text(encoding="utf-8").splitlines()
        if "instance start" in line
    ][-1]
    assert f"--bind {identity_dir}:/computemcp-identity:ro" in start_line
    startscript = (
        Path(layout.private_sandbox) / ".singularity.d/startscript"
    ).read_text(encoding="utf-8")
    assert "-r /computemcp-identity/dropbear_ed25519_host_key" in startscript

    # A host key copied into the writable sandbox fails closed at start.
    writable_key.parent.mkdir(parents=True, exist_ok=True)
    writable_key.write_text("leaked-key\n", encoding="utf-8")
    refused = D._start_container(settings_file, env_a, root)
    assert refused.returncode != 0
    assert "writable sandbox contains a Dropbear host key" in refused.stderr
    writable_key.unlink()
    key.chmod(0o644)
    unsafe = D._start_container(settings_file, env_a, root)
    assert unsafe.returncode != 0
    assert "mode 0600" in unsafe.stderr
    key.chmod(0o600)

    # A changed selected login build hook builds a new generation while the
    # old generation/manifest/key remain intact for the running job.
    manifest_before = Path(layout.manifest_path).read_bytes()
    key_before = key.read_bytes()
    B._write_config(root, login_hook="touch {tmp}/login-rebuilt")
    cfg_new = load_config(path, token_file=str(root / "tokens.toml"))
    target_new = cfg_new.targets["site"]
    plan_new = D._plan(cfg_new, queue="q1")
    env_new, settings_new, _ = D._env_for(
        target_new, plan_new, root, tools, job_id="build-new"
    )
    assert settings_new["COMPUTEMCP_IMAGE_DIR"] != settings_a[
        "COMPUTEMCP_IMAGE_DIR"
    ]
    prepared_new = D._prepare(env_new, root, "build-new")
    assert prepared_new.returncode == 0, prepared_new.stderr
    assert len(_build_calls(tools)) == 2
    layout_new = environment_deployment_layout(
        target_new, "q1", "dev", principal="alpaka"
    )
    assert layout_new.generation != layout.generation
    new_manifest = _manifest(layout_new)
    assert new_manifest["generation"] == layout_new.generation
    assert new_manifest["build_setup_digest"] == settings_new[
        "COMPUTEMCP_BUILD_SETUP_DIGEST"
    ]
    assert Path(layout.manifest_path).read_bytes() == manifest_before
    assert key.read_bytes() == key_before
    assert Path(layout.sandbox_template).is_dir()
    assert settings_a["COMPUTEMCP_IMAGE_DIR"] == layout.image_dir

    # Interrupted publication: a leftover hidden staging directory is ignored
    # and never reused; the next build publishes a complete final generation.
    root_int = tmp_path / "interrupted"
    path_int, cfg_int, target_int = D._load(root_int)
    plan_int = D._plan(cfg_int, queue="q1")
    tools_int = D._make_tools(root_int / "tools")
    env_int, _, _ = D._env_for(
        target_int, plan_int, root_int, tools_int, job_id="int-1"
    )
    layout_int = environment_deployment_layout(
        target_int, "q1", "dev", principal="alpaka"
    )
    stale = (
        Path(layout_int.environment_dir)
        / "images"
        / f".staging-{layout_int.generation}.stale"
    )
    (stale / "sandbox").mkdir(parents=True)
    (stale / "sandbox" / "partial.txt").write_text(
        "partial\n", encoding="utf-8"
    )
    prepared_int = D._prepare(env_int, root_int, "int-1")
    assert prepared_int.returncode == 0, prepared_int.stderr
    assert len(_build_calls(tools_int)) == 1
    assert Path(layout_int.manifest_path).is_file()
    assert (stale / "sandbox" / "partial.txt").read_text(
        encoding="utf-8"
    ) == "partial\n"

    # Module preflight fails closed with site-init guidance in both trusted
    # stages when the module system is not initialized in the minimal shell.
    root_mod = tmp_path / "module"
    path_mod, cfg_mod, target_mod = D._load(
        root_mod,
        login_hook="module load apptainer",
        compute_hook="module load openmpi",
    )
    plan_mod = D._plan(cfg_mod, queue="q1")
    tools_mod = D._make_tools(root_mod / "tools")
    module_bin = Path(tools_mod["bindir"]) / "module"
    if module_bin.exists():
        module_bin.unlink()
    env_mod, settings_mod, _ = D._env_for(
        target_mod, plan_mod, root_mod, tools_mod, job_id="mod-fail"
    )
    env_mod["PATH"] = str(tools_mod["bindir"]) + os.pathsep + "/usr/bin:/bin"
    assert shutil.which("module", path=env_mod["PATH"]) is None
    failed = D._prepare(env_mod, root_mod, "mod-fail")
    assert failed.returncode != 0
    assert "module system is not initialized" in failed.stderr
    assert "source /etc/profile.d/modules.sh" in failed.stderr
    assert _build_calls(tools_mod) == []

    job_state = root_mod / "job-state"
    job_state.mkdir()
    job_settings = root_mod / "mod-job.settings"
    job_settings.write_text(
        "\n".join(
            [
                "export COMPUTEMCP_SYSTEM=site",
                f"export COMPUTEMCP_STATE_DIR={job_state}",
                f"export COMPUTEMCP_BUNDLE_DIR={D.BUNDLE_DIR}",
                "export COMPUTEMCP_DEPLOYMENT_ID=site/queues/q1/environments/dev",
                "export COMPUTEMCP_COMPUTE_PROVISION_ENV='module load openmpi'",
                "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAA test'",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    job_failed = subprocess.run(
        ["bash", str(D.JOB), str(job_settings)],
        capture_output=True,
        text=True,
        timeout=60,
        env={
            "PATH": str(tools_mod["bindir"]) + os.pathsep + "/usr/bin:/bin",
            "SLURM_JOB_ID": "4321",
            "HOME": str(root_mod),
        },
        cwd=root_mod,
    )
    assert job_failed.returncode != 0
    assert "module system is not initialized" in job_failed.stderr
    assert "compute" in job_failed.stderr


async def test_release_multi_node_scope_wording_cli_mcp(tmp_path):
    raw = Q.v2_raw()
    written = Q.write_v2_config(tmp_path / "cfg", raw)
    transport = Q.QETransport()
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
            cli_multi = await H.run_gatewayctl(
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
                "nodes=2",
                "--dry-run",
            )
            assert cli_multi.returncode == 0, cli_multi.stderr
            assert "multi_node_scope:" in cli_multi.stdout
            assert "reserves 2 nodes" in cli_multi.stdout
            assert "first allocated node only" in cli_multi.stdout
            cli_single = await H.run_gatewayctl(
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
                "nodes=1",
                "--dry-run",
            )
            assert cli_single.returncode == 0, cli_single.stderr
            assert "multi_node_scope" not in cli_single.stdout

            mcp_preview = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"nodes": 2},
                },
            )
            assert "multi_node_scope" in mcp_preview
            assert "reserves 2 nodes" in mcp_preview["multi_node_scope"]
            assert "first allocated node only" in mcp_preview["multi_node_scope"]
            mcp_single = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"nodes": 1},
                },
            )
            assert "multi_node_scope" not in mcp_single

            started = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"nodes": 2},
                    "request_id": "multi-node-1",
                },
            )
            assert "multi_node_scope" in started
            assert "reserves 2 nodes" in started["multi_node_scope"]
            assert "first allocated node only" in started["multi_node_scope"]
            job_id = started["job_id"]
            record = env.gw.job_store.load_record(job_id)
            assert record.resources.nodes == 2
            status = await H.run_gatewayctl(
                base,
                "token-alpaka",
                written.config_path,
                "job-status",
                job_id,
            )
            assert status.returncode == 0, status.stderr
            assert "multi_node_scope:" in status.stdout
            assert "reserves 2 nodes" in status.stdout
            assert "first allocated node only" in status.stdout
    finally:
        await env.gw.stop()


async def test_remediation_09_migration_cli_modes_and_two_writer_candidate_preserved(
    tmp_path, monkeypatch
):
    raw = Q.v1_managed_raw()
    fixture = Q.write_v1_split_graph(tmp_path / "mig", raw)
    input_modes = {
        path: path.stat().st_mode & 0o777 for path in fixture.files
    }
    before = {path: path.read_bytes() for path in fixture.files}

    # CLI write into a caller-supplied empty directory preserves the caller's
    # directory mode while creating a restrictive candidate file.
    existing = tmp_path / "mig" / "existing-out"
    existing.mkdir()
    os.chmod(existing, 0o750)
    cli = await _run_migrate_cli(
        "--config",
        str(fixture.entry),
        "--output",
        str(existing),
        "--json",
    )
    assert cli.returncode == 0, cli.stderr
    body = json.loads(cli.stdout)
    assert body["status"] == "ok"
    assert body["writes_performed"] is True
    candidate = Path(body["generated_files"][0])
    assert candidate.name == "gateway.v2.toml"
    assert (candidate.stat().st_mode & 0o777) == 0o600
    assert (existing.stat().st_mode & 0o777) == 0o750
    expected_bytes = candidate.read_bytes()
    assert {path: path.read_bytes() for path in fixture.files} == before
    assert {
        path: path.stat().st_mode & 0o777 for path in fixture.files
    } == input_modes

    # Two concurrent API writers synchronized after preflight: exactly one
    # succeeds, the loser never unlinks the winner's candidate or changes the
    # caller directory mode.
    out = tmp_path / "mig" / "race-out"
    out.mkdir()
    os.chmod(out, 0o740)
    out_mode = out.stat().st_mode & 0o777
    original_preflight = slurm_migrate._output_path_problem
    barrier = threading.Barrier(2, timeout=10)

    def synchronized_preflight(path: Path) -> str | None:
        problem = original_preflight(path)
        barrier.wait()
        return problem

    monkeypatch.setattr(
        slurm_migrate, "_output_path_problem", synchronized_preflight
    )
    results: list[object] = [None, None]
    errors: list[BaseException] = []

    def run(index: int) -> None:
        try:
            results[index] = migrate_config(
                fixture.entry, output_dir=out, write=True
            )
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [
        threading.Thread(target=run, args=(index,)) for index in range(2)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15)
    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    statuses = sorted(
        result.status for result in results if result is not None
    )
    assert statuses == ["blocked", "ok"]
    winner = next(result for result in results if result.status == "ok")
    loser = next(result for result in results if result.status == "blocked")
    assert winner.writes_performed is True
    assert loser.writes_performed is False
    assert loser.generated_files == ()
    assert "output_write_failed" in {issue.code for issue in loser.issues}
    race_candidate = out / "gateway.v2.toml"
    assert race_candidate.is_file()
    assert race_candidate.read_bytes() == expected_bytes
    assert sorted(path.name for path in out.iterdir()) == ["gateway.v2.toml"]
    assert (out.stat().st_mode & 0o777) == out_mode == 0o740
    assert {path: path.read_bytes() for path in fixture.files} == before
