# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Build manifest and release-check regression tests.

Covers the versioned build manifest/generation identity, atomic generation
publication, protected Dropbear host identity, module initialization preflight,
and the cold-cache pin/image lifecycle using the real shipped shell helpers
against temporary roots and fake runtime harnesses.
"""

from __future__ import annotations

import contextlib
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

_TESTS = Path(__file__).resolve().parent
if str(_TESTS) not in sys.path:
    sys.path.insert(0, str(_TESTS))

from test_bundle_v2 import (  # noqa: E402
    _load,
    _plan,
    _validated_settings,
    _write_config,
)
from test_environment_deployment import (  # noqa: E402
    BUNDLE_DIR,
    JOB,
    _env_for,
    _kill_banner,
    _make_tools,
    _prepare,
    _settings_path_from,
    _start_container,
)

from compute_mcp.bundle import environment_deployment_layout  # noqa: E402
from compute_mcp.config import load_config  # noqa: E402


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


def _key_paths(layout):
    identity_dir = Path(layout.image_dir) / "identity"
    return (
        identity_dir,
        identity_dir / "dropbear_ed25519_host_key",
        Path(layout.sandbox_template)
        / "etc/dropbear/dropbear_ed25519_host_key",
        Path(layout.private_sandbox)
        / "etc/dropbear/dropbear_ed25519_host_key",
    )


def test_login_build_manifest_v2_second_client_rebuild_and_old_generation(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env_a, settings_a, _ = _env_for(
        target, plan, tmp_path, tools, job_id="build-a"
    )
    prepared = _prepare(env_a, tmp_path, "build-a")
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
    identity_dir, key, template_key, writable_key = _key_paths(layout)
    assert key.is_file()
    assert (key.stat().st_mode & 0o777) == 0o600
    assert (identity_dir.stat().st_mode & 0o777) == 0o700
    assert not template_key.exists()
    assert not writable_key.exists()
    assert len(_build_calls(tools)) == 1
    manifest_before = Path(layout.manifest_path).read_bytes()
    key_before = key.read_bytes()

    # A second client on the same recipe reuses the immutable generation and
    # gets an isolated writable copy with a separate persistent home.
    env_b, settings_b, _ = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="build-b",
        client="restricted",
    )
    prepared_b = _prepare(env_b, tmp_path, "build-b")
    assert prepared_b.returncode == 0, prepared_b.stderr
    layout_b = environment_deployment_layout(
        target, "q1", "dev", principal="restricted"
    )
    assert layout_b.private_sandbox != layout.private_sandbox
    assert Path(layout_b.private_sandbox).is_dir()
    assert len(_build_calls(tools)) == 1
    assert Path(layout.manifest_path).read_bytes() == manifest_before
    assert key.read_bytes() == key_before
    assert layout_b.home_base not in str(layout_b.private_sandbox)
    assert settings_a["COMPUTEMCP_IMAGE_DIR"] == settings_b[
        "COMPUTEMCP_IMAGE_DIR"
    ]
    assert layout.private_home != layout_b.private_home

    # Runtime-only edit for a login build (compute hook) must not rebuild.
    _write_config(tmp_path, compute_hook="touch {tmp}/compute-hook-runtime")
    config_rt = load_config(path, token_file=str(tmp_path / "tokens.toml"))
    target_rt = config_rt.targets["site"]
    plan_rt = _plan(config_rt, queue="q1")
    assert plan_rt.recipe_build_revision == plan.recipe_build_revision
    env_rt, settings_rt, _ = _env_for(
        target_rt, plan_rt, tmp_path, tools, job_id="build-rt"
    )
    assert settings_rt["COMPUTEMCP_IMAGE_DIR"] == settings_a[
        "COMPUTEMCP_IMAGE_DIR"
    ]
    prepared_rt = _prepare(env_rt, tmp_path, "build-rt")
    assert prepared_rt.returncode == 0, prepared_rt.stderr
    assert len(_build_calls(tools)) == 1
    assert Path(layout.manifest_path).read_bytes() == manifest_before

    # Changing the selected login module setup changes the generation and
    # builds a new clean artifact while retaining the old generation intact.
    _write_config(tmp_path, login_hook="touch {tmp}/login-hook-rebuilt")
    config_new = load_config(path, token_file=str(tmp_path / "tokens.toml"))
    target_new = config_new.targets["site"]
    plan_new = _plan(config_new, queue="q1")
    env_new, settings_new, _ = _env_for(
        target_new, plan_new, tmp_path, tools, job_id="build-new"
    )
    assert plan_new.recipe_build_revision != plan.recipe_build_revision
    assert settings_new["COMPUTEMCP_BUILD_SETUP_DIGEST"] != settings_a[
        "COMPUTEMCP_BUILD_SETUP_DIGEST"
    ]
    layout_new = environment_deployment_layout(
        target_new, "q1", "dev", principal="alpaka"
    )
    assert layout_new.generation != layout.generation
    prepared_new = _prepare(env_new, tmp_path, "build-new")
    assert prepared_new.returncode == 0, prepared_new.stderr
    assert len(_build_calls(tools)) == 2
    new_manifest = _manifest(layout_new)
    assert new_manifest["build_setup_digest"] == settings_new[
        "COMPUTEMCP_BUILD_SETUP_DIGEST"
    ]
    assert new_manifest["generation"] == layout_new.generation
    # The old generation is retained unchanged for the running job's frozen
    # settings and manifest.
    assert Path(layout.manifest_path).read_bytes() == manifest_before
    assert key.read_bytes() == key_before
    assert Path(layout.sandbox_template).is_dir()
    old_wire, _ = _validated_settings(
        settings_a, job_id="build-a"
    )
    assert old_wire["COMPUTEMCP_IMAGE_DIR"] == layout.image_dir
    assert old_wire["COMPUTEMCP_RECIPE_BUILD_REVISION"] == manifest[
        "recipe_build_revision"
    ]


def test_release_container_host_key_outside_writable_sandbox_and_fail_closed(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="key-guard"
    )
    prepared = _prepare(env, tmp_path, "key-guard")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    identity_dir, key, template_key, writable_key = _key_paths(layout)
    assert key.is_file() and not key.is_symlink()
    assert (key.stat().st_mode & 0o777) == 0o600
    assert (identity_dir.stat().st_mode & 0o777) == 0o700
    assert not template_key.exists()
    assert not writable_key.exists()

    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        start_line = [
            line
            for line in Path(tools["log"]).read_text(encoding="utf-8").splitlines()
            if "instance start" in line
        ][-1]
        assert (
            f"--bind {identity_dir}:/computemcp-identity:ro" in start_line
        ), start_line
        startscript = (
            Path(layout.private_sandbox) / ".singularity.d/startscript"
        ).read_text(encoding="utf-8")
        assert "-r /computemcp-identity/dropbear_ed25519_host_key" in startscript
    finally:
        _kill_banner(settings_file.parent)
        # The writer marker persists until `stop`; release it before the
        # fail-closed host-key checks below.
        released = subprocess.run(
            [
                "bash",
                "-c",
                (
                    f"source {shlex.quote(str(settings_file))}; "
                    "exec bash "
                    f"{shlex.quote(str(BUNDLE_DIR / 'computemcp-container.sh'))} "
                    "sandbox-marker writer-release"
                ),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
            cwd=tmp_path,
        )
        assert released.returncode == 0, released.stderr

    # A host key inside the writable sandbox fails closed at start.
    writable_key.parent.mkdir(parents=True, exist_ok=True)
    writable_key.write_text("leaked-key\n", encoding="utf-8")
    refused = _start_container(settings_file, env, tmp_path)
    assert refused.returncode != 0
    assert "writable sandbox contains a Dropbear host key" in refused.stderr
    writable_key.unlink()

    # Wrong protected-key mode fails closed.
    key.chmod(0o644)
    unsafe = _start_container(settings_file, env, tmp_path)
    assert unsafe.returncode != 0
    assert "mode 0600" in unsafe.stderr
    key.chmod(0o600)

    # A symlinked identity directory cannot be used as protected storage.
    real_identity = identity_dir.with_name("identity.real")
    identity_dir.rename(real_identity)
    identity_dir.symlink_to(real_identity, target_is_directory=True)
    try:
        linked = _start_container(settings_file, env, tmp_path)
        assert linked.returncode != 0
        assert "not a real directory" in linked.stderr
    finally:
        identity_dir.unlink()
        real_identity.rename(identity_dir)

    # A writable identity directory fails closed too.
    identity_dir.chmod(0o755)
    broad = _start_container(settings_file, env, tmp_path)
    assert broad.returncode != 0
    assert "mode 0700" in broad.stderr
    identity_dir.chmod(0o700)


def test_release_module_setup_preflight_and_explicit_init(
    tmp_path, monkeypatch
):
    path, config, target = _load(
        tmp_path,
        login_hook="module load apptainer",
        compute_hook="module load openmpi",
    )
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    module_bin = Path(tools["bindir"]) / "module"
    if module_bin.exists():
        module_bin.unlink()
    env, settings, _ = _env_for(target, plan, tmp_path, tools, job_id="mod-fail")
    env["PATH"] = str(tools["bindir"]) + os.pathsep + "/usr/bin:/bin"
    assert shutil.which("module", path=env["PATH"]) is None
    failed = _prepare(env, tmp_path, "mod-fail")
    assert failed.returncode != 0
    assert "module system is not initialized" in failed.stderr
    assert "source /etc/profile.d/modules.sh" in failed.stderr
    assert _build_calls(tools) == []

    # Explicit site initialization line defines the module function before the
    # module load; the hook succeeds without inheriting the login environment.
    init = tmp_path / "module_init.sh"
    module_log = tmp_path / "module-init.log"
    init.write_text(
        "module() { printf 'module %s\\n' \"$*\" >> \"$MODULE_LOG\"; }\n",
        encoding="utf-8",
    )
    _write_config(
        tmp_path,
        login_hook=f"source {init} && module load apptainer",
        compute_hook="true",
    )
    config2 = load_config(path, token_file=str(tmp_path / "tokens.toml"))
    target2 = config2.targets["site"]
    plan2 = _plan(config2, queue="q1")
    env2, _settings2, _ = _env_for(
        target2,
        plan2,
        tmp_path,
        tools,
        job_id="mod-init",
        extra={"MODULE_LOG": str(module_log)},
    )
    env2["PATH"] = str(tools["bindir"]) + os.pathsep + "/usr/bin:/bin"
    prepared = _prepare(env2, tmp_path, "mod-init")
    assert prepared.returncode == 0, prepared.stderr
    assert module_log.exists()
    assert "module load apptainer" in module_log.read_text(encoding="utf-8")
    assert len(_build_calls(tools)) == 1

    # The compute-node batch hook has its own actionable fail-closed check.
    job_state = tmp_path / "mod-job-state"
    job_state.mkdir()
    settings_file = tmp_path / "mod-job.settings"
    settings_file.write_text(
        "\n".join(
            [
                "export COMPUTEMCP_SYSTEM=site",
                f"export COMPUTEMCP_STATE_DIR={job_state}",
                f"export COMPUTEMCP_BUNDLE_DIR={BUNDLE_DIR}",
                "export COMPUTEMCP_DEPLOYMENT_ID=site/queues/q1/environments/dev",
                "export COMPUTEMCP_COMPUTE_PROVISION_ENV='module load openmpi'",
                "export COMPUTEMCP_SSH_PUBLIC_KEY='ssh-ed25519 AAAA test'",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    job_env = {
        "PATH": str(tools["bindir"]) + os.pathsep + "/usr/bin:/bin",
        "SLURM_JOB_ID": "4321",
        "HOME": str(tmp_path),
    }
    job_failed = subprocess.run(
        ["bash", str(JOB), str(settings_file)],
        capture_output=True,
        text=True,
        timeout=60,
        env=job_env,
        cwd=tmp_path,
    )
    assert job_failed.returncode != 0
    assert "module system is not initialized" in job_failed.stderr
    assert "compute" in job_failed.stderr


def test_release_compute_cold_cache_second_client_home_and_interrupted(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan_q2 = _plan(config, queue="q2")
    tools = _make_tools(tmp_path)
    env_cold, settings_cold, state_cold = _env_for(
        target, plan_q2, tmp_path, tools, job_id="cold-a"
    )
    prepared = _prepare(env_cold, tmp_path, "cold-a")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout_q2 = environment_deployment_layout(
        target, "q2", "dev", principal="alpaka"
    )
    # Login prepare defers the build; the cold generation does not exist yet.
    assert _build_calls(tools) == []
    assert not Path(layout_q2.image_dir).exists()
    assert settings_cold["COMPUTEMCP_BUILD_LOCATION"] == "compute"

    job_env = dict(env_cold)
    job_env["SLURM_JOB_ID"] = "54321"
    stderr_path = tmp_path / "cold-job.stderr"
    job = subprocess.Popen(
        ["bash", str(JOB), str(settings_file)],
        env=job_env,
        cwd=tmp_path,
        stdout=subprocess.DEVNULL,
        stderr=stderr_path.open("wb"),
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if (state_cold / "ready").exists() or job.poll() is not None:
                break
            time.sleep(0.1)
        stderr = stderr_path.read_text(encoding="utf-8", errors="replace")
        assert (state_cold / "ready").exists(), (
            f"cold compute build did not reach ready; stderr:\n{stderr}"
        )
        assert len(_build_calls(tools)) == 1
        manifest = _manifest(layout_q2)
        assert manifest["format_version"] == 2
        assert manifest["build_location"] == "compute"
        assert manifest["build_setup_digest"] == settings_cold[
            "COMPUTEMCP_BUILD_SETUP_DIGEST"
        ]
        identity_dir, key, template_key, writable_key = _key_paths(layout_q2)
        assert key.is_file()
        assert not template_key.exists()
        assert not writable_key.exists()
        start_line = [
            line
            for line in Path(tools["log"]).read_text(encoding="utf-8").splitlines()
            if "instance start" in line
        ][-1]
        assert (
            f"--bind {identity_dir}:/computemcp-identity:ro" in start_line
        ), start_line
        # The resolved account (not a numeric UID) owns the home bind and the
        # intended home is usable by the actual non-root operator account.
        home = Path(layout_q2.private_home)
        assert home.is_dir()
        assert (home.stat().st_mode & 0o777) == 0o700
        assert f"{home}:/home/developer" in start_line
        assert f"{home}:/root" in start_line
        (home / "probe.txt").write_text("usable\n", encoding="utf-8")
        assert (home / "probe.txt").read_text(encoding="utf-8") == "usable\n"
        passwd = (
            Path(layout_q2.private_sandbox) / "etc/passwd"
        ).read_text(encoding="utf-8")
        assert "developer:" in passwd
        shell = (
            Path(layout_q2.private_sandbox)
            / "usr/local/bin/computemcp-developer-shell"
        )
        assert os.access(shell, os.X_OK)
    finally:
        if job.poll() is None:
            with contextlib.suppress(OSError):
                os.killpg(job.pid, signal.SIGTERM)
            with contextlib.suppress(Exception):
                job.wait(timeout=10)

    # Second client on the same recipe reuses the compute-built generation.
    env_b, _settings_b, _ = _env_for(
        target,
        plan_q2,
        tmp_path,
        tools,
        job_id="cold-b",
        client="restricted",
    )
    prepared_b = _prepare(env_b, tmp_path, "cold-b")
    assert prepared_b.returncode == 0, prepared_b.stderr
    assert len(_build_calls(tools)) == 1
    layout_b = environment_deployment_layout(
        target, "q2", "dev", principal="restricted"
    )
    assert layout_b.private_sandbox != layout_q2.private_sandbox
    assert Path(layout_b.private_sandbox).is_dir()

    # Interrupted publication: a leftover hidden staging directory is ignored
    # and never reused; the next build publishes a complete final generation.
    path2, config2, target2 = _load(tmp_path / "interrupted")
    plan2 = _plan(config2, queue="q1")
    tools2 = _make_tools(tmp_path / "interrupted")
    env2, settings2, _ = _env_for(
        target2, plan2, tmp_path / "interrupted", tools2, job_id="int-1"
    )
    layout2 = environment_deployment_layout(
        target2, "q1", "dev", principal="alpaka"
    )
    stale = (
        Path(layout2.environment_dir)
        / "images"
        / f".staging-{layout2.generation}.stale"
    )
    (stale / "sandbox").mkdir(parents=True)
    (stale / "sandbox" / "partial.txt").write_text("partial\n", encoding="utf-8")
    prepared_int = _prepare(env2, tmp_path / "interrupted", "int-1")
    assert prepared_int.returncode == 0, prepared_int.stderr
    assert len(_build_calls(tools2)) == 1
    assert Path(layout2.manifest_path).is_file()
    assert (stale / "sandbox" / "partial.txt").read_text(
        encoding="utf-8"
    ) == "partial\n"

    # Incomplete final generation (template without manifest) fails closed.
    path3, config3, target3 = _load(tmp_path / "incomplete")
    plan3 = _plan(config3, queue="q1")
    tools3 = _make_tools(tmp_path / "incomplete")
    env3, _settings3, _ = _env_for(
        target3, plan3, tmp_path / "incomplete", tools3, job_id="inc-1"
    )
    layout3 = environment_deployment_layout(
        target3, "q1", "dev", principal="alpaka"
    )
    Path(layout3.sandbox_template).mkdir(parents=True)
    partial = _prepare(env3, tmp_path / "incomplete", "inc-1")
    assert partial.returncode != 0
    assert "Incomplete deployment generation" in partial.stderr
    assert _build_calls(tools3) == []
    # An existing template with an incompatible legacy manifest version fails
    # closed instead of being reused for the new build identity.
    stale_manifest = {
        "format_version": 1,
        "target": "site",
        "queue": "q1",
        "environment": "dev",
        "deployment_id": "site/queues/q1/environments/dev",
        "generation": layout3.generation,
        "recipe_build_revision": env3["COMPUTEMCP_RECIPE_BUILD_REVISION"],
        "root_mode": "fakeroot",
        "container_user": "developer",
        "runtime": "apptainer",
        "image": "docker://ubuntu:24.04",
        "gpus": ["nvidia"],
        "build_location": "login",
        "architecture": "x86_64",
        "clean_image": "",
        "image_digest": "",
    }
    Path(layout3.manifest_path).write_text(
        json.dumps(stale_manifest), encoding="utf-8"
    )
    incompatible = _prepare(env3, tmp_path / "incomplete", "inc-1")
    assert incompatible.returncode != 0
    assert "manifest mismatch" in incompatible.stderr.lower()
    assert _build_calls(tools3) == []

    # Missing clean source fails closed before any generation is published.
    path4, config4, target4 = _load(tmp_path / "missing")
    clean_plan = _plan(config4, queue="q1", environment="bench")
    tools4 = _make_tools(tmp_path / "missing")
    env4, settings4, _ = _env_for(
        target4, clean_plan, tmp_path / "missing", tools4, job_id="miss-1"
    )
    layout4 = environment_deployment_layout(
        target4, "q1", "bench", principal="alpaka"
    )
    Path(settings4["COMPUTEMCP_CLEAN_IMAGE"]).unlink()
    missing_source = _prepare(env4, tmp_path / "missing", "miss-1")
    assert missing_source.returncode != 0
    assert "missing" in missing_source.stderr.lower()
    assert not Path(layout4.image_dir).exists()
