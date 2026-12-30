# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""T04 built-wheel installation with a genuinely fresh virtual environment.

Acceptance ID: T04.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest


REPO = Path(__file__).resolve().parents[2]


def _run(argv, *, cwd=None, timeout=180):
    env = dict(os.environ)
    # Run the installed wheel in a clean interpreter environment; an inherited
    # PYTHONPATH=src would shadow the venv package and defeat the smoke test.
    env.pop("PYTHONPATH", None)
    return subprocess.run(
        [str(item) for item in argv],
        cwd=str(cwd) if cwd is not None else None,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )


def test_t04_clean_venv_install_built_wheel_entry_points_help_packaged_helpers_revision(
    tmp_path,
):
    # Build from an isolated copy so the checkout is never polluted.
    src_copy = tmp_path / "wheel-src"
    src_copy.mkdir()
    shutil.copytree(REPO / "src", src_copy / "src")
    shutil.copy2(REPO / "pyproject.toml", src_copy / "pyproject.toml")
    dist = tmp_path / "dist"
    dist.mkdir()
    build = _run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-deps",
            "--no-build-isolation",
            src_copy,
            "-w",
            dist,
        ],
        timeout=180,
    )
    assert build.returncode == 0, build.stdout + build.stderr
    wheels = list(dist.glob("*.whl"))
    assert len(wheels) == 1
    wheel = wheels[0]
    with zipfile.ZipFile(wheel) as archive:
        names = set(archive.namelist())
        assert any(name.endswith("entry_points.txt") for name in names)
        assert any(
            name.endswith("bundles/computemcp-slurm/computemcp-slurm-ops.py")
            for name in names
        )
        assert any(
            name.endswith("bundles/computemcp-slurm/bundle-manifest.json")
            for name in names
        )

    # Install into a fresh isolated venv (dependencies resolved from the
    # container's package source/cache; no source-tree fallback).
    base_python = getattr(sys, "_base_executable", None)
    if not base_python or not os.path.exists(base_python):
        base_python = shutil.which("python3")
    assert base_python
    venv = tmp_path / "venv"
    created = _run([base_python, "-m", "venv", venv], timeout=120)
    assert created.returncode == 0, created.stdout + created.stderr
    vbin = venv / "bin"
    vpython = vbin / "python"
    install = _run(
        [vpython, "-m", "pip", "install", "--disable-pip-version-check", wheel],
        timeout=240,
    )
    assert install.returncode == 0, install.stdout + install.stderr

    # All console scripts exist and the documented help surfaces work.
    for script in (
        "computeMCP-gateway",
        "computeMCP-mcp",
        "computeMCP-gatewayctl",
        "computeMCP-handshake",
        "computeMCP-slurm",
        "computeMCP-vault-signer",
    ):
        assert (vbin / script).is_file(), script
    slurm_help = _run([vbin / "computeMCP-slurm", "--help"])
    assert slurm_help.returncode == 0, slurm_help.stderr
    for word in ("sinfo", "squeue", "sacct"):
        assert word in slurm_help.stdout
    assert "sbatch" in slurm_help.stdout
    ctl_help = _run([vbin / "computeMCP-gatewayctl", "--help"])
    assert ctl_help.returncode == 0, ctl_help.stderr
    for command in (
        "slurm-inspect",
        "target-draft",
        "target-sbatch-test",
        "job-diagnose",
        "draft-export",
        "installer-preview",
        "installer-apply",
    ):
        assert command in ctl_help.stdout
    for script in ("computeMCP-gateway", "computeMCP-handshake"):
        result = _run([vbin / script, "--help"])
        assert result.returncode == 0, (script, result.stderr)
    # Installed shim rejects native submission commands with managed pointers
    # and no shell/native fallback.
    rejected = _run(
        [vbin / "computeMCP-slurm", "--target", "rosi", "sbatch", "job.sh"]
    )
    assert rejected.returncode == 2
    assert "managed" in (rejected.stdout + rejected.stderr).lower()

    # Inspect the installed package data and manifest revision.
    probe = _run(
        [
            vpython,
            "-c",
            "import json, compute_mcp, importlib.metadata as md;"
            "print(json.dumps({"
            "'file': compute_mcp.__file__,"
            "'scripts': sorted(ep.name for ep in md.entry_points(group='console_scripts') if ep.name.startswith('computeMCP'))"
            "}))",
        ]
    )
    assert probe.returncode == 0, probe.stderr
    info = json.loads(probe.stdout.strip())
    assert str(venv) in info["file"]
    assert info["scripts"] == [
        "computeMCP-gateway",
        "computeMCP-gatewayctl",
        "computeMCP-handshake",
        "computeMCP-mcp",
        "computeMCP-slurm",
        "computeMCP-vault-signer",
    ]
    bundle_dir = Path(info["file"]).parent / "bundles" / "computemcp-slurm"
    manifest = json.loads(
        (bundle_dir / "bundle-manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["bundle_revision"] == 7
    assert manifest["helper_protocol"] == 1
    assert manifest["renderer_revision"] == "computemcp-slurm-renderer-v3"
    assert manifest["operations"] == [
        "INSPECT",
        "TEST_ONLY",
        "SUBMIT",
        "OBSERVE",
        "CANCEL",
        "ATTACH",
        "DETACH",
        "DATA_PROBE",
        "DATA_ACTIVATE",
        "DATA_CREATE_SOURCE",
    ]
    assert manifest["remote_costs"]["ATTACH"] == 1
    assert manifest["remote_costs"]["DETACH"] == 1
    assert manifest["remote_costs"]["DATA_PROBE"] == 0
    assert manifest["remote_costs"]["DATA_CREATE_SOURCE"] == 0
    assert manifest["remote_costs"]["DATA_ACTIVATE"] == 0
    assert manifest["data_mounts_v1"] is True
    assert manifest["job_artifacts_v1"] is True
    assert manifest["data_source_create_v1"] is True
    for filename in manifest["files"]:
        assert (bundle_dir / filename).is_file(), filename
    assert "legacy_actions" not in manifest
    helper_text = (bundle_dir / "computemcp-slurm-ops.py").read_text(
        encoding="utf-8"
    )
    assert 'RENDERER_REVISION = "computemcp-slurm-renderer-v3"' in helper_text
    assert "PROTOCOL_VERSION = 1" in helper_text
    mux_text = (bundle_dir / "computemcp-mux.py").read_text(encoding="utf-8")
    assert "PROTOCOL_VERSION = 3" in mux_text
    # The packaged helper advertises the same contract as the manifest.
    caps = _run([vpython, bundle_dir / "computemcp-slurm-ops.py", "--capabilities"])
    assert caps.returncode == 0, caps.stderr
    helper_caps = json.loads(caps.stdout)
    assert helper_caps["protocol_version"] == manifest["helper_protocol"]
    assert helper_caps["operations"] == manifest["operations"]
    assert {"DATA_PROBE", "DATA_CREATE_SOURCE", "DATA_ACTIVATE"} <= set(
        helper_caps["operations"]
    )
    assert helper_caps["data_mounts_v1"] is True
    assert helper_caps["job_artifacts_v1"] is True
    assert helper_caps["data_source_create_v1"] is True
    # Installed MCP server module exposes the new closed tools.
    tools = _run(
        [
            vpython,
            "-c",
            "import asyncio, json;"
            "from compute_mcp.mcp_server import build_server;"
            "names = sorted(t.name for t in asyncio.run(build_server(None).list_tools()));"
            "print(json.dumps(names))",
        ]
    )
    assert tools.returncode == 0, tools.stderr
    names = set(json.loads(tools.stdout.strip()))
    for name in (
        "computeMCP_job_preview",
        "computeMCP_slurm",
        "computeMCP_target_draft",
        "computeMCP_job_test",
        "computeMCP_job_diagnose",
        "computeMCP_job_artifacts",
        "computeMCP_job_artifact_download",
    ):
        assert name in names
