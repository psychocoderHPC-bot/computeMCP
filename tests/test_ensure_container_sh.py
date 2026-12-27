# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Regression tests for ensure-container.sh runtime selection.

A stub docker/podman pair verifies that the script probes candidate runtimes
instead of stopping at the first installed CLI, honours
COMPUTEMCP_ENSURE_CONTAINER_RUNTIME, ignores the gateway's
COMPUTEMCP_CONTAINER_RUNTIME provision contract variable, and only reports a
failure after no candidate runtime can inspect the container.
"""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
SCRIPTS = (
    REPO / "scripts" / "ensure-container.sh",
    REPO / "examples" / "ensure-container.sh",
)

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None, reason="bash is required for the shell tests"
)


@pytest.fixture(params=SCRIPTS, ids=lambda path: path.parent.name)
def script(request) -> Path:
    return request.param


def _stage_bin(tmp_path: Path) -> Path:
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for tool in ("bash", "cat", "seq", "sleep"):
        target = shutil.which(tool)
        assert target is not None, f"{tool} not found"
        (bindir / tool).symlink_to(target)
    return bindir


def _stub_runtime(
    bindir: Path,
    name: str,
    calls: Path,
    *,
    inspect_ok: bool,
    state: str = "running",
) -> Path:
    state_file = bindir / f"{name}.state"
    state_file.write_text(f"{state}\n", encoding="utf-8")
    path = bindir / name
    path.write_text(
        "#!/usr/bin/env bash\n"
        "set -eu\n"
        f"printf '%s\\n' \"$*\" >> {shlex.quote(str(calls))}\n"
        'case "${1:-}" in\n'
        "  container)\n"
        '    if [ "${2:-}" = "inspect" ]; then\n'
        f"      exit {0 if inspect_ok else 1}\n"
        "    fi\n"
        "    exit 1\n"
        "    ;;\n"
        "  inspect)\n"
        f"    cat {shlex.quote(str(state_file))}\n"
        "    ;;\n"
        "  start)\n"
        f"    printf 'running\\n' > {shlex.quote(str(state_file))}\n"
        "    ;;\n"
        "  *)\n"
        "    exit 1\n"
        "    ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


def _run(
    script: Path,
    bindir: Path,
    extra_env: dict[str, str] | None = None,
):
    env = dict(os.environ)
    env["PATH"] = str(bindir)
    env.pop("COMPUTEMCP_CONTAINER_NAME", None)
    env.pop("COMPUTEMCP_ENSURE_CONTAINER_RUNTIME", None)
    env.pop("COMPUTEMCP_CONTAINER_RUNTIME", None)
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [str(script)],
        env=env,
        text=True,
        capture_output=True,
        timeout=60,
    )


def test_scripts_copies_stay_identical():
    first, second = (path.read_text(encoding="utf-8") for path in SCRIPTS)
    assert first == second


def test_falls_back_to_podman_when_docker_inspect_fails(tmp_path, script):
    bindir = _stage_bin(tmp_path)
    docker_calls = tmp_path / "docker.calls"
    podman_calls = tmp_path / "podman.calls"
    _stub_runtime(bindir, "docker", docker_calls, inspect_ok=False)
    _stub_runtime(bindir, "podman", podman_calls, inspect_ok=True)

    result = _run(script, bindir)

    assert result.returncode == 0, result.stderr
    docker_log = docker_calls.read_text(encoding="utf-8")
    podman_log = podman_calls.read_text(encoding="utf-8")
    assert "container inspect computeMCP-container" in docker_log
    assert "container inspect computeMCP-container" in podman_log
    assert "start" not in podman_log


def test_starts_container_found_by_fallback_runtime(tmp_path, script):
    bindir = _stage_bin(tmp_path)
    docker_calls = tmp_path / "docker.calls"
    podman_calls = tmp_path / "podman.calls"
    _stub_runtime(bindir, "docker", docker_calls, inspect_ok=False)
    _stub_runtime(
        bindir, "podman", podman_calls, inspect_ok=True, state="stopped"
    )

    result = _run(script, bindir)

    assert result.returncode == 0, result.stderr
    podman_log = podman_calls.read_text(encoding="utf-8")
    assert "start computeMCP-container" in podman_log


def test_reports_failure_only_when_no_candidate_knows_container(tmp_path, script):
    bindir = _stage_bin(tmp_path)
    docker_calls = tmp_path / "docker.calls"
    podman_calls = tmp_path / "podman.calls"
    _stub_runtime(bindir, "docker", docker_calls, inspect_ok=False)
    _stub_runtime(bindir, "podman", podman_calls, inspect_ok=False)

    result = _run(script, bindir)

    assert result.returncode == 1
    assert "no candidate runtime could inspect container" in result.stderr
    assert "tried: docker podman" in result.stderr
    assert "container inspect computeMCP-container" in docker_calls.read_text(
        encoding="utf-8"
    )
    assert "container inspect computeMCP-container" in podman_calls.read_text(
        encoding="utf-8"
    )


def test_gateway_container_runtime_env_does_not_restrict_selection(
    tmp_path, script
):
    bindir = _stage_bin(tmp_path)
    docker_calls = tmp_path / "docker.calls"
    podman_calls = tmp_path / "podman.calls"
    _stub_runtime(bindir, "docker", docker_calls, inspect_ok=False)
    _stub_runtime(bindir, "podman", podman_calls, inspect_ok=True)

    result = _run(
        script, bindir, {"COMPUTEMCP_CONTAINER_RUNTIME": "apptainer"}
    )

    assert result.returncode == 0, result.stderr
    assert "container inspect computeMCP-container" in podman_calls.read_text(
        encoding="utf-8"
    )


def test_override_restricts_runtime_selection(tmp_path, script):
    bindir = _stage_bin(tmp_path)
    docker_calls = tmp_path / "docker.calls"
    podman_calls = tmp_path / "podman.calls"
    _stub_runtime(bindir, "docker", docker_calls, inspect_ok=True)
    _stub_runtime(bindir, "podman", podman_calls, inspect_ok=True)

    result = _run(
        script,
        bindir,
        {"COMPUTEMCP_ENSURE_CONTAINER_RUNTIME": "podman"},
    )

    assert result.returncode == 0, result.stderr
    assert not docker_calls.exists()
    assert "container inspect computeMCP-container" in podman_calls.read_text(
        encoding="utf-8"
    )


def test_override_rejects_unsupported_runtime(tmp_path, script):
    bindir = _stage_bin(tmp_path)
    docker_calls = tmp_path / "docker.calls"
    podman_calls = tmp_path / "podman.calls"
    _stub_runtime(bindir, "docker", docker_calls, inspect_ok=True)
    _stub_runtime(bindir, "podman", podman_calls, inspect_ok=True)

    result = _run(
        script,
        bindir,
        {"COMPUTEMCP_ENSURE_CONTAINER_RUNTIME": "apptainer"},
    )

    assert result.returncode == 1
    assert "unsupported COMPUTEMCP_ENSURE_CONTAINER_RUNTIME" in result.stderr
    assert not docker_calls.exists()
    assert not podman_calls.exists()


def test_override_rejects_missing_runtime(tmp_path, script):
    bindir = _stage_bin(tmp_path)
    docker_calls = tmp_path / "docker.calls"
    _stub_runtime(bindir, "docker", docker_calls, inspect_ok=True)

    result = _run(
        script,
        bindir,
        {"COMPUTEMCP_ENSURE_CONTAINER_RUNTIME": "podman"},
    )

    assert result.returncode == 1
    assert "requested runtime 'podman' not found" in result.stderr
    assert not docker_calls.exists()


def test_neither_runtime_installed_reports_both_missing(tmp_path, script):
    bindir = _stage_bin(tmp_path)

    result = _run(script, bindir)

    assert result.returncode == 1
    assert "neither docker nor podman found" in result.stderr
