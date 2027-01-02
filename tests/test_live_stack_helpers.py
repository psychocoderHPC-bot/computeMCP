# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Hermetic regressions for live-stack token handling and private artifacts.

Covers the LiveStack fixture representation, recursive bearer-token redaction
of uploaded log artifacts, atomic 0600 render output and removal of plaintext
tokens from the gateway process environment.
"""

from __future__ import annotations

import importlib.util
import os
import shlex
import signal
import stat
import subprocess
import sys
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
LIVE_HELPERS = REPO / "tests_live" / "live_helpers.py"
REDACT_TOKENS = REPO / "scripts" / "ci" / "live_stack" / "redact_tokens.py"
RENDER_CONFIG = REPO / "scripts" / "ci" / "live_stack" / "render_config.py"
COMMON = REPO / "scripts" / "ci" / "live_stack" / "common.sh"
PYTEST_CAPTURE = REPO / "scripts" / "ci" / "live_stack" / "pytest_capture.sh"
CLIENTS = (
    "live",
    "live2",
    "late",
    "quota",
    "conc1",
    "conc2",
    "viewer",
    "operator",
)


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_live_stack_repr_hides_all_tokens(monkeypatch):
    module = _load_module("live_helpers_repr_test", LIVE_HELPERS)
    sentinels = {
        client: f"SUPER-SECRET-TOKEN-{client}-{{not-redacted}}"
        for client in CLIENTS
    }
    stack = module.LiveStack(
        runtime="docker",
        host_key_mode="secured",
        config_file=Path("/tmp/cmcp-live-gateway/config.toml"),
        base_url="http://127.0.0.1:2222",
        gateway_log=Path("/tmp/cmcp-live-logs/gateway.log"),
        slurm_conf="/tmp/cmcp-live-slurm/slurm.conf",
        storage=Path("/tmp/cmcp-live-storage"),
        homes=Path("/tmp/cmcp-live-homes"),
        direct_storage=Path("/tmp/cmcp-live-direct-storage"),
        direct_homes=Path("/tmp/cmcp-live-direct-homes"),
        direct_bundle=Path("/tmp/cmcp-live-direct-bundle"),
        direct_bin=Path("/tmp/cmcp-live-direct-bin"),
        tokens=dict(sentinels),
    )
    rendered = f"{stack!r}\n{stack}"
    for secret in sentinels.values():
        assert secret not in rendered
    assert stack.token("live") == sentinels["live"]
    assert stack.all_tokens == [sentinels[name] for name in CLIENTS]

    # The pytest fixture builds LiveStack.from_env(); its repr must be safe too.
    env_values = {
        "COMPUTEMCP_LIVE_CI": "1",
        "COMPUTEMCP_LIVE_RUNTIME": "apptainer",
        "COMPUTEMCP_LIVE_HOST_KEY_MODE": "off",
        "COMPUTEMCP_LIVE_CONFIG_FILE": "/tmp/cmcp-live-gateway/config.toml",
        "COMPUTEMCP_LIVE_GATEWAY": "http://127.0.0.1:2222/",
        "COMPUTEMCP_LIVE_GATEWAY_LOG": "/tmp/cmcp-live-logs/gateway.log",
        "COMPUTEMCP_LIVE_SLURM_CONF": "/tmp/cmcp-live-slurm/slurm.conf",
        "COMPUTEMCP_LIVE_STORAGE": "/tmp/cmcp-live-storage",
        "COMPUTEMCP_LIVE_HOMES": "/tmp/cmcp-live-homes",
        "COMPUTEMCP_LIVE_DATA_ROOT": "/cmcp-live-data-test",
        "COMPUTEMCP_LIVE_GATEWAY_STATE": "/tmp/cmcp-live-gateway/state",
        "COMPUTEMCP_LIVE_GATEWAY_PID_FILE": "/tmp/cmcp-live-gateway/gateway.pid",
        "COMPUTEMCP_LIVE_GATEWAY_CMD_FILE": "/tmp/cmcp-live-gateway/gateway.cmd",
        "COMPUTEMCP_LIVE_ROUTE_USER": "runner",
        "COMPUTEMCP_LIVE_DIRECT_STORAGE": "/tmp/cmcp-live-direct-storage",
        "COMPUTEMCP_LIVE_DIRECT_HOMES": "/tmp/cmcp-live-direct-homes",
        "COMPUTEMCP_LIVE_DIRECT_BUNDLE": "/tmp/cmcp-live-direct-bundle",
        "COMPUTEMCP_LIVE_DIRECT_BIN": "/tmp/cmcp-live-direct-bin",
    }
    for client in CLIENTS:
        env_values[f"COMPUTEMCP_LIVE_TOKEN_{client.upper()}"] = (
            f"ENV-SECRET-{client}-token"
        )
    for key, value in env_values.items():
        monkeypatch.setenv(key, value)
    fixture_stack = module.LiveStack.from_env()
    fixture_repr = f"{fixture_stack!r}\n{fixture_stack}"
    for key, value in env_values.items():
        if key.startswith("COMPUTEMCP_LIVE_TOKEN_"):
            assert value not in fixture_repr
    assert fixture_stack.token("viewer") == "ENV-SECRET-viewer-token"


def test_redact_tokens_removes_all_bearer_values_from_log_artifacts(tmp_path):
    token_live = "tok-live-secret-value-123456"
    token_operator = "tok-operator-secret-value-abcdef"
    root = tmp_path / "logs"
    nested = root / "state" / "nested"
    nested.mkdir(parents=True)
    pytest_log = root / "pytest.log"
    pytest_xml = root / "pytest.xml"
    binary = nested / "artifact.bin"
    unchanged = root / "plain.txt"

    pytest_log.write_text(
        f"failure detail {token_live} and {token_operator}\n", encoding="utf-8"
    )
    pytest_log.chmod(0o640)
    pytest_xml.write_text(
        f"<failure>{token_operator}</failure>\n", encoding="utf-8"
    )
    binary.write_bytes(b"prefix\x00" + token_live.encode() + b"\xffsuffix")
    unchanged.write_text("nothing secret here\n", encoding="utf-8")

    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_LIVE_TOKEN_")
    }
    env["COMPUTEMCP_LIVE_TOKEN_LIVE"] = token_live
    env["COMPUTEMCP_LIVE_TOKEN_OPERATOR"] = token_operator
    result = subprocess.run(
        [sys.executable, str(REDACT_TOKENS), str(root)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    for secret in (token_live, token_operator):
        assert secret not in result.stdout
        assert secret not in result.stderr
    assert token_live not in pytest_log.read_text(encoding="utf-8")
    assert token_operator not in pytest_log.read_text(encoding="utf-8")
    assert "[REDACTED]" in pytest_log.read_text(encoding="utf-8")
    assert stat.S_IMODE(pytest_log.stat().st_mode) == 0o640
    assert token_operator not in pytest_xml.read_text(encoding="utf-8")
    assert token_live.encode() not in binary.read_bytes()
    assert b"prefix\x00" in binary.read_bytes() and b"\xffsuffix" in binary.read_bytes()
    assert unchanged.read_text(encoding="utf-8") == "nothing secret here\n"


def test_redact_tokens_rewrites_writable_file_in_readonly_directory(
    tmp_path, monkeypatch
):
    module = _load_module("redact_tokens_readonly_dir_test", REDACT_TOKENS)
    root = tmp_path / "logs"
    root.mkdir()
    artifact = root / "pytest.log"
    artifact.write_text("token secret-value\n", encoding="utf-8")
    artifact.chmod(0o666)
    root.chmod(0o555)
    if os.geteuid() == 0:
        real_open = os.open

        def deny_tmp(path, flags, mode=0o777):
            if str(path).endswith(".tmp"):
                raise PermissionError(13, "Permission denied", str(path))
            return real_open(path, flags, mode)

        monkeypatch.setattr(module.os, "open", deny_tmp)
    try:
        assert module.redact_tree(root, [b"secret-value"]) == 1
        content = artifact.read_text(encoding="utf-8")
        assert "secret-value" not in content
        assert "[REDACTED]" in content
        assert stat.S_IMODE(artifact.stat().st_mode) == 0o666
        assert list(root.iterdir()) == [artifact]
    finally:
        root.chmod(0o755)


def test_redact_tokens_rejects_verification_failure(tmp_path, monkeypatch):
    module = _load_module("redact_tokens_verify_test", REDACT_TOKENS)
    artifact = tmp_path / "pytest.log"
    artifact.write_text("secret-value\n", encoding="utf-8")
    monkeypatch.setattr(module, "_replace_file", lambda path, data, mode: None)
    with pytest.raises(RuntimeError, match="token remained"):
        module.redact_tree(tmp_path, [b"secret-value"])
    assert "secret-value" in artifact.read_text(encoding="utf-8")


def test_redact_tokens_fails_when_subdirectory_cannot_be_traversed(
    tmp_path, monkeypatch, capsys
):
    module = _load_module("redact_tokens_walk_error_test", REDACT_TOKENS)
    blocked = tmp_path / "blocked"
    blocked.mkdir()
    artifact = blocked / "pytest.log"
    artifact.write_text("secret-value\n", encoding="utf-8")
    real_scandir = os.scandir

    def failing_scandir(path="."):
        if Path(path) == blocked:
            raise PermissionError(13, "Permission denied", str(blocked))
        return real_scandir(path)

    monkeypatch.setattr(module.os, "scandir", failing_scandir)
    with pytest.raises(RuntimeError, match="cannot traverse log directory"):
        module.redact_tree(tmp_path, [b"secret-value"])

    monkeypatch.setenv("COMPUTEMCP_LIVE_TOKEN_LIVE", "secret-value")
    monkeypatch.setattr(sys, "argv", ["redact_tokens.py", str(tmp_path)])
    assert module.main() == 1
    assert "cannot traverse log directory" in capsys.readouterr().err
    assert "secret-value" in artifact.read_text(encoding="utf-8")


def test_render_config_writes_private_files_atomically(tmp_path):
    config_file = tmp_path / "gateway" / "config.toml"
    tokens_file = tmp_path / "gateway" / "tokens.toml"
    env_file = tmp_path / "stack" / "state.env"
    command = [
        sys.executable,
        str(RENDER_CONFIG),
        "--runtime",
        "docker",
        "--host-key-mode",
        "off",
        "--config-file",
        str(config_file),
        "--tokens-file",
        str(tokens_file),
        "--env-file",
        str(env_file),
        "--route-user",
        "runner",
        "--route-pin",
        "SHA256:" + "A" * 43,
        "--ssh-config",
        str(tmp_path / "ssh_config"),
        "--container-key",
        str(tmp_path / "container_key"),
        "--gateway-port",
        "2222",
        "--root",
        str(tmp_path / "root"),
        "--logs",
        str(tmp_path / "logs"),
        "--storage-root",
        str(tmp_path / "storage"),
        "--home-base",
        str(tmp_path / "homes"),
        "--host-home",
        str(tmp_path / "host-home"),
        "--bundle-dir",
        str(tmp_path / "bundle"),
        "--slurm-conf",
        str(tmp_path / "slurm.conf"),
        "--direct-storage-root",
        str(tmp_path / "direct-storage"),
        "--direct-home-base",
        str(tmp_path / "direct-homes"),
        "--direct-bundle-dir",
        str(tmp_path / "direct-bundle"),
        "--direct-bin",
        str(tmp_path / "direct-bin"),
        "--data-root",
        "/cmcp-live-data-test",
    ]
    result = subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr
    for path in (config_file, tokens_file, env_file):
        assert path.is_file()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600, path
    rendered_env = env_file.read_text(encoding="utf-8")
    assert "COMPUTEMCP_LIVE_TOKEN_LIVE=" in rendered_env
    assert "COMPUTEMCP_LIVE_TOKEN_LATE=" in rendered_env
    assert "COMPUTEMCP_LIVE_DATA_ROOT=/cmcp-live-data-test" in rendered_env
    assert "COMPUTEMCP_LIVE_GATEWAY_PID_FILE=" in rendered_env
    assert "COMPUTEMCP_LIVE_GATEWAY_CMD_FILE=" in rendered_env
    leftovers = [
        path
        for path in tmp_path.rglob("*")
        if path.is_file() and path.name.endswith(".tmp")
    ]
    assert leftovers == []


def _render_live_config(
    tmp_path: Path,
    *,
    host_key_mode: str,
    container_pin: str = "",
    direct_pin: str = "",
    runtime: str = "docker",
    extra_args=(),
):
    config_file = tmp_path / "gateway" / "config.toml"
    command = [
        sys.executable,
        str(RENDER_CONFIG),
        "--runtime",
        runtime,
        "--host-key-mode",
        host_key_mode,
        "--container-host-key-pin",
        container_pin,
        "--direct-container-host-key-pin",
        direct_pin,
        "--config-file",
        str(config_file),
        "--tokens-file",
        str(tmp_path / "gateway" / "tokens.toml"),
        "--env-file",
        str(tmp_path / "stack" / "state.env"),
        "--route-user",
        "runner",
        "--route-pin",
        "SHA256:" + "A" * 43,
        "--ssh-config",
        str(tmp_path / "ssh_config"),
        "--container-key",
        str(tmp_path / "container_key"),
        "--gateway-port",
        "2222",
        "--root",
        str(tmp_path / "root"),
        "--logs",
        str(tmp_path / "logs"),
        "--storage-root",
        str(tmp_path / "storage"),
        "--home-base",
        str(tmp_path / "homes"),
        "--host-home",
        str(tmp_path / "host-home"),
        "--bundle-dir",
        str(tmp_path / "bundle"),
        "--slurm-conf",
        str(tmp_path / "slurm.conf"),
        "--direct-storage-root",
        str(tmp_path / "direct-storage"),
        "--direct-home-base",
        str(tmp_path / "direct-homes"),
        "--direct-bundle-dir",
        str(tmp_path / "direct-bundle"),
        "--direct-bin",
        str(tmp_path / "direct-bin"),
        "--data-root",
        "/cmcp-live-data-test",
        *extra_args,
    ]
    return command, config_file


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_render_config_gives_limits_only_without_slurm(tmp_path, runtime):
    from compute_mcp.config import load_config

    command, config_file = _render_live_config(
        tmp_path, host_key_mode="off", runtime=runtime
    )
    subprocess.run(command, check=True, capture_output=True, timeout=30)
    targets = load_config(config_file).targets
    assert {targets[name].container.runtime for name in targets} == {runtime}
    limits = {name: targets[name].container.memory_swap_mib for name in targets}
    assert limits == {"live": None, "live_direct": None, "direct": 2048}


def test_render_config_apptainer_host_key_off_includes_derived_environment(
    tmp_path,
):
    import tomllib

    from compute_mcp.config import load_config

    command, config_file = _render_live_config(
        tmp_path, host_key_mode="off", runtime="apptainer"
    )
    rendered = subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=30
    )
    assert rendered.returncode == 0, rendered.stderr
    loaded = load_config(config_file)
    environments = loaded.policy_snapshot.targets["live"].queues[
        "cpu"
    ].environments
    assert "ubuntu-derived" in environments
    derived = environments["ubuntu-derived"]
    assert derived.root_mode == "clean"
    assert derived.clean_image is None
    assert derived.image_digest is None
    assert derived.host_key_sha256 is None
    assert derived.image == "docker://ubuntu:24.04"
    assert derived.build_location == "login"
    assert environments["ubuntu"].root_mode == "fakeroot"
    assert "ubuntu-inherited" in environments
    inherited = environments["ubuntu-inherited"]
    assert inherited.root_mode is None
    assert inherited.clean_image is None
    assert inherited.image_digest is None
    assert inherited.host_key_sha256 is None
    assert inherited.image == "docker://ubuntu:24.04"
    assert inherited.build_location == "login"
    assert "root_mode" not in inherited.defaults_origin
    raw_config = tomllib.loads(config_file.read_text(encoding="utf-8"))
    inherited_raw = raw_config["targets"]["live"]["queues"]["cpu"][
        "environments"
    ]["ubuntu-inherited"]
    assert "root_mode" not in inherited_raw
    assert "clean-image" not in inherited_raw
    assert "image-digest" not in inherited_raw
    assert "host_key_sha256" not in inherited_raw
    assert (
        raw_config["targets"]["live"]["root_mode"] == "fakeroot"
    )


def test_render_config_secured_and_unauthorized_clients_omit_inherited_env(
    tmp_path,
):
    import tomllib

    live_pin = "SHA256:" + "L" * 43
    direct_pin = "SHA256:" + "D" * 43
    off_command, off_config = _render_live_config(
        tmp_path / "off",
        host_key_mode="off",
        runtime="apptainer",
    )
    off = subprocess.run(
        off_command, check=False, capture_output=True, text=True, timeout=30
    )
    assert off.returncode == 0, off.stderr
    off_data = tomllib.loads(off_config.read_text(encoding="utf-8"))
    off_envs = off_data["targets"]["live"]["queues"]["cpu"]["environments"]
    assert "ubuntu-inherited" in off_envs
    assert "ubuntu-derived" in off_envs
    for client_id in (
        "late",
        "quota",
        "conc1",
        "conc2",
        "viewer",
        "operator",
    ):
        queue_access = off_data["clients"][client_id]["access"]["live"][
            "queues"
        ]["cpu"]
        granted = queue_access.get("environments", [])
        assert "ubuntu-inherited" not in granted, client_id
        assert "ubuntu-derived" not in granted, client_id
    for client_id in ("live", "live2"):
        granted = off_data["clients"][client_id]["access"]["live"][
            "queues"
        ]["cpu"]["environments"]
        assert "ubuntu-inherited" in granted, client_id
        assert "ubuntu-derived" in granted, client_id

    secured_command, secured_config = _render_live_config(
        tmp_path / "secured",
        host_key_mode="secured",
        runtime="apptainer",
        container_pin=live_pin,
        direct_pin=direct_pin,
        extra_args=[
            "--clean-image",
            "/tmp/cmcp-live-stack/clean/ubuntu-clean.sif",
            "--clean-image-digest",
            "sha256:" + "0" * 64,
            "--clean-host-key-pin",
            "SHA256:" + "C" * 43,
        ],
    )
    secured = subprocess.run(
        secured_command, check=False, capture_output=True, text=True, timeout=30
    )
    assert secured.returncode == 0, secured.stderr
    secured_data = tomllib.loads(secured_config.read_text(encoding="utf-8"))
    secured_envs = secured_data["targets"]["live"]["queues"]["cpu"][
        "environments"
    ]
    assert "ubuntu-inherited" not in secured_envs
    assert "ubuntu-derived" not in secured_envs
    assert "ubuntu-clean" in secured_envs


def test_render_config_pins_live_direct_environment_only_when_secured(tmp_path):
    import tomllib

    live_pin = "SHA256:" + "L" * 43
    direct_pin = "SHA256:" + "D" * 43

    secured_command, secured_config = _render_live_config(
        tmp_path / "secured",
        host_key_mode="secured",
        container_pin=live_pin,
        direct_pin=direct_pin,
    )
    secured = subprocess.run(
        secured_command, check=False, capture_output=True, text=True, timeout=30
    )
    assert secured.returncode == 0, secured.stderr
    secured_data = tomllib.loads(secured_config.read_text(encoding="utf-8"))
    assert (
        secured_data["targets"]["live"]["queues"]["cpu"]["environments"]["ubuntu"][
            "host_key_sha256"
        ]
        == live_pin
    )
    assert (
        secured_data["targets"]["live_direct"]["queues"]["cpu"]["environments"][
            "ubuntu"
        ]["host_key_sha256"]
        == direct_pin
    )
    assert secured_data["targets"]["live_direct"]["host_key_check"] == "accept-new"
    assert secured_data["targets"]["direct"]["host_key_check"] == "accept-new"
    assert "host_key_sha256" not in secured_data["targets"]["direct"]

    off_command, off_config = _render_live_config(
        tmp_path / "off", host_key_mode="off"
    )
    off = subprocess.run(
        off_command, check=False, capture_output=True, text=True, timeout=30
    )
    assert off.returncode == 0, off.stderr
    off_data = tomllib.loads(off_config.read_text(encoding="utf-8"))
    assert (
        "host_key_sha256"
        not in off_data["targets"]["live"]["queues"]["cpu"]["environments"][
            "ubuntu"
        ]
    )
    assert (
        "host_key_sha256"
        not in off_data["targets"]["live_direct"]["queues"]["cpu"][
            "environments"
        ]["ubuntu"]
    )
    assert off_data["targets"]["direct"]["host_key_check"] == "off"
    assert "host_key_sha256" not in off_data["targets"]["direct"]

    missing_command, _ = _render_live_config(
        tmp_path / "missing",
        host_key_mode="secured",
        container_pin=live_pin,
    )
    missing = subprocess.run(
        missing_command, check=False, capture_output=True, text=True, timeout=30
    )
    assert missing.returncode != 0
    assert "--direct-container-host-key-pin" in missing.stderr

    from compute_mcp.config import ConfigError, load_config, pin_host_key

    secured_loaded = load_config(secured_config)
    direct_target = secured_loaded.targets["direct"]
    assert direct_target.needs_host_key
    assert direct_target.host_key_sha256 is None
    tofu_pin = "SHA256:" + "T" * 43
    pinned = pin_host_key(secured_loaded, direct_target, tofu_pin)
    assert pinned.targets["direct"].host_key_sha256 == tofu_pin
    written = tomllib.loads(secured_config.read_text(encoding="utf-8"))
    assert written["targets"]["direct"]["host_key_check"] == "accept-new"
    assert written["targets"]["direct"]["host_key_sha256"] == tofu_pin
    assert (
        written["targets"]["live_direct"]["queues"]["cpu"]["environments"][
            "ubuntu"
        ]["host_key_sha256"]
        == direct_pin
    )
    off_loaded = load_config(off_config)
    assert not off_loaded.targets["direct"].needs_host_key
    with pytest.raises(ConfigError):
        pin_host_key(off_loaded, off_loaded.targets["direct"], tofu_pin)


def test_provision_derives_home_dirs_for_all_rendered_environments(tmp_path):
    provision = (
        REPO / "scripts" / "ci" / "live_stack" / "provision.sh"
    ).read_text(encoding="utf-8")
    marker = "<<'PYCONFIGENVS'\n"
    start = provision.index(marker) + len(marker)
    end = provision.index("\nPYCONFIGENVS\n", start)
    snippet = provision[start:end]

    render_root = tmp_path / "render"
    command, config_file = _render_live_config(
        render_root,
        runtime="apptainer",
        host_key_mode="secured",
        container_pin="SHA256:" + "L" * 43,
        direct_pin="SHA256:" + "D" * 43,
        extra_args=[
            "--clean-image",
            "/tmp/cmcp-live-stack/clean/ubuntu-clean.sif",
            "--clean-image-digest",
            "sha256:" + "0" * 64,
            "--clean-host-key-pin",
            "SHA256:" + "C" * 43,
        ],
    )
    rendered = subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=30
    )
    assert rendered.returncode == 0, rendered.stderr
    homes = render_root / "homes"
    derived = subprocess.run(
        [sys.executable, "-c", snippet, str(config_file), str(homes)],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert derived.returncode == 0, derived.stderr
    paths = set(derived.stdout.splitlines())
    assert str(homes / "live/queues/cpu/environments/ubuntu") in paths
    assert str(homes / "live/queues/cpu/environments/ubuntu-clean") in paths
    assert str(homes / "live/workspaces/shared") in paths
    assert str(homes / "live/workspaces/agents") in paths
    assert str(homes / "live_direct/workspaces/agents") in paths


FAKE_PYTEST_PYTHON = r"""#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = "-m" ] && [ "${2:-}" = "pytest" ]; then
    shift 2
    printf '%s\n' "$@" > "${FAKE_PYTEST_ARGS_LOG:?}"
    token="${FAKE_TEST_TOKEN:?}"
    xml=""
    base=""
    for arg in "$@"; do
        case "$arg" in
            --junitxml=*) xml="${arg#--junitxml=}" ;;
            --basetemp=*) base="${arg#--basetemp=}" ;;
        esac
    done
    if [ -n "$xml" ]; then
        mkdir -p "$(dirname "$xml")"
        printf '<failure>%s</failure>\n' "$token" > "$xml"
    fi
    if [ -n "$base" ]; then
        mkdir -p "$base"
        printf 'artifact %s\n' "$token" > "$base/artifact.txt"
    fi
    if [ -n "${COMPUTEMCP_LIVE_PYTEST_ARTIFACTS:-}" ]; then
        mkdir -p "$COMPUTEMCP_LIVE_PYTEST_ARTIFACTS"
        printf 'env-artifact %s\n' "$token"             > "$COMPUTEMCP_LIVE_PYTEST_ARTIFACTS/env-artifact.txt"
    fi
    printf 'raw stdout %s\n' "$token"
    printf 'raw stderr %s\n' "$token" >&2
    if [ -n "${FAKE_PYTEST_READY:-}" ]; then : > "$FAKE_PYTEST_READY"; fi
    if [ -n "${FAKE_PYTEST_SLEEP:-}" ]; then sleep "$FAKE_PYTEST_SLEEP"; fi
    exit "${FAKE_PYTEST_RC:-0}"
fi
if [ "${FAKE_PYTEST_FAIL_REDACT:-0}" = 1 ]; then
    echo 'simulated redaction failure' >&2
    exit 1
fi
exec "${REAL_PYTHON:?}" "$@"
"""


def _pytest_capture_harness(tmp_path: Path, *, extra_env=None, path_prefix=None):
    live_root = tmp_path / "live-root"
    live_logs = tmp_path / "live-logs"
    fake_python = tmp_path / "fake-python"
    fake_python.write_text(FAKE_PYTEST_PYTHON, encoding="utf-8")
    fake_python.chmod(0o755)
    args_log = tmp_path / "pytest-args.txt"
    runner = tmp_path / "runner.sh"
    runner.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"source {shlex.quote(str(PYTEST_CAPTURE))}\n"
        "set +e\n"
        "run_pytest_capture\n"
        "rc=$?\n"
        "set -e\n"
        "printf '__RC__=%s\\n' \"$rc\"\n"
        "exit \"$rc\"\n",
        encoding="utf-8",
    )
    runner.chmod(0o755)
    token = "CAPTURE-SECRET-TOKEN-1234567890"
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_LIVE_TOKEN_")
        and not key.startswith("PYTEST_CAPTURE_")
    }
    env.update(
        {
            "LIVE_ROOT": str(live_root),
            "LIVE_LOGS": str(live_logs),
            "PYTHON_BIN": str(fake_python),
            "REAL_PYTHON": sys.executable,
            "SCRIPT_DIR": str(REPO / "scripts" / "ci" / "live_stack"),
            "COMPUTEMCP_LIVE_TOKEN_LIVE": token,
            "FAKE_TEST_TOKEN": token,
            "FAKE_PYTEST_ARGS_LOG": str(args_log),
            "FAKE_PYTEST_RC": "0",
        }
    )
    if path_prefix is not None:
        env["PATH"] = str(path_prefix) + os.pathsep + env.get("PATH", "")
    if extra_env:
        env.update({str(key): str(value) for key, value in extra_env.items()})
    return runner, env, live_root, live_logs, token, args_log


def _assert_no_token_in_tree(root: Path, token: str) -> None:
    if not root.exists():
        return
    for path in root.rglob("*"):
        if path.is_file() and not path.is_symlink():
            assert token.encode() not in path.read_bytes(), path


def test_run_pytest_capture_success_redacts_outputs_and_preserves_rc(tmp_path):
    runner, env, live_root, live_logs, token, args_log = _pytest_capture_harness(
        tmp_path, extra_env={"FAKE_PYTEST_RC": "7"}
    )
    result = subprocess.run(
        ["bash", str(runner)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 7
    assert "__RC__=7" in result.stdout
    assert token not in result.stdout
    assert token not in result.stderr
    assert "[REDACTED]" in result.stdout

    for relative in (
        "pytest.log",
        "pytest.xml",
        "pytest-artifacts/tmp/artifact.txt",
        "pytest-artifacts/env-artifact.txt",
    ):
        path = live_logs / relative
        assert path.is_file(), relative
        assert token.encode() not in path.read_bytes(), relative
        assert b"[REDACTED]" in path.read_bytes(), relative
    _assert_no_token_in_tree(live_logs, token)
    assert list(live_root.glob("pytest-raw.*")) == []

    args = args_log.read_text(encoding="utf-8").splitlines()
    xml_arg = next(arg for arg in args if arg.startswith("--junitxml="))
    base_arg = next(arg for arg in args if arg.startswith("--basetemp="))
    for arg in (xml_arg, base_arg):
        assert f"{live_root}/pytest-raw." in arg, arg
        assert str(live_logs) not in arg, arg


def test_run_pytest_capture_redaction_failure_fails_closed(tmp_path):
    runner, env, live_root, live_logs, token, _args_log = _pytest_capture_harness(
        tmp_path, extra_env={"FAKE_PYTEST_FAIL_REDACT": "1"}
    )
    result = subprocess.run(
        ["bash", str(runner)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 1
    assert "__RC__=1" in result.stdout
    assert token not in result.stdout
    assert token not in result.stderr
    assert list(live_root.glob("pytest-raw.*")) == []
    assert not (live_logs / "pytest.log").exists()
    assert not (live_logs / "pytest.xml").exists()
    assert not (live_logs / "pytest-artifacts").exists()
    _assert_no_token_in_tree(live_logs, token)


def test_run_pytest_capture_interrupt_cleans_raw_and_uploaded_outputs(tmp_path):
    ready = tmp_path / "pytest-ready"
    runner, env, live_root, live_logs, token, _args_log = _pytest_capture_harness(
        tmp_path,
        extra_env={"FAKE_PYTEST_READY": str(ready), "FAKE_PYTEST_SLEEP": "20"},
    )
    proc = subprocess.Popen(
        ["bash", str(runner)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 10.0
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert ready.exists(), "fake pytest did not start"
        assert list(live_root.glob("pytest-raw.*")), "raw output dir was not created"
        os.killpg(proc.pid, signal.SIGTERM)
        stdout, stderr = proc.communicate(timeout=10)
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.communicate(timeout=10)
    assert proc.returncode != 0
    assert token not in stdout
    assert token not in stderr
    assert list(live_root.glob("pytest-raw.*")) == []
    assert not (live_logs / "pytest.log").exists()
    assert not (live_logs / "pytest.xml").exists()
    assert not (live_logs / "pytest-artifacts").exists()
    _assert_no_token_in_tree(live_logs, token)


def test_run_pytest_capture_publication_failure_fails_closed(tmp_path):
    bindir = tmp_path / "fail-mv-bin"
    bindir.mkdir()
    fake_mv = bindir / "mv"
    fake_mv.write_text("#!/usr/bin/env bash\nexit 1\n", encoding="utf-8")
    fake_mv.chmod(0o755)
    runner, env, live_root, live_logs, token, _args_log = _pytest_capture_harness(
        tmp_path, path_prefix=bindir
    )
    result = subprocess.run(
        ["bash", str(runner)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 1
    assert "__RC__=1" in result.stdout
    assert token not in result.stdout
    assert token not in result.stderr
    assert list(live_root.glob("pytest-raw.*")) == []
    assert not (live_logs / "pytest.log").exists()
    assert not (live_logs / "pytest.xml").exists()
    assert not (live_logs / "pytest-artifacts").exists()
    _assert_no_token_in_tree(live_logs, token)


def test_unset_live_tokens_removes_exported_tokens():
    env = dict(os.environ)
    env.update(
        {
            "COMPUTEMCP_LIVE_TOKEN_LIVE": "secret-live-value",
            "COMPUTEMCP_LIVE_TOKEN_OPERATOR": "secret-operator-value",
            "COMPUTEMCP_LIVE_RUNTIME": "docker",
        }
    )
    script = (
        f"source {shlex.quote(str(COMMON))}; "
        "unset_live_tokens; "
        "if [ -n \"${COMPUTEMCP_LIVE_TOKEN_LIVE+x}\" ]; then echo still-shell; fi; "
        "env"
    )
    result = subprocess.run(
        ["bash", "-c", script],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "secret-live-value" not in result.stdout
    assert "secret-operator-value" not in result.stderr
    assert "still-shell" not in result.stdout
    assert "COMPUTEMCP_LIVE_TOKEN_LIVE=" not in result.stdout
    assert "COMPUTEMCP_LIVE_TOKEN_OPERATOR=" not in result.stdout
    assert "COMPUTEMCP_LIVE_RUNTIME=docker" in result.stdout


def test_data_fixtures_create_deterministic_layout(tmp_path):
    module = _load_module(
        "live_data_fixtures_test", REPO / "tests_live" / "data_fixtures.py"
    )
    root = tmp_path / "tree"
    tree = module.create_fixtures(root)
    assert tree.input.is_dir() and tree.output.is_dir()
    assert tree.foreign.is_dir() and tree.ungranted.is_dir()
    assert tree.group_research.is_dir() and tree.relocated.is_dir()
    assert tree.permissive_world_research.is_dir()
    assert tree.permissive_group_research.is_dir()
    assert tree.foreign_owned_research.is_dir()
    assert tree.symlink_parent.is_symlink()
    assert tree.symlinked_research.resolve() == tree.symlinked_research_canonical.resolve()
    assert tree.headless.is_dir()
    assert tree.ordinary_file.is_file()
    # Host permissions deliberately allow writing so ro-mount failures test
    # the bind mode instead of UNIX permissions.
    assert stat.S_IMODE(tree.input.stat().st_mode) & 0o002
    assert stat.S_IMODE(tree.input_readme.stat().st_mode) & 0o002
    assert stat.S_IMODE(tree.group_research.stat().st_mode) & 0o020
    assert stat.S_IMODE(tree.permissive_world_parent.stat().st_mode) == 0o777
    assert stat.S_IMODE(tree.permissive_group_parent.stat().st_mode) == 0o775
    assert tree.permissive_world_file.is_file()
    assert tree.permissive_group_file.is_file()
    assert tree.foreign_owned_file.is_file()
    assert tree.symlinked_research_file.is_file()
    assert os.readlink(tree.relative_link) == "README.txt"
    assert os.readlink(tree.absolute_link) == str(tree.input_readme)
    assert os.readlink(tree.external_link) == str(tree.ungranted_secret)
    assert os.readlink(tree.relocated_relative_link) == "note.txt"
    assert os.readlink(tree.relocated_absolute_link) == str(
        tree.relocated_note
    )
    assert os.access(tree.headless_script, os.X_OK)
    assert module.main(["verify", "--root", str(root)]) == 0
