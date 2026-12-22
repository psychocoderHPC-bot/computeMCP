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
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
LIVE_HELPERS = REPO / "tests_live" / "live_helpers.py"
REDACT_TOKENS = REPO / "scripts" / "ci" / "live_stack" / "redact_tokens.py"
RENDER_CONFIG = REPO / "scripts" / "ci" / "live_stack" / "render_config.py"
COMMON = REPO / "scripts" / "ci" / "live_stack" / "common.sh"
CLIENTS = ("live", "live2", "quota", "conc1", "conc2", "viewer", "operator")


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


def test_redact_tokens_rejects_verification_failure(tmp_path, monkeypatch):
    module = _load_module("redact_tokens_verify_test", REDACT_TOKENS)
    artifact = tmp_path / "pytest.log"
    artifact.write_text("secret-value\n", encoding="utf-8")
    monkeypatch.setattr(module, "_replace_file", lambda path, data, mode: None)
    with pytest.raises(RuntimeError, match="token remained"):
        module.redact_tree(tmp_path, [b"secret-value"])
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
    ]
    result = subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr
    for path in (config_file, tokens_file, env_file):
        assert path.is_file()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600, path
    assert "COMPUTEMCP_LIVE_TOKEN_LIVE=" in env_file.read_text(encoding="utf-8")
    leftovers = [
        path
        for path in tmp_path.rglob("*")
        if path.is_file() and path.name.endswith(".tmp")
    ]
    assert leftovers == []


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
