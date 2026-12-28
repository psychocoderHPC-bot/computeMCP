# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""The vault signer launcher derives its sockets from the gateway configuration."""

from unittest.mock import Mock

import pytest

from compute_mcp.config import DEFAULT_CONFIG_DIR, DEFAULT_CONFIG_NAME
from compute_mcp.vault_signer import main

CONFIG = """
config-version = 2
include = ["systems.toml"]

[clients.alpaka]
token = "secret"
access = { builder = { max-jobs = 1 } }

[targets.builder]
ssh_targets = ["worker@builder.example.org"]
agent_path = "/run/user/1000/computeMCP-vault/builder.sock"

[targets.builder.container]
runtime = "docker"
storage-root = "/srv/computemcp"
image = "docker.io/library/ubuntu:24.04"

[targets.builder.bundle]
source = "computemcp-container"

[targets.builder.environments.test]
"""
INCLUDED = """
[targets.GpuEU]
transport = "direct"
remote_host = "gpu.example.org"
host_key_check = "off"
native_access = true
"""


@pytest.fixture
def execvp(monkeypatch):
    execute = Mock()
    monkeypatch.setattr("compute_mcp.vault_signer.os.execvp", execute)
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    return execute


@pytest.fixture
def config(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    path = tmp_path / "config" / DEFAULT_CONFIG_DIR / DEFAULT_CONFIG_NAME
    path.parent.mkdir(parents=True)
    path.write_text(CONFIG)
    path.with_name("systems.toml").write_text(INCLUDED)
    return path


def _command(terok, directory):
    return [
        terok, "ssh", "serve", "--fallback-scope", "@computeMCP",
        "--listen", f"@computeMCP={directory}/.default.sock",
        "--listen", f"@computeMCP.GpuEU={directory}/GpuEU.sock",
        "--listen", f"@computeMCP.builder={directory}/builder.sock",
    ]


def test_every_login_gets_one_socket(tmp_path, monkeypatch, config, execvp):
    """The environment builder.test has the login of builder and no own socket."""
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path / "run"))
    main([])
    directory = tmp_path / "run" / "computeMCP-vault"
    execvp.assert_called_once_with("terok", _command("terok", directory))
    # The service manager owns the directory, Terok the sockets.
    assert not directory.exists()


def test_options_select_the_files_and_the_executable(tmp_path, config, execvp):
    other = config.with_name("other.toml")
    other.write_text(CONFIG.replace('token = "secret"', ""))
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\nalpaka = "secret"\n')
    main([
        "--config", str(other), "--token-file", str(tokens),
        "--socket-dir", str(tmp_path / "sockets"), "--terok", "/opt/terok",
    ])
    execvp.assert_called_once_with("/opt/terok", _command("/opt/terok", tmp_path / "sockets"))


@pytest.mark.parametrize("runtime", [None, "", "relative"])
def test_a_private_runtime_directory_is_required(monkeypatch, config, execvp, capsys, runtime):
    if runtime is not None:
        monkeypatch.setenv("XDG_RUNTIME_DIR", runtime)
    with pytest.raises(SystemExit) as exc:
        main([])
    assert exc.value.code == 2
    assert "XDG_RUNTIME_DIR or supply --socket-dir" in capsys.readouterr().err
    execvp.assert_not_called()


@pytest.mark.parametrize(
    ("contents", "message"),
    [
        (None, "config.toml"),
        ("not TOML", "config.toml"),
        (CONFIG + '\n[targets.bad]\ntransport = "x"\n', "transport kind 'x'"),
    ],
)
def test_an_unusable_configuration_starts_no_signer(
    tmp_path, config, execvp, capsys, contents, message
):
    if contents is None:
        config.unlink()
    else:
        config.write_text(contents)
    with pytest.raises(SystemExit) as exc:
        main(["--socket-dir", str(tmp_path)])
    assert exc.value.code == 2
    error = capsys.readouterr().err
    assert error.startswith("computeMCP-vault-signer: ") and message in error
    execvp.assert_not_called()


def test_a_missing_terok_is_reported(tmp_path, config, capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--socket-dir", str(tmp_path), "--terok", str(tmp_path / "absent")])
    assert exc.value.code == 2
    assert "No such file" in capsys.readouterr().err
