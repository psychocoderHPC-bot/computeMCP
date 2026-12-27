# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Keep the shipped user services compatible with SSH and the vault signer."""

from configparser import ConfigParser
from pathlib import Path

from compute_mcp.vault_signer import RUNTIME_DIRECTORY

UNIT_PATH = Path(__file__).resolve().parents[1] / "systemd/compute-mcp-gateway.service"
SIGNER_PATH = UNIT_PATH.with_name("compute-mcp-vault-signer.service")


def _unit(path: Path) -> ConfigParser:
    unit = ConfigParser(interpolation=None)
    unit.optionxform = str
    unit.read_string(path.read_text())
    return unit


def test_user_service_preserves_ssh_config_ownership() -> None:
    """PrivateTmp's implied user namespace breaks OpenSSH ownership checks."""
    service = _unit(UNIT_PATH)["Service"]

    assert not service.getboolean("PrivateTmp")
    assert service.getboolean("NoNewPrivileges")


def test_signer_sockets_are_private() -> None:
    service = _unit(SIGNER_PATH)["Service"]
    assert service["RuntimeDirectory"] == RUNTIME_DIRECTORY
    assert service["RuntimeDirectoryMode"] == "0700"
    assert service["UMask"] == "0077"
    assert service["ExecStart"].endswith(f" --socket-dir %t/{RUNTIME_DIRECTORY}")


def test_gateway_and_signer_share_one_lifecycle() -> None:
    """The gateway starts only after the signer reports ready, and stops it."""
    signer = _unit(SIGNER_PATH)
    dropin = _unit(UNIT_PATH.with_name(UNIT_PATH.name + ".d") / "vault.conf")
    assert dropin["Unit"]["Requires"] == dropin["Unit"]["After"] == SIGNER_PATH.name
    assert signer["Unit"]["PartOf"] == UNIT_PATH.name
    assert signer["Service"]["Type"] == "notify"
