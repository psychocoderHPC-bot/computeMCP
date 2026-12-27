# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Run one Terok vault signer for all configured targets.

The launcher reads the target names from the gateway configuration and replaces
itself with ``terok ssh serve``.  Vault access and key selection stay in Terok;
the gateway only sees ordinary SSH-agent sockets.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from .config import ConfigError, default_config_path, load_config

VAULT_SCOPE = "@computeMCP"
RUNTIME_DIRECTORY = "computeMCP-vault"
# A target name cannot start with a dot, so no target socket has this name.
DEFAULT_SOCKET_NAME = ".default.sock"


def main(argv: list[str] | None = None) -> None:
    """Replace this process with the signer of every configured target."""
    parser = argparse.ArgumentParser(
        prog="computeMCP-vault-signer",
        description="Serve the SSH keys of a Terok vault to the gateway, "
        "with one agent socket for each target.",
    )
    parser.add_argument(
        "--config", type=Path, default=default_config_path(),
        help="config.toml of the gateway (default: the gateway's default)",
    )
    parser.add_argument("--token-file", help="tokens.toml, if the gateway has this option")
    parser.add_argument(
        "--socket-dir", type=Path,
        help=f"private directory for the sockets (default: $XDG_RUNTIME_DIR/{RUNTIME_DIRECTORY})",
    )
    parser.add_argument("--terok", default="terok", help="Terok executable (default: terok)")
    args = parser.parse_args(argv)
    try:
        targets = load_config(args.config, token_file=args.token_file).targets
        directory = (args.socket_dir or _default_socket_directory()).expanduser().resolve()
        listeners = {VAULT_SCOPE: DEFAULT_SOCKET_NAME}
        for name, target in sorted(targets.items()):
            # An environment uses the login, and so the socket, of its base target.
            if target.environment_of is None:
                listeners[f"{VAULT_SCOPE}.{name}"] = f"{name}.sock"
        command = [args.terok, "ssh", "serve", "--fallback-scope", VAULT_SCOPE]
        for scope, socket_name in listeners.items():
            command += ["--listen", f"{scope}={directory / socket_name}"]
        os.execvp(args.terok, command)
    except (ConfigError, OSError) as exc:
        parser.exit(2, f"{parser.prog}: {exc}\n")


def _default_socket_directory() -> Path:
    """The per-user runtime directory; never a shared temporary location."""
    runtime = os.environ.get("XDG_RUNTIME_DIR", "")
    if not Path(runtime).is_absolute():
        raise ConfigError("set an absolute XDG_RUNTIME_DIR or supply --socket-dir")
    return Path(runtime) / RUNTIME_DIRECTORY


if __name__ == "__main__":
    main()
