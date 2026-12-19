# SPDX-FileCopyrightText: 2026 Jiri Vyskočil
# SPDX-FileCopyrightText: René Widera
# SPDX-License-Identifier: ISC
"""Shared pytest fixtures for the computeMCP test suite.

The fixtures here are deliberately small and non-autouse so existing test
modules keep their own local helpers.  They provide the building blocks the
multi-job tests need: a temporary state root, a config loader, an admin and an
agent identity with their bearer tokens, and one minimal target.
"""

from __future__ import annotations

import sys
import textwrap
from pathlib import Path

import pytest

_TESTS_DIR = Path(__file__).resolve().parent
if str(_TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(_TESTS_DIR))

# Re-export the shared fake Slurm/transport fixtures so every test module can
# request them without local imports.  Existing per-module imports from
# ``fakes.conftest`` continue to resolve to the same fixture objects.
from fakes.conftest import (  # noqa: E402,F401
    fake_clock,
    fake_slurm,
    fake_slurm_ctl,
    fake_slurm_env,
    fake_slurm_factory,
    file_barrier,
    mux_harness,
    mux_harness_factory,
    recording_helper,
    recording_helper_factory,
)

from compute_mcp.auth import Authenticator, hash_token  # noqa: E402
from compute_mcp.config import (  # noqa: E402
    ClientConfig,
    load_config,
    parse_config,
)
from compute_mcp.slurm_policy import (  # noqa: E402
    ClientSlurmPolicy,
    TargetAccess,
)

# Plaintext tokens used by the shared identity fixtures.  They never reach a
# real config file; ``ClientConfig`` stores only the hash.
AGENT_TOKEN = "agent-test-token"
ADMIN_TOKEN = "admin-test-token"

# A format-complete container host-key fingerprint that passes the loader.
TEST_FINGERPRINT = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"


@pytest.fixture(autouse=True)
def isolated_ssh_environment(tmp_path, monkeypatch):
    """Use temporary SSH configuration and require tests to opt into an agent."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("SSH_AUTH_SOCK", raising=False)


@pytest.fixture
def state_root(tmp_path: Path) -> Path:
    """A temporary, writable state root (sibling-style, not a home)."""
    root = tmp_path / "state"
    root.mkdir()
    return root


@pytest.fixture
def minimal_target() -> dict:
    """One direct-transport native target (explicit opt-in, no container)."""
    return {
        "transport": "direct",
        "remote_host": "127.0.0.1",
        "remote_port": 2222,
        "user": "agent",
        "host_key_sha256": TEST_FINGERPRINT,
        "native_access": True,
    }


@pytest.fixture
def minimal_raw(minimal_target: dict) -> dict:
    """A complete, valid raw config v2 table with the minimal target."""
    return {
        "config-version": 2,
        "server": {"listen": "127.0.0.1", "port": 2222},
        "auth": {},
        "clients": {
            "agent": {
                "token": AGENT_TOKEN,
                "access": {"hal": {"max-jobs": 1}},
            },
            "admin": {
                "token": ADMIN_TOKEN,
                "access": {"hal": {"max-jobs": 1}},
                "admin": True,
            },
        },
        "targets": {"hal": dict(minimal_target)},
    }


@pytest.fixture
def config_loader(tmp_path: Path):
    """Load a config from either raw tables or TOML source.

    ``config_loader(dict)`` parses tables through the real validator;
    ``config_loader("toml text")`` writes a temp file and uses the real file
    loader (including ``include`` handling).  The written file is
    ``config.toml`` inside ``tmp_path`` unless ``name`` overrides it.
    """

    def _load(raw: dict | str, name: str = "config.toml") -> GatewayConfig:
        if isinstance(raw, str):
            path = tmp_path / name
            path.write_text(textwrap.dedent(raw))
            return load_config(path)
        return parse_config(raw)

    return _load


@pytest.fixture
def client_configs() -> dict[str, ClientConfig]:
    """Admin and agent identities with hashed tokens and no quota overrides."""
    return {
        "agent": ClientConfig(
            client_id="agent",
            token_sha256=hash_token(AGENT_TOKEN),
            targets=("hal",),
            slurm_policy=ClientSlurmPolicy(
                access={"hal": TargetAccess(max_jobs=1)}
            ),
            config_version=2,
        ),
        "admin": ClientConfig(
            client_id="admin",
            token_sha256=hash_token(ADMIN_TOKEN),
            allow_all=True,
            admin=True,
            config_version=2,
        ),
    }


@pytest.fixture
def authenticator(client_configs: dict[str, ClientConfig]) -> Authenticator:
    return Authenticator(client_configs)


@pytest.fixture
def agent_token() -> str:
    return AGENT_TOKEN


@pytest.fixture
def admin_token() -> str:
    return ADMIN_TOKEN


@pytest.fixture
def agent_client(authenticator: Authenticator):
    return authenticator.authenticate_bearer(f"Bearer {AGENT_TOKEN}")


@pytest.fixture
def admin_client(authenticator: Authenticator):
    return authenticator.authenticate_bearer(f"Bearer {ADMIN_TOKEN}")
