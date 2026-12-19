# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Legacy design §1 acceptance shapes are rejected under config v2 only.

The former scenario exercised v1 legacy shared/get-or-create jobs and
``SlurmProvisioner`` endpoints.  Config v2 requires canonical queues, pools and
explicit access trees; the legacy shapes must fail closed at config load.
"""

from __future__ import annotations

import copy

import pytest

from compute_mcp.config import ConfigError, parse_config


def _legacy_raw() -> dict:
    return {
        "clients": {
            "agent-a": {
                "token": "agent-a-token",
                "targets": ["frontier"],
                "job_limits": {"frontier": 2},
            },
            "agent-b": {
                "token": "agent-b-token",
                "targets": ["frontier"],
                "job_limits": {"frontier": 2},
            },
        },
        "targets": {
            "frontier": {
                "transport": "tunnel",
                "ssh_targets": ["frontier"],
                "user": "login",
                "container_user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
                "slurm": {
                    "sbatch": {
                        "partition": "gpu",
                        "account": "proj",
                        "qos": "normal",
                        "time": "00:10:00",
                        "ntasks-per-node": 1,
                    },
                    "srun": {"ntasks-per-node": 1},
                },
                "bundle": {
                    "source": "computemcp-container",
                    "deploy-dir": "/tmp/cmcp-e2e",
                },
            }
        },
    }


async def test_design_acceptance_scenario():
    # Versionless legacy config is rejected with the v2 requirement.
    raw = _legacy_raw()
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(copy.deepcopy(raw))

    # A v2 marker does not accept legacy client grants or unprofiled Slurm
    # targets.
    upgraded = copy.deepcopy(raw)
    upgraded["config-version"] = 2
    with pytest.raises(ConfigError):
        parse_config(upgraded)
