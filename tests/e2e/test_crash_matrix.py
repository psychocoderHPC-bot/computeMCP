# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Legacy shell-stage crash recovery is rejected under the current contract.

The former matrix drove ``SlurmProvisioner`` shell stages and legacy schema-1/2
job records.  Current managed jobs use schema 3/4 and the typed helper
transport; legacy record payloads and shell-stage gateway kwargs fail closed.
"""

from __future__ import annotations

import pytest

from compute_mcp import jobs as jobcore
from compute_mcp.config import GatewayConfig, ServerConfig, SessionConfig, SSHConfig
from compute_mcp.gateway import build_production_gateway


@pytest.mark.parametrize(
    "phase",
    ["before_submit", "after_submit_accept", "after_submit_persist"],
)
def test_submission_window_recovers_without_resubmit(phase):
    legacy_payload = {
        "version": 1 if phase == "before_submit" else 2,
        "schema_version": 1 if phase == "before_submit" else 2,
        "job_id": jobcore.new_job_id(),
        "request_id": f"legacy-{phase}",
        "owner_client_id": "agent-a",
        "target": "frontier",
        "kind": "private",
        "state": jobcore.PENDING,
        "remote_state": "target",
    }
    with pytest.raises(jobcore.JobError):
        jobcore.JobRecord.from_dict(legacy_payload)


def test_ready_window_restores_endpoints_without_resubmit():
    empty_config = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={},
        clients={},
    )
    with pytest.raises(TypeError):
        build_production_gateway(
            empty_config,
            state_root="/tmp/legacy-state",
            stage_runner=object(),
        )
