# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Legacy shell-stage crash recovery shapes are rejected (no legacy matrix).

The former matrix drove ``SlurmProvisioner`` shell stages and legacy schema-1/2
job records.  Current managed jobs use schema 3/4 and the typed helper
transport; legacy record payloads and shell-stage gateway kwargs fail closed.
Current v2 crash recovery and PTY/transfer behavior is covered by
``tests/integration/test_recovery_matrix.py``, ``tests/test_jobs_recovery.py``
and ``tests/integration/test_transport_direct_mux.py``.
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
def test_legacy_submission_window_records_rejected_without_recovery(phase):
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


def test_legacy_stage_runner_gateway_kwarg_rejected():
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
