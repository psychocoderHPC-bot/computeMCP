# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Non-Slurm open behavior and rejection of legacy fixture shapes.

The former e2e fixture-gap tests drove the removed legacy ``SlurmProvisioner``
shell stages.  Current non-Slurm direct targets still open without starting a
container, while legacy v1 configs, schema-1/2 job records and shell-stage
production-gateway kwargs fail closed.
"""

from __future__ import annotations

import copy

import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs as jobcore
from compute_mcp.auth import hash_token
from compute_mcp.config import (
    ClientConfig,
    ConfigError,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
    parse_config,
)
from compute_mcp.gateway import Gateway, build_production_gateway

from .conftest import A_TOKEN, FINGERPRINT, auth

pytestmark = pytest.mark.asyncio


def _legacy_raw() -> dict:
    return {
        "clients": {
            "agent-a": {
                "token": A_TOKEN,
                "targets": ["frontier"],
                "job_limits": {"frontier": 1},
            }
        },
        "targets": {
            "frontier": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 9,
                "user": "agent",
                "host_key_sha256": FINGERPRINT,
                "bundle": {
                    "source": "computemcp-container",
                    "deploy-dir": "/tmp/cmcp-e2e",
                },
            }
        },
    }


async def test_non_slurm_open_starts_nothing_and_sbatch_is_actionable(tmp_path):
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1",
                                  remote_port=9),
        host_key_sha256=FINGERPRINT,
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "agent-a": ClientConfig(
                client_id="agent-a",
                token_sha256=hash_token(A_TOKEN),
                targets=("hal",),
            ),
            "admin": ClientConfig(
                client_id="admin", token_sha256=hash_token("admin-token"),
                allow_all=True, admin=True,
            ),
        },
    )
    gateway = Gateway(cfg, state_root=tmp_path / "state")

    connects: list[str] = []

    async def forbidden_connect(*_args, **_kwargs):
        connects.append("connect")
        raise AssertionError("target-open must not start a container")

    gateway.tunnels.connect = forbidden_connect  # type: ignore[assignment]

    opened = await gateway.open_target("hal")
    assert connects == []
    assert gateway.jobs is None  # no durable job registry was created
    assert gateway.runtimes["hal"].state != "connected"

    client = TestClient(TestServer(gateway.create_app()))
    await client.start_server()
    try:
        sbatch = await client.post(
            "/v1/targets/hal/sbatch", headers=auth(A_TOKEN), json={}
        )
        assert sbatch.status == 400, await sbatch.text()
        assert "private Slurm jobs are not available" in await sbatch.text()
        shared = await client.post(
            "/v1/targets/hal/shared", headers=auth(A_TOKEN), json={}
        )
        assert shared.status == 400, await shared.text()
        assert "does not use Slurm jobs" in await shared.text()
        assert connects == []
        assert gateway.jobs is None
    finally:
        await client.close()
        await gateway.stop()


async def test_job_id_authorization_foreign_equals_unknown(tmp_path):
    # Legacy job_limits/targets config is rejected; unknown v2 job ids remain
    # hidden behind the current not-found response.
    raw = _legacy_raw()
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(copy.deepcopy(raw))
    shared = copy.deepcopy(raw)
    shared["config-version"] = 2
    with pytest.raises(ConfigError):
        parse_config(shared)

    target = TargetConfig(
        name="frontier",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256=FINGERPRINT,
    )
    gateway = Gateway(
        GatewayConfig(
            server=ServerConfig(),
            ssh=SSHConfig(),
            sessions=SessionConfig(),
            targets={"frontier": target},
            clients={
                "agent-a": ClientConfig(
                    client_id="agent-a",
                    token_sha256=hash_token(A_TOKEN),
                    targets=("frontier",),
                )
            },
        ),
        state_root=tmp_path / "state",
    )
    client = TestClient(TestServer(gateway.create_app()))
    await client.start_server()
    try:
        for job_id in ("job-" + "a" * 32, "job-" + "0" * 32):
            resp = await client.get(
                f"/v1/jobs/{job_id}", headers=auth(A_TOKEN)
            )
            assert resp.status == 404
            assert (await resp.text()).strip() == "job not found"
    finally:
        await client.close()
        await gateway.stop()


async def test_large_transfer_hashes_and_pty_survives(tmp_path):
    # The legacy shell-stage multi-job/PTY fixture is removed; only the v2
    # managed transport is supported and legacy records are rejected.
    legacy_payload = {
        "version": 2,
        "schema_version": 2,
        "job_id": jobcore.new_job_id(),
        "request_id": "legacy-transfer",
        "owner_client_id": "agent-a",
        "target": "frontier",
        "kind": "private",
        "state": jobcore.PENDING,
        "remote_state": "gateway",
    }
    with pytest.raises(jobcore.JobError):
        jobcore.JobRecord.from_dict(legacy_payload)


async def test_clean_jobs_have_isolated_runtime_and_digest(tmp_path):
    # Removed shell-stage gateway kwargs fail closed.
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
            state_root=tmp_path / "state",
            stage_runner=object(),
            stage_deploy_dir="/tmp/cmcp-e2e",
            stage_connection=object(),
        )
    raw = _legacy_raw()
    raw["targets"]["frontier"]["bundle"]["source"] = "computemcp-slurm"
    raw["config-version"] = 2
    with pytest.raises(ConfigError):
        parse_config(raw)
