# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Non-Slurm open behavior and rejection of legacy fixture shapes.

The former e2e fixture-gap tests drove the removed legacy ``SlurmProvisioner``
shell stages.  Current non-Slurm direct targets still open without starting a
container, while legacy v1 configs, schema-1/2 job records and shell-stage
production-gateway kwargs fail closed.  Current v2 managed PTY/transfer and
restart behavior is covered by ``tests/integration/test_managed_lifecycle_cr2.py``
and ``tests/integration/test_transport_direct_mux.py``.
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


async def test_legacy_schema2_transfer_record_rejected(tmp_path):
    # The old shell-stage multi-job/PTY fixture was removed; current v2 PTY
    # and transfer behavior lives in the integration suites, and schema-2
    # records are rejected.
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


async def test_legacy_shell_stage_kwargs_and_bundle_alias_rejected(tmp_path):
    # Removed shell-stage gateway kwargs and the legacy bundle alias fail closed.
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

async def test_legacy_provisioner_symbols_and_non_managed_fallbacks_removed(tmp_path):
    """No live legacy provisioner symbol or non-managed fallback remains."""
    from pathlib import Path

    import compute_mcp.gateway as gateway_mod

    assert not hasattr(gateway_mod, "BundleStageProvisioner")
    assert not hasattr(gateway_mod, "JobProvisioner")
    source = Path(gateway_mod.__file__).read_text(encoding="utf-8")
    for removed in (
        "BundleStageProvisioner",
        "JobProvisioner",
        "provisioner_factory",
        "_provisioner_for_target",
        "_provisioner_available",
        ".provisioner",
    ):
        assert removed not in source

    target = TargetConfig(
        name="frontier",
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        ),
        host_key_sha256=FINGERPRINT,
    )
    client_config = ClientConfig(
        client_id="agent-a",
        token_sha256=hash_token(A_TOKEN),
        targets=("frontier",),
    )
    gateway_config = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"frontier": target},
        clients={"agent-a": client_config},
    )
    production = build_production_gateway(
        gateway_config, state_root=tmp_path / "production-state"
    )
    assert not hasattr(production, "provisioner_factory")
    assert not hasattr(production, "provisioner")

    gateway = Gateway(gateway_config, state_root=tmp_path / "state")
    manager = gateway._ensure_jobs()
    legacy = jobcore.JobRecord(
        job_id=jobcore.new_job_id(),
        request_id="legacy-non-managed",
        owner_client_id="agent-a",
        target="frontier",
        kind="private",
        state=jobcore.READY,
        slurm_job_id="12345",
        node="n1",
        relay_endpoint="127.0.0.1:2222",
        generation=1,
    )
    assert not gateway._record_is_managed(legacy)
    manager.store.save_record(legacy)
    scheduler = manager.scheduler
    for call in (
        lambda: scheduler.submit(legacy),
        lambda: scheduler.query(legacy),
        lambda: scheduler.cancel(legacy),
    ):
        with pytest.raises(
            jobcore.JobError, match="non-managed legacy job records"
        ):
            await call()

    class PoisonProvisioner:
        calls = 0

        async def attach(self, *args, **kwargs):
            type(self).calls += 1
            raise AssertionError("legacy attach must never run")

        async def detach(self, *args, **kwargs):
            type(self).calls += 1
            raise AssertionError("legacy detach must never run")

        async def find_by_token(self, *args, **kwargs):
            type(self).calls += 1
            return None

    gateway.provisioner = PoisonProvisioner()
    await gateway._reattach_ready_jobs("frontier")
    assert PoisonProvisioner.calls == 0

    client = TestClient(TestServer(gateway.create_app()))
    await client.start_server()
    try:
        resp = await client.post(
            f"/v1/jobs/{legacy.job_id}/detach", headers=auth(A_TOKEN)
        )
        assert resp.status == 400, await resp.text()
        assert "non-managed legacy job records are not supported" in await resp.text()
        assert PoisonProvisioner.calls == 0
    finally:
        await client.close()
        await gateway.stop()
