# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared-job preview workspace capability parity with shared creation."""

from __future__ import annotations

import pytest

from test_data_http import (
    admin_grant,
    close_gateway,
    make_gateway,
)
from test_gateway_v2 import (
    FakeTransport,
    auth,
    http_client,
    open_gateway,
    shared_raw,
)

SHARED_WORKSPACE = {
    "scope": "shared",
    "mode": "rw",
    "mount_path": "/computemcp/workspace",
}


class _OfflineProbeTransport(FakeTransport):
    def __init__(self) -> None:
        super().__init__()
        self.offline = False
        self.capability_calls = 0

    def capabilities(self, target=None) -> dict[str, object]:
        self.capability_calls += 1
        if self.offline:
            raise RuntimeError("route is not connected")
        return super().capabilities(target)


@pytest.mark.asyncio
async def test_shared_preview_disconnected_route_keeps_workspace_and_reuse(
    tmp_path,
):
    transport = _OfflineProbeTransport()
    env = await open_gateway(
        tmp_path, raw=shared_raw(), transport=transport, admin=True
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        created = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert created.status == 200, await created.text()
        job_id = (await created.json())["job_id"]

        runtime = env.gw.runtimes["rosi"]
        runtime.state = "disconnected"
        runtime.tunnel._alive = False
        transport.offline = True
        calls_before = transport.capability_calls

        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert preview.status == 200, await preview.text()
        body = await preview.json()
        assert body["shared_reuse"] == job_id
        assert body["settings_conflict"] is False
        assert body["workspace"] == SHARED_WORKSPACE
        assert transport.capability_calls == calls_before
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_shared_preview_with_data_handles_probes_workspace_capability(
    tmp_path,
):
    gw, transport, client = await make_gateway(tmp_path)
    try:
        handle = None
        for name in ("alice", "bob", "carol"):
            grant = await admin_grant(
                transport,
                client,
                for_client=name,
                path="/shared/workspace",
                access="ro",
            )
            if name == "alice":
                handle = grant["handle"]
        assert handle is not None

        transport.workspace_capable = True
        base_capabilities = transport.capabilities

        def capabilities(target=None):
            caps = base_capabilities(target)
            caps["headless_jobs_v1"] = transport.workspace_capable
            caps["target_workspace_v1"] = transport.workspace_capable
            return caps

        transport.capabilities = capabilities
        calls_before = transport.capability_calls
        supported = await client.post(
            "/v1/targets/site/preview",
            headers=auth("tok-alice"),
            json={
                "kind": "shared",
                "queue": "q1",
                "environment": "dev",
                "data_handles": [handle],
            },
        )
        assert supported.status == 200, await supported.text()
        supported_body = await supported.json()
        assert transport.capability_calls > calls_before
        assert supported_body["workspace"] == SHARED_WORKSPACE

        transport.workspace_capable = False
        unsupported = await client.post(
            "/v1/targets/site/preview",
            headers=auth("tok-alice"),
            json={
                "kind": "shared",
                "queue": "q1",
                "environment": "dev",
                "data_handles": [handle],
            },
        )
        assert unsupported.status == 200, await unsupported.text()
        assert "workspace" not in await unsupported.json()
    finally:
        await close_gateway(gw, client)
