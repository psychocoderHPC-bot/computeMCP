# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared in-process end-to-end test helpers for the config-v2 gateway.

The legacy shell-stage ``SlurmProvisioner`` harness was removed together with
config v1 compatibility.  Current end-to-end suites use the typed Slurm helper
transport and the shared fakes from ``tests/fakes``; this module only provides
the common bearer-token helpers and an aiohttp test client context manager.
"""

from __future__ import annotations

import contextlib

from aiohttp.test_utils import TestClient, TestServer

FINGERPRINT = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"

A_TOKEN = "agent-a-token"
B_TOKEN = "agent-b-token"
ADMIN_TOKEN = "admin-token"


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@contextlib.asynccontextmanager
async def running_client(gateway):
    client = TestClient(TestServer(gateway.create_app()))
    await client.start_server()
    try:
        yield client
    finally:
        await client.close()
