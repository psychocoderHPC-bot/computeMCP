# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline config-reload coverage for the live V2b reload scenario.

The gateway reads the same temporary config file that ``computeMCP-gatewayctl
reload`` tells it to reload (``gatewayctl`` POSTs ``/v1/reload``).  This test
drives that real HTTP reload endpoint: edit the file, reload in place, prove the
new preset is visible and used by preview/submit, then restore the file and
reload again to prove the old behavior returns.  No SSH route, scheduler or
live gateway process is contacted.
"""

from __future__ import annotations

import copy
import os

from compute_mcp.config import load_config
from compute_mcp.slurm_draft import _render_generic_toml
from test_gateway_v2 import (
    FakeTransport,
    auth,
    gateway_raw,
    http_client,
    open_gateway,
)

PRESET_ALIAS = "reload-short"


def _config_raw() -> dict:
    raw = gateway_raw()
    # The reload endpoint is administrator-only; the live V2b run used the
    # admin client for gatewayctl reload and the mcp client for preview/submit.
    raw["clients"]["admin"] = {
        "token": "tok-admin",
        "admin": True,
        "access": {},
    }
    return raw


def _with_reload_preset(raw: dict) -> dict:
    updated = copy.deepcopy(raw)
    presets = updated.setdefault("presets", {})
    presets[PRESET_ALIAS] = {
        "target": "rosi",
        "queue": "q-v100",
        "environment": "development",
        "allocation": {"nodes": 1, "gpus-per-node": 1},
        # Distinct from the existing defaults so the new config is observable
        # in preview, rendered argv and the submitted plan.
        "slurm": {"sbatch": {"time": "00:07:00"}},
    }
    updated["clients"]["alpaka"].setdefault("presets", {})[PRESET_ALIAS] = {
        "max-jobs": 1,
    }
    return updated


async def test_config_update_reload_uses_new_preset_then_restore_reverts(
    tmp_path,
):
    raw = _config_raw()
    config_path = tmp_path / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)

    transport = FakeTransport()
    env = await open_gateway(
        tmp_path,
        cfg=load_config(config_path),
        transport=transport,
    )
    gw = env.gw
    client = await http_client(gw, gw.create_app())
    old_config = gw.config
    old_tunnel = gw.runtimes["rosi"].tunnel
    pid_before = os.getpid()
    try:
        # Before the reload the preset is unknown, even after the file changes:
        # the active in-memory configuration is what serves requests.
        missing = await client.post(
            f"/v1/targets/{PRESET_ALIAS}/preview",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert missing.status == 404, await missing.text()
        assert (await missing.json())["code"] == "not_found"

        config_path.write_text(
            _render_generic_toml(_with_reload_preset(raw)), encoding="utf-8"
        )
        still_missing = await client.post(
            f"/v1/targets/{PRESET_ALIAS}/preview",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert still_missing.status == 404, await still_missing.text()

        # Documented gatewayctl reload path: POST /v1/reload with an admin token.
        reloaded = await client.post(
            "/v1/reload", headers=auth("tok-admin")
        )
        assert reloaded.status == 200, await reloaded.text()
        reload_body = await reloaded.json()
        assert reload_body["reloaded"] is True, reload_body
        assert reload_body["report"]["unchanged"] == ["rosi"], reload_body
        assert reload_body["report"]["added"] == []
        assert reload_body["report"]["removed"] == []

        # Reload is in-process: same PID/gateway object and the unchanged
        # target keeps its live route tunnel instead of restarting.
        assert os.getpid() == pid_before
        assert gw is env.gw
        assert gw.config is not old_config
        assert gw.runtimes["rosi"].tunnel is old_tunnel
        assert old_tunnel.is_alive() is True

        # New preset is visible and resolved by preview with locked fields.
        preview = await client.post(
            f"/v1/targets/{PRESET_ALIAS}/preview",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body["selector"] == PRESET_ALIAS
        assert preview_body["target"] == "rosi"
        assert preview_body["walltime_minutes"] == 7
        assert preview_body["resources"] == {
            "nodes": 1,
            "gpus": 1,
            "cpus": 12,
            "memory_mib": 75000,
        }
        assert preview_body["preset_locks"] == {
            "allocation.gpus-per-node": 1,
            "allocation.nodes": 1,
            "environment": "development",
            "queue": "q-v100",
            "slurm.sbatch.time": 7,
        }
        assert "--time=00:07:00" in preview_body["rendered"]["sbatch_argv"]

        # The new preset is used for an actual submit (fake scheduler only).
        submitted = await client.post(
            f"/v1/targets/{PRESET_ALIAS}/sbatch",
            headers=auth("tok-alpaka"),
            json={"request_id": "offline-reload-submit"},
        )
        assert submitted.status == 200, await submitted.text()
        job = await submitted.json()
        assert job["target"] == "rosi"
        assert len(transport.submits) == 1
        plan = transport.submits[0][0]
        assert plan.selector == PRESET_ALIAS
        assert plan.walltime_minutes == 7
        assert plan.resources.nodes == 1
        assert plan.resources.gpus == 1
        assert plan.resources.cpus == 12
        assert plan.resources.memory_mib == 75000

        # Restore the original file, reload, and prove the alias disappears
        # while the original target behavior remains available.
        config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
        restored = await client.post(
            "/v1/reload", headers=auth("tok-admin")
        )
        assert restored.status == 200, await restored.text()
        assert (await restored.json())["reloaded"] is True
        assert gw.runtimes["rosi"].tunnel is old_tunnel

        gone = await client.post(
            f"/v1/targets/{PRESET_ALIAS}/preview",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert gone.status == 404, await gone.text()
        assert (await gone.json())["code"] == "not_found"

        physical = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert physical.status == 200, await physical.text()
        physical_body = await physical.json()
        assert physical_body["selector"] == "rosi"
        assert physical_body["preset"] is None
        assert physical_body["walltime_minutes"] == 120
    finally:
        await client.close()
        await gw.stop()
