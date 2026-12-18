# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""D05 operator local draft export + installer preview/apply workflow.

Acceptance ID: D05.
"""

from __future__ import annotations

import json
import stat
import sys
from pathlib import Path

from compute_mcp.config import load_config

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
import i1_helpers as H


async def test_d05_operator_preview_apply_through_cli_and_real_loader_config_unchanged_and_idempotent(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    raw["targets"]["rosi"].pop("bundle", None)
    raw["targets"]["rosi"].pop("client_key", None)
    for queue in raw["targets"]["rosi"]["queues"].values():
        test_policy = queue.get("test")
        if isinstance(test_policy, dict):
            test_policy["min-interval-seconds"] = 0
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=H.auth(H.A_TOKEN),
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "association": {"account": "proj-a", "qos": "normal"},
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                },
            )
            assert resp.status == 200, await resp.text()
            draft = await resp.json()
            assert draft["status"] == "incomplete"
            assert any(
                item.startswith("redacted:") for item in draft["unresolved"]
            )
            did = draft["draft_id"]

        # Local operator export writes restrictive-permission artifacts.
        out_dir = tmp_path / "exported"
        export = await H.run_gatewayctl(
            base,
            H.ADMIN_TOKEN,
            config_path,
            "draft-export",
            did,
            "--revision",
            "1",
            "--owner",
            "A",
            "--state-dir",
            str(env.state_root),
            "--output-dir",
            str(out_dir),
        )
        assert export.returncode == 0, export.stderr
        exported = json.loads(export.stdout)
        written = {Path(p).name for p in exported["written_files"]}
        assert "rosi-long.toml" in written
        fragment_path = out_dir / "rosi-long.toml"
        assert fragment_path.is_file()
        assert stat.S_IMODE(fragment_path.stat().st_mode) == 0o600
        assert H.A_TOKEN not in export.stdout
        # Existing artifacts are never overwritten.
        again = await H.run_gatewayctl(
            base,
            H.ADMIN_TOKEN,
            config_path,
            "draft-export",
            did,
            "--revision",
            "1",
            "--owner",
            "A",
            "--state-dir",
            str(env.state_root),
            "--output-dir",
            str(out_dir),
        )
        assert again.returncode == 1
        assert json.loads(again.stderr)["error"]["code"] == "conflict"

        # Preview through the real CLI/config loader leaves bytes untouched.
        before = config_path.read_bytes()
        preview = await H.run_gatewayctl(
            base,
            H.ADMIN_TOKEN,
            config_path,
            "installer-preview",
            str(config_path),
            "--fragment",
            str(fragment_path),
            "--target",
            "rosi-long",
        )
        assert preview.returncode == 0, preview.stderr
        preview_body = json.loads(preview.stdout)
        assert preview_body["status"] == "ready"
        assert preview_body["validated"] is True
        assert config_path.read_bytes() == before
        assert not (tmp_path / "systems").exists()
        assert H.A_TOKEN not in preview.stdout
        # Apply with explicit revision/digest confirmation, then rerun.
        apply = await H.run_gatewayctl(
            base,
            H.ADMIN_TOKEN,
            config_path,
            "installer-apply",
            str(config_path),
            "--fragment",
            str(fragment_path),
            "--target",
            "rosi-long",
            "--expected-revision",
            preview_body["config_revision_before"],
            "--confirm-digest",
            preview_body["fragment_digest"],
        )
        assert apply.returncode == 0, apply.stderr
        applied = json.loads(apply.stdout)
        assert applied["status"] == "installed"
        assert "rosi-long" in load_config(config_path).targets
        after = config_path.read_bytes()
        rerun = await H.run_gatewayctl(
            base,
            H.ADMIN_TOKEN,
            config_path,
            "installer-apply",
            str(config_path),
            "--fragment",
            str(fragment_path),
            "--target",
            "rosi-long",
            "--expected-revision",
            applied["config_revision_after"],
            "--confirm-digest",
            preview_body["fragment_digest"],
        )
        assert rerun.returncode == 0, rerun.stderr
        assert json.loads(rerun.stdout)["status"] == "already_installed"
        assert config_path.read_bytes() == after
    finally:
        await env.gw.stop()
        await env.harness.close()
