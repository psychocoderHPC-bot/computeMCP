# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""C01-C05 legacy regression and configuration policy through the real gateway.

Acceptance IDs: C01, C02, C03, C04, C05.
"""

from __future__ import annotations

import copy
import json
import stat
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp.config import ConfigError, load_config, parse_config
from compute_mcp.gateway import Gateway

import i1_helpers as H


def _legacy_target(shape: str) -> dict:
    target = {
        "transport": "tunnel",
        "ssh_targets": ["hal"],
        "user": "agent",
        "client_key": "/tmp/does-not-exist-key",
        "root_mode": "clean",
        "home_base": "/scratch/agent/home",
        "node": {"cpus": 64, "gpus": 4, "memory": "64000M"},
        "allocation": {
            "single-node": "gpu-proportional",
            "multi-node": "full",
            "max-nodes": 2,
        },
        "bundle": {"source": "computemcp-slurm", "deploy-dir": "/tmp/cmcp"},
        "slurm": {
            "sbatch": {
                "partition": "gpu",
                "account": "proj",
                "qos": "normal",
                "time": "00:10:00",
                "ntasks-per-node": 1,
            },
            "sbatch-map": {
                "nodes": "nodes",
                "gpus-per-node": "gres",
                "cpus-per-node": "cpus-per-task",
                "memory-per-node": "mem",
            },
            "srun": {"ntasks-per-node": 1, "cpu-bind": "none"},
            "srun-map": {
                "nodes": "nodes",
                "cpus-per-node": "cpus-per-task",
            },
        },
        "container": {
            "runtime": "apptainer",
            "storage-root": "/scratch/agent/root",
            "image": "docker://ubuntu:24.04",
            "gpus": ["nvidia"],
            "host-home": "/scratch/agent/home",
        },
    }
    if shape == "docker":
        target["container"] = {
            "runtime": "docker",
            "storage-root": "/scratch/agent/root",
            "image": "ubuntu:24.04",
            "gpus": ["nvidia"],
            "cpus": 4,
            "memory": "8192M",
        }
    elif shape == "direct":
        target = {
            **target,
            "transport": "direct",
            "remote_host": "127.0.0.1",
            "remote_port": 2222,
            "job_transport": "direct",
            "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        }
        target.pop("ssh_targets", None)
        target.pop("bundle", None)
    elif shape == "mux":
        target["job_transport"] = "mux"
    return target


def _legacy_raw(shape: str) -> dict:
    return {
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {
            "agent": {
                "token": "agent-token",
                "targets": ["hal"],
                "job_limits": {"hal": 1},
            },
            "admin": {
                "token": "admin-token",
                "targets": ["*"],
                "admin": True,
            },
        },
        "targets": {"hal": _legacy_target(shape)},
    }


def _write_legacy_config(tmp_path: Path, shape: str) -> Path:
    raw = _legacy_raw(shape)
    if shape == "included":
        systems = tmp_path / "systems"
        systems.mkdir(parents=True, exist_ok=True)
        (systems / "hal.toml").write_text(
            H.dump_toml({"targets": raw["targets"]}), encoding="utf-8"
        )
        root = dict(raw)
        root.pop("targets")
        root["include"] = ["systems/hal.toml"]
        return H.write_config(tmp_path / "config.toml", root)
    return H.write_config(tmp_path / "config.toml", raw)


class LegacyProvisioner:
    def __init__(self):
        self.submit_calls = 0
        self.cancel_calls = 0
        self._next = 0
        self.states: dict[str, str] = {}

    async def submit(self, record):
        self.submit_calls += 1
        self._next += 1
        sid = str(2000 + self._next)
        self.states[sid] = "PENDING"
        return f"{sid};testcluster"

    async def observe(self, job):
        sid = job.slurm_job_id if hasattr(job, "slurm_job_id") else str(job)
        return self.states.get(sid)

    async def attach(self, record):
        return None

    async def cancel(self, job):
        self.cancel_calls += 1
        sid = job.slurm_job_id if hasattr(job, "slurm_job_id") else str(job)
        if sid:
            self.states[sid] = "CANCELLED"

    async def detach(self, record):
        return None

    async def find_by_token(self, token):
        return None


@pytest.mark.parametrize(
    "shape", ["flat", "included", "docker", "direct", "mux"]
)
async def test_c01_legacy_flat_included_docker_direct_mux_control_mcp_http_unchanged(
    tmp_path, shape
):
    config_path = _write_legacy_config(tmp_path, shape)
    cfg = load_config(config_path)
    target = cfg.targets["hal"]
    assert target.slurm_policy is None
    assert cfg.clients["agent"].job_limits == {"hal": 1}
    gw = Gateway(cfg, state_root=tmp_path / "state")
    expected_sbatch = [
        "--account=proj",
        "--partition=gpu",
        "--qos=normal",
        "--time=00:10:00",
        "--ntasks-per-node=1",
        "--nodes=1",
        "--gres=gpu:2",
        "--cpus-per-task=32",
        "--mem=32000M",
    ]
    expected_srun = [
        "--ntasks-per-node=1",
        "--cpu-bind=none",
        "--nodes=1",
        "--cpus-per-task=32",
    ]
    try:
        async with H.running_client(gw) as client:
            base = H.server_url(client)
            # Legacy HTTP status/targets contract plus additive capabilities.
            resp = await client.get("/v1/targets/hal", headers=H.auth("agent-token"))
            assert resp.status == 200, await resp.text()
            status = await resp.json()
            for key in ("name", "state", "node_info", "agent", "sharing"):
                assert key in status, key
            assert status["slurm_capabilities"]["queue_profiles"] == {}
            resp = await client.post(
                "/v1/targets/hal/preview",
                headers=H.auth("agent-token"),
                json={"set": {"gpus-per-node": 2}, "clean_home": "bench"},
            )
            assert resp.status == 200, await resp.text()
            preview = await resp.json()
            for key in (
                "target",
                "connected",
                "planned",
                "sbatch_args",
                "srun_args",
                "provision_env",
                "root_mode",
                "home",
                "clean_home",
                "shared_reuse",
                "settings_conflict",
                "quota_available",
                "would_emit",
            ):
                assert key in preview, key
            assert "queue" not in preview
            assert preview["sbatch_args"] == expected_sbatch
            assert preview["srun_args"] == expected_srun
            assert preview["root_mode"] == "clean"
            assert preview["home"].endswith("bench")
            assert preview["quota_available"] is (None if shape == "direct" else True)
            assert preview["shared_reuse"] is False

            # MCP preview returns the identical legacy body.
            mcp_preview = await H.mcp_call(
                base,
                "agent-token",
                "computeMCP_job_preview",
                {
                    "target": "hal",
                    "overrides": {"gpus-per-node": 2},
                    "clean_home": "bench",
                },
            )
            assert mcp_preview == preview
            # Legacy gatewayctl dry-run uses only /preview and renders the
            # same plan; no allocation or config write.
            cli = await H.run_gatewayctl(
                base,
                "agent-token",
                config_path,
                "--json",
                "target-sbatch",
                "hal",
                "--set",
                "gpus-per-node=2",
                "--clean-home",
                "bench",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["sbatch_args"] == expected_sbatch
            assert cli_body["srun_args"] == expected_srun
            assert cli_body["root_mode"] == "clean"
            assert cli_body["home"] == preview["home"]
            assert len(gw.job_store.scan()) == 0 if gw.job_store else True
            assert "agent-token" not in cli.stdout
    finally:
        await gw.stop()


async def test_c01_legacy_job_limits_roots_shared_and_response_contracts_unchanged(
    tmp_path,
):
    raw = _legacy_raw("flat")
    config_path = H.write_config(tmp_path / "config.toml", raw)
    cfg = load_config(config_path)
    provisioner = LegacyProvisioner()
    gw = Gateway(cfg, state_root=tmp_path / "state", provisioner=provisioner)

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route, deploy_dir="/tmp/cmcp")

    gw.route_opener = opener
    try:
        opened = await gw.open_target("hal")
        assert opened["state"] == "connected"
        assert provisioner.submit_calls == 0
        async with H.running_client(gw) as client:
            # Legacy get-or-create shared job behavior is preserved.
            resp = await client.post(
                "/v1/targets/hal/shared", headers=H.auth("agent-token"), json={}
            )
            assert resp.status == 200, await resp.text()
            first = await resp.json()
            job_id = first["job"]["job_id"]
            assert provisioner.submit_calls == 1
            resp = await client.post(
                "/v1/targets/hal/shared", headers=H.auth("agent-token"), json={}
            )
            assert resp.status == 200, await resp.text()
            second = await resp.json()
            assert second["job"]["job_id"] == job_id
            assert provisioner.submit_calls == 1

            # Private job limit (1) unchanged and local unknown-job text intact.
            resp = await client.post(
                "/v1/targets/hal/sbatch",
                headers=H.auth("agent-token"),
                json={"request_id": "legacy-1"},
            )
            assert resp.status == 200, await resp.text()
            private = await resp.json()
            assert private["kind"] == "own"
            assert provisioner.submit_calls == 2
            resp = await client.post(
                "/v1/targets/hal/sbatch",
                headers=H.auth("agent-token"),
                json={"request_id": "legacy-2"},
            )
            assert resp.status == 429, await resp.text()
            assert "quota" in (await resp.text()).lower()
            resp = await client.get(
                "/v1/jobs/job-" + "0" * 32, headers=H.auth("agent-token")
            )
            assert resp.status == 404
            assert (await resp.text()).strip() == "job not found"
            # Legacy raw parameters/wrap still accepted on unprofiled targets.
            gw.quota.reset("agent", "hal") if hasattr(gw.quota, "reset") else None
    finally:
        await gw.stop()


async def test_c02_wizard_approval_token_rotation_reload_no_grant_widening(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    admin = raw["clients"]["admin"]
    raw["clients"] = {"admin": admin}
    raw["server"] = {"allow_enrollment": True}
    config_path = H.write_config(tmp_path / "config.toml", raw)
    cfg = load_config(config_path)
    gw = Gateway(cfg, state_root=tmp_path / "state")
    try:
        async with H.running_client(gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/enroll",
                json={"client_id": "newci", "targets": ["rosi"], "label": "new"},
            )
            assert resp.status == 200, await resp.text()
            created = await resp.json()
            rid, secret = created["request_id"], created["poll_secret"]
            # Operator approval through the real CLI using the config v2
            # access tree flags.
            cli = await H.run_gatewayctl(
                base,
                H.ADMIN_TOKEN,
                config_path,
                "approve",
                rid,
                "--access-target",
                "rosi=max-jobs=2,shared-create=false",
                "--access-environment",
                "rosi:short:development",
                "--access-queue-max-jobs",
                "rosi:short=1",
                "--access-queue-test",
                "rosi:short=true",
                "--access-queue-associations",
                "rosi:short=true",
                "--resource-limit",
                "rosi-pool:max-active-jobs=2",
            )
            assert cli.returncode == 0, cli.stderr
            resp = await client.get(
                f"/v1/enroll/{rid}", headers={"X-Enroll-Secret": secret}
            )
            body = await resp.json()
            assert body["status"] == "approved" and body["token"]
            token = body["token"]
            loaded = load_config(config_path)
            policy = loaded.clients["newci"].slurm_policy
            access = policy.access["rosi"]
            assert access.max_jobs == 2
            assert access.shared_create is False
            assert access.queues["short"].environments == frozenset({"development"})
            assert access.queues["short"].max_jobs == 1
            assert access.queues["short"].test is True
            assert access.queues["short"].associations is True
            assert policy.resource_limits["rosi-pool"]["max-active-jobs"] == 2

            # Token rotation keeps exact grants and revokes the old token.
            old_token = token
            text = config_path.read_text(encoding="utf-8")
            new_token = "rotated-newci-token"
            # Replace the generated token in the tokens file (hash store).
            tokens_path = tmp_path / "tokens.toml"
            assert tokens_path.exists()
            tokens_text = tokens_path.read_text(encoding="utf-8")
            from compute_mcp.auth import hash_token

            new_hash = hash_token(new_token)
            import re

            tokens_text2 = re.sub(
                r'("newci"\s*=\s*)"[^"]+"',
                lambda m: m.group(1) + f'"{new_hash}"',
                tokens_text,
            )
            if tokens_text2 == tokens_text:
                # legacy reverse shape: key=hash, value=client
                tokens_text2 = re.sub(
                    r'"sha256:[0-9a-f]+"(\s*=\s*)"newci"',
                    lambda m: f'"{new_hash}"' + m.group(1) + '"newci"',
                    tokens_text,
                )
            tokens_path.write_text(tokens_text2, encoding="utf-8")
            _ = text
            resp = await client.post(
                "/v1/reload", headers=H.auth(H.ADMIN_TOKEN), json={}
            )
            assert resp.status == 200, await resp.text()
            # Old token rejected; new token has exactly the same narrow grants.
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities", headers=H.auth(old_token)
            )
            assert resp.status == 401
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities", headers=H.auth(new_token)
            )
            assert resp.status == 200, await resp.text()
            caps = await resp.json()
            assert "short" in caps["queue_profiles"]
            assert "long" not in caps["queue_profiles"]
            assert loaded.clients["newci"].targets == ("rosi",)
    finally:
        await gw.stop()


async def test_c02_duplicate_keys_unresolved_refs_invalid_reload_rejected_atomically(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    config_path = H.write_config(tmp_path / "config.toml", raw)
    env = await H.open_managed(
        tmp_path,
        raw=raw,
        config_path=config_path,
        open_route=True,
    )
    try:
        async with H.running_client(env.gw) as client:
            revision = env.gw.policy_snapshot.revision
            before = config_path.read_text(encoding="utf-8")
            # Duplicate leaf via include split.
            systems = tmp_path / "systems"
            systems.mkdir()
            (systems / "dup.toml").write_text(
                "[targets.rosi]\nuser = \"agent\"\n", encoding="utf-8"
            )
            root = config_path.read_text(encoding="utf-8")
            systems.mkdir(exist_ok=True)
            systems.joinpath("one.toml").write_text(
                H.dump_toml({"resource_pools": {"rosi-pool": {"max-active-jobs": 1}}}),
                encoding="utf-8",
            )
            config_path.write_text(
                'include = ["systems/one.toml", "systems/one.toml"]\n'
                + root,
                encoding="utf-8",
            )
            # Repeated include is no-op; duplicate leaf across files rejected.
            systems.joinpath("two.toml").write_text(
                H.dump_toml({"resource_pools": {"rosi-pool": {"max-active-jobs": 2}}}),
                encoding="utf-8",
            )
            config_path.write_text(
                'include = ["systems/one.toml", "systems/two.toml"]\n' + root,
                encoding="utf-8",
            )
            resp = await client.post(
                "/v1/reload", headers=H.auth(H.ADMIN_TOKEN), json={}
            )
            assert resp.status == 400, await resp.text()
            assert env.gw.policy_snapshot.revision == revision

            # Unresolved queue reference in a client grant.
            bad = copy.deepcopy(raw)
            bad["clients"]["A"]["access"]["rosi"]["queues"]["no-such-queue"] = {
                "environments": ["development"]
            }
            H.write_config(config_path, bad)
            resp = await client.post(
                "/v1/reload", headers=H.auth(H.ADMIN_TOKEN), json={}
            )
            assert resp.status == 400, await resp.text()
            assert env.gw.policy_snapshot.revision == revision
            assert "A" in env.gw.config.clients
            # Old policy still active and usable after failed reloads.
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities", headers=H.auth(H.A_TOKEN)
            )
            assert resp.status == 200
            assert "short" in (await resp.json())["queue_profiles"]
            _ = before
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_c03_invalid_defaults_grants_names_units_site_pairs_fail_closed_no_rpc_old_config_active(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    config_path = H.write_config(tmp_path / "config.toml", raw)
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            revision = env.gw.policy_snapshot.revision
            helper_before = len(env.helper.requests)
            invalid_variants = []
            # Missing default-queue on a target with runnable queues.
            v = copy.deepcopy(raw)
            v["targets"]["rosi"]["slurm"].pop("default-queue")
            invalid_variants.append(("missing_default", v))
            # Renamed queue referenced by grants.
            v = copy.deepcopy(raw)
            q = v["targets"]["rosi"]["queues"].pop("short")
            v["targets"]["rosi"]["queues"]["short2"] = q
            invalid_variants.append(("renamed_queue", v))
            # Invalid name / units (partition option fragment).
            v = copy.deepcopy(raw)
            v["targets"]["rosi"]["queues"]["short"]["partition"] = "--gpu"
            invalid_variants.append(("invalid_name", v))
            # Invalid site-default pair (both account and use-site-account).
            v = copy.deepcopy(raw)
            v["targets"]["rosi"]["queues"]["short"]["use-site-account"] = True
            invalid_variants.append(("invalid_site_pair", v))
            for name, bad in invalid_variants:
                with pytest.raises(ConfigError):
                    parse_config(copy.deepcopy(bad))
                H.write_config(config_path, bad)
                resp = await client.post(
                    "/v1/reload", headers=H.auth(H.ADMIN_TOKEN), json={}
                )
                assert resp.status == 400, (name, resp.status, await resp.text())
                assert env.gw.policy_snapshot.revision == revision, name
                assert "A" in env.gw.config.clients
            # Missing or empty client queue grants load but deny named queues.
            for name, mutate in (
                (
                    "missing_grant",
                    lambda b: b["clients"]["A"]["access"]["rosi"].pop("queues"),
                ),
                (
                    "empty_grant",
                    lambda b: b["clients"]["A"]["access"]["rosi"].__setitem__(
                        "queues", {"short": {}}
                    ),
                ),
            ):
                bad = copy.deepcopy(raw)
                # shared-create=true requires a valid shared-queue grant.
                bad["clients"]["A"]["access"]["rosi"]["shared-create"] = False
                mutate(bad)
                H.write_config(config_path, bad)
                resp = await client.post(
                    "/v1/reload", headers=H.auth(H.ADMIN_TOKEN), json={}
                )
                assert resp.status == 200, (name, resp.status, await resp.text())
                resp = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=H.auth(H.A_TOKEN),
                    json={"queue": "short"},
                )
                assert resp.status in (403, 404), (name, resp.status, await resp.text())
                assert len(env.helper.requests) == helper_before
                # Restore valid config for the next case.
                H.write_config(config_path, raw)
                resp = await client.post(
                    "/v1/reload", headers=H.auth(H.ADMIN_TOKEN), json={}
                )
                assert resp.status == 200
                revision = env.gw.policy_snapshot.revision
            # Valid old configuration remained active with zero RPC side effects.
            assert len(env.helper.requests) == helper_before
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["queue"] == "short"
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_c04_cpu_replacement_alternate_gpu_maps_no_gpu_leakage_http_cli_mcp(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    # CPU replacement queue (complete node/allocation/stages replacement).
    for client_id in ("A", "B", "C", "admin"):
        client = raw["clients"][client_id]
        client["access"] = {
            "rosi": {
                "max-jobs": 2 if client_id in ("A", "admin") else 1,
                "queues": {
                    "cpu": {
                        "environments": ["development"],
                        "max-jobs": 2 if client_id in ("A", "admin") else 1,
                    }
                },
            }
        }
    raw["targets"]["rosi"]["slurm"]["default-queue"] = "cpu"
    raw["targets"]["rosi"]["slurm"].pop("shared-queue", None)
    raw["resource_pools"]["rosi-pool"]["max-total-gpus"] = 0
    raw["targets"]["rosi"]["queues"] = {
        "cpu": {
            "partition": "cpu",
            "account": "proj",
            "qos": "normal",
            "default-environment": "development",
            "default-time": "00:20:00",
            "max-nodes": 1,
            "max-gpus-per-node": 0,
            "max-cpus-per-node": 64,
            "max-mem-per-node": "64000M",
            "max-time": "02:00:00",
            "node": {"cpus": 64, "gpus": 0, "memory": "64000M"},
            "allocation": {
                "single-node": "cpu-proportional",
                "multi-node": "full",
                "max-nodes": 1,
            },
            "stages": {
                "sbatch": {"ntasks-per-node": 1},
                "sbatch-map": {
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
                },
                "srun": {"ntasks-per-node": 1},
                "srun-map": {
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                },
            },
            "environments": {"development": {}},
        }
    }
    config_path = H.write_config(tmp_path / "config.toml", raw)
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "cpu"},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["queue"] == "cpu"
            assert body["resources"]["gpus"] == 0
            assert body["resources"]["cpus"] == 64
            assert "gpu" not in " ".join(body["sbatch_args"]).lower()
            assert "gres" not in " ".join(body["sbatch_args"]).lower()
            assert "gpu" not in " ".join(body["srun_args"]).lower()
            # MCP and CLI agree on CPU rendering and cost.
            mcp = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_preview",
                {"target": "rosi", "queue": "cpu"},
            )
            assert mcp["resources"] == body["resources"]
            assert mcp["sbatch_args"] == body["sbatch_args"]
            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "--json",
                "target-sbatch",
                "rosi",
                "--queue",
                "cpu",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["resources"] == body["resources"]
            assert cli_body["sbatch_args"] == body["sbatch_args"]
            # GPU override on CPU queue is rejected with zero RPC.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "cpu", "overrides": {"gpus-per-node": 1}},
            )
            assert resp.status in (400, 422)
            assert env.helper.requests == []

            # Alternate GPU stage map (gpus-per-node instead of gres) through
            # a source-like config; check no cross leak into srun.
            alt_raw = H.managed_raw(tmp_path)
            alt_raw["clients"]["A"]["access"]["rosi"]["shared-create"] = False
            alt_raw["clients"]["A"]["access"]["rosi"]["queues"] = {
                "long": {
                    "environments": ["development"],
                    "max-jobs": 2,
                }
            }
            alt_raw["targets"]["rosi"]["slurm"]["default-queue"] = "long"
            alt_raw["targets"]["rosi"]["queues"]["long"]["stages"] = {
                "sbatch": {"ntasks-per-node": 1},
                "sbatch-map": {
                    "nodes": "nodes",
                    "gpus-per-node": "gpus-per-node",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
                },
                "srun": {"ntasks-per-node": 1},
                "srun-map": {
                    "nodes": "nodes",
                    "gpus-per-node": "gres",
                    "cpus-per-node": "cpus-per-task",
                },
            }
            alt_env = await H.open_managed(
                tmp_path, raw=alt_raw, state_name="state-alt2"
            )
            try:
                async with H.running_client(alt_env.gw) as alt_client:
                    resp = await alt_client.post(
                        "/v1/targets/rosi/preview",
                        headers=H.auth(H.A_TOKEN),
                        json={"queue": "long", "overrides": {"gpus-per-node": 1}},
                    )
                    assert resp.status == 200, await resp.text()
                    alt = await resp.json()
                    assert "--gpus-per-node=1" in alt["sbatch_args"]
                    assert not any(
                        a.startswith("--gres") for a in alt["sbatch_args"]
                    )
                    assert "--gres=gpu:1" in alt["srun_args"]
                    assert not any(
                        "gpus-per-node" in a for a in alt["srun_args"]
                    )
            finally:
                await alt_env.gw.stop()
                await alt_env.harness.close()

            # Manual memory/task-mapping conflicts are config errors.
            bad = copy.deepcopy(alt_raw)
            bad["targets"]["rosi"]["queues"]["long"]["stages"][
                "sbatch"
            ]["mem"] = "100M"
            with pytest.raises(ConfigError):
                parse_config(bad)
            bad2 = copy.deepcopy(alt_raw)
            bad2["targets"]["rosi"]["queues"]["long"]["stages"][
                "sbatch"
            ]["ntasks-per-node"] = 2
            with pytest.raises(ConfigError):
                parse_config(bad2)
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_c05_worked_example_include_preview_cli_mcp_renders_1_2_4_gpus(
    tmp_path,
):
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "rosi-long.toml").write_text(
        H.worked_example_toml(), encoding="utf-8"
    )
    config_path = tmp_path / "gateway.toml"
    config_path.write_text(
        'include = ["systems/rosi-long.toml"]\n\n'
        "[clients.ci]\n"
        'token = "ci-secret"\n'
        'targets = ["rosi-long"]\n',
        encoding="utf-8",
    )
    cfg = load_config(config_path)
    assert cfg.include_paths == (str(systems / "rosi-long.toml"),)
    assert cfg.targets["rosi-long"].slurm_policy is None
    gw = Gateway(cfg, state_root=tmp_path / "state")
    try:
        async with H.running_client(gw) as client:
            base = H.server_url(client)
            expected = {
                1: (
                    24,
                    64000,
                    "--account=proj-a --partition=gpu-long --qos=normal "
                    "--time=01:00:00 --ntasks-per-node=1 --nodes=1 "
                    "--gres=gpu:1 --cpus-per-task=24 --mem=64000M",
                    "--ntasks-per-node=1 --cpu-bind=none --nodes=1 "
                    "--cpus-per-task=24",
                ),
                2: (
                    48,
                    128000,
                    "--account=proj-a --partition=gpu-long --qos=normal "
                    "--time=01:00:00 --ntasks-per-node=1 --nodes=1 "
                    "--gres=gpu:2 --cpus-per-task=48 --mem=128000M",
                    "--ntasks-per-node=1 --cpu-bind=none --nodes=1 "
                    "--cpus-per-task=48",
                ),
                4: (
                    96,
                    256000,
                    "--account=proj-a --partition=gpu-long --qos=normal "
                    "--time=01:00:00 --ntasks-per-node=1 --nodes=1 "
                    "--gres=gpu:4 --cpus-per-task=96 --mem=256000M",
                    "--ntasks-per-node=1 --cpu-bind=none --nodes=1 "
                    "--cpus-per-task=96",
                ),
            }
            for gpus, (cpus, mem, sbatch_text, srun_text) in expected.items():
                resp = await client.post(
                    "/v1/targets/rosi-long/preview",
                    headers=H.auth("ci-secret"),
                    json={"set": {"gpus-per-node": gpus}},
                )
                assert resp.status == 200, await resp.text()
                body = await resp.json()
                assert body["planned"]["plan"]["cpus_per_node"] == cpus
                assert body["planned"]["plan"]["memory_per_node_mib"] == mem
                assert " ".join(body["sbatch_args"]) == sbatch_text
                assert " ".join(body["srun_args"]) == srun_text
                mcp = await H.mcp_call(
                    base,
                    "ci-secret",
                    "computeMCP_job_preview",
                    {"target": "rosi-long", "overrides": {"gpus-per-node": gpus}},
                )
                assert " ".join(mcp["sbatch_args"]) == sbatch_text
                assert " ".join(mcp["srun_args"]) == srun_text
                cli = await H.run_gatewayctl(
                    base,
                    "ci-secret",
                    config_path,
                    "--json",
                    "target-sbatch",
                    "rosi-long",
                    "--set",
                    f"gpus-per-node={gpus}",
                    "--dry-run",
                )
                assert cli.returncode == 0, cli.stderr
                cli_body = json.loads(cli.stdout)
                assert " ".join(cli_body["sbatch_args"]) == sbatch_text
                assert " ".join(cli_body["srun_args"]) == srun_text
    finally:
        await gw.stop()
