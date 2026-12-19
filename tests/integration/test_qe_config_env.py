# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""End-to-end config, plan and approval tests.

Every test writes real TOML config/include/token files, loads them through the
real loader, runs a real Gateway behind an in-process aiohttp TestServer, and
exercises the HTTP, gatewayctl subprocess and MCP tool surfaces against a fake
typed Slurm transport.  Zero live scheduler, SSH or container calls are made.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

import qe_helpers as Q
from compute_mcp.config import ConfigError, load_config, parse_config
from compute_mcp.slurm_policy import (
    PlanInput,
    QueueProfile,
    StubQueue,
    resolve_effective_plan,
)

H = Q.H


# ---------------------------------------------------------------------------
# Example fixtures, target precedence and clients
# ---------------------------------------------------------------------------


async def test_examples_a_d_load_two_queues_three_deployments_recipe_precedence_no_synthetic_targets(
    tmp_path,
):
    fixture = Q.examples_a_d_fixture(tmp_path)
    cfg = load_config(fixture.entry, token_file=str(fixture.tokens_path))
    snapshot = cfg.policy_snapshot
    assert cfg.config_version == 2
    assert snapshot is not None and snapshot.config_version == 2
    assert len(cfg.include_paths) == 5
    # Reusable recipes do not synthesize dotted child targets.
    assert set(cfg.targets) == {"rosi"}
    assert "rosi.development" not in cfg.targets
    assert "rosi.benchmark" not in cfg.targets

    target = cfg.targets["rosi"]
    assert set(target.environment_recipes) == {"development"}
    recipe = target.environment_recipes["development"]
    assert recipe.image == "docker://ubuntu:24.04"
    assert recipe.gpus == ("nvidia",)
    assert recipe.build_location == "login"
    assert recipe.container_user is None

    policy = snapshot.targets["rosi"]
    assert isinstance(policy.queues["gpu-v100"], QueueProfile)
    assert isinstance(policy.queues["gpu-h100"], QueueProfile)
    assert isinstance(policy.queues["cpu-new"], StubQueue)
    assert isinstance(policy.queues["next"], StubQueue)
    assert policy.default_queue == "gpu-v100"

    v100 = policy.queues["gpu-v100"]
    assert set(v100.environments) == {"development", "benchmark"}
    assert v100.default_environment == "development"
    dev = v100.environments["development"]
    benchmark = v100.environments["benchmark"]
    h100 = policy.queues["gpu-h100"]
    assert set(h100.environments) == {"development"}
    h100_dev = h100.environments["development"]

    # Recipe precedence: container -> same-named recipe -> local.
    assert dev.image == "docker://ubuntu:24.04"
    assert dev.defaults_origin["image"] == "recipe"
    assert dev.gpus == ("nvidia",)
    assert dev.build_location == "login"
    assert dev.defaults_origin["build_location"] == "recipe"
    assert dev.architecture == "x86_64"
    assert dev.defaults_origin["architecture"] == "local"
    assert dev.host_key_sha256 == Q.PIN_A
    assert dev.defaults_origin["host_key_sha256"] == "local"
    assert (dev.nodes, dev.gpus_per_node, dev.walltime_minutes) == (1, 1, 120)

    # Local-only benchmark overrides the recipe's image/gpus/build-location.
    assert benchmark.image == "docker://example.invalid/benchmark:1"
    assert benchmark.defaults_origin["image"] == "local"
    assert benchmark.gpus == ("nvidia",)
    assert benchmark.build_location == "compute"
    assert benchmark.architecture == "x86_64"
    assert benchmark.host_key_sha256 == Q.PIN_B
    assert (benchmark.nodes, benchmark.gpus_per_node, benchmark.walltime_minutes) == (
        1,
        4,
        360,
    )

    # Same-named recipe on the second queue inherits the recipe image/gpus.
    assert h100_dev.image == "docker://ubuntu:24.04"
    assert h100_dev.defaults_origin["image"] == "recipe"
    assert h100_dev.gpus == ("nvidia",)
    assert h100_dev.build_location == "compute"
    assert h100_dev.defaults_origin["build_location"] == "local"
    assert h100_dev.host_key_sha256 == Q.PIN_C
    assert (h100_dev.gpus_per_node, h100_dev.walltime_minutes) == (2, 60)

    # Exactly three independent deployments with distinct paths/identities.
    plans = {
        "v100-dev": resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi",
                kind="private",
                queue="gpu-v100",
                environment="development",
            ),
            mode="preview",
        ),
        "v100-bench": resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi",
                kind="private",
                queue="gpu-v100",
                environment="benchmark",
            ),
            mode="preview",
        ),
        "h100-dev": resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi",
                kind="private",
                queue="gpu-h100",
                environment="development",
            ),
            mode="preview",
        ),
    }
    deployment_ids = {plan.deployment_id for plan in plans.values()}
    revisions = {plan.recipe_build_revision for plan in plans.values()}
    assert deployment_ids == {
        "rosi/queues/gpu-v100/environments/development",
        "rosi/queues/gpu-v100/environments/benchmark",
        "rosi/queues/gpu-h100/environments/development",
    }
    assert len(revisions) == 3
    assert plans["v100-dev"].resources.gpus == 1
    assert plans["v100-dev"].resources.cpus == 12
    assert plans["v100-dev"].resources.memory_mib == 75000
    assert plans["v100-bench"].resources.gpus == 4
    assert plans["v100-bench"].resources.cpus == 48
    assert plans["v100-bench"].resources.memory_mib == 300000
    assert plans["h100-dev"].resources.gpus == 2
    assert plans["h100-dev"].resources.cpus == 32
    assert plans["h100-dev"].resources.memory_mib == 256000

    env = await Q.open_qe_gateway(
        tmp_path / "gw",
        config_path=fixture.entry,
        tokens_path=fixture.tokens_path,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            caps_resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=Q.auth("token-alpaka"),
            )
            assert caps_resp.status == 200, await caps_resp.text()
            caps = await caps_resp.json()
            assert caps["version"] == 1
            assert caps["capability_version"] == 2
            assert caps["queue_environments"] is True
            assert caps["config_versions"] == [1, 2]
            assert caps["environment_support"] is True
            assert set(caps["queue_profiles"]) == {
                "gpu-v100",
                "gpu-h100",
                "cpu-new",
                "next",
            }
            assert set(
                caps["queue_profiles"]["gpu-v100"]["environments"]
            ) == {"development", "benchmark"}
            assert (
                caps["queue_profiles"]["gpu-h100"]["environments"][
                    "development"
                ]["gpus_per_node"]
                == 2
            )
            assert caps["queue_profiles"]["cpu-new"]["environments"] == {}
            assert caps["queue_profiles"]["cpu-new"]["stub"] is True
            caps_text = json.dumps(caps)
            Q.assert_no_secrets(caps_text)
            assert "rosi.development" not in caps_text

            # Restricted sees only its granted queue/environment (Example C).
            restricted_caps = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=Q.auth("token-restricted"),
            )
            assert restricted_caps.status == 200
            restricted_body = await restricted_caps.json()
            assert set(restricted_body["queue_profiles"]) == {"gpu-v100"}
            assert list(
                restricted_body["queue_profiles"]["gpu-v100"]["environments"]
            ) == ["development"]
            restricted_text = json.dumps(restricted_body)
            for hidden in ("benchmark", "gpu-h100", "cpu-new", "next"):
                assert hidden not in restricted_text

            # No synthetic target route exists.
            ghost_target = await client.get(
                "/v1/targets/rosi.development/slurm-capabilities",
                headers=Q.auth("token-alpaka"),
            )
            assert ghost_target.status == 404

            preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json={"queue": "gpu-v100", "environment": "benchmark"},
            )
            assert preview.status == 200, await preview.text()
            body = await preview.json()
            assert body["environment"] == "benchmark"
            assert body["deployment_id"] == (
                "rosi/queues/gpu-v100/environments/benchmark"
            )
            assert body["resources"] == {
                "nodes": 1,
                "gpus": 4,
                "cpus": 48,
                "memory_mib": 300000,
            }
            assert body["walltime_minutes"] == 360
            assert body["defaults_origin"]["image"] == "local"
            preview_text = json.dumps(body)
            Q.assert_no_secrets(preview_text)
            assert "example.invalid" not in json.dumps(body["planned"])

            # CLI and MCP resolve the same environment deployment.
            cli = await H.run_gatewayctl(
                base,
                "token-alpaka",
                fixture.entry,
                "--json",
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "benchmark",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["environment"] == "benchmark"
            assert cli_body["deployment_id"] == body["deployment_id"]
            assert cli_body["resources"] == body["resources"]
            assert "token-alpaka" not in cli.stdout and "token-alpaka" not in cli.stderr

            mcp = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "gpu-h100",
                    "environment": "development",
                },
            )
            assert mcp["environment"] == "development"
            assert mcp["deployment_id"] == (
                "rosi/queues/gpu-h100/environments/development"
            )
            assert mcp["resources"] == {
                "nodes": 1,
                "gpus": 2,
                "cpus": 32,
                "memory_mib": 256000,
            }
            assert env.transport.submits == []
            assert env.transport.test_calls == []
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Environment defaults and fail-closed selection
# ---------------------------------------------------------------------------


async def test_environment_default_implicit_failure_no_fallback_http_cli_mcp(
    tmp_path,
):
    # 1. Exactly one environment may omit default-environment (implicit).
    raw = Q.v2_raw()
    raw["targets"]["rosi"]["queues"]["gpu-h100"].pop("default-environment")
    written = Q.write_v2_config(tmp_path / "implicit", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "implicit",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json={"queue": "gpu-h100"},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["environment"] == "development"
            assert body["requested_selectors"]["environment"] == {"omitted": True}
            assert body["deployment_id"] == (
                "rosi/queues/gpu-h100/environments/development"
            )

            cli = await H.run_gatewayctl(
                base,
                "token-alpaka",
                written.config_path,
                "--json",
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-h100",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["environment"] == "development"
            mcp = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {"target": "rosi", "queue": "gpu-h100"},
            )
            assert mcp["environment"] == "development"
            assert (
                cli_body["plan_digest"]
                == mcp["plan_digest"]
                == body["plan_digest"]
            )
            assert env.transport.submits == []
    finally:
        await env.gw.stop()

    # 2. Multiple environments without default-environment fail at load.
    raw = Q.v2_raw()
    raw["targets"]["rosi"]["queues"]["gpu-v100"].pop("default-environment")
    bad = Q.write_v2_config(tmp_path / "missing_default", raw)
    with pytest.raises(ConfigError) as excinfo:
        load_config(bad.config_path)
    assert "default-environment" in str(excinfo.value) or "default" in str(
        excinfo.value
    ).lower()
    # Deterministic: same failure and no file mutation.
    before = bad.config_path.read_bytes()
    with pytest.raises(ConfigError):
        load_config(bad.config_path)
    assert bad.config_path.read_bytes() == before

    # 3. A default naming a missing local environment fails at load.
    raw = Q.v2_raw()
    raw["targets"]["rosi"]["queues"]["gpu-v100"][
        "default-environment"
    ] = "ghost"
    bad_ref = Q.write_v2_config(tmp_path / "missing_ref", raw)
    with pytest.raises(ConfigError):
        load_config(bad_ref.config_path)

    # 4. An unauthorized default fails closed and never falls back.
    raw = Q.v2_raw()
    raw["clients"]["restricted"]["access"]["rosi"]["queues"]["gpu-v100"] = {
        "environments": ["benchmark"],
        "max-jobs": 1,
    }
    asserted = Q.write_v2_config(tmp_path / "unauthorized", raw)
    env2 = await Q.open_qe_gateway(
        tmp_path / "unauthorized",
        config_path=asserted.config_path,
        tokens_path=asserted.tokens_path,
    )
    try:
        async with Q.running_client(env2.gw) as client:
            base = Q.server_url(client)
            denied = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-restricted"),
                json={"queue": "gpu-v100"},
            )
            assert denied.status == 403, await denied.text()
            denied_body = await denied.json()
            assert denied_body["code"] == "operation_denied"
            assert "default environment" in denied_body["message"]
            # No fallback to the granted benchmark environment.
            assert "benchmark" not in denied_body["message"]

            explicit = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-restricted"),
                json={"queue": "gpu-v100", "environment": "benchmark"},
            )
            assert explicit.status == 200, await explicit.text()
            assert (await explicit.json())["environment"] == "benchmark"

            # CLI failure is explicit and never submits.
            cli = await H.run_gatewayctl(
                base,
                "token-restricted",
                asserted.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--dry-run",
            )
            assert cli.returncode != 0
            assert "default environment" in cli.stderr
            mcp = await H.mcp_call_error(
                base,
                "token-restricted",
                "computeMCP_job_preview",
                {"target": "rosi", "queue": "gpu-v100"},
            )
            assert "default environment" in str(mcp)
            assert env2.transport.submits == []
            assert env2.gw.job_store.scan() == []
    finally:
        await env2.gw.stop()


# ---------------------------------------------------------------------------
# Plans, CPU-only, caps and HTTP/CLI/MCP parity
# ---------------------------------------------------------------------------


async def test_example_e_table_cpu_only_over_cap_full_node_conflicts_cli_http_mcp_no_submit(
    tmp_path,
):
    raw = Q.v2_raw()
    # Give the client room for preview/submit tests without quota noise.
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 8
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"][
        "max-jobs"
    ] = 8
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-h100"][
        "max-jobs"
    ] = 8
    written = Q.write_v2_config(tmp_path / "plans", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "plans",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            for row in Q.EXAMPLE_E_TABLE:
                request_body = dict(row["request"])
                resp = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=Q.auth("token-alpaka"),
                    json=request_body,
                )
                assert resp.status == 200, (row["label"], await resp.text())
                body = await resp.json()
                nodes = row["nodes"]
                assert body["environment"] == row["environment"], row["label"]
                assert body["resources"] == {
                    "nodes": nodes,
                    "gpus": row["gpus_per_node"] * nodes,
                    "cpus": row["cpus_per_node"] * nodes,
                    "memory_mib": row["memory_mib_per_node"] * nodes,
                }, row["label"]
                assert body["walltime_minutes"] == row["walltime_minutes"]
                argv = list(body["rendered"]["sbatch_argv"])
                joined = " ".join(argv)
                assert f"--nodes={nodes}" in joined, row["label"]
                assert f"--gres=gpu:{row['gpus_per_node']}" in joined, row["label"]
                assert f"--cpus-per-task={row['cpus_per_node']}" in joined
                assert f"--mem={row['memory_mib_per_node']}M" in joined
                assert f"--time={row['walltime']}" in joined
                if nodes == 2:
                    # Environment partial GPU/CPU/memory defaults were cleared.
                    assert "gpus-per-node" not in body["defaults_origin"]

                # CLI dry-run matches the HTTP plan.
                cli_args = [
                    "--json",
                    "target-sbatch",
                    "rosi",
                    "--dry-run",
                ]
                if "queue" in request_body:
                    cli_args += ["--queue", str(request_body["queue"])]
                if "environment" in request_body:
                    cli_args += [
                        "--environment",
                        str(request_body["environment"]),
                    ]
                for key, value in (
                    request_body.get("overrides") or {}
                ).items():
                    cli_args += ["--set", f"{key}={value}"]
                cli = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    *cli_args,
                )
                assert cli.returncode == 0, (row["label"], cli.stderr)
                cli_body = json.loads(cli.stdout)
                assert cli_body["plan_digest"] == body["plan_digest"]
                assert cli_body["environment"] == body["environment"]
                assert cli_body["resources"] == body["resources"]
                assert cli_body["sbatch_args"] == body["sbatch_args"]
                assert cli_body["walltime_minutes"] == body["walltime_minutes"]

                # MCP preview matches as well.
                mcp_args = {"target": "rosi", **request_body}
                mcp_body = await H.mcp_call(
                    base,
                    "token-alpaka",
                    "computeMCP_job_preview",
                    mcp_args,
                )
                assert mcp_body["plan_digest"] == body["plan_digest"]
                assert mcp_body["resources"] == body["resources"]
                assert mcp_body["sbatch_args"] == body["sbatch_args"]
                Q.assert_no_secrets(json.dumps(body))
                assert "site-login" not in json.dumps(body)

            # benchmark uses the fixed clean image identity/account.
            bench = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json={"queue": "gpu-v100", "environment": "benchmark"},
            )
            bench_body = await bench.json()
            assert bench_body["root_mode"] == "clean"
            assert bench_body["provision_env"]["COMPUTEMCP_SSH_USER"] == "runner"
            assert (
                bench_body["provision_env"]["COMPUTEMCP_IMAGE_DIGEST"]
                == Q.IMAGE_DIGEST
            )
            assert Q.CLEAN_IMAGE not in json.dumps(bench_body)

            # Over-cap, walltime over and full-node conflicts reject pre-submit.
            for bad in (
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"gpus-per-node": 5},
                },
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"cpus-per-node": 49},
                },
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"mem-per-node": "300001M"},
                },
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"nodes": 3},
                },
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "walltime": "13:00:00",
                },
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"nodes": 2, "gpus-per-node": 2},
                },
            ):
                resp = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=Q.auth("token-alpaka"),
                    json=bad,
                )
                assert resp.status == 422, (bad, await resp.text())
                assert (await resp.json())["code"] == "plan_invalid"
                submit = await client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=Q.auth("token-alpaka"),
                    json={**bad, "request_id": "over-cap"},
                )
                assert submit.status == 422, (bad, await submit.text())
                assert (await submit.json())["code"] == "plan_invalid"

            over_cli = await H.run_gatewayctl(
                base,
                "token-alpaka",
                written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "development",
                "--set",
                "gpus-per-node=5",
                "--dry-run",
            )
            assert over_cli.returncode != 0
            assert "plan_invalid" in over_cli.stderr
            over_mcp = await H.mcp_call_error(
                base,
                "token-alpaka",
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"gpus-per-node": 5},
                    "request_id": "mcp-over",
                },
            )
            assert "plan_invalid" in str(over_mcp)
            assert env.transport.submits == []
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()

    # CPU-only queue: no GPU request/flags; explicit GPU override rejected.
    cpu_raw = Q.v2_raw()
    h100 = cpu_raw["targets"]["rosi"]["queues"]["gpu-h100"]
    h100.update(
        {
            "partition": "cpu",
            "max-gpus-per-node": 0,
            "max-cpus-per-node": 64,
            "max-mem-per-node": "64000M",
            "node": {"cpus": 64, "gpus": 0, "memory": "64000M"},
            "allocation": {
                "single-node": "cpu-proportional",
                "multi-node": "full",
                "max-nodes": 1,
            },
        }
    )
    h100["environments"]["development"] = {
        "gpus": [],
        "architecture": "x86_64",
        "build-location": "compute",
        "host_key_sha256": Q.PIN_C,
        "walltime": "01:00:00",
    }
    cpu_written = Q.write_v2_config(tmp_path / "cpu", cpu_raw)
    cpu_env = await Q.open_qe_gateway(
        tmp_path / "cpu",
        config_path=cpu_written.config_path,
        tokens_path=cpu_written.tokens_path,
    )
    try:
        async with Q.running_client(cpu_env.gw) as client:
            base = Q.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json={"queue": "gpu-h100", "environment": "development"},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["resources"]["gpus"] == 0
            assert body["resources"]["cpus"] > 0
            joined = " ".join(body["sbatch_args"])
            assert "--gres" not in joined
            assert "--gpus-per-node" not in joined
            cli = await H.run_gatewayctl(
                base,
                "token-alpaka",
                cpu_written.config_path,
                "--json",
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-h100",
                "--environment",
                "development",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            assert json.loads(cli.stdout)["resources"]["gpus"] == 0
            mcp = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "gpu-h100",
                    "environment": "development",
                },
            )
            assert mcp["resources"]["gpus"] == 0

            bad = {
                "queue": "gpu-h100",
                "environment": "development",
                "overrides": {"gpus-per-node": 1},
            }
            denied = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json=bad,
            )
            assert denied.status == 422, await denied.text()
            assert (await denied.json())["code"] == "plan_invalid"
            cli_bad = await H.run_gatewayctl(
                base,
                "token-alpaka",
                cpu_written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-h100",
                "--environment",
                "development",
                "--set",
                "gpus-per-node=1",
                "--dry-run",
            )
            assert cli_bad.returncode != 0
            mcp_bad = await H.mcp_call_error(
                base,
                "token-alpaka",
                "computeMCP_job_preview",
                {"target": "rosi", **bad},
            )
            assert "plan_invalid" in str(mcp_bad)
            assert cpu_env.transport.submits == []
    finally:
        await cpu_env.gw.stop()


# ---------------------------------------------------------------------------
# Privileged keys, injected values and reload
# ---------------------------------------------------------------------------


async def test_privileged_local_keys_injected_params_mixed_schema_atomic_reload(
    tmp_path,
    monkeypatch,
):
    # Privileged queue-local environment keys are rejected at load.
    for index, (key, value) in enumerate(
        (
            ("partition", "evil"),
            ("account", "evil"),
            ("qos", "evil"),
            ("stages", {"sbatch": {"ntasks-per-node": 1}}),
            ("provision-env", {"login": ["rm -rf /"]}),
            ("sbatch", {"wrap": "evil"}),
            ("host-home", "/host/home"),
            ("private-key", "/secret/key"),
            ("commands", ["rm -rf /"]),
        )
    ):
        raw = Q.v2_raw()
        raw["targets"]["rosi"]["queues"]["gpu-v100"]["environments"][
            "development"
        ][key] = value
        written = Q.write_v2_config(tmp_path / f"priv-{index}", raw)
        with pytest.raises(ConfigError):
            load_config(written.config_path)

    # Recipe keys, injected scheduler options and malformed values fail closed.
    for index, (where, key, value) in enumerate(
        (
            ("recipe", "host_key_sha256", Q.PIN_A),
            ("recipe", "host-home", "/srv/home"),
            ("recipe", "nodes", 1),
            ("recipe", "gpus-per-node", 1),
            ("recipe", "partition", "p"),
            ("recipe", "auto_connect", False),
            ("local", "image", "docker://ubuntu:24.04 --wrap=evil"),
            ("local", "image", "docker://ubuntu:24.04\n--wrap=evil"),
            ("local", "architecture", "x86_64;rm"),
            ("local", "container_user", "root"),
            ("local", "root_mode", "root"),
            ("local", "clean-image", "/scratch/../etc/passwd"),
            ("local", "image-digest", "sha256:short"),
            ("local", "gpus", ["nvidia", "unknown-vendor"]),
            ("local", "sandbox", "yes"),
            ("local", "build-location", "elsewhere"),
        )
    ):
        raw = Q.v2_raw()
        if where == "recipe":
            raw["targets"]["rosi"]["environments"] = {
                "development": {
                    "image": "docker://ubuntu:24.04",
                    key: value,
                }
            }
        else:
            raw["targets"]["rosi"]["queues"]["gpu-v100"]["environments"][
                "development"
            ][key] = value
        written = Q.write_v2_config(tmp_path / f"bad-{index}", raw)
        with pytest.raises(ConfigError):
            load_config(written.config_path)

    for index, options in enumerate(
        (
            {"ntasks-per-node": 1, "wrap": "evil"},
            {"ntasks-per-node": 1, "test-only": True},
            {"ntasks-per-node": 1, "parsable": True},
            {"ntasks-per-node": 1, "bad option": 1},
        )
    ):
        raw = Q.v2_raw()
        raw["targets"]["rosi"]["slurm"]["sbatch"] = options
        written = Q.write_v2_config(tmp_path / f"stage-{index}", raw)
        with pytest.raises(ConfigError):
            load_config(written.config_path)

    # Mixed legacy/canonical schemas are rejected atomically across includes.
    systems = tmp_path / "mixed"
    systems.mkdir()
    (systems / "legacy-queues.toml").write_text(
        '[targets.rosi.slurm.queues.gpu-v100]\npartition = "gpu-v100-int"\n'
    )
    entry = systems / "entry.toml"
    entry.write_text('config-version = 2\ninclude = ["legacy-queues.toml"]\n')
    with pytest.raises(ConfigError):
        load_config(entry)
    (systems / "legacy-client.toml").write_text(
        '[clients.old]\ntoken = "old"\ntargets = ["rosi"]\n'
    )
    entry.write_text('config-version = 2\ninclude = ["legacy-client.toml"]\n')
    with pytest.raises(ConfigError):
        load_config(entry)
    (systems / "version.toml").write_text("config-version = 2\n")
    entry.write_text('include = ["version.toml"]\n')
    with pytest.raises(ConfigError):
        load_config(entry)

    # Live gateway: rejected overrides/selectors never reach transport.
    written = Q.write_v2_config(tmp_path / "gateway", Q.v2_raw(), admin=True)
    env = await Q.open_qe_gateway(
        tmp_path / "gateway",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            marker = tmp_path / "injected-marker"
            # Injected/closing unknown body fields and wildcards fail closed.
            for payload in (
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "partition": "evil",
                },
                {"queue": "*", "environment": "development"},
                {"queue": "gpu-v100", "environment": "*"},
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "preset": "legacy-a",
                },
                {
                    "queue": "gpu-v100",
                    "environment": "development",
                    "bindings": {"development": "nvidia"},
                },
            ):
                resp = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=Q.auth("token-alpaka"),
                    json=payload,
                )
                assert resp.status == 400, (payload, await resp.text())
                assert (await resp.json())["code"] == "invalid_request"
                assert str(marker) not in json.dumps(payload)

            # CLI rejects invalid environment names and unknown overrides locally.
            for argv, needle in (
                (
                    [
                        "target-sbatch",
                        "rosi",
                        "--queue",
                        "gpu-v100",
                        "--environment",
                        "development;touch /tmp/x",
                        "--dry-run",
                    ],
                    "environment",
                ),
                (
                    [
                        "target-sbatch",
                        "rosi",
                        "--queue",
                        "gpu-v100",
                        "--environment",
                        "development",
                        "--set",
                        "wrap=evil",
                        "--dry-run",
                    ],
                    "unsupported override",
                ),
                (
                    [
                        "target-sbatch",
                        "rosi",
                        "--queue",
                        "gpu-v100",
                        "--environment",
                        "development",
                        "--set",
                        "nodes=2",
                        "--set",
                        "gpus-per-node=1",
                        "--dry-run",
                    ],
                    "plan_invalid",
                ),
                (
                    [
                        "target-sbatch",
                        "rosi",
                        "--queue",
                        "gpu-v100",
                        "--environment",
                        "development",
                        "--preset",
                        "legacy-a",
                    ],
                    "preset",
                ),
            ):
                cli = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    *argv,
                )
                assert cli.returncode != 0, argv
                assert needle in (cli.stdout + cli.stderr).lower()
                assert Q.PIN_A not in cli.stderr

            mcp_bad = await H.mcp_call_error(
                base,
                "token-alpaka",
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "overrides": {"wrap": "evil"},
                    "request_id": "wrap-1",
                },
            )
            assert "wrap" in str(mcp_bad).lower() or "invalid" in str(mcp_bad).lower()
            assert env.transport.submits == []
            assert env.transport.test_calls == []
            assert env.gw.job_store.scan() == []
            assert not marker.exists()

            # Atomic reload: invalid edit rejected and old snapshot/grants stay live.
            good_text = written.config_path.read_text(encoding="utf-8")
            original_revision = env.gw.policy_snapshot.revision
            bad_text = good_text.replace(
                '["clients"."restricted"."access"."rosi"]\n"max-jobs" = 1\n',
                '["clients"."restricted"."access"."rosi"]\n"max-jobz" = 1\n',
            )
            assert bad_text != good_text
            written.config_path.write_text(bad_text, encoding="utf-8")
            reload_cli = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert reload_cli.returncode != 0
            assert env.gw.policy_snapshot.revision == original_revision
            still_ok = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-restricted"),
                json={"queue": "gpu-v100", "environment": "development"},
            )
            assert still_ok.status == 200, await still_ok.text()
            assert (
                env.gw.config.clients["restricted"].slurm_policy.access["rosi"].max_jobs
                == 1
            )
            assert env.transport.submits == []
            # Restore and confirm a valid reload succeeds.
            written.config_path.write_text(good_text, encoding="utf-8")
            reload_ok = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert reload_ok.returncode == 0, reload_ok.stderr
            assert env.gw.policy_snapshot.revision == original_revision
    finally:
        await env.gw.stop()


# ---------------------------------------------------------------------------
# v2 approval, reload, stubs and legacy
# ---------------------------------------------------------------------------


async def test_complete_v2_loader_approval_ui_cli_reload_mixed_acl_stub_typo_legacy(
    tmp_path,
    monkeypatch,
):
    import compute_mcp.enrollment as enrollment_module

    request_ids = iter(("secret-enroll", "req-enroll", "enrolled-token"))

    def fake_new_token(nbytes=9):
        return next(request_ids)

    monkeypatch.setattr(enrollment_module, "new_token", fake_new_token)

    # 1. Complete v2 fixture through the real loader round-trips every grant.
    written = Q.write_example_config(
        tmp_path / "roundtrip", admin=True, allow_enrollment=True
    )
    cfg = load_config(
        written.config_path, token_file=str(written.tokens_path)
    )
    assert cfg.config_version == 2
    assert cfg.policy_snapshot.config_version == 2
    snap = cfg.policy_snapshot
    assert set(cfg.targets) == {"rosi"}
    assert set(snap.targets["rosi"].queues) == {
        "gpu-v100",
        "gpu-h100",
        "cpu-new",
        "next",
    }
    assert isinstance(snap.targets["rosi"].queues["cpu-new"], StubQueue)
    assert isinstance(snap.targets["rosi"].queues["next"], StubQueue)
    alpaka = cfg.clients["alpaka"].slurm_policy.access["rosi"]
    assert alpaka.max_jobs == 2
    assert set(alpaka.queues) == {"gpu-v100", "gpu-h100", "cpu-new", "next"}
    assert alpaka.queues["gpu-v100"].environments == frozenset(
        {"development", "benchmark"}
    )
    assert alpaka.queues["gpu-v100"].max_jobs == 2
    assert alpaka.queues["gpu-h100"].environments == frozenset({"development"})
    assert alpaka.queues["gpu-h100"].max_jobs == 1
    assert alpaka.queues["cpu-new"].environments == frozenset()
    assert alpaka.queues["next"].test is True
    assert alpaka.queues["next"].associations is True
    restricted = cfg.clients["restricted"].slurm_policy.access["rosi"]
    assert restricted.max_jobs == 1
    assert restricted.queues["gpu-v100"].max_jobs == 1
    assert restricted.queues["gpu-v100"].environments == frozenset(
        {"development"}
    )
    assert snap.targets["rosi"].inspect.fields == frozenset(
        {
            "partition-limits",
            "node-shapes",
            "gpu-types",
            "own-associations",
        }
    )
    assert snap.pools["rosi-site"].max_active_jobs == 8
    assert snap.pools["rosi-site"].max_total_gpus == 32

    # 2. HTTP approval UI + CLI approval + reload round-trip persisted grants.
    env = await Q.open_qe_gateway(
        tmp_path / "roundtrip",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            created = await client.post(
                "/v1/enroll",
                json={"client_id": "newci", "label": "New CI"},
            )
            assert created.status == 200, await created.text()
            enrollment = await created.json()
            assert enrollment["request_id"] == "req-enroll"
            secret = enrollment["poll_secret"]

            # Mixing old/new ACLs is rejected before any token/config write.
            tokens_before = written.tokens_path.read_text(encoding="utf-8")
            config_before = written.config_path.read_text(encoding="utf-8")
            mixing = await client.post(
                "/v1/enroll-requests/req-enroll/approve",
                headers=Q.auth("token-operator"),
                json={
                    "access": {
                        "rosi": {
                            "max-jobs": 1,
                            "queues": {
                                "gpu-v100": {
                                    "environments": ["development"],
                                    "max-jobs": 1,
                                }
                            },
                        }
                    },
                    "allowed_queues": {"rosi": ["gpu-v100"]},
                },
            )
            assert mixing.status == 400, await mixing.text()
            assert written.config_path.read_text(encoding="utf-8") == config_before
            assert written.tokens_path.read_text(encoding="utf-8") == tokens_before

            # Operator approval through the real gatewayctl subprocess.
            cli = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "approve",
                "req-enroll",
                "--access-target",
                "rosi=max-jobs=1",
                "--access-environment",
                "rosi:gpu-v100:development",
                "--access-queue-max-jobs",
                "rosi:gpu-v100=1",
                "--access-environment-limit",
                "rosi:development=1",
            )
            assert cli.returncode == 0, cli.stderr
            assert "token-operator" not in cli.stdout and "token-operator" not in cli.stderr
            polled = await client.get(
                "/v1/enroll/req-enroll",
                headers={"X-Enroll-Secret": secret},
            )
            assert polled.status == 200, await polled.text()
            token = (await polled.json())["token"]
            assert token and token not in cli.stdout and token not in cli.stderr
            assert token not in written.config_path.read_text(encoding="utf-8")
            assert token not in written.tokens_path.read_text(encoding="utf-8")
            config_text = written.config_path.read_text(encoding="utf-8")
            assert "[clients.newci.access.rosi]" in config_text
            assert "allowed_queues" not in config_text
            assert "job_limits" not in config_text

            # Round-trip grants/limits on disk and through reload.
            reloaded_cfg = load_config(
                written.config_path, token_file=str(written.tokens_path)
            )
            newci = reloaded_cfg.clients["newci"].slurm_policy.access["rosi"]
            assert newci.max_jobs == 1
            assert newci.queues["gpu-v100"].environments == frozenset(
                {"development"}
            )
            assert newci.queues["gpu-v100"].max_jobs == 1
            assert newci.environment_limits == {"development": 1}
            reload_cli = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert reload_cli.returncode == 0, reload_cli.stderr
            status = await client.get(
                "/v1/targets/rosi", headers=Q.auth(token)
            )
            assert status.status == 200, await status.text()
            rights = (await status.json())["effective_rights"]
            assert rights["max_jobs"] == 1
            assert rights["queues"]["gpu-v100"]["environments"] == [
                "development"
            ]
            hidden = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth(token),
                json={"queue": "gpu-v100", "environment": "benchmark"},
            )
            assert hidden.status == 404
            assert (await hidden.json())["code"] == "not_found"

            assert env.transport.submits == []
            assert env.gw.job_store.scan() == []

            # Atomic reload rejects mixed legacy/v2 client schema and keeps old
            # grants live.
            good_text = written.config_path.read_text(encoding="utf-8")
            modified = good_text + (
                "\n[clients.legacy]\ntoken = \"legacy-token\"\n"
                'targets = ["rosi"]\n'
            )
            written.config_path.write_text(modified, encoding="utf-8")
            with pytest.raises(ConfigError):
                load_config(
                    written.config_path, token_file=str(written.tokens_path)
                )
            failed_reload = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert failed_reload.returncode != 0
            still_ok = await client.get(
                "/v1/targets/rosi", headers=Q.auth(token)
            )
            assert still_ok.status == 200
            assert (
                env.gw.config.clients["newci"].slurm_policy.access["rosi"].max_jobs
                == 1
            )
            written.config_path.write_text(good_text, encoding="utf-8")
            restored = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert restored.returncode == 0, restored.stderr
    finally:
        await env.gw.stop()

    # 3. Misspelled stub keys / half-finished runnable queues are rejected.
    for index, stub in enumerate(
        (
            {"partition": "gpu-next", "tests": {}},
            {"partition": "gpu-next", "default-environment": "dev"},
            {"partiton": "gpu-next"},
            {"partition": "gpu-next", "environments": {"dev": {}}},
        )
    ):
        raw = Q.v2_raw()
        raw["targets"]["rosi"]["queues"]["next"] = stub
        bad = Q.write_v2_config(tmp_path / f"stub-{index}", raw)
        with pytest.raises(ConfigError):
            load_config(bad.config_path, token_file=str(bad.tokens_path))

    # 4. Removed v1 policy schema fails closed with a config-version = 2 hint;
    # a legacy non-policy config still loads through the versionless parser.
    legacy_policy_raw = {
        "resource_pools": {"pool": {"max-active-jobs": 1}},
        "targets": {
            "rosi": {
                "transport": "direct",
                "user": "agent",
                "slurm": {
                    "resource-pool": "pool",
                    "default-queue": "q",
                    "queues": {
                        "q": {
                            "partition": "p",
                            "account": "a",
                            "qos": "normal",
                            "default-time": "00:10:00",
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 8,
                            "max-mem-per-node": "8000M",
                            "max-time": "00:30:00",
                        }
                    },
                },
            }
        },
        "clients": {
            "alpaka": {
                "token": "secret-a",
                "targets": ["rosi"],
                "allowed_queues": {"rosi": ["q"]},
            }
        },
    }
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(legacy_policy_raw)

    legacy_raw = {
        "clients": {
            "one": {
                "token": "one",
                "targets": ["host.a"],
                "job_limits": {"host.a": 2},
            }
        },
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "container": {
                    "runtime": "docker",
                    "storage-root": "/srv/computemcp",
                    "image": "ubuntu:24.04",
                },
                "bundle": {
                    "source": "computemcp-slurm",
                    "deploy-dir": "/tmp/cmcp",
                },
                "slurm": {
                    "sbatch": {"partition": "p"},
                    "srun": {"ntasks-per-node": 1},
                },
                "environments": {"a": {}},
            }
        },
    }
    legacy_cfg = parse_config(legacy_raw)
    assert legacy_cfg.config_version == 1
    assert legacy_cfg.policy_snapshot.config_version == 1
    assert "host.a" in legacy_cfg.targets
    assert legacy_cfg.clients["one"].job_limit("host.a") == 2
    legacy_file = tmp_path / "legacy.toml"
    H.write_config(legacy_file, legacy_raw)
    loaded_legacy = load_config(legacy_file)
    assert loaded_legacy.config_version == 1
    assert loaded_legacy.targets == legacy_cfg.targets
