# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""QE10/QE11/QE12/QE22 migration, compatibility and split-include tests.

Migration is exercised offline through both the real CLI subprocess and the
Python API, validates generated candidates with the real v2 loader and runs the
migrated config through a real Gateway TestServer.  Legacy CLI/MCP behavior,
canonical preset rejection, old-helper fail-closed semantics, wildcard/mixed
schema blocking, duplicate-alias isolation and unpriced history are all
covered without a live cluster or network call.
"""

from __future__ import annotations

import copy
import hashlib
import json
import socket
import sys
from pathlib import Path

import pytest

import qe_helpers as Q
from compute_mcp.config import ConfigError, load_config, parse_config
from compute_mcp.slurm_migrate import (
    migrate_config,
    plan_environment_migration,
)
from compute_mcp.slurm_policy import (
    QueueProfile,
    StubQueue,
    effective_queue_max_jobs,
    effective_target_max_jobs,
    environment_limit,
    queue_access,
    queue_environments_granted,
    reload_policy_atomic,
    shared_use_granted,
)

H = Q.H


async def _run_migrate_cli(*args: str):
    argv = H._cli_argv("computeMCP-gatewayctl", "compute_mcp.control") + [
        "config-migrate-environments",
        *args,
    ]
    return await H.run_process(argv, timeout=30.0)


def _write_single(tmp_path: Path, raw: dict, name: str) -> Path:
    path = tmp_path / name
    H.write_config(path, raw)
    return path


# ---------------------------------------------------------------------------
# QE10
# ---------------------------------------------------------------------------


async def test_qe10_offline_migration_single_binding_include_grants_preserves_effective_no_live_writes(
    tmp_path, monkeypatch
):
    raw = Q.v1_managed_raw()
    fixture = Q.write_v1_split_graph(tmp_path / "mig", raw)
    before = {path: path.read_bytes() for path in fixture.files}

    # Report-only CLI: no output directory, no input mutation, no secrets.
    report_cli = await _run_migrate_cli(
        "--config", str(fixture.entry), "--json"
    )
    assert report_cli.returncode == 0, report_cli.stderr
    report_data = json.loads(report_cli.stdout)
    assert report_data["status"] == "ok"
    assert report_data["writes_performed"] is False
    assert report_data["generated_files"] == []
    secret_token = "secret-a"
    token_hash = "sha256:" + hashlib.sha256(secret_token.encode()).hexdigest()
    assert secret_token not in report_cli.stdout
    assert token_hash not in report_cli.stdout
    assert {path: path.read_bytes() for path in fixture.files} == before
    assert not (tmp_path / "mig" / "out-report").exists()

    # API is offline: no sockets are opened.
    def _no_network(*_args, **_kwargs):  # pragma: no cover - must not run
        raise AssertionError("migration must not open a socket")

    with monkeypatch.context() as m:
        m.setattr(socket, "socket", _no_network)
        report = plan_environment_migration(fixture.entry)
    assert report.status == "ok"
    assert report.writes_performed is False
    assert report.generated_files == ()
    assert report.output_directory is None
    assert {i.code for i in report.issues} == {"path_relocation"}
    assert all(not i.is_blocking() for i in report.issues)
    assert report.comparisons

    comparison = next(
        c
        for c in report.comparisons
        if c.client == "alpaka"
        and c.queue == "gpu-v100"
        and c.environment == "development"
        and c.old_argv
        and c.old_argv == c.new_argv
    )
    assert comparison.equal is True
    assert comparison.differences == ()
    assert comparison.old_cost == comparison.new_cost == {
        "nodes": 1,
        "gpus": 1,
        "cpus": 12,
        "memory_mib": 75000,
    }
    assert comparison.old_grants == comparison.new_grants
    assert comparison.old_grants["environment_limits"] == {"development": 2}
    assert comparison.old_grants["effective_queue_limits"] == {
        "development": {"gpu-v100": 1}
    }
    assert comparison.old_grants["shared_create"] == {"development": True}
    assert comparison.old_grants["resource_limits"] == {
        "pool": {"max-active-jobs": 2, "max-total-gpus": 8}
    }
    assert comparison.old_grants["pool_limits"]["pool"][
        "max-active-jobs"
    ] == 2
    assert comparison.old_paths == comparison.new_paths
    assert comparison.path_changes
    assert comparison.old_trust == comparison.new_trust
    assert comparison.old_trust["target_host_key_sha256"] == Q.PIN_C
    assert comparison.old_trust["environment_host_key_sha256"] == Q.PIN_B
    assert secret_token not in json.dumps(report.to_dict(), sort_keys=True)
    assert token_hash not in json.dumps(report.to_dict(), sort_keys=True)

    # Candidate generation via CLI with output directory.
    out = tmp_path / "mig" / "out"
    write_cli = await _run_migrate_cli(
        "--config", str(fixture.entry), "--output", str(out), "--json"
    )
    assert write_cli.returncode == 0, write_cli.stderr
    write_data = json.loads(write_cli.stdout)
    assert write_data["status"] == "ok"
    assert write_data["writes_performed"] is True
    assert len(write_data["generated_files"]) == 1
    candidate = Path(write_data["generated_files"][0])
    assert candidate.name == "gateway.v2.toml"
    assert (out.stat().st_mode & 0o777) == 0o700
    assert (candidate.stat().st_mode & 0o777) == 0o600
    candidate_text = candidate.read_text(encoding="utf-8")
    assert "config-version = 2" in candidate_text
    assert secret_token not in candidate_text
    assert "token_hash" in candidate_text
    assert {path: path.read_bytes() for path in fixture.files} == before

    # Candidate round-trips through the real loader and a real gateway.
    loaded = load_config(candidate)
    assert loaded.config_version == 2
    assert set(loaded.targets) == {"rosi"}
    profile = loaded.policy_snapshot.targets["rosi"].queues["gpu-v100"]
    assert isinstance(profile, QueueProfile)
    assert set(profile.environments) == {"development"}
    assert profile.default_environment == "development"
    client = loaded.clients["alpaka"]
    assert effective_target_max_jobs(client.slurm_policy, "rosi") == 2
    assert effective_queue_max_jobs(
        client.slurm_policy, "rosi", "gpu-v100"
    ) == 1
    assert environment_limit(
        client.slurm_policy, "rosi", "development"
    ) == 2
    assert queue_environments_granted(
        client.slurm_policy, "rosi", "gpu-v100"
    ) == frozenset({"development"})
    assert shared_use_granted(
        client.slurm_policy, "rosi", "gpu-v100"
    ) is True

    gw_env = await Q.open_qe_gateway(
        tmp_path / "candidate-gw",
        config_path=candidate,
        transport=Q.QETransport(),
        target="rosi",
    )
    try:
        async with Q.running_client(gw_env.gw) as http_client:
            resp = await http_client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth(secret_token),
                json={"queue": "gpu-v100", "environment": "development"},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["environment"] == "development"
            assert body["deployment_id"] == (
                "rosi/queues/gpu-v100/environments/development"
            )
            assert body["resources"] == {
                "nodes": 1,
                "gpus": 1,
                "cpus": 12,
                "memory_mib": 75000,
            }
            rendered_argv = list(body["rendered"]["sbatch_argv"])
            assert rendered_argv == list(
                comparison.old_argv[: len(rendered_argv)]
            )
            assert body["sbatch_args"] == rendered_argv[:-1]
            assert rendered_argv[-1] == "--parsable"
            assert gw_env.transport.submits == []
            assert gw_env.gw.job_store.scan() == []
    finally:
        await gw_env.gw.stop()

    # A second write to the same destination never overwrites the candidate.
    snapshot = candidate.read_bytes()
    again = migrate_config(fixture.entry, output_dir=out, write=True)
    assert again.status == "blocked"
    assert again.writes_performed is False
    assert again.generated_files == ()
    assert "unsafe_output_directory" in {i.code for i in again.issues}
    assert candidate.read_bytes() == snapshot


# ---------------------------------------------------------------------------
# QE11
# ---------------------------------------------------------------------------


def test_qe11_multi_preset_single_deployment_implicit_base_unresolved_blocking(
    tmp_path,
):
    # Multiple presets/bindings sharing one legacy deployment are reported as
    # blocking hints: no identity split, no cloned key, no generated candidate.
    raw = Q.v1_managed_raw()
    queue = raw["targets"]["rosi"]["slurm"]["queues"]["gpu-v100"]
    queue["bindings"] = {"development": "nvidia"}
    queue["presets"] = ["interactive", "benchmark", "scaling"]
    queue["default-preset"] = "interactive"
    raw["targets"]["rosi"]["environments"]["development"][
        "provision-env"
    ] = ["module load apptainer"]
    entry = _write_single(tmp_path, raw, "presets.toml")
    before = entry.read_bytes()
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    codes = {issue.code for issue in report.issues}
    assert {
        "unsupported_legacy_queue_key",
        "unsupported_legacy_environment_key",
    } <= codes
    combined = " ".join(
        f"{issue.message} {issue.hint or ''}" for issue in report.issues
    ).lower()
    assert "split or cloned" in combined or "reviewed" in combined
    assert "queue-local environments" in combined
    assert report.generated_files == ()
    assert report.writes_performed is False
    out = tmp_path / "blocked-presets"
    written = migrate_config(entry, output_dir=out, write=True)
    assert written.status == "blocked"
    assert written.writes_performed is False
    assert not out.exists()
    assert entry.read_bytes() == before
    assert "secret-a" not in json.dumps(report.to_dict(), sort_keys=True)

    # Multi-alias, multi-environment, implicit base and unresolved aliases.
    raw = Q.v1_managed_raw()
    target = raw["targets"]["rosi"]
    target["environments"]["benchmark"] = {
        "image": "docker://ubuntu:24.04",
        "gpus": ["nvidia"],
        "build-location": "login",
    }
    target["slurm"]["queues"]["gpu-v100-alt"] = copy.deepcopy(
        target["slurm"]["queues"]["gpu-v100"]
    )
    raw["clients"] = {
        "base": {
            "token": "base-secret",
            "targets": ["rosi"],
            "job_limits": {"rosi": 1},
            "allowed_queues": {"rosi": ["gpu-v100"]},
            "slurm_discovery": {"rosi": ["gpu-v100-int"]},
        },
        "multi": {
            "token": "multi-secret",
            "targets": ["rosi.development", "rosi.benchmark"],
            "job_limits": {"rosi.development": 1, "rosi.benchmark": 1},
            "allowed_queues": {
                "rosi.development": ["gpu-v100"],
                "rosi.benchmark": ["gpu-v100"],
            },
            "slurm_discovery": {
                "rosi.development": ["gpu-v100-int", "missing-partition"]
            },
            "slurm_tests": {"rosi.development": ["gpu-v100-int"]},
        },
    }
    multi_entry = _write_single(tmp_path, raw, "multi.toml")
    multi_before = multi_entry.read_bytes()
    report = plan_environment_migration(multi_entry)
    assert report.status == "blocked"
    codes = {issue.code for issue in report.issues}
    assert {
        "duplicate_physical_alias",
        "multiple_environments_per_queue",
        "implicit_base_environment",
        "unresolved_partition_alias",
    } <= codes
    assert report.generated_files == ()
    assert report.comparisons == ()
    out2 = tmp_path / "blocked-multi"
    result = migrate_config(multi_entry, output_dir=out2, write=True)
    assert result.status == "blocked"
    assert result.writes_performed is False
    assert not out2.exists()
    assert not (out2 / "gateway.v2.toml").exists()
    assert multi_entry.read_bytes() == multi_before
    payload = json.dumps(report.to_dict(), sort_keys=True)
    assert "base-secret" not in payload
    assert "multi-secret" not in payload

    # Unsupported legacy recipe keys are never silently dropped.
    raw = Q.v1_managed_raw()
    raw["targets"]["rosi"]["environments"]["development"][
        "host-home"
    ] = "/scratch/legacy-home"
    recipe_entry = _write_single(tmp_path, raw, "recipe.toml")
    report = plan_environment_migration(recipe_entry)
    assert report.status == "blocked"
    issues = [
        i
        for i in report.issues
        if i.code == "unsupported_environment_recipe_key"
    ]
    assert issues and issues[0].environment == "development"
    assert "host-home" in issues[0].message

    # Unpriced / unmapped historical charges block activation without writes.
    raw = Q.v1_managed_raw()
    fixture = Q.write_v1_split_graph(tmp_path / "hist", raw)
    mapped = plan_environment_migration(
        fixture.entry,
        historical_charges=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "development",
                "priced": True,
            }
        ],
    )
    assert mapped.status == "ok"
    unpriced = plan_environment_migration(
        fixture.entry,
        historical_charges=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "development",
                "priced": False,
            }
        ],
    )
    assert unpriced.status == "blocked"
    assert "unpriced_historical_charge" in {
        i.code for i in unpriced.issues
    }
    unmapped = plan_environment_migration(
        fixture.entry,
        state=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "priced": True,
            }
        ],
    )
    assert unmapped.status == "blocked"
    assert "unmapped_historical_charge" in {
        i.code for i in unmapped.issues
    }
    out3 = tmp_path / "hist-out"
    blocked_write = migrate_config(
        fixture.entry,
        output_dir=out3,
        write=True,
        historical_charges=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "development",
                "priced": False,
            }
        ],
    )
    assert blocked_write.status == "blocked"
    assert blocked_write.writes_performed is False
    assert not out3.exists()


# ---------------------------------------------------------------------------
# QE12
# ---------------------------------------------------------------------------


async def test_qe12_legacy_cli_mcp_preset_canonical_unsupported_gateway_explicit_failure(
    tmp_path,
):
    # Legacy target: old HTTP/CLI/MCP semantics and explicit rejection of new
    # environment selector / unknown preset field; never dropped-and-submitted.
    legacy_dir = tmp_path / "legacy"
    legacy_dir.mkdir()
    legacy_raw = H.managed_raw(legacy_dir / "storage")
    legacy_config = legacy_dir / "config.toml"
    legacy_env = await H.open_managed(
        legacy_dir,
        raw=legacy_raw,
        config_path=legacy_config,
    )
    try:
        async with H.running_client(legacy_env.gw) as client:
            base = H.server_url(client)
            preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "overrides": {"gpus-per-node": 1}},
            )
            assert preview.status == 200, await preview.text()
            preview_body = await preview.json()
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
                assert key in preview_body, key
            assert "environment" not in preview_body

            rejected_env = await client.post(
                "/v1/targets/rosi/preview",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "environment": "development"},
            )
            assert rejected_env.status == 400
            assert (await rejected_env.json())["code"] == "invalid_request"

            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                legacy_config,
                "--json",
                "target-sbatch",
                "rosi",
                "--queue",
                "short",
                "--set",
                "gpus-per-node=1",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["queue"] == "short"
            assert "environment" not in cli_body
            mcp = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "short",
                    "overrides": {"gpus-per-node": 1},
                },
            )
            assert mcp["plan_digest"] == preview_body["plan_digest"]
            assert "environment" not in mcp

            # Deprecated legacy preset notice; explicit gateway failure is not
            # silently converted into a default submission.
            preset_cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                legacy_config,
                "target-sbatch",
                "rosi",
                "--queue",
                "short",
                "--preset",
                "legacy-a",
                "--dry-run",
            )
            assert "deprecated" in preset_cli.stderr.lower()
            assert preset_cli.returncode != 0
            assert legacy_env.gw.job_store.scan() == []
    finally:
        await legacy_env.gw.stop()

    # Migrated canonical target rejects old presets before any dispatch.
    raw = Q.v1_managed_raw()
    fixture = Q.write_v1_split_graph(tmp_path / "migrated", raw)
    out = tmp_path / "migrated" / "out"
    written = migrate_config(fixture.entry, output_dir=out, write=True)
    assert written.status == "ok"
    candidate = Path(written.generated_files[0])
    migrated = await Q.open_qe_gateway(
        tmp_path / "migrated-gw",
        config_path=candidate,
        transport=Q.QETransport(),
        target="rosi",
    )
    try:
        async with Q.running_client(migrated.gw) as client:
            base = Q.server_url(client)
            cli_preset = await H.run_gatewayctl(
                base,
                "secret-a",
                candidate,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "development",
                "--preset",
                "legacy-a",
                "--dry-run",
            )
            assert cli_preset.returncode == 2
            structured = [
                line
                for line in cli_preset.stderr.splitlines()
                if line.strip().startswith("{")
            ]
            if structured:
                error_payload = json.loads(structured[-1])
                assert error_payload.get("code") == "invalid_request"
                rejection = str(error_payload.get("message", ""))
                assert "preset" in rejection.lower(), cli_preset.stderr
            else:
                rejection_lower = cli_preset.stderr.lower()
                assert "preset" in rejection_lower, cli_preset.stderr
                assert any(
                    phrase in rejection_lower
                    for phrase in (
                        "not supported",
                        "unsupported",
                        "not allowed",
                        "prohibited",
                        "rejected",
                    )
                ), cli_preset.stderr
            assert migrated.transport.submits == []
            http_preset = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("secret-a"),
                json={
                    "queue": "gpu-v100",
                    "environment": "development",
                    "preset": "legacy-a",
                },
            )
            assert http_preset.status == 400
            assert (await http_preset.json())["code"] == "invalid_request"
            http_submit = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=Q.auth("secret-a"),
                json={
                    "queue": "gpu-v100",
                    "environment": "development",
                    "preset": "legacy-a",
                    "request_id": "preset-submit",
                },
            )
            assert http_submit.status == 400
            assert migrated.transport.submits == []
            mcp_preset = await H.mcp_call_error(
                base,
                "secret-a",
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "preset": "legacy-a",
                },
            )
            assert "preset" in str(mcp_preset)
            assert migrated.transport.submits == []
            assert migrated.gw.job_store.scan() == []
    finally:
        await migrated.gw.stop()

    # Old helper / unsupported environment gateway fails closed on submit; no
    # legacy fallback, no dropped flags, zero dispatch.
    raw = Q.v2_raw()
    old_written = Q.write_v2_config(tmp_path / "old-helper", raw)
    old_env = await Q.open_qe_gateway(
        tmp_path / "old-helper",
        config_path=old_written.config_path,
        tokens_path=old_written.tokens_path,
        transport=Q.QETransport(env_support=False),
    )
    try:
        async with Q.running_client(old_env.gw) as client:
            base = Q.server_url(client)
            caps = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=Q.auth("token-alpaka"),
            )
            assert caps.status == 200
            caps_body = await caps.json()
            assert caps_body["environment_support"] is False
            unsupported = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "gpu-v100",
                    "environment": "development",
                    "request_id": "old-helper-submit",
                },
            )
            assert unsupported.status == 409, await unsupported.text()
            assert (await unsupported.json())["code"] == "unsupported"
            cli_unsupported = await H.run_gatewayctl(
                base,
                "token-alpaka",
                old_written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "development",
                "--request-id",
                "old-helper-cli",
            )
            assert cli_unsupported.returncode != 0
            assert "unsupported" in cli_unsupported.stderr.lower()
            mcp_unsupported = await H.mcp_call_error(
                base,
                "token-alpaka",
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "request_id": "old-helper-mcp",
                },
            )
            assert "unsupported" in str(mcp_unsupported).lower()
            assert old_env.transport.submits == []
            assert old_env.gw.job_store.scan() == []
    finally:
        await old_env.gw.stop()


# ---------------------------------------------------------------------------
# QE22
# ---------------------------------------------------------------------------


async def test_qe22_split_includes_credentials_legacy_quotas_dotted_wildcard_aliases_unpriced(
    tmp_path,
):
    # Migration: split includes, inline credentials, dotted grants, aliases and
    # stubs round-trip without secret disclosure or grant expansion.
    raw = Q.v1_managed_raw()
    target = raw["targets"]["rosi"]
    target["slurm"]["discovery"]["partitions"] = [
        "gpu-v100-int",
        "gpu-extra",
    ]
    target["slurm"]["tests"]["gpu-extra"] = {
        "accounts": ["project123"],
        "qos": ["normal"],
        "max-nodes": 1,
        "max-gpus-per-node": 1,
        "max-cpus-per-node": 8,
        "max-mem-per-node": "32000M",
        "max-time": "00:05:00",
    }
    client = raw["clients"]["alpaka"]
    client["token"] = "qe22-inline-secret"
    client["targets"] = ["rosi.development"]
    client["job_limits"] = {"rosi.development": 3}
    client["queue_limits"] = {"rosi.development": {"gpu-v100": 2}}
    client["slurm_discovery"] = {
        "rosi.development": ["gpu-v100-int", "gpu-extra"]
    }
    client["slurm_tests"] = {"rosi.development": ["gpu-v100-int"]}
    client["shared_create"] = {"rosi.development": True}
    client["resource_limits"] = {
        "pool": {"max-active-jobs": 1, "max-total-cpus": 64}
    }
    fixture = Q.write_v1_split_graph(tmp_path / "qe22", raw)
    before = {path: path.read_bytes() for path in fixture.files}
    report = plan_environment_migration(fixture.entry)
    assert report.status == "ok"
    assert not [i for i in report.issues if i.severity == "blocking"]
    codes = {i.code for i in report.issues}
    assert "wildcard_discovery" not in codes
    assert "path_relocation" in codes
    out = tmp_path / "qe22" / "out"
    written = migrate_config(fixture.entry, output_dir=out, write=True)
    assert written.status == "ok"
    candidate = Path(written.generated_files[0])
    text = candidate.read_text(encoding="utf-8")
    assert "qe22-inline-secret" not in text
    assert "token_hash" in text
    payload = json.dumps(written.to_dict(), sort_keys=True)
    assert "qe22-inline-secret" not in payload
    assert (
        "sha256:" + hashlib.sha256(b"qe22-inline-secret").hexdigest()
    ) not in payload
    assert {path: path.read_bytes() for path in fixture.files} == before

    loaded = load_config(candidate)
    assert loaded.config_version == 2
    snap = loaded.policy_snapshot
    assert set(loaded.targets) == {"rosi"}
    policy = snap.targets["rosi"]
    assert isinstance(policy.queues["gpu-v100"], QueueProfile)
    assert isinstance(policy.queues["gpu-extra"], StubQueue)
    assert policy.queues["gpu-extra"].partition == "gpu-extra"
    assert policy.queues["gpu-extra"].test is not None
    profile = policy.queues["gpu-v100"]
    assert set(profile.environments) == {"development"}
    assert profile.test is not None
    alpaka = loaded.clients["alpaka"]
    assert alpaka.targets == ("rosi",)
    assert alpaka.job_limits == {}
    assert alpaka.slurm_policy.allowed_queues == {}
    assert alpaka.slurm_policy.queue_limits == {}
    assert alpaka.slurm_policy.slurm_discovery == {}
    assert alpaka.slurm_policy.slurm_tests == {}
    assert alpaka.slurm_policy.shared_create == {}
    cpolicy = snap.clients["alpaka"]
    assert effective_target_max_jobs(cpolicy, "rosi") == 3
    assert effective_queue_max_jobs(cpolicy, "rosi", "gpu-v100") == 2
    assert environment_limit(cpolicy, "rosi", "development") == 3
    assert queue_environments_granted(
        cpolicy, "rosi", "gpu-v100"
    ) == frozenset({"development"})
    qaccess = queue_access(cpolicy, "rosi", "gpu-v100")
    assert qaccess is not None
    assert qaccess.test is True
    assert qaccess.associations is True
    assert qaccess.shared_use is True
    stub_access = queue_access(cpolicy, "rosi", "gpu-extra")
    assert stub_access is not None
    assert stub_access.environments == frozenset()
    assert stub_access.associations is True
    assert alpaka.slurm_policy.resource_limits["pool"] == {
        "max-active-jobs": 1,
        "max-total-cpus": 64,
    }
    reloaded = reload_policy_atomic(candidate)
    assert reloaded.config_version == 2
    assert queue_environments_granted(
        reloaded.clients["alpaka"], "rosi", "gpu-v100"
    ) == frozenset({"development"})
    # Mixed old/new ACL on the candidate is rejected atomically.
    candidate_raw = __import__("tomllib").loads(text)
    candidate_raw["clients"]["alpaka"]["allowed_queues"] = {
        "rosi": ["gpu-v100"]
    }
    with pytest.raises(ConfigError):
        parse_config(candidate_raw)
    # Untouched legacy input still loads through the v1 loader.
    legacy = load_config(fixture.entry)
    assert legacy.config_version == 1
    assert legacy.clients["alpaka"].slurm_policy.allowed_queues[
        "rosi.development"
    ] == frozenset({"gpu-v100"})

    # Wildcards, @all-visible discovery, mixed schema and unprofiled Slurm
    # block activation and never create an output directory.
    for name, mutation, expected in (
        (
            "wild-target",
            lambda r: r["clients"]["alpaka"].__setitem__("targets", ["*"]),
            "wildcard_client_targets",
        ),
        (
            "wild-discovery",
            lambda r: r["clients"]["alpaka"].__setitem__(
                "slurm_discovery",
                {"rosi.development": ["@all-visible"]},
            ),
            "wildcard_discovery",
        ),
        (
            "mixed",
            lambda r: r["targets"]["rosi"].__setitem__(
                "queues", {"q": {}}
            ),
            "mixed_schema_or_already_v2",
        ),
    ):
        bad_raw = Q.v1_managed_raw()
        mutation(bad_raw)
        entry = _write_single(tmp_path, bad_raw, f"{name}.toml")
        entry_before = entry.read_bytes()
        bad_report = plan_environment_migration(entry)
        assert bad_report.status == "blocked", name
        assert expected in {i.code for i in bad_report.issues}, name
        bad_out = tmp_path / f"blocked-{name}"
        assert migrate_config(entry, output_dir=bad_out, write=True).status == "blocked"
        assert not bad_out.exists()
        assert entry.read_bytes() == entry_before
    unprofiled = {
        "targets": {
            "legacy": {
                "transport": "direct",
                "user": "agent",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/computemcp",
                    "image": "docker://ubuntu:24.04",
                },
                "node": {"cpus": 4, "gpus": 1, "memory": "16000M"},
                "slurm": {
                    "sbatch": {"partition": "debug"},
                    "srun": {"ntasks-per-node": 1},
                },
            }
        },
        "clients": {"ci": {"token": "ci-secret", "targets": ["legacy"]}},
    }
    unprofiled_entry = _write_single(tmp_path, unprofiled, "unprofiled.toml")
    unprofiled_report = plan_environment_migration(unprofiled_entry)
    assert unprofiled_report.status == "blocked"
    assert "legacy_unprofiled_slurm" in {
        i.code for i in unprofiled_report.issues
    }
    unprofiled_out = tmp_path / "blocked-unprofiled"
    assert migrate_config(
        unprofiled_entry, output_dir=unprofiled_out, write=True
    ).status == "blocked"
    assert not unprofiled_out.exists()

    # Runtime split includes on a real Gateway: duplicate physical aliases are
    # never unioned, wildcards are rejected, no secrets leak, and unpriced
    # pre-v3 history blocks new admissions with no duplicate submission.
    split_root = tmp_path / "split-v2"
    systems = split_root / "systems"
    systems.mkdir(parents=True)
    v2_raw = Q.v2_raw()
    v2_raw["targets"]["rosi"]["queues"]["gpu-v100-alias"] = copy.deepcopy(
        v2_raw["targets"]["rosi"]["queues"]["gpu-v100"]
    )
    (systems / "rosi.toml").write_text(
        H.dump_toml({"targets": {"rosi": v2_raw["targets"]["rosi"]}}),
        encoding="utf-8",
    )
    (systems / "clients.toml").write_text(
        H.dump_toml(
            {
                "resource_pools": v2_raw["resource_pools"],
                "clients": v2_raw["clients"],
            }
        ),
        encoding="utf-8",
    )
    entry = split_root / "config.toml"
    entry.write_text(
        "config-version = 2\n"
        'include = ["systems/rosi.toml", "systems/clients.toml"]\n',
        encoding="utf-8",
    )
    entry.chmod(0o600)
    split_env = await Q.open_qe_gateway(
        split_root,
        config_path=entry,
        transport=Q.QETransport(),
        target="rosi",
    )
    try:
        async with Q.running_client(split_env.gw) as client:
            caps = await client.get(
                "/v1/targets/rosi/slurm-capabilities",
                headers=Q.auth("token-restricted"),
            )
            assert caps.status == 200
            caps_body = await caps.json()
            assert set(caps_body["queue_profiles"]) == {"gpu-v100"}
            assert "q-v100-alias" not in json.dumps(caps_body)
            assert "gpu-v100-alias" not in json.dumps(caps_body)
            hidden_alias = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-restricted"),
                json={
                    "queue": "gpu-v100-alias",
                    "environment": "development",
                },
            )
            assert hidden_alias.status == 404
            assert (await hidden_alias.json())["code"] == "not_found"
            hidden_physical = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-restricted"),
                json={
                    "queue": "gpu-v100-int",
                    "environment": "development",
                },
            )
            assert hidden_physical.status == 404
            assert (await hidden_physical.json())["code"] == "not_found"
            wildcard = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json={"queue": "gpu-*", "environment": "development"},
            )
            assert wildcard.status == 400
            assert (await wildcard.json())["code"] == "invalid_request"

            # No credentials, pins or protected paths in any agent-visible view.
            for action, path, body in (
                ("get", "/v1/targets/rosi/slurm-capabilities", None),
                ("get", "/v1/targets/rosi", None),
                (
                    "post",
                    "/v1/targets/rosi/preview",
                    {"queue": "gpu-v100", "environment": "benchmark"},
                ),
            ):
                if action == "get":
                    resp = await client.get(path, headers=Q.auth("token-alpaka"))
                else:
                    resp = await client.post(
                        path,
                        headers=Q.auth("token-alpaka"),
                        json=body,
                    )
                assert resp.status == 200, (path, await resp.text())
                text = await resp.text()
                Q.assert_no_secrets(
                    text,
                    extra=(
                        "qe22-inline-secret",
                        "secret-a",
                        "secret-b",
                    ),
                )

            # Unpriced pre-v3 active history blocks new admissions (503) and
            # keeps a single durable counter record without dispatch.
            legacy_record = Q.add_legacy_schema2_record(
                split_env.gw.job_store,
                request_id="legacy-history",
                owner="alpaka",
            )
            preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json={"queue": "gpu-v100", "environment": "development"},
            )
            assert preview.status == 200
            preview_body = await preview.json()
            assert preview_body["quota_available"] is False
            assert (
                preview_body["quota_remaining"]["pool"]["unavailable"] is True
            )
            submit = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "gpu-v100",
                    "environment": "development",
                    "request_id": "unpriced-new",
                },
            )
            assert submit.status == 503, await submit.text()
            assert (await submit.json())["code"] == "pool_state_unpriced"
            assert split_env.transport.submits == []
            assert len(split_env.gw.job_store.scan()) == 1
            assert (
                split_env.gw.job_store.load_record(
                    legacy_record.job_id
                ).schema_version
                == 2
            )
            # Replay of the old request id fails closed with no side effect.
            replay = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=Q.auth("token-alpaka"),
                json={
                    "queue": "gpu-v100",
                    "environment": "development",
                    "request_id": "legacy-history",
                },
            )
            assert replay.status == 409, await replay.text()
            assert (await replay.json())["code"] == "unsupported_history"
            assert split_env.transport.submits == []
    finally:
        await split_env.gw.stop()
