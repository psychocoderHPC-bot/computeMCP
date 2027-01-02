# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Deployed-manifest capability and parser-version gate tests."""

from __future__ import annotations

import copy
import dataclasses
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from compute_mcp import jobs
from compute_mcp import bundle as bundle_module
from compute_mcp.bundle import (
    MAX_HELPER_RESPONSE_BYTES,
    BundleError,
    LifecycleRequest,
    SlurmOpsTransport,
    TestConstraints,
    TransportClient,
    load_bundle,
    load_bundle_manifest,
    read_deployed_manifest,
)
from compute_mcp.config import parse_config
from compute_mcp.gateway import Gateway
from compute_mcp.slurm_draft import _capability_allows_test_async
from compute_mcp.slurm_policy import PolicyError

from test_gateway_multijob import managed_raw


def _shipped_bundle_dir() -> Path:
    return (
        Path(__file__).resolve().parents[1]
        / "src"
        / "compute_mcp"
        / "bundles"
        / "computemcp-slurm"
    )


def _deploy_dir(tmp_path: Path, mutate=None) -> Path:
    dest = tmp_path / "deployed-bundle"
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(_shipped_bundle_dir(), dest)
    if mutate is not None:
        manifest_path = dest / "bundle-manifest.json"
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
        mutate(raw)
        manifest_path.write_text(
            json.dumps(raw, sort_keys=True), encoding="utf-8"
        )
    return dest


def _target_config(tmp_path: Path, deploy_dir: Path):
    raw = managed_raw()
    raw["targets"]["rosi"]["bundle"] = {
        "source": "computemcp-container",
        "deploy-dir": str(deploy_dir),
    }
    return parse_config(copy.deepcopy(raw))


async def _noop_runner(*args, **kwargs):
    raise AssertionError("capability gate must fail before helper dispatch")


def _record() -> jobs.JobRecord:
    return jobs.JobRecord(
        job_id="job-" + "a" * 32,
        request_id="req-r4d-1",
        owner_client_id="A",
        target="rosi",
        kind="private",
        partition="gpu-debug",
        slurm_job_id="42",
        cluster="testcluster",
        state=jobs.PENDING,
    )


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.pop("job_name_binding_v1"),
        lambda raw: raw.__setitem__("job_name_binding_v1", False),
    ],
)
async def test_old_deployed_manifest_missing_or_false_capability_rejected(
    tmp_path, mutate
):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )

    # Local packaged manifest still advertises the new capability.
    local = transport.capabilities(target)
    assert local.available is True
    assert local.job_name_binding_v1 is True
    assert local.stdout_stderr_separated is True

    # The deployed manifest at deploy-dir is authoritative; a manifest missing
    # a required current capability is rejected as unavailable, never trusted.
    deployed = await transport.deployed_capabilities(target)
    assert deployed.job_name_binding_v1 is False
    assert deployed.available is False
    assert deployed.operations == frozenset()

    gw = Gateway(
        cfg, state_root=tmp_path / "state", slurm_transport=transport
    )
    try:
        observation = await gw._managed_observe_dispatch(_record())
        assert observation.status == "unavailable"
        assert observation.code == "unsupported_capability"
        with pytest.raises(jobs.JobError, match="unsupported_capability"):
            await gw._managed_cancel_dispatch(_record())
        # Submit capability gates reject the stale deployed manifest before
        # any dispatch with the documented `unsupported` code.
        with pytest.raises(PolicyError) as excinfo:
            await gw._require_environment_support(
                "rosi", SimpleNamespace(environment="development")
            )
        assert excinfo.value.code == "unsupported"
    finally:
        await gw.stop()


async def test_deployed_manifest_remote_read_and_valid_new_helper_accepted(
    tmp_path, monkeypatch
):
    deploy_dir = _deploy_dir(tmp_path)
    manifest_bytes = (deploy_dir / "bundle-manifest.json").read_bytes()
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]

    async def local_runner(*args, **kwargs):
        raise AssertionError("capability checks must not run helper argv")

    local = SlurmOpsTransport(
        target, helper_runner=local_runner, deploy_dir=str(deploy_dir)
    )
    deployed = await local.deployed_capabilities(target)
    assert deployed.available is True
    assert deployed.job_name_binding_v1 is True
    assert deployed.stdout_stderr_separated is True
    assert deployed.test_only_estimate is True
    assert deployed.build_manifest_v2 is True
    assert deployed.derived_clean_v1 is True
    assert deployed.to_dict()["derived_clean_v1"] is True
    assert deployed.parser_versions["sbatch"] == "sbatch-delimited-v1"
    assert deployed.parser_versions["squeue_binding"] == "squeue-binding-v4"

    allowed, expected_parser = await _capability_allows_test_async(
        local, target
    )
    assert allowed is True
    assert expected_parser == "sbatch-delimited-v1"

    gw = Gateway(
        cfg, state_root=tmp_path / "state", slurm_transport=local
    )
    try:
        assert await gw._managed_binding_capability(target) is True
        await gw._require_build_manifest_support(
            "rosi", SimpleNamespace(environment="development")
        )
    finally:
        await gw.stop()

    # Remote manifest read over the route connection returns old capabilities.
    old_manifest = copy.deepcopy(json.loads(manifest_bytes))
    old_manifest.pop("job_name_binding_v1")
    old_bytes = json.dumps(old_manifest, sort_keys=True).encode("utf-8")

    class _RemoteConn:
        def __init__(self, payload: bytes):
            self.payload = payload
            self.commands: list[str] = []

        async def run(self, command, **kwargs):
            self.commands.append(command)
            return SimpleNamespace(
                exit_status=0, stdout=self.payload, stderr=b""
            )

    conn = _RemoteConn(old_bytes)
    remote = SlurmOpsTransport(
        target, connection=conn, deploy_dir="/remote/bundle"
    )
    remote_local = remote.capabilities(target)
    assert remote_local.job_name_binding_v1 is True
    remote_deployed = await remote.deployed_capabilities(target)
    assert remote_deployed.job_name_binding_v1 is False
    assert conn.commands == [
        f"head -c {MAX_HELPER_RESPONSE_BYTES + 1} -- "
        "/remote/bundle/bundle-manifest.json"
    ]

    # Missing/corrupt deployed manifest fails closed for required gates.
    class _MissingConn:
        async def run(self, command, **kwargs):
            return SimpleNamespace(
                exit_status=1, stdout=b"", stderr=b"No such file"
            )

    missing = SlurmOpsTransport(
        target, connection=_MissingConn(), deploy_dir="/remote/bundle"
    )
    missing_caps = await missing.deployed_capabilities(target)
    assert missing_caps.available is False
    assert missing_caps.reason == "unsupported_capability"
    assert missing_caps.operations == frozenset()


class _ReusableConn:
    """Connection double with an explicitly controllable cache identity."""

    def __init__(self, payload: bytes | None = None, *, missing: bool = False):
        self.payload = payload
        self.missing = missing
        self.commands: list[str] = []

    async def run(self, command, **kwargs):
        self.commands.append(command)
        if self.missing:
            return SimpleNamespace(
                exit_status=1, stdout=b"", stderr=b"No such file"
            )
        return SimpleNamespace(
            exit_status=0, stdout=self.payload, stderr=b""
        )


@pytest.mark.parametrize("first_kind", ["old_manifest", "missing"])
async def test_deployed_manifest_cache_does_not_alias_reused_connection_id(
    tmp_path, monkeypatch, first_kind
):
    import builtins
    import gc

    from compute_mcp import bundle as bundle_module

    deploy_dir = _deploy_dir(tmp_path)
    manifest_bytes = (deploy_dir / "bundle-manifest.json").read_bytes()
    old_manifest = json.loads(manifest_bytes)
    old_manifest.pop("job_name_binding_v1")
    old_bytes = json.dumps(old_manifest, sort_keys=True).encode("utf-8")
    target = _target_config(tmp_path, deploy_dir).targets["rosi"]

    real_id = builtins.id

    def colliding_id(obj):
        if isinstance(obj, _ReusableConn):
            return 424242
        return real_id(obj)

    monkeypatch.setattr(bundle_module, "id", colliding_id, raising=False)
    box: dict[str, object] = {}
    transport = SlurmOpsTransport(
        target,
        connection_provider=lambda _target: box.get("conn"),
        deploy_dir="/remote/bundle",
    )
    first = _ReusableConn(
        old_bytes if first_kind == "old_manifest" else None,
        missing=first_kind == "missing",
    )
    box["conn"] = first
    first_caps = await transport.deployed_capabilities(target)
    if first_kind == "old_manifest":
        assert first_caps.available is False
        assert first_caps.job_name_binding_v1 is False
        assert first_caps.operations == frozenset()
    else:
        assert first_caps.available is False
        assert first_caps.reason == "unsupported_capability"
    assert len(first.commands) == 1

    # Drop the old connection so its address may be recycled; the second
    # connection gets the same forced id and must not see the cached result.
    del first
    box["conn"] = None
    gc.collect()
    second = _ReusableConn(manifest_bytes)
    box["conn"] = second
    second_caps = await transport.deployed_capabilities(target)
    assert second_caps.available is True
    assert second_caps.job_name_binding_v1 is True
    assert len(second.commands) == 1

    # A repeat read on the same live connection still uses the cache.
    repeat = await transport.deployed_capabilities(target)
    assert repeat.available is True
    assert repeat.job_name_binding_v1 is True
    assert len(second.commands) == 1


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.pop("build_manifest_v2"),
        lambda raw: raw.__setitem__("build_manifest_v2", False),
    ],
)
async def test_old_deployed_manifest_blocks_new_build_and_test_only(
    tmp_path, mutate
):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    gw = Gateway(
        cfg, state_root=tmp_path / "state", slurm_transport=transport
    )
    try:
        with pytest.raises(PolicyError) as excinfo:
            await gw._require_build_manifest_support(
                "rosi", SimpleNamespace(environment="development")
            )
        assert excinfo.value.code == "unsupported_capability"
    finally:
        await gw.stop()

    deploy_test = _deploy_dir(
        tmp_path / "test-only", lambda raw: raw.__setitem__("test_only_estimate", False)
    )
    cfg2 = _target_config(tmp_path / "cfg2", deploy_test)
    transport2 = SlurmOpsTransport(
        cfg2.targets["rosi"],
        helper_runner=_noop_runner,
        deploy_dir=str(deploy_test),
    )
    allowed, expected = await _capability_allows_test_async(
        transport2, cfg2.targets["rosi"]
    )
    assert allowed is False
    assert expected is None


async def test_deployed_manifest_remote_read_bounds_oversized_payload(
    tmp_path,
):
    deploy_dir = _deploy_dir(tmp_path)
    valid = (deploy_dir / "bundle-manifest.json").read_bytes()
    assert len(valid) < MAX_HELPER_RESPONSE_BYTES
    oversized = valid + b" " * (
        MAX_HELPER_RESPONSE_BYTES + 1 - len(valid)
    )
    assert len(oversized) == MAX_HELPER_RESPONSE_BYTES + 1
    limit = MAX_HELPER_RESPONSE_BYTES + 1
    expected_command = (
        f"head -c {limit} -- /remote/bundle/bundle-manifest.json"
    )

    class _BoundedConn:
        def __init__(self, payload: bytes):
            self.payload = payload
            self.commands: list[str] = []
            self.returned = 0

        async def run(self, command, **kwargs):
            self.commands.append(command)
            assert not command.startswith("cat "), command
            assert command == expected_command, command
            data = self.payload[:limit]
            self.returned = len(data)
            return SimpleNamespace(
                exit_status=0, stdout=data, stderr=b""
            )

    conn = _BoundedConn(oversized)
    with pytest.raises(BundleError, match="oversized"):
        await read_deployed_manifest(conn, "/remote/bundle")
    assert conn.returned == limit

    target = _target_config(tmp_path, deploy_dir).targets["rosi"]
    transport = SlurmOpsTransport(
        target, connection=conn, deploy_dir="/remote/bundle"
    )
    caps = await transport.deployed_capabilities(target)
    assert caps.available is False
    assert caps.reason == "unsupported_capability"
    assert caps.operations == frozenset()
    assert conn.commands == [expected_command, expected_command]


async def test_deployed_manifest_parser_version_mismatch_fails_closed(tmp_path):
    deploy_dir = _deploy_dir(
        tmp_path,
        lambda raw: raw.__setitem__(
            "parser_version", "computemcp-slurm-ops-parser-v1"
        ),
    )
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    caps = await transport.deployed_capabilities(target)
    assert caps.available is False
    assert caps.reason == "unsupported_capability"
    assert caps.operations == frozenset()
    allowed, expected = await _capability_allows_test_async(transport, target)
    assert allowed is False
    assert expected is None


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.__setitem__(
            "renderer_revision", "computemcp-slurm-renderer-v0"
        ),
        lambda raw: raw["inspect_kinds"].remove("accounting"),
        lambda raw: raw["inspect_kinds"].remove("nodes"),
    ],
    ids=["stale-renderer", "inspect-kinds", "inspect-kinds-nodes"],
)
async def test_deployed_manifest_renderer_or_inspect_contract_mismatch(
    tmp_path, mutate
):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    caps = await transport.deployed_capabilities(target)
    assert caps.available is False
    assert caps.reason == "unsupported_capability"
    assert caps.operations == frozenset()
    allowed, expected = await _capability_allows_test_async(transport, target)
    assert allowed is False
    assert expected is None


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.pop("stdout_stderr_separated"),
        lambda raw: raw.__setitem__("stdout_stderr_separated", False),
    ],
)
async def test_old_deployed_manifest_blocks_stdout_stderr_gate(tmp_path, mutate):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    deployed = await transport.deployed_capabilities(target)
    assert deployed.stdout_stderr_separated is False
    gw = Gateway(
        cfg, state_root=tmp_path / "state", slurm_transport=transport
    )
    try:
        with pytest.raises(PolicyError) as excinfo:
            await gw._require_stdout_stderr_capability("rosi")
        assert excinfo.value.code == "unsupported_capability"
    finally:
        await gw.stop()


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw["parser_versions"].__setitem__(
            "squeue_binding", "squeue-binding-v1"
        ),
        lambda raw: raw["parser_versions"].pop("nodes"),
        lambda raw: raw["parser_versions"].__setitem__(
            "nodes", "nodes-delimited-v0"
        ),
        lambda raw: raw["parser_versions"].pop("sacct"),
        lambda raw: raw["parser_versions"].__setitem__(
            "sacct", "sacct-delimited-v3"
        ),
    ],
    ids=[
        "squeue-binding",
        "missing-nodes",
        "stale-nodes",
        "missing-sacct",
        "stale-sacct",
    ],
)
async def test_deployed_manifest_parser_versions_mismatch_fails_closed(
    tmp_path, mutate
):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    caps = await transport.deployed_capabilities(target)
    assert caps.available is False
    assert caps.reason == "unsupported_capability"
    assert caps.operations == frozenset()


async def test_accounting_manifest_contract_mismatch_fails_closed_both_directions(
    tmp_path,
):
    manifest = load_bundle_manifest("computemcp-container")
    old_manifest = dataclasses.replace(
        manifest,
        parser_version="computemcp-slurm-ops-parser-v6",
        parser_versions={
            **dict(manifest.parser_versions),
            "sacct": "sacct-delimited-v3",
        },
    )

    # Old deployed manifest (old helper) against the new gateway contract.
    old_deploy = _deploy_dir(
        tmp_path / "old-deploy",
        lambda raw: (
            raw.__setitem__("parser_version", old_manifest.parser_version),
            raw["parser_versions"].__setitem__(
                "sacct", old_manifest.parser_versions["sacct"]
            ),
        ),
    )
    old_cfg = _target_config(tmp_path / "old-cfg", old_deploy)
    old_target = old_cfg.targets["rosi"]
    old_transport = SlurmOpsTransport(
        old_target, helper_runner=_noop_runner, deploy_dir=str(old_deploy)
    )
    old_caps = await old_transport.deployed_capabilities(old_target)
    assert old_caps.available is False
    assert old_caps.reason == "unsupported_capability"
    assert old_caps.operations == frozenset()

    # New deployed manifest (new helper) against an old gateway local contract.
    new_deploy = _deploy_dir(tmp_path / "new-deploy")
    new_cfg = _target_config(tmp_path / "new-cfg", new_deploy)
    new_target = new_cfg.targets["rosi"]
    old_local_transport = SlurmOpsTransport(
        new_target,
        helper_runner=_noop_runner,
        deploy_dir=str(new_deploy),
        manifest=old_manifest,
    )
    new_caps = await old_local_transport.deployed_capabilities(new_target)
    assert new_caps.available is False
    assert new_caps.reason == "unsupported_capability"
    assert new_caps.operations == frozenset()


async def test_old_manifest_without_nodes_rejects_nodes_kind_before_dispatch(
    tmp_path,
):
    manifest = load_bundle_manifest("computemcp-container")
    old_manifest = dataclasses.replace(
        manifest,
        inspect_kinds=tuple(
            kind for kind in manifest.inspect_kinds if kind != "nodes"
        ),
        parser_versions={
            key: value
            for key, value in manifest.parser_versions.items()
            if key != "nodes"
        },
    )
    target = _target_config(tmp_path, tmp_path).targets["rosi"]
    calls: list[object] = []

    async def fake_runner(*args, **kwargs):
        calls.append(args)
        raise AssertionError("old manifest must reject nodes before dispatch")

    client = TransportClient(
        target,
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
        manifest=old_manifest,
    )
    denied = await client.inspect(
        target,
        bundle_module.InspectRequest(
            request_id="old-gateway-nodes",
            kind="nodes",
            filters=bundle_module.InspectFilters(
                partition="gpu-long", queue="short"
            ),
        ),
    )
    assert denied.status == "unsupported"
    assert denied.code == "unsupported_kind"
    assert calls == []


def test_test_only_result_parser_version_mismatch_is_unsupported():
    from compute_mcp.slurm_draft import _map_remote_result

    good = SimpleNamespace(
        status="ok",
        code="test_passed",
        records=(),
        parser_version="sbatch-delimited-v1",
    )
    bad = SimpleNamespace(
        status="ok",
        code="test_passed",
        records=(),
        parser_version="sbatch-delimited-v0",
    )
    digest = "sha256:" + "0" * 64
    assert _map_remote_result(
        good,
        plan_digest=digest,
        now=0.0,
        expected_parser_version="sbatch-delimited-v1",
    ).status == "passed"
    rejected = _map_remote_result(
        bad,
        plan_digest=digest,
        now=0.0,
        expected_parser_version="sbatch-delimited-v1",
    )
    assert rejected.status == "unsupported"
    assert rejected.diagnostics[0]["code"] == "unsupported_capability"


class _RefusingSessionConn:
    """Connection double whose session channel open is always refused."""

    def __init__(self):
        self.commands: list[str] = []

    async def run(self, command, **kwargs):
        self.commands.append(command)
        raise RuntimeError("session channel refused (MaxSessions=1)")


async def test_deployed_manifest_provider_avoids_refused_session_channel(
    tmp_path,
):
    deploy_dir = _deploy_dir(tmp_path)
    manifest_bytes = (deploy_dir / "bundle-manifest.json").read_bytes()
    target = _target_config(tmp_path, deploy_dir).targets["rosi"]
    conn = _RefusingSessionConn()
    transport = SlurmOpsTransport(
        target,
        connection=conn,
        deploy_dir="/remote/bundle",
        deployed_manifest_provider=lambda _target: manifest_bytes,
    )
    caps = await transport.deployed_capabilities(target)
    assert caps.available is True
    assert caps.job_name_binding_v1 is True
    assert conn.commands == []


async def test_deployed_manifest_accepts_awaitable_callable_and_reader(
    tmp_path,
):
    deploy_dir = _deploy_dir(tmp_path)
    manifest_bytes = (deploy_dir / "bundle-manifest.json").read_bytes()
    target = _target_config(tmp_path, deploy_dir).targets["rosi"]

    async def manifest_callable(_target):
        return manifest_bytes

    conn = _RefusingSessionConn()
    callable_transport = SlurmOpsTransport(
        target,
        connection=conn,
        deploy_dir="/remote/bundle",
        deployed_manifest=manifest_callable,
    )
    callable_caps = await callable_transport.deployed_capabilities(target)
    assert callable_caps.available is True
    assert callable_caps.job_name_binding_v1 is True
    assert conn.commands == []

    async def manifest_reader(_target, _deploy_dir):
        return manifest_bytes

    reader_conn = _RefusingSessionConn()
    reader_transport = SlurmOpsTransport(
        target,
        connection=reader_conn,
        deploy_dir="/remote/bundle",
        deployed_manifest_reader=manifest_reader,
    )
    reader_caps = await reader_transport.deployed_capabilities(target)
    assert reader_caps.available is True
    assert reader_caps.job_name_binding_v1 is True
    assert reader_conn.commands == []


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.pop("job_artifacts_v1"),
        lambda raw: raw.__setitem__("job_artifacts_v1", False),
    ],
)
async def test_old_deployed_manifest_blocks_job_artifacts_gate(
    tmp_path, mutate
):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    deployed = await transport.deployed_capabilities(target)
    assert deployed.job_artifacts_v1 is False
    gw = Gateway(
        cfg, state_root=tmp_path / "state", slurm_transport=transport
    )
    try:
        with pytest.raises(PolicyError) as excinfo:
            await gw._require_job_retrieval_capability(
                target, requires_data_mount=False, mode="artifact"
            )
        assert excinfo.value.code == "unsupported_capability"
    finally:
        await gw.stop()


async def test_direct_lifecycle_sends_artifact_fields_and_surfaces_unknown_field(
    tmp_path,
):
    deploy_dir = _deploy_dir(tmp_path)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    captured: list[bytes] = []

    async def old_helper_runner(
        connection,
        helper_argv,
        *,
        stdin,
        timeout,
        env,
        max_output_bytes,
    ):
        captured.append(bytes(stdin))
        return SimpleNamespace(
            exit_status=0,
            stdout=json.dumps(
                {
                    "status": "rejected",
                    "code": "unknown_field",
                    "records": [],
                    "observed_at": None,
                    "parser_version": "transport",
                    "remote_cost": 0,
                }
            ).encode("utf-8"),
            stderr=b"",
        )

    client = TransportClient(
        target,
        helper_runner=old_helper_runner,
        deploy_dir=str(deploy_dir),
    )
    result = await client.lifecycle(
        target,
        LifecycleRequest(
            request_id="artifact-direct-1",
            op="OBSERVE",
            plan_digest="sha256:" + "a" * 64,
            managed_job_id="job-" + "a" * 32,
            scheduler_id="42",
            settings_path=(
                "/scratch/operator/computemcp/rosi/state/jobs/"
                "job-" + "a" * 32 + "/srun-rosi.settings"
            ),
            artifact_op="list",
            artifact_mount="workspace",
            artifact_path="",
            artifact_recursive=False,
            artifact_entry_limit=50,
        ),
    )
    assert result.status == "rejected"
    assert result.code == "unknown_field"
    payload = json.loads(captured[-1].decode("utf-8"))
    assert payload["artifact_op"] == "list"
    assert payload["artifact_mount"] == "workspace"
    assert payload["artifact_path"] == ""
    assert payload["artifact_recursive"] is False
    assert payload["artifact_entry_limit"] == 50
    assert "job_artifacts_v1" not in payload


async def test_capability_helpers_fail_closed_after_target_removed_reload(tmp_path):
    import dataclasses

    deploy_dir = _deploy_dir(tmp_path)
    cfg = _target_config(tmp_path, deploy_dir)
    transport = SlurmOpsTransport(
        cfg.targets["rosi"],
        helper_runner=_noop_runner,
        deploy_dir=str(deploy_dir),
    )
    gw = Gateway(
        cfg, state_root=tmp_path / "state", slurm_transport=transport
    )
    try:
        await gw.apply_config(dataclasses.replace(cfg, targets={}))
        plan = SimpleNamespace(environment="development")
        for call in (
            gw._require_environment_support("rosi", plan),
            gw._require_build_manifest_support("rosi", plan),
            gw._require_stdout_stderr_capability("rosi"),
        ):
            with pytest.raises(PolicyError) as excinfo:
                await call
            assert excinfo.value.code in {
                "stale_policy",
                "unsupported",
                "unsupported_capability",
            }
    finally:
        await gw.stop()


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.pop("placement_overrides_v1"),
        lambda raw: raw.__setitem__("placement_overrides_v1", False),
    ],
)
async def test_deployed_manifest_missing_or_false_placement_capability_fails_closed(
    tmp_path, mutate
):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    deployed = await transport.deployed_capabilities(target)
    assert deployed.placement_overrides_v1 is False
    gw = Gateway(cfg, state_root=tmp_path / "state", slurm_transport=transport)
    plan = SimpleNamespace(placement_overrides={"constraint": "gpu"})
    with pytest.raises(PolicyError) as excinfo:
        await gw._require_placement_capability("rosi", plan)
    assert excinfo.value.code == "unsupported_capability"
    # Plans without placement overrides do not require the new capability.
    await gw._require_placement_capability(
        "rosi", SimpleNamespace(placement_overrides={})
    )


async def test_deployed_manifest_old_renderer_v2_fails_deployed_capabilities(
    tmp_path,
):
    deploy_dir = _deploy_dir(
        tmp_path,
        lambda raw: raw.__setitem__(
            "renderer_revision", "computemcp-slurm-renderer-v2"
        ),
    )
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    deployed = await transport.deployed_capabilities(target)
    assert deployed.available is False
    assert deployed.reason == "unsupported_capability"
    assert deployed.operations == frozenset()
    gw = Gateway(cfg, state_root=tmp_path / "state", slurm_transport=transport)
    with pytest.raises(PolicyError) as excinfo:
        await gw._require_placement_capability(
            "rosi", SimpleNamespace(placement_overrides={"constraint": "gpu"})
        )
    assert excinfo.value.code == "unsupported_capability"


def test_lifecycle_payload_rejects_placement_without_helper_capability():
    manifest = load_bundle_manifest("computemcp-container")
    old_manifest = dataclasses.replace(manifest, placement_overrides_v1=False)
    job_id = "job-" + "a" * 32
    argv = [
        "--account=acct",
        "--partition=p1",
        "--qos=normal",
        "--time=00:10:00",
        "--nodes=1",
        "--gres=gpu:1",
        "--cpus-per-task=1",
        "--mem=1024M",
        "--constraint=gpu",
        "--job-name=computemcp-" + "a" * 20,
        "--parsable",
    ]
    constraints = TestConstraints(
        account="acct",
        partition="p1",
        qos="normal",
        time_minutes=10,
        nodes=1,
        gpus_per_node=1,
        cpus_per_node=1,
        mem_mib_per_node=1024,
        use_site_account=False,
        use_site_qos=False,
        constraint="gpu",
    )
    request = LifecycleRequest(
        request_id="submit-1",
        op="SUBMIT",
        plan_digest="sha256:" + "b" * 64,
        managed_job_id=job_id,
        rounded_walltime_minutes=10,
        sbatch_argv=tuple(argv),
        sbatch_script=b"#!/bin/sh\n",
        renderer_revision=manifest.renderer_revision,
        constraints=constraints,
        partition="p1",
    )
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        bundle_module._build_lifecycle_payload(request, old_manifest)
    assert excinfo.value.code == "unsupported_capability"

@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.pop("test_only_placement_verify_v1"),
        lambda raw: raw.__setitem__("test_only_placement_verify_v1", False),
        lambda raw: raw.pop("placement_overrides_v1"),
        lambda raw: raw.__setitem__("placement_overrides_v1", False),
    ],
    ids=[
        "missing-test-only-verify",
        "false-test-only-verify",
        "missing-placement",
        "false-placement",
    ],
)
async def test_test_only_placement_markers_fail_closed(tmp_path, mutate):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    deployed = await transport.deployed_capabilities(target)
    assert not (
        deployed.placement_overrides_v1
        and deployed.test_only_placement_verify_v1
    )
    allowed, expected = await _capability_allows_test_async(
        transport, target
    )
    assert allowed is False
    assert expected is None


@pytest.mark.parametrize(
    "caps_mutation",
    [
        {"placement_overrides_v1": False},
        {"test_only_placement_verify_v1": False},
        {"renderer_revision": "computemcp-slurm-renderer-v2"},
        {"parser_versions": {"sbatch": "sbatch-delimited-v0"}},
        {"parser_versions": {}},
        {"parser_versions": None},
        {"stdout_stderr_separated": False},
        {"test_only_estimate": False},
    ],
    ids=[
        "placement",
        "test-only-verify",
        "renderer",
        "parser-identity",
        "parser-missing",
        "parser-none",
        "stdout-stderr",
        "estimate",
    ],
)
async def test_capability_allows_test_fail_closed_matrix(caps_mutation):
    caps = {
        "available": True,
        "operations": ["TEST_ONLY"],
        "stdout_stderr_separated": True,
        "test_only_estimate": True,
        "placement_overrides_v1": True,
        "test_only_placement_verify_v1": True,
        "renderer_revision": "computemcp-slurm-renderer-v3",
        "parser_versions": {"sbatch": "sbatch-delimited-v1"},
    }
    caps.update(caps_mutation)
    transport = SimpleNamespace(capabilities=lambda target: caps)
    allowed, expected = await _capability_allows_test_async(
        transport, "rosi"
    )
    assert allowed is False
    assert expected is None


async def test_capability_allows_test_fails_closed_without_capability_provider():
    transport = SimpleNamespace(
        test_only=lambda target, request: None
    )
    allowed, expected = await _capability_allows_test_async(
        transport, "rosi"
    )
    assert allowed is False
    assert expected is None


async def test_manifest_equality_gate_rejects_old_helper_and_old_gateway(
    tmp_path, monkeypatch
):
    deploy_dir = _deploy_dir(tmp_path)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    manifest = load_bundle_manifest("computemcp-container")
    # Old helper (parser v7 manifest deployed) with new gateway local v8.
    old_deployed = dataclasses.replace(
        manifest, parser_version="computemcp-slurm-ops-parser-v7"
    )
    async def deployed_old(target_arg, deploy_dir_arg):
        return old_deployed, True
    monkeypatch.setattr(
        transport, "_resolve_deployed_manifest", deployed_old
    )
    caps = await transport.deployed_capabilities(target)
    assert caps.available is False
    assert caps.reason == "unsupported_capability"
    assert caps.operations == frozenset()
    allowed, expected = await _capability_allows_test_async(
        transport, target
    )
    assert allowed is False
    assert expected is None

    # New helper (parser v8 manifest deployed) with old gateway local v7.
    monkeypatch.setattr(
        transport,
        "_resolve_deployed_manifest",
        lambda target_arg, deploy_dir_arg: _async_value_copy(manifest),
    )
    old_local = dataclasses.replace(
        manifest, parser_version="computemcp-slurm-ops-parser-v7"
    )
    monkeypatch.setattr(
        transport, "_get_manifest", lambda target_arg: old_local
    )
    caps_old_gateway = await transport.deployed_capabilities(target)
    assert caps_old_gateway.available is False
    assert caps_old_gateway.reason == "unsupported_capability"
    assert caps_old_gateway.operations == frozenset()


async def _async_value_copy(manifest):
    return manifest, True


@pytest.mark.parametrize(
    "mutate",
    [
        lambda raw: raw.pop("derived_clean_v1"),
        lambda raw: raw.__setitem__("derived_clean_v1", False),
    ],
)
async def test_deployed_manifest_missing_derived_clean_capability_rejected(
    tmp_path, mutate
):
    deploy_dir = _deploy_dir(tmp_path, mutate)
    cfg = _target_config(tmp_path, deploy_dir)
    target = cfg.targets["rosi"]
    transport = SlurmOpsTransport(
        target, helper_runner=_noop_runner, deploy_dir=str(deploy_dir)
    )
    deployed = await transport.deployed_capabilities(target)
    assert deployed.available is True
    assert deployed.derived_clean_v1 is False
    assert deployed.to_dict()["derived_clean_v1"] is False
    gw = Gateway(
        cfg, state_root=tmp_path / "state", slurm_transport=transport
    )
    try:
        with pytest.raises(PolicyError) as excinfo:
            await gw._require_derived_clean_capability(
                "rosi", SimpleNamespace(clean_source="derived")
            )
        assert excinfo.value.code == "unsupported_capability"
        # Operator clean and fakeroot plans do not require the capability.
        await gw._require_derived_clean_capability(
            "rosi", SimpleNamespace(clean_source="operator")
        )
        await gw._require_derived_clean_capability(
            "rosi", SimpleNamespace(clean_source=None)
        )
    finally:
        await gw.stop()
