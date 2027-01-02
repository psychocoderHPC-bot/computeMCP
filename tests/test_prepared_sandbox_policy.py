# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Policy, settings and record-plumbing tests for ``prepared_sandbox``.

Covers the per-job reader flag on the pure policy layer (plan input, effective
plan, additive digests, refusal codes, reader concurrency reporting), the
managed-settings allowlist and value validation in ``bundle.py``, the manifest
capability declaration and the forward-compatible record schema field.
"""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path
from types import MappingProxyType

import pytest

import test_bundle_v2 as bundle_fixture
import test_schemas_records as records_fixture
import test_slurm_policy_v2 as policy_fixture
from compute_mcp import bundle as bundle_module
from compute_mcp import slurm_policy as policy_module
from compute_mcp.config import ContainerConfig
from compute_mcp.schemas.base import BoundaryError
from compute_mcp.schemas.records import dump_record_model, load_record_model
from compute_mcp.slurm_policy import (
    PlanInput,
    PlanInvalid,
    PolicyError,
    QueueProfile,
    resolve_queue_environment,
    writable_concurrency_for,
    writable_concurrency_for_plan,
)

_FAKEROOT_ERROR = "prepared_sandbox requires Apptainer fakeroot root mode"


def _plan_error(snapshot, **kwargs) -> PolicyError:
    with pytest.raises(PolicyError) as excinfo:
        policy_fixture._plan(snapshot, **kwargs)
    return excinfo.value


def _non_apptainer_fixture(runtime: str):
    container = ContainerConfig(
        runtime=runtime,
        storage_root="/scratch/operator/computemcp",
        image="ubuntu:24.04",
        gpus=("nvidia",),
        build_location="compute",
    )
    environment = resolve_queue_environment(
        "development",
        container=container,
        recipe=None,
        local={
            "architecture": "x86_64",
            "host_key_sha256": policy_fixture.PIN_A,
            "gpus-per-node": 1,
            "walltime": "02:00:00",
        },
    )
    base_policy = policy_fixture._complete_policy()
    base_v100 = base_policy.queues["gpu-v100"]
    assert isinstance(base_v100, QueueProfile)
    policy = dataclasses.replace(
        base_policy,
        queues=MappingProxyType(
            {
                "gpu-v100": dataclasses.replace(
                    base_v100,
                    environments=MappingProxyType({"development": environment}),
                    default_environment="development",
                )
            }
        ),
    )
    target = policy_fixture._make_target(policy, container=container)
    _config, snapshot, _target = policy_fixture._fixture(target=target)
    return snapshot


# -- policy: allowed shapes ------------------------------------------------


def test_prepared_sandbox_private_fakeroot_reader_plan() -> None:
    _config, snapshot, _target = policy_fixture._fixture()
    writer = policy_fixture._plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    assert writer.prepared_sandbox is False
    assert writer.root_mode == "fakeroot"
    assert writer.runtime == "apptainer"
    assert writable_concurrency_for_plan(snapshot, writer) == 1

    reader = policy_fixture._plan(
        snapshot,
        queue="gpu-v100",
        environment="development",
        prepared_sandbox=True,
    )
    assert reader.prepared_sandbox is True
    # root_mode stays the closed fakeroot literal; the flag is per job.
    assert reader.root_mode == "fakeroot"
    assert reader.runtime == "apptainer"
    assert reader.run_mode is None
    assert writable_concurrency_for_plan(snapshot, reader) is None
    # The flag rotates both digests only when present.
    assert reader.intent_digest != writer.intent_digest
    assert reader.plan_digest != writer.plan_digest


def test_prepared_sandbox_headless_reader_plan_allowed() -> None:
    _config, snapshot, _target = policy_fixture._fixture()
    writer = policy_fixture._plan(
        snapshot,
        queue="gpu-v100",
        environment="development",
        run_mode="headless",
        run_command=("echo", "hi"),
    )
    assert writer.prepared_sandbox is False

    reader = policy_fixture._plan(
        snapshot,
        queue="gpu-v100",
        environment="development",
        run_mode="headless",
        run_command=("echo", "hi"),
        prepared_sandbox=True,
    )
    assert reader.prepared_sandbox is True
    assert reader.run_mode == "headless"
    assert reader.root_mode == "fakeroot"
    assert writable_concurrency_for_plan(snapshot, reader) is None


def test_prepared_sandbox_absent_flag_keeps_writer_reporting() -> None:
    _config, snapshot, _target = policy_fixture._fixture()
    for run_mode_kwargs in (
        {},
        {"run_mode": "headless", "run_command": ("echo", "hi")},
    ):
        plan = policy_fixture._plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
            **run_mode_kwargs,
        )
        assert writable_concurrency_for_plan(snapshot, plan) == 1
        assert (
            writable_concurrency_for(
                snapshot,
                "rosi",
                "gpu-v100",
                "development",
            )
            == 1
        )


def test_writable_concurrency_for_accepts_prepared_sandbox_kwarg() -> None:
    _config, snapshot, _target = policy_fixture._fixture()
    assert (
        writable_concurrency_for(
            snapshot,
            "rosi",
            "gpu-v100",
            "development",
            runtime="apptainer",
            root_mode="fakeroot",
        )
        == 1
    )
    assert (
        writable_concurrency_for(
            snapshot,
            "rosi",
            "gpu-v100",
            "development",
            runtime="apptainer",
            root_mode="fakeroot",
            prepared_sandbox=True,
        )
        is None
    )


# -- policy: refusals ------------------------------------------------------


def test_prepared_sandbox_rejected_for_clean_root_mode() -> None:
    _config, snapshot, _target = policy_fixture._fixture()
    baseline = policy_fixture._plan(
        snapshot, queue="gpu-v100", environment="benchmark"
    )
    assert baseline.root_mode == "clean"
    assert writable_concurrency_for_plan(snapshot, baseline) is None
    with pytest.raises(PlanInvalid, match=_FAKEROOT_ERROR):
        policy_fixture._plan(
            snapshot,
            queue="gpu-v100",
            environment="benchmark",
            prepared_sandbox=True,
        )


@pytest.mark.parametrize(
    ("bench_root_mode", "request_root_mode"),
    [
        (None, "clean"),
        ("fakeroot", "clean"),
        ("clean", None),
        ("clean", "clean"),
    ],
)
def test_derived_clean_plan_lock_free_and_prepared_sandbox_rejected(
    tmp_path: Path, bench_root_mode, request_root_mode
) -> None:
    label = f"{bench_root_mode or 'unset'}-{request_root_mode or 'none'}"
    _path, config, _target = bundle_fixture._load(
        tmp_path / label,
        bench_derived=True,
        bench_pin=False,
        bench_root_mode=bench_root_mode,
    )
    snapshot = config.policy_snapshot
    plan_kwargs = {
        "principal": "alpaka",
        "target": "site",
        "kind": "private",
        "queue": "q1",
        "environment": "bench",
    }
    if request_root_mode is not None:
        plan_kwargs["root_mode"] = request_root_mode
    derived = policy_module.resolve_effective_plan(
        snapshot, PlanInput(**plan_kwargs), mode="preview"
    )
    assert derived.root_mode == "clean"
    assert derived.clean_source == "derived"
    assert derived.derived_source_revision is not None
    assert derived.prepared_sandbox is False
    assert writable_concurrency_for_plan(snapshot, derived) is None
    with pytest.raises(PolicyError, match=_FAKEROOT_ERROR):
        policy_module.resolve_effective_plan(
            snapshot,
            PlanInput(**plan_kwargs, prepared_sandbox=True),
            mode="preview",
        )


def test_request_clean_still_refused_for_explicit_provenance_or_pin(
    tmp_path: Path,
) -> None:
    _path, config, _target = bundle_fixture._load(
        tmp_path, bench_derived=True, bench_pin=False
    )
    snapshot = config.policy_snapshot
    # dev carries an explicit recipe image/build-location and host pin.
    with pytest.raises(PolicyError):
        policy_module.resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="alpaka",
                target="site",
                kind="private",
                queue="q1",
                environment="dev",
                root_mode="clean",
            ),
            mode="preview",
        )

@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_prepared_sandbox_rejected_for_non_apptainer_runtime(
    runtime: str,
) -> None:
    snapshot = _non_apptainer_fixture(runtime)
    baseline = policy_fixture._plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    assert baseline.runtime == runtime
    assert baseline.prepared_sandbox is False
    with pytest.raises(PlanInvalid, match=_FAKEROOT_ERROR):
        policy_fixture._plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
            prepared_sandbox=True,
        )


def test_prepared_sandbox_rejected_for_shared_jobs() -> None:
    _config, snapshot, _target = policy_fixture._fixture()
    error = _plan_error(
        snapshot,
        queue="gpu-v100",
        environment="development",
        kind="shared",
        prepared_sandbox=True,
    )
    assert error.code == "invalid_request"
    assert error.safe_message == "prepared_sandbox is only permitted for private jobs"


@pytest.mark.parametrize("value", ["1", 1, "true"])
def test_prepared_sandbox_non_boolean_rejected(value: object) -> None:
    _config, snapshot, _target = policy_fixture._fixture()
    error = _plan_error(
        snapshot,
        queue="gpu-v100",
        environment="development",
        prepared_sandbox=value,
    )
    assert error.code == "invalid_request"
    assert error.safe_message == "prepared_sandbox must be a boolean"


# -- policy: additive digests ----------------------------------------------


def test_prepared_sandbox_contributes_to_digests_only_when_true() -> None:
    reader_request = PlanInput(
        principal="alpaka",
        target="rosi",
        queue="gpu-v100",
        environment="development",
        prepared_sandbox=True,
    )
    plain_request = PlanInput(
        principal="alpaka",
        target="rosi",
        queue="gpu-v100",
        environment="development",
    )
    reader_normalized = policy_module._validate_request_schema(reader_request)
    plain_normalized = policy_module._validate_request_schema(plain_request)
    assert set(reader_normalized) == set(plain_normalized)
    assert reader_normalized["prepared_sandbox"] is True
    assert plain_normalized["prepared_sandbox"] is False

    reader_intent = policy_module._intent_digest_for(
        reader_request, reader_normalized
    )
    plain_intent = policy_module._intent_digest_for(
        plain_request, plain_normalized
    )
    assert reader_intent != plain_intent

    _config, snapshot, _target = policy_fixture._fixture()
    plan = policy_fixture._plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    digest_kwargs = dict(
        intent_digest=plan.intent_digest,
        policy_revision=plan.policy_revision,
        target=plan.target,
        kind=plan.kind,
        queue=plan.queue,
        partition=plan.partition,
        association=plan.association,
        node_shape=plan.node_shape,
        resources=plan.resources,
        allocation_mode=plan.allocation_mode,
        stages=plan.stages,
        walltime_minutes=plan.walltime_minutes,
        runtime=plan.runtime,
        bundle_revision=plan.bundle_revision,
        shared=plan.shared,
        environment=plan.environment,
        deployment_id=plan.deployment_id,
        deployment_digest=plan.deployment_digest,
        recipe_build_revision=plan.recipe_build_revision,
        container_user=plan.container_user,
        root_mode=plan.root_mode,
        clean_image=plan.clean_image,
        image_digest=plan.image_digest,
    )
    assert policy_module._plan_digest_for(**digest_kwargs) == plan.plan_digest
    assert (
        policy_module._plan_digest_for(**digest_kwargs, prepared_sandbox=False)
        == plan.plan_digest
    )
    assert (
        policy_module._plan_digest_for(**digest_kwargs, prepared_sandbox=True)
        != plan.plan_digest
    )


# -- settings allowlist and value validation -------------------------------


def test_prepared_sandbox_settings_allowlisted_and_value_checked(
    tmp_path: Path,
) -> None:
    _path, config, target = bundle_fixture._load(tmp_path)
    plan = bundle_fixture._plan(config, queue="q1")
    settings = bundle_module.environment_settings_for_plan(target, plan)
    # Deployment identity stays unchanged: the flag is per job, not an
    # environment fingerprint input.
    assert "COMPUTEMCP_PREPARED_SANDBOX" not in settings
    assert "COMPUTEMCP_PREPARED_SANDBOX" in bundle_module.FEATURE_SETTINGS_KEYS
    assert (
        "COMPUTEMCP_PREPARED_SANDBOX"
        in bundle_module.MANAGED_SETTINGS_ALLOWED_KEYS
    )
    assert bundle_module._managed_settings_dict_bundle(
        {"COMPUTEMCP_PREPARED_SANDBOX": "1"}
    ) == {"COMPUTEMCP_PREPARED_SANDBOX": "1"}

    base, _validated = bundle_fixture._validated_settings(settings)
    assert "COMPUTEMCP_PREPARED_SANDBOX" not in base
    # Absent key keeps every existing settings combination unchanged.
    assert bundle_fixture._validated_settings(dict(base))[0] == base

    for value in ("0", "1"):
        _base, (parsed, _settings_path) = bundle_fixture._validated_settings(
            {**base, "COMPUTEMCP_PREPARED_SANDBOX": value}
        )
        assert parsed["COMPUTEMCP_PREPARED_SANDBOX"] == value

    for bad in ("2", "true", ""):
        with pytest.raises(bundle_module._RequestRejected) as excinfo:
            bundle_fixture._validated_settings(
                {**base, "COMPUTEMCP_PREPARED_SANDBOX": bad}
            )
        assert excinfo.value.code == "invalid_settings"


def test_old_helper_allowlist_without_key_rejects_settings(monkeypatch) -> None:
    # Fail-closed property: a helper/bundle allowlist without the new key
    # rejects the settings file instead of silently dropping the reader flag.
    allowed_without_key = frozenset(
        key
        for key in bundle_module.MANAGED_SETTINGS_ALLOWED_KEYS
        if key != "COMPUTEMCP_PREPARED_SANDBOX"
    )
    monkeypatch.setattr(
        bundle_module, "MANAGED_SETTINGS_ALLOWED_KEYS", allowed_without_key
    )
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        bundle_module._managed_settings_dict_bundle(
            {"COMPUTEMCP_PREPARED_SANDBOX": "1"}
        )
    assert excinfo.value.code == "invalid_settings"


# -- manifest capability ---------------------------------------------------


def test_manifest_prepared_sandbox_capability_is_optional_and_strict() -> None:
    manifest_path = (
        Path(bundle_module.__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
        / "bundle-manifest.json"
    )
    raw = json.loads(manifest_path.read_text(encoding="utf-8"))

    declared = dict(raw)
    declared["prepared_sandbox_v1"] = True
    parsed = bundle_module._parse_manifest_mapping("computemcp-container", declared)
    assert parsed.prepared_sandbox_v1 is True
    assert parsed.bundle_revision == 8

    absent = dict(raw)
    absent.pop("prepared_sandbox_v1", None)
    parsed_absent = bundle_module._parse_manifest_mapping(
        "computemcp-container", absent
    )
    assert parsed_absent.prepared_sandbox_v1 is False

    invalid = dict(raw)
    invalid["prepared_sandbox_v1"] = "yes"
    with pytest.raises(bundle_module.BundleError):
        bundle_module._parse_manifest_mapping("computemcp-container", invalid)


def test_shipped_manifest_declares_prepared_sandbox_capability() -> None:
    manifest = bundle_module.load_bundle_manifest("computemcp-container")
    assert manifest.prepared_sandbox_v1 is True
    # Declaration only: the bundle revision stays 8 so plan digests do not
    # rotate for existing deployments.
    assert manifest.bundle_revision == 8


# -- record schema ---------------------------------------------------------


def test_record_schema_prepared_sandbox_round_trip() -> None:
    for factory in (
        records_fixture._valid_v3_payload,
        records_fixture._valid_v5_payload,
        records_fixture._valid_v7_payload,
    ):
        absent_payload = factory()
        absent_payload.pop("prepared_sandbox", None)
        default_model = load_record_model(absent_payload)
        assert default_model.prepared_sandbox is False
        default_dumped = dump_record_model(default_model)
        assert set(default_dumped) == records_fixture.EXPECTED_RECORD_KEYS
        assert default_dumped["prepared_sandbox"] is False

        reader_payload = factory()
        reader_payload["prepared_sandbox"] = True
        reader_model = load_record_model(reader_payload)
        assert reader_model.prepared_sandbox is True
        dumped = dump_record_model(reader_model)
        assert set(dumped) == records_fixture.EXPECTED_RECORD_KEYS
        assert dumped["prepared_sandbox"] is True
        reloaded = load_record_model(dumped)
        assert reloaded == reader_model
        assert dump_record_model(reloaded) == dumped


def test_record_schema_prepared_sandbox_must_be_boolean() -> None:
    payload = records_fixture._valid_v7_payload()
    payload["prepared_sandbox"] = "1"
    with pytest.raises(BoundaryError):
        load_record_model(payload)
