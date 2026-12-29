# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Bundle protocol/helper coverage for structured data-directory mounts."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import os
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from compute_mcp import bundle as bundle_module
from compute_mcp.bundle import (
    DATA_MOUNTS_CAPABILITY,
    DATA_SOURCE_CREATE_CAPABILITY,
    TYPED_HELPER_OPERATIONS,
    BundleError,
    CapabilitySet,
    DataActivateRequest,
    DataCreateSourceRequest,
    DataProbeRequest,
    LifecycleRequest,
    SlurmOpsTransport,
    TestConstraints,
    _build_data_activate_payload,
    _build_data_create_source_payload,
    _build_data_probe_payload,
    _build_lifecycle_payload,
    _validate_data_mounts_bundle,
    load_bundle_manifest,
)

BUNDLE_DIR = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
)
HELPER_PATH = BUNDLE_DIR / "computemcp-slurm-ops.py"
MUX_HELPER_PATH = BUNDLE_DIR / "computemcp-mux.py"

DATA_ID_A = "data_" + "a" * 16
DATA_ID_B = "data_" + "b" * 16
GRANT_ID_A = "dgrant_" + "a" * 16
GRANT_ID_B = "dgrant_" + "b" * 16
PLAN_DIGEST = "sha256:" + "c" * 64
JOB_ID = "job-data-1"
HELPER_CACHE: dict[str, object] = {}


def _helper():
    if "module" not in HELPER_CACHE:
        spec = importlib.util.spec_from_file_location(
            "computemcp_slurm_ops_data_test", str(HELPER_PATH)
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        HELPER_CACHE["module"] = module
    return HELPER_CACHE["module"]


def _run_helper(payload: dict[str, object]) -> dict[str, object]:
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return _helper().run_request(raw)


def _mount(
    handle: str = DATA_ID_A,
    grant_id: str = GRANT_ID_A,
    *,
    native_path: str = "/project/input",
    mount_path: str = "/project/input",
    access: str = "ro",
    resource_revision: int = 1,
    grant_revision: int = 1,
) -> dict[str, object]:
    return {
        "handle": handle,
        "grant_id": grant_id,
        "native_path": native_path,
        "mount_path": mount_path,
        "access": access,
        "resource_revision": resource_revision,
        "grant_revision": grant_revision,
    }


def _canonical_plan_digest(mounts, *, shared=False, audience=()):
    entries = []
    for mount in mounts:
        item = dict(mount)
        for key in ("native_path", "mount_path"):
            value = item.get(key)
            if isinstance(value, str) and value != "/" and value.endswith("/"):
                item[key] = value[:-1]
        if shared:
            entry = {
                key: item[key]
                for key in (
                    "handle",
                    "native_path",
                    "mount_path",
                    "access",
                    "resource_revision",
                )
            }
        else:
            entry = {
                key: item[key]
                for key in (
                    "handle",
                    "grant_id",
                    "native_path",
                    "mount_path",
                    "access",
                    "resource_revision",
                    "grant_revision",
                )
            }
        entries.append(entry)
    handles = sorted(item["handle"] for item in mounts)
    payload = {
        "handles": handles,
        "mounts": entries,
        "shared": bool(shared),
        "audience": list(audience),
    }
    return "sha256:" + hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


def _data_mounts(
    mounts=None,
    *,
    shared: bool = False,
    digest: str | None = None,
    handles=None,
    audience=None,
):
    if mounts is None:
        mounts = [_mount()]
    mount_list = list(mounts)
    if digest is None:
        digest = _canonical_plan_digest(
            mount_list, shared=shared, audience=audience or ()
        )
    value = {"plan_digest": digest, "shared": shared, "mounts": mount_list}
    if handles is not None:
        value["handles"] = list(handles)
    if audience is not None:
        value["audience"] = list(audience)
    return value


def _state_tree(tmp_path):
    storage_root = tmp_path / "storage"
    state_root = storage_root
    state_parent = storage_root / "state"
    jobs_dir = state_parent / "jobs"
    state_dir = jobs_dir / JOB_ID
    for directory in (storage_root, state_parent, jobs_dir, state_dir):
        directory.mkdir(parents=True, exist_ok=True)
        os.chmod(directory, 0o700)
    settings_path = state_dir / "srun-site.settings"
    return state_dir, settings_path


def _activation_payload(settings_path, **overrides):
    payload = {
        "protocol_version": 1,
        "request_id": "act-1",
        "op": "DATA_ACTIVATE",
        "job_id": JOB_ID,
        "deployment_generation": 2,
        "nonce": "0123456789abcdef0123456789abcdef",
        "plan_digest": PLAN_DIGEST,
        "allowed": True,
        "reason_code": None,
        "issued_at": 100.0,
        "expires_at": 160.0,
        "settings_path": str(settings_path),
    }
    payload.update(overrides)
    return payload


def _activation_request(settings_path, **overrides):
    payload = {
        "job_id": JOB_ID,
        "deployment_generation": 2,
        "nonce": "0123456789abcdef0123456789abcdef",
        "plan_digest": PLAN_DIGEST,
        "target": "jupiter",
        "shared": False,
        "handles": [DATA_ID_A],
        "requested_at": 123.5,
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------
# Manifest, capability advertisement and strict wire validation
# ---------------------------------------------------------------------------


def test_manifest_advertises_data_mounts_capability_and_operations():
    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.data_mounts_v1 is True
    assert manifest.job_artifacts_v1 is True
    assert manifest.data_source_create_v1 is True
    assert manifest.placement_overrides_v1 is True
    assert set(manifest.operations) == set(TYPED_HELPER_OPERATIONS)
    assert {"DATA_PROBE", "DATA_CREATE_SOURCE", "DATA_ACTIVATE"} <= set(
        manifest.operations
    )
    assert manifest.bundle_revision == 5
    assert manifest.remote_costs["DATA_CREATE_SOURCE"] == 0

    caps = CapabilitySet(
        target="site",
        operations=frozenset(manifest.operations),
        data_mounts_v1=True,
    )
    assert caps.data_mounts_v1 is True
    assert caps.to_dict()[DATA_MOUNTS_CAPABILITY] is True
    old = CapabilitySet(target="site")
    assert old.data_mounts_v1 is False
    assert old.to_dict()[DATA_MOUNTS_CAPABILITY] is False

    caps_artifacts = CapabilitySet(
        target="site",
        operations=frozenset(manifest.operations),
        job_artifacts_v1=True,
    )
    assert caps_artifacts.job_artifacts_v1 is True
    assert caps_artifacts.to_dict()["job_artifacts_v1"] is True
    assert CapabilitySet(target="site").job_artifacts_v1 is False
    assert CapabilitySet(target="site").to_dict()["job_artifacts_v1"] is False

    caps_source = CapabilitySet(
        target="site",
        operations=frozenset(manifest.operations),
        data_source_create_v1=True,
    )
    assert caps_source.data_source_create_v1 is True
    assert caps_source.to_dict()[DATA_SOURCE_CREATE_CAPABILITY] is True
    old_source = CapabilitySet(target="site")
    assert old_source.data_source_create_v1 is False
    assert old_source.to_dict()[DATA_SOURCE_CREATE_CAPABILITY] is False

    helper_caps = _helper().capabilities_payload()
    assert helper_caps["operations"] == list(manifest.operations)
    assert helper_caps["data_mounts_v1"] is True
    assert helper_caps["job_artifacts_v1"] is True
    assert helper_caps["data_source_create_v1"] is True
    assert helper_caps["placement_overrides_v1"] is True

    raw = json.loads((BUNDLE_DIR / "bundle-manifest.json").read_text())
    old_raw = dict(raw)
    old_raw.pop("data_mounts_v1")
    deployed = bundle_module._parse_deployed_manifest(
        "deployed", json.dumps(old_raw).encode("utf-8")
    )
    assert deployed.data_mounts_v1 is False
    falsy = dict(raw)
    falsy["data_mounts_v1"] = False
    assert (
        bundle_module._parse_deployed_manifest(
            "deployed", json.dumps(falsy).encode("utf-8")
        ).data_mounts_v1
        is False
    )
    bad = dict(raw)
    bad["data_mounts_v1"] = "yes"
    with pytest.raises(BundleError):
        bundle_module._parse_deployed_manifest(
            "deployed", json.dumps(bad).encode("utf-8")
        )
    old_artifacts = dict(raw)
    old_artifacts.pop("job_artifacts_v1")
    assert (
        bundle_module._parse_deployed_manifest(
            "deployed", json.dumps(old_artifacts).encode("utf-8")
        ).job_artifacts_v1
        is False
    )
    false_artifacts = dict(raw)
    false_artifacts["job_artifacts_v1"] = False
    assert (
        bundle_module._parse_deployed_manifest(
            "deployed", json.dumps(false_artifacts).encode("utf-8")
        ).job_artifacts_v1
        is False
    )
    bad_artifacts = dict(raw)
    bad_artifacts["job_artifacts_v1"] = "yes"
    with pytest.raises(BundleError):
        bundle_module._parse_deployed_manifest(
            "deployed", json.dumps(bad_artifacts).encode("utf-8")
        )
    names, data = bundle_module._read_bundle_files("computemcp-container")
    old_data = dict(data)
    old_data["bundle-manifest.json"] = json.dumps(old_raw).encode("utf-8")
    with pytest.raises(BundleError):
        bundle_module._parse_manifest("computemcp-container", names, old_data)
    old_artifacts_data = dict(data)
    old_artifacts_data["bundle-manifest.json"] = json.dumps(
        old_artifacts
    ).encode("utf-8")
    with pytest.raises(BundleError):
        bundle_module._parse_manifest(
            "computemcp-container", names, old_artifacts_data
        )


def test_helper_rejects_unknown_operation_and_invalid_payload_shapes(tmp_path):
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "req-unknown",
            "op": "DATA_EXEC",
        }
    )
    assert result["status"] == "unsupported"
    assert result["code"] == "unsupported_operation"

    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "req-probe-extra",
            "op": "DATA_PROBE",
            "target_path": "/tmp/x",
            "extra": 1,
        }
    )
    assert result["status"] == "rejected"
    assert result["code"] == "unknown_field"

    state_dir, settings_path = _state_tree(tmp_path)
    result = _run_helper(
        _activation_payload(settings_path, extra_field="x")
    )
    assert result["status"] == "rejected"
    assert result["code"] == "unknown_field"
    assert not (state_dir / "data-activation-decision.json").exists()


def test_capability_gating_rejects_data_payloads_on_old_helpers(tmp_path):
    manifest = load_bundle_manifest("computemcp-container")
    old_manifest = bundle_module.BundleManifest(
        **{
            **manifest.__dict__,
            "data_mounts_v1": False,
        }
    )
    transport = SlurmOpsTransport("site", manifest=old_manifest)
    result = asyncio.run(
        transport.data_probe(
            "site",
            DataProbeRequest(request_id="probe-old", target_path="/tmp/x"),
        )
    )
    assert result.status == "unsupported"
    assert result.code == "data_capability_missing"
    result = asyncio.run(
        transport.data_activate(
            "site",
            DataActivateRequest(
                request_id="act-old",
                job_id=JOB_ID,
                deployment_generation=1,
                nonce="0123456789abcdef",
                plan_digest=PLAN_DIGEST,
                allowed=True,
                issued_at=1.0,
                expires_at=2.0,
                settings_path=str(tmp_path / "state" / "jobs" / JOB_ID / "srun-site.settings"),
            ),
        )
    )
    assert result.status == "unsupported"
    assert result.code == "data_capability_missing"
    result = asyncio.run(
        transport.lifecycle(
            "site",
            {
                "request_id": "submit-old",
                "op": "SUBMIT",
                "data_mounts": _data_mounts(),
            },
        )
    )
    assert result.status == "unsupported"
    assert result.code == "data_capability_missing"

    class OldHelperSession:
        negotiated_protocol = 3
        capabilities = frozenset(
            {
                "INSPECT",
                "TEST_ONLY",
                "SUBMIT",
                "OBSERVE",
                "CANCEL",
                "ATTACH",
                "DETACH",
            }
        )

        async def request(self, *args, **kwargs):
            raise AssertionError("old helper must not receive data payload")

    old_session = SlurmOpsTransport("site", session=OldHelperSession())
    assert old_session.capabilities("site").data_mounts_v1 is False
    result = asyncio.run(
        old_session.data_probe(
            "site",
            DataProbeRequest(request_id="probe-old-session", target_path="/tmp/x"),
        )
    )
    assert result.code == "data_capability_missing"
    result = asyncio.run(
        old_session.lifecycle(
            "site",
            {
                "request_id": "submit-old-session",
                "op": "SUBMIT",
                "data_mounts": _data_mounts(),
            },
        )
    )
    assert result.code == "data_capability_missing"

    # New capability present: the payload reaches the transported helper.
    calls = []

    class NewHelperSession:
        negotiated_protocol = 3
        capabilities = frozenset(TYPED_HELPER_OPERATIONS)

        async def request(self, op, payload, *, request_id, timeout=None):
            calls.append((op, payload, request_id))
            return {
                "status": "ok",
                "code": "ok",
                "records": [{"exists": True}],
                "observed_at": None,
                "parser_version": "p",
                "remote_cost": 0,
            }

    session_transport = SlurmOpsTransport("site", session=NewHelperSession())
    result = asyncio.run(
        session_transport.data_probe(
            "site",
            {"request_id": "probe-new", "target_path": "/project/input"},
        )
    )
    assert result.status == "ok"
    assert calls == [
        (
            "DATA_PROBE",
            {
                "protocol_version": 1,
                "request_id": "probe-new",
                "op": "DATA_PROBE",
                "target_path": "/project/input",
            },
            "probe-new",
        )
    ]
    result = asyncio.run(
        session_transport.data_probe(
            "site", {"request_id": "probe-new", "target_path": "/x", "bad": 1}
        )
    )
    assert result.code == "unknown_field"


def _wire_mounts(mounts=None, **overrides):
    value = _data_mounts(mounts)
    value.update(overrides)
    return value


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d.update({"extra": True}),
        lambda d: d.pop("plan_digest"),
        lambda d: d.update({"plan_digest": "sha256:" + "g" * 64}),
        lambda d: d.update({"plan_digest": "c" * 64}),
        lambda d: d.update({"shared": "false"}),
        lambda d: d.update({"shared": 1}),
        lambda d: d.update({"mounts": []}),
        lambda d: d.update({"mounts": [_mount() for _ in range(33)]}),
        lambda d: d.update({"mounts": [_mount(handle="data_short")]}),
        lambda d: d.update({"mounts": [_mount(handle="xdata_" + "a" * 16)]}),
        lambda d: d.update({"mounts": [_mount(grant_id="grant_" + "a" * 16)]}),
        lambda d: d.update(
            {"mounts": [_mount(grant_id="dgrant_short")]}
        ),
        lambda d: d.update({"mounts": [_mount(native_path="relative/path")]}),
        lambda d: d.update({"mounts": [_mount(native_path="/a/../b")]}),
        lambda d: d.update({"mounts": [_mount(mount_path="/a,b")]}),
        lambda d: d.update({"mounts": [_mount(mount_path="/a:b")]}),
        lambda d: d.update({"mounts": [_mount(native_path="/a\x00b")]}),
        lambda d: d.update({"mounts": [_mount(access="wo")]}),
        lambda d: d.update({"mounts": [_mount(access="RO")]}),
        lambda d: d.update({"mounts": [_mount(resource_revision=0)]}),
        lambda d: d.update({"mounts": [_mount(grant_revision=True)]}),
        lambda d: d.update(
            {"mounts": [{**_mount(), "extra": "x"}]}
        ),
        lambda d: d.update(
            {
                "mounts": [
                    _mount(DATA_ID_B, GRANT_ID_B),
                    _mount(DATA_ID_A, GRANT_ID_A),
                ]
            }
        ),
        lambda d: d.update(
            {
                "mounts": [
                    _mount(DATA_ID_A, GRANT_ID_A),
                    _mount(DATA_ID_A, GRANT_ID_A),
                ]
            }
        ),
        lambda d: d.update(
            {
                "mounts": [
                    _mount(
                        DATA_ID_A,
                        GRANT_ID_A,
                        mount_path="/project/input",
                    ),
                    _mount(
                        DATA_ID_B,
                        GRANT_ID_B,
                        native_path="/project/other",
                        mount_path="/project/input/sub",
                    ),
                ]
            }
        ),
        lambda d: d.update(
            {
                "mounts": [
                    _mount(DATA_ID_A, GRANT_ID_A, mount_path="/data"),
                    _mount(
                        DATA_ID_B,
                        GRANT_ID_B,
                        native_path="/project/other",
                        mount_path="/data",
                    ),
                ]
            }
        ),
    ],
)
def test_data_mounts_strict_validation_rejects_mutations(mutate):
    value = _wire_mounts()
    mutate(value)
    with pytest.raises(bundle_module._RequestRejected):
        _validate_data_mounts_bundle(value)
    with pytest.raises(_helper().RequestRejected):
        _helper()._validate_data_mounts(value)


def test_data_mounts_normalizes_and_writes_helper_plan_file(tmp_path):
    value = _wire_mounts(
        [
            _mount(DATA_ID_A, GRANT_ID_A, mount_path="/project/input/"),
            _mount(
                DATA_ID_B,
                GRANT_ID_B,
                native_path="/project/results",
                mount_path="/project/results",
                access="rw",
                resource_revision=2,
                grant_revision=3,
            ),
        ]
    )
    normalized = _validate_data_mounts_bundle(value)
    helper_normalized = _helper()._validate_data_mounts(value)
    assert normalized == helper_normalized
    assert normalized["plan_digest"] == helper_normalized["plan_digest"]
    assert normalized["shared"] == helper_normalized["shared"]
    assert normalized["mounts"] == helper_normalized["mounts"]
    assert normalized["handles"] == [DATA_ID_A, DATA_ID_B]
    assert normalized["audience"] == []
    assert helper_normalized["handles"] == [DATA_ID_A, DATA_ID_B]
    assert helper_normalized["audience"] == []
    assert normalized["mounts"][0]["mount_path"] == "/project/input"
    assert normalized["mounts"][1]["access"] == "rw"

    state_dir, _settings_path = _state_tree(tmp_path)
    _helper()._write_data_plan(str(state_dir), helper_normalized)
    plan_path = state_dir / "data-plan.json"
    assert plan_path.exists()
    assert stat.S_IMODE(plan_path.stat().st_mode) == 0o600
    assert json.loads(plan_path.read_text(encoding="utf-8")) == helper_normalized
    assert not list(state_dir.glob("data-plan.json.tmp.*"))


def test_submit_writes_data_plan_before_sbatch_and_absent_stays_baseline(
    tmp_path, monkeypatch
):
    state_dir, settings_path = _state_tree(tmp_path)
    helper = _helper()
    monkeypatch.setattr(
        helper, "_validate_test_constraints", lambda raw: {
            "use_site_account": False,
            "use_site_qos": False,
        }
    )
    monkeypatch.setattr(helper, "_decode_base64_script", lambda value: b"x")
    monkeypatch.setattr(helper, "parse_sbatch_options", lambda *a, **k: {})
    for name in (
        "_validate_submit_argv",
        "_validate_submit_render_args",
        "_validate_submit_settings_match",
        "_verify_submit_constraints",
    ):
        monkeypatch.setattr(helper, name, lambda *a, **k: None)
    managed_settings = {"COMPUTEMCP_STATE_DIR": str(state_dir)}
    monkeypatch.setattr(
        helper,
        "_validate_managed_settings",
        lambda raw, **kwargs: dict(managed_settings),
    )
    monkeypatch.setattr(helper, "_expected_bound_script", lambda path: b"x")
    monkeypatch.setattr(helper, "_ensure_state_dir", lambda path: str(state_dir))
    prepare_calls = []

    def fake_provision(*args, **kwargs):
        prepare_calls.append((args, kwargs))
        return SimpleNamespace(status="ok", returncode=0)

    monkeypatch.setattr(helper, "_run_bundle_provision", fake_provision)
    monkeypatch.setattr(
        helper, "_verify_environment_manifest", lambda *a, **k: None
    )
    monkeypatch.setattr(
        helper, "_verify_settings_file", lambda *a, **k: ("sha256:" + "e" * 64, {})
    )
    monkeypatch.setattr(
        helper,
        "_sbatch_outcome_result",
        lambda outcome, **kwargs: {
            "status": "ok",
            "code": "ok",
            "records": [{"scheduler_id": "42", "cluster": None}],
        },
    )
    observed = []

    def fake_run_fixed_command(command, argv, **kwargs):
        plan_path = state_dir / "data-plan.json"
        observed.append(
            (
                command,
                plan_path.exists(),
                plan_path.read_bytes() if plan_path.exists() else None,
                stat.S_IMODE(plan_path.stat().st_mode)
                if plan_path.exists()
                else None,
            )
        )
        return SimpleNamespace(status="ok", returncode=0, stdout=b"42\n", stderr=b"")

    monkeypatch.setattr(helper, "run_fixed_command", fake_run_fixed_command)
    fields = {
        "plan_digest": "sha256:" + "d" * 64,
        "managed_job_id": JOB_ID,
        "scheduler_id": None,
        "rounded_walltime_minutes": 10,
        "partition": "gpu",
        "cluster": None,
        "site_user": None,
        "accounting_lookback_seconds": None,
    }

    def submit(data_mounts=None):
        obj = {
            "protocol_version": 1,
            "request_id": "submit-plan",
            "op": "SUBMIT",
            "plan_digest": fields["plan_digest"],
            "managed_job_id": JOB_ID,
            "rounded_walltime_minutes": 10,
            "sbatch_argv": ["--nodes=1"],
            "sbatch_script": "eA==",
            "renderer_revision": helper.RENDERER_REVISION,
            "constraints": {},
            "settings": {},
            "settings_path": str(settings_path),
            "timeout_s": 30,
        }
        if data_mounts is not None:
            obj["data_mounts"] = data_mounts
        return helper._handle_submit(obj, dict(fields))

    result = submit(_wire_mounts())
    assert result["status"] == "ok"
    assert observed and observed[0][0] == "sbatch"
    assert observed[0][1] is True
    assert observed[0][3] == 0o600
    assert json.loads(observed[0][2].decode("utf-8")) == _helper()._validate_data_mounts(_wire_mounts())
    assert prepare_calls[-1][0][0] == "prepare"
    assert prepare_calls[-1][1].get("defer_docker_container") is True
    assert prepare_calls[-1][1].get("defer_apptainer_writable") is False

    (state_dir / "data-plan.json").unlink()
    observed.clear()
    prepare_calls.clear()
    result = submit()
    assert result["status"] == "ok"
    assert observed and observed[0][1] is False
    assert prepare_calls[-1][0][0] == "prepare"
    assert prepare_calls[-1][1].get("defer_docker_container") is False
    assert prepare_calls[-1][1].get("defer_apptainer_writable") is False

    managed_settings.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
        }
    )
    observed.clear()
    prepare_calls.clear()
    (state_dir / "data-plan.json").unlink(missing_ok=True)
    result = submit(_wire_mounts())
    assert result["status"] == "ok"
    assert prepare_calls[-1][0][0] == "prepare"
    assert prepare_calls[-1][1].get("defer_docker_container") is True
    assert prepare_calls[-1][1].get("defer_apptainer_writable") is True

    managed_settings.pop("COMPUTEMCP_RUN_MODE", None)
    observed.clear()
    prepare_calls.clear()
    (state_dir / "data-plan.json").unlink(missing_ok=True)
    result = submit(_wire_mounts())
    assert result["status"] == "ok"
    assert prepare_calls[-1][1].get("defer_apptainer_writable") is True

    # Non-data interactive Apptainer fakeroot jobs defer login-side
    # writable/home configuration too, so concurrent submissions queue.
    observed.clear()
    prepare_calls.clear()
    (state_dir / "data-plan.json").unlink(missing_ok=True)
    result = submit()
    assert result["status"] == "ok"
    assert prepare_calls[-1][1].get("defer_docker_container") is False
    assert prepare_calls[-1][1].get("defer_apptainer_writable") is True

    managed_settings["COMPUTEMCP_ROOT_MODE"] = "clean"
    observed.clear()
    prepare_calls.clear()
    (state_dir / "data-plan.json").unlink(missing_ok=True)
    result = submit(_wire_mounts())
    assert result["status"] == "ok"
    assert prepare_calls[-1][1].get("defer_apptainer_writable") is False


def test_managed_settings_writable_lock_wait_validation(tmp_path):
    helper = _helper()
    storage_root = tmp_path / "storage"
    system, queue, environment = "site", "q1", "dev"
    deployment_id = f"{system}/queues/{queue}/environments/{environment}"
    generation = "a" * 64
    environment_dir = storage_root / deployment_id
    image_dir = environment_dir / "images" / generation
    sandbox = image_dir / "sandbox"
    writable = environment_dir / "writable" / generation / "agents" / "agent" / "sandbox"
    home_base = tmp_path / "homes"
    job_id = "job-wait-1"
    state_dir = storage_root / system / "state" / "jobs" / job_id
    state_dir.mkdir(parents=True, mode=0o700)
    settings_path = state_dir / "srun-site.settings"
    base = {
        "COMPUTEMCP_SYSTEM": system,
        "COMPUTEMCP_STORAGE_ROOT": str(storage_root),
        "COMPUTEMCP_STATE_DIR": str(state_dir),
        "COMPUTEMCP_JOB_ID": job_id,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "agent",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_SANDBOX_DIR": str(sandbox),
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_CONTAINER_PORT": "0",
        "COMPUTEMCP_SSH_WAIT_SECONDS": "120",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "",
        "COMPUTEMCP_HOME_BASE": str(home_base),
        "COMPUTEMCP_QUEUE": queue,
        "COMPUTEMCP_ENVIRONMENT": environment,
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + "a" * 64,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
    }
    valid = dict(base, COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS="0.5")
    validated = helper._validate_managed_settings(
        valid,
        managed_job_id=job_id,
        settings_path=str(settings_path),
    )
    assert validated["COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS"] == "0.5"
    parsed, parsed_path = bundle_module._validate_managed_binding_fields(
        settings=validated,
        settings_path=str(settings_path),
        managed_job_id=job_id,
    )
    assert parsed["COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS"] == "0.5"
    assert parsed_path == str(settings_path)
    for bad in ("-1", "86401", "abc", "1e3", "1; true"):
        with pytest.raises(helper.RequestRejected) as excinfo:
            helper._validate_managed_settings(
                dict(base, COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=bad),
                managed_job_id=job_id,
                settings_path=str(settings_path),
            )
        assert excinfo.value.code == "invalid_settings", bad
        with pytest.raises(bundle_module._RequestRejected) as bundle_exc:
            bundle_module._validate_managed_binding_fields(
                settings=dict(validated, COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=bad),
                settings_path=str(settings_path),
                managed_job_id=job_id,
            )
        assert bundle_exc.value.code == "invalid_settings", bad

def test_provision_environment_sets_defer_marker_only_when_requested():
    helper = _helper()
    settings = {
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STATE_DIR": "/tmp/site/state/jobs/job-data-1",
    }
    deferred = helper._provision_environment(
        settings,
        action="prepare",
        timeout_s=30,
        defer_docker_container=True,
        defer_apptainer_writable=True,
    )
    assert deferred["COMPUTEMCP_DEFER_DOCKER_CONTAINER"] == "1"
    assert deferred["COMPUTEMCP_DEFER_APPTAINER_WRITABLE"] == "1"
    baseline = helper._provision_environment(
        settings,
        action="prepare",
        timeout_s=30,
        defer_docker_container=False,
        defer_apptainer_writable=False,
    )
    assert "COMPUTEMCP_DEFER_DOCKER_CONTAINER" not in baseline
    assert "COMPUTEMCP_DEFER_APPTAINER_WRITABLE" not in baseline


def test_defer_apptainer_writable_prepare_condition():
    helper = _helper()
    data_mounts = _wire_mounts()
    settings = {
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
    }
    assert helper._defer_apptainer_writable_prepare(settings, data_mounts) is True
    headless = dict(settings, COMPUTEMCP_RUN_MODE="headless")
    assert helper._defer_apptainer_writable_prepare(headless, data_mounts) is True
    # Every managed Apptainer fakeroot prepare defers login-side writable/home
    # configuration (including non-data interactive and headless jobs).
    assert helper._defer_apptainer_writable_prepare(settings, None) is True
    assert helper._defer_apptainer_writable_prepare(headless, None) is True
    for overrides in (
        {"COMPUTEMCP_CONTAINER_RUNTIME": "docker"},
        {"COMPUTEMCP_ROOT_MODE": "clean"},
        {"COMPUTEMCP_ROOT_MODE": None},
    ):
        mutated = dict(settings)
        mutated.update(overrides)
        assert (
            helper._defer_apptainer_writable_prepare(mutated, data_mounts)
            is False
        ), overrides


def test_submit_lifecycle_payload_carries_bounded_data_mounts(tmp_path):
    manifest = load_bundle_manifest("computemcp-container")
    from compute_mcp.slurm_policy import (
        build_helper_revision,
        build_setup_digest_from_hooks,
        managed_job_name,
    )

    storage_root = "/scratch/agent"
    state_dir = f"{storage_root}/site/state/jobs/{JOB_ID}"
    settings_path = f"{state_dir}/srun-site.settings"
    queue = "q1"
    environment = "dev"
    deployment_id = f"site/queues/{queue}/environments/{environment}"
    generation = "a" * 64
    environment_dir = f"{storage_root}/{deployment_id}"
    image_dir = f"{environment_dir}/images/{generation}"
    argv = (
        "--account=proj",
        "--partition=gpu",
        "--qos=normal",
        "--time=00:10:00",
        "--ntasks-per-node=1",
        "--nodes=1",
        "--gres=gpu:1",
        "--cpus-per-task=24",
        "--mem=64000M",
        f"--job-name={managed_job_name(JOB_ID)}",
        "--parsable",
    )
    settings = {
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": storage_root,
        "COMPUTEMCP_STATE_DIR": state_dir,
        "COMPUTEMCP_JOB_ID": JOB_ID,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "agent",
        "COMPUTEMCP_QUEUE": queue,
        "COMPUTEMCP_ENVIRONMENT": environment,
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": environment_dir,
        "COMPUTEMCP_IMAGE_DIR": image_dir,
        "COMPUTEMCP_SANDBOX_DIR": f"{image_dir}/sandbox",
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": (
            f"{environment_dir}/writable/{generation}/agents/agent/sandbox"
        ),
        "COMPUTEMCP_HOME_BASE": f"{storage_root}-homes/{deployment_id}",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_BUILD_REVISION": "0",
        "COMPUTEMCP_BUILD_SETUP_DIGEST": build_setup_digest_from_hooks(
            "login", ()
        ),
        "COMPUTEMCP_BUILD_HELPER_REVISION": build_helper_revision(),
        "COMPUTEMCP_GPU_VENDORS": "",
        "COMPUTEMCP_NODES": "1",
        "COMPUTEMCP_MAX_NODES": "1",
        "COMPUTEMCP_CPUS_PER_NODE": "24",
        "COMPUTEMCP_GPUS_PER_NODE": "1",
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": "64000",
        "COMPUTEMCP_SBATCH_ARGS": "\n".join(
            arg
            for arg in argv
            if not (arg.startswith("--job-name=") or arg == "--parsable")
        ),
        "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
        "COMPUTEMCP_DEPLOYMENT_GENERATION": "2",
        "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT": "600",
    }
    constraints = TestConstraints(
        account="proj",
        partition="gpu",
        qos="normal",
        time_minutes=10,
        nodes=1,
        gpus_per_node=1,
        cpus_per_node=24,
        mem_mib_per_node=64000,
    )

    def request(data_mounts=None):
        return LifecycleRequest(
            request_id="submit-data",
            op="SUBMIT",
            plan_digest="sha256:" + "d" * 64,
            managed_job_id=JOB_ID,
            rounded_walltime_minutes=10,
            sbatch_argv=argv,
            sbatch_script=b"#!/bin/bash\necho run\n",
            renderer_revision=manifest.renderer_revision,
            constraints=constraints,
            settings=settings,
            settings_path=settings_path,
            timeout_s=30,
            partition="gpu",
            data_mounts=data_mounts,
        )

    wire = _wire_mounts(
        [
            _mount(DATA_ID_A, GRANT_ID_A),
            _mount(DATA_ID_B, GRANT_ID_B, native_path="/project/b", mount_path="/project/b", access="rw", resource_revision=2, grant_revision=3),
        ]
    )
    payload = _build_lifecycle_payload(request(wire), manifest)
    assert payload["data_mounts"] == {
        "plan_digest": wire["plan_digest"],
        "shared": False,
        "handles": [DATA_ID_A, DATA_ID_B],
        "audience": [],
        "mounts": wire["mounts"],
    }
    assert payload["data_mounts"] == _helper()._validate_data_mounts(wire)
    baseline = _build_lifecycle_payload(request(), manifest)
    assert "data_mounts" not in baseline
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        _build_lifecycle_payload(
            request(_wire_mounts(shared="yes")), manifest
        )
    assert excinfo.value.code == "invalid_data_mounts"
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        _build_lifecycle_payload(
            request(_wire_mounts(extra="x")), manifest
        )
    assert excinfo.value.code == "unknown_field"

    observe_with_data = LifecycleRequest(
        request_id="observe-data",
        op="OBSERVE",
        managed_job_id=JOB_ID,
        scheduler_id="42",
        partition="gpu",
        data_mounts=wire,
    )
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        _build_lifecycle_payload(observe_with_data, manifest)
    assert excinfo.value.code == "unknown_field"


# ---------------------------------------------------------------------------
# OBSERVE activation projection
# ---------------------------------------------------------------------------


def test_observe_projects_wellformed_activation_request_only(tmp_path, monkeypatch):
    state_dir, settings_path = _state_tree(tmp_path)
    helper = _helper()
    monkeypatch.setattr(
        helper,
        "_resolve_known_id_binding",
        lambda fields, **kwargs: (
            None,
            (
                {"state": "RUNNING", "scheduler_id": "42"},
                "stub-parser",
            ),
        ),
    )
    request_file = state_dir / "data-activation-request.json"
    request_file.write_text(
        json.dumps(_activation_request(settings_path)), encoding="utf-8"
    )
    os.chmod(request_file, 0o600)

    def observe(**overrides):
        payload = {
            "protocol_version": 1,
            "request_id": "obs-act-1",
            "op": "OBSERVE",
            "managed_job_id": JOB_ID,
            "scheduler_id": "42",
            "partition": "gpu",
            "include_data_activation": True,
            "settings_path": str(settings_path),
        }
        payload.update(overrides)
        return _run_helper(payload)

    result = observe()
    assert result["status"] == "ok"
    record = result["records"][0]
    assert record["managed_job_id"] == JOB_ID
    assert record["data_activation_request"] == _activation_request(
        settings_path
    )
    assert record["data_activation_request"]["requested_at"] == 123.5
    assert record["data_activation_request"]["handles"] == [DATA_ID_A]

    # Missing or malformed activation requests are omitted, never fatal.
    request_file.unlink()
    assert "data_activation_request" not in observe()["records"][0]
    request_file.write_text("{not-json", encoding="utf-8")
    assert "data_activation_request" not in observe()["records"][0]
    request_file.write_text(
        json.dumps(_activation_request(settings_path, extra=True)),
        encoding="utf-8",
    )
    assert "data_activation_request" not in observe()["records"][0]
    request_file.write_text(
        json.dumps(_activation_request(settings_path, job_id="job-other")),
        encoding="utf-8",
    )
    assert "data_activation_request" not in observe()["records"][0]
    request_file.write_text(
        json.dumps(_activation_request(settings_path, plan_digest="bad")),
        encoding="utf-8",
    )
    assert "data_activation_request" not in observe()["records"][0]
    request_file.unlink()
    request_file.symlink_to(state_dir / "elsewhere.json")
    assert "data_activation_request" not in observe()["records"][0]
    request_file.unlink()

    # Existing rejection of settings_path without include_logs is preserved.
    result = observe(include_data_activation=False)
    assert result["status"] == "rejected"
    assert result["code"] == "unknown_field"
    result = observe(include_data_activation="yes")
    assert result["status"] == "rejected"
    assert result["code"] == "invalid_request"


def test_observe_activation_request_payload_builder(tmp_path):
    manifest = load_bundle_manifest("computemcp-container")
    settings_path = (
        "/scratch/agent/site/state/jobs/"
        + JOB_ID
        + "/srun-site.settings"
    )
    payload = _build_lifecycle_payload(
        LifecycleRequest(
            request_id="obs-builder",
            op="OBSERVE",
            managed_job_id=JOB_ID,
            scheduler_id="42",
            partition="gpu",
            settings_path=settings_path,
            include_data_activation=True,
        ),
        manifest,
    )
    assert payload["include_data_activation"] is True
    assert payload["settings_path"] == settings_path
    with pytest.raises(bundle_module._RequestRejected):
        _build_lifecycle_payload(
            LifecycleRequest(
                request_id="obs-builder-missing",
                op="OBSERVE",
                managed_job_id=JOB_ID,
                scheduler_id="42",
                partition="gpu",
                include_data_activation=True,
            ),
            manifest,
        )
    with pytest.raises(bundle_module._RequestRejected):
        _build_lifecycle_payload(
            LifecycleRequest(
                request_id="obs-builder-path",
                op="OBSERVE",
                managed_job_id=JOB_ID,
                scheduler_id="42",
                partition="gpu",
                settings_path=settings_path,
            ),
            manifest,
        )


# ---------------------------------------------------------------------------
# DATA_PROBE
# ---------------------------------------------------------------------------


def test_data_probe_observes_directory_file_symlink_and_missing(tmp_path):
    helper = _helper()
    missing = tmp_path / "missing"
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-missing",
            "op": "DATA_PROBE",
            "target_path": str(missing),
        }
    )
    assert result["status"] == "ok"
    record = result["records"][0]
    assert record["exists"] is False
    assert record["is_directory"] is False
    assert record["is_symlink"] is False
    assert record["canonical_path"] is None
    assert record["account_home"] is None or record["account_home"].startswith("/")
    assert record["readable"] is False
    assert record["writable"] is False
    assert record["nested_mounts"] is False
    assert record["uid"] is None and record["gid"] is None and record["mode"] is None
    assert record["code"] == "data_source_missing"
    assert not missing.exists()

    file_path = tmp_path / "file.txt"
    file_path.write_text("data", encoding="utf-8")
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-file",
            "op": "DATA_PROBE",
            "target_path": str(file_path),
        }
    )
    record = result["records"][0]
    assert record["exists"] is True
    assert record["is_directory"] is False
    assert record["is_symlink"] is False
    assert record["canonical_path"] == str(file_path.resolve())
    assert record["readable"] is True
    assert record["writable"] is True
    assert record["uid"] == os.getuid()
    assert record["gid"] == os.getgid()
    assert len(record["mode"]) == 4
    assert record["code"] == "data_source_not_directory"

    directory = tmp_path / "dataset"
    directory.mkdir(mode=0o700)
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-dir",
            "op": "DATA_PROBE",
            "target_path": str(directory),
        }
    )
    record = result["records"][0]
    assert record["exists"] is True
    assert record["is_directory"] is True
    assert record["is_symlink"] is False
    assert record["canonical_path"] == str(directory.resolve())
    assert record["readable"] is True
    assert record["writable"] is True
    assert record["mode"] == "0700"
    assert record["code"] is None
    assert record["parent_chain_trusted"] == helper._parent_chain_trusted(
        str(directory)
    )

    link = tmp_path / "dataset-link"
    link.symlink_to(directory, target_is_directory=True)
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-link",
            "op": "DATA_PROBE",
            "target_path": str(link),
        }
    )
    record = result["records"][0]
    assert record["exists"] is True
    assert record["is_directory"] is True
    assert record["is_symlink"] is True
    assert record["canonical_path"] == str(directory.resolve())
    assert record["writable"] is True
    assert record["code"] is None

    # Ancestor ownership/permissions/symlinks are not restricted on HPC
    # storage; parent_chain_trusted remains True for absolute paths.
    parent = tmp_path / "open-parent"
    child = parent / "child"
    child.mkdir(parents=True, mode=0o700)
    os.chmod(parent, 0o770)
    try:
        result = _run_helper(
            {
                "protocol_version": 1,
                "request_id": "probe-permissive",
                "op": "DATA_PROBE",
                "target_path": str(child),
            }
        )
        assert result["records"][0]["parent_chain_trusted"] is True
    finally:
        os.chmod(parent, 0o700)

    for bad in ("relative/path", "/a/../b", "/a,b", "/a:b", "/a\x01b", "/"):
        result = _run_helper(
            {
                "protocol_version": 1,
                "request_id": "probe-bad",
                "op": "DATA_PROBE",
                "target_path": bad,
            }
        )
        assert result["status"] == "rejected"
        assert result["code"] == "invalid_target_path"


def test_data_probe_reports_route_account_home(tmp_path, monkeypatch):
    helper = _helper()
    account_home = tmp_path / "account-home"
    account_home.mkdir()
    monkeypatch.setattr(
        helper, "_configured_child_home", lambda: str(account_home)
    )
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-account-home",
            "op": "DATA_PROBE",
            "target_path": str(account_home),
        }
    )
    assert result["status"] == "ok", result
    record = result["records"][0]
    assert record["account_home"] == str(account_home.resolve())


def test_parent_chain_trusted_accepts_any_absolute_ancestor(tmp_path):
    helper = _helper()
    parent = tmp_path / "parent"
    source = parent / "source"
    source.mkdir(parents=True, mode=0o755)
    source.chmod(0o755)

    for mode in (0o775, 0o770, 0o777, 0o2775, 0o2770, 0o2777):
        parent.chmod(mode)
        try:
            assert helper._parent_chain_trusted(str(source)) is True
        finally:
            parent.chmod(0o755)

    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(parent, target_is_directory=True)
    assert helper._parent_chain_trusted(str(link_parent / "source")) is True

    file_parent = tmp_path / "file-parent"
    file_parent.write_text("not a directory", encoding="utf-8")
    assert helper._parent_chain_trusted(str(file_parent / "source")) is True

    assert helper._parent_chain_trusted("relative/path") is False


def test_data_probe_accepts_foreign_owned_accessible_source(tmp_path, monkeypatch):
    helper = _helper()
    directory = tmp_path / "foreign-owned"
    directory.mkdir(mode=0o777)
    directory.chmod(0o777)
    real_lstat = helper.os.lstat
    real_stat = helper.os.stat

    def fake_lstat(path, *args, **kwargs):
        st = real_lstat(path, *args, **kwargs)
        if os.fspath(path) == str(directory):
            return os.stat_result(
                (
                    st.st_mode,
                    st.st_ino,
                    st.st_dev,
                    st.st_nlink,
                    65534,
                    65534,
                    st.st_size,
                    st.st_atime,
                    st.st_mtime,
                    st.st_ctime,
                )
            )
        return st

    def fake_stat(path, *args, **kwargs):
        st = real_stat(path, *args, **kwargs)
        if os.fspath(path) == str(directory):
            return os.stat_result(
                (
                    st.st_mode,
                    st.st_ino,
                    st.st_dev,
                    st.st_nlink,
                    65534,
                    65534,
                    st.st_size,
                    st.st_atime,
                    st.st_mtime,
                    st.st_ctime,
                )
            )
        return st

    monkeypatch.setattr(helper.os, "lstat", fake_lstat)
    monkeypatch.setattr(helper.os, "stat", fake_stat)
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-foreign-owned",
            "op": "DATA_PROBE",
            "target_path": str(directory),
        }
    )
    record = result["records"][0]
    assert record["uid"] == 65534
    assert record["gid"] == 65534
    assert record["is_directory"] is True
    assert record["readable"] is True
    assert record["writable"] is True
    assert record["code"] is None
    assert record["parent_chain_trusted"] is True

    directory.chmod(0o000)
    try:
        result = _run_helper(
            {
                "protocol_version": 1,
                "request_id": "probe-foreign-unreadable",
                "op": "DATA_PROBE",
                "target_path": str(directory),
            }
        )
        assert result["records"][0]["readable"] is False
        assert result["records"][0]["writable"] is False
    finally:
        directory.chmod(0o777)


def test_data_probe_reports_final_directory_and_file_writability(tmp_path):
    helper = _helper()
    directory = tmp_path / "read-only-dir"
    directory.mkdir()
    directory.chmod(0o555)
    try:
        result = _run_helper(
            {
                "protocol_version": 1,
                "request_id": "probe-ro-dir",
                "op": "DATA_PROBE",
                "target_path": str(directory),
            }
        )
        record = result["records"][0]
        assert record["is_directory"] is True
        assert record["readable"] is True
        assert record["writable"] is False
        assert record["code"] is None

        directory.chmod(0o755)
        result = _run_helper(
            {
                "protocol_version": 1,
                "request_id": "probe-rwx-dir",
                "op": "DATA_PROBE",
                "target_path": str(directory),
            }
        )
        record = result["records"][0]
        assert record["readable"] is True
        assert record["writable"] is True
    finally:
        directory.chmod(0o755)

    readonly_file = tmp_path / "readonly.txt"
    readonly_file.write_text("data", encoding="utf-8")
    readonly_file.chmod(0o444)
    try:
        result = _run_helper(
            {
                "protocol_version": 1,
                "request_id": "probe-ro-file",
                "op": "DATA_PROBE",
                "target_path": str(readonly_file),
            }
        )
        record = result["records"][0]
        assert record["readable"] is True
        assert record["writable"] is False
        assert record["code"] == "data_source_not_directory"
    finally:
        readonly_file.chmod(0o644)


def test_data_probe_accepts_symlinked_and_permissive_ancestor(tmp_path):
    helper = _helper()
    parent = tmp_path / "permissive-parent"
    parent.mkdir()
    parent.chmod(0o777)
    real = parent / "research"
    real.mkdir(mode=0o755)
    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(parent, target_is_directory=True)
    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-symlink-ancestor",
            "op": "DATA_PROBE",
            "target_path": str(link_parent / "research"),
        }
    )
    record = result["records"][0]
    assert record["exists"] is True
    assert record["is_directory"] is True
    assert record["is_symlink"] is False
    assert record["canonical_path"] == str(real.resolve())
    assert record["readable"] is True
    assert record["code"] is None
    assert record["parent_chain_trusted"] is True


def test_data_probe_nested_mountinfo_parsing_and_fail_closed(tmp_path, monkeypatch):
    helper = _helper()
    root = tmp_path / "root"
    root.mkdir(mode=0o700)
    nested = root / "a b"
    nested.mkdir(mode=0o700)

    class FakeMountInfo:
        def __init__(self, data):
            self.data = data

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self, limit=-1):
            return self.data[:limit]

    lines = [
        f"1 0 0:1 / {root} rw - ext4 /dev/sda1 rw\n",
        f"2 1 0:2 / {root}/a\\040b rw - tmpfs tmpfs rw\n",
        f"3 1 0:3 / {root}2 rw - ext4 /dev/sda2 rw\n",
    ]
    monkeypatch.setattr(
        helper,
        "open",
        lambda *args, **kwargs: FakeMountInfo(
            "".join(lines).encode("utf-8")
        ),
        raising=False,
    )
    mountpoints = helper._mountpoints_from_mountinfo("".join(lines))
    assert str(root) in mountpoints
    assert str(nested) in mountpoints
    assert helper._has_nested_mounts(str(root)) is True
    assert helper._has_nested_mounts(str(nested)) is False
    assert helper._has_nested_mounts("/unrelated") is False

    result = _run_helper(
        {
            "protocol_version": 1,
            "request_id": "probe-nested",
            "op": "DATA_PROBE",
            "target_path": str(root),
        }
    )
    assert result["records"][0]["nested_mounts"] is True

    def broken_open(*args, **kwargs):
        raise OSError("no mountinfo")

    monkeypatch.setattr(helper, "open", broken_open, raising=False)
    assert helper._has_nested_mounts(str(root)) is True


# ---------------------------------------------------------------------------
# DATA_ACTIVATE
# ---------------------------------------------------------------------------


def test_data_activate_writes_idempotent_0600_decision_and_rejects_conflicts(
    tmp_path,
):
    state_dir, settings_path = _state_tree(tmp_path)
    payload = _activation_payload(settings_path)
    result = _run_helper(payload)
    assert result["status"] == "ok"
    decision_path = state_dir / "data-activation-decision.json"
    assert stat.S_IMODE(decision_path.stat().st_mode) == 0o600
    expected = {
        "job_id": JOB_ID,
        "deployment_generation": 2,
        "nonce": payload["nonce"],
        "plan_digest": PLAN_DIGEST,
        "allowed": True,
        "reason_code": None,
        "issued_at": 100.0,
        "expires_at": 160.0,
    }
    assert json.loads(decision_path.read_text(encoding="utf-8")) == expected
    original_bytes = decision_path.read_bytes()

    result = _run_helper(dict(payload))
    assert result["status"] == "ok"
    assert result["records"][0] == expected
    assert decision_path.read_bytes() == original_bytes

    conflict_cases = [
        _activation_payload(
            settings_path, allowed=False, reason_code="data_grant_revoked"
        ),
        _activation_payload(settings_path, nonce="fedcba9876543210"),
        _activation_payload(settings_path, plan_digest="sha256:" + "d" * 64),
        _activation_payload(settings_path, expires_at=170.0),
    ]
    for conflict in conflict_cases:
        result = _run_helper(conflict)
        assert result["status"] == "rejected"
        assert result["code"] == "data_activation_conflict"
        assert decision_path.read_bytes() == original_bytes

    # Malformed or symlinked existing decision files fail closed.
    decision_path.write_text("{not-json", encoding="utf-8")
    result = _run_helper(payload)
    assert result["code"] == "data_activation_conflict"
    decision_path.unlink()
    target = tmp_path / "elsewhere.json"
    target.write_text("{}", encoding="utf-8")
    decision_path.symlink_to(target)
    result = _run_helper(payload)
    assert result["code"] == "data_activation_conflict"
    decision_path.unlink()


def test_data_activate_rejects_invalid_payload_and_foreign_job_paths(tmp_path):
    state_dir, settings_path = _state_tree(tmp_path)
    invalid_cases = [
        _activation_payload(settings_path, allowed=True, reason_code="x"),
        _activation_payload(settings_path, expires_at=90.0),
        _activation_payload(settings_path, plan_digest="bad"),
        _activation_payload(settings_path, nonce=""),
        _activation_payload(settings_path, deployment_generation=-1),
        _activation_payload(settings_path, deployment_generation=True),
        _activation_payload(settings_path, issued_at="100"),
        _activation_payload(settings_path, job_id="../escape"),
        _activation_payload("/etc/passwd"),
        _activation_payload(
            str(state_dir / ".." / JOB_ID / "srun-site.settings")
        ),
        _activation_payload(settings_path, extra="field"),
    ]
    missing_reason = _activation_payload(settings_path)
    missing_reason.pop("reason_code")
    invalid_cases.append(missing_reason)
    for payload in invalid_cases:
        result = _run_helper(payload)
        assert result["status"] == "rejected", payload
        assert result["code"] in (
            "invalid_data_activation",
            "invalid_settings_path",
            "invalid_managed_job_id",
            "unknown_field",
            "missing_field",
        )
    assert not (state_dir / "data-activation-decision.json").exists()

    # A settings path belonging to another job directory is rejected.
    other_state = state_dir.parent / "job-other"
    other_state.mkdir(mode=0o700)
    foreign_settings = other_state / "srun-site.settings"
    result = _run_helper(_activation_payload(foreign_settings))
    assert result["status"] == "rejected"
    assert result["code"] == "invalid_settings_path"
    assert not (other_state / "data-activation-decision.json").exists()


def test_data_activate_transport_builder_validates_and_dispatches(tmp_path):
    manifest = load_bundle_manifest("computemcp-container")
    state_dir, settings_path = _state_tree(tmp_path)
    request = DataActivateRequest(
        request_id="act-transport",
        job_id=JOB_ID,
        deployment_generation=2,
        nonce="0123456789abcdef",
        plan_digest=PLAN_DIGEST,
        allowed=False,
        reason_code="data_grant_revoked",
        issued_at=100.0,
        expires_at=160.0,
        settings_path=str(settings_path),
    )
    payload = _build_data_activate_payload(request, manifest)
    assert payload == {
        "protocol_version": 1,
        "request_id": "act-transport",
        "op": "DATA_ACTIVATE",
        "job_id": JOB_ID,
        "deployment_generation": 2,
        "nonce": "0123456789abcdef",
        "plan_digest": PLAN_DIGEST,
        "allowed": False,
        "reason_code": "data_grant_revoked",
        "issued_at": 100.0,
        "expires_at": 160.0,
        "settings_path": str(settings_path),
    }
    foreign = DataActivateRequest(
        request_id="act-foreign",
        job_id=JOB_ID,
        deployment_generation=2,
        nonce="0123456789abcdef",
        plan_digest=PLAN_DIGEST,
        allowed=True,
        issued_at=100.0,
        expires_at=160.0,
        settings_path="/tmp/state/jobs/job-other/srun-site.settings",
    )
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        _build_data_activate_payload(foreign, manifest)
    assert excinfo.value.code == "invalid_settings_path"

    probe_payload = _build_data_probe_payload(
        DataProbeRequest(request_id="probe-builder", target_path="/project/in/"),
        manifest,
    )
    assert probe_payload["target_path"] == "/project/in"


def test_data_source_create_manifest_legacy_deployed_and_packaged_strictness():
    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.bundle_revision == 5
    assert manifest.data_source_create_v1 is True
    assert "DATA_CREATE_SOURCE" in manifest.operations
    assert manifest.remote_costs["DATA_CREATE_SOURCE"] == 0

    raw = json.loads((BUNDLE_DIR / "bundle-manifest.json").read_text())
    legacy = dict(raw)
    legacy["bundle_revision"] = 3
    legacy.pop("data_source_create_v1")
    legacy["operations"] = [
        op for op in raw["operations"] if op != "DATA_CREATE_SOURCE"
    ]
    legacy["remote_costs"] = {
        key: value
        for key, value in raw["remote_costs"].items()
        if key != "DATA_CREATE_SOURCE"
    }
    deployed = bundle_module._parse_deployed_manifest(
        "deployed", json.dumps(legacy).encode("utf-8")
    )
    assert deployed.bundle_revision == 3
    assert deployed.data_source_create_v1 is False
    assert deployed.data_mounts_v1 is True
    assert "DATA_CREATE_SOURCE" not in deployed.operations

    unknown = dict(raw)
    unknown["operations"] = list(raw["operations"]) + ["DATA_EXEC"]
    with pytest.raises(BundleError):
        bundle_module._parse_deployed_manifest(
            "deployed", json.dumps(unknown).encode("utf-8")
        )

    names, data = bundle_module._read_bundle_files("computemcp-container")
    missing_flag = dict(raw)
    missing_flag.pop("data_source_create_v1")
    missing_op = dict(raw)
    missing_op["operations"] = [
        op for op in raw["operations"] if op != "DATA_CREATE_SOURCE"
    ]
    for mutated in (missing_flag, missing_op):
        mutated_data = dict(data)
        mutated_data["bundle-manifest.json"] = json.dumps(mutated).encode(
            "utf-8"
        )
        with pytest.raises(BundleError):
            bundle_module._parse_manifest(
                "computemcp-container", names, mutated_data
            )


def test_data_create_source_payload_builder_and_transport_dispatch():
    manifest = load_bundle_manifest("computemcp-container")
    payload = _build_data_create_source_payload(
        DataCreateSourceRequest(
            request_id="create-transport",
            target_path="/project/new/",
            expected_parent="/project/",
        ),
        manifest,
    )
    assert payload == {
        "protocol_version": 1,
        "request_id": "create-transport",
        "op": "DATA_CREATE_SOURCE",
        "target_path": "/project/new",
        "expected_parent": "/project",
    }
    root_payload = _build_data_create_source_payload(
        DataCreateSourceRequest(
            request_id="create-root",
            target_path="/project/new",
            expected_parent="/",
        ),
        manifest,
    )
    assert root_payload["expected_parent"] == "/"

    invalid_cases = [
        DataCreateSourceRequest(
            request_id="bad-target",
            target_path="relative/path",
            expected_parent="/project",
        ),
        DataCreateSourceRequest(
            request_id="bad-target-root",
            target_path="/",
            expected_parent="/project",
        ),
        DataCreateSourceRequest(
            request_id="bad-parent",
            target_path="/project/new",
            expected_parent="relative/path",
        ),
        DataCreateSourceRequest(
            request_id="bad-parent-dotdot",
            target_path="/project/new",
            expected_parent="/a/../b",
        ),
    ]
    for request in invalid_cases:
        with pytest.raises(bundle_module._RequestRejected) as excinfo:
            _build_data_create_source_payload(request, manifest)
        assert excinfo.value.code == "invalid_target_path"

    old_manifest = bundle_module.BundleManifest(
        **{**manifest.__dict__, "data_source_create_v1": False}
    )
    with pytest.raises(bundle_module._RequestRejected) as excinfo:
        _build_data_create_source_payload(
            DataCreateSourceRequest(
                request_id="create-old-manifest",
                target_path="/project/new",
                expected_parent="/project",
            ),
            old_manifest,
        )
    assert excinfo.value.code == "data_capability_missing"
    assert excinfo.value.status == "unsupported"

    calls = []

    class NewHelperSession:
        negotiated_protocol = 3
        capabilities = frozenset(TYPED_HELPER_OPERATIONS)

        async def request(self, op, payload, *, request_id, timeout=None):
            calls.append((op, payload, request_id))
            return {
                "status": "ok",
                "code": "ok",
                "records": [{"created": True, "code": None}],
                "observed_at": None,
                "parser_version": "p",
                "remote_cost": 0,
            }

    transport = SlurmOpsTransport("site", session=NewHelperSession())
    assert transport.capabilities("site").data_source_create_v1 is True
    result = asyncio.run(
        transport.data_create_source(
            "site",
            {
                "request_id": "create-mapping",
                "target_path": "/project/new",
                "expected_parent": "/project",
            },
        )
    )
    assert result.status == "ok"
    assert calls == [
        (
            "DATA_CREATE_SOURCE",
            {
                "protocol_version": 1,
                "request_id": "create-mapping",
                "op": "DATA_CREATE_SOURCE",
                "target_path": "/project/new",
                "expected_parent": "/project",
            },
            "create-mapping",
        )
    ]

    unknown = asyncio.run(
        transport.data_create_source(
            "site",
            {
                "request_id": "create-extra",
                "target_path": "/project/new",
                "expected_parent": "/project",
                "extra": 1,
            },
        )
    )
    assert unknown.status == "rejected"
    assert unknown.code == "unknown_field"

    invalid_mapping_cases = [
        (
            {
                "request_id": "bad id",
                "target_path": "/project/new",
                "expected_parent": "/project",
            },
            "invalid_request_id",
        ),
        (
            {
                "request_id": "bad-target",
                "target_path": 123,
                "expected_parent": "/project",
            },
            "invalid_target_path",
        ),
        (
            {
                "request_id": "bad-target-relative",
                "target_path": "relative/path",
                "expected_parent": "/project",
            },
            "invalid_target_path",
        ),
        (
            {
                "request_id": "bad-parent",
                "target_path": "/project/new",
                "expected_parent": 123,
            },
            "invalid_target_path",
        ),
        (
            {
                "request_id": "bad-parent-relative",
                "target_path": "/project/new",
                "expected_parent": "relative/path",
            },
            "invalid_target_path",
        ),
    ]
    for mapping, expected_code in invalid_mapping_cases:
        result = asyncio.run(transport.data_create_source("site", mapping))
        assert result.status == "rejected", mapping
        assert result.code == expected_code

    unsupported_op = asyncio.run(
        transport.data_create_source(
            "site",
            {
                "request_id": "create-op",
                "op": "DATA_PROBE",
                "target_path": "/project/new",
                "expected_parent": "/project",
            },
        )
    )
    assert unsupported_op.status == "unsupported"
    assert unsupported_op.code == "unsupported_operation"

    class OldCreateSession:
        negotiated_protocol = 3
        capabilities = frozenset(TYPED_HELPER_OPERATIONS) - {
            "DATA_CREATE_SOURCE"
        }

        async def request(self, *args, **kwargs):
            raise AssertionError("old helper must not receive create payload")

    old_transport = SlurmOpsTransport("site", session=OldCreateSession())
    assert old_transport.capabilities("site").data_source_create_v1 is False
    old_result = asyncio.run(
        old_transport.data_create_source(
            "site",
            DataCreateSourceRequest(
                request_id="create-old-session",
                target_path="/project/new",
                expected_parent="/project",
            ),
        )
    )
    assert old_result.status == "unsupported"
    assert old_result.code == "data_capability_missing"


def test_data_source_create_capability_flag_requires_flag_op_and_negotiated_caps():
    manifest = load_bundle_manifest("computemcp-container")
    full_caps = frozenset(TYPED_HELPER_OPERATIONS)

    class Session:
        negotiated_protocol = 3

        def __init__(self, caps):
            self.capabilities = frozenset(caps)

    full = SlurmOpsTransport("site", session=Session(full_caps))
    full_view = full.capabilities("site")
    assert full_view.data_source_create_v1 is True
    assert "DATA_CREATE_SOURCE" in full_view.operations

    without_negotiated = SlurmOpsTransport(
        "site",
        session=Session(full_caps - {"DATA_CREATE_SOURCE"}),
    )
    negotiated_view = without_negotiated.capabilities("site")
    assert negotiated_view.data_source_create_v1 is False
    assert negotiated_view.data_mounts_v1 is True
    assert "DATA_CREATE_SOURCE" not in negotiated_view.operations

    flag_off_manifest = bundle_module.BundleManifest(
        **{**manifest.__dict__, "data_source_create_v1": False}
    )
    flag_off = SlurmOpsTransport(
        "site",
        session=Session(full_caps),
        manifest=flag_off_manifest,
    )
    assert flag_off.capabilities("site").data_source_create_v1 is False

    op_missing_manifest = bundle_module.BundleManifest(
        **{
            **manifest.__dict__,
            "operations": tuple(
                op
                for op in manifest.operations
                if op != "DATA_CREATE_SOURCE"
            ),
        }
    )
    op_missing = SlurmOpsTransport(
        "site",
        session=Session(full_caps),
        manifest=op_missing_manifest,
    )
    op_missing_view = op_missing.capabilities("site")
    assert op_missing_view.data_source_create_v1 is False
    assert "DATA_CREATE_SOURCE" not in op_missing_view.operations


# ---------------------------------------------------------------------------
# Mux allowlist and cross-helper compatibility
# ---------------------------------------------------------------------------


def test_mux_helpers_advertise_data_operations_and_reject_unknown():
    from compute_mcp import mux
    from compute_mcp.mux import UnsupportedOperation

    spec = importlib.util.spec_from_file_location(
        "computemcp_mux_data_test", str(MUX_HELPER_PATH)
    )
    assert spec is not None and spec.loader is not None
    mux_helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mux_helper)
    expected = {"DATA_PROBE", "DATA_CREATE_SOURCE", "DATA_ACTIVATE"}
    assert expected <= mux.TYPED_OPERATIONS
    assert mux.TYPED_OPERATIONS == mux_helper.TYPED_OPERATIONS
    assert expected <= set(load_bundle_manifest("computemcp-container").operations)

    class DummyMux:
        pass

    with pytest.raises(UnsupportedOperation):
        asyncio.run(mux.Multiplexer.open_typed_stream(DummyMux(), "DATA_EXEC", "r"))


def test_gateway_data_submit_payload_is_canonical_for_private_and_shared():
    from types import SimpleNamespace

    from compute_mcp import gateway_data as gd
    from compute_mcp.data_access import DataAccessService

    private_mount = _mount()
    private_digest = _canonical_plan_digest([private_mount], shared=False)
    private_plan = SimpleNamespace(
        data_handles=(DATA_ID_A,),
        data_plan_digest=private_digest,
        shared=False,
        data_audience=(),
        data_mounts=(private_mount,),
    )
    private_payload = gd.submit_data_mounts_payload(private_plan, private_plan)
    assert private_payload == {
        "plan_digest": private_digest,
        "shared": False,
        "handles": [DATA_ID_A],
        "audience": [],
        "mounts": [private_mount],
    }
    assert _validate_data_mounts_bundle(private_payload) == private_payload
    assert _helper()._validate_data_mounts(private_payload) == private_payload

    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        service = DataAccessService(Path(tmp) / "state")
        service.sync_clients(["alice", "bob"])
        ga = service.create_grant(
            actor="admin",
            target="site",
            path="/shared/data",
            client="alice",
            access="ro",
        )
        gb = service.create_grant(
            actor="admin",
            target="site",
            path="/shared/data",
            client="bob",
            access="ro",
        )
        shared_plan = service.authorize_job_selection(
            client="alice",
            target="site",
            handles=[ga.resource_id],
            shared=True,
            audience=("alice", "bob"),
        )
        record = SimpleNamespace(
            data_handles=shared_plan.handles,
            data_plan_digest=shared_plan.digest,
            data_audience=shared_plan.audience,
            data_mounts=(),
        )
        shared_payload = gd.submit_data_mounts_payload(shared_plan, record)
        assert shared_payload is not None
        assert shared_payload["shared"] is True
        assert shared_payload["handles"] == list(shared_plan.handles)
        assert shared_payload["audience"] == ["alice", "bob"]
        assert shared_payload["plan_digest"] == shared_plan.digest
        assert _validate_data_mounts_bundle(shared_payload) == shared_payload
        helper_shared = _helper()._validate_data_mounts(shared_payload)
        assert helper_shared == shared_payload
        # Shared payloads from either caller validate and share the same digest.
        other_plan = service.authorize_job_selection(
            client="bob",
            target="site",
            handles=[gb.resource_id],
            shared=True,
            audience=("alice", "bob"),
        )
        other_payload = gd.submit_data_mounts_payload(other_plan, record)
        assert other_payload is not None
        assert other_payload["plan_digest"] == shared_payload["plan_digest"]
        assert _helper()._validate_data_mounts(other_payload) == other_payload


def test_legacy_three_field_private_wire_is_accepted_and_normalized():
    wire = _wire_mounts()
    assert set(wire) == {"plan_digest", "shared", "mounts"}
    normalized = _validate_data_mounts_bundle(wire)
    assert set(normalized) == {
        "plan_digest",
        "shared",
        "handles",
        "audience",
        "mounts",
    }
    assert normalized["handles"] == [DATA_ID_A]
    assert normalized["audience"] == []
    assert normalized == _helper()._validate_data_mounts(wire)
    with pytest.raises(bundle_module._RequestRejected):
        _validate_data_mounts_bundle(_wire_mounts(audience=["bob"]))
    with pytest.raises(_helper().RequestRejected):
        _helper()._validate_data_mounts(_wire_mounts(audience=["bob"]))
