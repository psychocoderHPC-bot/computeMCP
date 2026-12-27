# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Unit tests for explicit data-handle plan, policy, record and schema contracts."""

from __future__ import annotations

import copy

import pytest
from pydantic import ValidationError

import compute_mcp.presets as presets
from compute_mcp import jobs
from compute_mcp import slurm_cli
from compute_mcp.config import parse_config
from compute_mcp.data_access import DataAccessService
from compute_mcp.jobs import JobRecord, JobStore
from compute_mcp.presets import (
    PresetDefinition,
    PresetGrant,
    ResolvedPresetPolicy,
    resolve_preset_definitions,
)
from compute_mcp.schemas.data import (
    MAX_DATA_HANDLES,
    DataMountPlan,
    DataMountSpec,
    compute_digest,
)
from compute_mcp.schemas.gateway import (
    PreviewRequest,
    TargetSbatchRequest,
    TargetSharedRequest,
)
from compute_mcp.schemas.records import (
    JobRecordV3,
    JobRecordV4,
    JobRecordV5,
    JobRecordV6,
    dump_record_model,
    load_record_model,
)
from compute_mcp.schemas.responses import GATEWAY_ERROR_CODES, JobView, parse_response
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    plan_summary,
    resolve_effective_plan,
    shared_data_audience,
)
from test_jobs_v2 import STORAGE_ROOT, v2_raw

H_A = "data_" + "a" * 16
H_B = "data_" + "b" * 16
H_C = "data_" + "c" * 16
DIGEST_1 = "sha256:" + "1" * 64
DIGEST_2 = "sha256:" + "2" * 64


def _grant_id(handle: str) -> str:
    return "dgrant_" + handle[len("data_") :]


def _mount_spec(
    handle: str,
    *,
    access: str = "ro",
    grant_revision: int = 1,
    resource_revision: int = 1,
    label: str | None = None,
) -> DataMountSpec:
    path = "/project/" + handle
    return DataMountSpec(
        handle=handle,
        grant_id=_grant_id(handle),
        native_path=path,
        mount_path=path,
        access=access,  # type: ignore[arg-type]
        resource_revision=resource_revision,
        grant_revision=grant_revision,
        label=label,
    )


def _mount_plan(
    handles: list[str] | tuple[str, ...],
    *,
    access: str = "ro",
    shared: bool = False,
    audience: tuple[str, ...] = (),
    grant_revision: int = 1,
    resource_revision: int = 1,
) -> DataMountPlan:
    normalized = tuple(sorted(handles))
    specs = tuple(
        _mount_spec(
            handle,
            access=access,
            grant_revision=grant_revision,
            resource_revision=resource_revision,
        )
        for handle in normalized
    )
    digest = compute_digest(
        handles=normalized,
        mounts=specs,
        shared=shared,
        audience=tuple(sorted(audience)),
    )
    return DataMountPlan(
        handles=normalized,
        mounts=specs,
        shared=shared,
        audience=tuple(sorted(audience)),
        digest=digest,
    )


def _record_mounts(plan: DataMountPlan) -> list[dict[str, object]]:
    return [
        {
            "handle": spec.handle,
            "grant_id": spec.grant_id,
            "native_path": spec.native_path,
            "mount_path": spec.mount_path,
            "access": spec.access,
            "resource_revision": spec.resource_revision,
            "grant_revision": spec.grant_revision,
        }
        for spec in plan.mounts
    ]


def _snapshot(raw: dict | None = None, policy: ResolvedPresetPolicy | None = None):
    cfg = parse_config(copy.deepcopy(raw if raw is not None else v2_raw()))
    snap = cfg.policy_snapshot
    assert snap is not None
    if policy is not None:
        snap = copy.copy(snap)
        object.__setattr__(snap, "presets", policy)
    return cfg, snap


def _alias_policy() -> ResolvedPresetPolicy:
    definitions = {
        "base": PresetDefinition(
            alias="base",
            target="site",
            inherits=None,
            explicit_locks={
                "queue": "q1",
                "environment": "dev",
                "slurm.sbatch.time": 120,
            },
            source_path="presets.base",
        ),
        "short": PresetDefinition(
            alias="short",
            target=None,
            inherits="base",
            explicit_locks={
                "allocation.nodes": 1,
                "allocation.gpus-per-node": 1,
                "slurm.sbatch.time": 30,
            },
            source_path="presets.short",
        ),
    }
    resolved = resolve_preset_definitions(definitions)
    grants = {
        ("A", "short"): PresetGrant(
            client_id="A",
            alias="short",
            max_jobs=1,
            source_path="clients.A.presets.short",
        )
    }
    return ResolvedPresetPolicy(definitions=resolved, grants=grants)


def _settings_factory(record: JobRecord, plan) -> dict[str, str]:
    state_dir = f"{STORAGE_ROOT}/site/state/jobs/{record.job_id}"
    return {
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": STORAGE_ROOT,
        "COMPUTEMCP_STATE_DIR": state_dir,
        "COMPUTEMCP_JOB_ID": record.job_id,
        "COMPUTEMCP_JOB_KIND": record.kind,
        "COMPUTEMCP_CLIENT_ID": record.owner_client_id,
        "COMPUTEMCP_QUEUE": plan.queue or "",
        "COMPUTEMCP_ENVIRONMENT": plan.environment or "",
        "COMPUTEMCP_NODES": "1",
        "COMPUTEMCP_CPUS_PER_NODE": "48",
        "COMPUTEMCP_GPUS_PER_NODE": "1",
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": "300000",
        "COMPUTEMCP_SBATCH_ARGS": "--partition=p1",
        "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
    }


def _managed_record(schema_version: int = 3, **overrides) -> JobRecord:
    values = {
        "job_id": jobs.new_job_id(),
        "request_id": "req-1",
        "owner_client_id": "A",
        "target": "site",
        "kind": "private",
        "schema_version": schema_version,
        "environment": "dev",
        "deployment_id": "site/queues/q1/environments/dev",
        "deployment_identity": {
            "target": "site",
            "deployment_id": "site/queues/q1/environments/dev",
        },
        "recipe_build_revision": "sha256:recipe",
        "intent_digest": "sha256:intent",
        "plan_digest": "sha256:plan",
        "policy_revision": "sha256:rev",
    }
    values.update(overrides)
    return JobRecord(**values)


# ---------------------------------------------------------------------------
# slurm_cli.build_plan_body and the read-only shim
# ---------------------------------------------------------------------------


def test_build_plan_body_data_handles_validation_and_order() -> None:
    assert "data_handles" not in (slurm_cli.build_plan_body() or {})
    assert "data_handles" not in (
        slurm_cli.build_plan_body(queue="q1") or {}
    )
    empty_supplied = slurm_cli.build_plan_body(supplied={"data_handles"})
    assert empty_supplied is not None
    assert empty_supplied["data_handles"] is None
    explicit_empty = slurm_cli.build_plan_body(data_handles=[])
    assert explicit_empty == {"data_handles": []}
    body = slurm_cli.build_plan_body(data_handles=[H_B, H_A])
    assert body == {"data_handles": [H_A, H_B]}
    # Existing request fields keep their behavior when handles are present.
    body = slurm_cli.build_plan_body(
        queue="q1",
        request_id="req-x",
        data_handles=[H_B, H_A],
        supplied={"data_handles"},
    )
    assert body == {
        "queue": "q1",
        "request_id": "req-x",
        "data_handles": [H_A, H_B],
    }


@pytest.mark.parametrize(
    "bad",
    [
        7,
        "data_" + "a" * 16,
        {"data_handles": [H_A]},
        [H_A, H_A],
        [H_A, "data_bad"],
        ["", H_A],
        ["not-a-handle"],
        [H_A, 3],
        [f"data_{index:016d}" for index in range(MAX_DATA_HANDLES + 1)],
    ],
)
def test_build_plan_body_rejects_invalid_data_handles(bad: object) -> None:
    with pytest.raises(slurm_cli.InterfaceError) as excinfo:
        slurm_cli.build_plan_body(data_handles=bad)
    assert excinfo.value.code == "invalid_request"


def test_slurm_shim_rejects_native_submission_and_unknown_handle_flags(
    capsys,
) -> None:
    assert slurm_cli.main(["sbatch", "--wrap", "true"]) == 2
    assert "not available through computeMCP-slurm" in capsys.readouterr().err
    assert slurm_cli.main(["srun", "true"]) == 2
    assert slurm_cli.main(["salloc"]) == 2
    # The read-only shim parser never gains a data-handle option.
    parser_help = slurm_cli.build_shim_parser().format_help()
    assert "--data-handle" not in parser_help
    assert slurm_cli.main(["sinfo", f"--data-handle={H_A}"]) == 2


def test_data_handles_are_not_override_or_preset_lock_fields() -> None:
    with pytest.raises(slurm_cli.InterfaceError):
        slurm_cli.build_plan_body(overrides={"data_handles": [H_A]})
    assert "data_handles" not in presets.PRESET_LOCK_PATHS
    assert "data_handles" not in presets.PRESET_OVERRIDE_KEY_TO_LOCK_PATH


# ---------------------------------------------------------------------------
# Policy / alias forwarding, digests and summaries
# ---------------------------------------------------------------------------


def test_plan_carries_handles_and_digests_react_only_to_selection() -> None:
    _cfg, snap = _snapshot()
    base = PlanInput(
        principal="A", target="site", queue="q1", environment="dev"
    )
    plan_none = resolve_effective_plan(snap, base, mode="submit")
    plan_empty = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[],
        ),
        mode="submit",
    )
    assert plan_none.data_handles == ()
    assert plan_none.data_mounts == ()
    assert plan_none.data_plan_digest is None
    assert plan_none.intent_digest == plan_empty.intent_digest
    assert plan_none.plan_digest == plan_empty.plan_digest
    assert "data_handles" not in plan_summary(plan_none)

    plan_a = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A],
        ),
        mode="submit",
    )
    plan_b = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_B],
        ),
        mode="submit",
    )
    plan_a_sorted = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A],
        ),
        mode="submit",
    )
    assert plan_a.data_handles == (H_A,)
    assert plan_a.intent_digest != plan_none.intent_digest
    assert plan_a.plan_digest != plan_none.plan_digest
    assert plan_a.deployment_digest != plan_none.deployment_digest
    assert plan_a.plan_digest != plan_b.plan_digest
    assert plan_a.intent_digest != plan_b.intent_digest
    assert plan_a.intent_digest == plan_a_sorted.intent_digest
    assert plan_a.plan_digest == plan_a_sorted.plan_digest
    assert plan_summary(plan_a)["data_handles"] == [H_A]

    plan_two = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_B, H_A],
        ),
        mode="submit",
    )
    plan_two_reordered = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A, H_B],
        ),
        mode="submit",
    )
    assert plan_two.data_handles == (H_A, H_B)
    assert plan_two.plan_digest == plan_two_reordered.plan_digest
    assert plan_two.intent_digest == plan_two_reordered.intent_digest


def test_plan_data_plan_evidence_changes_digest_and_summary() -> None:
    _cfg, snap = _snapshot()
    mount_plan = _mount_plan(
        [H_B, H_A], access="rw", shared=True, audience=("A", "B")
    )
    request = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        data_handles=[H_B, H_A],
        data_plan=mount_plan,
    )
    plan = resolve_effective_plan(snap, request, mode="submit")
    assert plan.data_handles == (H_A, H_B)
    assert plan.data_plan_digest == mount_plan.digest
    assert plan.data_audience == ("A", "B")
    assert [dict(item)["handle"] for item in plan.data_mounts] == [H_A, H_B]
    summary = plan_summary(plan)
    assert summary["data_handles"] == [H_A, H_B]
    assert summary["data_plan_digest"] == mount_plan.digest
    assert summary["data_audience"] == ["A", "B"]
    assert summary["data_mounts"][0]["access"] == "rw"
    assert summary["data_mounts"][0]["availability"] == "unchecked"

    handles_only = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A, H_B],
        ),
        mode="submit",
    )
    assert plan.intent_digest == handles_only.intent_digest
    assert plan.plan_digest != handles_only.plan_digest
    assert plan.deployment_digest != handles_only.deployment_digest

    # A grant revision change with the same handles keeps the shared digest
    # (client-independent facts) while the frozen mount evidence changes.
    revised = _mount_plan(
        [H_A, H_B], access="rw", shared=True, audience=("A", "B"), grant_revision=2
    )
    assert revised.digest == mount_plan.digest
    revised_plan = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A, H_B],
            data_plan=revised,
        ),
        mode="submit",
    )
    assert revised_plan.plan_digest == plan.plan_digest
    assert revised_plan.deployment_digest == plan.deployment_digest
    assert revised_plan.data_plan_digest == plan.data_plan_digest == mount_plan.digest
    assert [dict(item)["grant_revision"] for item in revised_plan.data_mounts] == [2, 2]
    assert [dict(item)["resource_revision"] for item in revised_plan.data_mounts] == [
        1,
        1,
    ]

    # A resource revision change alters the shared digest and frozen plan.
    resource_revised = _mount_plan(
        [H_A, H_B],
        access="rw",
        shared=True,
        audience=("A", "B"),
        resource_revision=2,
    )
    assert resource_revised.digest != mount_plan.digest
    resource_revised_plan = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A, H_B],
            data_plan=resource_revised,
        ),
        mode="submit",
    )
    assert resource_revised_plan.plan_digest != plan.plan_digest
    assert resource_revised_plan.deployment_digest != plan.deployment_digest

    # Private plans retain grant revision in the digest and frozen plan.
    private_base = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A, H_B],
            data_plan=_mount_plan([H_A, H_B], access="rw"),
        ),
        mode="submit",
    )
    private_revised = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="site",
            queue="q1",
            environment="dev",
            data_handles=[H_A, H_B],
            data_plan=_mount_plan([H_A, H_B], access="rw", grant_revision=2),
        ),
        mode="submit",
    )
    assert private_revised.plan_digest != private_base.plan_digest
    assert private_revised.deployment_digest != private_base.deployment_digest

    mismatch = _mount_plan([H_A])
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            snap,
            PlanInput(
                principal="A",
                target="site",
                queue="q1",
                environment="dev",
                data_handles=[H_A, H_B],
                data_plan=mismatch,
            ),
            mode="submit",
        )
    assert excinfo.value.code == "invalid_request"


def test_alias_resolution_preserves_handles_and_preset_locks() -> None:
    policy = _alias_policy()
    _cfg, snap = _snapshot(policy=policy)
    plain = resolve_effective_plan(
        snap,
        PlanInput(principal="A", target="short", request_id="alias-plain"),
        mode="submit",
    )
    with_handles = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="short",
            request_id="alias-handles",
            data_handles=[H_B, H_A],
            data_plan=_mount_plan([H_A, H_B]),
        ),
        mode="submit",
    )
    assert plain.preset_alias == with_handles.preset_alias == "short"
    assert plain.preset_lock_digest == with_handles.preset_lock_digest
    assert plain.preset_parent_chain == with_handles.preset_parent_chain
    assert with_handles.data_handles == (H_A, H_B)
    assert with_handles.data_plan_digest == _mount_plan([H_A, H_B]).digest
    assert with_handles.intent_digest != plain.intent_digest
    assert with_handles.plan_digest != plain.plan_digest
    assert with_handles.deployment_digest != plain.deployment_digest
    assert plan_summary(with_handles)["preset"] == "short"
    assert plan_summary(plain)["preset"] == "short"
    # No implicit selection from the preset itself.
    assert plain.data_handles == ()
    assert "data_handles" not in plan_summary(plain)


def test_shared_data_audience_excludes_admin_and_filters_queue_environment() -> None:
    raw = v2_raw()
    raw["clients"]["B"]["access"]["site"]["queues"]["q1"]["shared-use"] = True
    raw["clients"]["C"]["access"]["site"]["queues"]["q1"]["shared-use"] = True
    raw["clients"]["D"] = {
        "token": "secret-d",
        "access": {
            "site": {
                "max-jobs": 1,
                "queues": {
                    "q1": {
                        "environments": ["dev"],
                        "max-jobs": 1,
                        "shared-use": True,
                    },
                    "q2": {
                        "environments": ["dev"],
                        "max-jobs": 1,
                        "shared-use": True,
                    },
                },
            }
        },
    }
    raw["clients"]["ADMIN"] = {
        "token": "secret-admin",
        "admin": True,
        "access": {"site": {"max-jobs": 1}},
    }
    cfg, snap = _snapshot(raw=raw)
    # A and B share q1/dev; C only has q1/dev (yes) and D q1/dev; ADMIN is
    # excluded even though the synthesized admin policy has all queue grants.
    assert shared_data_audience(snap, "site", "q1", "dev") == (
        "A",
        "B",
        "C",
        "D",
    )
    assert shared_data_audience(cfg, "site", "q1", "bench") == ("A",)
    assert shared_data_audience(snap, "site", "q2", "dev") == ("D",)
    raw_q2 = raw
    raw_q2["clients"]["C"]["access"]["site"]["queues"]["q2"]["shared-use"] = True
    cfg2, snap2 = _snapshot(raw=raw_q2)
    assert shared_data_audience(snap2, "site", "q2", "dev") == ("C", "D")
    assert shared_data_audience(snap, "missing", "q1", "dev") == ()
    with pytest.raises(PolicyError):
        shared_data_audience(object(), "site", "q1", "dev")


def test_data_handles_rejected_for_scheduler_test_mode() -> None:
    _cfg, snap = _snapshot()
    request = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        data_handles=[H_A],
    )
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(snap, request, mode="test")
    assert excinfo.value.code == "invalid_request"


# ---------------------------------------------------------------------------
# Durable record schema 6, idempotency and shared selection helpers
# ---------------------------------------------------------------------------


def test_job_record_v6_round_trip_and_old_schema_compatibility() -> None:
    plan = _mount_plan([H_B, H_A], shared=True, audience=("A", "B"))
    record = _managed_record(
        schema_version=6,
        data_handles=(H_A, H_B),
        data_mounts=tuple(_record_mounts(plan)),
        data_audience=("A", "B"),
        data_plan_digest=plan.digest,
        data_attached_clients=("A",),
        data_activated_at=12.5,
    )
    payload = record.to_dict()
    assert payload["schema_version"] == 6
    assert payload["data_handles"] == [H_A, H_B]
    assert payload["data_mounts"][0]["handle"] == H_A
    assert payload["data_plan_digest"] == plan.digest
    reloaded = JobRecord.from_dict(payload)
    assert reloaded.to_dict() == payload
    assert reloaded.data_handles == (H_A, H_B)
    assert reloaded.data_attached_clients == ("A",)
    model = load_record_model(payload)
    assert isinstance(model, JobRecordV6)
    assert dump_record_model(model)["data_handles"] == [H_A, H_B]
    assert load_record_model(dump_record_model(model)) == model

    # Old schema 3/4/5 records stay readable with empty defaults.
    plain = _managed_record(schema_version=3)
    v3_model = load_record_model(plain.to_dict())
    assert isinstance(v3_model, JobRecordV3)
    assert list(v3_model.data_handles) == []
    assert list(v3_model.data_mounts) == []

    preset_record = _managed_record(
        schema_version=4,
        selector="short",
        preset_alias="short",
        preset_binding_digest=DIGEST_1,
        preset_lock_digest=DIGEST_2,
        preset_parent_chain=("short",),
        requested_selectors={"target": {"named": "short"}},
    )
    v4_model = load_record_model(preset_record.to_dict())
    assert isinstance(v4_model, JobRecordV4)
    assert list(v4_model.data_handles) == []
    assert JobRecord.from_dict(preset_record.to_dict()).to_dict() == preset_record.to_dict()

    headless = _managed_record(
        schema_version=5,
        run_mode="headless",
        run_command=("echo", "hi"),
        workspace_scope="private",
        workspace_mode="rw",
        workspace_dir="/tmp/workspace",
    )
    v5_model = load_record_model(headless.to_dict())
    assert isinstance(v5_model, JobRecordV5)
    assert list(v5_model.data_handles) == []


def test_record_validation_rejects_inconsistent_data_fields() -> None:
    plan = _mount_plan([H_A])
    base = _managed_record(
        schema_version=6,
        data_handles=(H_A,),
        data_mounts=tuple(_record_mounts(plan)),
        data_plan_digest=plan.digest,
    ).to_dict()
    bad = copy.deepcopy(base)
    bad["data_handles"] = [H_A, H_B]
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad)
    bad = copy.deepcopy(base)
    bad["data_mounts"][0]["extra"] = "no"
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad)
    bad = copy.deepcopy(base)
    bad["data_mounts"][0]["access"] = "wo"
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad)
    bad = copy.deepcopy(base)
    bad["schema_version"] = 3
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad)
    with pytest.raises(Exception):
        load_record_model(bad)
    bad = copy.deepcopy(base)
    bad["data_plan_digest"] = "not-a-digest"
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad)


def test_shared_data_selection_matching_and_attach_ledger() -> None:
    old = _managed_record(schema_version=3, kind="shared", shared=True)
    assert jobs.shared_data_selection_matches(old, [], None)
    assert jobs.shared_data_selection_matches(old, None, None)
    assert not jobs.shared_data_selection_matches(old, [H_A], None)

    plan = _mount_plan([H_A, H_B], shared=True, audience=("A", "B"))
    record = _managed_record(
        schema_version=6,
        kind="shared",
        shared=True,
        data_handles=(H_A, H_B),
        data_mounts=tuple(_record_mounts(plan)),
        data_audience=("A", "B"),
        data_plan_digest=plan.digest,
    )
    assert jobs.shared_data_selection_matches(
        record, [H_B, H_A], plan.digest
    )
    assert not jobs.shared_data_selection_matches(
        record, [H_B, H_A], DIGEST_1
    )
    assert not jobs.shared_data_selection_matches(record, [H_A], plan.digest)
    assert not jobs.shared_data_selection_matches(record, [], None)
    assert not jobs.shared_data_selection_matches(
        record, ["not-a-handle"], plan.digest
    )

    attached = jobs.record_shared_attach(old, "bob")
    assert attached.schema_version == 6
    assert attached.data_attached_clients == ("bob",)
    assert jobs.shared_client_attached(attached, "bob")
    assert jobs.record_shared_attach(attached, "bob") is attached
    both = jobs.record_shared_attach(attached, "alice")
    assert both.data_attached_clients == ("alice", "bob")
    with pytest.raises(jobs.JobError):
        jobs.record_shared_attach(old, "")


def test_submission_idempotency_compares_handles_and_plan_digest(tmp_path) -> None:
    _cfg, snap = _snapshot()
    store = JobStore(tmp_path / "state")
    plan = _mount_plan([H_A, H_B])

    def reserve(handles: list[str], data_plan: DataMountPlan, request_id: str = "req-data"):
        request = PlanInput(
            principal="A",
            target="site",
            kind="private",
            queue="q1",
            environment="dev",
            request_id=request_id,
            data_handles=handles,
            data_plan=data_plan,
        )
        resolved = resolve_effective_plan(snap, request, mode="submit")
        return store.reserve_intent(
            snap,
            request,
            resolved,
            now=1000.0,
            settings_factory=_settings_factory,
        )

    first = reserve([H_B, H_A], plan)
    assert first.status == "reserved"
    record = first.record
    assert record is not None
    assert record.schema_version == 6
    assert record.data_handles == (H_A, H_B)
    assert record.data_plan_digest == plan.digest
    assert [dict(item) for item in record.data_mounts] == _record_mounts(plan)
    assert record.deployment_identity["data_handles"] == [H_A, H_B]
    assert record.deployment_identity["data_plan_digest"] == plan.digest
    assert record.to_dict() == store.load_record(record.job_id).to_dict()

    # Reordered identical handles are the same normalized selection.
    replay = reserve([H_A, H_B], plan)
    assert replay.status == "replay"
    assert replay.record is not None
    assert replay.record.job_id == record.job_id

    # Same request id with different handles conflicts.
    other_plan = _mount_plan([H_B])
    conflict = reserve([H_B], other_plan)
    assert conflict.status == "conflict"
    assert conflict.code == "request_id_conflict"

    # Same handles but a changed grant revision (different plan digest) conflicts.
    revised_plan = _mount_plan([H_A, H_B], grant_revision=2)
    revised = reserve([H_B, H_A], revised_plan)
    assert revised.status == "conflict"
    assert revised.code == "request_id_conflict"

    # No duplicate job records were created and empty selection stays distinct.
    assert len(store.scan()) == 1
    empty = _mount_plan([])
    empty_res = reserve([], empty, request_id="req-empty")
    assert empty_res.status == "reserved"
    empty_record = empty_res.record
    assert empty_record is not None
    assert empty_record.schema_version == 3
    assert empty_record.data_handles == ()
    assert empty_record.data_plan_digest is None
    assert jobs.shared_data_selection_matches(empty_record, [], None)
    assert not jobs.shared_data_selection_matches(empty_record, [H_A], plan.digest)


# ---------------------------------------------------------------------------
# Strict HTTP request / response schema boundaries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "model",
    [TargetSharedRequest, TargetSbatchRequest, PreviewRequest],
)
def test_gateway_request_models_accept_sorted_data_handles(model) -> None:
    parsed = model.model_validate({"data_handles": [H_B, H_A]})
    assert parsed.data_handles == [H_A, H_B]
    assert model.model_validate({"data_handles": None}).data_handles is None
    assert model.model_validate({"data_handles": []}).data_handles is None
    shared_preview = PreviewRequest.model_validate(
        {"kind": "shared", "data_handles": [H_A]}
    )
    assert shared_preview.data_handles == [H_A]
    assert shared_preview.kind == "shared"


@pytest.mark.parametrize(
    "model",
    [TargetSharedRequest, TargetSbatchRequest, PreviewRequest],
)
@pytest.mark.parametrize(
    "bad",
    [
        H_A,
        4,
        True,
        ("data_" + "a" * 16,),
        [H_A, H_A],
        ["data_bad"],
        ["", H_A],
        [H_A, 5],
        [f"data_{index:016d}" for index in range(MAX_DATA_HANDLES + 1)],
        {"handles": [H_A]},
    ],
)
def test_gateway_request_models_reject_invalid_data_handles(model, bad) -> None:
    with pytest.raises(ValidationError):
        model.model_validate({"data_handles": bad})


def test_gateway_request_models_still_reject_unknown_fields() -> None:
    for model in (TargetSharedRequest, TargetSbatchRequest, PreviewRequest):
        with pytest.raises(ValidationError):
            model.model_validate(
                {
                    "data_handles": [H_A],
                    "raw_mounts": [{"source": "/x"}],
                }
            )
        with pytest.raises(ValidationError):
            model.model_validate({"data_handle": H_A})


def test_job_view_response_models_data_selection_fields() -> None:
    payload = {
        "job_id": "job-" + "a" * 32,
        "state": "ready",
        "data_handles": [H_A],
        "data_mounts": [
            {
                "handle": H_A,
                "grant_id": _grant_id(H_A),
                "native_path": "/project/" + H_A,
                "mount_path": "/project/" + H_A,
                "access": "ro",
                "resource_revision": 1,
                "grant_revision": 1,
                "availability": "unchecked",
            }
        ],
    }
    view = parse_response(JobView, payload)
    assert view.data_handles == [H_A]
    assert view.data_mounts[0].mount_path == "/project/" + H_A
    assert view.data_mounts[0].availability == "unchecked"
    minimal = parse_response(JobView, {"job_id": "job-" + "a" * 32, "state": "ready"})
    assert minimal.data_handles == []
    assert minimal.data_mounts == []
    for code in (
        "data_not_found",
        "data_access_denied",
        "data_grant_revoked",
        "data_source_missing",
        "shared_data_access_conflict",
        "mount_path_conflict",
        "invalid_cursor",
    ):
        assert code in GATEWAY_ERROR_CODES


def test_data_access_selection_matches_plan_contract(tmp_path) -> None:
    # Sanity-check the P0/P1 contract symbols consumed by the policy/record code.
    service = DataAccessService(tmp_path / "state")
    empty = service.authorize_job_selection(
        client="A", target="site", handles=[], shared=True, audience=("A", "B")
    )
    assert empty.handles == ()
    assert empty.mounts == ()
    assert empty.shared is True
    assert empty.audience == ("A", "B")
    assert empty.digest.startswith("sha256:")


def test_shared_plan_digest_is_client_independent_and_private_revision_sensitive():
    from compute_mcp.data_access import DataAccessService

    handle = "data_" + "s" * 16
    spec_a = DataMountSpec(
        handle=handle,
        grant_id="dgrant_" + "a" * 20,
        native_path="/shared/data",
        mount_path="/shared/data",
        access="ro",
        resource_revision=1,
        grant_revision=1,
    )
    spec_b = DataMountSpec(
        handle=handle,
        grant_id="dgrant_" + "b" * 20,
        native_path="/shared/data",
        mount_path="/shared/data",
        access="ro",
        resource_revision=1,
        grant_revision=4,
    )
    shared_a = compute_digest(
        handles=(handle,),
        mounts=(spec_a,),
        shared=True,
        audience=("alice", "bob"),
    )
    shared_b = compute_digest(
        handles=(handle,),
        mounts=(spec_b,),
        shared=True,
        audience=("alice", "bob"),
    )
    assert shared_a == shared_b
    # A different effective shared mode or audience still changes the digest.
    spec_rw = spec_a.model_copy(update={"access": "rw"})
    assert compute_digest(
        handles=(handle,),
        mounts=(spec_rw,),
        shared=True,
        audience=("alice", "bob"),
    ) != shared_a
    assert compute_digest(
        handles=(handle,),
        mounts=(spec_a,),
        shared=True,
        audience=("alice",),
    ) != shared_a
    # Private plans retain grant identity/revision in the digest.
    private_a = compute_digest(
        handles=(handle,), mounts=(spec_a,), shared=False
    )
    private_b = compute_digest(
        handles=(handle,), mounts=(spec_b,), shared=False
    )
    assert private_a != private_b

    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as tmp:
        service = DataAccessService(Path(tmp) / "state")
        service.sync_clients(["alice", "bob"])
        ga = service.create_grant(
            actor="admin",
            target="site",
            path="/shared/data",
            client="alice",
            access="rw",
        )
        gb = service.create_grant(
            actor="admin",
            target="site",
            path="/shared/data",
            client="bob",
            access="rw",
        )
        assert ga.grant_id != gb.grant_id
        plan_a = service.authorize_job_selection(
            client="alice",
            target="site",
            handles=[ga.resource_id],
            shared=True,
            audience=("alice", "bob"),
        )
        plan_b = service.authorize_job_selection(
            client="bob",
            target="site",
            handles=[gb.resource_id],
            shared=True,
            audience=("alice", "bob"),
        )
        assert plan_a.digest == plan_b.digest
        assert [m.access for m in plan_a.mounts] == ["rw"]
        assert plan_a.audience == plan_b.audience == ("alice", "bob")
        # Evidence remains per-client grant specific.
        evidence = {(e.client, e.handle): e.grant_id for e in plan_b.audience_grants}
        assert evidence[("alice", gb.resource_id)] == ga.grant_id
        assert evidence[("bob", gb.resource_id)] == gb.grant_id
        record = _managed_record(
            schema_version=6,
            kind="shared",
            data_handles=tuple(plan_a.handles),
            data_mounts=tuple(_record_mounts(plan_a)),
            data_audience=plan_a.audience,
            data_audience_grants=tuple(
                e.model_dump(mode="json") for e in plan_a.audience_grants
            ),
            data_plan_digest=plan_a.digest,
        )
        assert jobs.shared_data_selection_matches(
            record, [gb.resource_id], plan_b.digest
        )
        # A weaker audience grant changes the effective mode and digest.
        service.create_grant(
            actor="admin",
            target="site",
            path="/shared/data",
            client="bob",
            access="ro",
        )
        plan_ro = service.authorize_job_selection(
            client="alice",
            target="site",
            handles=[ga.resource_id],
            shared=True,
            audience=("alice", "bob"),
        )
        assert [m.access for m in plan_ro.mounts] == ["ro"]
        assert plan_ro.digest != plan_a.digest
        assert not jobs.shared_data_selection_matches(
            record, [ga.resource_id], plan_ro.digest
        )
