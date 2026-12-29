# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Schema-4 durable preset jobs, accounting, quota, dispatch and visibility.

The fixtures build frozen preset definitions/grants directly through
``compute_mcp.presets`` and attach them to a real config-v2 snapshot.  Alias
plans are resolved through the integrated policy resolver end-to-end; no
scheduler or network is touched.
"""

from __future__ import annotations

import asyncio
import copy
import json
import multiprocessing
from datetime import datetime
from types import SimpleNamespace

import pytest

from compute_mcp import jobs
from compute_mcp import presets as preset_mod
from compute_mcp import slurm_policy as SP
from compute_mcp.config import parse_config
from compute_mcp.jobs import (
    JobManager,
    JobRecord,
    JobRequest,
    JobStore,
    QuotaManager,
    RequestIdConflict,
    SubmissionUncertain,
    preset_job_record_authorized,
    usage_report,
)
from compute_mcp.presets import (
    PRESET_QUOTA_CODE,
    PresetDefinition,
    PresetGrant,
    ResolvedPresetPolicy,
    make_preset_binding,
    resolve_preset_definitions,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    effective_queue_max_jobs,
    resolve_effective_plan,
)
from test_jobs_v2 import v2_raw
from test_slurm_inspect_v2 import (
    StubTransport,
    make_service,
    managed_accounting,
    result,
)

_REAL_RESOLVE = resolve_effective_plan
STORAGE_ROOT = "/scratch/operator/computemcp"
_DEFAULT = object()


def _raw(
    *,
    a_max_jobs: int | None = None,
    ci_max_jobs: int = 2,
    q1_max_jobs: int | None = None,
    pool_max_active_jobs: int | None = None,
) -> dict:
    raw = copy.deepcopy(v2_raw())
    raw["clients"]["CI"] = {
        "token": "secret-ci",
        "access": {"site": {"max-jobs": ci_max_jobs}},
    }
    raw["clients"]["ADMIN"] = {
        "token": "secret-admin",
        "admin": True,
        "access": {"site": {"max-jobs": 2}},
    }
    if a_max_jobs is not None:
        raw["clients"]["A"]["access"]["site"]["max-jobs"] = a_max_jobs
    if q1_max_jobs is not None:
        raw["clients"]["A"]["access"]["site"]["queues"]["q1"][
            "max-jobs"
        ] = q1_max_jobs
    if pool_max_active_jobs is not None:
        raw["resource_pools"]["pool"]["max-active-jobs"] = (
            pool_max_active_jobs
        )
    return raw


def _preset_policy(
    *,
    short_max: int = 1,
    other_max: int = 1,
    quick_max: int = 1,
    ci_short_max: int | None = 1,
    ci_quick_max: int | None = None,
    include_short: bool = True,
    parent_time: int = 120,
    base_target: str = "site",
) -> ResolvedPresetPolicy:
    defs = {
        "rosi-base": PresetDefinition(
            alias="rosi-base",
            target=base_target,
            inherits=None,
            explicit_locks={
                "queue": "q1",
                "environment": "dev",
                "slurm.sbatch.time": parent_time,
            },
            source_path="presets.rosi-base",
        ),
        "other": PresetDefinition(
            alias="other",
            target=None,
            inherits="rosi-base",
            explicit_locks={
                "allocation.nodes": 1,
                "allocation.gpus-per-node": 1,
                "slurm.sbatch.time": 45,
            },
            source_path="presets.other",
        ),
        "quick": PresetDefinition(
            alias="quick",
            target=base_target,
            inherits=None,
            explicit_locks={"slurm.sbatch.time": 15},
            source_path="presets.quick",
        ),
    }
    if include_short:
        defs["short"] = PresetDefinition(
            alias="short",
            target=None,
            inherits="rosi-base",
            explicit_locks={
                "allocation.nodes": 1,
                "allocation.gpus-per-node": 1,
                "slurm.sbatch.time": 30,
            },
            source_path="presets.short",
        )
    resolved = resolve_preset_definitions(defs)
    grants: dict[tuple[str, str], PresetGrant] = {}

    def add(client_id: str, alias: str, max_jobs: int | None) -> None:
        if max_jobs is None or alias not in resolved:
            return
        grants[(client_id, alias)] = PresetGrant(
            client_id=client_id,
            alias=alias,
            max_jobs=max_jobs,
            source_path=f"clients.{client_id}.presets.{alias}",
        )

    add("A", "short", short_max)
    add("A", "other", other_max)
    add("A", "quick", quick_max)
    add("CI", "short", ci_short_max)
    add("CI", "quick", ci_quick_max)
    return ResolvedPresetPolicy(definitions=resolved, grants=grants)


def _snapshot(
    raw: dict | None = None,
    *,
    policy: ResolvedPresetPolicy | None | object = _DEFAULT,
    revision: str | None = None,
    presets_absent: bool = False,
):
    cfg = parse_config(raw if raw is not None else _raw())
    snap = cfg.policy_snapshot
    assert snap is not None
    if not presets_absent:
        if policy is _DEFAULT:
            policy = _preset_policy()
        if policy is not None:
            snap = copy.copy(snap)
            object.__setattr__(snap, "presets", policy)
    if revision is not None:
        snap = copy.copy(snap)
        object.__setattr__(snap, "revision", revision)
    return cfg, snap


def _alias_request(
    principal: str,
    alias: str,
    request_id: str,
    *,
    queue: str | None = None,
    environment: str | None = None,
    walltime: str | None = None,
) -> PlanInput:
    return PlanInput(
        principal=principal,
        target=alias,
        kind="private",
        queue=queue,
        environment=environment,
        walltime=walltime,
        request_id=request_id,
    )


def _alias_plan(snapshot, principal, alias, request_id, **kwargs):
    request = _alias_request(principal, alias, request_id, **kwargs)
    plan = _REAL_RESOLVE(snapshot, request, mode="submit")
    return request, plan


@pytest.fixture
def alias_resolver():
    # The integrated resolver handles alias selectors natively; the fixture is
    # retained for test signatures and returns the real resolver entry point.
    return _REAL_RESOLVE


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


class _Scheduler:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.submit_calls = 0
        self._next = 1000
        self.states: dict[str, str] = {}

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        if self.fail:
            raise RuntimeError("ambiguous submit")
        self._next += 1
        slurm_id = str(self._next)
        self.states[slurm_id] = "PENDING"
        return slurm_id

    def query(self, record_or_id) -> str | None:
        sid = (
            record_or_id.slurm_job_id
            if isinstance(record_or_id, JobRecord)
            else str(record_or_id)
        )
        return self.states.get(str(sid))

    def cancel(self, record_or_id) -> None:
        sid = (
            record_or_id.slurm_job_id
            if isinstance(record_or_id, JobRecord)
            else str(record_or_id)
        )
        self.states[str(sid)] = "CANCELLED"

    def find_by_token(self, token: str) -> str | None:
        return None


def _manager(store: JobStore, scheduler: _Scheduler | None = None):
    scheduler = scheduler or _Scheduler()
    manager = JobManager(
        store,
        scheduler,
        QuotaManager({}, default_limit=100),
        clock=lambda: 1000.0,
    )
    return manager, scheduler


# ---------------------------------------------------------------------------
# Schema 4 round-trip and old-reader fail-closed
# ---------------------------------------------------------------------------


def test_schema4_roundtrip_restart_old_reader_and_malformed_rejected(
    tmp_path, alias_resolver
):
    _cfg, snapshot = _snapshot()
    store = JobStore(tmp_path / "state")
    req, plan = _alias_plan(snapshot, "CI", "short", "s4-roundtrip")
    admission = store.reserve_intent(
        snapshot,
        req,
        plan,
        now=1000.0,
        settings_factory=_settings_factory,
    )
    assert admission.status == "reserved"
    record = admission.record
    assert record is not None
    binding = make_preset_binding(
        snapshot.presets.definitions["short"]
    )
    assert record.schema_version == 4
    assert record.target == "site"
    assert record.selector == record.preset_alias == "short"
    assert record.preset_binding_digest == binding.binding_digest
    assert record.preset_lock_digest == binding.lock_digest
    assert record.preset_parent_chain == binding.parent_chain == (
        "rosi-base",
        "short",
    )
    assert record.requested_selectors["target"] == {"named": "short"}
    assert record.parameters == {}
    assert record.has_managed_binding is True
    assert record.charged is True

    payload = record.to_dict()
    assert payload["schema_version"] == 4
    assert payload["selector"] == "short"
    assert payload["preset_parent_chain"] == ["rosi-base", "short"]
    # Older readers accept only schema 1..3 and therefore fail closed on 4.
    assert payload["schema_version"] not in (1, 2, 3)
    assert 4 in jobs.SUPPORTED_JOB_SCHEMA_VERSIONS

    restarted = JobStore(tmp_path / "state")
    loaded = restarted.load_record(record.job_id)
    assert loaded.to_dict() == payload
    assert loaded.selector == "short"
    assert loaded.preset_binding_digest == binding.binding_digest
    assert loaded.has_managed_binding is True

    # A legacy schema-3 record stays direct and never gains preset fields.
    direct = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="direct-s3",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=3,
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity={"deployment_id": "site/queues/q1/environments/dev"},
        recipe_build_revision="sha256:recipe",
        intent_digest="sha256:intent",
        plan_digest="sha256:plan",
        policy_revision="sha256:rev",
    )
    assert direct.selector is None
    assert direct.preset_alias is None
    assert direct.preset_parent_chain == ()
    assert direct.to_dict()["selector"] is None
    assert direct.to_dict()["preset_parent_chain"] == []
    assert JobRecord.from_dict(direct.to_dict()).to_dict() == direct.to_dict()

    # Invalid/missing schema-4 provenance and preset fields on old schemas fail.
    for field_name, bad_value in (
        ("selector", None),
        ("selector", "other"),
        ("preset_alias", None),
        ("preset_binding_digest", "sha256:short"),
        ("preset_lock_digest", None),
        ("preset_parent_chain", []),
        ("preset_parent_chain", ["short", "not-last"]),
    ):
        bad = copy.deepcopy(payload)
        bad[field_name] = bad_value
        with pytest.raises(jobs.JobError):
            JobRecord.from_dict(bad)
    for field_name in (
        "selector",
        "preset_alias",
        "preset_binding_digest",
        "preset_lock_digest",
    ):
        missing = copy.deepcopy(payload)
        missing.pop(field_name)
        with pytest.raises(jobs.JobError):
            JobRecord.from_dict(missing)
    missing_chain = copy.deepcopy(payload)
    missing_chain.pop("preset_parent_chain")
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(missing_chain)
    old_with_preset = direct.to_dict()
    old_with_preset["selector"] = "short"
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(old_with_preset)
    bad_parameters = copy.deepcopy(payload)
    bad_parameters["parameters"] = {"wrap": "true"}
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad_parameters)
    # Schema 7 is the current readable placement-override record schema;
    # schema 8 is still an unsupported future version and must fail closed.
    current = copy.deepcopy(payload)
    current["schema_version"] = 7
    assert JobRecord.from_dict(current).schema_version == 7
    future = copy.deepcopy(payload)
    future["schema_version"] = 8
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(future)
    with pytest.raises(jobs.JobError):
        JobRequest(
            client_id="A",
            target="site",
            request_id="bad-selector-only",
            selector="short",
        )


def test_direct_schema3_and_no_preset_usage_unchanged(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(SP, "resolve_effective_plan", _REAL_RESOLVE)
    _cfg, snapshot = _snapshot(presets_absent=True)
    manager, scheduler = _manager(JobStore(tmp_path / "state"))
    req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        request_id="direct-no-preset",
    )
    plan = _REAL_RESOLVE(snapshot, req, mode="submit")
    record = asyncio.run(
        manager.submit_managed(
            plan, req, snapshot, settings_factory=_settings_factory
        )
    )
    assert record.schema_version == 3
    assert record.selector is None
    assert record.preset_alias is None
    assert record.preset_parent_chain == ()
    assert scheduler.submit_calls == 1
    report = usage_report(snapshot, manager.store.scan(), "A", "site")
    assert set(report) == {"target", "queues", "environments"}
    assert "preset_slots" not in report
    # Direct request signatures retain the exact legacy JSON shape.
    signature = json.loads(jobs._record_signature(record))
    assert "selector" not in signature
    assert "preset_binding_digest" not in signature


# ---------------------------------------------------------------------------
# Alias-only fixed pair, accounting and quota
# ---------------------------------------------------------------------------


def test_alias_only_fixed_pair_reserves_without_direct_queue_grant(
    tmp_path, alias_resolver
):
    _cfg, snapshot = _snapshot()
    client_policy = snapshot.clients["CI"]
    assert client_policy.access["site"].queues == {}
    assert effective_queue_max_jobs(client_policy, "site", "q1") == 0
    store = JobStore(tmp_path / "state")
    manager, scheduler = _manager(store)
    req, plan = _alias_plan(snapshot, "CI", "short", "fixed-alias")
    record = asyncio.run(
        manager.submit_managed(
            plan, req, snapshot, settings_factory=_settings_factory
        )
    )
    assert scheduler.submit_calls == 1
    assert record.schema_version == 4
    assert record.target == "site"
    assert record.queue == "q1"
    assert record.environment == "dev"
    assert record.has_managed_binding is True
    report = usage_report(snapshot, store.scan(), "CI", "site")
    assert report["target"]["used"] == 1
    # No direct queue entry: the report never fabricates zero queue slots.
    assert report["queues"] == {}
    slots = report["preset_slots"]
    assert set(slots) == {"short"}
    assert slots["short"] == {
        "alias": "short",
        "max_jobs": 1,
        "used": 1,
        "remaining": 0,
    }
    # Ungranted parent/base alias is never exposed.
    assert "rosi-base" not in slots


def test_alias_grant_physical_scopes_pool_and_terminal_release_once(
    tmp_path, alias_resolver
):
    # CI alias-only grant 1, anchor 4: second short job is preset quota.
    _cfg, snapshot = _snapshot(_raw(ci_max_jobs=4), policy=_preset_policy(short_max=2, ci_short_max=1))
    store = JobStore(tmp_path / "quota-state")
    req1, plan1 = _alias_plan(snapshot, "CI", "short", "ci-short-1")
    first = store.reserve_intent(
        snapshot, req1, plan1, now=1000.0, settings_factory=_settings_factory
    )
    assert first.status == "reserved"
    req2, plan2 = _alias_plan(snapshot, "CI", "short", "ci-short-2")
    denied = store.reserve_intent(
        snapshot, req2, plan2, now=1001.0, settings_factory=_settings_factory
    )
    assert denied.status == "denied"
    assert denied.code == PRESET_QUOTA_CODE == "preset_quota_exceeded"
    assert len(store.scan()) == 1

    # Terminal release happens once and frees both physical and alias slots.
    terminal = store.record_terminal(first.record.job_id, "done", now=1002.0)
    assert terminal.state == jobs.TERMINAL and terminal.charged is False
    again = store.record_terminal(first.record.job_id, "done", now=1003.0)
    assert again.charged is False
    slots = usage_report(snapshot, store.scan(), "CI", "site")["preset_slots"]
    assert slots["short"]["used"] == 0 and slots["short"]["remaining"] == 1
    readmitted = store.reserve_intent(
        snapshot, req2, plan2, now=1004.0, settings_factory=_settings_factory
    )
    assert readmitted.status == "reserved"

    # Two aliases and direct access share the physical target budget: anchor 1
    # means short + other cannot coexist nor can a direct job join.
    policy = _preset_policy(short_max=1, other_max=1, quick_max=1)
    _cfg2, snap_tight = _snapshot(_raw(a_max_jobs=1), policy=policy)
    tight_store = JobStore(tmp_path / "tight-target")
    req_a, plan_a = _alias_plan(snap_tight, "A", "short", "a-short")
    adm_a = tight_store.reserve_intent(
        snap_tight, req_a, plan_a, now=1100.0, settings_factory=_settings_factory
    )
    assert adm_a.status == "reserved"
    req_o, plan_o = _alias_plan(snap_tight, "A", "other", "a-other")
    adm_o = tight_store.reserve_intent(
        snap_tight, req_o, plan_o, now=1101.0, settings_factory=_settings_factory
    )
    assert adm_o.status == "denied"
    assert adm_o.code == "job_limit_exceeded"
    direct_req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        request_id="a-direct",
    )
    direct_plan = _REAL_RESOLVE(snap_tight, direct_req, mode="submit")
    adm_d = tight_store.reserve_intent(
        snap_tight,
        direct_req,
        direct_plan,
        now=1102.0,
        settings_factory=_settings_factory,
    )
    assert adm_d.status == "denied"
    assert adm_d.code == "job_limit_exceeded"

    # Pool accounting stays physical (one pool slot covers all aliases).
    _cfg3, snap_pool = _snapshot(
        _raw(
            ci_max_jobs=4,
            pool_max_active_jobs=1,
        ),
        policy=_preset_policy(ci_short_max=2),
    )
    pool_store = JobStore(tmp_path / "pool-alias")
    p_req1, p_plan1 = _alias_plan(snap_pool, "CI", "short", "pool-1")
    p_adm1 = pool_store.reserve_intent(
        snap_pool, p_req1, p_plan1, now=1200.0, settings_factory=_settings_factory
    )
    assert p_adm1.status == "reserved"
    p_req2, p_plan2 = _alias_plan(snap_pool, "CI", "short", "pool-2")
    p_adm2 = pool_store.reserve_intent(
        snap_pool, p_req2, p_plan2, now=1201.0, settings_factory=_settings_factory
    )
    assert p_adm2.status == "denied"
    assert p_adm2.code == "pool_quota_exceeded"


def test_open_alias_requires_direct_pair_and_uses_direct_queue_cap(
    tmp_path, alias_resolver
):
    policy = _preset_policy(quick_max=2, ci_quick_max=1)
    _cfg, snapshot = _snapshot(
        _raw(a_max_jobs=3, q1_max_jobs=1), policy=policy
    )
    # Open alias for alias-only CI has no direct queue grant -> denied.
    # A's authorized plan is replayed for CI only to exercise admission's
    # fresh-resolution denial without producing a record.
    _a_req, a_plan = _alias_plan(
        snapshot,
        "A",
        "quick",
        "ci-open",
        queue="q1",
        environment="dev",
        walltime="00:15:00",
    )
    ci_plan = copy.copy(a_plan)
    object.__setattr__(ci_plan, "principal", "CI")
    ci_req = _alias_request(
        "CI",
        "quick",
        "ci-open",
        queue="q1",
        environment="dev",
        walltime="00:15:00",
    )
    ci_store = JobStore(tmp_path / "ci-open")
    ci_adm = ci_store.reserve_intent(
        snapshot, ci_req, ci_plan, now=1000.0, settings_factory=_settings_factory
    )
    assert ci_adm.status == "denied"
    assert ci_adm.code == "not_found"
    assert ci_store.scan() == []

    # A's open alias uses the direct q1 queue cap shared with direct jobs.
    store = JobStore(tmp_path / "open-cap")
    direct_req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        request_id="direct-q1",
    )
    direct_plan = _REAL_RESOLVE(snapshot, direct_req, mode="submit")
    assert (
        store.reserve_intent(
            snapshot,
            direct_req,
            direct_plan,
            now=1000.0,
            settings_factory=_settings_factory,
        ).status
        == "reserved"
    )
    quick_req, quick_plan = _alias_plan(
        snapshot,
        "A",
        "quick",
        "a-open",
        queue="q1",
        environment="dev",
        walltime="00:15:00",
    )
    denied = store.reserve_intent(
        snapshot,
        quick_req,
        quick_plan,
        now=1001.0,
        settings_factory=_settings_factory,
    )
    assert denied.status == "denied"
    assert denied.code == "queue_quota_exceeded"


def test_alias_usage_report_counts_active_states_and_hides_ungranted(
    tmp_path, alias_resolver
):
    _cfg, snapshot = _snapshot(
        _raw(ci_max_jobs=4),
        policy=_preset_policy(short_max=2, other_max=2, quick_max=2, ci_short_max=4, ci_quick_max=2),
    )
    store = JobStore(tmp_path / "usage")
    # Two active CI short jobs in counted states, one terminal, one direct CI
    # record cannot be created (CI has no direct queue) so seed a direct A job.
    for index, state in enumerate(
        (jobs.SUBMITTING, jobs.SUBMISSION_UNKNOWN, jobs.PENDING)
    ):
        req, plan = _alias_plan(snapshot, "CI", "short", f"ci-u-{index}")
        adm = store.reserve_intent(
            snapshot,
            req,
            plan,
            now=1000.0 + index,
            settings_factory=_settings_factory,
        )
        assert adm.status == "reserved"
        if state != jobs.SUBMITTING:
            if state == jobs.PENDING:
                store.record_ack(adm.record.job_id, str(200 + index), now=1002.0)
            else:
                store.record_uncertain(adm.record.job_id, now=1002.0)
    req_done, plan_done = _alias_plan(snapshot, "CI", "short", "ci-u-done")
    adm_done = store.reserve_intent(
        snapshot,
        req_done,
        plan_done,
        now=1010.0,
        settings_factory=_settings_factory,
    )
    store.record_terminal(adm_done.record.job_id, "done", now=1011.0)
    # Direct A job counts against A's physical target but not preset slots.
    direct_req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        request_id="a-direct-usage",
    )
    direct_plan = _REAL_RESOLVE(snapshot, direct_req, mode="submit")
    store.reserve_intent(
        snapshot,
        direct_req,
        direct_plan,
        now=1012.0,
        settings_factory=_settings_factory,
    )
    records = store.scan()
    ci_report = usage_report(snapshot, records, "CI", "site")
    assert ci_report["target"]["used"] == 3
    assert ci_report["queues"] == {}
    assert set(ci_report["preset_slots"]) == {"short", "quick"}
    assert ci_report["preset_slots"]["short"] == {
        "alias": "short",
        "max_jobs": 4,
        "used": 3,
        "remaining": 1,
    }
    a_report = usage_report(snapshot, records, "A", "site")
    assert a_report["target"]["used"] == 1
    assert set(a_report["preset_slots"]) == {"short", "other", "quick"}
    assert a_report["preset_slots"]["short"]["used"] == 0
    # Revoked/inaccessible report returns empty preset slots without leaks.
    revoked_raw = _raw()
    del revoked_raw["clients"]["B"]
    _cfg_r, revoked_snapshot = _snapshot(
        revoked_raw, policy=_preset_policy()
    )
    revoked = usage_report(revoked_snapshot, records, "B", "site")
    assert revoked["preset_slots"] == {}
    dumped = json.dumps(revoked, sort_keys=True)
    assert "short" not in dumped and "secret-" not in dumped


async def test_alias_only_accounting_active_terminal_and_acl_boundaries(
    tmp_path, alias_resolver
):
    """Preset-only owners get job-scoped accounting without queue grants.

    Mirrors the live V6 failure: a schema-4 alias job owned by a client with
    only a target anchor + locked preset grant (empty direct queue map) must
    project verified active and terminal accounting rows, while foreign
    clients, revoked/ungranted presets and revoked direct queues stay hidden.
    """

    def epoch(iso: str) -> float:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()

    raw = _raw(ci_max_jobs=2)
    raw["targets"]["site"]["slurm"]["inspect"] = {
        "operations": ["partitions", "jobs", "accounting", "diagnose"],
        "fields": ["own-associations"],
    }
    _cfg, snapshot = _snapshot(
        raw, policy=_preset_policy(short_max=2, ci_short_max=2)
    )
    ci_access = snapshot.clients["CI"].access["site"]
    assert ci_access.queues == {}
    assert ci_access.max_jobs == 2

    store = JobStore(tmp_path / "preset-accounting")
    created = epoch("2026-12-17T11:58:00Z")
    terminal_at = epoch("2026-12-17T12:15:00Z")
    now = epoch("2026-12-17T12:20:00Z")

    def create_preset_job(request_id: str, sid: str, *, terminal=False):
        req, plan = _alias_plan(snapshot, "CI", "short", request_id)
        admitted = store.reserve_intent(
            snapshot,
            req,
            plan,
            now=created,
            settings_factory=_settings_factory,
        )
        assert admitted.status == "reserved"
        record = store.record_ack(
            admitted.record.job_id, sid, now=created
        )
        assert record.schema_version == 4
        assert record.owner_client_id == "CI"
        assert record.selector == record.preset_alias == "short"
        assert record.queue == "q1"
        assert record.environment == "dev"
        assert record.partition == "p1"
        assert record.has_managed_binding is True
        if terminal:
            record = store.record_terminal(
                record.job_id,
                "scheduler_cancelled",
                scheduler_state="CANCELLED",
                now=terminal_at,
            )
        return record

    active_rec = create_preset_job("preset-acct-active", "710")
    terminal_rec = create_preset_job(
        "preset-acct-terminal", "711", terminal=True
    )
    active_row = managed_accounting(
        active_rec,
        state="RUNNING",
        submit="2026-12-17T11:59:00Z",
        start="2026-12-17T12:00:00Z",
        end="Unknown",
        elapsed="00:10:00",
    )
    terminal_row = managed_accounting(
        terminal_rec,
        state="CANCELLED",
        submit="2026-12-17T11:59:00Z",
        start="2026-12-17T12:00:00Z",
        end="2026-12-17T12:15:00Z",
        elapsed="00:15:00",
    )

    # Ordinary direct queue accounting stays available while B has q1; after
    # its direct queue grant is revoked the same owned job is hidden.
    direct_req = PlanInput(
        principal="B",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        request_id="b-direct-accounting",
    )
    direct_plan = _REAL_RESOLVE(snapshot, direct_req, mode="submit")
    direct_adm = store.reserve_intent(
        snapshot,
        direct_req,
        direct_plan,
        now=created,
        settings_factory=_settings_factory,
    )
    assert direct_adm.status == "reserved"
    direct_rec = store.record_ack(
        direct_adm.record.job_id, "720", now=created
    )
    assert direct_rec.schema_version == 3
    assert direct_rec.owner_client_id == "B"

    rows_by_sid = {
        "710": active_row,
        "711": terminal_row,
        "720": managed_accounting(
            direct_rec,
            state="RUNNING",
            submit="2026-12-17T11:59:00Z",
            start="2026-12-17T12:00:00Z",
            end="Unknown",
            elapsed="00:10:00",
        ),
    }

    def handler(_target, request):
        if request.kind == "accounting":
            return result([rows_by_sid[request.filters.scheduler_id]])
        return result()

    transport = StubTransport(handler)
    env = make_service(
        tmp_path / "service",
        snapshot=snapshot,
        transport=transport,
        store=store,
    )

    active_page = await env.service.inspect(
        snapshot,
        "CI",
        "site",
        "accounting",
        job_id=active_rec.job_id,
        now=now,
    )
    assert active_page.unavailable is False
    assert len(active_page.rows) == 1
    active = active_page.rows[0]
    assert active["managed_job_id"] == active_rec.job_id
    assert active["scheduler_id"] == "710"
    assert active["state"] == "RUNNING"
    assert active["partition"] == "p1"
    assert active["queue"] == "q1"
    assert active["environment"] == "dev"
    assert active["end"] is None
    assert active_page.selection["queues"] == {}

    terminal_page = await env.service.inspect(
        snapshot,
        "CI",
        "site",
        "accounting",
        job_id=terminal_rec.job_id,
        now=now,
    )
    assert terminal_page.unavailable is False
    assert len(terminal_page.rows) == 1
    terminal = terminal_page.rows[0]
    assert terminal["managed_job_id"] == terminal_rec.job_id
    assert terminal["scheduler_id"] == "711"
    assert terminal["state"] == "CANCELLED"
    assert terminal["queue"] == "q1"
    assert terminal["environment"] == "dev"
    assert terminal["end"] == "2026-12-17T12:15:00Z"
    assert terminal_page.selection["queues"] == {}

    # Terminal strictness is unchanged for the preset owner: a terminal row
    # without a parseable end fails closed as unavailable, not as a bypass.
    bad_terminal_row = dict(terminal_row)
    bad_terminal_row["end"] = "Unknown"
    bad_transport = StubTransport(
        lambda _target, _request: result([bad_terminal_row])
    )
    bad_env = make_service(
        tmp_path / "bad-terminal",
        snapshot=snapshot,
        transport=bad_transport,
        store=store,
    )
    bad_page = await bad_env.service.inspect(
        snapshot,
        "CI",
        "site",
        "accounting",
        job_id=terminal_rec.job_id,
        now=now,
    )
    assert bad_page.unavailable is True
    assert bad_page.rows == ()
    assert bad_page.code == "accounting_unavailable"

    # Direct queue accounting works before the queue grant is revoked.
    direct_page = await env.service.inspect(
        snapshot,
        "B",
        "site",
        "accounting",
        job_id=direct_rec.job_id,
        now=now,
    )
    assert direct_page.unavailable is False
    assert direct_page.rows[0]["managed_job_id"] == direct_rec.job_id

    # Foreign non-admin clients with direct queue access cannot inspect the
    # preset owner's record; absent and forbidden look identical.
    calls_before = len(transport.calls)
    for principal in ("A", "B"):
        with pytest.raises(PolicyError) as denied:
            await env.service.inspect(
                snapshot,
                principal,
                "site",
                "accounting",
                job_id=active_rec.job_id,
                now=now,
            )
        assert denied.value.code == "not_found"
    with pytest.raises(PolicyError) as absent:
        await env.service.inspect(
            snapshot,
            "CI",
            "site",
            "accounting",
            job_id="job-" + "0" * 32,
            now=now,
        )
    assert absent.value.code == "not_found"
    assert denied.value.safe_message == absent.value.safe_message
    assert len(transport.calls) == calls_before

    # A configured admin=true client is privileged for cross-client job
    # inspection, including preset-owned schema-4 records.
    admin_page = await env.service.inspect(
        snapshot,
        "ADMIN",
        "site",
        "accounting",
        job_id=active_rec.job_id,
        now=now,
    )
    assert admin_page.unavailable is False
    assert admin_page.rows[0]["managed_job_id"] == active_rec.job_id

    # Revoking the preset grant hides accounting and diagnose for the same
    # persisted schema-4 job; stored ownership alone is not an inspection
    # grant when no direct queue visibility remains.
    _revoked_cfg, revoked_snapshot = _snapshot(
        raw, policy=_preset_policy(short_max=2, ci_short_max=None)
    )
    revoked_transport = StubTransport(handler)
    revoked_env = make_service(
        tmp_path / "revoked-preset",
        snapshot=revoked_snapshot,
        transport=revoked_transport,
        store=store,
    )
    for operation in ("accounting", "diagnose"):
        with pytest.raises(PolicyError) as revoked_denied:
            await revoked_env.service.inspect(
                revoked_snapshot,
                "CI",
                "site",
                operation,
                job_id=active_rec.job_id,
                now=now,
            )
        assert revoked_denied.value.code == "not_found"
    assert revoked_transport.calls == []

    # Revoking B's direct queue grant hides its owned schema-3 job; the fix
    # never widens queue access for non-preset records.
    queue_raw = copy.deepcopy(raw)
    queue_raw["clients"]["B"]["access"]["site"]["queues"] = {}
    _queue_cfg, queue_snapshot = _snapshot(
        queue_raw, policy=_preset_policy(short_max=2, ci_short_max=2)
    )
    queue_transport = StubTransport(handler)
    queue_env = make_service(
        tmp_path / "revoked-queue",
        snapshot=queue_snapshot,
        transport=queue_transport,
        store=store,
    )
    with pytest.raises(PolicyError) as queue_denied:
        await queue_env.service.inspect(
            queue_snapshot,
            "B",
            "site",
            "accounting",
            job_id=direct_rec.job_id,
            now=now,
        )
    assert queue_denied.value.code == "not_found"
    assert queue_transport.calls == []


# ---------------------------------------------------------------------------
# Idempotency, conflicts and no double charge
# ---------------------------------------------------------------------------


def test_alias_idempotency_replay_before_charge_and_conflicts(
    tmp_path, alias_resolver
):
    _cfg, snapshot = _snapshot(
        _raw(a_max_jobs=4),
        policy=_preset_policy(short_max=1, other_max=1, quick_max=1),
    )
    store = JobStore(tmp_path / "idem")
    req1, plan1 = _alias_plan(snapshot, "A", "short", "idem-1")
    first = store.reserve_intent(
        snapshot, req1, plan1, now=1000.0, settings_factory=_settings_factory
    )
    assert first.status == "reserved"

    # Matching retry replays.  Grant revoked and snapshot revision changed:
    # still no replan/charge/second job because replay precedes both.
    changed_policy = _preset_policy(
        short_max=1, other_max=1, quick_max=1, ci_short_max=None
    )
    _cfg2, changed_snapshot = _snapshot(
        _raw(a_max_jobs=4), policy=changed_policy, revision="sha256:" + "1" * 64
    )
    replay_req, replay_plan = _alias_plan(
        snapshot, "A", "short", "idem-1"
    )
    replay = store.reserve_intent(
        changed_snapshot,
        replay_req,
        replay_plan,
        now=1001.0,
        settings_factory=_settings_factory,
    )
    assert replay.status == "replay"
    assert replay.record.job_id == first.record.job_id
    assert len(store.scan()) == 1

    # Same request id via another alias conflicts even when grant quota is full.
    other_req, other_plan = _alias_plan(snapshot, "A", "other", "idem-1")
    conflict = store.reserve_intent(
        snapshot,
        other_req,
        other_plan,
        now=1002.0,
        settings_factory=_settings_factory,
    )
    assert conflict.status == "conflict"
    assert conflict.code == "request_id_conflict"
    assert len(store.scan()) == 1

    # Same request id direct vs existing alias conflicts too.
    direct_req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        request_id="idem-1",
    )
    direct_plan = _REAL_RESOLVE(snapshot, direct_req, mode="submit")
    direct_conflict = store.reserve_intent(
        snapshot,
        direct_req,
        direct_plan,
        now=1003.0,
        settings_factory=_settings_factory,
    )
    assert direct_conflict.status == "conflict"
    assert direct_conflict.code == "request_id_conflict"

    # A direct record with the same id makes a later alias request conflict.
    store2 = JobStore(tmp_path / "idem-direct")
    direct_plan2 = _REAL_RESOLVE(snapshot, direct_req, mode="submit")
    first_direct = store2.reserve_intent(
        snapshot,
        direct_req,
        direct_plan2,
        now=1004.0,
        settings_factory=_settings_factory,
    )
    assert first_direct.status == "reserved"
    alias_conflict = store2.reserve_intent(
        snapshot,
        req1,
        plan1,
        now=1005.0,
        settings_factory=_settings_factory,
    )
    assert alias_conflict.status == "conflict"
    assert alias_conflict.code == "request_id_conflict"

    # Same alias + same request id but different parameters (binding/intent)
    # conflicts rather than replays when the lock set changed.
    changed_def_policy = _preset_policy(
        short_max=1, other_max=1, quick_max=1, parent_time=121
    )
    _cfg3, rebound_snapshot = _snapshot(
        _raw(a_max_jobs=4), policy=changed_def_policy
    )
    rebound_req, rebound_plan = _alias_plan(
        rebound_snapshot, "A", "short", "idem-1"
    )
    rebound = store.reserve_intent(
        changed_snapshot,
        rebound_req,
        rebound_plan,
        now=1006.0,
        settings_factory=_settings_factory,
    )
    assert rebound.status == "conflict"
    assert rebound.code == "request_id_conflict"


# ---------------------------------------------------------------------------
# Dispatch recheck, revocation, uncertain never resubmitted
# ---------------------------------------------------------------------------


def test_alias_dispatch_recheck_revocation_binding_and_uncertain(
    tmp_path, alias_resolver
):
    _cfg, snapshot = _snapshot()
    store = JobStore(tmp_path / "dispatch")
    req, plan = _alias_plan(snapshot, "CI", "short", "dispatch-1")
    admitted = store.reserve_intent(
        snapshot, req, plan, now=1000.0, settings_factory=_settings_factory
    )
    assert admitted.status == "reserved"
    record_id = admitted.record.job_id
    token = admitted.dispatch_token

    # Revocation between reserve and dispatch aborts the unsent intent once.
    revoked_policy = _preset_policy(ci_short_max=None)
    _cfg2, revoked_snapshot = _snapshot(
        _raw(), policy=revoked_policy, revision=snapshot.revision
    )
    denied = store.authorize_dispatch(
        record_id, token, revoked_snapshot, now=1001.0
    )
    assert denied.status == "denied"
    assert denied.code == "operation_denied"
    assert denied.record.state == jobs.TERMINAL
    assert denied.record.charged is False
    assert store.load_submission(record_id)["status"] == "aborted"
    second = store.authorize_dispatch(
        record_id, token, revoked_snapshot, now=1002.0
    )
    assert second.status == "denied"
    assert second.record.charged is False
    assert usage_report(revoked_snapshot, store.scan(), "CI", "site")[
        "preset_slots"
    ] == {}
    # Direct owner cleanup still works after revocation.
    assert preset_job_record_authorized(
        revoked_snapshot, denied.record, principal="CI"
    )

    # A changed parent/binding with the same revision is rejected fail-closed.
    _cfg3, snapshot2 = _snapshot()
    req2, plan2 = _alias_plan(snapshot2, "CI", "short", "dispatch-2")
    adm2 = store.reserve_intent(
        snapshot2, req2, plan2, now=1010.0, settings_factory=_settings_factory
    )
    assert adm2.status == "reserved"
    parent_changed = _preset_policy(parent_time=121)
    _cfg4, changed_snapshot = _snapshot(
        _raw(), policy=parent_changed, revision=snapshot2.revision
    )
    mismatch = store.authorize_dispatch(
        adm2.record.job_id, adm2.dispatch_token, changed_snapshot, now=1011.0
    )
    assert mismatch.status == "denied"
    assert mismatch.code == "plan_mismatch"
    assert mismatch.record.state == jobs.TERMINAL
    assert mismatch.record.charged is False

    # A changed snapshot revision aborts with stale_policy.
    req3, plan3 = _alias_plan(snapshot, "CI", "short", "dispatch-3")
    adm3 = store.reserve_intent(
        snapshot, req3, plan3, now=1020.0, settings_factory=_settings_factory
    )
    stale_snapshot = copy.copy(snapshot)
    object.__setattr__(
        stale_snapshot, "revision", "sha256:" + "2" * 64
    )
    stale = store.authorize_dispatch(
        adm3.record.job_id, adm3.dispatch_token, stale_snapshot, now=1021.0
    )
    assert stale.status == "denied"
    assert stale.code == "stale_policy"
    assert stale.record.state == jobs.TERMINAL
    assert stale.record.charged is False

    # Uncertain jobs are never authorized or resubmitted; replay returns the
    # original uncertain record without invoking the scheduler.
    req4, plan4 = _alias_plan(snapshot, "CI", "short", "dispatch-uncertain")
    uncertain_store = JobStore(tmp_path / "uncertain")
    adm4 = uncertain_store.reserve_intent(
        snapshot,
        req4,
        plan4,
        now=1030.0,
        settings_factory=_settings_factory,
    )
    assert adm4.status == "reserved"
    authorized = uncertain_store.authorize_dispatch(
        adm4.record.job_id,
        adm4.dispatch_token,
        snapshot,
        now=1031.0,
    )
    assert authorized.status == "reserved"
    uncertain_store.record_uncertain(
        adm4.record.job_id, "submit_uncertain", now=1032.0
    )
    rejected = uncertain_store.authorize_dispatch(
        adm4.record.job_id,
        adm4.dispatch_token,
        snapshot,
        now=1033.0,
    )
    assert rejected.status == "denied"
    assert rejected.code == "already_dispatched"
    assert rejected.record.state == jobs.SUBMISSION_UNKNOWN
    scheduler = _Scheduler(fail=True)
    manager, _ = _manager(uncertain_store, scheduler)
    replayed = asyncio.run(
        manager.submit_managed(
            plan4, req4, snapshot, settings_factory=_settings_factory
        )
    )
    assert replayed.job_id == adm4.record.job_id
    assert replayed.state == jobs.SUBMISSION_UNKNOWN
    assert scheduler.submit_calls == 0
    # Uncertain state still counts against both physical and alias slots.
    slots = usage_report(
        snapshot, uncertain_store.scan(), "CI", "site"
    )["preset_slots"]
    assert slots["short"]["used"] == 1

    # Operator release path remains available after revocation and releases
    # the unsent intent exactly once.
    req5, plan5 = _alias_plan(snapshot, "CI", "short", "dispatch-release")
    rel_store = JobStore(tmp_path / "release")
    adm5 = rel_store.reserve_intent(
        snapshot, req5, plan5, now=1040.0, settings_factory=_settings_factory
    )
    released = rel_store.operator_release(
        adm5.record.job_id,
        reason="operator cleanup",
        operator="admin",
        now=1041.0,
    )
    assert released.state == jobs.TERMINAL
    assert released.terminal_reason == "dispatch_aborted: operator_released_unsent"
    assert released.charged is False
    assert rel_store.operator_release(
        adm5.record.job_id,
        reason="operator cleanup",
        operator="admin",
        now=1042.0,
    ).charged is False


# ---------------------------------------------------------------------------
# Stored-identity authorization/visibility and ACL boundaries
# ---------------------------------------------------------------------------


def test_alias_visibility_stored_identity_sibling_and_admin_acl(
    tmp_path, alias_resolver
):
    _cfg, snapshot = _snapshot()
    manager, _scheduler = _manager(JobStore(tmp_path / "visibility"))
    req, plan = _alias_plan(snapshot, "CI", "short", "visible-1")
    record = asyncio.run(
        manager.submit_managed(
            plan, req, snapshot, settings_factory=_settings_factory
        )
    )
    # Owner (alias-only anchor, no direct queue grant) can list/get/use/stop.
    assert preset_job_record_authorized(snapshot, record, principal="CI")
    for operation in ("use", "read", "stop", "list", "exec", "transfer"):
        assert preset_job_record_authorized(
            snapshot, record, principal="CI", operation=operation
        )
    # Sibling client with direct physical target/queue grants is denied.
    assert not preset_job_record_authorized(
        snapshot, record, principal="A"
    )
    assert not preset_job_record_authorized(
        snapshot, record, principal="B"
    )
    # Sibling explicit admin without admin_control is denied; non-owner admin
    # cleanup needs explicit admin_control and admin identity.
    assert not preset_job_record_authorized(
        snapshot, record, principal="ADMIN"
    )
    assert preset_job_record_authorized(
        snapshot,
        record,
        principal="ADMIN",
        admin_control=True,
    )
    # Revoked alias grant/definition removal does not hide owner jobs.
    revoked_snapshot = copy.copy(snapshot)
    object.__setattr__(
        revoked_snapshot,
        "presets",
        _preset_policy(include_short=False, ci_short_max=None),
    )
    assert preset_job_record_authorized(
        revoked_snapshot, record, principal="CI"
    )

    # A legacy schema-3 record is never inferred to be a preset job.
    legacy = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="legacy-vis",
        owner_client_id="CI",
        target="site",
        kind="private",
        schema_version=3,
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity={"deployment_id": "site/queues/q1/environments/dev"},
        recipe_build_revision="sha256:recipe",
    )
    assert not preset_job_record_authorized(snapshot, legacy, principal="CI")

    # A sibling physical target cannot alias-in under a granted alias name.
    tampered = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="tampered-target",
        owner_client_id="CI",
        target="site-other",
        kind="private",
        schema_version=4,
        environment="dev",
        deployment_id="site-other/queues/q1/environments/dev",
        deployment_identity={
            "deployment_id": "site-other/queues/q1/environments/dev"
        },
        recipe_build_revision="sha256:recipe",
        intent_digest="sha256:intent",
        plan_digest="sha256:plan",
        policy_revision="sha256:rev",
        selector="short",
        preset_alias="short",
        preset_binding_digest=record.preset_binding_digest,
        preset_lock_digest=record.preset_lock_digest,
        preset_parent_chain=record.preset_parent_chain,
        requested_selectors={"target": {"named": "short"}},
    )
    assert not preset_job_record_authorized(
        snapshot, tampered, principal="CI"
    )

    # Wildcard/allow_all never grants administration; explicit admin controls.
    mock_snapshot = SimpleNamespace(
        config=SimpleNamespace(
            targets={"site": object()},
            clients={
                "wild": SimpleNamespace(admin=False, may_access=lambda _t: True),
                "admin": SimpleNamespace(admin=True, may_access=lambda _t: True),
                "admin_no_target": SimpleNamespace(
                    admin=True, may_access=lambda _t: False
                ),
            },
        ),
        clients={},
        presets=None,
    )
    assert not preset_job_record_authorized(
        mock_snapshot, record, principal="wild", admin_control=True
    )
    assert not preset_job_record_authorized(
        mock_snapshot, record, principal="admin", admin_control=False
    )
    assert preset_job_record_authorized(
        mock_snapshot, record, principal="admin", admin_control=True
    )
    assert not preset_job_record_authorized(
        mock_snapshot,
        record,
        principal="admin_no_target",
        admin_control=True,
    )
    # The unconfigured internal operator identity may clean up with explicit
    # admin_control.
    assert preset_job_record_authorized(
        mock_snapshot,
        record,
        principal=jobs.OPERATOR_PRINCIPAL,
        admin_control=True,
    )
    assert not preset_job_record_authorized(
        mock_snapshot,
        record,
        principal=jobs.OPERATOR_PRINCIPAL,
        admin_control=False,
    )
    # A configured non-admin operator client cannot use the shortcut; an
    # explicit admin=true operator client still can.
    non_admin_operator_snapshot = SimpleNamespace(
        config=SimpleNamespace(
            targets={"site": object()},
            clients={
                "operator": SimpleNamespace(
                    admin=False, may_access=lambda _t: True
                )
            },
        ),
        clients={},
        presets=None,
    )
    assert not preset_job_record_authorized(
        non_admin_operator_snapshot,
        record,
        principal=jobs.OPERATOR_PRINCIPAL,
        admin_control=True,
    )
    admin_operator_snapshot = SimpleNamespace(
        config=SimpleNamespace(
            targets={"site": object()},
            clients={
                "operator": SimpleNamespace(
                    admin=True, may_access=lambda _t: True
                )
            },
        ),
        clients={},
        presets=None,
    )
    assert preset_job_record_authorized(
        admin_operator_snapshot,
        record,
        principal=jobs.OPERATOR_PRINCIPAL,
        admin_control=True,
    )
    assert not preset_job_record_authorized(
        admin_operator_snapshot,
        record,
        principal=jobs.OPERATOR_PRINCIPAL,
        admin_control=False,
    )
    # A configured operator admin still requires the record target to be
    # configured; removed/unknown targets stay hidden.
    removed_target_snapshot = SimpleNamespace(
        config=SimpleNamespace(
            targets={},
            clients={
                "operator": SimpleNamespace(
                    admin=True, may_access=lambda _t: True
                )
            },
        ),
        clients={"operator": SimpleNamespace(access={})},
        presets=None,
    )
    assert not preset_job_record_authorized(
        removed_target_snapshot,
        record,
        principal=jobs.OPERATOR_PRINCIPAL,
        admin_control=True,
    )


# ---------------------------------------------------------------------------
# Cross-process race for one alias grant slot
# ---------------------------------------------------------------------------


def _alias_race_worker(
    state_root: str,
    raw: dict,
    barrier,
    request_id: str,
    result_path: str,
    now: float,
) -> None:
    cfg = parse_config(raw)
    snapshot = copy.copy(cfg.policy_snapshot)
    object.__setattr__(
        snapshot,
        "presets",
        _preset_policy(ci_short_max=1),
    )
    store = JobStore(state_root)
    request = _alias_request("CI", "short", request_id)
    plan = _REAL_RESOLVE(snapshot, request, mode="submit")
    barrier.wait(timeout=20)
    try:
        admission = store.reserve_intent(
            snapshot,
            request,
            plan,
            now=now,
            settings_factory=_settings_factory,
        )
        outcome = {"status": admission.status, "code": admission.code}
    except Exception as exc:  # pragma: no cover - surfaced in assertions
        outcome = {"status": "error", "code": repr(exc)}
    with open(result_path, "w", encoding="utf-8") as handle:
        json.dump(outcome, handle)


def test_alias_quota_race_cross_process_reserves_exactly_once(tmp_path):
    raw = _raw(ci_max_jobs=4)
    state = tmp_path / "race-state"
    ctx = multiprocessing.get_context("fork")
    barrier = ctx.Barrier(2)
    result_paths = [tmp_path / "r1.json", tmp_path / "r2.json"]
    procs = [
        ctx.Process(
            target=_alias_race_worker,
            args=(
                str(state),
                raw,
                barrier,
                f"race-{index}",
                str(result_paths[index]),
                1000.0,
            ),
        )
        for index in range(2)
    ]
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=40)
    assert [proc.exitcode for proc in procs] == [0, 0]
    outcomes = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in result_paths
    ]
    statuses = sorted(item["status"] for item in outcomes)
    assert statuses == ["denied", "reserved"]
    denied = [item for item in outcomes if item["status"] == "denied"]
    assert denied[0]["code"] == PRESET_QUOTA_CODE
    assert len(JobStore(state).scan()) == 1


# ---------------------------------------------------------------------------
# malformed schema-4 records fail closed on load
# ---------------------------------------------------------------------------


def test_schema4_from_dict_rejects_missing_token_binding_and_target_metadata(
    tmp_path, alias_resolver
):
    _cfg, snapshot = _snapshot()
    store = JobStore(tmp_path / "malformed-schema4")
    req, plan = _alias_plan(snapshot, "CI", "short", "s4-malformed")
    admitted = store.reserve_intent(
        snapshot,
        req,
        plan,
        now=1000.0,
        settings_factory=_settings_factory,
    )
    assert admitted.status == "reserved"
    payload = admitted.record.to_dict()
    assert JobRecord.from_dict(payload).to_dict() == payload

    # Legacy schema 1/2 records are rejected instead of backfilled, and
    # schema >= 3 never gets a random replacement binding.
    for schema_version in (1, 2):
        legacy = {
            "schema_version": schema_version,
            "job_id": jobs.new_job_id(),
            "request_id": f"legacy-{schema_version}",
            "owner_client_id": "A",
            "target": "site",
            "kind": "private",
        }
        if schema_version == 1:
            legacy["version"] = 1
            legacy.pop("schema_version")
        with pytest.raises(jobs.JobError):
            JobRecord.from_dict(legacy)

    def bad_variants():
        for field in ("correlation_token", "scheduler_binding"):
            missing = copy.deepcopy(payload)
            missing.pop(field)
            yield missing
            empty = copy.deepcopy(payload)
            empty[field] = ""
            yield empty
            blank = copy.deepcopy(payload)
            blank[field] = "   "
            yield blank
        token_mismatch = copy.deepcopy(payload)
        token_mismatch["scheduler_binding"] = "cmcp-other-token"
        yield token_mismatch
        for selectors in (
            {},
            {"queue": {"named": "q1"}},
            {"target": {"named": "other"}},
            {"target": "short"},
        ):
            bad_selectors = copy.deepcopy(payload)
            bad_selectors["requested_selectors"] = selectors
            yield bad_selectors
        target_mismatch = copy.deepcopy(payload)
        target_mismatch["deployment_identity"]["target"] = "site-other"
        yield target_mismatch
        deployment_mismatch = copy.deepcopy(payload)
        deployment_mismatch["deployment_identity"]["deployment_id"] = (
            "site/queues/q1/environments/other"
        )
        yield deployment_mismatch
        queue_mismatch = copy.deepcopy(payload)
        queue_mismatch["deployment_identity"]["queue"] = "q2"
        yield queue_mismatch

    for variant in bad_variants():
        with pytest.raises(jobs.JobError):
            JobRecord.from_dict(variant)


# ---------------------------------------------------------------------------
# retargeted alias keeps stored jobs visible and isolates counters
# ---------------------------------------------------------------------------


def test_alias_retarget_keeps_stored_identity_acl_and_isolates_counters(
    tmp_path, alias_resolver
):
    raw = _raw(ci_max_jobs=4)
    raw["targets"]["site2"] = copy.deepcopy(raw["targets"]["site"])
    raw["clients"]["CI"]["access"]["site2"] = {"max-jobs": 4}
    raw["clients"]["ADMIN"]["access"]["site2"] = {"max-jobs": 2}

    _cfg_old, snapshot_old = _snapshot(
        raw, policy=_preset_policy(ci_short_max=1)
    )
    store = JobStore(tmp_path / "retarget")
    manager, _scheduler = _manager(store)
    req_old, plan_old = _alias_plan(
        snapshot_old, "CI", "short", "retarget-old"
    )
    old = asyncio.run(
        manager.submit_managed(
            plan_old,
            req_old,
            snapshot_old,
            settings_factory=_settings_factory,
        )
    )
    assert old.target == "site"
    assert old.preset_alias == "short"
    assert old.state == jobs.PENDING

    # Reload with the alias retargeted to site2: stored identity still
    # authorizes owner use/cleanup and explicit admin cleanup on the old
    # physical target.
    _cfg_new, snapshot_new = _snapshot(
        raw,
        policy=_preset_policy(base_target="site2", ci_short_max=1),
    )
    assert (
        snapshot_new.presets.definitions["short"].target == "site2"
    )
    for operation in ("use", "read", "stop", "list", "exec", "transfer"):
        assert preset_job_record_authorized(
            snapshot_new,
            old,
            principal="CI",
            operation=operation,
        )
    assert not preset_job_record_authorized(
        snapshot_new, old, principal="ADMIN"
    )
    assert preset_job_record_authorized(
        snapshot_new,
        old,
        principal="ADMIN",
        admin_control=True,
    )

    # Counters are keyed by physical target: the old-target job does not
    # consume the retargeted alias grant on site2.
    site2_report = usage_report(snapshot_new, store.scan(), "CI", "site2")
    assert site2_report["target"]["used"] == 0
    assert site2_report["preset_slots"]["short"]["used"] == 0
    assert site2_report["preset_slots"]["short"]["remaining"] == 1
    site_report = usage_report(snapshot_new, store.scan(), "CI", "site")
    assert site_report["target"]["used"] == 1

    # A new job on the retargeted alias is admitted despite short_max=1 and
    # the old target job remains listed/charged on its own target.
    req_new, plan_new = _alias_plan(
        snapshot_new, "CI", "short", "retarget-new"
    )
    new_record = asyncio.run(
        manager.submit_managed(
            plan_new,
            req_new,
            snapshot_new,
            settings_factory=lambda record, plan: {
                **_settings_factory(record, plan),
                "COMPUTEMCP_SYSTEM": "site2",
                "COMPUTEMCP_STATE_DIR": (
                    f"{STORAGE_ROOT}/site2/state/jobs/{record.job_id}"
                ),
            },
        )
    )
    assert new_record.target == "site2"
    assert new_record.preset_alias == "short"
    assert new_record.state == jobs.PENDING
    assert usage_report(snapshot_new, store.scan(), "CI", "site2")[
        "preset_slots"
    ]["short"]["used"] == 1
    assert usage_report(snapshot_new, store.scan(), "CI", "site")[
        "target"
    ]["used"] == 1
