# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Canonical config-v2 jobs, quota, usage, replay and shared accounting tests.

Covers schema-3 job records, access-tree derived target/queue/environment caps,
sanitized ``usage_report``, v2 shared vs private displayed accounting, and
quota behaviour. All fixtures are synthetic; no live scheduler or network is
touched, and correctness never relies on sleeps.
"""

from __future__ import annotations

import asyncio
import copy
import json
import multiprocessing
import os
import threading
from pathlib import Path

import pytest
import tomlkit

from compute_mcp import jobs
from compute_mcp.config import ConfigError, load_config, parse_config
from compute_mcp.jobs import (
    AdmissionDenied,
    JobManager,
    JobRecord,
    JobRequest,
    JobStore,
    QuotaManager,
    RequestIdConflict,
    SubmissionUncertain,
    usage_report,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    ResourceVector,
    effective_queue_max_jobs,
    effective_target_max_jobs,
    resolve_effective_plan,
)

PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_C = "SHA256:" + "C" * 43
PIN_D = "SHA256:" + "D" * 43
STORAGE_ROOT = "/scratch/operator/computemcp"
SECRET_TOKENS = {
    "A": "secret-token-a",
    "B": "secret-token-b",
    "C": "secret-token-c",
}


def v2_raw() -> dict:
    """Minimal canonical v2 fixture: V100 queue q1, H100 queue q2."""
    return copy.deepcopy(
        {
            "config-version": 2,
            "resource_pools": {
                "pool": {
                    "max-active-jobs": 8,
                    "max-total-nodes": 8,
                    "max-total-gpus": 32,
                    "max-total-cpus": 768,
                    "max-total-memory": "2048000M",
                    "max-submissions-per-minute": 1000,
                    "max-inspections-per-minute": 1000,
                    "max-tests-per-minute": 1000,
                }
            },
            "targets": {
                "site": {
                    "ssh_targets": ["site"],
                    "user": "site-login",
                    "container_user": "ubuntu",
                    "client_key": "/home/operator/.ssh/computemcp",
                    "route_host_key_sha256": PIN_D,
                    "host_key_check": "on",
                    "job_transport": "mux",
                    "home_base": "/scratch/operator/homes",
                    "root_mode": "fakeroot",
                    "bundle": {"source": "computemcp-container"},
                    "container": {
                        "runtime": "apptainer",
                        "storage-root": STORAGE_ROOT,
                        "image": "docker://ubuntu:24.04",
                        "gpus": ["nvidia"],
                        "build-location": "login",
                    },
                    "allocation": {
                        "single-node": "gpu-proportional",
                        "multi-node": "full",
                        "max-nodes": 2,
                    },
                    "slurm": {
                        "resource-pool": "pool",
                        "default-queue": "q1",
                        "shared-queue": "q1",
                        "inspect": {
                            "operations": ["partitions", "jobs"],
                            "fields": ["own-associations"],
                        },
                        "sbatch": {
                            "ntasks-per-node": 1,
                            "mapping": {
                                "nodes": "nodes",
                                "gpus-per-node": "gres",
                                "cpus-per-node": "cpus-per-task",
                                "memory-per-node": "mem",
                                "exclusive": "exclusive",
                            },
                        },
                        "srun": {
                            "ntasks-per-node": 1,
                            "cpu-bind": "none",
                            "mapping": {
                                "nodes": "nodes",
                                "cpus-per-node": "cpus-per-task",
                            },
                        },
                    },
                    "queues": {
                        "q1": {
                            "partition": "p1",
                            "account": "acct",
                            "qos": "normal",
                            "default-environment": "dev",
                            "default-time": "01:00:00",
                            "limits": {
                                "nodes": 2,
                                "time": "12:00:00",
                                "gpus-per-node": 4,
                                "cpus-per-node": 48,
                                "mem-per-node": "300000M",
                            },
                            "node": {
                                "cpus": 48,
                                "gpus": 4,
                                "memory": "300000M",
                            },
                            "environments": {
                                "dev": {
                                    "architecture": "x86_64",
                                    "root_mode": "fakeroot",
                                    "host_key_sha256": PIN_A,
                                    "gpus-per-node": 1,
                                    "walltime": "02:00:00",
                                },
                                "bench": {
                                    "architecture": "x86_64",
                                    "build-location": "compute",
                                    "host_key_sha256": PIN_B,
                                    "gpus-per-node": 4,
                                    "walltime": "04:00:00",
                                },
                            },
                        },
                        "q2": {
                            "partition": "p2",
                            "account": "acct",
                            "qos": "normal",
                            "default-environment": "dev",
                            "default-time": "01:00:00",
                            "limits": {
                                "nodes": 1,
                                "time": "12:00:00",
                                "gpus-per-node": 8,
                                "cpus-per-node": 128,
                                "mem-per-node": "1024000M",
                            },
                            "node": {
                                "cpus": 128,
                                "gpus": 8,
                                "memory": "1024000M",
                            },
                            "environments": {
                                "dev": {
                                    "architecture": "x86_64",
                                    "build-location": "compute",
                                    "host_key_sha256": PIN_C,
                                    "gpus-per-node": 2,
                                    "walltime": "01:00:00",
                                },
                            },
                        },
                    },
                }
            },
            "clients": {
                "A": {
                    "token": SECRET_TOKENS["A"],
                    "access": {
                        "site": {
                            "max-jobs": 2,
                            "shared-create": True,
                            "environment-limits": {"bench": 1},
                            "queues": {
                                "q1": {
                                    "environments": ["dev", "bench"],
                                    "max-jobs": 2,
                                    "shared-use": True,
                                },
                                "q2": {
                                    "environments": ["dev"],
                                    "max-jobs": 1,
                                },
                            },
                        }
                    },
                },
                "B": {
                    "token": SECRET_TOKENS["B"],
                    "access": {
                        "site": {
                            "max-jobs": 1,
                            "queues": {
                                "q1": {
                                    "environments": ["dev"],
                                    "max-jobs": 1,
                                }
                            },
                        }
                    },
                },
                "C": {
                    "token": SECRET_TOKENS["C"],
                    "access": {
                        "site": {
                            "max-jobs": 1,
                            "queues": {
                                "q1": {"environments": ["dev"], "max-jobs": 1},
                                "q2": {"environments": ["dev"], "max-jobs": 1},
                            },
                        }
                    },
                },
            },
        }
    )


def snapshot_for(raw: dict):
    cfg = parse_config(raw)
    assert cfg.policy_snapshot is not None
    return cfg, cfg.policy_snapshot


def request(
    principal: str = "A",
    *,
    target: str = "site",
    queue: str | None = "q1",
    environment: str | None = "dev",
    kind: str = "private",
    request_id: str = "req-1",
) -> PlanInput:
    return PlanInput(
        principal=principal,
        target=target,
        kind=kind,
        queue=queue,
        environment=environment,
        request_id=request_id,
    )


def plan_for(
    snapshot,
    principal: str = "A",
    *,
    target: str = "site",
    queue: str | None = "q1",
    environment: str | None = "dev",
    kind: str = "private",
    request_id: str = "req-1",
):
    mode = "shared_create" if kind == "shared" else "submit"
    return resolve_effective_plan(
        snapshot,
        request(
            principal,
            target=target,
            queue=queue,
            environment=environment,
            kind=kind,
            request_id=request_id,
        ),
        mode=mode,
    )


def _scheduler_id(reference):
    if isinstance(reference, JobRecord):
        return reference.slurm_job_id
    return str(reference)


class RecordingScheduler:
    def __init__(self) -> None:
        self._next = 1000
        self.tokens: dict[str, str] = {}
        self.states: dict[str, str] = {}
        self.submit_calls = 0
        self.cancel_calls = 0
        self.submitted: list[str] = []

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        self._next += 1
        slurm_id = str(self._next)
        self.tokens[record.correlation_token] = slurm_id
        self.states[slurm_id] = "PENDING"
        self.submitted.append(slurm_id)
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        return self.states.get(str(_scheduler_id(record_or_slurm_job_id)))

    def cancel(self, record_or_slurm_job_id) -> None:
        self.cancel_calls += 1
        self.states[str(_scheduler_id(record_or_slurm_job_id))] = "CANCELLED"

    def find_by_token(self, token: str) -> str | None:
        return self.tokens.get(token)


class LostAckScheduler(RecordingScheduler):
    def __init__(self) -> None:
        super().__init__()
        self.armed = True

    def submit(self, record: JobRecord) -> str:
        slurm_id = super().submit(record)
        if self.armed:
            self.armed = False
            raise RuntimeError("reply lost after scheduler accept")
        return slurm_id


def settings_factory(record: JobRecord, plan) -> dict[str, str]:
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
        "COMPUTEMCP_DEPLOYMENT_ID": plan.deployment_id or "",
        "COMPUTEMCP_RECIPE_BUILD_REVISION": plan.recipe_build_revision or "",
        "COMPUTEMCP_ROOT_MODE": plan.root_mode or "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": plan.container_user or "ubuntu",
        "COMPUTEMCP_HOME_BASE": plan.home_base or "",
        "COMPUTEMCP_NODES": "1",
        "COMPUTEMCP_CPUS_PER_NODE": "48",
        "COMPUTEMCP_GPUS_PER_NODE": "1",
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": "300000",
        "COMPUTEMCP_SBATCH_ARGS": (
            "--partition=p1 --account=acct --qos=normal --time=02:00:00"
        ),
        "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
    }


def make_manager(
    root: Path,
    scheduler=None,
    *,
    now: float = 1000.0,
    default_limit: int = 100,
):
    scheduler = scheduler or RecordingScheduler()
    store = JobStore(root)
    manager = JobManager(
        store,
        scheduler,
        QuotaManager({}, default_limit=default_limit),
        clock=lambda: float(now),
    )
    return manager, scheduler, store


def _write_json(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")


class FileLogScheduler:
    """Minimal scheduler that appends accepted submissions to a shared log."""

    def __init__(self, log_path: str) -> None:
        self.log_path = Path(log_path)
        self.submit_calls = 0

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        slurm_id = str(100000 + os.getpid())
        line = json.dumps(
            {
                "slurm_job_id": slurm_id,
                "token": record.correlation_token,
                "job_id": record.job_id,
                "environment": record.environment,
                "queue": record.queue,
                "pid": os.getpid(),
            },
            sort_keys=True,
        )
        fd = os.open(
            self.log_path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600
        )
        try:
            os.write(fd, (line + "\n").encode("utf-8"))
        finally:
            os.close(fd)
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        return "PENDING"

    def cancel(self, record_or_slurm_job_id) -> None:
        return None

    def find_by_token(self, token: str) -> str | None:
        return None


def _race_worker(
    state_root: str,
    raw: dict,
    barrier,
    principal: str,
    queue: str,
    environment: str,
    request_id: str,
    log_path: str,
    result_path: str,
    now: float,
) -> None:
    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    store = JobStore(state_root)
    scheduler = FileLogScheduler(log_path)
    manager = JobManager(
        store,
        scheduler,
        QuotaManager({}, default_limit=100),
        clock=lambda: float(now),
    )
    plan_input = request(
        principal,
        queue=queue,
        environment=environment,
        request_id=request_id,
    )
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    barrier.wait(timeout=20)
    try:
        record = asyncio.run(
            manager.submit_managed(
                plan, plan_input, snapshot, settings_factory=settings_factory
            )
        )
        outcome = {
            "status": "submitted",
            "job_id": record.job_id,
            "state": record.state,
            "queue": record.queue,
            "environment": record.environment,
            "schema_version": record.schema_version,
        }
    except AdmissionDenied as exc:
        outcome = {"status": "denied", "code": exc.code}
    except Exception as exc:  # noqa: BLE001 - report for assertions
        outcome = {"status": "error", "error": repr(exc)}
    _write_json(Path(result_path), outcome)


def run_race(tmp_path: Path, raw: dict, combatants) -> list[dict]:
    state = tmp_path / "race-state"
    log = tmp_path / "submissions.log"
    ctx = multiprocessing.get_context("fork")
    barrier = ctx.Barrier(len(combatants))
    result_paths = []
    procs = []
    for index, (principal, queue, environment, request_id) in enumerate(
        combatants
    ):
        result_path = tmp_path / f"race-result-{index}.json"
        result_paths.append(result_path)
        procs.append(
            ctx.Process(
                target=_race_worker,
                args=(
                    str(state),
                    raw,
                    barrier,
                    principal,
                    queue,
                    environment,
                    request_id,
                    str(log),
                    str(result_path),
                    1000.0,
                ),
            )
        )
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=40)
    assert [proc.exitcode for proc in procs] == [0] * len(procs)
    results = [
        json.loads(path.read_text(encoding="utf-8")) for path in result_paths
    ]
    lines = (
        [line for line in log.read_text(encoding="utf-8").splitlines() if line]
        if log.exists()
        else []
    )
    return results + [{"_log_lines": lines}]


class FileTokenScheduler:
    """Persistent scheduler keyed by correlation token."""

    def __init__(self, path: str, *, crash_after_accept: bool = False) -> None:
        self.path = Path(path)
        self.crash_after_accept = crash_after_accept

    def _load(self) -> dict:
        if not self.path.exists():
            return {"next": 7000, "submits": 0, "tokens": {}, "states": {}}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def _save(self, data: dict) -> None:
        tmp = self.path.with_name(
            self.path.name + f".tmp-{os.getpid()}"
        )
        tmp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.path)

    def submit(self, record: JobRecord) -> str:
        data = self._load()
        data["submits"] += 1
        data["next"] += 1
        slurm_id = str(data["next"])
        data["tokens"][record.correlation_token] = slurm_id
        data["states"][slurm_id] = "PENDING"
        self._save(data)
        if self.crash_after_accept:
            os._exit(42)
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        sched_id = _scheduler_id(record_or_slurm_job_id)
        return self._load()["states"].get(str(sched_id))

    def cancel(self, record_or_slurm_job_id) -> None:
        sched_id = _scheduler_id(record_or_slurm_job_id)
        data = self._load()
        data["states"][str(sched_id)] = "CANCELLED"
        self._save(data)

    def find_by_token(self, token: str) -> str | None:
        return self._load()["tokens"].get(token)


def _crash_accept_worker(
    state_root: str,
    raw: dict,
    scheduler_path: str,
    request_id: str,
    now: float,
) -> None:
    snapshot = parse_config(raw).policy_snapshot
    assert snapshot is not None
    store = JobStore(state_root)
    manager = JobManager(
        store,
        FileTokenScheduler(scheduler_path, crash_after_accept=True),
        QuotaManager({}, default_limit=100),
        run_scheduler_in_thread=False,
        clock=lambda: float(now),
    )
    plan_input = request(
        "A", queue="q1", environment="dev", request_id=request_id
    )
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    asyncio.run(
        manager.submit_managed(
            plan, plan_input, snapshot, settings_factory=settings_factory
        )
    )
    os._exit(0)


# ---------------------------------------------------------------------------
# Schema-3 records
# ---------------------------------------------------------------------------


def test_schema3_roundtrip_and_managed_completeness(tmp_path):
    # Legacy schema-1/2 records are rejected rather than backfilled.
    for payload in (
        {
            "version": 1,
            "job_id": jobs.new_job_id(),
            "request_id": "legacy-v1",
            "owner_client_id": "agent",
            "target": "hal",
            "kind": "private",
            "state": jobs.PENDING,
        },
        {
            "version": 2,
            "schema_version": 2,
            "job_id": jobs.new_job_id(),
            "request_id": "legacy-v2",
            "owner_client_id": "agent",
            "target": "hal",
            "kind": "private",
            "state": jobs.PENDING,
            "correlation_token": "cmcp-token",
            "scheduler_binding": "cmcp-token",
            "remote_state": "target",
        },
    ):
        with pytest.raises(jobs.JobError):
            JobRecord.from_dict(payload)

    # Full schema-3 canonical record round-trips and requires environment/
    # deployment completeness for the managed binding check.
    token = "cmcp-schema3-token"
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="schema-3",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=3,
        pool_id="pool",
        partition="p1",
        queue="q1",
        resources=ResourceVector(1, 1, 48, 300000),
        walltime_minutes=120,
        intent_digest="sha256:intent",
        plan_digest="sha256:plan",
        policy_revision="sha256:rev",
        scheduler_binding=token,
        correlation_token=token,
        charged=True,
        settings={"COMPUTEMCP_SYSTEM": "site"},
        settings_path=f"{STORAGE_ROOT}/site/state/jobs/job-x/srun-site.settings",
        rendered_sbatch_argv=("--parsable",),
        rendered_renderer_revision="computemcp-slurm-renderer-v3",
        rendered_sbatch_script_digest="sha256:" + "0" * 64,
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity={
            "deployment_id": "site/queues/q1/environments/dev",
            "root_mode": "fakeroot",
        },
        recipe_build_revision="sha256:recipe",
        requested_selectors={
            "queue": {"named": "q1"},
            "environment": {"named": "dev"},
        },
    )
    payload = record.to_dict()
    assert payload["version"] == 2
    assert payload["schema_version"] == 3
    loaded = JobRecord.from_dict(payload)
    assert loaded.to_dict() == payload
    assert loaded.has_managed_binding is True
    assert loaded.environment == "dev"
    assert loaded.deployment_id == "site/queues/q1/environments/dev"
    assert loaded.requested_selectors == {
        "queue": {"named": "q1"},
        "environment": {"named": "dev"},
    }
    # Every v3 environment/deployment field is required for completeness.
    for field_name in (
        "environment",
        "deployment_id",
        "deployment_identity",
        "recipe_build_revision",
    ):
        incomplete = copy.deepcopy(record)
        setattr(
            incomplete,
            field_name,
            None if field_name != "deployment_identity" else {},
        )
        assert incomplete.has_managed_binding is False

    store = JobStore(tmp_path / "state")
    store.save_record(record)
    assert store.load_record(record.job_id).to_dict() == payload

    # Mapping inputs are converted to plain dicts; bad shapes fail closed.
    from types import MappingProxyType

    proxy_record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="proxy",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=3,
        deployment_identity=MappingProxyType({"k": "v"}),
        requested_selectors=MappingProxyType({"queue": {"omitted": True}}),
    )
    assert proxy_record.deployment_identity == {"k": "v"}
    assert proxy_record.requested_selectors == {
        "queue": {"omitted": True}
    }
    with pytest.raises(jobs.JobError):
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="bad",
            owner_client_id="A",
            target="site",
            kind="private",
            deployment_identity="not-a-mapping",
        )
    with pytest.raises(jobs.JobError):
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="bad",
            owner_client_id="A",
            target="site",
            kind="private",
            environment="",
        )


def test_schema3_submit_persists_frozen_identity_and_selectors(tmp_path):
    raw = v2_raw()
    _, snapshot = snapshot_for(raw)
    manager, scheduler, store = make_manager(tmp_path / "state")
    plan_input = request("A", queue=None, environment=None, request_id="s3-1")
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    record = asyncio.run(
        manager.submit_managed(
            plan, plan_input, snapshot, settings_factory=settings_factory
        )
    )
    assert record.schema_version == 3
    assert record.has_managed_binding is True
    assert record.queue == "q1"
    assert record.environment == "dev"
    assert record.deployment_id == "site/queues/q1/environments/dev"
    assert record.recipe_build_revision == plan.recipe_build_revision
    assert record.deployment_identity["root_mode"] == "fakeroot"
    assert record.deployment_identity["partition"] == "p1"
    assert record.deployment_identity["recipe_build_revision"] == (
        plan.recipe_build_revision
    )
    assert record.requested_selectors == {
        "queue": {"omitted": True},
        "environment": {"omitted": True},
    }
    disk = JobStore(tmp_path / "state").load_record(record.job_id)
    assert disk.to_dict() == record.to_dict()
    assert disk.has_managed_binding is True
    submission = store.load_submission(record.job_id)
    assert submission["environment"] == "dev"
    assert submission["requested_selectors"] == record.requested_selectors
    assert scheduler.submit_calls == 1
    # Internal record/payload never includes the client bearer token.
    dumped = json.dumps(record.to_dict(), sort_keys=True)
    assert SECRET_TOKENS["A"] not in dumped


# ---------------------------------------------------------------------------
# usage_report
# ---------------------------------------------------------------------------


def _seed_record(
    store: JobStore,
    *,
    owner: str,
    state: str,
    queue: str | None,
    environment: str | None,
    kind: str = "private",
    target: str = "site",
) -> JobRecord:
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id=f"seed-{jobs.new_job_id()}",
        owner_client_id=owner,
        target=target,
        kind=kind,
        state=state,
        schema_version=3,
        pool_id="pool",
        partition="p1" if queue == "q1" else "p2",
        queue=queue,
        environment=environment,
        deployment_id=(
            f"site/queues/{queue}/environments/{environment}"
            if queue and environment
            else None
        ),
    )
    store.save_record(record)
    return record


def test_usage_report_private_counts_hidden_names_and_revoked_read(tmp_path):
    raw = v2_raw()
    # Raise A's caps so the seeded states are all observable in the report.
    access = raw["clients"]["A"]["access"]["site"]
    access["max-jobs"] = 8
    access["queues"]["q1"]["max-jobs"] = 5
    access["queues"]["q2"]["max-jobs"] = 2
    raw["targets"]["site"]["queues"]["q-stub"] = {}
    access["queues"]["q-stub"] = {}
    _, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    for state in (
        jobs.PENDING,
        jobs.READY,
        jobs.STOPPING,
        jobs.SUBMISSION_UNKNOWN,
    ):
        _seed_record(
            store,
            owner="A",
            state=state,
            queue="q1",
            environment="dev",
        )
    # Terminal private jobs, shared jobs and another principal are excluded.
    _seed_record(
        store, owner="A", state=jobs.TERMINAL, queue="q1", environment="dev"
    )
    _seed_record(
        store,
        owner="A",
        state=jobs.PENDING,
        queue="q1",
        environment="dev",
        kind="shared",
    )
    _seed_record(
        store, owner="B", state=jobs.PENDING, queue="q1", environment="dev"
    )
    _seed_record(
        store, owner="A", state=jobs.PENDING, queue="q1", environment="bench"
    )
    _seed_record(
        store, owner="A", state=jobs.PENDING, queue="q2", environment="dev"
    )
    records = store.scan()

    report = usage_report(snapshot, records, "A", "site")
    assert set(report) == {"target", "queues", "environments"}
    assert report["target"] == {
        "max_jobs": 8,
        "effective_max_jobs": 8,
        "used": 6,
        "remaining": 2,
        "writable_concurrency": 1,
        "active_writers": 4,
        "queued_writers": 3,
    }
    assert report["queues"]["q1"] == {
        "max_jobs": 5,
        "effective_max_jobs": 5,
        "used": 5,
        "remaining": 0,
        "runnable": True,
        "reasons": [],
        "writable_concurrency": 1,
        "active_writers": 4,
        "queued_writers": 3,
    }
    assert report["queues"]["q2"]["used"] == 1
    assert report["queues"]["q2"]["remaining"] == 1
    assert report["queues"]["q-stub"]["runnable"] is False
    assert "stub_not_runnable" in report["queues"]["q-stub"]["reasons"]
    assert report["environments"] == {
        "bench": {
            "limit": 1,
            "used": 1,
            "remaining": 0,
            "writable_concurrency": 1,
            "active_writers": 1,
            "queued_writers": 0,
        }
    }
    json.dumps(report, sort_keys=True)

    # B cannot see hidden q2, bench, the stub, or A's environment limits.
    report_b = usage_report(snapshot, records, "B", "site")
    assert set(report_b["queues"]) == {"q1"}
    assert report_b["environments"] == {}
    assert report_b["target"] == {
        "max_jobs": 1,
        "effective_max_jobs": 1,
        "used": 1,
        "remaining": 0,
        "writable_concurrency": 1,
        "active_writers": 1,
        "queued_writers": 0,
    }
    dumped_b = json.dumps(report_b, sort_keys=True)
    for hidden in ('"q2"', '"bench"', '"q-stub"'):
        assert hidden not in dumped_b
    for secret in SECRET_TOKENS.values():
        assert secret not in dumped_b
    assert PIN_A not in dumped_b

    # Revoked/inaccessible client reads nothing and sees zero usage.
    raw_revoked = v2_raw()
    del raw_revoked["clients"]["B"]
    _, revoked_snapshot = snapshot_for(raw_revoked)
    revoked = usage_report(revoked_snapshot, records, "B", "site")
    assert revoked == {
        "target": {
            "max_jobs": 0,
            "effective_max_jobs": 0,
            "used": 0,
            "remaining": 0,
            "writable_concurrency": None,
            "active_writers": 0,
            "queued_writers": 0,
        },
        "queues": {},
        "environments": {},
    }


def test_usage_report_writable_concurrency_private_shared_clean_and_docker(
    tmp_path,
):
    from compute_mcp.slurm_policy import writable_concurrency_for

    raw = v2_raw()
    access = raw["clients"]["A"]["access"]["site"]
    access["max-jobs"] = 4
    access["queues"]["q1"]["max-jobs"] = 4
    access["environment-limits"]["dev"] = 4
    _, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "writers")
    generation = "a" * 64
    for _ in range(2):
        record = _seed_record(
            store, owner="A", state=jobs.READY, queue="q1", environment="dev"
        )
        record.recipe_build_revision = "sha256:" + generation
        record.deployment_identity = {"generation": generation}
        store.save_record(record)
    records = store.scan()
    report = usage_report(snapshot, records, "A", "site")
    assert report["target"]["used"] == 2
    assert report["target"]["max_jobs"] == 4
    for entry in (
        report["target"],
        report["queues"]["q1"],
        report["environments"]["dev"],
    ):
        assert entry["writable_concurrency"] == 1
        assert entry["active_writers"] == 2
        assert entry["queued_writers"] == 1

    # Different generations use distinct sandbox keys and run independently;
    # legacy records without a generation remain conservatively grouped.
    record_c = _seed_record(
        store, owner="A", state=jobs.READY, queue="q1", environment="dev"
    )
    record_c.recipe_build_revision = "sha256:" + "b" * 64
    record_c.deployment_identity = {"generation": "b" * 64}
    store.save_record(record_c)
    report_gen = usage_report(snapshot, store.scan(), "A", "site")
    assert report_gen["environments"]["dev"]["active_writers"] == 2
    assert report_gen["environments"]["dev"]["queued_writers"] == 1

    legacy = _seed_record(
        store, owner="A", state=jobs.PENDING, queue="q1", environment="dev"
    )
    assert legacy.recipe_build_revision is None
    report_legacy = usage_report(snapshot, store.scan(), "A", "site")
    assert report_legacy["environments"]["dev"]["active_writers"] == 4
    assert report_legacy["environments"]["dev"]["queued_writers"] == 3

    # Shared sandbox writer counts are global across clients and do not change
    # private max_jobs usage.
    shared_store = JobStore(tmp_path / "shared-writers")
    for owner in ("A", "B"):
        shared_record = _seed_record(
            shared_store,
            owner=owner,
            state=jobs.READY,
            queue="q1",
            environment="dev",
            kind="shared",
        )
        shared_record.recipe_build_revision = "sha256:" + generation
        shared_record.deployment_identity = {"generation": generation}
        shared_store.save_record(shared_record)
    shared_report = usage_report(snapshot, shared_store.scan(), "A", "site")
    assert shared_report["target"]["used"] == 0
    assert shared_report["environments"]["dev"]["writable_concurrency"] == 1
    assert shared_report["environments"]["dev"]["active_writers"] == 2
    assert shared_report["environments"]["dev"]["queued_writers"] == 1

    # Explicit clean-root records and non-Apptainer records are not counted as
    # persistent fakeroot writers even when the policy default is fakeroot.
    mixed_store = JobStore(tmp_path / "mixed-writers")
    fakeroot_record = _seed_record(
        mixed_store, owner="A", state=jobs.READY, queue="q1", environment="dev"
    )
    fakeroot_record.root_mode = "fakeroot"
    fakeroot_record.deployment_identity = {
        "runtime": "apptainer",
        "root_mode": "fakeroot",
        "recipe_build_revision": "sha256:" + "d" * 64,
    }
    mixed_store.save_record(fakeroot_record)
    for _ in range(2):
        clean_record = _seed_record(
            mixed_store, owner="A", state=jobs.READY, queue="q1", environment="dev"
        )
        clean_record.root_mode = "clean"
        clean_record.deployment_identity = {
            "runtime": "apptainer",
            "root_mode": "clean",
            "recipe_build_revision": "sha256:" + "e" * 64,
        }
        mixed_store.save_record(clean_record)
    mixed_report = usage_report(snapshot, mixed_store.scan(), "A", "site")
    assert mixed_report["environments"]["dev"]["active_writers"] == 1
    assert mixed_report["environments"]["dev"]["queued_writers"] == 0
    # Generation falls back to deployment_identity.recipe_build_revision when
    # the top-level record field is absent.
    generation_store = JobStore(tmp_path / "identity-generation")
    for _ in range(2):
        identity_record = _seed_record(
            generation_store, owner="A", state=jobs.READY, queue="q1", environment="dev"
        )
        identity_record.root_mode = "fakeroot"
        identity_record.deployment_identity = {
            "runtime": "apptainer",
            "root_mode": "fakeroot",
            "recipe_build_revision": "sha256:" + "f" * 64,
        }
        generation_store.save_record(identity_record)
    generation_report = usage_report(
        snapshot, generation_store.scan(), "A", "site"
    )
    assert generation_report["environments"]["dev"]["active_writers"] == 2
    assert generation_report["environments"]["dev"]["queued_writers"] == 1

    # Environment concurrency ignores queues not visible/granted to the client:
    # q1/dev is fakeroot (hidden from B), while B's granted q2/dev is clean.
    restricted_raw = v2_raw()
    q2_env = restricted_raw["targets"]["site"]["queues"]["q2"]["environments"]["dev"]
    q2_env.pop("build-location", None)
    q2_env["root_mode"] = "clean"
    q2_env["clean-image"] = "/opt/computemcp-clean.sif"
    q2_env["image-digest"] = "sha256:" + "d" * 64
    restricted_raw["clients"]["B"]["access"]["site"] = {
        "max-jobs": 2,
        "environment-limits": {"dev": 2},
        "queues": {"q2": {"environments": ["dev"], "max-jobs": 2}},
    }
    restricted_cfg = parse_config(restricted_raw)
    restricted_snapshot = restricted_cfg.policy_snapshot
    restricted_report = usage_report(restricted_snapshot, [], "B", "site")
    assert "q1" not in restricted_report["queues"]
    assert "dev" in restricted_report["environments"]
    assert restricted_report["environments"]["dev"]["writable_concurrency"] is None

    # Clean root mode has no persistent writable sandbox capacity.
    clean_raw = v2_raw()
    clean_raw["clients"]["A"]["access"]["site"]["environment-limits"]["dev"] = 4
    target_raw = clean_raw["targets"]["site"]
    target_raw["root_mode"] = "clean"
    for queue_raw in target_raw["queues"].values():
        for env_raw in queue_raw["environments"].values():
            env_raw["root_mode"] = "clean"
            env_raw["clean-image"] = "/opt/computemcp-clean.sif"
            env_raw["image-digest"] = "sha256:" + "c" * 64
            env_raw.pop("build-location", None)
    clean_cfg = parse_config(clean_raw)
    clean_snapshot = clean_cfg.policy_snapshot
    assert writable_concurrency_for(clean_snapshot, "site", "q1", "dev") is None
    clean_report = usage_report(clean_snapshot, [], "A", "site")
    assert clean_report["target"]["writable_concurrency"] is None
    assert clean_report["queues"]["q1"]["writable_concurrency"] is None
    assert clean_report["environments"]["dev"]["writable_concurrency"] is None
    assert clean_report["environments"]["dev"]["active_writers"] == 0
    assert clean_report["environments"]["dev"]["queued_writers"] == 0

    # Non-Apptainer runtime has no persistent writable sandbox capacity.
    docker_raw = {
        "config-version": 2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "user": "me",
                "client_key": str(tmp_path / "key"),
                "host_key_check": "off",
                "container": {
                    "runtime": "docker",
                    "storage-root": "/srv/computemcp",
                    "image": "ubuntu:24.04",
                    "gpus": ["nvidia"],
                },
                "bundle": {"source": "computemcp-container"},
                "environments": {"a": {}},
            }
        },
        "clients": {
            "one": {
                "token": "one-token",
                "access": {"host.a": {"max-jobs": 2}},
            }
        },
    }
    docker_cfg = parse_config(copy.deepcopy(docker_raw))
    docker_snapshot = docker_cfg.policy_snapshot
    assert writable_concurrency_for(docker_snapshot, "host.a", None, None) is None
    docker_report = usage_report(docker_snapshot, [], "one", "host.a")
    assert docker_report["target"]["writable_concurrency"] is None
    assert docker_report["target"]["active_writers"] == 0
    assert docker_report["target"]["queued_writers"] == 0


# ---------------------------------------------------------------------------
# v2 shared vs private displayed accounting
# ---------------------------------------------------------------------------


def test_v2_shared_accounting_separate_from_private_and_requirements(tmp_path):
    raw = v2_raw()
    _, snapshot = snapshot_for(raw)
    manager, scheduler, store = make_manager(tmp_path / "displayed")
    shared_req = request(
        "A", queue=None, environment=None, kind="shared", request_id="sh-1"
    )
    shared_plan = resolve_effective_plan(
        snapshot, shared_req, mode="shared_create"
    )
    shared = asyncio.run(
        manager.submit_managed(
            shared_plan, shared_req, snapshot, settings_factory=settings_factory
        )
    )
    assert shared.schema_version == 3
    assert shared.kind == "shared"
    assert shared.shared is True
    assert shared.queue == "q1"
    assert shared.environment == "dev"
    # Displayed private counters exclude the shared job.
    report = usage_report(snapshot, store.scan(), "A", "site")
    assert report["target"]["used"] == 0
    assert report["queues"]["q1"]["used"] == 0
    assert report["target"]["remaining"] == 2
    # Two private jobs still fit the target/queue caps of 2.
    for index in range(2):
        req = request("A", queue="q1", environment="dev", request_id=f"pr-{index}")
        plan = resolve_effective_plan(snapshot, req, mode="submit")
        asyncio.run(
            manager.submit_managed(
                plan, req, snapshot, settings_factory=settings_factory
            )
        )
    third = request("A", queue="q1", environment="dev", request_id="pr-2")
    third_plan = resolve_effective_plan(snapshot, third, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(
                third_plan, third, snapshot, settings_factory=settings_factory
            )
        )
    assert excinfo.value.code == "job_limit_exceeded"
    assert scheduler.submit_calls == 3
    active = [r for r in store.scan() if r.state != jobs.TERMINAL]
    assert len(active) == 3
    assert sum(1 for r in active if r.kind == "shared") == 1

    # Physical pool: shared counts once; without it only one private fits.
    raw_pool = v2_raw()
    raw_pool["resource_pools"]["pool"]["max-active-jobs"] = 2
    _, snapshot_pool = snapshot_for(raw_pool)
    manager2, scheduler2, store2 = make_manager(tmp_path / "pool")
    shared_req2 = request(
        "A", queue=None, environment=None, kind="shared", request_id="sh-2"
    )
    shared_plan2 = resolve_effective_plan(
        snapshot_pool, shared_req2, mode="shared_create"
    )
    asyncio.run(
        manager2.submit_managed(
            shared_plan2,
            shared_req2,
            snapshot_pool,
            settings_factory=settings_factory,
        )
    )
    private_req = request(
        "A", queue="q1", environment="dev", request_id="pool-pr-1"
    )
    private_plan = resolve_effective_plan(
        snapshot_pool, private_req, mode="submit"
    )
    asyncio.run(
        manager2.submit_managed(
            private_plan,
            private_req,
            snapshot_pool,
            settings_factory=settings_factory,
        )
    )
    second_req = request(
        "A", queue="q1", environment="dev", request_id="pool-pr-2"
    )
    second_plan = resolve_effective_plan(
        snapshot_pool, second_req, mode="submit"
    )
    with pytest.raises(AdmissionDenied) as pool_exc:
        asyncio.run(
            manager2.submit_managed(
                second_plan,
                second_req,
                snapshot_pool,
                settings_factory=settings_factory,
            )
        )
    assert pool_exc.value.code == "pool_quota_exceeded"
    assert scheduler2.submit_calls == 2
    assert len([r for r in store2.scan() if r.state != jobs.TERMINAL]) == 2

    # Shared creation requires shared-create + shared-use + default env grant.
    # Revoking shared-create remains a valid config and fails at policy time;
    # incomplete grants are rejected already at config load.
    candidate = v2_raw()
    candidate["clients"]["A"]["access"]["site"]["shared-create"] = False
    _, candidate_snapshot = snapshot_for(candidate)
    with pytest.raises(PolicyError) as shared_exc:
        resolve_effective_plan(
            candidate_snapshot, shared_req, mode="shared_create"
        )
    assert shared_exc.value.code == "operation_denied"
    for mutate, match in (
        (
            lambda r: r["clients"]["A"]["access"]["site"]["queues"]["q1"].__setitem__(
                "shared-use", False
            ),
            "shared-use",
        ),
        (
            lambda r: r["clients"]["A"]["access"]["site"]["queues"]["q1"].__setitem__(
                "environments", ["bench"]
            ),
            "named environment grant",
        ),
    ):
        candidate = v2_raw()
        mutate(candidate)
        with pytest.raises(ConfigError, match=match):
            snapshot_for(candidate)
    # Pinned queue/environment: requesting another queue/env/override denies.
    _, snap_base = snapshot_for(v2_raw())
    for req in (
        request(
            "A", queue="q2", environment="dev", kind="shared", request_id="sh-q"
        ),
        request(
            "A", queue="q1", environment="bench", kind="shared", request_id="sh-e"
        ),
    ):
        with pytest.raises(PolicyError):
            resolve_effective_plan(snap_base, req, mode="shared_create")

    # Revoking shared rights blocks new starts but preserves the existing
    # charge; operator cleanup and terminal release still succeed once.
    raw_revoked = v2_raw()
    raw_revoked["clients"]["A"]["access"]["site"]["shared-create"] = False
    _, snap_revoked = snapshot_for(raw_revoked)
    new_shared_req = request(
        "A", queue=None, environment=None, kind="shared", request_id="sh-after"
    )
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snap_revoked, new_shared_req, mode="shared_create"
        )
    held = store.load_record(shared.job_id)
    assert held.charged is True
    assert held.schema_version == 3
    terminal = store.record_terminal(
        shared.job_id, "operator_cleanup", now=1500.0
    )
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    again = store.record_terminal(
        shared.job_id, "operator_cleanup", now=1501.0
    )
    assert again.charged is False
    assert store.load_record(shared.job_id).environment == "dev"


# ---------------------------------------------------------------------------
# concurrent last queue slot, single bucket, same pool after restart
# ---------------------------------------------------------------------------


def test_concurrent_envs_last_queue_slot_one_dispatch_bucket_same_pool_after_restart(
    tmp_path,
):
    raw = v2_raw()
    access = raw["clients"]["A"]["access"]["site"]
    access["max-jobs"] = 3
    access["queues"]["q1"]["max-jobs"] = 1
    access["queues"]["q2"]["max-jobs"] = 2
    raw["resource_pools"]["pool"]["max-active-jobs"] = 2
    _, snapshot = snapshot_for(raw)
    results = run_race(
        tmp_path,
        raw,
        [
            ("A", "q1", "dev", "env-dev"),
            ("A", "q1", "bench", "env-bench"),
        ],
    )
    log_lines = results[-1]["_log_lines"]
    outcomes = results[:-1]
    statuses = sorted(item["status"] for item in outcomes)
    assert statuses == ["denied", "submitted"], outcomes
    denied = next(item for item in outcomes if item["status"] == "denied")
    assert denied["code"] == "queue_quota_exceeded"
    submitted = next(item for item in outcomes if item["status"] == "submitted")
    assert submitted["schema_version"] == 3
    assert len(log_lines) == 1
    log_line = json.loads(log_lines[0])
    assert log_line["job_id"] == submitted["job_id"]

    # Restart with a fresh store/manager on the same state root.
    state = tmp_path / "race-state"
    store = JobStore(state)
    records = [r for r in store.scan() if r.state != jobs.TERMINAL]
    assert len(records) == 1
    assert records[0].job_id == submitted["job_id"]
    assert records[0].charged is True
    assert records[0].schema_version == 3
    assert records[0].pool_id == "pool"
    quota = QuotaManager({}, default_limit=100)
    asyncio.run(quota.restore(records))
    assert quota.counted("A", "site") == 1
    report = usage_report(snapshot, records, "A", "site")
    assert report["target"] == {
        "max_jobs": 3,
        "effective_max_jobs": 3,
        "used": 1,
        "remaining": 2,
        "writable_concurrency": 1,
        "active_writers": 1,
        "queued_writers": 0,
    }
    assert report["queues"]["q1"]["used"] == 1
    assert report["queues"]["q1"]["remaining"] == 0
    assert report["queues"]["q2"]["used"] == 0

    manager, scheduler, store = make_manager(state)
    # q2 still fits in target/queue caps, so same-pool accounting must allow
    # exactly one more physical job; the next one is denied by the pool cap.
    q2_req = request("A", queue="q2", environment="dev", request_id="q2-a")
    q2_plan = resolve_effective_plan(snapshot, q2_req, mode="submit")
    accepted = asyncio.run(
        manager.submit_managed(
            q2_plan, q2_req, snapshot, settings_factory=settings_factory
        )
    )
    assert accepted.state == jobs.PENDING
    q2_req_b = request(
        "A", queue="q2", environment="dev", request_id="q2-b"
    )
    q2_plan_b = resolve_effective_plan(snapshot, q2_req_b, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(
                q2_plan_b, q2_req_b, snapshot, settings_factory=settings_factory
            )
        )
    assert excinfo.value.code == "pool_quota_exceeded"
    assert scheduler.submit_calls == 1
    assert len([r for r in store.scan() if r.state != jobs.TERMINAL]) == 2


# ---------------------------------------------------------------------------
# replay, reload, migration, lost ack, crash, revocation, rollback
# ---------------------------------------------------------------------------


def test_replay_reload_omitted_default_and_changed_intent(tmp_path):
    raw = v2_raw()
    _, snap_before = snapshot_for(raw)
    manager, scheduler, store = make_manager(tmp_path / "state")
    explicit_req = request(
        "A", queue="q1", environment="dev", request_id="r-explicit"
    )
    explicit_plan = resolve_effective_plan(
        snap_before, explicit_req, mode="submit"
    )
    explicit = asyncio.run(
        manager.submit_managed(
            explicit_plan,
            explicit_req,
            snap_before,
            settings_factory=settings_factory,
        )
    )
    omitted_req = request(
        "A", queue=None, environment="dev", request_id="r-omitted"
    )
    omitted_plan = resolve_effective_plan(
        snap_before, omitted_req, mode="submit"
    )
    omitted = asyncio.run(
        manager.submit_managed(
            omitted_plan,
            omitted_req,
            snap_before,
            settings_factory=settings_factory,
        )
    )
    assert omitted.queue == "q1"
    assert omitted.requested_selectors["queue"] == {"omitted": True}
    assert scheduler.submit_calls == 2

    # Reload moves the default queue to q2 (new policy revision).
    raw_after = copy.deepcopy(raw)
    raw_after["targets"]["site"]["slurm"]["default-queue"] = "q2"
    _, snap_after = snapshot_for(raw_after)
    assert snap_after.revision != snap_before.revision

    restarted_store = JobStore(tmp_path / "state")
    restarted = JobManager(
        restarted_store,
        scheduler2 := RecordingScheduler(),
        QuotaManager({}, default_limit=100),
        clock=lambda: 2000.0,
    )
    # Identical explicit replay returns the original frozen record, no submit.
    replay_plan = resolve_effective_plan(
        snap_after, explicit_req, mode="submit"
    )
    replay = asyncio.run(
        restarted.submit_managed(
            replay_plan,
            explicit_req,
            snap_after,
            settings_factory=settings_factory,
        )
    )
    assert replay.job_id == explicit.job_id
    assert replay.plan_digest == explicit.plan_digest
    assert replay.policy_revision == snap_before.revision
    assert replay.environment == "dev"
    assert replay.deployment_id == "site/queues/q1/environments/dev"
    # Omitted-selector replay keeps the original queue even though the default
    # moved; persisted original intent is compared after current auth.
    omitted_plan_new = resolve_effective_plan(
        snap_after, omitted_req, mode="submit"
    )
    assert omitted_plan_new.queue == "q2"
    replay_omitted = asyncio.run(
        restarted.submit_managed(
            omitted_plan_new,
            omitted_req,
            snap_after,
            settings_factory=settings_factory,
        )
    )
    assert replay_omitted.job_id == omitted.job_id
    assert replay_omitted.queue == "q1"
    assert replay_omitted.requested_selectors == omitted.requested_selectors
    assert replay_omitted.plan_digest == omitted.plan_digest
    assert scheduler2.submit_calls == 0
    assert len(restarted_store.scan()) == 2

    # Changed intent under the same request id conflicts without side effects.
    changed_req = request(
        "A", queue="q1", environment="bench", request_id="r-explicit"
    )
    changed_plan = resolve_effective_plan(
        snap_after, changed_req, mode="submit"
    )
    with pytest.raises(RequestIdConflict):
        asyncio.run(
            restarted.submit_managed(
                changed_plan,
                changed_req,
                snap_after,
                settings_factory=settings_factory,
            )
        )
    assert scheduler2.submit_calls == 0
    assert len(restarted_store.scan()) == 2
    # Replay after a further restart still returns the same record.
    third = JobManager(
        JobStore(tmp_path / "state"),
        RecordingScheduler(),
        QuotaManager({}, default_limit=100),
    )
    replay_again = asyncio.run(
        third.submit_managed(
            replay_plan,
            explicit_req,
            snap_after,
            settings_factory=settings_factory,
        )
    )
    assert replay_again.job_id == explicit.job_id
    assert replay_again.deployment_id == explicit.deployment_id
    assert len(JobStore(tmp_path / "state").scan()) == 2


def test_lost_ack_crash_recovery_no_duplicate_and_operator_cleanup(tmp_path):
    raw = v2_raw()
    _, snapshot = snapshot_for(raw)
    scheduler = LostAckScheduler()
    manager, _, store = make_manager(tmp_path / "lost", scheduler=scheduler)
    req = request("A", queue="q1", environment="dev", request_id="lost-1")
    plan = resolve_effective_plan(snapshot, req, mode="submit")
    with pytest.raises(SubmissionUncertain):
        asyncio.run(
            manager.submit_managed(
                plan, req, snapshot, settings_factory=settings_factory
            )
        )
    record = store.scan()[0]
    assert record.state == jobs.SUBMISSION_UNKNOWN
    assert record.charged is True
    assert record.schema_version == 3
    assert record.environment == "dev"
    assert record.has_managed_binding is True
    assert scheduler.submit_calls == 1
    # Uncertainty retains the charge: replay returns the record, never a new
    # submission, even though the scheduler would accept another submit now.
    replay = asyncio.run(
        manager.submit_managed(
            plan, req, snapshot, settings_factory=settings_factory
        )
    )
    assert replay.job_id == record.job_id
    assert scheduler.submit_calls == 1
    assert store.load_record(record.job_id).charged is True
    # Restart/reconcile recovers by token binding without a second submit.
    manager2 = JobManager(
        JobStore(tmp_path / "lost"),
        scheduler,
        QuotaManager({}, default_limit=100),
        clock=lambda: 1000.0,
    )
    asyncio.run(manager2.reconcile_all())
    recovered = manager2.store.load_record(record.job_id)
    assert recovered.state in (jobs.PENDING, jobs.STARTING, jobs.READY)
    assert recovered.slurm_job_id is not None
    assert recovered.charged is True
    assert recovered.uncertainty_code is None
    assert recovered.environment == "dev"
    assert recovered.has_managed_binding is True
    assert scheduler.submit_calls == 1
    scheduler.states[recovered.slurm_job_id] = "COMPLETED"
    terminal = asyncio.run(manager2.poll(record.job_id))
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    again = asyncio.run(
        manager2.submit_managed(
            plan, req, snapshot, settings_factory=settings_factory
        )
    )
    assert again.job_id == record.job_id
    assert scheduler.submit_calls == 1

    # Subprocess crash after scheduler accept, before acknowledgement.
    crash_state = tmp_path / "crash-state"
    scheduler_path = tmp_path / "scheduler.json"
    ctx = multiprocessing.get_context("fork")
    proc = ctx.Process(
        target=_crash_accept_worker,
        args=(
            str(crash_state),
            raw,
            str(scheduler_path),
            "crash-1",
            1000.0,
        ),
    )
    proc.start()
    proc.join(timeout=40)
    assert proc.exitcode == 42
    persisted = json.loads(scheduler_path.read_text(encoding="utf-8"))
    assert persisted["submits"] == 1
    crash_store = JobStore(crash_state)
    crash_records = crash_store.scan()
    assert len(crash_records) == 1
    crash_record = crash_records[0]
    assert crash_record.state == jobs.SUBMITTING
    assert crash_record.slurm_job_id is None
    assert crash_record.charged is True
    assert crash_record.schema_version == 3
    assert crash_record.has_managed_binding is True
    restart_scheduler = FileTokenScheduler(str(scheduler_path))
    restart_manager = JobManager(
        crash_store,
        restart_scheduler,
        QuotaManager({}, default_limit=100),
        clock=lambda: 1000.0,
    )
    report = asyncio.run(restart_manager.reconcile_all())
    assert report.recovered == 1
    recovered_crash = crash_store.load_record(crash_record.job_id)
    assert recovered_crash.state == jobs.PENDING
    assert recovered_crash.slurm_job_id is not None
    assert recovered_crash.charged is True
    assert recovered_crash.environment == "dev"
    assert recovered_crash.has_managed_binding is True
    assert json.loads(scheduler_path.read_text(encoding="utf-8"))["submits"] == 1
    # Authorized operator cleanup works and releases exactly once.
    stopped = asyncio.run(
        restart_manager.stop(
            recovered_crash.job_id, reason="operator_cleanup"
        )
    )
    assert stopped.state == jobs.STOPPING
    polled = asyncio.run(
        restart_manager.poll(recovered_crash.job_id)
    )
    assert polled.state == jobs.TERMINAL
    assert polled.charged is False
    final = crash_store.record_terminal(
        recovered_crash.job_id, "operator_cleanup", now=3000.0
    )
    assert final.charged is False
    assert crash_store.load_record(recovered_crash.job_id).environment == "dev"


def test_revoked_pending_rollback_migration_and_cleanup(tmp_path):
    raw = v2_raw()
    access = raw["clients"]["A"]["access"]["site"]
    access["max-jobs"] = 1
    access["queues"]["q1"]["max-jobs"] = 1
    _, snap_old = snapshot_for(raw)
    manager, scheduler, store = make_manager(tmp_path / "state")
    req = request("A", queue="q1", environment="dev", request_id="pending-1")
    plan = resolve_effective_plan(snap_old, req, mode="submit")
    pending = asyncio.run(
        manager.submit_managed(
            plan, req, snap_old, settings_factory=settings_factory
        )
    )
    assert pending.state == jobs.PENDING
    assert pending.charged is True
    assert pending.schema_version == 3
    assert pending.has_managed_binding is True

    # Revoked client: current auth denies replay/read; old plan is stale.
    raw_revoked = copy.deepcopy(raw)
    del raw_revoked["clients"]["A"]
    _, snap_revoked = snapshot_for(raw_revoked)
    with pytest.raises(PolicyError) as denied:
        resolve_effective_plan(snap_revoked, req, mode="submit")
    assert denied.value.code in ("operation_denied", "not_found")
    stale = store.reserve_intent(snap_revoked, req, plan, now=1100.0)
    assert stale.status == "denied"
    assert stale.code == "stale_policy"
    assert len(store.scan()) == 1
    revoked_report = usage_report(snap_revoked, store.scan(), "A", "site")
    assert revoked_report["target"]["used"] == 0
    assert revoked_report["queues"] == {}
    # Running/pending jobs keep their stored identity and charge; reconcile
    # under the revoked config never re-resolves current defaults.
    revoked_reconcile = JobManager(
        store,
        scheduler,
        QuotaManager({}, default_limit=100),
        clock=lambda: 1200.0,
    )
    asyncio.run(revoked_reconcile.reconcile_all())
    held = store.load_record(pending.job_id)
    assert held.state == jobs.PENDING
    assert held.charged is True
    assert held.slurm_job_id == pending.slurm_job_id
    assert held.environment == "dev"
    assert held.deployment_id == pending.deployment_id

    # Rollback to the original config: the existing charge is preserved (no
    # quota reset), blocking new work until cleanup; operator cleanup works.
    rollback_report = usage_report(snap_old, store.scan(), "A", "site")
    assert rollback_report["target"]["used"] == 1
    assert rollback_report["target"]["remaining"] == 0
    new_req = request("A", queue="q1", environment="dev", request_id="new-1")
    new_plan = resolve_effective_plan(snap_old, new_req, mode="submit")
    blocked = store.reserve_intent(snap_old, new_req, new_plan, now=1300.0)
    assert blocked.status == "denied"
    assert blocked.code == "job_limit_exceeded"
    cleaned = store.record_terminal(
        pending.job_id, "operator_cleanup", now=1301.0
    )
    assert cleaned.state == jobs.TERMINAL
    assert cleaned.charged is False
    assert cleaned.schema_version == 3
    assert cleaned.environment == "dev"
    again = store.record_terminal(
        pending.job_id, "operator_cleanup", now=1302.0
    )
    assert again.charged is False
    after_cleanup = usage_report(snap_old, store.scan(), "A", "site")
    assert after_cleanup["target"]["used"] == 0
    admitted = store.reserve_intent(snap_old, new_req, new_plan, now=1303.0)
    assert admitted.status == "reserved"

    # Migration: legacy schema-2 records are rejected; legacy job request
    # shapes are rejected by reserve_intent before any remote or quota effect.
    migration_store = JobStore(tmp_path / "migration-state")
    legacy_id = jobs.new_job_id()
    legacy_payload = {
        "version": 2,
        "schema_version": 2,
        "job_id": legacy_id,
        "request_id": "legacy-req",
        "owner_client_id": "A",
        "target": "site",
        "kind": "private",
        "state": jobs.PENDING,
        "slurm_job_id": "7777",
        "cluster": "site",
        "scheduler_state": "PENDING",
        "correlation_token": "cmcp-legacy-migration",
        "remote_state": "target",
        "created_at": 50.0,
        "updated_at": 51.0,
        "submitted_at": 51.0,
        "charged": True,
        "pool_id": "pool",
        "partition": "p1",
        "queue": "q1",
        "resources": {
            "nodes": 1,
            "gpus": 1,
            "cpus": 48,
            "memory_mib": 300000,
        },
        "walltime_minutes": 120,
        "intent_digest": "sha256:legacy-intent",
        "plan_digest": "sha256:legacy-plan",
        "policy_revision": "sha256:legacy-rev",
        "scheduler_binding": "cmcp-legacy-migration",
        "owner_bucket": "A",
        "shared": False,
    }
    legacy_dir = migration_store.jobs_dir / legacy_id
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "job.json").write_text(
        json.dumps(legacy_payload), encoding="utf-8"
    )
    with pytest.raises(jobs.JobError):
        migration_store.load_record(legacy_id)
    assert [err.job_id for err in migration_store.snapshot().errors] == [
        legacy_id
    ]
    (legacy_dir / "job.json").unlink()
    legacy_dir.rmdir()
    canonical_req = request(
        "A", queue="q1", environment="dev", request_id="legacy-req"
    )
    canonical_plan = resolve_effective_plan(
        snap_old, canonical_req, mode="submit"
    )
    for parameters in ({}, {"preset": "old"}, {"set": {"nodes": 1}}):
        legacy_request = JobRequest(
            client_id="A",
            target="site",
            request_id="legacy-shape",
            parameters=parameters,
        )
        rejected = migration_store.reserve_intent(
            snap_old, legacy_request, canonical_plan, now=1401.0
        )
        assert rejected.status == "denied"
        assert rejected.code == "invalid_request"
    admitted_new = migration_store.reserve_intent(
        snap_old, canonical_req, canonical_plan, now=1404.0
    )
    assert admitted_new.status == "reserved"


# ---------------------------------------------------------------------------
# caps, restart, lower caps, omission inherits, zero disables
# ---------------------------------------------------------------------------


def test_caps_restart_lower_caps_and_one_each(tmp_path):
    raw = v2_raw()
    _, snapshot = snapshot_for(raw)
    manager, scheduler, store = make_manager(tmp_path / "caps")
    for request_id, queue, environment in (
        ("v-dev", "q1", "dev"),
        ("v-bench", "q1", "bench"),
    ):
        req = request(
            "A", queue=queue, environment=environment, request_id=request_id
        )
        plan = resolve_effective_plan(snapshot, req, mode="submit")
        record = asyncio.run(
            manager.submit_managed(
                plan, req, snapshot, settings_factory=settings_factory
            )
        )
        assert record.environment == environment
        assert record.deployment_id == (
            f"site/queues/q1/environments/{environment}"
        )
    # Two V100 jobs fill the target cap of 2; H100 is rejected.
    h_req = request("A", queue="q2", environment="dev", request_id="h-denied")
    h_plan = resolve_effective_plan(snapshot, h_req, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(
                h_plan, h_req, snapshot, settings_factory=settings_factory
            )
        )
    assert excinfo.value.code == "job_limit_exceeded"
    assert scheduler.submit_calls == 2

    # Restart preserves both charges; another request remains denied.
    restarted_manager, restarted_scheduler, restarted_store = make_manager(
        tmp_path / "caps"
    )
    report = usage_report(snapshot, restarted_store.scan(), "A", "site")
    assert report["target"]["used"] == 2
    assert report["queues"]["q1"]["used"] == 2
    assert report["queues"]["q2"]["used"] == 0
    with pytest.raises(AdmissionDenied):
        asyncio.run(
            restarted_manager.submit_managed(
                h_plan, h_req, snapshot, settings_factory=settings_factory
            )
        )
    assert restarted_scheduler.submit_calls == 0

    # One V100 + one H100 is allowed; a second H100 is rejected by its queue
    # cap of 1 (fresh state to isolate the target budget).
    manager2, scheduler2, store2 = make_manager(tmp_path / "one-each")
    for request_id, queue in (("h-one", "q2"), ("v-one", "q1")):
        req = request(
            "A", queue=queue, environment="dev", request_id=request_id
        )
        plan = resolve_effective_plan(snapshot, req, mode="submit")
        record = asyncio.run(
            manager2.submit_managed(
                plan, req, snapshot, settings_factory=settings_factory
            )
        )
        assert record.queue == queue
    report2 = usage_report(snapshot, store2.scan(), "A", "site")
    assert report2["queues"]["q2"]["used"] == 1
    assert report2["queues"]["q1"]["used"] == 1
    assert report2["target"]["used"] == 2
    manager3, scheduler3, store3 = make_manager(tmp_path / "one-each-h100")
    req_h1 = request("A", queue="q2", environment="dev", request_id="h-a")
    req_h2 = request("A", queue="q2", environment="dev", request_id="h-b")
    plan_h1 = resolve_effective_plan(snapshot, req_h1, mode="submit")
    asyncio.run(
        manager3.submit_managed(
            plan_h1, req_h1, snapshot, settings_factory=settings_factory
        )
    )
    plan_h2 = resolve_effective_plan(snapshot, req_h2, mode="submit")
    with pytest.raises(AdmissionDenied) as h_exc:
        asyncio.run(
            manager3.submit_managed(
                plan_h2, req_h2, snapshot, settings_factory=settings_factory
            )
        )
    assert h_exc.value.code == "queue_quota_exceeded"
    assert scheduler3.submit_calls == 1

    # Lower caps on reload preserve existing charges and block new work until
    # enough active jobs drain for the lowered limit.
    raw_lower = copy.deepcopy(raw)
    raw_lower["clients"]["A"]["access"]["site"]["max-jobs"] = 1
    raw_lower["clients"]["A"]["access"]["site"]["queues"]["q1"][
        "max-jobs"
    ] = 1
    _, snapshot_lower = snapshot_for(raw_lower)
    manager4, scheduler4, store4 = make_manager(tmp_path / "lower")
    active_ids = []
    for index, environment in enumerate(("dev", "bench")):
        req = request(
            "A", queue="q1", environment=environment, request_id=f"low-{index}"
        )
        plan = resolve_effective_plan(snapshot, req, mode="submit")
        record = asyncio.run(
            manager4.submit_managed(
                plan, req, snapshot, settings_factory=settings_factory
            )
        )
        active_ids.append(record.job_id)
    new_req = request(
        "A", queue="q1", environment="dev", request_id="low-new"
    )
    new_plan = resolve_effective_plan(snapshot_lower, new_req, mode="submit")
    denied_low = store4.reserve_intent(
        snapshot_lower, new_req, new_plan, now=2000.0
    )
    assert denied_low.status == "denied"
    assert denied_low.code == "job_limit_exceeded"
    assert {
        store4.load_record(job_id).charged for job_id in active_ids
    } == {True}
    store4.record_terminal(active_ids[0], "scheduler_completed", now=2001.0)
    still = store4.reserve_intent(
        snapshot_lower, new_req, new_plan, now=2002.0
    )
    assert still.status == "denied"
    assert still.code == "job_limit_exceeded"
    store4.record_terminal(active_ids[1], "scheduler_completed", now=2003.0)
    admitted_low = store4.reserve_intent(
        snapshot_lower, new_req, new_plan, now=2004.0
    )
    assert admitted_low.status == "reserved"
    assert scheduler4.submit_calls == 2


def test_omission_inherits_and_zero_disables(tmp_path):
    # Omitted queue max-jobs inherits the target cap (2).
    raw = v2_raw()
    del raw["clients"]["A"]["access"]["site"]["queues"]["q1"]["max-jobs"]
    raw["clients"]["A"]["access"]["site"]["environment-limits"] = {}
    _, snapshot = snapshot_for(raw)
    assert effective_target_max_jobs(snapshot.clients["A"], "site") == 2
    assert effective_queue_max_jobs(snapshot.clients["A"], "site", "q1") == 2
    manager, scheduler, store = make_manager(tmp_path / "inherit")
    for index in range(2):
        req = request(
            "A", queue="q1", environment="dev", request_id=f"inh-{index}"
        )
        plan = resolve_effective_plan(snapshot, req, mode="submit")
        asyncio.run(
            manager.submit_managed(
                plan, req, snapshot, settings_factory=settings_factory
            )
        )
    third_req = request(
        "A", queue="q1", environment="dev", request_id="inh-2"
    )
    third_plan = resolve_effective_plan(snapshot, third_req, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(
                third_plan, third_req, snapshot, settings_factory=settings_factory
            )
        )
    assert excinfo.value.code == "job_limit_exceeded"
    assert scheduler.submit_calls == 2

    # Omitted target max-jobs defaults to 1; a larger queue cap cannot raise it.
    raw_default = copy.deepcopy(raw)
    del raw_default["clients"]["A"]["access"]["site"]["max-jobs"]
    raw_default["clients"]["A"]["access"]["site"]["queues"]["q1"][
        "max-jobs"
    ] = 5
    _, snap_default = snapshot_for(raw_default)
    assert effective_target_max_jobs(snap_default.clients["A"], "site") == 1
    assert effective_queue_max_jobs(snap_default.clients["A"], "site", "q1") == 1
    manager_d, scheduler_d, _ = make_manager(tmp_path / "default-one")
    req_d1 = request("A", queue="q1", environment="dev", request_id="d-1")
    plan_d1 = resolve_effective_plan(snap_default, req_d1, mode="submit")
    asyncio.run(
        manager_d.submit_managed(
            plan_d1, req_d1, snap_default, settings_factory=settings_factory
        )
    )
    req_d2 = request("A", queue="q1", environment="dev", request_id="d-2")
    plan_d2 = resolve_effective_plan(snap_default, req_d2, mode="submit")
    with pytest.raises(AdmissionDenied) as d_exc:
        asyncio.run(
            manager_d.submit_managed(
                plan_d2, req_d2, snap_default, settings_factory=settings_factory
            )
        )
    assert d_exc.value.code == "job_limit_exceeded"
    assert scheduler_d.submit_calls == 1

    # Zero disables new private starts at each scope.
    raw_zero_target = v2_raw()
    raw_zero_target["clients"]["A"]["access"]["site"]["shared-create"] = False
    raw_zero_target["clients"]["A"]["access"]["site"]["max-jobs"] = 0
    _, snap_zero_target = snapshot_for(raw_zero_target)
    req_z = request("A", queue="q1", environment="dev", request_id="z-target")
    plan_z = resolve_effective_plan(
        snap_zero_target, req_z, mode="submit"
    )
    zero_store = JobStore(tmp_path / "zero-target")
    denied = zero_store.reserve_intent(
        snap_zero_target, req_z, plan_z, now=10.0
    )
    assert denied.status == "denied"
    assert denied.code == "job_limit_exceeded"
    assert zero_store.scan() == []

    raw_zero_queue = v2_raw()
    raw_zero_queue["clients"]["A"]["access"]["site"]["shared-create"] = False
    raw_zero_queue["clients"]["A"]["access"]["site"]["queues"]["q1"][
        "max-jobs"
    ] = 0
    _, snap_zero_queue = snapshot_for(raw_zero_queue)
    assert effective_queue_max_jobs(
        snap_zero_queue.clients["A"], "site", "q1"
    ) == 0
    plan_zq = resolve_effective_plan(snap_zero_queue, req_z, mode="submit")
    zero_store2 = JobStore(tmp_path / "zero-queue")
    denied_q = zero_store2.reserve_intent(
        snap_zero_queue, req_z, plan_zq, now=10.0
    )
    assert denied_q.status == "denied"
    assert denied_q.code == "queue_quota_exceeded"
    assert zero_store2.scan() == []

    raw_zero_env = v2_raw()
    raw_zero_env["clients"]["A"]["access"]["site"]["environment-limits"] = {
        "dev": 0
    }
    _, snap_zero_env = snapshot_for(raw_zero_env)
    plan_ze = resolve_effective_plan(snap_zero_env, req_z, mode="submit")
    zero_store3 = JobStore(tmp_path / "zero-env")
    denied_e = zero_store3.reserve_intent(
        snap_zero_env, req_z, plan_ze, now=10.0
    )
    assert denied_e.status == "denied"
    assert denied_e.code == "environment_quota_exceeded"
    assert zero_store3.scan() == []

    # Lowering a cap to zero still allows cleanup of an existing owned job.
    held = store.load_record(store.scan()[0].job_id)
    assert held.charged is True
    cleaned = store.record_terminal(
        held.job_id, "operator_cleanup", now=20.0
    )
    assert cleaned.charged is False
    assert cleaned.state == jobs.TERMINAL


def test_environment_limit_is_target_wide_across_queues(tmp_path):
    raw = v2_raw()
    access = raw["clients"]["A"]["access"]["site"]
    access["environment-limits"] = {"dev": 1}
    _, snapshot = snapshot_for(raw)
    manager, scheduler, store = make_manager(tmp_path / "env-wide")
    # q1 dev fits the single target-wide dev slot.
    req_q1 = request("A", queue="q1", environment="dev", request_id="env-q1")
    plan_q1 = resolve_effective_plan(snapshot, req_q1, mode="submit")
    first = asyncio.run(
        manager.submit_managed(
            plan_q1, req_q1, snapshot, settings_factory=settings_factory
        )
    )
    assert first.environment == "dev"
    # The same environment on a different queue shares the target-wide cap.
    req_q2 = request("A", queue="q2", environment="dev", request_id="env-q2")
    plan_q2 = resolve_effective_plan(snapshot, req_q2, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(
                plan_q2, req_q2, snapshot, settings_factory=settings_factory
            )
        )
    assert excinfo.value.code == "environment_quota_exceeded"
    assert scheduler.submit_calls == 1
    assert len(store.scan()) == 1
    report = usage_report(snapshot, store.scan(), "A", "site")
    assert report["environments"] == {
        "dev": {
            "limit": 1,
            "used": 1,
            "remaining": 0,
            "writable_concurrency": 1,
            "active_writers": 1,
            "queued_writers": 0,
        }
    }
    assert report["queues"]["q1"]["used"] == 1
    assert report["queues"]["q2"]["used"] == 0
    assert report["target"]["used"] == 1
    # Other environments on another queue are unaffected by the dev cap.
    raw_other = v2_raw()
    raw_other["clients"]["A"]["access"]["site"]["environment-limits"] = {
        "dev": 1
    }
    raw_other["clients"]["A"]["access"]["site"]["queues"]["q2"][
        "environments"
    ] = ["dev", "bench"]
    raw_other["targets"]["site"]["queues"]["q2"]["environments"]["bench"] = (
        copy.deepcopy(
            raw_other["targets"]["site"]["queues"]["q1"]["environments"][
                "bench"
            ]
        )
    )
    _, snap_other = snapshot_for(raw_other)
    manager2, scheduler2, store2 = make_manager(tmp_path / "env-wide-other")
    req_dev = request("A", queue="q1", environment="dev", request_id="o-dev")
    plan_dev = resolve_effective_plan(snap_other, req_dev, mode="submit")
    asyncio.run(
        manager2.submit_managed(
            plan_dev, req_dev, snap_other, settings_factory=settings_factory
        )
    )
    req_bench = request(
        "A", queue="q2", environment="bench", request_id="o-bench"
    )
    plan_bench = resolve_effective_plan(snap_other, req_bench, mode="submit")
    bench_record = asyncio.run(
        manager2.submit_managed(
            plan_bench,
            req_bench,
            snap_other,
            settings_factory=settings_factory,
        )
    )
    assert bench_record.queue == "q2"
    assert bench_record.environment == "bench"
    assert scheduler2.submit_calls == 2
    # Draining the dev job frees the target-wide dev slot on q2.
    store.record_terminal(first.job_id, "scheduler_completed", now=1500.0)
    admitted_q2 = asyncio.run(
        manager.submit_managed(
            plan_q2, req_q2, snapshot, settings_factory=settings_factory
        )
    )
    assert admitted_q2.queue == "q2"


def test_race_v100_envs_and_h100_last_slot(tmp_path):
    # Two concurrent V100 environments both fit the example target/queue cap
    # of 2 (development + benchmark).
    raw_v100 = v2_raw()
    raw_v100["resource_pools"]["pool"]["max-active-jobs"] = 8
    results = run_race(
        tmp_path / "v100",
        raw_v100,
        [
            ("A", "q1", "dev", "race-v-dev"),
            ("A", "q1", "bench", "race-v-bench"),
        ],
    )
    v_outcomes = results[:-1]
    assert [item["status"] for item in v_outcomes] == [
        "submitted",
        "submitted",
    ]
    assert len(results[-1]["_log_lines"]) == 2
    assert sorted(item["environment"] for item in v_outcomes) == [
        "bench",
        "dev",
    ]

    # Two concurrent H100 requests for the single H100 queue slot: exactly
    # one dispatch and one charge after restart.
    raw_h100 = v2_raw()
    raw_h100["resource_pools"]["pool"]["max-active-jobs"] = 8
    raw_h100["targets"]["site"]["slurm"]["default-queue"] = "q2"
    h_tmp = tmp_path / "h100"
    h_tmp.mkdir()
    h_results = run_race(
        h_tmp,
        raw_h100,
        [
            ("A", "q2", "dev", "race-h1"),
            ("A", "q2", "dev", "race-h2"),
        ],
    )
    h_outcomes = h_results[:-1]
    assert sorted(item["status"] for item in h_outcomes) == [
        "denied",
        "submitted",
    ]
    h_denied = next(item for item in h_outcomes if item["status"] == "denied")
    assert h_denied["code"] == "queue_quota_exceeded"
    assert len(h_results[-1]["_log_lines"]) == 1
    _, snap_h = snapshot_for(raw_h100)
    restarted_store = JobStore(h_tmp / "race-state")
    active = [r for r in restarted_store.scan() if r.state != jobs.TERMINAL]
    assert len(active) == 1
    assert active[0].queue == "q2"
    assert active[0].charged is True
    report = usage_report(snap_h, active, "A", "site")
    assert report["queues"]["q2"]["used"] == 1
    assert report["queues"]["q2"]["remaining"] == 0
    # A fresh admission for the last H100 slot is still rejected after restart.
    req = request("A", queue="q2", environment="dev", request_id="after-h")
    plan = resolve_effective_plan(snap_h, req, mode="submit")
    denied = restarted_store.reserve_intent(snap_h, req, plan, now=3000.0)
    assert denied.status == "denied"
    assert denied.code == "queue_quota_exceeded"


# ---------------------------------------------------------------------------
# split includes, dotted grants, wildcards, aliases, unpriced/secret
# ---------------------------------------------------------------------------


def test_split_includes_dotted_grants_wildcards_aliases_unpriced(tmp_path):
    # Split canonical config across includes loaded through the real loader.
    raw = v2_raw()
    systems = tmp_path / "systems"
    systems.mkdir()
    base = {
        "resource_pools": raw["resource_pools"],
        "targets": {
            "site": {
                key: value
                for key, value in raw["targets"]["site"].items()
                if key != "queues"
            }
        },
    }
    queues = {
        "targets": {"site": {"queues": raw["targets"]["site"]["queues"]}}
    }
    clients = {
        "clients": {
            name: {
                key: value
                for key, value in entry.items()
                if key != "token"
            }
            for name, entry in raw["clients"].items()
        }
    }
    (systems / "base.toml").write_text(tomlkit.dumps(base))
    (systems / "queues.toml").write_text(tomlkit.dumps(queues))
    (systems / "clients.toml").write_text(tomlkit.dumps(clients))
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        "[tokens]\n"
        + "\n".join(
            f'{name} = "{token}"' for name, token in SECRET_TOKENS.items()
        )
        + "\n"
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text(
        'config-version = 2\n'
        'include = ["systems/base.toml", "systems/queues.toml", '
        '"systems/clients.toml"]\n'
    )
    cfg = load_config(entry, token_file=str(tokens))
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    assert snapshot.config_version == 2
    assert cfg.include_paths == tuple(
        str(systems / name)
        for name in ("base.toml", "queues.toml", "clients.toml")
    )
    manager, scheduler, store = make_manager(tmp_path / "split-state")
    req = request("A", queue="q1", environment="bench", request_id="split-1")
    plan = resolve_effective_plan(snapshot, req, mode="submit")
    record = asyncio.run(
        manager.submit_managed(
            plan, req, snapshot, settings_factory=settings_factory
        )
    )
    assert record.schema_version == 3
    assert record.environment == "bench"
    report = usage_report(snapshot, store.scan(), "A", "site")
    assert report["environments"] == {
        "bench": {
            "limit": 1,
            "used": 1,
            "remaining": 0,
            "writable_concurrency": 1,
            "active_writers": 1,
            "queued_writers": 0,
        }
    }
    dumped = json.dumps(
        {"record": record.to_dict(), "usage": report}, sort_keys=True
    )
    for secret in SECRET_TOKENS.values():
        assert secret not in dumped

    # Dotted non-Slurm v2 grant is exact; no sibling/wildcard expansion.
    dotted = {
        "config-version": 2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "user": "me",
                "client_key": str(tmp_path / "key"),
                "host_key_check": "off",
                "container": {
                    "runtime": "docker",
                    "storage-root": "/srv/computemcp",
                    "image": "ubuntu:24.04",
                    "gpus": ["nvidia"],
                },
                "bundle": {"source": "computemcp-container"},
                "environments": {"a": {}, "b": {}},
            }
        },
        "clients": {
            "one": {
                "token": "one-token",
                "access": {"host.a": {"max-jobs": 2}},
            }
        },
    }
    dotted_cfg = parse_config(copy.deepcopy(dotted))
    dotted_snap = dotted_cfg.policy_snapshot
    one = dotted_cfg.clients["one"]
    assert one.may_access("host.a")
    assert not one.may_access("host")
    assert not one.may_access("host.b")
    assert effective_target_max_jobs(dotted_snap.clients["one"], "host.a") == 2
    dotted_report = usage_report(dotted_snap, [], "one", "host.a")
    assert dotted_report["target"]["max_jobs"] == 2
    assert dotted_report["target"]["effective_max_jobs"] == 2
    sibling_report = usage_report(dotted_snap, [], "one", "host.b")
    assert sibling_report == {
        "target": {
            "max_jobs": 0,
            "effective_max_jobs": 0,
            "used": 0,
            "remaining": 0,
            "writable_concurrency": None,
            "active_writers": 0,
            "queued_writers": 0,
        },
        "queues": {},
        "environments": {},
    }
    for mutate in (
        lambda r: r["clients"]["one"]["access"].__setitem__("*", {}),
        lambda r: r["clients"]["one"]["access"].__setitem__("host.*", {}),
    ):
        candidate = copy.deepcopy(dotted)
        mutate(candidate)
        with pytest.raises(ConfigError):
            parse_config(candidate)

    # Wildcards never become job selectors or grants.
    wildcard_req = request(
        "A", queue="q1", environment="*", request_id="wild-1"
    )
    with pytest.raises(PolicyError):
        resolve_effective_plan(snapshot, wildcard_req, mode="submit")
    wildcard_queue = request(
        "A", queue="q*", environment="dev", request_id="wild-2"
    )
    with pytest.raises(PolicyError):
        resolve_effective_plan(snapshot, wildcard_queue, mode="submit")

    # Two aliases of one physical partition share the physical partition cap
    # and never double-count or union grants.
    alias_raw = v2_raw()
    q1 = alias_raw["targets"]["site"]["queues"]["q1"]
    q1_alt = copy.deepcopy(q1)
    q1_alt["environments"]["dev"]["host_key_sha256"] = PIN_C
    q1_alt["default-environment"] = "dev"
    alias_raw["targets"]["site"]["queues"]["q1-alt"] = q1_alt
    alias_raw["clients"]["A"]["access"]["site"]["queues"]["q1-alt"] = {
        "environments": ["dev"],
        "max-jobs": 2,
    }
    alias_raw["clients"]["C"]["access"]["site"]["queues"]["q1-alt"] = {
        "environments": ["dev"],
        "max-jobs": 1,
    }
    alias_raw["resource_pools"]["pool"]["partitions"] = {
        "p1": {"max-active-jobs": 1}
    }
    _, snap_alias = snapshot_for(alias_raw)
    alias_store = JobStore(tmp_path / "alias-state")
    req_alias = request(
        "A", queue="q1", environment="dev", request_id="alias-a1"
    )
    plan_alias = resolve_effective_plan(snap_alias, req_alias, mode="submit")
    admitted = alias_store.reserve_intent(snap_alias, req_alias, plan_alias, now=10.0)
    assert admitted.status == "reserved"
    # Same client on the duplicate physical alias shares the partition cap.
    other_alias_req = request(
        "A", queue="q1-alt", environment="dev", request_id="alias-a2"
    )
    other_alias_plan = resolve_effective_plan(
        snap_alias, other_alias_req, mode="submit"
    )
    denied_alias = alias_store.reserve_intent(
        snap_alias, other_alias_req, other_alias_plan, now=11.0
    )
    assert denied_alias.status == "denied"
    assert denied_alias.code == "partition_quota_exceeded"
    # Another principal on the alias is also bound by the same physical cap.
    other_principal_req = request(
        "C", queue="q1-alt", environment="dev", request_id="alias-c1"
    )
    other_principal_plan = resolve_effective_plan(
        snap_alias, other_principal_req, mode="submit"
    )
    denied_principal = alias_store.reserve_intent(
        snap_alias, other_principal_req, other_principal_plan, now=12.0
    )
    assert denied_principal.status == "denied"
    assert denied_principal.code == "partition_quota_exceeded"
    alias_report = usage_report(snap_alias, alias_store.scan(), "A", "site")
    assert alias_report["target"]["used"] == 1
    assert alias_report["queues"]["q1"]["used"] == 1
    assert alias_report["queues"]["q1-alt"]["used"] == 0
    # Drain the physical slot; the alias then succeeds.
    alias_store.record_terminal(
        admitted.record.job_id, "scheduler_completed", now=13.0
    )
    admitted_alias = alias_store.reserve_intent(
        snap_alias, other_alias_req, other_alias_plan, now=14.0
    )
    assert admitted_alias.status == "reserved"

    # Legacy schema-1 records are rejected on load instead of being counted.
    raw_unpriced = v2_raw()
    _, snap_unpriced = snapshot_for(raw_unpriced)
    unpriced_store = JobStore(tmp_path / "unpriced-state")
    legacy_id = jobs.new_job_id()
    legacy_payload = {
        "version": 1,
        "job_id": legacy_id,
        "request_id": "legacy-v1-active",
        "owner_client_id": "A",
        "target": "site",
        "kind": "private",
        "state": jobs.PENDING,
        "slurm_job_id": "8888",
        "cluster": "site",
        "scheduler_state": "PENDING",
        "correlation_token": "cmcp-legacy-v1",
        "remote_state": "target",
        "created_at": 1.0,
        "updated_at": 2.0,
        "submitted_at": 2.0,
    }
    legacy_dir = unpriced_store.jobs_dir / legacy_id
    legacy_dir.mkdir(parents=True)
    (legacy_dir / "job.json").write_text(
        json.dumps(legacy_payload), encoding="utf-8"
    )
    unpriced_req = request(
        "A", queue="q1", environment="dev", request_id="unpriced-new"
    )
    unpriced_plan = resolve_effective_plan(
        snap_unpriced, unpriced_req, mode="submit"
    )
    blocked = unpriced_store.reserve_intent(
        snap_unpriced, unpriced_req, unpriced_plan, now=20.0
    )
    assert blocked.status == "denied"
    assert blocked.code == "state_corrupt"


def test_multiline_compute_provision_env_allowed_and_non_allowlisted_newline_rejected(
    tmp_path,
):
    """Config v2 multi-line compute hooks survive admission/dispatch."""
    _cfg, snapshot = snapshot_for(v2_raw())
    manager, scheduler, store = make_manager(tmp_path / "multiline")

    def multiline_factory(record: JobRecord, plan) -> dict[str, str]:
        values = settings_factory(record, plan)
        values["COMPUTEMCP_PROVISION_ENV"] = "module load apptainer"
        values["COMPUTEMCP_COMPUTE_PROVISION_ENV"] = (
            "module load apptainer\nmodule load openmpi/4.1"
        )
        return values

    req = request("A", queue="q1", environment="dev", request_id="multi-ok")
    plan = resolve_effective_plan(snapshot, req, mode="submit")
    record = asyncio.run(
        manager.submit_managed(
            plan, req, snapshot, settings_factory=multiline_factory
        )
    )
    assert scheduler.submit_calls == 1
    assert record.settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == (
        "module load apptainer\nmodule load openmpi/4.1"
    )
    settings_file = store.job_dir(record.job_id) / "settings.env"
    assert (
        b"COMPUTEMCP_COMPUTE_PROVISION_ENV=module load apptainer\n"
        b"module load openmpi/4.1\n"
    ) in settings_file.read_bytes()

    def bad_factory(record: JobRecord, plan) -> dict[str, str]:
        values = multiline_factory(record, plan)
        values["COMPUTEMCP_IMAGE"] = "docker://ubuntu:24.04\nmodule load injected"
        return values

    bad_req = request("A", queue="q1", environment="dev", request_id="multi-bad")
    bad_plan = resolve_effective_plan(snapshot, bad_req, mode="submit")
    admission = store.reserve_intent(
        snapshot, bad_req, bad_plan, settings_factory=bad_factory
    )
    assert admission.status == "denied"
    assert admission.code == "managed_settings_invalid"
    assert scheduler.submit_calls == 1

    accepted = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="record-ok",
        owner_client_id="A",
        target="site",
        kind="private",
        settings={
            "COMPUTEMCP_COMPUTE_PROVISION_ENV": "one\ntwo",
        },
    )
    assert accepted.settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == "one\ntwo"
    with pytest.raises(jobs.JobError, match="newline"):
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="record-bad",
            owner_client_id="A",
            target="site",
            kind="private",
            settings={"COMPUTEMCP_IMAGE": "one\ntwo"},
        )


# ---------------------------------------------------------------------------
# Pending pin binding, readiness phases and store snapshot
# ---------------------------------------------------------------------------


def test_identity_binding_digest_revision_and_one_time_flag(tmp_path):
    identity = {
        "target": "site",
        "queue": "q1",
        "environment": "dev",
        "partition": "p1",
        "deployment_id": "site/queues/q1/environments/dev",
        "container_user": "developer",
        "root_mode": "fakeroot",
        "architecture": "x86_64",
        "image": "base.sif",
        "recipe_build_revision": "sha256:recipe",
        "host_key_sha256": None,
    }
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="pending-pin",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=3,
        pool_id="pool",
        partition="p1",
        queue="q1",
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity=identity,
        recipe_build_revision="sha256:recipe",
        plan_digest="sha256:plan",
        policy_revision="sha256:policy",
        correlation_token="cmcp-pending-secret",
        slurm_job_id="42",
        state=jobs.PENDING,
        created_at=100.0,
        updated_at=100.0,
    )
    assert record.revision == 0
    assert record.deployment_binding_digest is None
    assert record.host_key_adopted_fingerprint is None
    before = jobs.job_readiness(record)
    assert before.scheduler_running is False
    assert before.endpoint_published is False
    assert before.authenticated_ready is False

    store = JobStore(tmp_path / "state")
    store.save_record(record)
    manager = JobManager(
        store, RecordingScheduler(), QuotaManager({}, default_limit=10)
    )

    # Stale/conflicting expected identity fails closed before any change.
    with pytest.raises(jobs.ManagedBindingError) as excinfo:
        jobs.bind_pending_host_key(
            record,
            fingerprint=PIN_A,
            expected_identity={**identity, "environment": "bench"},
        )
    assert excinfo.value.code == "stale_generation"
    with pytest.raises(jobs.ManagedBindingError) as excinfo:
        jobs.bind_pending_host_key(
            record,
            fingerprint="not-a-fingerprint",
            expected_identity=identity,
        )
    assert excinfo.value.code == "invalid_fingerprint"

    # A conflicting route cluster fails closed; matching or absent clusters
    # still bind.
    mismatched_cluster = copy.deepcopy(record)
    mismatched_cluster.cluster = "cluster-other"
    with pytest.raises(jobs.ManagedBindingError) as excinfo:
        jobs.bind_pending_host_key(
            mismatched_cluster,
            fingerprint=PIN_A,
            expected_identity=identity,
            expected_cluster="cluster-1",
        )
    assert excinfo.value.code == "cluster_mismatch"
    matching_cluster = copy.deepcopy(record)
    matching_cluster.cluster = "cluster-1"
    matched = jobs.bind_pending_host_key(
        matching_cluster,
        fingerprint=PIN_A,
        expected_identity=identity,
        expected_cluster="cluster-1",
    )
    assert matched.deployment_identity["host_key_sha256"] == PIN_A
    assert matched.cluster == "cluster-1"
    absent = jobs.bind_pending_host_key(
        record,
        fingerprint=PIN_A,
        expected_identity=identity,
        expected_cluster="cluster-1",
    )
    assert absent.deployment_identity["host_key_sha256"] == PIN_A
    assert absent.cluster is None

    bound = asyncio.run(
        manager.bind_pending_host_key(
            record.job_id,
            fingerprint=PIN_A,
            expected_identity=identity,
            now=123.0,
        )
    )
    assert bound.deployment_identity["host_key_sha256"] == PIN_A
    assert bound.deployment_binding_digest == jobs.deployment_identity_binding_digest(
        bound.deployment_identity
    )
    assert bound.deployment_binding_digest.startswith("sha256:")
    assert bound.host_key_adopted_fingerprint == PIN_A
    assert bound.host_key_adopted_at == 123.0
    assert bound.auth_verified is False
    assert bound.auth_verified_at is None
    assert bound.revision == 1
    assert bound.plan_digest == "sha256:plan"
    assert bound.recipe_build_revision == "sha256:recipe"
    assert bound.correlation_token == "cmcp-pending-secret"
    disk = JobStore(tmp_path / "state").load_record(record.job_id)
    assert disk.deployment_identity["host_key_sha256"] == PIN_A
    assert disk.host_key_adopted_fingerprint == PIN_A
    assert disk.revision == 1
    assert disk.to_dict() == bound.to_dict()

    # Same fingerprint retry is idempotent; a different fingerprint is a
    # one-time binding conflict.
    retried = asyncio.run(
        manager.bind_pending_host_key(
            record.job_id,
            fingerprint=PIN_A,
            expected_identity=identity,
            now=124.0,
        )
    )
    assert retried.deployment_identity["host_key_sha256"] == PIN_A
    assert retried.host_key_adopted_fingerprint == PIN_A
    with pytest.raises(jobs.ManagedBindingError) as excinfo:
        asyncio.run(
            manager.bind_pending_host_key(
                record.job_id,
                fingerprint=PIN_B,
                expected_identity=identity,
                now=125.0,
            )
        )
    assert excinfo.value.code == "binding_conflict"
    with pytest.raises(jobs.ManagedBindingError) as excinfo:
        jobs.bind_pending_host_key(
            disk,
            fingerprint=PIN_A,
            expected_identity={**identity, "container_user": "other"},
        )
    assert excinfo.value.code == "stale_generation"

    update = jobs.pending_host_key_binding_update(
        record,
        fingerprint=PIN_A,
        expected_identity=identity,
        now=126.0,
    )
    assert update["deployment_identity"]["host_key_sha256"] == PIN_A
    assert update["deployment_binding_digest"].startswith("sha256:")
    assert "correlation_token" not in update
    assert "comment" not in update

    # Terminal/stopping records and records without a scheduler id cannot bind.
    for changed, code in (
        ({"state": jobs.STOPPING}, "not_pending"),
        ({"state": jobs.TERMINAL}, "not_pending"),
        ({"slurm_job_id": None}, "scheduler_id_required"),
    ):
        copy_record = copy.deepcopy(record)
        for key, value in changed.items():
            setattr(copy_record, key, value)
        with pytest.raises(jobs.ManagedBindingError) as excinfo:
            jobs.bind_pending_host_key(
                copy_record, fingerprint=PIN_A, expected_identity=identity
            )
        assert excinfo.value.code == code

    # Readiness distinguishes scheduler running, endpoint published and auth.
    endpoint = copy.deepcopy(record)
    endpoint.state = jobs.READY
    endpoint.scheduler_state = "RUNNING"
    endpoint.ready_at = 200.0
    endpoint.relay_endpoint = "127.0.0.1:31000"
    endpoint.container_endpoint = "10.0.0.1:2222"
    readiness = jobs.job_readiness(endpoint)
    assert readiness.scheduler_running is True
    assert readiness.endpoint_published is True
    assert readiness.authenticated_ready is False
    endpoint.auth_verified = True
    endpoint.auth_verified_at = 201.0
    assert jobs.job_readiness(endpoint).authenticated_ready is True
    endpoint.state = jobs.STOPPING
    assert jobs.job_readiness(endpoint).endpoint_published is False
    assert jobs.job_readiness(endpoint).authenticated_ready is False
    endpoint.state = jobs.TERMINAL
    assert jobs.job_readiness(endpoint).scheduler_running is False


def test_store_snapshot_missing_malformed_unreadable_and_concurrent_terminal_transition(
    tmp_path, monkeypatch
):
    raw = v2_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")

    # Baseline complete snapshot (terminal record so admission has free room).
    valid = _seed_record(
        store, owner="A", state=jobs.TERMINAL, queue="q1", environment="dev"
    )
    snap = store.snapshot()
    assert isinstance(snap, jobs.JobStoreSnapshot)
    assert snap.complete is True
    assert snap.errors == ()
    assert [item.job_id for item in snap.records] == [valid.job_id]
    assert snap.require_complete() == (valid,)
    assert store.last_scan_errors == []
    report = usage_report(snapshot, snap, "A", "site")
    assert "unavailable" not in report

    # Admission accepts when the snapshot is complete.
    req = request("A", request_id="snap-ok")
    plan = plan_for(snapshot, "A", request_id="snap-ok")
    first = store.reserve_intent(snapshot, req, plan, now=1000.0)
    assert first.status == "reserved"
    store.record_terminal(first.record.job_id, "operator_cleanup", now=1001.0)

    # Missing job.json -> sanitized missing_state error; no zero usage report.
    missing_id = jobs.new_job_id()
    (store.jobs_dir / missing_id).mkdir()
    missing = store.snapshot()
    assert missing.complete is False
    assert jobs.StoreScanError(missing_id, "missing_state") in missing.errors
    assert {item.job_id for item in missing.records} == {
        valid.job_id,
        first.record.job_id,
    }
    with pytest.raises(jobs.JobStateUnavailable) as excinfo:
        missing.require_complete()
    assert excinfo.value.code == "state_corrupt"
    assert "/" not in str(excinfo.value)
    assert usage_report(snapshot, missing, "A", "site") == {
        "unavailable": True,
        "code": "state_corrupt",
    }
    req_blocked = request("A", request_id="snap-blocked")
    plan_blocked = plan_for(snapshot, "A", request_id="snap-blocked")
    denied = store.reserve_intent(
        snapshot, req_blocked, plan_blocked, now=1002.0
    )
    assert denied.status == "denied"
    assert denied.code == "state_corrupt"
    (store.jobs_dir / missing_id).rmdir()

    # Malformed JSON and invalid record schema are distinct sanitized codes.
    malformed_id = jobs.new_job_id()
    malformed_dir = store.jobs_dir / malformed_id
    malformed_dir.mkdir()
    (malformed_dir / "job.json").write_text("{not json", encoding="utf-8")
    invalid_id = jobs.new_job_id()
    invalid_dir = store.jobs_dir / invalid_id
    invalid_dir.mkdir()
    (invalid_dir / "job.json").write_text(
        json.dumps({"job_id": "bad", "secret": "/private/path"}),
        encoding="utf-8",
    )

    # Unreadable file is classified with a sanitized code, never raw error text.
    unreadable_id = jobs.new_job_id()
    unreadable_dir = store.jobs_dir / unreadable_id
    unreadable_dir.mkdir()
    (unreadable_dir / "job.json").write_text(
        json.dumps(valid.to_dict()), encoding="utf-8"
    )
    real_reader = jobs._read_job_payload

    def selective_reader(path):
        if Path(path).parent.name == unreadable_id:
            raise PermissionError("sensitive /private/path details")
        return real_reader(path)

    monkeypatch.setattr(jobs, "_read_job_payload", selective_reader)
    noisy = store.snapshot()
    assert noisy.complete is False
    codes = {(item.job_id, item.code) for item in noisy.errors}
    assert (malformed_id, "invalid_json") in codes
    assert (invalid_id, "invalid_record") in codes
    assert (unreadable_id, "unreadable") in codes
    dumped = repr(noisy.errors)
    assert "sensitive" not in dumped and "/private/path" not in dumped
    assert usage_report(snapshot, noisy, "A", "site") == {
        "unavailable": True,
        "code": "state_corrupt",
    }
    for leftover in (malformed_dir, invalid_dir, unreadable_dir):
        for child in leftover.iterdir():
            child.unlink()
        leftover.rmdir()

    # Concurrent terminal transition: deterministic barrier around the read;
    # the snapshot is either the coherent old or new record, never partial.
    for terminal_before_read in (False, True):
        race_store = JobStore(tmp_path / f"race-{terminal_before_read}")
        transitioned = _seed_record(
            race_store,
            owner="A",
            state=jobs.PENDING,
            queue="q1",
            environment="dev",
        )
        entered = threading.Event()
        release = threading.Event()

        def blocking_reader(path, *, _before=terminal_before_read):
            if _before:
                entered.set()
                release.wait(10)
                return real_reader(path)
            payload = real_reader(path)
            entered.set()
            release.wait(10)
            return payload

        monkeypatch.setattr(jobs, "_read_job_payload", blocking_reader)
        results = []
        errors = []

        def snapshot_thread():
            try:
                results.append(race_store.snapshot())
            except Exception as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        thread = threading.Thread(target=snapshot_thread)
        thread.start()
        assert entered.wait(10)
        race_store.record_terminal(
            transitioned.job_id, "operator_cleanup", now=3000.0
        )
        release.set()
        thread.join(timeout=10)
        assert not thread.is_alive()
        assert errors == []
        captured = results[0]
        assert captured.complete is True
        assert len(captured.records) == 1
        if terminal_before_read:
            assert captured.records[0].state == jobs.TERMINAL
            assert captured.records[0].charged is False
            expected_used = 0
        else:
            captured_record = captured.records[0]
            assert captured_record.job_id == transitioned.job_id
            assert captured_record.state in (jobs.PENDING, jobs.TERMINAL)
            expected_used = 1 if captured_record.state == jobs.PENDING else 0
        concurrent_report = usage_report(snapshot, captured, "A", "site")
        assert "unavailable" not in concurrent_report
        assert concurrent_report["target"]["used"] == expected_used
        monkeypatch.setattr(jobs, "_read_job_payload", real_reader)

    # Once the store is reconciled/clean, admission is open again.
    final_req = request("A", request_id="snap-open")
    final_plan = plan_for(snapshot, "A", request_id="snap-open")
    admitted = store.reserve_intent(
        snapshot, final_req, final_plan, now=4000.0
    )
    assert admitted.status == "reserved"

def test_pool_admission_fails_closed_on_canonical_nonmember_unpriced_record(
    tmp_path
):
    raw = v2_raw()
    raw["resource_pools"]["other-pool"] = copy.deepcopy(
        raw["resource_pools"]["pool"]
    )
    other_target = copy.deepcopy(raw["targets"]["site"])
    other_target["slurm"]["resource-pool"] = "other-pool"
    raw["targets"]["other"] = other_target
    _, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "stale-pool-member")
    # The record's target is canonical config-v2 but is no longer a member of
    # the recorded pool; pre-v3/None-environment history must block admission
    # exactly like preview marks the pool unavailable.
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="stale-pool-member",
        owner_client_id="A",
        target="other",
        kind="private",
        schema_version=3,
        state=jobs.PENDING,
        charged=True,
        pool_id="pool",
        partition="p1",
        queue="q1",
        environment=None,
        resources=ResourceVector(
            nodes=1, gpus=1, cpus=12, memory_mib=75000
        ),
        walltime_minutes=120,
    )
    store.save_record(record)
    new_req = request(
        "A", queue="q1", environment="dev", request_id="after-stale-pool"
    )
    new_plan = resolve_effective_plan(snapshot, new_req, mode="submit")
    denied = store.reserve_intent(snapshot, new_req, new_plan, now=10.0)
    assert denied.status == "denied"
    assert denied.code == "pool_state_unpriced"
    # Draining the inconsistent history restores admission.
    store.record_terminal(record.job_id, "operator_cleanup", now=11.0)
    admitted = store.reserve_intent(snapshot, new_req, new_plan, now=12.0)
    assert admitted.status == "reserved"

def test_pool_admission_counts_zero_node_active_record_as_active_job(tmp_path):
    for label, resources in (
        ("zero", ResourceVector(nodes=0, gpus=0, cpus=0, memory_mib=0)),
        ("nonzero", ResourceVector(nodes=1, gpus=1, cpus=12, memory_mib=75000)),
    ):
        raw = v2_raw()
        raw["resource_pools"]["pool"]["max-active-jobs"] = 1
        _, snapshot = snapshot_for(raw)
        store = JobStore(tmp_path / f"pool-active-{label}")
        # Another principal's pending record occupies the single pool slot.
        # The zero-node vector is schema-valid and still consumes active_jobs.
        record = JobRecord(
            job_id=jobs.new_job_id(),
            request_id=f"active-{label}",
            owner_client_id="B",
            target="site",
            kind="private",
            schema_version=3,
            state=jobs.PENDING,
            charged=True,
            pool_id="pool",
            partition="p1",
            queue="q1",
            environment="dev",
            resources=resources,
            walltime_minutes=120,
        )
        store.save_record(record)
        new_req = request(
            "A", queue="q1", environment="dev", request_id=f"after-{label}"
        )
        new_plan = resolve_effective_plan(snapshot, new_req, mode="submit")
        denied = store.reserve_intent(snapshot, new_req, new_plan, now=10.0)
        assert denied.status == "denied"
        assert denied.code == "pool_quota_exceeded"
        # Draining the record restores pool admission for both vectors.
        store.record_terminal(record.job_id, "operator_cleanup", now=11.0)
        admitted = store.reserve_intent(snapshot, new_req, new_plan, now=12.0)
        assert admitted.status == "reserved"


# ---------------------------------------------------------------------------
# Regression coverage: rate clock, fair share, scoped corruption, submit
# ---------------------------------------------------------------------------


def test_rate_limiter_clamps_future_events_after_clock_stepback(tmp_path):
    limits = {"site": {"submissions": 1, "inspections": 1, "tests": 1}}
    limiter = jobs.RateLimiter(tmp_path / "state", limits=limits)
    assert limiter.consume("site", "A", "submissions", 1, now=2000.0).allowed
    # The wall clock steps one hour backwards: the event at t=2000 becomes
    # future-dated and must be clamped to the current clock instead of
    # pinning the bucket until 2060.
    denied = limiter.consume("site", "A", "submissions", 1, now=1000.0)
    assert denied.allowed is False
    assert denied.retry_after == 60
    assert limiter.consume("site", "A", "submissions", 1, now=1061.0).allowed


def test_rate_limiter_clamps_future_waiting_after_clock_stepback(tmp_path):
    snapshot = _fair_snapshot(4)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=2000.0
        ).allowed
    denied = limiter.consume("pool", "B", "inspections", 1, now=2000.0)
    assert denied.allowed is False
    # The clock steps back and an unrelated caller refreshes state.  The
    # future-dated waiter must be clamped to the corrected clock and TTL
    # instead of surviving until t=2180 and capping callers past its TTL.
    denied_c = limiter.consume("pool", "C", "inspections", 1, now=1000.0)
    assert denied_c.allowed is False
    state = json.loads(limiter.state_path("pool").read_text(encoding="utf-8"))
    waiting_b = [
        entry for entry in state.get("waiting", []) if entry["principal"] == "B"
    ]
    assert len(waiting_b) == 1
    assert waiting_b[0]["since"] <= 1000.0
    assert waiting_b[0]["until"] <= 1000.0 + limiter.waiting_seconds
    # Once the corrected waiting TTL passes, B is gone and A alone regains
    # the full configured allowance.
    after_ttl = 1000.0 + limiter.waiting_seconds + 1.0
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=after_ttl
        ).allowed


def test_rate_limiter_gives_each_principal_a_share_below_pool_budget(tmp_path):
    raw = v2_raw()
    raw["resource_pools"]["pool"]["max-inspections-per-minute"] = 4
    _, snapshot = snapshot_for(raw)

    # A lone principal uses the configured allowance; the shared budget must
    # not silently halve it while no other principal is active.
    alone = jobs.RateLimiter(tmp_path / "alone", snapshot)
    for _ in range(4):
        assert alone.consume("pool", "A", "inspections", 1, now=100.0).allowed
    denied_alone = alone.consume("pool", "A", "inspections", 1, now=100.0)
    assert denied_alone.allowed is False
    assert denied_alone.retry_after == 60

    # With two active principals the configured budget is split fairly and the
    # aggregate still caps the total.
    shared = jobs.RateLimiter(tmp_path / "shared", snapshot)
    assert shared.consume("pool", "A", "inspections", 1, now=100.0).allowed
    assert shared.consume("pool", "A", "inspections", 1, now=100.0).allowed
    assert shared.consume("pool", "B", "inspections", 1, now=100.0).allowed
    assert shared.consume("pool", "B", "inspections", 1, now=100.0).allowed
    denied_a = shared.consume("pool", "A", "inspections", 1, now=100.0)
    assert denied_a.allowed is False
    assert denied_a.retry_after == 60
    denied_b = shared.consume("pool", "B", "inspections", 1, now=100.0)
    assert denied_b.allowed is False
    denied_c = shared.consume("pool", "C", "inspections", 1, now=100.0)
    assert denied_c.allowed is False
    assert denied_c.retry_after == 60

    # One principal cannot take the whole budget from another: after A uses
    # three operations, B still receives the remaining configured unit.
    limited = jobs.RateLimiter(tmp_path / "limited", snapshot)
    for _ in range(3):
        assert limited.consume("pool", "A", "inspections", 1, now=100.0).allowed
    assert limited.consume("pool", "B", "inspections", 1, now=100.0).allowed
    assert limited.consume("pool", "A", "inspections", 1, now=100.0).allowed is False
    assert limited.consume("pool", "B", "inspections", 1, now=100.0).allowed is False


def _fair_snapshot(limit: int = 4):
    raw = v2_raw()
    raw["resource_pools"]["pool"]["max-inspections-per-minute"] = limit
    _, snapshot = snapshot_for(raw)
    return snapshot


def test_rate_limiter_reserves_oldest_waiter_fair_share_for_three_principals(
    tmp_path,
):
    snapshot = _fair_snapshot(4)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    for _ in range(4):
        assert limiter.consume(
            "pool", "X", "inspections", 1, now=100.0
        ).allowed
    # A and B are denied at the same time and share the oldest waiting tier.
    assert not limiter.consume(
        "pool", "A", "inspections", 1, now=100.0
    ).allowed
    assert not limiter.consume(
        "pool", "B", "inspections", 1, now=100.0
    ).allowed
    # At the boundary the active principals are the two waiters plus fresh C.
    # C must reserve each older waiter's fair share (2 + 2 of 4) and cannot
    # consume capacity reserved for the oldest waiting tier.
    denied_c = limiter.consume("pool", "C", "inspections", 1, now=160.0)
    assert denied_c.allowed is False
    assert denied_c.retry_after == 60
    # Both oldest-tier waiters are served their fair share in the new window.
    a_allowed = sum(
        1
        for _ in range(4)
        if limiter.consume("pool", "A", "inspections", 1, now=160.0).allowed
    )
    b_allowed = sum(
        1
        for _ in range(4)
        if limiter.consume("pool", "B", "inspections", 1, now=160.0).allowed
    )
    assert a_allowed == 2
    assert b_allowed == 2


def test_rate_limiter_waiting_principal_survives_boundary_and_is_served(
    tmp_path,
):
    snapshot = _fair_snapshot(4)
    root = tmp_path / "state"
    limiter = jobs.RateLimiter(root, snapshot)
    # A alone uses the full configured allowance.
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=100.0
        ).allowed
    denied_b = limiter.consume("pool", "B", "inspections", 1, now=100.0)
    assert denied_b.allowed is False
    assert denied_b.retry_after == 60

    # Waiting state is durable across a process restart.
    restarted = jobs.RateLimiter(root, snapshot)
    boundary_results = [
        restarted.consume("pool", "A", "inspections", 1, now=160.0).allowed
        for _ in range(4)
    ]
    assert sum(boundary_results) == 2
    # B is prioritized and served in the new window instead of being starved.
    assert restarted.consume(
        "pool", "B", "inspections", 1, now=160.0
    ).allowed
    # Aggregate cap still holds after B is served.
    assert restarted.consume(
        "pool", "B", "inspections", 1, now=160.0
    ).allowed
    denied_c = restarted.consume("pool", "C", "inspections", 1, now=160.0)
    assert denied_c.allowed is False
    assert denied_c.retry_after == 60


def test_rate_limiter_repeated_boundary_fairness_and_waiting_expiry(tmp_path):
    snapshot = _fair_snapshot(4)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=100.0
        ).allowed
    assert not limiter.consume(
        "pool", "B", "inspections", 1, now=100.0
    ).allowed
    # Boundary 1 and boundary 2 both keep A below the full budget while B is
    # still waiting (B was denied at t=100 and waiting persists across them).
    for boundary in (160.0, 220.0):
        allowed = sum(
            limiter.consume(
                "pool", "A", "inspections", 1, now=boundary
            ).allowed
            for _ in range(4)
        )
        assert allowed == 2, boundary
    # Once B's waiting entry expires (denied t=100 + waiting_seconds=180),
    # a lone A can again use the full configured allowance.
    expiry_time = 100.0 + limiter.waiting_seconds + 1.0
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=expiry_time
        ).allowed
    assert not limiter.consume(
        "pool", "A", "inspections", 1, now=expiry_time
    ).allowed


def test_rate_limiter_no_waiting_lone_principal_keeps_full_limit(tmp_path):
    snapshot = _fair_snapshot(4)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=100.0
        ).allowed
    denied = limiter.consume("pool", "A", "inspections", 1, now=100.0)
    assert denied.allowed is False
    assert denied.retry_after == 60
    # Restart and crossing the boundary: A is the only principal and is not
    # constrained by a phantom waiting principal.
    restarted = jobs.RateLimiter(tmp_path / "state", snapshot)
    for _ in range(4):
        assert restarted.consume(
            "pool", "A", "inspections", 1, now=161.0
        ).allowed


def test_rate_limiter_limit_one_waiting_queue_order_without_starvation(
    tmp_path,
):
    snapshot = _fair_snapshot(1)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    assert limiter.consume(
        "pool", "A", "inspections", 1, now=100.0
    ).allowed
    assert not limiter.consume(
        "pool", "B", "inspections", 1, now=100.0
    ).allowed
    # At the boundary A cannot jump the waiting queue even if A is denied and
    # immediately retries; the older denied principal B is served first.
    assert not limiter.consume(
        "pool", "A", "inspections", 1, now=160.0
    ).allowed
    assert not limiter.consume(
        "pool", "A", "inspections", 1, now=160.0
    ).allowed
    assert limiter.consume(
        "pool", "B", "inspections", 1, now=160.0
    ).allowed
    assert not limiter.consume(
        "pool", "A", "inspections", 1, now=160.0
    ).allowed
    # A is still durably waiting and is served on the next boundary.
    assert limiter.consume(
        "pool", "A", "inspections", 1, now=221.0
    ).allowed


def test_rate_limiter_waiting_state_bounded_and_multi_principal_share(
    tmp_path,
):
    snapshot = _fair_snapshot(4)
    root = tmp_path / "state"
    limiter = jobs.RateLimiter(root, snapshot)
    # Fill the window with one event per principal from a bounded set.
    assert limiter.consume("pool", "A", "inspections", 1, now=100.0).allowed
    assert limiter.consume("pool", "B", "inspections", 1, now=100.0).allowed
    assert limiter.consume("pool", "C", "inspections", 1, now=100.0).allowed
    # A fourth principal fills the aggregate cap.
    assert limiter.consume("pool", "D", "inspections", 1, now=100.0).allowed
    denied = limiter.consume("pool", "E", "inspections", 1, now=100.0)
    assert denied.allowed is False
    state = json.loads(limiter.state_path("pool").read_text(encoding="utf-8"))
    waiting = state.get("waiting", [])
    assert any(
        entry["principal"] == "E" and entry["bucket"] == "inspections"
        for entry in waiting
    )
    # Many distinct denied principals stay bounded by the per-bucket cap.
    for index in range(jobs.RATE_WAITING_MAX_PER_BUCKET + 20):
        principal = f"P{index:04d}"
        assert not limiter.consume(
            "pool", principal, "inspections", 1, now=100.0
        ).allowed
    state = json.loads(limiter.state_path("pool").read_text(encoding="utf-8"))
    waiting = [
        entry
        for entry in state.get("waiting", [])
        if entry["bucket"] == "inspections"
    ]
    assert len(waiting) <= jobs.RATE_WAITING_MAX_PER_BUCKET
    # Dynamic share: with A, B, C, D active a new window splits the budget and
    # the aggregate cap remains exactly 4.
    restarted = jobs.RateLimiter(root, snapshot)
    first = sum(
        1
        for principal in ("A", "B", "C", "D")
        if restarted.consume(
            "pool", principal, "inspections", 1, now=500.0
        ).allowed
    )
    assert first == 4
    assert not restarted.consume(
        "pool", "A", "inspections", 1, now=500.0
    ).allowed


def test_rate_limiter_waiting_boundary_concurrency(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    snapshot = _fair_snapshot(4)
    root = tmp_path / "state"
    limiter = jobs.RateLimiter(root, snapshot)
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=100.0
        ).allowed
    # Both principals wait at the same boundary so neither can drain the next
    # window before the other is represented in the active or waiting set.
    assert not limiter.consume(
        "pool", "A", "inspections", 1, now=100.0
    ).allowed
    assert not limiter.consume(
        "pool", "B", "inspections", 1, now=100.0
    ).allowed
    barrier = threading.Barrier(8)
    principals = ["A"] * 4 + ["B"] * 4

    def worker(principal: str) -> bool:
        local = jobs.RateLimiter(root, snapshot)
        barrier.wait(timeout=10)
        return local.consume(
            "pool", principal, "inspections", 1, now=160.0
        ).allowed

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(worker, principals))
    assert sum(results) == 4
    assert sum(
        result for principal, result in zip(principals, results)
        if principal == "A"
    ) <= 2
    assert sum(
        result for principal, result in zip(principals, results)
        if principal == "B"
    ) <= 2


def test_rate_limiter_unservable_cost_never_enqueues_or_blocks_servable_cost(
    tmp_path,
):
    snapshot = _fair_snapshot(1)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    # Cost 2 can never run with a limit of 1.  It must not enter the waiting
    # set, refresh a TTL, or reserve the only unit from a servable cost-1
    # principal across retries/window boundaries.
    for when in (100.0, 160.0, 220.0):
        denied = limiter.consume(
            "pool", "B", "inspections", 2, now=when
        )
        assert denied.allowed is False
        assert denied.retry_after == limiter.window_seconds
        state = json.loads(
            limiter.state_path("pool").read_text(encoding="utf-8")
        )
        assert [
            entry
            for entry in state.get("waiting", [])
            if entry["bucket"] == "inspections"
        ] == []
        allowed = limiter.consume(
            "pool", "A", "inspections", 1, now=when
        )
        assert allowed.allowed is True


def test_rate_limiter_unservable_retry_preserves_legitimate_waiter(
    tmp_path,
):
    snapshot = _fair_snapshot(4)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=100.0
        ).allowed
    assert not limiter.consume(
        "pool", "B", "inspections", 1, now=100.0
    ).allowed
    before = json.loads(
        limiter.state_path("pool").read_text(encoding="utf-8")
    )["waiting"]
    # C's cost exceeds the effective pool limit: it is denied without being
    # enqueued or evicting/refreshing B's legitimate waiting entry.
    assert not limiter.consume(
        "pool", "C", "inspections", 5, now=100.0
    ).allowed
    after = json.loads(
        limiter.state_path("pool").read_text(encoding="utf-8")
    )["waiting"]
    assert after == before
    assert len(after) == 1
    assert after[0]["principal"] == "B"
    assert after[0]["cost"] == 1


def test_rate_limiter_dynamic_limit_prunes_unservable_waiter(tmp_path):
    snapshot = _fair_snapshot(4)
    root = tmp_path / "state"
    limiter = jobs.RateLimiter(root, snapshot)
    for _ in range(4):
        assert limiter.consume(
            "pool", "A", "inspections", 1, now=100.0
        ).allowed
    denied = limiter.consume("pool", "B", "inspections", 2, now=100.0)
    assert denied.allowed is False
    waiting = json.loads(
        limiter.state_path("pool").read_text(encoding="utf-8")
    )["waiting"]
    assert [(entry["principal"], entry["cost"]) for entry in waiting] == [
        ("B", 2)
    ]
    # A reload lowers the effective limit to 1; B's pending cost 2 is now
    # unservable and must not keep reserving the budget from A's cost 1.
    lowered = jobs.RateLimiter(root, _fair_snapshot(1))
    allowed = lowered.consume("pool", "A", "inspections", 1, now=160.0)
    assert allowed.allowed is True
    state = json.loads(
        lowered.state_path("pool").read_text(encoding="utf-8")
    )
    assert [
        entry
        for entry in state.get("waiting", [])
        if entry["bucket"] == "inspections"
    ] == []


def test_rate_limiter_cross_bucket_prune_uses_own_bucket_limit(tmp_path):
    raw = v2_raw()
    raw["resource_pools"]["pool"]["max-inspections-per-minute"] = 1
    raw["resource_pools"]["pool"]["max-submissions-per-minute"] = 10
    _, snapshot = snapshot_for(raw)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    # Fill submissions and queue B with a cost-2 submissions waiter.
    assert limiter.consume(
        "pool", "A", "submissions", 10, now=100.0
    ).allowed
    assert not limiter.consume(
        "pool", "B", "submissions", 2, now=100.0
    ).allowed
    waiting = json.loads(
        limiter.state_path("pool").read_text(encoding="utf-8")
    )["waiting"]
    assert [(e["principal"], e["bucket"], e["cost"]) for e in waiting] == [
        ("B", "submissions", 2)
    ]
    # A cost-1 inspections consume uses the inspections limit (1) for its own
    # decision only; it must not prune the cost-2 submissions waiter.
    assert limiter.consume(
        "pool", "A", "inspections", 1, now=100.0
    ).allowed
    waiting = json.loads(
        limiter.state_path("pool").read_text(encoding="utf-8")
    )["waiting"]
    assert [(e["principal"], e["bucket"], e["cost"]) for e in waiting] == [
        ("B", "submissions", 2)
    ]


def test_rate_limiter_consuming_higher_limit_bucket_prunes_lower_bucket(
    tmp_path,
):
    raw = v2_raw()
    raw["resource_pools"]["pool"]["max-inspections-per-minute"] = 4
    raw["resource_pools"]["pool"]["max-submissions-per-minute"] = 10
    _, snapshot = snapshot_for(raw)
    root = tmp_path / "state"
    limiter = jobs.RateLimiter(root, snapshot)
    # Queue a cost-2 inspections waiter while its limit is 4.
    assert limiter.consume(
        "pool", "A", "inspections", 4, now=100.0
    ).allowed
    assert not limiter.consume(
        "pool", "B", "inspections", 2, now=100.0
    ).allowed
    waiting = json.loads(
        limiter.state_path("pool").read_text(encoding="utf-8")
    )["waiting"]
    assert [(e["principal"], e["bucket"], e["cost"]) for e in waiting] == [
        ("B", "inspections", 2)
    ]
    # Reload lowers only the inspections limit to 1, making B unservable.
    raw["resource_pools"]["pool"]["max-inspections-per-minute"] = 1
    _, lowered = snapshot_for(raw)
    lowered_limiter = jobs.RateLimiter(root, lowered)
    # Consuming the higher-limit submissions bucket must still prune the
    # now-unservable inspections waiter using the inspections limit.
    assert lowered_limiter.consume(
        "pool", "A", "submissions", 1, now=160.0
    ).allowed
    state = json.loads(
        lowered_limiter.state_path("pool").read_text(encoding="utf-8")
    )
    assert [
        entry
        for entry in state.get("waiting", [])
        if entry["bucket"] == "inspections"
    ] == []


def test_rate_limiter_waiting_bounds_and_order_with_servable_costs(tmp_path):
    snapshot = _fair_snapshot(300)
    limiter = jobs.RateLimiter(tmp_path / "state", snapshot)
    assert limiter.consume(
        "pool", "A", "inspections", 300, now=100.0
    ).allowed
    total = jobs.RATE_WAITING_MAX_PER_BUCKET + 20
    for index in range(total):
        principal = f"P{index:04d}"
        denied = limiter.consume(
            "pool", principal, "inspections", 1, now=100.0
        )
        assert denied.allowed is False
    state = json.loads(
        limiter.state_path("pool").read_text(encoding="utf-8")
    )
    waiting = [
        entry
        for entry in state.get("waiting", [])
        if entry["bucket"] == "inspections"
    ]
    assert len(waiting) == jobs.RATE_WAITING_MAX_PER_BUCKET
    assert all(entry["cost"] == 1 for entry in waiting)
    # The newest servable denial is retained while the oldest excess entries
    # are evicted in bounded order.
    assert any(
        entry["principal"] == f"P{total - 1:04d}" for entry in waiting
    )


def test_corrupt_store_scope_uses_surviving_target_and_pool(tmp_path):
    _, snapshot = snapshot_for(v2_raw())
    store = JobStore(tmp_path / "state")
    corrupt_id = jobs.new_job_id()
    corrupt_dir = store.jobs_dir / corrupt_id
    corrupt_dir.mkdir()
    (corrupt_dir / "job.json").write_text(
        json.dumps(
            {
                "version": 2,
                "schema_version": 2,
                "job_id": corrupt_id,
                "request_id": "corrupt-scope",
                "owner_client_id": "B",
                "target": "other-target",
                "kind": "private",
                "pool_id": "other-pool",
            }
        ),
        encoding="utf-8",
    )
    sidecar_id = jobs.new_job_id()
    sidecar_dir = store.jobs_dir / sidecar_id
    sidecar_dir.mkdir()
    (sidecar_dir / "job.json").write_text("{not json", encoding="utf-8")
    (sidecar_dir / "submission.json").write_text(
        json.dumps({"target": "other-target", "pool_id": "other-pool"}),
        encoding="utf-8",
    )
    scan = store.snapshot()
    scopes = {
        item.job_id: (item.target, item.pool_id) for item in scan.errors
    }
    assert scopes[corrupt_id] == ("other-target", "other-pool")
    assert scopes[sidecar_id] == ("other-target", "other-pool")
    assert not scan.blocking_errors(
        target="site", pool_id="pool", pool_members={"site"}
    )
    assert scan.blocking_errors(
        target="other-target",
        pool_id="other-pool",
        pool_members={"other-target"},
    )

    request_ok = request("A", request_id="scope-ok")
    plan_ok = plan_for(snapshot, "A", request_id="scope-ok")
    admitted = store.reserve_intent(
        snapshot, request_ok, plan_ok, now=100.0
    )
    assert admitted.status == "reserved"

    # A corrupt record scoped to the requested pool still fails closed.
    same_id = jobs.new_job_id()
    same_dir = store.jobs_dir / same_id
    same_dir.mkdir()
    (same_dir / "job.json").write_text(
        json.dumps(
            {
                "version": 2,
                "schema_version": 2,
                "job_id": same_id,
                "request_id": "corrupt-same-pool",
                "owner_client_id": "A",
                "target": "site",
                "kind": "private",
                "pool_id": "pool",
            }
        ),
        encoding="utf-8",
    )
    request_denied = request("A", request_id="scope-denied")
    plan_denied = plan_for(snapshot, "A", request_id="scope-denied")
    denied = store.reserve_intent(
        snapshot, request_denied, plan_denied, now=101.0
    )
    assert denied.status == "denied"
    assert denied.code == "state_corrupt"


def test_managed_submit_reports_scheduler_cluster_mismatch(tmp_path):
    raw = v2_raw()
    raw["targets"]["site"]["cluster_id"] = "cluster-1"
    _, snapshot = snapshot_for(raw)

    class ClusterScheduler(RecordingScheduler):
        def __init__(self, cluster: str) -> None:
            super().__init__()
            self.cluster = cluster

        def submit(self, record: JobRecord) -> str:
            return f"{super().submit(record)};{self.cluster}"

    plan_input = request(
        "A", queue="q1", environment="dev", request_id="cluster-mismatch"
    )
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    manager, scheduler, store = make_manager(
        tmp_path / "mismatch", ClusterScheduler("cluster-other")
    )
    with pytest.raises(SubmissionUncertain) as excinfo:
        asyncio.run(
            manager.submit_managed(
                plan,
                plan_input,
                snapshot,
                settings_factory=settings_factory,
            )
        )
    assert getattr(excinfo.value.cause, "code", None) == "cluster_mismatch"
    record = store.load_record(excinfo.value.record.job_id)
    assert record.slurm_job_id is not None
    assert record.cluster == "cluster-other"
    assert record.charged is True
    assert record.uncertainty_code == "cluster_mismatch"
    assert scheduler.submit_calls == 1

    # Matching scheduler cluster name is accepted normally.
    ok_input = request(
        "A", queue="q1", environment="dev", request_id="cluster-match"
    )
    ok_plan = resolve_effective_plan(snapshot, ok_input, mode="submit")
    ok_manager, _, _ = make_manager(
        tmp_path / "matching", ClusterScheduler("cluster-1")
    )
    accepted = asyncio.run(
        ok_manager.submit_managed(
            ok_plan,
            ok_input,
            snapshot,
            settings_factory=settings_factory,
        )
    )
    assert accepted.cluster == "cluster-1"
    assert accepted.state == jobs.PENDING
    assert accepted.uncertainty_code is None


@pytest.mark.asyncio
async def test_submit_managed_offloads_reserve_intent_from_event_loop(
    tmp_path, monkeypatch
):
    _, snapshot = snapshot_for(v2_raw())
    manager, scheduler, store = make_manager(tmp_path / "state")
    plan_input = request(
        "A", queue="q1", environment="dev", request_id="hb-submit"
    )
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    real_reserve = store.reserve_intent
    entered = threading.Event()
    release = threading.Event()

    def blocking_reserve(*args, **kwargs):
        entered.set()
        if not release.wait(5.0):
            raise RuntimeError("reserve test block timed out")
        return real_reserve(*args, **kwargs)

    monkeypatch.setattr(store, "reserve_intent", blocking_reserve)
    ticks = 0

    async def heartbeat():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0.005)

    hb_task = asyncio.create_task(heartbeat())
    submit_task = None
    try:
        submit_task = asyncio.create_task(
            manager.submit_managed(
                plan,
                plan_input,
                snapshot,
                settings_factory=settings_factory,
            )
        )
        for _ in range(1000):
            if entered.is_set():
                break
            await asyncio.sleep(0.002)
        assert entered.is_set()
        before = ticks
        await asyncio.sleep(0.05)
        assert ticks - before >= 3
        release.set()
        record = await asyncio.wait_for(submit_task, 5.0)
    finally:
        release.set()
        hb_task.cancel()
        try:
            await hb_task
        except asyncio.CancelledError:
            pass
        if submit_task is not None and not submit_task.done():
            submit_task.cancel()
            try:
                await submit_task
            except (asyncio.CancelledError, Exception):
                pass
    assert record.state == jobs.PENDING
    assert scheduler.submit_calls == 1


def test_timestamp_helpers_reject_nonfinite_overflowing_and_negative_values():
    bad_values = (
        float("nan"),
        float("inf"),
        float("-inf"),
        10**400,
        -(10**400),
        -1.0,
        -1,
    )
    for value in bad_values:
        assert jobs.parse_scheduler_timestamp(value) is None

    for text in ("nan", "inf", "-inf", "1e400", "-1", "10" * 400):
        assert jobs.parse_scheduler_timestamp(text) is None

    assert jobs.parse_scheduler_timestamp(0) == 0.0
    assert jobs.parse_scheduler_timestamp(1700000000) == 1700000000.0
    assert jobs.parse_scheduler_timestamp("1700000000") == 1700000000.0
    assert (
        jobs.parse_scheduler_timestamp("2023-11-14T22:13:20Z")
        == 1700000000.0
    )
    assert jobs.parse_scheduler_timestamp("1969-12-31T23:59:59Z") is None

    for name in ("created_at", "submitted_at", "terminal_at"):
        for value in bad_values:
            record = JobRecord(
                job_id=jobs.new_job_id(),
                request_id="ts-invalid",
                owner_client_id="A",
                target="site",
                kind="private",
                **{name: value},
            )
            assert jobs._record_timestamp(record, name) is None

    valid = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="ts-valid",
        owner_client_id="A",
        target="site",
        kind="private",
        created_at=100.0,
        submitted_at=105.0,
        terminal_at=130.0,
    )
    assert jobs._record_timestamp(valid, "created_at") == 100.0
    assert jobs.accounting_interval_matches(valid, 105.0, 110.0, 120.0)

    for invalid in (
        float("nan"),
        float("inf"),
        float("-inf"),
        10**400,
        -(10**400),
        -1.0,
    ):
        record = JobRecord(
            job_id=jobs.new_job_id(),
            request_id="ts-guard",
            owner_client_id="A",
            target="site",
            kind="private",
            created_at=invalid,
        )
        assert jobs._record_timestamp(record, "created_at") is None
        assert not jobs.accounting_interval_matches(record, 105.0, 110.0, 120.0)
