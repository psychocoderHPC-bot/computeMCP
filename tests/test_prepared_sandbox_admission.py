# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Prepared-sandbox admission guard and reader accounting tests.

Covers contract §4.2 (mutual exclusion of prepared-sandbox readers and
writers per sandbox key, including the conservative unknown-generation
grouping), §5 writer-count exclusion and the persisted JobRecord field.
Synthetic fixtures only; no scheduler or network is touched.
"""

from __future__ import annotations

import copy
import threading
from pathlib import Path

import pytest

from compute_mcp import jobs
from compute_mcp.config import parse_config
from compute_mcp.jobs import JobRecord, JobStore
from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan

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



# ---------------------------------------------------------------------------
# Prepared-sandbox admission helpers
# ---------------------------------------------------------------------------


def _reserve(
    store: JobStore,
    snapshot,
    *,
    principal: str = "A",
    request_id: str,
    prepared: bool = False,
    queue: str = "q1",
    environment: str = "dev",
    now: float = 1000.0,
):
    req = request(
        principal,
        queue=queue,
        environment=environment,
        request_id=request_id,
    )
    plan = resolve_effective_plan(snapshot, req, mode="submit")
    if prepared:
        # The policy layer carries prepared_sandbox on EffectivePlan; inject
        # it here without touching the digests so this guard unit test runs
        # against the jobs layer alone.
        object.__setattr__(plan, "prepared_sandbox", True)
    return store.reserve_intent(snapshot, req, plan, now=now)


def _place(store: JobStore, job_id: str, node: str, slurm_job_id: str) -> None:
    record = store.load_record(job_id)
    record.node = node
    record.slurm_job_id = slurm_job_id
    record.state = jobs.PENDING
    record.scheduler_state = "RUNNING"
    store.save_record(record)


def test_reader_refused_while_two_cross_node_writers_active(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())
    store = JobStore(tmp_path / "state")
    first = _reserve(store, snapshot, request_id="writer-1", now=1000.0)
    second = _reserve(store, snapshot, request_id="writer-2", now=1001.0)
    assert first.status == "reserved"
    assert second.status == "reserved"
    # Two non-terminal writers of the same sandbox key on different nodes.
    _place(store, first.record.job_id, "gv012", "1001")
    _place(store, second.record.job_id, "gv015", "1002")
    active = [record for record in store.scan() if record.state != jobs.TERMINAL]
    assert {record.node for record in active} == {"gv012", "gv015"}

    denied = _reserve(
        store, snapshot, request_id="reader-1", prepared=True, now=1002.0
    )
    assert denied.status == "denied"
    assert denied.code == "sandbox_busy"
    # No record was created for the refused submission.
    assert len(store.scan()) == 2


def test_reader_and_writer_block_each_other(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())

    reader_store = JobStore(tmp_path / "reader-first")
    reader = _reserve(
        reader_store,
        snapshot,
        request_id="reader-1",
        prepared=True,
        now=1000.0,
    )
    assert reader.status == "reserved"
    assert reader.record.prepared_sandbox is True
    writer_denied = _reserve(
        reader_store, snapshot, request_id="writer-1", now=1001.0
    )
    assert writer_denied.status == "denied"
    assert writer_denied.code == "sandbox_busy"
    assert len(reader_store.scan()) == 1

    writer_store = JobStore(tmp_path / "writer-first")
    writer = _reserve(
        writer_store, snapshot, request_id="writer-1", now=1000.0
    )
    assert writer.status == "reserved"
    assert writer.record.prepared_sandbox is False
    reader_denied = _reserve(
        writer_store,
        snapshot,
        request_id="reader-1",
        prepared=True,
        now=1001.0,
    )
    assert reader_denied.status == "denied"
    assert reader_denied.code == "sandbox_busy"
    assert len(writer_store.scan()) == 1


def test_concurrent_reader_and_writer_admission_serializes(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())
    rounds = 8
    for round_index in range(rounds):
        state_root = tmp_path / f"concurrent-{round_index}"
        barrier = threading.Barrier(2)
        results: dict[str, object] = {}
        errors: list[BaseException] = []

        def submit(name: str, prepared: bool) -> None:
            try:
                req = request("A", request_id=f"{name}-{round_index}")
                plan = resolve_effective_plan(snapshot, req, mode="submit")
                if prepared:
                    object.__setattr__(plan, "prepared_sandbox", True)
                store = JobStore(state_root)
                barrier.wait(timeout=10)
                results[name] = store.reserve_intent(
                    snapshot, req, plan, now=1000.0 + round_index
                )
            except BaseException as exc:  # noqa: BLE001 - surfaced below
                errors.append(exc)

        threads = [
            threading.Thread(target=submit, args=("reader", True)),
            threading.Thread(target=submit, args=("writer", False)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert not errors, errors
        assert not any(thread.is_alive() for thread in threads)
        assert set(results) == {"reader", "writer"}
        reserved = [
            admission
            for admission in results.values()
            if admission.status == jobs.ADMISSION_RESERVED
        ]
        denied = [
            admission
            for admission in results.values()
            if admission.status == jobs.ADMISSION_DENIED
        ]
        assert len(reserved) == 1, results
        assert len(denied) == 1, results
        assert denied[0].code == "sandbox_busy"
        records = JobStore(state_root).scan()
        assert len(records) == 1
        assert records[0].request_id == reserved[0].record.request_id
        assert records[0].prepared_sandbox is (
            results["reader"].status == jobs.ADMISSION_RESERVED
        )


def test_terminal_record_does_not_block(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())

    writer_store = JobStore(tmp_path / "writer-terminal")
    writer = _reserve(
        writer_store, snapshot, request_id="writer-1", now=1000.0
    )
    assert writer.status == "reserved"
    writer_store.record_terminal(
        writer.record.job_id, "done", now=1001.0
    )
    admitted = _reserve(
        writer_store,
        snapshot,
        request_id="reader-1",
        prepared=True,
        now=1002.0,
    )
    assert admitted.status == "reserved"

    reader_store = JobStore(tmp_path / "reader-terminal")
    reader = _reserve(
        reader_store,
        snapshot,
        request_id="reader-1",
        prepared=True,
        now=1000.0,
    )
    assert reader.status == "reserved"
    reader_store.record_terminal(reader.record.job_id, "done", now=1001.0)
    admitted_writer = _reserve(
        reader_store, snapshot, request_id="writer-1", now=1002.0
    )
    assert admitted_writer.status == "reserved"


def test_reader_admitted_while_another_reader_active(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())
    store = JobStore(tmp_path / "state")
    first = _reserve(
        store, snapshot, request_id="reader-1", prepared=True, now=1000.0
    )
    second = _reserve(
        store, snapshot, request_id="reader-2", prepared=True, now=1001.0
    )
    assert first.status == "reserved"
    assert second.status == "reserved"
    records = store.scan()
    assert len(records) == 2
    assert all(record.prepared_sandbox for record in records)


def test_different_sandbox_keys_do_not_block(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())
    store = JobStore(tmp_path / "state")
    writer = _reserve(store, snapshot, request_id="writer-1", now=1000.0)
    assert writer.status == "reserved"

    # Different client principal: different private sandbox.
    other_client = _reserve(
        store,
        snapshot,
        principal="B",
        request_id="reader-b",
        prepared=True,
        now=1001.0,
    )
    assert other_client.status == "reserved"

    # Different queue: different environment directory/sandbox.
    other_queue = _reserve(
        store,
        snapshot,
        queue="q2",
        request_id="reader-q2",
        prepared=True,
        now=1002.0,
    )
    assert other_queue.status == "reserved"

    # Different environment on the same queue: different sandbox directory.
    env_store = JobStore(tmp_path / "environment-state")
    env_writer = _reserve(
        env_store,
        snapshot,
        queue="q1",
        environment="dev",
        request_id="writer-env-dev",
        now=1003.0,
    )
    assert env_writer.status == "reserved"
    env_reader = _reserve(
        env_store,
        snapshot,
        queue="q1",
        environment="bench",
        request_id="reader-env-bench",
        prepared=True,
        now=1004.0,
    )
    assert env_reader.status == "reserved"


def test_different_generation_and_unknown_generation_grouping(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())

    # A different sandbox generation is a different sandbox.
    store = JobStore(tmp_path / "other-generation")
    writer = _reserve(store, snapshot, request_id="writer-1", now=1000.0)
    assert writer.status == "reserved"
    record = store.load_record(writer.record.job_id)
    other_generation = "sha256:" + "c" * 64
    identity = dict(record.deployment_identity)
    identity["recipe_build_revision"] = other_generation
    record.deployment_identity = identity
    record.recipe_build_revision = other_generation
    store.save_record(record)
    admitted = _reserve(
        store, snapshot, request_id="reader-1", prepared=True, now=1001.0
    )
    assert admitted.status == "reserved"

    # A record without a generation groups conservatively with every
    # generation of the same (target, kind, principal, queue, environment).
    unknown_store = JobStore(tmp_path / "unknown-generation")
    unknown_writer = _reserve(
        unknown_store, snapshot, request_id="writer-1", now=1000.0
    )
    assert unknown_writer.status == "reserved"
    legacy = unknown_store.load_record(unknown_writer.record.job_id)
    legacy.deployment_identity = {}
    legacy.recipe_build_revision = None
    unknown_store.save_record(legacy)
    denied = _reserve(
        unknown_store,
        snapshot,
        request_id="reader-1",
        prepared=True,
        now=1001.0,
    )
    assert denied.status == "denied"
    assert denied.code == "sandbox_busy"


def _seed_sandbox_record(
    store: JobStore,
    *,
    prepared: bool,
    state: str = jobs.PENDING,
) -> JobRecord:
    """Persist one synthetic sandbox record without running admission.

    Used to observe writer accounting for a mixed writer+reader set (the
    admission guard itself never admits that mix while both are active).
    """
    generation = "sha256:" + "a" * 64
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id=f"seed-{jobs.new_job_id()}",
        owner_client_id="A",
        target="site",
        kind="private",
        state=state,
        schema_version=3,
        pool_id="pool",
        partition="p1",
        queue="q1",
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        root_mode="fakeroot",
        deployment_identity={
            "runtime": "apptainer",
            "root_mode": "fakeroot",
            "recipe_build_revision": generation,
        },
        recipe_build_revision=generation,
        prepared_sandbox=prepared,
    )
    store.save_record(record)
    return record


def test_writer_counts_exclude_readers(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())

    reader_store = JobStore(tmp_path / "readers-only")
    _seed_sandbox_record(reader_store, prepared=True)
    _seed_sandbox_record(reader_store, prepared=True)
    counts = jobs._writer_counts(
        snapshot,
        reader_store.scan(),
        "A",
        "site",
        queue="q1",
        environment="dev",
        writable_concurrency=1,
    )
    assert counts == {"active_writers": 0, "queued_writers": 0}

    mixed_store = JobStore(tmp_path / "writers-and-readers")
    _seed_sandbox_record(mixed_store, prepared=False)
    _seed_sandbox_record(mixed_store, prepared=True)
    mixed = jobs._writer_counts(
        snapshot,
        mixed_store.scan(),
        "A",
        "site",
        queue="q1",
        environment="dev",
        writable_concurrency=1,
    )
    assert mixed == {"active_writers": 1, "queued_writers": 0}


def test_record_prepared_sandbox_round_trip_and_legacy_default(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())
    reader_store = JobStore(tmp_path / "reader-state")
    reader = _reserve(
        reader_store,
        snapshot,
        request_id="reader-1",
        prepared=True,
        now=1000.0,
    )
    assert reader.status == "reserved"
    writer_store = JobStore(tmp_path / "writer-state")
    writer = _reserve(
        writer_store, snapshot, request_id="writer-1", now=1001.0
    )
    assert writer.status == "reserved"

    payload = reader.record.to_dict()
    assert list(payload)[-1] == "prepared_sandbox"
    assert payload["prepared_sandbox"] is True
    restored = JobRecord.from_dict(payload)
    assert restored.prepared_sandbox is True
    assert restored.to_dict() == payload

    writer_payload = writer.record.to_dict()
    assert writer_payload["prepared_sandbox"] is False
    assert JobRecord.from_dict(writer_payload).to_dict() == writer_payload

    # Existing records without the additive key still load and report False.
    legacy_payload = dict(writer_payload)
    del legacy_payload["prepared_sandbox"]
    legacy = JobRecord.from_dict(legacy_payload)
    assert legacy.prepared_sandbox is False
    assert legacy.to_dict()["prepared_sandbox"] is False


def test_save_terminal_mirrors_shared_storage_marker_when_visible(tmp_path):
    _cfg, snapshot = snapshot_for(v2_raw())
    store = JobStore(tmp_path / "state")
    reserved = _reserve(store, snapshot, request_id="reader-1")
    assert reserved.status == "reserved"
    job_id = reserved.record.job_id
    record = store.load_record(job_id)
    cluster_state_dir = (
        tmp_path / "cluster" / "live" / "state" / "jobs" / job_id
    )
    cluster_state_dir.mkdir(parents=True, mode=0o700)
    record.settings = {
        "COMPUTEMCP_JOB_ID": job_id,
        "COMPUTEMCP_STATE_DIR": str(cluster_state_dir),
    }
    record.settings_path = str(
        cluster_state_dir / "srun-live.settings"
    )
    store.save_record(record)

    store.record_terminal(job_id, "done", now=2000.0)
    marker = cluster_state_dir / "terminal.json"
    assert marker.is_file()
    assert (marker.stat().st_mode & 0o777) == 0o600
    assert list(cluster_state_dir.glob(".terminal.json.tmp*")) == []
    assert job_id in marker.read_text(encoding="utf-8")
    # The mirror never creates a sandbox writer marker.
    assert not (cluster_state_dir / ".writer").exists()
    assert not cluster_state_dir.with_name(job_id + ".writer").exists()

    # A missing cluster state directory is a no-op, never created.
    other = _reserve(store, snapshot, request_id="writer-1", now=2001.0)
    assert other.status == "reserved"
    other_id = other.record.job_id
    other_record = store.load_record(other_id)
    missing_dir = tmp_path / "cluster" / "missing" / other_id
    other_record.settings = {
        "COMPUTEMCP_JOB_ID": other_id,
        "COMPUTEMCP_STATE_DIR": str(missing_dir),
    }
    other_record.settings_path = str(missing_dir / "srun-live.settings")
    store.save_record(other_record)
    store.record_terminal(other_id, "done", now=2002.0)
    assert not missing_dir.exists()

    # A symlinked terminal.json mirror target is a no-op.
    linked = _reserve(store, snapshot, request_id="writer-2", now=2003.0)
    assert linked.status == "reserved"
    linked_id = linked.record.job_id
    linked_record = store.load_record(linked_id)
    linked_dir = tmp_path / "cluster" / "live" / "state" / "jobs" / linked_id
    linked_dir.mkdir(parents=True, mode=0o700)
    outside = tmp_path / "outside-terminal.json"
    outside.write_text("untouched\n", encoding="utf-8")
    (linked_dir / "terminal.json").symlink_to(outside)
    linked_record.settings = {
        "COMPUTEMCP_JOB_ID": linked_id,
        "COMPUTEMCP_STATE_DIR": str(linked_dir),
    }
    linked_record.settings_path = str(linked_dir / "srun-live.settings")
    store.save_record(linked_record)
    store.record_terminal(linked_id, "done", now=2004.0)
    assert (linked_dir / "terminal.json").is_symlink()
    assert outside.read_text(encoding="utf-8") == "untouched\n"
    assert list(linked_dir.glob(".terminal.json.tmp*")) == []


def test_ops_prepared_sandbox_setting_validation_and_exit_mapping(
    tmp_path, monkeypatch
):
    import importlib.util

    helper_path = (
        Path(__file__).resolve().parent.parent
        / "src"
        / "compute_mcp"
        / "bundles"
        / "computemcp-slurm"
        / "computemcp-slurm-ops.py"
    )
    spec = importlib.util.spec_from_file_location(
        "t6_ops_marker", str(helper_path)
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert "COMPUTEMCP_PREPARED_SANDBOX" in module.MANAGED_SETTINGS_KEYS
    job_id = "job-1"
    system = "site"
    storage_root = tmp_path / "storage"
    deployment_id = "site/queues/q1/environments/dev"
    environment_dir = storage_root / deployment_id
    generation = "a" * 16
    image_dir = environment_dir / "images" / generation
    home_base = tmp_path / "homes" / deployment_id
    state_dir = storage_root / system / "state" / "jobs" / job_id
    settings_path = state_dir / "srun-site.settings"
    base = {
        "COMPUTEMCP_SYSTEM": system,
        "COMPUTEMCP_STORAGE_ROOT": str(storage_root),
        "COMPUTEMCP_STATE_DIR": str(state_dir),
        "COMPUTEMCP_JOB_ID": job_id,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "agent",
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
            environment_dir
            / "writable"
            / generation
            / "agents"
            / "agent"
            / "sandbox"
        ),
        "COMPUTEMCP_HOME_BASE": str(home_base),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SSH_USER": "ubuntu",
    }
    accepted = module._validate_managed_settings(
        {**base, "COMPUTEMCP_PREPARED_SANDBOX": "1"},
        managed_job_id=job_id,
        settings_path=str(settings_path),
    )
    assert accepted["COMPUTEMCP_PREPARED_SANDBOX"] == "1"
    with pytest.raises(module.RequestRejected) as excinfo:
        module._validate_managed_settings(
            {**base, "COMPUTEMCP_PREPARED_SANDBOX": "2"},
            managed_job_id=job_id,
            settings_path=str(settings_path),
        )
    assert excinfo.value.code == "invalid_settings"

    # The shipped helper's own allowlist rejects the reader key when absent.
    allowed_without_key = frozenset(
        key
        for key in module.MANAGED_SETTINGS_KEYS
        if key != "COMPUTEMCP_PREPARED_SANDBOX"
    )
    monkeypatch.setattr(
        module, "MANAGED_SETTINGS_KEYS", allowed_without_key
    )
    with pytest.raises(module.RequestRejected) as excinfo:
        module._validate_managed_settings(
            {**base, "COMPUTEMCP_PREPARED_SANDBOX": "1"},
            managed_job_id=job_id,
            settings_path=str(settings_path),
        )
    assert excinfo.value.code == "invalid_settings"

    class Outcome:
        def __init__(self, status="ok", returncode=0):
            self.status = status
            self.returncode = returncode

    reader_settings = {"COMPUTEMCP_PREPARED_SANDBOX": "1"}
    for returncode, expected in (
        (75, "sandbox_busy"),
        (1, "prepared_sandbox_failed"),
        (2, "invalid_settings"),
        (7, "prepare_failed"),
    ):
        assert (
            module._prepare_failure_code(
                reader_settings, Outcome(returncode=returncode)
            )
            == expected
        )
    # Writers and every job without the reader flag keep prepare_failed.
    assert (
        module._prepare_failure_code({}, Outcome(returncode=75))
        == "prepare_failed"
    )
    assert (
        module._prepare_failure_code(
            reader_settings, Outcome(status="timeout", returncode=75)
        )
        == "prepare_failed"
    )
