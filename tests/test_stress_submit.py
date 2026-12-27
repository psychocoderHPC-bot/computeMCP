# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Lifecycle coverage for the ``stress_submit`` fake scheduler double."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from compute_mcp import jobs as jobcore

_STRESS_SUBMIT = (
    Path(__file__).resolve().parent / "e2e" / "stress_submit.py"
)
_SPEC = importlib.util.spec_from_file_location("stress_submit", _STRESS_SUBMIT)
stress_submit = importlib.util.module_from_spec(_SPEC)
assert _SPEC.loader is not None
_SPEC.loader.exec_module(stress_submit)


def _manager(tmp_path, quota=1):
    env = stress_submit.build_fake_slurm(tmp_path)
    scheduler = stress_submit.FakeSlurmScheduler(env)
    store = jobcore.JobStore(tmp_path / "gateway-state")
    quota_manager = jobcore.QuotaManager(
        {"agent-a": {"frontier": quota}},
        default_limit=jobcore.DEFAULT_JOB_LIMIT,
        snapshot=store.scan,
        guard=store.quota_lock,
    )
    return jobcore.JobManager(store, scheduler, quota_manager), scheduler, tmp_path


def _request(request_id="lifecycle-1"):
    return jobcore.JobRequest(
        client_id="agent-a",
        target="frontier",
        request_id=request_id,
        kind="private",
        parameters={},
    )


@pytest.mark.asyncio
async def test_fake_scheduler_accepts_record_and_plain_id(tmp_path):
    manager, scheduler, root = _manager(tmp_path)
    record = await manager.submit(_request("plain-id"))
    assert record.slurm_job_id

    assert await scheduler.query(record) == "PENDING"
    assert await scheduler.query(record.slurm_job_id) == "PENDING"

    await scheduler.cancel(record)
    await scheduler.cancel(record.slurm_job_id)
    counts = stress_submit.count_commands(root / "commands.jsonl")
    assert counts["squeue"] == 2
    assert counts["scancel"] == 2


@pytest.mark.asyncio
async def test_poll_stop_and_reconcile_with_stress_scheduler(tmp_path):
    manager, _scheduler, root = _manager(tmp_path)
    record = await manager.submit(_request())

    polled = await manager.poll(record.job_id)
    assert polled.state == "pending"
    assert polled.scheduler_state == "PENDING"

    stopped = await manager.stop(record.job_id)
    assert stopped.state == "stopping"

    report = await manager.reconcile_all()
    assert report.errors == []

    counts = stress_submit.count_commands(root / "commands.jsonl")
    assert counts["sbatch"] == 1
    assert counts["scancel"] == 1
    assert counts["squeue"] >= 2
