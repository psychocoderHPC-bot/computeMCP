# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Inspection binding, projection and timing regression tests.

Exercises the inspection boundary using the real helper parsers for formatted
rows, the offline FakeSlurm renderer and stub transports only. No live
scheduler, SSH login or credentials are used.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import itertools
import json
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from types import SimpleNamespace

import pytest

from compute_mcp.jobs import (
    JobRecord,
    JobStore,
    RateLimiter,
    accounting_evidence_matches,
    managed_binding_expectation,
    managed_job_name,
    normalize_scheduler_state,
    parse_scheduler_timestamp,
    scheduler_state_class,
    scheduler_state_is_terminal,
    verify_managed_binding_records,
    verify_managed_binding_row,
)
from compute_mcp.slurm_inspect import SlurmInspectionService, _validate_slurm_nodelist

OBSERVED = "2023-11-14T22:13:20Z"
EPOCH = 1_700_000_000.0
_COUNTER = itertools.count(1)


class StubTransport:
    """Self-contained transport double using the frozen inspection fields."""

    def __init__(self, handler=None):
        self.handler = handler
        self.calls: list[SimpleNamespace] = []

    async def inspect(self, target, request):
        self.calls.append(SimpleNamespace(target=target, request=request))
        if self.handler is None:
            return result()
        outcome = self.handler(target, request)
        if asyncio.iscoroutine(outcome):
            outcome = await outcome
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


def request_factory(
    *, request_id, op, kind, filters, timeout_s, max_output_bytes
):
    return SimpleNamespace(
        request_id=request_id,
        op=op,
        kind=kind,
        filters=SimpleNamespace(**filters),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


_INFER_SACCT_VARIANT = object()


def result(
    records=(),
    *,
    status="ok",
    code="ok",
    observed_at=OBSERVED,
    parser_version="stub-parser-v1",
    remote_cost=1,
    sacct_field_variant=_INFER_SACCT_VARIANT,
):
    if sacct_field_variant is _INFER_SACCT_VARIANT:
        rows = tuple(records)
        if any(isinstance(row, dict) and "timed_out" in row for row in rows):
            sacct_field_variant = "timed_out"
        elif not rows or any(
            isinstance(row, dict)
            and {"account", "elapsed", "exit_code"} <= set(row)
            for row in rows
        ):
            sacct_field_variant = "base"
        else:
            sacct_field_variant = None
    return SimpleNamespace(
        status=status,
        code=code,
        records=records,
        observed_at=observed_at,
        parser_version=parser_version,
        remote_cost=remote_cost,
        sacct_field_variant=sacct_field_variant,
    )


def make_service(
    tmp_path,
    *,
    snapshot=None,
    transport=None,
    store=None,
    limiter=None,
    cursor_secret=b"test-cursor-secret",
    **kwargs,
):
    snap = snapshot if snapshot is not None else _snapshot()
    store = store if store is not None else JobStore(tmp_path / "state")
    if limiter is None:
        limiter = RateLimiter(tmp_path / "state", snap)
    transport = transport if transport is not None else StubTransport()
    service = SlurmInspectionService(
        transport=transport,
        job_store=store,
        rate_limiter=limiter,
        request_factory=request_factory,
        cursor_secret=cursor_secret,
        **kwargs,
    )
    return SimpleNamespace(
        snapshot=snap,
        store=store,
        limiter=limiter,
        transport=transport,
        service=service,
    )


def job_row(
    scheduler_id="500",
    *,
    state="PENDING",
    partition="gpu",
    job_name="job",
    user="agent",
    cpus=4,
    nodes=1,
    time="00:01:00",
    nodelist=None,
    reason="Resources",
    estimated_start=None,
    source="squeue",
    comment=None,
    cluster=None,
    managed_job_id=None,
):
    row = {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "normalized_state": normalize_scheduler_state(state) or state,
        "state_class": scheduler_state_class(state),
        "partition": partition,
        "job_name": job_name,
        "user": user,
        "cpus": cpus,
        "nodes": nodes,
        "time": time,
        "nodelist": nodelist,
        "reason": reason,
        "estimated_start": estimated_start,
    }
    if comment is not None:
        row["comment"] = comment
    if cluster is not None:
        row["cluster"] = cluster
    if managed_job_id is not None:
        row["managed_job_id"] = managed_job_id
    return row


def accounting_row(
    scheduler_id="500",
    *,
    state="COMPLETED",
    partition="gpu",
    account="proj",
    user="agent",
    elapsed="00:01:00",
    exit_code="0:0",
    start=OBSERVED,
    end="2023-11-14T22:15:20Z",
    source="sacct",
    submit="2023-11-14T22:13:18Z",
    job_name="job",
    comment="",
    cluster=None,
):
    return {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "normalized_state": normalize_scheduler_state(state) or state,
        "state_class": scheduler_state_class(state),
        "partition": partition,
        "account": account,
        "user": user,
        "elapsed": elapsed,
        "exit_code": exit_code,
        "start": start,
        "end": end,
        "submit": submit,
        "job_name": job_name,
        "comment": comment,
        "cluster": cluster,
        "timed_out": False,
    }


def managed_job(record, **overrides):
    values = dict(
        scheduler_id=record.slurm_job_id,
        partition=record.partition,
        job_name=managed_job_name(record.job_id),
        user="agent",
        comment="ignored-comment",
    )
    values.update(overrides)
    return job_row(**values)


def managed_accounting(record, **overrides):
    values = dict(
        scheduler_id=record.slurm_job_id,
        partition=record.partition,
        user="agent",
        job_name=managed_job_name(record.job_id),
        comment="ignored-comment",
        cluster=None,
    )
    values.update(overrides)
    return accounting_row(**values)


def save_job(
    store,
    *,
    owner="A",
    target="rosi",
    state="pending",
    slurm_job_id="500",
    partition="gpu",
    queue="long",
    cluster="rosi-cluster",
    created_at=EPOCH,
    terminal_at=None,
    scheduler_state=None,
    terminal_reason=None,
    request_id="req",
):
    job_id = "job-" + hashlib.sha256(
        f"{owner}:{target}:{request_id}".encode("utf-8")
    ).hexdigest()[:32]
    record = JobRecord(
        job_id=job_id,
        request_id=request_id,
        owner_client_id=owner,
        target=target,
        kind="private",
        state=state,
        slurm_job_id=slurm_job_id,
        cluster=cluster,
        scheduler_state=scheduler_state,
        root_mode="fakeroot",
        terminal_reason=terminal_reason,
        created_at=created_at,
        updated_at=created_at,
        submitted_at=created_at,
        terminal_at=terminal_at,
        partition=partition,
        queue=queue,
    )
    store.save_record(record)
    return record


def _unique_dir(root, prefix):
    return root / f"{prefix}-{next(_COUNTER)}"


def _epoch(iso: str) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


@lru_cache(maxsize=2)
def _helper_module():
    path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "compute_mcp"
        / "bundles"
        / "computemcp-slurm"
        / "computemcp-slurm-ops.py"
    )
    spec = importlib.util.spec_from_file_location(
        "computemcp_slurm_ops_inspect_binding", str(path)
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@lru_cache(maxsize=2)
def _fake_slurm_module():
    path = (
        Path(__file__).resolve().parents[1]
        / "tests"
        / "fakes"
        / "fake_slurm.py"
    )
    spec = importlib.util.spec_from_file_location(
        "fake_slurm_inspect_binding", str(path)
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sacct_line(
    record,
    *,
    state="COMPLETED",
    partition="gpu",
    account="proj",
    user="agent",
    elapsed="00:10:00",
    exit_code="0:0",
    start="2026-12-17T12:00:00",
    end="2026-12-17T12:10:00",
    submit="2026-12-17T11:59:00",
    job_name=None,
    comment=None,
    cluster=None,
    node_list="gpu[01-02]",
    timed_out="0",
    derived_exit_code="0:0",
    reason="None",
):
    if cluster is None:
        cluster = record.cluster or "testcluster"
    return (
        f"{record.slurm_job_id}|{state}|{partition}|{account}|{user}|"
        f"{elapsed}|{exit_code}|{start}|{end}|{submit}|"
        f"{job_name if job_name is not None else managed_job_name(record.job_id)}|"
        f"{comment if comment is not None else 'ignored-comment'}|"
        f"{cluster}|{node_list}|{timed_out}|{derived_exit_code}|{reason}\n"
    )


def _parsed_sacct_row(record, **kwargs):
    helper = _helper_module()
    rows = helper.parse_sacct_rows(_sacct_line(record, **kwargs))
    assert len(rows) == 1
    return rows[0]


def _lifecycle_accounting(env, record, row, now):
    expected = managed_binding_expectation(
        record, target_config=env.snapshot.config.targets["rosi"]
    )
    evidence = verify_managed_binding_row(expected, row)
    return accounting_evidence_matches(
        record, evidence, row, expected=expected, now=now
    )


def _snapshot():
    from test_gateway_multijob import managed_raw
    from compute_mcp.config import parse_config

    raw = managed_raw()
    raw["targets"]["rosi"]["cluster_id"] = "rosi-cluster"
    raw["targets"]["rosi"]["queues"].pop("gpu-long", None)
    raw["clients"]["A"]["access"]["rosi"]["queues"].pop("gpu-long", None)
    snap = parse_config(raw).policy_snapshot
    assert snap is not None
    return snap


async def _service_with_rows(tmp_path, rows):
    env = make_service(
        tmp_path,
        snapshot=_snapshot(),
        transport=StubTransport(lambda t, r: result(rows)),
    )
    return env


# ---------------------------------------------------------------------------
# 03/08: binding identity, accounting evidence and redaction
# ---------------------------------------------------------------------------


async def test_jobs_inventory_binding_identity_job_name_and_redaction(
    tmp_path,
):
    env = await _service_with_rows(tmp_path / "jobs", [])
    rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="500",
        partition="gpu",
        queue="long",
        request_id="inspect-jobs-binding",
    )
    row = managed_job(rec)

    async def project(rows):
        service_env = await _service_with_rows(
            _unique_dir(tmp_path, "jobs-case"), rows
        )
        service_env.store.save_record(rec)
        return await service_env.service.inspect(
            service_env.snapshot,
            "A",
            "rosi",
            "jobs",
            now=EPOCH,
        )

    page = await project([row])
    assert page.unavailable is False
    assert len(page.rows) == 1
    assert page.rows[0]["managed_job_id"] == rec.job_id
    assert page.rows[0]["job_name"] == managed_job_name(rec.job_id)
    assert page.rows[0]["state"] == "PENDING"
    dumped = json.dumps(page.to_dict())
    assert "comment" not in page.rows[0]
    assert "correlation_token" not in dumped
    assert "scheduler_binding" not in dumped

    # Comments are ignored: absent/empty/arbitrary comments are accepted, while
    # wrong/missing job name or foreign metadata fails closed.
    for comment in (None, "", "cmcp-wrong", rec.correlation_token):
        row = managed_job(rec)
        if comment is None:
            row.pop("comment", None)
        else:
            row["comment"] = comment
        assert (await project([row])).unavailable is False, comment
    for mutation in (
        {"job_name": "computemcp-job-foreign"},
        {"job_name": managed_job_name("job-" + "0" * 32)},
        {"job_name": None},
        {"partition": "cpu"},
        {"user": "other"},
        {"cluster": "other-cluster"},
    ):
        bad = await project([managed_job(rec, **mutation)])
        assert bad.unavailable is True, mutation
        assert bad.rows == ()
        bad_dump = json.dumps(bad.to_dict())
        assert "correlation_token" not in bad_dump
        assert "cmcp-wrong" not in bad_dump
        assert "computemcp-job-foreign" not in bad_dump

    # Duplicate contradictory rows never resolve to one state.
    duplicate = await project(
        [
            managed_job(rec, state="PENDING"),
            managed_job(rec, state="RUNNING"),
        ]
    )
    assert duplicate.unavailable is True
    assert duplicate.rows == ()

    # Unrelated valid array rows are ignored; an array row claiming the
    # managed name is ambiguous and fails closed.
    assert (
        await project(
            [
                job_row(
                    "500_1", partition="gpu", user="agent",
                    job_name="other-array",
                ),
                row,
                job_row(
                    "500_[1-9]", partition="gpu", user="agent",
                    job_name="other-array-2",
                ),
            ]
        )
    ).unavailable is False
    ambiguous_array = await project(
        [
            job_row(
                "500_[1-9]", partition="gpu", user="agent",
                job_name=managed_job_name(rec.job_id),
            )
        ]
    )
    assert ambiguous_array.unavailable is True
    assert ambiguous_array.rows == ()

    # Unrelated plain rows do not leak into this principal's projection.
    mixed = await project(
        [
            row,
            job_row(
                "501", partition="gpu", user="agent",
                job_name="foreign-job",
            ),
        ]
    )
    assert [r["managed_job_id"] for r in mixed.rows] == [rec.job_id]
    assert "foreign-job" not in json.dumps(mixed.to_dict())


async def test_accounting_identity_timezone_dst_unknown_and_parity(
    tmp_path,
):
    helper = _helper_module()
    now = _epoch("2026-12-17T12:20:00Z")
    env = await _service_with_rows(tmp_path / "acct", [])
    base_created = _epoch("2026-12-17T11:58:00Z")
    terminal = _epoch("2026-12-17T12:15:00Z")
    rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="700",
        partition="gpu",
        queue="long",
        state="terminal",
        created_at=base_created,
        terminal_at=terminal,
        request_id="inspect-acct-main",
    )

    async def project(row):
        service_env = await _service_with_rows(
            _unique_dir(tmp_path, "acct-case"), [row]
        )
        service_env.store.save_record(rec)
        return await service_env.service.inspect(
            service_env.snapshot,
            "A",
            "rosi",
            "accounting",
            job_id=rec.job_id,
            now=now,
        )

    # Canonical row produced by the real helper parser.
    canonical = _parsed_sacct_row(rec)
    assert canonical["submit"] == "2026-12-17T11:59:00Z"
    assert canonical["start"] == "2026-12-17T12:00:00Z"
    assert canonical["end"] == "2026-12-17T12:10:00Z"
    assert _lifecycle_accounting(env, rec, canonical, now) is True
    page = await project(canonical)
    assert page.unavailable is False
    assert len(page.rows) == 1
    bound = page.rows[0]
    assert bound["state"] == "COMPLETED"
    assert bound["start"] == "2026-12-17T12:00:00Z"
    assert bound["end"] == "2026-12-17T12:10:00Z"
    dumped = json.dumps(page.to_dict())
    assert "comment" not in bound
    assert "correlation_token" not in dumped
    assert "scheduler_binding" not in dumped

    # Non-UTC site: explicit offset is normalized by the helper and accepted
    # by the gateway; a raw offset row is also accepted with the same decision
    # as the lifecycle validator.
    non_utc_line = _sacct_line(
        rec,
        start="2026-12-17T07:00:00-05:00",
        end="2026-12-17T07:10:00-05:00",
        submit="2026-12-17T06:59:00-05:00",
    )
    non_utc = helper.parse_sacct_rows(non_utc_line)[0]
    assert non_utc["start"] == "2026-12-17T12:00:00Z"
    assert non_utc["end"] == "2026-12-17T12:10:00Z"
    assert _lifecycle_accounting(env, rec, non_utc, now) is True
    assert (await project(non_utc)).unavailable is False
    raw_offset = dict(non_utc)
    raw_offset["start"] = "2026-12-17T07:00:00-05:00"
    raw_offset["end"] = "2026-12-17T07:10:00-05:00"
    raw_offset["submit"] = "2026-12-17T06:59:00-05:00"
    assert _lifecycle_accounting(env, rec, raw_offset, now) is True
    assert (await project(raw_offset)).unavailable is False

    # DST boundary: the two sides of the spring-forward transition retain
    # their exact UTC instants instead of a guessed local offset.
    dst_rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="701",
        partition="gpu",
        queue="long",
        state="terminal",
        created_at=_epoch("2024-03-10T06:28:00Z"),
        terminal_at=_epoch("2024-03-10T07:40:00Z"),
        request_id="inspect-acct-dst",
    )
    dst_now = _epoch("2024-03-10T07:45:00Z")
    dst_row = helper.parse_sacct_rows(
        _sacct_line(
            dst_rec,
            start="2024-03-10T01:30:00-05:00",
            end="2024-03-10T03:30:00-04:00",
            submit="2024-03-10T01:29:00-05:00",
        )
    )[0]
    assert dst_row["start"] == "2024-03-10T06:30:00Z"
    assert dst_row["end"] == "2024-03-10T07:30:00Z"
    assert parse_scheduler_timestamp(dst_row["start"]) == _epoch(
        "2024-03-10T06:30:00Z"
    )
    assert _lifecycle_accounting(env, dst_rec, dst_row, dst_now) is True
    dst_env = await _service_with_rows(tmp_path / "dst", [dst_row])
    dst_env.store.save_record(dst_rec)
    dst_page = await dst_env.service.inspect(
        dst_env.snapshot,
        "A",
        "rosi",
        "accounting",
        job_id=dst_rec.job_id,
        now=dst_now,
    )
    assert dst_page.unavailable is False
    assert dst_page.rows[0]["start"] == "2024-03-10T06:30:00Z"
    assert dst_page.rows[0]["end"] == "2024-03-10T07:30:00Z"

    # Unknown/unparseable/missing times are never affirmative.
    for bad_kwargs in (
        {"submit": "Unknown"},
        {"end": "Unknown"},
        {"start": "Unknown"},
    ):
        bad_row = _parsed_sacct_row(rec, **bad_kwargs)
        assert (
            _lifecycle_accounting(env, rec, bad_row, now) is False
        ), bad_kwargs
        bad_page = await project(bad_row)
        assert bad_page.unavailable is True, bad_kwargs
        assert bad_page.rows == ()

    # Zone-less raw text is not guessed as UTC by the gateway.
    zone_less = dict(canonical)
    zone_less["submit"] = "2026-12-17T11:59:00"
    assert _lifecycle_accounting(env, rec, zone_less, now) is False
    zone_less_page = await project(zone_less)
    assert zone_less_page.unavailable is True
    assert zone_less_page.rows == ()

    # Cancelled before start is accepted only for a definitive cancellation
    # with identity, submit/end and valid bounds.
    cancelled = _parsed_sacct_row(
        rec, state="CANCELLED by 1000", start="Unknown"
    )
    assert cancelled["normalized_state"] == "CANCELLED"
    assert cancelled["start"] is None
    assert _lifecycle_accounting(env, rec, cancelled, now) is True
    c_page = await project(cancelled)
    assert c_page.unavailable is False
    assert c_page.rows[0]["state"] == "CANCELLED"
    assert c_page.rows[0]["start"] is None

    not_cancelled = _parsed_sacct_row(
        rec, state="COMPLETED", start="Unknown"
    )
    assert _lifecycle_accounting(env, rec, not_cancelled, now) is False
    nc_page = await project(not_cancelled)
    assert nc_page.unavailable is True
    assert nc_page.rows == ()
    cancelled_no_end = _parsed_sacct_row(
        rec, state="CANCELLED by 1000", start="Unknown", end="Unknown"
    )
    assert _lifecycle_accounting(env, rec, cancelled_no_end, now) is False
    assert (await project(cancelled_no_end)).unavailable is True

    # Wrong comments are ignored; wrong job-name/foreign metadata fails closed
    # and exposes no foreign metadata or token.
    arbitrary_comment = dict(canonical)
    arbitrary_comment["comment"] = "cmcp-foreign-token"
    assert _lifecycle_accounting(env, rec, arbitrary_comment, now) is True
    assert (await project(arbitrary_comment)).unavailable is False
    for mutation in (
        {"job_name": "computemcp-job-other"},
        {"job_name": managed_job_name("job-" + "0" * 32)},
        {"partition": "cpu"},
        {"user": "other"},
        {"cluster": "other-cluster"},
        {"start": "2026-12-17T10:00:00Z"},  # stale interval
    ):
        bad = dict(canonical)
        bad.update(mutation)
        assert _lifecycle_accounting(env, rec, bad, now) is False, mutation
        bad_page = await project(bad)
        assert bad_page.unavailable is True, mutation
        assert bad_page.rows == ()
        bad_dump = json.dumps(bad_page.to_dict())
        assert "correlation_token" not in bad_dump
        assert "cmcp-foreign-token" not in bad_dump
        assert "computemcp-job-other" not in bad_dump

    archived = _parsed_sacct_row(rec)
    expected = managed_binding_expectation(
        rec, target_config=env.snapshot.config.targets["rosi"]
    )
    assert verify_managed_binding_records(expected, [canonical, archived]) is None
    dup_env = await _service_with_rows(
        tmp_path / "acct-dup", [canonical, archived]
    )
    dup_env.store.save_record(rec)
    dup_page = await dup_env.service.inspect(
        dup_env.snapshot,
        "A",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=now,
    )
    assert dup_page.unavailable is True
    assert dup_page.rows == ()

    # Unrelated array/step accounting rows are ignored.
    array_env = await _service_with_rows(
        tmp_path / "acct-array",
        [
            accounting_row(
                "700_1", partition="gpu", user="agent",
                job_name="unrelated-step",
                comment="cmcp-other",
                submit="2026-12-17T11:59:00Z",
            ),
            canonical,
        ],
    )
    array_env.store.save_record(rec)
    array_page = await array_env.service.inspect(
        array_env.snapshot,
        "A",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=now,
    )
    assert array_page.unavailable is False
    assert len(array_page.rows) == 1


async def test_accounting_active_row_projection_and_terminal_strictness(
    tmp_path,
):
    now = _epoch("2026-12-17T12:20:00Z")
    created = _epoch("2026-12-17T11:58:00Z")
    env = await _service_with_rows(tmp_path / "acct-active-base", [])
    active_rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="710",
        partition="gpu",
        queue="long",
        state="ready",
        created_at=created,
        terminal_at=None,
        request_id="inspect-acct-active",
    )
    terminal_rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="711",
        partition="gpu",
        queue="long",
        state="terminal",
        created_at=created,
        terminal_at=_epoch("2026-12-17T12:15:00Z"),
        request_id="inspect-acct-terminal",
    )

    async def project(record, rows, prefix="acct-active-case"):
        if isinstance(rows, dict):
            rows = [rows]
        service_env = await _service_with_rows(
            _unique_dir(tmp_path, prefix), rows
        )
        service_env.store.save_record(record)
        return await service_env.service.inspect(
            service_env.snapshot,
            "A",
            "rosi",
            "accounting",
            job_id=record.job_id,
            now=now,
        )

    # Active RUNNING and PENDING rows from the real helper parser project as
    # verified observations with nullable end (and pending start).
    running = _parsed_sacct_row(active_rec, state="RUNNING", end="Unknown")
    assert running["state_class"] == "running"
    assert running["start"] == "2026-12-17T12:00:00Z"
    assert running["end"] is None
    page = await project(active_rec, running)
    assert page.unavailable is False
    assert page.observed_at == OBSERVED
    assert len(page.rows) == 1
    bound = page.rows[0]
    assert bound["managed_job_id"] == active_rec.job_id
    assert bound["scheduler_id"] == "710"
    assert bound["state"] == "RUNNING"
    assert bound["partition"] == "gpu"
    assert bound["account"] == "proj"
    assert bound["elapsed"] == "00:10:00"
    assert bound["exit_code"] == "0:0"
    assert bound["start"] == "2026-12-17T12:00:00Z"
    assert bound["end"] is None
    dumped = json.dumps(page.to_dict())
    assert "comment" not in bound
    assert "correlation_token" not in dumped
    assert "scheduler_binding" not in dumped

    pending = _parsed_sacct_row(
        active_rec, state="PENDING", start="Unknown", end="Unknown"
    )
    assert pending["start"] is None
    assert pending["end"] is None
    pending_page = await project(active_rec, pending, "acct-active-pending")
    assert pending_page.unavailable is False
    assert pending_page.observed_at == OBSERVED
    assert pending_page.rows[0]["state"] == "PENDING"
    assert pending_page.rows[0]["start"] is None
    assert pending_page.rows[0]["end"] is None

    # Terminal rows keep strict timing and require a parseable end.
    canonical = _parsed_sacct_row(terminal_rec)
    assert (await project(terminal_rec, canonical, "acct-term-ok")).unavailable is False
    terminal_missing_end = _parsed_sacct_row(
        terminal_rec, end="Unknown"
    )
    missing_page = await project(
        terminal_rec, terminal_missing_end, "acct-term-missing-end"
    )
    assert missing_page.unavailable is True
    assert missing_page.rows == ()
    assert missing_page.code == "accounting_unavailable"

    # A durable terminal record with an active scheduler row fails closed.
    active_on_terminal = _parsed_sacct_row(
        terminal_rec, state="RUNNING", end="Unknown"
    )
    stale_record_page = await project(
        terminal_rec, active_on_terminal, "acct-term-active-row"
    )
    assert stale_record_page.unavailable is True
    assert stale_record_page.rows == ()

    # An active record can carry a verified terminal row, but only with a
    # valid end; a missing end stays unavailable.
    active_terminal = _parsed_sacct_row(active_rec, state="COMPLETED")
    active_term_page = await project(
        active_rec, active_terminal, "acct-active-terminal-row"
    )
    assert active_term_page.unavailable is False
    assert active_term_page.rows[0]["state"] == "COMPLETED"
    assert active_term_page.rows[0]["end"] == "2026-12-17T12:10:00Z"
    active_terminal_missing = _parsed_sacct_row(
        active_rec, state="COMPLETED", end="Unknown"
    )
    missing_active_page = await project(
        active_rec, active_terminal_missing, "acct-active-term-missing"
    )
    assert missing_active_page.unavailable is True
    assert missing_active_page.rows == ()

    # A nonterminal row with a concrete end is rejected, as are identity,
    # timing and duplicate-row mismatches.
    with_end = _parsed_sacct_row(
        active_rec, state="RUNNING", end="2026-12-17T12:10:00"
    )
    assert (await project(active_rec, with_end, "acct-active-end")).unavailable is True
    duplicate_page = await project(
        active_rec, [running, running], "acct-active-duplicate"
    )
    assert duplicate_page.unavailable is True
    assert duplicate_page.rows == ()
    for index, kwargs in enumerate(
        (
            {"job_name": managed_job_name("job-" + "0" * 32)},
            {"partition": "cpu"},
            {"user": "other"},
            {"cluster": "other-cluster"},
            {"start": "2026-12-17T10:00:00"},
            {"submit": "2026-12-17T11:50:00"},
            {"start": "2026-12-17T13:00:00"},
        )
    ):
        bad_row = _parsed_sacct_row(
            active_rec, state="RUNNING", end="Unknown", **kwargs
        )
        bad_page = await project(
            active_rec, bad_row, f"acct-active-bad-{index}"
        )
        assert bad_page.unavailable is True, kwargs
        assert bad_page.rows == ()
        assert bad_page.code == "accounting_unavailable"
        bad_dump = json.dumps(bad_page.to_dict())
        assert "correlation_token" not in bad_dump
        assert "computemcp-job-other" not in bad_dump

    unknown_state = dict(running)
    unknown_state["state"] = "MYSTERYSTATE"
    unknown_state["normalized_state"] = "MYSTERYSTATE"
    unknown_state["state_class"] = "unknown"
    unknown_page = await project(
        active_rec, unknown_state, "acct-active-unknown-state"
    )
    assert unknown_page.unavailable is True
    assert unknown_page.rows == ()


async def test_helper_unknown_state_class_matches_gateway_inspection(tmp_path):
    helper = _helper_module()
    env = await _service_with_rows(tmp_path / "unknown-state", [])
    rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="500",
        partition="gpu",
        queue="long",
        request_id="inspect-unknown-state",
    )
    line = "\x1f".join(
        (
            "500",
            "FUTURE_STATE",
            "gpu",
            managed_job_name(rec.job_id),
            "agent",
            "1",
            "1",
            "0:00",
            "None",
            "",
            "N/A",
            "ignored-comment",
        )
    )
    rows = helper.parse_squeue_rows(line)
    assert len(rows) == 1
    assert rows[0]["normalized_state"] == "FUTURE_STATE"
    assert rows[0]["state_class"] == "unknown"
    assert scheduler_state_class("FUTURE_STATE") == "unknown"

    service_env = await _service_with_rows(
        tmp_path / "unknown-state-service", rows
    )
    service_env.store.save_record(rec)
    page = await service_env.service.inspect(
        service_env.snapshot,
        "A",
        "rosi",
        "jobs",
        now=EPOCH,
    )
    assert page.unavailable is False
    assert len(page.rows) == 1
    assert page.rows[0]["managed_job_id"] == rec.job_id
    assert page.rows[0]["state"] == "FUTURE_STATE"


# ---------------------------------------------------------------------------
# 04: real hostlists, array isolation and projection parser alignment
# ---------------------------------------------------------------------------


async def test_projection_real_helper_rows_nodelist_states_and_arrays(
    tmp_path,
):
    helper = _helper_module()
    fake_slurm = _fake_slurm_module()
    env = await _service_with_rows(tmp_path / "proj", [])
    recs = {
        sid: save_job(
            env.store,
            owner="A",
            slurm_job_id=sid,
            partition="gpu",
            queue="long",
            request_id=f"inspect-proj-{sid}",
        )
        for sid in ("10001", "10002", "10003")
    }

    def rendered_line(sid, state, reason, nodelist, start):
        mapping = fake_slurm._job_row(
            {
                "id": sid,
                "state": state,
                "name": managed_job_name(recs[sid].job_id),
                "user": "agent",
                "partition": "gpu",
                "params": {"cpus-per-task": "48", "nodes": "2"},
                "started_at": start,
            }
        )
        mapping.update(
            {
                "%i": sid,
                "%T": state,
                "%P": "gpu",
                "%j": managed_job_name(recs[sid].job_id),
                "%u": "agent",
                "%C": "48",
                "%D": "2",
                "%M": "0:10",
                "%r": reason,
                "%N": nodelist,
                "%S": start,
                "%k": "ignored-comment",
            }
        )
        return fake_slurm._render_format(helper.SQUEUE_FORMAT, mapping)

    lines = "\n".join(
        [
            rendered_line(
                "10001", "PENDING", "(Resources)", "", "2026-12-17T12:00:00"
            ),
            rendered_line(
                "10002", "RUNNING", "None", "gpu[01-02,06]",
                "2026-12-17T12:00:00",
            ),
            rendered_line(
                "10003", "COMPLETING", "None", "gpu[01-02],gpu06", "N/A"
            ),
            # Unrelated valid array/step rows are excluded by the helper.
            "10004_1\x1fPENDING\x1fgpu\x1fother-array\x1fagent\x1f1\x1f1\x1f0:00\x1f(Priority)\x1f\x1fN/A\x1f",
            "10004_[1-9]\x1fPENDING\x1fgpu\x1farray-job\x1fagent\x1f1\x1f1\x1f0:00\x1f(Priority)\x1f\x1fN/A\x1f",
        ]
    )
    rows = helper.parse_squeue_rows(lines)
    assert sorted(row["scheduler_id"] for row in rows) == [
        "10001",
        "10002",
        "10003",
    ]
    proj_env = await _service_with_rows(tmp_path / "helper-rows", rows)
    for rec in recs.values():
        proj_env.store.save_record(rec)
    page = await proj_env.service.inspect(
        proj_env.snapshot,
        "A",
        "rosi",
        "jobs",
        now=EPOCH,
    )
    assert page.unavailable is False
    by_sid = {row["scheduler_id"]: row for row in page.rows}
    assert sorted(by_sid) == ["10001", "10002", "10003"]
    assert by_sid["10001"]["state"] == "PENDING"
    assert by_sid["10001"]["reason"] == "Resources"
    assert by_sid["10001"]["nodelist"] is None
    assert by_sid["10001"]["estimated_start"] == "2026-12-17T12:00:00Z"
    assert by_sid["10002"]["state"] == "RUNNING"
    assert by_sid["10002"]["nodelist"] == "gpu[01-02,06]"
    assert by_sid["10002"]["reason"] is None
    assert by_sid["10003"]["state"] == "COMPLETING"
    assert by_sid["10003"]["nodelist"] == "gpu[01-02],gpu06"

    # Parser grammar is aligned with the helper validator.
    for good in (
        "gpu01",
        "gpu[01-02,06]",
        "gpu[01-02],gpu06",
        "rack[1-2]node[01-02]",
    ):
        assert _validate_slurm_nodelist(good) == helper.validate_slurm_nodelist(
            good
        )
    for bad in (
        "gpu[",
        "gpu[]",
        "gpu[2-1]",
        "gpu[1-2],,gpu3",
        "gpu[1-99999999999999999999]",
        "gpu[[1-2]]",
        "gpu[1-257]",
        "rack[1-2]node[1-200]",
        ",".join(["n"] * 300),
    ):
        with pytest.raises(Exception):
            helper.validate_slurm_nodelist(bad)
        with pytest.raises(Exception):
            _validate_slurm_nodelist(bad)
        invalid_row = managed_job(recs["10001"], nodelist=bad)
        invalid_env = await _service_with_rows(
            _unique_dir(tmp_path, "bad-nodelist"), [invalid_row]
        )
        invalid_env.store.save_record(recs["10001"])
        invalid_page = await invalid_env.service.inspect(
            invalid_env.snapshot,
            "A",
            "rosi",
            "jobs",
            now=EPOCH,
        )
        assert invalid_page.unavailable is True
        assert invalid_page.rows == ()

    # A valid binding surrounded by unrelated array rows succeeds; an array
    # row carrying the managed name or a malformed ID fails closed.
    diag_rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="500",
        partition="gpu",
        queue="long",
        request_id="inspect-proj-diag",
    )

    async def diagnose(rows):
        diag_env = await _service_with_rows(
            _unique_dir(tmp_path, "diag-case"), rows
        )
        diag_env.store.save_record(diag_rec)
        return await diag_env.service.diagnose(
            diag_env.snapshot, diag_rec, now=EPOCH
        )

    surrounded = await diagnose(
        [
            job_row(
                "500_1", partition="gpu", user="agent",
                job_name="other-array",
            ),
            managed_job(diag_rec, reason="Priority"),
            job_row(
                "500_[1-9]", partition="gpu", user="agent",
                job_name="array-job",
            ),
        ]
    )
    assert surrounded["unavailable"] is False
    assert surrounded["state"] == "PENDING"
    assert surrounded["reason"] == "Priority"

    ambiguous = await diagnose(
        [
            job_row(
                "500_[1-9]", partition="gpu", user="agent",
                job_name=managed_job_name(diag_rec.job_id),
            )
        ]
    )
    assert ambiguous["unavailable"] is True
    assert ambiguous["state"] is None

    malformed = await diagnose(
        [
            job_row(
                "500_", partition="gpu", user="agent",
                job_name=managed_job_name(diag_rec.job_id),
            )
        ]
    )
    assert malformed["unavailable"] is True
    assert malformed["state"] is None


# ---------------------------------------------------------------------------
# 05: centralized states, requeue/unknown and diagnostic outputs
# ---------------------------------------------------------------------------


async def test_state_normalization_and_diagnose_accounting_outputs(
    tmp_path,
):
    env = await _service_with_rows(tmp_path / "states", [])
    rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="500",
        partition="gpu",
        queue="long",
        request_id="inspect-state-diag",
    )

    async def diagnose(row):
        diag_env = await _service_with_rows(
            _unique_dir(tmp_path, "state-case"), [row]
        )
        diag_env.store.save_record(rec)
        return await diag_env.service.diagnose(
            diag_env.snapshot, rec, now=EPOCH
        )

    terminal_cases = {
        "COMPLETED": "COMPLETED",
        "CANCELLED by 1000": "CANCELLED",
        "CANCELED+": "CANCELLED",
        "DEADLINE": "DEADLINE",
        "BOOT_FAIL": "BOOT_FAIL",
        "REVOKED": "REVOKED",
        "revoked by 1000": "REVOKED",
        "FAILED": "FAILED",
        "TIMEOUT": "TIMEOUT",
        "NODE_FAIL": "NODE_FAIL",
        "PREEMPTED": "PREEMPTED",
        "OUT_OF_MEMORY": "OUT_OF_MEMORY",
    }
    for raw_state, expected_state in terminal_cases.items():
        assert scheduler_state_is_terminal(raw_state) is True
        row = managed_job(
            rec, state=raw_state, reason=None, estimated_start=None
        )
        diag = await diagnose(row)
        assert diag["unavailable"] is False
        assert diag["state"] == expected_state, raw_state
        assert "terminal state" in diag["suggestion"].lower(), raw_state
        assert "do not resubmit automatically" in diag["suggestion"].lower()

    nonterminal_cases = {
        "REQUEUED": "REQUEUED",
        "SUSPENDED": "SUSPENDED",
        "PENDING": "PENDING",
        "RUNNING": "RUNNING",
        "COMPLETING": "COMPLETING",
        "MysteryState": "MYSTERYSTATE",
    }
    for raw_state, expected_state in nonterminal_cases.items():
        assert scheduler_state_is_terminal(raw_state) is False
        row = managed_job(
            rec,
            state=raw_state,
            reason=None,
            estimated_start="Unknown",
        )
        diag = await diagnose(row)
        assert diag["unavailable"] is False
        assert diag["state"] == expected_state, raw_state
        assert diag["estimated_start"] is None
        lowered = diag["suggestion"].lower()
        assert "terminal state" not in lowered, raw_state
        if expected_state in ("RUNNING", "COMPLETING"):
            assert "active in the queue" in lowered
        elif expected_state in ("REQUEUED", "SUSPENDED", "MYSTERYSTATE"):
            assert "reason is unknown" in lowered

    # Accounting output normalizes the same terminal/cancel states.
    acct_rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="800",
        partition="gpu",
        queue="long",
        state="terminal",
        request_id="inspect-state-acct",
    )
    for raw_state, expected_state in (
        ("DEADLINE", "DEADLINE"),
        ("BOOT_FAIL", "BOOT_FAIL"),
        ("REVOKED", "REVOKED"),
        ("CANCELLED by 1000", "CANCELLED"),
        ("CANCELED+", "CANCELLED"),
    ):
        row = managed_accounting(
            acct_rec,
            scheduler_id="800",
            state=raw_state,
            start=None if expected_state == "CANCELLED" else OBSERVED,
        )
        acct_env = await _service_with_rows(
            _unique_dir(tmp_path, "state-acct"), [row]
        )
        acct_env.store.save_record(acct_rec)
        page = await acct_env.service.inspect(
            acct_env.snapshot,
            "A",
            "rosi",
            "accounting",
            job_id=acct_rec.job_id,
            now=EPOCH,
        )
        assert page.unavailable is False, raw_state
        assert page.rows[0]["state"] == expected_state

    # Corrupt store snapshots make jobs inspection unavailable, never empty.
    corrupt_env = make_service(
        tmp_path / "corrupt",
        snapshot=_snapshot(),
        transport=StubTransport(lambda t, r: result([])),
    )
    bad_dir = corrupt_env.store.jobs_dir / ("job-" + "a" * 32)
    bad_dir.mkdir(parents=True)
    (bad_dir / "job.json").write_text("{not-json", encoding="utf-8")
    corrupt_page = await corrupt_env.service.inspect(
        corrupt_env.snapshot,
        "A",
        "rosi",
        "jobs",
        now=EPOCH,
    )
    assert corrupt_page.unavailable is True
    assert corrupt_page.rows == ()
    assert corrupt_env.transport.calls == []


def test_slm1_helper_partition_list_and_pipe_name_project_through_gateway():
    helper = _helper_module()
    from compute_mcp.slurm_inspect import _validate_job_records

    line = (
        "10001\x1fPENDING\x1fgpu,cpu\x1fname|with|pipe\x1fagent\x1f4\x1f2\x1f0:05\x1fNone\x1f"
        "gpu[01-02]\x1fN/A\x1fcomment|with|pipe\n"
    )
    rows = helper.parse_squeue_rows(line)
    assert len(rows) == 1
    validated = _validate_job_records(rows)
    assert validated[0]["partition"] == "gpu,cpu"
    assert validated[0]["job_name"] == "name|with|pipe"
    assert validated[0]["comment"] == "comment|with|pipe"
    assert validated[0]["nodelist"] == "gpu[01-02]"


async def test_slm1_gateway_jobs_isolates_bad_rows_and_fails_closed_on_spoof(
    tmp_path,
):
    env = await _service_with_rows(tmp_path / "slm1", [])
    rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="500",
        partition="gpu",
        queue="long",
        request_id="slm1-iso",
    )
    good = managed_job(rec)

    async def project(rows):
        service_env = await _service_with_rows(
            _unique_dir(tmp_path, "slm1-case"), rows
        )
        service_env.store.save_record(rec)
        return await service_env.service.inspect(
            service_env.snapshot,
            "A",
            "rosi",
            "jobs",
            now=EPOCH,
        )

    page = await project([{"source": "squeue"}, good])
    assert page.unavailable is False
    assert [row["managed_job_id"] for row in page.rows] == [rec.job_id]

    # An invalid row for the managed scheduler id fails the page closed.
    invalid_managed = dict(good)
    invalid_managed["partition"] = "bad partition"
    failed = await project([good, invalid_managed])
    assert failed.unavailable is True
    assert failed.rows == ()

    # A syntactically valid spoof with the wrong canonical job name fails
    # closed; a wrong comment is ignored by design.
    spoof = await project([managed_job(rec, job_name="computemcp-" + "0" * 20)])
    assert spoof.unavailable is True
    assert spoof.rows == ()
    assert (await project([managed_job(rec, comment="wrong")])).unavailable is False


async def test_slm2_helper_node_state_suffixes_and_gres_projection_parity(
    tmp_path,
):
    helper = _helper_module()
    from compute_mcp.slurm_inspect import _validate_partition_records

    lines = "\n".join(
        [
            "n1|gpu|up|01:00:00|1|idle%|96|256000|gpu:a100:4(S:0,2)|gpu",
            "n2|gpu|up|01:00:00|1|mixed@|96|256000|gpu:a100:4(S:0,2)|gpu",
            "n3|gpu|up|01:00:00|1|mixed-|96|256000|gpu:a100:4(S:0,2)|gpu",
            "n4|gpu|up|01:00:00|1|down*|96|256000|(null)|gpu",
        ]
    )
    rows = helper.parse_sinfo_rows(lines)
    by_node = {row["node"]: row for row in rows}
    assert by_node["n1"]["state_flags"] == ["powering_down"]
    assert by_node["n1"]["unavailable"] is True
    assert by_node["n2"]["state_flags"] == ["pending_reboot"]
    assert by_node["n2"]["unavailable"] is True
    assert by_node["n3"]["state_flags"] == ["planned"]
    assert by_node["n3"]["unavailable"] is False
    assert by_node["n4"]["state_flags"] == ["not_responding"]
    assert by_node["n4"]["unavailable"] is True
    assert by_node["n1"]["gpus"] == [{"type": "a100", "count": 4}]
    assert all(row["partition_node_count"] == 4 for row in rows)
    projected = _validate_partition_records(rows)
    assert [row.node for row in projected] == ["n1", "n2", "n3", "n4"]
    assert projected[0].gpus[0].type == "a100"
    assert projected[0].gpus[0].count == 4

    env = await _service_with_rows(tmp_path / "slm2", rows)
    page = await env.service.inspect(
        env.snapshot,
        "A",
        "rosi",
        "partitions",
        queue="long",
        now=EPOCH,
    )
    assert page.unavailable is False
    assert len(page.rows) == 1
    assert page.rows[0]["partition"] == "gpu"
    assert page.rows[0]["unavailable_nodes"] == 3
    assert page.rows[0]["mixed_nodes"] == 1
    assert page.rows[0]["total_nodes"] == 4
    assert page.rows[0]["total_gpus"] == 12
    assert page.rows[0]["configured_node_count"] == 4


async def test_slm2_all_node_state_suffixes_projection_and_capacity_parity(
    tmp_path,
):
    helper = _helper_module()
    from compute_mcp.slurm_inspect import _validate_partition_records

    cases = (
        ("idle*", "idle", "not_responding", True),
        ("idle~", "idle", "powered_off", True),
        ("idle#", "idle", "powering_up", True),
        ("idle!", "idle", "pending_power_down", True),
        ("idle%", "idle", "powering_down", True),
        ("idle$", "idle", "maintenance", True),
        ("idle@", "idle", "pending_reboot", True),
        ("idle^", "idle", "reboot_issued", True),
        ("mixed-", "mixed", "planned", False),
        ("mixed?", "mixed", "degraded", False),
    )
    lines = []
    expected = {}
    for index, (raw_state, state, flag, unavailable) in enumerate(
        cases, 1
    ):
        node = f"n{index}"
        lines.append(
            f"{node}|gpu|up|01:00:00|1|{raw_state}|96|256000||gpu"
        )
        expected[node] = (state, flag, unavailable)
    rows = helper.parse_sinfo_rows("\n".join(lines))
    assert all(row["partition_node_count"] == len(cases) for row in rows)
    projected = _validate_partition_records(rows)
    by_node = {row.node: row for row in projected}
    for node, (state, flag, unavailable) in expected.items():
        row = by_node[node]
        assert row.state == state
        assert row.state_flags == (flag,)
        assert row.unavailable is unavailable

    env = await _service_with_rows(tmp_path / "slm-suffix", rows)
    page = await env.service.inspect(
        env.snapshot,
        "A",
        "rosi",
        "partitions",
        queue="long",
        now=EPOCH,
    )
    assert page.unavailable is False
    summary = page.rows[0]
    assert summary["partition"] == "gpu"
    assert summary["total_nodes"] == len(cases)
    assert summary["unavailable_nodes"] == 8
    assert summary["mixed_nodes"] == 2
    assert summary["idle_nodes"] == 0
    assert summary["configured_node_count"] == len(cases)
    assert page.zero_capacity is False


async def test_job_scoped_cache_invalidates_when_record_terminalizes(
    tmp_path,
):
    now = _epoch("2026-12-17T12:20:00Z")
    created = _epoch("2026-12-17T11:58:00Z")
    terminal_at = _epoch("2026-12-17T12:15:00Z")
    holder: list[dict] = []
    env = make_service(
        tmp_path / "job-cache-mutable",
        snapshot=_snapshot(),
        transport=StubTransport(lambda t, r: result(list(holder))),
    )
    active_rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="712",
        partition="gpu",
        queue="long",
        state="ready",
        created_at=created,
        terminal_at=None,
        request_id="inspect-cache-mutable",
    )
    holder[:] = [
        _parsed_sacct_row(active_rec, state="RUNNING", end="Unknown")
    ]
    first = await env.service.inspect(
        env.snapshot,
        "A",
        "rosi",
        "accounting",
        job_id=active_rec.job_id,
        now=now,
    )
    assert first.unavailable is False
    assert first.stale is False
    assert first.rows[0]["state"] == "RUNNING"
    calls = len(env.transport.calls)

    terminal_rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="712",
        partition="gpu",
        queue="long",
        state="terminal",
        created_at=created,
        terminal_at=terminal_at,
        scheduler_state="COMPLETED",
        request_id="inspect-cache-mutable",
    )
    holder[:] = [
        _parsed_sacct_row(
            terminal_rec,
            state="COMPLETED",
            submit="2026-12-17T11:59:00",
            start="2026-12-17T12:00:00",
            end="2026-12-17T12:15:00",
        )
    ]
    second = await env.service.inspect(
        env.snapshot,
        "A",
        "rosi",
        "accounting",
        job_id=terminal_rec.job_id,
        now=now,
    )
    assert len(env.transport.calls) == calls + 1
    assert second.unavailable is False
    assert second.stale is False
    assert second.rows[0]["state"] == "COMPLETED"
    assert second.rows[0]["end"] == "2026-12-17T12:15:00Z"

    # Diagnose uses the same mutable record fingerprint.
    diag_active = save_job(
        env.store,
        owner="A",
        slurm_job_id="713",
        partition="gpu",
        queue="long",
        state="ready",
        created_at=created,
        terminal_at=None,
        request_id="inspect-cache-diag",
    )
    holder[:] = [
        managed_job(diag_active, state="RUNNING", reason="None")
    ]
    diag_first = await env.service.diagnose(
        env.snapshot, diag_active, now=now
    )
    assert diag_first["state"] == "RUNNING"
    assert diag_first["stale"] is False
    calls = len(env.transport.calls)
    diag_terminal = save_job(
        env.store,
        owner="A",
        slurm_job_id="713",
        partition="gpu",
        queue="long",
        state="terminal",
        created_at=created,
        terminal_at=terminal_at,
        scheduler_state="COMPLETED",
        request_id="inspect-cache-diag",
    )
    holder[:] = []
    diag_second = await env.service.diagnose(
        env.snapshot, diag_terminal, now=now
    )
    assert diag_second["state"] == "COMPLETED", diag_second
    assert diag_second["stale"] is False
    assert len(env.transport.calls) == calls + 1, diag_second


async def test_slm2_allocated_plus_and_planned_nodes_keep_capacity(
    tmp_path,
):
    helper = _helper_module()
    from compute_mcp.slurm_inspect import _validate_partition_records

    lines = "\n".join(
        [
            "n1|gpu|up|01:00:00|1|ALLOCATED+|96|256000||gpu",
            "n2|gpu|up|01:00:00|1|ALLOC+|96|256000||gpu",
            "n3|gpu|up|01:00:00|1|PLANNED|96|256000||gpu",
            "n4|gpu|up|01:00:00|1|MIXED-|96|256000||gpu",
        ]
    )
    rows = helper.parse_sinfo_rows(lines)
    by_node = {row["node"]: row for row in rows}
    assert by_node["n1"]["state"] == "allocated"
    assert by_node["n1"]["state_flags"] == ["completing"]
    assert by_node["n1"]["unavailable"] is False
    assert by_node["n2"]["state"] == "allocated"
    assert by_node["n2"]["state_flags"] == ["completing"]
    assert by_node["n2"]["unavailable"] is False
    assert by_node["n3"]["state"] == "planned"
    assert by_node["n3"]["unavailable"] is False
    assert by_node["n4"]["state"] == "mixed"
    assert by_node["n4"]["state_flags"] == ["planned"]
    assert by_node["n4"]["unavailable"] is False
    assert all(row["partition_node_count"] == 4 for row in rows)
    projected = _validate_partition_records(rows)
    assert [row.node for row in projected] == ["n1", "n2", "n3", "n4"]

    env = await _service_with_rows(tmp_path / "slm-alloc-plus", rows)
    page = await env.service.inspect(
        env.snapshot,
        "A",
        "rosi",
        "partitions",
        queue="long",
        now=EPOCH,
    )
    assert page.unavailable is False
    assert page.zero_capacity is False
    summary = page.rows[0]
    assert summary["allocated_nodes"] == 2
    assert summary["idle_nodes"] == 1
    assert summary["mixed_nodes"] == 1
    assert summary["unavailable_nodes"] == 0
    assert summary["total_nodes"] == 4
    assert summary["configured_node_count"] == 4
