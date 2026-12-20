# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared managed-binding, scheduler timestamp and accounting evidence tests."""

from __future__ import annotations

import dataclasses
import re
from types import SimpleNamespace

import pytest

from compute_mcp import jobs
from compute_mcp.jobs import (
    JobRecord,
    ManagedBindingError,
    ManagedBindingEvidence,
    ManagedBindingExpectation,
    accounting_active_observation_matches,
    accounting_cancelled_before_start,
    accounting_evidence_matches,
    accounting_interval_matches,
    accounting_timestamp_order,
    managed_binding_expectation,
    parse_scheduler_timestamp,
    verify_managed_binding_records,
    verify_managed_binding_row,
)


def _record(**overrides) -> JobRecord:
    job_id = overrides.pop("job_id", jobs.new_job_id())
    token = overrides.pop("correlation_token", None)
    identity = {
        "target": "site",
        "queue": "q1",
        "environment": "dev",
        "partition": "p1",
        "deployment_id": "site/queues/q1/environments/dev",
        "container_user": "developer",
        "root_mode": "fakeroot",
        "recipe_build_revision": "sha256:recipe",
        "host_key_sha256": None,
    }
    identity.update(overrides.pop("deployment_identity", {}))
    values = {
        "job_id": job_id,
        "request_id": "req-" + job_id,
        "owner_client_id": "A",
        "target": "site",
        "kind": "private",
        "schema_version": 3,
        "partition": "p1",
        "queue": "q1",
        "environment": "dev",
        "deployment_id": "site/queues/q1/environments/dev",
        "deployment_identity": identity,
        "recipe_build_revision": "sha256:recipe",
        "slurm_job_id": "42",
        "cluster": "cluster-1",
        "state": jobs.PENDING,
        "created_at": 1700000000.0,
        "submitted_at": 1700000005.0,
    }
    if token is not None:
        values["correlation_token"] = token
    values.update(overrides)
    return JobRecord(**values)


def _expectation(record: JobRecord, **overrides) -> ManagedBindingExpectation:
    values = {
        "managed_job_id": record.job_id,
        "target": record.target,
        "queue": record.queue,
        "environment": record.environment,
        "cluster": record.cluster,
        "scheduler_id": record.slurm_job_id,
        "partition": record.partition,
        "job_name": jobs.managed_job_name(record.job_id),
        "site_user": "agent",
    }
    values.update(overrides)
    return ManagedBindingExpectation(**values)


def test_job_name_token_is_short_canonical_deterministic_and_distinct():
    first = jobs.new_job_id()
    second = jobs.new_job_id()
    token = jobs.job_name_token(first)
    assert len(token) == 20
    assert re.fullmatch(r"[0-9a-f]{20}", token)
    name = jobs.managed_job_name(first)
    assert name == "computemcp-" + token
    assert len(name) == 31
    assert re.fullmatch(r"computemcp-[0-9a-f]{20}", name)
    assert jobs.job_name_token(first) == token
    assert jobs.managed_job_name(first) == name
    assert jobs.job_name_token(second) != token
    assert jobs.managed_job_name(second) != name


def _row(record: JobRecord, **overrides):
    row = {
        "source": "squeue",
        "scheduler_id": "42",
        "state": "RUNNING",
        "partition": "p1",
        "job_name": jobs.managed_job_name(record.job_id),
        "user": "agent",
        "comment": "arbitrary-ignored-comment",
        "cluster": "cluster-1",
    }
    row.update(overrides)
    return row


def test_managed_binding_expectation_validates_frozen_context_and_redacts_token():
    record = _record()
    target_config = SimpleNamespace(name="site", cluster_id="cluster-1", user="agent")
    expected = managed_binding_expectation(record, target_config=target_config)
    assert expected.managed_job_id == record.job_id
    assert expected.job_name == jobs.managed_job_name(record.job_id)
    assert expected.job_name_token == jobs.job_name_token(record.job_id)
    assert not hasattr(expected, "correlation_token")
    assert expected.cluster == "cluster-1"
    assert expected.site_user == "agent"
    assert expected.partition == "p1"
    assert expected.scheduler_id == "42"

    evidence = verify_managed_binding_row(expected, _row(record))
    assert isinstance(evidence, ManagedBindingEvidence)
    assert evidence.normalized_state == "RUNNING"
    assert evidence.source == "squeue"
    dumped = repr(dataclasses.asdict(evidence))
    assert "arbitrary-ignored-comment" not in dumped
    assert "comment" not in {field.name for field in dataclasses.fields(evidence)}
    assert "correlation_token" not in {
        field.name for field in dataclasses.fields(evidence)
    }
    # Arbitrary, empty, wrong or absent comments do not affect binding.
    for comment in (None, "", "wrong", record.correlation_token, "other"):
        row = _row(record)
        if comment is None:
            row.pop("comment", None)
        else:
            row["comment"] = comment
        assert verify_managed_binding_row(expected, row) is not None

    # Cluster may be carried by the authenticated route when the row omits it.
    row = _row(record)
    row.pop("cluster")
    assert verify_managed_binding_row(expected, row) is not None

    with pytest.raises(ManagedBindingError) as excinfo:
        managed_binding_expectation(
            record,
            target_config=SimpleNamespace(
                name="other-target", cluster_id="cluster-1", user="agent"
            ),
        )
    assert excinfo.value.code == "target_mismatch"
    with pytest.raises(ManagedBindingError) as excinfo:
        managed_binding_expectation(
            record,
            target_config=SimpleNamespace(
                name="site", cluster_id="other-cluster", user="agent"
            ),
        )
    assert excinfo.value.code == "cluster_mismatch"
    mismatched = _record(
        deployment_identity={"deployment_id": "site/queues/q1/environments/other"}
    )
    with pytest.raises(ManagedBindingError) as excinfo:
        managed_binding_expectation(mismatched)
    assert excinfo.value.code == "binding_mismatch"


def test_managed_binding_cluster_from_slurm_policy_and_row_mismatch():
    record = _record()
    target_config = SimpleNamespace(
        name="site",
        slurm_policy=SimpleNamespace(cluster_id="cluster-1"),
        user="agent",
    )
    expected = managed_binding_expectation(record, target_config=target_config)
    assert expected.cluster == "cluster-1"
    assert verify_managed_binding_row(expected, _row(record)) is not None
    # The row's cluster must agree with the cluster learned from the route
    # policy, not merely with the record when it is absent/forged.
    assert (
        verify_managed_binding_row(expected, _row(record, cluster="other-cluster"))
        is None
    )
    with pytest.raises(ManagedBindingError) as excinfo:
        managed_binding_expectation(
            _record(cluster="other-cluster"), target_config=target_config
        )
    assert excinfo.value.code == "cluster_mismatch"

    legacy_target = SimpleNamespace(
        name="site",
        slurm=SimpleNamespace(cluster_id="cluster-1"),
        user="agent",
    )
    legacy_expected = managed_binding_expectation(
        record, target_config=legacy_target
    )
    assert legacy_expected.cluster == "cluster-1"
    assert (
        verify_managed_binding_row(
            legacy_expected, _row(record, cluster="other-cluster")
        )
        is None
    )


@pytest.mark.parametrize(
    "mutation",
    [
        {"scheduler_id": "43"},
        {"scheduler_id": "42_1"},
        {"scheduler_id": "42_[1-9]"},
        {"partition": "gpu-long"},
        {"job_name": "computemcp-job-" + "0" * 32},
        {"job_name": "computemcp-" + "0" * 20},
        {"job_name": None},
        {"job_name": ""},
        {"managed_job_id": "job-" + "0" * 32},
        {"user": "other"},
        {"user": None},
        {"user": ""},
        {"cluster": "other-cluster"},
        {"state": ""},
        {"state": "   "},
        {"source": "inventory"},
    ],
)
def test_verify_managed_binding_row_rejects_mismatch(mutation):
    record = _record()
    expected = _expectation(record)
    row = _row(record)
    row.update(mutation)
    assert verify_managed_binding_row(expected, row) is None


def test_verify_managed_binding_row_accepts_accounting_projection():
    record = _record()
    expected = _expectation(record)
    row = {
        "source": "sacct",
        "scheduler_id": "42",
        "state": "CANCELLED by 1000",
        "partition": "p1",
        "account": "proj",
        "user": "agent",
        "job_name": jobs.managed_job_name(record.job_id),
        "comment": "",
        "cluster": "cluster-1",
        "submit": "2023-11-14T22:13:22+00:00",
        "start": "2023-11-14T22:13:30+00:00",
        "end": "2023-11-14T22:14:00+00:00",
    }
    evidence = verify_managed_binding_row(expected, row)
    assert evidence is not None
    assert evidence.source == "sacct"
    assert evidence.normalized_state == "CANCELLED"


def test_verify_managed_binding_records_unique_match_ignores_unrelated_arrays():
    record = _record()
    expected = _expectation(record)
    rows = [
        {
            "source": "squeue",
            "scheduler_id": "42_1",
            "state": "RUNNING",
            "partition": "p1",
            "job_name": "someone-else",
            "user": "agent",
            "comment": "cmcp-other",
        },
        {
            "source": "squeue",
            "scheduler_id": "42_[1-9]",
            "state": "PENDING",
            "partition": "p1",
            "job_name": "unrelated",
            "user": "agent",
            "comment": "cmcp-other",
        },
        _row(record),
    ]
    evidence = verify_managed_binding_records(expected, rows)
    assert evidence is not None
    assert evidence.scheduler_id == "42"

    # A row that claims the managed name/token with an array/step id is
    # ambiguous and fails closed.
    ambiguous = _row(record, scheduler_id="42_[1-9]")
    assert verify_managed_binding_records(expected, [ambiguous]) is None
    # A row on the expected id with foreign metadata is a mismatch, not an
    # unrelated row to ignore.
    foreign = _row(record, job_name="computemcp-someone-else")
    assert verify_managed_binding_records(expected, [foreign]) is None
    # Duplicate contradictory rows never resolve.
    duplicate = [_row(record, state="PENDING"), _row(record, state="RUNNING")]
    assert verify_managed_binding_records(expected, duplicate) is None
    assert verify_managed_binding_records(expected, []) is None


def test_parse_scheduler_timestamp_explicit_timezone_epoch_and_dst():
    assert parse_scheduler_timestamp(1700000000) == 1700000000.0
    assert parse_scheduler_timestamp(1700000000.25) == 1700000000.25
    assert parse_scheduler_timestamp("1700000000") == 1700000000.0
    assert parse_scheduler_timestamp("2023-11-14T22:13:20Z") == 1700000000.0
    assert parse_scheduler_timestamp("2023-11-14T22:13:20+00:00") == 1700000000.0
    # A UTC-05 site row ten seconds later parses to the same instant as UTC.
    assert parse_scheduler_timestamp("2023-11-14T17:13:30-05:00") == 1700000010.0
    assert parse_scheduler_timestamp("2023-11-15T03:43:20+05:30") == 1700000000.0
    fractional = parse_scheduler_timestamp("2023-11-14T22:13:20.123456Z")
    assert fractional == pytest.approx(1700000000.123456, abs=1e-6)

    # DST boundary with explicit offsets: the skipped local hour is not
    # guessed; each offset normalizes to its exact UTC instant.
    assert parse_scheduler_timestamp("2024-03-10T01:30:00-05:00") == (
        parse_scheduler_timestamp("2024-03-10T06:30:00Z")
    )
    assert parse_scheduler_timestamp("2024-03-10T03:30:00-04:00") == (
        parse_scheduler_timestamp("2024-03-10T07:30:00Z")
    )
    assert (
        parse_scheduler_timestamp("2024-11-03T01:30:00-05:00")
        - parse_scheduler_timestamp("2024-11-03T01:30:00-04:00")
    ) == pytest.approx(3600.0)

    # Zone-less/unknown/unparseable text is never guessed as UTC.
    for value in (
        None,
        "",
        "   ",
        "Unknown",
        "UNKNOWN",
        "N/A",
        "2023-11-14T22:13:20",
        "2023-11-14 17:13:20",
        "2023-11-14",
        "not-a-time",
        True,
        float("nan"),
    ):
        assert parse_scheduler_timestamp(value) is None


def _accounting_row(record: JobRecord, **overrides):
    row = {
        "source": "sacct",
        "scheduler_id": "42",
        "state": "COMPLETED",
        "partition": "p1",
        "account": "proj",
        "user": "agent",
        "job_name": jobs.managed_job_name(record.job_id),
        "comment": "",
        "cluster": "cluster-1",
        "submit": "2023-11-14T22:13:22+00:00",
        "start": "2023-11-14T22:13:30+00:00",
        "end": "2023-11-14T22:14:00+00:00",
    }
    row.update(overrides)
    return row


def test_accounting_evidence_matches_unknown_not_affirmative_and_bounds():
    record = _record()
    expected = _expectation(record)
    row = _accounting_row(record)
    evidence = verify_managed_binding_row(expected, row)
    assert accounting_evidence_matches(record, evidence, row, expected=expected)

    # Same valid instant rendered by a UTC-05 site is still accepted.
    non_utc = _accounting_row(record, start="2023-11-14T17:13:30-05:00")
    evidence_non_utc = verify_managed_binding_row(expected, non_utc)
    assert accounting_evidence_matches(
        record, evidence_non_utc, non_utc, expected=expected
    )

    # Missing/unparseable times are unknown, never affirmative.
    for overrides in (
        {"start": "Unknown", "end": "Unknown"},
        {"start": "Unknown"},
        {"end": "Unknown"},
        {"submit": "Unknown"},
        {"submit": None},
        {"end": None},
        {"start": "2023-11-14T22:13:20"},  # zone-less
    ):
        bad = _accounting_row(record, **overrides)
        evidence_bad = verify_managed_binding_row(expected, bad)
        if evidence_bad is None:
            assert not accounting_evidence_matches(
                record, None, bad, expected=expected
            )
        else:
            assert not accounting_evidence_matches(
                record, evidence_bad, bad, expected=expected
            ), overrides

    # Ordering and interval violations fail closed (stale/reused id).
    for overrides in (
        {"start": "2023-11-14T22:14:10+00:00"},  # start after end
        {"submit": "2023-11-14T22:14:10+00:00"},  # submit after start/end
        {
            "submit": "2022-11-14T22:13:22+00:00",
            "start": "2022-11-14T22:13:30+00:00",
            "end": "2022-11-14T22:14:00+00:00",
        },
    ):
        bad = _accounting_row(record, **overrides)
        evidence_bad = verify_managed_binding_row(expected, bad)
        assert not accounting_evidence_matches(
            record, evidence_bad, bad, expected=expected
        )

    # Foreign identity or a non-accounting source is not evidence.
    for overrides in (
        {"comment": "wrong-but-ignored", "start": "Unknown"},
        {"job_name": "computemcp-job-deadbeef"},
        {"source": "squeue"},
        {"user": "other"},
    ):
        bad = _accounting_row(record, **overrides)
        evidence_bad = verify_managed_binding_row(expected, bad)
        if evidence_bad is not None:
            assert not accounting_evidence_matches(
                record, evidence_bad, bad, expected=expected
            ), overrides

    # Cancelled before start is accepted only for a definitive cancel state
    # with identity, submit/end and valid bounds.
    cancelled = _accounting_row(
        record,
        state="CANCELLED by 1000",
        start="Unknown",
        end="2023-11-14T22:13:40+00:00",
    )
    evidence_cancelled = verify_managed_binding_row(expected, cancelled)
    assert accounting_cancelled_before_start("CANCELLED by 1000") is True
    assert accounting_cancelled_before_start("REVOKED") is True
    assert accounting_evidence_matches(
        record, evidence_cancelled, cancelled, expected=expected
    )
    not_cancelled = _accounting_row(
        record, state="COMPLETED", start="Unknown"
    )
    evidence_not_cancelled = verify_managed_binding_row(expected, not_cancelled)
    assert not accounting_evidence_matches(
        record, evidence_not_cancelled, not_cancelled, expected=expected
    )

    # Helper-level order/interval checks with explicit tolerance.
    assert accounting_timestamp_order(10.0, 20.0, 30.0)
    assert not accounting_timestamp_order(10.0, 40.0, 30.0)
    assert accounting_timestamp_order(
        10.0, None, 30.0, cancelled_before_start=True
    )
    assert not accounting_timestamp_order(
        10.0, None, 30.0, cancelled_before_start=False
    )
    assert accounting_interval_matches(
        record, 1700000002.0, 1700000010.0, 1700000040.0, now=1700000100.0
    )
    assert not accounting_interval_matches(
        record, 1699990000.0, 1699990001.0, 1699990002.0, now=1700000100.0
    )


def test_accounting_active_observation_matches_and_terminal_strictness():
    record = _record()
    expected = _expectation(record)
    now = 1700000100.0

    # Active rows are verified nonterminal observations, never terminal proof.
    running = _accounting_row(record, state="RUNNING", end="Unknown")
    evidence_running = verify_managed_binding_row(expected, running)
    assert accounting_active_observation_matches(
        record, evidence_running, running, expected=expected, now=now
    )
    assert not accounting_evidence_matches(
        record, evidence_running, running, expected=expected, now=now
    )
    pending = _accounting_row(
        record, state="PENDING", start="Unknown", end="Unknown"
    )
    evidence_pending = verify_managed_binding_row(expected, pending)
    assert accounting_active_observation_matches(
        record, evidence_pending, pending, expected=expected, now=now
    )
    assert not accounting_evidence_matches(
        record, evidence_pending, pending, expected=expected, now=now
    )
    commented = _accounting_row(
        record, state="RUNNING", end=None, comment="ignored-comment"
    )
    assert accounting_active_observation_matches(
        record,
        verify_managed_binding_row(expected, commented),
        commented,
        expected=expected,
        now=now,
    )
    non_utc = _accounting_row(
        record, state="RUNNING", end="Unknown",
        start="2023-11-14T17:13:30-05:00",
    )
    assert accounting_active_observation_matches(
        record,
        verify_managed_binding_row(expected, non_utc),
        non_utc,
        expected=expected,
        now=now,
    )

    # Terminal rows require a valid end and remain non-active observations.
    terminal_row = _accounting_row(record)
    evidence_terminal = verify_managed_binding_row(expected, terminal_row)
    assert accounting_evidence_matches(
        record, evidence_terminal, terminal_row, expected=expected, now=now
    )
    assert not accounting_active_observation_matches(
        record, evidence_terminal, terminal_row, expected=expected, now=now
    )

    # Durable terminal records reject active rows and keep strict terminal proof.
    terminal_record = _record(state=jobs.TERMINAL, terminal_at=1700000045.0)
    expected_terminal = _expectation(terminal_record)
    terminal_running = _accounting_row(
        terminal_record, state="RUNNING", end="Unknown"
    )
    assert not accounting_active_observation_matches(
        terminal_record,
        verify_managed_binding_row(expected_terminal, terminal_running),
        terminal_running,
        expected=expected_terminal,
        now=now,
    )
    terminal_completed = _accounting_row(terminal_record)
    evidence_terminal_completed = verify_managed_binding_row(
        expected_terminal, terminal_completed
    )
    assert accounting_evidence_matches(
        terminal_record,
        evidence_terminal_completed,
        terminal_completed,
        expected=expected_terminal,
        now=now,
    )
    assert not accounting_active_observation_matches(
        terminal_record,
        evidence_terminal_completed,
        terminal_completed,
        expected=expected_terminal,
        now=now,
    )
    inconsistent_record = _record(state=jobs.TERMINAL)
    inconsistent_running = _accounting_row(
        inconsistent_record, state="RUNNING", end=None
    )
    assert not accounting_active_observation_matches(
        inconsistent_record,
        verify_managed_binding_row(
            _expectation(inconsistent_record), inconsistent_running
        ),
        inconsistent_running,
        expected=_expectation(inconsistent_record),
        now=now,
    )

    # Active rows reject concrete end, nonterminal-unknown/running-without-start,
    # and missing/unparseable submit.
    for overrides in (
        {"state": "RUNNING", "end": "2023-11-14T22:14:00+00:00"},
        {"state": "RUNNING", "start": "Unknown", "end": "Unknown"},
        {"state": "MYSTERY_STATE", "end": None},
        {"state": "RUNNING", "submit": "Unknown", "end": None},
        {"state": "RUNNING", "submit": None, "end": None},
    ):
        bad = _accounting_row(record, **overrides)
        evidence_bad = verify_managed_binding_row(expected, bad)
        assert not accounting_active_observation_matches(
            record, evidence_bad, bad, expected=expected, now=now
        ), overrides

    # Timing bounds use the record admission/submit interval and current time.
    for overrides, case_now in (
        (
            {
                "state": "RUNNING",
                "end": None,
                "submit": "2022-11-14T22:13:22+00:00",
                "start": "2022-11-14T22:13:30+00:00",
            },
            now,
        ),
        (
            {
                "state": "RUNNING",
                "end": None,
                "submit": "2023-11-14T22:20:00+00:00",
                "start": "2023-11-14T22:20:10+00:00",
            },
            1700001000.0,
        ),
        (
            {
                "state": "RUNNING",
                "end": None,
                "start": "2023-11-14T23:00:00+00:00",
            },
            now,
        ),
        (
            {
                "state": "RUNNING",
                "end": None,
                "start": "2023-11-14T22:12:00+00:00",
            },
            now,
        ),
        (
            {
                "state": "RUNNING",
                "end": None,
                "start": "2023-11-14T21:00:00+00:00",
            },
            now,
        ),
    ):
        bad = _accounting_row(record, **overrides)
        evidence_bad = verify_managed_binding_row(expected, bad)
        assert not accounting_active_observation_matches(
            record, evidence_bad, bad, expected=expected, now=case_now
        ), overrides

    # Identity and source mismatches fail closed.
    for overrides in (
        {"state": "RUNNING", "end": None, "job_name": "computemcp-job-other"},
        {"state": "RUNNING", "end": None, "partition": "p2"},
        {"state": "RUNNING", "end": None, "user": "other"},
        {"state": "RUNNING", "end": None, "cluster": "cluster-2"},
        {"state": "RUNNING", "end": None, "source": "squeue"},
        {"state": "RUNNING", "end": None, "scheduler_id": "43"},
    ):
        bad = _accounting_row(record, **overrides)
        evidence_bad = verify_managed_binding_row(expected, bad)
        if evidence_bad is not None:
            assert not accounting_active_observation_matches(
                record, evidence_bad, bad, expected=expected, now=now
            ), overrides


def test_verify_requires_job_name_even_with_managed_hint_and_ignores_accounting_comment():
    record = _record()
    expected = _expectation(record)
    row = _row(record, managed_job_id=record.job_id)
    row.pop("job_name", None)
    assert verify_managed_binding_row(expected, row) is None
    row["job_name"] = jobs.managed_job_name(record.job_id)
    assert verify_managed_binding_row(expected, row) is not None

    accounting = _accounting_row(
        record,
        comment="arbitrary-wrong-comment",
        job_name=jobs.managed_job_name(record.job_id),
    )
    evidence = verify_managed_binding_row(expected, accounting)
    assert evidence is not None
    assert accounting_evidence_matches(
        record, evidence, accounting, expected=expected
    )
