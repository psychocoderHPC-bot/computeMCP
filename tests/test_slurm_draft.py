# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Scheduler-test estimate sanitization and SchedulerTestResult bound tests.

Legacy v1 policy draft orchestration tests were removed with the v1 policy
schema; config v2 draft orchestration is covered by test_slurm_draft_v2.py.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from compute_mcp.slurm_draft import (
    SchedulerTestResult,
    _MAX_ESTIMATED_START_EPOCH,
    _classify_diagnostic,
    _is_gpu_representation_rejection,
    _map_remote_result,
    _sanitize_diagnostics,
    _test_result_evidence,
)

OBSERVED = "2023-11-14T22:13:20Z"


def test_estimated_start_epoch_bounds_and_warning_diagnostics():
    def sanitize(
        value,
        *,
        estimate_status="parsed",
        diagnostics=(),
        include_status=True,
        include_start=True,
    ):
        record = {
            "submitted": False,
            "test_only": True,
            "exit_status": 0,
            "diagnostics": list(diagnostics),
        }
        if include_start:
            record["estimated_start"] = value
        if include_status:
            record["estimate_status"] = estimate_status
        result = SimpleNamespace(
            status="ok",
            code="test_passed",
            records=(record,),
        )
        return _sanitize_diagnostics(
            result, plan_digest="sha256:" + "0" * 64
        )

    # Realistic current-era epoch is preserved, not rejected or clamped.
    entries, estimate, status = sanitize(1797508800)
    assert estimate == 1797508800
    assert status == "parsed"
    assert entries == ()

    # Inclusive documented 32-bit epoch boundaries are preserved.
    assert sanitize(0)[1:] == (0, "parsed")
    assert sanitize(_MAX_ESTIMATED_START_EPOCH)[1:] == (
        _MAX_ESTIMATED_START_EPOCH,
        "parsed",
    )

    # Booleans, negatives, non-integers and overflowing epochs fail closed.
    for invalid in (
        None,
        True,
        False,
        -1,
        _MAX_ESTIMATED_START_EPOCH + 1,
        2**63,
        1797508800.0,
        "1797508800",
        [1797508800],
    ):
        entries, estimate, status = sanitize(invalid)
        assert estimate is None
        assert status == "unparseable"
        assert entries == ()

    # Absent/unparseable estimate statuses never fabricate an epoch and keep
    # their distinct propagation token.
    assert sanitize(None, estimate_status="absent") == (
        (),
        None,
        "absent",
    )
    assert sanitize(None, estimate_status="unparseable") == (
        (),
        None,
        "unparseable",
    )
    # Legacy records missing the field normalize to explicit unknown rather
    # than silently pretending the estimate was parsed.
    assert sanitize(1797508800, include_status=False) == (
        (),
        1797508800,
        "unknown",
    )
    assert sanitize(None, include_start=False, include_status=False) == (
        (),
        None,
        "unknown",
    )
    # Unrecognized status strings never leak into sanitized output.
    bogus = "parsed\nraw-untrusted-token"
    entries, estimate, status = sanitize(None, estimate_status=bogus)
    assert (entries, estimate, status) == ((), None, "unknown")
    assert "raw-untrusted-token" not in json.dumps([entries, estimate, status])

    # Sanitized stderr warnings become stable category codes without leaking
    # raw scheduler text; estimate and diagnostic semantics stay intact.
    entries, estimate, status = sanitize(
        1797508800,
        diagnostics=(
            "sbatch: warning: test-only wrapper notice",
            "invalid partition batch-x",
        ),
    )
    assert estimate == 1797508800
    assert status == "parsed"
    payload = [dict(entry) for entry in entries]
    assert payload == [
        {"code": "scheduler_warning"},
        {"code": "invalid_partition"},
    ]
    assert "test-only wrapper notice" not in json.dumps(payload)


def test_scheduler_test_result_estimated_start_bound():
    for invalid in (
        True,
        False,
        -1,
        _MAX_ESTIMATED_START_EPOCH + 1,
        1.0,
        "1",
    ):
        with pytest.raises(ValueError):
            SchedulerTestResult(
                status="passed",
                policy_valid=True,
                tested_at=OBSERVED,
                plan_digest="sha256:" + "0" * 64,
                estimated_start=invalid,
            )
    for valid in (None, 0, 1797508800, _MAX_ESTIMATED_START_EPOCH):
        result = SchedulerTestResult(
            status="passed",
            policy_valid=True,
            tested_at=OBSERVED,
            plan_digest="sha256:" + "0" * 64,
            estimated_start=valid,
        )
        assert result.to_dict()["estimated_start"] == valid
        assert result.estimate_status == "unknown"
        assert result.to_dict()["estimate_status"] == "unknown"
        assert result.tested_at == OBSERVED

    # Validated estimate_status accepts the closed vocabulary and rejects
    # inconsistent combinations or arbitrary text.
    parsed = SchedulerTestResult(
        status="passed",
        policy_valid=True,
        tested_at=OBSERVED,
        plan_digest="sha256:" + "0" * 64,
        estimated_start=1797508800,
        estimate_status="parsed",
    )
    assert parsed.to_dict()["estimate_status"] == "parsed"
    for valid_status in ("absent", "unparseable"):
        result = SchedulerTestResult(
            status="passed",
            policy_valid=True,
            tested_at=OBSERVED,
            plan_digest="sha256:" + "0" * 64,
            estimate_status=valid_status,
        )
        assert result.to_dict()["estimate_status"] == valid_status
        with pytest.raises(ValueError):
            SchedulerTestResult(
                status="passed",
                policy_valid=True,
                tested_at=OBSERVED,
                plan_digest="sha256:" + "0" * 64,
                estimated_start=1,
                estimate_status=valid_status,
            )
    with pytest.raises(ValueError):
        SchedulerTestResult(
            status="passed",
            policy_valid=True,
            tested_at=OBSERVED,
            plan_digest="sha256:" + "0" * 64,
            estimate_status="parsed",
        )
    for invalid_status in ("", "maybe", "parsed\nRAW", "PARSED", 1):
        with pytest.raises(ValueError):
            SchedulerTestResult(
                status="passed",
                policy_valid=True,
                tested_at=OBSERVED,
                plan_digest="sha256:" + "0" * 64,
                estimate_status=invalid_status,
            )


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        (
            "sbatch: Job 4242 to start at 2026-12-17T12:00:00 "
            "in partition gpu-v100-int",
            None,
        ),
        (
            "sbatch: Job 4242 to start at 2026-12-17T12:00:00 "
            "in partition gpu-h100",
            None,
        ),
        (
            "sbatch: Job 4242 to start at 2026-12-17T12:00:00 "
            "in partition gpu-invalid",
            None,
        ),
        ("gpu-v100-int", None),
        (
            "sbatch: warning: test-only wrapper notice "
            "in partition gpu-v100-int",
            "scheduler_warning",
        ),
        (
            "sbatch: error: Invalid partition gpu-v100-int",
            "invalid_partition",
        ),
        (
            "sbatch: error: Invalid generic resource (gres) specification",
            "unsupported_gres",
        ),
        ("unsupported gres gpu:a100:2", "unsupported_gres"),
        (
            "sbatch: error: Invalid --gpus-per-node option",
            "unsupported_gres",
        ),
        ("sbatch: error: Invalid gres specification", "unsupported_gres"),
        ("sbatch: error: Invalid account", "invalid_account"),
        ("sbatch: error: Invalid qos specification", "invalid_qos"),
        ("sbatch: error: Invalid memory specification", "invalid_memory"),
        (
            "sbatch: error: Invalid --cpus-per-task",
            "invalid_cpu",
        ),
        ("sbatch: error: Invalid time limit", "time_limit"),
        ("sbatch: error: Invalid partition batch-x", "invalid_partition"),
    ],
)
def test_diagnostic_classification_ignores_gpu_partition_names(
    line, expected
):
    assert _classify_diagnostic(line) == expected


def test_passed_gpu_test_only_estimate_has_no_diagnostics_or_switch():
    plan_digest = "sha256:" + "0" * 64
    estimate_line = (
        "sbatch: Job 4242 to start at 2026-12-17T12:00:00 "
        "in partition gpu-v100-int"
    )
    result = SimpleNamespace(
        status="ok",
        code="test_passed",
        parser_version="sbatch-delimited-v1",
        records=(
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0,
                "diagnostics": [estimate_line],
                "estimated_start": 1797508800,
                "estimate_status": "parsed",
            },
        ),
    )
    mapped = _map_remote_result(
        result,
        plan_digest=plan_digest,
        now=1797508800.0,
        expected_parser_version="sbatch-delimited-v1",
    )
    assert mapped.status == "passed"
    assert mapped.diagnostics == ()
    assert mapped.estimated_start == 1797508800
    assert mapped.estimate_status == "parsed"
    evidence = _test_result_evidence(mapped)
    assert not _is_gpu_representation_rejection(evidence)
    # Legacy stored evidence from the buggy revision must not switch either.
    assert not _is_gpu_representation_rejection(
        {
            "status": "passed",
            "policy_valid": True,
            "code": "unsupported_gres",
            "diagnostics": [{"code": "unsupported_gres"}],
        }
    )
    for non_rejected in ("inconclusive", "unsupported"):
        assert not _is_gpu_representation_rejection(
            {
                "status": non_rejected,
                "diagnostics": [{"code": "unsupported_gres"}],
            }
        )


def test_real_gres_rejection_detection_and_failed_diagnostics():
    plan_digest = "sha256:" + "0" * 64
    result = SimpleNamespace(
        status="rejected",
        code="scheduler_rejected",
        parser_version="sbatch-delimited-v1",
        records=(
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 1,
                "diagnostics": [
                    "sbatch: error: Invalid generic resource "
                    "(gres) specification",
                    None,
                    42,
                ],
            },
        ),
    )
    mapped = _map_remote_result(
        result,
        plan_digest=plan_digest,
        now=1797508800.0,
        expected_parser_version="sbatch-delimited-v1",
    )
    assert mapped.status == "rejected"
    payload = [dict(entry) for entry in mapped.diagnostics]
    assert {"code": "scheduler_rejected"} in payload
    assert {"code": "unsupported_gres"} in payload
    assert {"exit_status": "1"} in payload
    evidence = _test_result_evidence(mapped)
    assert _is_gpu_representation_rejection(evidence)
    assert _is_gpu_representation_rejection(
        {
            "status": "rejected",
            "code": "unsupported_gres",
            "diagnostics": [{"code": "unsupported_gres"}],
        }
    )
    assert not _is_gpu_representation_rejection(
        {
            "status": "rejected",
            "code": "scheduler_rejected",
            "diagnostics": [{"code": "scheduler_rejected"}],
        }
    )
    assert not _is_gpu_representation_rejection(
        {
            "status": "rejected",
            "code": "invalid_partition",
            "diagnostics": [{"code": "invalid_partition"}],
        }
    )
    assert not _is_gpu_representation_rejection(None)
