# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Regression tests for the mux micro-benchmark summary label."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
BENCH_MUX = REPO / "scripts" / "bench_mux.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("bench_mux_test", BENCH_MUX)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["bench_mux_test"] = module
    spec.loader.exec_module(module)
    return module


def test_summary_label_matches_raw_over_mux_value(monkeypatch, capsys):
    module = _load_module()
    report = {
        "results": [
            {
                "name": "raw-socketpair",
                "mib_per_second": 200.0,
                "latency_p50_us": 1.0,
                "latency_p95_us": 2.0,
            },
            {
                "name": "mux-framing",
                "mib_per_second": 100.0,
                "latency_p50_us": 1.0,
                "latency_p95_us": 2.0,
            },
        ],
        "mux_overhead_ratio": 2.0,
    }

    async def fake_run(args):
        return report

    monkeypatch.setattr(module, "run", fake_run)
    assert module.main([]) == 0
    out = capsys.readouterr().out
    assert "raw/mux throughput ratio: 2.000" in out
    assert "mux/raw throughput ratio" not in out
