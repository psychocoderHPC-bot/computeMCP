# SPDX-FileCopyrightText: 2026 René Widera
#
# SPDX-License-Identifier: ISC
"""Regression test for the live-suite skip hook filtering by item path."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CONFTEST = REPO / "tests_live" / "conftest.py"
SKIP_REASON = "live stack tests require COMPUTEMCP_LIVE_CI=1 and a provisioned stack"


def _load_conftest():
    spec = importlib.util.spec_from_file_location("live_conftest_filter_test", CONFTEST)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class _Item:
    def __init__(self, path: Path):
        self.path = path
        self.markers = []

    def add_marker(self, marker):
        self.markers.append(marker)


def test_collection_hook_skips_only_live_tests(monkeypatch):
    saved_path = list(sys.path)
    try:
        module = _load_conftest()
        monkeypatch.setattr(module, "LIVE_CI", False)
        live_item = _Item(REPO / "tests_live" / "test_workflows.py")
        live_nested = _Item(REPO / "tests_live" / "sub" / "test_nested.py")
        unit_item = _Item(REPO / "tests" / "test_gateway.py")
        prefix_sibling = _Item(REPO / "tests_live_extra" / "test_other.py")

        module.pytest_collection_modifyitems(
            None, [live_item, live_nested, unit_item, prefix_sibling]
        )

        for item in (live_item, live_nested):
            assert len(item.markers) == 1
            mark = getattr(item.markers[0], "mark", item.markers[0])
            assert mark.kwargs["reason"] == SKIP_REASON
        assert unit_item.markers == []
        assert prefix_sibling.markers == []

        monkeypatch.setattr(module, "LIVE_CI", True)
        live_item.markers.clear()
        module.pytest_collection_modifyitems(None, [live_item, unit_item])
        assert live_item.markers == []
        assert unit_item.markers == []
    finally:
        sys.path[:] = saved_path
        sys.modules.pop("live_conftest_filter_test", None)
