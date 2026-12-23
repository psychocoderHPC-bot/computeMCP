# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Fixtures for the live-stack CI tests.

Tests are collected but marked skipped by the suite conftest unless
COMPUTEMCP_LIVE_CI=1. When live CI is enabled, a missing provisioned stack is a
hard failure (never a silent skip).
"""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import pytest

_DIR = Path(__file__).resolve().parent
if str(_DIR) not in sys.path:
    sys.path.insert(0, str(_DIR))

from data_fixtures import (  # noqa: E402
    DataTree,
    create_unique_tree,
    default_foreign_owner,
)
from live_helpers import LiveHttp, LiveStack  # noqa: E402

LIVE_CI = os.environ.get("COMPUTEMCP_LIVE_CI") == "1"


def pytest_collection_modifyitems(config, items):
    if LIVE_CI:
        return
    skip = pytest.mark.skip(
        reason="live stack tests require COMPUTEMCP_LIVE_CI=1 and a provisioned stack"
    )
    live_dir = _DIR.resolve()
    for item in items:
        item_path = Path(str(item.path)).resolve()
        if live_dir in item_path.parents:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def ctx() -> LiveStack:
    if not LIVE_CI:
        pytest.skip("live stack tests require COMPUTEMCP_LIVE_CI=1")
    try:
        return LiveStack.from_env()
    except RuntimeError as exc:
        pytest.fail(str(exc), pytrace=False)


@pytest.fixture
async def http() -> LiveHttp:
    client = LiveHttp(os.environ["COMPUTEMCP_LIVE_GATEWAY"])
    await client.start()
    try:
        yield client
    finally:
        await client.close()


@pytest.fixture
def data_tree(ctx: LiveStack, request: pytest.FixtureRequest) -> DataTree:
    if not LIVE_CI:
        pytest.skip("live stack tests require COMPUTEMCP_LIVE_CI=1")
    return create_unique_tree(
        ctx.data_root,
        request.node.name,
        suffix=uuid.uuid4().hex[:8],
        foreign_owner=default_foreign_owner(),
    )
