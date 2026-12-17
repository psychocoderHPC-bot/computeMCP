# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Fixtures for the I1 integration acceptance suite.

All core helpers live in ``i1_helpers.py``; the global F1 fixtures
(``fake_slurm_env``, ``fake_clock``, ``file_barrier``, ``mux_harness``,
``recording_helper``) are provided by ``tests/conftest.py``.
"""

from __future__ import annotations

import sys
from pathlib import Path

_DIR = Path(__file__).resolve().parent
_TESTS = _DIR.parent
for entry in (_DIR, _TESTS):
    if str(entry) not in sys.path:
        sys.path.insert(0, str(entry))
