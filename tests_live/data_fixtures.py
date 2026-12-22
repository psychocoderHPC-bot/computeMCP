# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Deterministic CI-owned directory fixtures for live data-grant tests.

The live stack provisions one neutral tree under ``/cmcp-live-data-<run-id>``.
It lives outside the route user's home, the workspace trees, the computeMCP
state/storage roots and Apptainer's default ``/tmp``/cwd binds, so a bind mount
is the only way the dataset becomes visible inside a container.  Host
permissions deliberately allow writing wherever the feature tests a read-only
mount (directories 0777, files 0666), proving that failure comes from the mount
mode instead of UNIX permission bits.

The module is standard-library only and is used both by
``scripts/ci/live_stack/provision.sh`` and by the live pytest suite to create
unique per-test subtrees with the same layout.
"""

from __future__ import annotations

import argparse
import grp
import os
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path

DATA_ROOT_PREFIX = "/cmcp-live-data-"

INPUT_DIR = "input"
OUTPUT_DIR = "output"
FOREIGN_DIR = "foreign"
UNGANTED_DIR = "ungranted"
ORDINARY_FILE = "ordinary-file.txt"
GROUP_RESEARCH_DIR = "group-research"
RELOCATED_DIR = "relocated"
HEADLESS_DIR = "headless"

INPUT_README = "cmcp-live-input\n"
INPUT_NESTED = "density=42\n"
OUTPUT_INITIAL = "cmcp-live-output-initial\n"
FOREIGN_SECRET = "cmcp-live-foreign-secret\n"
UNGANTED_SECRET = "cmcp-live-ungranted-secret\n"
ORDINARY_TEXT = "cmcp-live-ordinary-file\n"
GROUP_RESEARCH_TEXT = "cmcp-live-group-research\n"
RELOCATED_NOTE = "cmcp-live-relocated\n"

HEADLESS_SCRIPT = """#!/bin/sh
set -eu
marker="${CMCP_HEADLESS_MARKER:?}"
input_file="${CMCP_INPUT_FILE:?}"
{
    printf 'marker=%s\\n' "$marker"
    printf 'input=%s\\n' "$(cat "$input_file")"
    printf 'cwd=%s\\n' "$(pwd)"
} > result.txt
if [ -n "${CMCP_HEADLESS_WORKSPACE_FILE:-}" ]; then
    printf '%s\\n' "$marker" > "${CMCP_HEADLESS_WORKSPACE_FILE}"
fi
printf 'headless-ok:%s\\n' "$marker"
printf 'headless-err:%s\\n' "$marker" >&2
if [ -n "${CMCP_HEADLESS_EXIT:-}" ]; then
    exit "$CMCP_HEADLESS_EXIT"
fi
"""


@dataclass(frozen=True)
class DataTree:
    root: Path
    input: Path
    output: Path
    foreign: Path
    ungranted: Path
    ordinary_file: Path
    group_research: Path
    relocated: Path
    headless: Path

    @property
    def input_readme(self) -> Path:
        return self.input / "README.txt"

    @property
    def nested_file(self) -> Path:
        return self.input / "nested" / "density.dat"

    @property
    def relative_link(self) -> Path:
        return self.input / "relative-link.txt"

    @property
    def absolute_link(self) -> Path:
        return self.input / "absolute-link.txt"

    @property
    def external_link(self) -> Path:
        return self.input / "external-link.txt"

    @property
    def foreign_secret(self) -> Path:
        return self.foreign / "secret.txt"

    @property
    def ungranted_secret(self) -> Path:
        return self.ungranted / "secret.txt"

    @property
    def group_research_file(self) -> Path:
        return self.group_research / "README.txt"

    @property
    def relocated_note(self) -> Path:
        return self.relocated / "note.txt"

    @property
    def relocated_relative_link(self) -> Path:
        return self.relocated / "relative-link.txt"

    @property
    def relocated_absolute_link(self) -> Path:
        return self.relocated / "absolute-link.txt"

    @property
    def headless_script(self) -> Path:
        return self.headless / "analyze.sh"

    @property
    def input_marker(self) -> str:
        return f"CMCP_INPUT:{self.root}"

    @property
    def output_marker(self) -> str:
        return f"CMCP_OUTPUT:{self.root}"


def tree_from_root(root: Path) -> DataTree:
    root = Path(root)
    return DataTree(
        root=root,
        input=root / INPUT_DIR,
        output=root / OUTPUT_DIR,
        foreign=root / FOREIGN_DIR,
        ungranted=root / UNGANTED_DIR,
        ordinary_file=root / ORDINARY_FILE,
        group_research=root / GROUP_RESEARCH_DIR,
        relocated=root / RELOCATED_DIR,
        headless=root / HEADLESS_DIR,
    )


def _write_file(path: Path, text: str, mode: int) -> None:
    if path.is_symlink():
        path.unlink()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)


def _write_link(path: Path, target: str) -> None:
    if path.exists() or path.is_symlink():
        path.unlink()
    path.symlink_to(target)


def _make_dir(path: Path, mode: int) -> None:
    path.mkdir(parents=True, exist_ok=True)
    path.chmod(mode)


def create_fixtures(root: Path) -> DataTree:
    """Create (or deterministically refresh) the fixture layout under ``root``."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    root.chmod(0o755)
    tree = tree_from_root(root)

    # Regular fixture directories are world-writable so a failed write on an
    # ro bind proves mount enforcement rather than host UNIX permissions.
    for directory in (
        tree.input,
        tree.input / "nested",
        tree.output,
        tree.foreign,
        tree.ungranted,
        tree.relocated,
        tree.headless,
    ):
        _make_dir(directory, 0o777)

    # Group-owned research directory: owned by the route user's group with
    # group-writable (setgid) permissions and no world write.  It must be
    # accepted by grant validation despite being group-writable.
    _make_dir(tree.group_research, 0o2775)

    _write_file(tree.input / "README.txt", INPUT_README, 0o666)
    _write_file(tree.input / "nested" / "density.dat", INPUT_NESTED, 0o666)
    _write_link(tree.relative_link, "README.txt")
    _write_link(tree.absolute_link, str(tree.input / "README.txt"))
    _write_link(tree.external_link, str(tree.ungranted / "secret.txt"))

    _write_file(tree.output / "initial.txt", OUTPUT_INITIAL, 0o666)
    _write_file(tree.foreign_secret, FOREIGN_SECRET, 0o666)
    _write_file(tree.ungranted_secret, UNGANTED_SECRET, 0o666)
    _write_file(tree.ordinary_file, ORDINARY_TEXT, 0o666)
    _write_file(tree.group_research_file, GROUP_RESEARCH_TEXT, 0o664)

    _write_file(tree.relocated_note, RELOCATED_NOTE, 0o666)
    _write_link(tree.relocated_relative_link, "note.txt")
    _write_link(
        tree.relocated_absolute_link, str(tree.relocated / "note.txt")
    )

    _write_file(tree.headless_script, HEADLESS_SCRIPT, 0o777)
    return tree


def create_unique_tree(base_root: Path, label: str, *, suffix: str) -> DataTree:
    """Create one unique per-test subtree under the provisioned data root."""
    safe = "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in label)
    tree_root = Path(base_root) / f"{safe}-{suffix}"
    if tree_root.exists():
        shutil.rmtree(tree_root)
    tree_root.mkdir(mode=0o777, parents=True)
    return create_fixtures(tree_root)


def group_name_for_current_user() -> str:
    try:
        return grp.getgrgid(os.getgid()).gr_name
    except (KeyError, OSError):
        return ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("create", "verify"))
    parser.add_argument("--root", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.action == "create":
        create_fixtures(args.root)
        return 0
    tree = tree_from_root(args.root)
    expected = (
        tree.input_readme,
        tree.nested_file,
        tree.output / "initial.txt",
        tree.foreign_secret,
        tree.ungranted_secret,
        tree.ordinary_file,
        tree.group_research_file,
        tree.relocated_note,
        tree.headless_script,
    )
    missing = [str(path) for path in expected if not path.is_file()]
    if missing:
        print("missing data fixtures: " + ", ".join(missing), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
