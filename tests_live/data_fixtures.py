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
mode instead of UNIX permission bits.  The tree also includes permissive
non-setgid group/world-writable and symlinked ancestors plus another-user-owned
source directories accessible to the route account to pin the final-directory
policy and prevent ancestor restriction regressions.

The module is standard-library only and is used both by
``scripts/ci/live_stack/provision.sh`` and by the live pytest suite to create
unique per-test subtrees with the same layout.
"""

from __future__ import annotations

import argparse
import grp
import os
import shutil
import subprocess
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
PERMISSIVE_WORLD_PARENT = "permissive-world-parent"
PERMISSIVE_WORLD_DIR = "permissive-world-research"
PERMISSIVE_GROUP_PARENT = "permissive-group-parent"
PERMISSIVE_GROUP_DIR = "permissive-group-research"
FOREIGN_OWNED_PARENT = "foreign-owned-parent"
FOREIGN_OWNED_DIR = "foreign-owned-research"
SYMLINK_REAL_PARENT = "symlink-real-parent"
SYMLINK_PARENT = "symlink-parent"
SYMLINK_RESEARCH_DIR = "symlinked-research"
RELOCATED_DIR = "relocated"
HEADLESS_DIR = "headless"

FOREIGN_OWNER_UID = 65534
FOREIGN_OWNER_GID = 65534

INPUT_README = "cmcp-live-input\n"
INPUT_NESTED = "density=42\n"
OUTPUT_INITIAL = "cmcp-live-output-initial\n"
FOREIGN_SECRET = "cmcp-live-foreign-secret\n"
UNGANTED_SECRET = "cmcp-live-ungranted-secret\n"
ORDINARY_TEXT = "cmcp-live-ordinary-file\n"
GROUP_RESEARCH_TEXT = "cmcp-live-group-research\n"
PERMISSIVE_WORLD_TEXT = "cmcp-live-permissive-world\n"
PERMISSIVE_GROUP_TEXT = "cmcp-live-permissive-group\n"
FOREIGN_OWNED_TEXT = "cmcp-live-foreign-owned\n"
SYMLINKED_RESEARCH_TEXT = "cmcp-live-symlinked-research\n"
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
    permissive_world_parent: Path
    permissive_world_research: Path
    permissive_group_parent: Path
    permissive_group_research: Path
    foreign_owned_parent: Path
    foreign_owned_research: Path
    symlink_real_parent: Path
    symlink_parent: Path
    symlinked_research: Path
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
    def permissive_world_file(self) -> Path:
        return self.permissive_world_research / "README.txt"

    @property
    def permissive_group_file(self) -> Path:
        return self.permissive_group_research / "README.txt"

    @property
    def foreign_owned_file(self) -> Path:
        return self.foreign_owned_research / "README.txt"

    @property
    def symlinked_research_canonical(self) -> Path:
        return self.symlink_real_parent / SYMLINK_RESEARCH_DIR

    @property
    def symlinked_research_file(self) -> Path:
        return self.symlink_real_parent / SYMLINK_RESEARCH_DIR / "README.txt"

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
        permissive_world_parent=root / PERMISSIVE_WORLD_PARENT,
        permissive_world_research=root / PERMISSIVE_WORLD_PARENT / PERMISSIVE_WORLD_DIR,
        permissive_group_parent=root / PERMISSIVE_GROUP_PARENT,
        permissive_group_research=root / PERMISSIVE_GROUP_PARENT / PERMISSIVE_GROUP_DIR,
        foreign_owned_parent=root / FOREIGN_OWNED_PARENT,
        foreign_owned_research=root / FOREIGN_OWNED_PARENT / FOREIGN_OWNED_DIR,
        symlink_real_parent=root / SYMLINK_REAL_PARENT,
        symlink_parent=root / SYMLINK_PARENT,
        symlinked_research=root / SYMLINK_PARENT / SYMLINK_RESEARCH_DIR,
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


def default_foreign_owner() -> tuple[int, int]:
    """Return another uid/gid suitable for foreign-owned live fixtures."""
    uid = FOREIGN_OWNER_UID if os.geteuid() != FOREIGN_OWNER_UID else 0
    gid = FOREIGN_OWNER_GID if os.getegid() != FOREIGN_OWNER_GID else 0
    return uid, gid


def _chown_to_foreign(path: Path, owner: tuple[int, int]) -> None:
    uid, gid = owner
    if os.geteuid() == 0:
        os.chown(path, uid, gid)
        return
    result = subprocess.run(
        ["sudo", "-n", "chown", "-h", "%d:%d" % (uid, gid), str(path)],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            "cannot chown %s to %d:%d: %s"
            % (path, uid, gid, result.stderr.strip())
        )


def create_fixtures(
    root: Path, *, foreign_owner: tuple[int, int] | None = None
) -> DataTree:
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

    # Permissive non-setgid ancestors (world-writable and group-writable) must
    # not block valid final research directories on shared HPC storage.
    _make_dir(tree.permissive_world_parent, 0o777)
    _make_dir(tree.permissive_world_research, 0o755)
    _make_dir(tree.permissive_group_parent, 0o775)
    _make_dir(tree.permissive_group_research, 0o755)

    # Final directory and its ancestor owned by another uid, accessible to the
    # route account through the directory modes.
    _make_dir(tree.foreign_owned_parent, 0o777)
    _make_dir(tree.foreign_owned_research, 0o777)

    # A source reached through a symlinked ancestor; approval resolves and
    # stores the canonical path while the symlink itself must not be rejected.
    _make_dir(tree.symlink_real_parent, 0o775)
    _make_dir(tree.symlinked_research_canonical, 0o755)
    _write_link(tree.symlink_parent, SYMLINK_REAL_PARENT)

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
    _write_file(
        tree.permissive_world_file, PERMISSIVE_WORLD_TEXT, 0o666
    )
    _write_file(
        tree.permissive_group_file, PERMISSIVE_GROUP_TEXT, 0o666
    )
    _write_file(tree.foreign_owned_file, FOREIGN_OWNED_TEXT, 0o666)
    _write_file(
        tree.symlinked_research_file, SYMLINKED_RESEARCH_TEXT, 0o666
    )
    if foreign_owner is not None:
        for path in (
            tree.foreign_owned_parent,
            tree.foreign_owned_research,
            tree.foreign_owned_file,
        ):
            _chown_to_foreign(path, foreign_owner)

    _write_file(tree.relocated_note, RELOCATED_NOTE, 0o666)
    _write_link(tree.relocated_relative_link, "note.txt")
    _write_link(
        tree.relocated_absolute_link, str(tree.relocated / "note.txt")
    )

    _write_file(tree.headless_script, HEADLESS_SCRIPT, 0o777)
    return tree


def create_unique_tree(
    base_root: Path,
    label: str,
    *,
    suffix: str,
    foreign_owner: tuple[int, int] | None = None,
) -> DataTree:
    """Create one unique per-test subtree under the provisioned data root."""
    safe = "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in label)
    tree_root = Path(base_root) / f"{safe}-{suffix}"
    if tree_root.exists():
        shutil.rmtree(tree_root)
    tree_root.mkdir(mode=0o777, parents=True)
    return create_fixtures(tree_root, foreign_owner=foreign_owner)


def group_name_for_current_user() -> str:
    try:
        return grp.getgrgid(os.getgid()).gr_name
    except (KeyError, OSError):
        return ""


def _parse_foreign_owner(value: str | None) -> tuple[int, int] | None:
    if value is None:
        return None
    try:
        uid_text, gid_text = value.split(":", 1)
        return int(uid_text), int(gid_text)
    except (ValueError, TypeError):
        raise argparse.ArgumentTypeError("--foreign-owner must be UID:GID")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("create", "verify"))
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument(
        "--foreign-owner",
        type=_parse_foreign_owner,
        default=None,
        metavar="UID:GID",
    )
    args = parser.parse_args(argv)
    foreign_owner = args.foreign_owner
    if args.action == "create":
        create_fixtures(args.root, foreign_owner=foreign_owner)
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
        tree.permissive_world_file,
        tree.permissive_group_file,
        tree.foreign_owned_file,
        tree.symlinked_research_file,
        tree.relocated_note,
        tree.headless_script,
    )
    missing = [str(path) for path in expected if not path.is_file()]
    if missing:
        print("missing data fixtures: " + ", ".join(missing), file=sys.stderr)
        return 1
    if foreign_owner is not None:
        uid, gid = foreign_owner
        for path in (
            tree.foreign_owned_parent,
            tree.foreign_owned_research,
            tree.foreign_owned_file,
        ):
            st = path.stat()
            if (st.st_uid, st.st_gid) != (uid, gid):
                print(
                    "fixture %s owner %d:%d != %d:%d"
                    % (path, st.st_uid, st.st_gid, uid, gid),
                    file=sys.stderr,
                )
                return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
