#!/usr/bin/env python3
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Redact live CI bearer token values from files under a log directory.

Token values are read only from exported ``COMPUTEMCP_LIVE_TOKEN_*``
environment variables and are never printed. Matching files are rewritten
atomically in place with their permissions preserved.
"""

from __future__ import annotations

import argparse
import os
import secrets
import stat
import sys
from pathlib import Path

TOKEN_PREFIX = "COMPUTEMCP_LIVE_TOKEN_"
REDACTED = b"[REDACTED]"


def token_values(environ: dict[str, str] | None = None) -> list[bytes]:
    env = os.environ if environ is None else environ
    values = {
        str(value).encode("utf-8")
        for name, value in env.items()
        if name.startswith(TOKEN_PREFIX) and value
    }
    return sorted(values, key=len, reverse=True)


def _redact_bytes(data: bytes, tokens: list[bytes]) -> bytes:
    updated = data
    for token in tokens:
        updated = updated.replace(token, REDACTED)
    return updated


def _replace_file(path: Path, data: bytes, mode: int) -> None:
    tmp = path.with_name(
        f".{path.name}.redact.{os.getpid()}.{secrets.token_hex(6)}.tmp"
    )
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
        try:
            os.fchmod(fd, mode)
            handle = os.fdopen(fd, "wb")
            fd = -1
            with handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
        finally:
            if fd >= 0:
                os.close(fd)
        os.replace(tmp, path)
        return
    except OSError:
        # The containing directory may not be writable while the file is
        # (for example a preserved log); rewrite in place as a fallback.
        with path.open("wb") as handle:
            handle.write(data)
            handle.flush()
    finally:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass


def redact_tree(root: Path, tokens: list[bytes]) -> int:
    if not root.exists() or not tokens:
        return 0
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError(f"log root is not a real directory: {root}")

    def raise_walk_error(exc: OSError) -> None:
        raise RuntimeError(
            f"cannot traverse log directory {exc.filename or root}: {exc}"
        ) from exc

    redacted = 0
    for dirpath, _dirnames, filenames in os.walk(
        root, followlinks=False, onerror=raise_walk_error
    ):
        for name in filenames:
            path = Path(dirpath) / name
            try:
                info = os.lstat(path)
            except OSError as exc:
                raise RuntimeError(f"cannot inspect log artifact {path}: {exc}") from exc
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
                continue
            try:
                data = path.read_bytes()
            except OSError as exc:
                raise RuntimeError(f"cannot read log artifact {path}: {exc}") from exc
            updated = _redact_bytes(data, tokens)
            if updated == data:
                continue
            try:
                _replace_file(path, updated, stat.S_IMODE(info.st_mode))
            except OSError as exc:
                raise RuntimeError(f"cannot redact log artifact {path}: {exc}") from exc
            read_back = path.read_bytes()
            if read_back != updated or any(token in read_back for token in tokens):
                raise RuntimeError(f"token remained after redaction: {path}")
            redacted += 1
    return redacted


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    tokens = token_values()
    if not tokens:
        return 0
    try:
        redact_tree(args.root, tokens)
    except Exception as exc:  # noqa: BLE001 - never print token values
        sys.stderr.write(f"token redaction failed: {exc}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
