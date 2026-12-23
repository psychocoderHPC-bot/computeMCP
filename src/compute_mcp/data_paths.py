# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Pure path and mount-selection rules for data directory grants.

No filesystem, network or environment access happens here: every helper is a
deterministic lexical check.  Callers perform source verification separately
over an authenticated route.
"""

from __future__ import annotations

import json
import unicodedata
from collections.abc import Iterable, Sequence

PATH_MAX_BYTES = 1024
DEFAULT_DESTINATION_BASE = "/mnt/computemcp"

#: Default protected container destinations.  A granted destination equal to,
#: beneath or containing one of these roots is rejected.
_DEFAULT_PROTECTED_DESTINATIONS: tuple[str, ...] = (
    "/computemcp",
    "/computemcp/workspace",
    "/computemcp-identity",
    "/computemcp-runtime",
    "/proc",
    "/sys",
    "/dev",
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/lib32",
    "/libx32",
    "/run",
    "/tmp",
    "/boot",
    "/var",
    "/opt",
    "/root",
)


class DataPathError(ValueError):
    """Path or mount-selection validation failure with a stable code."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


def default_protected_destinations() -> tuple[str, ...]:
    """Return the immutable default protected destination roots."""
    return _DEFAULT_PROTECTED_DESTINATIONS


def _normalize_compare_path(value: str) -> str:
    if value != "/":
        value = value.rstrip("/") or "/"
    return value


def _contains_control(value: str) -> bool:
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) == 0x7F:
            return True
        if unicodedata.category(ch) == "Cc":
            return True
    return False


def normalize_native_path(
    value: object,
    *,
    allow_root: bool = False,
    bind_safe: bool = True,
) -> str:
    """Validate and canonicalize a native/destination path.

    Rejects non-strings, non-absolute paths, leading whitespace or option-like
    ``-`` confusion, NUL/control characters, paths longer than
    :data:`PATH_MAX_BYTES` UTF-8 bytes, duplicate separators, empty/./..
    components, ``comma``/``colon`` when ``bind_safe`` is true and root ``/``
    unless ``allow_root`` is true.  A single trailing slash is removed.
    """
    if not isinstance(value, str):
        raise DataPathError("data_source_invalid", "path must be a string")
    if not value:
        raise DataPathError("data_source_invalid", "path must not be empty")
    if value[0] == "-" or value[0].isspace():
        raise DataPathError(
            "data_source_invalid",
            "path must not start with whitespace or an option marker",
        )
    if len(value) > PATH_MAX_BYTES * 4:
        raise DataPathError("data_source_invalid", "path is too long")
    if _contains_control(value):
        raise DataPathError(
            "data_source_invalid", "path contains control characters"
        )
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise DataPathError("data_source_invalid", "path is not valid UTF-8") from None
    if len(encoded) > PATH_MAX_BYTES:
        raise DataPathError("data_source_invalid", "path is too long")
    if not value.startswith("/"):
        raise DataPathError("data_source_invalid", "path must be absolute")
    if "//" in value:
        raise DataPathError(
            "data_source_invalid", "path contains duplicate separators"
        )
    if bind_safe and ("," in value or ":" in value):
        raise DataPathError(
            "data_source_invalid",
            "path must not contain bind delimiter characters ',' or ':'",
        )
    if value == "/":
        if allow_root:
            return "/"
        raise DataPathError("data_source_invalid", "root path is not allowed")
    if value.endswith("/"):
        value = value[:-1]
    if "//" in value:
        raise DataPathError(
            "data_source_invalid", "path contains duplicate separators"
        )
    components = value[1:].split("/")
    for component in components:
        if component in ("", ".", ".."):
            raise DataPathError(
                "data_source_invalid", "path contains an invalid component"
            )
    return value


def is_under(path: str, root: str, *, non_strict: bool = False) -> bool:
    """Return true when ``path`` is at or below ``root`` by components."""
    path_n = _normalize_compare_path(path)
    root_n = _normalize_compare_path(root)
    if path_n == root_n:
        return non_strict
    if root_n == "/":
        return path_n.startswith("/") and path_n != "/"
    return path_n.startswith(root_n + "/")


def paths_overlap(a: str, b: str) -> bool:
    """Return true when two paths are equal or one contains the other."""
    a_n = _normalize_compare_path(a)
    b_n = _normalize_compare_path(b)
    if a_n == b_n:
        return True
    return is_under(a_n, b_n) or is_under(b_n, a_n)


def _normalize_protected(path: str) -> str:
    return normalize_native_path(path, allow_root=True, bind_safe=False)


def _symbolic_home_parts(value: str) -> tuple[str, ...] | None:
    """Return suffix components of a canonical ``$HOME``/``~`` rooted path.

    ``None`` means the value is not a symbolic home path and keeps the normal
    absolute-path policy.  Symbolic roots resolve on the target host, so they
    cannot be expanded with the gateway host environment; callers compare them
    fail-closed against absolute paths instead.
    """
    if value == "$HOME" or value.startswith("$HOME/"):
        suffix = value[len("$HOME") :]
    elif value == "~" or value.startswith("~/"):
        suffix = value[1:]
    else:
        return None
    if len(value) > PATH_MAX_BYTES * 4:
        raise DataPathError("data_source_invalid", "protected path is too long")
    if _contains_control(value):
        raise DataPathError(
            "data_source_invalid",
            "protected path contains control characters",
        )
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise DataPathError(
            "data_source_invalid", "protected path is not valid UTF-8"
        ) from None
    if len(encoded) > PATH_MAX_BYTES:
        raise DataPathError("data_source_invalid", "protected path is too long")
    if suffix.endswith("/"):
        suffix = suffix[:-1]
    if not suffix:
        return ()
    if not suffix.startswith("/"):
        raise DataPathError(
            "data_source_invalid", "protected path is not canonical"
        )
    parts = tuple(suffix[1:].split("/"))
    if any(part in ("", ".", "..") for part in parts):
        raise DataPathError(
            "data_source_invalid", "protected path is not canonical"
        )
    return parts


def expand_symbolic_home_path(value: str, account_home: str) -> str | None:
    """Resolve a canonical ``$HOME``/``~`` path with an absolute remote home.

    Returns ``None`` when *value* is not a symbolic home path.  *account_home*
    must be the remote route account home; the gateway host ``$HOME`` is never
    used.  Invalid or non-absolute inputs raise :class:`DataPathError`.
    """
    parts = _symbolic_home_parts(value)
    if parts is None:
        return None
    home_n = normalize_native_path(
        account_home, allow_root=False, bind_safe=False
    )
    if not parts:
        return home_n
    return normalize_native_path(
        home_n + "/" + "/".join(parts), allow_root=False, bind_safe=False
    )


def _symbolic_parts_may_overlap(
    symbolic_parts: tuple[str, ...],
    absolute: str,
) -> bool:
    """Whether an unresolved ``<target-home>/<parts>`` may overlap absolute.

    Mirrors the layout separation fail-closed rule in :mod:`config`: the
    remote home is unknown before connecting, so a source path containing the
    symbolic suffix (or ending in a prefix of it) must be treated as protected.
    """
    if not symbolic_parts:
        return True
    absolute_parts = tuple(absolute.split("/")[1:])
    sym_len = len(symbolic_parts)
    for start in range(0, len(absolute_parts) - sym_len + 1):
        if absolute_parts[start : start + sym_len] == symbolic_parts:
            return True
    for start in range(0, len(absolute_parts)):
        suffix = absolute_parts[start:]
        if (
            suffix
            and len(suffix) <= sym_len
            and symbolic_parts[: len(suffix)] == suffix
        ):
            return True
    return False


def _protected_overlaps(normalized: str, protected: str) -> bool:
    if isinstance(protected, str):
        symbolic_parts = _symbolic_home_parts(protected)
        if symbolic_parts is not None:
            return _symbolic_parts_may_overlap(symbolic_parts, normalized)
    protected_n = _normalize_protected(protected)
    return paths_overlap(normalized, protected_n)


def validate_grant_source(
    path: str,
    *,
    protected_paths: Iterable[str] = (),
) -> str:
    """Validate a grant source root (not ``/`` and not protected)."""
    normalized = normalize_native_path(path, allow_root=False, bind_safe=True)
    for protected in protected_paths:
        if _protected_overlaps(normalized, protected):
            raise DataPathError(
                "data_source_protected",
                "source path overlaps a protected path",
            )
    return normalized


def validate_destination(
    path: str,
    *,
    protected_paths: Iterable[str] = (),
    managed_homes: Iterable[str] = (),
) -> str:
    """Validate a container destination path.

    The default protected destinations and any supplied additional protected
    paths are always enforced, as are managed home roots and their subtrees.
    """
    if isinstance(path, str) and path == "/":
        raise DataPathError(
            "mount_path_conflict", "destination root is not allowed"
        )
    normalized = normalize_native_path(path, allow_root=False, bind_safe=True)
    protected = list(_DEFAULT_PROTECTED_DESTINATIONS)
    protected.extend(protected_paths)
    for root in protected:
        if _protected_overlaps(normalized, root):
            raise DataPathError(
                "mount_path_conflict",
                "destination path overlaps a protected container path",
            )
    for home in managed_homes:
        if _protected_overlaps(normalized, home):
            raise DataPathError(
                "mount_path_conflict",
                "destination path overlaps a managed home directory",
            )
    return normalized


def _normalize_spec_paths(
    specs: Sequence[tuple[str, str, str]],
) -> list[tuple[str, str, str]]:
    normalized: list[tuple[str, str, str]] = []
    for index, spec in enumerate(specs):
        if not isinstance(spec, (tuple, list)) or len(spec) != 3:
            raise DataPathError(
                "data_source_invalid", "mount specification is invalid"
            )
        native, destination, access = spec
        if access not in ("ro", "rw"):
            raise DataPathError(
                "data_source_invalid", "mount access mode is invalid"
            )
        native_n = normalize_native_path(native, allow_root=False, bind_safe=True)
        destination_n = normalize_native_path(
            destination, allow_root=False, bind_safe=True
        )
        normalized.append((native_n, destination_n, access))
    return normalized


def validate_mount_selection(
    specs: Sequence[tuple[str, str, str]],
    *,
    other_binds: Sequence[tuple[str, str]] = (),
) -> None:
    """Validate combined mount destinations and overlapping source modes.

    Rules:

    * duplicate or overlapping destination roots are rejected;
    * equal/overlapping selected sources with contradictory modes are rejected;
    * equal/overlapping selected source and another bind source with
      contradictory modes are rejected (including ``ro`` over an overlapping
      ``rw`` bind).
    """
    normalized = _normalize_spec_paths(specs)
    other_normalized: list[tuple[str, str]] = []
    for bind in other_binds:
        if not isinstance(bind, (tuple, list)) or len(bind) != 2:
            raise DataPathError(
                "data_source_invalid", "other bind specification is invalid"
            )
        source, access = bind
        if access not in ("ro", "rw"):
            raise DataPathError(
                "data_source_invalid", "other bind access mode is invalid"
            )
        source_n = normalize_native_path(
            source, allow_root=True, bind_safe=True
        )
        other_normalized.append((source_n, access))

    for i, (_, dest_a, _) in enumerate(normalized):
        for j in range(i + 1, len(normalized)):
            dest_b = normalized[j][1]
            if paths_overlap(dest_a, dest_b):
                raise DataPathError(
                    "mount_path_conflict",
                    "selected mount destinations overlap",
                )
    for i, (source_a, _, access_a) in enumerate(normalized):
        for j in range(i + 1, len(normalized)):
            source_b, _, access_b = normalized[j]
            if paths_overlap(source_a, source_b) and access_a != access_b:
                raise DataPathError(
                    "mount_path_conflict",
                    "overlapping sources use contradictory access modes",
                )
    for source_a, _, access_a in normalized:
        for source_b, access_b in other_normalized:
            if not paths_overlap(source_a, source_b):
                continue
            if access_a != access_b or (access_a == "ro" and access_b == "rw"):
                raise DataPathError(
                    "mount_path_conflict",
                    "mount source overlaps another bind with a contradictory mode",
                )


def canonical_mount_key(
    target: str, native_path: str, mount_path: str
) -> str:
    """Return the deterministic internal key for a resource tuple."""
    if not isinstance(target, str) or not target:
        raise DataPathError("data_source_invalid", "target is invalid")
    native_n = normalize_native_path(native_path, allow_root=False, bind_safe=True)
    mount_n = normalize_native_path(mount_path, allow_root=False, bind_safe=True)
    return json.dumps(
        [target, native_n, mount_n],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )


def _safe_component(value: str) -> str:
    safe = "".join(
        ch if (ch.isalnum() or ch in "._-") else "_" for ch in value
    ).strip("._-")
    return safe or "data"


def suggest_destination(
    colliding_path: str,
    *,
    base: str = DEFAULT_DESTINATION_BASE,
) -> str:
    """Return a deterministic operator-actionable alternative destination."""
    base_n = normalize_native_path(base, allow_root=False, bind_safe=True)
    raw_name = colliding_path.rstrip("/").rsplit("/", 1)[-1]
    name = _safe_component(raw_name)
    candidate = f"{base_n}/{name}"
    if candidate == colliding_path or paths_overlap(candidate, colliding_path):
        candidate = f"{base_n}/{name}-data"
    return normalize_native_path(candidate, allow_root=False, bind_safe=True)


__all__ = [
    "DEFAULT_DESTINATION_BASE",
    "PATH_MAX_BYTES",
    "DataPathError",
    "canonical_mount_key",
    "default_protected_destinations",
    "expand_symbolic_home_path",
    "is_under",
    "normalize_native_path",
    "paths_overlap",
    "suggest_destination",
    "validate_destination",
    "validate_grant_source",
    "validate_mount_selection",
]
