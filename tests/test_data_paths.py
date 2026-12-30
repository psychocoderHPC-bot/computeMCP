# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Unit tests for pure data path and mount-selection rules."""

from __future__ import annotations

import pytest

from compute_mcp.data_paths import (
    DataPathError,
    canonical_mount_key,
    default_protected_destinations,
    expand_symbolic_home_path,
    is_under,
    normalize_native_path,
    paths_overlap,
    suggest_destination,
    validate_destination,
    validate_grant_source,
    validate_mount_selection,
)


def test_normalize_accepts_canonical_paths_and_spaces() -> None:
    assert normalize_native_path("/project/plasma/input/") == "/project/plasma/input"
    assert normalize_native_path("/project/my data/input") == "/project/my data/input"
    assert normalize_native_path("/", allow_root=True) == "/"


@pytest.mark.parametrize(
    "value",
    [
        "relative/path",
        "/",
        "/a/../b",
        "/a/./b",
        "//a/b",
        "/a//b",
        "/a\x00b",
        "/a\nb",
        "/a,b",
        "/a:b",
        " /a",
        "-a",
        123,
        "",
        "/" + "a" * 1025,
    ],
)
def test_normalize_rejects_invalid_paths(value: object) -> None:
    with pytest.raises(DataPathError) as excinfo:
        normalize_native_path(value)
    assert excinfo.value.code == "data_source_invalid"


def test_bind_safe_can_be_disabled_for_filter_parsing() -> None:
    assert normalize_native_path("/a:b,c", bind_safe=False) == "/a:b,c"


def test_component_boundary_and_overlap() -> None:
    assert is_under("/input/file", "/input")
    assert is_under("/input/sub/file", "/input/sub")
    assert not is_under("/input2/file", "/input")
    assert not is_under("/input", "/input")
    assert is_under("/input", "/input", non_strict=True)
    assert is_under("/anything", "/", non_strict=True)
    assert not is_under("/", "/", non_strict=False)
    assert paths_overlap("/input", "/input/sub")
    assert paths_overlap("/input/sub", "/input")
    assert not paths_overlap("/input", "/input2")


def test_grant_source_protected_and_root_rules() -> None:
    with pytest.raises(DataPathError) as excinfo:
        validate_grant_source("/")
    assert excinfo.value.code == "data_source_invalid"

    protected = ("/project/secret", "/home/agent/.ssh")
    assert validate_grant_source("/project/plasma/input", protected_paths=protected) == (
        "/project/plasma/input"
    )
    for bad in (
        "/project/secret",
        "/project/secret/key",
        "/project",
        "/home/agent/.ssh/id_rsa",
        "/home/agent",
    ):
        with pytest.raises(DataPathError) as excinfo:
            validate_grant_source(bad, protected_paths=protected)
        assert excinfo.value.code == "data_source_protected"


def test_destination_protected_defaults_and_managed_homes() -> None:
    assert "/etc" in default_protected_destinations()
    assert "/computemcp/workspace" in default_protected_destinations()
    assert "/computemcp-runtime" in default_protected_destinations()
    assert "/libx32" in default_protected_destinations()
    for bad in (
        "/",
        "/etc",
        "/etc/sub",
        "/computemcp",
        "/computemcp/workspace",
        "/computemcp/workspace/run",
        "/computemcp-runtime",
        "/computemcp-runtime/run",
        "/libx32",
        "/libx32/lib",
        "/proc",
        "/sys/fs",
    ):
        with pytest.raises(DataPathError) as excinfo:
            validate_destination(bad)
        assert excinfo.value.code == "mount_path_conflict"

    assert validate_destination("/project/data") == "/project/data"
    assert validate_destination("/home/agent/research/data") == "/home/agent/research/data"
    with pytest.raises(DataPathError) as excinfo:
        validate_destination(
            "/home/agent/research/data", managed_homes=("/home/agent",)
        )
    assert excinfo.value.code == "mount_path_conflict"
    with pytest.raises(DataPathError) as excinfo:
        validate_destination("/home", managed_homes=("/home/agent",))
    assert excinfo.value.code == "mount_path_conflict"
    with pytest.raises(DataPathError) as excinfo:
        validate_destination("/mnt/data", protected_paths=("/mnt/data/secret",))
    assert excinfo.value.code == "mount_path_conflict"


def test_mount_selection_conflicts_and_validation() -> None:
    validate_mount_selection(
        [("/data/a", "/mount/a", "ro"), ("/data/b", "/mount/b", "rw")]
    )
    with pytest.raises(DataPathError) as excinfo:
        validate_mount_selection(
            [("/data/a", "/mount/a", "ro"), ("/data/b", "/mount/a", "ro")]
        )
    assert excinfo.value.code == "mount_path_conflict"
    with pytest.raises(DataPathError):
        validate_mount_selection(
            [("/data/a", "/mount/a", "ro"), ("/data/b", "/mount/a/sub", "rw")]
        )
    with pytest.raises(DataPathError):
        validate_mount_selection(
            [("/data/a", "/mount/a", "ro"), ("/data/a/sub", "/mount/b", "rw")]
        )
    with pytest.raises(DataPathError):
        validate_mount_selection(
            [("/data/a", "/mount/a", "ro")],
            other_binds=[("/data/a/sub", "rw")],
        )
    with pytest.raises(DataPathError):
        validate_mount_selection(
            [("/data/a", "/mount/a", "rw")],
            other_binds=[("/data/a", "ro")],
        )
    validate_mount_selection(
        [("/data/a", "/mount/a", "ro")],
        other_binds=[("/data/other", "rw")],
    )


def test_canonical_key_and_destination_suggestion() -> None:
    key1 = canonical_mount_key("jupiter", "/data/a", "/mnt/a")
    key2 = canonical_mount_key("jupiter", "/data/a/", "/mnt/a/")
    assert key1 == key2
    assert key1 != canonical_mount_key("jupiter", "/data/a", "/mnt/b")
    assert key1 != canonical_mount_key("mars", "/data/a", "/mnt/a")

    suggestion = suggest_destination("/computemcp/workspace")
    assert suggestion.startswith("/mnt/computemcp/")
    assert not paths_overlap(suggestion, "/computemcp/workspace")
    assert normalize_native_path(suggestion, allow_root=False, bind_safe=True) == suggestion
    suggestion2 = suggest_destination("/mnt/computemcp/input")
    assert suggestion2 != "/mnt/computemcp/input"
    assert validate_destination(suggestion2) == suggestion2


@pytest.mark.parametrize(
    ("protected", "overlapping"),
    [
        (
            "$HOME/computemcp/bundle",
            (
                "/project/computemcp/bundle",
                "/project/computemcp/bundle/data",
                "/home/rosi/computemcp/bundle/input",
                "/project/computemcp",
            ),
        ),
        (
            "~/computemcp/bundle",
            (
                "/project/computemcp/bundle",
                "/home/rosi/computemcp/bundle/input",
            ),
        ),
        (
            "$HOME/computemcp",
            ("/project/computemcp", "/home/rosi/computemcp/store"),
        ),
        (
            "$HOME/computemcp-homes/rosi",
            (
                "/home/rosi/computemcp-homes/rosi/workspaces",
                "/project/computemcp-homes/rosi",
            ),
        ),
    ],
)
def test_symbolic_protected_roots_fail_closed(protected, overlapping) -> None:
    assert validate_grant_source(
        "/project/input", protected_paths=(protected,)
    ) == "/project/input"
    assert validate_destination(
        "/mnt/input", protected_paths=(protected,)
    ) == "/mnt/input"
    for bad in overlapping:
        with pytest.raises(DataPathError) as excinfo:
            validate_grant_source(bad, protected_paths=(protected,))
        assert excinfo.value.code == "data_source_protected"
        with pytest.raises(DataPathError) as excinfo:
            validate_destination(bad, protected_paths=(protected,))
        assert excinfo.value.code == "mount_path_conflict"


def test_symbolic_protected_root_boundaries_and_trailing_slash() -> None:
    allowed = ("/project/computemcp/bundle-other", "/project/computemcp2")
    bad = ("/project/computemcp/bundle", "/project/computemcp/bundle/input")
    for protected in (
        "$HOME/computemcp/bundle",
        "$HOME/computemcp/bundle/",
        "~/computemcp/bundle",
        "~/computemcp/bundle/",
    ):
        for path in allowed:
            assert validate_grant_source(
                path, protected_paths=(protected,)
            ) == path
            assert validate_destination(
                path, protected_paths=(protected,)
            ) == path
        for path in bad:
            with pytest.raises(DataPathError) as excinfo:
                validate_grant_source(path, protected_paths=(protected,))
            assert excinfo.value.code == "data_source_protected"
            with pytest.raises(DataPathError) as excinfo:
                validate_destination(path, protected_paths=(protected,))
            assert excinfo.value.code == "mount_path_conflict"


def test_expand_symbolic_home_path_uses_remote_account_home() -> None:
    assert (
        expand_symbolic_home_path(
            "$HOME/computemcp-homes/rosi/home", "/home/rosi"
        )
        == "/home/rosi/computemcp-homes/rosi/home"
    )
    assert expand_symbolic_home_path("~", "/home/rosi") == "/home/rosi"
    assert expand_symbolic_home_path("/abs/path", "/home/rosi") is None
    with pytest.raises(DataPathError):
        expand_symbolic_home_path("$HOME/x", "relative")


def test_bare_symbolic_home_protected_root_fails_closed() -> None:
    for protected in ("$HOME", "~"):
        with pytest.raises(DataPathError) as excinfo:
            validate_grant_source(
                "/project/input", protected_paths=(protected,)
            )
        assert excinfo.value.code == "data_source_protected"
        with pytest.raises(DataPathError) as excinfo:
            validate_destination(
                "/mnt/input", protected_paths=(protected,)
            )
        assert excinfo.value.code == "mount_path_conflict"


def test_home_subdirectory_source_allowed_when_credentials_excluded() -> None:
    # The managed home root is protected, but a research subdirectory that
    # does not overlap credential/control paths remains valid.
    assert validate_grant_source("/home/agent/project") == "/home/agent/project"
    with pytest.raises(DataPathError) as excinfo:
        validate_grant_source(
            "/home/agent", protected_paths=("/home/agent",)
        )
    assert excinfo.value.code == "data_source_protected"


def test_normalize_control_and_unicode_boundaries() -> None:
    for value in ("/a\x00b", "/a\x1fb", "/a\x7fb", "/a\u0085b"):
        with pytest.raises(DataPathError) as excinfo:
            normalize_native_path(value)
        assert excinfo.value.code == "data_source_invalid"
        assert excinfo.value.message == "path contains control characters"
    assert normalize_native_path("/a\u2028b") == "/a\u2028b"
    assert normalize_native_path("/a\u2029b") == "/a\u2029b"
    with pytest.raises(DataPathError) as excinfo:
        normalize_native_path("/a\ud800b")
    assert excinfo.value.code == "data_source_invalid"
    assert excinfo.value.message == "path is not valid UTF-8"
    with pytest.raises(DataPathError) as excinfo:
        normalize_native_path("/a///")
    assert excinfo.value.code == "data_source_invalid"
    assert excinfo.value.message == "path contains duplicate separators"


def test_symbolic_protected_path_text_bounds_and_control_errors() -> None:
    for protected, message in (
        ("$HOME/" + "a" * 1025, "protected path is too long"),
        ("$HOME/bad\x00path", "protected path contains control characters"),
        ("$HOME/bad\ud800path", "protected path is not valid UTF-8"),
        ("$HOME/../escape", "protected path is not canonical"),
    ):
        with pytest.raises(DataPathError) as excinfo:
            validate_grant_source(
                "/project/input", protected_paths=(protected,)
            )
        assert excinfo.value.code == "data_source_invalid"
        assert excinfo.value.message == message
    with pytest.raises(DataPathError) as excinfo:
        expand_symbolic_home_path("$HOME/../escape", "/home/rosi")
    assert excinfo.value.message == "protected path is not canonical"


def test_runtime_type_checks_are_data_path_errors() -> None:
    with pytest.raises(DataPathError) as excinfo:
        validate_destination(123)  # type: ignore[arg-type]
    assert excinfo.value.code == "data_source_invalid"
    assert excinfo.value.message == "path must be a string"
    with pytest.raises(DataPathError) as excinfo:
        canonical_mount_key(123, "/data/a", "/mnt/a")  # type: ignore[arg-type]
    assert excinfo.value.code == "data_source_invalid"
    assert excinfo.value.message == "target is invalid"
    with pytest.raises(DataPathError) as excinfo:
        validate_grant_source(
            "/project/input", protected_paths=(123,)  # type: ignore[arg-type]
        )
    assert excinfo.value.code == "data_source_invalid"
    assert excinfo.value.message == "path must be a string"
    with pytest.raises(DataPathError) as excinfo:
        validate_destination(
            "/mnt/data", managed_homes=(123,)  # type: ignore[arg-type]
        )
    assert excinfo.value.code == "data_source_invalid"
    assert excinfo.value.message == "path must be a string"


def test_mount_selection_rejects_malformed_specs_and_access() -> None:
    spec_cases = (
        (["/not-a-spec"], "mount specification is invalid"),
        (
            [("/data/a", "/mount/a", "ro", "extra")],
            "mount specification is invalid",
        ),
        ([("/data/a", "/mount/a", "rx")], "mount access mode is invalid"),
    )
    for specs, message in spec_cases:
        with pytest.raises(DataPathError) as excinfo:
            validate_mount_selection(specs)  # type: ignore[arg-type]
        assert excinfo.value.code == "data_source_invalid"
        assert excinfo.value.message == message
    bind_cases = (
        (["/not-a-bind"], "other bind specification is invalid"),
        ([("/data/a",)], "other bind specification is invalid"),
        ([("/data/a", "rx")], "other bind access mode is invalid"),
    )
    for binds, message in bind_cases:
        with pytest.raises(DataPathError) as excinfo:
            validate_mount_selection(
                [],
                other_binds=binds,  # type: ignore[arg-type]
            )
        assert excinfo.value.code == "data_source_invalid"
        assert excinfo.value.message == message


def test_mount_selection_allows_overlapping_sources_with_same_mode() -> None:
    validate_mount_selection(
        [("/data/a", "/mount/a", "ro"), ("/data/a/sub", "/mount/b", "ro")]
    )


def test_path_comparison_normalizes_trailing_slashes_and_root() -> None:
    assert not is_under("/input/", "/input")
    assert is_under("/input/", "/input", non_strict=True)
    assert is_under("/input/file", "/input/")
    assert is_under("/", "/", non_strict=True)
    assert paths_overlap("/", "/any")
    assert paths_overlap("/any", "/")
