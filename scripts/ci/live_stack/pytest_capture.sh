#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# Sourceable helpers for running the live pytest suite with every raw output
# file kept under a private, unuploaded directory until it has been redacted.

PYTEST_CAPTURE_COMPLETE=0
PYTEST_CAPTURE_FAILED=0
RAW_PYTEST_DIR=""

_pytest_capture_log() {
    if declare -F log >/dev/null 2>&1; then
        log "$@"
    else
        printf '[live-stack] %s\n' "$*" >&2
    fi
}

_pytest_capture_remove_path() {
    local path="$1"
    [ -n "$path" ] || return 0
    if [ -e "$path" ] || [ -L "$path" ]; then
        rm -rf -- "$path" 2>/dev/null \
            || sudo rm -rf -- "$path" 2>/dev/null \
            || true
    fi
}

_pytest_capture_remove_live_outputs() {
    local log_dir="${1:-${LIVE_LOGS:-}}"
    [ -n "$log_dir" ] || return 0
    _pytest_capture_remove_path "${log_dir}/pytest.log"
    _pytest_capture_remove_path "${log_dir}/pytest.xml"
    _pytest_capture_remove_path "${log_dir}/pytest-artifacts"
}

_pytest_capture_cleanup() {
    _pytest_capture_remove_path "${RAW_PYTEST_DIR:-}"
    RAW_PYTEST_DIR=""
    if [ "${PYTEST_CAPTURE_COMPLETE:-0}" != 1 ]; then
        _pytest_capture_remove_live_outputs "${LIVE_LOGS:-}"
    fi
}

_pytest_capture_fail() {
    local message="$1"
    _pytest_capture_log "ERROR: ${message}"
    PYTEST_CAPTURE_FAILED=1
    PYTEST_CAPTURE_COMPLETE=0
    _pytest_capture_cleanup
    return 0
}

_pytest_capture_on_exit() {
    local rc=$?
    _pytest_capture_cleanup
    return "$rc"
}

_pytest_capture_on_signal() {
    local code="$1"
    _pytest_capture_cleanup
    exit "$code"
}

run_pytest_capture() {
    local rc=0
    local raw_log raw_xml raw_artifacts redactor

    PYTEST_CAPTURE_COMPLETE=0
    PYTEST_CAPTURE_FAILED=0
    RAW_PYTEST_DIR=""
    trap '_pytest_capture_on_exit' EXIT
    trap '_pytest_capture_on_signal 130' INT
    trap '_pytest_capture_on_signal 143' TERM

    if ! mkdir -p -- "${LIVE_ROOT:?}" "${LIVE_LOGS:?}"; then
        _pytest_capture_fail "cannot create live-stack output directories"
        return 1
    fi
    if ! RAW_PYTEST_DIR="$(mktemp -d "${LIVE_ROOT}/pytest-raw.XXXXXX")"; then
        _pytest_capture_fail "cannot create private pytest output directory"
        return 1
    fi
    if ! chmod 700 "$RAW_PYTEST_DIR"; then
        _pytest_capture_fail "cannot restrict private pytest output directory"
        return 1
    fi

    raw_log="${RAW_PYTEST_DIR}/pytest.log"
    raw_xml="${RAW_PYTEST_DIR}/pytest.xml"
    raw_artifacts="${RAW_PYTEST_DIR}/pytest-artifacts"
    if ! (umask 077; : > "$raw_log") || ! chmod 600 "$raw_log" \
        || ! mkdir -p -- "$raw_artifacts"; then
        _pytest_capture_fail "cannot initialize private pytest output files"
        return 1
    fi
    _pytest_capture_remove_live_outputs "$LIVE_LOGS"
    export COMPUTEMCP_LIVE_PYTEST_ARTIFACTS="$raw_artifacts"

    rc=0
    "$PYTHON_BIN" -m pytest -q tests_live -m live \
        --junitxml="$raw_xml" \
        -o junit_family=xunit2 \
        --basetemp="${raw_artifacts}/tmp" \
        --durations=25 > "$raw_log" 2>&1 || rc=$?

    redactor="${PYTEST_CAPTURE_REDACTOR:-${SCRIPT_DIR}/redact_tokens.py}"
    if ! "$PYTHON_BIN" "$redactor" "$RAW_PYTEST_DIR"; then
        if [ "$rc" -eq 0 ]; then
            rc=1
        fi
        _pytest_capture_fail "pytest output redaction failed; suppressing raw output and deleting log artifacts"
        return "$rc"
    fi

    if ! mv -f -- "$raw_log" "${LIVE_LOGS}/pytest.log"; then
        _pytest_capture_fail "cannot publish redacted pytest.log"
        return 1
    fi
    if [ -e "$raw_xml" ] || [ -L "$raw_xml" ]; then
        if ! mv -f -- "$raw_xml" "${LIVE_LOGS}/pytest.xml"; then
            _pytest_capture_fail "cannot publish redacted pytest.xml"
            return 1
        fi
    fi
    if [ -e "$raw_artifacts" ] || [ -L "$raw_artifacts" ]; then
        if ! mv -- "$raw_artifacts" "${LIVE_LOGS}/pytest-artifacts"; then
            _pytest_capture_fail "cannot publish redacted pytest artifacts"
            return 1
        fi
    fi

    PYTEST_CAPTURE_COMPLETE=1
    _pytest_capture_remove_path "$RAW_PYTEST_DIR"
    RAW_PYTEST_DIR=""
    if [ -f "${LIVE_LOGS}/pytest.log" ]; then
        cat "${LIVE_LOGS}/pytest.log"
    fi
    return "$rc"
}
