# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Tests for the hidden second-factor prompt."""

from __future__ import annotations

import builtins
import errno
import getpass
import io
import sys
import termios
from types import SimpleNamespace

import pytest

import compute_mcp.factor as factor_mod


def _clone_attrs(attrs):
    return [attrs[0], attrs[1], attrs[2], attrs[3], attrs[4], attrs[5], list(attrs[6])]


def test_prompt_factor_reads_hidden_input_from_controlling_tty(monkeypatch):
    token = "SECRET-2FA-TOKEN"
    attrs = [0, 0, 0, termios.ECHO | termios.ECHONL | termios.ICANON, 0, 0, []]
    state = {
        "attrs": _clone_attrs(attrs),
        "read_attrs": None,
        "buffer": (token + "\n").encode(),
        "writes": [],
        "closed": [],
    }

    def fake_open(path, flags):
        assert path == "/dev/tty"
        return 41

    def fake_tcgetattr(fd):
        assert fd == 41
        return _clone_attrs(state["attrs"])

    def fake_tcsetattr(fd, when, new_attrs):
        assert fd == 41
        state["attrs"] = _clone_attrs(new_attrs)

    def fake_read(fd, size):
        assert fd == 41
        if state["read_attrs"] is None:
            state["read_attrs"] = _clone_attrs(state["attrs"])
        data = state["buffer"][:size]
        state["buffer"] = state["buffer"][size:]
        return data

    def fake_write(fd, data):
        assert fd == 41
        state["writes"].append(data)
        return len(data)

    def fake_close(fd):
        state["closed"].append(fd)

    monkeypatch.setattr(factor_mod.os, "open", fake_open)
    monkeypatch.setattr(factor_mod.os, "isatty", lambda fd: fd == 41)
    monkeypatch.setattr(factor_mod.os, "read", fake_read)
    monkeypatch.setattr(factor_mod.os, "write", fake_write)
    monkeypatch.setattr(factor_mod.os, "close", fake_close)
    monkeypatch.setattr(termios, "tcgetattr", fake_tcgetattr)
    monkeypatch.setattr(termios, "tcsetattr", fake_tcsetattr)

    assert factor_mod.prompt_factor() == token
    assert state["read_attrs"] is not None
    assert not state["read_attrs"][3] & (termios.ECHO | termios.ECHONL)
    assert state["attrs"][3] & termios.ECHO
    output = b"".join(state["writes"])
    assert output == b"2FA token: \n"
    assert token.encode() not in output
    assert state["closed"] == [41]


def test_prompt_factor_rejects_no_controlling_tty_without_token_echo(
    monkeypatch, capsys
):
    token = "SECRET-WITHOUT-TTY"
    fallback_calls = []

    def fake_open(path, flags):
        assert path == "/dev/tty"
        raise OSError(errno.ENXIO, "No such device or address")

    def fake_getpass(*args, **kwargs):
        fallback_calls.append("getpass")
        return token

    def fake_input(*args, **kwargs):
        fallback_calls.append("input")
        return token

    monkeypatch.setattr(factor_mod.os, "open", fake_open)
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(getpass, "getpass", fake_getpass)
    monkeypatch.setattr(builtins, "input", fake_input)

    with pytest.raises(factor_mod.FactorPromptError) as excinfo:
        factor_mod.prompt_factor()

    assert fallback_calls == []
    assert token not in str(excinfo.value)
    captured = capsys.readouterr()
    assert token not in captured.out
    assert token not in captured.err


def test_prompt_factor_rejects_unverified_no_echo_without_token_echo(monkeypatch):
    token = "SECRET-ECHO-FALLBACK"
    attrs = [0, 0, 0, termios.ECHO | termios.ECHONL | termios.ICANON, 0, 0, []]
    state = {
        "attrs": _clone_attrs(attrs),
        "reads": 0,
        "writes": [],
        "closed": [],
        "fallback_calls": [],
    }

    def fake_open(path, flags):
        assert path == "/dev/tty"
        return 52

    def fake_tcgetattr(fd):
        return _clone_attrs(state["attrs"])

    def fake_tcsetattr(fd, when, new_attrs):
        # Model a terminal that does not honor the echo-disable request.
        copied = _clone_attrs(new_attrs)
        copied[3] |= termios.ECHO
        state["attrs"] = copied

    def fake_read(fd, size):
        state["reads"] += 1
        return token.encode() + b"\n"

    def fake_write(fd, data):
        state["writes"].append(data)
        return len(data)

    def fake_getpass(*args, **kwargs):
        state["fallback_calls"].append("getpass")
        return token

    monkeypatch.setattr(factor_mod.os, "open", fake_open)
    monkeypatch.setattr(factor_mod.os, "isatty", lambda fd: True)
    monkeypatch.setattr(factor_mod.os, "read", fake_read)
    monkeypatch.setattr(factor_mod.os, "write", fake_write)
    monkeypatch.setattr(factor_mod.os, "close", lambda fd: state["closed"].append(fd))
    monkeypatch.setattr(termios, "tcgetattr", fake_tcgetattr)
    monkeypatch.setattr(termios, "tcsetattr", fake_tcsetattr)
    monkeypatch.setattr(getpass, "getpass", fake_getpass)

    with pytest.raises(factor_mod.FactorPromptError) as excinfo:
        factor_mod.prompt_factor()

    assert state["reads"] == 0
    assert state["writes"] == []
    assert state["fallback_calls"] == []
    assert token not in str(excinfo.value)
    assert state["closed"] == [52]


def _closed_stream():
    stream = io.StringIO()
    stream.close()
    return stream


def _install_fake_tty(monkeypatch, token):
    attrs = [0, 0, 0, termios.ECHO | termios.ECHONL | termios.ICANON, 0, 0, []]
    state = {"attrs": _clone_attrs(attrs), "buffer": (token + "\n").encode()}

    def fake_tcsetattr(fd, when, new_attrs):
        state["attrs"] = _clone_attrs(new_attrs)

    def fake_read(fd, size):
        data = state["buffer"][:size]
        state["buffer"] = state["buffer"][size:]
        return data

    monkeypatch.setattr(factor_mod.os, "open", lambda path, flags: 61)
    monkeypatch.setattr(factor_mod.os, "isatty", lambda fd: fd == 61)
    monkeypatch.setattr(factor_mod.os, "read", fake_read)
    monkeypatch.setattr(factor_mod.os, "write", lambda fd, data: len(data))
    monkeypatch.setattr(factor_mod.os, "close", lambda fd: None)
    monkeypatch.setattr(termios, "tcgetattr", lambda fd: _clone_attrs(state["attrs"]))
    monkeypatch.setattr(termios, "tcsetattr", fake_tcsetattr)


@pytest.mark.parametrize("make_stdin", [lambda: None, _closed_stream])
def test_prompt_factor_ignores_missing_or_closed_stdin_on_tty_path(
    monkeypatch, make_stdin
):
    token = "SECRET-STDIN-INDEPENDENT"
    monkeypatch.setattr(sys, "stdin", make_stdin())
    _install_fake_tty(monkeypatch, token)

    assert factor_mod.prompt_factor() == token


@pytest.mark.parametrize("make_stdin", [lambda: None, _closed_stream])
def test_prompt_factor_translates_stdin_failures_without_tty_to_factor_error(
    monkeypatch, make_stdin
):
    monkeypatch.setattr(sys, "stdin", make_stdin())

    def fake_open(path, flags):
        raise OSError(errno.ENXIO, "no tty")

    monkeypatch.setattr(factor_mod.os, "open", fake_open)

    with pytest.raises(factor_mod.FactorPromptError):
        factor_mod.prompt_factor()
