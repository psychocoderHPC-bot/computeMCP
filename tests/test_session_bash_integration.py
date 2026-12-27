# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Real-bash checks for the generated session marker wrapper and bootstrap.

These tests execute the generated rcfile and SSH bootstrap in an actual PTY
with the system bash (skipped when bash is absent) and parse the output with
the production marker parser.  They complement the scripted PTY doubles in
``test_sessions.py`` and verify profile sourcing, ``PS0``/``PROMPT_COMMAND``
chaining and exit-status preservation, ``/dev/fd/3`` heredoc delivery, the
array-``PROMPT_COMMAND`` and old-bash guards, and marker stripping.
"""

from __future__ import annotations

import contextlib
import errno
import os
import pty
import re
import select
import shlex
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from compute_mcp.session_markers import (
    SessionMarkerParser,
    build_bash_wrapper_script,
    make_marker,
)
from compute_mcp.ssh_backend import (
    _session_bootstrap_command,
    _session_bootstrap_script,
)

TOKEN = "0123456789abcdef01234567"
BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(BASH is None, reason="bash is not installed")


def _isolated_env(home: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in ("PROMPT_COMMAND", "PS0", "BASH_ENV", "ENV", "CDPATH")
    }
    env.update(
        HOME=str(home),
        TERM="xterm-256color",
        PATH=os.environ.get("PATH", "/usr/bin:/bin"),
    )
    if extra:
        env.update(extra)
    return env


def _parse(token: str, raw: bytes) -> tuple[bytes, list]:
    parser = SessionMarkerParser(token)
    visible, events = parser.feed(raw)
    tail = parser.flush()
    assert tail == b""
    return visible, events


def _run_pty(
    argv: list[str],
    *,
    env: dict[str, str],
    input_text: str,
    timeout: float = 15.0,
    cwd: Path | str | None = None,
) -> tuple[int, bytes]:
    master, slave = pty.openpty()
    proc = subprocess.Popen(
        argv,
        stdin=slave,
        stdout=slave,
        stderr=slave,
        env=env,
        cwd=cwd,
        close_fds=True,
        start_new_session=True,
    )
    os.close(slave)
    output = bytearray()
    try:
        deadline = time.monotonic() + timeout
        # Wait for the shell's first output (prompt/rcfile markers) before
        # typing, so readline is initialized and pending input is not flushed.
        while time.monotonic() < deadline:
            ready, _, _ = select.select([master], [], [], 0.1)
            if ready:
                try:
                    chunk = os.read(master, 65536)
                except OSError as exc:
                    if exc.errno == errno.EIO:
                        break
                    raise
                if not chunk:
                    break
                output.extend(chunk)
                break
            if proc.poll() is not None:
                break
        if proc.poll() is None and input_text:
            time.sleep(0.05)
            with contextlib.suppress(OSError):
                os.write(master, input_text.encode())
        while time.monotonic() < deadline:
            ready, _, _ = select.select([master], [], [], 0.1)
            if ready:
                try:
                    chunk = os.read(master, 65536)
                except OSError as exc:
                    if exc.errno == errno.EIO:
                        break
                    raise
                if not chunk:
                    break
                output.extend(chunk)
            elif proc.poll() is not None:
                ready, _, _ = select.select([master], [], [], 0)
                if not ready:
                    break
        if proc.poll() is None:
            # EIO/EOF on the PTY master can precede the child becoming
            # waitable; give it a short grace period before declaring a hang.
            grace = max(deadline - time.monotonic(), 0.5)
            try:
                proc.wait(timeout=grace)
            except subprocess.TimeoutExpired:
                status = "unavailable"
                with contextlib.suppress(OSError):
                    status = Path(f"/proc/{proc.pid}/status").read_text()
                proc.kill()
                proc.wait(timeout=5)
                raise AssertionError(
                    f"PTY session timed out; proc status: {status}; output tail: "
                    + bytes(output[-1000:]).decode("utf-8", errors="replace")
                ) from None
        while True:
            ready, _, _ = select.select([master], [], [], 0)
            if not ready:
                break
            try:
                chunk = os.read(master, 65536)
            except OSError:
                break
            if not chunk:
                break
            output.extend(chunk)
    finally:
        with contextlib.suppress(OSError):
            os.close(master)
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)
    return proc.returncode, bytes(output)


def _bash_version() -> tuple[int, int]:
    result = subprocess.run(
        [BASH, "-c", 'printf "%s.%s" "${BASH_VERSINFO[0]}" "${BASH_VERSINFO[1]}"'],
        capture_output=True,
        text=True,
        check=True,
    )
    major, minor = result.stdout.split(".", 1)
    return int(major), int(minor)


def test_bash_wrapper_sources_profile_chains_hooks_and_strips_markers(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text(
        "export CMCP_PROFILE_SOURCED=yes\n"
        "PS0='<CMCP_USER_PS0>'\n"
        "__cmcp_user_prompt() { printf 'USER_PROMPT:%s\\n' \"$?\"; }\n"
        "PROMPT_COMMAND=__cmcp_user_prompt\n"
    )
    rcfile = tmp_path / "rcfile"
    rcfile.write_text(build_bash_wrapper_script(TOKEN))

    code, raw = _run_pty(
        [BASH, "--rcfile", str(rcfile), "-i"],
        env=_isolated_env(home),
        input_text=(
            'echo "PROFILE:$CMCP_PROFILE_SOURCED"\n'
            "false\n"
            "true\n"
            "exit 0\n"
        ),
    )
    assert code == 0
    assert make_marker(TOKEN, "I") in raw
    assert make_marker(TOKEN, "B") in raw
    assert make_marker(TOKEN, "D", 1) in raw
    assert make_marker(TOKEN, "B") + b"<CMCP_USER_PS0>" in raw

    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert "PROFILE:yes" in text
    assert "<CMCP_USER_PS0>" in text
    # Wrapper hook returns the original $? so the user's PROMPT_COMMAND sees 1.
    assert "USER_PROMPT:1" in text
    assert "USER_PROMPT:0" in text
    assert b"\x1b]6973;" not in visible
    assert TOKEN.encode() not in visible

    kinds = [event.kind for event in events]
    assert kinds[0] == "I"
    assert kinds.count("I") == 1
    assert "B" in kinds and "D" in kinds
    for index, kind in enumerate(kinds):
        if kind == "B" and index + 1 < len(kinds):
            assert kinds[index + 1] == "D"
    assert 1 in [event.exit_status for event in events if event.kind == "D"]
    assert 0 in [event.exit_status for event in events if event.kind == "D"]


def test_bash_wrapper_survives_apptainer_one_shot_prompt_command(tmp_path):
    # Apptainer's runtime environment exports a one-shot PROMPT_COMMAND that
    # restores a fallback PS1 and then unsets PROMPT_COMMAND on the first
    # prompt.  The wrapper hook must remain active for later command prompts.
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    rcfile = tmp_path / "rcfile"
    rcfile.write_text(build_bash_wrapper_script(TOKEN))
    one_shot = (
        'PS1="Apptainer> "; '
        'printf "APPTAINER_PROMPT:%s\\n" "$?"; '
        "unset PROMPT_COMMAND"
    )
    code, raw = _run_pty(
        [BASH, "--rcfile", str(rcfile), "-i"],
        env=_isolated_env(home, {"PROMPT_COMMAND": one_shot}),
        input_text=(
            'echo "PROFILE:$CMCP_PROFILE_SOURCED"\n'
            "false\n"
            "true\n"
            "exit 0\n"
        ),
    )
    assert code == 0
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert "PROFILE:yes" in text
    assert "Apptainer> " in text
    assert "APPTAINER_PROMPT:0" in text
    assert b"\x1b]6973;" not in visible
    assert TOKEN.encode() not in visible
    kinds = [event.kind for event in events]
    assert kinds[0] == "I"
    assert kinds.count("B") >= 3
    # Initial prompt, echo, false and true each return to a prompt; the hook
    # must keep emitting D markers after the one-shot command removed itself.
    statuses = [event.exit_status for event in events if event.kind == "D"]
    assert len(statuses) >= 4
    assert 0 in statuses and 1 in statuses
    for index, kind in enumerate(kinds):
        if kind == "B" and index + 1 < len(kinds):
            assert kinds[index + 1] == "D"


def test_bash_wrapper_survives_errexit_profile_with_unset_prompt_command(tmp_path):
    # A profile that turns on errexit with PROMPT_COMMAND unset must not abort
    # the wrapper's PROMPT_COMMAND probe during rcfile startup.
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text(
        "set -euo pipefail\n"
        "unset PROMPT_COMMAND\n"
        "export CMCP_PROFILE_SOURCED=yes\n"
    )
    rcfile = tmp_path / "rcfile"
    rcfile.write_text(build_bash_wrapper_script(TOKEN))
    code, raw = _run_pty(
        [BASH, "--rcfile", str(rcfile), "-i"],
        env=_isolated_env(home),
        input_text=(
            'echo "ERREXIT:$CMCP_PROFILE_SOURCED"\n'
            "exit 0\n"
        ),
    )
    assert code == 0
    assert make_marker(TOKEN, "I") in raw
    assert make_marker(TOKEN, "B") in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert "ERREXIT:yes" in text
    assert events[0].kind == "I"
    assert "D" in [event.kind for event in events]
    assert b"\x1b]6973;" not in visible
    assert TOKEN.encode() not in visible


@pytest.mark.parametrize(
    ("account_shell", "extra_args"),
    [("bash", ["-c"]), ("/bin/sh", ["-c"])],
)
def test_bootstrap_launches_bash_with_dev_fd_rcfile(
    tmp_path, account_shell, extra_args
):
    account_executable = (
        BASH if account_shell == "bash" else shutil.which(account_shell)
    )
    if account_executable is None:
        pytest.skip(f"{account_shell} is not installed")
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    cwd = tmp_path / "work dir"
    cwd.mkdir()
    command = _session_bootstrap_command(str(cwd), TOKEN)
    code, raw = _run_pty(
        [account_executable, *extra_args, command],
        env=_isolated_env(home, {"SHELL": BASH}),
        input_text=(
            "pwd\n"
            'echo "BOOT:$CMCP_PROFILE_SOURCED"\n'
            "false\n"
            "exit 0\n"
        ),
    )
    assert code == 0
    assert make_marker(TOKEN, "I") in raw
    assert make_marker(TOKEN, "B") in raw
    assert make_marker(TOKEN, "D", 1) in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert str(cwd) in text
    assert "BOOT:yes" in text
    assert b"\x1b]6973;" not in visible
    assert TOKEN.encode() not in visible
    assert events[0].kind == "I"
    assert 1 in [event.exit_status for event in events if event.kind == "D"]


def test_bootstrap_command_falls_back_to_login_shell_without_base64(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    login_log = tmp_path / "login.log"
    login_shell = tmp_path / "login-shell"
    login_shell.write_text(
        "#!/bin/sh\n"
        f"printf '%s' \"$*\" > '{login_log}'\n"
        "printf 'FALLBACK_LOGIN\\n'\n"
    )
    login_shell.chmod(0o755)
    empty_bin = tmp_path / "empty-bin"
    empty_bin.mkdir()
    command = _session_bootstrap_command(None, TOKEN)
    assert "base64 -d" in command
    code, raw = _run_pty(
        ["/bin/sh", "-c", command],
        env=_isolated_env(
            home,
            {"SHELL": str(login_shell), "PATH": str(empty_bin)},
        ),
        input_text="",
    )
    assert code == 0
    assert b"\x1b]6973;" not in raw
    assert login_log.read_text() == "-l"
    assert b"FALLBACK_LOGIN" in raw


def _nested_cwd(root: Path, component: str, target_bytes: int) -> Path:
    cwd = root
    component_bytes = len(component.encode("utf-8"))
    while len(str(cwd).encode("utf-8")) < target_bytes:
        if len(str(cwd).encode("utf-8")) + 1 + component_bytes > 4095:
            raise AssertionError("test cwd exceeds PATH_MAX")
        cwd = cwd / component
    cwd.mkdir(parents=True)
    return cwd


@pytest.mark.parametrize(
    ("kind", "component", "min_bytes"),
    [
        ("pathmax", "d" * 100, 3900),
        ("quote_heavy", "'" * 100, 1800),
    ],
)
def test_bootstrap_fallback_preserves_long_cwd_without_integration(
    tmp_path, kind, component, min_bytes
):
    from compute_mcp.ssh_backend import SESSION_BOOTSTRAP_COMMAND_MAX_BYTES

    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    cwd = _nested_cwd(tmp_path / "work", component, min_bytes)
    assert len(str(cwd).encode("utf-8")) <= 4096
    command = _session_bootstrap_command(str(cwd), TOKEN)
    assert len(command.encode("utf-8")) <= SESSION_BOOTSTRAP_COMMAND_MAX_BYTES
    assert "COMPUTEMCP_RC" not in command
    assert "\n" not in command
    code, raw = _run_pty(
        ["/bin/sh", "-c", command],
        env=_isolated_env(home, {"SHELL": BASH}),
        input_text=(
            "pwd\n"
            'echo "PROFILE:$CMCP_PROFILE_SOURCED"\n'
            "false\n"
            "exit 0\n"
        ),
    )
    assert code == 0
    assert make_marker(TOKEN, "I") not in raw
    assert b"\x1b]6973;" not in raw
    assert TOKEN.encode() not in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert str(cwd) in text
    assert "PROFILE:yes" in text
    assert events == []


@pytest.mark.parametrize("cwd_name", ["-", "-P", "-L", "-dir"])
def test_bootstrap_integrated_anchors_leading_hyphen_cwd(tmp_path, cwd_name):
    home = tmp_path / "home"
    home.mkdir()
    trap = tmp_path / "trap"
    trap.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    cwd = home / cwd_name
    cwd.mkdir()
    out = tmp_path / "pwd.out"
    command = _session_bootstrap_command(cwd_name, TOKEN)
    code, raw = _run_pty(
        ["/bin/sh", "-c", command],
        env=_isolated_env(
            home,
            {"SHELL": BASH, "OLDPWD": str(trap), "PWD": str(home)},
        ),
        input_text=f"pwd > {shlex.quote(str(out))}\nexit 0\n",
        cwd=home,
    )
    assert code == 0
    assert make_marker(TOKEN, "I") in raw
    assert out.read_bytes() == (str(cwd) + "\n").encode("utf-8")


@pytest.mark.parametrize("cwd_name", ["-", "-P", "-L", "-dir"])
def test_bootstrap_base64_fallback_anchors_leading_hyphen_cwd(
    tmp_path, monkeypatch, cwd_name
):
    import compute_mcp.ssh_backend as ssh_backend

    monkeypatch.setattr(
        ssh_backend, "_SESSION_PLAIN_CWD_SAFE_RE", re.compile(r"^$")
    )
    home = tmp_path / "home"
    home.mkdir()
    trap = tmp_path / "trap"
    trap.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    cwd = home / cwd_name
    cwd.mkdir()
    out = tmp_path / "pwd.out"
    long_token = "a" * 2048
    command = _session_bootstrap_command(cwd_name, long_token)
    assert "COMPUTEMCP_RC" not in command
    assert "base64 -d" in command
    code, raw = _run_pty(
        ["/bin/sh", "-c", command],
        env=_isolated_env(
            home,
            {"SHELL": BASH, "OLDPWD": str(trap), "PWD": str(home)},
        ),
        input_text=f"pwd > {shlex.quote(str(out))}\nexit 0\n",
        cwd=home,
    )
    assert code == 0
    assert make_marker(long_token, "I") not in raw
    assert out.read_bytes() == (str(cwd) + "\n").encode("utf-8")


@pytest.mark.parametrize(
    ("shell", "shell_args"),
    [
        ("/bin/sh", ["-c"]),
        ("fish", ["--no-config", "-c"]),
        ("tcsh", ["-f", "-c"]),
        ("csh", ["-f", "-c"]),
    ],
)
@pytest.mark.parametrize("cwd_name", ["-", "-P", "-L", "-dir"])
def test_bootstrap_direct_fallback_anchors_leading_hyphen_cwd(
    tmp_path, shell, shell_args, cwd_name
):
    executable = shell if shell.startswith("/") else shutil.which(shell)
    if executable is None:
        pytest.skip(f"{shell} is not installed")
    home = tmp_path / "home"
    home.mkdir()
    trap = tmp_path / "trap"
    trap.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    cwd = home / cwd_name
    cwd.mkdir()
    out = tmp_path / "pwd.out"
    command = _session_bootstrap_command(cwd_name, "a" * 2048)
    assert "COMPUTEMCP_RC" not in command
    assert "base64 -d" not in command
    assert 'cd -- "$1"' in command
    code, raw = _run_pty(
        [executable, *shell_args, command],
        env=_isolated_env(
            home,
            {"SHELL": BASH, "OLDPWD": str(trap), "PWD": str(home)},
        ),
        input_text=f"pwd > {shlex.quote(str(out))}\nexit 0\n",
        cwd=home,
    )
    assert code == 0
    assert out.read_bytes() == (str(cwd) + "\n").encode("utf-8")


def test_bootstrap_fallback_preserves_trailing_newline_cwd_in_pty(tmp_path):
    from compute_mcp.ssh_backend import SESSION_BOOTSTRAP_COMMAND_MAX_BYTES

    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    cwd = tmp_path / "work\n"
    cwd.mkdir()
    assert str(cwd).endswith("\n")
    # A long token forces the bounded fallback, which carries the cwd in
    # base64; the trailing newline must survive command substitution.
    long_token = "a" * 2048
    command = _session_bootstrap_command(str(cwd), long_token)
    assert len(command.encode("utf-8")) <= SESSION_BOOTSTRAP_COMMAND_MAX_BYTES
    assert "COMPUTEMCP_RC" not in command
    assert "base64 -d" in command
    assert "\n" not in command
    out = tmp_path / "pwd.out"
    code, raw = _run_pty(
        ["/bin/sh", "-c", command],
        env=_isolated_env(home, {"SHELL": BASH}),
        input_text=f"pwd > {shlex.quote(str(out))}\nexit 0\n",
    )
    assert code == 0
    assert make_marker(long_token, "I") not in raw
    assert b"\x1b]6973;" not in raw
    assert long_token.encode() not in raw
    assert out.read_bytes() == (str(cwd) + "\n").encode("utf-8")


@pytest.mark.parametrize(
    "wrapper_name",
    ["computemcp-shell", "computemcp-ubuntu-shell"],
)
def test_bootstrap_recognizes_container_bash_wrapper_shell(
    tmp_path, wrapper_name
):
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    cwd = tmp_path / "work dir"
    cwd.mkdir()
    wrapper = tmp_path / wrapper_name
    wrapper.write_text(
        "#!/bin/sh\n"
        'export PATH="$HOME/.local/bin:$PATH"\n'
        'exec /bin/bash "$@"\n'
    )
    wrapper.chmod(0o755)
    command = _session_bootstrap_command(str(cwd), TOKEN)
    code, raw = _run_pty(
        [str(wrapper), "-c", command],
        env=_isolated_env(home, {"SHELL": str(wrapper)}),
        input_text=(
            "pwd\n"
            'echo "WRAPPER:$CMCP_PROFILE_SOURCED"\n'
            "false\n"
            "exit 0\n"
        ),
    )
    assert code == 0
    assert make_marker(TOKEN, "I") in raw
    assert make_marker(TOKEN, "B") in raw
    assert make_marker(TOKEN, "D", 1) in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert str(cwd) in text
    assert "WRAPPER:yes" in text
    assert b"\x1b]6973;" not in visible
    assert TOKEN.encode() not in visible
    assert events[0].kind == "I"
    assert 1 in [event.exit_status for event in events if event.kind == "D"]


@pytest.mark.parametrize(
    ("shell", "shell_args"),
    [("fish", ["--no-config", "-c"]), ("tcsh", ["-f", "-c"])],
)
def test_bootstrap_command_works_when_account_shell_is_non_posix(
    tmp_path, shell, shell_args
):
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"{shell} is not installed")
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text("export CMCP_PROFILE_SOURCED=yes\n")
    command = _session_bootstrap_command(None, TOKEN)
    code, raw = _run_pty(
        [executable, *shell_args, command],
        env=_isolated_env(home, {"SHELL": BASH}),
        input_text=(
            'echo "NONPOSIX:$CMCP_PROFILE_SOURCED"\n'
            "false\n"
            "exit 0\n"
        ),
    )
    assert code == 0
    assert make_marker(TOKEN, "I") in raw
    assert make_marker(TOKEN, "D", 1) in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert "NONPOSIX:yes" in text
    assert b"\x1b]6973;" not in visible
    assert events[0].kind == "I"
    assert 1 in [event.exit_status for event in events if event.kind == "D"]


@pytest.mark.parametrize(
    ("array_setup", "expected_declaration"),
    [
        pytest.param(
            "PROMPT_COMMAND=(__cmcp_user_array_prompt)\n",
            'declare -a PROMPT_COMMAND=([0]="__cmcp_user_array_prompt")',
            id="plain",
        ),
        pytest.param(
            "PROMPT_COMMAND=(__cmcp_user_array_prompt)\n"
            "export PROMPT_COMMAND\n",
            'declare -ax PROMPT_COMMAND=([0]="__cmcp_user_array_prompt")',
            id="exported",
        ),
        pytest.param(
            "PROMPT_COMMAND=(__cmcp_user_array_prompt)\n"
            "readonly PROMPT_COMMAND\n",
            'declare -ar PROMPT_COMMAND=([0]="__cmcp_user_array_prompt")',
            id="readonly",
        ),
    ],
)
def test_bash_wrapper_leaves_array_prompt_command_alone(
    tmp_path, array_setup, expected_declaration
):
    if _bash_version() < (5, 1):
        pytest.skip("array PROMPT_COMMAND requires bash >= 5.1")
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text(
        "__cmcp_user_array_prompt() { printf 'ARRAY_PROMPT:%s\\n' \"$?\"; }\n"
        + array_setup
    )
    rcfile = tmp_path / "rcfile"
    rcfile.write_text(build_bash_wrapper_script(TOKEN))
    code, raw = _run_pty(
        [BASH, "--rcfile", str(rcfile), "-i"],
        env=_isolated_env(home),
        input_text=(
            "echo ARRAY_OK\n"
            "declare -p PROMPT_COMMAND\n"
            "exit\n"
        ),
    )
    assert code == 0
    assert b"\x1b]6973;" not in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert events == []
    assert "ARRAY_OK" in text
    assert "ARRAY_PROMPT:0" in text
    assert expected_declaration in text


@pytest.mark.parametrize(
    ("profile_setup", "expected_declaration"),
    [
        pytest.param(
            "__cmcp_user_scalar_prompt() { printf 'SCALAR_PROMPT:%s\\n' \"$?\"; }\n"
            "PROMPT_COMMAND=__cmcp_user_scalar_prompt\n"
            "readonly PROMPT_COMMAND\n"
            "PS0='<WRITABLE_PS0>'\n",
            "declare -r PROMPT_COMMAND",
            id="readonly-prompt-command",
        ),
        pytest.param(
            "PS0='<READONLY_PS0>'\n"
            "readonly PS0\n"
            "PROMPT_COMMAND='printf \"SCALAR_PROMPT:%s\\n\" \"$?\"'\n",
            "declare -r PS0",
            id="readonly-ps0",
        ),
    ],
)
def test_bash_wrapper_leaves_readonly_scalar_hooks_alone(
    tmp_path, profile_setup, expected_declaration
):
    if _bash_version() < (4, 4):
        pytest.skip("bash wrapper hooks require bash >= 4.4")
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text(profile_setup)
    rcfile = tmp_path / "rcfile"
    rcfile.write_text(build_bash_wrapper_script(TOKEN))
    code, raw = _run_pty(
        [BASH, "--rcfile", str(rcfile), "-i"],
        env=_isolated_env(home),
        input_text=(
            "echo SCALAR_OK\n"
            "declare -p PROMPT_COMMAND\n"
            "declare -p PS0\n"
            "exit\n"
        ),
    )
    assert code == 0
    assert b"\x1b]6973;" not in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    # No I marker means shell_integration stays false.
    assert events == []
    assert "readonly variable" not in text
    assert "SCALAR_OK" in text
    assert "SCALAR_PROMPT:0" in text
    assert "__cmcp_prompt_hook" not in text
    assert expected_declaration in text
    if expected_declaration.endswith("PROMPT_COMMAND"):
        assert "PS0=\"<WRITABLE_PS0>\"" in text
    else:
        assert "PS0=\"<READONLY_PS0>\"" in text


def test_bash_wrapper_old_version_guard_disables_integration(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text(
        "PS0='<OLD_PS0>'\n"
        "PROMPT_COMMAND='printf \"OLD_PROMPT:%s\\n\" \"$?\"'\n"
    )
    script = build_bash_wrapper_script(TOKEN)
    version_guard = (
        'if [ "${BASH_VERSINFO[0]:-0}" -gt 4 ] || '
        '{ [ "${BASH_VERSINFO[0]:-0}" -eq 4 ] && '
        '[ "${BASH_VERSINFO[1]:-0}" -ge 4 ]; }; then'
    )
    assert version_guard in script
    old_bash_script = script.replace(version_guard, "if false; then")
    rcfile = tmp_path / "old-rcfile"
    rcfile.write_text(old_bash_script)
    code, raw = _run_pty(
        [BASH, "--rcfile", str(rcfile), "-i"],
        env=_isolated_env(home),
        input_text="echo OLD_OK\nexit\n",
    )
    assert code == 0
    assert b"\x1b]6973;" not in raw
    visible, events = _parse(TOKEN, raw)
    text = visible.decode("utf-8", errors="replace")
    assert events == []
    assert "OLD_OK" in text
    assert "OLD_PROMPT:0" in text
    assert "<OLD_PS0>" in text


def test_bootstrap_script_heredoc_matches_wrapper_rcfile():
    script = _session_bootstrap_script("/tmp", TOKEN)
    assert "exec 3<<'COMPUTEMCP_RC'" in script
    assert build_bash_wrapper_script(TOKEN) in script
    assert "cd -- '/tmp' || exit 1\n" in script
