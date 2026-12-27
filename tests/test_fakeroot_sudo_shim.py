# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC

import os
import shlex
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

BUNDLE_DIR = (
    Path(__file__).resolve().parent.parent
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
)
SHIM = BUNDLE_DIR / "computemcp-sudo.sh"


def _write_executable(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)
    return path


def _fakeroot_stub(tmp_path: Path) -> tuple[Path, Path, Path]:
    calls = tmp_path / "fakeroot.calls"
    env_log = tmp_path / "fakeroot.env"
    stub = _write_executable(
        tmp_path / "bin" / "fake-fakeroot",
        "#!/bin/sh\n"
        "set -eu\n"
        'if [ "${1:-}" = "--" ]; then shift; fi\n'
        f"printf '%s\\n' \"$*\" >> {shlex.quote(str(calls))}\n"
        f"/usr/bin/env > {shlex.quote(str(env_log))}\n"
        'exec "$@"\n',
    )
    return stub, calls, env_log


def _parse_env(path: Path) -> dict[str, str]:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return values


def _base_env(tmp_path: Path, stub: Path) -> dict[str, str]:
    env = dict(os.environ)
    env["COMPUTEMCP_SUDO_FAKEROOT"] = str(stub)
    env["PATH"] = f"{tmp_path / 'bin'}{os.pathsep}{env.get('PATH', '')}"
    return env


def test_sudo_shim_flags_env_stdio_and_exit_status(tmp_path):
    stub, calls, env_log = _fakeroot_stub(tmp_path)
    env = _base_env(tmp_path, stub)
    env["LD_LIBRARY_PATH"] = "/valid/lib"
    env["CUDA_VISIBLE_DEVICES"] = "0,1"
    expected_path = env["PATH"]

    piped = subprocess.run(
        [str(SHIM), "-E", "-n", "-u", "root", "--", "cat"],
        input="hello stdin\n",
        text=True,
        env=env,
        capture_output=True,
    )
    assert piped.returncode == 0, piped.stderr
    assert piped.stdout == "hello stdin\n"
    assert piped.stderr == ""

    result = subprocess.run(
        [
            str(SHIM),
            "-H",
            "-u",
            "0",
            "--",
            "/bin/sh",
            "-c",
            'printf "HOME=%s\\n" "$HOME"; echo stderr-line >&2; exit 7',
        ],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 7, result.stderr
    assert result.stdout == "HOME=/root\n"
    assert result.stderr == "stderr-line\n"
    values = _parse_env(env_log)
    assert values["LD_LIBRARY_PATH"] == "/valid/lib"
    assert values["CUDA_VISIBLE_DEVICES"] == "0,1"
    assert values["PATH"] == expected_path
    assert values["HOME"] == "/root"
    call_lines = calls.read_text(encoding="utf-8").splitlines()
    assert len(call_lines) == 2
    assert call_lines[0].endswith("cat")
    assert "HOME=%s" in call_lines[1]

    before = calls.read_text(encoding="utf-8")
    for rejected in (
        ["-u", "ubuntu", "true"],
        ["-u", "0", "-i", "true"],
        ["-s", "true"],
        ["-n", "-s", "true"],
        ["--user=ubuntu", "true"],
    ):
        result = subprocess.run(
            [str(SHIM), *rejected],
            text=True,
            env=env,
            capture_output=True,
        )
        assert result.returncode != 0, (rejected, result.stdout, result.stderr)
        assert calls.read_text(encoding="utf-8") == before
    assert subprocess.run(
        [str(SHIM)], text=True, env=env, capture_output=True
    ).returncode != 0


def test_sudo_shim_accepts_leading_env_assignments(tmp_path):
    stub, calls, env_log = _fakeroot_stub(tmp_path)
    env = _base_env(tmp_path, stub)
    env["HOME"] = "/sentinel-home"
    result = subprocess.run(
        [
            str(SHIM),
            "-n",
            "-u",
            "root",
            "-H",
            "FOO=bar",
            "EMPTY=",
            "WITH=two words",
            "A=b=c",
            "SHELL_META=x;y $(z)",
            "/bin/sh",
            "-c",
            'printf "FOO=%s\\nEMPTY=[%s]\\nWITH=%s\\nA=%s\\nMETA=%s\\nHOME=%s\\n" '
            '"$FOO" "$EMPTY" "$WITH" "$A" "$SHELL_META" "$HOME"',
        ],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == (
        "FOO=bar\nEMPTY=[]\nWITH=two words\nA=b=c\n"
        "META=x;y $(z)\nHOME=/root\n"
    )
    assert result.stderr == ""
    values = _parse_env(env_log)
    assert values["HOME"] == "/root"
    call_line = calls.read_text(encoding="utf-8").splitlines()[-1]
    assert call_line.startswith("env FOO=bar EMPTY= WITH=two words A=b=c ")
    assert "SHELL_META=x;y $(z) /bin/sh -c " in call_line

    result = subprocess.run(
        [
            str(SHIM),
            "-H",
            "HOME_OVERRIDE=0",
            "/bin/sh",
            "-c",
            'printf "%s|%s\\n" "$HOME" "$HOME_OVERRIDE"',
        ],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == "/root|0\n"

    result = subprocess.run(
        [
            str(SHIM),
            "HOME_OVERRIDE=1",
            "/bin/sh",
            "-c",
            'printf "%s|%s\\n" "$HOME" "$HOME_OVERRIDE"',
        ],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == "/sentinel-home|1\n"

    result = subprocess.run(
        [
            str(SHIM),
            "COMPUTEMCP_SUDO_FAKEROOT=/nonexistent",
            "/bin/sh",
            "-c",
            'printf "%s\\n" "$COMPUTEMCP_SUDO_FAKEROOT"',
        ],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == "/nonexistent\n"
    assert (
        "env COMPUTEMCP_SUDO_FAKEROOT=/nonexistent /bin/sh -c "
        in calls.read_text(encoding="utf-8")
    )

    before = calls.read_text(encoding="utf-8")
    for rejected in (
        ["1BAD=x", "/bin/true"],
        ["BAD-NAME=x", "/bin/true"],
        ["=x", "/bin/true"],
        ["A.B=x", "/bin/true"],
        ["FOO=bar"],
    ):
        result = subprocess.run(
            [str(SHIM), *rejected],
            text=True,
            env=env,
            capture_output=True,
        )
        assert result.returncode != 0, (rejected, result.stdout, result.stderr)
        assert calls.read_text(encoding="utf-8") == before

    no_foo_env = dict(env)
    no_foo_env.pop("FOO", None)
    result = subprocess.run(
        [
            str(SHIM),
            "/bin/sh",
            "-c",
            'printf "%s|%s\\n" "${FOO-unset}" "$1"',
            "_",
            "FOO=argument",
        ],
        text=True,
        env=no_foo_env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == "unset|FOO=argument\n"


def test_sudo_shim_double_dash_keeps_assignment_as_command(tmp_path):
    stub, calls, env_log = _fakeroot_stub(tmp_path)
    env = _base_env(tmp_path, stub)
    env.pop("FOO", None)
    output = tmp_path / "double-dash.out"
    _write_executable(
        tmp_path / "bin" / "FOO=bar",
        "#!/bin/sh\n"
        f"printf '%s\\n' \"${{FOO-unset}}\" > {shlex.quote(str(output))}\n",
    )
    result = subprocess.run(
        [str(SHIM), "--", "FOO=bar"],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert output.read_text(encoding="utf-8") == "unset\n"
    assert calls.read_text(encoding="utf-8").strip() == "FOO=bar"


def test_sudo_shim_double_dash_after_env_assignments(tmp_path):
    stub, calls, env_log = _fakeroot_stub(tmp_path)
    env = _base_env(tmp_path, stub)
    env.pop("FOO", None)
    args = [
        "-n",
        "-u",
        "root",
        "FOO=bar",
        "WITH=two words",
        "--",
        "/bin/sh",
        "-c",
        'printf "%s|%s\\n" "${FOO-unset}" "$WITH"',
    ]
    result = subprocess.run(
        [str(SHIM), *args],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == "bar|two words\n"
    assert result.stderr == ""
    call_line = calls.read_text(encoding="utf-8").splitlines()[-1]
    assert call_line.startswith("env FOO=bar WITH=two words /bin/sh -c ")
    assert " -- " not in call_line

    if shutil.which("fakeroot") is not None:
        live_result = subprocess.run(
            [
                "fakeroot",
                "--",
                "env",
                f"COMPUTEMCP_SUDO_FAKEROOT={stub}",
                str(SHIM),
                *args,
            ],
            text=True,
            env=env,
            capture_output=True,
        )
        assert live_result.returncode == 0, live_result.stderr
        assert live_result.stdout == "bar|two words\n"
        assert live_result.stderr == ""

    result = subprocess.run(
        [str(SHIM), "FOO=bar", "--"],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode != 0


def test_sudo_shim_strips_stale_fakeroot_environment(tmp_path):
    stub, calls, env_log = _fakeroot_stub(tmp_path)
    env = _base_env(tmp_path, stub)
    env.update(
        {
            "LD_PRELOAD": "libfakeroot-sysv.so",
            "FAKEROOTKEY": "stale-key",
            "FAKEROOTUID": "123",
            "FAKEROOTGID": "456",
            "FAKEROOTEUID": "123",
            "FAKEROOTEGID": "456",
            "FAKEROOTFUID": "123",
            "FAKEROOTFGID": "456",
            "FAKEROOTSUID": "123",
            "FAKEROOTSGID": "456",
            "FAKEROOTDONTTRYCHOWN": "1",
            "FAKEROOTNOCHOWN": "1",
            "FAKEROOT_FD_BASE": "9",
            "FAKED_MODE": "stale-mode",
            "LD_LIBRARY_PATH": "/valid/lib",
            "CUDA_VISIBLE_DEVICES": "7",
        }
    )
    result = subprocess.run(
        [str(SHIM), "-u", "root", "--", "/bin/true"],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert calls.read_text(encoding="utf-8").strip().endswith("/bin/true")
    values = _parse_env(env_log)
    assert "LD_PRELOAD" not in values
    for key in (
        "FAKEROOTKEY",
        "FAKEROOTUID",
        "FAKEROOTGID",
        "FAKEROOTEUID",
        "FAKEROOTEGID",
        "FAKEROOTFUID",
        "FAKEROOTFGID",
        "FAKEROOTSUID",
        "FAKEROOTSGID",
        "FAKEROOTNOCHOWN",
        "FAKEROOT_FD_BASE",
        "FAKED_MODE",
    ):
        assert key not in values, key
    assert values["FAKEROOTDONTTRYCHOWN"] == "1"
    assert values["LD_LIBRARY_PATH"] == "/valid/lib"
    assert values["CUDA_VISIBLE_DEVICES"] == "7"


def test_sudo_shim_stale_marker_starts_fresh_fakeroot(tmp_path):
    for stale in (
        {"COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1"},
        {
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1",
            "FAKEROOTKEY": "stale-key",
            "LD_PRELOAD": "libfakeroot-sysv.so",
            "FAKEROOTUID": "1",
            "FAKEROOTFUID": "1",
            "FAKEROOTFGID": "1",
            "FAKEROOTSUID": "1",
            "FAKEROOTSGID": "1",
            "FAKEROOT_FD_BASE": "9",
            "FAKED_MODE": "stale-mode",
        },
    ):
        case_dir = tmp_path / f"case-{len(list(tmp_path.glob('case-*')))}"
        case_dir.mkdir()
        stub, calls, env_log = _fakeroot_stub(case_dir)
        env = _base_env(case_dir, stub)
        env.update(stale)
        result = subprocess.run(
            [str(SHIM), "-u", "root", "--", "/bin/true"],
            text=True,
            env=env,
            capture_output=True,
        )
        assert result.returncode == 0, (stale, result.stderr)
        assert calls.read_text(encoding="utf-8").strip().endswith("/bin/true")
        values = _parse_env(env_log)
        for key in (
            "LD_PRELOAD",
            "FAKEROOTKEY",
            "FAKEROOTUID",
            "FAKEROOTFUID",
            "FAKEROOTFGID",
            "FAKEROOTSUID",
            "FAKEROOTSGID",
            "FAKEROOT_FD_BASE",
            "FAKED_MODE",
        ):
            assert key not in values, (stale, key)
        assert values["FAKEROOTDONTTRYCHOWN"] == "1"
        assert values["COMPUTEMCP_SUDO_FAKEROOT_ACTIVE"] == "1"


def test_sudo_shim_avoids_nested_fakeroot_and_sudo(tmp_path):
    if shutil.which("fakeroot") is None:
        pytest.skip("fakeroot binary is not installed on the test host")
    stub, calls, env_log = _fakeroot_stub(tmp_path)
    env = _base_env(tmp_path, stub)
    for extra_env, expected_stderr, expected_rc in (
        (
            {},
            "faked",
            4,
        ),
        (
            {"COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1"},
            "nested",
            5,
        ),
    ):
        calls.unlink(missing_ok=True)
        command_env = dict(env)
        command_env.update(extra_env)
        fakeroot_nested = subprocess.run(
            [
                "fakeroot",
                "--",
                "env",
                f"COMPUTEMCP_SUDO_FAKEROOT={stub}",
                str(SHIM),
                "-u",
                "root",
                "--",
                "/bin/sh",
                "-c",
                f"printf {expected_stderr} >&2; exit {expected_rc}",
            ],
            text=True,
            env=command_env,
            capture_output=True,
        )
        assert fakeroot_nested.returncode == expected_rc, fakeroot_nested.stderr
        assert fakeroot_nested.stderr == expected_stderr
        assert not calls.exists()


def test_sudo_shim_real_fakeroot_fresh_path(tmp_path):
    fakeroot = shutil.which("fakeroot")
    if fakeroot is None:
        pytest.skip("fakeroot binary is not installed on the test host")
    env = dict(os.environ)
    env.pop("BASH_ENV", None)
    env.pop("ENV", None)
    env.update(
        {
            "COMPUTEMCP_SUDO_FAKEROOT": fakeroot,
            "LD_PRELOAD": "libfakeroot-sysv.so",
            "FAKEROOTKEY": "stale-key",
            "FAKEROOTUID": "123",
            "FAKEROOTGID": "456",
            "FAKEROOTEUID": "123",
            "FAKEROOTEGID": "456",
            "FAKEROOTFUID": "123",
            "FAKEROOTFGID": "456",
            "FAKEROOTSUID": "123",
            "FAKEROOTSGID": "456",
            "FAKEROOTDONTTRYCHOWN": "1",
            "FAKEROOTNOCHOWN": "1",
            "FAKEROOT_FD_BASE": "9",
            "FAKED_MODE": "stale-mode",
            "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE": "1",
            "LD_LIBRARY_PATH": "/valid/lib",
            "CUDA_VISIBLE_DEVICES": "3",
        }
    )
    snapshot = tmp_path / "fresh.env"
    command = (
        "printf 'uid=%s\\n' \"$(id -u)\"; "
        "printf 'preload=%s\\n' \"${LD_PRELOAD:-}\"; "
        "printf 'key=%s\\n' \"${FAKEROOTKEY:-}\"; "
        f"/usr/bin/env > {shlex.quote(str(snapshot))}; "
        "exit 7"
    )
    result = subprocess.run(
        [str(SHIM), "-u", "root", "--", "/bin/sh", "-c", command],
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 7, result.stderr
    assert "uid=0\n" in result.stdout
    assert "preload=libfakeroot-sysv.so" in result.stdout
    key_line = [
        line for line in result.stdout.splitlines() if line.startswith("key=")
    ]
    assert key_line and key_line[0] != "key=stale-key"
    assert key_line[0].split("=", 1)[1].isdigit()
    values = _parse_env(snapshot)
    assert values["LD_PRELOAD"] == "libfakeroot-sysv.so"
    assert values["FAKEROOTKEY"] != "stale-key"
    assert values["FAKED_MODE"] == "unknown-is-root"
    assert values["FAKEROOTDONTTRYCHOWN"] == "1"
    assert values["LD_LIBRARY_PATH"].endswith("/valid/lib")
    assert values["CUDA_VISIBLE_DEVICES"] == "3"
    for key in (
        "FAKEROOTUID",
        "FAKEROOTGID",
        "FAKEROOTEUID",
        "FAKEROOTEGID",
        "FAKEROOTFUID",
        "FAKEROOTFGID",
        "FAKEROOTSUID",
        "FAKEROOTSGID",
        "FAKEROOTNOCHOWN",
        "FAKEROOT_FD_BASE",
    ):
        assert key not in values, key
    assert values["COMPUTEMCP_SUDO_FAKEROOT_ACTIVE"] == "1"


@pytest.mark.parametrize(
    ("command", "arguments", "expected"),
    [
        ("apt-get", ["update"], "apt-get update"),
        ("dpkg", ["-i", "pkg.deb"], "dpkg -i pkg.deb"),
        (
            "gpg",
            ["--dearmor", "-o", "/etc/apt/keyrings/key.gpg"],
            "gpg --dearmor -o /etc/apt/keyrings/key.gpg",
        ),
        ("tee", ["/etc/apt/test.list"], "tee /etc/apt/test.list"),
        ("chown", ["root:adm", "/tmp/chowntest"], "chown root:adm /tmp/chowntest"),
    ],
)
def test_sudo_shim_commands_run_through_fakeroot_environment(
    tmp_path, command, arguments, expected
):
    stub, calls, env_log = _fakeroot_stub(tmp_path)
    env = _base_env(tmp_path, stub)
    command_log = tmp_path / "commands.log"
    env["COMMAND_LOG"] = str(command_log)
    _write_executable(
        tmp_path / "bin" / command,
        "#!/bin/sh\n"
        f"printf '%s %s\\n' \"${{0##*/}}\" \"$*\" >> {shlex.quote(str(command_log))}\n"
        "read -r line || true\n"
        "exit 0\n",
    )
    result = subprocess.run(
        [str(SHIM), "-n", "-u", "root", command, *arguments],
        input="command input\n",
        text=True,
        env=env,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert command_log.read_text(encoding="utf-8").strip() == expected
    assert calls.read_text(encoding="utf-8").strip().endswith(expected)
    values = _parse_env(env_log)
    assert "LD_PRELOAD" not in values
    assert "FAKEROOTKEY" not in values
    assert values["FAKEROOTDONTTRYCHOWN"] == "1"


def test_sudo_shim_template_is_non_setuid_executable():
    mode = SHIM.stat().st_mode
    assert stat.S_IMODE(mode) & (stat.S_ISUID | stat.S_ISGID) == 0
    assert SHIM.stat().st_mode & stat.S_IXUSR
    text = SHIM.read_text(encoding="utf-8")
    assert "/usr/bin/fakeroot" in text
    assert "COMPUTEMCP_SUDO_FAKEROOT" in text
