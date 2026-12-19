# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Additional ``docker create`` flags of a Docker container (``docker-args``).

Only flags that change resources or the container's own namespace are passed.
Every other flag is refused with the reason, never dropped: a flag that the
gateway sets itself has its own key, and a flag that reaches the host (mounts,
devices, capabilities, host namespaces) would undo the isolation of the
container.

Each entry is one flag, written ``--flag=value`` or, for a switch, ``--flag``.
"""

from __future__ import annotations

import re

from .config import ConfigError

# Flags passed as they are: flag -> True when it takes a value.
ALLOWED: dict[str, bool] = {
    "--memory-swap": True,
    "--memory-reservation": True,
    "--memory-swappiness": True,
    "--shm-size": True,
    "--ulimit": True,
    "--pids-limit": True,
    "--cpu-shares": True,
    "--cpu-period": True,
    "--cpu-quota": True,
    "--cpuset-cpus": True,
    "--cpuset-mems": True,
    "--blkio-weight": True,
    "--env": True,
    "--tmpfs": True,
    "--sysctl": True,
    "--hostname": True,
    "--add-host": True,
    "--dns": True,
    "--dns-search": True,
    "--stop-timeout": True,
    "--init": False,
}

_OWN_KEY = "computeMCP sets it itself"
_HOST = "it gives the container access to the host"

# Refused flags with the reason, so the error can say why.
REFUSED: dict[str, str] = {
    "--memory": f"{_OWN_KEY}; use the `memory` key",
    "--cpus": f"{_OWN_KEY}; use the `cpus` key",
    "--gpus": f"{_OWN_KEY}; use the `gpus` key",
    "--device": f"{_OWN_KEY} from the `gpus` key, and other devices reach the host",
    "--group-add": f"{_OWN_KEY} for the GPU devices",
    "--name": f"{_OWN_KEY}; the gateway finds the container by its name",
    "--label": f"{_OWN_KEY}; the labels mark the container's owner",
    "--restart": f"{_OWN_KEY}; the gateway starts and stops the container",
    "--publish": f"{_OWN_KEY}; the gateway reaches the container's sshd through it",
    "--publish-all": f"{_OWN_KEY}; the gateway reaches the container's sshd through it",
    "--entrypoint": f"{_OWN_KEY}; the entrypoint runs the sshd the gateway dials",
    "--user": f"{_OWN_KEY}; the entrypoint must start as root to run the sshd",
    "--workdir": f"{_OWN_KEY}; sessions start in the home directory",
    "--mount": f"{_HOST} (host directories); use `host-home` for the home",
    "--volume": f"{_HOST} (host directories); use `host-home` for the home",
    "--volumes-from": f"{_HOST} (other containers' volumes)",
    "--privileged": f"{_HOST} (all devices and capabilities)",
    "--cap-add": f"{_HOST} (kernel capabilities)",
    "--security-opt": f"{_HOST} (it can turn off seccomp and AppArmor)",
    "--device-cgroup-rule": f"{_HOST} (devices)",
    "--network": f"{_HOST} (the host network) or cuts off the gateway's sshd",
    "--net": f"{_HOST} (the host network) or cuts off the gateway's sshd",
    "--pid": f"{_HOST} (host processes)",
    "--ipc": f"{_HOST} (host shared memory)",
    "--uts": f"{_HOST} (the host's UTS namespace)",
    "--userns": f"{_HOST} (it can turn off user namespace remapping)",
    "--cgroupns": f"{_HOST} (the host's cgroup namespace)",
    "--cgroup-parent": "it moves the container out of the limits Docker gives it",
    "--runtime": f"{_HOST} (another runtime than Docker's default)",
    "--oom-kill-disable": "with a memory limit the container would hang instead of "
    "being stopped, and without one the host runs out of memory",
    "--oom-score-adj": "a low value makes the host's OOM killer pick host processes "
    "instead of the container",
    "--rm": "the gateway keeps the container between starts",
    "--detach": "the gateway runs `docker create`, which has no such flag",
    "--interactive": "the gateway runs the container without a terminal",
    "--tty": "the gateway runs the container without a terminal",
}

# Short forms Docker accepts, so they can be named in the error.
_SHORT = {
    "-m": "--memory",
    "-v": "--volume",
    "-p": "--publish",
    "-P": "--publish-all",
    "-l": "--label",
    "-u": "--user",
    "-w": "--workdir",
    "-e": "--env",
    "-h": "--hostname",
    "-d": "--detach",
    "-i": "--interactive",
    "-t": "--tty",
}

# Variables the entrypoint reads; another value would break the sshd.
_OWN_ENV = frozenset({"AGENT_UID", "AGENT_GID", "SSH_USER", "CONTAINER_PORT"})

_FLAG_RE = re.compile(r"^--[a-z][a-z0-9-]*$")
_DOCKER_BYTES_RE = re.compile(r"^(\d+)([bkmg]?)$", re.IGNORECASE)
_DOCKER_UNIT = {"": 1, "b": 1, "k": 1024, "m": 1024**2, "g": 1024**3}


def docker_bytes(value: str) -> int | None:
    """Bytes of a Docker size such as ``4g``; ``None`` when it is not one."""
    match = _DOCKER_BYTES_RE.match(value.strip())
    if match is None:
        return None
    number, unit = match.groups()
    return int(number) * _DOCKER_UNIT[unit.lower()]


def memory_swap_mib(args: tuple[str, ...]) -> int | None:
    """``--memory-swap`` of the flags in MiB, ``-1`` for unlimited, or ``None``."""
    for arg in args:
        if arg.startswith("--memory-swap="):
            value = arg.split("=", 1)[1].strip()
            if value == "-1":
                return -1
            size = docker_bytes(value)
            return None if size is None else max(1, size // 1024**2)
    return None


def parse_docker_args(
    key: str, runtime: str, value: object, memory_mib: int | None
) -> tuple[str, ...]:
    """Check ``docker-args``; every refusal names the flag and the reason."""
    if value is None:
        return ()
    where = f"{key} docker-args"
    if runtime != "docker":
        raise ConfigError(f"{where} requires runtime = 'docker'")
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ConfigError(f'{where} must be a list of strings, e.g. ["--memory-swap=4g"]')
    problems: list[str] = []
    args: list[str] = []
    for raw in value:
        arg = raw.strip()
        problem = _check(arg)
        if problem:
            problems.append(f"{raw!r}: {problem}")
        else:
            args.append(arg)
    if not problems:
        problem = _check_swap(args, memory_mib)
        if problem:
            problems.append(problem)
    if problems:
        raise ConfigError(f"{where} refused:\n  " + "\n  ".join(problems))
    return tuple(args)


def _check(arg: str) -> str | None:
    if not arg:
        return "empty entry"
    if any(c in arg for c in "\n\t\0"):
        return "a flag cannot contain a line break or a tab"
    flag, has_value, value = arg.partition("=")
    if not flag.startswith("--"):
        long = _SHORT.get(flag[:2])
        hint = f"; write {long}=..." if long else ""
        return f"write the long form of the flag (--flag=value){hint}"
    if not _FLAG_RE.match(flag):
        return "not a Docker flag"
    if flag in REFUSED:
        return f"{flag} is not allowed: {REFUSED[flag]}"
    if flag not in ALLOWED:
        return (
            f"{flag} is not among the flags computeMCP passes on "
            f"({', '.join(sorted(ALLOWED))})"
        )
    if ALLOWED[flag] and not has_value:
        return f"{flag} needs a value in the same entry: {flag}=<value>"
    if not ALLOWED[flag] and has_value:
        return f"{flag} is a switch and takes no value"
    if ALLOWED[flag] and not value.strip():
        return f"{flag} needs a value"
    if flag == "--env":
        name = value.split("=", 1)[0]
        if name in _OWN_ENV:
            return f"{name} is set by computeMCP for the container's entrypoint"
    return None


def _check_swap(args: list[str], memory_mib: int | None) -> str | None:
    swaps = [a for a in args if a.startswith("--memory-swap=")]
    if not swaps:
        return None
    if len(swaps) > 1:
        return "--memory-swap is given more than once"
    swap = memory_swap_mib((swaps[0],))
    if swap is None:
        return f"{swaps[0]!r}: the value must be a size such as 4g, or -1 for unlimited"
    if not memory_mib:
        return (
            "--memory-swap needs the `memory` key with a limit: Docker allows a swap "
            "limit only together with a memory limit"
        )
    if swap != -1 and swap < memory_mib:
        return (
            f"--memory-swap is memory plus swap, so it cannot be below `memory` "
            f"({memory_mib} MiB); set it equal to `memory` for no swap"
        )
    return None
