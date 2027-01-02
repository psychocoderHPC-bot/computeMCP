# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Interactive setup wizard for the computeMCP gateway.

``computeMCP-gateway --bootstrap`` creates the initial configuration (server,
auth, one client, and optionally one or more targets) and writes a hashed client
token.  Every generated entry file carries ``config-version = 2``; config v1 is
not supported.  ``computeMCP-gatewayctl --add-target`` appends a target to an
existing config-version = 2 configuration.

Slurm policy, queues, queue-local environments, presets, queue limits, resource
pools, inspection and accounting are config v2 features of every generated
target and client configuration.

The wizard is deliberately dependency-free: it writes the same TOML the loader
validates, re-reads and validates it before declaring success, and rolls back an
append that would not load.  Every question prints a short description, and
fixed-answer questions list their options.  Prompt I/O is injectable so tests can
drive the flow without a terminal.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import re
import subprocess
import sys
import threading
import time
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import tomlkit

from .auth import hash_token, new_token
from .config import (
    ALLOCATION_MODES,
    CONFIG_VERSION_V2,
    CONTAINER_USER_RE,
    DEFAULT_INSPECT_OPERATIONS,
    DISCOVERY_FIELDS,
    INSPECT_OPERATIONS,
    MAX_ALLOCATION_NODES,
    MAX_INSPECTION_OUTPUT_BYTES,
    MAX_INSPECTION_TIMEOUT_SECONDS,
    MULTI_NODE_MODES,
    OPERATOR_TOKEN_NAME,
    ROOT_MODES,
    ROUTE_CONTROLS,
    SITE_DEFAULT_SENTINEL,
    ConfigError,
    _atomic_write,
    _ensure_include_trailing_comma,
    _load_toml_files,
    _render_resource_limits_inline,
    _toml_inline,
    _toml_key_path,
    _toml_quote,
    _validate_canonical_host_home,
    _validate_positive_int,
    _validate_safe_absolute_path_text,
    _validate_v2_build_revision,
    default_token_path,
    format_duration_minutes,
    load_config,
    parse_duration_minutes_exact,
    parse_limit_memory_mib,
    parse_memory_mib_exact,
    validate_literal_name,
    validate_target_name,
)

GPU_VENDORS = ("nvidia", "amd", "intel")
CONTAINER_RUNTIMES = ("apptainer", "docker", "podman")
# Podman asks which registry to use for a short name, so its default names one.
DEFAULT_IMAGES = {
    "apptainer": "docker://ubuntu:24.04",
    "docker": "ubuntu:24.04",
    "podman": "docker.io/library/ubuntu:24.04",
}
TRANSPORTS = ("tunnel", "direct")
JOB_TRANSPORTS = ("direct", "mux")
# OpenSSH Host aliases are arbitrary tokens; reject whitespace and glob/negation
# metacharacters that `ssh -G` would interpret specially.
_SSH_ALIAS_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
_V2_IMAGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@+=-]{0,511}$")
_V2_ARCHITECTURE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_V2_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


class WizardAbort(SystemExit):
    """Raised when the operator interrupts the wizard."""


# Shared persistent lock protocol: every writer of a config, target or token
# file takes ``<file>.lock`` with ``flock(LOCK_EX)``, matching config.py's
# ``_config_file_lock``.  Config's helper blocks without a timeout and is not
# reentrant, so setup uses this timeout-bounded reentrant guard on the same
# lock files and never calls a locking config.py writer while already holding
# its lock.
_CONFIG_LOCK_TIMEOUT = 10.0
_CONFIG_LOCK_POLL = 0.05
_HELD_LOCKS = threading.local()


class _ConfigLockError(ConfigError):
    """The shared persistent configuration lock could not be acquired."""


def _config_lock_timeout() -> float:
    raw = os.environ.get("COMPUTEMCP_LOCK_WAIT_SECONDS")
    value = _CONFIG_LOCK_TIMEOUT
    if raw is not None:
        try:
            value = float(raw)
        except ValueError as exc:
            raise _ConfigLockError(
                f"invalid COMPUTEMCP_LOCK_WAIT_SECONDS value {raw!r}"
            ) from exc
    if not math.isfinite(value) or value < 0:
        raise _ConfigLockError(f"invalid configuration lock timeout {value!r}")
    return value


def _held_lock_depths() -> dict[str, int]:
    depths = getattr(_HELD_LOCKS, "depths", None)
    if depths is None:
        depths = {}
        _HELD_LOCKS.depths = depths
    return depths


@contextlib.contextmanager
def _path_locks(paths: Sequence[str | Path]):
    """Acquire persistent ``<path>.lock`` locks in canonical path order.

    ``flock`` treats separately opened descriptors as independent even in one
    process, so the thread-local depth map makes nested setup helpers
    reentrant without weakening cross-thread or cross-process exclusion.  A
    lock open/acquire error or timeout raises :class:`ConfigError` before the
    caller starts writing.
    """
    import fcntl

    lock_paths: list[Path] = []
    seen: set[str] = set()
    for raw in paths:
        candidate = Path(raw)
        lock_path = candidate.with_name(candidate.name + ".lock")
        key = os.path.abspath(os.fspath(lock_path))
        if key in seen:
            continue
        seen.add(key)
        lock_paths.append(lock_path)
    lock_paths.sort(key=lambda item: os.path.abspath(os.fspath(item)))
    timeout = _config_lock_timeout()
    held = _held_lock_depths()
    acquired: list[tuple[str, int]] = []
    nested: list[str] = []
    try:
        for lock_path in lock_paths:
            key = os.path.abspath(os.fspath(lock_path))
            if key in held:
                held[key] += 1
                nested.append(key)
                continue
            try:
                fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            except OSError as exc:
                raise _ConfigLockError(
                    f"cannot open configuration lock {lock_path}: {exc}"
                ) from exc
            deadline = time.monotonic() + timeout
            try:
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise _ConfigLockError(
                                f"timed out waiting for configuration lock "
                                f"{lock_path}"
                            )
                        time.sleep(min(_CONFIG_LOCK_POLL, remaining))
                    except OSError as exc:
                        raise _ConfigLockError(
                            f"cannot acquire configuration lock {lock_path}: {exc}"
                        ) from exc
            except BaseException:
                with contextlib.suppress(OSError):
                    os.close(fd)
                raise
            held[key] = 1
            acquired.append((key, fd))
        yield
    finally:
        for key, fd in reversed(acquired):
            held.pop(key, None)
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            with contextlib.suppress(OSError):
                os.close(fd)
        for key in reversed(nested):
            depth = held.get(key, 0)
            if depth > 1:
                held[key] = depth - 1
            else:
                held.pop(key, None)


def _existing_mode(path: Path, default: int = 0o600) -> int:
    """Return an existing file's permission bits, or ``default`` if absent."""
    try:
        return path.stat().st_mode & 0o777
    except FileNotFoundError:
        return default


@dataclass
class QueueEnvironmentAnswers:
    """Operator-approved values for a config v2 queue-local environment.

    ``None`` means "not set here" (inherit from the target container/recipe,
    or omit the allocation default).  ``gpus=()`` is an explicit empty vendor
    list that clears an inherited GPU integration.  The same type describes a
    reusable ``[targets.T.environments.<name>]`` recipe when rendered by
    :func:`render_v2_environment_recipe_block` (which rejects the local-only
    host pin and allocation default fields).
    """

    name: str
    image: str | None = None
    gpus: tuple[str, ...] | None = None
    sandbox: bool | None = None
    build_location: str | None = None
    architecture: str | None = None
    host_key_sha256: str | None = None
    container_user: str | None = None
    root_mode: str | None = None
    clean_image: str | None = None
    image_digest: str | None = None
    build_revision: str | None = None
    nodes: int | None = None
    gpus_per_node: int | None = None
    cpus_per_node: int | None = None
    mem_per_node: str | None = None
    walltime: str | None = None


@dataclass
class QueueProfileAnswers:
    """Operator-approved values for one config v2 queue profile.

    Renders ``[targets.X.queues.<alias>]`` with nested ``.limits`` plus the
    trailing queue-local environment/default-environment/test/provision-env
    fields (``stub=True`` renders a discovery-only stub instead).
    """

    name: str
    partition: str
    account: str | None = None
    qos: str | None = None
    use_site_account: bool = False
    use_site_qos: bool = False
    max_nodes: int = 1
    max_gpus_per_node: int = 1
    max_cpus_per_node: int = 24
    max_mem_per_node: str = "64000M"
    max_time: str = "00:30:00"
    default_time: str = "00:10:00"
    # Optional config v2 per-node queue ceilings.  ``None`` omits the key so
    # the loader tracks the resolved physical node on reload; an explicit
    # value (including zero GPUs or a value equal to today's hardware) pins an
    # absolute ceiling.  The numeric max_* fields above remain discovery hints
    # for commented defaults and never render flat queue caps.
    limits_gpus_per_node: int | None = None
    limits_cpus_per_node: int | None = None
    limits_mem_per_node: str | None = None
    # Config v2 queue-local fields.
    default_environment: str | None = None
    environments: tuple[QueueEnvironmentAnswers, ...] = ()
    test: TestPolicyAnswers | None = None
    provision_env_login: tuple[str, ...] = ()
    provision_env_compute: tuple[str, ...] = ()
    stub: bool = False
    # Optional complete queue-local node replacement (config v2 only).  All
    # three must be set together; queues that inherit the base target node omit
    # them.
    node_cpus: int | None = None
    node_gpus: int | None = None
    node_memory: str | None = None
    # Optional queue-local allocation replacement (config v2 only).
    allocation_single: str | None = None
    allocation_multi: str | None = None
    allocation_max_nodes: int | None = None
    allocation_default_gpus: int | None = None
    allocation_default_cpus: int | None = None


@dataclass
class TestPolicyAnswers:
    """Operator-approved values for one config v2 queue-local test policy.

    Renders ``[targets.X.queues.<alias>.test]`` (or a stub's `.test` table).
    """

    __test__ = False  # not a pytest test class

    partition: str
    pairs: tuple[tuple[str, str], ...] = ()
    accounts: tuple[str, ...] = ()
    qos: tuple[str, ...] = ()
    max_nodes: int = 1
    max_gpus_per_node: int = 1
    max_cpus_per_node: int = 24
    max_mem_per_node: str = "64000M"
    max_time: str = "00:30:00"
    max_attempts_per_draft: int = 5
    min_interval_seconds: int = 15


@dataclass
class ResourcePoolAnswers:
    """Operator-approved values for one config v2 ``[resource_pools.<name>]``."""

    name: str
    max_active_jobs: int = 8
    max_total_nodes: int = 8
    max_total_gpus: int = 32
    max_total_cpus: int = 768
    max_total_memory: str = "2048000M"
    max_submissions_per_minute: int = 10
    max_inspections_per_minute: int = 30
    max_tests_per_minute: int = 4
    partitions: dict[str, dict[str, object]] = field(default_factory=dict)


@dataclass
class TargetAnswers:
    """Collected answers for one ``[targets.X]`` block."""

    name: str
    transport: str = "tunnel"
    job_transport: str = "direct"
    ssh_targets: tuple[str, ...] = ()
    direct_host: str | None = None
    direct_port: int = 2222
    # Host sshd port for a native tunnel target, rendered as remote_port so the
    # loader's container default 2222 is never used for host access.
    native_tunnel_port: int = 22
    user: str = ""
    client_key: str = ""
    client_public_key: str = ""
    agent_path: str | None = None
    container_user: str | None = None
    host_key_sha256: str | None = None
    route_host_key_sha256: str | None = None
    host_key_check: str = "off"
    host_key_algorithms: tuple[str, ...] = ()
    known_hosts: str | None = None
    proxy_jump: str | None = None
    interactive_auth: bool = False
    auto_connect: bool = True
    route_control: str = "client"
    # Root-mode contract and per-client home selection defaults for private
    # Slurm/Apptainer jobs (see config.py).  Left at their defaults for every
    # existing target.
    root_mode: str = "fakeroot"
    clean_home: str | None = None
    home_base: str | None = None
    container_runtime: str | None = None
    container_storage_root: str | None = None
    container_image: str | None = None
    container_gpus: tuple[str, ...] = ()
    container_host_home: str | None = None
    bundle: bool = False
    bundle_deploy_dir: str | None = None
    bundle_provision_env: tuple[str, ...] = ()
    # Explicit containerless native-host opt-in.  The wizard keeps rendering
    # container/bundle by default; declining the container question sets this
    # so the generated target is explicit rather than implicitly bare.
    native_access: bool = False
    # Whether the target sits behind a Slurm scheduler.  Independent of the
    # bundle: a plain Docker host uses the same generic provisioner without a
    # node/allocation/slurm block.
    use_slurm: bool = False
    node_cpus: int | None = None
    node_gpus: int | None = None
    node_memory: str | None = None
    # Optional queue-local allocation replacement (config v2 only).
    allocation_single: str | None = None
    allocation_multi: str | None = None
    allocation_max_nodes: int | None = None
    allocation_default_gpus: int | None = None
    allocation_default_cpus: int | None = None
    sbatch_partition: str | None = None
    sbatch_time: str | None = None
    sbatch_account: str | None = None
    srun_cpu_bind: str | None = None
    # Optional config v2 Slurm policy fields.
    cluster_id: str | None = None
    resource_pool: str | None = None
    default_queue: str | None = None
    shared_queue: str | None = None
    queue_profiles: tuple[QueueProfileAnswers, ...] = ()
    inspect_operations: tuple[str, ...] = ()
    # Wizard defaults render the operations line commented so the loader
    # default applies; explicit operator-provided operations stay active.
    inspect_operations_commented: bool = False
    inspect_timeout_seconds: int | None = None
    inspect_max_output_bytes: int | None = None
    inspect_cache_seconds: int | None = None
    discovery_fields: tuple[str, ...] = ()
    # Config schema used when rendering this target.  Config v2 is the only
    # supported schema; include fragments never carry config-version.
    config_version: int = CONFIG_VERSION_V2
    environment_recipes: tuple[QueueEnvironmentAnswers, ...] = ()
    # Inspection-only minimal target (route + bundle helper + stub queues +
    # active slurm.inspect; no container/image, runnable queue, node,
    # allocation or stages).  Also selects the minimal renderer.
    minimal: bool = False
    extra: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Non-interactive answers files
# ---------------------------------------------------------------------------
SETUP_ANSWERS_ENV = "COMPUTEMCP_SETUP_ANSWERS"


def _coerce_answer(value: object, where: str) -> str:
    if isinstance(value, bool):
        return "y" if value else "n"
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    raise WizardAbort(
        f"{where} must be a string, number or boolean answer (got {type(value).__name__})"
    )


def load_answers_file(path: str | Path) -> list[str]:
    """Load ordered wizard answers from a JSON or TOML file.

    Accepted shapes are a bare JSON array (``["127.0.0.1", "2222", ...]``) or
    a JSON/TOML object carrying an ``answers`` array.  Values are coerced to
    prompt strings; booleans become ``"y"``/``"n"``.  The same sequence feeds
    the interactive validators, so a deterministic run never accepts an answer
    the interactive flow would reject.
    """
    answers_path = Path(path)
    if not answers_path.is_file():
        raise WizardAbort(f"answers file {answers_path} does not exist or is not a file")
    try:
        text = answers_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise WizardAbort(f"could not read answers file {answers_path}: {exc}") from exc
    suffix = answers_path.suffix.lower()
    data: object
    if suffix == ".json":
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise WizardAbort(f"answers file {answers_path} is not valid JSON: {exc}") from exc
    elif suffix in (".toml", ".tml"):
        try:
            data = tomllib.loads(text)
        except tomllib.TOMLDecodeError as exc:
            raise WizardAbort(f"answers file {answers_path} is not valid TOML: {exc}") from exc
    else:
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            try:
                data = tomllib.loads(text)
            except tomllib.TOMLDecodeError as exc:
                raise WizardAbort(
                    f"answers file {answers_path} is neither valid JSON nor TOML: {exc}"
                ) from exc
    return _extract_answers(data, str(answers_path))


def _extract_answers(data: object, where: str) -> list[str]:
    if isinstance(data, Mapping):
        if "answers" not in data:
            raise WizardAbort(
                f"{where} must contain an 'answers' array (or be a bare JSON array)"
            )
        data = data["answers"]
    if not isinstance(data, list):
        raise WizardAbort(f"{where}: 'answers' must be an array")
    return [
        _coerce_answer(value, f"{where}: answers[{index}]")
        for index, value in enumerate(data)
    ]


def _coerce_answer_source(answers: object) -> list[str]:
    if isinstance(answers, (str, Path)):
        return load_answers_file(answers)
    if isinstance(answers, Mapping):
        return _extract_answers(answers, "answers")
    if isinstance(answers, Sequence) and not isinstance(answers, (bytes, bytearray)):
        return [
            _coerce_answer(value, f"answers[{index}]")
            for index, value in enumerate(answers)
        ]
    raise WizardAbort("answers must be an ordered sequence, mapping, or file path")


# ---------------------------------------------------------------------------
# Prompt layer
# ---------------------------------------------------------------------------
class Wizard:
    """Prompt helper with injectable I/O and per-question descriptions.

    ``answers`` makes the flow deterministic and non-interactive: prompts still
    run through the same defaults, choices and validators, but values come from
    an ordered sequence (or a JSON/TOML file/mapping).  Without ``answers`` the
    ``COMPUTEMCP_SETUP_ANSWERS`` environment variable may point at an answers
    file; otherwise a non-terminal wizard aborts as before.
    """

    def __init__(
        self,
        *,
        input_fn=input,
        print_fn=print,
        terminal: bool | None = None,
        answers: object | None = None,
    ):
        self._input = input_fn
        self._print = print_fn
        self.terminal = sys.stdin.isatty() if terminal is None else terminal
        if answers is None:
            env_answers = os.environ.get(SETUP_ANSWERS_ENV)
            if env_answers:
                answers = env_answers
        self._answers: list[str] | None = (
            _coerce_answer_source(answers) if answers is not None else None
        )
        self._answer_index = 0
        # True when the most recent ask() accepted its default instead of a
        # non-blank operator answer.  Lets callers distinguish an explicit
        # value equal to the default from pressing Enter.
        self.last_answer_used_default = False

    @property
    def remaining_answers(self) -> int | None:
        """Number of unconsumed answers, or ``None`` for interactive mode."""
        if self._answers is None:
            return None
        return max(0, len(self._answers) - self._answer_index)

    def _require_terminal(self) -> None:
        if self._answers is not None or self.terminal:
            return
        raise WizardAbort(
            "the setup wizard needs an interactive terminal; run it without "
            "--non-interactive, or supply deterministic answers with "
            f"{SETUP_ANSWERS_ENV}=/path/to/answers.toml (or edit the "
            "configuration by hand)"
        )

    def say(self, message: str = "") -> None:
        self._print(message)

    def section(self, title: str) -> None:
        self._print("")
        self._print(f"== {title} ==")

    def ask(
        self,
        question: str,
        *,
        description: str | None = None,
        default: str | None = None,
        required: bool = True,
        validator=None,
        choices: tuple[str, ...] | None = None,
    ) -> str:
        self._require_terminal()
        if description:
            self._print(f"  {description}")
        if choices:
            self._print(f"  options: {', '.join(choices)}")
        suffix = f" [{default}]" if default not in (None, "") else ""
        if self._answers is not None:
            return self._ask_from_answers(
                question,
                default=default,
                required=required,
                validator=validator,
                choices=choices,
            )
        while True:
            try:
                raw = self._input(f"{question}{suffix}: ").strip()
            except EOFError as exc:
                raise WizardAbort("input closed; aborting setup") from exc
            except KeyboardInterrupt as exc:
                raise WizardAbort("setup aborted") from exc
            self.last_answer_used_default = not raw
            value = raw or (default or "")
            if not value:
                if required:
                    self._print("  a value is required")
                    continue
                return ""
            # Answers become TOML values; a newline or other control character
            # would yield invalid TOML that only fails later at validation.
            if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
                self._print("  no control characters or newlines")
                continue
            if choices:
                canonical = {choice.lower(): choice for choice in choices}
                matched = canonical.get(value.lower())
                if matched is None:
                    self._print(f"  choose one of: {', '.join(choices)}")
                    continue
                value = matched
            if validator is not None:
                message = validator(value)
                if message:
                    self._print(f"  {message}")
                    continue
            return value

    def _ask_from_answers(
        self,
        question: str,
        *,
        default: str | None,
        required: bool,
        validator,
        choices: tuple[str, ...] | None,
    ) -> str:
        assert self._answers is not None
        number = self._answer_index + 1
        if self._answer_index >= len(self._answers):
            raise WizardAbort(
                f"answers ended before question {question!r} (answer #{number})"
            )
        raw = self._answers[self._answer_index]
        self._answer_index += 1
        self.last_answer_used_default = not raw.strip()
        value = raw.strip() or (str(default) if default is not None else "")
        where = f"answers[{number}] for {question!r}"
        if not value:
            if required:
                raise WizardAbort(f"{where}: a value is required")
            return ""
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
            raise WizardAbort(f"{where}: no control characters or newlines")
        if choices:
            canonical = {choice.lower(): choice for choice in choices}
            matched = canonical.get(value.lower())
            if matched is None:
                raise WizardAbort(
                    f"{where}: choose one of: {', '.join(choices)} (got {value!r})"
                )
            value = matched
        if validator is not None:
            message = validator(value)
            if message:
                raise WizardAbort(f"{where}: {message}")
        return value

    def confirm(
        self,
        question: str,
        *,
        default: bool = True,
        description: str | None = None,
    ) -> bool:
        if description:
            self._print(f"  {description}")
        answer = self.ask(
            question,
            default=("y" if default else "n"),
            choices=("y", "n", "yes", "no"),
            required=False,
        )
        answer = answer.lower()
        if answer in ("y", "yes"):
            return True
        if answer in ("n", "no"):
            return False
        return default

    def ask_int(
        self,
        question: str,
        *,
        description: str | None = None,
        default: int | None = None,
        minimum: int = 0,
        maximum: int | None = None,
    ) -> int | None:
        def check(value: str) -> str | None:
            try:
                number = int(value)
            except ValueError:
                return "enter a whole number"
            if number < minimum:
                return f"must be >= {minimum}"
            if maximum is not None and number > maximum:
                return f"must be <= {maximum}"
            return None

        result = self.ask(
            question,
            description=description,
            default=str(default) if default is not None else None,
            required=default is not None,
            validator=check,
        )
        return int(result) if result else None


# ---------------------------------------------------------------------------
# Validators
# ---------------------------------------------------------------------------
def _validate_port(value: str) -> str | None:
    try:
        port = int(value)
    except ValueError:
        return "enter a port number"
    if not 1 <= port <= 65535:
        return "port must be between 1 and 65535"
    return None


def _validate_target_name(value: str) -> str | None:
    try:
        validate_target_name(value)
    except ConfigError as exc:
        return str(exc)
    return None


def _split_list(value: str) -> tuple[str, ...]:
    """Split a comma/whitespace separated answer into ordered unique items."""
    items = [item.strip() for item in value.replace(" ", ",").split(",")]
    return tuple(dict.fromkeys(item for item in items if item))


def _normalize_user(value: str) -> str:
    """Map the explicit "unset" sentinel to an empty user string."""
    return "" if value.strip() in ("-", "none", "unset") else value.strip()


def _validate_aliases(value: str) -> str | None:
    aliases = _split_list(value)
    if not aliases:
        return "enter at least one alias"
    for alias in aliases:
        if not _SSH_ALIAS_RE.match(alias):
            return f"invalid alias {alias!r}"
    return None


def _validate_host_key(value: str) -> str | None:
    if value == "accept-new":
        return None
    if not value.startswith("SHA256:") or len(value) < 12:
        return "expected 'SHA256:...' or 'accept-new'"
    return None


def _validate_absolute_path(value: str) -> str | None:
    """Accept only an absolute, canonical, safe path (no ``$HOME``/``~``).

    Shares the loader's strict canonical deployment path policy: absolute,
    bounded length, no control characters, repeated slashes, dot components,
    or trailing slash.
    """
    try:
        _validate_safe_absolute_path_text(value, what="path")
    except ConfigError as exc:
        return str(exc)
    return None


def _validate_remote_path(value: str) -> str | None:
    """Accept an absolute path or a leading ``$HOME``/``~`` reference.

    Direct/non-Slurm targets resolve a leading ``$HOME``/``~`` on the target
    host.  The loader still rejects symbolic roots for canonical Slurm targets,
    where deployment paths must be concrete before scheduling.  The filesystem
    root is rejected as a storage root because the loader cannot derive a
    disjoint default ``home_base`` from it.
    """
    if not isinstance(value, str) or not value:
        return "enter an absolute path or a $HOME/... reference"
    if value.startswith("/"):
        message = _validate_absolute_path(value)
        if message:
            return message
        if value == "/":
            return (
                "storage root must not be the filesystem root '/'; "
                "choose a dedicated directory"
            )
        return None
    if not (
        value == "$HOME"
        or value.startswith("$HOME/")
        or value == "~"
        or value.startswith("~/")
    ):
        return "enter an absolute path or a $HOME/... reference"
    if value.endswith("/"):
        return "path must not end with a trailing slash"
    try:
        _validate_canonical_host_home(value, "path")
    except ConfigError as exc:
        return str(exc)
    return None


def _validate_storage_root(value: str) -> str | None:
    """Accept a storage-root path while rejecting the bare root.

    A storage root of ``/`` or a bare ``$HOME``/``~`` root can never load: it
    cannot derive a disjoint default ``home_base`` and overlaps every explicit
    ``home_base`` under canonical layout separation.
    """
    message = _validate_remote_path(value)
    if message:
        return message
    if value in ("$HOME", "~"):
        return (
            "storage root must not be a bare $HOME/~ root; use a subdirectory "
            "below $HOME or a dedicated absolute directory"
        )
    return None


def _validate_bundle_deploy_path(value: str) -> str | None:
    """Accept an absolute path or a leading ``$HOME``/``~`` reference.

    The remote helper expands ``$HOME``/``~`` for ``bundle.deploy-dir``.  Use
    the loader's canonical host-home rules so repeated slashes, dot/traversal
    components and the filesystem root fail during the wizard instead of after
    the generated config is loaded.
    """
    if not isinstance(value, str) or not value:
        return "enter an absolute path or a $HOME/... reference"
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        return "path contains a control character"
    if not (
        value.startswith("/")
        or value == "$HOME"
        or value.startswith("$HOME/")
        or value == "~"
        or value.startswith("~/")
    ):
        return "enter an absolute path or a $HOME/... reference"
    try:
        normalized = _validate_canonical_host_home(value, "bundle.deploy_dir")
    except ConfigError as exc:
        return str(exc)
    if normalized == "/":
        return "bundle deploy_dir must not be the filesystem root"
    return None


def _validate_memory_quantity(value: str) -> str | None:
    try:
        parse_memory_mib_exact(value, where="memory")
    except ConfigError as exc:
        return str(exc)
    return None


def _validate_duration(value: str) -> str | None:
    try:
        parse_duration_minutes_exact(value, where="duration")
    except ConfigError as exc:
        return str(exc)
    return None


def _validate_literal_name(value: str, what: str = "name") -> str | None:
    try:
        validate_literal_name(value, what=what)
    except ConfigError as exc:
        return str(exc)
    return None


def _validate_v2_image(value: str) -> str | None:
    if not _V2_IMAGE_RE.match(value):
        return "enter a valid image reference (no spaces or control characters)"
    return None


def _validate_gpu_vendors(value: str) -> str | None:
    items = [v.strip() for v in value.replace(" ", "").split(",") if v.strip()]
    unknown = [v for v in items if v not in GPU_VENDORS]
    if unknown:
        return (
            f"unsupported GPU vendor(s): {', '.join(sorted(set(unknown)))}; "
            f"use {', '.join(GPU_VENDORS)} or leave blank"
        )
    return None


def _validate_podman_gpu_vendors(value: str) -> str | None:
    if value.replace(",", " ").split() not in ([], ["nvidia"]):
        return "Podman supports only nvidia; use nvidia or leave blank"
    return None


def _validate_container_user(value: str) -> str | None:
    if not value or not CONTAINER_USER_RE.match(value) or value == "root":
        return (
            "endpoint account must match '^[a-z_][a-z0-9_-]*$' and must not be root"
        )
    return None


def _validate_endpoint_user(value: str) -> str | None:
    """Validate a direct endpoint login account, allowing the unset sentinel."""
    if value.strip() in ("-", "none", "unset"):
        return None
    return _validate_container_user(value.strip())


def _validate_account(value: str) -> str | None:
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        return "account must not contain whitespace or control characters"
    return None


def _validate_duration_not_after(limit: str):
    def check(value: str) -> str | None:
        message = _validate_duration(value)
        if message:
            return message
        try:
            value_minutes = parse_duration_minutes_exact(value, where="duration")
            limit_minutes = parse_duration_minutes_exact(limit, where="duration")
        except ConfigError as exc:
            return str(exc)
        if value_minutes > limit_minutes:
            return f"must not exceed the maximum time {limit}"
        return None

    return check


def _parse_shell_lines_answer(raw: str) -> tuple[str, ...]:
    """Parse one pre-provision shell-line answer into ordered single lines.

    The interactive wizard asks for one answer line so pressing Enter ends the
    prompt.  Accepted forms are comma-separated shell lines (the documented
    default), a single line containing shell separators such as ``;`` (kept as
    one line and evaluated by bash), and an optional JSON array of strings
    (useful in noninteractive answers files).  Every stored entry must be a
    non-empty single line without control characters; order and duplicates are
    preserved.  Semicolons are never split because they are shell syntax.
    """
    if not isinstance(raw, str):
        raise ConfigError("pre-provision shell lines must be a string")
    text = raw.strip()
    if not text:
        return ()
    if text.startswith("["):
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            data = None
        if isinstance(data, list):
            parsed: list[str] = []
            for index, item in enumerate(data):
                if not isinstance(item, str):
                    raise ConfigError(
                        f"pre-provision line {index + 1} must be a string"
                    )
                line = item.strip()
                if not line:
                    raise ConfigError(
                        f"pre-provision line {index + 1} must not be empty"
                    )
                if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in line):
                    raise ConfigError("no control characters or newlines")
                parsed.append(line)
            if not parsed:
                raise ConfigError(
                    "pre-provision JSON array must contain at least one shell line"
                )
            return tuple(parsed)
    parsed = []
    for item in text.split(","):
        line = item.strip()
        if not line:
            continue
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in line):
            raise ConfigError("no control characters or newlines")
        parsed.append(line)
    return tuple(parsed)


def _validate_shell_lines_answer(value: str) -> str | None:
    try:
        _parse_shell_lines_answer(value)
    except ConfigError as exc:
        return str(exc)
    return None


def _validate_route_host_key(value: str) -> str | None:
    """Accept only a SHA256 route/login host pin (never accept-new/off)."""
    if not value.startswith("SHA256:") or len(value) < 12:
        return "expected 'SHA256:...' (leave blank to use local known_hosts)"
    return None


def _validate_endpoint_key_path(value: str) -> str | None:
    """Validate the local gateway key path (``client_key``).

    Local consumers expand only ``~`` with ``os.path.expanduser`` and never
    expand ``$HOME``, so reject a leading ``$HOME`` reference instead of
    storing a path the gateway cannot resolve at runtime.
    """
    if isinstance(value, str) and (
        value == "$HOME" or value.startswith("$HOME/")
    ):
        return (
            "enter an absolute path or a ~/... reference for the endpoint key; "
            "$HOME is not expanded for the local client key"
        )
    message = _validate_bundle_deploy_path(value)
    if message:
        return message.replace(
            "enter an absolute path or a $HOME/... reference",
            "enter an absolute path or a ~/... reference for the endpoint key",
        )
    return None


def _parse_discovery_stubs(value: str) -> tuple[QueueProfileAnswers, ...]:
    """Parse ``ALIAS=PARTITION`` or ``PARTITION`` discovery stub tokens.

    Minimal targets use discovery-only queue stubs because current inspection
    scope accepts only configured, visible stub partitions.  Duplicate stub
    aliases or physical partitions are rejected.
    """
    stubs: list[QueueProfileAnswers] = []
    seen_aliases: set[str] = set()
    seen_partitions: set[str] = set()
    for raw in value.split(","):
        token = raw.strip()
        if not token:
            continue
        if token.count("=") > 1:
            raise ConfigError(
                f"invalid discovery stub {token!r}; use ALIAS=PARTITION or PARTITION"
            )
        if "=" in token:
            alias, partition = (part.strip() for part in token.split("=", 1))
        else:
            alias = partition = token
        if not alias or not partition:
            raise ConfigError(
                f"invalid discovery stub {token!r}; use ALIAS=PARTITION or PARTITION"
            )
        try:
            validate_target_name(alias)
            validate_literal_name(partition, what="partition name")
        except ConfigError as exc:
            raise ConfigError(str(exc)) from exc
        if alias in seen_aliases:
            raise ConfigError(f"duplicate discovery stub alias {alias!r}")
        if partition in seen_partitions:
            raise ConfigError(
                f"duplicate discovery stub partition {partition!r}"
            )
        seen_aliases.add(alias)
        seen_partitions.add(partition)
        stubs.append(
            QueueProfileAnswers(name=alias, partition=partition, stub=True)
        )
    if not stubs:
        raise ConfigError(
            "enter at least one discovery stub as ALIAS=PARTITION or PARTITION"
        )
    return tuple(stubs)


def _validate_discovery_stubs(value: str) -> str | None:
    try:
        _parse_discovery_stubs(value)
    except ConfigError as exc:
        return str(exc)
    return None


def _expand_local_home(value: str) -> str:
    """Expand a leading ``~`` or ``$HOME`` using the gateway user's home.

    Used only for a local probe default; remote values keep the placeholder.
    """
    home = str(Path.home())
    if value == "~":
        return home
    if value.startswith("~/"):
        return home + value[1:]
    if value.startswith("$HOME"):
        return home + value[len("$HOME") :]
    return value


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------
def _toml_str(value: str) -> str:
    out = ['"']
    for ch in value:
        if ch == "\\":
            out.append("\\\\")
        elif ch == '"':
            out.append('\\"')
        elif ch == "\b":
            out.append("\\b")
        elif ch == "\t":
            out.append("\\t")
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\f":
            out.append("\\f")
        elif ch == "\r":
            out.append("\\r")
        elif ord(ch) < 0x20 or ord(ch) == 0x7F:
            out.append(f"\\u{ord(ch):04X}")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def _toml_array(values: tuple[str, ...]) -> str:
    return "[" + ", ".join(_toml_str(v) for v in values) + "]"


def _render_memory_quantity(value: object, *, where: str) -> str:
    """Validate a memory quantity and render canonical whole-MiB TOML text."""
    parsed = parse_memory_mib_exact(value, where=where)
    return _toml_str(f"{parsed}M")


def _render_limit_memory_quantity(value: object, *, where: str) -> str:
    """Validate a limit memory quantity and render canonical TOML text.

    Limit tables accept zero as an explicit deny dimension; positive values use
    the same canonical quoted whole-MiB string as other memory quantities.
    """
    parsed = parse_limit_memory_mib(value, where=where)
    if parsed == 0:
        return _toml_str("0")
    return _toml_str(f"{parsed}M")


def _toml_value(value: object) -> str:
    """Render one Python value as a TOML literal.

    One formatter for every commented default keeps them consistent with the
    loader: booleans render lowercase, floats keep a decimal point (so the
    loader reads them back as floats), ints stay plain, strings use the
    existing quoter and arrays the existing array writer.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return _toml_str(value)
    if isinstance(value, (list, tuple)):
        return _toml_array(tuple(str(item) for item in value))
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, Mapping):
        if not value:
            return "{}"
        rendered = ", ".join(
            f"{_toml_quote(str(key))} = {_toml_value(item)}"
            for key, item in value.items()
        )
        return "{ " + rendered + " }"
    raise TypeError(f"cannot render {value!r} as TOML")


# ---------------------------------------------------------------------------
# Central optional-option manifest
# ---------------------------------------------------------------------------
# Each entry is (TOML key, uncommented default/example value, short hint).
# Renderers use these entries to emit discovery lines (``# key = value  # hint``)
# so every optional schema key the loader accepts stays visible in generated
# configuration and shipped examples.  ``_commented_defaults`` skips keys that
# are already emitted active in the same table, so a key never appears both
# ways.  Entries marked with the same value in different tables (for example
# ``max-jobs``) are intentionally table-local.
SERVER_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("request_timeout", 30.0, "seconds per HTTP request"),
    ("exec_timeout", 900.0, "default exec timeout in seconds"),
    ("max_body_bytes", 268435456, "maximum request body bytes"),
    ("enroll_ttl", 600.0, "pending enrollment lifetime seconds"),
    ("enroll_max_pending", 32, "maximum pending plus approved-uncollected enrollment requests"),
)
SSH_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("connect_timeout", 10.0, "SSH connect timeout seconds"),
    ("server_alive_interval", 30, "keepalive interval seconds"),
    ("server_alive_count_max", 3, "missed keepalives before disconnect"),
    ("internal_port_min", 31000, "local forwarded port range start"),
    ("internal_port_max", 31999, "local forwarded port range end"),
    ("config", "/home/USER/.config/computeMCP-gateway/ssh_config", "dedicated SSH config"),
)
SESSION_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("idle_timeout", 3600.0, "seconds before an idle session closes"),
    ("max_per_client", 16, "maximum sessions per client"),
    ("output_buffer_bytes", 4194304, "per-session output buffer"),
)
AUTH_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    (
        "token_file",
        "/home/USER/.config/computeMCP-gateway/tokens.toml",
        "hashed token store; inline token values take precedence",
    ),
)
TARGET_ROOT_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("container_user", "ubuntu", "dial account inside the container; never root"),
    ("user", "", "route/login account; empty defers to the SSH config"),
    ("client_key", "~/.ssh/computemcp_container", "private endpoint key path"),
    ("client_public_key", "~/.ssh/computemcp_container.pub", "public key for agent auth"),
    ("agent_path", "SSH_AUTH_SOCK", "SSH agent socket; omitted disables agent auth"),
    (
        "host_key_sha256",
        "SHA256:REPLACE_WITH_CONTAINER_HOST_KEY_FINGERPRINT",
        "pin the container endpoint host key",
    ),
    (
        "route_host_key_sha256",
        "SHA256:REPLACE_WITH_FINGERPRINT",
        "optional pin for the login/route host key",
    ),
    ("host_key_algorithms", ["ssh-ed25519"], "accepted endpoint host-key algorithms"),
    ("host_key_check", "off", "off disables verification; on requires a pin; accept-new trusts first key"),
    ("known_hosts", "", "known_hosts path; empty is treated as unset (no known_hosts file); set a real path or host_key_sha256 pin"),
    ("connect_mode", "shared", "shared multiplexes; dedicated opens one connection per session"),
    ("job_transport", "direct", "direct reuses the route; mux uses one helper channel"),
    ("sharing", "unknown", "exclusive, shared or unknown for benchmark trust"),
    ("node_info", [], "free-form operator hints for agents"),
    ("agent", [], "ordered remote agent entries with agent and model"),
    ("interactive_auth", False, "login/route 2FA; forces auto_connect off"),
    ("provision_command", [], "trusted argv run on the login node to print host:port"),
    ("provision_timeout", 900.0, "provision_command timeout seconds"),
    ("close_command", [], "trusted argv run remotely to release an allocation"),
    ("close_command_timeout", 120.0, "close_command timeout seconds"),
    ("connect_command", [], "trusted recovery argv run on the remote host"),
    ("connect_command_timeout", 120.0, "connect_command timeout seconds"),
    ("connect_command_mode", "on_failure", "on_failure or always"),
    ("auto_connect", False, "connect at gateway start and reload"),
    ("enabled", True, "false suspends the target; target-disable and target-enable write it"),
    (
        "route_control",
        "client",
        "client allows target clients; operator limits route control to admin/operator",
    ),
    ("connect_backoff_initial", 1.0, "initial reconnect backoff seconds"),
    ("connect_backoff_max", 60.0, "maximum reconnect backoff seconds"),
    ("root_mode", "fakeroot", "fakeroot or clean for private container jobs"),
    ("home_base", "/scratch/USER/computemcp-homes", "host base for per-client homes; keep outside storage-root"),
    ("clean_home", "benchmarks/run-42", "default private clean-home sub-path"),
    ("native_access", False, "explicit opt-in for containerless host access"),
    ("idle_stop", 0.0, "stop after idle seconds; 0 disables"),
    ("transport", "tunnel", "tunnel uses an SSH alias; direct dials host:port"),
    ("remote_host", "127.0.0.1", "forward endpoint host"),
    ("remote_port", 2222, "forward endpoint port"),
    ("proxy_jump", "", "optional jump alias dialed before the route alias"),
)
TARGET_BUNDLE_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("deploy-dir", "$HOME/computemcp/bundle", "remote dir shared by login and compute"),
    ("auto-deploy", True, "upload the bundle when its content marker differs"),
    ("provision-env", [], "remote shell lines run before the container runtime"),
)
TARGET_CONTAINER_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("storage-root", "/scratch/USER/computemcp", "remote root for sandbox and state; v2 homes default to <root>-homes"),
    ("image", "docker://ubuntu:24.04", "base image reference"),
    ("gpus", [], "GPU vendors; empty is CPU-only"),
    ("host-home", "$HOME/computemcp-homes/<target>/home", "host home trusted by the container"),
    ("sandbox", False, "informational sandbox flag"),
    ("build-location", "login", "login or compute; compute needs Slurm"),
    ("cpus", 1, "Docker/Podman CPU limit; 0 means no limit"),
    ("memory", "20G", "Docker/Podman memory limit; 0 or '0' means no limit"),
    ("shm-size", "4G", "size of /dev/shm in a new Docker/Podman container"),
    ("memory-swap", "20G", "total of memory and swap; equal to memory means no swap"),
    ("oom-score-adj", 500, "OOM score of a new Podman container; higher is killed first"),
)
TARGET_NODE_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("cpus", 24, "allocatable Slurm CPUs per node"),
    ("gpus", 4, "scheduler-visible GPU units per node"),
    ("memory", "378000M", "allocatable host memory with a unit"),
)
TARGET_ALLOCATION_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("default-gpus", 1, "default GPU count per node"),
    ("default-cpus", 4, "default CPU count"),
    ("single-node", "gpu-proportional", "gpu-proportional, cpu-proportional, full or exclusive"),
    ("multi-node", "full", "full or exclusive when nodes > 1"),
    ("max-nodes", 4, "upper bound for requested nodes"),
)
TARGET_SLURM_STAGE_SBATCH_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("mem", "100G", "fixed memory option; conflicts with memory mapping"),
    ("ntasks-per-node", 1, "one task per node for cpu mapping"),
)
TARGET_SLURM_STAGE_SRUN_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("ntasks-per-node", 1, "one task per node for cpu mapping"),
    ("cpu-bind", "none", "step CPU binding; none keeps scheduler defaults"),
)
TARGET_MAPPING_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("nodes", "nodes", "calculated nodes option spelling"),
    ("gpus-per-node", "gres", "gres or gpus-per-node"),
    ("cpus-per-node", "cpus-per-task", "cpus-per-task requires one task per node"),
    ("memory-per-node", "mem", "whole MiB M unit"),
    ("exclusive", "exclusive", "emitted only when the plan is exclusive"),
)
TARGET_SLURM_V2_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("cluster_id", "example-cluster", "stable cluster id; root or slurm table"),
    ("resource-pool", "rosi-site", "shared physical resource pool"),
    ("default-queue", "short", "named queue used when none is requested"),
    ("shared-queue", "short", "fixed shared queue; omit to disable shared access"),
)
INSPECT_OPERATIONS_OPT_OUT_HINT = (
    'allowed inspect views; absent operations defaults to all five; '
    'omit "nodes" from an explicit list to opt out of node inspection'
)
TARGET_INSPECT_V2_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    (
        "operations",
        list(DEFAULT_INSPECT_OPERATIONS),
        INSPECT_OPERATIONS_OPT_OUT_HINT,
    ),
    ("fields", ["partition-limits", "node-shapes", "gpu-types", "own-associations"], "discovery fields"),
    ("timeout-seconds", 10, "inspect command timeout"),
    ("max-output-bytes", 262144, "inspect output cap"),
    ("cache-seconds", 30, "inspect cache lifetime; 0 disables"),
    ("accounting-lookback-seconds", 86400, "sacct binding-recovery lookback"),
)
TARGET_TEST_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("pairs", [("account", "qos")], "account/QoS pairs; use instead of accounts and qos"),
    ("accounts", ["proj"], "approved accounts; pair with qos"),
    ("qos", ["normal"], "approved QoS names"),
    ("max-nodes", 1, "bounded test nodes"),
    ("max-gpus-per-node", 1, "bounded test GPUs per node"),
    ("max-cpus-per-node", 24, "bounded test CPUs per node"),
    ("max-mem-per-node", "64000M", "bounded test memory per node"),
    ("max-time", "00:30:00", "bounded test walltime"),
    ("max-attempts-per-draft", 5, "draft attempt budget"),
    ("min-interval-seconds", 15, "minimum seconds between attempts"),
)
TARGET_QUEUE_V2_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("partition", "gpu-debug", "physical Slurm partition"),
    ("account", "proj", "scheduler account or use-site-account"),
    ("qos", "debug", "scheduler QoS or use-site-qos"),
    ("use-site-account", True, "explicit site default account; mutually exclusive with account"),
    ("use-site-qos", True, "explicit site default QoS; mutually exclusive with qos"),
    ("default-environment", "development", "queue-local environment used by default"),
    ("default-time", "00:10:00", "default walltime; must not exceed limits.time"),
    ("limits", {}, "mandatory nested limit table with nodes and time"),
    ("node", {}, "optional complete queue-local node replacement"),
    ("allocation", {}, "optional complete queue-local allocation replacement"),
    ("stages", {}, "optional complete sbatch and srun replacement"),
    ("placement", {}, "optional queue placement policy; absent table=allow, present table without mode=allowlist"),
    ("provision-env", {}, "optional queue-local login and compute hooks"),
    ("test", {}, "optional queue-local bounded test policy"),
    ("environments", {}, "queue-local environment tables"),
)
TARGET_QUEUE_V2_LIMITS_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("nodes", 1, "mandatory queue node ceiling"),
    ("time", "00:30:00", "mandatory queue walltime ceiling"),
    ("gpus-per-node", 4, "optional GPU ceiling; omitted derives from resolved node"),
    ("cpus-per-node", 24, "optional CPU ceiling; omitted derives from resolved node"),
    ("mem-per-node", "378000M", "optional memory ceiling; omitted derives from resolved node"),
)
TARGET_QUEUE_V2_PLACEMENT_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("mode", "allow", "allow, allowlist or deny; an absent table means allow"),
    ("allowed-constraints", [], "approved atoms; [] denies this option in allow mode"),
    ("nodelist-nodes", [], "approved literal nodes; [] denies this option in allow mode"),
    ("excludable-nodes", [], "approved literal nodes; [] denies this option in allow mode"),
)
TARGET_QUEUE_V2_PROVISION_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("login", ["source /etc/profile.d/modules.sh"], "hook lines on the login node"),
    ("compute", ["source /etc/profile.d/modules.sh"], "hook lines on the compute node"),
)
TARGET_ENV_RECIPE_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("image", "docker://ubuntu:24.04", "base image reference"),
    ("gpus", ["nvidia"], "GPU vendors; [] clears inherited vendors"),
    ("sandbox", False, "informational sandbox flag"),
    ("build-location", "login", "login or compute"),
    ("architecture", "x86_64", "target architecture"),
    ("container_user", "developer", "non-root container username"),
    ("root_mode", "fakeroot", "fakeroot or clean"),
    ("clean-image", "/scratch/operator/prepared/recipe.sif", "prepared SIF for clean mode"),
    (
        "image-digest",
        "sha256:" + "0" * 64,
        "expected SHA-256 digest for clean mode",
    ),
    ("build-revision", "recipe-2026-01", "build/rebuild rotation token"),
)
TARGET_ENV_LOCAL_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("image", "docker://ubuntu:24.04", "base image reference"),
    ("gpus", ["nvidia"], "GPU vendors; [] clears inherited vendors"),
    ("sandbox", False, "informational sandbox flag"),
    ("build-location", "login", "login or compute"),
    ("architecture", "x86_64", "target architecture"),
    ("container_user", "developer", "non-root container username"),
    ("root_mode", "fakeroot", "fakeroot or clean"),
    ("clean-image", "/scratch/operator/prepared/env.sif", "prepared SIF for clean mode"),
    (
        "image-digest",
        "sha256:" + "0" * 64,
        "expected SHA-256 digest for clean mode",
    ),
    ("build-revision", "dev-rebuild-2026-01", "local build/rebuild rotation token"),
    (
        "host_key_sha256",
        "SHA256:REPLACE_WITH_ENVIRONMENT_CONTAINER_KEY",
        "environment-owned container host-key pin",
    ),
    ("nodes", 1, "default nodes for this environment"),
    ("gpus-per-node", 1, "default GPUs per node"),
    ("cpus-per-node", 4, "default CPUs per node"),
    ("mem-per-node", "64000M", "default memory per node"),
    ("walltime", "00:10:00", "default walltime"),
)
RESOURCE_POOL_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("max-active-jobs", 8, "simultaneous active jobs in the pool"),
    ("max-total-nodes", 8, "aggregate node ceiling"),
    ("max-total-gpus", 32, "aggregate GPU ceiling"),
    ("max-total-cpus", 768, "aggregate CPU ceiling"),
    ("max-total-memory", "2048000M", "aggregate memory ceiling"),
    ("max-submissions-per-minute", 10, "submission rate limit"),
    ("max-inspections-per-minute", 30, "inspection rate limit"),
    ("max-tests-per-minute", 4, "test rate limit"),
)
RESOURCE_POOL_PARTITION_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("max-active-jobs", 3, "partition active-job ceiling"),
    ("max-total-nodes", 4, "partition node ceiling"),
    ("max-total-gpus", 16, "partition GPU ceiling"),
    ("max-total-cpus", 384, "partition CPU ceiling"),
    ("max-total-memory", "1024000M", "partition memory ceiling"),
)
DRAFTS_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("lifetime-minutes", 30, "draft lifetime minutes"),
    ("max-live-per-principal-per-source", 8, "live drafts per principal and source"),
    ("max-live-total-per-principal", 16, "live drafts per principal"),
    ("max-revisions", 8, "revisions kept per draft"),
    ("attempt-budget", 5, "test attempt budget"),
    ("min-interval-seconds", 15, "minimum seconds between attempts"),
    ("test-only-concurrency-per-route", 1, "concurrent test-only runs per route"),
    ("process-kill-grace-seconds", 2, "grace period before killing a test process"),
    ("max-stale-display-seconds", 300, "stale display window"),
    ("response-max-bytes", 1048576, "draft response size cap"),
    ("inspect-concurrency-per-route", 4, "concurrent inspections per route"),
    ("inspect-concurrency-per-principal", 2, "concurrent inspections per principal"),
)
PAGINATION_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("default", 100, "default page size"),
    ("max", 500, "maximum page size"),
    ("cursor-ttl-seconds", 600, "cursor lifetime seconds"),
    ("cursor-max-offset", 10000, "maximum cursor offset"),
)
CLIENT_V2_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("token", "REPLACE_WITH_PROJECT_TOKEN", "inline token; hashed on load"),
    ("token_hash", "sha256:" + "0" * 64, "hashed token instead of inline token"),
    ("label", "project label", "display label"),
    ("admin", False, "explicit operator administrator; never implied by access"),
    ("access", {}, "explicit access tree; empty grants nothing"),
    ("resource_limits", {}, "cross-target pool budgets"),
    ("presets", {}, "explicit locked-preset grants"),
)
CLIENT_ACCESS_TARGET_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("max-jobs", 1, "target-wide private job cap"),
    ("shared-create", False, "allow creating the fixed shared job"),
    ("environment-limits", {"development": 1}, "target-wide cap per environment name"),
)
CLIENT_ACCESS_QUEUE_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("environments", ["development"], "granted environments; empty hides the queue"),
    ("max-jobs", 1, "queue private job cap"),
    ("test", False, "bounded test-only grants for this queue"),
    ("associations", False, "own-associations inspect grant"),
    ("shared-use", False, "attach/use the fixed shared job"),
)
PRESET_DEFINITION_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("target", "rosi", "physical anchor target"),
    ("inherits", "preset-base", "parent preset alias for lock inheritance"),
    ("queue", "gpu-v100", "locked queue alias"),
    ("environment", "development", "locked environment name"),
    ("allocation.nodes", 1, "locked node count"),
    ("allocation.mode", "gpu-proportional", "locked allocation mode"),
    ("allocation.gpus-per-node", 1, "locked GPUs per node"),
    ("allocation.cpus-per-node", 4, "locked CPUs per node"),
    ("allocation.mem-per-node", "32000M", "locked memory per node"),
    ("slurm.sbatch.time", "00:15:00", "locked walltime"),
)
PRESET_GRANT_OPTIONALS: tuple[tuple[str, object, str], ...] = (
    ("max-jobs", 1, "simultaneous active jobs allowed through this alias"),
)

SCHEMA_OPTIONAL_KEYS: dict[str, tuple[tuple[str, object, str], ...]] = {
    "server": SERVER_OPTIONALS,
    "ssh": SSH_OPTIONALS,
    "sessions": SESSION_OPTIONALS,
    "auth": AUTH_OPTIONALS,
    "target_root": TARGET_ROOT_OPTIONALS,
    "target_bundle": TARGET_BUNDLE_OPTIONALS,
    "target_container": TARGET_CONTAINER_OPTIONALS,
    "target_node": TARGET_NODE_OPTIONALS,
    "target_allocation": TARGET_ALLOCATION_OPTIONALS,
    "target_slurm_sbatch": TARGET_SLURM_STAGE_SBATCH_OPTIONALS,
    "target_slurm_srun": TARGET_SLURM_STAGE_SRUN_OPTIONALS,
    "target_slurm_mapping": TARGET_MAPPING_OPTIONALS,
    "target_slurm_v2": TARGET_SLURM_V2_OPTIONALS,
    "target_inspect_v2": TARGET_INSPECT_V2_OPTIONALS,
    "target_test": TARGET_TEST_OPTIONALS,
    "target_queue_v2": TARGET_QUEUE_V2_OPTIONALS,
    "target_queue_v2_limits": TARGET_QUEUE_V2_LIMITS_OPTIONALS,
    "target_queue_v2_placement": TARGET_QUEUE_V2_PLACEMENT_OPTIONALS,
    "target_queue_v2_provision": TARGET_QUEUE_V2_PROVISION_OPTIONALS,
    "target_env_recipe": TARGET_ENV_RECIPE_OPTIONALS,
    "target_env_local": TARGET_ENV_LOCAL_OPTIONALS,
    "resource_pool": RESOURCE_POOL_OPTIONALS,
    "resource_pool_partition": RESOURCE_POOL_PARTITION_OPTIONALS,
    "drafts": DRAFTS_OPTIONALS,
    "pagination": PAGINATION_OPTIONALS,
    "client_v2": CLIENT_V2_OPTIONALS,
    "client_access_target": CLIENT_ACCESS_TARGET_OPTIONALS,
    "client_access_queue": CLIENT_ACCESS_QUEUE_OPTIONALS,
    "preset_definition": PRESET_DEFINITION_OPTIONALS,
    "preset_grant": PRESET_GRANT_OPTIONALS,
}


def _commented_defaults(
    entries: Sequence[tuple[str, object] | tuple[str, object, str]],
    *,
    skip: tuple[str, ...] = (),
) -> list[str]:
    """Render unset options as ``# key = default`` discovery lines.

    ``entries`` pairs a TOML key (spelled exactly as the loader reads it) with
    its loader default and an optional short hint; ``skip`` names keys already
    emitted uncommented in the same table, so a key is never present both ways.
    """
    skipped = set(skip)
    lines: list[str] = []
    for entry in entries:
        if len(entry) == 3:
            key, value, hint = entry
        else:
            key, value = entry
            hint = ""
        if key in skipped:
            continue
        line = f"# {key} = {_toml_value(value)}"
        if hint:
            line += f"  # {hint}"
        lines.append(line)
    return lines


# ---------------------------------------------------------------------------
# Managed Slurm policy snippets (documented new schema names)
# ---------------------------------------------------------------------------
_POOL_PARTITION_KEYS = (
    "max-active-jobs",
    "max-total-nodes",
    "max-total-gpus",
    "max-total-cpus",
    "max-total-memory",
)


def _canonical_memory_text(value: object, *, where: str) -> str:
    """Validate a memory quantity and return its canonical whole-MiB spelling."""
    return f"{parse_memory_mib_exact(value, where=where)}M"


def _render_duration(value: object, *, where: str) -> str:
    """Validate a duration and render it in canonical quoted ``HH:MM:SS`` form.

    Validating the stripped text is not enough: emitting the original string
    would carry trailing newlines or surrounding whitespace into TOML.  Always
    render the parsed canonical duration so the emitted literal reloads.
    """
    minutes = parse_duration_minutes_exact(value, where=where)
    return _toml_str(format_duration_minutes(minutes))


def _literal(value: object, what: str) -> str:
    if not isinstance(value, str):
        raise ConfigError(f"{what} must be a string")
    return validate_literal_name(value, what=what)


def _test_policy_literal(
    value: object, what: str, *, allow_site_default: bool
) -> str:
    if (
        allow_site_default
        and isinstance(value, str)
        and value == SITE_DEFAULT_SENTINEL
    ):
        return value
    try:
        return _literal(value, what)
    except ConfigError:
        if isinstance(value, str) and value == SITE_DEFAULT_SENTINEL:
            raise ConfigError(
                f"{what}: the site-default sentinel {SITE_DEFAULT_SENTINEL!r} "
                "is not valid for this test policy"
            ) from None
        raise


def _normalize_test_policy_pairs(
    pairs: Sequence[object], *, allow_site_default: bool
) -> tuple[tuple[str, str], ...]:
    normalized: list[tuple[str, str]] = []
    for pair in pairs:
        if not isinstance(pair, (tuple, list)) or len(pair) != 2:
            raise ConfigError("test policy pairs must be (account, qos) pairs")
        account, qos = pair
        normalized.append(
            (
                _test_policy_literal(
                    account, "account name", allow_site_default=allow_site_default
                ),
                _test_policy_literal(
                    qos, "qos name", allow_site_default=allow_site_default
                ),
            )
        )
    return tuple(normalized)


def _render_pairs(
    pairs: Sequence[object], *, allow_site_default: bool = True
) -> str:
    normalized = _normalize_test_policy_pairs(
        pairs, allow_site_default=allow_site_default
    )
    rendered = [
        f"{{ account = {_toml_str(account)}, qos = {_toml_str(qos)} }}"
        for account, qos in normalized
    ]
    return "[" + ", ".join(rendered) + "]"


def _v2_queue_scalar_lines(
    alias: str, profile: QueueProfileAnswers
) -> list[str]:
    """Validate and render config v2 queue scalars (before any child table)."""
    lines = [
        f"partition = {_toml_str(_literal(profile.partition, 'partition name'))}"
    ]
    if profile.use_site_account and profile.account is not None:
        raise ConfigError(
            f"queue {alias!r} sets both account and use-site-account"
        )
    if profile.use_site_account:
        lines.append("use-site-account = true")
        lines.append('# account = "REPLACE_WITH_ACCOUNT"  # alternative to use-site-account')
    elif profile.account is not None:
        lines.append(
            f"account = {_toml_str(_literal(profile.account, 'account name'))}"
        )
        lines.append(
            "# use-site-account = true  # explicit site default; mutually exclusive with account"
        )
    else:
        raise ConfigError(
            f"queue {alias!r} requires account or use-site-account = true"
        )
    if profile.use_site_qos and profile.qos is not None:
        raise ConfigError(f"queue {alias!r} sets both qos and use-site-qos")
    if profile.use_site_qos:
        lines.append("use-site-qos = true")
        lines.append('# qos = "REPLACE_WITH_QOS"  # alternative to use-site-qos')
    elif profile.qos is not None:
        lines.append(f"qos = {_toml_str(_literal(profile.qos, 'qos name'))}")
        lines.append(
            "# use-site-qos = true  # explicit site default; mutually exclusive with qos"
        )
    else:
        raise ConfigError(f"queue {alias!r} requires qos or use-site-qos = true")
    lines.append(
        "default-time = "
        + _render_duration(
            profile.default_time, where=f"queue {alias!r} default-time"
        )
    )
    return lines


def _v2_queue_limits_lines(
    alias: str,
    profile: QueueProfileAnswers,
    *,
    node_gpus_limit: int | None = None,
    node_cpus_limit: int | None = None,
    node_memory_mib_limit: int | None = None,
) -> list[str]:
    """Validate and render the mandatory v2 ``limits`` child table body.

    Explicit per-node ceilings are checked against the effective node shape
    (complete queue node override when present, otherwise the base target
    node), matching the loader invariant in ``_parse_queue_limits_v2``.
    """
    nodes = _validate_positive_int(
        profile.max_nodes, f"queue {alias!r} limits.nodes"
    )
    node_values = (
        profile.node_cpus,
        profile.node_gpus,
        profile.node_memory,
    )
    if (
        node_gpus_limit is None
        and node_cpus_limit is None
        and node_memory_mib_limit is None
        and any(value is not None for value in node_values)
    ):
        if any(value is None for value in node_values):
            raise ConfigError(
                f"queue {alias!r} node override requires node_cpus, "
                "node_gpus and node_memory together"
            )
        node_cpus_limit = _validate_positive_int(
            profile.node_cpus, f"queue {alias!r} node.cpus"
        )
        node_gpus_limit = _validate_positive_int(
            profile.node_gpus,
            f"queue {alias!r} node.gpus",
            allow_zero=True,
        )
        node_memory_mib_limit = parse_memory_mib_exact(
            profile.node_memory,
            where=f"queue {alias!r} node.memory",
        )
    max_time = parse_duration_minutes_exact(
        profile.max_time, where=f"queue {alias!r} limits.time"
    )
    default_time = parse_duration_minutes_exact(
        profile.default_time, where=f"queue {alias!r} default-time"
    )
    if default_time > max_time:
        raise ConfigError(
            f"queue {alias!r} default-time must not exceed limits.time "
            f"({default_time} > {max_time} minutes)"
        )
    lines = [
        f"nodes = {nodes}",
        f"time = {_toml_str(format_duration_minutes(max_time))}",
    ]
    active: set[str] = set()
    if profile.limits_gpus_per_node is not None:
        gpus = _validate_positive_int(
            profile.limits_gpus_per_node,
            f"queue {alias!r} limits.gpus-per-node",
            allow_zero=True,
        )
        if node_gpus_limit is not None and gpus > node_gpus_limit:
            raise ConfigError(
                f"queue {alias!r} limits.gpus-per-node must not exceed the "
                f"resolved node shape gpus {node_gpus_limit}"
            )
        lines.append(f"gpus-per-node = {gpus}")
        active.add("gpus-per-node")
    if profile.limits_cpus_per_node is not None:
        cpus = _validate_positive_int(
            profile.limits_cpus_per_node,
            f"queue {alias!r} limits.cpus-per-node",
        )
        if node_cpus_limit is not None and cpus > node_cpus_limit:
            raise ConfigError(
                f"queue {alias!r} limits.cpus-per-node must not exceed the "
                f"resolved node shape cpus {node_cpus_limit}"
            )
        lines.append(f"cpus-per-node = {cpus}")
        active.add("cpus-per-node")
    if profile.limits_mem_per_node is not None:
        memory_mib = parse_memory_mib_exact(
            profile.limits_mem_per_node,
            where=f"queue {alias!r} limits.mem-per-node",
        )
        if node_memory_mib_limit is not None and memory_mib > node_memory_mib_limit:
            raise ConfigError(
                f"queue {alias!r} limits.mem-per-node must not exceed the "
                f"resolved node shape memory {node_memory_mib_limit} MiB"
            )
        lines.append(f"mem-per-node = {_toml_str(f'{memory_mib}M')}")
        active.add("mem-per-node")
    # Commented optional per-node ceilings: omitting them tracks the resolved
    # node shape on reload, while an explicit value (including zero GPUs or an
    # equal pin) fixes an absolute ceiling.
    default_gpus = (
        profile.node_gpus
        if profile.node_gpus is not None
        else profile.max_gpus_per_node
    )
    if default_gpus is None:
        default_gpus = 0
    default_cpus = (
        profile.node_cpus
        if profile.node_cpus is not None
        else profile.max_cpus_per_node
    )
    default_memory = (
        profile.node_memory
        if profile.node_memory is not None
        else profile.max_mem_per_node
    )
    default_memory_text = (
        _canonical_memory_text(
            default_memory,
            where=f"queue {alias!r} limits.mem-per-node default",
        )
        if "mem-per-node" not in active
        else default_memory
    )
    lines += _commented_defaults(
        [
            (
                "gpus-per-node",
                default_gpus,
                "optional; omitted derives from the resolved node",
            ),
            (
                "cpus-per-node",
                default_cpus,
                "optional; omitted derives from the resolved node",
            ),
            (
                "mem-per-node",
                default_memory_text,
                "optional; omitted derives from the resolved node",
            ),
        ],
        skip=tuple(active),
    )
    return lines


def render_inspect_block(
    target_name: str,
    operations: Sequence[str],
    *,
    timeout_seconds: int | None = None,
    max_output_bytes: int | None = None,
    cache_seconds: int | None = None,
    fields: Sequence[str] | None = None,
    operations_commented: bool = False,
) -> str:
    """Render an operator-approved config v2 ``[targets.X.slurm.inspect]`` table.

    ``fields`` carries the config v2 discovery fields; it is omitted when
    ``None``.  ``operations_commented`` renders the default operations line as
    a comment so the loader applies the documented opt-out default.
    """
    target = validate_target_name(target_name)
    ops = list(operations)
    if not ops or len(ops) != len(set(ops)):
        raise ConfigError("inspect operations must be a non-empty unique list")
    for op in ops:
        if not isinstance(op, str) or op not in INSPECT_OPERATIONS:
            raise ConfigError(f"unsupported inspect operation {op!r}")
    operations_line = f"operations = {_toml_array(tuple(ops))}"
    if operations_commented:
        operations_line = (
            f"# {operations_line}  # "
            'omit "nodes" from an explicit list to opt out of node inspection'
        )
    lines = [
        f"[{_toml_key_path(('targets', target, 'slurm', 'inspect'))}]",
        operations_line,
    ]
    inspect_active = {"operations"}
    if fields is not None:
        field_list = [_literal(item, "inspect field") for item in fields]
        if not field_list or len(field_list) != len(set(field_list)):
            raise ConfigError("inspect fields must be a non-empty unique list")
        for field in field_list:
            if field not in DISCOVERY_FIELDS:
                raise ConfigError(f"unsupported inspect field {field!r}")
        lines.append(f"fields = {_toml_array(tuple(field_list))}")
        inspect_active.add("fields")
    if timeout_seconds is not None:
        timeout = _validate_positive_int(timeout_seconds, "inspect timeout-seconds")
        if timeout > MAX_INSPECTION_TIMEOUT_SECONDS:
            raise ConfigError(
                f"inspect timeout-seconds must be <= {MAX_INSPECTION_TIMEOUT_SECONDS}"
            )
        lines.append(f"timeout-seconds = {timeout}")
        inspect_active.add("timeout-seconds")
    if max_output_bytes is not None:
        max_output = _validate_positive_int(
            max_output_bytes, "inspect max-output-bytes"
        )
        if max_output > MAX_INSPECTION_OUTPUT_BYTES:
            raise ConfigError(
                f"inspect max-output-bytes must be <= {MAX_INSPECTION_OUTPUT_BYTES}"
            )
        lines.append(f"max-output-bytes = {max_output}")
        inspect_active.add("max-output-bytes")
    if cache_seconds is not None:
        lines.append(
            f"cache-seconds = {_validate_positive_int(cache_seconds, 'inspect cache-seconds', allow_zero=True)}"
        )
        inspect_active.add("cache-seconds")
    lines += _commented_defaults(
        TARGET_INSPECT_V2_OPTIONALS, skip=tuple(inspect_active)
    )
    return "\n".join(lines) + "\n"


def _render_active_mapping_lines(
    target_name: str, stage: str, keys: tuple[str, ...]
) -> list[str]:
    """Render one active calculated-value mapping table for a generated target.

    The mapping owns every calculated field it names, so the preview and
    submission emit the mapped spelling instead of the implicit defaults.
    """
    target = validate_target_name(target_name)
    entries = {
        key: (value, hint) for key, value, hint in TARGET_MAPPING_OPTIONALS
    }
    lines = [
        f"[{_toml_key_path(('targets', target, 'slurm', stage, 'mapping'))}]"
    ]
    for key in keys:
        if key not in entries:
            raise ConfigError(f"unknown Slurm mapping key {key!r}")
        value, hint = entries[key]
        line = f"{key} = {_toml_value(value)}"
        if hint:
            line += f"  # {hint}"
        lines.append(line)
    return lines


def _test_policy_field_lines(
    policy: TestPolicyAnswers, *, allow_site_default: bool = True
) -> list[str]:
    if policy.pairs and (policy.accounts or policy.qos):
        raise ConfigError(
            "test policy must use either pairs or accounts with qos, never both"
        )
    if policy.pairs:
        normalized_pairs = _normalize_test_policy_pairs(
            policy.pairs, allow_site_default=allow_site_default
        )
        if len(normalized_pairs) != len(set(normalized_pairs)):
            raise ConfigError("test policy pairs contains duplicates")
        association_lines = [
            f"pairs = {_render_pairs(normalized_pairs, allow_site_default=allow_site_default)}"
        ]
    else:
        if not policy.accounts or not policy.qos:
            raise ConfigError(
                "test policy requires either pairs or both accounts and qos"
            )
        accounts = [
            _test_policy_literal(
                item, "account name", allow_site_default=allow_site_default
            )
            for item in policy.accounts
        ]
        qos = [
            _test_policy_literal(
                item, "qos name", allow_site_default=allow_site_default
            )
            for item in policy.qos
        ]
        if len(accounts) != len(set(accounts)) or len(qos) != len(set(qos)):
            raise ConfigError("test policy accounts/qos contains duplicates")
        association_lines = [
            f"accounts = {_toml_array(tuple(accounts))}",
            f"qos = {_toml_array(tuple(qos))}",
        ]
    max_nodes = _validate_positive_int(policy.max_nodes, "test max-nodes")
    max_gpus = _validate_positive_int(
        policy.max_gpus_per_node, "test max-gpus-per-node", allow_zero=True
    )
    max_cpus = _validate_positive_int(
        policy.max_cpus_per_node, "test max-cpus-per-node"
    )
    attempts = _validate_positive_int(
        policy.max_attempts_per_draft, "test max-attempts-per-draft"
    )
    interval = _validate_positive_int(
        policy.min_interval_seconds,
        "test min-interval-seconds",
        allow_zero=True,
    )
    return [
        *association_lines,
        f"max-nodes = {max_nodes}",
        f"max-gpus-per-node = {max_gpus}",
        f"max-cpus-per-node = {max_cpus}",
        "max-mem-per-node = "
        + _render_memory_quantity(
            policy.max_mem_per_node, where="test max-mem-per-node"
        ),
        "max-time = "
        + _render_duration(policy.max_time, where="test max-time"),
        f"max-attempts-per-draft = {attempts}",
        f"min-interval-seconds = {interval}",
    ]


def render_resource_pool_block(pool: ResourcePoolAnswers) -> str:
    """Render one operator-approved config v2 ``[resource_pools.<name>]``."""
    name = _literal(pool.name, "resource pool name")
    active_jobs = _validate_positive_int(
        pool.max_active_jobs, "pool max-active-jobs"
    )
    total_nodes = _validate_positive_int(
        pool.max_total_nodes, "pool max-total-nodes"
    )
    total_gpus = _validate_positive_int(
        pool.max_total_gpus, "pool max-total-gpus", allow_zero=True
    )
    total_cpus = _validate_positive_int(
        pool.max_total_cpus, "pool max-total-cpus"
    )
    total_memory_mib = parse_memory_mib_exact(
        pool.max_total_memory, where="pool max-total-memory"
    )
    pool_maxima = {
        "max-active-jobs": active_jobs,
        "max-total-nodes": total_nodes,
        "max-total-gpus": total_gpus,
        "max-total-cpus": total_cpus,
        "max-total-memory": total_memory_mib,
    }
    lines = [
        f"[{_toml_key_path(('resource_pools', name))}]",
        f"max-active-jobs = {active_jobs}",
        f"max-total-nodes = {total_nodes}",
        f"max-total-gpus = {total_gpus}",
        f"max-total-cpus = {total_cpus}",
        f"max-total-memory = {_toml_str(f'{total_memory_mib}M')}",
        f"max-submissions-per-minute = {_validate_positive_int(pool.max_submissions_per_minute, 'pool max-submissions-per-minute')}",
        f"max-inspections-per-minute = {_validate_positive_int(pool.max_inspections_per_minute, 'pool max-inspections-per-minute')}",
        f"max-tests-per-minute = {_validate_positive_int(pool.max_tests_per_minute, 'pool max-tests-per-minute')}",
    ]
    if not pool.partitions:
        lines.extend(
            [
                "#",
                "# Optional partition narrowing (comments only; omitted dimensions",
                "# inherit the pool value):",
                f"# [{_toml_key_path(('resource_pools', name, 'partitions', 'gpu-debug'))}]",
                *_commented_defaults(RESOURCE_POOL_PARTITION_OPTIONALS),
            ]
        )
    for partition, limits in sorted(pool.partitions.items()):
        part = _literal(partition, "partition name")
        if not isinstance(limits, Mapping):
            raise ConfigError(
                f"resource pool {name!r} partition {part!r} limits must be a table"
            )
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('resource_pools', name, 'partitions', part))}]"
        )
        partition_active: set[str] = set()
        for key, raw_value in limits.items():
            if key not in _POOL_PARTITION_KEYS:
                raise ConfigError(f"unsupported resource pool partition key {key!r}")
            where = f"resource_pools.{name}.partitions.{part}.{key}"
            if key == "max-total-memory":
                parsed = parse_limit_memory_mib(raw_value, where=where)
                rendered = _toml_str("0" if parsed == 0 else f"{parsed}M")
            else:
                parsed = _validate_positive_int(
                    raw_value,
                    where,
                    allow_zero=True,
                )
                rendered = str(parsed)
            if parsed > pool_maxima[key]:
                raise ConfigError(
                    f"{where} must not exceed the pool maximum "
                    f"{pool_maxima[key]}"
                )
            lines.append(f"{key} = {rendered}")
            partition_active.add(key)
        lines += _commented_defaults(
            RESOURCE_POOL_PARTITION_OPTIONALS, skip=tuple(partition_active)
        )
    return "\n".join(lines) + "\n"


def _append_resource_pool_block_locked(
    config_path: Path, pool: ResourcePoolAnswers
) -> None:
    """Append one default pool table; caller holds ``config_path``'s lock."""
    block = render_resource_pool_block(pool).rstrip("\n")
    existing = config_path.read_text()
    if existing and not existing.endswith("\n"):
        existing += "\n"
    updated = existing.rstrip("\n") + "\n\n" + block + "\n"
    _atomic_write(config_path, updated, mode=_existing_mode(config_path))


def _append_resource_pool_block(
    config_path: Path, pool: ResourcePoolAnswers
) -> None:
    """Append one default pool table under the shared config file lock."""
    config_path = Path(config_path)
    with _path_locks([config_path]):
        _append_resource_pool_block_locked(config_path, pool)


# ---------------------------------------------------------------------------
# Config v2 (queue-local environments and access trees) renderers
# ---------------------------------------------------------------------------
def _v2_validate_path(value: str, what: str) -> str:
    return _validate_safe_absolute_path_text(value, what=what)


def _v2_environment_lines(
    env: QueueEnvironmentAnswers, *, recipe: bool
) -> list[str]:
    name = validate_target_name(env.name)
    where = f"environment {name!r}"
    lines: list[str] = []
    active: set[str] = set()
    if env.image is not None:
        if not isinstance(env.image, str) or not _V2_IMAGE_RE.match(env.image):
            raise ConfigError(f"{where}: image is invalid")
        lines.append(f"image = {_toml_str(env.image)}")
        active.add("image")
    if env.gpus is not None:
        if not isinstance(env.gpus, (list, tuple)) or isinstance(env.gpus, str):
            raise ConfigError(f"{where}: gpus must be an array of vendor names")
        gpus: list[str] = []
        for item in env.gpus:
            if not isinstance(item, str) or item not in GPU_VENDORS:
                raise ConfigError(f"{where}: unsupported GPU vendor {item!r}")
            if item in gpus:
                raise ConfigError(f"{where}: duplicate GPU vendor {item!r}")
            gpus.append(item)
        lines.append(f"gpus = {_toml_array(tuple(gpus))}")
        active.add("gpus")
    if env.sandbox is not None:
        if type(env.sandbox) is not bool:
            raise ConfigError(f"{where}: sandbox must be true or false")
        lines.append(f"sandbox = {'true' if env.sandbox else 'false'}")
        active.add("sandbox")
    if env.build_location is not None:
        location = env.build_location
        if location not in ("login", "compute"):
            raise ConfigError(f"{where}: build-location must be login or compute")
        lines.append(f"build-location = {_toml_str(location)}")
        active.add("build-location")
    if env.architecture is not None:
        if not isinstance(env.architecture, str) or not _V2_ARCHITECTURE_RE.match(
            env.architecture
        ):
            raise ConfigError(f"{where}: architecture is invalid")
        lines.append(f"architecture = {_toml_str(env.architecture)}")
        active.add("architecture")
    if env.host_key_sha256 is not None:
        if recipe:
            raise ConfigError(
                f"{where}: host_key_sha256 belongs to a queue-local environment, "
                "not a target recipe"
            )
        if not isinstance(env.host_key_sha256, str) or not env.host_key_sha256.startswith(
            "SHA256:"
        ) or len(env.host_key_sha256) < 12:
            raise ConfigError(f"{where}: host_key_sha256 must look like 'SHA256:...'")
        lines.append(f"host_key_sha256 = {_toml_str(env.host_key_sha256)}")
        active.add("host_key_sha256")
    if env.container_user is not None:
        if (
            not isinstance(env.container_user, str)
            or not CONTAINER_USER_RE.match(env.container_user)
            or env.container_user == "root"
        ):
            raise ConfigError(
                f"{where}: container_user must be a non-root container username"
            )
        lines.append(f"container_user = {_toml_str(env.container_user)}")
        active.add("container_user")
    if env.root_mode is not None:
        if env.root_mode not in ROOT_MODES:
            raise ConfigError(
                f"{where}: root_mode must be one of {', '.join(ROOT_MODES)}"
            )
        lines.append(f"root_mode = {_toml_str(env.root_mode)}")
        active.add("root_mode")
    if env.clean_image is not None:
        clean_image = _v2_validate_path(
            env.clean_image, f"{where}: clean-image"
        )
        lines.append(f"clean-image = {_toml_str(clean_image)}")
        active.add("clean-image")
    if env.image_digest is not None:
        if not isinstance(env.image_digest, str) or not _V2_IMAGE_DIGEST_RE.match(
            env.image_digest
        ):
            raise ConfigError(f"{where}: image-digest must look like 'sha256:<64 hex>'")
        lines.append(f"image-digest = {_toml_str(env.image_digest)}")
        active.add("image-digest")
    if env.build_revision is not None:
        try:
            _validate_v2_build_revision(env.build_revision, what=f"{where}: build-revision")
        except ConfigError as exc:
            raise ConfigError(str(exc)) from exc
        lines.append(f"build-revision = {_toml_str(env.build_revision)}")
        active.add("build-revision")
    if env.root_mode == "clean":
        # Explicit clean_image + image_digest is operator mode and may name an
        # image other than the fakeroot image; derived mode applies only when
        # both keys are absent.
        from .slurm_policy import clean_source_for

        try:
            clean_source = clean_source_for(
                "clean", env.clean_image, env.image_digest
            )
        except ValueError as exc:
            raise ConfigError(f"{where}: {exc}") from exc
        if env.image is not None:
            raise ConfigError(
                f"{where}: clean root_mode conflicts with explicit image"
            )
        if env.build_location is not None:
            raise ConfigError(
                f"{where}: clean root_mode conflicts with explicit build-location"
            )
        if clean_source == "derived" and env.host_key_sha256 is not None:
            raise ConfigError(
                f"{where}: derived clean root_mode conflicts with explicit "
                "host_key_sha256"
            )
    elif (env.clean_image is not None or env.image_digest is not None) and (
        env.root_mode != "clean"
    ):
        raise ConfigError(
            f"{where}: clean_image/image_digest require root_mode 'clean'"
        )
    allocation_fields = (
        ("nodes", env.nodes, False),
        ("gpus-per-node", env.gpus_per_node, False),
        ("cpus-per-node", env.cpus_per_node, False),
    )
    if recipe:
        for key, value, _ in allocation_fields:
            if value is not None:
                raise ConfigError(
                    f"{where}: allocation default {key!r} belongs to a "
                    "queue-local environment, not a target recipe"
                )
        if env.mem_per_node is not None or env.walltime is not None:
            raise ConfigError(
                f"{where}: allocation defaults belong to a queue-local "
                "environment, not a target recipe"
            )
        lines += _commented_defaults(
            TARGET_ENV_RECIPE_OPTIONALS, skip=tuple(active)
        )
        return lines
    for key, value, _ in allocation_fields:
        if value is not None:
            validated = _validate_positive_int(value, f"{where}: {key}")
            lines.append(f"{key} = {validated}")
            active.add(key)
    if env.mem_per_node is not None:
        lines.append(
            "mem-per-node = "
            + _render_memory_quantity(
                env.mem_per_node, where=f"{where}: mem-per-node"
            )
        )
        active.add("mem-per-node")
    if env.walltime is not None:
        lines.append(
            "walltime = "
            + _render_duration(env.walltime, where=f"{where}: walltime")
        )
        active.add("walltime")
    lines += _commented_defaults(
        TARGET_ENV_LOCAL_OPTIONALS, skip=tuple(active)
    )
    return lines


def render_v2_environment_recipe_block(
    target_name: str, env: QueueEnvironmentAnswers
) -> str:
    """Render an operator-approved reusable ``[targets.T.environments.<name>]``."""
    target = validate_target_name(target_name)
    name = validate_target_name(env.name)
    lines = [f"[{_toml_key_path(('targets', target, 'environments', name))}]"]
    lines += _v2_environment_lines(env, recipe=True)
    return "\n".join(lines) + "\n"


def render_v2_queue_environment_block(
    target_name: str, queue_alias: str, env: QueueEnvironmentAnswers
) -> str:
    """Render an operator-approved ``[targets.T.queues.Q.environments.<name>]``."""
    target = validate_target_name(target_name)
    alias = validate_target_name(queue_alias)
    name = validate_target_name(env.name)
    lines = [
        f"[{_toml_key_path(('targets', target, 'queues', alias, 'environments', name))}]"
    ]
    lines += _v2_environment_lines(env, recipe=False)
    return "\n".join(lines) + "\n"


def _v2_provision_env_lines(values: Sequence[str], what: str) -> list[str]:
    if isinstance(values, (str, bytes, bytearray)) or not isinstance(
        values, Sequence
    ):
        raise ConfigError(
            f"{what} must be a sequence of non-empty single-line strings"
        )
    rendered: list[str] = []
    for value in values:
        if (
            not isinstance(value, str)
            or not value
            or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
        ):
            raise ConfigError(f"{what} entries must be non-empty single-line strings")
        if not value.strip():
            raise ConfigError(f"{what} entries must be non-empty single-line strings")
        rendered.append(value)
    return rendered


def _v2_queue_node_shape_hints(profile: QueueProfileAnswers) -> tuple[int, int]:
    """Return effective node CPU/GPU hints for a queue profile."""
    node_cpus = (
        profile.node_cpus
        if profile.node_cpus is not None
        else profile.max_cpus_per_node
    )
    node_gpus = (
        profile.node_gpus
        if profile.node_gpus is not None
        else profile.max_gpus_per_node
    )
    if node_cpus is None:
        node_cpus = 24
    if node_gpus is None:
        node_gpus = 0
    if profile.limits_cpus_per_node is not None:
        node_cpus = min(node_cpus, profile.limits_cpus_per_node)
    if profile.limits_gpus_per_node is not None:
        node_gpus = min(node_gpus, profile.limits_gpus_per_node)
    return node_cpus, node_gpus


def _v2_queue_effective_memory_mib(
    alias: str, profile: QueueProfileAnswers
) -> int:
    """Return the effective queue memory ceiling hint in MiB."""
    node_memory = (
        profile.node_memory
        if profile.node_memory is not None
        else profile.max_mem_per_node
    )
    memory_mib = parse_memory_mib_exact(
        node_memory if node_memory is not None else "64000M",
        where=f"queue {alias!r} test max-mem-per-node hint",
    )
    if profile.limits_mem_per_node is not None:
        limit_mib = parse_memory_mib_exact(
            profile.limits_mem_per_node,
            where=f"queue {alias!r} limits.mem-per-node",
        )
        memory_mib = min(memory_mib, limit_mib)
    return memory_mib


def _v2_queue_test_policy_comments(
    target: str, alias: str, profile: QueueProfileAnswers
) -> list[str]:
    """Commented test policy derived from the queue association and limits."""
    account = (
        SITE_DEFAULT_SENTINEL
        if profile.use_site_account
        else profile.account
    )
    qos = (
        SITE_DEFAULT_SENTINEL
        if profile.use_site_qos
        else profile.qos
    )
    if account is None or qos is None:
        raise ConfigError(
            f"queue {alias!r} requires account or use-site-account and "
            "qos or use-site-qos"
        )
    node_cpus, node_gpus = _v2_queue_node_shape_hints(profile)
    memory_mib = _v2_queue_effective_memory_mib(alias, profile)
    max_nodes = _validate_positive_int(
        profile.max_nodes, f"queue {alias!r} test max-nodes hint"
    )
    pair = (
        f"pairs = [{{ account = {_toml_str(account)}, "
        f"qos = {_toml_str(qos)} }}]"
    )
    return [
        f"# [{_toml_key_path(('targets', target, 'queues', alias, 'test'))}]",
        f"# accounts = {_toml_array((account,))}  # or {pair}",
        f"# qos = {_toml_array((qos,))}  # required with accounts; never mix accounts/qos with pairs",
        f"# max-nodes = {max_nodes}",
        f"# max-gpus-per-node = {node_gpus}",
        f"# max-cpus-per-node = {node_cpus}",
        f"# max-mem-per-node = {_toml_str(f'{memory_mib}M')}",
        f"# max-time = {_toml_str(profile.max_time)}",
        "# max-attempts-per-draft = 5",
        "# min-interval-seconds = 15",
    ]


def _v2_queue_allocation_optionals(
    profile: QueueProfileAnswers,
) -> list[tuple[str, object, str]]:
    """Node-shaped commented allocation defaults for one queue profile."""
    node_cpus, node_gpus = _v2_queue_node_shape_hints(profile)
    entries: list[tuple[str, object, str]] = []
    for key, value, hint in TARGET_ALLOCATION_OPTIONALS:
        if key == "default-gpus":
            if node_gpus <= 0:
                continue
            value = min(1, node_gpus)
        elif key == "default-cpus":
            if node_cpus <= 0:
                continue
            value = min(4, node_cpus)
        elif key == "single-node":
            value = "gpu-proportional" if node_gpus > 0 else "cpu-proportional"
        entries.append((key, value, hint))
    return entries


def render_v2_queue_block(
    target_name: str,
    profile: QueueProfileAnswers,
    *,
    base_node_cpus: int | None = None,
    base_node_gpus: int | None = None,
    base_node_memory: object | None = None,
) -> str:
    """Render one operator-approved config v2 queue profile.

    A full queue renders ``[targets.T.queues.Q]`` with its queue-local
    environments, optional ``default-environment``, ``provision-env`` and
    ``Q.test``.  ``stub=True`` renders a discovery-only stub (empty table or
    only ``partition`` and ``test``); other runnable fields are rejected.
    Optional base target node arguments let the caller validate explicit queue
    per-node limits against the inherited node shape.
    """
    target = validate_target_name(target_name)
    alias = validate_target_name(profile.name)
    lines = [f"[{_toml_key_path(('targets', target, 'queues', alias))}]"]
    if profile.stub:
        if (
            profile.environments
            or profile.default_environment is not None
            or profile.provision_env_login
            or profile.provision_env_compute
            or profile.node_cpus is not None
            or profile.node_gpus is not None
            or profile.node_memory is not None
            or profile.allocation_single is not None
            or profile.allocation_multi is not None
            or profile.allocation_max_nodes is not None
            or profile.allocation_default_gpus is not None
            or profile.allocation_default_cpus is not None
            or profile.limits_gpus_per_node is not None
            or profile.limits_cpus_per_node is not None
            or profile.limits_mem_per_node is not None
        ):
            raise ConfigError(
                f"stub queue {alias!r} cannot define environments, "
                "default-environment, provision-env, node or allocation"
            )
        if (
            profile.account is not None
            or profile.qos is not None
            or profile.use_site_account
            or profile.use_site_qos
        ):
            raise ConfigError(
                f"stub queue {alias!r} cannot define account or qos"
            )
        if profile.partition and profile.partition != alias:
            lines.append(
                f"partition = {_toml_str(_literal(profile.partition, 'partition name'))}"
            )
        if profile.test is not None:
            if profile.test.partition and profile.test.partition not in (
                alias,
                profile.partition,
            ):
                raise ConfigError(
                    f"test policy partition {profile.test.partition!r} does not "
                    f"match stub queue {alias!r}"
                )
            lines.append("")
            lines.append(
                f"[{_toml_key_path(('targets', target, 'queues', alias, 'test'))}]"
            )
            lines += _test_policy_field_lines(
                profile.test, allow_site_default=False
            )
        return "\n".join(lines) + "\n"
    environments = tuple(profile.environments)
    if not environments:
        raise ConfigError(
            f"queue {alias!r} requires at least one queue-local environment"
        )
    env_names: list[str] = []
    for env in environments:
        if not isinstance(env, QueueEnvironmentAnswers):
            raise ConfigError("queue environments must be QueueEnvironmentAnswers")
        env_name = validate_target_name(env.name)
        if env_name in env_names:
            raise ConfigError(
                f"queue {alias!r} contains duplicate environment {env_name!r}"
            )
        env_names.append(env_name)
    node_values = (
        profile.node_cpus,
        profile.node_gpus,
        profile.node_memory,
    )
    node_present = any(value is not None for value in node_values)
    q_cpus = q_gpus = q_mem_mib = None
    node_cpus_limit = node_gpus_limit = node_memory_mib_limit = None
    if node_present:
        if any(value is None for value in node_values):
            raise ConfigError(
                f"queue {alias!r} node override requires node_cpus, "
                "node_gpus and node_memory together"
            )
        q_cpus = _validate_positive_int(
            profile.node_cpus, f"queue {alias!r} node.cpus"
        )
        q_gpus = _validate_positive_int(
            profile.node_gpus,
            f"queue {alias!r} node.gpus",
            allow_zero=True,
        )
        q_mem_mib = parse_memory_mib_exact(
            profile.node_memory,
            where=f"queue {alias!r} node.memory",
        )
        if base_node_cpus is not None:
            base_cpus = _validate_positive_int(
                base_node_cpus, f"target {target!r} node.cpus"
            )
            if q_cpus > base_cpus:
                raise ConfigError(
                    f"queue {alias!r} node.cpus must not exceed the base node "
                    f"capacity {base_cpus}"
                )
        if base_node_gpus is not None:
            base_gpus = _validate_positive_int(
                base_node_gpus,
                f"target {target!r} node.gpus",
                allow_zero=True,
            )
            if q_gpus > base_gpus:
                raise ConfigError(
                    f"queue {alias!r} node.gpus must not exceed the base node "
                    f"capacity {base_gpus}"
                )
        if base_node_memory not in (None, ""):
            base_mem_mib = parse_memory_mib_exact(
                base_node_memory, where=f"target {target!r} node.memory"
            )
            if q_mem_mib > base_mem_mib:
                raise ConfigError(
                    f"queue {alias!r} node.memory must not exceed the base node "
                    f"capacity {base_mem_mib} MiB"
                )
        node_cpus_limit = q_cpus
        node_gpus_limit = q_gpus
        node_memory_mib_limit = q_mem_mib
    else:
        if base_node_cpus is not None:
            node_cpus_limit = _validate_positive_int(
                base_node_cpus, f"target {target!r} node.cpus"
            )
        if base_node_gpus is not None:
            node_gpus_limit = _validate_positive_int(
                base_node_gpus,
                f"target {target!r} node.gpus",
                allow_zero=True,
            )
        elif base_node_cpus is not None or base_node_memory not in (None, ""):
            node_gpus_limit = 0
        if base_node_memory not in (None, ""):
            node_memory_mib_limit = parse_memory_mib_exact(
                base_node_memory, where=f"target {target!r} node.memory"
            )
    lines += _v2_queue_scalar_lines(alias, profile)
    if profile.default_environment is not None:
        default_env = validate_target_name(profile.default_environment)
        if default_env not in env_names:
            raise ConfigError(
                f"queue {alias!r} default-environment {default_env!r} is not a "
                "queue-local environment"
            )
        lines.append(f"default-environment = {_toml_str(default_env)}")
    elif len(env_names) > 1:
        raise ConfigError(
            f"queue {alias!r} with multiple environments requires default_environment"
        )
    else:
        default_comment = env_names[0]
        lines.append(
            f"# default-environment = {_toml_str(default_comment)}  # required with multiple environments"
        )
    lines.append("")
    lines.append(f"[{_toml_key_path(('targets', target, 'queues', alias, 'limits'))}]")
    lines += _v2_queue_limits_lines(
        alias,
        profile,
        node_gpus_limit=node_gpus_limit,
        node_cpus_limit=node_cpus_limit,
        node_memory_mib_limit=node_memory_mib_limit,
    )
    if node_present:
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', target, 'queues', alias, 'node'))}]"
        )
        lines.append(f"cpus = {q_cpus}")
        lines.append(f"gpus = {q_gpus}")
        lines.append("memory = " + _toml_str(f"{q_mem_mib}M"))
    else:
        node_gpus_hint = (
            profile.max_gpus_per_node if profile.max_gpus_per_node is not None else 0
        )
        node_cpus_hint = (
            profile.max_cpus_per_node if profile.max_cpus_per_node is not None else 24
        )
        node_mem_hint = (
            profile.max_mem_per_node if profile.max_mem_per_node is not None else "64000M"
        )
        lines += [
            "",
            "# Optional complete queue-local node replacement (comments only):",
            f"# [{_toml_key_path(('targets', target, 'queues', alias, 'node'))}]",
            f"# cpus = {node_cpus_hint}  # allocatable Slurm CPUs per node",
            f"# gpus = {node_gpus_hint}  # scheduler-visible GPU units per node",
            "# memory = "
            + _render_memory_quantity(
                node_mem_hint, where=f"queue {alias!r} node.memory hint"
            )
            + "  # allocatable host memory with a unit",
        ]
    allocation_values = (
        profile.allocation_single,
        profile.allocation_multi,
        profile.allocation_max_nodes,
        profile.allocation_default_gpus,
        profile.allocation_default_cpus,
    )
    if any(value is not None for value in allocation_values):
        alloc_lines: list[str] = []
        alloc_active: set[str] = set()
        if profile.allocation_single is not None:
            if profile.allocation_single not in ALLOCATION_MODES:
                raise ConfigError(
                    f"queue {alias!r} allocation single-node must be one of "
                    f"{', '.join(ALLOCATION_MODES)}"
                )
            alloc_lines.append(
                f"single-node = {_toml_str(profile.allocation_single)}"
            )
            alloc_active.add("single-node")
        if profile.allocation_multi is not None:
            if profile.allocation_multi not in MULTI_NODE_MODES:
                raise ConfigError(
                    f"queue {alias!r} allocation multi-node must be one of "
                    f"{', '.join(MULTI_NODE_MODES)}"
                )
            alloc_lines.append(
                f"multi-node = {_toml_str(profile.allocation_multi)}"
            )
            alloc_active.add("multi-node")
        if profile.allocation_max_nodes is not None:
            allocation_max_nodes = _validate_positive_int(
                profile.allocation_max_nodes,
                f"queue {alias!r} allocation.max-nodes",
            )
            if allocation_max_nodes > MAX_ALLOCATION_NODES:
                raise ConfigError(
                    f"queue {alias!r} allocation.max-nodes must not exceed "
                    f"{MAX_ALLOCATION_NODES}"
                )
            alloc_lines.append(f"max-nodes = {allocation_max_nodes}")
            alloc_active.add("max-nodes")
        if profile.allocation_default_gpus is not None:
            alloc_lines.append(
                "default-gpus = "
                + str(
                    _validate_positive_int(
                        profile.allocation_default_gpus,
                        f"queue {alias!r} allocation.default-gpus",
                    )
                )
            )
            alloc_active.add("default-gpus")
        if profile.allocation_default_cpus is not None:
            alloc_lines.append(
                "default-cpus = "
                + str(
                    _validate_positive_int(
                        profile.allocation_default_cpus,
                        f"queue {alias!r} allocation.default-cpus",
                    )
                )
            )
            alloc_active.add("default-cpus")
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', target, 'queues', alias, 'allocation'))}]"
        )
        lines.extend(alloc_lines)
        lines.extend(
            _commented_defaults(
                _v2_queue_allocation_optionals(profile),
                skip=tuple(alloc_active),
            )
        )
    else:
        alloc_max_hint = profile.max_nodes if profile.max_nodes else 1
        allocation_comments = [
            (
                key,
                alloc_max_hint if key == "max-nodes" else value,
                hint,
            )
            for key, value, hint in _v2_queue_allocation_optionals(profile)
        ]
        lines += [
            "",
            "# Optional complete queue-local allocation replacement (comments only):",
            f"# [{_toml_key_path(('targets', target, 'queues', alias, 'allocation'))}]",
        ]
        lines += [
            f"# {key} = {_toml_value(value)}"
            for key, value, _hint in allocation_comments
        ]
    lines += [
        "",
        "# Optional complete queue-local stage replacement (comments only;",
        "# both sbatch and srun are required when stages is provided):",
        f"# [{_toml_key_path(('targets', target, 'queues', alias, 'stages', 'sbatch'))}]",
        "# ntasks-per-node = 1",
        f"# [{_toml_key_path(('targets', target, 'queues', alias, 'stages', 'sbatch', 'mapping'))}]",
        '# nodes = "nodes"',
        '# gpus-per-node = "gres"',
        '# cpus-per-node = "cpus-per-task"',
        '# memory-per-node = "mem"',
        '# exclusive = "exclusive"',
        f"# [{_toml_key_path(('targets', target, 'queues', alias, 'stages', 'srun'))}]",
        "# ntasks-per-node = 1",
        f"# [{_toml_key_path(('targets', target, 'queues', alias, 'stages', 'srun', 'mapping'))}]",
        '# nodes = "nodes"',
        '# cpus-per-node = "cpus-per-task"',
    ]
    lines += [
        "",
        "# Optional queue placement policy (comments only). An absent table",
        "# means allow mode: constraint, exclude and nodelist overrides are",
        "# available by default, and an empty list opts out of that single",
        "# option. The allowlist mode keeps restrictive legacy behaviour",
        "# (absent or empty list denies, non-empty list restricts); deny mode",
        "# turns all three placement overrides off. Uncommenting this whole",
        "# block selects allow mode with empty lists and opts out of all three",
        "# overrides; leave a list key commented to keep that option available.",
        f"# [{_toml_key_path(('targets', target, 'queues', alias, 'placement'))}]",
        *_commented_defaults(TARGET_QUEUE_V2_PLACEMENT_OPTIONALS),
    ]
    if profile.provision_env_login or profile.provision_env_compute:
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', target, 'queues', alias, 'provision-env'))}]"
        )
        provision_active: set[str] = set()
        if profile.provision_env_login:
            values = _v2_provision_env_lines(
                profile.provision_env_login, f"queue {alias!r} provision-env.login"
            )
            lines.append(f"login = {_toml_array(tuple(values))}")
            provision_active.add("login")
        if profile.provision_env_compute:
            values = _v2_provision_env_lines(
                profile.provision_env_compute, f"queue {alias!r} provision-env.compute"
            )
            lines.append(f"compute = {_toml_array(tuple(values))}")
            provision_active.add("compute")
        lines += _commented_defaults(
            TARGET_QUEUE_V2_PROVISION_OPTIONALS, skip=tuple(provision_active)
        )
    else:
        lines += [
            "",
            "# Optional queue-local provisioning hooks (comments only):",
            f"# [{_toml_key_path(('targets', target, 'queues', alias, 'provision-env'))}]",
            '# login = ["source /etc/profile.d/modules.sh", "module load apptainer"]',
            '# compute = ["source /etc/profile.d/modules.sh", "module load apptainer"]',
        ]
    if profile.test is not None:
        if profile.test.partition and profile.test.partition not in (
            alias,
            profile.partition,
        ):
            raise ConfigError(
                f"test policy partition {profile.test.partition!r} does not "
                f"match queue {alias!r}"
            )
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', target, 'queues', alias, 'test'))}]"
        )
        lines += _test_policy_field_lines(
            profile.test, allow_site_default=True
        )
    else:
        lines += [
            "",
            "# Optional bounded queue-local test policy (comments only):",
            *_v2_queue_test_policy_comments(target, alias, profile),
        ]
    for env in environments:
        lines.append("")
        lines.extend(
            render_v2_queue_environment_block(target, alias, env)
            .rstrip("\n")
            .splitlines()
        )
    return "\n".join(lines) + "\n"


def render_v2_access_lines(
    client_id: str, access: Mapping[str, object]
) -> list[str]:
    """Render operator-approved config v2 ``[clients.id.access.*]`` tables.

    Validation and key normalization are delegated to the enrollment grant
    normalizer (which uses the config writer's key rules) so rendered access
    tables match what approval persists.  No wildcard, secret or hidden name is
    ever rendered.
    """
    validate_target_name(client_id)
    from .enrollment import EnrollmentError, normalize_enrollment_grants

    try:
        normalized = normalize_enrollment_grants(access=access)["access"]
    except EnrollmentError as exc:
        raise ConfigError(str(exc)) from exc
    assert isinstance(normalized, dict)
    lines: list[str] = []
    if not normalized:
        return [f"[{_toml_key_path(('clients', client_id, 'access'))}]"]
    for target_name in sorted(normalized):
        tdata = normalized[target_name]
        assert isinstance(tdata, dict)
        target_path = ("clients", client_id, "access", target_name)
        lines.append(f"[{_toml_key_path(target_path)}]")
        if "max-jobs" in tdata:
            lines.append(f"max-jobs = {_toml_inline(tdata['max-jobs'])}")
        if "shared-create" in tdata:
            lines.append(f"shared-create = {_toml_inline(tdata['shared-create'])}")
        if "environment-limits" in tdata:
            limits = tdata["environment-limits"]
            assert isinstance(limits, dict)
            rendered = ", ".join(
                f"{_toml_quote(name)} = {_toml_inline(limits[name])}"
                for name in sorted(limits)
            )
            lines.append(f"environment-limits = {{ {rendered} }}")
        queues = tdata.get("queues", {})
        assert isinstance(queues, dict)
        for alias in sorted(queues):
            qdata = queues[alias]
            assert isinstance(qdata, dict)
            lines.append("")
            lines.append(
                f"[{_toml_key_path(target_path + ('queues', alias))}]"
            )
            if "environments" in qdata:
                lines.append(f"environments = {_toml_inline(qdata['environments'])}")
            if "max-jobs" in qdata:
                lines.append(f"max-jobs = {_toml_inline(qdata['max-jobs'])}")
            for flag in ("test", "associations", "shared-use"):
                if flag in qdata:
                    lines.append(f"{flag} = {_toml_inline(qdata[flag])}")
    return lines


def render_v2_access_block(client_id: str, access: Mapping[str, object]) -> str:
    """Render a config v2 access block (``[clients.id.access...]`` tables)."""
    return "\n".join(render_v2_access_lines(client_id, access)) + "\n"


def _commented_resource_limit_hints(
    resource_pool: ResourcePoolAnswers | None,
) -> tuple[int, int, int, int, int]:
    """Return budget hints capped to the anchored resource pool maxima."""
    if resource_pool is None:
        return 2, 2, 8, 64, 256000
    if not isinstance(resource_pool, ResourcePoolAnswers):
        raise ConfigError("resource_pools entries must be ResourcePoolAnswers")
    active = min(
        2,
        _validate_positive_int(
            resource_pool.max_active_jobs, "pool max-active-jobs"
        ),
    )
    nodes = min(
        2,
        _validate_positive_int(
            resource_pool.max_total_nodes, "pool max-total-nodes"
        ),
    )
    gpus = min(
        8,
        _validate_positive_int(
            resource_pool.max_total_gpus,
            "pool max-total-gpus",
            allow_zero=True,
        ),
    )
    cpus = min(
        64,
        _validate_positive_int(
            resource_pool.max_total_cpus, "pool max-total-cpus"
        ),
    )
    memory_mib = min(
        256000,
        parse_memory_mib_exact(
            resource_pool.max_total_memory, where="pool max-total-memory"
        ),
    )
    return active, nodes, gpus, cpus, memory_mib


def _commented_v2_client_access_snippet(
    client_id: str,
    *,
    include_resource_limits: bool = True,
    target_name: str = "rosi",
    queue_name: str = "short",
    environment_name: str = "development",
    pool_name: str = "rosi-site",
    resource_pool: ResourcePoolAnswers | None = None,
) -> list[str]:
    client = validate_target_name(client_id)
    target = validate_target_name(target_name)
    queue = validate_target_name(queue_name)
    environment = validate_target_name(environment_name)
    pool = validate_literal_name(pool_name, what="resource pool name")
    target_table = _toml_key_path(("clients", client, "access", target))
    queue_table = _toml_key_path(
        ("clients", client, "access", target, "queues", queue)
    )
    lines = [
        "# Slurm access grants (comments only; the empty access table grants nothing).",
        f"# [{target_table}]",
        "# max-jobs = 1  # target-wide private job cap",
        "# shared-create = false  # allow creating the fixed shared job",
        f'# environment-limits = {{ {_toml_quote(environment)} = 1 }}  # target-wide cap per environment name',
        f"# [{queue_table}]",
        f'# environments = {_toml_array((environment,))}  # granted environments; empty hides the queue',
        "# max-jobs = 1  # queue private job cap",
        "# test = false  # bounded test-only grants",
        "# associations = false  # own-associations inspect grant",
        "# shared-use = false  # attach/use the fixed shared job",
    ]
    if include_resource_limits:
        active, nodes, gpus, cpus, memory_mib = _commented_resource_limit_hints(
            resource_pool
        )
        lines += [
            "#",
            "# Optional cross-target pool budget (comments only):",
            f"# [{_toml_key_path(('clients', client, 'resource_limits', pool))}]",
            f"# max-active-jobs = {active}",
            f"# max-total-nodes = {nodes}",
            f"# max-total-gpus = {gpus}",
            f"# max-total-cpus = {cpus}",
            f"# max-total-memory = {_toml_str(f'{memory_mib}M')}",
        ]
    lines += [
        "#",
        "# Locked presets are granted per client with a presets table and a",
        "# positive max-jobs value after the preset definition exists.",
    ]
    return lines


def _commented_v2_policy_snippet(
    target_name: str, *, include_bundle: bool = True
) -> list[str]:
    target = validate_target_name(target_name)
    limits = [
        "# nodes = 1  # mandatory queue node ceiling",
        '# time = "00:30:00"  # mandatory queue walltime ceiling',
        "# gpus-per-node = 4  # optional; omitted derives from the resolved node",
        "# cpus-per-node = 24  # optional; omitted derives from the resolved node",
        '# mem-per-node = "378000M"  # optional; omitted derives from the resolved node',
    ]
    bundle_lines: list[str] = []
    if include_bundle:
        bundle_lines = [
            f"# [{_toml_key_path(('targets', target, 'bundle'))}]",
            '# source = "computemcp-container"',
            "#",
        ]
    return [
        *bundle_lines,
        f"# [{_toml_key_path(('targets', target, 'node'))}]",
        "# cpus = 24  # allocatable Slurm CPUs per node",
        "# gpus = 4  # scheduler-visible GPU units per node",
        '# memory = "378000M"  # allocatable host memory with a unit',
        f"# [{_toml_key_path(('targets', target, 'allocation'))}]",
        "# default-gpus = 1",
        "# default-cpus = 4",
        '# single-node = "gpu-proportional"',
        '# multi-node = "full"',
        "# max-nodes = 4",
        f"# [{_toml_key_path(('targets', target, 'slurm'))}]",
        '# cluster_id = "example-cluster"  # stable cluster id for pooled/discovery targets',
        '# resource-pool = "rosi-site"',
        '# default-queue = "short"',
        '# shared-queue = "short"',
        f"# [{_toml_key_path(('targets', target, 'slurm', 'inspect'))}]",
        f"# operations = {_toml_array(DEFAULT_INSPECT_OPERATIONS)}  "
        '# omit "nodes" from an explicit list to opt out of node inspection',
        '# fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]',
        "# timeout-seconds = 10",
        "# max-output-bytes = 262144",
        "# cache-seconds = 30",
        "# accounting-lookback-seconds = 86400",
        f"# [{_toml_key_path(('targets', target, 'slurm', 'sbatch'))}]",
        "# ntasks-per-node = 1",
        f"# [{_toml_key_path(('targets', target, 'slurm', 'sbatch', 'mapping'))}]",
        '# nodes = "nodes"',
        '# gpus-per-node = "gres"',
        '# cpus-per-node = "cpus-per-task"',
        '# memory-per-node = "mem"',
        '# exclusive = "exclusive"',
        f"# [{_toml_key_path(('targets', target, 'slurm', 'srun'))}]",
        "# ntasks-per-node = 1",
        '# cpu-bind = "none"',
        f"# [{_toml_key_path(('targets', target, 'slurm', 'srun', 'mapping'))}]",
        '# nodes = "nodes"',
        '# cpus-per-node = "cpus-per-task"',
        f"# [{_toml_key_path(('targets', target, 'environments', 'development'))}]",
        '# image = "docker://ubuntu:24.04"',
        '# gpus = ["nvidia"]',
        "# sandbox = false",
        '# build-location = "login"',
        '# architecture = "x86_64"',
        '# container_user = "developer"',
        '# root_mode = "fakeroot"',
        '# build-revision = "recipe-2026-01"',
        f"# [{_toml_key_path(('targets', target, 'queues', 'short'))}]",
        '# partition = "gpu-debug"',
        '# account = "proj"',
        '# qos = "debug"',
        '# default-environment = "development"',
        '# default-time = "00:10:00"',
        f"# [{_toml_key_path(('targets', target, 'queues', 'short', 'limits'))}]",
        *limits,
        f"# [{_toml_key_path(('targets', target, 'queues', 'short', 'node'))}]",
        "# cpus = 24",
        "# gpus = 4",
        '# memory = "378000M"',
        f"# [{_toml_key_path(('targets', target, 'queues', 'short', 'allocation'))}]",
        "# default-gpus = 1",
        "# default-cpus = 4",
        '# single-node = "gpu-proportional"',
        '# multi-node = "full"',
        "# max-nodes = 1",
        f"# [{_toml_key_path(('targets', target, 'queues', 'short', 'provision-env'))}]",
        '# login = ["source /etc/profile.d/modules.sh", "module load apptainer"]',
        '# compute = ["source /etc/profile.d/modules.sh", "module load apptainer"]',
        f"# [{_toml_key_path(('targets', target, 'queues', 'short', 'test'))}]",
        '# pairs = [{ account = "proj", qos = "debug" }]',
        "# max-nodes = 1",
        "# max-gpus-per-node = 1",
        "# max-cpus-per-node = 24",
        '# max-mem-per-node = "64000M"',
        '# max-time = "00:30:00"',
        "# max-attempts-per-draft = 5",
        "# min-interval-seconds = 15",
        f"# [{_toml_key_path(('targets', target, 'queues', 'short', 'environments', 'development'))}]",
        '# image = "docker://ubuntu:24.04"',
        '# gpus = ["nvidia"]',
        "# sandbox = false",
        '# build-location = "login"',
        '# architecture = "x86_64"',
        '# container_user = "developer"',
        '# root_mode = "fakeroot"',
        '# build-revision = "dev-rebuild-2026-01"',
        "# nodes = 1",
        "# gpus-per-node = 1",
        "# cpus-per-node = 4",
        '# mem-per-node = "64000M"',
        '# walltime = "00:10:00"',
    ]


def render_v2_policy_snippet(target_name: str) -> str:
    """Render a comments-only config v2 Slurm target snippet.

    Every line is a comment, so uncommenting it is the only way it can grant
    any policy.  It includes the target node/allocation/stages needed by the
    canonical queue-local environment schema and never contains secrets, pins
    or active client grants.
    """
    return "\n".join(_commented_v2_policy_snippet(target_name)) + "\n"


def render_effective_rights_lines(snapshot, principal: str) -> list[str]:
    """Render sanitized effective rights (target/queue/environment) lines.

    Uses the policy resolver summary; hidden queue/environment names never
    appear and no secret, pin or protected path is included.  A target/queue is
    annotated with allowed maxima and the reasons a queue is not runnable.
    """
    from .slurm_policy import effective_access_summary

    summary = effective_access_summary(snapshot, principal)
    if not summary:
        return [f"{principal}: no target access"]
    lines: list[str] = []
    for target in sorted(summary):
        info = summary[target]
        lines.append(
            f"target {target}: max-jobs={info['max_jobs']} "
            f"effective-max-jobs={info['effective_max_jobs']} "
            f"shared-create={'yes' if info['shared_create'] else 'no'}"
        )
        limits = info.get("environment_limits") or {}
        if limits:
            rendered = ", ".join(
                f"{name}={limits[name]}" for name in sorted(limits)
            )
            lines.append(f"  environment-limits: {rendered}")
        queues = info.get("queues") or {}
        for alias in sorted(queues):
            queue = queues[alias]
            envs = ", ".join(queue.get("environments", ())) or "(none)"
            line = (
                f"  queue {alias}: runnable="
                f"{'yes' if queue.get('runnable') else 'no'} "
                f"max-jobs={queue.get('max_jobs')} "
                f"effective-max-jobs={queue.get('effective_max_jobs')} "
                f"environments={envs} "
                f"default-environment={queue.get('default_environment') or '(none)'} "
                f"submit={'yes' if queue.get('can_submit') else 'no'} "
                f"test={'yes' if queue.get('can_test') else 'no'} "
                f"associations={'yes' if queue.get('can_associate') else 'no'} "
                f"shared-use={'yes' if queue.get('shared_use') else 'no'}"
            )
            reasons = queue.get("reasons") or ()
            if reasons:
                line += " reasons=" + ",".join(str(reason) for reason in reasons)
            lines.append(line)
    return lines


def render_effective_rights(snapshot, principal: str) -> str:
    """Human-readable effective rights display for one principal."""
    return "\n".join(render_effective_rights_lines(snapshot, principal)) + "\n"


_COMMENTED_POOL_SNIPPET = [
    "# Config v2 resource pool policy (comments only).",
    "# Required for named queues and tests; optional partition narrowing follows;",
    "# omitted dimensions inherit the pool value.",
    "# [resource_pools.rosi-site]",
    *_commented_defaults(RESOURCE_POOL_OPTIONALS),
    "#",
    "# [resource_pools.rosi-site.partitions.gpu-debug]",
    *_commented_defaults(RESOURCE_POOL_PARTITION_OPTIONALS),
]


def _commented_drafts_snippet() -> list[str]:
    return [
        "# Optional config v2 global draft defaults (comments only).",
        "# [drafts]",
        *_commented_defaults(DRAFTS_OPTIONALS),
    ]


def _commented_pagination_snippet() -> list[str]:
    return [
        "# Optional config v2 inspection/job pagination defaults (comments only).",
        "# [pagination]",
        *_commented_defaults(PAGINATION_OPTIONALS),
    ]


def _comment_toml_lines(lines: Sequence[str]) -> list[str]:
    return ["# " + line if line else "#" for line in lines]


def _commented_v2_preset_snippet(
    client_id: str,
    *,
    target_name: str = "rosi",
    queue_name: str = "gpu-v100",
    environment_name: str = "development",
    reserved_aliases: Sequence[str] = (),
) -> list[str]:
    """Concrete commented preset definitions and a client grant (no active keys)."""
    client = validate_target_name(client_id)
    target = validate_target_name(target_name)
    queue = validate_target_name(queue_name)
    environment = validate_target_name(environment_name)
    reserved = set(reserved_aliases) | {target, queue, environment}
    base_alias = "example-short"
    while base_alias in reserved:
        base_alias += "-x"
    derived_alias = "example-derived"
    if derived_alias == base_alias:
        derived_alias += "-derived"
    while derived_alias in reserved:
        derived_alias += "-x"
    raw_definitions: dict[str, object] = {
        base_alias: {
            "target": target,
            "queue": queue,
            "environment": environment,
            "allocation": {
                "nodes": 1,
                "mode": "gpu-proportional",
                "gpus-per-node": 1,
                "cpus-per-node": 4,
                "mem-per-node": "32000M",
            },
            "slurm": {"sbatch": {"time": "00:15:00"}},
        },
        derived_alias: {
            "inherits": base_alias,
            "slurm": {"sbatch": {"time": "00:20:00"}},
        },
    }
    definitions, raw_tables = _normalize_preset_definitions_for_setup(
        raw_definitions
    )
    definition_lines: list[str] = []
    for index, alias in enumerate((base_alias, derived_alias)):
        if index:
            definition_lines.append("")
        definition_lines.extend(
            _render_preset_definition_lines(
                alias,
                definitions[alias],
                raw_tables.get(alias),
            )
        )
    grant_lines = _render_client_presets_lines(client, [(base_alias, 1)])
    return [
        "# Optional locked presets (config v2; comments only). Uncomment the",
        "# definitions and client grant together, edit target/queue/environment",
        "# and lock values to fit a configured runnable queue, and keep an",
        f"# explicit client access anchor under clients.{client}.access.<target>",
        "# with enough max-jobs. Presets never grant access without an explicit",
        "# client grant.",
        *_comment_toml_lines(definition_lines),
        "#",
        *_comment_toml_lines(grant_lines),
    ]


def render_minimal_target_block(answers: TargetAnswers) -> str:
    """Render an inspection-only config v2 target (route + helper + stubs).

    The minimal target opens the SSH route, deploys the fixed inspection
    helper bundle into an explicit deploy directory, enables the active
    ``slurm.inspect`` policy and declares discovery-only stub queues.  It never
    emits a container/image, runnable queue, environment, node, allocation,
    stage/mapping, default queue, provision-env, native access or trust
    relaxation.
    """
    if answers.native_access:
        raise ConfigError("minimal target cannot set native_access")
    if (
        answers.container_runtime
        or answers.container_storage_root
        or answers.container_image
        or answers.container_gpus
        or answers.container_host_home
    ):
        raise ConfigError(
            "minimal target cannot configure a container or image; add the "
            "container/image in the full target TOML before running jobs"
        )
    if answers.container_user is not None:
        raise ConfigError(
            "minimal target cannot set container_user; add the container "
            "account in the full target TOML before running jobs"
        )
    if answers.transport != "tunnel" or not answers.ssh_targets:
        raise ConfigError("minimal target requires tunnel SSH alias transport")
    if not answers.client_key:
        raise ConfigError(
            "minimal target requires an endpoint/bundle key path"
        )
    if answers.job_transport != "direct":
        raise ConfigError("minimal target requires direct job transport")
    if answers.host_key_check != "on":
        raise ConfigError(
            "minimal target keeps container endpoint verification at the "
            "'on' default; route trust uses route_host_key_sha256 or "
            "~/.ssh/known_hosts"
        )
    if not answers.bundle or not answers.bundle_deploy_dir:
        raise ConfigError(
            "minimal target requires [bundle] with an explicit deploy-dir"
        )
    deploy_message = _validate_bundle_deploy_path(answers.bundle_deploy_dir)
    if deploy_message:
        raise ConfigError(f"bundle deploy-dir: {deploy_message}")
    if answers.bundle_provision_env:
        raise ConfigError(
            "minimal target does not configure provision-env; add runtime "
            "setup in the full target TOML"
        )
    if (
        answers.node_cpus is not None
        or answers.node_gpus is not None
        or answers.node_memory
        or answers.allocation_single
        or answers.allocation_multi
        or answers.allocation_max_nodes is not None
        or answers.allocation_default_gpus is not None
        or answers.allocation_default_cpus is not None
        or answers.sbatch_partition
        or answers.sbatch_time
        or answers.sbatch_account
        or answers.srun_cpu_bind
        or answers.environment_recipes
        or answers.default_queue
        or answers.shared_queue
    ):
        raise ConfigError(
            "minimal target cannot configure runnable queue, node, allocation, "
            "stage or environment fields"
        )
    if not answers.queue_profiles or any(
        not profile.stub for profile in answers.queue_profiles
    ):
        raise ConfigError(
            "minimal target requires at least one discovery-only stub queue"
        )
    if not answers.resource_pool:
        raise ConfigError("minimal target requires a resource pool")
    if not answers.inspect_operations:
        raise ConfigError("minimal target requires active slurm.inspect operations")
    name = validate_target_name(answers.name)
    if answers.cluster_id:
        _literal(answers.cluster_id, "cluster id")
    if answers.host_key_sha256:
        raise ConfigError("minimal target must not pin a container host key")
    if answers.route_host_key_sha256 is not None:
        message = _validate_route_host_key(answers.route_host_key_sha256)
        if message:
            raise ConfigError(f"route host-key pin: {message}")

    lines: list[str] = ["", f"[{_toml_key_path(('targets', name))}]"]
    lines.append(f"ssh_targets = {_toml_array(tuple(answers.ssh_targets))}")
    if answers.user:
        lines.append(f"user = {_toml_str(answers.user)}")
    lines.append(f"client_key = {_toml_str(answers.client_key)}")
    if answers.route_host_key_sha256:
        lines.append(
            f"route_host_key_sha256 = {_toml_str(answers.route_host_key_sha256)}"
        )
    # The config default is "off"; an inspection-only minimal target keeps the
    # explicit fail-closed "on" policy for a future container endpoint.
    lines.append('host_key_check = "on"')
    if answers.interactive_auth:
        lines.append("interactive_auth = true")
    if answers.auto_connect:
        lines.append("auto_connect = true")
    if answers.route_control != "client":
        if answers.route_control not in ROUTE_CONTROLS:
            raise ConfigError(
                f"target {answers.name!r} route_control must be one of "
                f"{', '.join(ROUTE_CONTROLS)}"
            )
        lines.append(f"route_control = {_toml_str(answers.route_control)}")
    root_active = {
        "host_key_check",
        *(
            key
            for key, present in (
                ("user", bool(answers.user)),
                ("client_key", bool(answers.client_key)),
                ("route_host_key_sha256", bool(answers.route_host_key_sha256)),
                ("interactive_auth", answers.interactive_auth),
                ("auto_connect", answers.auto_connect),
                ("route_control", answers.route_control != "client"),
                ("transport", answers.transport == "direct"),
                ("remote_host", answers.transport == "direct"),
                ("remote_port", answers.transport == "direct"),
            )
            if present
        ),
    }
    lines += _commented_defaults(
        TARGET_ROOT_OPTIONALS, skip=tuple(sorted(root_active))
    )

    lines.append("")
    lines.append(f"[{_toml_key_path(('targets', name, 'bundle'))}]")
    lines.append('source = "computemcp-container"')
    lines.append(f"deploy-dir = {_toml_str(answers.bundle_deploy_dir)}")
    lines += _commented_defaults(
        TARGET_BUNDLE_OPTIONALS, skip=("deploy-dir",)
    )

    lines.append("")
    lines.append(f"[{_toml_key_path(('targets', name, 'slurm'))}]")
    lines.append(
        f"resource-pool = {_toml_str(_literal(answers.resource_pool, 'resource pool name'))}"
    )
    if answers.cluster_id:
        lines.append(
            f"cluster_id = {_toml_str(_literal(answers.cluster_id, 'cluster id'))}"
        )
    lines.append(
        "# Discovery-only stubs are not runnable, so default-queue and "
        "shared-queue are omitted."
    )
    if not answers.cluster_id:
        lines.append(
            "# cluster_id = \"example-cluster\"  # optional stable cluster id for pooled targets"
        )
    lines.append("")
    lines.extend(
        render_inspect_block(
            name,
            answers.inspect_operations,
            timeout_seconds=answers.inspect_timeout_seconds,
            max_output_bytes=answers.inspect_max_output_bytes,
            cache_seconds=answers.inspect_cache_seconds,
            fields=answers.discovery_fields or None,
            operations_commented=answers.inspect_operations_commented,
        )
        .rstrip("\n")
        .splitlines()
    )
    for profile in answers.queue_profiles:
        lines.append("")
        lines.extend(
            render_v2_queue_block(name, profile)
            .rstrip("\n")
            .splitlines()
        )
    return "\n".join(lines) + "\n"


def render_target_block(
    answers: TargetAnswers, *, config_version: int | None = None
) -> str:
    """Render one config v2 target as a commented TOML block ending in a newline.

    Config v2 is the only supported schema and renders canonical queue-local
    environments without ever writing ``config-version`` into an include
    fragment (the entry file owns that key).
    """
    version = answers.config_version if config_version is None else config_version
    if isinstance(version, bool) or version != CONFIG_VERSION_V2:
        raise ConfigError(
            f"unsupported target config_version {version!r}; config v2 is required"
        )
    if answers.minimal:
        return render_minimal_target_block(answers)
    policy_fields = [
        name
        for name, present in (
            ("cluster_id", bool(answers.cluster_id)),
            ("resource_pool", bool(answers.resource_pool)),
            ("default_queue", bool(answers.default_queue)),
            ("shared_queue", bool(answers.shared_queue)),
            ("queue_profiles", bool(answers.queue_profiles)),
            ("inspect_operations", bool(answers.inspect_operations)),
            ("inspect_timeout_seconds", answers.inspect_timeout_seconds is not None),
            ("inspect_max_output_bytes", answers.inspect_max_output_bytes is not None),
            ("inspect_cache_seconds", answers.inspect_cache_seconds is not None),
            ("discovery_fields", bool(answers.discovery_fields)),
            ("environment_recipes", bool(answers.environment_recipes)),
        )
        if present
    ]
    policy_active = bool(policy_fields)
    slurm_configured = bool(
        answers.use_slurm
        or answers.node_cpus is not None
        or answers.node_gpus is not None
        or answers.node_memory
        or answers.allocation_single
        or answers.allocation_multi
        or answers.allocation_max_nodes is not None
        or answers.sbatch_partition
        or answers.sbatch_time
        or answers.sbatch_account
        or answers.srun_cpu_bind
        or policy_active
    )
    canonical_slurm = slurm_configured and bool(answers.queue_profiles)
    if answers.home_base:
        if canonical_slurm:
            _validate_safe_absolute_path_text(
                answers.home_base, what=f"target {answers.name!r} home_base"
            )
        else:
            message = _validate_remote_path(answers.home_base)
            if message:
                raise ConfigError(
                    f"target {answers.name!r} home_base: {message}"
                )
    if answers.container_storage_root:
        if canonical_slurm:
            _validate_safe_absolute_path_text(
                answers.container_storage_root,
                what=f"target {answers.name!r} container.storage-root",
            )
            if answers.container_storage_root == "/":
                raise ConfigError(
                    f"target {answers.name!r} container.storage-root must not be "
                    "the filesystem root '/'"
                )
        else:
            message = _validate_storage_root(answers.container_storage_root)
            if message:
                raise ConfigError(
                    f"target {answers.name!r} container.storage-root: {message}"
                )
    bare_native = not answers.container_runtime and not answers.bundle
    if answers.native_access and (answers.container_runtime or answers.bundle):
        raise ConfigError(
            "native_access = true requires no container or bundle"
        )
    native_access = answers.native_access or bare_native
    lines: list[str] = ["", f"[{_toml_key_path(('targets', answers.name))}]"]
    if answers.transport == "direct":
        lines.append('transport = "direct"')
        lines.append(f"remote_host = {_toml_str(answers.direct_host or '127.0.0.1')}")
        lines.append(f"remote_port = {answers.direct_port}")
    else:
        if answers.ssh_targets:
            lines.append(f"ssh_targets = {_toml_array(answers.ssh_targets)}")
        if native_access:
            lines.append(f"remote_port = {answers.native_tunnel_port}")
    if native_access:
        lines.append("native_access = true")
    if answers.user:
        lines.append(f"user = {_toml_str(answers.user)}")
    if answers.client_key:
        lines.append(f"client_key = {_toml_str(answers.client_key)}")
    if answers.container_user is not None:
        if _validate_container_user(answers.container_user):
            raise ConfigError(
                f"target {answers.name!r} container_user must match "
                "'^[a-z_][a-z0-9_-]*$' and must not be 'root'"
            )
        lines.append(f"container_user = {_toml_str(answers.container_user)}")
    if answers.client_public_key:
        lines.append(f"client_public_key = {_toml_str(answers.client_public_key)}")
    if answers.agent_path:
        lines.append(f"agent_path = {_toml_str(answers.agent_path)}")
    if answers.host_key_sha256:
        lines.append(f"host_key_sha256 = {_toml_str(answers.host_key_sha256)}")
    if answers.route_host_key_sha256:
        lines.append(
            f"route_host_key_sha256 = {_toml_str(answers.route_host_key_sha256)}"
        )
    if answers.host_key_check != "off":
        lines.append(f'host_key_check = {_toml_str(answers.host_key_check)}')
    if answers.host_key_algorithms:
        lines.append(
            f"host_key_algorithms = {_toml_array(answers.host_key_algorithms)}"
        )
    if answers.known_hosts:
        lines.append(f"known_hosts = {_toml_str(answers.known_hosts)}")
    if answers.proxy_jump:
        lines.append(f"proxy_jump = {_toml_str(answers.proxy_jump)}")
    if answers.interactive_auth:
        lines.append("interactive_auth = true")
    if answers.job_transport != "direct":
        lines.append(f"job_transport = {_toml_str(answers.job_transport)}")
    # The config loader defaults auto_connect to false, so the wizard default
    # (true) must be rendered explicitly to round-trip.  A target configured
    # for auto-connect needs the key present as true; omitting it (or writing
    # false) would fall back to the loader default and never auto-connect.
    if answers.auto_connect:
        lines.append("auto_connect = true")
    if answers.route_control != "client":
        if answers.route_control not in ROUTE_CONTROLS:
            raise ConfigError(
                f"target {answers.name!r} route_control must be one of "
                f"{', '.join(ROUTE_CONTROLS)}"
            )
        lines.append(f"route_control = {_toml_str(answers.route_control)}")
    if answers.root_mode != "fakeroot":
        lines.append(f"root_mode = {_toml_str(answers.root_mode)}")
    if answers.home_base:
        lines.append(f"home_base = {_toml_str(answers.home_base)}")
    if answers.clean_home:
        lines.append(f"clean_home = {_toml_str(answers.clean_home)}")
    if answers.cluster_id:
        lines.append(
            f"cluster_id = {_toml_str(_literal(answers.cluster_id, 'cluster id'))}"
        )
    # Discovery defaults for every root scalar the loader knows but the wizard
    # did not ask about (or that stays at its default).  ``proxy_jump`` and
    # tunnel forwarding defaults are only meaningful for tunnel transport.
    # Values the loader rejects when empty (container user, fingerprints) show
    # the fully resolved default, and every commented value keeps the
    # invariant that uncommenting it alone still loads.
    root_active = {
        key
        for key, present in (
            ("user", bool(answers.user)),
            ("client_key", bool(answers.client_key)),
            ("container_user", answers.container_user is not None),
            ("client_public_key", bool(answers.client_public_key)),
            ("agent_path", bool(answers.agent_path)),
            ("host_key_sha256", bool(answers.host_key_sha256)),
            ("route_host_key_sha256", bool(answers.route_host_key_sha256)),
            ("host_key_check", answers.host_key_check != "off"),
            ("host_key_algorithms", bool(answers.host_key_algorithms)),
            ("known_hosts", bool(answers.known_hosts)),
            ("proxy_jump", bool(answers.proxy_jump)),
            ("interactive_auth", answers.interactive_auth),
            ("job_transport", answers.job_transport != "direct"),
            ("auto_connect", answers.auto_connect),
            ("route_control", answers.route_control != "client"),
            ("root_mode", answers.root_mode != "fakeroot"),
            ("home_base", bool(answers.home_base)),
            ("clean_home", bool(answers.clean_home)),
            ("native_access", native_access),
            ("transport", answers.transport == "direct"),
            ("remote_host", answers.transport == "direct"),
            (
                "remote_port",
                answers.transport == "direct"
                or (native_access and answers.transport == "tunnel"),
            ),
        )
        if present
    }
    root_entries = list(TARGET_ROOT_OPTIONALS)
    if answers.transport == "direct":
        root_entries = [
            entry
            for entry in root_entries
            if entry[0] not in ("transport", "remote_host", "remote_port", "proxy_jump")
        ]
    lines += _commented_defaults(root_entries, skip=tuple(root_active))
    if answers.bundle:
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', answers.name, 'bundle'))}]"
        )
        lines.append('source = "computemcp-container"')
        if answers.bundle_deploy_dir:
            lines.append(f"deploy-dir = {_toml_str(answers.bundle_deploy_dir)}")
        if answers.bundle_provision_env:
            lines.append(
                f"provision-env = {_toml_array(answers.bundle_provision_env)}"
            )
        bundle_active = {
            key
            for key, present in (
                ("deploy-dir", bool(answers.bundle_deploy_dir)),
                ("provision-env", bool(answers.bundle_provision_env)),
            )
            if present
        }
        lines += _commented_defaults(
            TARGET_BUNDLE_OPTIONALS, skip=tuple(bundle_active)
        )
    if answers.container_runtime:
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', answers.name, 'container'))}]"
        )
        lines.append(f"runtime = {_toml_str(answers.container_runtime)}")
        if answers.container_storage_root:
            lines.append(f"storage-root = {_toml_str(answers.container_storage_root)}")
        if answers.container_image:
            lines.append(f"image = {_toml_str(answers.container_image)}")
        if answers.container_gpus:
            lines.append(f"gpus = {_toml_array(answers.container_gpus)}")
        if answers.container_host_home:
            lines.append(f"host-home = {_toml_str(answers.container_host_home)}")
        container_active = {
            key
            for key, present in (
                ("storage-root", bool(answers.container_storage_root)),
                ("image", bool(answers.container_image)),
                ("gpus", bool(answers.container_gpus)),
                ("host-home", bool(answers.container_host_home)),
            )
            if present
        }
        container_entries: list[tuple[str, object] | tuple[str, object, str]] = []
        for key, value, hint in TARGET_CONTAINER_OPTIONALS:
            if key in ("cpus", "memory") and answers.container_runtime == "apptainer":
                continue
            if key in ("shm-size", "memory-swap") and (
                answers.container_runtime == "apptainer" or slurm_configured
            ):
                continue
            if key == "oom-score-adj" and (
                answers.container_runtime != "podman" or slurm_configured
            ):
                continue
            if key == "host-home":
                value = f"$HOME/computemcp-homes/{answers.name}/home"
            elif key == "image":
                value = DEFAULT_IMAGES[answers.container_runtime]
            container_entries.append((key, value, hint))
        lines += _commented_defaults(container_entries, skip=tuple(container_active))
    if slurm_configured and not answers.queue_profiles:
        # Comments-only v2 Slurm defaults: the active target stays non-Slurm
        # (loadable) until the operator uncomments a coherent queue block.
        if policy_active:
            raise ConfigError(
                "config v2 canonical Slurm targets require at least one queue "
                "profile (use stub=True for a discovery-only stub)"
            )
        lines.append("")
        lines.append(
            "# Managed Slurm policy snippets (config v2; comments only)."
        )
        lines.append(
            "# Uncomment and edit to opt in; config-version = 2 lives in the"
        )
        lines.append(
            "# entry file, and client grants live in access trees."
        )
        lines.extend(
            _commented_v2_policy_snippet(
                answers.name, include_bundle=not answers.bundle
            )
        )
        return "\n".join(lines) + "\n"
    if slurm_configured:
        queues_own_nodes = bool(answers.queue_profiles) and all(
            profile.stub
            or (
                profile.node_cpus is not None
                and profile.node_gpus is not None
                and profile.node_memory is not None
            )
            for profile in answers.queue_profiles
        )
        if not queues_own_nodes:
            lines.append("")
            lines.append(
                f"[{_toml_key_path(('targets', answers.name, 'node'))}]"
            )
            node_active = set()
            if answers.node_cpus is not None:
                lines.append(f"cpus = {answers.node_cpus}")
                node_active.add("cpus")
            if answers.node_gpus is not None:
                gpus = _validate_positive_int(
                    answers.node_gpus,
                    f"target {answers.name!r} node.gpus",
                )
                lines.append(f"gpus = {gpus}")
                node_active.add("gpus")
            if answers.node_memory not in (None, ""):
                lines.append(
                    "memory = "
                    + _render_memory_quantity(
                        answers.node_memory,
                        where=f"target {answers.name!r} node.memory",
                    )
                )
                node_active.add("memory")
            lines += _commented_defaults(
                TARGET_NODE_OPTIONALS, skip=tuple(node_active)
            )

        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', answers.name, 'allocation'))}]"
        )
        allocation_active = set()
        if answers.allocation_single:
            lines.append(f"single-node = {_toml_str(answers.allocation_single)}")
            allocation_active.add("single-node")
        if answers.allocation_multi:
            lines.append(f"multi-node = {_toml_str(answers.allocation_multi)}")
            allocation_active.add("multi-node")
        if answers.allocation_max_nodes is not None:
            lines.append(f"max-nodes = {answers.allocation_max_nodes}")
            allocation_active.add("max-nodes")
        lines += _commented_defaults(
            TARGET_ALLOCATION_OPTIONALS, skip=tuple(allocation_active)
        )

        if (
            answers.resource_pool
            or answers.default_queue
            or answers.shared_queue
            or answers.queue_profiles
        ):
            lines.append("")
            lines.append(
                f"[{_toml_key_path(('targets', answers.name, 'slurm'))}]"
            )
            slurm_active: set[str] = set()
            if answers.resource_pool:
                lines.append(
                    f"resource-pool = {_toml_str(_literal(answers.resource_pool, 'resource pool name'))}"
                )
                slurm_active.add("resource-pool")
            if answers.default_queue:
                lines.append(
                    f"default-queue = {_toml_str(validate_target_name(answers.default_queue))}"
                )
                slurm_active.add("default-queue")
            if answers.shared_queue:
                lines.append(
                    f"shared-queue = {_toml_str(validate_target_name(answers.shared_queue))}"
                )
                slurm_active.add("shared-queue")
            if answers.cluster_id:
                slurm_active.add("cluster_id")
            runnable_example = answers.default_queue or next(
                (profile.name for profile in answers.queue_profiles if not profile.stub),
                None,
            )
            first_profile = next(
                (profile.name for profile in answers.queue_profiles), "short"
            )
            slurm_comments: list[tuple[str, object, str]] = []
            for key, value, hint in TARGET_SLURM_V2_OPTIONALS:
                if key == "default-queue":
                    value = runnable_example or first_profile
                elif key == "shared-queue":
                    if runnable_example is None:
                        continue
                    value = runnable_example
                slurm_comments.append((key, value, hint))
            lines += _commented_defaults(
                slurm_comments, skip=tuple(slurm_active)
            )
            if not answers.inspect_operations and any(
                not profile.stub for profile in answers.queue_profiles
            ):
                lines.append("")
                lines.append(
                    "# Optional config v2 Slurm inspection policy (comments only):"
                )
                lines.append(
                    "# ["
                    + _toml_key_path(('targets', answers.name, 'slurm', 'inspect'))
                    + "]"
                )
                lines.append(
                    "# An absent operations key enables all five operations; "
                    "omit \"nodes\" to opt out of node inspection."
                )
                lines += _commented_defaults(TARGET_INSPECT_V2_OPTIONALS)

        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', answers.name, 'slurm', 'sbatch'))}]"
        )
        # Queue-owned partition/account/qos/time never live on the base stage
        # in config v2; queue profiles render the scheduler controls.
        lines.append("ntasks-per-node = 1")
        sbatch_active = {"ntasks-per-node"}
        lines += _commented_defaults(
            TARGET_SLURM_STAGE_SBATCH_OPTIONALS, skip=tuple(sbatch_active)
        )
        # Active calculated-value mappings: each enabled mapping owns its field
        # and emits the site-compatible spelling instead of implicit defaults.
        lines.append("")
        lines += _render_active_mapping_lines(
            answers.name,
            "sbatch",
            (
                "nodes",
                "gpus-per-node",
                "cpus-per-node",
                "memory-per-node",
                "exclusive",
            ),
        )

        lines.append("")
        lines.append(
            f"[{_toml_key_path(('targets', answers.name, 'slurm', 'srun'))}]"
        )
        lines.append("ntasks-per-node = 1")
        srun_active = {"ntasks-per-node"}
        if answers.srun_cpu_bind:
            lines.append(f"cpu-bind = {_toml_str(answers.srun_cpu_bind)}")
            srun_active.add("cpu-bind")
        lines += _commented_defaults(
            TARGET_SLURM_STAGE_SRUN_OPTIONALS, skip=tuple(srun_active)
        )
        lines.append("")
        lines += _render_active_mapping_lines(
            answers.name, "srun", ("nodes", "cpus-per-node")
        )
        if not answers.resource_pool:
            raise ConfigError(
                "config v2 canonical Slurm targets require a resource pool"
            )
        if any(not profile.stub for profile in answers.queue_profiles) and not answers.default_queue:
            raise ConfigError(
                "config v2 with a full queue requires default_queue"
            )
        if answers.discovery_fields and not answers.inspect_operations:
            raise ConfigError(
                "config v2 inspect fields require inspect_operations"
            )
        recipe_names: list[str] = []
        for recipe in answers.environment_recipes:
            if not isinstance(recipe, QueueEnvironmentAnswers):
                raise ConfigError(
                    "environment_recipes entries must be QueueEnvironmentAnswers"
                )
            recipe_name = validate_target_name(recipe.name)
            if recipe_name in recipe_names:
                raise ConfigError(
                    f"duplicate environment recipe {recipe_name!r}"
                )
            recipe_names.append(recipe_name)
        for recipe in answers.environment_recipes:
            lines.append("")
            lines.extend(
                render_v2_environment_recipe_block(answers.name, recipe)
                .rstrip("\n")
                .splitlines()
            )
        if answers.inspect_operations:
            lines.append("")
            lines.extend(
                render_inspect_block(
                    answers.name,
                    answers.inspect_operations,
                    timeout_seconds=answers.inspect_timeout_seconds,
                    max_output_bytes=answers.inspect_max_output_bytes,
                    cache_seconds=answers.inspect_cache_seconds,
                    fields=answers.discovery_fields or None,
                    operations_commented=answers.inspect_operations_commented,
                )
                .rstrip("\n")
                .splitlines()
            )
        for profile in answers.queue_profiles:
            lines.append("")
            lines.extend(
                render_v2_queue_block(
                    answers.name,
                    profile,
                    base_node_cpus=answers.node_cpus,
                    base_node_gpus=answers.node_gpus,
                    base_node_memory=answers.node_memory,
                )
                .rstrip("\n")
                .splitlines()
            )
    return "\n".join(lines) + "\n"


def _preset_raw_leaf(table: Mapping[str, object], parts: tuple[str, ...]) -> tuple[object, bool]:
    current: object = table
    for part in parts[:-1]:
        if not isinstance(current, Mapping) or part not in current:
            return None, False
        current = current[part]
        if not isinstance(current, Mapping):
            return None, False
    key = parts[-1]
    if isinstance(current, Mapping) and key in current:
        return current[key], True
    return None, False


def _normalize_preset_definitions_for_setup(
    preset_definitions: Mapping[str, object] | None,
) -> tuple[dict[str, object], dict[str, Mapping[str, object]]]:
    """Validate explicitly supplied v2 preset definitions for rendering.

    Accepts ``PresetDefinition`` objects from an existing validated config or
    strict raw ``[presets.<alias>]`` tables.  Raw tables keep their original
    scalar spelling in the rendered TOML; validated objects are formatted from
    their canonical typed lock values.  Malformed, cyclic or unknown input is
    rejected with ``ConfigError`` instead of being dropped.
    """
    from . import presets as presets_module

    if preset_definitions is None:
        return {}, {}
    if not isinstance(preset_definitions, Mapping):
        raise ConfigError("preset_definitions must be a mapping")
    if not preset_definitions:
        return {}, {}

    definitions: dict[str, object] = {}
    raw_tables: dict[str, Mapping[str, object]] = {}
    raw_defs: dict[str, Mapping[str, object]] = {}
    for alias, value in preset_definitions.items():
        if not isinstance(alias, str) or not alias:
            raise ConfigError("preset definition alias must be a non-empty string")
        validate_target_name(alias)
        if isinstance(value, presets_module.PresetDefinition):
            if value.alias != alias:
                raise ConfigError(
                    f"presets.{alias}: definition alias does not match its map key"
                )
            definitions[alias] = value
        elif isinstance(value, Mapping):
            raw_defs[alias] = value
        else:
            raise ConfigError(f"presets.{alias} must be a table or PresetDefinition")
    if raw_defs:
        referenced_targets: set[str] = set()
        for table in raw_defs.values():
            target = table.get("target")
            if isinstance(target, str):
                referenced_targets.add(target)
        parsed = presets_module.parse_preset_definitions_v2(
            raw_defs,
            real_target_names=frozenset(referenced_targets),
        )
        definitions.update(parsed)
        raw_tables.update(raw_defs)
    # Validate the complete graph (unknown parent, cycle, depth, queue-change
    # environment rule) before rendering anything.
    presets_module.resolve_preset_definitions(definitions)
    return definitions, raw_tables


_PRESET_ALLOCATION_ORDER = (
    "allocation.nodes",
    "allocation.mode",
    "allocation.gpus-per-node",
    "allocation.cpus-per-node",
    "allocation.mem-per-node",
)


def _preset_display_value(path: str, value: object) -> object:
    from .config import format_duration_minutes

    if path == "slurm.sbatch.time":
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConfigError("preset slurm.sbatch.time must be canonical minutes")
        return format_duration_minutes(value)
    if path == "allocation.mem-per-node" and isinstance(value, int):
        if isinstance(value, bool):
            raise ConfigError("preset allocation.mem-per-node must be MiB")
        return f"{value}M"
    return value


def _render_preset_definition_lines(
    alias: str,
    definition: object,
    raw_table: Mapping[str, object] | None = None,
) -> list[str]:
    from . import presets as presets_module

    assert isinstance(definition, presets_module.PresetDefinition)
    locks = dict(definition.explicit_locks)
    raw_values: dict[str, object] = {}
    for path in locks:
        if raw_table is not None:
            spec = presets_module.PRESET_LEAF_REGISTRY[path]
            extracted, found = _preset_raw_leaf(raw_table, spec.toml_parts)
            if found:
                raw_values[path] = extracted
                continue
        raw_values[path] = _preset_display_value(path, locks[path])

    lines = [f"[{_toml_key_path(('presets', alias))}]"]
    if definition.target is not None:
        lines.append(f"target = {_toml_str(definition.target)}")
    if definition.inherits is not None:
        lines.append(f"inherits = {_toml_str(definition.inherits)}")
    if "queue" in raw_values:
        lines.append(f"queue = {_toml_value(raw_values['queue'])}")
    if "environment" in raw_values:
        lines.append(f"environment = {_toml_value(raw_values['environment'])}")
    allocation_paths = [p for p in _PRESET_ALLOCATION_ORDER if p in raw_values]
    if allocation_paths:
        lines.append("")
        lines.append(f"[{_toml_key_path(('presets', alias, 'allocation'))}]")
        for path in allocation_paths:
            key = path.split(".", 1)[1]
            lines.append(f"{key} = {_toml_value(raw_values[path])}")
    if "slurm.sbatch.time" in raw_values:
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('presets', alias, 'slurm', 'sbatch'))}]"
        )
        lines.append(f"time = {_toml_value(raw_values['slurm.sbatch.time'])}")
    return lines


def _normalize_client_presets_for_setup(
    client_id: str,
    client_presets: Mapping[str, object] | None,
    known_aliases: Mapping[str, object],
) -> list[tuple[str, int]]:
    from . import presets as presets_module
    from .config import MAX_POLICY_COUNT

    if not isinstance(known_aliases, Mapping):
        raise ConfigError("preset aliases must be a mapping")
    if client_presets is None:
        return []
    if not isinstance(client_presets, Mapping):
        raise ConfigError("client_presets must be a mapping")
    if not client_presets:
        return []

    def _grant_like(value: object) -> bool:
        if isinstance(value, presets_module.PresetGrant):
            return True
        return isinstance(value, Mapping) and set(value) <= {"max-jobs"}

    def _client_map() -> bool:
        for key, value in client_presets.items():
            if not isinstance(value, Mapping):
                return False
            if not value:
                if key != client_id:
                    return False
                continue
            for grant in value.values():
                if not _grant_like(grant):
                    return False
        return True

    if _client_map():
        extra_clients = sorted(
            str(key) for key in client_presets if key != client_id
        )
        if extra_clients:
            raise ConfigError(
                "client_presets renders only the configured client; "
                f"unexpected client(s): {', '.join(extra_clients)}"
            )
        alias_grants = client_presets.get(client_id, {})
        if not isinstance(alias_grants, Mapping):
            raise ConfigError("client_presets entries must map alias -> grant table")
    else:
        alias_grants = client_presets

    normalized: list[tuple[str, int]] = []
    for raw_alias, raw_grant in alias_grants.items():
        if not isinstance(raw_alias, str) or not raw_alias:
            raise ConfigError("client preset alias must be a non-empty string")
        alias = validate_target_name(raw_alias)
        if alias not in known_aliases:
            raise ConfigError(
                f"clients.{client_id}.presets.{alias} references unknown preset alias"
            )
        if isinstance(raw_grant, presets_module.PresetGrant):
            if raw_grant.alias != alias:
                raise ConfigError(
                    f"clients.{client_id}.presets.{alias} grant alias mismatch"
                )
            if raw_grant.client_id != client_id:
                raise ConfigError(
                    f"clients.{client_id}.presets.{alias} grant client mismatch"
                )
            max_jobs = raw_grant.max_jobs
        elif isinstance(raw_grant, Mapping):
            unknown = sorted(str(key) for key in raw_grant if key != "max-jobs")
            if unknown:
                raise ConfigError(
                    f"clients.{client_id}.presets.{alias} has unsupported key(s): "
                    f"{', '.join(unknown)}"
                )
            if "max-jobs" not in raw_grant:
                raise ConfigError(
                    f"clients.{client_id}.presets.{alias}.max-jobs is required"
                )
            max_jobs = raw_grant["max-jobs"]
        else:
            raise ConfigError(
                f"clients.{client_id}.presets.{alias} must be a grant table"
            )
        if (
            isinstance(max_jobs, bool)
            or not isinstance(max_jobs, int)
            or max_jobs < 1
            or max_jobs > MAX_POLICY_COUNT
        ):
            raise ConfigError(
                f"clients.{client_id}.presets.{alias}.max-jobs must be a "
                "positive integer"
            )
        normalized.append((alias, max_jobs))
    normalized.sort(key=lambda item: item[0])
    return normalized


def _render_client_presets_lines(
    client_id: str, grants: Sequence[tuple[str, int]]
) -> list[str]:
    lines: list[str] = []
    for alias, max_jobs in grants:
        if lines:
            lines.append("")
        lines.append(
            f"[{_toml_key_path(('clients', client_id, 'presets', alias))}]"
        )
        lines.append(f"max-jobs = {max_jobs}")
    return lines


_CLIENT_RESOURCE_LIMIT_KEYS = (
    "max-active-jobs",
    "max-total-nodes",
    "max-total-gpus",
    "max-total-cpus",
    "max-total-memory",
)


def _render_client_resource_limits_lines(
    client_id: str, resource_limits: Mapping[str, object] | None
) -> list[str]:
    """Render operator-approved config v2 per-pool client budgets."""
    validate_target_name(client_id)
    if resource_limits is None:
        return []
    if not isinstance(resource_limits, Mapping):
        raise ConfigError("client_resource_limits must be a mapping")
    normalized: dict[str, dict[str, int]] = {}
    for raw_pool, raw_table in resource_limits.items():
        if not isinstance(raw_pool, str):
            raise ConfigError("client_resource_limits keys must be pool names")
        pool = validate_literal_name(raw_pool, what="resource pool name")
        if not isinstance(raw_table, Mapping):
            raise ConfigError("client_resource_limits must map pool -> table")
        inner: dict[str, int] = {}
        for raw_dim, raw_value in raw_table.items():
            if not isinstance(raw_dim, str) or raw_dim not in _CLIENT_RESOURCE_LIMIT_KEYS:
                raise ConfigError(
                    f"client_resource_limits has unsupported key {raw_dim!r}"
                )
            where = f"client_resource_limits[{pool!r}].{raw_dim}"
            if raw_dim == "max-total-memory":
                inner[raw_dim] = parse_limit_memory_mib(raw_value, where=where)
            else:
                inner[raw_dim] = _validate_positive_int(
                    raw_value,
                    where,
                    allow_zero=True,
                )
        normalized[pool] = inner
    if not normalized:
        return []
    rendered = ", ".join(
        f"{_toml_quote(pool)} = {_render_resource_limits_inline(table)}"
        for pool, table in sorted(normalized.items())
    )
    return [f"resource_limits = {{ {rendered} }}"]


def render_gateway_config(
    *,
    listen: str,
    port: int,
    allow_enrollment: bool,
    client_id: str,
    client_targets: tuple[str, ...] = (),
    client_label: str | None = None,
    token_file: str | None,
    include: list[str] | None = None,
    client_grants: Mapping[str, object] | None = None,
    resource_pools: Sequence[ResourcePoolAnswers] | None = None,
    config_version: int | None = None,
    client_access: Mapping[str, object] | None = None,
    client_resource_limits: Mapping[str, object] | None = None,
    client_admin: bool = False,
    preset_definitions: Mapping[str, object] | None = None,
    client_presets: Mapping[str, object] | None = None,
    included_preset_aliases: Sequence[str] | None = None,
    preset_example_target: str | None = None,
    preset_example_queue: str | None = None,
    preset_example_environment: str | None = None,
) -> str:
    """Render a config v2 gateway configuration as commented TOML.

    Targets live in their own include files (see :func:`target_relative_path`);
    the main file only lists them under ``include`` and always writes
    ``config-version = 2``.  Clients carry no ``targets`` list;
    ``client_access`` is the operator-approved access tree rendered as
    ``[clients.<id>.access.*]`` tables and omitted access renders an active
    empty access table (which grants nothing) plus concrete commented examples.
    ``client_resource_limits`` renders the v2 per-pool budgets.
    ``client_grants`` grant maps and non-empty ``client_targets`` are rejected;
    no token or secret is ever rendered.

    ``client_admin`` is rendered as an explicit ``admin = true/false`` boolean
    (default ``false``).  Bootstrap sets it for the operator client; wildcard
    target access never implies administrator privileges.

    Optional keyword-only ``preset_definitions`` and ``client_presets`` render
    strict config v2 ``[presets.<alias>]`` definitions and
    ``[clients.<id>.presets.<alias>]`` grants for an existing validated config.
    Omitted definitions count as empty, so grants for aliases not known from
    either ``preset_definitions`` or ``included_preset_aliases`` are rejected
    like the loader.  ``included_preset_aliases`` lists aliases declared only
    in include files: they satisfy grant validation without being rendered into
    the entry file, and aliases also rendered via ``preset_definitions`` are
    rejected as duplicate preset aliases.  Omitted or malformed input is never
    synthesized or dropped.  Default output
    without active presets is unchanged and bootstrap never creates active
    preset aliases automatically.  The optional ``preset_example_*`` names
    anchor the commented preset and client discovery examples to a real
    target/queue/environment when known; they are only rendered as comments and
    grant nothing.
    """
    if type(client_admin) is not bool:
        raise ConfigError("client_admin must be true or false")
    version = CONFIG_VERSION_V2 if config_version is None else config_version
    if isinstance(version, bool) or version != CONFIG_VERSION_V2:
        raise ConfigError(
            f"unsupported config_version {version!r}; config v2 is required"
        )
    preset_defs: dict[str, object] = {}
    raw_preset_tables: dict[str, Mapping[str, object]] = {}
    preset_grants: list[tuple[str, int]] = []
    if client_grants is not None:
        raise ConfigError(
            "config v2 rejects client_grants; use client_access"
        )
    if client_targets:
        raise ConfigError(
            "config v2 clients do not carry target lists; express grants "
            "in client_access (pass client_targets=())"
        )
    if preset_definitions is not None:
        preset_defs, raw_preset_tables = (
            _normalize_preset_definitions_for_setup(preset_definitions)
        )
    included_aliases: set[str] = set()
    if included_preset_aliases is not None:
        if isinstance(included_preset_aliases, (str, bytes)) or not isinstance(
            included_preset_aliases, Sequence
        ):
            raise ConfigError(
                "included_preset_aliases must be a sequence of preset aliases"
            )
        for raw_alias in included_preset_aliases:
            if not isinstance(raw_alias, str) or not raw_alias:
                raise ConfigError(
                    "included preset alias must be a non-empty string"
                )
            alias = validate_target_name(raw_alias)
            if alias in preset_defs:
                raise ConfigError(
                    f"presets.{alias} is rendered in the entry config and cannot "
                    "also be declared by an included file (duplicate preset alias)"
                )
            included_aliases.add(alias)
    known_preset_aliases: dict[str, object] = dict(preset_defs)
    for alias in included_aliases:
        known_preset_aliases[alias] = None
    if client_presets is not None:
        preset_grants = _normalize_client_presets_for_setup(
            client_id,
            client_presets,
            known_preset_aliases,
        )
    lines = [
        "# computeMCP gateway configuration.",
        "#",
        "# Generated by `computeMCP-gateway --bootstrap`.  Each target is a",
        "# separate file under systems/, included below.  Edit freely; the",
        "# gateway validates the file on start and on reload.",
    ]
    lines.append("#")
    lines.append("# Config v2: queue-local environments and client access trees.")
    lines.append("config-version = 2")
    if include:
        lines.append("")
        lines.append("include = [")
        for entry in include:
            lines.append(f"    {_toml_str(entry)},")
        lines.append("]")
    if preset_defs:
        lines.append("")
        for index, alias in enumerate(sorted(preset_defs)):
            if index:
                lines.append("")
            lines.extend(
                _render_preset_definition_lines(
                    alias,
                    preset_defs[alias],
                    raw_preset_tables.get(alias),
                )
            )
    lines += [
        "",
        "[server]",
        f"listen = {_toml_str(listen)}",
        f"port = {port}",
        f"allow_enrollment = {'true' if allow_enrollment else 'false'}",
    ]
    lines += _commented_defaults(SERVER_OPTIONALS)
    lines += ["", "[ssh]"]
    lines += _commented_defaults(SSH_OPTIONALS)
    lines += ["", "[sessions]"]
    lines += _commented_defaults(SESSION_OPTIONALS)
    lines += ["", "[auth]"]
    if token_file:
        lines.append(f"token_file = {_toml_str(token_file)}")
    else:
        lines += _commented_defaults(AUTH_OPTIONALS)
    lines.append("")
    lines.append(f"[{_toml_key_path(('clients', client_id))}]")
    admin_hint = (
        "explicit operator administrator"
        if client_admin
        else "explicit operator flag; wildcard targets or access never imply admin"
    )
    admin_line = f"admin = {'true' if client_admin else 'false'}  # {admin_hint}"
    if client_label:
        lines.append(f"label = {_toml_str(client_label)}")
    lines.append(admin_line)
    lines += _commented_defaults(
        [
            entry
            for entry in CLIENT_V2_OPTIONALS
            if entry[0] in ("label", "token_hash")
        ],
        skip=("label",) if client_label else (),
    )
    lines.extend(
        _render_client_resource_limits_lines(
            client_id, client_resource_limits
        )
    )
    if not client_access:
        lines.append(
            f"[{_toml_key_path(('clients', client_id, 'access'))}]"
        )
        example_pool = resource_pools[0] if resource_pools else None
        pool_name = example_pool.name if example_pool is not None else "rosi-site"
        lines.extend(
            _commented_v2_client_access_snippet(
                client_id,
                include_resource_limits=client_resource_limits is None,
                target_name=preset_example_target or "rosi",
                queue_name=preset_example_queue or "short",
                environment_name=preset_example_environment or "development",
                pool_name=pool_name,
                resource_pool=example_pool,
            )
        )
    else:
        lines.append("")
        lines.extend(render_v2_access_lines(client_id, client_access))
    if preset_grants:
        lines.append("")
        lines.extend(_render_client_presets_lines(client_id, preset_grants))
    lines.append("")
    lines.extend(_commented_drafts_snippet())
    lines.append("")
    lines.extend(_commented_pagination_snippet())
    lines.append("")
    lines.extend(
        _commented_v2_preset_snippet(
            client_id,
            target_name=preset_example_target or "rosi",
            queue_name=preset_example_queue or "gpu-v100",
            environment_name=preset_example_environment or "development",
            reserved_aliases=(
                *preset_defs,
                *sorted(included_aliases),
                *(alias for alias, _max_jobs in preset_grants),
            ),
        )
    )
    if resource_pools is not None:
        for pool in resource_pools:
            if not isinstance(pool, ResourcePoolAnswers):
                raise ConfigError("resource_pools entries must be ResourcePoolAnswers")
            lines.append("")
            lines.extend(
                render_resource_pool_block(pool).rstrip("\n").splitlines()
            )
    else:
        lines.append("")
        lines.extend(_COMMENTED_POOL_SNIPPET)
    lines.append("")
    return "\n".join(lines).rstrip("\n") + "\n"


def render_tokens_file(entries: list[tuple[str, str]]) -> str:
    lines = [
        "# Generated by computeMCP setup; contains sha256 hashes only.",
        "# Keep plaintext tokens out of this file.",
        "",
        "[tokens]",
    ]
    for client_id, token in entries:
        lines.append(f"{_toml_str(client_id)} = {_toml_str(hash_token(token))}")
    return "\n".join(lines) + "\n"


SYSTEMS_DIRNAME = "systems"


def target_relative_path(name: str) -> str:
    """Path of a target's include file relative to the config directory."""
    return f"{SYSTEMS_DIRNAME}/{name}.toml"


def render_target_file(
    answers: TargetAnswers, *, config_version: int | None = None
) -> str:
    """Render one target as a standalone, includable TOML file.

    An include fragment never carries ``config-version`` (entry-file only).
    """
    header = (
        f"# computeMCP target {answers.name!r}.\n"
        f"# Included by the main gateway configuration; edit freely.\n"
    )
    return (
        header
        + render_target_block(answers, config_version=config_version).strip("\n")
        + "\n"
    )


def _write_target_file_locked(
    target_path: Path,
    answers: TargetAnswers,
    *,
    config_version: int | None = None,
) -> None:
    """Write one target include file; caller holds ``target_path``'s lock."""
    _atomic_write(
        target_path,
        render_target_file(answers, config_version=config_version),
        mode=_existing_mode(target_path),
    )


def write_target_file(
    config_dir: Path,
    answers: TargetAnswers,
    *,
    config_version: int | None = None,
) -> Path:
    """Write a target's include file and return its path.

    The file lives in a ``systems/`` subdirectory so a target name can never
    collide with the main config or the token file.  Config v2 is the only
    supported schema and ``config-version`` is never written into the include
    file.  The write takes the target file's persistent shared lock and keeps
    an existing file's permissions.
    """
    systems_dir = config_dir / SYSTEMS_DIRNAME
    systems_dir.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        systems_dir.chmod(0o700)
    target_path = systems_dir / f"{answers.name}.toml"
    with _path_locks([target_path]):
        _write_target_file_locked(
            target_path, answers, config_version=config_version
        )
    return target_path


# ---------------------------------------------------------------------------
# SSH alias probing
# ---------------------------------------------------------------------------
def probe_ssh_alias(alias: str) -> dict | None:
    """Best-effort ``ssh -G <alias>`` lookup; returns None on any failure."""
    try:
        result = subprocess.run(
            ["ssh", "-G", alias],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    info: dict = {"identityfiles": []}
    for line in result.stdout.splitlines():
        key, _, value = line.partition(" ")
        value = value.strip()
        if key == "user" and value:
            info["user"] = value
        elif key == "hostname" and value:
            info["hostname"] = value
        elif key == "port" and value:
            info["port"] = value
        elif key == "identityfile" and value:
            info["identityfiles"].append(value)
    return info


# ---------------------------------------------------------------------------
# Target wizard
# ---------------------------------------------------------------------------
def collect_target(
    wizard: Wizard,
    existing: set[str],
    *,
    config_version: int | None = CONFIG_VERSION_V2,
    existing_resource_pools: tuple[str, ...] = (),
) -> TargetAnswers:
    """Ask every question for one target; optional block when applicable.

    Config v2 is the only supported schema, so a Slurm target always asks for
    the canonical queue and queue-local environment fields.
    """
    if config_version is None:
        config_version = CONFIG_VERSION_V2
    if isinstance(config_version, bool) or config_version != CONFIG_VERSION_V2:
        raise WizardAbort(
            f"unsupported config version {config_version!r}; config v2 is required"
        )
    existing_lower = {name.lower() for name in existing}

    def unique_name(value: str) -> str | None:
        message = _validate_target_name(value)
        if message:
            return message
        if value.lower() in existing_lower:
            return f"target {value!r} already exists"
        return None

    wizard.section("Target")
    wizard.say(
        "  A target is one remote system the gateway connects to.  The name is"
    )
    wizard.say("  only used inside computeMCP.")
    name = wizard.ask(
        "Target name", description="short label, e.g. hal or rosi", validator=unique_name
    )

    wizard.say("")
    wizard.say("  The gateway reaches the target through an SSH alias from")
    wizard.say("  ~/.ssh/config (recommended) or a direct address.")
    transport = wizard.ask(
        "Transport",
        description="tunnel uses an SSH alias; direct dials host:port",
        default="tunnel",
        choices=TRANSPORTS,
    )

    answers = TargetAnswers(name=name, transport=transport)
    session_user = os.environ.get("USER") or ""
    direct_port_used_default = False
    if transport == "tunnel":
        alias = wizard.ask(
            "SSH alias",
            description="one or more ~/.ssh/config Host names, tried in order; "
            "comma-separate for failover, e.g. hal,ex_hal",
            validator=_validate_aliases,
        )
        aliases = _split_list(alias)
        answers.ssh_targets = aliases
        probed = probe_ssh_alias(aliases[0])
        default_user = (probed or {}).get("user") or session_user
        remote_user = wizard.ask(
            "Remote user",
            description="login user for the container/route connection; press "
            "Enter for the current user, or type - to leave it unset and let "
            "the SSH config decide",
            default=default_user,
            required=False,
        )
        answers.user = _normalize_user(remote_user)
        default_key = str(Path.home() / ".ssh" / "computemcp_container")
        answers.client_key = wizard.ask(
            "Private key path",
            description="dedicated container key, or - to use an SSH agent",
            default=default_key,
        )
        if answers.client_key == "-":
            answers.client_key = ""
            answers.client_public_key = wizard.ask(
                "Container public key path",
                description="public key selecting the agent identity; blank provisions "
                "with the key the login host accepts",
                required=False,
            )
            answers.agent_path = wizard.ask(
                "SSH agent socket",
                description="socket that supplies the keys; with a public key path, "
                "route aliases may override it",
                default="SSH_AUTH_SOCK",
            )
    else:
        host = wizard.ask("Remote host", description="IP or hostname")
        port = wizard.ask_int(
            "Remote port",
            description="endpoint sshd port (container sshd 2222; host sshd "
            "22 for native access)",
            default=2222,
            minimum=1,
            maximum=65535,
        )
        answers.ssh_targets = ()
        answers.direct_host = host
        direct_port_used_default = wizard.last_answer_used_default
        answers.direct_port = port or 2222
        default_endpoint_user = (
            session_user
            if session_user and _validate_container_user(session_user) is None
            else None
        )
        endpoint_user = wizard.ask(
            "Endpoint login user",
            description="container login user (container_user), or the native "
            "host account when no container is configured; press Enter for "
            f"the current user ({default_endpoint_user or 'unset'}), or - to "
            "leave it unset",
            default=default_endpoint_user,
            required=False,
            validator=_validate_endpoint_user,
        )
        normalized_endpoint_user = _normalize_user(endpoint_user)
        answers.container_user = normalized_endpoint_user or None
        # Direct targets dial the endpoint sshd directly, so they need an
        # active endpoint key like tunnel targets; render the wizard default
        # instead of leaving authentication unconfigured.
        answers.client_key = str(
            Path.home() / ".ssh" / "computemcp_container"
        )

    host_key = wizard.ask(
        "Container host-key fingerprint",
        description="enter SHA256:... to pin a key, 'accept-new' to trust and save "
        "the first key, or leave blank to disable verification",
        required=False,
        validator=_validate_host_key,
    )
    if host_key in ("", "accept-new"):
        answers.host_key_check = host_key or "off"
        # Even without a pin, negotiate the algorithm served by the bundle's sshd.
        answers.host_key_algorithms = ("ssh-ed25519",)
        wizard.say(
            "  The gateway will save the first fingerprint and reject later changes."
            if host_key
            else "  Blank fingerprint: host-key verification is disabled "
            '(host_key_check = "off"); host_key_algorithms defaults to '
            '["ssh-ed25519"].'
        )
    else:
        answers.host_key_check = "on"
        answers.host_key_sha256 = host_key
        algorithms = wizard.ask(
            "Host-key algorithms",
            description="comma list of ssh-keygen key types to accept",
            default="ssh-ed25519",
        )
        answers.host_key_algorithms = _split_list(algorithms)

    answers.interactive_auth = wizard.confirm(
        "Does the login node require a second factor (password/OTP)?",
        default=False,
        description="2FA targets connect only on an explicit connect/refresh",
    )
    if answers.interactive_auth:
        # A second factor cannot be supplied while the gateway connects on its
        # own, so auto-connect is forced off and the question is skipped.
        answers.auto_connect = False
        wizard.say(
            "  Auto-connect is unavailable for 2FA targets; the gateway "
            "connects this target only on an explicit connect/refresh."
        )
    else:
        answers.auto_connect = wizard.confirm(
            "Automatically connect this target on gateway start?",
            default=True,
            description="disabled targets connect only on an explicit "
            "connect/refresh",
        )
    answers.route_control = wizard.ask(
        "Route control",
        description="who may start/reopen/refresh/stop the route: 'client' "
        "allows any client with target access; 'operator' limits route control "
        "to an administrator or the gateway operator (clients keep access to "
        "an already-live route for exec, files, PTY sessions and jobs)",
        default="client",
        choices=ROUTE_CONTROLS,
    )

    # -- container ---------------------------------------------------------
    wizard.section("Container")
    if wizard.confirm(
        "Configure the development container?",
        default=True,
        description="runtime, storage, base image and GPU vendors",
    ):
        answers.container_runtime = wizard.ask(
            "Container runtime",
            description="how the container is built and started on the target",
            default="apptainer",
            choices=CONTAINER_RUNTIMES,
        )
        answers.container_storage_root = wizard.ask(
            "Storage root",
            description="absolute remote directory for sandbox and state; "
            "v2 homes default to a sibling <path>-homes directory; must be "
            "visible to login and compute nodes, e.g. "
            "/scratch/USER/computemcp",
            default="/scratch/USER/computemcp",
            validator=_validate_storage_root,
        )
        answers.container_image = wizard.ask(
            "Base image",
            description="docker:// registry ref for Apptainer (repeated "
            "prefix collapsed), plain ref for Docker/Podman",
            default=DEFAULT_IMAGES[answers.container_runtime],
        )
        vendors = wizard.ask(
            "GPU vendors",
            description=(
                "nvidia; blank for CPU-only"
                if answers.container_runtime == "podman"
                else "comma list, any of nvidia, amd, intel; blank for CPU-only"
            ),
            default="",
            required=False,
            validator=(
                _validate_podman_gpu_vendors
                if answers.container_runtime == "podman"
                else _validate_gpu_vendors
            ),
        )
        answers.container_gpus = tuple(
            v.strip() for v in vendors.replace(" ", "").split(",") if v.strip()
        )
    else:
        answers.native_access = True
        wizard.say(
            "  No container configured: rendering native_access = true for "
            "unsandboxed host access."
        )
        host_user = answers.container_user or answers.user or session_user
        if host_user and _validate_container_user(host_user) is None:
            answers.container_user = host_user
        else:
            default_host_user = (
                session_user
                if session_user and _validate_container_user(session_user) is None
                else None
            )
            answers.container_user = wizard.ask(
                "Native host account",
                description="non-root host account exec/PTY/SFTP run as "
                "(container_user); the route user is never used for the "
                "endpoint dial",
                default=default_host_user,
                validator=_validate_container_user,
            )
        if answers.transport == "direct":
            # Only the accepted port default tracks the container sshd 2222.
            # An explicit 2222 is an operator-chosen host sshd port and stays.
            if direct_port_used_default and answers.direct_port == 2222:
                answers.direct_port = 22
        else:
            answers.native_tunnel_port = 22
        if not (
            answers.client_key
            or answers.client_public_key
            or answers.agent_path
        ):
            answers.client_key = str(
                Path.home() / ".ssh" / "computemcp_container"
            )

    # A bundle needs tunnel transport and a public identity (validated by the
    # loader); only offer it where it can actually work.  The shipped bundle is
    # the generic container provisioner, not Slurm-specific, so the provisioning
    # question is independent of the scheduler question below.
    if (
        answers.container_runtime
        and answers.transport == "tunnel"
        and (
            answers.client_key
            or answers.client_public_key
            or answers.agent_path not in (None, "", "none")
        )
    ):
        if wizard.confirm(
            "Should the gateway build and start this container?",
            default=True,
            description="the gateway deploys the generic provisioning bundle "
            "over the route connection and runs it on the login node",
        ):
            answers.bundle = True
            if not answers.container_storage_root:
                # A bundle needs a deploy directory; otherwise the loader rejects it.
                answers.bundle_deploy_dir = wizard.ask(
                    "Bundle deploy directory",
                    description="remote directory on storage shared by login and "
                    "compute nodes; $HOME or ~ is expanded on the target",
                    default="$HOME/computemcp/bundle",
                    validator=_validate_bundle_deploy_path,
                )
            raw_provision_env = wizard.ask(
                "Pre-provision shell lines (one line; separate multiple commands with commas)",
                description="All commands go in this one answer, separated by commas. "
                "Press Enter only after the full list; do not press Enter between "
                "commands. Example: 'source /etc/profile.d/modules.sh, module load "
                "apptainer' or 'source /etc/profile.d/lmod.sh, module load "
                "apptainer/1.5.0'. A single line with shell separators such as ';' is "
                "stored as one shell line and run by bash. Empty is a no-op.",
                default=None,
                required=False,
                validator=_validate_shell_lines_answer,
            )
            answers.bundle_provision_env = _parse_shell_lines_answer(
                raw_provision_env
            )
            wizard.say(
                "  stored "
                f"{len(answers.bundle_provision_env)} ordered pre-provision line(s)."
            )

    # -- Slurm allocation (only for a Slurm target) ------------------------
    # These keys describe the cluster scheduler and affect only the plan.  The
    # question is asked only when a bundle is configured (a scheduler matters
    # only there), and the section itself is gated on the explicit answer so a
    # plain Docker host gets no node/allocation/slurm block.
    if answers.bundle:
        answers.use_slurm = wizard.confirm(
            "Is this target behind a Slurm scheduler?",
            default=False,
            description="enables the node, allocation and sbatch/srun plan "
            "questions; a plain container host answers no",
        )
    if answers.use_slurm:
        answers.job_transport = wizard.ask(
            "Job transport",
            description="direct reuses the route connection with one forward "
            "per active job; mux uses one persistent helper channel and is "
            "required when the login node allows one channel per connection "
            "(e.g. Frontier)",
            default="direct",
            choices=JOB_TRANSPORTS,
        )
        wizard.section("Slurm allocation")
        if wizard.confirm(
            "Configure the Slurm node capacities and allocation policy?",
            default=True,
            description="node sizes, the default allocation mode and the "
            "sbatch partition; needed for --set overrides and dry-run previews",
        ):
            answers.node_cpus = wizard.ask_int(
                "CPUs per node",
                description="allocatable Slurm CPUs",
                default=None,
                minimum=1,
            )
            answers.node_gpus = wizard.ask_int(
                "GPUs per node",
                description="scheduler-visible GPU units; leave blank for a "
                "CPU-only target (unset)",
                default=None,
                minimum=1,
            )
            answers.node_memory = wizard.ask(
                "Memory per node",
                description="allocatable host memory with a unit, e.g. 378000M",
                default=None,
                required=False,
                validator=_validate_memory_quantity,
            ) or None
            answers.allocation_single = wizard.ask(
                "Single-node allocation mode",
                description="how one node is sized by default",
                default="gpu-proportional" if (answers.node_gpus or 0) else "cpu-proportional",
                choices=ALLOCATION_MODES,
            )
            answers.allocation_multi = wizard.ask(
                "Multi-node allocation mode",
                description="used when nodes > 1",
                default="exclusive",
                choices=MULTI_NODE_MODES,
            )
            answers.allocation_max_nodes = wizard.ask_int(
                "Maximum nodes",
                description="upper bound for --set nodes=",
                default=1,
                minimum=1,
            )
            answers.sbatch_partition = wizard.ask(
                "Slurm partition",
                description="partition name for sbatch",
                default=None,
                required=False,
                validator=lambda value: _validate_literal_name(value, "partition name"),
            ) or None
            answers.sbatch_time = wizard.ask(
                "Time limit",
                description="wall time for sbatch, e.g. 02:00:00",
                default="02:00:00",
                validator=_validate_duration,
            )
            answers.sbatch_account = wizard.ask(
                "Slurm account",
                description="scheduler account passed as sbatch -A/--account; "
                "leave empty to omit the option",
                default=None,
                required=False,
                validator=_validate_account,
            ) or None
            answers.srun_cpu_bind = wizard.ask(
                "srun cpu-bind",
                description="step CPU binding; 'none' keeps scheduler defaults",
                default="none",
            )
    if answers.use_slurm:
        wizard.section("Slurm queue (config v2)")
        if answers.node_cpus is None:
            answers.node_cpus = 24
        if not answers.node_memory:
            answers.node_memory = "64000M"
        if not answers.allocation_single:
            answers.allocation_single = (
                "gpu-proportional" if answers.node_gpus else "cpu-proportional"
            )
        if not answers.allocation_multi:
            answers.allocation_multi = "full"
        if answers.allocation_max_nodes is None:
            answers.allocation_max_nodes = 1
        queue_alias = wizard.ask(
            "Queue alias",
            description="logical queue name used in client access trees",
            validator=_validate_target_name,
        )
        partition = wizard.ask(
            "Queue partition",
            description="physical Slurm partition",
            default=answers.sbatch_partition or queue_alias,
            validator=lambda value: _validate_literal_name(value, "partition name"),
        )
        account = wizard.ask(
            "Queue account",
            description="Slurm account; leave blank to reuse the earlier sbatch "
            "account, or the site default account (use-site-account = true) "
            "when none was set",
            default=answers.sbatch_account or None,
            required=False,
            validator=lambda value: _validate_literal_name(value, "account name"),
        )
        qos = wizard.ask(
            "Queue QoS",
            description="Slurm QoS; leave blank to use the site default QoS "
            "(use-site-qos = true)",
            default=None,
            required=False,
            validator=lambda value: _validate_literal_name(value, "qos name"),
        )
        env_name = wizard.ask(
            "Environment name",
            description="queue-local environment name",
            default="development",
            validator=_validate_target_name,
        )
        image = wizard.ask(
            "Environment image",
            description="container image or reference for this environment",
            default=answers.container_image or "docker://ubuntu:24.04",
            validator=_validate_v2_image,
        )
        max_time = wizard.ask(
            "Maximum time",
            description="maximum walltime for this queue",
            default=answers.sbatch_time or "00:30:00",
            validator=_validate_duration,
        )
        default_time = wizard.ask(
            "Default time",
            description="default walltime for this queue",
            default="00:10:00",
            validator=_validate_duration_not_after(max_time),
        )

        def validate_pool(value: str) -> str | None:
            message = _validate_literal_name(value, "resource pool name")
            if message:
                return message
            if existing_resource_pools and value not in existing_resource_pools:
                return (
                    "choose an existing resource pool: "
                    + ", ".join(sorted(existing_resource_pools))
                )
            return None

        pool_default = (
            sorted(existing_resource_pools)[0] if existing_resource_pools else None
        )
        resource_pool = wizard.ask(
            "Resource pool",
            description="existing [resource_pools.<name>] table for this target "
            "(new names get a default pool from --bootstrap or add-target)",
            default=pool_default,
            validator=validate_pool,
        )
        answers.resource_pool = resource_pool
        answers.default_queue = queue_alias
        answers.queue_profiles = (
            QueueProfileAnswers(
                name=queue_alias,
                partition=partition,
                account=account or None,
                qos=qos or None,
                use_site_account=not account,
                use_site_qos=not qos,
                max_nodes=answers.allocation_max_nodes or 1,
                # Keep the numeric max_* fields aligned with the node for
                # commented discovery defaults; v2 rendering omits the actual
                # limits_gpus/cpus/mem pins so omitted costs still track the
                # resolved hardware node.
                max_gpus_per_node=answers.node_gpus,
                max_cpus_per_node=answers.node_cpus,
                max_mem_per_node=answers.node_memory or "64000M",
                max_time=max_time,
                default_time=default_time,
                limits_gpus_per_node=None,
                limits_cpus_per_node=None,
                limits_mem_per_node=None,
                default_environment=env_name,
                environments=(
                    QueueEnvironmentAnswers(
                        name=env_name,
                        image=image or None,
                        architecture="x86_64",
                        gpus_per_node=1 if answers.node_gpus else None,
                    ),
                ),
            ),
        )
        # Safe active inspection defaults matching the shipped capability
        # surface; client grants still decide which principal may inspect.
        answers.inspect_operations = DEFAULT_INSPECT_OPERATIONS
        answers.inspect_operations_commented = True
        answers.discovery_fields = (
            "partition-limits",
            "node-shapes",
            "gpu-types",
            "own-associations",
        )
        answers.inspect_timeout_seconds = 10
        answers.inspect_max_output_bytes = 262144
        answers.inspect_cache_seconds = 30
    return answers


def collect_minimal_target(
    wizard: Wizard,
    existing: set[str],
    *,
    config_version: int | None = CONFIG_VERSION_V2,
    existing_resource_pools: tuple[str, ...] = (),
) -> TargetAnswers:
    """Ask only the questions needed for an inspection-only target.

    The result opens a tunnel SSH route, deploys the fixed inspection helper
    bundle into an explicit deploy directory and enables active
    ``slurm.inspect`` for one or more discovery-only stub queues.  It never
    asks for or emits a container image, runnable queue, environment, node,
    allocation or stages.
    """
    if config_version is None:
        config_version = CONFIG_VERSION_V2
    if isinstance(config_version, bool) or config_version != CONFIG_VERSION_V2:
        raise WizardAbort(
            f"unsupported config version {config_version!r}; config v2 is required"
        )
    existing_lower = {name.lower() for name in existing}

    def unique_name(value: str) -> str | None:
        message = _validate_target_name(value)
        if message:
            return message
        if value.lower() in existing_lower:
            return f"target {value!r} already exists"
        return None

    wizard.section("Inspection-only target")
    wizard.say(
        "  This target opens the SSH route and deploys the fixed inspection"
    )
    wizard.say(
        "  helper bundle. It never builds or starts a container and never runs"
    )
    wizard.say(
        "  jobs. No image is requested; configure runtime, image and"
    )
    wizard.say(
        "  provision-env in the full target TOML before running jobs."
    )
    name = wizard.ask(
        "Target name",
        description="short label, e.g. hal or rosi",
        validator=unique_name,
    )
    alias = wizard.ask(
        "SSH alias",
        description="one or more ~/.ssh/config Host names for the tunnel "
        "route, tried in order; comma-separate for failover, e.g. ex_rosi",
        validator=_validate_aliases,
    )
    answers = TargetAnswers(
        name=name,
        transport="tunnel",
        job_transport="direct",
        ssh_targets=_split_list(alias),
        minimal=True,
        use_slurm=True,
        host_key_check="on",
    )
    session_user = os.environ.get("USER") or ""
    probed = probe_ssh_alias(answers.ssh_targets[0])
    default_user = (probed or {}).get("user") or session_user
    remote_user = wizard.ask(
        "Remote user",
        description="login user for the SSH route; press Enter for the current "
        "user, or type - to leave it unset and let the SSH config decide",
        default=default_user,
        required=False,
    )
    answers.user = _normalize_user(remote_user)
    default_key = str(Path.home() / ".ssh" / "computemcp_container")
    answers.client_key = wizard.ask(
        "Endpoint/bundle key path",
        description="key path for the future container/bundle slot; the SSH "
        "route itself uses your SSH config/agent identities",
        default=default_key,
        validator=_validate_endpoint_key_path,
    )
    route_pin = wizard.ask(
        "Route host-key fingerprint",
        description="optional SHA256:... pin for the login/route host; leave "
        "blank to use local ~/.ssh/known_hosts; verification is never disabled",
        required=False,
        validator=_validate_route_host_key,
    )
    answers.route_host_key_sha256 = route_pin or None
    answers.interactive_auth = wizard.confirm(
        "Does the login node require a second factor (password/OTP)?",
        default=False,
        description="2FA targets connect only on an explicit target-connect --2fa",
    )
    answers.auto_connect = not answers.interactive_auth
    if answers.interactive_auth:
        wizard.say(
            "  Auto-connect is unavailable for 2FA targets; the gateway "
            "connects only on an explicit connect with --2fa."
        )
    answers.route_control = wizard.ask(
        "Route control",
        description="who may start/reopen/refresh/stop the route: 'client' "
        "allows any client with target access; 'operator' limits route control "
        "to an administrator or the gateway operator (clients keep access to "
        "an already-live route for exec, files, PTY sessions and jobs)",
        default="client",
        choices=ROUTE_CONTROLS,
    )
    answers.bundle_deploy_dir = wizard.ask(
        "Bundle deploy directory",
        description="remote directory on storage shared by login and compute "
        "nodes for the inspection helper; $HOME or ~ is expanded on the target",
        default="$HOME/computemcp/bundle",
        validator=_validate_bundle_deploy_path,
    )
    answers.bundle = True
    stubs_answer = wizard.ask(
        "Discovery queue stub(s)",
        description="one or more comma-separated ALIAS=PARTITION tokens, or "
        "PARTITION when alias and partition match; only configured, visible "
        "stub partitions can be inspected, e.g. gpu-v100-int or "
        "gpu-v100=gpu-v100-int,gpu-h100=gpu-h100",
        validator=_validate_discovery_stubs,
    )
    answers.queue_profiles = _parse_discovery_stubs(stubs_answer)
    pools = tuple(sorted(existing_resource_pools))

    def validate_pool(value: str) -> str | None:
        message = _validate_literal_name(value, "resource pool name")
        if message:
            return message
        if pools and value not in pools:
            return "choose an existing resource pool: " + ", ".join(pools)
        return None

    if not pools:
        pool = f"{name}-pool"
        pool_message = validate_pool(pool)
        if pool_message:
            raise WizardAbort(f"could not derive resource pool: {pool_message}")
        answers.resource_pool = pool
    elif len(pools) == 1:
        answers.resource_pool = pools[0]
    else:
        answers.resource_pool = wizard.ask(
            "Resource pool",
            description="existing [resource_pools.<name>] table for this target",
            default=pools[0],
            validator=validate_pool,
        )
    answers.inspect_operations = DEFAULT_INSPECT_OPERATIONS
    answers.inspect_operations_commented = True
    answers.discovery_fields = (
        "partition-limits",
        "node-shapes",
        "gpu-types",
        "own-associations",
    )
    answers.inspect_timeout_seconds = 10
    answers.inspect_max_output_bytes = 262144
    answers.inspect_cache_seconds = 30
    return answers


# ---------------------------------------------------------------------------
# Flows
# ---------------------------------------------------------------------------
def _first_target_preset_example(
    targets: Sequence[TargetAnswers],
) -> tuple[str | None, str | None, str | None]:
    """Return the first runnable target/queue/environment for commented examples."""
    for target in targets:
        for profile in target.queue_profiles:
            if profile.stub:
                continue
            environment_name = profile.default_environment
            if environment_name is None and profile.environments:
                environment_name = profile.environments[0].name
            if environment_name is not None:
                return target.name, profile.name, environment_name
    for target in targets:
        if target.queue_profiles:
            return target.name, target.queue_profiles[0].name, None
    if targets:
        return targets[0].name, None, None
    return None, None, None


def _run_targets(
    wizard: Wizard,
    *,
    config_version: int | None = CONFIG_VERSION_V2,
    existing_resource_pools: tuple[str, ...] = (),
) -> list[TargetAnswers]:
    if config_version is None:
        config_version = CONFIG_VERSION_V2
    if isinstance(config_version, bool) or config_version != CONFIG_VERSION_V2:
        raise WizardAbort(
            f"unsupported config version {config_version!r}; config v2 is required"
        )
    targets: list[TargetAnswers] = []
    wanted = wizard.confirm(
        "Set up a target now?",
        default=True,
        description="you can add more later with "
        "'computeMCP-gatewayctl --add-target'",
    )
    while wanted:
        targets.append(
            collect_target(
                wizard,
                {t.name for t in targets},
                config_version=config_version,
                existing_resource_pools=existing_resource_pools,
            )
        )
        wanted = wizard.confirm(
            "Add another target?", default=False, description="repeat the target questions"
        )
    return targets


def _append_include_locked(config_path: Path, include_entry: str) -> None:
    """Add one top-level include entry; caller holds the config file lock.

    This mirrors ``config.append_include`` without taking the lock again so a
    setup transaction can keep its entry-config lock held across the whole
    read-modify-validate-rollback sequence.
    """
    original = config_path.read_text()
    try:
        with config_path.open("rb") as handle:
            raw = tomllib.load(handle)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"{config_path}: malformed TOML: {exc}") from exc
    current = raw.get("include", [])
    if not isinstance(current, list) or not all(isinstance(e, str) for e in current):
        raise ConfigError(
            f"{config_path}: 'include' must be a list of file path strings"
        )
    if include_entry in current:
        return

    prepared = original
    if current:
        prepared = _ensure_include_trailing_comma(original, config_path)
    try:
        document = tomlkit.parse(prepared)
    except Exception as exc:
        raise ConfigError(f"{config_path}: malformed TOML: {exc}") from exc
    try:
        if "include" in raw:
            document["include"].append(include_entry)
        else:
            document["include"] = [include_entry]
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise ConfigError(
            f"{config_path}: could not update root include array"
        ) from exc
    updated = document.as_string()

    expected = dict(raw)
    expected["include"] = [*current, include_entry]
    try:
        reparsed = tomllib.loads(updated)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(
            f"{config_path}: cannot safely append include: {exc}"
        ) from exc
    if reparsed != expected:
        raise ConfigError(f"{config_path}: cannot safely append include")
    if config_path.read_text() != original:
        raise ConfigError(
            f"{config_path}: configuration changed while appending include"
        )
    _atomic_write(config_path, updated, mode=_existing_mode(config_path))


def _append_token_hash_locked(
    token_path: Path, client_id: str, token: str
) -> None:
    """Update one token hash; caller holds the token file lock.

    Mirrors ``config.append_token_hash`` without re-acquiring its lock and
    preserves an existing token file's permission bits.
    """
    validate_target_name(client_id)
    digest = hash_token(token)
    entry = f"{_toml_quote(client_id)} = {_toml_quote(digest)}"

    if not token_path.exists():
        token_path.parent.mkdir(parents=True, exist_ok=True)
        text = f"[tokens]\n{entry}\n"
        try:
            parsed_new = tomllib.loads(text)
        except tomllib.TOMLDecodeError as exc:
            raise ConfigError(
                f"{token_path}: cannot render token file: {exc}"
            ) from exc
        if parsed_new != {"tokens": {client_id: digest}}:
            raise ConfigError(f"{token_path}: cannot safely render token file")
        _atomic_write(token_path, text, mode=0o600)
        return

    original = token_path.read_text()
    try:
        raw = tomllib.loads(original)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"{token_path}: malformed token file: {exc}") from exc
    if "tokens" in raw:
        if not isinstance(raw["tokens"], dict):
            raise ConfigError(
                f"{token_path}: token file must contain a [tokens] table"
            )
        has_tokens_table = True
        target_raw = raw["tokens"]
    else:
        if not isinstance(raw, dict):
            raise ConfigError(
                f"{token_path}: token file must contain a [tokens] table"
            )
        has_tokens_table = False
        target_raw = raw

    try:
        document = tomlkit.parse(original)
    except Exception as exc:
        raise ConfigError(f"{token_path}: malformed token file: {exc}") from exc
    if has_tokens_table:
        table = document["tokens"]
    elif raw:
        table = document
    else:
        has_tokens_table = True
        table = tomlkit.table()
        document["tokens"] = table
    table[client_id] = digest
    updated = document.as_string()

    if has_tokens_table:
        expected = {**raw, "tokens": {**target_raw, client_id: digest}}
    else:
        expected = {**raw, client_id: digest}
    try:
        reparsed = tomllib.loads(updated)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(
            f"{token_path}: cannot safely update token file: {exc}"
        ) from exc
    if reparsed != expected:
        raise ConfigError(f"{token_path}: cannot safely update token file")
    if token_path.read_text() != original:
        raise ConfigError(f"{token_path}: token file changed during update")
    _atomic_write(token_path, updated, mode=_existing_mode(token_path))


def run_bootstrap(
    config_path: str | Path,
    *,
    force: bool = False,
    wizard: Wizard | None = None,
    config_version: int | None = None,
    client_access: Mapping[str, object] | None = None,
    answers: object | None = None,
    resource_pools: Sequence[ResourcePoolAnswers] | None = None,
) -> int:
    """Create a new config v2 gateway configuration interactively or from answers.

    Bootstrap always writes ``config-version = 2`` with the canonical
    queue-local environment schema and an operator-approved (or empty,
    grant-nothing) access tree.  ``config_version`` may be omitted or ``2``;
    config v1 is rejected.

    ``answers`` supplies an ordered answer sequence/file for deterministic
    non-interactive generation (the same validators and renderers run).  When a
    target names a resource pool not passed in ``resource_pools``, bootstrap
    renders a default pool table so the generated config loads immediately;
    existing configs still need the explicit pool limits.
    """
    version = CONFIG_VERSION_V2 if config_version is None else config_version
    if isinstance(version, bool) or version != CONFIG_VERSION_V2:
        raise WizardAbort(
            f"unsupported config version {version!r}; config v2 is required"
        )
    if wizard is not None and answers is not None:
        raise WizardAbort("pass either wizard or answers, not both")
    if wizard is None:
        wizard = Wizard(answers=answers) if answers is not None else Wizard()
    path = Path(config_path).expanduser().absolute()
    token_path = path.parent / Path(default_token_path()).name

    wizard.say("computeMCP gateway setup")
    wizard.say("  This writes a configuration and one hashed operator token for")
    wizard.say("  computeMCP-gatewayctl.  Every question has a default in")
    wizard.say("  brackets; press Enter to accept it.")
    if path.exists() and not force:
        raise WizardAbort(
            f"{path} already exists; pass --force to overwrite or use "
            "'computeMCP-gatewayctl --add-target' to add a target"
        )

    wizard.section("Server")
    listen = wizard.ask(
        "Listen address",
        description="host interface for the gateway HTTP API",
        default="127.0.0.1",
    )
    port = wizard.ask_int(
        "Port",
        description="gateway HTTP port",
        default=2222,
        minimum=1,
        maximum=65535,
    )
    allow_enrollment = wizard.confirm(
        "Allow interactive enrollment (handshake)?",
        default=True,
        description="enabled by default so computeMCP-handshake works. The "
        "unauthenticated /v1/enroll endpoint only queues bounded requests; "
        "approval stays manual. Disable it now or later via [server] "
        "allow_enrollment.",
    )

    # The operator client for computeMCP-gatewayctl.  A Terok task receives its
    # own token through the handshake, so bootstrap mints no project token.
    client_id = "admin"
    client_label = "operator"

    targets = _run_targets(wizard, config_version=CONFIG_VERSION_V2)

    token = new_token()
    include = [target_relative_path(t.name) for t in targets]
    rendered_pools: list[ResourcePoolAnswers] = []
    if resource_pools is not None:
        for pool in resource_pools:
            if not isinstance(pool, ResourcePoolAnswers):
                raise WizardAbort("resource_pools entries must be ResourcePoolAnswers")
            rendered_pools.append(pool)
    pool_names = {pool.name for pool in rendered_pools}
    for target in targets:
        if target.resource_pool and target.resource_pool not in pool_names:
            rendered_pools.append(
                ResourcePoolAnswers(name=target.resource_pool)
            )
            pool_names.add(target.resource_pool)
    example_target, example_queue, example_environment = (
        _first_target_preset_example(targets)
    )
    text = render_gateway_config(
        listen=listen,
        port=port,
        allow_enrollment=allow_enrollment,
        client_id=client_id,
        client_targets=(),
        client_label=client_label,
        token_file=str(token_path),
        include=include,
        config_version=CONFIG_VERSION_V2,
        client_access=client_access if client_access is not None else {},
        client_admin=True,
        resource_pools=rendered_pools or None,
        preset_example_target=example_target,
        preset_example_queue=example_queue,
        preset_example_environment=example_environment,
    )

    parent_existed = path.parent.exists()
    path.parent.mkdir(parents=True, exist_ok=True)
    if not parent_existed:
        with contextlib.suppress(OSError):
            path.parent.chmod(0o700)
    operator_token_path = path.parent / OPERATOR_TOKEN_NAME
    systems_dir = path.parent / SYSTEMS_DIRNAME
    target_paths = [
        systems_dir / f"{target.name}.toml" for target in targets
    ]
    written_targets: list[Path] = []
    backups: dict[Path, tuple[str, int] | None] = {}
    try:
        # Hold the entry-config lock across the whole transaction and take the
        # token/operator locks before target locks, using the shared
        # `<file>.lock` protocol of config.py, the gateway and draft writers.
        with _path_locks([path]):
            if path.exists() and not force:
                raise WizardAbort(
                    f"{path} already exists; pass --force to overwrite or use "
                    "'computeMCP-gatewayctl --add-target' to add a target"
                )
            with _path_locks([token_path, operator_token_path]):
                if target_paths:
                    try:
                        systems_dir.mkdir(parents=True, exist_ok=True)
                        with contextlib.suppress(OSError):
                            systems_dir.chmod(0o700)
                    except OSError as exc:
                        raise WizardAbort(
                            f"could not write the configuration: {exc}"
                        ) from exc
                with _path_locks(target_paths):
                    try:
                        # Snapshot every file this run may overwrite before
                        # writing anything: a failed --force bootstrap must
                        # restore earlier operator state rather than deleting
                        # pre-existing config, token or target files.
                        for managed_path in (
                            path,
                            token_path,
                            operator_token_path,
                            *target_paths,
                        ):
                            if managed_path.exists():
                                backups[managed_path] = (
                                    managed_path.read_text(),
                                    managed_path.stat().st_mode & 0o777,
                                )
                            else:
                                backups[managed_path] = None
                        # Write the token hash first: the config names token_file
                        # explicitly, and an explicit token file must exist when
                        # the config is validated.
                        _append_token_hash_locked(token_path, client_id, token)
                        # A host-local plaintext operator token so
                        # computeMCP-gatewayctl can authenticate from the config
                        # alone, without an exported env token.
                        _atomic_write(
                            operator_token_path,
                            token + "\n",
                            mode=_existing_mode(operator_token_path, 0o600),
                        )
                        for target_path, target in zip(target_paths, targets):
                            _write_target_file_locked(
                                target_path,
                                target,
                                config_version=CONFIG_VERSION_V2,
                            )
                            written_targets.append(target_path)
                        _atomic_write(
                            path, text, mode=_existing_mode(path, 0o600)
                        )
                        load_config(path, token_file=None)
                    except (ConfigError, OSError, tomllib.TOMLDecodeError) as exc:
                        # Restore overwritten files and remove only files created
                        # by this run, so no partial state stays and earlier
                        # operator data survives.
                        for cleanup, snapshot in backups.items():
                            with contextlib.suppress(OSError):
                                cleanup_path = Path(cleanup)
                                if snapshot is None:
                                    cleanup_path.unlink(missing_ok=True)
                                else:
                                    content, saved_mode = snapshot
                                    _atomic_write(
                                        cleanup_path, content, mode=saved_mode
                                    )
                        reason = (
                            f"generated configuration did not validate: {exc}"
                            if isinstance(exc, (ConfigError, tomllib.TOMLDecodeError))
                            else f"could not write the configuration: {exc}"
                        )
                        raise WizardAbort(reason) from exc
    except WizardAbort:
        raise
    except _ConfigLockError as exc:
        raise WizardAbort(
            f"could not acquire the configuration lock: {exc}"
        ) from exc

    wizard.section("Done")
    wizard.say(f"  config: {path}")
    wizard.say(f"  tokens: {token_path} (hashes only)")
    wizard.say(f"  operator token: {operator_token_path} (0600, for gatewayctl)")
    if written_targets:
        wizard.say("  target files:")
        for target_path in written_targets:
            wizard.say(f"    {target_path}")
    wizard.say("")
    wizard.say(f"  operator client {client_id!r} token (also stored on the host):")
    wizard.say(f"    {token}")
    wizard.say("")
    wizard.say("  Next steps:")
    wizard.say(f"    1. start the gateway:  computeMCP-gateway --config {path}")
    wizard.say("    2. operate it; the CLI reads the operator token from the config:")
    wizard.say(f"         computeMCP-gatewayctl --config {path} status")
    wizard.say("       (or export COMPUTEMCP_TOKEN=<token> to override)")
    approval_target = targets[0].name if targets else "<target>"
    wizard.say("    3. inside each Terok task run the handshake, then approve it:")
    wizard.say(f"         computeMCP-handshake <project-id> --port {port}")
    wizard.say(
        "         computeMCP-gatewayctl approve <request-id> "
        f"--access-target {approval_target}   # on the host"
    )
    wizard.say(
        "         computeMCP-gatewayctl approve <request-id> "
        f"--access-target {approval_target}=max-jobs=1"
    )
    wizard.say("  Additional queues/environments, clean-image recipes and explicit")
    wizard.say("  client queue grants are manual config edits after generation.")
    return 0


def run_add_target(
    config_path: str | Path,
    *,
    wizard: Wizard | None = None,
    answers: object | None = None,
    minimal: bool = False,
) -> int:
    """Add one target to an existing config v2 configuration as an include file.

    The entry file must declare ``config-version = 2``; config v1 is rejected.
    The new include fragment is rendered in config v2, existing clients and
    grants are never modified, and ``answers`` supplies an ordered answer
    sequence/file for deterministic non-interactive generation.  ``minimal``
    selects the inspection-only route/helper/stub collection and rendering.
    """
    if wizard is not None and answers is not None:
        raise WizardAbort("pass either wizard or answers, not both")
    if wizard is None:
        wizard = Wizard(answers=answers) if answers is not None else Wizard()
    path = Path(config_path).expanduser().absolute()
    if not path.exists():
        raise WizardAbort(
            f"{path} does not exist; run 'computeMCP-gateway --bootstrap' first"
        )
    try:
        raw_entry = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise WizardAbort(
            f"{path} is not a readable config-version = 2 configuration: {exc}"
        ) from exc
    if raw_entry.get("config-version") != CONFIG_VERSION_V2:
        raise WizardAbort(
            f"{path} is not a config-version = 2 configuration; "
            "config v2 is required"
        )
    try:
        config = load_config(path, token_file=None)
    except ConfigError as exc:
        raise WizardAbort(
            f"{path} is not a valid config-version = 2 configuration: {exc}"
        ) from exc
    if getattr(config, "config_version", None) != CONFIG_VERSION_V2:
        raise WizardAbort(
            f"{path} is not a config-version = 2 configuration; "
            "config v2 is required"
        )
    existing_pools = set(getattr(config, "resource_pools", {}))
    collector = collect_minimal_target if minimal else collect_target
    answers = collector(
        wizard,
        set(config.targets),
        config_version=CONFIG_VERSION_V2,
        existing_resource_pools=tuple(existing_pools),
    )
    relative = target_relative_path(answers.name)
    systems_dir = path.parent / SYSTEMS_DIRNAME
    target_path = systems_dir / f"{answers.name}.toml"
    new_pool: ResourcePoolAnswers | None = None
    try:
        with _path_locks([path]):
            # Prompts and the preview ran outside the lock, so re-read the
            # merged configuration under the lock before deciding what to add.
            try:
                merged, _, _ = _load_toml_files(path)
            except ConfigError as exc:
                raise WizardAbort(
                    f"{path} is not a valid config-version = 2 configuration: {exc}"
                ) from exc
            current_targets = merged.get("targets", {})
            if (
                isinstance(current_targets, Mapping)
                and answers.name in current_targets
            ):
                raise WizardAbort(
                    f"target {answers.name!r} already exists in {path}"
                )
            current_pools = merged.get("resource_pools", {})
            existing_now = (
                set(current_pools)
                if isinstance(current_pools, Mapping)
                else set()
            )
            if (
                answers.resource_pool
                and answers.resource_pool not in existing_now
            ):
                # A v2 config may have no pool yet; synthesize the same safe
                # default table bootstrap uses so the appended queue target
                # loads immediately.
                new_pool = ResourcePoolAnswers(name=answers.resource_pool)
            else:
                new_pool = None
            try:
                systems_dir.mkdir(parents=True, exist_ok=True)
                with contextlib.suppress(OSError):
                    systems_dir.chmod(0o700)
            except OSError as exc:
                raise WizardAbort(
                    f"could not prepare the target directory: {exc}"
                ) from exc
            with _path_locks([target_path]):
                before = path.read_text()
                before_mode = path.stat().st_mode & 0o777
                target_snapshot: tuple[str, int] | None = None
                if target_path.exists():
                    target_snapshot = (
                        target_path.read_text(),
                        target_path.stat().st_mode & 0o777,
                    )
                try:
                    _write_target_file_locked(
                        target_path, answers, config_version=CONFIG_VERSION_V2
                    )
                    if new_pool is not None:
                        _append_resource_pool_block_locked(path, new_pool)
                    _append_include_locked(path, relative)
                    load_config(path, token_file=None)
                except (ConfigError, WizardAbort, OSError) as exc:
                    # Leave the main config as it was and restore or remove the
                    # target include file, preserving earlier operator data.
                    _atomic_write(path, before, mode=before_mode)
                    with contextlib.suppress(OSError):
                        if target_snapshot is None:
                            target_path.unlink(missing_ok=True)
                        else:
                            content, saved_mode = target_snapshot
                            _atomic_write(
                                target_path, content, mode=saved_mode
                            )
                    if isinstance(exc, WizardAbort):
                        raise
                    raise WizardAbort(
                        f"adding the target did not validate: {exc}"
                    ) from exc
    except WizardAbort:
        raise
    except _ConfigLockError as exc:
        raise WizardAbort(
            f"could not acquire the configuration lock: {exc}"
        ) from exc

    wizard.section("Done")
    if answers.minimal:
        wizard.say(f"  wrote inspection-only target {answers.name!r} to {target_path}")
    else:
        wizard.say(f"  wrote target {answers.name!r} to {target_path}")
    if new_pool is not None:
        wizard.say(
            f"  wrote default resource pool {new_pool.name!r} to {path}"
        )
    wizard.say(f"  included it from {path}")
    if answers.minimal:
        target_key = _toml_key_path((answers.name,))
        wizard.say("  Minimal mode wrote no client grants and no tokens.")
        wizard.say("  Add explicit access to the entry config; an empty queue entry")
        wizard.say("  grants filtered inspection inventory and offline drafts only:")
        wizard.say(f"    [clients.<client>.access.{target_key}]")
        wizard.say("    max-jobs = 0")
        for profile in answers.queue_profiles:
            queue_key = _toml_key_path((profile.name,))
            wizard.say(
                f"    [clients.<client>.access.{target_key}.queues.{queue_key}]"
            )
        wizard.say("    # add associations = true per queue for own_associations")
        wizard.say("  allowed without an image/container: route open, helper deployment,")
        wizard.say(
            "  slurm.inspect partitions/jobs/accounting/diagnose/nodes "
            "(operations line commented to use the opt-out default), discovery and"
        )
        wizard.say("  offline target-draft. No jobs, exec, PTY, SFTP or host shell.")
        wizard.say("  Next:")
        wizard.say("    1. reload a running gateway: computeMCP-gatewayctl reload")
        wizard.say(
            "    2. open the route without a job: "
            f"computeMCP-gatewayctl target-open {answers.name}"
        )
        wizard.say(
            "    3. inspect: computeMCP_slurm(target=..., operation="
            "\"partitions\"|\"discover_partitions\"|\"own_associations\""
            "|\"nodes\") (nodes requires an explicit queue alias)"
        )
        wizard.say(
            "    4. generate a full reviewed TOML with target-draft / "
            "computeMCP_target_draft"
        )
        wizard.say("       and supply [container] runtime/storage-root, image or clean")
        wizard.say("       recipe, node/allocation/stages and queue environment pins.")
    else:
        wizard.say("  grant client queue access before use; additional queues, clean-image")
        wizard.say("  recipes and existing-client grants remain manual config edits")
        wizard.say("  reload a running gateway:  computeMCP-gatewayctl reload")
    return 0
