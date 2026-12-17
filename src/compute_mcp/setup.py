# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Interactive setup wizard for the computeMCP gateway.

``computeMCP-gateway --bootstrap`` creates the initial configuration (server,
auth, one client, and optionally one or more targets) and writes a hashed client
token. ``computeMCP-gatewayctl --add-target`` appends a target to an existing
configuration.

The wizard is deliberately dependency-free: it writes the same TOML the loader
validates, re-reads and validates it before declaring success, and rolls back an
append that would not load.  Every question prints a short description, and
fixed-answer questions list their options.  Prompt I/O is injectable so tests can
drive the flow without a terminal.
"""

from __future__ import annotations

import contextlib
import os
import re
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from .auth import hash_token, new_token
from .config import (
    ALLOCATION_MODES,
    DISCOVERY_FIELDS,
    INSPECT_OPERATIONS,
    MULTI_NODE_MODES,
    OPERATOR_TOKEN_NAME,
    ConfigError,
    _atomic_write,
    _normalize_append_slurm_grants,
    _validate_positive_int,
    ALL_VISIBLE_DISCOVERY,
    append_include,
    append_token_hash,
    default_token_path,
    load_config,
    parse_duration_minutes_exact,
    parse_memory_mib_exact,
    validate_literal_name,
    validate_target_name,
)

GPU_VENDORS = ("nvidia", "amd", "intel")
CONTAINER_RUNTIMES = ("apptainer", "docker")
TRANSPORTS = ("tunnel", "direct")
JOB_TRANSPORTS = ("direct", "mux")
# OpenSSH Host aliases are arbitrary tokens; reject whitespace and glob/negation
# metacharacters that `ssh -G` would interpret specially.
_SSH_ALIAS_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


class WizardAbort(SystemExit):
    """Raised when the operator interrupts the wizard."""


@dataclass
class QueueProfileAnswers:
    """Operator-approved values for one ``[targets.X.slurm.queues.<alias>]``."""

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


@dataclass
class TestPolicyAnswers:
    """Operator-approved values for one ``[targets.X.slurm.tests.<partition>]``."""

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
    """Operator-approved values for one ``[resource_pools.<name>]`` table."""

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
    user: str = ""
    client_key: str = ""
    client_public_key: str = ""
    agent_path: str | None = None
    host_key_sha256: str | None = None
    host_key_check: str = "on"
    host_key_algorithms: tuple[str, ...] = ()
    known_hosts: str | None = None
    proxy_jump: str | None = None
    interactive_auth: bool = False
    auto_connect: bool = True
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
    # Whether the target sits behind a Slurm scheduler.  Independent of the
    # bundle: a plain Docker host uses the same generic provisioner without a
    # node/allocation/slurm block.
    use_slurm: bool = False
    node_cpus: int | None = None
    node_gpus: int | None = None
    node_memory: str | None = None
    allocation_single: str | None = None
    allocation_multi: str | None = None
    allocation_max_nodes: int | None = None
    sbatch_partition: str | None = None
    sbatch_time: str | None = None
    sbatch_account: str | None = None
    srun_cpu_bind: str | None = None
    # Optional managed Slurm policy.  These are never populated by the
    # interactive prompts without an operator decision; leaving them unset
    # renders comments-only schema defaults that preserve legacy behavior.
    cluster_id: str | None = None
    resource_pool: str | None = None
    default_queue: str | None = None
    shared_queue: str | None = None
    shared_create: bool = False
    queue_profiles: tuple[QueueProfileAnswers, ...] = ()
    inspect_operations: tuple[str, ...] = ()
    inspect_timeout_seconds: int | None = None
    inspect_max_output_bytes: int | None = None
    inspect_cache_seconds: int | None = None
    discovery_partitions: tuple[str, ...] = ()
    discovery_fields: tuple[str, ...] = ()
    test_policies: tuple[TestPolicyAnswers, ...] = ()
    extra: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Prompt layer
# ---------------------------------------------------------------------------
class Wizard:
    """Prompt helper with injectable I/O and per-question descriptions."""

    def __init__(self, *, input_fn=input, print_fn=print, terminal: bool | None = None):
        self._input = input_fn
        self._print = print_fn
        self.terminal = sys.stdin.isatty() if terminal is None else terminal

    def _require_terminal(self) -> None:
        if not self.terminal:
            raise WizardAbort(
                "the setup wizard needs an interactive terminal; run it without "
                "--non-interactive, or edit the configuration by hand"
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
        while True:
            try:
                raw = self._input(f"{question}{suffix}: ").strip()
            except EOFError as exc:
                raise WizardAbort("input closed; aborting setup") from exc
            except KeyboardInterrupt as exc:
                raise WizardAbort("setup aborted") from exc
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
            if choices and value not in choices:
                self._print(f"  choose one of: {', '.join(choices)}")
                continue
            if validator is not None:
                message = validator(value)
                if message:
                    self._print(f"  {message}")
                    continue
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
    ) -> int | None:
        def check(value: str) -> str | None:
            try:
                number = int(value)
            except ValueError:
                return "enter a whole number"
            if number < minimum:
                return f"must be >= {minimum}"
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
    if not value.startswith("/"):
        return "enter an absolute path"
    return None


def _validate_remote_path(value: str) -> str | None:
    """Accept an absolute path or a leading ``$HOME``/``~`` reference.

    The scripts expand these in the remote shell, so the operator does not have
    to know the remote home directory.
    """
    if value.startswith("/") or value.startswith("$HOME") or value.startswith("~"):
        return None
    return "enter an absolute path or a $HOME/... reference"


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
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _toml_array(values: tuple[str, ...]) -> str:
    return "[" + ", ".join(_toml_str(v) for v in values) + "]"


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
    raise TypeError(f"cannot render {value!r} as TOML")


def _commented_defaults(
    entries: list[tuple[str, object]], *, skip: tuple[str, ...] = ()
) -> list[str]:
    """Render unset options as ``# key = default`` discovery lines.

    ``entries`` pairs a TOML key (spelled exactly as the loader reads it) with
    its loader default; ``skip`` names keys already emitted uncommented in the
    same table, so a key is never present both ways.
    """
    skipped = set(skip)
    return [
        f"# {key} = {_toml_value(value)}"
        for key, value in entries
        if key not in skipped
    ]


# ---------------------------------------------------------------------------
# Managed Slurm policy snippets (documented new schema names)
# ---------------------------------------------------------------------------
_CLIENT_GRANT_KEYS = (
    "allowed_queues",
    "queue_limits",
    "slurm_discovery",
    "slurm_tests",
    "shared_create",
    "resource_limits",
)

_POOL_PARTITION_KEYS = (
    "max-active-jobs",
    "max-total-nodes",
    "max-total-gpus",
    "max-total-cpus",
    "max-total-memory",
)


def _render_pairs(pairs: Sequence[object]) -> str:
    rendered = []
    for pair in pairs:
        if not isinstance(pair, (tuple, list)) or len(pair) != 2:
            raise ConfigError("test policy pairs must be (account, qos) pairs")
        account, qos = pair
        rendered.append(
            f"{{ account = {_toml_str(_literal(account, 'account name'))}, "
            f"qos = {_toml_str(_literal(qos, 'qos name'))} }}"
        )
    return "[" + ", ".join(rendered) + "]"


def _literal(value: object, what: str) -> str:
    if not isinstance(value, str):
        raise ConfigError(f"{what} must be a string")
    return validate_literal_name(value, what=what)


def _string_list(
    values: object, where: str, *, allow_all_visible: bool = False
) -> list[str]:
    if not isinstance(values, (list, tuple)):
        raise ConfigError(f"{where} must be an array of strings")
    if not values:
        raise ConfigError(f"{where} must not be empty")
    items = list(values)
    if all(isinstance(item, str) for item in items) and ALL_VISIBLE_DISCOVERY in items:
        if not allow_all_visible:
            raise ConfigError(
                f"{where}: {ALL_VISIBLE_DISCOVERY!r} is not allowed here"
            )
        if len(items) != 1:
            raise ConfigError(
                f"{where}: {ALL_VISIBLE_DISCOVERY!r} must be the sole list element"
            )
        return items
    return [_literal(item, f"{where} entry") for item in items]


def render_queue_profile_block(
    target_name: str, profile: QueueProfileAnswers
) -> str:
    """Render one operator-approved queue profile (documented schema names)."""
    target = validate_target_name(target_name)
    alias = validate_target_name(profile.name)
    lines = [f"[targets.{target}.slurm.queues.{alias}]"]
    lines.append(f"partition = {_toml_str(_literal(profile.partition, 'partition name'))}")
    if profile.use_site_account and profile.account is not None:
        raise ConfigError(
            f"queue {alias!r} sets both account and use-site-account"
        )
    if profile.use_site_account:
        lines.append("use-site-account = true")
    elif profile.account is not None:
        lines.append(f"account = {_toml_str(_literal(profile.account, 'account name'))}")
    else:
        raise ConfigError(
            f"queue {alias!r} requires account or use-site-account = true"
        )
    if profile.use_site_qos and profile.qos is not None:
        raise ConfigError(f"queue {alias!r} sets both qos and use-site-qos")
    if profile.use_site_qos:
        lines.append("use-site-qos = true")
    elif profile.qos is not None:
        lines.append(f"qos = {_toml_str(_literal(profile.qos, 'qos name'))}")
    else:
        raise ConfigError(f"queue {alias!r} requires qos or use-site-qos = true")
    max_nodes = _validate_positive_int(
        profile.max_nodes, f"queue {alias!r} max-nodes"
    )
    max_gpus = _validate_positive_int(
        profile.max_gpus_per_node,
        f"queue {alias!r} max-gpus-per-node",
        allow_zero=True,
    )
    max_cpus = _validate_positive_int(
        profile.max_cpus_per_node, f"queue {alias!r} max-cpus-per-node"
    )
    parse_memory_mib_exact(
        profile.max_mem_per_node, where=f"queue {alias!r} max-mem-per-node"
    )
    max_time = parse_duration_minutes_exact(
        profile.max_time, where=f"queue {alias!r} max-time"
    )
    default_time = parse_duration_minutes_exact(
        profile.default_time, where=f"queue {alias!r} default-time"
    )
    if default_time > max_time:
        raise ConfigError(f"queue {alias!r} default-time must not exceed max-time")
    lines += [
        f"max-nodes = {max_nodes}",
        f"max-gpus-per-node = {max_gpus}",
        f"max-cpus-per-node = {max_cpus}",
        f"max-mem-per-node = {_toml_str(profile.max_mem_per_node)}",
        f"max-time = {_toml_str(profile.max_time)}",
        f"default-time = {_toml_str(profile.default_time)}",
    ]
    return "\n".join(lines) + "\n"


def render_inspect_block(
    target_name: str,
    operations: Sequence[str],
    *,
    timeout_seconds: int | None = None,
    max_output_bytes: int | None = None,
    cache_seconds: int | None = None,
) -> str:
    """Render an operator-approved ``[targets.X.slurm.inspect]`` table."""
    target = validate_target_name(target_name)
    ops = list(operations)
    if not ops or len(ops) != len(set(ops)):
        raise ConfigError("inspect operations must be a non-empty unique list")
    for op in ops:
        if not isinstance(op, str) or op not in INSPECT_OPERATIONS:
            raise ConfigError(f"unsupported inspect operation {op!r}")
    lines = [
        f"[targets.{target}.slurm.inspect]",
        f"operations = {_toml_array(tuple(ops))}",
    ]
    if timeout_seconds is not None:
        lines.append(
            f"timeout-seconds = {_validate_positive_int(timeout_seconds, 'inspect timeout-seconds')}"
        )
    if max_output_bytes is not None:
        lines.append(
            f"max-output-bytes = {_validate_positive_int(max_output_bytes, 'inspect max-output-bytes')}"
        )
    if cache_seconds is not None:
        lines.append(
            f"cache-seconds = {_validate_positive_int(cache_seconds, 'inspect cache-seconds', allow_zero=True)}"
        )
    return "\n".join(lines) + "\n"


def render_discovery_block(
    target_name: str,
    partitions: Sequence[str],
    fields: Sequence[str],
) -> str:
    """Render an operator-approved ``[targets.X.slurm.discovery]`` table."""
    target = validate_target_name(target_name)
    parts = _string_list(partitions, "discovery partitions", allow_all_visible=True)
    if len(parts) != len(set(parts)):
        raise ConfigError("discovery partitions contains duplicates")
    field_list = _string_list(fields, "discovery fields")
    if len(field_list) != len(set(field_list)):
        raise ConfigError("discovery fields contains duplicates")
    for field in field_list:
        if field not in DISCOVERY_FIELDS:
            raise ConfigError(f"unsupported discovery field {field!r}")
    lines = [
        f"[targets.{target}.slurm.discovery]",
        f"partitions = {_toml_array(tuple(parts))}",
        f"fields = {_toml_array(tuple(field_list))}",
    ]
    return "\n".join(lines) + "\n"


def render_tests_block(
    target_name: str, policy: TestPolicyAnswers
) -> str:
    """Render an operator-approved ``[targets.X.slurm.tests.<partition>]``."""
    target = validate_target_name(target_name)
    partition = _literal(policy.partition, "partition name")
    if policy.pairs and (policy.accounts or policy.qos):
        raise ConfigError(
            "test policy must use either pairs or accounts with qos, never both"
        )
    if policy.pairs:
        if len(policy.pairs) != len(set(policy.pairs)):
            raise ConfigError("test policy pairs contains duplicates")
        association_lines = [f"pairs = {_render_pairs(policy.pairs)}"]
    else:
        if not policy.accounts or not policy.qos:
            raise ConfigError(
                "test policy requires either pairs or both accounts and qos"
            )
        accounts = [
            _literal(item, "account name") for item in policy.accounts
        ]
        qos = [_literal(item, "qos name") for item in policy.qos]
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
    parse_memory_mib_exact(policy.max_mem_per_node, where="test max-mem-per-node")
    parse_duration_minutes_exact(policy.max_time, where="test max-time")
    attempts = _validate_positive_int(
        policy.max_attempts_per_draft, "test max-attempts-per-draft"
    )
    interval = _validate_positive_int(
        policy.min_interval_seconds,
        "test min-interval-seconds",
        allow_zero=True,
    )
    lines = [
        f"[targets.{target}.slurm.tests.{partition}]",
        *association_lines,
        f"max-nodes = {max_nodes}",
        f"max-gpus-per-node = {max_gpus}",
        f"max-cpus-per-node = {max_cpus}",
        f"max-mem-per-node = {_toml_str(policy.max_mem_per_node)}",
        f"max-time = {_toml_str(policy.max_time)}",
        f"max-attempts-per-draft = {attempts}",
        f"min-interval-seconds = {interval}",
    ]
    return "\n".join(lines) + "\n"


def render_resource_pool_block(pool: ResourcePoolAnswers) -> str:
    """Render one operator-approved ``[resource_pools.<name>]`` table."""
    name = _literal(pool.name, "resource pool name")
    parse_memory_mib_exact(pool.max_total_memory, where="pool max-total-memory")
    lines = [
        f"[resource_pools.{name}]",
        f"max-active-jobs = {_validate_positive_int(pool.max_active_jobs, 'pool max-active-jobs')}",
        f"max-total-nodes = {_validate_positive_int(pool.max_total_nodes, 'pool max-total-nodes')}",
        f"max-total-gpus = {_validate_positive_int(pool.max_total_gpus, 'pool max-total-gpus', allow_zero=True)}",
        f"max-total-cpus = {_validate_positive_int(pool.max_total_cpus, 'pool max-total-cpus')}",
        f"max-total-memory = {_toml_str(str(pool.max_total_memory))}",
        f"max-submissions-per-minute = {_validate_positive_int(pool.max_submissions_per_minute, 'pool max-submissions-per-minute')}",
        f"max-inspections-per-minute = {_validate_positive_int(pool.max_inspections_per_minute, 'pool max-inspections-per-minute')}",
        f"max-tests-per-minute = {_validate_positive_int(pool.max_tests_per_minute, 'pool max-tests-per-minute')}",
    ]
    for partition, limits in sorted(pool.partitions.items()):
        part = _literal(partition, "partition name")
        if not isinstance(limits, Mapping):
            raise ConfigError(
                f"resource pool {name!r} partition {part!r} limits must be a table"
            )
        lines.append("")
        lines.append(f"[resource_pools.{name}.partitions.{part}]")
        for key, raw_value in limits.items():
            if key not in _POOL_PARTITION_KEYS:
                raise ConfigError(f"unsupported resource pool partition key {key!r}")
            if key == "max-total-memory":
                parse_memory_mib_exact(
                    raw_value,
                    where=f"resource_pools.{name}.partitions.{part}.{key}",
                )
                lines.append(f"{key} = {_toml_str(str(raw_value))}")
            else:
                value = _validate_positive_int(
                    raw_value,
                    f"resource_pools.{name}.partitions.{part}.{key}",
                    allow_zero=True,
                )
                lines.append(f"{key} = {value}")
    return "\n".join(lines) + "\n"


def render_client_grant_lines(
    client_id: str,
    *,
    allowed_queues: object = None,
    queue_limits: object = None,
    slurm_discovery: object = None,
    slurm_tests: object = None,
    shared_create: object = None,
    resource_limits: object = None,
) -> list[str]:
    """Render operator-approved client grant fields using the loader's writer."""
    validate_target_name(client_id)
    return _normalize_append_slurm_grants(
        client_id,
        allowed_queues=allowed_queues,
        queue_limits=queue_limits,
        slurm_discovery=slurm_discovery,
        slurm_tests=slurm_tests,
        shared_create=shared_create,
        resource_limits=resource_limits,
    )


def render_client_grants_block(
    client_id: str,
    *,
    allowed_queues: object = None,
    queue_limits: object = None,
    slurm_discovery: object = None,
    slurm_tests: object = None,
    shared_create: object = None,
    resource_limits: object = None,
) -> str:
    """Render a standalone client block carrying only operator-approved grants."""
    lines = [f"[clients.{client_id}]"]
    lines.extend(
        render_client_grant_lines(
            client_id,
            allowed_queues=allowed_queues,
            queue_limits=queue_limits,
            slurm_discovery=slurm_discovery,
            slurm_tests=slurm_tests,
            shared_create=shared_create,
            resource_limits=resource_limits,
        )
    )
    return "\n".join(lines) + "\n"


def _commented_policy_snippet(target_name: str) -> list[str]:
    """Comments-only discovery defaults for the new Slurm schema.

    Every line is a comment, so a legacy config keeps its old behavior until an
    operator explicitly uncomments and edits the block.  No secret and no client
    grant is included; client grant defaults live in the main config and are
    always empty.
    """
    target = validate_target_name(target_name)
    return [
        f"# [targets.{target}.slurm]",
        '# cluster_id = "rosi-cluster"',
        '# resource-pool = "rosi-site"',
        '# default-queue = "short"',
        '# shared-queue = "short"',
        "# shared-create = false",
        f"# [targets.{target}.slurm.inspect]",
        '# operations = ["partitions", "jobs", "accounting", "diagnose"]',
        "# timeout-seconds = 10",
        "# max-output-bytes = 262144",
        "# cache-seconds = 30",
        f"# [targets.{target}.slurm.discovery]",
        '# partitions = ["gpu-debug", "gpu-long"]',
        '# fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]',
        f"# [targets.{target}.slurm.queues.short]",
        '# partition = "gpu-debug"',
        '# account = "proj"',
        '# qos = "debug"',
        "# max-nodes = 1",
        "# max-gpus-per-node = 1",
        "# max-cpus-per-node = 24",
        '# max-mem-per-node = "378000M"',
        '# max-time = "00:30:00"',
        '# default-time = "00:10:00"',
        f"# [targets.{target}.slurm.tests.gpu-debug]",
        '# pairs = [{ account = "proj", qos = "debug" }]',
        "# max-nodes = 1",
        "# max-gpus-per-node = 1",
        "# max-cpus-per-node = 24",
        '# max-mem-per-node = "378000M"',
        '# max-time = "00:30:00"',
        "# max-attempts-per-draft = 5",
        "# min-interval-seconds = 15",
    ]


_COMMENTED_POOL_SNIPPET = [
    "# Resource pool policy (comments only; required for named queues and tests).",
    "# [resource_pools.rosi-site]",
    "# max-active-jobs = 8",
    "# max-total-nodes = 8",
    "# max-total-gpus = 32",
    "# max-total-cpus = 768",
    '# max-total-memory = "2048000M"',
    "# max-submissions-per-minute = 10",
    "# max-inspections-per-minute = 30",
    "# max-tests-per-minute = 4",
    "#",
    "# [resource_pools.rosi-site.partitions.gpu]",
    "# max-active-jobs = 3",
    "# max-total-nodes = 4",
    "# max-total-gpus = 16",
]


def render_target_block(answers: TargetAnswers) -> str:
    """Render one target as a commented TOML block ending in a newline."""
    lines: list[str] = ["", f"[targets.{answers.name}]"]
    if answers.transport == "direct":
        lines.append('transport = "direct"')
        lines.append(f"remote_host = {_toml_str(answers.direct_host or '127.0.0.1')}")
        lines.append(f"remote_port = {answers.direct_port}")
    elif answers.ssh_targets:
        lines.append(f"ssh_targets = {_toml_array(answers.ssh_targets)}")
    if answers.user:
        lines.append(f"user = {_toml_str(answers.user)}")
    if answers.client_key:
        lines.append(f"client_key = {_toml_str(answers.client_key)}")
    if answers.client_public_key:
        lines.append(f"client_public_key = {_toml_str(answers.client_public_key)}")
    if answers.agent_path:
        lines.append(f"agent_path = {_toml_str(answers.agent_path)}")
    if answers.host_key_sha256:
        lines.append(f"host_key_sha256 = {_toml_str(answers.host_key_sha256)}")
    if answers.host_key_check != "on":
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
    # did not ask about (or that stays at its default).  ``proxy_jump`` is only
    # meaningful for tunnel transport; deriving it from an empty user for a
    # tunnel would yield "" which the loader rejects, so it is guarded.  Every
    # commented value keeps one invariant: uncommenting any single line must
    # still load.  Values the loader rejects when empty (container user,
    # fingerprints, non-empty strings) therefore show the fully resolved
    # default rather than "".
    root_active = {
        key
        for key, present in (
            ("user", bool(answers.user)),
            ("client_key", bool(answers.client_key)),
            ("client_public_key", bool(answers.client_public_key)),
            ("agent_path", bool(answers.agent_path)),
            ("host_key_sha256", bool(answers.host_key_sha256)),
            ("host_key_check", answers.host_key_check != "on"),
            ("host_key_algorithms", bool(answers.host_key_algorithms)),
            ("known_hosts", bool(answers.known_hosts)),
            ("proxy_jump", bool(answers.proxy_jump)),
            ("interactive_auth", answers.interactive_auth),
            ("job_transport", answers.job_transport != "direct"),
            ("auto_connect", answers.auto_connect),
            ("root_mode", answers.root_mode != "fakeroot"),
            ("home_base", bool(answers.home_base)),
            ("clean_home", bool(answers.clean_home)),
        )
        if present
    }
    # container_user = "ubuntu" mirrors the dial-time resolution
    # (TargetConfig.container_user unset -> "ubuntu").
    root_entries: list[tuple[str, object]] = [
        ("container_user", "ubuntu"),
        ("root_mode", "fakeroot"),
        ("home_base", "$HOME/computemcp/home"),
        ("clean_home", "benchmarks/run-42"),
    ]
    if answers.transport == "tunnel":
        root_entries += [
            ("transport", "tunnel"),
            ("remote_host", "127.0.0.1"),
            ("remote_port", 2222),
        ]
    if not answers.user:
        root_entries.append(("user", ""))
    if not answers.client_key:
        root_entries.append(("client_key", "~/.ssh/computemcp_container"))
    if not answers.client_public_key:
        root_entries.append(("client_public_key", "~/.ssh/computemcp_container.pub"))
    if not answers.agent_path:
        root_entries.append(("agent_path", "SSH_AUTH_SOCK"))
    if not answers.host_key_sha256:
        root_entries.append(
            ("host_key_sha256", "SHA256:REPLACE_WITH_CONTAINER_HOST_KEY_FINGERPRINT")
        )
    if not answers.known_hosts:
        root_entries.append(("known_hosts", ""))
    # A format-complete placeholder that passes the loader's route host-key
    # check, so uncommenting the line itself keeps the config loadable; the
    # operator swaps in a real fingerprint the same way as for the
    # fingerprint question.
    root_entries.append(("route_host_key_sha256", "SHA256:REPLACE_WITH_FINGERPRINT"))
    if answers.host_key_check == "on":
        root_entries.append(("host_key_check", "on"))
    root_entries.append(("host_key_algorithms", ["ssh-ed25519"]))
    if answers.transport == "tunnel":
        root_entries.append(("proxy_jump", ""))
    root_entries += [
        ("interactive_auth", False),
        ("connect_mode", "shared"),
        ("job_transport", "direct"),
        ("sharing", "unknown"),
        ("node_info", []),
        ("agent", []),
        ("provision_command", []),
        ("provision_timeout", 900.0),
        ("close_command", []),
        ("close_command_timeout", 120.0),
        ("connect_command", []),
        ("connect_command_timeout", 120.0),
        ("connect_command_mode", "on_failure"),
    ]
    if not answers.auto_connect:
        root_entries.append(("auto_connect", False))
    root_entries += [
        ("connect_backoff_initial", 1.0),
        ("connect_backoff_max", 60.0),
    ]
    lines += _commented_defaults(root_entries, skip=tuple(root_active))
    if answers.bundle:
        lines.append("")
        lines.append(f"[targets.{answers.name}.bundle]")
        lines.append('source = "computemcp-container"')
        if answers.bundle_deploy_dir:
            lines.append(f"deploy-dir = {_toml_str(answers.bundle_deploy_dir)}")
        if answers.bundle_provision_env:
            lines.append(
                f"provision-env = {_toml_array(answers.bundle_provision_env)}"
            )
        bundle_entries: list[tuple[str, object]] = [
            ("auto-deploy", True),
            ("provision-env", []),
        ]
        if not answers.bundle_deploy_dir:
            bundle_entries.insert(0, ("deploy-dir", "$HOME/computemcp/bundle"))
        bundle_active = {
            key
            for key, present in (
                ("deploy-dir", bool(answers.bundle_deploy_dir)),
                ("provision-env", bool(answers.bundle_provision_env)),
            )
            if present
        }
        lines += _commented_defaults(bundle_entries, skip=tuple(bundle_active))
    if answers.container_runtime:
        lines.append("")
        lines.append(f"[targets.{answers.name}.container]")
        lines.append(f"runtime = {_toml_str(answers.container_runtime)}")
        if answers.container_storage_root:
            lines.append(f"storage-root = {_toml_str(answers.container_storage_root)}")
        if answers.container_image:
            lines.append(f"image = {_toml_str(answers.container_image)}")
        if answers.container_gpus:
            lines.append(f"gpus = {_toml_array(answers.container_gpus)}")
        if answers.container_host_home:
            lines.append(f"host-home = {_toml_str(answers.container_host_home)}")
        container_entries: list[tuple[str, object]] = []
        if not answers.container_storage_root:
            # The loader rejects an empty storage root, so the commented
            # discovery default is the wizard's own default rather than "".
            container_entries.append(("storage-root", "$HOME/computemcp"))
        if not answers.container_image:
            # A real reference that loads when uncommented: Apptainer needs
            # the docker:// transport, Docker runs the plain tag.
            container_entries.append(
                (
                    "image",
                    "docker://ubuntu:24.04"
                    if answers.container_runtime == "apptainer"
                    else "ubuntu:24.04",
                )
            )
        if not answers.container_gpus:
            container_entries.append(("gpus", []))
        if not answers.container_host_home:
            container_entries.append(
                ("host-home", f"$HOME/computemcp/{answers.name}/home")
            )
        container_entries.append(("sandbox", False))
        container_entries.append(("build-location", "login"))
        if answers.container_runtime == "docker":
            container_entries.append(("cpus", 1))
            container_entries.append(("memory", "20G"))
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
        lines += _commented_defaults(container_entries, skip=tuple(container_active))
    policy_active = bool(
        answers.cluster_id
        or answers.resource_pool
        or answers.default_queue
        or answers.shared_queue
        or answers.shared_create
        or answers.queue_profiles
        or answers.inspect_operations
        or answers.discovery_partitions
        or answers.test_policies
    )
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
    if slurm_configured:
        lines.append("")
        lines.append(f"[targets.{answers.name}.node]")
        node_active = set()
        if answers.node_cpus is not None:
            lines.append(f"cpus = {answers.node_cpus}")
            node_active.add("cpus")
        if answers.node_gpus is not None:
            lines.append(f"gpus = {answers.node_gpus}")
            node_active.add("gpus")
        if answers.node_memory:
            lines.append(f"memory = {_toml_str(answers.node_memory)}")
            node_active.add("memory")
        lines += _commented_defaults(
            [("cpus", 24), ("gpus", 4), ("memory", "378000M")],
            skip=tuple(node_active),
        )

        lines.append("")
        lines.append(f"[targets.{answers.name}.allocation]")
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
            [
                ("default-gpus", 1),
                ("default-cpus", 4),
                ("single-node", "gpu-proportional"),
                ("multi-node", "full"),
                ("max-nodes", 4),
            ],
            skip=tuple(allocation_active),
        )

        if (
            answers.resource_pool
            or answers.default_queue
            or answers.shared_queue
            or answers.shared_create
        ):
            lines.append("")
            lines.append(f"[targets.{answers.name}.slurm]")
            if answers.resource_pool:
                lines.append(
                    f"resource-pool = {_toml_str(_literal(answers.resource_pool, 'resource pool name'))}"
                )
            if answers.default_queue:
                lines.append(
                    f"default-queue = {_toml_str(validate_target_name(answers.default_queue))}"
                )
            if answers.shared_queue:
                lines.append(
                    f"shared-queue = {_toml_str(validate_target_name(answers.shared_queue))}"
                )
            if answers.shared_create:
                lines.append("shared-create = true")

        lines.append("")
        lines.append(f"[targets.{answers.name}.slurm.sbatch]")
        sbatch_active = set()
        if answers.sbatch_partition:
            lines.append(f"partition = {_toml_str(answers.sbatch_partition)}")
            sbatch_active.add("partition")
        if answers.sbatch_time:
            lines.append(f"time = {_toml_str(answers.sbatch_time)}")
            sbatch_active.add("time")
        if answers.sbatch_account:
            lines.append(f"account = {_toml_str(answers.sbatch_account)}")
            sbatch_active.add("account")
        lines.append("ntasks-per-node = 1")
        lines += _commented_defaults(
            [
                ("partition", "REPLACE_WITH_PARTITION_NAME"),
                ("time", "02:00:00"),
                ("account", ""),
            ],
            skip=tuple(sbatch_active),
        )
        # Calculated-value mapping defaults.  An enabled mapping overrides only
        # the fields it names; these entries describe the implicit sbatch
        # defaults the gateway emits when a mapping field is omitted.
        lines.append(f"# [targets.{answers.name}.slurm.sbatch-map]")
        lines.append('# gpus-per-node = "gres"')
        lines.append('# nodes = "nodes"')
        lines.append('# cpus-per-node = "cpus-per-task"')
        lines.append('# memory-per-node = "mem"')
        lines.append('# exclusive = "exclusive"')

        lines.append("")
        lines.append(f"[targets.{answers.name}.slurm.srun]")
        lines.append("ntasks-per-node = 1")
        srun_active = set()
        if answers.srun_cpu_bind:
            lines.append(f"cpu-bind = {_toml_str(answers.srun_cpu_bind)}")
            srun_active.add("cpu-bind")
        lines += _commented_defaults(
            [("account", ""), ("cpu-bind", "none")], skip=tuple(srun_active)
        )
        lines.append(f"# [targets.{answers.name}.slurm.srun-map]")
        lines.append('# gpus-per-node = "gres"')
        lines.append('# nodes = "nodes"')
        lines.append('# cpus-per-node = "cpus-per-task"')
        lines.append('# memory-per-node = "mem"')
        lines.append('# exclusive = "exclusive"')
        if policy_active:
            for profile in answers.queue_profiles:
                lines.append("")
                lines.extend(
                    render_queue_profile_block(answers.name, profile)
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
                    )
                    .rstrip("\n")
                    .splitlines()
                )
            if answers.discovery_partitions or answers.discovery_fields:
                if not (answers.discovery_partitions and answers.discovery_fields):
                    raise ConfigError("discovery requires both partitions and fields")
                lines.append("")
                lines.extend(
                    render_discovery_block(
                        answers.name,
                        answers.discovery_partitions,
                        answers.discovery_fields,
                    )
                    .rstrip("\n")
                    .splitlines()
                )
            for test_policy in answers.test_policies:
                lines.append("")
                lines.extend(
                    render_tests_block(answers.name, test_policy)
                    .rstrip("\n")
                    .splitlines()
                )
        else:
            lines.append("")
            lines.append(
                "# Managed Slurm policy snippets (comments only).  Uncomment and"
            )
            lines.append(
                "# edit to opt in; any active new policy key switches the whole"
            )
            lines.append(
                "# configuration to strict validation.  Legacy targets stay"
            )
            lines.append("# unchanged while these remain comments.")
            lines.extend(_commented_policy_snippet(answers.name))
    return "\n".join(lines) + "\n"


def render_gateway_config(
    *,
    listen: str,
    port: int,
    allow_enrollment: bool,
    client_id: str,
    client_targets: tuple[str, ...],
    client_label: str | None,
    token_file: str | None,
    include: list[str] | None = None,
    client_grants: Mapping[str, object] | None = None,
    resource_pools: Sequence[ResourcePoolAnswers] | None = None,
) -> str:
    """Render the whole gateway configuration as commented TOML.

    Targets live in their own include files (see :func:`target_relative_path`);
    the main file only lists them under ``include``.

    ``client_grants`` and ``resource_pools`` are operator-approved additions.
    When omitted, the rendered file carries comments-only empty grant defaults
    and an illustrative pool snippet: uncommenting a grant line still grants
    nothing (the empty defaults), and no token or secret is ever rendered.
    """
    lines = [
        "# computeMCP gateway configuration.",
        "#",
        "# Generated by `computeMCP-gateway --bootstrap`.  Each target is a",
        "# separate file under systems/, included below.  Edit freely; the",
        "# gateway validates the file on start and on reload.",
    ]
    if include:
        lines.append("")
        lines.append("include = [")
        for entry in include:
            lines.append(f"    {_toml_str(entry)},")
        lines.append("]")
    lines += [
        "",
        "[server]",
        f"listen = {_toml_str(listen)}",
        f"port = {port}",
        f"allow_enrollment = {'true' if allow_enrollment else 'false'}",
    ]
    # Discovery defaults for the bounded enrollment surface; approval itself is
    # always manual.  Both keys have loader defaults in ServerConfig.
    lines += _commented_defaults(
        [
            ("request_timeout", 30.0),
            ("exec_timeout", 900.0),
            ("max_body_bytes", 268435456),
            ("enroll_ttl", 600.0),
            ("enroll_max_pending", 32),
        ]
    )
    lines += ["", "[ssh]"]
    lines += _commented_defaults(
        [
            ("connect_timeout", 10.0),
            ("server_alive_interval", 30),
            ("server_alive_count_max", 3),
            ("internal_port_min", 31000),
            ("internal_port_max", 31999),
            ("config", "/home/USER/.config/computeMCP-gateway/ssh_config"),
        ]
    )
    lines += ["", "[sessions]"]
    lines += _commented_defaults(
        [
            ("idle_timeout", 3600.0),
            ("max_per_client", 16),
            ("output_buffer_bytes", 4194304),
        ]
    )
    lines += ["", "[auth]"]
    if token_file:
        lines.append(f"token_file = {_toml_str(token_file)}")
    lines.append("")
    lines.append("[clients." + client_id + "]")
    lines.append(f"targets = {_toml_array(client_targets)}")
    if client_label:
        lines.append(f"label = {_toml_str(client_label)}")
    active_grant_lines: list[str] = []
    if client_grants is not None:
        if not isinstance(client_grants, Mapping):
            raise ConfigError("client_grants must be a mapping")
        unknown = sorted(set(client_grants) - set(_CLIENT_GRANT_KEYS))
        if unknown:
            raise ConfigError(
                f"client_grants has unknown key(s): {', '.join(unknown)}"
            )
        active_grant_lines = render_client_grant_lines(
            client_id,
            **{
                key: client_grants.get(key)
                for key in _CLIENT_GRANT_KEYS
                if key in client_grants
            },
        )
    lines.extend(active_grant_lines)
    rendered_grant_keys = {
        line.split("=", 1)[0].strip() for line in active_grant_lines
    }
    lines.append(
        "# Slurm policy grants (comments only; empty defaults grant nothing)."
    )
    for key in _CLIENT_GRANT_KEYS:
        if key not in rendered_grant_keys:
            lines.append(f"# {key} = {{}}")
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


def render_target_file(answers: TargetAnswers) -> str:
    """Render one target as a standalone, includable TOML file."""
    header = (
        f"# computeMCP target {answers.name!r}.\n"
        f"# Included by the main gateway configuration; edit freely.\n"
    )
    return header + render_target_block(answers).strip("\n") + "\n"


def write_target_file(config_dir: Path, answers: TargetAnswers) -> Path:
    """Write a target's include file and return its path.

    The file lives in a ``systems/`` subdirectory so a target name can never
    collide with the main config or the token file.
    """
    systems_dir = config_dir / SYSTEMS_DIRNAME
    systems_dir.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        systems_dir.chmod(0o700)
    target_path = systems_dir / f"{answers.name}.toml"
    _atomic_write(target_path, render_target_file(answers), mode=0o600)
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
def collect_target(wizard: Wizard, existing: set[str]) -> TargetAnswers:
    """Ask every question for one target; optional block when applicable."""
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
                description="public key selecting the agent identity; required for bundle provisioning",
                required=False,
            )
            answers.agent_path = wizard.ask(
                "SSH agent socket",
                description="default socket; route aliases may override IdentityAgent",
                default="SSH_AUTH_SOCK",
            )
    else:
        host = wizard.ask("Remote host", description="IP or hostname")
        port = wizard.ask_int(
            "Remote port", description="container sshd port", default=2222, minimum=1
        )
        answers.ssh_targets = ()
        answers.direct_host = host
        answers.direct_port = port or 2222
        remote_user = wizard.ask(
            "Remote user",
            description="container login user; press Enter for the current "
            f"user ({session_user or 'unset'}), or - to leave it unset",
            default=session_user,
            required=False,
        )
        answers.user = _normalize_user(remote_user)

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
            description="remote directory for sandbox, home and state; must be "
            "visible to login and compute nodes. Use $HOME or ~ for the remote "
            "home, e.g. $HOME/computemcp",
            default="$HOME/computemcp",
            validator=_validate_remote_path,
        )
        default_image = (
            "docker://ubuntu:24.04"
            if answers.container_runtime == "apptainer"
            else "ubuntu:24.04"
        )
        answers.container_image = wizard.ask(
            "Base image",
            description="docker:// registry ref for Apptainer (repeated "
            "prefix collapsed), plain ref for Docker",
            default=default_image,
        )
        vendors = wizard.ask(
            "GPU vendors",
            description="comma list, any of nvidia, amd, intel; blank for "
            "CPU-only",
            default="",
            required=False,
        )
        answers.container_gpus = tuple(
            v.strip() for v in vendors.replace(" ", "").split(",") if v.strip()
        )
        unknown = [v for v in answers.container_gpus if v not in GPU_VENDORS]
        if unknown:
            wizard.say(f"  ignoring unknown vendors: {', '.join(unknown)}")
            answers.container_gpus = tuple(
                v for v in answers.container_gpus if v in GPU_VENDORS
            )

    # A bundle needs tunnel transport and a public identity (validated by the
    # loader); only offer it where it can actually work.  The shipped bundle is
    # the generic container provisioner, not Slurm-specific, so the provisioning
    # question is independent of the scheduler question below.
    if (
        answers.container_runtime
        and answers.transport == "tunnel"
        and (answers.client_key or answers.client_public_key)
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
                    validator=_validate_remote_path,
                )
            raw_provision_env = wizard.ask(
                "Pre-provision environment (comma-separated shell lines)",
                description="lines run on the remote before the container runtime "
                "is used, e.g. 'module load apptainer'; empty is a no-op",
                default=None,
                required=False,
            )
            answers.bundle_provision_env = tuple(
                line.strip() for line in raw_provision_env.split(",") if line.strip()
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
                description="scheduler-visible GPU units",
                default=None,
                minimum=0,
            )
            answers.node_memory = wizard.ask(
                "Memory per node",
                description="allocatable host memory with a unit, e.g. 378000M",
                default=None,
                required=False,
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
            ) or None
            answers.sbatch_time = wizard.ask(
                "Time limit",
                description="wall time for sbatch, e.g. 02:00:00",
                default="02:00:00",
            )
            answers.sbatch_account = wizard.ask(
                "Slurm account",
                description="scheduler account passed as sbatch -A/--account; "
                "leave empty to omit the option",
                default=None,
                required=False,
            ) or None
            answers.srun_cpu_bind = wizard.ask(
                "srun cpu-bind",
                description="step CPU binding; 'none' keeps scheduler defaults",
                default="none",
            )
    return answers


# ---------------------------------------------------------------------------
# Flows
# ---------------------------------------------------------------------------
def _run_targets(wizard: Wizard) -> list[TargetAnswers]:
    targets: list[TargetAnswers] = []
    wanted = wizard.confirm(
        "Set up a target now?",
        default=True,
        description="you can add more later with "
        "'computeMCP-gatewayctl --add-target'",
    )
    while wanted:
        targets.append(collect_target(wizard, {t.name for t in targets}))
        wanted = wizard.confirm(
            "Add another target?", default=False, description="repeat the target questions"
        )
    return targets


def run_bootstrap(
    config_path: str | Path,
    *,
    force: bool = False,
    wizard: Wizard | None = None,
) -> int:
    """Create a new gateway configuration interactively."""
    wizard = wizard or Wizard()
    path = Path(config_path)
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
        "Port", description="gateway HTTP port", default=2222, minimum=1
    )
    allow_enrollment = wizard.confirm(
        "Allow interactive enrollment (handshake)?",
        default=False,
        description="off by default. Enabling it exposes the unauthenticated "
        "/v1/enroll endpoint so a Terok task can request access; approval stays "
        "manual. Written to the config so you can change it later.",
    )

    # The operator client for computeMCP-gatewayctl.  A Terok task receives its
    # own token through the handshake, so bootstrap mints no project token.
    client_id = "admin"
    client_label = "operator"
    client_targets = ("*",)

    targets = _run_targets(wizard)

    token = new_token()
    include = [target_relative_path(t.name) for t in targets]
    text = render_gateway_config(
        listen=listen,
        port=port,
        allow_enrollment=allow_enrollment,
        client_id=client_id,
        client_targets=client_targets,
        client_label=client_label,
        token_file=str(token_path),
        include=include,
    )

    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        path.parent.chmod(0o700)
    operator_token_path = path.parent / OPERATOR_TOKEN_NAME
    written_targets: list[Path] = []
    try:
        # Write the token hash first: the config names token_file explicitly,
        # and an explicit token file must exist when the config is validated.
        append_token_hash(token_path, client_id, token)
        with contextlib.suppress(OSError):
            token_path.chmod(0o600)
        # A host-local plaintext operator token so computeMCP-gatewayctl can
        # authenticate from the config alone, without an exported env token.
        _atomic_write(operator_token_path, token + "\n", mode=0o600)
        for target in targets:
            written_targets.append(write_target_file(path.parent, target))
        _atomic_write(path, text, mode=0o600)
        load_config(path, token_file=None)
    except (ConfigError, OSError) as exc:
        # Remove everything a failed bootstrap wrote, so no partial state stays.
        for cleanup in (path, token_path, operator_token_path, *written_targets):
            with contextlib.suppress(OSError):
                Path(cleanup).unlink()
        reason = (
            f"generated configuration did not validate: {exc}"
            if isinstance(exc, ConfigError)
            else f"could not write the configuration: {exc}"
        )
        raise WizardAbort(reason) from exc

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
    wizard.say("    3. inside each Terok task run the handshake, then approve it:")
    wizard.say(f"         computeMCP-handshake <project-id> --port {port}")
    wizard.say("         computeMCP-gatewayctl approve <request-id>   # on the host")
    return 0


def run_add_target(config_path: str | Path, *, wizard: Wizard | None = None) -> int:
    """Add one target to an existing configuration as its own include file."""
    wizard = wizard or Wizard()
    path = Path(config_path)
    if not path.exists():
        raise WizardAbort(
            f"{path} does not exist; run 'computeMCP-gateway --bootstrap' first"
        )
    config = load_config(path, token_file=None)
    answers = collect_target(wizard, set(config.targets))

    target_path = write_target_file(path.parent, answers)
    relative = target_relative_path(answers.name)
    before = path.read_text()
    try:
        append_include(path, relative)
        load_config(path, token_file=None)
    except ConfigError as exc:
        # Leave the main config as it was and drop the orphaned target file.
        _atomic_write(path, before, mode=0o600)
        with contextlib.suppress(OSError):
            target_path.unlink()
        raise WizardAbort(f"adding the target did not validate: {exc}") from exc

    wizard.section("Done")
    wizard.say(f"  wrote target {answers.name!r} to {target_path}")
    wizard.say(f"  included it from {path}")
    wizard.say("  reload a running gateway:  computeMCP-gatewayctl reload")
    return 0
