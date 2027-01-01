# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Documentation/skill contract tests for data-directory grants and mounts.

These tests are fast and pure: they parse documented CLI examples with the
real gatewayctl parser, validate documented JSON with Pydantic models, compare
MCP tool names/parameters against server registration and closed request
models, and check required documentation coverage and safety warnings.
"""

from __future__ import annotations

import ast
import json
import re
import shlex
from pathlib import Path
from typing import Any

import pytest

from compute_mcp.control import build_parser as build_control_parser
from compute_mcp.schemas import mcp as mcp_schemas
from compute_mcp.schemas.data import (
    DATA_ID_RE,
    MAX_DATA_HANDLES,
    DataApproveRequest,
    DataMountSpec,
    DataRequestCreateRequest,
    normalize_handles,
)
from compute_mcp.schemas.responses import JobDataMountView
from compute_mcp.slurm_cli import build_shim_parser

REPO = Path(__file__).resolve().parents[1]
SKILL = REPO / "skills" / "computeMCP" / "SKILL.md"
README = REPO / "README.md"
DOCS = REPO / "docs"
MCP_SOURCE = REPO / "src" / "compute_mcp" / "mcp_server.py"
MCP_SCHEMAS = REPO / "src" / "compute_mcp" / "schemas" / "mcp.py"

DATA_CLI_COMMANDS = (
    "data-requests",
    "data-request",
    "data-approve",
    "data-request-cancel",
    "data-deny",
    "data-revoke",
    "data-grant",
    "data-grants",
)
DATA_MCP_TOOLS = (
    "computeMCP_data_request",
    "computeMCP_data_requests",
    "computeMCP_data_request_status",
    "computeMCP_data_request_cancel",
    "computeMCP_data_list",
    "computeMCP_data_resolve",
    "computeMCP_data_release",
)
DATA_HTTP_ROUTES = (
    "POST /v1/data/requests",
    "GET /v1/data/requests",
    "GET /v1/data/requests/{id}",
    "POST /v1/data/requests/{id}/cancel",
    "POST /v1/data/requests/{id}/approve",
    "POST /v1/data/requests/{id}/deny",
    "GET /v1/data/resources",
    "POST /v1/data/resolve",
    "GET /v1/data/grants",
    "POST /v1/data/grants",
    "POST /v1/data/grants/{id}/revoke",
)
DATA_DOC_PATHS = (
    README,
    DOCS / "operations.md",
    DOCS / "slurm-managed-queues.md",
    DOCS / "configuration.md",
    DOCS / "config-v2.md",
    DOCS / "architecture.md",
    DOCS / "troubleshooting.md",
    DOCS / "live-stack-testing.md",
    SKILL,
)
HANDLE_A = "data_" + "a" * 16
HANDLE_B = "data_" + "b" * 16


def _fenced_blocks(text: str, language: str | None = None) -> list[tuple[str, str]]:
    blocks = re.findall(r"```([A-Za-z0-9_-]*)\n(.*?)```", text, re.S)
    if language is None:
        return [(lang, body) for lang, body in blocks]
    return [(lang, body) for lang, body in blocks if lang == language]


def _logical_shell_lines(body: str) -> list[str]:
    logical: list[str] = []
    buffer = ""
    for raw in body.splitlines():
        line = raw.strip()
        if buffer:
            buffer = buffer + " " + line
        else:
            buffer = line
        if buffer.endswith("\\"):
            buffer = buffer[:-1].rstrip()
            continue
        if buffer:
            logical.append(buffer)
        buffer = ""
    if buffer:
        logical.append(buffer)
    return logical


def _is_data_cli_command(line: str) -> bool:
    if not line.startswith("computeMCP-gatewayctl"):
        return False
    if "--data-handle" in line:
        return True
    for command in DATA_CLI_COMMANDS:
        if re.search(rf"(?<![\w-]){re.escape(command)}(?![\w-])", line):
            return True
    return False


def _documented_data_cli_examples() -> list[tuple[Path, str]]:
    examples: list[tuple[Path, str]] = []
    for path in DATA_DOC_PATHS:
        text = path.read_text(encoding="utf-8")
        for _language, body in _fenced_blocks(text):
            for logical in _logical_shell_lines(body):
                line = logical.strip()
                if line.startswith("$ "):
                    line = line[2:].strip()
                if not line or line.startswith("#"):
                    continue
                if _is_data_cli_command(line):
                    examples.append((path, line))
        for match in re.finditer(r"`([^`\n]*computeMCP-gatewayctl[^`\n]*)`", text):
            line = match.group(1).strip()
            if _is_data_cli_command(line):
                examples.append((path, line))
    return examples


def test_all_documented_data_cli_examples_parse_with_real_parser() -> None:
    parser = build_control_parser()
    examples = _documented_data_cli_examples()
    assert len(examples) >= 20
    for path, line in examples:
        try:
            tokens = shlex.split(line, comments=True)
        except ValueError as exc:  # pragma: no cover - failure detail
            pytest.fail(f"{path.name}: shell parse failed for {line!r}: {exc}")
        assert tokens[0] == "computeMCP-gatewayctl"
        try:
            args = parser.parse_args(tokens[1:])
        except SystemExit as exc:  # pragma: no cover - failure detail
            pytest.fail(
                f"{path.name}: parser rejected documented command "
                f"{line!r} (exit {exc.code})"
            )
        assert args.command in DATA_CLI_COMMANDS or args.command in (
            "target-sbatch",
            "target-shared",
        ), (path.name, line, args.command)


def _documented_data_handle_examples() -> list[tuple[Path, str, str]]:
    examples: list[tuple[Path, str, str]] = []
    for path, line in _documented_data_cli_examples():
        tokens = shlex.split(line, comments=True)
        for index, token in enumerate(tokens):
            if token == "--data-handle" and index + 1 < len(tokens):
                examples.append((path, line, tokens[index + 1]))
            elif token.startswith("--data-handle="):
                examples.append((path, line, token.split("=", 1)[1]))
    list_pattern = re.compile(r"data_handles\s*=\s*\[([^\]]*)\]")
    quoted = re.compile(r"""["']([^"']+)["']""")
    for path in DATA_DOC_PATHS:
        text = path.read_text(encoding="utf-8")
        for _language, body in _fenced_blocks(text):
            for match in list_pattern.finditer(body):
                for handle in quoted.findall(match.group(1)):
                    examples.append((path, match.group(0), handle))
            for match in re.finditer(r'"data_handles"\s*:\s*\[([^\]]*)\]', body):
                for handle in quoted.findall(match.group(1)):
                    examples.append((path, match.group(0), handle))
            for match in re.finditer(r'"handle"\s*:\s*"([^"]+)"', body):
                examples.append((path, match.group(0), match.group(1)))
    return examples


def test_documented_data_handle_examples_match_data_id_format() -> None:
    examples = _documented_data_handle_examples()
    assert len(examples) >= 20, examples
    for path, source, handle in examples:
        assert DATA_ID_RE.fullmatch(handle), (
            f"{path.relative_to(REPO)}: invalid data handle {handle!r} in {source!r}"
        )


def test_every_data_cli_command_and_http_route_is_documented() -> None:
    operations = (DOCS / "operations.md").read_text(encoding="utf-8")
    managed = (DOCS / "slurm-managed-queues.md").read_text(encoding="utf-8")
    readme = README.read_text(encoding="utf-8")
    for command in DATA_CLI_COMMANDS:
        pattern = rf"(?<![\w-]){re.escape(command)}(?![\w-])"
        assert re.search(pattern, operations), f"operations.md omits {command}"
        assert re.search(pattern, managed), f"slurm-managed-queues.md omits {command}"
        assert re.search(pattern, readme), f"README.md omits {command}"
    for route in DATA_HTTP_ROUTES:
        assert route in managed, f"slurm-managed-queues.md omits {route}"
        assert route in readme, f"README.md omits {route}"


def test_data_cli_global_flags_modes_exclusivity_and_repeatable_handle() -> None:
    parser = build_control_parser()
    args = parser.parse_args(
        ["--client", "operator", "--json", "data-requests"]
    )
    assert args.client == "operator"
    assert args.json is True
    assert args.command == "data-requests"

    args = parser.parse_args(
        [
            "--client",
            "operator",
            "--json",
            "data-requests",
            "--for-client",
            "researcher",
        ]
    )
    assert args.client == "operator"  # credentials, not the data filter
    assert args.for_client == "researcher"
    assert args.json is True

    # --json is global (must precede the subcommand), not a data flag.
    with pytest.raises(SystemExit):
        parser.parse_args(["data-requests", "--json"])
    # Root --client is credentials only; data filtering uses --for-client.
    with pytest.raises(SystemExit):
        parser.parse_args(["--for-client", "researcher", "data-requests"])
    with pytest.raises(SystemExit):
        parser.parse_args(["data-requests", "--client", "researcher"])

    # Exact/regex filter pairs are mutually exclusive; mode and required
    # approval/grant flags are enforced by argparse.
    for bad in (
        ["data-grants", "--for-client", "a", "--client-regex", "b"],
        ["data-requests", "--path", "/a", "--path-regex", "/a"],
        ["data-requests", "--limit", "201"],
        ["data-approve", "dreq_123", "--read-only", "--read-write"],
        ["data-grant", "jupiter", "--for-client", "c", "--path", "/p"],
        [
            "data-grant",
            "jupiter",
            "--for-client",
            "c",
            "--path",
            "/p",
            "--read-only",
            "--read-write",
        ],
    ):
        with pytest.raises(SystemExit):
            parser.parse_args(bad)

    # Repeatable --data-handle is accepted on both submission commands,
    # including --dry-run, and omitted/empty stays absent at parse time.
    for command in ("target-sbatch", "target-shared"):
        args = parser.parse_args(
            [
                command,
                "jupiter",
                "--data-handle",
                HANDLE_B,
                "--data-handle",
                HANDLE_A,
            ]
        )
        assert args.data_handles == [HANDLE_B, HANDLE_A]
    args = parser.parse_args(
        ["target-sbatch", "jupiter", "--data-handle", HANDLE_A, "--dry-run"]
    )
    assert args.data_handles == [HANDLE_A]
    assert args.dry_run is True
    args = parser.parse_args(["target-shared", "jupiter", "--dry-run"])
    assert args.data_handles is None

    # Normalization and the documented 32-handle bound match the models.
    assert MAX_DATA_HANDLES == 32
    assert normalize_handles([HANDLE_B, HANDLE_A]) == (HANDLE_A, HANDLE_B)
    assert normalize_handles(None) == ()
    assert normalize_handles([]) == ()
    with pytest.raises(ValueError):
        normalize_handles([HANDLE_A, HANDLE_A])
    with pytest.raises(ValueError):
        normalize_handles([f"data_{index:016x}" for index in range(33)])


def _server_registration() -> tuple[set[str], dict[str, str], dict[str, set[str]]]:
    source = MCP_SOURCE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    tool_names: tuple[str, ...] | None = None
    request_models: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "MCP_TOOL_NAMES":
                    value = ast.literal_eval(node.value)
                    assert isinstance(value, tuple)
                    tool_names = value
        if isinstance(node, ast.AnnAssign):
            target_names = [node.target]
            value_node = node.value
            if (
                isinstance(node.target, ast.Name)
                and node.target.id == "MCP_TOOL_NAMES"
                and node.value is not None
            ):
                value = ast.literal_eval(node.value)
                assert isinstance(value, tuple)
                tool_names = value
        elif isinstance(node, ast.Assign):
            target_names = list(node.targets)
            value_node = node.value
        else:
            target_names = []
            value_node = None
        for target in target_names:
            name = target.id if isinstance(target, ast.Name) else None
            if name == "_TOOL_REQUEST_MODELS" and value_node is not None:
                assert isinstance(value_node, ast.Dict)
                for key, value in zip(value_node.keys, value_node.values):
                    assert isinstance(key, ast.Constant) and isinstance(key.value, str)
                    assert isinstance(value, ast.Attribute)
                    request_models[key.value] = value.attr
    assert tool_names is not None
    function_args: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith(
            "computeMCP_"
        ):
            positional = [arg.arg for arg in node.args.args]
            if positional and positional[0] in ("self", "cls"):
                positional = positional[1:]
            kwargs = [arg.arg for arg in node.args.kwonlyargs]
            function_args[node.name] = set(positional + kwargs)
    return set(tool_names), request_models, function_args


def _model_fields(model_name: str) -> set[str]:
    model: Any = getattr(mcp_schemas, model_name, None)
    assert model is not None, f"schemas.mcp missing {model_name}"
    fields = set(getattr(model, "model_fields", {}))
    assert fields, f"schemas.mcp.{model_name} has no fields"
    return fields


def test_data_mcp_registration_matches_closed_models_and_server() -> None:
    tool_names, request_models, function_args = _server_registration()
    for tool in DATA_MCP_TOOLS:
        assert tool in tool_names, f"MCP_TOOL_NAMES omits {tool}"
        assert tool in request_models, f"_TOOL_REQUEST_MODELS omits {tool}"
        assert tool in function_args, f"mcp_server.py missing handler for {tool}"
        model_fields = _model_fields(request_models[tool])
        assert function_args[tool] == model_fields, (
            tool,
            sorted(function_args[tool]),
            sorted(model_fields),
        )
    assert set(request_models) == tool_names
    # The document and closed schema agree for the shared create shape.
    data_fields = set(DataRequestCreateRequest.model_fields)
    assert data_fields == _model_fields("DataRequestCreateRequest")
    assert data_fields == function_args["computeMCP_data_request"]
    # Job start/preview schemas carry data_handles on every kind variant.
    for model_name in (
        "PrivateJobStartRequest",
        "SharedJobStartRequest",
        "PrivateJobPreviewRequest",
        "SharedJobPreviewRequest",
    ):
        assert "data_handles" in _model_fields(model_name), model_name
    server_source = MCP_SOURCE.read_text(encoding="utf-8")
    for tool in ("computeMCP_job_start", "computeMCP_job_preview"):
        assert "data_handles=request.data_handles" in server_source, tool
        assert "\"data_handles\"" in server_source, tool


def test_skill_examples_match_registered_request_models() -> None:
    """Validate literal tool calls in the skill without executing them."""
    _, models, _ = _server_registration()
    blocks = _fenced_blocks(SKILL.read_text(encoding="utf-8"), "python")
    assert blocks
    for _, body in blocks:
        for statement in ast.parse(body).body:
            assert isinstance(statement, ast.Expr)
            call = statement.value
            assert isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
            assert not call.args
            model = getattr(mcp_schemas, models[call.func.id])
            payload = {kw.arg: ast.literal_eval(kw.value) for kw in call.keywords}
            model.model_validate(payload)


def _skill_tool_table() -> str:
    skill = SKILL.read_text(encoding="utf-8")
    start = skill.index("## 5. Tool reference")
    end = skill.index("## 6.", start)
    return skill[start:end]


def _row_tokens(cell: str) -> tuple[str, set[str]]:
    match = re.match(r"`(computeMCP_[A-Za-z0-9_]+)\(([^`]*)\)`", cell.strip())
    assert match is not None, cell
    name, raw = match.groups()
    params: set[str] = set()
    for item in raw.split(","):
        token = item.strip().split("=", 1)[0].strip().rstrip("?")
        if token:
            params.add(token)
    return name, params


def test_skill_tool_table_matches_server_registration_and_parameters() -> None:
    tool_names, request_models, function_args = _server_registration()
    table = _skill_tool_table()
    rows: dict[str, set[str]] = {}
    for line in table.splitlines():
        if not line.startswith("| `computeMCP_"):
            continue
        cells = line.split("|")
        if len(cells) < 3:
            continue
        name, params = _row_tokens(cells[1])
        assert name not in rows, f"duplicate skill tool row {name}"
        rows[name] = params
    assert set(rows) == tool_names, (
        "skill tool table differs from MCP_TOOL_NAMES: "
        f"missing={sorted(tool_names - set(rows))} "
        f"extra={sorted(set(rows) - tool_names)}"
    )
    for tool, params in rows.items():
        assert params == function_args[tool], tool
    for tool in DATA_MCP_TOOLS:
        model_fields = _model_fields(request_models[tool])
        assert rows[tool] == model_fields, (
            tool,
            sorted(rows[tool]),
            sorted(model_fields),
        )
    for tool in ("computeMCP_job_start", "computeMCP_job_preview"):
        assert "data_handles" in rows[tool], f"skill omits data_handles for {tool}"

    # The managed-queues reference table documents the same data tool names
    # and parameter sets.
    managed = (DOCS / "slurm-managed-queues.md").read_text(encoding="utf-8")
    managed_table = managed[
        managed.index("### 7.2 MCP tools") : managed.index("### 7.3 HTTP contract")
    ]
    managed_rows: dict[str, set[str]] = {}
    for line in managed_table.splitlines():
        if not line.startswith("| `computeMCP_"):
            continue
        match = re.search(
            r"`(computeMCP_[A-Za-z0-9_]+)\(([^)]*)\)`", line
        )
        if match is None:
            continue
        name, raw = match.groups()
        params = {
            item.strip().split("=", 1)[0].strip().rstrip("?")
            for item in raw.split(",")
            if item.strip()
        }
        assert name not in managed_rows, f"duplicate managed tool row {name}"
        managed_rows[name] = params
    for tool in DATA_MCP_TOOLS:
        assert tool in managed_rows, f"managed table omits {tool}"
        assert managed_rows[tool] == _model_fields(request_models[tool]), tool
    for tool in ("computeMCP_job_start", "computeMCP_job_preview"):
        assert "data_handles" in managed_rows[tool], tool

    # No documentation invents an unknown data tool name.
    known_data = set(DATA_MCP_TOOLS)
    for path in DATA_DOC_PATHS:
        text = path.read_text(encoding="utf-8")
        for mentioned in re.findall(r"`?(computeMCP_data_[A-Za-z0-9_]+)", text):
            assert mentioned in known_data, f"{path.name}: unknown tool {mentioned}"


def _data_section(text: str) -> str:
    start = text.index("### 5.6 Operator-approved data directories and job mounts")
    end = text.index("\n## 6. Worked GPU example", start)
    return text[start:end]


def _validate_data_json_object(obj: object) -> bool:
    assert isinstance(obj, dict), obj
    if "data_mounts" in obj:
        assert set(obj) == {"data_handles", "data_mounts"}, obj
        handles = normalize_handles(obj["data_handles"])
        mounts = obj["data_mounts"]
        assert isinstance(mounts, list) and mounts
        assert tuple(mount["handle"] for mount in mounts) == handles
        for mount in mounts:
            assert (
                DataMountSpec.model_validate(mount).model_dump(
                    mode="json", exclude_none=True
                )
                == mount
            )
            view = JobDataMountView.model_validate(mount)
            assert view.handle == mount["handle"]
            assert view.access in ("ro", "rw")
        return True
    if {"target", "path", "access", "reason"} <= set(obj):
        first = DataRequestCreateRequest.model_validate(obj)
        second = mcp_schemas.DataRequestCreateRequest.model_validate(obj)
        assert first.model_dump(mode="json") == second.model_dump(mode="json")
        return True
    if "access" in obj and set(obj) <= {"access", "path", "mount_at", "label", "reason"}:
        DataApproveRequest.model_validate(obj)
        return True
    return False


def test_documented_data_json_examples_validate_against_models() -> None:
    validated = 0
    managed = (DOCS / "slurm-managed-queues.md").read_text(encoding="utf-8")
    candidates = list(_fenced_blocks(_data_section(managed), "json"))
    for path in DATA_DOC_PATHS:
        text = path.read_text(encoding="utf-8")
        for language, body in _fenced_blocks(text, "json"):
            if '"data_mounts"' in body and path != DOCS / "slurm-managed-queues.md":
                candidates.append((language, body))
    assert len(candidates) >= 3
    for _language, body in candidates:
        try:
            obj = json.loads(body)
        except json.JSONDecodeError as exc:  # pragma: no cover - failure detail
            pytest.fail(f"documented JSON block does not parse: {exc}\n{body}")
        if _validate_data_json_object(obj):
            validated += 1
    assert validated >= 3, "expected request, approval and mount JSON examples"


def test_docs_and_skill_include_required_data_safety_warnings() -> None:
    checks = {
        README: (
            "no implicit mounts",
            "already-running",
            "already mounted private jobs with their frozen mounts",
            "mutable live directories",
            "ro` does not guarantee external writers cannot change the same",
            "every eligible non-admin shared-use client",
            "shared_profile_conflict",
            "data_source_create_v1",
        ),
        DOCS / "slurm-managed-queues.md": (
            "no implicit mounts",
            "already-mounted private jobs may retain",
            "eligible audience",
            "exactly matching mounts on reuse",
            "mutable shared hpc storage",
            "prevents writes through that mount",
            "not full hostile-user sandboxing",
            "first allocated node only",
            "data_mounts_v1",
            "data_source_create_v1",
            "data_create_source",
            "data_activation_timeout",
            "request_state_conflict",
        ),
        DOCS / "operations.md": (
            "no privileged local-file bypass",
            "never deletes data",
            "retain their frozen mounts",
            "gateway-managed sessions",
            "no automatic remount",
            "admin sees all",
            "--for-client",
            "no implicit",
            "data_source_create_v1",
            "data_create_source",
        ),
        DOCS / "config-v2.md": (
            "data_mounts_v1",
            "data_source_create_v1",
            "data_create_source",
            "data_probe",
            "data_activate",
            "no implicit mounts",
            "mutable shared hpc storage",
            "first allocated node",
        ),
        DOCS / "troubleshooting.md": (
            "pending request grants nothing",
            "already-running private container",
            "shared revocation",
            "mutable",
            "data_source_create_v1",
            "data_create_source",
        ),
        SKILL: (
            "no implicit mounts",
            "already-running private jobs may retain their frozen mounts",
            "eligible non-admin shared-use",
            "exactly matching normalized mounts",
            "mutable live directories",
            "ro` prevents writes through that mount rather than preventing external writers",
            "neither deletes the underlying directory",
            "duplicate handles are **rejected**",
            "never add a data mount to a running job",
            "running shared processes may keep mount access until the shared container stops",
            "data_handles",
            "data_source_create_v1",
            "data_create_source",
        ),
    }
    for path, phrases in checks.items():
        lower = re.sub(r"\s+", " ", path.read_text(encoding="utf-8").lower())
        for phrase in phrases:
            assert phrase in lower, f"{path.relative_to(REPO)} omits {phrase!r}"


def test_documented_protected_destinations_match_code() -> None:
    from compute_mcp.data_paths import default_protected_destinations

    protected = set(default_protected_destinations())
    assert "/computemcp-runtime" in protected
    assert "/libx32" in protected
    for path in (
        README,
        DOCS / "slurm-managed-queues.md",
        DOCS / "configuration.md",
        DOCS / "operations.md",
        SKILL,
    ):
        text = path.read_text(encoding="utf-8")
        for root in sorted(protected):
            assert root in text, f"{path.relative_to(REPO)} omits protected destination {root}"


def test_documented_data_error_codes_match_known_vocabulary() -> None:
    from compute_mcp.data_access import STATUS_BY_CODE
    from compute_mcp.schemas.responses import GATEWAY_ERROR_CODES

    managed = re.sub(
        r"\s+",
        " ",
        (DOCS / "slurm-managed-queues.md").read_text(encoding="utf-8").lower(),
    )
    readme = re.sub(r"\s+", " ", README.read_text(encoding="utf-8").lower())
    documented = {
        "data_not_found",
        "data_access_denied",
        "data_grant_revoked",
        "data_source_missing",
        "data_source_not_directory",
        "data_source_changed",
        "data_source_unavailable",
        "data_source_protected",
        "data_source_invalid",
        "mount_path_conflict",
        "shared_data_access_conflict",
        "data_activation_timeout",
        "data_capability_missing",
        "request_state_conflict",
        "route_required",
        "invalid_regex",
        "invalid_cursor",
        "state_corrupt",
        "rate_limited",
    }
    known = set(GATEWAY_ERROR_CODES) | set(STATUS_BY_CODE)
    assert documented <= known, sorted(documented - known)
    assert "invalid_cursor" in GATEWAY_ERROR_CODES
    assert "`invalid_cursor`" in managed
    assert "`invalid_cursor`" in readme
    assert "`rate_limited` (422" in managed
    assert "`rate_limited` (422" in readme


def test_data_docs_cover_review_contract_points() -> None:
    expected = {
        SKILL: (
            "current reader accepts schema 3, 4, 5, 6 and 7",
            "older readers reject newer schemas including schema 6 fail closed",
            "shared previews and job metadata expose your own grant ids",
            "preview is offline: it opens no route",
            "research subdirectory under a home",
            "client-independent mount facts",
            "missing, malformed or digest-mismatched plan file fails closed",
        ),
        README: (
            "current durable job records accept schema versions 3, 4, 5, 6 and 7",
            "client-independent facts only",
            "preview is strictly offline",
            "shared preview projects the caller's own grant ids",
            "research subdirectory beneath a home is valid",
            "missing, malformed or digest-mismatched plan file fails closed",
            "older readers reject schema 5/6 fail closed",
        ),
        DOCS / "slurm-managed-queues.md": (
            "preview is offline and reports availability `unchecked`",
            "shared preview and job status/list/diagnose/start metadata expose the caller's own grant ids",
            "whole-home grant roots and ancestors containing the configured target host home",
            "research subdirectory beneath a home is valid",
            "client-independent facts only",
            "missing, malformed, tampered or digest-mismatched plan contents fail closed",
            "older readers reject newer schema 5/6 records fail closed",
        ),
        DOCS / "config-v2.md": (
            "preview is strictly offline",
            "caller-specific grant ids",
            "client-independent mount facts",
            "missing, malformed or digest-mismatched",
            "research subdirectories under a home are valid",
        ),
        DOCS / "operations.md": (
            "preview is offline",
            "caller's grant ids",
            "client-independent mount facts",
            "helper validates the plan digest",
            "research subdirectories under a home are valid",
        ),
        DOCS / "architecture.md": (
            "previews are offline and shared preview projects caller-specific grant ids",
            "previews are offline",
            "private plan digests include full mount specs",
            "client-independent mount facts",
            "missing, malformed, tampered or digest-mismatched",
            "research subdirectories under a home are valid",
        ),
    }
    for path, phrases in expected.items():
        text = re.sub(
            r"\s+",
            " ",
            path.read_text(encoding="utf-8").lower(),
        )
        for phrase in phrases:
            assert phrase in text, f"{path.relative_to(REPO)} omits {phrase!r}"


def test_data_docs_cover_pending_approval_source_creation() -> None:
    expected = {
        README: (
            "only pending request approval may create a missing source",
            "data_source_create_v1",
            "no recursive parent",
            "bundle revision 8",
        ),
        DOCS / "slurm-managed-queues.md": (
            "admin approval of a pending data request is the only path that creates a missing source",
            "creates that single-level directory",
            "data_source_create_v1",
            "data_create_source",
            "bundle revision 8",
        ),
        DOCS / "operations.md": (
            "when the approved source directory is missing",
            "creates that single-level directory",
            "data_source_create_v1",
            "data_create_source",
            "bundle revision 8",
        ),
        DOCS / "configuration.md": (
            "pending-request approval creates that single-level directory",
            "data_source_create_v1",
            "data_create_source",
            "bundle revision 8",
        ),
        DOCS / "config-v2.md": (
            "only admin approval of a pending data request whose source directory is missing creates that single-level directory",
            "data_source_create_v1",
            "data_create_source",
            "bundle revision 8",
        ),
        DOCS / "architecture.md": (
            "only pending-request approval creates",
            "data_source_create_v1",
            "data_create_source",
            "bundle revision 8",
        ),
        DOCS / "troubleshooting.md": (
            "pending request approval may create a missing single-level source directory",
            "data_source_create_v1",
            "data_create_source",
            "bundle revision 8",
        ),
        SKILL: (
            "pending-request approval of a missing source directory creates that single-level directory",
            "data_source_create_v1",
            "data_create_source",
            "revision is 8",
        ),
    }
    for path, phrases in expected.items():
        text = re.sub(
            r"\s+",
            " ",
            path.read_text(encoding="utf-8").lower(),
        )
        for phrase in phrases:
            assert phrase in text, f"{path.relative_to(REPO)} omits {phrase!r}"


def test_docs_do_not_claim_raw_native_slurm_submission_for_shim() -> None:
    from compute_mcp.slurm_cli import _forbidden_command

    parser = build_shim_parser()
    subparsers = {}
    for action in parser._actions:
        if hasattr(action, "choices") and action.choices:
            subparsers = dict(action.choices)
            break
    assert set(subparsers) == {"sinfo", "squeue", "sacct"}
    for view in subparsers.values():
        options = {
            option
            for action in view._actions
            for option in action.option_strings
        }
        assert "--data-handle" not in options
    for command in ("sbatch", "srun", "salloc", "scancel", "scontrol", "sacctmgr"):
        assert _forbidden_command(["--target", "rosi", command]) == command

    for path in (
        README,
        DOCS / "slurm-managed-queues.md",
        DOCS / "operations.md",
        SKILL,
    ):
        text = path.read_text(encoding="utf-8")
        for line in text.splitlines():
            if "computeMCP-slurm" not in line:
                continue
            if "sbatch" not in line and "--data-handle" not in line:
                continue
            lower = line.lower()
            assert any(
                marker in lower
                for marker in (
                    "reject",
                    "read-only",
                    "no `--data-handle`",
                    "no data-handle",
                    "never",
                    "without raw",
                    "cannot",
                    "unsupported",
                )
            ), f"{path.relative_to(REPO)} claims shim submission support: {line}"


def test_skill_inlines_closed_schema_literals_bounds_and_safe_handle_rules() -> None:
    """SKILL.md states the enums/bounds its examples need instead of deferring."""
    import types
    import typing

    from compute_mcp.config import SESSION_CWD_MAX_BYTES
    from compute_mcp.placement import (
        MAX_PLACEMENT_HOSTLIST_GROUPS,
        MAX_PLACEMENT_HOSTLIST_NODES,
        PLACEMENT_OVERRIDE_KEYS,
    )

    def literal_values(model: type[Any], field: str) -> list[str]:
        node: object = model.model_fields[field].annotation
        while True:
            origin = typing.get_origin(node)
            if origin in (typing.Union, types.UnionType):
                node = next(
                    arg for arg in typing.get_args(node) if arg is not type(None)
                )
                continue
            if origin is typing.Annotated:
                node = typing.get_args(node)[0]
                continue
            break
        assert typing.get_origin(node) is typing.Literal, (model, field)
        return [str(value) for value in typing.get_args(node)]

    def bounds(model: type[Any], field: str) -> tuple[int, int]:
        schema = model.model_json_schema()["properties"][field]

        def walk(node: object) -> tuple[int | None, int | None]:
            if not isinstance(node, dict):
                return None, None
            low = node.get("minimum", node.get("ge"))
            high = node.get("maximum", node.get("le"))
            if isinstance(low, (int, float)) and isinstance(high, (int, float)):
                return int(low), int(high)
            for child in node.values():
                if isinstance(child, dict):
                    found = walk(child)
                    if found != (None, None):
                        return found
                elif isinstance(child, list):
                    for item in child:
                        found = walk(item)
                        if found != (None, None):
                            return found
            return None, None

        minimum, maximum = walk(schema)
        assert minimum is not None and maximum is not None, (model, field, schema)
        return minimum, maximum

    text = SKILL.read_text(encoding="utf-8")
    lower = re.sub(r"\s+", " ", text.lower())

    for literal in literal_values(mcp_schemas.DataRequestsListRequest, "status"):
        assert literal in lower, f"skill omits data request status {literal!r}"
    for model in (mcp_schemas.TestOverrides, mcp_schemas.DraftOverrides):
        for literal in literal_values(model, "mode"):
            assert literal in lower, f"skill omits override mode {literal!r}"
    for literal in literal_values(mcp_schemas.FileWriteRequest, "encoding"):
        assert literal in lower, f"skill omits file_write encoding {literal!r}"
    for literal in literal_values(mcp_schemas.PrivateJobStartRequest, "run_mode"):
        assert literal in lower, f"skill omits run_mode {literal!r}"

    for model, field in (
        (mcp_schemas.DataRequestsListRequest, "limit"),
        (mcp_schemas.DataListRequest, "limit"),
    ):
        minimum, maximum = bounds(model, field)
        assert f"{minimum}..{maximum}" in lower, (model, field)
    artifact_min, artifact_max = bounds(mcp_schemas.JobArtifactsRequest, "limit")
    assert f"{artifact_min}..{artifact_max}" in lower
    for model, field in (
        (mcp_schemas.JobWaitRequest, "timeout"),
        (mcp_schemas.SessionReadRequest, "wait"),
    ):
        _minimum, maximum = bounds(model, field)
        assert str(maximum) in lower, (model, field)
    assert str(SESSION_CWD_MAX_BYTES) in lower

    assert "clean_home" in mcp_schemas.PrivateJobStartRequest.model_fields
    assert "clean_home" in lower and "relative subdirectory" in lower
    assert re.search(
        r"duplicate handles.*?rejected.*?not deduplicated", lower
    ), "skill must state that duplicate data handles are rejected"
    assert "inside the same `overrides` object" in lower
    for key in PLACEMENT_OVERRIDE_KEYS:
        assert key in lower, f"skill omits placement key {key!r}"
        assert key in mcp_schemas.PreservedOverrides.model_fields, key
    assert "check the tool schema for types" not in lower

    # Context-anchored checks: a literal that appears in more than one place
    # must still be present in its own §5 row or controlling sentence, so a
    # partial deletion cannot hide behind another occurrence.
    tool_table = _skill_tool_table()

    def tool_row(tool: str) -> str:
        for line in tool_table.splitlines():
            if line.strip().startswith(f"| `{tool}("):
                return re.sub(r"\s+", " ", line).lower()
        raise AssertionError(f"§5 tool table omits row for {tool}")

    upload_tree_row = tool_row("computeMCP_file_upload_tree")
    assert 'include=["*.py"]' in upload_tree_row, upload_tree_row
    assert 'exclude=["build/*"]' in upload_tree_row, upload_tree_row
    assert "list" in upload_tree_row and "fnmatch glob" in upload_tree_row
    assert "`overwrite` default true" in upload_tree_row
    assert "`skip_existing` default false" in upload_tree_row
    assert "`max_files` default 0" in upload_tree_row
    # The §2 bullet carries the same array example and list-type rule.
    section_two = text[text.index("## 2.") : text.index("## 3.")]
    assert 'include=["*.py"], exclude=["build/*"]' in section_two
    assert "lists** of fnmatch glob strings" in re.sub(r"\s+", " ", section_two)

    data_requests_row = tool_row("computeMCP_data_requests")
    for literal in literal_values(mcp_schemas.DataRequestsListRequest, "status"):
        assert literal in data_requests_row, (literal, data_requests_row)
    data_list_row = tool_row("computeMCP_data_list")
    for model, tool, row_text in (
        (mcp_schemas.DataRequestsListRequest, "computeMCP_data_requests", data_requests_row),
        (mcp_schemas.DataListRequest, "computeMCP_data_list", data_list_row),
    ):
        minimum, maximum = bounds(model, "limit")
        assert f"{minimum}..{maximum}" in row_text, (tool, minimum, maximum)
        assert "default 50" in row_text, tool

    override_modes = re.search(r"`mode` in \{([^}]*)\}", lower)
    assert override_modes is not None, "skill omits anchored override mode set"
    anchored_modes = {
        value.strip() for value in override_modes.group(1).split(",")
    }
    for model in (mcp_schemas.TestOverrides, mcp_schemas.DraftOverrides):
        for literal in literal_values(model, "mode"):
            assert literal in anchored_modes, (model, literal, anchored_modes)

    preview_row = tool_row("computeMCP_job_preview")
    assert "`run_mode` is `interactive` or `headless`" in preview_row, preview_row
    for literal in literal_values(mcp_schemas.PrivateJobStartRequest, "run_mode"):
        assert literal in preview_row

    job_artifacts_row = tool_row("computeMCP_job_artifacts")
    assert "`limit` 1..100 (default 50)" in job_artifacts_row, job_artifacts_row
    artifacts_section = text[
        text.index("### Headless output") : text.index("## 4.")
    ]
    assert "limit\n  is 1..100 (default 50)" in artifacts_section or (
        "1..100 (default 50)" in artifacts_section
    )

    for model, field, tool in (
        (mcp_schemas.SessionReadRequest, "wait", "computeMCP_session_read"),
        (mcp_schemas.JobWaitRequest, "timeout", "computeMCP_job_wait"),
    ):
        minimum, maximum = bounds(model, field)
        row_text = tool_row(tool)
        assert f"{minimum}..{maximum}" in row_text, (tool, minimum, maximum)
    assert "default 0" in tool_row("computeMCP_session_read")
    assert "default 30" in tool_row("computeMCP_job_wait")
    assert "1..1000" in tool_row("computeMCP_session_create")
    assert "1–1000" in tool_row("computeMCP_session_resize")
    assert "default 160×50" in tool_row("computeMCP_session_create")
    assert "`encoding` is `utf-8` (default)" in tool_row("computeMCP_file_write")

    placement_section = lower[
        lower.index("placement keys") : lower.index("use a granted **locked preset**")
    ]
    assert f"<={MAX_PLACEMENT_HOSTLIST_GROUPS} hostlist groups" in placement_section
    assert f"{MAX_PLACEMENT_HOSTLIST_NODES} expanded nodes" in placement_section
    assert "`exclude` cannot combine with `nodelist`" in placement_section

    assert "`parents` default false" in tool_row("computeMCP_file_upload")
    upload_tree_row = tool_row("computeMCP_file_upload_tree")
    assert "`exclude` wins when both match" in upload_tree_row
    assert "`uploaded`, `skipped` and `failed`" in upload_tree_row
    assert "missing local parent directories are created automatically" in tool_row(
        "computeMCP_file_download"
    )
    section_three = lower[
        lower.index("## 3.") : lower.index("## 4.")
    ]
    assert "omitted `nodes` defaults to 1 node" in section_three
    assert "`bash_env`/shell-init" in section_three
    assert "bare draft id string (which resolves to the current latest revision)" in lower

    logs_row = tool_row("computeMCP_job_logs")
    assert "`stdout_truncated`/`stderr_truncated`" in logs_row
    assert "`stdout_present`/`stderr_present`" in logs_row
    assert "`stdout_offset`/`stderr_offset`" in logs_row
    assert "`stdout_next_offset`/`stderr_next_offset`" in logs_row
    assert "`stdout_size`/`stderr_size`" in logs_row
    assert "`stdout_eof`/`stderr_eof`" in logs_row
    assert "`stdout_complete`/`stderr_complete`" in logs_row
    assert "defaults to 32768 bytes" in logs_row
    assert "up to 1024 raw bytes" in logs_row
    assert "`version`, `job_id`, `slurm_job_id`, `exit_code`, `state`" in logs_row
    assert (
        "paged log and artifact results are null when malformed or id-mismatched, "
        "while the legacy tail copies result fields without the id check" in logs_row
    )
    assert "`scheduler_<state>`" in tool_row("computeMCP_job_status")
    section_one = lower[lower.index("## 1.") : lower.index("## 2.")]
    assert "`usage.target.remaining`" in section_one
    assert "`target_suspended`" in section_one
    assert "full rows omit compact `remaining_jobs` and `connected`" in section_one
    section_two = lower[lower.index("## 2.") : lower.index("## 3.")]
    assert "u+fffd" in section_two
    assert "a codepoint larger than `max_bytes` returns whole on the next read" in section_two
    assert "tcsh/csh use `$status`" in section_two
    section_three = lower[lower.index("## 3.") : lower.index("## 4.")]
    assert "a saved capabilities or status snapshot is not authorization" in section_three
    assert (
        "shared jobless access with selected data needs a prior selection/attach"
        in section_three
    )
    assert (
        "using, attaching to, previewing or reusing an existing shared job requires "
        "only `shared-use` and the environment grant" in section_three
    )
    assert "without `shared-create`, do not attempt creation" in section_three
    assert (
        "reload rotating provisioning, hooks, renderer or deployment identity"
        in section_three
    )
    assert "shared jobs consume no private client slot" in section_three
    refusals = section_three[
        section_three.index("refusals:") : section_three.index("hidden/absent names")
    ]
    assert "over-cap queue bounds return 422 `plan_invalid` without clamping" in refusals
    for code in ("pool_quota_exceeded", "partition_quota_exceeded", "client_quota_exceeded"):
        assert code in refusals, code
    assert "stub preview/start returns 403 `operation_denied` even with an environment" in refusals
    assert "stub test/validation with an environment returns 422 `plan_invalid`" in refusals
    section_six = lower[lower.index("## 6.") :]
    for component in (".ssh", ".netrc", "known_hosts", "id_rsa", "tokens.toml", ".terok", ".computemcp"):
        assert f"`{component}`" in section_six, component
    assert "single-use" in section_six
    assert "never an mcp argument" in section_six
    assert "one host fingerprint out of band" in section_six
    assert "400 `invalid_request` with message `invalid cursor`" in lower

    assert "`status` requires the physical target name, not a preset alias" in section_one
    assert "invent job ids such as `job-...` literals" in section_one
    assert "require it to report exit status 0 before closing the session" in section_two
    assert (
        "walltime resolves in order: request `walltime`, then local environment "
        "`walltime`, then queue `default-time`" in section_three
    )
    assert "pool caps sum usage across all queues in the pool" in section_three
    assert "client `resource_limits` sum the client's jobs across that pool" in section_three
    assert (
        "start/reuse of a mismatched or rotated shared profile returns "
        "`shared_profile_conflict`" in section_three
    )
    assert "only an operator may replace or stop an active shared job" in section_three
    assert (
        "revocation does not recalculate a running shared job's frozen `ro`/`rw` mode"
        in section_three
    )
    assert (
        "job metadata `data_mounts[]` carries effective `access` (`ro`/`rw`) and a "
        "`grant_id` per entry" in section_three
    )
    assert "describe the shared preview and start calls instead of emitting them" in section_three
    section_five = lower[lower.index("## 5.") : lower.index("## 6.")]
    assert (
        "use the cross-client admin tools only when the user explicitly asks "
        "about that other client" in section_five
    )
    assert "no computemcp call is possible while the bridge is unconfigured" in section_six

    # Part A readability / Part B new facts, context-anchored.
    assert "`stream=\"both\"` applies the same offset to both streams" in logs_row
    assert (
        "`gpu-proportional` is the gpu-share mode and `cpu-proportional` is the "
        "cpu-share mode" in section_three
    )
    assert "default_environment_not_granted" in section_three
    assert "with message `default environment is not permitted`" in section_three
    assert "stub: true" in section_three and "discovery_only: true" in section_three
    assert "reasons" in section_three and "stub_not_runnable" in section_three
    section_four = lower[lower.index("## 4.") : lower.index("## 5.")]
    job_test_section = section_four[
        section_four.index("`job_test` is scheduler test_only") :
    ]
    assert (
        "with a closed or never-opened route the deployed-capability check fails "
        "and returns status `unsupported` with `unsupported_capability`"
        in job_test_section
    )
    assert (
        "if transport fails at dispatch time, the result status is `inconclusive`: "
        "a raised transport exception yields a `transport_unavailable` diagnostic, "
        "while a transport `route_not_connected` result is not in the known "
        "diagnostic-code set and may leave the diagnostics list empty"
        in job_test_section
    )
    assert (
        "returns 403 `operation_denied` with message `default environment is not "
        "permitted`" in section_three
    )
    assert "the refusal envelope carries only `code`, `message` and optional `retry_after`" in section_three
    assert "`default_environment_not_granted` separately" in section_three
    assert "no fallback to another environment or queue" in section_three
    preset_section = section_three[
        section_three.index("use a granted **locked preset**") : section_three.index(
            "check preview charges"
        )
    ]
    assert "slurm_capabilities.presets.<alias>.locks" in preset_section
    assert "lock_paths" in preset_section
    assert "never the pinned or supplied value" in preset_section
    assert "direct jobs and all aliases compete for the same physical target" in preset_section
    assert "preset_quota_exceeded" in preset_section
    step5 = section_three[
        section_three.index("5. for shared jobs") : section_three.index(
            "never add a data mount"
        )
    ]
    assert "for shared previews, `data_mounts[]` reports each mount's effective mode" in step5
    assert "`rw` only if every audience participant has `rw`, otherwise `ro`" in step5
    assert (
        "a non-admin caller sees only its own `grant_id` per entry and never "
        "another client's grant identity" in step5
    )
    assert "an admin projection bypasses that substitution" in step5
