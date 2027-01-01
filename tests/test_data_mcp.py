# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""MCP data-directory tools and job data_handles boundary tests."""

from __future__ import annotations

import inspect
import json
from typing import TypeGuard

import pytest

from compute_mcp import mcp_server
from compute_mcp.mcp_server import GatewayRequestError, build_server

DREQ = "dreq_" + "a" * 16
DGRANT = "dgrant_" + "g" * 16
DATA_A = "data_" + "a" * 16
DATA_B = "data_" + "b" * 16

DATA_TOOLS = (
    "computeMCP_data_request",
    "computeMCP_data_requests",
    "computeMCP_data_request_status",
    "computeMCP_data_request_cancel",
    "computeMCP_data_list",
    "computeMCP_data_resolve",
    "computeMCP_data_release",
)


class RecordingClient:
    """Capture gateway requests and return canned structured responses."""

    def __init__(
        self,
        response: dict[str, object] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.response = response if response is not None else {"ok": True}
        self.error = error
        self.calls: list[tuple[str, str, object, object, object]] = []

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: object = None,
        params: object = None,
        timeout: object = None,
    ) -> dict[str, object]:
        self.calls.append((method, path, json, params, timeout))
        if self.error is not None:
            raise self.error
        return self.response


def _content(result: object) -> object:
    content = getattr(result, "content")
    return json.loads(content[0].text)


def _is_str_key_dict(value: object) -> TypeGuard[dict[str, object]]:
    return isinstance(value, dict)


def _error_payload(text: str) -> dict[str, object]:
    start = text.find("{")
    assert start >= 0, text
    decoded: object = json.JSONDecoder().raw_decode(text[start:])[0]
    assert _is_str_key_dict(decoded), text
    return decoded


async def _schema_map() -> dict[str, dict[str, object]]:
    server = build_server(None)
    schemas: dict[str, dict[str, object]] = {}
    for tool in await server.list_tools():
        raw: object = tool.input_schema
        assert _is_str_key_dict(raw), tool.name
        schemas[tool.name] = raw
    return schemas


async def test_data_tools_registered_with_closed_schemas() -> None:
    schemas = await _schema_map()
    assert set(DATA_TOOLS) <= set(schemas)
    expected = {
        "computeMCP_data_request": (
            {"target", "path", "access", "reason"},
            {"label", "request_id"},
        ),
        "computeMCP_data_requests": (
            set(),
            {"target", "status", "cursor", "limit"},
        ),
        "computeMCP_data_request_status": ({"request_id"}, set()),
        "computeMCP_data_request_cancel": (
            {"request_id"},
            {"reason"},
        ),
        "computeMCP_data_list": (
            {"target"},
            {"path", "cursor", "limit"},
        ),
        "computeMCP_data_resolve": (
            {"target", "path", "access"},
            set(),
        ),
        "computeMCP_data_release": ({"grant_id"}, {"reason"}),
    }
    for name, (required, optional) in expected.items():
        schema = schemas[name]
        assert schema.get("additionalProperties") is False, name
        properties = schema.get("properties")
        assert _is_str_key_dict(properties), name
        assert set(properties) == required | optional, name
        assert set(schema.get("required") or []) == required, name

    request_props = schemas["computeMCP_data_request"]["properties"]
    assert _is_str_key_dict(request_props)
    access_schema = request_props["access"]
    assert _is_str_key_dict(access_schema)
    assert access_schema.get("enum") == ["ro", "rw"]
    assert access_schema.get("default") is None or "default" not in access_schema

    resolve_props = schemas["computeMCP_data_resolve"]["properties"]
    assert _is_str_key_dict(resolve_props)
    resolve_access = resolve_props["access"]
    assert _is_str_key_dict(resolve_access)
    assert resolve_access.get("enum") == ["ro", "rw"]

    for name in ("computeMCP_data_requests", "computeMCP_data_list"):
        limit_schema = schemas[name]["properties"]["limit"]
        assert _is_str_key_dict(limit_schema)
        variants = limit_schema.get("anyOf")
        assert isinstance(variants, list)
        integer = next(
            item
            for item in variants
            if isinstance(item, dict) and item.get("type") == "integer"
        )
        assert integer.get("minimum") == 1
        assert integer.get("maximum") == 200

    status_schema = schemas["computeMCP_data_requests"]["properties"]["status"]
    assert _is_str_key_dict(status_schema)
    assert status_schema.get("default") == "pending"
    assert status_schema.get("enum") == [
        "pending",
        "approved",
        "denied",
        "cancelled",
        "all",
    ]

    for name in ("computeMCP_job_start", "computeMCP_job_preview"):
        schema = schemas[name]
        assert schema.get("additionalProperties") is False, name
        properties = schema.get("properties")
        assert _is_str_key_dict(properties)
        assert "data_handles" in properties
        handle_schema = properties["data_handles"]
        assert _is_str_key_dict(handle_schema)
        assert handle_schema.get("default") is None


async def test_job_tool_signatures_advertise_data_handles_for_sdk_calls() -> None:
    server = build_server(None)
    for name in ("computeMCP_job_start", "computeMCP_job_preview"):
        tool = server._tool_manager.get_tool(name)
        assert tool is not None, name
        parameters = inspect.signature(tool.fn).parameters
        assert "data_handles" in parameters, name
        assert parameters["data_handles"].default is None, name
        assert "data_handles" in tool.fn_metadata.arg_model.model_fields, name
        raw_schema: object = tool.parameters
        assert _is_str_key_dict(raw_schema), name
        properties = raw_schema.get("properties")
        assert _is_str_key_dict(properties), name
        assert "data_handles" in properties, name
        assert raw_schema.get("additionalProperties") is False, name
        parsed = tool.fn_metadata.arg_model.model_validate(
            {"target": "jupiter", "data_handles": [DATA_A]}
        )
        assert parsed.data_handles == [DATA_A], name


async def test_data_tool_descriptions_document_results_and_limits() -> None:
    server = build_server(None)
    tools = {tool.name: tool for tool in await server.list_tools()}
    for name in DATA_TOOLS:
        description = tools[name].description or ""
        assert description, name
    assert "pending" in tools["computeMCP_data_request"].description
    assert "idempotency" in tools["computeMCP_data_request"].description
    assert "items" in tools["computeMCP_data_requests"].description
    assert "next_cursor" in tools["computeMCP_data_list"].description
    assert "matched" in tools["computeMCP_data_resolve"].description
    assert "affected" in tools["computeMCP_data_release"].description


async def test_data_tool_http_contract_and_structured_responses() -> None:
    response = {
        "request_id": DREQ,
        "state": "pending",
        "nested": {"items": [1, 2]},
    }
    client = RecordingClient(response)
    server = build_server(client)

    result = await server.call_tool(
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/project/plasma/input",
            "access": "rw",
            "reason": "campaign inputs",
            "label": "inputs",
            "request_id": "campaign42-input-request",
        },
    )
    assert _content(result) == response
    assert client.calls[-1] == (
        "POST",
        "/v1/data/requests",
        {
            "target": "jupiter",
            "path": "/project/plasma/input",
            "access": "rw",
            "reason": "campaign inputs",
            "label": "inputs",
            "request_id": "campaign42-input-request",
        },
        None,
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/project/plasma/input",
            "access": "ro",
            "reason": "read only",
        },
    )
    assert client.calls[-1] == (
        "POST",
        "/v1/data/requests",
        {
            "target": "jupiter",
            "path": "/project/plasma/input",
            "access": "ro",
            "reason": "read only",
        },
        None,
        None,
    )

    client.calls.clear()
    await server.call_tool("computeMCP_data_requests", {})
    assert client.calls[-1] == (
        "GET",
        "/v1/data/requests",
        None,
        {"status": "pending"},
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_requests",
        {
            "target": "jupiter",
            "status": "approved",
            "cursor": "next-page",
            "limit": 200,
        },
    )
    assert client.calls[-1] == (
        "GET",
        "/v1/data/requests",
        None,
        {
            "status": "approved",
            "target": "jupiter",
            "cursor": "next-page",
            "limit": 200,
        },
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_request_status", {"request_id": DREQ}
    )
    assert client.calls[-1] == (
        "GET",
        f"/v1/data/requests/{DREQ}",
        None,
        None,
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_request_cancel",
        {"request_id": DREQ, "reason": "no longer needed"},
    )
    assert client.calls[-1] == (
        "POST",
        f"/v1/data/requests/{DREQ}/cancel",
        {"reason": "no longer needed"},
        None,
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_request_cancel", {"request_id": DREQ}
    )
    assert client.calls[-1] == (
        "POST",
        f"/v1/data/requests/{DREQ}/cancel",
        {},
        None,
        None,
    )

    client.calls.clear()
    await server.call_tool("computeMCP_data_list", {"target": "jupiter"})
    assert client.calls[-1] == (
        "GET",
        "/v1/data/resources",
        None,
        {"target": "jupiter"},
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_list",
        {
            "target": "jupiter",
            "path": "/project/plasma/input",
            "cursor": "c1",
            "limit": 50,
        },
    )
    assert client.calls[-1] == (
        "GET",
        "/v1/data/resources",
        None,
        {
            "target": "jupiter",
            "path": "/project/plasma/input",
            "cursor": "c1",
            "limit": 50,
        },
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_resolve",
        {
            "target": "jupiter",
            "path": "/project/plasma/input/density.h5",
            "access": "ro",
        },
    )
    assert client.calls[-1] == (
        "POST",
        "/v1/data/resolve",
        {
            "target": "jupiter",
            "path": "/project/plasma/input/density.h5",
            "access": "ro",
        },
        None,
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_release",
        {"grant_id": DGRANT, "reason": "campaign finished"},
    )
    assert client.calls[-1] == (
        "POST",
        f"/v1/data/grants/{DGRANT}/revoke",
        {"reason": "campaign finished"},
        None,
        None,
    )

    client.calls.clear()
    await server.call_tool(
        "computeMCP_data_release", {"grant_id": DGRANT}
    )
    assert client.calls[-1] == (
        "POST",
        f"/v1/data/grants/{DGRANT}/revoke",
        {},
        None,
        None,
    )


async def test_data_tool_gateway_error_mapping() -> None:
    client = RecordingClient(
        error=GatewayRequestError(
            "GET",
            f"/v1/data/requests/{DREQ}",
            404,
            json.dumps(
                {
                    "code": "data_not_found",
                    "message": "data request not found",
                    "reason": "unknown_id",
                    "correlation_id": "corr-1",
                }
            ),
        )
    )
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_data_request_status", {"request_id": DREQ}
        )
    payload = _error_payload(str(excinfo.value))
    assert payload["code"] == "data_not_found"
    assert payload["message"] == "data request not found"
    assert payload["reason"] == "unknown_id"
    assert payload["correlation_id"] == "corr-1"

    client.error = RuntimeError("connection lost")
    with pytest.raises(Exception) as excinfo:
        await server.call_tool("computeMCP_data_list", {"target": "jupiter"})
    payload = _error_payload(str(excinfo.value))
    assert payload["code"] == "gateway_unavailable"


_INVALID_DATA_CASES: tuple[tuple[str, dict[str, object], str], ...] = (
    (
        "computeMCP_data_request",
        {"target": "jupiter", "path": "/p", "access": "ro"},
        "reason",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": 7,
            "access": "ro",
            "reason": "r",
        },
        "path",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/p",
            "access": "write",
            "reason": "r",
        },
        "access",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "bad target",
            "path": "/p",
            "access": "ro",
            "reason": "r",
        },
        "target",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/" + "a" * 1024,
            "access": "ro",
            "reason": "r",
        },
        "path",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/p\x00bad",
            "access": "ro",
            "reason": "r",
        },
        "path",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/p",
            "access": "ro",
            "reason": "",
        },
        "reason",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/p",
            "access": "ro",
            "reason": "r" * 2001,
        },
        "reason",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/p",
            "access": "ro",
            "reason": "r",
            "label": "l" * 129,
        },
        "label",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/p",
            "access": "ro",
            "reason": "r",
            "request_id": "k" * 129,
        },
        "request_id",
    ),
    (
        "computeMCP_data_request",
        {
            "target": "jupiter",
            "path": "/p",
            "access": "ro",
            "reason": "r",
            "extra": 1,
        },
        "extra",
    ),
    (
        "computeMCP_data_requests",
        {"limit": 0},
        "limit",
    ),
    (
        "computeMCP_data_requests",
        {"limit": 201},
        "limit",
    ),
    (
        "computeMCP_data_requests",
        {"limit": "10"},
        "limit",
    ),
    (
        "computeMCP_data_requests",
        {"status": "bogus"},
        "status",
    ),
    (
        "computeMCP_data_requests",
        {"unknown": True},
        "unknown",
    ),
    (
        "computeMCP_data_request_status",
        {"request_id": "request-1"},
        "request_id",
    ),
    (
        "computeMCP_data_request_status",
        {"request_id": DREQ, "extra": 1},
        "extra",
    ),
    (
        "computeMCP_data_request_cancel",
        {"request_id": DREQ, "reason": 3},
        "reason",
    ),
    (
        "computeMCP_data_request_cancel",
        {"request_id": "data_" + "a" * 16},
        "request_id",
    ),
    (
        "computeMCP_data_list",
        {"target": "jupiter", "limit": 201},
        "limit",
    ),
    (
        "computeMCP_data_list",
        {"target": "jupiter", "path": 5},
        "path",
    ),
    (
        "computeMCP_data_list",
        {"path": "/p"},
        "target",
    ),
    (
        "computeMCP_data_resolve",
        {"target": "jupiter", "path": "/p", "access": "admin"},
        "access",
    ),
    (
        "computeMCP_data_resolve",
        {"target": "jupiter", "access": "ro"},
        "path",
    ),
    (
        "computeMCP_data_release",
        {"grant_id": DATA_A, "reason": "r"},
        "grant_id",
    ),
    (
        "computeMCP_data_release",
        {"reason": "r"},
        "grant_id",
    ),
    (
        "computeMCP_data_release",
        {"grant_id": DGRANT, "extra": 1},
        "extra",
    ),
)


@pytest.mark.parametrize(
    ("tool", "arguments", "expected_field"), _INVALID_DATA_CASES
)
async def test_data_tool_argument_validation(
    tool: str, arguments: dict[str, object], expected_field: str
) -> None:
    client = RecordingClient()
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(tool, arguments)
    text = str(excinfo.value)
    if "invalid request for " in text:
        payload = _error_payload(text)
        assert payload.get("code") == "invalid_request", (tool, payload)
        message = payload.get("message")
        assert isinstance(message, str)
        assert message.startswith(f"invalid request for {tool}:"), message
        assert expected_field in message, (tool, message)
    else:
        # The MCP SDK signature model rejects missing required fields and
        # wrong primitive types before the authoritative handler boundary.
        assert "validation error" in text, (tool, text)
        assert expected_field in text, (tool, text)
    assert client.calls == []


def _recording_plan_builder() -> tuple[object, list[dict[str, object]]]:
    calls: list[dict[str, object]] = []

    def fake_build_plan_body(
        *,
        overrides: object = None,
        root_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        clean_home: str | None = None,
        queue: str | None = None,
        environment: str | None = None,
        walltime: str | None = None,
        request_id: str | None = None,
        kind: str | None = None,
        run_mode: str | None = None,
        command: object = None,
        env: object = None,
        cwd: str | None = None,
        workspace: object = None,
        supplied: object = None,
        preserve_overrides: bool = False,
        data_handles: list[str] | None = None,
    ) -> dict[str, object] | None:
        calls.append(
            {
                "overrides": overrides,
                "root_mode": root_mode,
                "prepared_sandbox": prepared_sandbox,
                "clean_home": clean_home,
                "queue": queue,
                "environment": environment,
                "walltime": walltime,
                "request_id": request_id,
                "kind": kind,
                "run_mode": run_mode,
                "command": command,
                "env": env,
                "cwd": cwd,
                "workspace": workspace,
                "supplied": supplied,
                "preserve_overrides": preserve_overrides,
                "data_handles": data_handles,
            }
        )
        body: dict[str, object] = {}
        for key in (
            "root_mode",
            "prepared_sandbox",
            "clean_home",
            "queue",
            "environment",
            "walltime",
            "request_id",
            "run_mode",
            "command",
            "cwd",
            "workspace",
        ):
            value = {
                "root_mode": root_mode,
                "prepared_sandbox": prepared_sandbox,
                "clean_home": clean_home,
                "queue": queue,
                "environment": environment,
                "walltime": walltime,
                "request_id": request_id,
                "run_mode": run_mode,
                "command": command,
                "cwd": cwd,
                "workspace": workspace,
            }[key]
            if value is not None:
                body[key] = value
        if kind is not None and kind != "private":
            body["kind"] = kind
        if data_handles:
            body["data_handles"] = list(data_handles)
        return body or None

    return fake_build_plan_body, calls


async def test_job_start_and_preview_forward_normalized_data_handles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    builder, plan_calls = _recording_plan_builder()
    monkeypatch.setattr(mcp_server, "build_plan_body", builder)
    reversed_handles = [DATA_B, DATA_A]
    sorted_handles = [DATA_A, DATA_B]

    shared_response = {
        "name": "jupiter",
        "state": "connected",
        "job": {"job_id": "S1", "state": "pending"},
    }
    cases = (
        (
            "computeMCP_job_start",
            {
                "target": "jupiter",
                "kind": "private",
                "data_handles": reversed_handles,
            },
            "POST",
            "/v1/targets/jupiter/sbatch",
            shared_response,
        ),
        (
            "computeMCP_job_start",
            {
                "target": "jupiter",
                "kind": "private",
                "run_mode": "headless",
                "command": ["python3", "analysis.py"],
                "cwd": "/scratch/widera/campaign42",
                "data_handles": reversed_handles,
            },
            "POST",
            "/v1/targets/jupiter/sbatch",
            shared_response,
        ),
        (
            "computeMCP_job_start",
            {
                "target": "jupiter",
                "kind": "shared",
                "data_handles": reversed_handles,
            },
            "POST",
            "/v1/targets/jupiter/shared",
            shared_response,
        ),
        (
            "computeMCP_job_preview",
            {
                "target": "jupiter",
                "kind": "private",
                "data_handles": reversed_handles,
            },
            "POST",
            "/v1/targets/jupiter/preview",
            {"planned": {"plan": {}}},
        ),
        (
            "computeMCP_job_preview",
            {
                "target": "jupiter",
                "kind": "private",
                "run_mode": "headless",
                "command": "python3 analysis.py",
                "cwd": "/scratch/widera/campaign42",
                "data_handles": reversed_handles,
            },
            "POST",
            "/v1/targets/jupiter/preview",
            {"planned": {"plan": {}}},
        ),
        (
            "computeMCP_job_preview",
            {
                "target": "jupiter",
                "kind": "shared",
                "data_handles": reversed_handles,
            },
            "POST",
            "/v1/targets/jupiter/preview",
            {"planned": {"plan": {}}},
        ),
    )
    for tool, arguments, method, path, response in cases:
        client = RecordingClient(response)
        server = build_server(client)
        plan_calls.clear()
        await server.call_tool(tool, arguments)
        assert len(plan_calls) == 1, tool
        assert plan_calls[0]["data_handles"] == sorted_handles, tool
        assert len(client.calls) == 1, tool
        called_method, called_path, body, _, _ = client.calls[0]
        assert (called_method, called_path) == (method, path), tool
        assert isinstance(body, dict), tool
        assert body.get("data_handles") == sorted_handles, tool


@pytest.mark.parametrize(
    ("tool", "kind"),
    (
        ("computeMCP_job_start", "private"),
        ("computeMCP_job_start", "shared"),
        ("computeMCP_job_preview", "private"),
        ("computeMCP_job_preview", "shared"),
    ),
)
async def test_job_data_handles_empty_and_null_select_nothing(
    monkeypatch: pytest.MonkeyPatch, tool: str, kind: str
) -> None:
    builder, plan_calls = _recording_plan_builder()
    monkeypatch.setattr(mcp_server, "build_plan_body", builder)
    for extra in ({}, {"data_handles": None}, {"data_handles": []}):
        client = RecordingClient(
            {
                "name": "jupiter",
                "state": "connected",
                "job": {"job_id": "S1", "state": "pending"},
                "planned": {"plan": {}},
            }
        )
        server = build_server(client)
        plan_calls.clear()
        await server.call_tool(
            tool, {"target": "jupiter", "kind": kind, **extra}
        )
        assert plan_calls[0]["data_handles"] is None, (tool, kind, extra)
        body = client.calls[0][2]
        if isinstance(body, dict):
            assert "data_handles" not in body, (tool, kind, extra)
        else:
            assert body is None, (tool, kind, extra)


def _valid_handles(count: int) -> list[str]:
    return [f"data_{index:016x}" for index in range(count)]


_INVALID_HANDLES: tuple[object, ...] = (
    "data_" + "a" * 16,
    [DATA_A, DATA_A],
    [""],
    ["not-a-handle"],
    ["dreq_" + "a" * 16],
    [DATA_A, 5],
    _valid_handles(33),
)


@pytest.mark.parametrize("tool", ("computeMCP_job_start", "computeMCP_job_preview"))
@pytest.mark.parametrize("kind", ("private", "shared"))
@pytest.mark.parametrize("handles", _INVALID_HANDLES)
async def test_job_data_handles_reject_invalid_values(
    tool: str, kind: str, handles: object
) -> None:
    client = RecordingClient()
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            tool,
            {
                "target": "jupiter",
                "kind": kind,
                "data_handles": handles,
            },
        )
    text = str(excinfo.value)
    if "invalid request for " in text:
        payload = _error_payload(text)
        assert payload.get("code") == "invalid_request", (
            tool,
            kind,
            handles,
            payload,
        )
        assert "data_handles" in str(payload.get("message", ""))
    else:
        # The MCP SDK signature model rejects non-list/non-string values
        # before the authoritative closed model boundary runs.
        assert "validation error" in text, (tool, kind, handles, text)
        assert "data_handles" in text, (tool, kind, handles, text)
    assert client.calls == []


async def test_job_start_with_handles_uses_real_builder_body() -> None:
    client = RecordingClient({"job_id": "J1", "state": "pending"})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "jupiter",
            "kind": "private",
            "queue": "gpu",
            "data_handles": [DATA_B, DATA_A],
        },
    )
    method, path, body, _, _ = client.calls[-1]
    assert (method, path) == ("POST", "/v1/targets/jupiter/sbatch")
    assert isinstance(body, dict)
    assert body.get("data_handles") == [DATA_A, DATA_B]
    assert body.get("queue") == "gpu"
    assert "mount" not in body and "mounts" not in body
