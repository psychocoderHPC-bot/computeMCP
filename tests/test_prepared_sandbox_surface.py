# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Surface tests for the per-job ``prepared_sandbox`` flag (T5 layer)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from compute_mcp import control as control_mod
from compute_mcp import gateway as gateway_mod
from compute_mcp import jobs as jobcore
from compute_mcp import slurm_cli
from compute_mcp.gateway import (
    POLICY_STATUS_CODES,
    Gateway,
    _policy_status,
    _public_job,
)
from compute_mcp.schemas.gateway import (
    PreviewRequest,
    TargetSbatchRequest,
    TargetSharedRequest,
)
from compute_mcp.schemas.mcp import (
    JobPreviewRequest,
    JobStartRequest,
    PrivateJobPreviewRequest,
    PrivateJobStartRequest,
)
from compute_mcp.slurm_cli import InterfaceError
from compute_mcp.slurm_policy import PolicyError
from compute_mcp.control import build_parser as build_control_parser
from test_gateway_v2 import auth, http_client, open_gateway


def _validation_error(model, payload):
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(payload)
    return excinfo.value


# -- gateway HTTP schemas ----------------------------------------------------


def test_gateway_request_schemas_accept_prepared_sandbox() -> None:
    sbatch = TargetSbatchRequest.model_validate({"prepared_sandbox": True})
    assert sbatch.prepared_sandbox is True
    assert TargetSbatchRequest.model_validate({}).prepared_sandbox is None
    preview = PreviewRequest.model_validate({"prepared_sandbox": False})
    assert preview.prepared_sandbox is False
    assert "prepared_sandbox" not in PreviewRequest.model_validate(
        {}
    ).model_dump(exclude_unset=True)

    _validation_error(TargetSbatchRequest, {"prepared_sandbox": "true"})
    _validation_error(PreviewRequest, {"prepared_sandbox": 1})
    _validation_error(TargetSharedRequest, {"prepared_sandbox": True})

    shared_true = _validation_error(
        PreviewRequest, {"kind": "shared", "prepared_sandbox": True}
    )
    assert "prepared_sandbox is only permitted for private jobs" in str(
        shared_true
    )
    _validation_error(
        PreviewRequest, {"kind": "shared", "prepared_sandbox": False}
    )


# -- MCP boundary models -----------------------------------------------------


def test_mcp_request_models_private_shared_and_non_bool() -> None:
    start = JobStartRequest.model_validate(
        {"target": "rosi", "prepared_sandbox": True}
    )
    assert isinstance(start.root, PrivateJobStartRequest)
    assert start.root.prepared_sandbox is True
    assert start.prepared_sandbox is True
    assert start.model_dump(exclude_unset=True) == {
        "target": "rosi",
        "prepared_sandbox": True,
    }

    preview = JobPreviewRequest.model_validate(
        {"target": "rosi", "prepared_sandbox": None}
    )
    assert isinstance(preview.root, PrivateJobPreviewRequest)
    assert preview.prepared_sandbox is None
    assert preview.model_dump(exclude_unset=True) == {
        "target": "rosi",
        "prepared_sandbox": None,
    }
    assert PrivateJobPreviewRequest.model_validate(
        {"target": "rosi", "prepared_sandbox": False}
    ).prepared_sandbox is False
    assert JobPreviewRequest.model_validate(
        {"target": "rosi"}
    ).prepared_sandbox is None

    _validation_error(
        JobStartRequest, {"target": "rosi", "prepared_sandbox": "true"}
    )
    _validation_error(
        JobStartRequest, {"target": "rosi", "prepared_sandbox": 1}
    )
    _validation_error(
        JobPreviewRequest, {"target": "rosi", "prepared_sandbox": "yes"}
    )
    _validation_error(
        JobStartRequest,
        {"target": "rosi", "kind": "shared", "prepared_sandbox": True},
    )
    _validation_error(
        JobStartRequest,
        {"target": "rosi", "kind": "shared", "prepared_sandbox": False},
    )
    _validation_error(
        JobPreviewRequest,
        {"target": "rosi", "kind": "shared", "prepared_sandbox": True},
    )


# -- CLI body builder and command parser ------------------------------------


def test_build_plan_body_prepared_sandbox_emit_and_validation() -> None:
    assert slurm_cli.build_plan_body(prepared_sandbox=True) == {
        "prepared_sandbox": True
    }
    assert slurm_cli.build_plan_body(prepared_sandbox=False) == {
        "prepared_sandbox": False
    }
    assert slurm_cli.build_plan_body(prepared_sandbox=None) is None
    assert slurm_cli.build_plan_body() is None
    assert slurm_cli.build_plan_body(root_mode="fakeroot") == {
        "root_mode": "fakeroot"
    }
    for bad in ("yes", 1, {"prepared_sandbox": True}):
        with pytest.raises(InterfaceError) as excinfo:
            slurm_cli.build_plan_body(prepared_sandbox=bad)
        assert excinfo.value.code == "invalid_request"
        assert excinfo.value.message == "prepared_sandbox must be a boolean"


def test_control_parser_and_body_helpers_prepared_sandbox() -> None:
    parser = build_control_parser()
    args = parser.parse_args(
        ["--config", "x.toml", "target-sbatch", "hal", "--prepared-sandbox"]
    )
    assert args.prepared_sandbox is True
    default_args = parser.parse_args(
        ["--config", "x.toml", "target-sbatch", "hal"]
    )
    assert default_args.prepared_sandbox is None
    with pytest.raises(SystemExit):
        parser.parse_args(
            ["--config", "x.toml", "target-shared", "hal", "--prepared-sandbox"]
        )

    submit = control_mod._submit_body(
        None, None, "fakeroot", None, None, prepared_sandbox=True
    )
    assert submit == {"root_mode": "fakeroot", "prepared_sandbox": True}
    assert control_mod._submit_body(
        None, None, None, None, None
    ) is None
    preview = control_mod._preview_body(
        None, None, None, prepared_sandbox=True
    )
    assert preview == {"prepared_sandbox": True}


# -- gateway parse, status table, job projection -----------------------------


def test_gateway_parse_run_body_prepared_sandbox() -> None:
    parsed = Gateway._parse_run_body({"prepared_sandbox": True})
    assert parsed["prepared_sandbox"] is True
    assert Gateway._parse_run_body({"prepared_sandbox": False})[
        "prepared_sandbox"
    ] is False
    assert Gateway._parse_run_body({"prepared_sandbox": None})[
        "prepared_sandbox"
    ] is None
    assert Gateway._parse_run_body({})["prepared_sandbox"] is None

    with pytest.raises(PolicyError) as excinfo:
        Gateway._parse_run_body({"prepared_sandbox": "true"})
    assert excinfo.value.code == "invalid_request"
    assert excinfo.value.safe_message == "prepared_sandbox must be a boolean"
    with pytest.raises(PolicyError) as excinfo:
        Gateway._parse_run_body({"prepared_sandbox": 1})
    assert excinfo.value.code == "invalid_request"

    with pytest.raises(PolicyError) as excinfo:
        Gateway._parse_run_body(
            {"prepared_sandbox": True}, kind="shared"
        )
    assert excinfo.value.code == "invalid_request"
    assert (
        excinfo.value.safe_message
        == "prepared_sandbox is only permitted for private jobs"
    )

    gateway = object.__new__(Gateway)
    with pytest.raises(PolicyError) as excinfo:
        gateway._reject_unsupported_policy_body({"prepared_sandbox": True})
    assert excinfo.value.code == "invalid_request"


def test_policy_status_codes_prepared_sandbox_mapping() -> None:
    assert POLICY_STATUS_CODES["sandbox_busy"] == 409
    assert _policy_status("sandbox_busy") == 409
    assert _policy_status("invalid_request") == 400
    assert _policy_status("plan_invalid") == 422


def _job_stub(**extra: object) -> SimpleNamespace:
    values: dict[str, object] = {
        "job_id": "job-" + "1" * 32,
        "target": "rosi",
        "kind": "private",
        "state": jobcore.PENDING,
        "slurm_job_id": None,
        "cluster": "testcluster",
        "scheduler_state": None,
        "root_mode": "fakeroot",
        "base_digest": "sha256:" + "a" * 64,
        "home": None,
        "node": None,
        "container_endpoint": None,
        "relay_endpoint": None,
        "auth_verified": False,
        "generation": 1,
        "terminal_reason": None,
        "parameters": {},
        "created_at": "2023-11-14T22:13:20Z",
        "updated_at": "2023-11-14T22:13:20Z",
        "ready_at": None,
        "terminal_at": None,
    }
    values.update(extra)
    return SimpleNamespace(**values)


def test_public_job_reports_prepared_sandbox_only_when_true() -> None:
    reader = _public_job(_job_stub(prepared_sandbox=True))
    assert reader["prepared_sandbox"] is True
    assert "prepared_sandbox" not in _public_job(_job_stub())
    assert "prepared_sandbox" not in _public_job(
        _job_stub(prepared_sandbox=False)
    )


# -- gateway preview and HTTP mappings --------------------------------------


@pytest.mark.asyncio
async def test_preview_prepared_sandbox_echo_and_parallel_reporting(
    tmp_path,
) -> None:
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "prepared_sandbox": True,
            },
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["prepared_sandbox"] is True
        assert body["writable_concurrency"] is None
        assert body["queue_behavior"] == "parallel"
        assert body["budgets"]["writable_concurrency"] is None
        assert body["budgets"]["queue_behavior"] == "parallel"
        assert body["root_mode"] == "fakeroot"
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_preview_default_remains_serialized_without_flag(tmp_path) -> None:
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert "prepared_sandbox" not in body
        assert body["writable_concurrency"] == 1
        assert body["queue_behavior"] == "serialized"
        assert body["budgets"]["writable_concurrency"] == 1
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_gateway_refusals_and_plan_invalid_mapping(
    tmp_path, monkeypatch
) -> None:
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        non_bool = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"prepared_sandbox": "yes"},
        )
        assert non_bool.status == 400
        body = await non_bool.json()
        assert body["code"] == "invalid_request"
        assert body["message"] == "prepared_sandbox must be a boolean"

        shared_preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared", "prepared_sandbox": True},
        )
        assert shared_preview.status == 400
        body = await shared_preview.json()
        assert body["code"] == "invalid_request"
        assert (
            body["message"]
            == "prepared_sandbox is only permitted for private jobs"
        )

        shared_submit = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={"prepared_sandbox": True},
        )
        assert shared_submit.status == 400
        body = await shared_submit.json()
        assert body["code"] == "invalid_request"
        assert (
            body["message"]
            == "prepared_sandbox is only permitted for private jobs"
        )

        def reject_plan(*args, **kwargs):
            raise PolicyError(
                "plan_invalid",
                "prepared_sandbox requires Apptainer fakeroot root mode",
            )

        monkeypatch.setattr(env.gw, "_managed_plan_resolved", reject_plan)
        invalid_plan = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "prepared_sandbox": True,
            },
        )
        assert invalid_plan.status == 422
        body = await invalid_plan.json()
        assert body["code"] == "plan_invalid"
        assert (
            body["message"]
            == "prepared_sandbox requires Apptainer fakeroot root mode"
        )
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_gateway_admission_sandbox_busy_maps_409(
    tmp_path, monkeypatch
) -> None:
    env = await open_gateway(tmp_path)

    async def deny(self, *args, **kwargs):
        raise jobcore.AdmissionDenied("sandbox_busy")

    monkeypatch.setattr(jobcore.JobManager, "submit_managed", deny)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "reader-admission",
            },
        )
        assert resp.status == 409
        body = await resp.json()
        assert body["code"] == "sandbox_busy"
        assert body["message"] == "admission denied: sandbox_busy"
        assert env.transport.submits == []
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_gateway_real_reservation_then_conflicting_sbatch_returns_409(
    tmp_path,
) -> None:
    env = await open_gateway(tmp_path)
    client = await http_client(env.gw, env.gw.create_app())
    try:
        writer = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "real-writer",
            },
        )
        assert writer.status == 200, await writer.text()
        writer_body = await writer.json()
        assert "prepared_sandbox" not in writer_body
        denied = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "real-reader",
                "prepared_sandbox": True,
            },
        )
        assert denied.status == 409, await denied.text()
        denied_body = await denied.json()
        assert denied_body["code"] == "sandbox_busy"
        assert len(env.transport.submits) == 1
    finally:
        await client.close()
        await env.gw.stop()

    reader_env = await open_gateway(
        tmp_path, state_name="state-reader-first"
    )
    reader_client = await http_client(
        reader_env.gw, reader_env.gw.create_app()
    )
    try:
        reader = await reader_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "real-reader-first",
                "prepared_sandbox": True,
            },
        )
        assert reader.status == 200, await reader.text()
        reader_body = await reader.json()
        assert reader_body["prepared_sandbox"] is True
        denied_writer = await reader_client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "real-writer-after-reader",
            },
        )
        assert denied_writer.status == 409, await denied_writer.text()
        assert (await denied_writer.json())["code"] == "sandbox_busy"
        assert len(reader_env.transport.submits) == 1
    finally:
        await reader_client.close()
        await reader_env.gw.stop()


@pytest.mark.asyncio
async def test_mcp_job_tools_forward_prepared_sandbox(monkeypatch) -> None:
    from compute_mcp import mcp_server

    class RecordingClient:
        def __init__(self) -> None:
            self.response: dict[str, object] = {
                "job_id": "J1",
                "state": "pending",
            }
            self.calls: list[tuple[object, ...]] = []

        async def request(
            self, method, path, *, json=None, params=None, timeout=None
        ):
            self.calls.append((method, path, json, params, timeout))
            return self.response

        async def job_request(
            self, method, path, *, json=None, params=None, timeout=None
        ):
            return await self.request(
                method, path, json=json, params=params, timeout=timeout
            )

    client = RecordingClient()
    server = mcp_server.build_server(client)
    recorded: list[dict[str, object]] = []
    real_builder = mcp_server.build_plan_body

    def recording_build_plan_body(*args, **kwargs):
        recorded.append(dict(kwargs))
        return real_builder(*args, **kwargs)

    monkeypatch.setattr(
        mcp_server, "build_plan_body", recording_build_plan_body
    )

    await server.call_tool(
        "computeMCP_job_start",
        {"target": "rosi", "kind": "private", "prepared_sandbox": True},
    )
    method, path, body, _, _ = client.calls[-1]
    assert (method, path) == ("POST", "/v1/targets/rosi/sbatch")
    assert recorded[-1]["prepared_sandbox"] is True
    assert body == {"prepared_sandbox": True}

    client.response = {"target": "rosi", "planned": {"plan": {}}}
    await server.call_tool(
        "computeMCP_job_preview",
        {"target": "rosi", "kind": "private", "prepared_sandbox": True},
    )
    method, path, body, _, _ = client.calls[-1]
    assert (method, path) == ("POST", "/v1/targets/rosi/preview")
    assert recorded[-1]["prepared_sandbox"] is True
    assert body == {"prepared_sandbox": True}

    for tool in ("computeMCP_job_start", "computeMCP_job_preview"):
        calls_before = len(client.calls)
        recorded_before = len(recorded)
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(
                tool,
                {
                    "target": "rosi",
                    "kind": "shared",
                    "prepared_sandbox": True,
                },
            )
        text = str(excinfo.value)
        assert "invalid_request" in text and "prepared_sandbox" in text, text
        assert len(client.calls) == calls_before
        assert len(recorded) == recorded_before


@pytest.mark.asyncio
async def test_managed_plan_input_normalizes_prepared_sandbox(
    tmp_path, monkeypatch
) -> None:
    env = await open_gateway(tmp_path)
    try:
        alpaka = env.gw.auth.authenticate_bearer("Bearer tok-alpaka")
        captured: list[dict[str, object]] = []

        class _RecordingPlanInput:
            __dataclass_fields__ = {
                "principal": object(),
                "prepared_sandbox": object(),
            }

            def __init__(self, **kwargs: object) -> None:
                captured.append(kwargs)

        monkeypatch.setattr(gateway_mod, "PlanInput", _RecordingPlanInput)
        calls = (
            ({}, False),
            ({"prepared_sandbox": None}, False),
            ({"prepared_sandbox": False}, False),
            ({"prepared_sandbox": True}, True),
        )
        for extra, is_reader in calls:
            captured.clear()
            env.gw._managed_plan_input(
                "rosi",
                alpaka,
                kind="private",
                queue="q-v100",
                environment="development",
                **extra,
            )
            assert len(captured) == 1
            if is_reader:
                assert captured[0]["prepared_sandbox"] is True
            else:
                assert "prepared_sandbox" not in captured[0]

        with pytest.raises(PolicyError) as excinfo:
            env.gw._managed_plan_input(
                "rosi",
                alpaka,
                kind="private",
                queue="q-v100",
                environment="development",
                prepared_sandbox=1,  # type: ignore[arg-type]
            )
        assert excinfo.value.code == "invalid_request"
    finally:
        await env.gw.stop()


@pytest.mark.asyncio
async def test_managed_settings_emit_prepared_sandbox_only_for_readers(
    tmp_path,
) -> None:
    env = await open_gateway(tmp_path)
    try:
        alpaka = env.gw.auth.authenticate_bearer("Bearer tok-alpaka")
        plan, _request, _effective, _snapshot, _resolution = (
            env.gw._managed_plan_resolved(
                "rosi",
                alpaka,
                kind="private",
                queue="q-v100",
                environment="development",
                mode="preview",
            )
        )
        reader_plan, _request, _effective, _snapshot, _resolution = (
            env.gw._managed_plan_resolved(
                "rosi",
                alpaka,
                kind="private",
                queue="q-v100",
                environment="development",
                mode="preview",
                prepared_sandbox=True,
            )
        )
        target = env.gw.config.targets["rosi"]
        record = SimpleNamespace(
            job_id="job-" + "2" * 32,
            owner_client_id="alpaka",
            kind="private",
            target="rosi",
            root_mode="fakeroot",
            home=None,
            run_mode=None,
            run_command=(),
            run_env=(),
            run_cwd=None,
            prepared_sandbox=False,
        )
        writer_settings = env.gw._build_managed_settings(
            target, record, plan
        )
        assert "COMPUTEMCP_PREPARED_SANDBOX" not in writer_settings

        reader_settings = env.gw._build_managed_settings(
            target, record, reader_plan
        )
        assert reader_settings["COMPUTEMCP_PREPARED_SANDBOX"] == "1"

        record.prepared_sandbox = True
        record_settings = env.gw._build_managed_settings(
            target, record, plan
        )
        assert record_settings["COMPUTEMCP_PREPARED_SANDBOX"] == "1"
    finally:
        await env.gw.stop()
