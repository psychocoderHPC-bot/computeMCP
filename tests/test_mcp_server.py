# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
import json
import os

import pytest

from compute_mcp.files import parse_mode
from compute_mcp.ssh_backend import SSHError


def test_parse_mode_octal_strings():
    assert parse_mode("644") == 0o644
    assert parse_mode("755") == 0o755
    assert parse_mode("0o644") == 0o644
    assert parse_mode("0755") == 0o755


def test_parse_mode_int_passthrough():
    assert parse_mode(0o600) == 0o600


def test_parse_mode_invalid():
    with pytest.raises(SSHError):
        parse_mode("99z")
    with pytest.raises(SSHError):
        parse_mode("99999")


def test_matches_globs():
    from compute_mcp.mcp_server import _matches

    assert _matches("src/a.c", [], []) is True
    assert _matches("src/a.c", ["src/*"], []) is True
    assert _matches("src/a.o", ["src/*"], ["*.o"]) is False
    assert _matches("build/x.o", [], ["build/*"]) is False


class FakeGatewayClient:
    """In-memory stand-in for the gateway used by the tree helpers."""

    def __init__(self):
        self.dirs = {"/remote"}
        self.files = {}
        self.uploaded = []

    async def request(self, method, path, params=None, json=None, timeout=None):
        if path == "/v1/files/stat":
            p = params["path"]
            if p in self.dirs:
                return {"path": p, "type": "directory"}
            if p in self.files:
                return {"path": p, "type": "file", "size": len(self.files[p])}
            import json as json_module

            from compute_mcp.mcp_server import GatewayRequestError

            raise GatewayRequestError(
                method,
                path,
                404,
                json_module.dumps({
                    "code": "not_found",
                    "message": "remote path not found",
                }),
            )
        if path == "/v1/files/mkdir":
            self.dirs.add(json["path"])
            return {"path": json["path"], "created": True}
        if path == "/v1/files/list":
            p = params["path"]
            entries = []
            for d in self.dirs:
                if os.path.dirname(d) == p and d != p:
                    entries.append({"name": os.path.basename(d), "path": d, "type": "directory"})
            for f in self.files:
                if os.path.dirname(f) == p:
                    entries.append({"name": os.path.basename(f), "path": f, "type": "file"})
            return {"path": p, "entries": entries}
        raise RuntimeError(f"unexpected {path}")

    async def upload(
        self, target, remote_path, data, length,
        append=False, parents=False, job_id=None,
    ):
        payload = data.read()
        self.files[remote_path] = payload
        self.uploaded.append((remote_path, payload))
        return {"path": remote_path, "written": len(payload)}

    async def download(self, target, remote_path, sink, job_id=None):
        sink.write(self.files[remote_path])
        return {"path": remote_path, "written": len(self.files[remote_path])}


async def test_upload_tree_mirrors_and_filters(tmp_path):
    from compute_mcp.mcp_server import _upload_tree

    root = tmp_path / "src"
    (root / "sub").mkdir(parents=True)
    (root / "a.txt").write_text("A")
    (root / "sub" / "b.txt").write_text("B")
    (root / "sub" / "c.o").write_text("C")

    client = FakeGatewayClient()
    report = await _upload_tree(
        client, "hal", str(root), "/remote/dst",
        append=False, parents=True, overwrite=True, skip_existing=False,
        max_files=0, include=[], exclude=["*.o"],
    )
    assert report["uploaded"] == 2
    assert report["skipped"] == 1
    assert report["failed"] == []
    assert client.files["/remote/dst/a.txt"] == b"A"
    assert client.files["/remote/dst/sub/b.txt"] == b"B"
    assert not any(p.endswith("c.o") for p in client.files)


async def test_upload_tree_skip_existing(tmp_path):
    from compute_mcp.mcp_server import _upload_tree

    root = tmp_path / "src"
    root.mkdir()
    (root / "a.txt").write_text("A")
    (root / "b.txt").write_text("B")

    client = FakeGatewayClient()
    client.files["/remote/dst/a.txt"] = b"old"
    report = await _upload_tree(
        client, "hal", str(root), "/remote/dst",
        append=False, parents=True, overwrite=True, skip_existing=True,
        max_files=0, include=[], exclude=[],
    )
    assert report["uploaded"] == 1 and report["skipped"] == 1
    assert client.files["/remote/dst/a.txt"] == b"old"  # untouched
    assert client.files["/remote/dst/b.txt"] == b"B"


async def test_upload_tree_overwrite_false_refuses_existing(tmp_path):
    from compute_mcp.mcp_server import _upload_tree

    root = tmp_path / "src"
    root.mkdir()
    (root / "a.txt").write_text("new")
    (root / "b.txt").write_text("B")

    client = FakeGatewayClient()
    client.files["/remote/dst/a.txt"] = b"old"
    report = await _upload_tree(
        client, "hal", str(root), "/remote/dst",
        append=False, parents=True, overwrite=False, skip_existing=False,
        max_files=0, include=[], exclude=[],
    )
    assert report["uploaded"] == 1
    assert report["skipped"] == 0
    assert [entry["path"] for entry in report["failed"]] == ["a.txt"]
    assert client.files["/remote/dst/a.txt"] == b"old"
    assert client.files["/remote/dst/b.txt"] == b"B"


async def test_upload_tree_overwrite_false_skip_existing_still_skips(tmp_path):
    from compute_mcp.mcp_server import _upload_tree

    root = tmp_path / "src"
    root.mkdir()
    (root / "a.txt").write_text("new")
    (root / "b.txt").write_text("B")

    client = FakeGatewayClient()
    client.files["/remote/dst/a.txt"] = b"old"
    report = await _upload_tree(
        client, "hal", str(root), "/remote/dst",
        append=False, parents=True, overwrite=False, skip_existing=True,
        max_files=0, include=[], exclude=[],
    )
    assert report["uploaded"] == 1
    assert report["skipped"] == 1
    assert report["failed"] == []
    assert client.files["/remote/dst/a.txt"] == b"old"
    assert client.files["/remote/dst/b.txt"] == b"B"


async def test_upload_tree_default_overwrite_replaces_existing(tmp_path):
    from compute_mcp.mcp_server import _upload_tree

    root = tmp_path / "src"
    root.mkdir()
    (root / "a.txt").write_text("new")

    client = FakeGatewayClient()
    client.files["/remote/dst/a.txt"] = b"old"
    report = await _upload_tree(
        client, "hal", str(root), "/remote/dst",
        append=False, parents=True, overwrite=True, skip_existing=False,
        max_files=0, include=[], exclude=[],
    )
    assert report["uploaded"] == 1
    assert report["failed"] == []
    assert client.files["/remote/dst/a.txt"] == b"new"


@pytest.mark.parametrize(
    ("status", "text", "code"),
    [
        (403, json.dumps({"code": "operation_denied", "message": "forbidden"}), "operation_denied"),
        (502, "bad gateway", "http_502"),
        (404, "job not found or not accessible", "http_404"),
    ],
)
async def test_upload_tree_stat_error_is_not_missing(
    tmp_path, status, text, code
):
    from compute_mcp.mcp_server import GatewayRequestError, GatewayToolError, _upload_tree

    root = tmp_path / "src"
    root.mkdir()
    (root / "a.txt").write_text("new")

    class StatFailingClient(FakeGatewayClient):
        async def request(
            self, method, path, params=None, json=None, timeout=None
        ):
            if path == "/v1/files/stat" and params["path"] == "/remote/a.txt":
                raise GatewayRequestError(method, path, status, text)
            return await super().request(
                method, path, params=params, json=json, timeout=timeout
            )

    client = StatFailingClient()
    client.files["/remote/a.txt"] = b"old"
    with pytest.raises(GatewayToolError) as excinfo:
        await _upload_tree(
            client, "hal", str(root), "/remote",
            append=False, parents=True, overwrite=False, skip_existing=False,
            max_files=0, include=[], exclude=[],
        )
    assert excinfo.value.code == code
    assert client.uploaded == []
    assert client.files["/remote/a.txt"] == b"old"


async def test_file_upload_recursive_refuses_existing_via_tool(tmp_path):
    from compute_mcp.mcp_server import build_server

    root = tmp_path / "tree"
    root.mkdir()
    (root / "a.txt").write_text("new")
    (root / "b.txt").write_text("B")

    client = FakeGatewayClient()
    client.files["/remote/dst/a.txt"] = b"old"
    server = build_server(client)
    result = await server.call_tool(
        "computeMCP_file_upload",
        {
            "target": "hal",
            "local_path": str(root),
            "remote_path": "/remote/dst",
            "recursive": True,
            "parents": True,
        },
    )
    report = _content(result)
    assert report["uploaded"] == 1
    assert [entry["path"] for entry in report["failed"]] == ["a.txt"]
    assert client.files["/remote/dst/a.txt"] == b"old"
    assert client.files["/remote/dst/b.txt"] == b"B"


async def test_file_upload_recursive_flat_tree_creates_missing_remote_root(tmp_path):
    from compute_mcp.mcp_server import build_server

    root = tmp_path / "flat"
    root.mkdir()
    (root / "a.txt").write_text("A")
    (root / "b.txt").write_text("B")

    class ParentCheckingClient(FakeGatewayClient):
        async def upload(
            self, target, remote_path, data, length,
            append=False, parents=False, job_id=None,
        ):
            if os.path.dirname(remote_path) not in self.dirs:
                raise RuntimeError(
                    f"gateway upload failed: no such file: {remote_path}"
                )
            return await super().upload(
                target, remote_path, data, length,
                append=append, parents=parents, job_id=job_id,
            )

    client = ParentCheckingClient()
    server = build_server(client)
    result = await server.call_tool(
        "computeMCP_file_upload",
        {
            "target": "hal",
            "local_path": str(root),
            "remote_path": "/remote/newdir",
            "recursive": True,
        },
    )
    report = _content(result)
    assert report["uploaded"] == 2
    assert report["failed"] == []
    assert "/remote/newdir" in client.dirs
    assert client.files["/remote/newdir/a.txt"] == b"A"
    assert client.files["/remote/newdir/b.txt"] == b"B"


async def test_file_upload_recursive_rejects_append(tmp_path):
    from compute_mcp.mcp_server import build_server

    root = tmp_path / "tree"
    root.mkdir()
    (root / "a.txt").write_text("new")

    client = FakeGatewayClient()
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload",
            {
                "target": "hal",
                "local_path": str(root),
                "remote_path": "/remote/dst",
                "recursive": True,
                "append": True,
            },
        )
    assert "invalid_request" in str(excinfo.value)
    assert client.uploaded == []


async def test_download_tree_recursive(tmp_path):
    from compute_mcp.mcp_server import _download_tree

    client = FakeGatewayClient()
    client.dirs.update({"/remote/dst", "/remote/dst/sub"})
    client.files["/remote/dst/a.txt"] = b"A"
    client.files["/remote/dst/sub/b.bin"] = b"\x00\x01\x02"

    out = tmp_path / "out"
    report = await _download_tree(client, "hal", "/remote/dst", str(out))
    assert report["downloaded"] == 2
    assert (out / "a.txt").read_bytes() == b"A"
    assert (out / "sub" / "b.bin").read_bytes() == b"\x00\x01\x02"


async def test_target_status_tool_docs_cover_container_login_user_and_endpoint():
    """The target/status descriptions document the container fields.

    Agents learn the tool surface from the docstrings, so they must explain the
    in-container login account (`container_user`) and the resolved
    `provisioned_endpoint`; this locks the added documentation in.
    """
    from compute_mcp.mcp_server import build_server

    server = build_server(None)
    tools = {tool.name: tool for tool in await server.list_tools()}

    for name in ("computeMCP_targets", "computeMCP_status"):
        description = tools[name].description or ""
        assert "container_user" in description, name
        assert "provisioned_endpoint" in description, name
        assert "container" in description, name


# -- public job tools and additive job_id forwarding ------------------------

class RecordingClient:
    """Gateway stand-in that records every request and returns canned data."""

    def __init__(self, response=None):
        self.response = response if response is not None else {"ok": True}
        self.calls = []

    async def request(self, method, path, *, json=None, params=None, timeout=None):
        self.calls.append((method, path, json, params, timeout))
        return self.response

    async def job_request(self, method, path, *, json=None, params=None, timeout=None):
        return await self.request(
            method, path, json=json, params=params, timeout=timeout
        )


def _content(result):
    return json.loads(result.content[0].text)


async def test_job_tools_registered_with_schemas():
    from compute_mcp.mcp_server import build_server

    server = build_server(None)
    tools = {tool.name: tool for tool in await server.list_tools()}
    for name in (
        "computeMCP_job_start",
        "computeMCP_job_list",
        "computeMCP_job_status",
        "computeMCP_job_wait",
        "computeMCP_job_stop",
    ):
        assert name in tools, name
    start = tools["computeMCP_job_start"].input_schema["properties"]
    assert "target" in start
    assert start["kind"]["default"] == "private"
    wait = tools["computeMCP_job_wait"].input_schema["properties"]
    assert "job_id" in wait
    assert wait["timeout"]["default"] == 30.0


async def test_job_id_is_additive_on_existing_tools():
    from compute_mcp.mcp_server import build_server

    tools = {tool.name: tool for tool in await build_server(None).list_tools()}
    for name in (
        "computeMCP_exec",
        "computeMCP_session_create",
        "computeMCP_session_write",
        "computeMCP_session_read",
        "computeMCP_session_resize",
        "computeMCP_session_close",
        "computeMCP_sessions",
        "computeMCP_file_read",
        "computeMCP_file_read_base64",
        "computeMCP_file_write",
        "computeMCP_file_list",
        "computeMCP_file_stat",
        "computeMCP_file_mkdir",
        "computeMCP_file_remove",
        "computeMCP_file_rename",
        "computeMCP_file_chmod",
        "computeMCP_file_upload",
        "computeMCP_file_upload_tree",
        "computeMCP_file_download",
    ):
        assert "job_id" in tools[name].input_schema["properties"], name


async def test_job_start_shared_reports_route_and_job():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({
        "name": "hal",
        "state": "connected",
        "active_route": "hal",
        "job": {"job_id": "S1", "state": "pending"},
        "job_id": "S1",
    })
    server = build_server(client)
    result = await server.call_tool(
        "computeMCP_job_start", {"target": "hal", "kind": "shared"}
    )
    body = _content(result)
    assert body["route"] == "open"
    assert body["route_state"] == "connected"
    assert body["job_state"] == "pending"
    assert body["job"]["job_id"] == "S1"
    assert client.calls[0][:2] == ("POST", "/v1/targets/hal/shared")


async def test_job_start_private_forwards_request_fields():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"job_id": "J7", "state": "pending"})
    server = build_server(client)
    result = await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "hal",
            "kind": "private",
            "overrides": {"gpus-per-node": 1},
            "root_mode": "clean",
            "clean_home": "/benchmarks/run-42",
            "request_id": "r1",
        },
    )
    assert _content(result)["job_id"] == "J7"
    method, path, body, _, _ = client.calls[0]
    assert (method, path) == ("POST", "/v1/targets/hal/sbatch")
    assert body == {
        "set": {"gpus-per-node": 1},
        "root_mode": "clean",
        "clean_home": "/benchmarks/run-42",
        "request_id": "r1",
    }


async def test_job_start_rejects_unknown_kind():
    from compute_mcp.mcp_server import build_server

    server = build_server(RecordingClient())
    with pytest.raises(Exception):
        await server.call_tool(
            "computeMCP_job_start", {"target": "hal", "kind": "batch"}
        )


async def test_job_list_and_status_forward_target_and_job_id():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"jobs": []})
    server = build_server(client)
    await server.call_tool("computeMCP_job_list", {"target": "hal"})
    assert client.calls[-1][:4] == (
        "GET", "/v1/jobs", None, {"target": "hal"},
    )
    client.response = {"job_id": "J7", "state": "ready"}
    result = await server.call_tool(
        "computeMCP_job_status", {"job_id": "J7"}
    )
    assert _content(result)["job_id"] == "J7"
    assert client.calls[-1][:4] == ("GET", "/v1/jobs/J7", None, None)


async def test_job_wait_sets_wait_params_and_client_timeout():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"job_id": "J7", "state": "pending"})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_job_wait", {"job_id": "J7", "timeout": 5}
    )
    method, path, _, params, timeout = client.calls[-1]
    assert (method, path) == ("GET", "/v1/jobs/J7")
    assert params == {"wait": "true", "timeout": 5}
    assert timeout == 20.0


async def test_job_wait_rejects_nonfinite_and_unbounded_timeout():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"job_id": "J7", "state": "pending"})
    server = build_server(client)
    for bad in (float("inf"), float("nan"), 1e9, 86401, -1):
        with pytest.raises(Exception):
            await server.call_tool(
                "computeMCP_job_wait", {"job_id": "J7", "timeout": bad}
            )
    assert client.calls == []


async def test_session_read_rejects_nonfinite_negative_and_unbounded_wait():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"session_id": "s1", "data": ""})
    server = build_server(client)
    for bad in (float("inf"), float("nan"), 1e9, 86401, -1):
        with pytest.raises(Exception):
            await server.call_tool(
                "computeMCP_session_read",
                {"session_id": "s1", "wait": bad},
            )
    assert client.calls == []


async def test_session_read_clean_forwards_only_when_true_and_rejects_non_bool():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"session_id": "s1", "data": ""})
    server = build_server(client)
    await server.call_tool("computeMCP_session_read", {"session_id": "s1"})
    assert client.calls[-1][:2] == ("POST", "/v1/sessions/s1/read")
    assert client.calls[-1][2] == {"max_bytes": 0, "wait": 0.0}

    await server.call_tool(
        "computeMCP_session_read", {"session_id": "s1", "clean": False}
    )
    assert client.calls[-1][2] == {"max_bytes": 0, "wait": 0.0}

    await server.call_tool(
        "computeMCP_session_read",
        {
            "session_id": "s1",
            "max_bytes": 5,
            "wait": 0.5,
            "clean": True,
            "job_id": "J1",
        },
    )
    assert client.calls[-1][2] == {
        "max_bytes": 5,
        "wait": 0.5,
        "clean": True,
        "job_id": "J1",
    }

    for bad in ("true", 1, None):
        with pytest.raises(Exception):
            await server.call_tool(
                "computeMCP_session_read",
                {"session_id": "s1", "clean": bad},
            )
    assert len(client.calls) == 3


async def test_job_stop_uses_cancel_endpoint():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"job_id": "J7", "state": "terminal"})
    server = build_server(client)
    await server.call_tool("computeMCP_job_stop", {"job_id": "J7"})
    assert client.calls[-1][:2] == ("POST", "/v1/jobs/J7/cancel")


class _HiddenJobClient:
    async def request(self, *args, **kwargs):
        raise AssertionError("job tools must use job_request for hidden-job mapping")

    async def job_request(self, *args, **kwargs):
        from compute_mcp.mcp_server import JOB_NOT_FOUND_TEXT

        raise RuntimeError(JOB_NOT_FOUND_TEXT)


@pytest.mark.parametrize(
    ("tool", "arguments"),
    (
        ("computeMCP_job_status", {"job_id": "job-" + "0" * 32}),
        ("computeMCP_job_wait", {"job_id": "job-" + "0" * 32, "timeout": 1}),
        ("computeMCP_job_stop", {"job_id": "job-" + "0" * 32}),
        ("computeMCP_job_diagnose", {"job_id": "job-" + "0" * 32}),
        (
            "computeMCP_job_diagnose",
            {"job_id": "job-" + "0" * 32, "environment": "other-env"},
        ),
        ("computeMCP_job_logs", {"job_id": "job-" + "0" * 32}),
        (
            "computeMCP_job_artifacts",
            {"job_id": "job-" + "0" * 32, "mount": "workspace"},
        ),
        (
            "computeMCP_job_artifact_download",
            {
                "job_id": "job-" + "0" * 32,
                "mount": "workspace",
                "path": "out.bin",
                "local_path": "__LOCAL_PATH__",
            },
        ),
    ),
)
async def test_job_tools_surface_structured_not_found(tool, arguments, tmp_path):
    from compute_mcp.mcp_server import JOB_NOT_FOUND_TEXT, build_server

    if arguments.get("local_path") == "__LOCAL_PATH__":
        arguments = {
            **arguments,
            "local_path": str(tmp_path / "out.bin"),
        }
    server = build_server(_HiddenJobClient())
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(tool, arguments)
    text = str(excinfo.value)
    assert "not_found" in text, text
    assert JOB_NOT_FOUND_TEXT in text, text


async def test_job_tools_preserve_structured_gateway_error_codes():
    from compute_mcp.mcp_server import build_server

    class ForbiddenClient:
        async def request(self, *args, **kwargs):
            raise AssertionError("job tools must use job_request")

        async def job_request(self, *args, **kwargs):
            raise RuntimeError(
                'gateway POST /v1/jobs/job-x/cancel failed with 403: '
                '{"code":"operation_denied","message":"forbidden"}'
            )

    server = build_server(ForbiddenClient())
    with pytest.raises(Exception) as excinfo:
        await server.call_tool("computeMCP_job_stop", {"job_id": "job-x"})
    text = str(excinfo.value)
    assert "operation_denied" in text, text
    assert "forbidden" in text, text


async def test_job_request_preserves_structured_404_artifact_code(monkeypatch):
    from compute_mcp.mcp_server import (
        GatewayClient,
        GatewayRequestError,
        build_server,
    )

    client = GatewayClient("http://127.0.0.1:1", "token")

    async def failed_request(method, path, **kwargs):
        raise GatewayRequestError(
            method,
            path,
            404,
            json.dumps(
                {
                    "code": "artifact_not_found",
                    "message": "artifact not found",
                }
            ),
        )

    monkeypatch.setattr(client, "request", failed_request)
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_job_artifacts",
            {"job_id": "job-" + "0" * 32, "mount": "workspace"},
        )
    text = str(excinfo.value)
    assert "artifact_not_found" in text, text
    assert "job not found" not in text, text


async def test_exec_forwards_job_id():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"exit_status": 0})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_exec",
        {"target": "hal", "command": "true", "job_id": "J7"},
    )
    body = client.calls[-1][2]
    assert body["job_id"] == "J7"


async def test_exec_omitted_timeout_leaves_bound_to_gateway():
    from compute_mcp.mcp_server import (
        EXEC_TIMEOUT_PADDING,
        build_server,
    )

    client = RecordingClient({"exit_status": 0})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_exec",
        {"target": "hal", "command": "true"},
    )
    assert "timeout" not in client.calls[-1][2]
    assert client.calls[-1][4] is None

    await server.call_tool(
        "computeMCP_exec",
        {"target": "hal", "command": "true", "timeout": 120},
    )
    assert client.calls[-1][2]["timeout"] == 120
    assert client.calls[-1][4] == 120.0 + EXEC_TIMEOUT_PADDING


async def test_exec_non_positive_timeout_forwarded_and_client_deadline_computed():
    from compute_mcp.mcp_server import EXEC_TIMEOUT_PADDING, build_server

    for value in (0, -1, -100):
        client = RecordingClient({"exit_status": 0})
        server = build_server(client)
        await server.call_tool(
            "computeMCP_exec",
            {"target": "hal", "command": "true", "timeout": value},
        )
        assert client.calls[-1][2]["timeout"] == float(value)
        assert client.calls[-1][4] == float(value) + EXEC_TIMEOUT_PADDING


async def test_exec_timeout_semantics_documented_in_tool_description():
    from compute_mcp.config import ServerConfig
    from compute_mcp.mcp_server import EXEC_TIMEOUT_PADDING, build_server

    default_timeout = f"{ServerConfig().exec_timeout:g}"
    padding = f"{EXEC_TIMEOUT_PADDING:g}"
    server = build_server(None)
    tools = {tool.name: tool for tool in await server.list_tools()}
    description = " ".join(
        (tools["computeMCP_exec"].description or "").lower().split()
    )
    for anchor in (
        "synchronous",
        "server.exec_timeout",
        default_timeout,
        f"timeout + {padding}",
        "http 502",
        "computemcp_session_",
        "computemcp_job_start",
    ):
        assert anchor in description, anchor

    timeout_schema = tools["computeMCP_exec"].input_schema["properties"]["timeout"]
    timeout_description = " ".join(
        (timeout_schema.get("description") or "").lower().split()
    )
    for anchor in (
        "server.exec_timeout",
        default_timeout,
        "finite",
        "http 502",
    ):
        assert anchor in timeout_description, anchor

    instructions = " ".join((server.instructions or "").lower().split())
    for anchor in ("computemcp_exec", default_timeout, "computemcp_session_"):
        assert anchor in instructions, anchor


async def test_exec_timeout_error_surfaces_structured_tool_failure():
    from compute_mcp.mcp_server import (
        GatewayRequestError,
        GatewayToolError,
        build_server,
    )

    class TimedOutClient(RecordingClient):
        async def request(self, method, path, *, json=None, params=None, timeout=None):
            raise GatewayRequestError(
                method, path, 502, "remote command timed out"
            )

    server = build_server(TimedOutClient())
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_exec",
            {"target": "hal", "command": "sleep 999", "timeout": 5},
        )
    text = str(excinfo.value)
    assert text.startswith("Error executing tool computeMCP_exec"), text
    assert "http_502" in text, text
    assert "remote command timed out" in text, text
    for field in ("exit_status", "stdout", "stderr"):
        assert field not in text, text
    cause = excinfo.value.__cause__
    assert isinstance(cause, GatewayToolError)
    assert cause.code == "http_502"
    assert cause.message == "remote command timed out"


@pytest.mark.parametrize(
    ("tool", "arguments"),
    (
        ("computeMCP_targets", {}),
        ("computeMCP_status", {"target": "hal"}),
        ("computeMCP_exec", {"target": "hal", "command": "true"}),
        ("computeMCP_job_list", {"target": "hal"}),
        ("computeMCP_session_create", {"target": "hal"}),
        ("computeMCP_session_write", {"session_id": "s1", "data": "x"}),
        ("computeMCP_session_read", {"session_id": "s1"}),
        (
            "computeMCP_session_resize",
            {"session_id": "s1", "columns": 80, "rows": 24},
        ),
        ("computeMCP_session_close", {"session_id": "s1"}),
        ("computeMCP_sessions", {"target": "hal"}),
    ),
)
async def test_gateway_tools_surface_structured_gateway_errors(tool, arguments):
    from compute_mcp.mcp_server import (
        GatewayRequestError,
        GatewayToolError,
        build_server,
    )

    class FailingClient(RecordingClient):
        async def request(self, method, path, *, json=None, params=None, timeout=None):
            raise GatewayRequestError(
                method,
                path,
                403,
                '{"code":"operation_denied","message":"forbidden"}',
            )

    server = build_server(FailingClient())
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(tool, arguments)
    text = str(excinfo.value)
    assert text.startswith(f"Error executing tool {tool}"), text
    assert "operation_denied" in text, text
    assert "forbidden" in text, text
    cause = excinfo.value.__cause__
    assert isinstance(cause, GatewayToolError)
    assert cause.code == "operation_denied"
    assert cause.message == "forbidden"


async def test_session_create_and_file_tools_forward_job_id():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"created": True})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_session_create", {"target": "hal", "job_id": "J7"}
    )
    assert client.calls[-1][2]["job_id"] == "J7"

    client.response = {"entries": []}
    await server.call_tool(
        "computeMCP_file_list",
        {"target": "hal", "path": "/tmp", "job_id": "J7"},
    )
    assert client.calls[-1][3]["job_id"] == "J7"


async def test_explicit_empty_job_id_and_target_rejected_before_client_call():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"ok": True})
    server = build_server(client)
    cases = [
        ("computeMCP_exec", {"target": "hal", "command": "true", "job_id": ""}),
        ("computeMCP_exec", {"target": "", "command": "true"}),
        ("computeMCP_job_list", {"target": ""}),
        ("computeMCP_session_create", {"target": "hal", "job_id": ""}),
        ("computeMCP_session_create", {"target": ""}),
        ("computeMCP_session_write", {"session_id": "s1", "data": "x", "job_id": ""}),
        ("computeMCP_session_read", {"session_id": "s1", "job_id": ""}),
        (
            "computeMCP_session_resize",
            {"session_id": "s1", "columns": 80, "rows": 24, "job_id": ""},
        ),
        ("computeMCP_session_close", {"session_id": "s1", "job_id": ""}),
        ("computeMCP_sessions", {"target": "", "job_id": ""}),
        ("computeMCP_sessions", {"target": "hal", "job_id": ""}),
        ("computeMCP_file_read", {"target": "hal", "path": "/x", "job_id": ""}),
        ("computeMCP_file_read", {"target": "", "path": "/x"}),
        (
            "computeMCP_file_read_base64",
            {"target": "hal", "path": "/x", "job_id": ""},
        ),
        (
            "computeMCP_file_write",
            {"target": "hal", "path": "/x", "content": "x", "job_id": ""},
        ),
        ("computeMCP_file_list", {"target": "hal", "path": "/x", "job_id": ""}),
        ("computeMCP_file_list", {"target": "", "path": "/x"}),
        ("computeMCP_file_stat", {"target": "hal", "path": "/x", "job_id": ""}),
        ("computeMCP_file_mkdir", {"target": "hal", "path": "/x", "job_id": ""}),
        ("computeMCP_file_remove", {"target": "hal", "path": "/x", "job_id": ""}),
        ("computeMCP_file_remove", {"target": "", "path": "/x"}),
        (
            "computeMCP_file_rename",
            {"target": "hal", "source": "/x", "destination": "/y", "job_id": ""},
        ),
        (
            "computeMCP_file_chmod",
            {"target": "hal", "path": "/x", "mode": "644", "job_id": ""},
        ),
        (
            "computeMCP_file_upload",
            {"target": "hal", "local_path": "/missing", "remote_path": "/x", "job_id": ""},
        ),
        (
            "computeMCP_file_upload",
            {"target": "", "local_path": "/missing", "remote_path": "/x"},
        ),
        (
            "computeMCP_file_upload_tree",
            {"target": "hal", "local_path": "/missing", "remote_path": "/x", "job_id": ""},
        ),
        (
            "computeMCP_file_download",
            {"target": "hal", "remote_path": "/x", "local_path": "/tmp/out", "job_id": ""},
        ),
        (
            "computeMCP_file_download",
            {"target": "", "remote_path": "/x", "local_path": "/tmp/out"},
        ),
    ]
    for tool, args in cases:
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(tool, args)
        assert "invalid_request" in str(excinfo.value), (tool, args)
    assert client.calls == []


async def test_gateway_request_timeout_omission_and_sock_connect():
    import aiohttp
    from compute_mcp.mcp_server import GatewayClient

    class Response:
        status = 200

        async def text(self):
            return "{}"

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class Session:
        closed = False

        def __init__(self):
            self.calls = []

        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return Response()

    class Client(GatewayClient):
        async def session(self):
            return fake

    fake = Session()
    client = Client("http://gateway", "token")
    assert await client.request("GET", "/v1/targets") == {}
    assert fake.calls == [
        ("GET", "http://gateway/v1/targets", {"json": None, "params": None})
    ]

    await client.request("GET", "/v1/targets", timeout=2.5)
    request_timeout = fake.calls[1][2]["timeout"]
    assert isinstance(request_timeout, aiohttp.ClientTimeout)
    assert request_timeout.total == 2.5
    assert request_timeout.sock_connect == 15.0


async def test_gateway_job_request_normalizes_404_only():
    from compute_mcp.mcp_server import GatewayClient, JOB_NOT_FOUND_TEXT

    class NotFound(GatewayClient):
        async def request(self, *a, **k):
            raise RuntimeError("gateway GET /v1/jobs/x failed with 404: job not found")

    class Quota(GatewayClient):
        async def request(self, *a, **k):
            raise RuntimeError("gateway POST /v1/x failed with 429: quota")

    with pytest.raises(RuntimeError) as excinfo:
        await NotFound("http://x", "t").job_request("GET", "/v1/jobs/x")
    assert str(excinfo.value) == JOB_NOT_FOUND_TEXT

    with pytest.raises(RuntimeError) as excinfo:
        await Quota("http://x", "t").job_request("POST", "/v1/x")
    assert "quota" in str(excinfo.value)


async def test_upload_tree_forwards_job_id(tmp_path):
    from compute_mcp.mcp_server import _upload_tree

    root = tmp_path / "src"
    root.mkdir()
    (root / "a.txt").write_text("A")

    seen = []

    class Client(FakeGatewayClient):
        async def request(self, method, path, params=None, json=None, timeout=None):
            seen.append(("request", params))
            return await super().request(
                method, path, params=params, json=json, timeout=timeout
            )

        async def upload(self, target, remote_path, data, length,
                         append=False, parents=False, job_id=None):
            seen.append(("upload", job_id))
            return await super().upload(
                target, remote_path, data, length,
                append=append, parents=parents, job_id=job_id,
            )

    report = await _upload_tree(
        Client(), "hal", str(root), "/remote/dst",
        append=False, parents=True, overwrite=True, skip_existing=False,
        max_files=0, include=[], exclude=[], job_id="J7",
    )
    assert report["uploaded"] == 1
    assert ("upload", "J7") in seen
    assert any(
        params and params.get("job_id") == "J7"
        for kind, params in seen if kind == "request"
    )


# -- new Slurm interface tools -------------------------------------------------

async def test_slurm_tools_registered_with_closed_schemas():
    from compute_mcp.mcp_server import build_server

    tools = {tool.name: tool for tool in await build_server(None).list_tools()}
    for name in (
        "computeMCP_status",
        "computeMCP_slurm",
        "computeMCP_job_preview",
        "computeMCP_target_draft",
        "computeMCP_job_test",
        "computeMCP_job_diagnose",
    ):
        assert name in tools, name
        assert tools[name].input_schema.get("additionalProperties") is False, name
    assert tools["computeMCP_status"].input_schema["properties"].keys() == {
        "target"
    }
    assert "shared-use" in (tools["computeMCP_job_start"].description or "")
    assert "shared-create" in (tools["computeMCP_job_start"].description or "")
    assert "pinned shared queue" in (
        tools["computeMCP_job_start"].description or ""
    )
    slurm = tools["computeMCP_slurm"].input_schema
    assert slurm["required"] == ["target", "operation"]
    assert slurm["properties"]["operation"]["enum"] == [
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
        "discover_partitions",
        "own_associations",
        "nodes",
    ]
    start = tools["computeMCP_job_start"].input_schema["properties"]
    assert "queue" in start and "walltime" in start
    assert start["queue"]["default"] is None
    assert start["walltime"]["default"] is None
    preview = tools["computeMCP_job_preview"].input_schema["properties"]
    for name in ("target", "kind", "queue", "walltime", "overrides", "root_mode", "clean_home"):
        assert name in preview, name
    draft = tools["computeMCP_target_draft"].input_schema["properties"]
    for name in ("source_target", "partition", "name", "overrides", "walltime", "association", "previous"):
        assert name in draft, name
    test = tools["computeMCP_job_test"].input_schema["properties"]
    for name in ("target", "draft_id", "revision", "queue", "walltime", "overrides"):
        assert name in test, name
    assert "job_id" in tools["computeMCP_job_diagnose"].input_schema["properties"]
    # No MCP tool may install configuration, write ACLs or expose raw argv.
    for name in tools:
        lowered = name.lower()
        assert "install" not in lowered
        assert "config_write" not in lowered
        assert "raw" not in lowered


async def test_job_start_forwards_queue_walltime_and_preserves_legacy_body():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"job_id": "J7", "state": "pending"})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "private",
            "queue": "long",
            "walltime": "01:00:00",
            "overrides": {"gpus-per-node": 2},
            "request_id": "bench-17",
        },
    )
    method, path, body, _, _ = client.calls[-1]
    assert (method, path) == ("POST", "/v1/targets/rosi/sbatch")
    assert body == {
        "set": {"gpus-per-node": 2},
        "queue": "long",
        "walltime": "01:00:00",
        "request_id": "bench-17",
    }

    # Legacy minimal call keeps the exact old payload (no body).
    client.calls.clear()
    await server.call_tool(
        "computeMCP_job_start", {"target": "rosi", "kind": "private"}
    )
    assert client.calls[-1][:3] == ("POST", "/v1/targets/rosi/sbatch", None)

    # Shared jobs use the pinned shared plan; queue and walltime are rejected
    # locally instead of being forwarded to the closed /shared schema.
    client.calls.clear()
    client.response = {
        "name": "rosi",
        "state": "connected",
        "job": {"job_id": "S1", "state": "pending"},
    }
    for rejected in (
        {"target": "rosi", "kind": "shared", "queue": "short"},
        {"target": "rosi", "kind": "shared", "walltime": "01:00:00"},
        {"target": "rosi", "kind": "shared", "queue": None},
        {"target": "rosi", "kind": "shared", "walltime": None},
        {"target": "rosi", "kind": "shared", "root_mode": "clean"},
        {"target": "rosi", "kind": "shared", "root_mode": None},
        {"target": "rosi", "kind": "shared", "clean_home": "bench"},
        {"target": "rosi", "kind": "shared", "request_id": "r1"},
    ):
        with pytest.raises(Exception) as excinfo:
            await server.call_tool("computeMCP_job_start", rejected)
        assert "invalid_request" in str(excinfo.value)
        assert "shared" in str(excinfo.value)
    assert client.calls == []

    # Explicit JSON null is equivalent to omission for shared clean_home and
    # request_id, which the closed /shared schema does not carry.
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "shared",
            "clean_home": None,
            "request_id": None,
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/shared",
        None,
    )
    client.calls.clear()

    # The minimal shared call stays body-less; environment is still accepted.
    await server.call_tool(
        "computeMCP_job_start", {"target": "rosi", "kind": "shared"}
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/shared",
        None,
    )
    client.calls.clear()
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "shared",
            "environment": "development",
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/shared",
        {"environment": "development"},
    )


async def test_job_preview_forwards_closed_body_and_rejects_unknown_kind():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"target": "rosi", "planned": {"plan": {}}})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_job_preview",
        {
            "target": "rosi",
            "kind": "private",
            "queue": "long",
            "walltime": "01:00:00",
            "overrides": {"gpus-per-node": 2},
            "root_mode": "clean",
            "clean_home": "bench",
        },
    )
    method, path, body, _, _ = client.calls[-1]
    assert (method, path) == ("POST", "/v1/targets/rosi/preview")
    assert body == {
        "set": {"gpus-per-node": 2},
        "root_mode": "clean",
        "clean_home": "bench",
        "queue": "long",
        "walltime": "01:00:00",
    }
    client.calls.clear()
    for rejected in (
        {"target": "rosi", "kind": "shared", "queue": "short"},
        {"target": "rosi", "kind": "shared", "queue": None},
        {"target": "rosi", "kind": "shared", "walltime": "01:00:00"},
        {"target": "rosi", "kind": "shared", "walltime": None},
        {"target": "rosi", "kind": "shared", "root_mode": "clean"},
        {"target": "rosi", "kind": "shared", "root_mode": None},
        {"target": "rosi", "kind": "shared", "clean_home": "bench"},
    ):
        with pytest.raises(Exception) as excinfo:
            await server.call_tool("computeMCP_job_preview", rejected)
        assert "invalid_request" in str(excinfo.value)
        assert "shared" in str(excinfo.value)
    assert client.calls == []
    await server.call_tool(
        "computeMCP_job_preview", {"target": "rosi", "kind": "shared"}
    )
    assert client.calls[-1][:3] == (
        "POST", "/v1/targets/rosi/preview", {"kind": "shared"},
    )
    client.calls.clear()
    await server.call_tool(
        "computeMCP_job_preview",
        {"target": "rosi", "kind": "shared", "clean_home": None},
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/preview",
        {"clean_home": None, "kind": "shared"},
    )
    with pytest.raises(Exception):
        await server.call_tool(
            "computeMCP_job_preview", {"target": "rosi", "kind": "batch"}
        )
    assert len(client.calls) == 1


async def test_slurm_tool_forwards_closed_operations_and_rejects_mismatches():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"operation": "partitions", "rows": []})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_slurm",
        {"target": "rosi", "operation": "partitions", "queue": "short", "cursor": "c1"},
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/slurm",
        {"operation": "partitions", "queue": "short", "cursor": "c1"},
    )
    await server.call_tool(
        "computeMCP_slurm",
        {"target": "rosi", "operation": "accounting", "job_id": "J7"},
    )
    assert client.calls[-1][2] == {"operation": "accounting", "job_id": "J7"}
    await server.call_tool(
        "computeMCP_slurm",
        {"target": "rosi", "operation": "own_associations", "partition": "gpu-long"},
    )
    assert client.calls[-1][2] == {
        "operation": "own_associations",
        "partition": "gpu-long",
    }

    before = len(client.calls)
    for args in (
        {"target": "rosi", "operation": "partitions", "partition": "gpu"},
        {"target": "rosi", "operation": "jobs", "job_id": "J7"},
        {"target": "rosi", "operation": "accounting", "queue": "short", "job_id": "J7"},
        {"target": "rosi", "operation": "accounting"},
        {"target": "rosi", "operation": "discover_partitions", "queue": "short"},
    ):
        with pytest.raises(Exception):
            await server.call_tool("computeMCP_slurm", args)
    assert len(client.calls) == before
    with pytest.raises(Exception) as unknown:
        await server.call_tool(
            "computeMCP_slurm", {"target": "rosi", "operation": "bogus"}
        )
    assert "operation" in str(unknown.value)
    with pytest.raises(Exception) as extra:
        await server.call_tool(
            "computeMCP_slurm",
            {"target": "rosi", "operation": "partitions", "bogus": 1},
        )
    assert "Extra inputs are not permitted" in str(extra.value)


async def test_slurm_tool_nodes_forwards_required_queue_and_returns_result():
    from compute_mcp.mcp_server import build_server

    payload = {
        "operation": "nodes",
        "rows": [
            {
                "node": "node-gpu-v100-int",
                "partition": "gpu-v100-int",
                "queues": ["q-v100"],
                "state": "idle",
                "reason": "Incorrect node config",
            }
        ],
    }
    client = RecordingClient(payload)
    server = build_server(client)
    result = await server.call_tool(
        "computeMCP_slurm",
        {"target": "rosi", "operation": "nodes", "queue": "q-v100"},
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/slurm",
        {"operation": "nodes", "queue": "q-v100"},
    )
    assert _content(result) == payload

    before = len(client.calls)
    for args in (
        {"target": "rosi", "operation": "nodes"},
        {"target": "rosi", "operation": "nodes", "queue": None},
        {
            "target": "rosi",
            "operation": "nodes",
            "queue": "q-v100",
            "partition": "gpu-v100-int",
        },
        {
            "target": "rosi",
            "operation": "nodes",
            "queue": "q-v100",
            "job_id": "job-1",
        },
    ):
        with pytest.raises(Exception):
            await server.call_tool("computeMCP_slurm", args)
    assert len(client.calls) == before


async def test_target_draft_tool_forwards_body_and_rejects_raw_overrides():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"draft_id": "draft-" + "a" * 24, "revision": 1})
    server = build_server(client)
    await server.call_tool(
        "computeMCP_target_draft",
        {
            "source_target": "rosi",
            "partition": "gpu-long",
            "name": "rosi-long",
            "overrides": {"gpus-per-node": 2},
            "walltime": "00:10:00",
            "association": {"account": "proj-a", "qos": "normal"},
            "previous": "draft-" + "b" * 24,
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/drafts",
        {
            "partition": "gpu-long",
            "name": "rosi-long",
            "overrides": {"gpus-per-node": 2},
            "walltime": "00:10:00",
            "association": {"account": "proj-a", "qos": "normal"},
            "previous": "draft-" + "b" * 24,
        },
    )
    before = len(client.calls)
    for overrides in ({"wrap": "true"}, {"account": "proj"}, {"nodes": True}):
        with pytest.raises(Exception):
            await server.call_tool(
                "computeMCP_target_draft",
                {
                    "source_target": "rosi",
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "overrides": overrides,
                },
            )
    with pytest.raises(Exception):
        await server.call_tool(
            "computeMCP_target_draft",
            {
                "source_target": "rosi",
                "partition": "gpu-long",
                "name": "rosi-long",
                "association": {"account": "a", "use-site-account": True, "qos": "q"},
            },
        )
    assert len(client.calls) == before


async def test_job_test_tool_uses_dedicated_route_and_rejects_mixed_payload():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient(
        {
            "status": "passed",
            "policy_valid": True,
            "submitted": False,
            "resources_allocated": False,
            "authorization_guaranteed": False,
            "tested_at": "2026-12-17T12:00:00Z",
            "estimated_start": None,
            "plan_digest": "sha256:example",
            "diagnostics": [],
        }
    )
    server = build_server(client)
    await server.call_tool(
        "computeMCP_job_test",
        {"target": "rosi", "draft_id": "draft-" + "a" * 24, "revision": 1},
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/sbatch-test",
        {"draft_id": "draft-" + "a" * 24, "revision": 1},
    )
    await server.call_tool(
        "computeMCP_job_test",
        {
            "target": "rosi",
            "queue": "short",
            "walltime": "00:10:00",
            "overrides": {"gpus-per-node": 1},
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/sbatch-test",
        {
            "queue": "short",
            "walltime": "00:10:00",
            "overrides": {"gpus-per-node": 1},
        },
    )
    await server.call_tool(
        "computeMCP_job_test",
        {
            "target": "rosi",
            "queue": "short",
            "environment": None,
            "walltime": None,
            "overrides": None,
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/sbatch-test",
        {"queue": "short"},
    )
    await server.call_tool(
        "computeMCP_job_test",
        {
            "target": "rosi",
            "queue": "short",
            "overrides": {
                "constraint": "gpu&v100",
                "exclude": "gv003",
                "nodelist": "gv001",
            },
        },
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi/sbatch-test",
        {
            "queue": "short",
            "overrides": {
                "constraint": "gpu&v100",
                "exclude": "gv003",
                "nodelist": "gv001",
            },
        },
    )
    assert all(path != "/v1/targets/rosi/sbatch" for _, path, _, _, _ in client.calls)

    before = len(client.calls)
    draft = "draft-" + "a" * 24
    for args in (
        {},
        {"draft_id": draft},
        {"draft_id": draft, "revision": 1, "queue": "short"},
        {"draft_id": draft, "revision": 1, "queue": None},
        {"draft_id": draft, "revision": 1, "environment": None},
        {"draft_id": draft, "revision": 1, "walltime": None},
        {"draft_id": draft, "revision": 1, "overrides": None},
        {"queue": None},
        {"queue": "short", "overrides": {"wrap": "true"}},
        {"queue": "short", "overrides": {"constraint": None}},
        {"queue": "short", "overrides": {"exclude": None}},
        {"queue": "short", "overrides": {"nodelist": None}},
        {"draft_id": draft, "revision": True},
    ):
        with pytest.raises(Exception):
            await server.call_tool("computeMCP_job_test", {"target": "rosi", **args})
    assert len(client.calls) == before


async def test_job_diagnose_tool_route_and_structured_error_mapping():
    from compute_mcp.mcp_server import GatewayRequestError, build_server

    client = RecordingClient(
        {
            "job_id": "J7",
            "state": "PENDING",
            "reason": "Resources",
            "estimated_start": None,
            "observed_at": "2026-12-17T12:01:00Z",
            "suggestion": "Wait for capacity; do not resubmit automatically.",
            "unavailable": False,
            "stale": False,
        }
    )
    server = build_server(client)
    result = await server.call_tool(
        "computeMCP_job_diagnose", {"job_id": "J7"}
    )
    assert _content(result)["state"] == "PENDING"
    assert client.calls[-1][:3] == ("POST", "/v1/jobs/J7/diagnose", None)

    class FailingClient(RecordingClient):
        async def request(self, method, path, *, json=None, params=None, timeout=None):
            raise GatewayRequestError(
                method,
                path,
                404,
                '{"code":"not_found","message":"the requested object is not available"}',
            )

        async def job_request(self, method, path, *, json=None, params=None, timeout=None):
            from compute_mcp.mcp_server import GatewayClient

            return await GatewayClient.job_request(
                self, method, path, json=json, params=params, timeout=timeout
            )

    failing = build_server(FailingClient())
    for job_id in ("job-" + "a" * 32, "job-" + "b" * 32):
        with pytest.raises(Exception) as excinfo:
            await failing.call_tool(
                "computeMCP_job_diagnose", {"job_id": job_id}
            )
        text = str(excinfo.value)
        assert "not_found" in text
        assert "job not found" in text
        assert "the requested object is not available" not in text


async def test_file_tools_surface_bounded_not_found_errors(tmp_path):
    from compute_mcp.files import REMOTE_PATH_NOT_FOUND_MESSAGE
    from compute_mcp.mcp_server import GatewayRequestError, build_server

    payload = json.dumps(
        {
            "code": "not_found",
            "message": REMOTE_PATH_NOT_FOUND_MESSAGE,
            "correlation_id": "corr-test",
        }
    )

    class FailingFileClient(RecordingClient):
        async def request(
            self, method, path, *, json=None, params=None, timeout=None
        ):
            raise GatewayRequestError(method, path, 404, payload)

        async def upload(
            self, target, remote_path, data, length,
            *, append=False, parents=False, job_id=None,
        ):
            raise RuntimeError(f"gateway upload failed with 404: {payload}")

        async def download(self, target, remote_path, sink, *, job_id=None):
            raise RuntimeError(f"gateway download failed with 404: {payload}")

    server = build_server(FailingFileClient())
    for tool, args in (
        ("computeMCP_file_stat", {"target": "hal", "path": "/missing"}),
        ("computeMCP_file_read", {"target": "hal", "path": "/missing"}),
        (
            "computeMCP_file_read_base64",
            {"target": "hal", "path": "/missing"},
        ),
        ("computeMCP_file_list", {"target": "hal", "path": "/missing"}),
        ("computeMCP_file_remove", {"target": "hal", "path": "/missing"}),
    ):
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(tool, args)
        text = str(excinfo.value)
        assert "not_found" in text, (tool, text)
        assert REMOTE_PATH_NOT_FOUND_MESSAGE in text, (tool, text)
        assert len(text) < 512
        assert "Traceback" not in text
        assert "/missing" not in text

    local_file = tmp_path / "payload.bin"
    local_file.write_bytes(b"data")
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload",
            {
                "target": "hal",
                "local_path": str(local_file),
                "remote_path": "/missing/x",
            },
        )
    text = str(excinfo.value)
    assert "not_found" in text and REMOTE_PATH_NOT_FOUND_MESSAGE in text
    assert "/missing" not in text

    out_file = tmp_path / "out.bin"
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_download",
            {
                "target": "hal",
                "remote_path": "/missing",
                "local_path": str(out_file),
            },
        )
    text = str(excinfo.value)
    assert "not_found" in text and REMOTE_PATH_NOT_FOUND_MESSAGE in text
    assert "/missing" not in text


async def test_file_download_replaces_destination_on_success(tmp_path):
    from compute_mcp.mcp_server import build_server

    class DownloadClient(RecordingClient):
        async def download(self, target, remote_path, sink, *, job_id=None):
            sink.write(b"new content")
            return {"path": remote_path, "written": 11}

    destination = tmp_path / "payload.bin"
    destination.write_bytes(b"old content")
    destination.chmod(0o640)
    server = build_server(DownloadClient())
    result = await server.call_tool(
        "computeMCP_file_download",
        {
            "target": "hal",
            "remote_path": "/remote/file",
            "local_path": str(destination),
        },
    )
    assert _content(result)["written"] == 11
    assert destination.read_bytes() == b"new content"
    assert destination.stat().st_mode & 0o777 == 0o640
    assert [p.name for p in tmp_path.iterdir()] == ["payload.bin"]

    fresh = tmp_path / "fresh.bin"
    await server.call_tool(
        "computeMCP_file_download",
        {
            "target": "hal",
            "remote_path": "/remote/file",
            "local_path": str(fresh),
        },
    )
    reference = tmp_path / "reference.bin"
    reference.write_bytes(b"x")
    assert fresh.stat().st_mode & 0o777 == reference.stat().st_mode & 0o777


async def test_file_download_preserves_destination_on_failure(tmp_path):
    from compute_mcp.mcp_server import build_server

    class FailingDownloadClient(RecordingClient):
        def __init__(self, partial=b""):
            super().__init__()
            self.partial = partial

        async def download(self, target, remote_path, sink, *, job_id=None):
            sink.write(self.partial)
            raise RuntimeError("gateway download failed with 404: missing")

    for partial in (b"", b"partial bytes"):
        destination = tmp_path / "payload.bin"
        destination.write_bytes(b"old content")
        server = build_server(FailingDownloadClient(partial))
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(
                "computeMCP_file_download",
                {
                    "target": "hal",
                    "remote_path": "/remote/file",
                    "local_path": str(destination),
                },
            )
        text = str(excinfo.value)
        assert "http_404" in text
        assert "missing" in text
        assert destination.read_bytes() == b"old content"
        assert [p.name for p in tmp_path.iterdir()] == ["payload.bin"]


async def test_file_download_rejects_directory_destination(tmp_path):
    from compute_mcp.mcp_server import build_server

    class CountingDownloadClient(RecordingClient):
        def __init__(self):
            super().__init__()
            self.downloads = 0

        async def download(self, target, remote_path, sink, *, job_id=None):
            self.downloads += 1
            sink.write(b"data")
            return {"path": remote_path, "written": 4}

    destination = tmp_path / "existing_dir"
    destination.mkdir()
    client = CountingDownloadClient()
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_download",
            {
                "target": "hal",
                "remote_path": "/remote/file",
                "local_path": str(destination),
            },
        )
    text = str(excinfo.value)
    assert "invalid_request" in text
    assert "directory" in text
    assert client.downloads == 0
    assert destination.is_dir()
    assert [p.name for p in tmp_path.iterdir()] == ["existing_dir"]


async def test_file_download_rejects_symlink_destination(tmp_path):
    from compute_mcp.mcp_server import build_server

    class CountingDownloadClient(RecordingClient):
        def __init__(self):
            super().__init__()
            self.downloads = 0

        async def download(self, target, remote_path, sink, *, job_id=None):
            self.downloads += 1
            sink.write(b"new")
            return {"path": remote_path, "written": 3}

    target = tmp_path / "target.bin"
    target.write_bytes(b"old")
    destination = tmp_path / "link.bin"
    destination.symlink_to(target)
    client = CountingDownloadClient()
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_download",
            {
                "target": "hal",
                "remote_path": "/remote/file",
                "local_path": str(destination),
            },
        )
    text = str(excinfo.value)
    assert "invalid_request" in text
    assert "symlink" in text
    assert client.downloads == 0
    assert destination.is_symlink()
    assert target.read_bytes() == b"old"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["link.bin", "target.bin"]


async def test_download_tree_rejects_symlinked_local_root_and_subdirectory(tmp_path):
    """Recursive symlink rejection is a failed report entry, not a tool error."""
    from compute_mcp.mcp_server import _download_tree

    class RootCountingClient(FakeGatewayClient):
        def __init__(self):
            super().__init__()
            self.requests = 0

        async def request(self, method, path, params=None, json=None):
            self.requests += 1
            return await super().request(method, path, params=params, json=json)

    outside = tmp_path / "outside"
    outside.mkdir()
    link_root = tmp_path / "link_root"
    link_root.symlink_to(outside)
    for suffix in ("", "/", "/."):
        root_client = RootCountingClient()
        root_client.dirs.add("/remote/dst")
        root_client.files["/remote/dst/a.txt"] = b"A"
        report = await _download_tree(
            root_client, "hal", "/remote/dst", str(link_root) + suffix
        )
        assert report["downloaded"] == 0
        assert [entry["path"] for entry in report["failed"]] == ["."]
        assert "symlink" in report["failed"][0]["error"]
        assert root_client.requests == 0
        assert list(outside.iterdir()) == []

    out = tmp_path / "out"
    out.mkdir()
    sub_link = out / "sub"
    sub_link.symlink_to(outside)
    client = FakeGatewayClient()
    client.dirs.update({"/remote/dst", "/remote/dst/sub"})
    client.files["/remote/dst/a.txt"] = b"A"
    client.files["/remote/dst/sub/b.txt"] = b"B"
    report = await _download_tree(client, "hal", "/remote/dst", str(out))
    assert report["downloaded"] == 1
    assert [entry["path"] for entry in report["failed"]] == ["sub"]
    assert "symlink" in report["failed"][0]["error"]
    assert (out / "a.txt").read_bytes() == b"A"
    assert sub_link.is_symlink()
    assert list(outside.iterdir()) == []
    assert not any(
        p.name.endswith(".part") for p in tmp_path.rglob("*")
    )


async def test_download_tree_preserves_existing_file_on_failure(tmp_path):
    from compute_mcp.mcp_server import _download_tree

    class PartlyFailingClient(FakeGatewayClient):
        async def download(self, target, remote_path, sink, job_id=None):
            if remote_path == "/remote/dst/bad.txt":
                sink.write(b"partial")
                raise RuntimeError("gateway download failed with 404: missing")
            return await super().download(target, remote_path, sink, job_id=job_id)

    client = PartlyFailingClient()
    client.dirs.update({"/remote/dst"})
    client.files["/remote/dst/bad.txt"] = b"new"
    client.files["/remote/dst/good.txt"] = b"good"
    out = tmp_path / "out"
    out.mkdir()
    (out / "bad.txt").write_bytes(b"old")
    (out / "bad.txt").chmod(0o600)

    report = await _download_tree(client, "hal", "/remote/dst", str(out))
    assert report["downloaded"] == 1
    assert [entry["path"] for entry in report["failed"]] == ["bad.txt"]
    assert (out / "bad.txt").read_bytes() == b"old"
    assert (out / "bad.txt").stat().st_mode & 0o777 == 0o600
    assert (out / "good.txt").read_bytes() == b"good"
    assert sorted(p.name for p in out.iterdir()) == ["bad.txt", "good.txt"]


async def test_file_upload_surfaces_request_too_large(tmp_path):
    from compute_mcp.mcp_server import build_server

    payload = json.dumps(
        {
            "code": "request_too_large",
            "message": "request body exceeds the permitted size",
            "correlation_id": "corr-upload",
        }
    )

    class FailingUploadClient(RecordingClient):
        async def upload(
            self, target, remote_path, data, length,
            *, append=False, parents=False, job_id=None,
        ):
            raise RuntimeError(f"gateway upload failed with 413: {payload}")

    local_file = tmp_path / "oversize.bin"
    local_file.write_bytes(b"x" * 70)
    server = build_server(FailingUploadClient())
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload",
            {
                "target": "hal",
                "local_path": str(local_file),
                "remote_path": "/tmp/oversize.bin",
            },
        )
    text = str(excinfo.value)
    assert "request_too_large" in text
    assert "request body exceeds the permitted size" in text
    assert "Traceback" not in text
    assert str(local_file) not in text
    assert len(text) < 512


async def test_file_tools_surface_local_validation_and_io_errors(
    tmp_path, monkeypatch
):
    from compute_mcp import mcp_server as mcp_server_module
    from compute_mcp.mcp_server import build_server

    def error_payload(text):
        return json.loads(text[text.index("{"):])

    client = RecordingClient({"ok": True})
    server = build_server(client)

    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload",
            {
                "target": "hal",
                "local_path": str(tmp_path / "missing.bin"),
                "remote_path": "/remote/x",
            },
        )
    payload = error_payload(str(excinfo.value))
    assert payload["code"] == "invalid_request"
    assert "local path not found" in payload["message"]

    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload_tree",
            {
                "target": "hal",
                "local_path": str(tmp_path / "missing-dir"),
                "remote_path": "/remote/x",
            },
        )
    payload = error_payload(str(excinfo.value))
    assert payload["code"] == "invalid_request"
    assert "local directory not found" in payload["message"]
    assert client.calls == []

    local_file = tmp_path / "upload.bin"
    local_file.write_bytes(b"data")
    real_open = open

    def fail_open(path, *args, **kwargs):
        if str(path) == str(local_file):
            raise OSError("simulated local open failure")
        return real_open(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(mcp_server_module, "open", fail_open, raising=False)
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(
                "computeMCP_file_upload",
                {
                    "target": "hal",
                    "local_path": str(local_file),
                    "remote_path": "/remote/x",
                },
            )
    payload = error_payload(str(excinfo.value))
    assert payload["code"] == "invalid_request"
    assert "local file operation failed" in payload["message"]
    assert "simulated local open failure" in payload["message"]

    blocker = tmp_path / "blocker"
    blocker.write_bytes(b"x")
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_download",
            {
                "target": "hal",
                "remote_path": "/remote/x",
                "local_path": str(blocker / "out.bin"),
            },
        )
    payload = error_payload(str(excinfo.value))
    assert payload["code"] == "invalid_request"
    assert "local file operation failed" in payload["message"]
    assert client.calls == []


async def test_file_upload_tree_surfaces_gateway_error(tmp_path):
    from compute_mcp.mcp_server import (
        GatewayRequestError,
        GatewayToolError,
        build_server,
    )

    class FailingClient(RecordingClient):
        async def request(self, method, path, *, json=None, params=None, timeout=None):
            raise GatewayRequestError(
                method,
                path,
                403,
                '{"code":"operation_denied","message":"forbidden"}',
            )

    root = tmp_path / "tree"
    root.mkdir()
    (root / "a.txt").write_text("A")
    server = build_server(FailingClient())
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload_tree",
            {
                "target": "hal",
                "local_path": str(root),
                "remote_path": "/remote/tree",
            },
        )
    text = str(excinfo.value)
    assert "operation_denied" in text
    assert "forbidden" in text
    assert isinstance(excinfo.value.__cause__, GatewayToolError)


async def test_download_wraps_aiohttp_client_error(tmp_path):
    import io

    import aiohttp
    from compute_mcp.mcp_server import GatewayClient, build_server

    class FailingSession:
        def get(self, *args, **kwargs):
            raise aiohttp.ClientConnectionError("connection reset")

    class FailingDownloadClient(GatewayClient):
        async def session(self):
            return FailingSession()

    client = FailingDownloadClient("http://unused", "token")
    with pytest.raises(RuntimeError) as excinfo:
        await client.download("hal", "/remote/x", io.BytesIO())
    assert "gateway download failed" in str(excinfo.value)
    assert "connection reset" in str(excinfo.value)

    server = build_server(FailingDownloadClient("http://unused", "token"))
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_download",
            {
                "target": "hal",
                "remote_path": "/remote/x",
                "local_path": str(tmp_path / "out.bin"),
            },
        )
    text = str(excinfo.value)
    assert text.startswith("Error executing tool computeMCP_file_download"), text
    assert "gateway_unavailable" in text
    assert "gateway request failed" in text


async def test_malformed_json_gateway_responses_surface_structured_errors(
    tmp_path,
):
    from compute_mcp.mcp_server import (
        GatewayClient,
        GatewayToolError,
        build_server,
    )

    class FakeResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def text(self):
            return "not-json"

    class MalformedSession:
        def request(self, *args, **kwargs):
            return FakeResponse()

        def put(self, *args, **kwargs):
            return FakeResponse()

    class MalformedJSONClient(GatewayClient):
        async def session(self):
            return MalformedSession()

    client = MalformedJSONClient("http://unused", "token")
    with pytest.raises(RuntimeError) as excinfo:
        await client.request("GET", "/v1/targets")
    assert "invalid JSON response" in str(excinfo.value)

    server = build_server(MalformedJSONClient("http://unused", "token"))
    with pytest.raises(Exception) as excinfo:
        await server.call_tool("computeMCP_targets", {})
    text = str(excinfo.value)
    assert "gateway_unavailable" in text
    assert "invalid_request" not in text
    assert isinstance(excinfo.value.__cause__, GatewayToolError)

    local_file = tmp_path / "payload.bin"
    local_file.write_bytes(b"data")
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload",
            {
                "target": "hal",
                "local_path": str(local_file),
                "remote_path": "/remote/payload.bin",
            },
        )
    text = str(excinfo.value)
    assert "gateway_unavailable" in text
    assert "invalid_request" not in text
    assert isinstance(excinfo.value.__cause__, GatewayToolError)

    tar_root = tmp_path / "tar-root"
    tar_root.mkdir()
    (tar_root / "a.txt").write_text("A")
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload_tar",
            {
                "target": "hal",
                "local_path": str(tar_root),
                "remote_path": "/remote/tar",
            },
        )
    text = str(excinfo.value)
    assert "gateway_unavailable" in text
    assert "invalid_request" not in text
    assert isinstance(excinfo.value.__cause__, GatewayToolError)


async def test_client_side_timeout_surfaces_structured_gateway_error():
    import asyncio

    from compute_mcp.mcp_server import (
        GatewayClient,
        GatewayToolError,
        build_server,
    )

    class TimeoutResponse:
        async def __aenter__(self):
            raise asyncio.TimeoutError()

        async def __aexit__(self, *args):
            return False

    class TimeoutSession:
        def request(self, *args, **kwargs):
            return TimeoutResponse()

    class TimeoutClient(GatewayClient):
        async def session(self):
            return TimeoutSession()

    client = TimeoutClient("http://unused", "token")
    with pytest.raises(RuntimeError) as excinfo:
        await client.request("POST", "/v1/exec", timeout=5)
    assert "client-side timeout" in str(excinfo.value)

    server = build_server(TimeoutClient("http://unused", "token"))
    cases = (
        (
            "computeMCP_exec",
            {"target": "hal", "command": "true", "timeout": 5},
        ),
        (
            "computeMCP_job_wait",
            {"job_id": "job-" + "0" * 32, "timeout": 5},
        ),
        ("computeMCP_session_read", {"session_id": "s1", "wait": 5}),
    )
    for tool, arguments in cases:
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(tool, arguments)
        text = str(excinfo.value)
        assert text.startswith(f"Error executing tool {tool}"), text
        assert "gateway_unavailable" in text, text
        assert "client-side timeout" in text, text
        cause = excinfo.value.__cause__
        assert isinstance(cause, GatewayToolError)
        assert cause.code == "gateway_unavailable"
        assert "client-side timeout" in cause.message


async def test_file_upload_tar_surfaces_local_io_error(tmp_path):
    from compute_mcp.mcp_server import GatewayToolError, build_server

    class FailingTarClient(RecordingClient):
        async def upload_tar(self, *args, **kwargs):
            raise OSError("simulated local tar read failure")

    root = tmp_path / "tar-root"
    root.mkdir()
    (root / "a.txt").write_text("A")
    server = build_server(FailingTarClient())
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_file_upload_tar",
            {
                "target": "hal",
                "local_path": str(root),
                "remote_path": "/remote/tar",
            },
        )
    text = str(excinfo.value)
    assert "invalid_request" in text
    assert "local file operation failed" in text
    assert "simulated local tar read failure" in text
    assert isinstance(excinfo.value.__cause__, GatewayToolError)


async def test_status_passthrough_includes_slurm_capabilities():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient(
        {
            "name": "rosi",
            "state": "connected",
            "slurm_capabilities": {"operations": ["INSPECT"], "queue_profiles": ["short"]},
        }
    )
    server = build_server(client)
    result = await server.call_tool("computeMCP_status", {"target": "rosi"})
    body = _content(result)
    assert body["slurm_capabilities"]["queue_profiles"] == ["short"]


# -- CLI help surface ---------------------------------------------------------


async def test_status_schema_rejects_extra_and_tools_carry_annotations():
    from compute_mcp.mcp_server import build_server

    tools = {tool.name: tool for tool in await build_server(None).list_tools()}
    assert tools["computeMCP_status"].input_schema.get(
        "additionalProperties"
    ) is False
    for name, tool in tools.items():
        assert tool.annotations is not None, name
        hints = tool.annotations.model_dump(by_alias=True)
        assert "readOnlyHint" in hints and "destructiveHint" in hints, name
        assert not (
            hints["readOnlyHint"] is True and hints["destructiveHint"] is True
        ), name

    def hints(name):
        return tools[name].annotations.model_dump(by_alias=True)

    for name in (
        "computeMCP_targets",
        "computeMCP_status",
        "computeMCP_job_preview",
        "computeMCP_slurm",
        "computeMCP_job_test",
        "computeMCP_job_diagnose",
        "computeMCP_job_list",
        "computeMCP_job_status",
        "computeMCP_job_wait",
    ):
        assert hints(name)["readOnlyHint"] is True, name
        assert hints(name)["destructiveHint"] is False, name
    for name in (
        "computeMCP_job_stop",
        "computeMCP_exec",
        "computeMCP_session_close",
        "computeMCP_file_remove",
    ):
        assert hints(name)["readOnlyHint"] is False, name
        assert hints(name)["destructiveHint"] is True, name

    client = RecordingClient()
    server = build_server(client)
    with pytest.raises(Exception) as excinfo:
        await server.call_tool(
            "computeMCP_status", {"target": "rosi", "extra": 1}
        )
    assert "Extra inputs" in str(excinfo.value)
    assert client.calls == []


async def test_mcp_path_identifiers_reject_hostile_ids_before_request():
    from compute_mcp.mcp_server import build_server

    client = RecordingClient({"ok": True})
    server = build_server(client)
    hostile_jobs = (
        "J/cancel?",
        "../targets/hal/sbatch?",
        "%2e%2e%2fcancel",
        "job-1/../../x",
        "job-1?x=1",
        "..",
        "",
    )
    hostile_sessions = (
        "s/../../x?",
        "s#frag",
        "%2fs",
        "s/../close",
        ".",
        "",
    )
    calls = (
        [("computeMCP_status", {"target": "x/../../jobs/J/cancel?"})]
        + [
            ("computeMCP_job_diagnose", {"job_id": job_id})
            for job_id in hostile_jobs
        ]
        + [
            ("computeMCP_job_status", {"job_id": job_id})
            for job_id in hostile_jobs
        ]
        + [
            ("computeMCP_job_wait", {"job_id": job_id})
            for job_id in hostile_jobs
        ]
        + [
            ("computeMCP_job_stop", {"job_id": job_id})
            for job_id in hostile_jobs
        ]
        + [
            ("computeMCP_session_write", {"session_id": sid, "data": "x"})
            for sid in hostile_sessions
        ]
        + [
            ("computeMCP_session_read", {"session_id": sid})
            for sid in hostile_sessions
        ]
        + [
            ("computeMCP_session_resize", {
                "session_id": sid, "columns": 1, "rows": 1,
            })
            for sid in hostile_sessions
        ]
        + [
            ("computeMCP_session_close", {"session_id": sid})
            for sid in hostile_sessions
        ]
    )
    for tool, arguments in calls:
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(tool, arguments)
        assert "invalid_request" in str(excinfo.value), (tool, arguments)
    assert client.calls == []

    # Safe single-segment identifiers still build the expected paths.
    await server.call_tool(
        "computeMCP_job_status", {"job_id": "job-abc_123"}
    )
    assert client.calls[-1][:2] == ("GET", "/v1/jobs/job-abc_123")
    await server.call_tool(
        "computeMCP_session_write", {"session_id": "-s_1", "data": "x"}
    )
    assert client.calls[-1][:2] == (
        "POST", "/v1/sessions/-s_1/write",
    )

def test_mcp_cli_help_lists_tools_and_rejects_unknown_args(capsys):
    from compute_mcp import mcp_server

    with pytest.raises(SystemExit) as excinfo:
        mcp_server.main(["--help"])
    assert excinfo.value.code == 0
    help_text = capsys.readouterr().out
    assert "usage: computeMCP-mcp" in help_text
    assert "stdio" in help_text
    assert "COMPUTEMCP_GATEWAY" in help_text
    assert "COMPUTEMCP_TOKEN" in help_text
    for name in mcp_server.MCP_TOOL_NAMES:
        assert name in help_text, name

    with pytest.raises(SystemExit) as excinfo:
        mcp_server.main(["--bogus"])
    assert excinfo.value.code == 2
    assert "unrecognized arguments: --bogus" in capsys.readouterr().err


async def test_mcp_help_lists_every_registered_tool(capsys):
    from compute_mcp import mcp_server

    registered = {
        tool.name for tool in await mcp_server.build_server(None).list_tools()
    }
    assert registered == set(mcp_server.MCP_TOOL_NAMES)
    with pytest.raises(SystemExit) as excinfo:
        mcp_server.main(["--help"])
    assert excinfo.value.code == 0
    help_text = capsys.readouterr().out
    for name in sorted(registered):
        assert name in help_text, name


def test_mcp_main_runs_stdio_serving_when_no_help_requested(monkeypatch):
    from compute_mcp import mcp_server

    events = []

    class FakeClient:
        async def close(self):
            events.append("close")

    class FakeServer:
        def run(self, transport):
            events.append(("run", transport))

    monkeypatch.setattr(mcp_server, "_client_from_env", FakeClient)
    monkeypatch.setattr(mcp_server, "build_server", lambda client: FakeServer())
    assert mcp_server.main([]) == 0
    assert events == [("run", "stdio"), "close"]


async def test_v2_selector_fields_are_additive_and_schemas_stay_closed():
    from compute_mcp.mcp_server import build_server

    tools = {tool.name: tool for tool in await build_server(None).list_tools()}
    for name in (
        "computeMCP_job_start",
        "computeMCP_job_preview",
        "computeMCP_slurm",
        "computeMCP_target_draft",
        "computeMCP_job_test",
        "computeMCP_job_diagnose",
    ):
        schema = tools[name].input_schema
        assert schema.get("additionalProperties") is False, name
        assert "environment" in schema["properties"], name
        assert schema["properties"]["environment"]["default"] is None
    # Preset is not part of the closed MCP surface; unknown extras still fail.
    start = tools["computeMCP_job_start"].input_schema
    assert "preset" not in start["properties"]
    assert "preset" not in tools["computeMCP_job_preview"].input_schema["properties"]


async def test_job_preview_docs_clarify_non_reservation():
    from compute_mcp.mcp_server import build_server

    tools = {tool.name: tool for tool in await build_server(None).list_tools()}
    description = tools["computeMCP_job_preview"].description or ""
    assert "preview reserves nothing" in description.lower()
    assert "submitted multi-node allocation reserves" in description
    assert "multi-node preview reserves" not in description.lower()


async def test_release_multi_node_scope_in_mcp_preview_and_start():
    from compute_mcp.mcp_server import build_server

    tools = {tool.name: tool for tool in await build_server(None).list_tools()}
    for name in ("computeMCP_job_start", "computeMCP_job_preview"):
        description = tools[name].description or ""
        assert "first allocated node only" in description, name
        assert "system MPI" in description, name

    client = RecordingClient(
        {"target": "rosi", "planned": {"plan": {"nodes": 2}}}
    )
    server = build_server(client)
    preview = _content(
        await server.call_tool(
            "computeMCP_job_preview",
            {"target": "rosi", "overrides": {"nodes": 2}},
        )
    )
    assert "multi_node_scope" in preview
    assert "reserves 2 nodes" in preview["multi_node_scope"]
    assert "first allocated node only" in preview["multi_node_scope"]

    client.response = {
        "job_id": "J1",
        "state": "pending",
        "resources": {"nodes": 3},
    }
    started = _content(
        await server.call_tool(
            "computeMCP_job_start",
            {"target": "rosi", "kind": "private", "overrides": {"nodes": 3}},
        )
    )
    assert "multi_node_scope" in started
    assert "reserves 3 nodes" in started["multi_node_scope"]
    assert "first allocated node only" in started["multi_node_scope"]

    client.response = {
        "job_id": "J2",
        "state": "pending",
        "resources": {"nodes": 1},
    }
    single = _content(
        await server.call_tool(
            "computeMCP_job_start",
            {"target": "rosi", "kind": "private"},
        )
    )
    assert "multi_node_scope" not in single


async def test_mcp_preview_passes_preset_fields_and_structured_path():
    from compute_mcp.mcp_server import GatewayRequestError, build_server

    preview = {
        "target": "rosi",
        "selector": "rosi-short",
        "physical_target": "rosi",
        "preset": "rosi-short",
        "preset_locks": {"allocation.nodes": 1, "slurm.sbatch.time": 30},
        "preset_binding_digest": "sha256:binding",
        "preset_lock_digest": "sha256:lock",
        "budgets": {"preset": {"alias": "rosi-short", "remaining": 1}},
        "planned": {"plan": {}},
    }
    client = RecordingClient(preview)
    server = build_server(client)
    result = _content(
        await server.call_tool(
            "computeMCP_job_preview",
            {
                "target": "rosi-short",
                "kind": "private",
                "overrides": {"nodes": 1},
                "walltime": "00:30:00",
            },
        )
    )
    assert client.calls[-1][:3] == (
        "POST",
        "/v1/targets/rosi-short/preview",
        {"set": {"nodes": 1}, "walltime": "00:30:00"},
    )
    for key in (
        "selector",
        "physical_target",
        "preset",
        "preset_locks",
        "preset_binding_digest",
        "preset_lock_digest",
        "budgets",
    ):
        assert result[key] == preview[key]

    class FailingClient(RecordingClient):
        async def request(self, method, path, *, json=None, params=None, timeout=None):
            raise GatewayRequestError(
                method,
                path,
                422,
                '{"code":"preset_locked",'
                '"message":"request conflicts with a locked preset value at slurm.sbatch.time",'
                '"path":"slurm.sbatch.time","reason":"value_conflict"}',
            )

    failing = build_server(FailingClient())
    with pytest.raises(Exception) as excinfo:
        await failing.call_tool(
            "computeMCP_job_preview",
            {"target": "rosi-short", "walltime": "00:10:00"},
        )
    text = str(excinfo.value)
    assert "preset_locked" in text
    assert "slurm.sbatch.time" in text
    assert "value_conflict" in text
    assert "00:10:00" not in text


async def test_job_start_and_preview_forward_placement_overrides_identically():
    from compute_mcp.mcp_server import build_server

    overrides = {
        "constraint": "gpu&v100",
        "exclude": "gv[003-004]",
        "nodelist": "123",
    }
    client = RecordingClient({"job_id": "J9", "state": "pending"})
    server = build_server(client)
    started = await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "private",
            "queue": "q-v100",
            "environment": "development",
            "request_id": "placement-mcp-1",
            "overrides": overrides,
        },
    )
    assert _content(started)["job_id"] == "J9"
    start_method, start_path, start_body, _, _ = client.calls[-1]
    assert (start_method, start_path) == ("POST", "/v1/targets/rosi/sbatch")
    assert start_body["set"] == overrides
    assert isinstance(start_body["set"]["nodelist"], str)

    client.response = {"plan_digest": "sha256:" + "a" * 64, "planned": {}}
    previewed = await server.call_tool(
        "computeMCP_job_preview",
        {
            "target": "rosi",
            "kind": "private",
            "queue": "q-v100",
            "environment": "development",
            "overrides": overrides,
        },
    )
    assert _content(previewed)["plan_digest"] == "sha256:" + "a" * 64
    preview_method, preview_path, preview_body, _, _ = client.calls[-1]
    assert (preview_method, preview_path) == ("POST", "/v1/targets/rosi/preview")
    assert preview_body["set"] == start_body["set"]
    assert preview_body["queue"] == start_body["queue"]
    assert preview_body["environment"] == start_body["environment"]
