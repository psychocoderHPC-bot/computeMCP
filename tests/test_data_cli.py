# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""CLI contract tests for data-directory operator/agent commands."""

from __future__ import annotations

import json
import shlex
import urllib.parse

import pytest

from compute_mcp.config import parse_config
from compute_mcp.control import build_parser

A = "data_aaaaaaaaaaaaaaaa"
B = "data_bbbbbbbbbbbbbbbb"
GRANT_ID = "dgrant_123"
REQUEST_ID = "dreq_123"


def make_config():
    return parse_config(
        {
            "config-version": 2,
            "server": {"listen": "127.0.0.1", "port": 2222},
            "clients": {
                "admin": {
                    "token": "x",
                    "admin": True,
                    "access": {"hal": {"max-jobs": 1}},
                }
            },
            "targets": {"hal": {"native_access": True}},
        }
    )


async def _run_cli(monkeypatch, argv, response, *, cfg=None, token="tok"):
    import compute_mcp.control as control_mod

    calls = []
    token_clients = []

    class FakeControl:
        def __init__(self, base, token_value, timeout):
            self.base = base
            self.token = token_value

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, method, path, json_body=None, timeout=None):
            calls.append(("request", method, path, json_body))
            return response

        async def job_request(self, method, path, json_body=None, timeout=None):
            return await self.request(
                method, path, json_body=json_body, timeout=timeout
            )

        async def slurm_request(self, method, path, json_body=None, timeout=None):
            calls.append(("structured", method, path, json_body))
            return response

    cfg = cfg if cfg is not None else make_config()
    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: cfg)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")

    def fake_token(config_path, token_file, client, token_arg):
        token_clients.append(client)
        return token

    monkeypatch.setattr(control_mod, "_resolve_token", fake_token)
    monkeypatch.setattr(control_mod, "Control", FakeControl)
    args = build_parser().parse_args(["--config", "x.toml"] + argv)
    rc = await control_mod._run(args)
    return rc, calls, token_clients


async def _cli_local_error(monkeypatch, argv):
    import compute_mcp.control as control_mod

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            raise AssertionError("gateway must not be contacted")

        async def slurm_request(self, *a, **k):
            raise AssertionError("gateway must not be contacted")

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)
    args = build_parser().parse_args(["--config", "x.toml"] + argv)
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    return excinfo.value.code


def _query(path):
    return urllib.parse.parse_qs(urllib.parse.urlparse(path).query)


def _subcommands(parser):
    for action in parser._actions:
        if hasattr(action, "choices") and action.choices:
            return dict(action.choices)
    raise AssertionError("parser has no subcommands")


REQUEST_PENDING = {
    "request_id": REQUEST_ID,
    "state": "pending",
    "client": "picongpu-agent",
    "target": "jupiter",
    "requested_selector": "jupiter",
    "requested_path": "/project/plasma/input",
    "requested_access": "ro",
    "reason": "Read campaign inputs",
    "created_at": 1700000000.0,
}

REQUEST_APPROVED = {
    "request_id": "dreq_456",
    "state": "approved",
    "client": "picongpu-agent",
    "target": "jupiter",
    "requested_selector": "jupiter-alias",
    "requested_path": "/project/plasma/input",
    "requested_access": "rw",
    "approved_path": "/project/plasma/input",
    "approved_access": "ro",
    "approved_mount_path": "/mounts/input",
    "reason": "Need data",
    "decision_actor": "operator",
    "decision_reason": "read only is enough",
    "created_at": 1700000001.0,
    "decided_at": 1700000002.0,
    "resource_id": A,
    "grant_id": GRANT_ID,
    "grant_state": "active",
    "matched_field": "approved",
}

GRANT = {
    "grant_id": GRANT_ID,
    "state": "active",
    "client": "picongpu-agent",
    "target": "jupiter",
    "native_path": "/project/plasma/input",
    "mount_path": "/mounts/input",
    "access": "ro",
    "resource_id": A,
    "approved_by": "operator",
    "provenance_request": REQUEST_ID,
    "reason": "approved",
    "label": "inputs",
    "revision": 1,
    "resource_revision": 1,
    "approved_at": 1700000002.0,
    "updated_at": 1700000003.0,
    "revoked_by": None,
    "revoked_at": None,
}


# -- parser inventory and documented examples ------------------------------


@pytest.mark.parametrize(
    "argv,expected",
    [
        (["--client", "operator", "--json", "data-requests"], "data-requests"),
        (["data-requests", "--status", "pending"], "data-requests"),
        (["data-requests", "--status", "approved", "--target", "jupiter"], "data-requests"),
        (["data-requests", "--status", "all", "--for-client", "picongpu-agent"], "data-requests"),
        (["data-requests", "--status", "approved", "--approved-by", "operator"], "data-requests"),
        (
            [
                "data-requests", "--status", "approved",
                "--path-regex", "^/project/plasma(/|$)",
                "--client-regex", "^picongpu-",
            ],
            "data-requests",
        ),
        (["data-requests", "--cursor", "c1", "--limit", "10"], "data-requests"),
        (["data-request", REQUEST_ID], "data-request"),
        (["data-approve", REQUEST_ID], "data-approve"),
        (["data-approve", REQUEST_ID, "--read-only"], "data-approve"),
        (["data-approve", REQUEST_ID, "--read-write"], "data-approve"),
        (["data-approve", REQUEST_ID, "--mount-at", "/mounts/input"], "data-approve"),
        (["data-approve", REQUEST_ID, "--path", "/project/plasma/input"], "data-approve"),
        (["data-request-cancel", REQUEST_ID, "--reason", "No longer needed"], "data-request-cancel"),
        (["data-deny", REQUEST_ID, "--reason", "Use the project dataset"], "data-deny"),
        (["data-revoke", GRANT_ID, "--reason", "Campaign finished"], "data-revoke"),
        (
            [
                "data-grant", "jupiter", "--for-client", "picongpu-agent",
                "--path", "/project/plasma/input", "--read-only",
                "--label", "picongpu-input",
            ],
            "data-grant",
        ),
        (["data-grants", "--target", "jupiter", "--for-client", "picongpu-agent"], "data-grants"),
        (
            [
                "--client", "picongpu-agent", "--json", "target-sbatch", "jupiter",
                "--queue", "gpu", "--environment", "picongpu",
                "--request-id", "campaign42-run1",
                "--data-handle", "data_input", "--data-handle", "data_results",
            ],
            "target-sbatch",
        ),
        (["target-sbatch", "jupiter", "--data-handle", "data_input", "--dry-run"], "target-sbatch"),
        (["target-shared", "jupiter", "--data-handle", "data_shared_input", "--dry-run"], "target-shared"),
    ],
)
def test_spec_cli_examples_parse(argv, expected):
    args = build_parser().parse_args(argv)
    assert args.command == expected


def test_new_subcommands_and_flags_exist():
    subcommands = _subcommands(build_parser())
    for command in (
        "data-requests", "data-request", "data-approve", "data-request-cancel",
        "data-deny", "data-revoke", "data-grant", "data-grants",
    ):
        assert command in subcommands
    assert "--data-handle" in {
        option
        for action in subcommands["target-sbatch"]._actions
        for option in action.option_strings
    }
    assert "--data-handle" in {
        option
        for action in subcommands["target-shared"]._actions
        for option in action.option_strings
    }
    # No subcommand --client filter is introduced; --client stays global.
    for command in (
        "data-requests", "data-request", "data-approve", "data-request-cancel",
        "data-deny", "data-revoke", "data-grant", "data-grants",
    ):
        flags = {
            option
            for action in subcommands[command]._actions
            for option in action.option_strings
        }
        assert "--client" not in flags
        if command in ("data-requests", "data-grants"):
            assert "--for-client" in flags
            assert "--client-regex" in flags
            assert "--path" in flags and "--path-regex" in flags
            assert "--approved-by" in flags
            assert "--cursor" in flags and "--limit" in flags


def test_root_client_and_for_client_are_distinct_and_json_is_global(capsys):
    parser = build_parser()
    args = parser.parse_args(
        ["--config", "x.toml", "--client", "operator", "--json",
         "data-requests", "--for-client", "researcher"]
    )
    assert args.client == "operator"
    assert args.for_client == "researcher"
    assert args.json is True
    with pytest.raises(SystemExit) as excinfo:
        parser.parse_args(["--config", "x.toml", "data-requests", "--json"])
    assert excinfo.value.code == 2
    with pytest.raises(SystemExit) as excinfo:
        parser.parse_args(["--config", "x.toml", "data-requests", "--client", "x"])
    assert excinfo.value.code == 2


async def test_root_client_credentials_drive_dispatch_and_for_client_filters(
    monkeypatch, capsys
):
    rc, calls, token_clients = await _run_cli(
        monkeypatch,
        ["--client", "operator", "data-requests", "--for-client", "researcher"],
        {"items": [], "next_cursor": None},
        token="resolved-token",
    )
    assert rc == 0
    assert token_clients == ["operator"]
    assert calls[0][0] == "structured"
    assert calls[0][1:3] == (
        "GET", "/v1/data/requests?status=pending&for_client=researcher&limit=50",
    )
    assert "resolved-token" not in capsys.readouterr().out


def test_status_vocabularies_mutual_exclusion_and_limit_bounds_parse():
    parser = build_parser()
    for argv in (
        ["data-requests", "--status", "active"],
        ["data-requests", "--status", "bogus"],
        ["data-grants", "--status", "pending"],
        ["data-requests", "--for-client", "a", "--client-regex", "b"],
        ["data-requests", "--path", "/a", "--path-regex", "/a"],
        ["data-grants", "--for-client", "a", "--client-regex", "b"],
        ["data-grants", "--path", "/a", "--path-regex", "/a"],
        ["data-requests", "--limit", "0"],
        ["data-requests", "--limit", "201"],
        ["data-requests", "--limit", "nope"],
        ["data-grants", "--limit", "201"],
    ):
        with pytest.raises(SystemExit) as excinfo:
            parser.parse_args(["--config", "x.toml"] + argv)
        assert excinfo.value.code == 2


@pytest.mark.parametrize("flag", ["--client-regex", "--path-regex"])
@pytest.mark.parametrize("value", ["[", "a" * 257, ""])
async def test_invalid_regex_rejected_locally_as_structured_json(
    monkeypatch, capsys, flag, value
):
    code = await _cli_local_error(
        monkeypatch, ["data-requests", flag, value]
    )
    assert code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_regex"
    assert "regular expression" in payload["message"]
    assert len(payload["message"]) < 200


# -- parsing of mode flags and exact ids -----------------------------------


def test_approve_and_grant_mode_flags_parse():
    parser = build_parser()
    base = ["--config", "x.toml"]
    inherited = parser.parse_args(base + ["data-approve", REQUEST_ID])
    assert inherited.read_only is False and inherited.read_write is False
    ro = parser.parse_args(base + ["data-approve", REQUEST_ID, "--read-only"])
    assert ro.read_only is True
    rw = parser.parse_args(base + ["data-approve", REQUEST_ID, "--read-write"])
    assert rw.read_write is True
    for command in ("data-approve", "data-grant"):
        argv = [command, "x"]
        if command == "data-grant":
            argv = [command, "x", "--for-client", "c", "--path", "/p"]
        with pytest.raises(SystemExit):
            parser.parse_args(
                base + argv + ["--read-only", "--read-write"]
            )
    for missing in (
        ["data-grant", "x", "--for-client", "c", "--path", "/p"],
        ["data-grant", "x", "--path", "/p", "--read-only"],
        ["data-grant", "x", "--for-client", "c", "--read-only"],
    ):
        with pytest.raises(SystemExit):
            parser.parse_args(base + missing)


def test_exact_id_positions_and_leading_dash_delimiter():
    parser = build_parser()
    base = ["--config", "x.toml"]
    for argv, attr, expected in (
        (["data-request", REQUEST_ID], "request_id", REQUEST_ID),
        (["data-request", "--", "-abc_def"], "request_id", "-abc_def"),
        (["data-approve", REQUEST_ID], "request_id", REQUEST_ID),
        (["data-approve", "--", "-abc_def"], "request_id", "-abc_def"),
        (["data-request-cancel", REQUEST_ID], "request_id", REQUEST_ID),
        (["data-request-cancel", "--", "-abc_def"], "request_id", "-abc_def"),
        (["data-deny", REQUEST_ID], "request_id", REQUEST_ID),
        (["data-deny", "--", "-abc_def"], "request_id", "-abc_def"),
        (["data-revoke", GRANT_ID], "grant_id", GRANT_ID),
        (["data-revoke", "--", "-abc_def"], "grant_id", "-abc_def"),
    ):
        args = parser.parse_args(base + argv)
        assert getattr(args, attr) == expected
    for argv in (
        ["data-request", "-abc_def"],
        ["data-approve", "-abc_def"],
        ["data-request-cancel", "-abc_def"],
        ["data-deny", "-abc_def"],
        ["data-revoke", "-abc_def"],
    ):
        with pytest.raises(SystemExit) as excinfo:
            parser.parse_args(base + argv)
        assert excinfo.value.code == 2


async def test_leading_dash_exact_id_dispatch_and_regex_mutation_rejected(
    monkeypatch, capsys
):
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-request", "--", "-abc_def"],
        {"request_id": "-abc_def", "state": "pending"},
    )
    assert rc == 0
    assert calls == [
        ("structured", "GET", "/v1/data/requests/-abc_def", None)
    ]
    for argv in (
        ["data-request", ""],
        ["data-deny", "dreq_.*"],
        ["data-revoke", "dgrant_[a-z]+"],
    ):
        code = await _cli_local_error(monkeypatch, argv)
        assert code == 2
        payload = json.loads(capsys.readouterr().err)
        assert payload["code"] == "invalid_request"


# -- dispatch payload and query contract -----------------------------------


async def test_data_request_list_query_defaults_filters_and_and_semantics(
    monkeypatch,
):
    rc, calls, _ = await _run_cli(
        monkeypatch, ["data-requests"], {"items": [], "next_cursor": None}
    )
    assert rc == 0
    assert calls == [
        (
            "structured", "GET",
            "/v1/data/requests?status=pending&limit=50", None,
        )
    ]
    rc, calls, _ = await _run_cli(
        monkeypatch,
        [
            "data-requests", "--status", "approved", "--target", "hal",
            "--for-client", "picongpu-agent", "--path", "/project/input",
            "--approved-by", "operator", "--cursor", "cur1", "--limit", "25",
        ],
        {"items": [], "next_cursor": None},
    )
    q = _query(calls[0][2])
    assert q == {
        "status": ["approved"],
        "target": ["hal"],
        "for_client": ["picongpu-agent"],
        "path": ["/project/input"],
        "approved_by": ["operator"],
        "cursor": ["cur1"],
        "limit": ["25"],
    }
    rc, calls, _ = await _run_cli(
        monkeypatch,
        [
            "data-requests", "--status", "all",
            "--path-regex", "^/project/plasma(/|$)",
            "--client-regex", "^picongpu-",
        ],
        {"items": [], "next_cursor": None},
    )
    q = _query(calls[0][2])
    assert q["path_regex"] == ["^/project/plasma(/|$)"]
    assert q["client_regex"] == ["^picongpu-"]
    assert "path" not in q and "for_client" not in q


async def test_data_grant_list_defaults_and_filters(monkeypatch):
    rc, calls, _ = await _run_cli(
        monkeypatch, ["data-grants"], {"items": [], "next_cursor": None}
    )
    assert rc == 0
    assert calls[0][2] == "/v1/data/grants?status=active&limit=50"
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-grants", "--status", "all", "--target", "hal",
         "--for-client", "picongpu-agent"],
        {"items": [], "next_cursor": None},
    )
    q = _query(calls[0][2])
    assert q["status"] == ["all"]
    assert q["target"] == ["hal"]
    assert q["for_client"] == ["picongpu-agent"]


async def test_data_request_detail_and_mutations_dispatch(monkeypatch):
    rc, calls, _ = await _run_cli(
        monkeypatch, ["data-request", REQUEST_ID], REQUEST_PENDING
    )
    assert calls == [
        ("structured", "GET", f"/v1/data/requests/{REQUEST_ID}", None)
    ]

    # Mode inheritance sends an empty object (no access override).
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-approve", REQUEST_ID],
        dict(REQUEST_APPROVED, requested_access="ro", approved_access="ro"),
    )
    assert calls == [
        (
            "structured", "POST",
            f"/v1/data/requests/{REQUEST_ID}/approve", {},
        )
    ]
    # Full override payload.
    rc, calls, _ = await _run_cli(
        monkeypatch,
        [
            "data-approve", REQUEST_ID, "--read-write",
            "--path", "/corrected/path", "--mount-at", "/mounts/input",
            "--label", "inputs", "--reason", "approved by operator",
        ],
        REQUEST_APPROVED,
    )
    assert calls == [
        (
            "structured", "POST",
            f"/v1/data/requests/{REQUEST_ID}/approve",
            {
                "access": "rw",
                "path": "/corrected/path",
                "mount_at": "/mounts/input",
                "label": "inputs",
                "reason": "approved by operator",
            },
        )
    ]
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-approve", REQUEST_ID, "--read-only"],
        REQUEST_APPROVED,
    )
    assert calls[0][3] == {"access": "ro"}

    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-request-cancel", REQUEST_ID, "--reason", "No longer needed"],
        {"request_id": REQUEST_ID, "state": "cancelled"},
    )
    assert calls == [
        (
            "structured", "POST",
            f"/v1/data/requests/{REQUEST_ID}/cancel",
            {"reason": "No longer needed"},
        )
    ]
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-request-cancel", REQUEST_ID],
        {"request_id": REQUEST_ID, "state": "cancelled"},
    )
    assert calls[0][3] == {}

    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-deny", REQUEST_ID, "--reason", "Use the project dataset"],
        {"request_id": REQUEST_ID, "state": "denied"},
    )
    assert calls == [
        (
            "structured", "POST",
            f"/v1/data/requests/{REQUEST_ID}/deny",
            {"reason": "Use the project dataset"},
        )
    ]

    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-revoke", GRANT_ID, "--reason", "Campaign finished"],
        {
            "grant": GRANT,
            "affected": {"queued": ["J1"], "in_flight": [], "running": ["J2"]},
        },
    )
    assert calls == [
        (
            "structured", "POST",
            f"/v1/data/grants/{GRANT_ID}/revoke",
            {"reason": "Campaign finished"},
        )
    ]
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["data-revoke", GRANT_ID],
        {"grant": GRANT, "affected": {"queued": [], "in_flight": [], "running": []}},
    )
    assert calls[0][3] == {}


async def test_data_grant_dispatch_payload_and_physical_target(monkeypatch):
    rc, calls, _ = await _run_cli(
        monkeypatch,
        [
            "data-grant", "jupiter", "--for-client", "picongpu-agent",
            "--path", "/project/plasma/input", "--read-only",
            "--mount-at", "/mounts/input", "--label", "inputs",
            "--reason", "prepared dataset",
        ],
        GRANT,
    )
    assert rc == 0
    assert calls == [
        (
            "structured", "POST", "/v1/data/grants",
            {
                "target": "jupiter",
                "for_client": "picongpu-agent",
                "path": "/project/plasma/input",
                "access": "ro",
                "mount_at": "/mounts/input",
                "label": "inputs",
                "reason": "prepared dataset",
            },
        )
    ]
    rc, calls, _ = await _run_cli(
        monkeypatch,
        [
            "data-grant", "hal", "--for-client", "picongpu-agent",
            "--path", "/project/out", "--read-write",
        ],
        dict(GRANT, access="rw"),
    )
    assert calls[0][3] == {
        "target": "hal",
        "for_client": "picongpu-agent",
        "path": "/project/out",
        "access": "rw",
    }


# -- rendering -------------------------------------------------------------


async def test_data_requests_text_and_json_rendering_and_suggested_command(
    monkeypatch, capsys
):
    body = {"items": [REQUEST_PENDING, REQUEST_APPROVED], "next_cursor": "cur-x"}
    rc, _, _ = await _run_cli(monkeypatch, ["data-requests", "--status", "all"], body)
    assert rc == 0
    out = capsys.readouterr().out
    for token in (
        REQUEST_ID, "dreq_456", "pending", "approved", "picongpu-agent",
        "jupiter", "jupiter-alias", "/project/plasma/input",
        "/mounts/input", "Read campaign inputs", "1700000000",
        "next_cursor: cur-x",
        f"approve: computeMCP-gatewayctl data-approve {REQUEST_ID}",
    ):
        assert token in out
    # Only pending requests carry the suggested approval command.
    assert out.count("data-approve") == 1

    rc, _, _ = await _run_cli(
        monkeypatch, ["--json", "data-requests", "--status", "all"], body
    )
    out = capsys.readouterr().out
    assert json.loads(out) == body
    assert out.startswith("{\n  ")

    quoted_id = "dreq_weird id'x"
    rc, _, _ = await _run_cli(
        monkeypatch,
        ["data-requests"],
        {"items": [dict(REQUEST_PENDING, request_id=quoted_id)], "next_cursor": None},
    )
    out = capsys.readouterr().out
    line = [ln for ln in out.splitlines() if ln.startswith("approve: ")][0]
    command = line[len("approve: "):]
    assert shlex.split(command) == [
        "computeMCP-gatewayctl", "data-approve", quoted_id,
    ]
    assert shlex.quote(quoted_id) in command


async def test_data_request_detail_and_approve_rendering(monkeypatch, capsys):
    await _run_cli(monkeypatch, ["data-request", "dreq_456"], REQUEST_APPROVED)
    out = capsys.readouterr().out
    for token in (
        "request_id: dreq_456", "state: approved", "client: picongpu-agent",
        "target: jupiter", "selector: jupiter-alias",
        "requested_path: /project/plasma/input", "requested_access: rw",
        "effective_path: /project/plasma/input", "effective_access: ro",
        "destination: /mounts/input", "decision_actor: operator",
        "decision_reason: read only is enough", f"resource_id: {A}",
        f"grant_id: {GRANT_ID}", "grant_state: active",
        "matched_field: approved",
    ):
        assert token in out

    # Explicit elevation ro -> rw is highlighted.
    await _run_cli(
        monkeypatch,
        ["data-approve", "dreq_456", "--read-write"],
        dict(REQUEST_APPROVED, requested_access="ro", approved_access="rw"),
    )
    out = capsys.readouterr().out
    assert "elevation: requested ro -> approved rw" in out
    assert "effective_access: rw" in out

    # Non-elevating approval has no elevation banner.
    await _run_cli(
        monkeypatch,
        ["data-approve", "dreq_456"],
        dict(REQUEST_APPROVED, requested_access="ro", approved_access="ro"),
    )
    out = capsys.readouterr().out
    assert "elevation:" not in out


async def test_data_grants_listing_and_grant_detail_rendering(
    monkeypatch, capsys
):
    body = {"items": [GRANT], "next_cursor": None}
    await _run_cli(monkeypatch, ["data-grants", "--status", "all"], body)
    out = capsys.readouterr().out
    for token in (
        GRANT_ID, "picongpu-agent", "jupiter", "/project/plasma/input",
        "/mounts/input", "ro", "active", A, "operator", REQUEST_ID,
    ):
        assert token in out
    await _run_cli(monkeypatch, ["--json", "data-grants"], body)
    assert json.loads(capsys.readouterr().out) == body

    await _run_cli(monkeypatch, ["data-grant", "jupiter", "--for-client", "x",
                                 "--path", "/p", "--read-only"], GRANT)
    out = capsys.readouterr().out
    for token in (
        f"grant_id: {GRANT_ID}", "state: active", "client: picongpu-agent",
        "target: jupiter", "native_path: /project/plasma/input",
        "mount_path: /mounts/input", "access: ro", f"resource_id: {A}",
        "approved_by: operator", f"provenance_request: {REQUEST_ID}",
    ):
        assert token in out


async def test_data_revoke_rendering_shows_affected_job_lists(
    monkeypatch, capsys
):
    body = {
        "grant": dict(GRANT, state="revoked", revoked_by="operator"),
        "affected": {"queued": ["J1", "J2"], "in_flight": [], "running": ["J3"]},
    }
    await _run_cli(
        monkeypatch, ["data-revoke", GRANT_ID, "--reason", "done"], body
    )
    out = capsys.readouterr().out
    assert f"revoked_grant: {GRANT_ID}" in out
    assert "state: revoked" in out
    assert "affected.queued: J1, J2" in out
    assert "affected.in_flight: (none)" in out
    assert "affected.running: J3" in out
    assert "reason: approved" in out


async def test_tokens_are_never_printed(monkeypatch, capsys):
    secret = "SUPER_SECRET_TOKEN_VALUE"
    await _run_cli(
        monkeypatch,
        ["--json", "data-requests"],
        {"items": [REQUEST_PENDING], "next_cursor": None},
        token=secret,
    )
    assert secret not in capsys.readouterr().out
    await _run_cli(
        monkeypatch,
        ["data-approve", REQUEST_ID],
        REQUEST_APPROVED,
        token=secret,
    )
    captured = capsys.readouterr()
    assert secret not in captured.out
    assert secret not in captured.err


# -- gateway error mapping -------------------------------------------------


class _FakeHTTPResponse:
    def __init__(self, status: int, text: str):
        self.status = status
        self._text = text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def text(self):
        return self._text


class _FakeHTTPSession:
    def __init__(self, status: int, text: str):
        self._status = status
        self._text = text

    def request(self, *args, **kwargs):
        return _FakeHTTPResponse(self._status, self._text)


async def test_structured_gateway_error_maps_to_json_stderr_exit_1(capsys):
    import compute_mcp.control as control_mod

    control = control_mod.Control("http://x", "tok", 5.0)
    control._session = _FakeHTTPSession(
        403, json.dumps({"code": "data_access_denied", "message": "admin required"})
    )
    with pytest.raises(SystemExit) as excinfo:
        await control.slurm_request("GET", "/v1/data/requests")
    assert excinfo.value.code == 1
    assert json.loads(capsys.readouterr().err) == {
        "code": "data_access_denied",
        "message": "admin required",
    }


async def test_data_dispatch_uses_structured_request_and_surfaces_error(
    monkeypatch, capsys
):
    import compute_mcp.control as control_mod

    class ErrorControl:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            raise AssertionError("data commands must use the structured path")

        async def slurm_request(self, *a, **k):
            payload = {"code": "request_state_conflict", "message": "already decided"}
            print(json.dumps(payload, sort_keys=True), file=__import__("sys").stderr)
            raise SystemExit(1)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", ErrorControl)
    args = build_parser().parse_args(
        ["--config", "x.toml", "data-approve", REQUEST_ID]
    )
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert excinfo.value.code == 1
    assert json.loads(capsys.readouterr().err)["code"] == "request_state_conflict"


# -- target-sbatch / target-shared data handles ----------------------------


JOB = {
    "job_id": "J1",
    "state": "submitted",
    "target": "hal",
    "kind": "private",
}
PREVIEW = {"target": "hal", "connected": False, "planned": {"plan": {}}}
SHARED_OK = {
    "name": "hal",
    "state": "connected",
    "active_route": "hal",
    "job": {"job_id": "sh1", "state": "running", "target": "hal"},
}


async def test_target_sbatch_data_handles_normalized_dry_run_and_submit(
    monkeypatch,
):
    rc, calls, _ = await _run_cli(
        monkeypatch,
        [
            "target-sbatch", "hal", "--queue", "gpu", "--environment", "picongpu",
            "--request-id", "run1", "--data-handle", B, "--data-handle", A,
        ],
        JOB,
    )
    assert rc == 0
    assert calls[0][0] == "structured"
    assert calls[0][1:3] == ("POST", "/v1/targets/hal/sbatch")
    body = calls[0][3]
    assert body["data_handles"] == [A, B]
    assert body["queue"] == "gpu"
    assert body["request_id"] == "run1"

    # Reverse argument order yields the same sorted normalized list.
    _, calls2, _ = await _run_cli(
        monkeypatch,
        ["target-sbatch", "hal", "--data-handle", A, "--data-handle", B],
        JOB,
    )
    assert calls2[0][3]["data_handles"] == [A, B]
    assert calls2[0][0] == "structured"

    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["target-sbatch", "hal", "--data-handle", B, "--data-handle", A, "--dry-run"],
        PREVIEW,
    )
    assert rc == 0
    assert calls == [
        (
            "structured", "POST", "/v1/targets/hal/preview",
            {"data_handles": [A, B]},
        )
    ]


async def test_target_sbatch_without_data_handles_keeps_existing_body(
    monkeypatch,
):
    rc, calls, _ = await _run_cli(
        monkeypatch, ["target-sbatch", "hal", "--set", "nodes=2"], JOB
    )
    assert rc == 0
    # Existing non-managed payload path stays on the legacy request method.
    assert calls == [
        ("request", "POST", "/v1/targets/hal/sbatch", {"set": {"nodes": 2}})
    ]


async def test_target_shared_data_handles_dry_run_and_submit(monkeypatch):
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["target-shared", "hal", "--data-handle", B, "--data-handle", A, "--dry-run"],
        PREVIEW,
    )
    assert rc == 0
    assert calls == [
        (
            "structured", "POST", "/v1/targets/hal/preview",
            {"data_handles": [A, B]},
        )
    ]
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["target-shared", "hal", "--data-handle", A],
        SHARED_OK,
    )
    assert rc == 0
    assert calls[0][1:3] == ("POST", "/v1/targets/hal/shared")
    assert calls[0][3]["data_handles"] == [A]


@pytest.mark.parametrize(
    "handles",
    [
        [A, A],
        ["data_short"],
        ["not-a-handle"],
        [""],
        [f"data_{index:016d}" for index in range(33)],
    ],
)
async def test_data_handle_duplicates_invalid_and_oversize_rejected_locally(
    monkeypatch, capsys, handles
):
    argv = ["target-sbatch", "hal"]
    for handle in handles:
        argv.extend(["--data-handle", handle])
    code = await _cli_local_error(monkeypatch, argv)
    assert code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_request"


async def test_target_shared_rejects_invalid_handle_before_http(
    monkeypatch, capsys
):
    code = await _cli_local_error(
        monkeypatch,
        ["target-shared", "hal", "--data-handle", "data_short", "--dry-run"],
    )
    assert code == 2
    assert json.loads(capsys.readouterr().err)["code"] == "invalid_request"


async def test_set_never_accepts_mount_overrides(monkeypatch, capsys):
    for key in ("mounts", "mount", "mount-at", "data-handles"):
        code = await _cli_local_error(
            monkeypatch,
            ["target-sbatch", "hal", "--set", f"{key}=/tmp/data"],
        )
        assert code == 2
        assert json.loads(capsys.readouterr().err)["code"] == "invalid_request"


# -- existing enrollment approve/deny behavior unaffected -------------------


def test_existing_enrollment_parser_leading_dash_unchanged():
    parser = build_parser()
    for argv in (
        ["approve", "-abc_def"],
        ["approve", "--", "-abc_def"],
        ["approve", "--request-id", "-abc_def"],
        ["deny", "-abc_def"],
    ):
        args = parser.parse_args(["--config", "x.toml"] + argv)
        assert args.request_id == "-abc_def"


async def test_existing_enrollment_approve_deny_dispatch_unchanged(
    monkeypatch, capsys
):
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["deny", "-abc_def"],
        {"request_id": "-abc_def"},
    )
    assert rc == 0
    assert calls == [
        ("request", "POST", "/v1/enroll-requests/-abc_def/deny", None)
    ]
    rc, calls, _ = await _run_cli(
        monkeypatch,
        ["approve", "req", "--access-target", "rosi=max-jobs=1"],
        {"request_id": "req", "client_id": "alpaka"},
    )
    assert calls == [
        (
            "request", "POST", "/v1/enroll-requests/req/approve",
            {"access": {"rosi": {"max-jobs": 1}}},
        )
    ]
    from compute_mcp.control import _render_enrollments

    text = _render_enrollments(
        {"pending": [{"request_id": "req-hal", "client_id": "alpaka",
                      "targets": ["hal"], "status": "pending"}]}
    )
    assert "computeMCP-gatewayctl approve req-hal" in text
    assert "data-approve" not in text
