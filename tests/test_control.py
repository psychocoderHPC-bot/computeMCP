# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
import argparse
import json
import shlex

import pytest

from compute_mcp.config import parse_config
from compute_mcp.control import (
    DEFAULT_TIMEOUT,
    PROVISION_HANDSHAKE_MARGIN,
    _alias_definition,
    _alias_physical_target,
    _resolve_gateway,
    _resolve_timeout,
    build_parser,
)


def make_config(targets=None, **server):
    targets = targets or {}
    raw = {
        "config-version": 2,
        "server": {"listen": "127.0.0.1", "port": 2222, **server},
        "clients": {
            "admin": {
                "token": "x",
                "admin": True,
                "access": {
                    name: {"max-jobs": 1} for name in targets
                },
            }
        },
        "targets": targets,
    }
    return parse_config(raw)


def make_config_with_target(provision_timeout=900.0):
    return make_config(
        targets={
            "hal": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 2222,
                "user": "agent",
                "provision_timeout": provision_timeout,
                "native_access": True,
            }
        }
    )


def make_inherited_alias_config(provision_timeout=1200.0):
    import copy

    from test_slurm_draft_v2 import base_v2_raw

    raw = copy.deepcopy(base_v2_raw())
    raw["targets"]["rosi"]["provision_timeout"] = provision_timeout
    raw["presets"] = {
        "rosi-base": {
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
            "slurm": {"sbatch": {"time": "02:00:00"}},
        },
        "rosi-inherited": {
            "inherits": "rosi-base",
            "slurm": {"sbatch": {"time": "00:30:00"}},
        },
    }
    raw["clients"]["alpaka"]["presets"] = {
        "rosi-inherited": {"max-jobs": 1}
    }
    return parse_config(raw)


def test_resolve_gateway_from_config(monkeypatch):
    # Hermetic: the ambient COMPUTEMCP_GATEWAY must not override the config value.
    monkeypatch.delenv("COMPUTEMCP_GATEWAY", raising=False)
    cfg = make_config()
    assert _resolve_gateway(cfg, None) == "http://127.0.0.1:2222"


def test_resolve_gateway_wildcard_binds_loopback(monkeypatch):
    monkeypatch.delenv("COMPUTEMCP_GATEWAY", raising=False)
    cfg = make_config(listen="0.0.0.0")
    assert _resolve_gateway(cfg, None) == "http://127.0.0.1:2222"


def test_resolve_gateway_brackets_ipv6_listen(monkeypatch):
    monkeypatch.delenv("COMPUTEMCP_GATEWAY", raising=False)
    cfg = make_config(listen="::1")
    assert _resolve_gateway(cfg, None) == "http://[::1]:2222"


def test_resolve_gateway_override_and_env(monkeypatch):
    cfg = make_config()
    assert _resolve_gateway(cfg, "http://example:9/").rstrip("/") == "http://example:9"
    monkeypatch.setenv("COMPUTEMCP_GATEWAY", "http://env:1")
    assert _resolve_gateway(cfg, None) == "http://env:1"


def test_parser_accepts_all_commands():
    parser = build_parser()
    base = ["--config", "x.toml"]
    for argv in (
        ["status"], ["status", "hal"], ["targets"], ["clients"],
        ["sessions"], ["sessions", "hal"], ["sessions", "--all"],
        ["sessions", "--client", "alpaka"], ["reload"],
        ["client", "alpaka"],
        ["target-connect", "hal"], ["target-refresh", "hal"], ["target-stop", "hal"],
        ["target-disable", "hal"], ["target-enable", "hal"],
        ["client-connect", "alpaka"], ["client-refresh", "alpaka"],
        ["client-stop", "alpaka"], ["client-kill", "alpaka"],
    ):
        args = parser.parse_args(base + argv)
        assert args.command == argv[0]
    assert parser.parse_args(base + ["status", "hal"]).target == "hal"
    sessions_args = parser.parse_args(
        base + ["sessions", "hal", "--all", "--client", "alpaka"]
    )
    assert sessions_args.target == "hal"
    assert sessions_args.session_all is True
    assert sessions_args.session_client == "alpaka"


# -- CLI: --2fa factor threading and warning rendering -----------------------

def test_parser_parses_2fa_flag():
    parser = build_parser()
    args = parser.parse_args(
        ["--config", "x.toml", "target-connect", "hal", "--2fa"]
    )
    assert args.command == "target-connect"
    assert args.use_2fa is True
    assert not hasattr(args, "factor")
    with pytest.raises(SystemExit):
        parser.parse_args(
            ["--config", "x.toml", "target-refresh", "--2fa", "hal"]
        )


async def _run_control(monkeypatch, argv, response, cfg=None):
    """Drive control._run with a fake Control that records requests."""
    import compute_mcp.control as control_mod

    calls = []
    timeouts = []

    cfg = cfg if cfg is not None else make_config()

    class FakeControl:
        def __init__(self, base, token, timeout):
            self.base = base
            self.token = token

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, method, path, json_body=None, timeout=None):
            calls.append((method, path, json_body))
            timeouts.append(timeout)
            return response

        async def job_request(self, method, path, json_body=None, timeout=None):
            return await self.request(
                method, path, json_body=json_body, timeout=timeout
            )

        async def slurm_request(self, method, path, json_body=None, timeout=None):
            return await self.request(
                method, path, json_body=json_body, timeout=timeout
            )

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: cfg)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", FakeControl)
    monkeypatch.setattr(control_mod, "prompt_factor", lambda: "SECRET")

    args = build_parser().parse_args(["--config", "x.toml"] + argv)
    rc = await control_mod._run(args)
    assert rc == 0
    return calls, timeouts


async def _run_control_local_error(monkeypatch, argv, cfg=None):
    """Drive control._run expecting a local structured error, not HTTP."""
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

    if cfg is None:
        cfg = make_config()
    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: cfg)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)

    args = build_parser().parse_args(["--config", "x.toml"] + argv)
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    return excinfo.value.code, calls


@pytest.mark.parametrize("console", [False, True], ids=["gatewayctl", "console"])
async def test_status_separates_long_columns(monkeypatch, capsys, console):
    from compute_mcp.gateway import Gateway

    name = "long-ubuntu-nvidia-build"
    route = "compute@login.example.org"
    gateway = Gateway(
        make_config(
            targets={
                "short": {"native_access": True},
                name: {"native_access": True},
            }
        )
    )
    gateway.runtimes[name].active_route = route
    gateway.runtimes[name].state = "connected"
    if console:
        await gateway._console_command("status")
    else:
        targets = [gateway.public_status(t) for t in gateway.config.targets]
        await _run_control(monkeypatch, ["status"], {"targets": targets})

    header, short, long = capsys.readouterr().out.splitlines()
    assert short.index("disconnected") == header.index("STATE")
    assert long.split()[:4] == [name, "connected", route, "-"]


@pytest.mark.parametrize("console", [False, True], ids=["gatewayctl", "console"])
async def test_status_shows_a_suspended_target(monkeypatch, capsys, console):
    from compute_mcp.gateway import Gateway

    gateway = Gateway(
        make_config(
            targets={
                "builder": {"native_access": True, "enabled": False},
                "tester": {"native_access": True},
            }
        )
    )
    rows = [gateway.public_status(name) for name in gateway.config.targets]
    if console:
        await gateway._console_command("status")
    else:
        await _run_control(monkeypatch, ["status"], {"targets": rows})
    _header, builder, tester = capsys.readouterr().out.splitlines()
    assert builder.split()[:2] == ["builder", "suspended"]
    assert tester.split()[:2] == ["tester", "disconnected"]


@pytest.mark.parametrize(
    "action,enabled,state", [("enable", True, "enabled"), ("disable", False, "suspended")]
)
async def test_target_switch_posts_one_request(
    monkeypatch, capsys, action, enabled, state
):
    status = {"name": "hal", "enabled": enabled, "state": "disconnected"}
    argv = [f"target-{action}", "--", "hal"]
    calls, _ = await _run_control(monkeypatch, ["--json", *argv], status)
    assert calls == [("POST", f"/v1/targets/hal/{action}", None)]
    assert json.loads(capsys.readouterr().out) == status
    await _run_control(monkeypatch, argv, status)
    assert capsys.readouterr().out.strip() == f"hal -> {state}"


async def test_client_revoke_sends_the_reviewed_fingerprint(monkeypatch, capsys):
    fingerprint = "sha256:0123456789ab"
    response = {"client": "worker", "revoked": True, "closed": 2}
    argv = ["client-revoke", "--fingerprint", fingerprint, "--", "worker"]
    calls, _ = await _run_control(monkeypatch, ["--json", *argv], response)
    assert calls == [
        ("POST", "/v1/clients/worker/revoke", {"token_fingerprint": fingerprint})
    ]
    assert json.loads(capsys.readouterr().out) == response
    await _run_control(monkeypatch, argv, response)
    assert capsys.readouterr().out == "revoked worker; closed 2 session(s)\n"


def test_client_revoke_requires_the_fingerprint():
    with pytest.raises(SystemExit):
        build_parser().parse_args(["client-revoke", "worker"])


async def test_status_diagnoses_configured_targets_hidden_by_acl(
    monkeypatch, capsys
):
    cfg = make_config(
        targets={
            "hal": {"native_access": True},
            "rosi": {"native_access": True},
        }
    )
    await _run_control(monkeypatch, ["status"], {"targets": []}, cfg=cfg)
    out = capsys.readouterr().out
    assert "gateway response omitted configured target(s)" in out
    assert "admin client 'admin'" in out
    assert "computeMCP-gatewayctl reload" in out
    assert "hal" in out and "rosi" in out
    assert "does not grant target access" not in out

    # --json keeps the raw payload clean.
    await _run_control(monkeypatch, ["--json", "status"], {"targets": []}, cfg=cfg)
    assert json.loads(capsys.readouterr().out) == {"targets": []}


async def test_targets_diagnoses_empty_hidden_targets_only_when_empty(
    monkeypatch, capsys
):
    cfg = make_config(
        targets={
            "hal": {"native_access": True},
            "rosi": {"native_access": True},
        }
    )
    await _run_control(monkeypatch, ["targets"], {"targets": []}, cfg=cfg)
    out = capsys.readouterr().out
    assert "gateway response omitted configured target(s)" in out
    assert "admin client 'admin'" in out
    assert "computeMCP-gatewayctl reload" in out

    # A partially visible target list is not empty; no extra diagnostic.
    await _run_control(
        monkeypatch,
        ["targets"],
        {"targets": [{"name": "hal", "state": "disconnected"}]},
        cfg=cfg,
    )
    out = capsys.readouterr().out
    assert "hal" in out
    assert "note:" not in out


async def test_status_visibility_hint_partial_admin_and_non_admin_count(
    monkeypatch, capsys
):
    raw = {
        "config-version": 2,
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {
            "alpaka": {
                "token": "x",
                "access": {"hal": {}},
            },
            "admin": {
                "token": "y",
                "admin": True,
                "access": {"hal": {}},
            },
        },
        "targets": {
            "hal": {"native_access": True},
            "hidden-target": {"native_access": True},
        },
    }
    cfg = parse_config(raw)
    response = {"targets": [{"name": "hal", "state": "disconnected"}]}

    await _run_control(
        monkeypatch, ["--client", "admin", "status"], response, cfg=cfg
    )
    out = capsys.readouterr().out
    note_lines = [line for line in out.splitlines() if line.startswith("note:")]
    assert len(note_lines) == 1
    note = note_lines[0]
    assert "hidden-target" in note
    assert "hal" not in note
    assert "gateway response omitted configured target(s)" in note
    assert "computeMCP-gatewayctl reload" in note
    assert "does not grant target access" not in note

    await _run_control(
        monkeypatch, ["--client", "alpaka", "status"], response, cfg=cfg
    )
    out = capsys.readouterr().out
    note_lines = [line for line in out.splitlines() if line.startswith("note:")]
    assert len(note_lines) == 1
    note = note_lines[0]
    assert "1 target(s)" in note
    assert "2 target(s)" not in note
    assert "not visible to client 'alpaka'" in note
    assert "hidden-target" not in note
    assert "[clients.alpaka.access.<target>]" in note
    assert "computeMCP-gatewayctl reload" in note
    assert "does not grant target access" not in note


async def test_status_visibility_hint_absent_when_all_targets_visible(
    monkeypatch, capsys
):
    cfg = make_config(targets={"hal": {"native_access": True}})
    response = {"targets": [{"name": "hal", "state": "disconnected"}]}
    await _run_control(monkeypatch, ["status"], response, cfg=cfg)
    out = capsys.readouterr().out
    assert "note:" not in out

    await _run_control(monkeypatch, ["--json", "targets"], response, cfg=cfg)
    assert json.loads(capsys.readouterr().out) == response


async def test_targets_json_with_hidden_config_targets_is_bare_json(
    monkeypatch, capsys
):
    cfg = make_config(
        targets={
            "hal": {"native_access": True},
            "hidden-target": {"native_access": True},
        }
    )
    await _run_control(monkeypatch, ["--json", "targets"], {"targets": []}, cfg=cfg)
    out = capsys.readouterr().out
    assert json.loads(out) == {"targets": []}
    assert "note:" not in out


async def test_control_status_target_detail(monkeypatch, capsys):
    status = {
        "name": "hal",
        "state": "connected",
        "active_route": "hal",
        "local_port": 2222,
        "provisioned_endpoint": "127.0.0.1:2222",
        "last_error": "previous provision failed",
        "connected_since": "2026-12-17T12:00:00+00:00",
        "awaiting_factor": False,
        "needs_refresh": False,
        "clients": 2,
        "sharing": "shared",
        "node_info": ["GPU nvidia"],
        "agent": [{"agent": "helper", "model": "m1"}],
        "environment_of": None,
        "container_limits": None,
        "resolved_plan": None,
        "resolved_overrides": {},
    }
    calls, _ = await _run_control(
        monkeypatch, ["status", "hal"], status
    )
    assert calls == [("GET", "/v1/targets/hal", None)]
    out = capsys.readouterr().out
    assert "name: hal" in out
    assert "state: connected" in out
    assert "active_route: hal" in out
    assert "clients: 2" in out
    assert "provisioned_endpoint: 127.0.0.1:2222" in out
    assert "last_error: previous provision failed" in out

    calls, _ = await _run_control(
        monkeypatch, ["--json", "status", "hal"], status
    )
    assert calls == [("GET", "/v1/targets/hal", None)]
    assert json.loads(capsys.readouterr().out) == status


async def test_control_sessions_scopes_and_admin_filters(monkeypatch, capsys):
    session = {
        "session_id": "s1",
        "client": "alpaka",
        "target": "hal",
        "idle": "0s",
        "connection": "",
    }
    cases = (
        (["sessions"], "/v1/sessions"),
        (["sessions", "hal"], "/v1/sessions?target=hal"),
        (["sessions", "--all"], "/v1/sessions?all=true"),
        (["sessions", "--client", "alpaka"], "/v1/sessions?client=alpaka"),
        (
            ["sessions", "hal", "--all", "--client", "alpaka"],
            "/v1/sessions?target=hal&all=true&client=alpaka",
        ),
    )
    for argv, expected_path in cases:
        calls, _ = await _run_control(
            monkeypatch, argv, {"sessions": [session]}
        )
        assert calls == [("GET", expected_path, None)]
        out = capsys.readouterr().out
        assert "s1" in out
        assert "client=alpaka" in out


async def test_control_client_kill_rejects_target_before_http(monkeypatch, capsys):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)
    args = build_parser().parse_args(
        ["--config", "x.toml", "client-kill", "alpaka", "hal"]
    )
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert excinfo.value.code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_request"
    assert "target" in payload["message"]
    assert calls == []


async def test_control_client_kill_without_target_closes_all_sessions(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch, ["client-kill", "alpaka"], {"closed": 2}
    )
    assert calls == [
        ("GET", "/v1/clients/alpaka", None),
        ("DELETE", "/v1/clients/alpaka/sessions", None),
    ]


async def test_control_target_connect_sends_factor(monkeypatch, capsys):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-connect", "hal", "--2fa"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [
        ("POST", "/v1/targets/hal/connect", {"factor": "SECRET"}),
    ]


async def test_control_dry_run_posts_preview_and_prints_labeled_block(monkeypatch, capsys):
    preview_body = {
        "target": "hal",
        "connected": False,
        "planned": {
            "plan": {
                "nodes": 1,
                "cpus_per_node": 16,
                "gpus_per_node": 1,
                "memory_per_node_mib": 189000,
                "exclusive": False,
                "mode": "gpu-proportional",
            },
            "defaults_used": True,
            "manual": {"sbatch": {"ntasks-per-node": 1}, "srun": {}},
        },
        "sbatch_args": ["--ntasks-per-node=1", "--gres=gpu:1"],
        "srun_args": [],
        "provision_env": {
            "COMPUTEMCP_SBATCH_ARGS": "--ntasks-per-node=1\n--gres=gpu:1",
            "COMPUTEMCP_SRUN_ARGS": "",
        },
        "would_emit": {"sbatch": [], "srun": [], "not_emitted": ["memory-per-node"]},
    }
    calls, _ = await _run_control(
        monkeypatch,
        ["target-connect", "hal", "--dry-run", "--set", "gpus-per-node=1"],
        preview_body,
    )
    # Dry-run hits /preview, never /connect, and keeps the {"set": ...} body.
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/preview",
            {"set": {"gpus-per-node": 1}},
        ),
    ]


async def test_control_set_body_and_back_compat(monkeypatch):
    # With --set, the body carries "set": overrides
    calls, _ = await _run_control(
        monkeypatch,
        ["target-connect", "hal", "--set", "nodes=2", "--set", "gpus-per-node=1"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/connect",
            {"set": {"nodes": 2, "gpus-per-node": 1}},
        ),
    ]

    # Back-compat: no body when no --set and no --2fa
    calls, _ = await _run_control(
        monkeypatch,
        ["target-connect", "hal"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [("POST", "/v1/targets/hal/connect", None)]


async def test_control_set_with_factor_combined_body(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-connect", "hal", "--2fa", "--set", "nodes=2"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/connect",
            {"factor": "SECRET", "set": {"nodes": 2}},
        ),
    ]
    import io, sys
    # factor must never be echoed on stdout — just check the call body
    body_captured = calls[0][2]
    assert body_captured == {"factor": "SECRET", "set": {"nodes": 2}}


def test_parse_overrides_none_and_malformed():
    from compute_mcp.control import _parse_overrides

    assert _parse_overrides(None) is None
    assert _parse_overrides([]) is None
    with pytest.raises(SystemExit):
        _parse_overrides(["no-equals"])
    with pytest.raises(SystemExit):
        _parse_overrides(["=value"])
    with pytest.raises(SystemExit):
        _parse_overrides([ '  =value'])


def test_parse_overrides_repeated_and_int_coercion():
    from compute_mcp.control import _parse_overrides

    result = _parse_overrides([
        "gpus-per-node=2", "nodes=1", "mem-per-node=100G", "mode=full",
    ])
    assert result == {
        "gpus-per-node": 2,
        "nodes": 1,
        "mem-per-node": "100G",
        "mode": "full",
    }
    assert isinstance(result["gpus-per-node"], int)
    assert isinstance(result["nodes"], int)
    assert isinstance(result["mem-per-node"], str)


def test_parser_accepts_set_and_dry_run():
    for argv in (
        ["target-connect", "hal", "--set", "gpus-per-node=2"],
        ["target-refresh", "hal", "--set", "mode=full", "--set", "nodes=2"],
        ["target-connect", "hal", "--dry-run"],
        ["target-refresh", "hal", "--dry-run", "--set", "nodes=2"],
    ):
        args = build_parser().parse_args(["--config", "x.toml"] + argv)
        assert args.command


def test_parser_set_without_value_is_usage_error():
    with pytest.raises(SystemExit) as excinfo:
        build_parser().parse_args(
            ["--config", "x.toml", "target-connect", "hal", "--set"]
        )
    assert excinfo.value.code == 2


async def test_control_target_connect_without_factor_sends_no_body(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-connect", "hal"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [("POST", "/v1/targets/hal/connect", None)]

async def test_control_target_refresh_sends_no_factor(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-refresh", "hal"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [("POST", "/v1/targets/hal/refresh", None)]
    calls, _ = await _run_control(
        monkeypatch,
        ["target-refresh", "hal", "--set", "nodes=2"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [
        ("POST", "/v1/targets/hal/refresh", {"set": {"nodes": 2}}),
    ]

@pytest.mark.parametrize(
    "argv",
    [
        ["target-connect", "rosi", "--set", "nodes=2"],
        ["target-connect", "rosi", "--dry-run", "--set", "nodes=2"],
        ["target-refresh", "rosi", "--set", "nodes=2"],
        ["target-refresh", "rosi", "--dry-run", "--set", "nodes=2"],
    ],
)
async def test_control_managed_connect_refresh_reject_set_locally(
    monkeypatch, capsys, argv
):
    code, calls = await _run_control_local_error(
        monkeypatch, argv, cfg=make_inherited_alias_config()
    )
    assert code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_request"
    message = payload["message"]
    assert "overrides are not permitted" in message
    assert "managed target" in message
    assert argv[0] in message
    assert calls == []


async def test_control_managed_connect_and_refresh_without_set_still_work(
    monkeypatch,
):
    cfg = make_inherited_alias_config()
    calls, _ = await _run_control(
        monkeypatch,
        ["target-connect", "rosi", "--2fa"],
        {"name": "rosi", "state": "connected", "active_route": "rosi"},
        cfg=cfg,
    )
    assert calls == [
        ("POST", "/v1/targets/rosi/connect", {"factor": "SECRET"}),
    ]
    calls, _ = await _run_control(
        monkeypatch,
        ["target-refresh", "rosi"],
        {"name": "rosi", "state": "connected", "active_route": "rosi"},
        cfg=cfg,
    )
    assert calls == [("POST", "/v1/targets/rosi/refresh", None)]


async def test_control_prints_gateway_warning(monkeypatch, capsys):
    await _run_control(
        monkeypatch,
        ["target-connect", "hal"],
        {
            "name": "hal",
            "state": "disconnected",
            "active_route": None,
            "warning": "target requires interactive authentication",
        },
    )
    captured = capsys.readouterr()
    assert "warning:" in captured.err
    assert "requires interactive authentication" in captured.err

def test_parser_2fa_is_value_less_flag():
    parser = build_parser()
    args = parser.parse_args(
        ["--config", "x.toml", "target-connect", "hal", "--2fa"]
    )
    assert args.command == "target-connect"
    assert args.use_2fa is True


def test_parser_2fa_rejects_value():
    parser = build_parser()
    with pytest.raises(SystemExit) as excinfo:
        parser.parse_args(
            ["--config", "x.toml", "target-connect", "hal", "--2fa", "SECRET"]
        )
    assert excinfo.value.code == 2


async def test_control_2fa_prompt_error_exits(monkeypatch):
    import compute_mcp.control as control_mod
    from compute_mcp.factor import FactorPromptError

    cfg = make_config()
    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: cfg)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")

    def fail():
        raise FactorPromptError("no tty")

    monkeypatch.setattr(control_mod, "prompt_factor", fail)
    args = build_parser().parse_args(
        ["--config", "x.toml", "target-connect", "hal", "--2fa"]
    )
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert "no tty" in str(excinfo.value)

def _parse(argv):
    return build_parser().parse_args(["--config", "x.toml"] + argv)

def test_resolve_timeout_uses_provision_timeout_plus_margin():
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["target-connect", "hal"])
    assert _resolve_timeout(args, cfg, ["hal"]) == 900.0 + PROVISION_HANDSHAKE_MARGIN

def test_resolve_timeout_global_flag_overrides_provision_timeout():
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["--timeout", "5", "target-connect", "hal"])
    assert _resolve_timeout(args, cfg, ["hal"]) == 5.0

def test_resolve_timeout_subcommand_flag_overrides_global():
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["--timeout", "5", "target-connect", "--timeout", "7", "hal"])
    assert _resolve_timeout(args, cfg, ["hal"]) == 7.0

def test_resolve_timeout_refresh_subcommand_flag_without_global():
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["target-refresh", "--timeout", "7", "hal"])
    assert _resolve_timeout(args, cfg, ["hal"]) == 7.0

def test_resolve_timeout_unknown_target_falls_back_to_default():
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["target-connect", "unknown"])
    assert _resolve_timeout(args, cfg, ["unknown"]) == DEFAULT_TIMEOUT

def test_resolve_timeout_non_connect_command_is_default():
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["status"])
    assert _resolve_timeout(args, cfg, []) == DEFAULT_TIMEOUT
    assert not hasattr(args, "action_timeout")

def test_resolve_timeout_picks_max_over_multiple_targets():
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["client-connect", "alpaka"])
    assert _resolve_timeout(args, cfg, ["hal", "other"]) == (
        900.0 + PROVISION_HANDSHAKE_MARGIN
    )

def test_resolve_timeout_inherited_alias_uses_physical_provision_timeout():
    cfg = make_inherited_alias_config(provision_timeout=1200.0)
    assert cfg.preset_definitions["rosi-inherited"].target is None
    assert (
        cfg.policy_snapshot.presets.definitions["rosi-inherited"].target
        == "rosi"
    )
    assert _alias_physical_target(cfg, "rosi-inherited") == "rosi"
    args = _parse(["client-connect", "alpaka"])
    assert _resolve_timeout(args, cfg, ["rosi-inherited"]) == (
        1200.0 + PROVISION_HANDSHAKE_MARGIN
    )


def test_alias_definition_falls_back_to_raw_preset_definitions():
    from types import SimpleNamespace

    raw_definition = SimpleNamespace(target="hal")
    cfg = SimpleNamespace(
        policy_snapshot=None,
        preset_definitions={"hal-short": raw_definition},
    )
    assert _alias_definition(cfg, "hal-short") is raw_definition
    assert _alias_physical_target(cfg, "hal-short") == "hal"


@pytest.mark.parametrize(
    "bad", [float("nan"), float("inf"), float("-inf"), -1.0, 0.0]
)
def test_resolve_timeout_rejects_nonfinite_and_nonpositive(bad):
    cfg = make_config_with_target(provision_timeout=900.0)
    args = _parse(["target-connect", "hal"])
    args.action_timeout = bad
    with pytest.raises(SystemExit):
        _resolve_timeout(args, cfg, ["hal"])
    args = _parse([f"--timeout={bad}", "target-connect", "hal"])
    with pytest.raises(SystemExit):
        _resolve_timeout(args, cfg, ["hal"])


async def test_control_rejects_invalid_timeouts_before_http(monkeypatch):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)
    for bad in ("nan", "inf", "-inf", "-1", "0"):
        for argv in (
            [f"--timeout={bad}", "status"],
            ["target-connect", "hal", f"--timeout={bad}"],
            [
                "target-sbatch-test", "rosi", "--queue", "short",
                f"--timeout={bad}",
            ],
        ):
            with pytest.raises(SystemExit):
                args = build_parser().parse_args(
                    ["--config", "x.toml"] + argv
                )
                await control_mod._run(args)
    assert calls == []


async def test_control_request_and_slurm_request_reject_bad_timeout_before_http():
    from compute_mcp.control import Control

    calls = []

    class NoHTTP:
        def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("HTTP must not be sent")

    control = Control("http://x", "tok", 10.0)
    control._session = NoHTTP()
    for method_name in ("request", "slurm_request"):
        method = getattr(control, method_name)
        for bad in (float("nan"), float("inf"), float("-inf"), -1.0, 0.0):
            with pytest.raises(SystemExit):
                await method("GET", "/v1/targets", timeout=bad)
    for bad in (float("nan"), float("inf"), float("-inf"), -1.0, 0.0):
        control = Control("http://x", "tok", bad)
        control._session = NoHTTP()
        for method_name in ("request", "slurm_request"):
            with pytest.raises(SystemExit):
                await getattr(control, method_name)("GET", "/v1/targets")
    assert calls == []


async def test_target_connect_sends_provision_timeout_to_request(monkeypatch):
    cfg = make_config_with_target(provision_timeout=900.0)
    _, timeouts = await _run_control(
        monkeypatch,
        ["target-connect", "hal"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
        cfg=cfg,
    )
    assert timeouts == [900.0 + PROVISION_HANDSHAKE_MARGIN]

async def test_target_connect_subcommand_timeout_reaches_request(monkeypatch):
    cfg = make_config_with_target(provision_timeout=900.0)
    _, timeouts = await _run_control(
        monkeypatch,
        ["target-connect", "--timeout", "7", "hal"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
        cfg=cfg,
    )
    assert timeouts == [7.0]



# -- --add-target dispatch (no gateway connection) ---------------------------

def test_parser_accepts_add_target():
    parser = build_parser()
    args = parser.parse_args(["--config", "x.toml", "--add-target"])
    assert args.add_target is True
    assert args.command is None
    assert args.minimal is False


def test_parser_accepts_minimal_for_both_target_add_forms():
    parser = build_parser()
    flag = parser.parse_args(
        ["--config", "x.toml", "--add-target", "--minimal"]
    )
    assert flag.add_target is True
    assert flag.minimal is True
    command = parser.parse_args(
        ["--config", "x.toml", "target-add", "--minimal"]
    )
    assert command.command == "target-add"
    assert command.minimal_sub is True
    def compact(text):
        return "".join(text.split())

    help_output = compact(build_parser().format_help())
    assert "--minimal" in help_output
    assert "inspection-only" in help_output
    sub_help = compact(
        parser._subparsers._group_actions[0].choices[
            "target-add"
        ].format_help()
    )
    assert "--minimal" in sub_help
    assert "inspection-only" in sub_help


@pytest.mark.parametrize(
    "argv",
    [
        ["--config", "x.toml", "--minimal"],
        ["--config", "x.toml", "--minimal", "status"],
    ],
)
def test_minimal_requires_target_add_and_status_rejects_it(argv):
    import compute_mcp.control as control_mod

    with pytest.raises(SystemExit):
        control_mod.main(argv)


def test_add_target_dispatches_to_setup_without_gateway(monkeypatch):
    import compute_mcp.control as control_mod
    import compute_mcp.setup as setup_mod

    seen = {}

    def fake_add_target(config_path, *, wizard=None, minimal=False):
        seen["config"] = str(config_path)
        seen["wizard"] = wizard
        seen["minimal"] = minimal
        return 0

    def explode(*a, **k):  # aiohttp must never be reached
        raise AssertionError("gateway must not be contacted for --add-target")

    monkeypatch.setattr(setup_mod, "run_add_target", fake_add_target)
    monkeypatch.setattr(control_mod.aiohttp, "ClientSession", explode)

    rc = control_mod.main(["--config", "x.toml", "--add-target"])
    assert rc == 0
    assert seen["config"] == "x.toml"
    assert seen["wizard"] is not None
    assert seen["minimal"] is False


@pytest.mark.parametrize(
    "argv",
    [
        ["--config", "x.toml", "--add-target", "--minimal"],
        ["--config", "x.toml", "target-add", "--minimal"],
        ["--config", "x.toml", "target-add"],
    ],
)
def test_target_add_dispatch_forwards_minimal_without_gateway(
    monkeypatch, argv
):
    import compute_mcp.control as control_mod
    import compute_mcp.setup as setup_mod

    seen = {}

    def fake_add_target(config_path, *, wizard=None, minimal=False):
        seen["minimal"] = minimal
        seen["wizard"] = wizard
        return 0

    def explode(*a, **k):
        raise AssertionError("gateway must not be contacted for target addition")

    monkeypatch.setattr(setup_mod, "run_add_target", fake_add_target)
    monkeypatch.setattr(control_mod.aiohttp, "ClientSession", explode)
    assert control_mod.main(argv) == 0
    assert seen["minimal"] is ("--minimal" in argv)
    assert seen["wizard"] is not None


def test_add_target_wizard_abort_returns_2(monkeypatch):
    import compute_mcp.control as control_mod
    import compute_mcp.setup as setup_mod

    def fake_add_target(config_path, *, wizard=None, minimal=False):
        raise setup_mod.WizardAbort("boom")

    monkeypatch.setattr(setup_mod, "run_add_target", fake_add_target)
    rc = control_mod.main(["--config", "x.toml", "--add-target"])
    assert rc == 2
    rc = control_mod.main(["--config", "x.toml", "target-add", "--minimal"])
    assert rc == 2


def test_missing_command_is_usage_error():
    import compute_mcp.control as control_mod

    with pytest.raises(SystemExit):
        control_mod.main(["--config", "x.toml"])


# -- operator token resolution -----------------------------------------------

def test_resolve_token_prefers_operator_token_over_env(tmp_path, monkeypatch):
    from compute_mcp.config import OPERATOR_TOKEN_NAME
    from compute_mcp.control import _resolve_token

    config = tmp_path / "config.toml"
    config.write_text("")
    (tmp_path / OPERATOR_TOKEN_NAME).write_text("operator-secret\n")
    monkeypatch.setenv("COMPUTEMCP_TOKEN", "stale-env-token")
    # The config-local operator token must win over a stray ambient token.
    assert _resolve_token(str(config), None, "admin", None) == "operator-secret"


def test_resolve_token_flag_beats_operator_token(tmp_path, monkeypatch):
    from compute_mcp.config import OPERATOR_TOKEN_NAME
    from compute_mcp.control import _resolve_token

    config = tmp_path / "config.toml"
    config.write_text("")
    (tmp_path / OPERATOR_TOKEN_NAME).write_text("operator-secret\n")
    monkeypatch.setenv("COMPUTEMCP_TOKEN", "stale-env-token")
    assert _resolve_token(str(config), None, "admin", "flag-token") == "flag-token"


def test_resolve_token_falls_back_to_env_without_operator_token(tmp_path, monkeypatch):
    from compute_mcp.control import _resolve_token

    config = tmp_path / "config.toml"
    config.write_text("")
    monkeypatch.setenv("COMPUTEMCP_TOKEN", "env-token")
    assert _resolve_token(str(config), None, "admin", None) == "env-token"


def test_resolve_token_accepts_raw_token_table(tmp_path, monkeypatch):
    from compute_mcp.control import _resolve_token

    config = tmp_path / "config.toml"
    config.write_text("")
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('admin = "secret"\n')
    monkeypatch.delenv("COMPUTEMCP_TOKEN", raising=False)
    assert _resolve_token(str(config), str(tokens), "admin", None) == "secret"


def test_resolve_token_logs_operator_token_source(tmp_path, monkeypatch, caplog):
    from compute_mcp.config import OPERATOR_TOKEN_NAME
    from compute_mcp.control import _resolve_token

    config = tmp_path / "config.toml"
    config.write_text("")
    (tmp_path / OPERATOR_TOKEN_NAME).write_text("operator-secret\n")
    monkeypatch.setenv("COMPUTEMCP_TOKEN", "stale-env-token")
    with caplog.at_level("DEBUG", logger="compute_mcp.control"):
        token = _resolve_token(str(config), None, "admin", None)
    assert token == "operator-secret"
    assert "operator-token" in caplog.text


# -- public job surfaces: target-open/shared/sbatch and job-* ----------------

JOB = {
    "job_id": "J7",
    "target": "hal",
    "kind": "own",
    "state": "pending",
    "slurm_job_id": "413872",
    "cluster": "frontier",
    "scheduler_state": "PENDING",
    "root_mode": "clean",
    "home": "benchmarks/run-42",
    "node": None,
    "terminal_reason": None,
}


def test_parser_accepts_job_surface_commands():
    parser = build_parser()
    base = ["--config", "x.toml"]
    for argv in (
        ["target-open", "hal", "--2fa"],
        ["target-shared", "hal", "--set", "nodes=2"],
        ["target-sbatch", "hal", "--set", "nodes=2",
         "--root-mode", "clean", "--clean-home", "/benchmarks/run-42",
         "--request-id", "r1", "--dry-run"],
        ["job-list"],
        ["job-list", "--target", "hal"],
        ["job-status", "J7"],
        ["job-wait", "J7", "--timeout", "5"],
        ["job-stop", "J7"],
        ["job-release", "J7", "--reason", "operator checked",
         "--scheduler-evidence", "squeue: no row", "--confirm-absent"],
        ["approve", "req", "--access-target", "rosi=max-jobs=1"],
    ):
        args = parser.parse_args(base + argv)
        assert args.command == argv[0]
    args = parser.parse_args(
        base + ["target-sbatch", "hal", "--root-mode", "clean"]
    )
    assert args.root_mode == "clean"
    args = parser.parse_args(base + ["job-wait", "J7"])
    assert args.action_timeout == 30.0


def test_parser_rejects_unknown_root_mode():
    with pytest.raises(SystemExit):
        build_parser().parse_args(
            ["--config", "x.toml", "target-sbatch", "hal", "--root-mode", "root"]
        )


@pytest.mark.parametrize("command", ["target-shared", "target-sbatch"])
def test_parser_rejects_2fa_for_job_commands(command):
    with pytest.raises(SystemExit):
        build_parser().parse_args(
            ["--config", "x.toml", command, "hal", "--2fa"]
        )


async def test_control_target_open_posts_open_with_factor(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-open", "hal", "--2fa"],
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [("POST", "/v1/targets/hal/open", {"factor": "SECRET"})]


async def test_control_target_open_without_factor_sends_no_body(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-open", "hal"],
        {"name": "hal", "state": "disconnected"},
    )
    assert calls == [("POST", "/v1/targets/hal/open", None)]


async def test_control_target_shared_reports_route_and_job(monkeypatch, capsys):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-shared", "hal"],
        {
            "name": "hal",
            "state": "connected",
            "active_route": "hal",
            "job": {"job_id": "S1", "state": "pending"},
            "job_id": "S1",
        },
    )
    assert calls == [("POST", "/v1/targets/hal/shared", None)]
    out = capsys.readouterr().out
    assert "route: open" in out
    assert "route_state: connected" in out
    assert "job: S1" in out
    assert "state: pending" in out


async def test_control_target_shared_pending_job_is_not_ready(monkeypatch, capsys):
    await _run_control(
        monkeypatch,
        ["target-shared", "hal"],
        {
            "name": "hal",
            "state": "connected",
            "job": {"job_id": "S1", "state": "pending"},
        },
    )
    out = capsys.readouterr().out
    assert "job: S1" in out
    assert "state: pending" in out
    assert "state: ready" not in out


def test_parser_accepts_target_shared_set_and_dry_run():
    args = build_parser().parse_args(
        [
            "--config", "x.toml", "target-shared", "hal",
            "--set", "nodes=2", "--set", "gpus-per-node=1",
            "--root-mode", "clean", "--clean-home", "/benchmarks/run-42",
            "--dry-run",
        ]
    )
    assert args.command == "target-shared"
    assert args.overrides == ["nodes=2", "gpus-per-node=1"]
    assert args.root_mode == "clean"
    assert args.clean_home == "/benchmarks/run-42"
    assert args.dry_run is True


async def test_control_target_shared_sends_set_without_factor(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-shared", "hal", "--set", "nodes=2"],
        {
            "name": "hal",
            "state": "connected",
            "job": {"job_id": "S1", "state": "pending"},
        },
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/shared",
            {"set": {"nodes": 2}},
        )
    ]


async def test_control_target_shared_body_forwards_root_home_and_set(
    monkeypatch,
):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-shared", "hal",
            "--set", "gpus-per-node=1", "--set", "nodes=2",
            "--root-mode", "clean", "--clean-home", "/benchmarks/run-42",
        ],
        {
            "name": "hal",
            "state": "connected",
            "job": {"job_id": "S1", "state": "pending"},
        },
    )
    # A shared submit carries the same allocation fields as target-sbatch; the
    # private idempotency id is never sent to the shared endpoint.
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/shared",
            {
                "set": {"gpus-per-node": 1, "nodes": 2},
                "root_mode": "clean",
                "clean_home": "/benchmarks/run-42",
            },
        ),
    ]


async def test_control_target_shared_dry_run_uses_preview_without_factor(
    monkeypatch, capsys
):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-shared", "hal", "--dry-run", "--set", "gpus-per-node=2"],
        {"target": "hal", "connected": False, "planned": {"plan": {}}},
    )
    # Dry-run uses the preview route and never prompts for or sends a factor.
    assert calls == [
        ("POST", "/v1/targets/hal/preview", {"set": {"gpus-per-node": 2}})
    ]
    out = capsys.readouterr().out
    assert "planned:" in out
    assert "shared_reuse:" in out


async def test_control_target_shared_dry_run_forwards_root_home_and_set(
    monkeypatch, capsys
):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-shared", "hal", "--dry-run",
            "--set", "nodes=2",
            "--root-mode", "clean", "--clean-home", "/benchmarks/run-42",
        ],
        {"target": "hal", "connected": False, "planned": {"plan": {}}},
    )
    # The requested target-level overrides reach the preview body; no factor
    # is prompted for or sent on a dry-run.
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/preview",
            {
                "set": {"nodes": 2},
                "root_mode": "clean",
                "clean_home": "/benchmarks/run-42",
            },
        )
    ]
    capsys.readouterr()


@pytest.mark.parametrize(
    "argv,path",
    [
        (["target-connect", "hal", "--2fa"], "/v1/targets/hal/connect"),
        (["target-open", "hal", "--2fa"], "/v1/targets/hal/open"),
    ],
)
async def test_control_2fa_forwarded_on_target_commands(monkeypatch, argv, path):
    calls, _ = await _run_control(
        monkeypatch,
        argv,
        {"name": "hal", "state": "connected", "active_route": "hal"},
    )
    assert calls == [("POST", path, {"factor": "SECRET"})]


async def test_control_target_open_dry_run_uses_preview(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["target-open", "hal", "--dry-run"],
        {"target": "hal", "connected": False, "planned": {"plan": {}}},
    )
    assert calls == [("POST", "/v1/targets/hal/preview", None)]


async def test_control_target_open_dry_run_ignores_set_overrides(monkeypatch):
    preview = {"target": "hal", "connected": False, "planned": {"plan": {}}}
    calls, _ = await _run_control(
        monkeypatch,
        ["target-open", "hal", "--dry-run", "--set", "nodes=2"],
        preview,
    )
    assert calls == [("POST", "/v1/targets/hal/preview", None)]


async def test_control_target_open_dry_run_ignores_malformed_set(monkeypatch):
    preview = {"target": "hal", "connected": False, "planned": {"plan": {}}}
    calls, _ = await _run_control(
        monkeypatch,
        ["target-open", "hal", "--dry-run", "--set", "bogus"],
        preview,
    )
    assert calls == [("POST", "/v1/targets/hal/preview", None)]


async def test_control_preview_renders_design_fields(monkeypatch, capsys):
    preview = {
        "target": "hal",
        "connected": False,
        "root_mode": "clean",
        "available_root_modes": {
            "fakeroot": "target",
            "clean": "derived",
        },
        "home": "agents/alpaka/benchmarks/run-42",
        "shared_reuse": {"reuse": True, "job_id": "S1"},
        "settings_conflict": False,
        "quota_available": {"available": 1, "limit": 2},
        "planned": {"plan": {"mode": "full"}},
    }
    await _run_control(
        monkeypatch, ["target-sbatch", "hal", "--dry-run"], preview
    )
    out = capsys.readouterr().out
    assert "root_mode: clean" in out
    assert (
        'available_root_modes: {"clean": "derived", "fakeroot": "target"}'
        in out
    )
    assert "home: agents/alpaka/benchmarks/run-42" in out
    assert 'shared_reuse: {"job_id": "S1", "reuse": true}' in out
    assert "settings_conflict: false" in out
    assert 'quota_available: {"available": 1, "limit": 2}' in out


async def test_control_preview_renders_fail_closed_quota_unavailable(
    monkeypatch, capsys
):
    preview = {
        "target": "rosi",
        "connected": False,
        "quota_available": False,
        "quota_remaining": {
            "unavailable": True,
            "code": "state_corrupt",
        },
        "usage": {"unavailable": True, "code": "state_corrupt"},
        "planned": {"plan": {}},
    }
    await _run_control(
        monkeypatch,
        ["target-sbatch", "rosi", "--dry-run"],
        preview,
    )
    out = capsys.readouterr().out
    assert "quota_available: false" in out
    assert "quota_remaining: unavailable code=state_corrupt" in out
    assert "admission blocked (fail closed until state is reconciled)" in out
    assert '{"code": "state_corrupt", "unavailable": true}' in out


async def test_control_preview_missing_design_fields_is_not_invented(
    monkeypatch, capsys
):
    preview = {"target": "hal", "connected": False, "planned": {"plan": {}}}
    await _run_control(
        monkeypatch, ["target-sbatch", "hal", "--dry-run"], preview
    )
    out = capsys.readouterr().out
    assert "root_mode: -" in out
    assert "available_root_modes" not in out
    assert "home: -" in out
    assert "shared_reuse: -" in out
    assert "settings_conflict: -" in out
    assert "quota_available: -" in out


async def test_control_preview_json_keeps_design_fields(monkeypatch, capsys):
    preview = {
        "target": "hal",
        "connected": False,
        "root_mode": "fakeroot",
        "home": "shared",
        "settings_conflict": True,
        "quota_available": {"available": 0},
    }
    await _run_control(
        monkeypatch, ["--json", "target-sbatch", "hal", "--dry-run"], preview
    )
    data = json.loads(capsys.readouterr().out)
    assert data["root_mode"] == "fakeroot"
    assert data["home"] == "shared"
    assert data["settings_conflict"] is True
    assert data["quota_available"] == {"available": 0}


async def test_control_target_sbatch_body(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-sbatch", "hal",
            "--set", "gpus-per-node=1", "--set", "nodes=2",
            "--root-mode", "clean", "--clean-home", "/benchmarks/run-42",
            "--request-id", "r1",
        ],
        JOB,
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/sbatch",
            {
                "set": {"gpus-per-node": 1, "nodes": 2},
                "root_mode": "clean",
                "clean_home": "/benchmarks/run-42",
                "request_id": "r1",
            },
        ),
    ]


async def test_control_target_sbatch_minimal_body(monkeypatch):
    calls, _ = await _run_control(monkeypatch, ["target-sbatch", "hal"], JOB)
    assert calls == [("POST", "/v1/targets/hal/sbatch", None)]


async def test_control_target_sbatch_dry_run_uses_preview(monkeypatch):
    preview = {"target": "hal", "planned": {"plan": {}}}
    calls, _ = await _run_control(
        monkeypatch,
        ["target-sbatch", "hal", "--dry-run", "--set", "nodes=2"],
        preview,
    )
    assert calls == [
        ("POST", "/v1/targets/hal/preview", {"set": {"nodes": 2}})
    ]


async def test_control_target_sbatch_dry_run_forwards_root_home_and_set(
    monkeypatch,
):
    preview = {"target": "hal", "planned": {"plan": {}}}
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-sbatch", "hal", "--dry-run",
            "--set", "gpus-per-node=1",
            "--root-mode", "clean", "--clean-home", "/benchmarks/run-42",
            "--request-id", "r1",
        ],
        preview,
    )
    # The preview carries the requested allocation fields exactly as the real
    # submit would, but never the 2FA factor or the submit idempotency id.
    assert calls == [
        (
            "POST",
            "/v1/targets/hal/preview",
            {
                "set": {"gpus-per-node": 1},
                "root_mode": "clean",
                "clean_home": "/benchmarks/run-42",
            },
        )
    ]


async def test_control_job_list_and_target_filter(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch, ["job-list"], {"jobs": [JOB]}
    )
    assert calls == [("GET", "/v1/jobs", None)]
    calls, _ = await _run_control(
        monkeypatch, ["job-list", "--target", "hal"], {"jobs": [JOB]}
    )
    assert calls == [("GET", "/v1/jobs?target=hal", None)]


async def test_control_job_status_wait_stop_paths(monkeypatch):
    calls, _ = await _run_control(monkeypatch, ["job-status", "J7"], JOB)
    assert calls == [("GET", "/v1/jobs/J7", None)]

    calls, timeouts = await _run_control(
        monkeypatch, ["job-wait", "J7", "--timeout", "5"], JOB
    )
    assert calls == [("GET", "/v1/jobs/J7?wait=true&timeout=5", None)]
    assert timeouts == [20.0]

    calls, _ = await _run_control(monkeypatch, ["job-stop", "J7"], JOB)
    assert calls == [("POST", "/v1/jobs/J7/cancel", None)]


async def test_control_job_wait_rejects_nonfinite_and_unbounded_timeout(
    monkeypatch,
):
    for bad in ("inf", "nan", "1e309", "1e9", "86401", "-1"):
        with pytest.raises(SystemExit):
            await _run_control(
                monkeypatch, ["job-wait", "J7", "--timeout", bad], JOB
            )


async def test_control_job_wait_timeout_precedence(monkeypatch):
    calls, timeouts = await _run_control(
        monkeypatch, ["job-wait", "J7"], JOB
    )
    assert calls == [("GET", "/v1/jobs/J7?wait=true&timeout=30", None)]
    assert timeouts == [45.0]

    calls, timeouts = await _run_control(
        monkeypatch, ["--timeout", "5", "job-wait", "J7"], JOB
    )
    assert calls == [("GET", "/v1/jobs/J7?wait=true&timeout=5", None)]
    assert timeouts == [20.0]

    calls, timeouts = await _run_control(
        monkeypatch,
        ["--timeout", "5", "job-wait", "J7", "--timeout", "7"],
        JOB,
    )
    assert calls == [("GET", "/v1/jobs/J7?wait=true&timeout=7", None)]
    assert timeouts == [22.0]

    with pytest.raises(SystemExit):
        await _run_control(
            monkeypatch, ["--timeout", "1e9", "job-wait", "J7"], JOB
        )


async def test_control_job_wait_accepts_global_zero_timeout(monkeypatch):
    calls, timeouts = await _run_control(
        monkeypatch, ["--timeout", "0", "job-wait", "J7"], JOB
    )
    assert calls == [("GET", "/v1/jobs/J7?wait=true&timeout=0", None)]
    assert timeouts == [15.0]

    calls, timeouts = await _run_control(
        monkeypatch, ["job-wait", "J7", "--timeout", "0"], JOB
    )
    assert calls == [("GET", "/v1/jobs/J7?wait=true&timeout=0", None)]
    assert timeouts == [15.0]


def test_render_enrollments_labels_live_status():
    from compute_mcp.control import _render_enrollments

    text = _render_enrollments(
        {
            "pending": [
                {
                    "request_id": "req000000001",
                    "client_id": "ci",
                    "targets": ["hal"],
                    "status": "approved",
                    "source": "10.0.0.1",
                }
            ]
        }
    )
    assert "STATUS" in text
    assert "approved" in text
    assert "computeMCP-gatewayctl approve" not in text


def test_render_enrollments_suggests_explicit_approval_command():
    from compute_mcp.control import _render_enrollments

    text = _render_enrollments(
        {
            "pending": [
                {
                    "request_id": "req-hal",
                    "client_id": "ci",
                    "targets": ["hal", "rosi"],
                    "status": "pending",
                    "source": "10.0.0.1",
                },
                {
                    "request_id": "req-empty",
                    "client_id": "ci2",
                    "targets": ["*"],
                    "status": "pending",
                    "source": "10.0.0.2",
                },
            ]
        }
    )
    assert "REQUEST" in text and "STATUS" in text
    assert (
        "computeMCP-gatewayctl approve req-hal "
        "--access-target hal,rosi"
    ) in text
    assert (
        "computeMCP-gatewayctl approve req-hal "
        "--access-target hal=max-jobs=1 "
        "--access-target rosi=max-jobs=1"
    ) in text
    assert (
        "computeMCP-gatewayctl approve req-empty "
        "--access-target '<target>'"
    ) in text
    assert (
        "computeMCP-gatewayctl approve req-empty "
        "--access-target '<target>=max-jobs=1'"
    ) in text


async def test_control_job_release_sends_reason_evidence_and_confirmation(
    monkeypatch,
):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "job-release",
            "J7",
            "--reason",
            "scheduler confirmed absent",
            "--scheduler-evidence",
            "squeue -u agent: no row",
            "--confirm-absent",
        ],
        JOB,
    )
    assert calls == [
        (
            "POST",
            "/v1/jobs/J7/release",
            {
                "reason": "scheduler confirmed absent",
                "confirm_absent": True,
                "scheduler_evidence": "squeue -u agent: no row",
            },
        )
    ]
    calls, _ = await _run_control(
        monkeypatch,
        ["job-release", "J7", "--reason", "reserved intent"],
        JOB,
    )
    assert calls == [
        (
            "POST",
            "/v1/jobs/J7/release",
            {"reason": "reserved intent", "confirm_absent": False},
        )
    ]


async def test_control_json_output_is_raw(monkeypatch, capsys):
    await _run_control(monkeypatch, ["--json", "job-status", "J7"], JOB)
    out = capsys.readouterr().out
    assert json.loads(out)["job_id"] == "J7"
    assert "job: J7" not in out


async def test_control_job_status_renders_readiness_fields_additively(
    monkeypatch, capsys
):
    job = dict(
        JOB,
        scheduler_running=True,
        endpoint_published=True,
        authenticated_ready=False,
        readiness={
            "scheduler_running": True,
            "endpoint_published": True,
            "authenticated_ready": False,
            "state": "ready",
        },
    )
    await _run_control(monkeypatch, ["job-status", "J7"], job)
    out = capsys.readouterr().out
    assert "job: J7" in out
    assert "state: pending" in out
    assert "scheduler_running: true" in out
    assert "endpoint_published: true" in out
    assert "authenticated_ready: false" in out
    assert "readiness.state: ready" in out

    # A record carrying only the nested readiness view still renders the
    # phases without inventing missing top-level values.
    nested_only = dict(
        JOB,
        readiness={
            "scheduler_running": True,
            "endpoint_published": False,
            "authenticated_ready": False,
            "state": "starting",
        },
    )
    await _run_control(monkeypatch, ["job-status", "J7"], nested_only)
    out = capsys.readouterr().out
    assert "scheduler_running: true" in out
    assert "endpoint_published: false" in out
    assert "authenticated_ready: false" in out
    assert "readiness.state: starting" in out

    # Legacy records without readiness fields keep the existing output.
    await _run_control(monkeypatch, ["job-status", "J7"], JOB)
    out = capsys.readouterr().out
    assert "scheduler_running" not in out
    assert "readiness.state" not in out


async def test_control_job_list_human_table(monkeypatch, capsys):
    await _run_control(monkeypatch, ["job-list"], {"jobs": [JOB]})
    out = capsys.readouterr().out
    assert "JOB_ID" in out
    assert "J7" in out
    assert "pending" in out


def test_control_approve_rejects_removed_job_limit_flag():
    with pytest.raises(SystemExit):
        build_parser().parse_args(
            ["--config", "x.toml", "approve", "req", "--job-limit", "frontier=2"]
        )


@pytest.mark.parametrize(
    "argv,request_id",
    [
        (["approve", "req"], "req"),
        (["approve", "--request-id", "req"], "req"),
        (["approve", "--request-id=req"], "req"),
        (["approve", "-abc_def"], "-abc_def"),
        (["approve", "--", "-abc_def"], "-abc_def"),
        (["approve", "--request-id", "-abc_def"], "-abc_def"),
        (["approve", "--request-id=-abc_def"], "-abc_def"),
    ],
)
async def test_control_approve_without_access_tree_exits_locally(
    monkeypatch, capsys, argv, request_id
):
    code, calls = await _run_control_local_error(monkeypatch, argv)
    assert code == 2
    err = capsys.readouterr().err
    payload = json.loads(err)
    assert payload["code"] == "invalid_request"
    message = payload["message"]
    assert "explicit access tree" in message
    assert "--access-target" in message
    expected_suggestion = (
        f"computeMCP-gatewayctl approve {request_id} --access-target '<target>'"
    )
    assert expected_suggestion in message
    tokens = shlex.split(message.split("Example: ", 1)[1])
    assert tokens == [
        "computeMCP-gatewayctl",
        "approve",
        request_id,
        "--access-target",
        "<target>",
    ]
    assert calls == []


async def test_control_approve_resource_limit_without_access_tree_exits(
    monkeypatch, capsys
):
    code, calls = await _run_control_local_error(
        monkeypatch,
        ["approve", "req", "--resource-limit", "rosi-site:max-active-jobs=2"],
    )
    assert code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_request"
    message = payload["message"]
    assert "explicit access tree" in message
    assert (
        "computeMCP-gatewayctl approve req --access-target '<target>'"
    ) in message
    assert calls == []


def test_suggested_approve_command_quotes_request_id_and_targets():
    from compute_mcp.control import _suggested_approve_command

    request_id = "req id'x"
    command = _suggested_approve_command(request_id, ("hal", "rosi"))
    assert shlex.split(command) == [
        "computeMCP-gatewayctl",
        "approve",
        request_id,
        "--access-target",
        "hal,rosi",
    ]
    explicit = _suggested_approve_command(
        request_id, ("hal", "rosi"), explicit_defaults=True
    )
    assert shlex.split(explicit) == [
        "computeMCP-gatewayctl",
        "approve",
        request_id,
        "--access-target",
        "hal=max-jobs=1",
        "--access-target",
        "rosi=max-jobs=1",
    ]


async def test_control_approve_invalid_access_grant_exits(monkeypatch):
    with pytest.raises(SystemExit):
        await _run_control(
            monkeypatch,
            ["approve", "req", "--access-target", "rosi=max-jobs=-1"],
            {"request_id": "req", "client_id": "alpaka"},
        )


# -- approve/deny request ids beginning with '-' -----------------------------

@pytest.mark.parametrize(
    "argv",
    [
        ["approve", "-abc_def"],
        ["approve", "--", "-abc_def"],
        ["approve", "--request-id", "-abc_def"],
        ["approve", "--request-id=-abc_def"],
        ["approve", "-abc_def", "--access-target", "rosi=max-jobs=1"],
        ["approve", "--access-target", "rosi=max-jobs=1", "-abc_def"],
    ],
)
def test_parser_approve_accepts_leading_dash_request_id(argv):
    args = build_parser().parse_args(["--config", "x.toml"] + argv)
    assert args.command == "approve"
    assert args.request_id == "-abc_def"


async def test_control_approve_leading_dash_request_id_paths(monkeypatch):
    for argv in (
        ["approve", "-abc_def"],
        ["approve", "--", "-abc_def"],
        ["approve", "--request-id", "-abc_def"],
        ["approve", "--request-id=-abc_def"],
    ):
        with pytest.raises(SystemExit) as excinfo:
            await _run_control(
                monkeypatch,
                argv,
                {"request_id": "-abc_def", "client_id": "alpaka"},
            )
        assert excinfo.value.code == 2


async def test_control_approve_leading_dash_with_access_grant(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["approve", "-abc_def", "--access-target", "rosi=max-jobs=1"],
        {"request_id": "-abc_def", "client_id": "alpaka"},
    )
    assert calls == [
        (
            "POST",
            "/v1/enroll-requests/-abc_def/approve",
            {"access": {"rosi": {"max-jobs": 1}}},
        )
    ]


async def test_control_deny_leading_dash_request_id(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        ["deny", "-abc_def"],
        {"request_id": "-abc_def"},
    )
    assert calls == [("POST", "/v1/enroll-requests/-abc_def/deny", None)]


def test_approve_help_documents_request_id_option():
    help_text = _subparser_help("approve")
    assert "--request-id" in help_text
    assert "request id" in help_text


def test_approve_missing_request_id_error_unchanged(capsys):
    with pytest.raises(SystemExit) as exc:
        build_parser().parse_args(["--config", "x.toml", "approve"])
    assert exc.value.code == 2
    assert "the following arguments are required: request_id" in (
        capsys.readouterr().err
    )


def test_approve_conflicting_request_id_sources_rejected(capsys):
    with pytest.raises(SystemExit) as exc:
        build_parser().parse_args([
            "--config", "x.toml", "approve", "req", "--request-id", "-abc",
        ])
    assert exc.value.code == 2
    assert "both positionally and via --request-id" in (
        capsys.readouterr().err
    )


@pytest.mark.parametrize(
    "argv",
    [
        ["approve", "-abc", "--request-id=-def"],
        ["approve", "-abc", "--request-id", "-def"],
        ["approve", "", "--access-target", "rosi=max-jobs=1"],
        ["approve", "--request-id=", "--access-target", "rosi=max-jobs=1"],
        ["approve", "--request-id", "", "--access-target", "rosi=max-jobs=1"],
        ["deny", ""],
        ["deny", "--request-id="],
    ],
)
async def test_control_invalid_request_id_exits_before_http(
    monkeypatch, capsys, argv
):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            calls.append(("init", a, k))

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append(("request", a, k))
            raise AssertionError("gateway must not be contacted")

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)

    with pytest.raises(SystemExit) as exc:
        args = build_parser().parse_args(["--config", "x.toml"] + argv)
        await control_mod._run(args)
    assert exc.value.code == 2
    err = capsys.readouterr().err
    if "-abc" in argv:
        assert "both positionally and via --request-id" in err
    else:
        assert "request_id must not be empty" in err
    assert calls == []


def test_parser_approve_abbreviated_resource_limit_consumes_value():
    args = build_parser().parse_args([
        "--config", "x.toml", "approve", "--resource-lim",
        "rosi-site:max-active-jobs=2", "-abc_def",
    ])
    assert args.request_id == "-abc_def"
    assert args.resource_limits == ["rosi-site:max-active-jobs=2"]


@pytest.mark.parametrize(
    "argv,request_id",
    [
        (["approve", "--request-i=abc"], "abc"),
        (["approve", "--request-i", "abc"], "abc"),
    ],
)
def test_parser_approve_abbreviated_request_id_tracked(argv, request_id):
    args = build_parser().parse_args(["--config", "x.toml"] + argv)
    assert args.request_id == request_id


@pytest.mark.parametrize(
    "argv",
    [
        ["approve", "--request-i=abc", "-def"],
        ["approve", "--request-i", "abc", "-def"],
    ],
)
def test_parser_abbreviated_request_id_rejects_extra_argument(capsys, argv):
    with pytest.raises(SystemExit) as exc:
        build_parser().parse_args(["--config", "x.toml"] + argv)
    assert exc.value.code == 2
    assert "unrecognized arguments: -def" in capsys.readouterr().err


def test_normalize_gateway_error_collapses_job_not_found():
    from compute_mcp.control import JOB_NOT_FOUND_TEXT, _normalize_gateway_error

    # A foreign id and an unknown id must produce the identical message.
    assert _normalize_gateway_error("gateway error 404: job not found") == (
        JOB_NOT_FOUND_TEXT
    )
    assert _normalize_gateway_error("gateway error 404: nope") == (
        JOB_NOT_FOUND_TEXT
    )
    quota = "gateway error 429: private job quota exhausted"
    assert _normalize_gateway_error(quota) == quota


# -- new Slurm interface commands ---------------------------------------------

def _subparser_help(command: str) -> str:
    parser = build_parser()
    for action in parser._subparsers._group_actions:
        if command in action.choices:
            return action.choices[command].format_help()
    raise AssertionError(command)


def test_parser_accepts_slurm_interface_commands():
    parser = build_parser()
    base = ["--config", "x.toml"]
    for argv in (
        ["slurm-inspect", "rosi", "partitions"],
        ["slurm-inspect", "rosi", "jobs", "--queue", "short"],
        ["slurm-inspect", "rosi", "accounting", "--job-id", "job-1"],
        ["slurm-inspect", "rosi", "discover_partitions", "--partition", "gpu-long"],
        ["slurm-inspect", "rosi", "own_associations", "--partition", "gpu-long", "--cursor", "c1"],
        ["target-draft", "rosi", "--partition", "gpu-long", "--name", "rosi-long"],
        [
            "target-draft", "rosi", "--partition", "gpu-long", "--name", "rosi-long",
            "--set", "gpus-per-node=2", "--walltime", "00:10:00",
            "--account", "proj-a", "--qos", "normal", "--previous", "draft-x",
        ],
        ["target-sbatch-test", "rosi", "--draft-id", "draft-" + "a" * 24, "--revision", "1"],
        [
            "target-sbatch-test", "rosi", "--queue", "short",
            "--walltime", "00:10:00", "--set", "gpus-per-node=1",
        ],
        ["target-sbatch", "rosi", "--queue", "short", "--walltime", "00:10:00"],
        ["job-diagnose", "job-1"],
        ["draft-export", "draft-" + "a" * 24, "--revision", "1"],
        ["installer-preview", "config.toml", "--fragment", "f.toml", "--target", "t"],
        [
            "installer-apply", "config.toml", "--fragment", "f.toml",
            "--target", "t", "--expected-revision", "rev",
            "--confirm-digest", "digest",
        ],
    ):
        args = parser.parse_args(base + argv)
        assert args.command == argv[0]
    args = parser.parse_args(
        base + ["target-sbatch", "rosi", "--queue", "short", "--walltime", "00:10:00"]
    )
    assert args.queue == "short"
    assert args.walltime == "00:10:00"


def test_parser_slurm_inspect_rejects_unknown_operation():
    with pytest.raises(SystemExit) as excinfo:
        build_parser().parse_args(["--config", "x.toml", "slurm-inspect", "rosi", "bogus"])
    assert excinfo.value.code == 2


def test_parser_help_documents_new_commands_and_flags():
    for command, needles in (
        ("slurm-inspect", ("operation", "--queue", "--job-id", "--partition", "--cursor")),
        ("target-draft", ("--partition", "--name", "--set", "--walltime", "--account", "--qos", "--previous")),
        ("target-sbatch-test", ("--draft-id", "--revision", "--queue", "--walltime", "--set")),
        ("target-sbatch", ("--queue", "--walltime", "--dry-run")),
        ("job-diagnose", ("job_id",)),
        ("draft-export", ("--revision", "--owner", "--state-dir", "--output-dir")),
        ("installer-preview", ("--fragment", "--target", "--expected-revision")),
        ("installer-apply", ("--fragment", "--confirm-digest", "--expected-revision")),
    ):
        help_text = _subparser_help(command)
        for needle in needles:
            assert needle in help_text, (command, needle)


async def _run_control_rc(monkeypatch, argv, response, cfg=None):
    import compute_mcp.control as control_mod

    calls = []

    class FakeControl:
        def __init__(self, base, token, timeout):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, method, path, json_body=None, timeout=None):
            calls.append((method, path, json_body))
            return response

        async def job_request(self, method, path, json_body=None, timeout=None):
            return await self.request(method, path, json_body=json_body, timeout=timeout)

        async def slurm_request(self, method, path, json_body=None, timeout=None):
            return await self.request(method, path, json_body=json_body, timeout=timeout)

    cfg = cfg if cfg is not None else make_config()
    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: cfg)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", FakeControl)
    args = build_parser().parse_args(["--config", "x.toml"] + argv)
    rc = await control_mod._run(args)
    return rc, calls


async def test_control_slurm_inspect_posts_closed_operation_bodies(monkeypatch, capsys):
    page = {
        "operation": "partitions",
        "observed_at": "2026-12-17T12:00:00Z",
        "stale": False,
        "policy_revision": "sha256:rev",
        "rows": [
            {
                "partition": "gpu-long",
                "queues": ["long"],
                "partition_state": "up",
                "total_nodes": 2,
                "idle_nodes": 1,
                "mixed_nodes": 0,
                "allocated_nodes": 1,
                "unavailable_nodes": 0,
                "unknown_nodes": 0,
                "total_cpus": 128,
                "total_gpus": 8,
                "total_memory_mib": 128000,
                "time_limit_minutes": 60,
                "time_limit_unlimited": False,
            }
        ],
        "next_cursor": None,
        "unavailable": False,
        "zero_capacity": False,
    }
    calls, _ = await _run_control(
        monkeypatch,
        ["slurm-inspect", "rosi", "partitions", "--queue", "long"],
        page,
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi/slurm",
            {"operation": "partitions", "queue": "long"},
        )
    ]
    out = capsys.readouterr().out
    assert "PARTITION" in out
    assert "gpu-long" in out
    assert "unavailable: false" in out

    calls, _ = await _run_control(
        monkeypatch,
        ["--json", "slurm-inspect", "rosi", "discover_partitions", "--partition", "gpu-long"],
        page,
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi/slurm",
            {"operation": "discover_partitions", "partition": "gpu-long"},
        )
    ]
    assert json.loads(capsys.readouterr().out)["operation"] == "partitions"


async def test_control_slurm_inspect_rejects_mixed_filters_before_gateway(monkeypatch, capsys):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)
    args = build_parser().parse_args([
        "--config", "x.toml", "slurm-inspect", "rosi", "partitions",
        "--partition", "gpu",
    ])
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert excinfo.value.code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload == {
        "code": "invalid_request",
        "message": "partition filter is not allowed for this operation",
    }


async def test_control_target_draft_posts_closed_body(monkeypatch, capsys):
    draft = {
        "draft_id": "draft-" + "a" * 24,
        "revision": 1,
        "status": "complete",
        "source_target": "rosi",
        "partition": "gpu-long",
        "name": "rosi-long",
        "artifacts": {
            "toml_fragment": "[targets.rosi-long]\n",
            "acl_patch": "[clients.alpaka]\n",
            "report": "report",
            "digest": "sha256:abc",
            "redaction_markers": [],
            "unresolved": [],
            "installer": None,
            "queue_profile_fragment": None,
            "toml_filename": None,
            "installer_filename": None,
        },
    }
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-draft", "rosi", "--partition", "gpu-long", "--name", "rosi-long",
            "--set", "gpus-per-node=2", "--walltime", "00:10:00",
            "--account", "proj-a", "--qos", "normal", "--previous", "draft-" + "b" * 24,
        ],
        draft,
    )
    assert calls == [
        (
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
    ]
    out = capsys.readouterr().out
    assert "draft_id:" in out
    assert "[targets.rosi-long]" in out


async def test_control_target_draft_site_default_and_rejects_conflicting_flags(monkeypatch, capsys):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-draft", "rosi", "--partition", "gpu-long", "--name", "rosi-long",
            "--use-site-account", "--qos", "normal",
        ],
        {"draft_id": "draft-" + "a" * 24, "revision": 1, "artifacts": {}},
    )
    assert calls[0][2]["association"] == {
        "use-site-account": True,
        "qos": "normal",
    }

    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)
    args = build_parser().parse_args([
        "--config", "x.toml", "target-draft", "rosi",
        "--partition", "gpu-long", "--name", "rosi-long",
        "--account", "proj-a", "--use-site-account", "--qos", "normal",
    ])
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert excinfo.value.code == 2
    assert json.loads(capsys.readouterr().err)["code"] == "invalid_request"


async def test_control_target_sbatch_queue_walltime_body_and_offline_dry_run(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-sbatch", "rosi", "--queue", "short",
            "--walltime", "00:10:00", "--set", "gpus-per-node=1",
        ],
        JOB,
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi/sbatch",
            {
                "set": {"gpus-per-node": 1},
                "queue": "short",
                "walltime": "00:10:00",
            },
        )
    ]
    # Legacy payload stays byte-for-byte unchanged when queue/walltime omitted.
    calls, _ = await _run_control(
        monkeypatch, ["target-sbatch", "rosi", "--set", "nodes=2"], JOB
    )
    assert calls == [
        ("POST", "/v1/targets/rosi/sbatch", {"set": {"nodes": 2}})
    ]

    preview = {"target": "rosi", "connected": False, "planned": {"plan": {}}}
    calls, _ = await _run_control(
        monkeypatch,
        [
            "target-sbatch", "rosi", "--queue", "short",
            "--walltime", "00:10:00", "--dry-run",
        ],
        preview,
    )
    # Dry-run only calls the read-only preview endpoint, never /sbatch or /open.
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi/preview",
            {"queue": "short", "walltime": "00:10:00"},
        )
    ]
    assert all(path != "/v1/targets/rosi/sbatch" for _, path, _ in calls)


@pytest.mark.parametrize(
    "selector",
    [
        ["--queue", "short"],
        ["--environment", "development"],
        ["--walltime", "00:10:00"],
    ],
    ids=["queue", "environment", "walltime"],
)
async def test_control_target_sbatch_dry_run_managed_selectors_use_structured_error(
    monkeypatch, capsys, selector
):
    import compute_mcp.control as control_mod

    calls = []
    error_body = {
        "error": {
            "code": "invalid_selector",
            "message": "selector is not allowed for this target",
            "path": "queue",
            "reason": "not_granted",
            "correlation_id": "corr-1",
        }
    }

    class ErrorResponse:
        status = 422

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def text(self):
            return json.dumps(error_body)

    class ErrorSession:
        def request(self, method, url, **kwargs):
            calls.append((method, url, kwargs.get("json")))
            return ErrorResponse()

    class FakeControl(control_mod.Control):
        def __init__(self, base, token, timeout):
            super().__init__(base, token, timeout)
            self._session = ErrorSession()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", FakeControl)

    args = build_parser().parse_args(
        ["--config", "x.toml", "target-sbatch", "rosi", *selector, "--dry-run"]
    )
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert excinfo.value.code == 1
    payload = json.loads(capsys.readouterr().err)
    assert payload == {
        "code": "invalid_selector",
        "message": "selector is not allowed for this target",
        "path": "queue",
        "reason": "not_granted",
        "correlation_id": "corr-1",
    }
    assert calls[0][:2] == ("POST", "http://x/v1/targets/rosi/preview")


async def test_control_target_sbatch_test_selector_body_and_exit_codes(monkeypatch, capsys):
    passed = {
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
    rc, calls = await _run_control_rc(
        monkeypatch,
        [
            "target-sbatch-test", "rosi",
            "--draft-id", "draft-" + "a" * 24, "--revision", "1",
        ],
        passed,
    )
    assert rc == 0
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi/sbatch-test",
            {"draft_id": "draft-" + "a" * 24, "revision": 1},
        )
    ]
    out = capsys.readouterr().out
    assert "status: passed" in out

    rejected = dict(passed, status="rejected", diagnostics=[{"code": "unsupported_gres"}])
    rc, calls = await _run_control_rc(
        monkeypatch,
        [
            "target-sbatch-test", "rosi", "--queue", "short",
            "--walltime", "00:10:00", "--set", "gpus-per-node=1",
        ],
        rejected,
    )
    assert rc == 1
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi/sbatch-test",
            {
                "queue": "short",
                "walltime": "00:10:00",
                "overrides": {"gpus-per-node": 1},
            },
        )
    ]
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "rejected"
    assert payload["submitted"] is False


async def test_control_target_sbatch_test_rejects_mixed_payload_before_gateway(monkeypatch, capsys):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)
    args = build_parser().parse_args([
        "--config", "x.toml", "target-sbatch-test", "rosi",
        "--draft-id", "draft-" + "a" * 24, "--revision", "1",
        "--queue", "short",
    ])
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert excinfo.value.code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_request"
    assert "mixed" in payload["message"]


async def test_control_job_diagnose_posts_diagnose_and_renders(monkeypatch, capsys):
    diag = {
        "job_id": "J7",
        "state": "PENDING",
        "reason": "Resources",
        "estimated_start": None,
        "observed_at": "2026-12-17T12:01:00Z",
        "suggestion": "Wait for capacity; do not resubmit automatically.",
        "unavailable": False,
        "stale": False,
    }
    calls, _ = await _run_control(
        monkeypatch, ["job-diagnose", "J7"], diag
    )
    assert calls == [("POST", "/v1/jobs/J7/diagnose", None)]
    out = capsys.readouterr().out
    assert "job_id: J7" in out
    assert "state: PENDING" in out
    assert "reason: Resources" in out


async def test_installer_preview_and_apply_local_commands(tmp_path, capsys):
    import compute_mcp.control as control_mod
    from compute_mcp.config import load_config
    from test_slurm_draft_v2 import (
        _render_generic_toml,
        make_v2_env,
        raw_without_hooks,
    )

    raw = raw_without_hooks()
    env = make_v2_env(tmp_path / "draft-env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    config = tmp_path / "config.toml"
    config.write_text(_render_generic_toml(raw), encoding="utf-8")
    config.chmod(0o600)
    fragment = tmp_path / "fragment.toml"
    fragment.write_text(full.toml_fragment, encoding="utf-8")
    revision = str(load_config(config).policy_snapshot.revision)
    before = config.read_bytes()

    rc = control_mod.main([
        "--config", str(config),
        "installer-preview", "--fragment", str(fragment),
        "--target", "rosi-v100", "--expected-revision", revision,
    ])
    assert rc == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["validated"] is True
    assert preview["target_name"] == "rosi-v100"
    # Preview is strictly read-only.
    assert config.read_bytes() == before
    assert not (tmp_path / "systems").exists()

    digest = preview["fragment_digest"]
    rc = control_mod.main([
        "--config", str(config),
        "installer-apply", "--fragment", str(fragment),
        "--target", "rosi-v100", "--expected-revision", revision,
        "--confirm-digest", digest,
    ])
    assert rc == 0
    applied = json.loads(capsys.readouterr().out)
    assert applied["status"] == "installed"
    assert "rosi-v100" in load_config(config).targets

    # InstallerError codes are surfaced as structured JSON on stderr.
    rc = control_mod.main([
        "--config", str(tmp_path / "missing-config.toml"),
        "installer-preview", "--fragment", str(fragment),
        "--target", "rosi-v100",
    ])
    assert rc == 1
    err = json.loads(capsys.readouterr().err)
    assert err["error"]["code"] in ("config_not_found", "invalid_config")


def test_installer_local_commands_reject_non_utf8_fragment(tmp_path, capsys):
    import compute_mcp.control as control_mod

    fragment = tmp_path / "fragment.toml"
    fragment.write_bytes(b"\xff\xfe\x00invalid")
    config = tmp_path / "config.toml"

    for command, extra in (
        ("installer-preview", []),
        (
            "installer-apply",
            ["--expected-revision", "rev", "--confirm-digest", "digest"],
        ),
    ):
        rc = control_mod.main([
            "--config", str(config),
            command, "--fragment", str(fragment), "--target", "rosi-v100",
            *extra,
        ])
        assert rc == 1
        payload = json.loads(capsys.readouterr().err)
        assert payload["error"]["code"] == "invalid_fragment"
        assert payload["error"]["message"] == "fragment file is unreadable"


def test_draft_export_command_surfaces_structured_not_found(tmp_path, capsys):
    import compute_mcp.control as control_mod

    config = tmp_path / "config.toml"
    config.write_text(
        'config-version = 2\nclients = { admin = { token = "x", admin = true, access = { rosi = { max-jobs = 1 } } } }\n'
        '[targets.rosi]\ntransport = "direct"\nremote_host = "127.0.0.1"\n'
        'remote_port = 2222\nuser = "agent"\nnative_access = true\n',
        encoding="utf-8",
    )
    config.chmod(0o600)
    state = tmp_path / "state"
    rc = control_mod.main([
        "--config", str(config), "draft-export", "draft-" + "a" * 24,
        "--state-dir", str(state),
    ])
    assert rc == 1
    payload = json.loads(capsys.readouterr().err)
    assert payload["error"]["code"] == "not_found"


def test_draft_export_maps_non_utf8_config_to_invalid_config(tmp_path, capsys):
    import compute_mcp.control as control_mod

    config = tmp_path / "config.toml"
    config.write_bytes(b"\xff\xfe\x00broken")
    config.chmod(0o600)
    rc = control_mod.main([
        "--config", str(config), "draft-export", "draft-" + "a" * 24,
    ])
    assert rc == 1
    payload = json.loads(capsys.readouterr().err)
    assert payload["error"]["code"] == "invalid_config"


async def test_control_approve_forwards_v2_access_and_resource_limits(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "approve", "req",
            "--access-target", "rosi=max-jobs=2,shared-create=true",
            "--access-environment", "rosi:q-v100:development",
            "--access-environment", "rosi:q-v100:benchmark",
            "--access-queue-max-jobs", "rosi:q-v100=2",
            "--access-queue-test", "rosi:q-v100=true",
            "--resource-limit", "rosi-site:max-active-jobs=2",
            "--resource-limit", "rosi-site:max-total-nodes=4",
            "--resource-limit", "rosi-site:max-total-memory=512000M",
        ],
        {"request_id": "req", "client_id": "alpaka"},
    )
    assert calls == [
        (
            "POST",
            "/v1/enroll-requests/req/approve",
            {
                "access": {
                    "rosi": {
                        "max-jobs": 2,
                        "shared-create": True,
                        "queues": {
                            "q-v100": {
                                "environments": ["development", "benchmark"],
                                "max-jobs": 2,
                                "test": True,
                            }
                        },
                    }
                },
                "resource_limits": {
                    "rosi-site": {
                        "max-active-jobs": 2,
                        "max-total-nodes": 4,
                        "max-total-memory": 512000,
                    }
                },
            },
        )
    ]


def test_parse_resource_limits_rejects_unicode_digit_value():
    from compute_mcp.control import _parse_resource_limits
    from compute_mcp.slurm_cli import InterfaceError

    args = argparse.Namespace(resource_limits=["pool:key=\u00b2"])
    with pytest.raises(InterfaceError) as excinfo:
        _parse_resource_limits(args)
    assert excinfo.value.code == "invalid_request"


async def test_control_approve_accepts_bare_access_target(monkeypatch):
    calls, _ = await _run_control(
        monkeypatch,
        [
            "approve", "req",
            "--access-target", "hal",
            "--access-target", "rosi=max-jobs=2",
        ],
        {"request_id": "req", "client_id": "alpaka"},
    )
    assert calls == [
        (
            "POST",
            "/v1/enroll-requests/req/approve",
            {"access": {"hal": {}, "rosi": {"max-jobs": 2}}},
        )
    ]
    calls, _ = await _run_control(
        monkeypatch,
        ["approve", "req", "--access-target", "hal,rosi"],
        {"request_id": "req", "client_id": "alpaka"},
    )
    assert calls == [
        (
            "POST",
            "/v1/enroll-requests/req/approve",
            {"access": {"hal": {}, "rosi": {}}},
        )
    ]


async def test_control_approve_rejects_malformed_and_removed_grant_flags(monkeypatch):
    parser = build_parser()
    for flag, value in (
        ("--allowed-queue", "rosi=short"),
        ("--queue-limit", "rosi=short"),
        ("--slurm-discovery", "rosi=gpu-long"),
        ("--slurm-test", "rosi=gpu-long"),
        ("--shared-create", "rosi=maybe"),
    ):
        with pytest.raises(SystemExit) as excinfo:
            parser.parse_args(
                ["--config", "x.toml", "approve", "req", flag, value]
            )
        assert excinfo.value.code == 2, flag
    assert "--allowed-queue" not in _subparser_help("approve")
    assert "--shared-create" not in _subparser_help("approve")

    for argv in (
        ["approve", "req", "--resource-limit", "pool-only"],
        ["approve", "req", "--resource-limit", "rosi-site:max-active-jobs=2"],
        ["approve", "req", "--access-target", "rosi=bogus=1"],
        ["approve", "req", "--access-target", "rosi=max-jobs=-1"],
        [
            "approve", "req", "--job-limit", "rosi=2",
            "--access-target", "rosi=max-jobs=1",
        ],
    ):
        with pytest.raises(SystemExit):
            await _run_control(
                monkeypatch, argv, {"request_id": "req", "client_id": "alpaka"}
            )


async def test_control_approve_local_validation_is_structured_exit_2(
    monkeypatch, capsys
):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)

    argv_cases = (
        ["approve", "req"],
        ["approve", "req", "--resource-limit", "pool-only"],
        ["approve", "req", "--resource-limit", "rosi-site:max-active-jobs=2"],
        ["approve", "req", "--access-target", "rosi=bogus=1"],
        ["approve", "req", "--access-target", "rosi="],
        ["approve", "req", "--access-target", "=max-jobs=1"],
        ["approve", "req", "--access-target", "hal,"],
        ["approve", "req", "--access-target", ",hal"],
        ["approve", "req", "--access-target", "hal,,rosi"],
        ["approve", "req", "--access-target", "bad name"],
        ["approve", "req", "--access-target", "*"],
        ["approve", "req", "--access-target", "hal,hal"],
        [
            "approve", "req",
            "--access-target", "hal",
            "--access-target", "hal=max-jobs=1",
        ],
        ["approve", "req", "--access-target", "rosi=max-jobs=-1"],
        ["approve", "req", "--access-json", "not-json"],
        ["approve", "req", "--access-json", "[]"],
        [
            "approve", "req", "--access-json", '{"rosi": {}}',
            "--access-target", "rosi=max-jobs=1",
        ],
        [
            "approve", "req",
            "--access-target", "rosi=max-jobs=1",
            "--access-target", "rosi=max-jobs=2",
        ],
        ["approve", "req", "--access-environment", "rosi:q-v100"],
        ["approve", "req", "--access-environment", "*:q:development"],
        ["approve", "req", "--access-queue-max-jobs", "rosi:q-v100"],
        ["approve", "req", "--access-queue-test", "rosi:q-v100=maybe"],
        ["approve", "req", "--access-queue-associations", "rosi:q"],
        ["approve", "req", "--access-environment-limit", "rosi:development=-1"],
        [
            "approve", "req", "--access-target", "rosi=max-jobs=1",
            "--resource-limit", "rosi-site:max-total-memory=not-a-memory",
        ],
    )
    for argv in argv_cases:
        capsys.readouterr()
        args = build_parser().parse_args(["--config", "x.toml"] + argv)
        with pytest.raises(SystemExit) as excinfo:
            await control_mod._run(args)
        assert excinfo.value.code == 2, argv
        payload = json.loads(capsys.readouterr().err)
        assert payload["code"] == "invalid_request", (argv, payload)
        assert payload["message"], argv
    assert calls == []


# -- config v2 interface: selectors, access and clean-start CLI --------------


def test_parser_accepts_v2_environment_and_access_flags():
    parser = build_parser()
    base = ["--config", "x.toml"]
    cases = (
        (["target-sbatch", "rosi", "--queue", "q", "--environment", "dev"], {
            "queue": "q", "environment": "dev",
        }),
        (["target-shared", "rosi", "--environment", "dev"], {
            "environment": "dev",
        }),
        (["slurm-inspect", "rosi", "partitions", "--environment", "dev"], {
            "environment": "dev",
        }),
        (
            ["target-draft", "rosi", "--partition", "p", "--name", "n",
             "--environment", "dev"],
            {"environment": "dev"},
        ),
        (
            ["target-sbatch-test", "rosi", "--queue", "q",
             "--environment", "dev"],
            {"environment": "dev"},
        ),
        (["job-diagnose", "job-1", "--environment", "dev"], {
            "environment": "dev",
        }),
        (
            ["approve", "req", "--access-target", "rosi=max-jobs=1",
             "--access-queue-test", "rosi:q=true"],
            {"access_target": ["rosi=max-jobs=1"],
             "access_queue_test": ["rosi:q=true"]},
        ),
    )
    for argv, expected in cases:
        args = parser.parse_args(base + argv)
        assert args.command == argv[0]
        for key, value in expected.items():
            assert getattr(args, key) == value, (argv, key)


def test_parser_rejects_removed_migration_command_and_preset_flag():
    parser = build_parser()
    for argv in (
        ["config-migrate-environments", "--config", "c.toml"],
        ["target-sbatch", "rosi", "--preset", "old"],
        ["target-shared", "rosi", "--preset", "old"],
    ):
        with pytest.raises(SystemExit) as excinfo:
            parser.parse_args(["--config", "x.toml"] + argv)
        assert excinfo.value.code == 2, argv
    assert "config-migrate-environments" not in parser.format_help()
    for command in ("target-sbatch", "target-shared"):
        assert "--preset" not in _subparser_help(command)


async def test_control_legacy_target_payload_unchanged(monkeypatch):
    job = {"job_id": "J9", "target": "rosi", "state": "pending"}
    calls, _ = await _run_control(
        monkeypatch,
        ["target-sbatch", "rosi", "--set", "nodes=2"],
        job,
    )
    assert calls == [
        ("POST", "/v1/targets/rosi/sbatch", {"set": {"nodes": 2}})
    ]


async def test_release_multi_node_scope_in_preview_and_submit_confirmation(
    monkeypatch, capsys
):
    preview = {
        "target": "hal",
        "connected": False,
        "planned": {"plan": {"mode": "full", "nodes": 2}},
    }
    await _run_control(
        monkeypatch,
        ["target-sbatch", "hal", "--dry-run", "--set", "nodes=2"],
        preview,
    )
    out = capsys.readouterr().out
    assert "multi_node_scope:" in out
    assert "reserves 2 nodes" in out
    assert "first allocated node only" in out
    assert "system MPI" in out

    job = dict(JOB, resources={"nodes": 3})
    await _run_control(
        monkeypatch,
        ["target-sbatch", "hal", "--set", "nodes=3"],
        job,
    )
    out = capsys.readouterr().out
    assert "multi_node_scope:" in out
    assert "reserves 3 nodes" in out
    assert "first allocated node only" in out

    single = {
        "target": "hal",
        "connected": False,
        "planned": {"plan": {"mode": "full", "nodes": 1}},
    }
    await _run_control(
        monkeypatch,
        ["target-sbatch", "hal", "--dry-run"],
        single,
    )
    assert "multi_node_scope" not in capsys.readouterr().out


async def test_gatewayctl_admin_commands_require_explicit_admin(tmp_path, capsys):
    """Real gateway + gatewayctl: wildcard non-admin gets 403, admin succeeds."""
    from aiohttp import web

    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway
    import compute_mcp.control as control_mod

    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        """
        config-version = 2

        [server]
        allow_enrollment = true

        [clients.wild]
        token = "wild-token"
        access = { hal = { max-jobs = 1 } }

        [clients.operator]
        token = "operator-token"
        access = { hal = { max-jobs = 1 } }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg_path))
    runner = web.AppRunner(gw.create_app())
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    try:
        for token in ("wild-token", "operator-token"):
            for command in (
                ["clients"],
                ["client", "wild"],
                ["client", "operator"],
                ["reload"],
                ["enrollments"],
            ):
                args = control_mod.build_parser().parse_args(
                    [
                        "--config",
                        str(cfg_path),
                        "--gateway",
                        base,
                        "--token",
                        token,
                        *command,
                    ]
                )
                if token == "wild-token":
                    with pytest.raises(SystemExit) as denied:
                        await control_mod._run(args)
                    assert "403" in str(denied.value)
                else:
                    assert await control_mod._run(args) == 0
        out = capsys.readouterr().out
        assert "wild" in out
        assert "reloaded" in out
        assert "allow_all: False" in out
        assert "admin:     False" in out
        assert "admin:     True" in out
    finally:
        await runner.cleanup()


async def test_gatewayctl_sessions_scopes_and_admin_filters_real_gateway(
    tmp_path, capsys
):
    """Real gateway + gatewayctl: caller default succeeds; admin filters gated."""
    from aiohttp import web

    from compute_mcp.config import load_config
    from compute_mcp.gateway import Gateway
    import compute_mcp.control as control_mod

    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        """
        config-version = 2

        [clients.wild]
        token = "wild-token"
        access = { hal = { max-jobs = 1 } }

        [clients.operator]
        token = "operator-token"
        access = { hal = { max-jobs = 1 } }
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg_path))
    runner = web.AppRunner(gw.create_app())
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f"http://127.0.0.1:{port}"

    def parse(token, command):
        return control_mod.build_parser().parse_args(
            [
                "--config", str(cfg_path),
                "--gateway", base,
                "--token", token,
                *command,
            ]
        )

    try:
        # Non-admin caller-scoped listing works by default.
        for command in (
            ["--json", "sessions"],
            ["sessions", "hal"],
        ):
            assert await control_mod._run(parse("wild-token", command)) == 0
        capsys.readouterr()
        # Cross-client views require admin.
        for command in (
            ["sessions", "--all"],
            ["sessions", "--client", "wild"],
            ["sessions", "hal", "--all"],
        ):
            with pytest.raises(SystemExit) as denied:
                await control_mod._run(parse("wild-token", command))
            assert "403" in str(denied.value)
        capsys.readouterr()
        # Admin may use all cross-client filters.
        for command in (
            ["--json", "sessions"],
            ["--json", "sessions", "--all"],
            ["--json", "sessions", "--client", "wild"],
            ["--json", "sessions", "hal", "--all"],
        ):
            assert await control_mod._run(parse("operator-token", command)) == 0
        capsys.readouterr()
    finally:
        await runner.cleanup()


# -- locked preset interfaces (Task F) ---------------------------------------


def _alias_config(*, granted_clients=("alpaka",)):
    """Canonical v2 config with a real locked preset definition and grants."""
    import copy

    from test_slurm_draft_v2 import base_v2_raw

    raw = copy.deepcopy(base_v2_raw())
    raw["presets"] = {
        "rosi-short": {
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
            "slurm": {"sbatch": {"time": "00:30:00"}},
            "allocation": {"nodes": 1, "gpus-per-node": 1},
        }
    }
    for client_id in granted_clients:
        raw["clients"][client_id]["presets"] = {
            "rosi-short": {"max-jobs": 1}
        }
    return parse_config(raw)


def test_parse_overrides_rejects_duplicates_raw_keys_and_normalizes_once(capsys):
    from compute_mcp.control import _parse_overrides

    # Distinct keys still work; a single numeric spelling normalizes once.
    assert _parse_overrides(["nodes=01", "mode=full"]) == {
        "nodes": 1,
        "mode": "full",
    }
    for entries in (
        ["nodes=2", "nodes=2"],       # repeated identical value
        ["nodes=2", "nodes=02"],      # repeated normalized-equal value
        ["nodes=2", "nodes=3"],       # conflicting duplicate
        ["nodes=2", "nodes=1"],
    ):
        capsys.readouterr()
        with pytest.raises(SystemExit) as excinfo:
            _parse_overrides(entries)
        assert excinfo.value.code == 2
        payload = json.loads(capsys.readouterr().err)
        assert payload["code"] == "invalid_request"
        assert "duplicate --set" in payload["message"]

    for entry in (
        "walltime=00:30:00",
        "time=30",
        "gres=gpu:2",
        "partition=other",
        "wrap=bash",
        "nodes=0",
        "nodes=true",
    ):
        capsys.readouterr()
        with pytest.raises(SystemExit) as excinfo:
            _parse_overrides([entry])
        assert excinfo.value.code == 2
        payload = json.loads(capsys.readouterr().err)
        assert payload["code"] == "invalid_request"


async def test_control_duplicate_set_rejected_before_http(monkeypatch, capsys):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: make_config())
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)

    for argv in (
        ["target-sbatch", "rosi", "--set", "nodes=2", "--set", "nodes=2", "--dry-run"],
        ["target-sbatch", "rosi", "--set", "nodes=2", "--set", "nodes=02", "--dry-run"],
        ["target-sbatch", "rosi", "--set", "walltime=00:30:00", "--dry-run"],
        ["target-sbatch", "rosi", "--set", "nodes=0"],
        ["target-sbatch", "bad/name", "--dry-run"],
        ["target-sbatch", "rosi", "--walltime", ""],
    ):
        capsys.readouterr()
        args = build_parser().parse_args(["--config", "x.toml"] + argv)
        with pytest.raises(SystemExit) as excinfo:
            await control_mod._run(args)
        assert excinfo.value.code == 2, argv
        payload = json.loads(capsys.readouterr().err)
        assert payload["code"] == "invalid_request", argv
    assert calls == []


async def test_control_single_equal_override_forwarded_once(monkeypatch):
    # A single supplied value is normalized once and forwarded once (the
    # gateway decides lock equality/conflict).
    calls, _ = await _run_control(
        monkeypatch,
        ["target-sbatch", "rosi", "--set", "nodes=01", "--walltime", "00:30:00", "--dry-run"],
        {"target": "rosi", "planned": {"plan": {}}},
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi/preview",
            {"set": {"nodes": 1}, "walltime": "00:30:00"},
        )
    ]


async def test_control_alias_accepted_for_private_preview_and_submit(monkeypatch, capsys):
    cfg = _alias_config()
    preview = {
        "target": "rosi",
        "connected": False,
        "selector": "rosi-short",
        "physical_target": "rosi",
        "preset": "rosi-short",
        "preset_locks": {"allocation.nodes": 1, "slurm.sbatch.time": 30},
        "planned": {"plan": {}},
    }
    calls, _ = await _run_control(
        monkeypatch,
        [
            "--client", "alpaka",
            "target-sbatch", "rosi-short", "--set", "nodes=1",
            "--walltime", "00:30:00", "--dry-run",
        ],
        preview,
        cfg=cfg,
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi-short/preview",
            {"set": {"nodes": 1}, "walltime": "00:30:00"},
        )
    ]
    out = capsys.readouterr().out
    assert "selector: rosi-short" in out
    assert "preset: rosi-short" in out

    job = {"job_id": "J7", "target": "rosi", "state": "pending", "selector": "rosi-short"}
    calls, _ = await _run_control(
        monkeypatch,
        ["target-sbatch", "rosi-short", "--set", "nodes=1"],
        job,
        cfg=cfg,
    )
    assert calls == [
        (
            "POST",
            "/v1/targets/rosi-short/sbatch",
            {"set": {"nodes": 1}},
        )
    ]
    out = capsys.readouterr().out
    assert "selector: rosi-short" in out


def test_control_rejects_removed_preset_flag_on_alias_and_canonical(capsys):
    for argv in (
        ["target-sbatch", "rosi-short", "--preset", "old", "--dry-run"],
        ["target-shared", "rosi-short", "--preset", "old", "--dry-run"],
        ["target-sbatch", "rosi", "--preset", "old", "--dry-run"],
    ):
        capsys.readouterr()
        with pytest.raises(SystemExit) as excinfo:
            build_parser().parse_args(["--config", "x.toml"] + argv)
        assert excinfo.value.code == 2
        assert "--preset" in capsys.readouterr().err


async def test_control_rejects_alias_on_unsupported_surfaces_before_http(
    monkeypatch, capsys
):
    import compute_mcp.control as control_mod

    calls = []

    class NoCall:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def request(self, *a, **k):
            calls.append((a, k))
            raise AssertionError("gateway must not be contacted")

        async def job_request(self, *a, **k):
            return await self.request(*a, **k)

        async def slurm_request(self, *a, **k):
            return await self.request(*a, **k)

    cfg = _alias_config()
    monkeypatch.setattr(control_mod, "load_config", lambda *a, **k: cfg)
    monkeypatch.setattr(control_mod, "_resolve_gateway", lambda *a, **k: "http://x")
    monkeypatch.setattr(control_mod, "_resolve_token", lambda *a, **k: "tok")
    monkeypatch.setattr(control_mod, "Control", NoCall)

    for argv in (
        ["target-connect", "rosi-short"],
        ["target-connect", "rosi-short", "--dry-run"],
        ["target-refresh", "rosi-short", "--dry-run"],
        ["target-stop", "rosi-short"],
        ["target-disable", "rosi-short"],
        ["target-open", "rosi-short", "--dry-run"],
        ["target-shared", "rosi-short"],
        ["target-shared", "rosi-short", "--dry-run"],
        ["slurm-inspect", "rosi-short", "partitions"],
        ["target-draft", "rosi-short", "--partition", "p", "--name", "n"],
        ["target-draft", "rosi", "--partition", "p", "--name", "rosi-short"],
        ["target-sbatch-test", "rosi-short", "--queue", "q"],
        ["client-stop", "alpaka", "rosi-short"],
        ["approve", "req", "--access-target", "rosi-short=max-jobs=1"],
    ):
        capsys.readouterr()
        args = build_parser().parse_args(
            ["--config", "x.toml", "--client", "alpaka"] + argv
        )
        with pytest.raises(SystemExit) as excinfo:
            await control_mod._run(args)
        assert excinfo.value.code == 2, argv
        payload = json.loads(capsys.readouterr().err)
        assert payload["code"] == "operation_denied", (argv, payload)
    assert calls == []

    # Ungranted alias uses the non-enumerating not_found answer locally too.
    capsys.readouterr()
    args = build_parser().parse_args([
        "--config", "x.toml", "--client", "restricted",
        "target-shared", "rosi-short",
    ])
    with pytest.raises(SystemExit) as excinfo:
        await control_mod._run(args)
    assert excinfo.value.code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload == {
        "code": "not_found",
        "message": "the requested object is not available",
    }
    assert calls == []


async def test_control_preview_renders_preset_budgets_and_redacts_extras(
    monkeypatch, capsys
):
    preview = {
        "target": "rosi",
        "connected": False,
        "selector": "rosi-short",
        "physical_target": "rosi",
        "preset": "rosi-short",
        "preset_locks": {"allocation.nodes": 1, "slurm.sbatch.time": 30},
        "preset_binding_digest": "sha256:binding",
        "preset_lock_digest": "sha256:lock",
        "budgets": {
            "preset": {"alias": "rosi-short", "max_jobs": 1, "used": 0, "remaining": 1},
            "target": {"max_jobs": 2, "used": 0, "remaining": 2},
        },
        "quota_remaining": {
            "preset_slots": {"rosi-short": {"max_jobs": 1, "remaining": 1}},
        },
        "planned": {"plan": {}},
        "preset_parent_chain": ["hidden-parent"],
        "unrelated_secret": "DO-NOT-PRINT",
    }
    await _run_control(
        monkeypatch,
        ["target-sbatch", "rosi", "--dry-run"],
        preview,
    )
    out = capsys.readouterr().out
    assert "selector: rosi-short" in out
    assert "physical_target: rosi" in out
    assert "preset: rosi-short" in out
    assert "preset_locks:" in out
    assert "preset_binding_digest: sha256:binding" in out
    assert "preset_lock_digest: sha256:lock" in out
    assert "budgets:" in out
    assert "preset_slots:" in out
    assert "hidden-parent" not in out
    assert "DO-NOT-PRINT" not in out


async def test_control_job_surfaces_render_preset_fields_without_parent_chain(
    monkeypatch, capsys
):
    job = dict(
        JOB,
        selector="rosi-short",
        preset_alias="rosi-short",
        preset_binding_digest="sha256:binding",
        preset_lock_digest="sha256:lock",
        preset_parent_chain=["hidden-parent"],
    )
    await _run_control(monkeypatch, ["job-status", "J7"], job)
    out = capsys.readouterr().out
    assert "selector: rosi-short" in out
    assert "preset_alias: rosi-short" in out
    assert "preset_binding_digest: sha256:binding" in out
    assert "preset_lock_digest: sha256:lock" in out
    assert "hidden-parent" not in out

    await _run_control(monkeypatch, ["job-list"], {"jobs": [job]})
    out = capsys.readouterr().out
    assert "SELECTOR" in out
    assert "rosi-short" in out


def test_rights_render_granted_presets_only(capsys):
    import argparse
    import compute_mcp.control as control_mod

    body = {
        "name": "alpaka",
        "label": "Alpaka",
        "token_fingerprint": "sha256:abc",
        "allow_all": False,
        "admin": False,
        "targets": ["rosi"],
        "session_count": 0,
        "sessions": [],
        "effective_rights": {
            "rosi": {
                "max_jobs": 2,
                "effective_max_jobs": 2,
                "shared_create": False,
                "queues": {},
                "presets": {
                    "rosi-short": {
                        "fixed_pair": True,
                        "runnable": True,
                        "can_submit": True,
                        "max_jobs": 1,
                        "locks": {"slurm.sbatch.time": 30},
                        "parent_chain": ["hidden-parent"],
                    }
                },
            }
        },
    }
    control_mod._emit_client(argparse.Namespace(json=False), body)
    out = capsys.readouterr().out
    assert "preset rosi-short:" in out
    assert "fixed-pair=yes" in out
    assert "runnable=yes" in out
    assert "can-submit=yes" in out
    assert "max-jobs=1" in out
    assert "locks=" in out
    assert "hidden-parent" not in out


async def test_control_slurm_inspect_text_marks_incomplete_page(monkeypatch, capsys):
    page = {
        "operation": "partitions",
        "observed_at": "2026-12-17T12:00:00Z",
        "stale": False,
        "policy_revision": "sha256:rev",
        "rows": [],
        "next_cursor": None,
        "unavailable": False,
        "zero_capacity": False,
        "incomplete": True,
        "code": "cursor_max_offset_exceeded",
    }
    calls, _ = await _run_control(
        monkeypatch,
        ["slurm-inspect", "rosi", "partitions"],
        page,
    )
    assert calls == [("POST", "/v1/targets/rosi/slurm", {"operation": "partitions"})]
    out = capsys.readouterr().out
    assert "incomplete: true" in out
    assert "code: cursor_max_offset_exceeded" in out
    assert "next_cursor: null" in out
    calls, _ = await _run_control(
        monkeypatch,
        ["--json", "slurm-inspect", "rosi", "partitions"],
        page,
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["incomplete"] is True
    assert payload["code"] == "cursor_max_offset_exceeded"


# -- Review 6.6: reject empty explicit inputs and malformed 2xx bodies -------

@pytest.mark.parametrize(
    "command",
    ["client-connect", "client-refresh", "client-stop", "client-kill"],
)
async def test_control_client_actions_reject_empty_target_before_http(
    monkeypatch, capsys, command
):
    code, calls = await _run_control_local_error(
        monkeypatch, [command, "alpaka", ""]
    )
    assert code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_request"
    assert calls == []


async def test_control_job_list_rejects_empty_explicit_target_before_http(
    monkeypatch, capsys
):
    code, calls = await _run_control_local_error(
        monkeypatch, ["job-list", "--target", ""]
    )
    assert code == 2
    payload = json.loads(capsys.readouterr().err)
    assert payload["code"] == "invalid_request"
    assert calls == []


@pytest.mark.parametrize(
    "flag", ["--owner", "--state-dir", "--output-dir"]
)
def test_draft_export_rejects_empty_explicit_option(tmp_path, capsys, flag):
    import compute_mcp.control as control_mod

    config = tmp_path / "config.toml"
    config.write_text(
        'config-version = 2\nclients = { admin = { token = "x", admin = true, access = { rosi = { max-jobs = 1 } } } }\n'
        '[targets.rosi]\ntransport = "direct"\nremote_host = "127.0.0.1"\n'
        'remote_port = 2222\nuser = "agent"\nnative_access = true\n',
        encoding="utf-8",
    )
    config.chmod(0o600)
    rc = control_mod.main([
        "--config", str(config), "draft-export", "draft-" + "a" * 24,
        flag, "",
    ])
    assert rc == 1
    payload = json.loads(capsys.readouterr().err)
    assert payload["error"]["code"] == "invalid_request"
    assert flag in payload["error"]["message"]


@pytest.mark.parametrize("command", ["installer-preview", "installer-apply"])
def test_installer_rejects_empty_positional_config_path(
    tmp_path, capsys, command
):
    import compute_mcp.control as control_mod

    config = tmp_path / "config.toml"
    config.write_text("config-version = 2\n", encoding="utf-8")
    fragment = tmp_path / "fragment.toml"
    fragment.write_text("fragment = true\n", encoding="utf-8")
    before = config.read_bytes()
    argv = [
        "--config", str(config), command, "",
        "--fragment", str(fragment), "--target", "t",
    ]
    if command == "installer-apply":
        argv.extend([
            "--expected-revision", "1", "--confirm-digest", "abc",
        ])
    rc = control_mod.main(argv)
    assert rc == 1
    payload = json.loads(capsys.readouterr().err)
    assert payload["error"]["code"] == "invalid_config"
    assert "configuration path" in payload["error"]["message"]
    assert config.read_bytes() == before


class _FakeHTTPResponse:
    def __init__(self, text: str) -> None:
        self.status = 200
        self._text = text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def text(self) -> str:
        return self._text


class _FakeHTTPSession:
    def __init__(self, text: str) -> None:
        self._text = text

    def request(self, *args, **kwargs):
        return _FakeHTTPResponse(self._text)


@pytest.mark.parametrize(
    "method_name", ["request", "job_request", "slurm_request"]
)
@pytest.mark.parametrize(
    "body,message",
    [
        ("not-json", "gateway returned invalid JSON"),
        ("[]", "gateway returned a non-object response"),
    ],
)
async def test_control_malformed_2xx_response_is_structured_error(
    capsys, method_name, body, message
):
    import compute_mcp.control as control_mod

    control = control_mod.Control("http://x", "tok", 5.0)
    control._session = _FakeHTTPSession(body)
    with pytest.raises(SystemExit) as excinfo:
        await getattr(control, method_name)("GET", "/v1/targets")
    assert excinfo.value.code == 1
    payload = json.loads(capsys.readouterr().err)
    assert payload == {"code": "invalid_response", "message": message}
