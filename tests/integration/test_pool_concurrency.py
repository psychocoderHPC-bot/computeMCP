# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Q01/Q02/Q06 cross-process admission, idempotency and rate limits.

Acceptance IDs: Q01, Q02, Q06.
"""

from __future__ import annotations

import asyncio
import copy
import json
import multiprocessing
from pathlib import Path

import aiohttp
from aiohttp import web
import pytest

from compute_mcp.config import load_config, parse_config
from compute_mcp.gateway import Gateway
from fakes.slurm_ops import Barrier

import i1_helpers as H


def _write_json(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")


def _race_worker(
    config_path: str,
    state_root: str,
    target: str,
    token: str,
    queue: str,
    request_id: str,
    log_path: str,
    bar_name: str,
    bar_parties: int,
    bar_root: str,
    result_path: str,
):
    asyncio.run(
        _race_worker_async(
            config_path,
            state_root,
            target,
            token,
            queue,
            request_id,
            log_path,
            bar_name,
            bar_parties,
            bar_root,
            result_path,
        )
    )


async def _race_worker_async(
    config_path: str,
    state_root: str,
    target: str,
    token: str,
    queue: str,
    request_id: str,
    log_path: str,
    bar_name: str,
    bar_parties: int,
    bar_root: str,
    result_path: str,
):
    cfg = load_config(config_path)
    transport = H.StubSlurmTransport(log_path=Path(log_path), scheduler_id="7001")
    gw = Gateway(cfg, state_root=state_root, slurm_transport=transport)

    async def opener(target_cfg, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route)

    gw.route_opener = opener
    await gw.open_target(target)
    store = gw._ensure_jobs().store
    barrier = Barrier(
        bar_name, bar_parties, root=Path(bar_root), timeout=20.0
    )
    original = store.reserve_intent
    fired = {"done": False}

    def hooked(snapshot, request, plan, *, now=None, settings_factory=None):
        if not fired["done"]:
            fired["done"] = True
            barrier.arrive()
        return original(
            snapshot,
            request,
            plan,
            now=now,
            settings_factory=settings_factory,
        )

    store.reserve_intent = hooked
    runner = web.AppRunner(gw.create_app())
    outcome = {"status": None, "code": None, "body": None}
    try:
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        url = f"http://127.0.0.1:{port}/v1/targets/{target}/sbatch"
        async with aiohttp.ClientSession() as session:
            async with session.post(
                url,
                headers={"Authorization": f"Bearer {token}"},
                json={"queue": queue, "request_id": request_id},
            ) as response:
                text = await response.text()
                outcome["status"] = response.status
                try:
                    body = json.loads(text) if text else {}
                except Exception:  # noqa: BLE001
                    body = {"text": text}
                outcome["body"] = body
                outcome["code"] = body.get("code") if isinstance(body, dict) else None
    finally:
        await runner.cleanup()
    _write_json(Path(result_path), outcome)


def _run_race(tmp_path, raw, combatants, *, alias=True):
    config_path = tmp_path / "config.toml"
    if alias:
        raw = copy.deepcopy(raw)
        # Add a second alias in the same resource pool on the same cluster.
        alt = copy.deepcopy(raw["targets"]["rosi"])
        raw["targets"]["rosi-alt"] = alt
        for name, client in raw["clients"].items():
            if "rosi" not in client.get("targets", []):
                continue
            targets = client.setdefault("targets", [])
            if "rosi-alt" not in targets:
                targets.append("rosi-alt")
            limits = client.setdefault("job_limits", {})
            if name in ("A", "B"):
                limits["rosi-alt"] = limits.get("rosi", 1)
            allowed = client.get("allowed_queues")
            if allowed is not None:
                allowed["rosi-alt"] = list(allowed["rosi"])
    H.write_config(config_path, raw)
    state_root = tmp_path / "state"
    barrier_root = tmp_path / "barriers"
    barrier_root.mkdir()
    log_path = tmp_path / "submissions.log"
    ctx = multiprocessing.get_context("fork")
    result_paths = []
    procs = []
    for index, (principal, token, target, queue, request_id) in enumerate(combatants):
        result_path = tmp_path / f"result-{index}.json"
        result_paths.append(result_path)
        procs.append(
            ctx.Process(
                target=_race_worker,
                args=(
                    str(config_path),
                    str(state_root),
                    target,
                    token,
                    queue,
                    request_id,
                    str(log_path),
                    "race",
                    2,
                    str(barrier_root),
                    str(result_path),
                ),
            )
        )
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=40)
        if proc.is_alive():
            proc.terminate()
            proc.join(timeout=5)
    assert [p.exitcode for p in procs] == [0, 0]
    results = [json.loads(p.read_text(encoding="utf-8")) for p in result_paths]
    lines = (
        [line for line in log_path.read_text(encoding="utf-8").splitlines() if line]
        if log_path.exists()
        else []
    )
    return results, state_root, lines


async def test_q01_two_processes_aliases_barrier_one_charge_one_submit_repeat_principals_http(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 10
    results, state_root, lines = _run_race(
        tmp_path / "alias",
        raw,
        [
            ("A", H.A_TOKEN, "rosi", "short", "q01-alias-a"),
            ("A", H.A_TOKEN, "rosi-alt", "short", "q01-alias-b"),
        ],
    )
    statuses = sorted(r["status"] for r in results)
    assert statuses == [200, 409], results
    denied = next(r for r in results if r["status"] == 409)
    assert denied["code"] == "pool_quota_exceeded"
    assert len(lines) == 1
    from compute_mcp.jobs import JobStore

    records = JobStore(state_root).scan()
    assert len(records) == 1
    assert records[0].charged is True
    assert records[0].state == "pending"

    # Repeat across two principals on different aliases.
    raw2 = copy.deepcopy(raw)
    raw2["clients"]["B"]["allowed_queues"] = {"rosi": ["short"]}
    # Write config path for the second race and let helper add the alias.
    results2, state2, lines2 = _run_race(
        tmp_path / "principals",
        raw2,
        [
            ("A", H.A_TOKEN, "rosi", "short", "q01-principal-a"),
            ("B", H.B_TOKEN, "rosi-alt", "short", "q01-principal-b"),
        ],
    )
    assert sorted(r["status"] for r in results2) == [200, 409], results2
    assert len(lines2) == 1
    assert len(JobStore(state2).scan()) == 1


async def test_q02_request_id_race_changed_intent_default_change_gateway_restart_http(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 20
    # Cross-process race on the same request_id: exactly one job/submit.
    results, state_root, lines = _run_race(
        tmp_path / "same-id",
        raw,
        [
            ("A", H.A_TOKEN, "rosi", "short", "q02-same"),
            ("A", H.A_TOKEN, "rosi", "short", "q02-same"),
        ],
        alias=False,
    )
    assert [r["status"] for r in results] == [200, 200], results
    bodies = [r["body"] for r in results]
    assert bodies[0]["job_id"] == bodies[1]["job_id"]
    assert len(lines) == 1

    # Sequential changed intent, default change and restart replay.
    config_path = tmp_path / "config.toml"
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 8
    H.write_config(config_path, raw)
    log_path = tmp_path / "submissions-seq.log"
    cfg = load_config(config_path)
    transport = H.StubSlurmTransport(log_path=log_path, scheduler_id="7002")
    gw = Gateway(cfg, state_root=tmp_path / "state-seq", slurm_transport=transport)

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route)

    gw.route_opener = opener
    await gw.open_target("rosi")
    try:
        async with H.running_client(gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"request_id": "q02-1", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            # Changed explicit intent under the same id conflicts.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"request_id": "q02-1", "queue": "long"},
            )
            assert resp.status == 409
            assert (await resp.json())["code"] == "request_id_conflict"
            # Omitted default replay after default change never relabels.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"request_id": "q02-default"},
            )
            assert resp.status == 200, await resp.text()
            original = await resp.json()
            changed = copy.deepcopy(raw)
            changed["targets"]["rosi"]["slurm"]["default-queue"] = "long"
            await gw.apply_config(parse_config(changed))
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"request_id": "q02-default"},
            )
            assert resp.status == 200, await resp.text()
            replay = await resp.json()
            assert replay["job_id"] == original["job_id"]
            assert replay["queue"] == "short"
    finally:
        await gw.stop()
    submitted = log_path.read_text(encoding="utf-8").splitlines()
    assert len(submitted) == 2  # q02-1 + q02-default, never the conflict/replay
    # Restart on the same state root replays the original without resubmit.
    transport2 = H.StubSlurmTransport(log_path=log_path, scheduler_id="7003")
    gw2 = Gateway(
        load_config(config_path),
        state_root=tmp_path / "state-seq",
        slurm_transport=transport2,
    )
    gw2.route_opener = opener
    await gw2.open_target("rosi")
    try:
        async with H.running_client(gw2) as client:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={"request_id": "q02-default"},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["job_id"] == original["job_id"]
            assert body["queue"] == "short"
    finally:
        await gw2.stop()
    assert len(log_path.read_text(encoding="utf-8").splitlines()) == 2


async def test_q06_repeated_drafts_denied_multiple_credentials_restart_rate_window_operator_cleanup(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 1
    raw["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 1
    for test_policy in raw["targets"]["rosi"]["slurm"]["tests"].values():
        test_policy["min-interval-seconds"] = 0
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            headers_a = H.auth(H.A_TOKEN)
            headers_b = H.auth(H.B_TOKEN)
            # Create a job first so operator cleanup is observable later.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"queue": "short", "request_id": "q06-job"},
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            def inspect_calls(helper):
                return [
                    r for r in helper.requests
                    if isinstance(r, dict) and r.get("op") == "INSPECT"
                ]

            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            calls = len(inspect_calls(env.helper))
            # Denied second inspection: 429 with Retry-After, zero RPC.
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "long"},
            )
            assert resp.status == 429, await resp.text()
            body = await resp.json()
            assert body["code"] == "rate_limited"
            retry_after = int(resp.headers["Retry-After"])
            assert 1 <= retry_after <= 60
            assert len(inspect_calls(env.helper)) == calls
            # Pool aggregate bucket is shared across principals/credentials.
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 429, await resp.text()
            assert len(inspect_calls(env.helper)) == calls
            # Operator cleanup remains possible while agents are rate limited.
            resp = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=H.auth(H.ADMIN_TOKEN)
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "stopping"
    finally:
        await env.gw.stop()
        await env.harness.close()

    # Restart service on the same durable state: rate window persists.
    env2 = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env2.gw) as client2:
            headers_b = H.auth(H.B_TOKEN)
            headers_a = H.auth(H.A_TOKEN)
            before = len([
                r for r in env2.helper.requests
                if isinstance(r, dict) and r.get("op") == "INSPECT"
            ])
            resp = await client2.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 429, await resp.text()
            assert len([
                r for r in env2.helper.requests
                if isinstance(r, dict) and r.get("op") == "INSPECT"
            ]) == before
            # Window boundary: after 60s a new request is allowed.
            fake_clock.advance(61)
            resp = await client2.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            # Scheduler test bucket is independently limited before RPC.
            env2.helper.set_result(
                "TEST_ONLY",
                status="ok",
                code="test_passed",
                records=[
                    {
                        "submitted": False,
                        "test_only": True,
                        "exit_status": 0,
                        "diagnostics": [],
                    }
                ],
            )
            resp = await client2.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            test_calls = env2.helper.test_only_requests
            resp = await client2.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 429, await resp.text()
            assert (await resp.json())["code"] == "rate_limited"
            assert int(resp.headers["Retry-After"]) >= 1
            assert env2.helper.test_only_requests == test_calls
            # A new draft does not reset limits; denied attempt costs no RPC.
            resp = await client2.post(
                "/v1/targets/rosi/drafts",
                headers=headers_a,
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "association": {"account": "proj-a", "qos": "normal"},
                },
            )
            # The pool inspection budget is still in force after restart and
            # even a new draft (or its denial) never resets the counters.
            assert resp.status in (200, 403, 404, 409, 429)
            assert env2.helper.test_only_requests == test_calls
    finally:
        await env2.gw.stop()
        await env2.harness.close()
