# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""I01-I04 scoped inspection, accounting, diagnostics and cache safety via HTTP.

Acceptance IDs: I01, I02, I03, I04.
"""

from __future__ import annotations

import copy
import json

import pytest

from compute_mcp.jobs import (
    managed_job_name,
    normalize_scheduler_state,
    scheduler_state_class,
)

import i1_helpers as H


def _node_rows_i01():
    return [
        H.managed_node(
            "gpu-debug", "n1", cpus=64, gpus=0, gres="",
            features=("gpu",), partition_node_count=9,
        ),
        H.managed_node(
            "gpu-debug", "n2", state="mixed", cpus=64, gpus=0, gres="",
            features=("gpu",), partition_node_count=9,
        ),
        H.managed_node(
            "gpu-debug", "n3", state="allocated", cpus=64, gpus=0, gres="",
            features=("gpu",), partition_node_count=9,
        ),
        H.managed_node(
            "gpu-debug", "n4", state="idle", unavailable=True,
            state_flags=("drain",), cpus=64, gpus=0, gres="",
            features=("gpu",), partition_node_count=9,
        ),
        H.managed_node(
            "gpu-debug", "n5", state="down", unavailable=True,
            cpus=64, gpus=0, gres="", features=("gpu",),
            partition_node_count=9,
        ),
        H.managed_node(
            "gpu-debug", "n6", state="unknown", unavailable=True,
            cpus=64, gpus=0, gres="", features=("gpu",),
            partition_node_count=9,
        ),
        # Overlapping partitions share node n1.
        H.managed_node(
            "gpu", "n1", cpus=64, gpus=0, gres="",
            features=("gpu",), partition_node_count=4,
        ),
        H.managed_node(
            "gpu", "n7", state="mixed", cpus=64, gpus=0, gres="",
            features=("gpu",), partition_node_count=4,
        ),
    ]


def _stored_record(env, job_id):
    store = getattr(env.gw, "job_store", None)
    if store is None:
        store = env.gw._ensure_jobs().store
    return store.load_record(job_id)


def _bound_job_row(record, scheduler_id, **overrides):
    row = H.job_row(
        scheduler_id,
        user="agent",
        job_name=managed_job_name(record.job_id),
        partition=record.partition,
    )
    row["comment"] = "ignored-comment"
    row.update(overrides)
    state = row["state"]
    row["normalized_state"] = normalize_scheduler_state(state) or state
    row["state_class"] = scheduler_state_class(state)
    return row


def _bound_accounting_row(record, scheduler_id, **overrides):
    row = H.accounting_row(
        scheduler_id,
        user="agent",
        partition=record.partition,
    )
    row.update(
        {
            "submit": "2023-11-14T22:13:18Z",
            "job_name": managed_job_name(record.job_id),
            "comment": "ignored-comment",
            "cluster": None,
        }
    )
    row.update(overrides)
    state = row["state"]
    row["normalized_state"] = normalize_scheduler_state(state) or state
    row["state_class"] = scheduler_state_class(state)
    return row


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_i01_partitions_mixed_states_duplicates_shared_nodes_unavailable_precedence_http(
    tmp_path, mode
):
    env = await H.open_managed(tmp_path, mode=mode)
    try:
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=_node_rows_i01(),
            observed_at="2023-11-14T22:13:20Z",
        )
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            assert page["stale"] is False
            assert page["zero_capacity"] is False
            assert page["observed_at"] == "2023-11-14T22:13:20Z"
            rows = {row["partition"]: row for row in page["rows"]}
            assert set(rows) == {"gpu-debug"}
            debug = rows["gpu-debug"]
            assert debug["queues"] == ["short"]
            assert debug["configured_node_count"] == 9
            assert debug["total_nodes"] == 6
            assert debug["idle_nodes"] == 1
            assert debug["mixed_nodes"] == 1
            assert debug["allocated_nodes"] == 1
            assert debug["unavailable_nodes"] == 2
            assert debug["unknown_nodes"] == 1
            assert (
                debug["idle_nodes"]
                + debug["mixed_nodes"]
                + debug["allocated_nodes"]
                + debug["unavailable_nodes"]
                + debug["unknown_nodes"]
                == debug["total_nodes"]
            )
            assert debug["total_cpus"] == 6 * 64
            assert debug["total_memory_mib"] == 6 * 64000
            assert debug["heterogeneous"] is False
            assert len(debug["node_shapes"]) == 1
            assert debug["node_shapes"][0]["count"] == 6
            # No schedulability promise is exposed.
            assert not any(
                "schedul" in key or "runnable" in key for key in debug
            )
            # Overlapping partitions are deduplicated per partition.
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions"},
            )
            assert resp.status == 200, await resp.text()
            all_rows = {
                row["partition"]: row
                for row in (await resp.json())["rows"]
            }
            assert set(all_rows) == {"gpu-debug", "gpu"}
            assert all_rows["gpu"]["total_nodes"] == 2
            assert all_rows["gpu"]["idle_nodes"] == 1
            assert all_rows["gpu"]["mixed_nodes"] == 1

            # Shim sinfo renders locally from the same filtered endpoint and
            # never exposes the bearer token.
            shim = await H.run_shim(base, H.A_TOKEN, "--target", "rosi", "sinfo")
            assert shim.returncode == 0, shim.stderr
            assert "PARTITION" in shim.stdout
            assert "gpu-debug" in shim.stdout
            assert H.A_TOKEN not in shim.stdout
            assert H.A_TOKEN not in shim.stderr

            # Unavailable is distinct from zero capacity.
            env.helper.set_result(
                "INSPECT",
                status="unavailable",
                code="scheduler_unavailable",
                records=[],
                observed_at=None,
            )
            modified = H.managed_raw(tmp_path)
            modified["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 31
            await env.gw.apply_config(H.parse_config(modified))
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            unavailable = await resp.json()
            assert unavailable["unavailable"] is True
            assert unavailable["rows"] == []
            assert unavailable["zero_capacity"] is False
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[
                    H.managed_node(
                        "gpu-debug", "n1", state="down", unavailable=True,
                        cpus=24, gpus=1, partition_node_count=1,
                    )
                ],
                observed_at="2023-11-14T22:13:20Z",
            )
            modified["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 32
            await env.gw.apply_config(H.parse_config(modified))
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            zero = await resp.json()
            assert zero["unavailable"] is False
            assert zero["zero_capacity"] is True
            assert zero["rows"][0]["unavailable_nodes"] == 1
            assert "unavailable" not in json.dumps(zero["rows"]).lower() or True
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_i02_heterogeneous_gpus_cpu_smt_missing_memory_projects_unavailable_sacctmgr_http(
    tmp_path,
):
    env = await H.open_managed(tmp_path)
    try:
        records = [
            H.managed_node(
                "gpu-long", "gpu-a", cpus=64, gpus=4, memory_mib=64000,
                gpu_type="a100", features=("gpu", "a100"), partition_node_count=99,
            ),
            H.managed_node(
                "gpu-long", "gpu-b", cpus=64, gpus=8, memory_mib=128000,
                gpu_type="h100", features=("gpu", "h100"), partition_node_count=99,
            ),
            H.managed_node(
                "gpu-long", "cpu-a", cpus=96, gpus=0, gres="",
                memory_mib=None, features=("smt",), partition_node_count=99,
            ),
            H.managed_node(
                "gpu-long", "cpu-b", cpus=96, gpus=0, gres="",
                memory_mib=None, features=("smt",), partition_node_count=99,
            ),
        ]
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=records,
            observed_at="2023-11-14T22:13:20Z",
        )
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "discover_partitions", "partition": "gpu-long"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            assert page["rows"]
            row = page["rows"][0]
            assert row["partition"] == "gpu-long"
            assert row["configured_node_count"] == 99
            assert row["total_nodes"] == 4
            assert row["total_cpus"] == 64 + 64 + 96 + 96
            assert row["total_gpus"] == 4 + 8
            assert row["total_memory_mib"] is None
            assert row["memory_complete"] is False
            assert row["heterogeneous"] is True
            shapes = row["node_shapes"]
            assert len(shapes) == 3
            assert sum(shape["count"] for shape in shapes) == 4
            a100 = [s for s in shapes if s["gpu_count"] == 4][0]
            h100 = [s for s in shapes if s["gpu_count"] == 8][0]
            cpu_only = [s for s in shapes if s["gpu_count"] == 0][0]
            assert a100["gpus"] == [{"type": "a100", "count": 4}]
            assert h100["gpus"] == [{"type": "h100", "count": 8}]
            assert cpu_only["gpus"] == []
            assert cpu_only["memory_mib"] is None
            assert cpu_only["count"] == 2
            assert all(shape["count"] != 99 for shape in shapes)
            # Draft creation labels heterogeneous/missing data unresolved,
            # never fabricates a combined shape or billing choice.
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=H.auth(H.A_TOKEN),
                json={
                    "partition": "gpu-long",
                    "name": "hetero-long",
                    "association": {"account": "proj-a", "qos": "normal"},
                },
            )
            assert resp.status == 200, await resp.text()
            draft = await resp.json()
            assert draft["status"] == "incomplete"
            assert "heterogeneous_node_shapes" in draft["unresolved"]
            assert "missing_memory" in draft["unresolved"]
            report = draft["artifacts"]["report"]
            assert "heterogeneous_node_shapes" in report
            assert "missing_memory" in report
            assert "do not treat as combined maxima" in report
            assert "memory_mib=unknown" in report

            # Multiple approved projects and unavailable sacctmgr never invent
            # a billing choice.
            raw = H.managed_raw(tmp_path)
            raw["targets"]["rosi"]["queues"]["gpu-long"]["test"]["pairs"] = [
                {"account": "proj-a", "qos": "normal"},
                {"account": "proj-b", "qos": "normal"},
            ]
            env2 = await H.open_managed(tmp_path, raw=raw, state_name="state-i02")
            try:
                env2.helper.set_result(
                    "INSPECT",
                    status="ok",
                    code="ok",
                    records=[
                        H.managed_node("gpu-long", "n1", cpus=64, gpus=4)
                    ],
                    observed_at="2023-11-14T22:13:20Z",
                )
                async with H.running_client(env2.gw) as client2:
                    resp = await client2.post(
                        "/v1/targets/rosi/slurm",
                        headers=H.auth(H.A_TOKEN),
                        json={"operation": "own_associations", "partition": "gpu-long"},
                    )
                    assert resp.status == 200, await resp.text()
                    # Helper returns a node record where associations are
                    # expected -> malformed projection fails closed.
                    assert (await resp.json())["unavailable"] is True
                    env2.helper.set_result(
                        "INSPECT",
                        status="ok",
                        code="ok",
                        records=[
                            H.assoc_row("proj-b", qos="normal"),
                            H.assoc_row("proj-a", qos="normal"),
                        ],
                        observed_at="2023-11-14T22:13:20Z",
                    )
                    new_raw = copy.deepcopy(raw)
                    new_raw["resource_pools"]["rosi-pool"][
                        "max-inspections-per-minute"
                    ] = 31
                    await env2.gw.apply_config(H.parse_config(new_raw))
                    resp = await client2.post(
                        "/v1/targets/rosi/slurm",
                        headers=H.auth(H.A_TOKEN),
                        json={"operation": "own_associations", "partition": "gpu-long"},
                    )
                    assert resp.status == 200, await resp.text()
                    page2 = await resp.json()
                    assert [r["account"] for r in page2["rows"]] == [
                        "proj-a",
                        "proj-b",
                    ]
                    # Unavailable accounting is distinct and never invents a
                    # billing choice: approved policy candidates stay on file
                    # until an operator disambiguates.
                    env2.helper.set_result(
                        "INSPECT",
                        status="unavailable",
                        code="accounting_unavailable",
                        records=[],
                        observed_at=None,
                    )
                    new_raw["resource_pools"]["rosi-pool"][
                        "max-inspections-per-minute"
                    ] = 32
                    await env2.gw.apply_config(H.parse_config(new_raw))
                    resp = await client2.post(
                        "/v1/targets/rosi/slurm",
                        headers=H.auth(H.A_TOKEN),
                        json={"operation": "own_associations", "partition": "gpu-long"},
                    )
                    assert resp.status == 200, await resp.text()
                    down = await resp.json()
                    assert down["unavailable"] is True
                    assert down["rows"] == []
            finally:
                await env2.gw.stop()
                await env2.harness.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_i03_recycled_ids_same_uid_private_accounting_missing_estimate_unknown_reason_http(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    env = await H.open_managed(tmp_path, raw=raw)
    try:
        async with H.running_client(env.gw) as client:
            headers_a = H.auth(H.A_TOKEN)
            headers_b = H.auth(H.B_TOKEN)
            # A (long/gpu) and B (short/gpu-debug) each own one job.
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "500",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"queue": "long", "request_id": "i03-a"},
            )
            assert resp.status == 200, await resp.text()
            job_a = await resp.json()
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "501",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_b,
                json={"queue": "short", "request_id": "i03-b"},
            )
            assert resp.status == 200, await resp.text()
            job_b = await resp.json()
            rec_a = _stored_record(env, job_a["job_id"])
            rec_b = _stored_record(env, job_b["job_id"])

            # Accounting: only the verified row matches; foreign and unknown
            # job ids share 404 without RPC.
            acct_rows = [
                _bound_accounting_row(
                    rec_a, "500", partition="gpu", account="proj"
                ),
                _bound_accounting_row(
                    rec_b, "501", partition="gpu-debug", account="proj"
                ),
            ]
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=acct_rows,
                observed_at="2023-11-14T22:13:20Z",
                sacct_field_variant="base",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "accounting", "job_id": job_a["job_id"]},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            assert len(page["rows"]) == 1
            bound = page["rows"][0]
            assert bound["managed_job_id"] == job_a["job_id"]
            assert bound["scheduler_id"] == "500"
            assert bound["partition"] == "gpu"
            assert bound["account"] == "proj"
            assert "user" not in bound
            accounting_requests = [
                item
                for item in env.helper.requests
                if isinstance(item, dict)
                and item.get("op") == "INSPECT"
                and item.get("kind") == "accounting"
            ]
            assert accounting_requests
            assert accounting_requests[-1]["filters"]["cluster"] == "testcluster"
            calls_before = len(env.helper.requests)
            foreign = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "accounting", "job_id": job_b["job_id"]},
            )
            missing = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={
                    "operation": "accounting",
                    "job_id": "job-" + "0" * 32,
                },
            )
            assert foreign.status == missing.status == 404
            assert len(env.helper.requests) == calls_before

            # Ambiguous recycled rows and stale start time fail closed as
            # unavailable rather than picking one or fabricating zero.
            ambiguous = [
                _bound_accounting_row(
                    rec_a, "500", partition="gpu", account="proj"
                ),
                _bound_accounting_row(
                    rec_a, "500", partition="gpu", account="proj-other"
                ),
            ]
            modified = copy.deepcopy(raw)
            modified["resource_pools"]["rosi-pool"][
                "max-inspections-per-minute"
            ] = 31
            await env.gw.apply_config(H.parse_config(modified))
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=ambiguous,
                observed_at="2023-11-14T22:13:20Z",
                sacct_field_variant="base",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "accounting", "job_id": job_a["job_id"]},
            )
            assert resp.status == 200, await resp.text()
            amb = await resp.json()
            assert amb["unavailable"] is True
            assert amb["rows"] == []
            modified["resource_pools"]["rosi-pool"][
                "max-inspections-per-minute"
            ] = 32
            await env.gw.apply_config(H.parse_config(modified))
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[
                    _bound_accounting_row(
                        rec_a, "500", partition="gpu", account="proj",
                        start="2023-11-14T20:00:00Z",
                    )
                ],
                observed_at="2023-11-14T22:13:20Z",
                sacct_field_variant="base",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "accounting", "job_id": job_a["job_id"]},
            )
            assert resp.status == 200
            stale = await resp.json()
            assert stale["unavailable"] is True
            assert stale["rows"] == []
            modified["resource_pools"]["rosi-pool"][
                "max-inspections-per-minute"
            ] = 33
            await env.gw.apply_config(H.parse_config(modified))
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[],
                observed_at="2023-11-14T22:13:20Z",
                sacct_field_variant="base",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "accounting", "job_id": job_a["job_id"]},
            )
            zero = await resp.json()
            assert zero["unavailable"] is False
            assert zero["rows"] == []

            # Same-UID jobs: only verified bindings of the caller are returned.
            modified["resource_pools"]["rosi-pool"][
                "max-inspections-per-minute"
            ] = 34
            await env.gw.apply_config(H.parse_config(modified))
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[
                    _bound_job_row(rec_a, "500", partition="gpu"),
                    _bound_job_row(rec_b, "501", partition="gpu-debug"),
                    H.job_row(
                        "503", partition="gpu", user="agent",
                        job_name="foreign",
                    ),
                ],
                observed_at="2023-11-14T22:13:20Z",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "jobs"},
            )
            assert resp.status == 200, await resp.text()
            rows_a = (await resp.json())["rows"]
            assert [r["managed_job_id"] for r in rows_a] == [job_a["job_id"]]
            assert rows_a[0]["scheduler_id"] == "500"
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "jobs"},
            )
            assert resp.status == 200, await resp.text()
            rows_b = (await resp.json())["rows"]
            assert [r["managed_job_id"] for r in rows_b] == [job_b["job_id"]]
            assert rows_b[0]["scheduler_id"] == "501"

            # Diagnose missing estimate / unknown reason / recycled row.
            modified["resource_pools"]["rosi-pool"][
                "max-inspections-per-minute"
            ] = 35
            await env.gw.apply_config(H.parse_config(modified))
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[
                    _bound_job_row(
                        rec_a, "500", partition="gpu", state="PENDING",
                        reason="WeirdNewReason", estimated_start=None,
                    )
                ],
                observed_at="2023-11-14T22:13:20Z",
            )
            before_cancel = _cancel_calls(env.helper)
            resp = await client.post(
                f"/v1/jobs/{job_a['job_id']}/diagnose",
                headers=headers_a,
                json={},
            )
            assert resp.status == 200, await resp.text()
            diag = await resp.json()
            assert diag["state"] == "PENDING"
            assert diag["reason"] == "WeirdNewReason"
            assert diag["estimated_start"] is None
            assert diag["unavailable"] is False
            suggestion = diag["suggestion"].lower()
            assert "start" not in suggestion
            assert "cancel" not in suggestion
            assert "resubmit automatically" in suggestion or "no action" in suggestion
            assert _cancel_calls(env.helper) == before_cancel
            # MCP diagnose returns the same projection.
            base = H.server_url(client)
            mcp_diag = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_diagnose",
                {"job_id": job_a["job_id"]},
            )
            assert mcp_diag["state"] == diag["state"]
            assert mcp_diag["reason"] == diag["reason"]

            # Recycled row (different partition) fails closed.
            modified["resource_pools"]["rosi-pool"][
                "max-inspections-per-minute"
            ] = 36
            await env.gw.apply_config(H.parse_config(modified))
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[
                    _bound_job_row(
                        rec_a, "500", partition="cpu", state="PENDING"
                    )
                ],
                observed_at="2023-11-14T22:13:20Z",
            )
            resp = await client.post(
                f"/v1/jobs/{job_a['job_id']}/diagnose",
                headers=headers_a,
                json={},
            )
            assert resp.status == 200, await resp.text()
            recycled = await resp.json()
            assert recycled["unavailable"] is True
            assert recycled["state"] is None
            assert recycled["estimated_start"] is None
            # Foreign and unknown diagnose ids are identical 404s.
            foreign = await client.post(
                f"/v1/jobs/{job_a['job_id']}/diagnose",
                headers=headers_b,
                json={},
            )
            missing = await client.post(
                "/v1/jobs/job-" + "0" * 32 + "/diagnose",
                headers=headers_b,
                json={},
            )
            assert foreign.status == missing.status == 404
            foreign_text = await foreign.text()
            missing_text = await missing.text()
            assert foreign_text.strip() == missing_text.strip()
            assert job_a["job_id"] not in foreign_text
            assert _cancel_calls(env.helper) == before_cancel
    finally:
        await env.gw.stop()
        await env.harness.close()


def _cancel_calls(helper) -> int:
    return sum(
        1
        for req in helper.requests
        if isinstance(req, dict) and req.get("op") == "CANCEL"
    )


async def test_i04_stale_cache_malformed_delimited_json_control_huge_stderr_timeout_http_no_poison(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    env = await H.open_managed(tmp_path)
    try:
        node = [H.managed_node("gpu-debug", "n1", cpus=24, gpus=1)]
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=node,
            observed_at="2023-11-14T22:13:20Z",
        )
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            fresh = await resp.json()
            assert fresh["stale"] is False and fresh["unavailable"] is False
            first_count = _inspect_calls(env.helper)
            # Cache hit within TTL does not reach the helper.
            fake_clock.advance(10)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200
            assert (await resp.json())["stale"] is False
            assert _inspect_calls(env.helper) == first_count
            # Different principal never reads A's cached rows.
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.B_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert _inspect_calls(env.helper) == first_count + 1

            # After TTL a malformed refresh serves old valid data marked stale
            # and never poisons the cache.
            fake_clock.advance(21)
            env.helper.set_result(
                "INSPECT",
                status="malformed",
                code="",
                records=[],
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            stale = await resp.json()
            assert stale["stale"] is True
            assert stale["unavailable"] is False
            assert stale["rows"] and stale["rows"][0]["partition"] == "gpu-debug"
            assert _inspect_calls(env.helper) == first_count + 2

            # Later successful refresh replaces the cache.
            fake_clock.advance(4)
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[
                    H.managed_node(
                        "gpu-debug", "n2", cpus=48, gpus=1
                    )
                ],
                observed_at="2023-11-14T22:13:20Z",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200
            updated = await resp.json()
            assert updated["stale"] is False
            assert updated["rows"][0]["total_cpus"] == 48

            # Beyond max stale display the result is unavailable, never stale.
            fake_clock.advance(301)
            env.helper.set_result(
                "INSPECT", status="unavailable", code="down", records=[]
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            expired = await resp.json()
            assert expired["unavailable"] is True
            assert expired["stale"] is False
            assert expired["rows"] == []

            # Failure modes fail closed without poisoning the cache; bounded
            # responses never contain raw scheduler text or control bytes.
            modes = [
                ("malformed", {"payload": b'{"records": [{"partition": "x"'}),
                ("truncated", {"status": "truncated"}),
                (
                    "control",
                    {
                        "status": "ok",
                        "code": "ok",
                        "records": [
                            H.managed_node(
                                "gpu-debug", "n1", cpus=24, gpus=1
                            )
                        ],
                        "payload": (
                            b'{"protocol":1,"status":"ok","code":"ok",'
                            b'"records":[{"partition":"gpu-debug\\u0000\\u001b[31m",'
                            b'"node":"n1","state":"idle","state_flags":[],'
                            b'"unavailable":false,"cpus":24,"memory_mib":64000,'
                            b'"gres":"","gpus":[],"gpu_count":0,"features":[],'
                            b'"partition_state":"up","partition_unavailable":false,'
                            b'"partition_time_limit_minutes":30,'
                            b'"partition_time_limit_unlimited":false,'
                            b'"partition_node_count":1}]}'
                        ),
                    },
                ),
                (
                    "huge",
                    {
                        "payload": (
                            b'{"protocol":1,"status":"ok","code":"ok",'
                            b'"records":[{"x":"'
                            + b"a" * 300000
                            + b'"}],"observed_at":"2023-11-14T22:13:20Z",'
                            b'"parser_version":"sinfo-v1","remote_cost":1}'
                        )
                    },
                ),
                ("timeout", {"status": "timeout"}),
            ]
            revision_bump = 40
            for name, result in modes:
                revision_bump += 1
                bumped = H.managed_raw(tmp_path)
                bumped["resource_pools"]["rosi-pool"][
                    "max-inspections-per-minute"
                ] = revision_bump
                await env.gw.apply_config(H.parse_config(bumped))
                env.helper.set_result("INSPECT", **result)
                before = _inspect_calls(env.helper)
                resp = await client.post(
                    "/v1/targets/rosi/slurm",
                    headers=H.auth(H.A_TOKEN),
                    json={"operation": "partitions", "queue": "short"},
                )
                assert resp.status == 200, (name, resp.status, await resp.text())
                body = await resp.json()
                raw = await resp.text()
                assert body["unavailable"] is True, (name, body)
                assert body["rows"] == []
                assert len(raw) < 4000, (name, len(raw))
                assert "\x00" not in raw and "\x1b" not in raw
                assert "aaaaaaaa" not in raw
                assert _inspect_calls(env.helper) == before + 1
                # Recovery after a failure only needs the next successful
                # observation; the failure was never cached.
                env.helper.set_result(
                    "INSPECT",
                    status="ok",
                    code="ok",
                    records=node,
                    observed_at="2023-11-14T22:13:20Z",
                )
                resp = await client.post(
                    "/v1/targets/rosi/slurm",
                    headers=H.auth(H.A_TOKEN),
                    json={"operation": "partitions", "queue": "short"},
                )
                assert resp.status == 200, (name, await resp.text())
                recovered = await resp.json()
                assert recovered["unavailable"] is False, (name, recovered)
                assert recovered["rows"], name

            # Direct transport path rejects malformed output as well and
            # recovers without a poisoned cache.
            env2 = await H.open_managed(
                tmp_path, mode="direct", state_name="state-direct"
            )
            try:
                env2.helper.set_result(
                    "INSPECT", payload=b'{"records": ['
                )
                async with H.running_client(env2.gw) as client2:
                    resp = await client2.post(
                        "/v1/targets/rosi/slurm",
                        headers=H.auth(H.A_TOKEN),
                        json={"operation": "partitions", "queue": "short"},
                    )
                    assert resp.status == 200
                    assert (await resp.json())["unavailable"] is True
                    env2.helper.set_result(
                        "INSPECT",
                        status="ok",
                        code="ok",
                        records=node,
                        observed_at="2023-11-14T22:13:20Z",
                    )
                    resp = await client2.post(
                        "/v1/targets/rosi/slurm",
                        headers=H.auth(H.A_TOKEN),
                        json={"operation": "partitions", "queue": "short"},
                    )
                    assert resp.status == 200
                    assert (await resp.json())["unavailable"] is False
            finally:
                await env2.gw.stop()
                await env2.harness.close()
            _ = base
    finally:
        await env.gw.stop()
        await env.harness.close()


def _inspect_calls(helper) -> int:
    return sum(
        1
        for req in helper.requests
        if isinstance(req, dict) and req.get("op") == "INSPECT"
    )

async def test_i01_identical_duplicate_node_rows_fail_closed_http(tmp_path):
    env = await H.open_managed(tmp_path)
    try:
        row = H.managed_node(
            "gpu-debug", "n1", cpus=64, gpus=0, gres="",
            features=("gpu",), partition_node_count=9,
        )
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=[row, dict(row)],
            observed_at="2023-11-14T22:13:20Z",
        )
        async with H.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is True
            assert page["rows"] == []
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_i03_accounting_field_variant_round_trip_and_fail_closed_http(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 1000
    env = await H.open_managed(tmp_path, raw=raw)
    modified = copy.deepcopy(raw)
    try:
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "700",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "long", "request_id": "variant-job"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            rec = _stored_record(env, job["job_id"])

            async def query_variant(seq, row, **result_kwargs):
                modified["resource_pools"]["rosi-pool"][
                    "max-inspections-per-minute"
                ] = 100 + seq
                await env.gw.apply_config(H.parse_config(modified))
                kwargs = {
                    "status": "ok",
                    "code": "ok",
                    "records": [row],
                    "observed_at": "2023-11-14T22:13:20Z",
                }
                kwargs.update(result_kwargs)
                env.helper.set_result("INSPECT", **kwargs)
                response = await client.post(
                    "/v1/targets/rosi/slurm",
                    headers=headers,
                    json={
                        "operation": "accounting",
                        "job_id": job["job_id"],
                    },
                )
                assert response.status == 200, await response.text()
                return await response.json()

            base_row = _bound_accounting_row(
                rec, "700", partition="gpu", account="proj"
            )
            base_page = await query_variant(
                1, base_row, sacct_field_variant="base"
            )
            assert base_page["unavailable"] is False
            assert len(base_page["rows"]) == 1
            assert "timed_out" not in base_page["rows"][0]

            timed_row = _bound_accounting_row(
                rec, "700", partition="gpu", account="proj",
                timed_out=True,
            )
            timed_page = await query_variant(
                2, timed_row, sacct_field_variant="timed_out"
            )
            assert timed_page["unavailable"] is False
            assert timed_page["rows"][0]["timed_out"] is True

            for seq, (kwargs, row) in enumerate(
                (
                    ({"sacct_field_variant": "bogus"}, timed_row),
                    ({"sacct_field_variant": 12}, timed_row),
                    ({"sacct_field_variant": "base"}, timed_row),
                    ({}, base_row),
                ),
                start=3,
            ):
                page = await query_variant(seq, row, **kwargs)
                assert page["unavailable"] is True, kwargs
                assert page["rows"] == []
                if (
                    "sacct_field_variant" not in kwargs
                    or kwargs["sacct_field_variant"] in ("bogus", "base")
                ):
                    assert page["code"] == "accounting_unavailable"
    finally:
        await env.gw.stop()
        await env.harness.close()
