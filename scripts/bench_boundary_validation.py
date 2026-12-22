#!/usr/bin/env python3
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Micro-benchmark computeMCP boundary validation for representative payloads.

Measures in-process Pydantic boundary validation cost for small MCP requests,
a realistic larger request, a persisted job record, a Slurm inspection response
page, gateway settings text parsing, and clearly labelled pre-change baseline
proxies.

The numbers are validation costs only. They intentionally exclude HTTP
transport, SSH, remote execution, Slurm scheduling and any other end-to-end
workload. For the streaming/polling requirement the script measures repeated
per-request boundary parses and reports the per-request cost; it does not run
the async streaming or polling loops.
"""

from __future__ import annotations

import argparse
import functools
import json
import os
import platform
import statistics
import sys
import time
import timeit
from dataclasses import asdict, dataclass
from typing import Any, Callable

try:
    import pydantic
    from compute_mcp.schemas.base import BoundaryError, parse_closed
    from compute_mcp.schemas.mcp import (
        ExecRequest,
        JobStartRequest,
        JobWaitRequest,
        StatusRequest,
        TargetsRequest,
    )
    from compute_mcp.schemas.records import load_record_model
    from compute_mcp.schemas.responses import (
        SlurmInspectPage,
        SqueueJobRow,
        parse_response,
    )
    from compute_mcp.schemas.settings import parse_gateway_settings
except ImportError as exc:
    sys.stderr.write(
        "error: cannot import computeMCP boundary models: "
        f"{exc}\n"
        "Install the package or run from the repository root with "
        "PYTHONPATH=src.\n"
    )
    raise SystemExit(2) from None

JSON_REPORT_MARKER = "=== JSON REPORT ==="
JOB_ID = "job-0123456789abcdef0123456789abcdef"


@dataclass(frozen=True)
class Result:
    name: str
    payload: str
    payload_bytes: int
    model: str
    iterations: int
    runs: int
    total_seconds: float
    per_call_us_median: float
    per_call_us_mean: float
    note: str = ""


def _compact_json(payload: object) -> str:
    return json.dumps(
        payload,
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    )


def _payload_bytes(payload: object) -> int:
    return len(_compact_json(payload).encode("utf-8"))


def _iterations(base: int, scale: float) -> int:
    return max(1, int(round(base * scale)))


def _build_exec_payload() -> dict[str, object]:
    return {
        "target": "dev-hal",
        "command": "uname -s",
        "timeout": 5.0,
    }


def _build_invalid_exec_payload() -> dict[str, object]:
    return {
        "target": "dev-hal",
        "command": "true",
        "timeout": -1.0,
        "bogus_field": "not allowed",
    }


def _build_job_start_payload() -> dict[str, object]:
    env = {
        "CUDA_VISIBLE_DEVICES": "0,1,2,3",
        "OMP_NUM_THREADS": "32",
        "OPENBLAS_NUM_THREADS": "1",
        "MKL_NUM_THREADS": "1",
        "NCCL_DEBUG": "INFO",
        "NCCL_IB_DISABLE": "0",
        "UCX_TLS": "rc,cuda_copy,cuda_ipc",
        "UCX_NET_DEVICES": "mlx5_0:1,mlx5_1:1",
        "MPI_BINDING": "cpu:bind",
        "PATH": "/usr/local/cuda/bin:/usr/local/bin:/usr/bin:/bin",
        "LD_LIBRARY_PATH": "/opt/openmpi/lib:/usr/local/cuda/lib64",
        "CUDA_MODULE_LOADING": "LAZY",
        "PYTHONUNBUFFERED": "1",
        "TEROK_TASK_ID": "W9",
        "COMPUTEMCP_RUN_LABEL": "benchmark-job-start",
        "SLURM_CPU_BIND": "cores",
        "SLURM_GPU_BIND": "closest",
        "SLURM_DISTRIBUTION": "block:block",
    }
    command = [
        "python3",
        "-m",
        "compute_mcp_benchmark",
        "--payload",
        "job_start_rich",
        "--iterations",
        "2000",
        "--target",
        "dev-hal",
        "--queue",
        "gpu-a100-queue",
        "--environment",
        "cuda-12-4",
        "--nodes",
        "2",
        "--gpus-per-node",
        "4",
        "--cpus-per-node",
        "32",
        "--mem-per-node",
        "256000M",
        "--walltime",
        "04:00:00",
        "--report",
        "/tmp/compute-benchmark-report.json",
        "--verbose",
    ]
    return {
        "kind": "private",
        "target": "dev-hal",
        "overrides": {
            "nodes": 2,
            "gpus-per-node": 4,
            "cpus-per-node": 32,
            "mem-per-node": "256000M",
            "mode": "gpu-proportional",
        },
        "root_mode": "fakeroot",
        "clean_home": "compute-run-01",
        "request_id": "req-2026-12-22-0001",
        "queue": "gpu-a100-queue",
        "environment": "cuda-12-4",
        "walltime": "04:00:00",
        "run_mode": "headless",
        "command": command,
        "env": env,
        "cwd": "/workspace",
        "workspace": {"scope": "private", "mode": "rw"},
    }


def _build_record_payload() -> dict[str, object]:
    correlation = "bench-correlation-token-0001"
    sha = "sha256:" + ("a" * 64)
    return {
        "version": 2,
        "schema_version": 5,
        "job_id": JOB_ID,
        "request_id": "req-2026-12-22-0001",
        "owner_client_id": "terok-w9-benchmark",
        "target": "dev-hal",
        "kind": "private",
        "parameters": {
            "nodes": 2,
            "gpus-per-node": 4,
            "cpus-per-node": 32,
            "mem-per-node": "256000M",
            "walltime": "04:00:00",
        },
        "state": "ready",
        "slurm_job_id": "1234567",
        "cluster": "hzdr-rome",
        "scheduler_state": "RUNNING",
        "root_mode": "fakeroot",
        "base_digest": "sha256:" + ("b" * 64),
        "home": "compute-run-01",
        "node": "nid001234",
        "container_endpoint": "10.0.0.5:2222",
        "relay_endpoint": "10.0.0.5:22001",
        "relay_host": "10.0.0.5",
        "relay_port": 22001,
        "relay_pid": 4242,
        "generation": 2,
        "terminal_reason": None,
        "correlation_token": correlation,
        "remote_state": "target",
        "created_at": 1766400000.0,
        "updated_at": 1766400600.0,
        "submitted_at": 1766400010.0,
        "ready_at": 1766400060.0,
        "terminal_at": None,
        "pool_id": "pool-gpu-01",
        "partition": "gpu-a100",
        "queue": "gpu-a100-queue",
        "resources": {
            "nodes": 2,
            "gpus": 8,
            "cpus": 64,
            "memory_mib": 524288,
        },
        "walltime_minutes": 240,
        "intent_digest": "sha256:" + ("c" * 64),
        "plan_digest": "sha256:" + ("d" * 64),
        "policy_revision": "rev-2026-12-22",
        "scheduler_binding": correlation,
        "conflicting_slurm_job_ids": ["1234566"],
        "resolved_slurm_job_ids": ["1234567"],
        "charged": True,
        "uncertainty_code": None,
        "owner_bucket": "terok-w9-benchmark",
        "shared": False,
        "settings": {
            "COMPUTEMCP_MODULES": "GCC/13.2 CUDA/12.4 OpenMPI/4.1",
            "COMPUTEMCP_PROVISION_ENV": (
                "CUDA_VISIBLE_DEVICES=0,1,2,3\nOMP_NUM_THREADS=32"
            ),
            "COMPUTEMCP_SBATCH_ARGS": "--gres=gpu:4\n--exclusive",
            "COMPUTEMCP_SRUN_ARGS": "--ntasks=2 --cpus-per-task=16",
            "PATH": "/usr/local/cuda/bin:/usr/bin:/bin",
            "LD_LIBRARY_PATH": "/opt/openmpi/lib:/usr/local/cuda/lib64",
            "CUDA_MODULE_LOADING": "LAZY",
        },
        "settings_path": (
            "/home/ubuntu/.computemcp/settings-"
            f"{JOB_ID}.sh"
        ),
        "rendered_sbatch_argv": [
            "sbatch",
            "--parsable",
            f"--job-name=computeMCP-{JOB_ID}",
            "--partition=gpu-a100",
            "--nodes=2",
            "--ntasks-per-node=2",
            "--cpus-per-task=16",
            "--gpus-per-node=4",
            "--mem=256000M",
            "--time=04:00:00",
            "--output=/home/ubuntu/.computemcp/job.out",
            "--error=/home/ubuntu/.computemcp/job.err",
            "--export=ALL",
            "--chdir=/workspace",
            f"/home/ubuntu/.computemcp/settings-{JOB_ID}.sh",
        ],
        "rendered_srun_argv": [
            "srun",
            "--jobid=1234567",
            "--ntasks=2",
            "--cpus-per-task=16",
            "--gpus-per-task=4",
            "--mem=0",
            "--chdir=/workspace",
            "--export=ALL",
            "/bin/bash",
            "-lc",
            "cd /workspace && python3 -m benchmark --iterations 2000",
        ],
        "rendered_sbatch_script_digest": sha,
        "rendered_renderer_revision": "renderer-1.2.3",
        "environment": "cuda-12-4",
        "deployment_id": "dep-0001",
        "deployment_identity": {
            "target": "dev-hal",
            "queue": "gpu-a100-queue",
            "environment": "cuda-12-4",
            "deployment_id": "dep-0001",
            "recipe_build_revision": "recipe-7",
        },
        "recipe_build_revision": "recipe-7",
        "requested_selectors": {
            "target": {"named": "dev-hal"},
            "queue": {"named": "gpu-a100-queue"},
            "environment": {"named": "cuda-12-4"},
        },
        "selector": None,
        "preset_alias": None,
        "preset_binding_digest": None,
        "preset_lock_digest": None,
        "preset_parent_chain": [],
        "run_mode": "headless",
        "run_command": [
            "bash",
            "-lc",
            "cd /workspace && python3 -m benchmark --iterations 2000",
        ],
        "run_env": [
            ["CUDA_VISIBLE_DEVICES", "0,1,2,3"],
            ["OMP_NUM_THREADS", "32"],
            ["OPENBLAS_NUM_THREADS", "1"],
            ["MKL_NUM_THREADS", "1"],
            ["PATH", "/usr/local/cuda/bin:/usr/bin:/bin"],
            ["LD_LIBRARY_PATH", "/opt/openmpi/lib:/usr/local/cuda/lib64"],
            ["CUDA_MODULE_LOADING", "LAZY"],
            ["PYTHONUNBUFFERED", "1"],
        ],
        "run_cwd": "/workspace",
        "workspace_scope": "private",
        "workspace_mode": "rw",
        "workspace_dir": "/workspace",
        "revision": 3,
        "scheduler_status": "RUNNING",
        "scheduler_code": None,
        "auth_verified": True,
        "auth_verified_at": 1766400061.5,
        "scheduler_running_at": 1766400062.0,
        "deployment_binding_digest": "sha256:" + ("e" * 64),
        "host_key_adopted_fingerprint": "SHA256:abcdefghijklmnop0123456789",
        "host_key_adopted_at": 1766400005.0,
    }


def _build_squeue_rows() -> list[dict[str, object]]:
    rows = []
    for index in range(50):
        rows.append(
            {
                "scheduler_id": str(8000000 + index),
                "state": "RUNNING" if index % 5 else "PENDING",
                "source": "squeue",
                "normalized_state": "running" if index % 5 else "pending",
                "state_class": "active",
                "partition": "gpu-a100",
                "job_name": f"bench-job-{index:03d}",
                "user": "ubuntu",
                "cpus": 16,
                "nodes": 1,
                "time": "00:10:30",
                "nodelist": f"nid{index:06d}",
                "reason": "None",
                "estimated_start": None,
                "comment": "computeMCP benchmark",
                "managed_job_id": "job-" + f"{index:032x}",
                "cluster": "hzdr-rome",
            }
        )
    return rows


def _build_slurm_page_payload(
    rows: list[dict[str, object]],
) -> dict[str, object]:
    return {
        "operation": "jobs",
        "observed_at": "2026-12-22T12:00:00Z",
        "stale": False,
        "policy_revision": "rev-2026-12-22",
        "rows": rows,
        "next_cursor": "cursor-0000000000000000000000000000000000000000",
        "unavailable": False,
        "zero_capacity": False,
        "selection": {
            "queue": "gpu-a100-queue",
            "environment": "cuda-12-4",
            "limit": 50,
        },
        "code": None,
        "incomplete": False,
    }


def _build_environ() -> dict[str, str]:
    return {
        "COMPUTEMCP_STATE_DIR": "/var/lib/computemcp/state",
        "COMPUTEMCP_GATEWAY": "http://gateway.local:2222",
        "COMPUTEMCP_TOKEN": "benchmark-token-placeholder",
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "XDG_CONFIG_HOME": "/home/dev/.config",
        "COMPUTEMCP_LOCK_WAIT_SECONDS": "10.0",
    }


def _build_job_wait_payload() -> dict[str, object]:
    return {
        "job_id": JOB_ID,
        "timeout": 30.0,
    }


def _baseline_old_exec_body_coercion(
    body: dict[str, object],
) -> dict[str, object]:
    """Inline baseline proxy for the pre-change hand-written exec body parse.

    This is deliberately NOT the same code as the validated path; it only
    reproduces the old ``dict.get`` plus ``int(timeout)`` coercion pattern for
    a rough scale comparison.
    """
    target = str(body.get("target", ""))
    command = str(body.get("command", ""))
    cwd_raw = body.get("cwd")
    cwd = str(cwd_raw) if cwd_raw is not None else None
    timeout_raw = body.get("timeout")
    if timeout_raw is None or timeout_raw == "":
        timeout = 30.0
    else:
        timeout = float(int(timeout_raw))  # type: ignore[arg-type]
    env_raw = body.get("env")
    if isinstance(env_raw, dict):
        env = {str(key): str(value) for key, value in env_raw.items()}
    else:
        env = {}
    return {
        "target": target,
        "command": command,
        "cwd": cwd,
        "timeout": timeout,
        "env": env,
    }


def _invalid_exec_issues(payload: dict[str, object]) -> list[str]:
    try:
        parse_closed(ExecRequest, payload, "computeMCP_exec")
    except BoundaryError as exc:
        return sorted(
            f"{issue['loc']}:{issue['type']}" for issue in exc.issues
        )
    raise AssertionError("invalid ExecRequest payload unexpectedly validated")


def _make_invalid_exec_callable(
    payload: dict[str, object],
) -> Callable[[], int]:
    def invalid_call() -> int:
        try:
            parse_closed(ExecRequest, payload, "computeMCP_exec")
        except BoundaryError as exc:
            return len(exc.issues)
        raise AssertionError(
            "invalid ExecRequest payload unexpectedly validated"
        )

    return invalid_call


def _measure(
    *,
    name: str,
    payload: str,
    payload_bytes: int,
    model: str,
    call: Callable[[], object],
    iterations: int,
    runs: int,
    note: str = "",
) -> Result:
    # One untimed warm-up call keeps lazy schema compilation out of the first
    # timed repeat.
    call()
    raw = timeit.repeat(
        call,
        number=iterations,
        repeat=runs,
        timer=time.perf_counter,
    )
    per_call_us = [
        seconds / iterations * 1e6 for seconds in raw
    ]
    return Result(
        name=name,
        payload=payload,
        payload_bytes=payload_bytes,
        model=model,
        iterations=iterations,
        runs=runs,
        total_seconds=sum(raw),
        per_call_us_median=statistics.median(per_call_us),
        per_call_us_mean=statistics.mean(per_call_us),
        note=note,
    )


def run(args: argparse.Namespace) -> dict[str, Any]:
    base = args.iterations
    runs = args.runs

    exec_payload = _build_exec_payload()
    invalid_exec_payload = _build_invalid_exec_payload()
    targets_payload: dict[str, object] = {}
    status_payload = {"target": "dev-hal"}
    job_start_payload = _build_job_start_payload()
    record_payload = _build_record_payload()
    squeue_rows = _build_squeue_rows()
    slurm_page_payload = _build_slurm_page_payload(squeue_rows)
    environ = _build_environ()
    job_wait_payload = _build_job_wait_payload()

    record_json = _compact_json(record_payload)
    issue_labels = _invalid_exec_issues(invalid_exec_payload)

    def parse_squeue_rows() -> list[SqueueJobRow]:
        return [
            parse_response(
                SqueueJobRow,
                row,
                "gateway.response.squeue_row",
            )
            for row in squeue_rows
        ]

    results: list[Result] = []
    results.append(
        _measure(
            name="exec_request_small",
            payload="exec_small",
            payload_bytes=_payload_bytes(exec_payload),
            model="parse_closed(mcp.ExecRequest)",
            call=functools.partial(
                parse_closed,
                ExecRequest,
                exec_payload,
                "computeMCP_exec",
            ),
            iterations=_iterations(base, 1.0),
            runs=runs,
        )
    )
    results.append(
        _measure(
            name="targets_request_minimal",
            payload="targets_min",
            payload_bytes=_payload_bytes(targets_payload),
            model="parse_closed(mcp.TargetsRequest)",
            call=functools.partial(
                parse_closed,
                TargetsRequest,
                targets_payload,
                "computeMCP_targets",
            ),
            iterations=_iterations(base, 1.0),
            runs=runs,
        )
    )
    results.append(
        _measure(
            name="status_request_minimal",
            payload="status_min",
            payload_bytes=_payload_bytes(status_payload),
            model="parse_closed(mcp.StatusRequest)",
            call=functools.partial(
                parse_closed,
                StatusRequest,
                status_payload,
                "computeMCP_status",
            ),
            iterations=_iterations(base, 1.0),
            runs=runs,
        )
    )
    results.append(
        _measure(
            name="exec_request_invalid",
            payload="exec_invalid",
            payload_bytes=_payload_bytes(invalid_exec_payload),
            model="parse_closed(mcp.ExecRequest) error path",
            call=_make_invalid_exec_callable(invalid_exec_payload),
            iterations=_iterations(base, 0.5),
            runs=runs,
            note=(
                "raises BoundaryError and maps "
                f"{len(issue_labels)} FieldIssue entries via field_issues "
                f"({', '.join(issue_labels)})"
            ),
        )
    )
    results.append(
        _measure(
            name="job_start_request_rich",
            payload="job_start_rich",
            payload_bytes=_payload_bytes(job_start_payload),
            model="parse_closed(mcp.JobStartRequest)",
            call=functools.partial(
                parse_closed,
                JobStartRequest,
                job_start_payload,
                "computeMCP_job_start",
            ),
            iterations=_iterations(base, 0.25),
            runs=runs,
            note=(
                "private headless job with PreservedOverrides, command argv "
                "and an 18-entry env mapping"
            ),
        )
    )
    results.append(
        _measure(
            name="job_record_v5",
            payload="record_v5",
            payload_bytes=len(record_json.encode("utf-8")),
            model="load_record_model(JobRecordV5)",
            call=functools.partial(load_record_model, record_payload),
            iterations=_iterations(base, 0.15),
            runs=runs,
            note=(
                "schema_version 5 headless/workspace record with resources, "
                "argv, run_env and settings"
            ),
        )
    )
    results.append(
        _measure(
            name="slurm_inspect_page_50rows",
            payload="slurm_page_50",
            payload_bytes=_payload_bytes(slurm_page_payload),
            model="parse_response(SlurmInspectPage)",
            call=functools.partial(
                parse_response,
                SlurmInspectPage,
                slurm_page_payload,
                "gateway.response",
            ),
            iterations=_iterations(base, 0.15),
            runs=runs,
            note=(
                "50 SqueueJobRow-shaped objects; SlurmInspectPage.rows is "
                "list[JsonObject], so rows are not individually validated here"
            ),
        )
    )
    results.append(
        _measure(
            name="squeue_job_row_50x",
            payload="squeue_rows_50",
            payload_bytes=_payload_bytes(squeue_rows),
            model="parse_response(SqueueJobRow) x50",
            call=parse_squeue_rows,
            iterations=_iterations(base, 0.05),
            runs=runs,
            note="wrapper parses 50 rows individually per timed call",
        )
    )
    results.append(
        _measure(
            name="gateway_settings_text",
            payload="gateway_environ",
            payload_bytes=_payload_bytes(environ),
            model="parse_gateway_settings(GatewaySettings)",
            call=functools.partial(parse_gateway_settings, environ),
            iterations=_iterations(base, 1.0),
            runs=runs,
            note="representative environ mapping including COMPUTEMCP_STATE_DIR",
        )
    )
    results.append(
        _measure(
            name="baseline_old_exec_body",
            payload="exec_small",
            payload_bytes=_payload_bytes(exec_payload),
            model="_baseline_old_exec_body_coercion (inline proxy)",
            call=functools.partial(
                _baseline_old_exec_body_coercion,
                exec_payload,
            ),
            iterations=_iterations(base, 1.0),
            runs=runs,
            note=(
                "baseline proxy only: reproduces the pre-change hand-written "
                "dict.get/int(timeout) coercion pattern; not the same code as "
                "the validated path"
            ),
        )
    )
    results.append(
        _measure(
            name="baseline_json_loads_record",
            payload="record_v5",
            payload_bytes=len(record_json.encode("utf-8")),
            model="json.loads (baseline proxy)",
            call=functools.partial(json.loads, record_json),
            iterations=_iterations(base, 1.0),
            runs=runs,
            note=(
                "baseline proxy only: JSON decode of the same record payload; "
                "no schema validation"
            ),
        )
    )
    results.append(
        _measure(
            name="stream_polling_per_request",
            payload="job_wait_small",
            payload_bytes=_payload_bytes(job_wait_payload),
            model="parse_closed(mcp.JobWaitRequest)",
            call=functools.partial(
                parse_closed,
                JobWaitRequest,
                job_wait_payload,
                "computeMCP_job_wait",
            ),
            iterations=_iterations(base, 0.5),
            runs=runs,
            note=(
                "repeated boundary parse per simulated poll request; "
                "per-request validation budget only; async streaming/polling "
                "loops were not executed"
            ),
        )
    )

    meta = {
        "python": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "pydantic": pydantic.__version__,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "timing_method": (
            "timeit.repeat(callable, number=iterations, repeat=runs, "
            "timer=time.perf_counter); one untimed warm-up call; per-call "
            "median and mean across repeated runs"
        ),
        "total_seconds_meaning": (
            "sum of all timeit repeat runs for the row "
            "(runs * iterations calls)"
        ),
        "iterations_base": base,
        "runs": runs,
        "iteration_scaling": (
            "small=1.0, invalid=0.5, job_start=0.25, record=0.15, "
            "slurm_page=0.15, squeue_rows=0.05, baselines=1.0, stream=0.5"
        ),
        "scope_note": (
            "In-process validation microbenchmark only; no network, no "
            "filesystem writes and no end-to-end gateway/MCP throughput "
            "implied. Baseline rows are labelled proxy comparisons, not a "
            "real before/after of the same code."
        ),
        "streaming_polling_note": (
            "Measured as N sequential boundary parses to report the "
            "per-request overhead budget. The async streaming and polling "
            "loops were not executed; chunk loops are outside this "
            "measurement."
        ),
        "invalid_exec_issues": issue_labels,
    }
    return {
        "meta": meta,
        "results": [asdict(result) for result in results],
    }


def _print_report(report: dict[str, Any]) -> None:
    meta: dict[str, Any] = report["meta"]
    results: list[dict[str, Any]] = report["results"]

    print("computeMCP boundary validation benchmark")
    print(f"python: {meta['python']} ({meta['python_implementation']})")
    print(f"pydantic: {meta['pydantic']}")
    print(f"platform: {meta['platform']}")
    print(f"cpu_count: {meta['cpu_count']}")
    print(f"timing: {meta['timing_method']}")
    print(
        f"iterations_base: {meta['iterations_base']}, runs: {meta['runs']}; "
        f"scaling: {meta['iteration_scaling']}"
    )
    print(f"scope: {meta['scope_note']}")
    print(f"streaming/polling: {meta['streaming_polling_note']}")
    print(f"invalid_exec_issues: {', '.join(meta['invalid_exec_issues'])}")

    headers = [
        "name",
        "payload",
        "bytes",
        "iters",
        "total_s",
        "median_us",
        "mean_us",
        "exercised",
    ]
    table_rows: list[list[str]] = []
    for result in results:
        table_rows.append(
            [
                str(result["name"]),
                str(result["payload"]),
                str(result["payload_bytes"]),
                str(result["iterations"]),
                f"{result['total_seconds']:.4f}",
                f"{result['per_call_us_median']:.2f}",
                f"{result['per_call_us_mean']:.2f}",
                str(result["model"]),
            ]
        )
    widths = [
        max([len(headers[index])] + [len(row[index]) for row in table_rows])
        for index in range(len(headers))
    ]
    right_aligned = {2, 3, 4, 5, 6}

    def format_row(values: list[str]) -> str:
        cells = []
        for index, value in enumerate(values):
            if index in right_aligned:
                cells.append(value.rjust(widths[index]))
            else:
                cells.append(value.ljust(widths[index]))
        return "  ".join(cells).rstrip()

    print()
    print(format_row(headers))
    print("  ".join("-" * width for width in widths))
    for row in table_rows:
        print(format_row(row))

    notes = [result for result in results if result.get("note")]
    if notes:
        print()
        print("notes:")
        for result in notes:
            print(f"- {result['name']}: {result['note']}")

    print()
    print(JSON_REPORT_MARKER)
    print(json.dumps(report, indent=2, sort_keys=True))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--iterations",
        type=int,
        default=2000,
        help=(
            "base iteration count for small payloads (default: 2000); larger "
            "payloads are auto-scaled down so a default run finishes quickly"
        ),
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=5,
        help="timeit repeats per benchmark (default: 5)",
    )
    args = parser.parse_args(argv)
    if args.iterations < 1:
        parser.error("--iterations must be >= 1")
    if args.runs < 1:
        parser.error("--runs must be >= 1")
    report = run(args)
    _print_report(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
