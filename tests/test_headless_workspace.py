# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Headless private Slurm jobs and the target-scoped workspace.

These offline tests cover plan validation, cross-queue workspace paths,
authorization, schema-5 lifecycle behavior and helper settings validation.
No scheduler or container runtime is contacted.
"""

from __future__ import annotations

import base64
import importlib.util
import json
from pathlib import Path

import pytest

from compute_mcp import jobs
from compute_mcp.jobs import JobRecord, JobManager, JobStore, QuotaManager
from compute_mcp.slurm_policy import (
    PlanInput,
    PlanInvalid,
    PolicyDenied,
    PolicyError,
    bind_submit_rendering,
    resolve_effective_plan,
)
from test_jobs_v2 import (
    STORAGE_ROOT,
    RecordingScheduler,
    make_manager,
    plan_for,
    snapshot_for,
    v2_raw,
)


BUNDLE_DIR = (
    Path(__file__).resolve().parent.parent
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
)
HELPER = BUNDLE_DIR / "computemcp-slurm-ops.py"

# Documented fixed GPU/oneAPI vendor directories synthesized by the headless
# wrapper when they exist on the host.  Tests filter these host candidates so
# they stay hermetic on machines with a site CUDA/ROCm/oneAPI installation.
_WRAPPER_FIXED_GPU_LIB_DIRS = (
    "/.singularity.d/libs",
    "/usr/local/nvidia/lib",
    "/usr/local/nvidia/lib64",
    "/usr/local/cuda/lib64",
    "/opt/rocm/lib",
    "/opt/rocm/lib64",
    "/opt/intel/oneapi/compiler/latest/lib",
    "/opt/intel/oneapi/compiler/latest/lib/intel64",
    "/opt/intel/oneapi/mpi/latest/lib",
    "/opt/intel/oneapi/mpi/latest/lib/release",
    "/opt/intel/oneapi/tbb/latest/lib",
    "/opt/intel/oneapi/mkl/latest/lib",
)
_WRAPPER_FIXED_GPU_BIN_DIRS = (
    "/usr/local/cuda/bin",
    "/usr/local/nvidia/bin",
    "/opt/rocm/bin",
    "/opt/intel/oneapi/compiler/latest/bin",
    "/opt/intel/oneapi/compiler/latest/linux/bin",
    "/opt/intel/oneapi/mpi/latest/bin",
    "/opt/intel/oneapi/tbb/latest/bin",
    "/opt/intel/oneapi/mkl/latest/bin",
)
_WRAPPER_STANDARD_PATH_DIRS = frozenset(
    {
        "/usr/local/sbin",
        "/usr/local/bin",
        "/usr/sbin",
        "/usr/bin",
        "/sbin",
        "/bin",
    }
)


def _existing_wrapper_gpu_lib_dirs() -> tuple[str, ...]:
    return tuple(d for d in _WRAPPER_FIXED_GPU_LIB_DIRS if Path(d).is_dir())


def _existing_wrapper_gpu_bin_dirs() -> tuple[str, ...]:
    candidates = [d for d in _WRAPPER_FIXED_GPU_BIN_DIRS if Path(d).is_dir()]
    candidates.extend(
        sorted(
            str(path)
            for path in Path("/usr/local").glob("cuda-*/bin")
            if path.is_dir()
        )
    )
    return tuple(candidates)


def _assert_absolute_path_list(value: str) -> list[str]:
    entries = value.split(":")
    assert entries
    assert all(entry.startswith("/") and entry != "/" for entry in entries), value
    assert "" not in entries
    return entries


def _wrapper_source(container_text: str) -> str:
    def segment(tag: str) -> str:
        marker = "cat <<'%s'\n" % tag
        start = container_text.index(marker) + len(marker)
        end = container_text.index("\n%s\n" % tag, start)
        return container_text[start:end]

    verify_marker = "cat <<'DATA_VERIFY_SH'\n"
    vstart = container_text.index(verify_marker) + len(verify_marker)
    vend = container_text.index("\nDATA_VERIFY_SH\n", vstart)
    verify = container_text[vstart:vend]
    return (
        segment("WRAPPER")
        + "\n"
        + verify
        + "\n"
        + segment("WRAPPER_MIDDLE")
        + "\n"
        + segment("WRAPPER_TAIL")
    )


def _headless_input(
    *,
    queue: str = "q1",
    environment: str = "dev",
    principal: str = "A",
    command: tuple[str, ...] = ("/bin/true",),
    cwd: str | None = "/home/ubuntu",
    workspace_scope: str | None = "private",
    workspace_mode: str | None = "rw",
    overrides: dict | None = None,
) -> PlanInput:
    return PlanInput(
        principal=principal,
        target="site",
        kind="private",
        queue=queue,
        environment=environment,
        request_id="headless-test",
        overrides=overrides or {},
        run_mode="headless",
        run_command=command,
        run_env={"OMP_NUM_THREADS": "2"},
        run_cwd=cwd,
        workspace_scope=workspace_scope,
        workspace_mode=workspace_mode,
    )


def test_headless_plan_fields_and_target_workspace():
    cfg, snapshot = snapshot_for(v2_raw())
    plan_input = _headless_input()
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    assert plan.run_mode == "headless"
    assert plan.run_command == ("/bin/true",)
    assert plan.run_env == (("OMP_NUM_THREADS", "2"),)
    assert plan.run_cwd == "/home/ubuntu"
    assert plan.workspace_scope == "private"
    assert plan.workspace_mode == "rw"
    assert plan.workspace_dir == (
        "/scratch/operator/homes/site/workspaces/agents/A"
    )
    from compute_mcp.slurm_policy import plan_summary

    public = plan_summary(plan)
    assert public["run_mode"] == "headless"
    assert public["workspace"] == {
        "scope": "private",
        "mode": "rw",
        "mount_path": "/computemcp/workspace",
    }
    job_id = "job-headless1"
    settings_path = (
        f"{STORAGE_ROOT}/site/state/jobs/{job_id}/srun-site.settings"
    )
    rendered = bind_submit_rendering(
        plan,
        managed_job_id=job_id,
        settings_path=settings_path,
    )
    assert (
        f"--output={STORAGE_ROOT}/site/state/jobs/{job_id}/slurm-%j.out"
        in rendered.sbatch_argv
    )
    assert (
        f"--error={STORAGE_ROOT}/site/state/jobs/{job_id}/slurm-%j.err"
        in rendered.sbatch_argv
    )


def test_workspace_path_is_identical_across_queues():
    cfg, snapshot = snapshot_for(v2_raw())
    gpu = resolve_effective_plan(
        snapshot, _headless_input(queue="q1", environment="dev"), mode="submit"
    )
    cpu = resolve_effective_plan(
        snapshot, _headless_input(queue="q2", environment="dev"), mode="submit"
    )
    assert gpu.queue != cpu.queue
    assert gpu.workspace_dir == cpu.workspace_dir


def test_shared_workspace_requires_shared_use_capability():
    cfg, snapshot = snapshot_for(v2_raw())
    allowed = resolve_effective_plan(
        snapshot,
        _headless_input(principal="A", workspace_scope="shared"),
        mode="submit",
    )
    assert allowed.workspace_dir == (
        "/scratch/operator/homes/site/workspaces/shared"
    )
    with pytest.raises(PolicyDenied):
        resolve_effective_plan(
            snapshot,
            _headless_input(principal="B", workspace_scope="shared"),
            mode="submit",
        )
    no_create_raw = v2_raw()
    no_create_raw["clients"]["A"]["access"]["site"]["shared-create"] = False
    _cfg2, no_create_snapshot = snapshot_for(no_create_raw)
    no_create_plan = resolve_effective_plan(
        no_create_snapshot,
        _headless_input(principal="A", workspace_scope="shared"),
        mode="submit",
    )
    assert no_create_plan.workspace_dir == (
        "/scratch/operator/homes/site/workspaces/shared"
    )
    wrong_env_raw = v2_raw()
    b_access = wrong_env_raw["clients"]["B"]["access"]["site"]["queues"]["q1"]
    b_access["shared-use"] = True
    b_access["environments"] = ["bench"]
    _cfg3, wrong_env_snapshot = snapshot_for(wrong_env_raw)
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            wrong_env_snapshot,
            _headless_input(principal="B", workspace_scope="shared"),
            mode="submit",
        )


def test_headless_rejects_bad_command_cwd_and_multinode():
    cfg, snapshot = snapshot_for(v2_raw())
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            _headless_input(command=()),
            mode="submit",
        )
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            _headless_input(command=("python3", "-c", "")),
            mode="submit",
        )
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            _headless_input(command=("x" * 9000,)),
            mode="submit",
        )
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="A",
                target="site",
                kind="shared",
                queue="q1",
                environment="dev",
                request_id="shared-fields",
                run_mode="interactive",
            ),
            mode="preview",
        )
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            _headless_input(cwd="/computemcp/../../workspace/runs/run-42"),
            mode="submit",
        )
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            _headless_input(
                workspace_scope=None,
                workspace_mode=None,
                cwd="/computemcp/workspace",
            ),
            mode="submit",
        )
    with pytest.raises(PlanInvalid):
        resolve_effective_plan(
            snapshot,
            _headless_input(
                queue="q1",
                environment="dev",
                overrides={"nodes": 2},
            ),
            mode="submit",
        )


def _headless_settings_factory(record: JobRecord, plan) -> dict[str, str]:
    state_dir = f"{STORAGE_ROOT}/site/state/jobs/{record.job_id}"
    payload = json.dumps(
        {
            "version": 1,
            "argv": ["/bin/true"],
            "env": {"OMP_NUM_THREADS": "2"},
            "cwd": "/home/ubuntu",
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return {
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": STORAGE_ROOT,
        "COMPUTEMCP_STATE_DIR": state_dir,
        "COMPUTEMCP_JOB_ID": record.job_id,
        "COMPUTEMCP_JOB_KIND": record.kind,
        "COMPUTEMCP_CLIENT_ID": record.owner_client_id,
        "COMPUTEMCP_QUEUE": plan.queue or "",
        "COMPUTEMCP_ENVIRONMENT": plan.environment or "",
        "COMPUTEMCP_DEPLOYMENT_ID": plan.deployment_id or "",
        "COMPUTEMCP_RECIPE_BUILD_REVISION": plan.recipe_build_revision or "",
        "COMPUTEMCP_ROOT_MODE": plan.root_mode or "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": plan.container_user or "ubuntu",
        "COMPUTEMCP_HOME_BASE": plan.home_base or "",
        "COMPUTEMCP_NODES": "1",
        "COMPUTEMCP_CPUS_PER_NODE": "48",
        "COMPUTEMCP_GPUS_PER_NODE": "1",
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": "300000",
        "COMPUTEMCP_SBATCH_ARGS": (
            "--partition=p1 --account=acct --qos=normal --time=02:00:00"
        ),
        "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
        "COMPUTEMCP_WORKSPACE_DIR": plan.workspace_dir or "",
        "COMPUTEMCP_WORKSPACE_MODE": plan.workspace_mode or "",
        "COMPUTEMCP_WORKSPACE_SCOPE": plan.workspace_scope or "",
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": base64.b64encode(payload).decode("ascii"),
    }


@pytest.mark.asyncio
async def test_headless_record_schema5_and_terminal_lifecycle(tmp_path):
    cfg, snapshot = snapshot_for(v2_raw())
    plan_input = _headless_input()
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    manager, scheduler, store = make_manager(tmp_path)
    record = await manager.submit_managed(
        plan,
        plan_input,
        snapshot,
        settings_factory=_headless_settings_factory,
    )
    assert record.schema_version == 5
    assert record.run_mode == "headless"
    assert record.run_command == ("/bin/true",)
    assert record.workspace_scope == "private"
    assert record.workspace_dir == plan.workspace_dir
    assert record.state == jobs.PENDING

    slurm_id = record.slurm_job_id
    assert slurm_id is not None
    scheduler.states[slurm_id] = "RUNNING"
    running = await manager.poll(record.job_id)
    assert running.state == jobs.STARTING
    assert not jobs.job_readiness(running).endpoint_published

    # Even a stray ready payload is ignored for headless records.
    store.save_ready(
        record.job_id,
        {
            "generation": 0,
            "slurm_job_id": slurm_id,
            "node": "node1",
            "container_endpoint": "127.0.0.1:4000",
            "relay_endpoint": "127.0.0.1:5000",
        },
    )
    still = await manager.poll(record.job_id)
    assert still.state == jobs.STARTING
    assert not jobs.job_readiness(still).endpoint_published

    scheduler.states[slurm_id] = "COMPLETED"
    done = await manager.poll(record.job_id)
    assert done.state == jobs.TERMINAL
    assert done.terminal_reason == "scheduler_completed"
    assert done.charged is False


def test_schema5_record_roundtrip():
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="req-schema5",
        owner_client_id="A",
        target="site",
        kind="private",
        state=jobs.PENDING,
        schema_version=5,
        run_mode="headless",
        run_command=("/bin/echo", "hello"),
        run_env=(("OMP_NUM_THREADS", "2"),),
        run_cwd="/home/ubuntu",
        workspace_scope="private",
        workspace_mode="ro",
        workspace_dir="/scratch/operator/homes/site/workspaces/agents/A",
    )
    payload = record.to_dict()
    loaded = JobRecord.from_dict(payload)
    assert loaded.schema_version == 5
    assert loaded.run_mode == "headless"
    assert loaded.run_command == ("/bin/echo", "hello")
    assert loaded.run_env == (("OMP_NUM_THREADS", "2"),)
    assert loaded.workspace_scope == "private"
    assert loaded.workspace_dir.endswith("/agents/A")


def _load_helper():
    spec = importlib.util.spec_from_file_location(
        "computemcp_headless_helper", str(HELPER)
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _workspace_settings() -> dict[str, str]:
    return {
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "A",
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_HOME_BASE": (
            "/scratch/operator/homes/site/queues/q1/environments/dev"
        ),
        "COMPUTEMCP_STORAGE_ROOT": STORAGE_ROOT,
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_STATE_DIR": f"{STORAGE_ROOT}/site/state/jobs/job-test",
        "COMPUTEMCP_ENVIRONMENT_DIR": (
            f"{STORAGE_ROOT}/site/queues/q1/environments/dev"
        ),
        "COMPUTEMCP_IMAGE_DIR": (
            f"{STORAGE_ROOT}/site/queues/q1/environments/dev/images/gen"
        ),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": (
            f"{STORAGE_ROOT}/site/queues/q1/environments/dev/writable/"
            "gen/agents/A/sandbox"
        ),
        "COMPUTEMCP_HOST_HOME": (
            "/scratch/operator/homes/site/queues/q1/environments/dev/agents/A"
        ),
    }


def test_helper_validates_workspace_and_headless_payload():
    module = _load_helper()
    settings = _workspace_settings()
    settings.update(
        {
            "COMPUTEMCP_WORKSPACE_DIR": (
                "/scratch/operator/homes/site/workspaces/agents/A"
            ),
            "COMPUTEMCP_WORKSPACE_MODE": "rw",
            "COMPUTEMCP_WORKSPACE_SCOPE": "private",
        }
    )
    module._validate_workspace_and_run_settings(settings)

    bad = dict(settings)
    bad["COMPUTEMCP_WORKSPACE_DIR"] = (
        "/scratch/operator/homes/site/workspaces/agents/B"
    )
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(bad)

    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/computemcp/workspace/bin/sim"],
                "env": {"OMP_NUM_THREADS": "2"},
                "cwd": "/computemcp/workspace/runs/r1",
            }
        ).encode("utf-8")
    ).decode("ascii")
    good_run = dict(settings)
    good_run.update(
        {
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_RUN_PAYLOAD": payload,
        }
    )
    module._validate_workspace_and_run_settings(good_run)

    bad_run = dict(good_run)
    bad_run["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {"COMPUTEMCP_TOKEN": "nope"},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(bad_run)

    bad_cwd = dict(good_run)
    bad_cwd["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/ubuntu/../../etc",
            }
        ).encode("utf-8")
    ).decode("ascii")
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(bad_cwd)

    outside = dict(good_run)
    outside["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/etc",
            }
        ).encode("utf-8")
    ).decode("ascii")
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(outside)


def test_helper_reads_bounded_headless_logs(tmp_path):
    module = _load_helper()
    job_id = "job-logs1"
    state = tmp_path / "state" / "jobs" / job_id
    state.mkdir(parents=True)
    state.chmod(0o700)
    settings_path = state / "srun-site.settings"
    settings_path.write_text("# synthetic\n", encoding="utf-8")
    (state / "slurm-42.out").write_text("started\nfinished\n", encoding="utf-8")
    (state / "slurm-42.err").write_text("warning\n", encoding="utf-8")
    (state / "result.json").write_text(
        json.dumps(
            {
                "version": 1,
                "job_id": job_id,
                "slurm_job_id": "42",
                "exit_code": 3,
                "state": "failed",
                "finished_at": 123.5,
            }
        ),
        encoding="utf-8",
    )
    result = module._handle_logs_read(
        {"settings_path": str(settings_path)},
        {"managed_job_id": job_id, "scheduler_id": "42"},
    )
    assert result["status"] == "ok"
    record = result["records"][0]
    assert record["stdout"] == "started\nfinished\n"
    assert record["stderr"] == "warning\n"
    assert record["stdout_present"] is True
    assert record["stderr_truncated"] is False
    assert record["result"]["exit_code"] == 3
    assert record["result"]["state"] == "failed"

    link = state / "slurm-43.out"
    link.symlink_to(state / "slurm-42.out")
    with pytest.raises(module.RequestRejected):
        module._handle_logs_read(
            {"settings_path": str(settings_path)},
            {"managed_job_id": job_id, "scheduler_id": "43"},
        )


@pytest.mark.asyncio
async def test_gateway_job_logs_uses_bounded_helper_read():
    from types import SimpleNamespace

    from compute_mcp.bundle import RemoteResult
    from compute_mcp.gateway import Gateway

    record = SimpleNamespace(
        job_id="job-headless1",
        target="site",
        run_mode="headless",
        state=jobs.PENDING,
        scheduler_state="RUNNING",
        terminal_reason=None,
        slurm_job_id="42",
        settings_path=(
            f"{STORAGE_ROOT}/site/state/jobs/job-headless1/srun-site.settings"
        ),
        plan_digest="sha256:" + "a" * 64,
        partition="p1",
        cluster=None,
    )
    seen = {}

    class _Transport:
        def lifecycle(self, target, request, *, timeout=None):
            seen["request"] = request
            seen["timeout"] = timeout
            return RemoteResult(
                status="ok",
                code="ok",
                records=(
                    {
                        "managed_job_id": record.job_id,
                        "scheduler_id": "42",
                        "stdout": "out\n",
                        "stderr": "err\n",
                        "stdout_present": True,
                        "stderr_present": True,
                        "stdout_truncated": False,
                        "stderr_truncated": False,
                        "result": {"exit_code": 5, "state": "failed"},
                    },
                ),
                parser_version="computemcp-slurm-logs-v1",
                remote_cost=1,
            )

    class _Stub:
        config = SimpleNamespace(
            targets={"site": SimpleNamespace(user="site-login")}
        )

        def _authorized_job(self, client, job_id):
            assert job_id == record.job_id
            return record

        def _active_target(self, name):
            return self.config.targets[name]

        def _authorized_log_job(self, client, job_id):
            assert job_id == record.job_id
            return record

        _job_logs_legacy = Gateway._job_logs_legacy

        def _record_is_managed(self, rec):
            return True

        def _managed_record_complete(self, rec):
            return True

        async def _transport_capability_dict(self, target):
            return {
                "available": True,
                "headless_jobs_v1": True,
                "target_workspace_v1": True,
            }

        _helper_supports = staticmethod(Gateway._helper_supports)

        def _slurm_transport(self):
            return _Transport()

    result = await Gateway.job_logs(_Stub(), None, record.job_id)
    assert result["available"] is True
    assert result["stdout"] == "out\n"
    assert result["stderr"] == "err\n"
    assert result["result"]["exit_code"] == 5
    assert seen["request"].op == "OBSERVE"
    assert seen["request"].include_logs is True
    assert seen["request"].settings_path == record.settings_path

    filtered = await Gateway.job_logs(
        _Stub(), None, record.job_id, stream="stderr"
    )
    assert "stdout" not in filtered
    assert "stderr" in filtered
    with pytest.raises(PolicyError):
        await Gateway.job_logs(_Stub(), None, record.job_id, stream="bad")


def test_helper_headless_submit_requires_log_paths():
    module = _load_helper()
    job_id = "job-submit1"
    state_dir = f"{STORAGE_ROOT}/site/state/jobs/{job_id}"
    settings = _workspace_settings()
    settings.update(
        {
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_STATE_DIR": state_dir,
            "COMPUTEMCP_NODES": "1",
            "COMPUTEMCP_MAX_NODES": "1",
            "COMPUTEMCP_CPUS_PER_NODE": "1",
            "COMPUTEMCP_GPUS_PER_NODE": "",
            "COMPUTEMCP_MEMORY_PER_NODE_MIB": "1",
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_RUN_PAYLOAD": "e30=",
            "COMPUTEMCP_WORKSPACE_DIR": (
                "/scratch/operator/homes/site/workspaces/agents/A"
            ),
            "COMPUTEMCP_WORKSPACE_MODE": "rw",
        }
    )
    base_options = {
        "nodes": "1",
        "ntasks-per-node": "1",
        "cpus-per-task": "1",
        "mem": "1M",
    }
    good = dict(base_options)
    good["output"] = f"{state_dir}/slurm-%j.out"
    good["error"] = f"{state_dir}/slurm-%j.err"
    module._validate_submit_settings_match(
        good, settings, {}, require_max_nodes=False
    )
    bad = dict(good)
    bad["output"] = "/tmp/escaping.out"
    with pytest.raises(module.RequestRejected):
        module._validate_submit_settings_match(
            bad, settings, {}, require_max_nodes=False
        )
    non_headless = dict(settings)
    non_headless.pop("COMPUTEMCP_RUN_MODE")
    with pytest.raises(module.RequestRejected):
        module._validate_submit_settings_match(
            good, non_headless, {}, require_max_nodes=False
        )


def test_bundle_lifecycle_observe_logs_payload():
    from types import SimpleNamespace

    from compute_mcp.bundle import LifecycleRequest, _build_lifecycle_payload

    settings_path = (
        f"{STORAGE_ROOT}/site/state/jobs/job-headless1/srun-site.settings"
    )
    request = LifecycleRequest(
        request_id="logs-1",
        op="OBSERVE",
        plan_digest="sha256:" + "a" * 64,
        managed_job_id="job-headless1",
        scheduler_id="42",
        partition="p1",
        site_user="site-login",
        settings_path=settings_path,
        include_logs=True,
    )
    payload = _build_lifecycle_payload(
        request,
        SimpleNamespace(renderer_revision="computemcp-slurm-renderer-v3"),
    )
    assert payload["include_logs"] is True
    assert payload["settings_path"] == settings_path
    regular = _build_lifecycle_payload(
        LifecycleRequest(
            request_id="observe-1",
            op="OBSERVE",
            plan_digest="sha256:" + "a" * 64,
            managed_job_id="job-headless1",
            scheduler_id="42",
            partition="p1",
            site_user="site-login",
        ),
        SimpleNamespace(renderer_revision="computemcp-slurm-renderer-v3"),
    )
    assert "include_logs" not in regular
    assert "settings_path" not in regular


def test_workspace_root_derivation_and_overlap_rejection():
    from types import SimpleNamespace

    from compute_mcp import slurm_policy

    derived = SimpleNamespace(
        name="site",
        home_base=None,
        container=SimpleNamespace(
            storage_root="/scratch/operator/computemcp", host_home=None
        ),
        bundle=None,
    )
    assert slurm_policy._resolve_target_workspace_root(derived) == (
        "/scratch/operator/computemcp-homes/site/workspaces"
    )
    overlap = SimpleNamespace(
        name="site",
        home_base="/scratch/operator/computemcp",
        container=SimpleNamespace(
            storage_root="/scratch/operator/computemcp", host_home=None
        ),
        bundle=None,
    )
    with pytest.raises(PlanInvalid):
        slurm_policy._validate_workspace_layout(
            overlap,
            queue="q1",
            environment="dev",
            workspace_dir="/scratch/operator/computemcp/site/workspaces/agents/A",
        )


def test_helper_observe_log_request_validation(tmp_path):
    module = _load_helper()
    job_id = "job-logsreq1"
    state = tmp_path / "state" / "jobs" / job_id
    state.mkdir(parents=True)
    state.chmod(0o700)
    settings_path = state / "srun-site.settings"
    settings_path.write_text("# synthetic\n", encoding="utf-8")
    (state / "slurm-42.out").write_text("ok\n", encoding="utf-8")
    base = {
        "protocol_version": 1,
        "request_id": "logs-req-1",
        "op": "OBSERVE",
        "plan_digest": "sha256:" + "a" * 64,
        "managed_job_id": job_id,
        "scheduler_id": "42",
        "settings_path": str(settings_path),
        "include_logs": True,
    }
    result = module.handle_lifecycle(dict(base))
    assert result["status"] == "ok"
    assert result["records"][0]["stdout"] == "ok\n"

    bad_bool = dict(base)
    bad_bool["include_logs"] = "yes"
    with pytest.raises(module.RequestRejected):
        module.handle_lifecycle(bad_bool)
    missing_path = dict(base)
    missing_path.pop("settings_path")
    with pytest.raises(module.RequestRejected):
        module.handle_lifecycle(missing_path)
    path_without_flag = dict(base)
    path_without_flag["include_logs"] = False
    with pytest.raises(module.RequestRejected):
        module.handle_lifecycle(path_without_flag)
    cancel = dict(base)
    cancel["op"] = "CANCEL"
    with pytest.raises(module.RequestRejected):
        module.handle_lifecycle(cancel)

    # Sanitization strips ANSI/control characters and reports truncation.
    (state / "slurm-43.out").write_bytes(
        b"\x1b[31mred\x1b[0m\n\x00ok\n" + b"x" * 40000
    )
    truncated = module._handle_logs_read(
        {"settings_path": str(settings_path)},
        {"managed_job_id": job_id, "scheduler_id": "43"},
    )["records"][0]
    assert truncated["stdout_truncated"] is True
    assert "\x1b" not in truncated["stdout"]
    assert "\x00" not in truncated["stdout"]
    assert len(truncated["stdout"]) <= 33000


def test_gateway_headless_capability_and_wire_fields():
    from types import SimpleNamespace

    from compute_mcp.gateway import Gateway
    from compute_mcp.slurm_cli import build_plan_body

    class _Caps:
        config = SimpleNamespace(targets={"site": SimpleNamespace()})

        def __init__(self, caps):
            self.caps = caps

        async def _transport_capability_dict(self, target):
            return dict(self.caps)

        _helper_supports = staticmethod(Gateway._helper_supports)

    caps = {
        "available": True,
        "headless_jobs_v1": True,
        "target_workspace_v1": True,
    }
    import asyncio

    asyncio.run(
        Gateway._require_headless_workspace_capability(_Caps(caps), "site")
    )
    for missing in ("headless_jobs_v1", "target_workspace_v1"):
        bad = dict(caps)
        bad[missing] = False
        with pytest.raises(PolicyError):
            asyncio.run(
                Gateway._require_headless_workspace_capability(
                    _Caps(bad), "site"
                )
            )
    parsed = Gateway._parse_run_body(
        {
            "run_mode": "headless",
            "command": ["/bin/echo", "hi"],
            "env": {"A": "1"},
            "cwd": "/home/ubuntu",
            "workspace": {"scope": "private", "mode": "ro"},
        }
    )
    assert parsed["run_mode"] == "headless"
    assert parsed["workspace_scope"] == "private"
    assert parsed["workspace_mode"] == "ro"
    with pytest.raises(PolicyError):
        Gateway._parse_run_body({"workspace": {"scope": "private"}})
    with pytest.raises(PolicyError):
        Gateway._parse_run_body({"workspace": {"scope": "bad", "mode": "rw"}})
    with pytest.raises(PolicyError):
        Gateway._parse_run_body({"run_mode": "other"})
    body = build_plan_body(
        run_mode="headless",
        command=["/bin/true"],
        env={"A": "1"},
        cwd="/home/ubuntu",
        workspace={"scope": "private", "mode": "rw"},
    )
    assert body["run_mode"] == "headless"
    assert body["command"] == ["/bin/true"]
    assert body["env"] == {"A": "1"}
    assert body["cwd"] == "/home/ubuntu"
    assert body["workspace"] == {"scope": "private", "mode": "rw"}


def test_container_script_mounts_workspace_for_all_start_modes():
    script = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    assert "workspace_start_mounts()" in script
    assert script.count("${WORKSPACE_START_BIND[@]+") >= 4
    assert script.count("WORKSPACE_DOCKER_MOUNT") >= 3


def test_bundle_manifest_advertises_headless_workspace_capabilities():
    manifest = json.loads(
        (BUNDLE_DIR / "bundle-manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["headless_jobs_v1"] is True
    assert manifest["target_workspace_v1"] is True
    assert manifest["job_artifacts_v1"] is True


def test_old_deployed_manifest_defaults_new_capabilities_false():
    from compute_mcp import bundle as bundle_module

    raw = json.loads(
        (BUNDLE_DIR / "bundle-manifest.json").read_text(encoding="utf-8")
    )
    old = {
        key: value
        for key, value in raw.items()
        if key not in (
            "headless_jobs_v1",
            "target_workspace_v1",
            "job_artifacts_v1",
        )
    }
    parsed = bundle_module._parse_deployed_manifest(
        "deployed-old", json.dumps(old).encode("utf-8")
    )
    assert parsed.headless_jobs_v1 is False
    assert parsed.target_workspace_v1 is False
    assert parsed.job_artifacts_v1 is False
    with pytest.raises(bundle_module.BundleError):
        bundle_module._parse_manifest(
            "shipped-old",
            list(old["files"]),
            {bundle_module.MANIFEST_NAME: json.dumps(old).encode("utf-8")},
        )


def test_schema3_rejects_execution_fields():
    with pytest.raises(jobs.JobError):
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="schema3-headless",
            owner_client_id="A",
            target="site",
            kind="private",
            schema_version=3,
            state=jobs.PENDING,
            run_mode="headless",
            run_command=("/bin/true",),
        )


@pytest.mark.asyncio
async def test_headless_endpoint_conflict_uses_structured_code():
    from types import SimpleNamespace

    from compute_mcp.gateway import Gateway

    record = SimpleNamespace(
        job_id="job-headless1",
        job_mode="headless",
        run_mode="headless",
        target="site",
        kind="private",
        state=jobs.TERMINAL,
    )
    with pytest.raises(PolicyError) as conn_exc:
        await Gateway._job_connection(SimpleNamespace(), record)
    assert conn_exc.value.code == "headless_no_endpoint"

    class _DetachStub:
        def _authorized_job(self, client, job_id, *, admin_control=False):
            return record

    with pytest.raises(PolicyError) as detach_exc:
        await Gateway.detach_job(
            _DetachStub(), SimpleNamespace(is_admin=True, client_id="A"), record.job_id
        )
    assert detach_exc.value.code == "headless_no_endpoint"


def test_headless_script_paths_skip_interactive_container_and_preserve_signal_rc():
    import re

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    prepares = re.findall(
        r"(?m)^\s*prepare-run\)\n(.*?)^\s*;;\n", container, re.S
    )
    assert len(prepares) == 3
    apptainer_preflight = prepares[0]
    assert "check_apptainer_prerequisites" in apptainer_preflight
    assert 'COMPUTEMCP_DEFER_APPTAINER_WRITABLE:-0' in apptainer_preflight
    for prepare in prepares[1:]:
        assert "docker_create_container" not in prepare
        assert "install_authorized_key" not in prepare
        assert "COMPUTEMCP_SKIP_SSH_KEY=1" in prepare
    provision = (
        BUNDLE_DIR / "computemcp-provision.sh"
    ).read_text(encoding="utf-8")
    headless_start = provision.index("    if [ \"$RUN_MODE\" = headless ]; then")
    ensure_start = provision.index("ensure_container()")
    headless_end = provision.index("    resolve_ssh_key", headless_start)
    headless_ensure = provision[headless_start:headless_end]
    assert "prepare-run" in headless_ensure
    assert "resolve_ssh_key" not in headless_ensure
    assert ensure_start < headless_start
    docker_run_start = container.index("docker_run() {")
    docker_run_end = container.index("\n}\n", docker_run_start)
    docker_run = container[docker_run_start:docker_run_end]
    assert "--group-add" in docker_run
    assert "DEVICE_GROUPS" in docker_run
    assert "/dev/nvidia*" in docker_run
    assert "--name \"$NAME\"" in docker_run
    assert "--cidfile \"$STATE/headless.cid\"" in docker_run
    assert "org.computemcp.owner-uid" in docker_run
    assert "rm -f \"$NAME\"" in docker_run
    assert "COMPUTEMCP_RUN_HEADLESS=1" in docker_run
    assert "COMPUTEMCP_RUN_ENV_FILE=/run/computemcp-run.env" in docker_run
    assert "headless-env" in docker_run
    assert "headless-heartbeat" in docker_run
    assert "COMPUTEMCP_JOB_HEARTBEAT=/run/computemcp-heartbeat" in docker_run
    assert 'ARGS+=(--env "$ITEM")' not in docker_run
    assert "COMPUTEMCP_JOB_LOCK=/run/computemcp-job.lock" in docker_run
    assert "job-run.lock" in docker_run
    assert "headless-entrypoint" in docker_run
    assert "--user \"$AGENT_UID:$AGENT_GID\"" not in docker_run
    assert "docker_workspace_mount_current" in container
    entry_end = container.index("\nENTRYPOINT\n}", container.index("docker_entrypoint_content() {"))
    entrypoint = container[
        container.index("docker_entrypoint_content() {") : entry_end
    ]
    assert "COMPUTEMCP_RUN_HEADLESS" in entrypoint
    assert 'if [ "${1:-}" = "--computemcp-headless-exec" ]' not in entrypoint
    assert "/usr/local/bin/computemcp-headless-exec" in entrypoint
    assert "runuser -u" in entrypoint
    assert "setpriv" in entrypoint
    # Shared root setup must precede the headless early return; sshd and
    # authorized_keys setup stay in the non-headless path.
    headless_start = entrypoint.index(
        'if [ "${COMPUTEMCP_RUN_HEADLESS:-0}" = 1 ]; then'
    )
    headless_end = entrypoint.index("\nfi\n", headless_start)
    sudoers = (
        r"printf '%s ALL=(ALL) NOPASSWD:ALL\n' "
        r'"$SSH_USER" > /etc/sudoers.d/computemcp'
    )
    assert entrypoint.index(sudoers) < headless_start
    assert entrypoint.index("chmod 440 /etc/sudoers.d/computemcp") < headless_start
    assert entrypoint.index("visudo -c") < headless_start
    assert entrypoint.count("ldconfig") == 1
    assert entrypoint.index("ldconfig") < headless_start
    assert (
        entrypoint.index('test -s "$CONTAINER_HOME/.ssh/authorized_keys"')
        > headless_end
    )
    assert entrypoint.index("/usr/sbin/sshd -t") > headless_end
    headless_block = entrypoint[headless_start:headless_end]
    assert 'run_as_user "$@"' in headless_block
    assert "exit $?" in headless_block
    assert "headless-wrapper" in docker_run
    assert "docker_headless_wrapper_content" in container
    wrapper = _wrapper_source(container)
    assert "id -u" in wrapper
    assert "/run/computemcp-run.env" in wrapper
    assert "/run/computemcp-heartbeat" in wrapper
    assert "/run/computemcp-job.lock" in wrapper
    assert "Orchestrator job is gone" in wrapper
    assert "flock -n" in wrapper
    assert "STALE_POLLS" in wrapper
    assert "env -i" in wrapper
    assert "build|configure|prepare-run|update|start|stop|shell|fingerprint|endpoint|run" in container
    job = (BUNDLE_DIR / "computemcp-job.sh").read_text(encoding="utf-8")
    assert "headless_signal 15" in job
    assert "write_headless_result" in job
    assert "HEADLESS_STARTED=1" in job
    assert 'COMPUTEMCP_SKIP_SSH_KEY=1 bash "$CONTAINER_SCRIPT" prepare-run' in job


def test_audit_request_includes_run_mode_and_workspace(caplog):
    import logging

    from compute_mcp.gateway import _audit_request

    class _Request(dict):
        pass

    request = _Request(
        correlation_id="cid-audit",
        audit_context={
            "principal": "A",
            "target": "site",
            "operation": "preview",
            "started_monotonic": 0.0,
        },
    )
    with caplog.at_level(logging.INFO, logger="compute_mcp.gateway"):
        _audit_request(
            request,
            outcome="success",
            http_status=200,
            run_mode="headless",
            workspace={"scope": "private", "mode": "rw"},
        )
    payloads = [
        json.loads(record.getMessage()[len("slurm_audit ") :])
        for record in caplog.records
        if record.getMessage().startswith("slurm_audit ")
    ]
    assert payloads
    payload = payloads[-1]
    assert payload["run_mode"] == "headless"
    assert payload["workspace"] == {"scope": "private", "mode": "rw"}


def test_binary_logs_fit_bounded_json_response(tmp_path):
    from compute_mcp.gateway import _bounded_json_response

    module = _load_helper()
    job_id = "job-binlogs1"
    state = tmp_path / "state" / "jobs" / job_id
    state.mkdir(parents=True)
    state.chmod(0o700)
    settings_path = state / "srun-site.settings"
    settings_path.write_text("# synthetic\n", encoding="utf-8")
    (state / "slurm-44.out").write_bytes(b"\xff" * 32768)
    (state / "slurm-44.err").write_bytes(b"\xfe" * 32768)
    record = module._handle_logs_read(
        {"settings_path": str(settings_path)},
        {"managed_job_id": job_id, "scheduler_id": "44"},
    )["records"][0]
    assert len(record["stdout"]) == 32768
    assert len(record["stderr"]) == 32768
    response = _bounded_json_response(
        {
            "job_id": job_id,
            "stdout": record["stdout"],
            "stderr": record["stderr"],
            "result": None,
        },
        ensure_ascii=False,
    )
    assert len(response.body) < 262144


def test_container_prepare_run_dispatches_without_container_creation(tmp_path):
    import os
    import subprocess

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "docker.log"
    docker = bin_dir / "docker"
    docker.write_text(
        "#!/usr/bin/env bash\n"
        "printf '%s\\n' \"$*\" >> \"$FAKE_DOCKER_LOG\"\n"
        "if [ \"$1\" = info ]; then exit 0; fi\n"
        "if [ \"$1\" = image ] && [ \"$2\" = inspect ]; then exit 1; fi\n"
        "if [ \"$1\" = build ]; then exit 0; fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    docker.chmod(0o755)
    state = tmp_path / "state"
    home = tmp_path / "home"
    state.mkdir()
    home.mkdir()
    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "HOME": str(tmp_path),
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "storage"),
        "COMPUTEMCP_STATE_DIR": str(state),
        "COMPUTEMCP_HOST_HOME": str(home),
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_CONTAINER_PORT": "2222",
        "FAKE_DOCKER_LOG": str(log),
    }
    result = subprocess.run(
        ["bash", str(BUNDLE_DIR / "computemcp-container.sh"), "prepare-run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    calls = log.read_text(encoding="utf-8")
    assert "build" in calls
    assert "create" not in calls
    assert " run " not in calls


def test_docker_prepare_run_and_headless_run_create_fresh_host_home(tmp_path):
    """A fresh host home is created with 0700 before Docker stats or mounts it."""
    import stat
    import subprocess

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "docker.log"
    docker = bin_dir / "docker"
    docker.write_text(
        "#!/usr/bin/env bash\n"
        "printf '%s\\n' \"$*\" >> \"$FAKE_DOCKER_LOG\"\n"
        "if [ \"$1\" = info ]; then exit 0; fi\n"
        "if [ \"$1\" = image ] && [ \"$2\" = inspect ]; then\n"
        "  [ \"${FAKE_DOCKER_IMAGE_PRESENT:-0}\" = 1 ] && exit 0\n"
        "  exit 1\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    docker.chmod(0o755)
    state = tmp_path / "state"
    state.mkdir()
    state.chmod(0o700)
    prepare_home = tmp_path / "homes" / "agents" / "A" / "prepare-home"
    run_home = tmp_path / "homes" / "agents" / "A" / "run-home"
    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "HOME": str(tmp_path),
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "storage"),
        "COMPUTEMCP_STATE_DIR": str(state),
        "COMPUTEMCP_HOST_HOME": str(prepare_home),
        "COMPUTEMCP_SSH_USER": "ubuntu",
        "COMPUTEMCP_CONTAINER_PORT": "2222",
        "FAKE_DOCKER_LOG": str(log),
    }
    prepare = subprocess.run(
        ["bash", str(BUNDLE_DIR / "computemcp-container.sh"), "prepare-run"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert prepare.returncode == 0, prepare.stderr
    assert prepare_home.is_dir()
    assert stat.S_IMODE(prepare_home.stat().st_mode) == 0o700

    (state / "run.argv").write_bytes(b"/bin/true\0")
    (state / "run.env").write_bytes(b"")
    (state / "run.cwd").write_text("/home/ubuntu\n", encoding="utf-8")
    run_env = dict(env)
    run_env["COMPUTEMCP_HOST_HOME"] = str(run_home)
    run_env["FAKE_DOCKER_IMAGE_PRESENT"] = "1"
    run = subprocess.run(
        ["bash", str(BUNDLE_DIR / "computemcp-container.sh"), "run"],
        env=run_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    assert run_home.is_dir()
    assert stat.S_IMODE(run_home.stat().st_mode) == 0o700
    calls = log.read_text(encoding="utf-8")
    assert f"type=bind,src={run_home},dst=/home/ubuntu" in calls


def test_job_sh_headless_signal_writes_result_and_cleans_container(tmp_path):
    import os
    import subprocess
    import time

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    log = tmp_path / "container.log"
    container = bundle / "computemcp-container.sh"
    container.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "printf '%s\\n' \"$1\" >> \"$FAKE_CONTAINER_LOG\"\n"
        "case \"$1\" in\n"
        "  prepare-run) exit 0 ;;\n"
        "  run)\n"
        "    trap 'exit 143' TERM INT\n"
        "    while :; do sleep 0.1; done ;;\n"
        "  stop) exit 0 ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    container.chmod(0o755)
    state = tmp_path / "state"
    state.mkdir()
    state.chmod(0o700)
    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    env = {
        "PATH": "/usr/bin:/bin",
        "HOME": str(tmp_path),
        "USER": "agent",
        "LOGNAME": "agent",
        "SLURM_JOB_ID": "4242",
        "COMPUTEMCP_STATE_DIR": str(state),
        "COMPUTEMCP_BUNDLE_DIR": str(bundle),
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": payload,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_CONTAINER_PORT": "2222",
        "FAKE_CONTAINER_LOG": str(log),
    }
    proc = subprocess.Popen(
        ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if log.exists() and "run" in log.read_text(encoding="utf-8").split():
            break
        time.sleep(0.05)
    proc.terminate()
    _out, err = proc.communicate(timeout=20)
    assert proc.returncode == 143, err
    calls = log.read_text(encoding="utf-8").split()
    assert "prepare-run" in calls
    assert "run" in calls
    assert "stop" in calls
    result = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert result["exit_code"] == 143
    assert result["state"] == "failed"


def test_docker_workspace_mount_current_checks_both_directions():
    import os
    import subprocess

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    start = container.index("docker_workspace_mount_current() {")
    end = container.index("\n}\n", start) + 3
    func = container[start:end]
    cases = [
        ("", "/home/ubuntu=/h=true;", 0),
        ("", "/home/ubuntu=/h=true;/computemcp/workspace=/w=true;", 1),
        ("/w", "/home/ubuntu=/h=true;/computemcp/workspace=/w=true;", 0),
        ("/w", "/home/ubuntu=/h=true;/computemcp/workspace=/w=false;", 1),
    ]
    for workspace, mounts, expected in cases:
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "WORKSPACE_DIR": workspace,
            "WORKSPACE_MODE": "rw",
            "FAKE_MOUNTS": mounts,
            "NAME": "job-test",
        }
        script = (
            func
            + "\nDOCKER_CMD=(fake_docker)\n"
            + "fake_docker() { printf '%s\\n' \"$FAKE_MOUNTS\"; }\n"
            + "docker_workspace_mount_current\n"
        )
        result = subprocess.run(
            ["bash", "-c", script], env=env, capture_output=True, text=True
        )
        assert result.returncode == expected, (workspace, mounts, result.stderr)


def test_helper_logs_allow_symlinked_storage_root_prefix(tmp_path):
    module = _load_helper()
    real = tmp_path / "real-storage"
    state = real / "site" / "state" / "jobs" / "job-linklogs"
    state.mkdir(parents=True)
    state.chmod(0o700)
    (state / "slurm-45.out").write_text("ok\n", encoding="utf-8")
    alias = tmp_path / "scratch"
    alias.symlink_to(real, target_is_directory=True)
    settings_path = alias / "site" / "state" / "jobs" / "job-linklogs" / "srun-site.settings"
    settings_path.write_text("# synthetic\n", encoding="utf-8")
    record = module._handle_logs_read(
        {"settings_path": str(settings_path)},
        {"managed_job_id": "job-linklogs", "scheduler_id": "45"},
    )["records"][0]
    assert record["stdout"] == "ok\n"


def test_schema5_malformed_command_env_and_shared_headless_rejected():
    base = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="schema5-bad",
        owner_client_id="A",
        target="site",
        kind="private",
        state=jobs.PENDING,
        schema_version=5,
        run_mode="headless",
        run_command=("/bin/true",),
        run_env=(("A", "1"),),
        run_cwd="/home/ubuntu",
        workspace_scope="private",
        workspace_mode="rw",
        workspace_dir="/scratch/operator/homes/site/workspaces/agents/A",
    )
    payload = base.to_dict()
    bad_cmd = dict(payload)
    bad_cmd["run_command"] = "/bin/true"
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad_cmd)
    bad_env = dict(payload)
    bad_env["run_env"] = [["A", "1"], ["malformed"]]
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad_env)
    bad_env_type = dict(payload)
    bad_env_type["run_env"] = {"A": "1"}
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(bad_env_type)
    with pytest.raises(jobs.JobError):
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="schema5-shared-headless",
            owner_client_id="A",
            target="site",
            kind="shared",
            state=jobs.PENDING,
            schema_version=5,
            run_mode="headless",
            run_command=("/bin/true",),
        )


def test_job_sh_headless_early_signal_writes_result_during_hook(tmp_path):
    import os
    import subprocess
    import time

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    container = bundle / "computemcp-container.sh"
    container.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    container.chmod(0o755)
    state = tmp_path / "state"
    state.mkdir()
    state.chmod(0o700)
    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    env = {
        "PATH": "/usr/bin:/bin",
        "HOME": str(tmp_path),
        "USER": "agent",
        "LOGNAME": "agent",
        "SLURM_JOB_ID": "4343",
        "COMPUTEMCP_STATE_DIR": str(state),
        "COMPUTEMCP_BUNDLE_DIR": str(bundle),
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": payload,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_PROVISION_ENV": "sleep 10",
    }
    proc = subprocess.Popen(
        ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    time.sleep(0.5)
    proc.terminate()
    _out, err = proc.communicate(timeout=20)
    assert proc.returncode == 143, err
    result = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert result["exit_code"] == 143
    assert result["state"] == "failed"


def test_helper_validates_private_shared_workspace_scope():
    module = _load_helper()
    settings = _workspace_settings()
    settings.update(
        {
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CLIENT_ID": "A",
            "COMPUTEMCP_WORKSPACE_DIR": (
                "/scratch/operator/homes/site/workspaces/shared"
            ),
            "COMPUTEMCP_WORKSPACE_MODE": "rw",
            "COMPUTEMCP_WORKSPACE_SCOPE": "shared",
        }
    )
    module._validate_workspace_and_run_settings(settings)

    wrong_scope = dict(settings)
    wrong_scope["COMPUTEMCP_WORKSPACE_SCOPE"] = "private"
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(wrong_scope)

    shared_private_scope = dict(settings)
    shared_private_scope["COMPUTEMCP_JOB_KIND"] = "shared"
    shared_private_scope["COMPUTEMCP_WORKSPACE_SCOPE"] = "private"
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(shared_private_scope)


def test_provision_and_container_workspace_validation_with_symlinked_root(tmp_path):
    import os
    import subprocess

    provision = (
        BUNDLE_DIR / "computemcp-provision.sh"
    ).read_text(encoding="utf-8")
    p_start = provision.index("select_workspace() {")
    p_end = provision.index("\n}\n", p_start) + 3
    select_workspace = provision[p_start:p_end]
    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    v_start = container.index("validate_workspace_mount() {")
    v_end = container.index("\n}\n", v_start) + 3
    validate_mount = container[v_start:v_end]

    real_root = tmp_path / "mnt" / "scratch"
    target_root = real_root / "homes" / "site"
    environment_root = target_root / "queues" / "q1" / "environments" / "dev"
    environment_root.mkdir(parents=True)
    storage = real_root / "storage" / "site"
    environment_dir = storage / "queues" / "q1" / "environments" / "dev"
    environment_dir.mkdir(parents=True)
    state_root = storage / "state" / "jobs" / "job-symlink"
    state_root.mkdir(parents=True)
    host_home = target_root / "agents" / "A"
    host_home.mkdir(parents=True)
    alias = tmp_path / "scratch"
    alias.symlink_to(real_root, target_is_directory=True)
    home_base = alias / "homes" / "site" / "queues" / "q1" / "environments" / "dev"
    workspace = alias / "homes" / "site" / "workspaces" / "shared"

    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "V2_ENV": "1",
        "WORKSPACE_DIR": str(workspace),
        "WORKSPACE_MODE": "rw",
        "WORKSPACE_SCOPE": "shared",
        "JOB_KIND": "private",
        "CLIENT_ID": "A",
        "QUEUE": "q1",
        "ENVIRONMENT": "dev",
        "COMPUTEMCP_HOME_BASE": str(home_base),
        "STORAGE_ROOT": str(storage),
        "ENVIRONMENT_DIR": str(environment_dir),
        "STATE_ROOT": str(state_root),
        "COMPUTEMCP_HOST_HOME": str(host_home),
        "SYSTEM": "site",
    }
    script = (
        "set -euo pipefail\n"
        + select_workspace
        + "\nselect_workspace\nprintf '%s\\n' \"$COMPUTEMCP_WORKSPACE_DIR\"\n"
    )
    provision_result = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True
    )
    assert provision_result.returncode == 0, provision_result.stderr
    resolved = provision_result.stdout.strip()
    assert resolved == str(workspace)
    assert (real_root / "homes" / "site" / "workspaces" / "shared").is_dir()

    mount_env = {
        "PATH": env["PATH"],
        "WORKSPACE_DIR": resolved,
        "WORKSPACE_MODE": "rw",
        "STATE": str(state_root),
        "HOST_HOME": str(host_home),
        "STORAGE_ROOT": str(storage),
        "WRITABLE_SANDBOX": "",
        "ENVIRONMENT_DIR": str(environment_dir),
        "IMAGE_DIR": "",
    }
    mount_script = (
        "set -euo pipefail\n"
        + validate_mount
        + "\nvalidate_workspace_mount\n"
    )
    mount_result = subprocess.run(
        ["bash", "-c", mount_script],
        env=mount_env,
        capture_output=True,
        text=True,
    )
    assert mount_result.returncode == 0, mount_result.stderr

    overlapping_env = dict(env)
    overlapping_env["COMPUTEMCP_BUNDLE_DIR"] = str(workspace / "bundle")
    overlap_result = subprocess.run(
        ["bash", "-c", script],
        env=overlapping_env,
        capture_output=True,
        text=True,
    )
    assert overlap_result.returncode != 0


def _fake_headless_bundle(tmp_path):
    import os

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    log = tmp_path / "container.log"
    container = bundle / "computemcp-container.sh"
    container.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "if [ \"$1\" != sandbox-marker ]; then printf '%s %s\\n' \"$1\" \"${DBUS_SESSION_BUS_ADDRESS-}\" >> \"$FAKE_CONTAINER_LOG\"; fi\n"
        "case \"$1\" in\n"
        "  sandbox-marker) exit 0 ;;\n"
        "  prepare-run) exit 0 ;;\n"
        "  run) exit 0 ;;\n"
        "  stop) exit 0 ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    container.chmod(0o755)
    state = tmp_path / "state"
    state.mkdir()
    state.chmod(0o700)
    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(tmp_path),
        "USER": "agent",
        "LOGNAME": "agent",
        "SLURM_JOB_ID": "4545",
        "COMPUTEMCP_STATE_DIR": str(state),
        "COMPUTEMCP_BUNDLE_DIR": str(bundle),
        "COMPUTEMCP_RUN_MODE": "headless",
        "COMPUTEMCP_RUN_PAYLOAD": payload,
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_CONTAINER_PORT": "2222",
        "FAKE_CONTAINER_LOG": str(log),
    }
    return env, state, log


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_job_sh_headless_docker_skips_writable_sandbox_lock(tmp_path, runtime):
    import fcntl
    import os
    import subprocess

    env, state, log = _fake_headless_bundle(tmp_path)
    writable = tmp_path / "writable"
    writable.mkdir()
    lock_path = tmp_path / "writable.lock"
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        env.update(
            {
                "COMPUTEMCP_CONTAINER_RUNTIME": runtime,
                "COMPUTEMCP_DEPLOYMENT_ID": "dep-test",
                "COMPUTEMCP_ROOT_MODE": "fakeroot",
                "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            }
        )
        result = subprocess.run(
            ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stderr
        # Podman must not reach the user session, or it leaves the job's cgroup.
        bus = {"docker": "", "podman": "unix:path=/nonexistent"}[runtime]
        calls = log.read_text(encoding="utf-8").splitlines()
        assert calls and all(call.split(" ")[1] == bus for call in calls)
        result_payload = json.loads(
            (state / "result.json").read_text(encoding="utf-8")
        )
        assert result_payload["exit_code"] == 0
        heartbeat = (state / "headless-heartbeat").read_text(encoding="utf-8").strip()
        assert heartbeat.isdigit()
        assert len(heartbeat) == 10
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def test_job_sh_headless_apptainer_waits_for_writable_lock_then_runs(tmp_path):
    import contextlib
    import fcntl
    import os
    import signal
    import subprocess
    import time

    (tmp_path / "success").mkdir()
    env, state, log = _fake_headless_bundle(tmp_path / "success")
    writable = tmp_path / "success" / "writable"
    writable.mkdir()
    lock_path = Path(str(writable) + ".lock")
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_DEPLOYMENT_ID": "dep-headless-wait",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS": "5",
        }
    )
    stderr_file = tmp_path / "success.stderr"
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with stderr_file.open("w", encoding="utf-8") as err:
            proc = subprocess.Popen(
                ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=err,
                env=env,
                start_new_session=True,
            )
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if "waiting" in stderr_file.read_text(encoding="utf-8"):
                        break
                    if proc.poll() is not None:
                        break
                    time.sleep(0.05)
                assert proc.poll() is None, stderr_file.read_text(encoding="utf-8")
                assert not log.exists()
                fcntl.flock(held.fileno(), fcntl.LOCK_UN)
                proc.wait(timeout=15)
            finally:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
    assert proc.returncode == 0, stderr_file.read_text(encoding="utf-8")
    payload = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert payload["exit_code"] == 0
    assert "Acquired writable sandbox lock" in stderr_file.read_text(encoding="utf-8")
    calls = log.read_text(encoding="utf-8").splitlines()
    assert any(line.startswith("prepare-run ") for line in calls)
    assert any(line.startswith("run ") for line in calls)


def test_job_sh_headless_apptainer_wait_cancel_writes_143(tmp_path):
    import contextlib
    import fcntl
    import os
    import signal
    import subprocess
    import time

    (tmp_path / "cancel").mkdir()
    env, state, log = _fake_headless_bundle(tmp_path / "cancel")
    writable = tmp_path / "cancel" / "writable"
    writable.mkdir()
    lock_path = Path(str(writable) + ".lock")
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_DEPLOYMENT_ID": "dep-headless-cancel",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS": "30",
        }
    )
    stderr_file = tmp_path / "cancel.stderr"
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with stderr_file.open("w", encoding="utf-8") as err:
            proc = subprocess.Popen(
                ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=err,
                env=env,
                start_new_session=True,
            )
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if "waiting" in stderr_file.read_text(encoding="utf-8"):
                        break
                    if proc.poll() is not None:
                        break
                    time.sleep(0.05)
                assert proc.poll() is None, stderr_file.read_text(encoding="utf-8")
                os.kill(proc.pid, signal.SIGTERM)
                proc.wait(timeout=5)
            finally:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
    assert proc.returncode == 143
    payload = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert payload["exit_code"] == 143
    assert payload["state"] == "failed"
    assert not log.exists(), "headless container ran after cancelled lock wait"
    with lock_path.open("a+") as check:
        fcntl.flock(check.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(check.fileno(), fcntl.LOCK_UN)


def test_job_sh_headless_apptainer_lock_timeout_writes_75(tmp_path):
    import fcntl
    import os
    import subprocess

    (tmp_path / "timeout").mkdir()
    env, state, log = _fake_headless_bundle(tmp_path / "timeout")
    writable = tmp_path / "timeout" / "writable"
    writable.mkdir()
    lock_path = Path(str(writable) + ".lock")
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_DEPLOYMENT_ID": "dep-headless-timeout",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS": "0.5",
        }
    )
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            result = subprocess.run(
                ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
                start_new_session=True,
            )
        finally:
            fcntl.flock(held.fileno(), fcntl.LOCK_UN)
    assert result.returncode == 75, result.stderr
    assert "remained busy" in result.stderr
    payload = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert payload["exit_code"] == 75
    assert payload["state"] == "failed"
    assert not log.exists(), "headless container ran after lock wait timeout"


def test_job_sh_headless_apptainer_wait_int_writes_130(tmp_path):
    import contextlib
    import fcntl
    import os
    import signal
    import subprocess
    import time

    (tmp_path / "intwait").mkdir()
    env, state, log = _fake_headless_bundle(tmp_path / "intwait")
    writable = tmp_path / "intwait" / "writable"
    writable.mkdir()
    lock_path = Path(str(writable) + ".lock")
    env.update(
        {
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_DEPLOYMENT_ID": "dep-headless-int",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS": "30",
        }
    )
    stderr_file = tmp_path / "intwait.stderr"
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with stderr_file.open("w", encoding="utf-8") as err:
            def _default_sigint():
                signal.signal(signal.SIGINT, signal.SIG_DFL)

            proc = subprocess.Popen(
                ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=err,
                env=env,
                start_new_session=True,
                preexec_fn=_default_sigint,
            )
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if "waiting" in stderr_file.read_text(encoding="utf-8"):
                        break
                    if proc.poll() is not None:
                        break
                    time.sleep(0.05)
                assert proc.poll() is None, stderr_file.read_text(encoding="utf-8")
                os.kill(proc.pid, signal.SIGINT)
                proc.wait(timeout=5)
            finally:
                with contextlib.suppress(OSError):
                    os.killpg(proc.pid, signal.SIGTERM)
                with contextlib.suppress(Exception):
                    proc.wait(timeout=5)
    assert proc.returncode == 130
    payload = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert payload["exit_code"] == 130
    assert payload["state"] == "failed"
    assert not log.exists(), "headless container ran after INT during wait"
    with lock_path.open("a+") as check:
        fcntl.flock(check.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(check.fileno(), fcntl.LOCK_UN)


def test_job_sh_headless_hook_failure_writes_result(tmp_path):
    import subprocess

    env, state, _log = _fake_headless_bundle(tmp_path)
    env["COMPUTEMCP_PROVISION_ENV"] = "exit 7"
    result = subprocess.run(
        ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 7, result.stderr
    result_payload = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert result_payload["exit_code"] == 7
    assert result_payload["state"] == "failed"


@pytest.mark.asyncio
async def test_headless_conflict_reconciliation_never_becomes_ready(tmp_path):
    cfg, snapshot = snapshot_for(v2_raw())
    plan_input = _headless_input()
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    manager, scheduler, store = make_manager(tmp_path)
    record = await manager.submit_managed(
        plan,
        plan_input,
        snapshot,
        settings_factory=_headless_settings_factory,
    )
    initial = scheduler.submitted[-1]
    conflict = store.record_ack(
        record.job_id, "9999", "cluster-2", now=1001.0
    )
    assert conflict.uncertainty_code == "scheduler_id_conflict"
    scheduler.states[initial] = "COMPLETED"
    scheduler.states["9999"] = "RUNNING"
    current = store.load_record(record.job_id)
    store.save_ready(
        record.job_id,
        {
            "generation": current.generation,
            "slurm_job_id": "9999",
            "node": "node1",
            "container_endpoint": "127.0.0.1:4000",
            "relay_endpoint": "127.0.0.1:5000",
        },
    )
    await manager.reconcile_job(record.job_id)
    after = store.load_record(record.job_id)
    assert after.state != jobs.READY
    assert after.state == jobs.STARTING
    assert not jobs.job_readiness(after).endpoint_published


def test_policy_rejects_loader_and_shell_init_env_keys():
    cfg, snapshot = snapshot_for(v2_raw())
    for key in ("LD_PRELOAD", "BASH_ENV", "ENV", "SHELLOPTS"):
        plan_input = PlanInput(
            principal="A",
            target="site",
            kind="private",
            queue="q1",
            environment="dev",
            request_id="bad-env-" + key,
            run_mode="headless",
            run_command=("/bin/true",),
            run_env={key: "/tmp/evil"},
        )
        with pytest.raises(PolicyError):
            resolve_effective_plan(snapshot, plan_input, mode="submit")
    allowed = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="A",
            target="site",
            kind="private",
            queue="q1",
            environment="dev",
            request_id="good-ld-library-path",
            run_mode="headless",
            run_command=("/bin/true",),
            run_env={"LD_LIBRARY_PATH": "/computemcp/workspace/lib"},
        ),
        mode="submit",
    )
    assert allowed.run_env == (("LD_LIBRARY_PATH", "/computemcp/workspace/lib"),)
    allowed_path = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="A",
            target="site",
            kind="private",
            queue="q1",
            environment="dev",
            request_id="good-module-path",
            run_mode="headless",
            run_command=("/bin/true",),
            run_env={
                "PATH": "/opt/openmpi/bin:/computemcp/workspace/bin:/usr/bin",
                "LIBRARY_PATH": "/opt/openmpi/lib",
                "CPATH": "/opt/openmpi/include",
                "OMPI_ALLOW_RUN_AS_ROOT": "1",
            },
        ),
        mode="submit",
    )
    assert dict(allowed_path.run_env)["PATH"] == (
        "/opt/openmpi/bin:/computemcp/workspace/bin:/usr/bin"
    )
    assert dict(allowed_path.run_env)["OMPI_ALLOW_RUN_AS_ROOT"] == "1"
    allowed_oneapi = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="A",
            target="site",
            kind="private",
            queue="q1",
            environment="dev",
            request_id="good-oneapi-root",
            run_mode="headless",
            run_command=("/bin/true",),
            run_env={
                "ONEAPI_ROOT": "/opt/intel/oneapi",
                "FAKEROOTKEY": "stale",
                "FAKED_MODE": "1",
            },
        ),
        mode="submit",
    )
    assert dict(allowed_oneapi.run_env)["ONEAPI_ROOT"] == "/opt/intel/oneapi"
    assert dict(allowed_oneapi.run_env)["FAKEROOTKEY"] == "stale"
    for bad_oneapi in (
        "relative/oneapi",
        "/opt/../oneapi",
        "/opt//intel/oneapi",
        "/opt/intel/oneapi/",
        "/opt/intel/oneapi:extra",
        "/opt/intel/oneapi\n",
        "/",
        "",
    ):
        with pytest.raises(PolicyError):
            resolve_effective_plan(
                snapshot,
                PlanInput(
                    principal="A",
                    target="site",
                    kind="private",
                    queue="q1",
                    environment="dev",
                    request_id="bad-oneapi-"
                    + str(abs(hash(bad_oneapi))),
                    run_mode="headless",
                    run_command=("/bin/true",),
                    run_env={"ONEAPI_ROOT": bad_oneapi},
                ),
                mode="submit",
            )
    for bad_path in (
        "relative/bin",
        "relative/bin:also/relative",
        "/opt/openmpi/bin:",
        ":/opt/openmpi/bin",
        "/opt/../etc",
        "/opt//openmpi",
        "/opt/openmpi/",
        "/opt/openmpi/bin\n/usr/bin",
        "/",
        "",
    ):
        with pytest.raises(PolicyError):
            resolve_effective_plan(
                snapshot,
                PlanInput(
                    principal="A",
                    target="site",
                    kind="private",
                    queue="q1",
                    environment="dev",
                    request_id="bad-path-" + str(abs(hash(bad_path))),
                    run_mode="headless",
                    run_command=("/bin/true",),
                    run_env={"PATH": bad_path},
                ),
                mode="submit",
            )


def test_helper_rejects_loader_env_and_bundle_dir_overlap():
    module = _load_helper()
    settings = _workspace_settings()
    settings.update(
        {
            "COMPUTEMCP_WORKSPACE_DIR": (
                "/scratch/operator/homes/site/workspaces/shared"
            ),
            "COMPUTEMCP_WORKSPACE_MODE": "rw",
            "COMPUTEMCP_WORKSPACE_SCOPE": "shared",
        }
    )
    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {"LD_PRELOAD": "/tmp/evil.so"},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    settings.update(
        {
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_RUN_PAYLOAD": payload,
        }
    )
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(settings)
    settings["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {"LD_LIBRARY_PATH": "/computemcp/workspace/lib"},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    module._validate_workspace_and_run_settings(settings)
    settings["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {
                    "PATH": "/opt/openmpi/bin:/usr/bin",
                    "OMPI_ALLOW_RUN_AS_ROOT": "1",
                },
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    module._validate_workspace_and_run_settings(settings)
    for bad_path in (
        "relative/bin",
        "relative/bin:also/relative",
        "/opt/openmpi/bin:",
        "/opt/../bin",
    ):
        settings["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
            json.dumps(
                {
                    "version": 1,
                    "argv": ["/bin/true"],
                    "env": {"PATH": bad_path},
                    "cwd": "/home/ubuntu",
                }
            ).encode("utf-8")
        ).decode("ascii")
        with pytest.raises(module.RequestRejected):
            module._validate_workspace_and_run_settings(settings)
    settings["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {"ONEAPI_ROOT": "/opt/intel/oneapi"},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    module._validate_workspace_and_run_settings(settings)
    for bad_oneapi in (
        "relative/oneapi",
        "/opt/../oneapi",
        "/opt//intel/oneapi",
        "/opt/intel/oneapi/",
        "/opt/intel/oneapi:extra",
        "/",
    ):
        settings["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
            json.dumps(
                {
                    "version": 1,
                    "argv": ["/bin/true"],
                    "env": {"ONEAPI_ROOT": bad_oneapi},
                    "cwd": "/home/ubuntu",
                }
            ).encode("utf-8")
        ).decode("ascii")
        with pytest.raises(module.RequestRejected):
            module._validate_workspace_and_run_settings(settings)
    settings["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    settings["COMPUTEMCP_BUNDLE_DIR"] = (
        "/scratch/operator/homes/site/workspaces/shared/bundle"
    )
    with pytest.raises(module.RequestRejected):
        module._validate_workspace_and_run_settings(settings)


def test_helper_enforces_headless_env_size_limits():
    module = _load_helper()
    settings = _workspace_settings()
    settings.update(
        {
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_JOB_KIND": "private",
        }
    )

    def payload(env):
        return base64.b64encode(
            json.dumps(
                {
                    "version": 1,
                    "argv": ["/bin/true"],
                    "env": env,
                    "cwd": "/home/ubuntu",
                }
            ).encode("utf-8")
        ).decode("ascii")

    accepted = dict(settings)
    accepted["COMPUTEMCP_RUN_PAYLOAD"] = payload({"A": "x" * 2048})
    module._validate_workspace_and_run_settings(accepted)
    accepted["COMPUTEMCP_RUN_PAYLOAD"] = payload(
        {f"A{i}": "x" * 2044 for i in range(1, 5)}
    )
    module._validate_workspace_and_run_settings(accepted)

    too_large_value = dict(settings)
    too_large_value["COMPUTEMCP_RUN_PAYLOAD"] = payload({"A": "x" * 2049})
    with pytest.raises(module.RequestRejected) as excinfo:
        module._validate_workspace_and_run_settings(too_large_value)
    assert excinfo.value.code == "invalid_settings"

    too_large_total = dict(settings)
    too_large_total["COMPUTEMCP_RUN_PAYLOAD"] = payload(
        {f"A{i}": "x" * 1640 for i in range(1, 6)}
    )
    with pytest.raises(module.RequestRejected) as excinfo:
        module._validate_workspace_and_run_settings(too_large_total)
    assert excinfo.value.code == "invalid_settings"


def test_run_env_path_validators_match_helper_and_policy():
    import inspect

    from compute_mcp import slurm_policy

    helper = _load_helper()
    for name in ("_run_env_absolute_path_valid", "_run_env_path_value_valid"):
        assert inspect.getsource(getattr(slurm_policy, name)) == inspect.getsource(
            getattr(helper, name)
        ), name
    samples = [
        "/usr/bin",
        "/opt/openmpi/bin:/usr/bin",
        "relative/bin",
        "/opt/../etc",
        "/opt//openmpi",
        "/",
        "",
        "/a:b",
        "/path with space/üñïçødé",
        "/opt/openmpi/",
        "/a/./b",
    ]
    for sample in samples:
        assert slurm_policy._run_env_absolute_path_valid(
            sample
        ) == helper._run_env_absolute_path_valid(sample), sample
        assert slurm_policy._run_env_path_value_valid(
            sample
        ) == helper._run_env_path_value_valid(sample), sample


def test_shared_workspace_layout_rejects_deploy_dir_overlap():
    import dataclasses

    from compute_mcp.slurm_policy import _validate_workspace_layout

    cfg, _snapshot = snapshot_for(v2_raw())
    target = cfg.targets["site"]
    overlapping = dataclasses.replace(
        target,
        bundle=dataclasses.replace(
            target.bundle,
            deploy_dir="/scratch/operator/homes/site/workspaces/shared",
        ),
    )
    with pytest.raises(PlanInvalid) as exc:
        _validate_workspace_layout(
            overlapping,
            queue="q1",
            environment="dev",
            workspace_dir="/scratch/operator/homes/site/workspaces/shared",
        )
    assert "deploy" in str(exc.value)


def test_headless_exec_wrapper_applies_staged_env_as_user(tmp_path):
    import os
    import subprocess

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    env_file = tmp_path / "run.env"
    env_file.write_bytes(b"FOO=bar\0PATH=/usr/bin:/bin\0")
    wrapper = tmp_path / "computemcp-headless-exec"
    wrapper.write_text(
        _wrapper_source(container).replace(
            "/run/computemcp-run.env", str(env_file)
        )
        + "\n",
        encoding="utf-8",
    )
    env = {
        "PATH": "/usr/bin:/bin",
        "PARENT_SHOULD_NOT_LEAK": "1",
    }
    result = subprocess.run(
        [
            "bash",
            str(wrapper),
            str(env_file),
            str(tmp_path),
            "/usr/bin/env",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    assert "FOO=bar" in lines
    assert not any(line.startswith("PARENT_SHOULD_NOT_LEAK=") for line in lines)
    env_values = dict(line.split("=", 1) for line in lines if "=" in line)
    expected_ld_dirs = _existing_wrapper_gpu_lib_dirs()
    if expected_ld_dirs:
        assert _assert_absolute_path_list(
            env_values["LD_LIBRARY_PATH"]
        ) == list(expected_ld_dirs)
    else:
        assert "LD_LIBRARY_PATH" not in env_values
    path_parts = _assert_absolute_path_list(env_values["PATH"])
    allowed_path_dirs = set(_WRAPPER_STANDARD_PATH_DIRS) | set(
        _existing_wrapper_gpu_bin_dirs()
    )
    assert set(path_parts) <= allowed_path_dirs

    sentinel = subprocess.run(
        [
            "bash",
            str(wrapper),
            str(env_file),
            str(tmp_path),
            "--computemcp-headless-exec",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert sentinel.returncode != 0
    assert "uid=0" not in sentinel.stdout


def test_headless_exec_wrapper_merges_staged_and_base_ld_library_path(tmp_path):
    import subprocess

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    oneapi_root = tmp_path / "oneapi"
    oneapi_lib = oneapi_root / "compiler" / "latest" / "lib"
    oneapi_lib.mkdir(parents=True)
    oneapi_bin = oneapi_root / "compiler" / "latest" / "bin"
    oneapi_bin.mkdir(parents=True)
    env_file = tmp_path / "run.env"
    env_file.write_bytes(
        b"LD_LIBRARY_PATH=/job/lib::relative:/job/lib2\0"
        b"PATH=/module/bin::relative:/usr/bin\0"
        b"FOO=bar\0"
        b"LD_PRELOAD=/tmp/evil.so\0"
        b"LD_AUDIT=/tmp/evil-audit.so\0"
        b"FAKEROOTKEY=stale\0"
        b"FAKEROOTFUID=1\0"
        b"FAKED_MODE=1\0"
        b"COMPUTEMCP_SUDO_FAKEROOT_ACTIVE=1\0"
        b"COMPUTEMCP_OTHER=1\0"
        + f"ONEAPI_ROOT={oneapi_root}\0".encode("utf-8")
    )
    wrapper = tmp_path / "computemcp-headless-exec"
    wrapper.write_text(
        _wrapper_source(container).replace(
            "/run/computemcp-run.env", str(env_file)
        )
        + "\n",
        encoding="utf-8",
    )
    env = {
        "PATH": "/base/bin:/usr/bin",
        "LD_LIBRARY_PATH": "/base/lib:/job/lib2",
        "ONEAPI_ROOT": "/base-oneapi-root",
    }
    result = subprocess.run(
        [
            "bash",
            str(wrapper),
            str(env_file),
            str(tmp_path),
            "/usr/bin/env",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    values = dict(
        line.split("=", 1)
        for line in result.stdout.splitlines()
        if "=" in line
    )
    ld_value = values["LD_LIBRARY_PATH"]
    parts = ld_value.split(":")
    assert parts[0] == "/job/lib"
    assert parts[1] == "/job/lib2"
    assert str(oneapi_lib) in parts
    assert "/base/lib" in parts
    assert parts.index("/base/lib") > parts.index("/job/lib2")
    assert "relative" not in parts
    assert "" not in parts
    path_parts = values["PATH"].split(":")
    assert path_parts[0] == "/module/bin"
    assert path_parts[1] == "/usr/bin"
    assert str(oneapi_bin) in path_parts
    assert "/base/bin" in path_parts
    assert path_parts.index(str(oneapi_bin)) < path_parts.index("/base/bin")
    assert "/usr/local/sbin" in path_parts
    assert path_parts.count("/usr/bin") == 1
    assert "relative" not in path_parts
    assert "" not in path_parts
    assert values["FOO"] == "bar"
    assert values["ONEAPI_ROOT"] == str(oneapi_root)
    for key in (
        "LD_PRELOAD",
        "LD_AUDIT",
        "FAKEROOTKEY",
        "FAKEROOTFUID",
        "FAKED_MODE",
        "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE",
        "COMPUTEMCP_OTHER",
    ):
        assert key not in values, (key, values)


def test_headless_exec_wrapper_preserves_spaces_and_non_ascii(tmp_path):
    import json
    import subprocess
    import sys

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    job_path = "/opt/module bin/bin:/opt/üñïçødé/bin:/usr/bin"
    job_ld = "/opt/module lib/lib:/opt/ñöñ-äscii/lib"
    custom = "hello wörld with spaces"
    env_file = tmp_path / "run.env"
    env_file.write_bytes(
        f"PATH={job_path}\0LD_LIBRARY_PATH={job_ld}\0CUSTOM={custom}\0".encode(
            "utf-8"
        )
    )
    wrapper = tmp_path / "computemcp-headless-exec"
    wrapper.write_text(
        _wrapper_source(container).replace(
            "/run/computemcp-run.env", str(env_file)
        )
        + "\n",
        encoding="utf-8",
    )
    script = (
        "import json, os, sys; "
        "print(json.dumps({'PATH': os.environ.get('PATH'), "
        "'LD_LIBRARY_PATH': os.environ.get('LD_LIBRARY_PATH'), "
        "'CUSTOM': os.environ.get('CUSTOM'), 'ARGV': sys.argv[1:]}))"
    )
    env = {
        "PATH": "/base dir/bin:/usr/bin",
        "LD_LIBRARY_PATH": "/base lib/lib:/opt/module lib/lib",
    }
    result = subprocess.run(
        [
            "bash",
            str(wrapper),
            str(env_file),
            str(tmp_path),
            sys.executable,
            "-c",
            script,
            "arg with space ü",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    parsed = json.loads(result.stdout)
    path_parts = parsed["PATH"].split(":")
    assert path_parts[:3] == job_path.split(":")
    assert "/base dir/bin" in path_parts
    ld_parts = parsed["LD_LIBRARY_PATH"].split(":")
    assert ld_parts[:2] == job_ld.split(":")
    assert "/base lib/lib" in ld_parts
    assert parsed["CUSTOM"] == custom
    assert parsed["ARGV"] == ["arg with space ü"]


def test_headless_exec_wrapper_validates_and_preserves_oneapi_root(tmp_path):
    import subprocess

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    base_root = tmp_path / "base-oneapi"
    base_lib = base_root / "compiler" / "latest" / "lib"
    base_lib.mkdir(parents=True)
    base_bin = base_root / "compiler" / "latest" / "bin"
    base_bin.mkdir(parents=True)
    env_file = tmp_path / "run.env"
    wrapper = tmp_path / "computemcp-headless-exec"
    wrapper.write_text(
        _wrapper_source(container).replace(
            "/run/computemcp-run.env", str(env_file)
        )
        + "\n",
        encoding="utf-8",
    )

    def run_case(entries: bytes, *, use_base_root: bool = True):
        env_file.write_bytes(entries)
        env = {
            "PATH": "/usr/bin:/bin",
            "LD_LIBRARY_PATH": "/base/lib",
        }
        if use_base_root:
            env["ONEAPI_ROOT"] = str(base_root)
        result = subprocess.run(
            [
                "bash",
                str(wrapper),
                str(env_file),
                str(tmp_path),
                "/usr/bin/env",
            ],
            env=env,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        return dict(
            line.split("=", 1)
            for line in result.stdout.splitlines()
            if "=" in line
        )

    fixed_ld_allowed = set(_existing_wrapper_gpu_lib_dirs()) | {"/base/lib"}
    fixed_path_allowed = set(_WRAPPER_STANDARD_PATH_DIRS) | set(
        _existing_wrapper_gpu_bin_dirs()
    )

    preserved = run_case(b"FOO=bar\0")
    assert preserved["ONEAPI_ROOT"] == str(base_root)
    preserved_ld = _assert_absolute_path_list(preserved["LD_LIBRARY_PATH"])
    assert str(base_lib) in preserved_ld
    assert set(preserved_ld) <= fixed_ld_allowed | {str(base_lib)}
    preserved_path = _assert_absolute_path_list(preserved["PATH"])
    assert str(base_bin) in preserved_path
    assert set(preserved_path) <= fixed_path_allowed | {str(base_bin)}

    invalid_roots = [
        "relative/oneapi",
        f"{base_root}/../{base_root.name}",
        f"{base_root}//",
        f"{base_root}/",
        f"//{str(base_root).lstrip('/')}",
        f"{base_root}:extra",
    ]
    for index, invalid_root in enumerate(invalid_roots):
        values = run_case(
            f"ONEAPI_ROOT={invalid_root}\0FOO=bar\0".encode("utf-8")
        )
        assert values["ONEAPI_ROOT"] == invalid_root, (index, invalid_root)
        ld_parts = _assert_absolute_path_list(
            values.get("LD_LIBRARY_PATH", "/base/lib")
        )
        assert str(base_lib) not in ld_parts, (index, invalid_root, values)
        assert set(ld_parts) <= fixed_ld_allowed, (index, invalid_root, values)
        path_parts = _assert_absolute_path_list(values["PATH"])
        assert str(base_bin) not in path_parts, (index, invalid_root, values["PATH"])
        assert set(path_parts) <= fixed_path_allowed, (
            index,
            invalid_root,
            values["PATH"],
        )
        assert all(str(base_root) not in entry for entry in path_parts), (
            index,
            invalid_root,
            values["PATH"],
        )


def test_config_rejects_deploy_dir_overlapping_workspace_root():
    from compute_mcp.config import ConfigError

    raw = v2_raw()
    raw["targets"]["site"]["bundle"]["deploy-dir"] = (
        "/scratch/operator/homes/site/workspaces/shared"
    )
    with pytest.raises(ConfigError) as exc:
        snapshot_for(raw)
    assert "workspace root" in str(exc.value)


@pytest.mark.asyncio
async def test_mark_ready_rejects_headless_record(tmp_path):
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="mark-ready-headless",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=5,
        state=jobs.PENDING,
        run_mode="headless",
        run_command=("/bin/true",),
    )
    store = JobStore(tmp_path)
    store.save_record(record)
    manager = JobManager(
        store, RecordingScheduler(), QuotaManager({}, default_limit=10)
    )
    with pytest.raises(jobs.JobError):
        await manager.mark_ready(
            record.job_id,
            node="node1",
            relay_endpoint="127.0.0.1:4000",
        )
    assert store.load_record(record.job_id).state == jobs.PENDING


def test_config_rejects_host_home_overlapping_workspace_root():
    from compute_mcp.config import ConfigError

    raw = v2_raw()
    raw["targets"]["site"]["container"]["host-home"] = (
        "/scratch/operator/homes/site/workspaces/shared/host-home"
    )
    with pytest.raises(ConfigError) as exc:
        snapshot_for(raw)
    assert "workspace root" in str(exc.value)
    assert "host-home" in str(exc.value)


def test_interactive_rejects_explicit_empty_command_and_env():
    cfg, snapshot = snapshot_for(v2_raw())
    for field in ("command", "env"):
        if field == "command":
            kwargs = {"run_command": [], "run_env": None}
        else:
            kwargs = {"run_command": None, "run_env": {}}
        plan_input = PlanInput(
            principal="A",
            target="site",
            kind="private",
            queue="q1",
            environment="dev",
            request_id="empty-" + field,
            **kwargs,
        )
        with pytest.raises(PolicyError):
            resolve_effective_plan(snapshot, plan_input, mode="submit")
    shared = PlanInput(
        principal="A",
        target="site",
        kind="shared",
        queue="q1",
        environment="dev",
        request_id="empty-shared-env",
        run_env={},
    )
    with pytest.raises(PolicyError):
        resolve_effective_plan(snapshot, shared, mode="preview")


def test_container_workspace_validation_rejects_symlinked_parent_with_client_workspaces(
    tmp_path,
):
    import os
    import subprocess

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    v_start = container.index("validate_workspace_mount() {")
    v_end = container.index("\n}\n", v_start) + 3
    validate_mount = container[v_start:v_end]
    site = tmp_path / "homes" / "site"
    workspace_root = site / "workspaces"
    workspace_root.mkdir(parents=True)
    outside = tmp_path / "outside"
    leaf = outside / "workspaces"
    leaf.mkdir(parents=True)
    leaf.chmod(0o700)
    workspace_root.joinpath("agents").symlink_to(
        outside, target_is_directory=True
    )
    workspace = workspace_root / "agents" / "workspaces"
    state = tmp_path / "state"
    state.mkdir()
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "WORKSPACE_DIR": str(workspace),
        "WORKSPACE_MODE": "rw",
        "STATE": str(state),
        "HOST_HOME": str(site / "agents" / "workspaces"),
        "STORAGE_ROOT": str(tmp_path / "storage"),
        "WRITABLE_SANDBOX": "",
        "ENVIRONMENT_DIR": "",
        "IMAGE_DIR": "",
        "COMPUTEMCP_BUNDLE_DIR": "",
    }
    script = (
        "set -euo pipefail\n"
        + validate_mount
        + "\nvalidate_workspace_mount\n"
    )
    result = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True
    )
    assert result.returncode != 0
    assert "symlink component" in result.stderr


def test_docs_document_apptainer_fakeroot_headless_identity():
    docs = (BUNDLE_DIR.parents[3] / "docs" / "slurm-managed-queues.md").read_text(
        encoding="utf-8"
    )
    flat_docs = " ".join(docs.split())
    assert "fakeroot user namespace" in flat_docs
    assert "writable sandbox" in flat_docs
    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    assert "--fakeroot" in container


def test_apptainer_headless_run_closes_inherited_lock_descriptors(tmp_path):
    import os
    import subprocess

    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    start = container.index("apptainer_run() {")
    end = container.index("\n}\n", start) + 3
    function = container[start:end]
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fd_log = tmp_path / "fds.txt"
    argv_log = tmp_path / "argv.txt"
    apptainer = fake_bin / "apptainer"
    apptainer.write_text(
        "#!/usr/bin/env bash\n"
        "ls /proc/self/fd > \"$FD_LOG\"\n"
        "printf '%s\\n' \"$*\" > \"$ARGV_LOG\"\n"
        "exit 0\n",
        encoding="utf-8",
    )
    apptainer.chmod(0o755)
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    state = tmp_path / "state"
    state.mkdir()
    script = f"""#!/usr/bin/env bash
set -euo pipefail
exec 7>"{tmp_path}/lock7"
exec 8>"{tmp_path}/lock8"
RUN_MODE=headless
V2_ENV=0
ROOT_MODE=fakeroot
SANDBOX="{sandbox}"
HOST_HOME="{tmp_path}/home"
SSH_USER=ubuntu
WORKSPACE_DIR=""
STATE="{state}"
DATA_START_BIND=()
DATA_DOCKER_MOUNT=()
DATA_MOUNT_PATHS=()
DATA_MOUNT_SOURCES=()
DATA_MOUNT_ACCESS=()
load_run_spec() {{ RUN_ARGV=(/bin/true); RUN_CWD=/home/ubuntu; }}
apptainer_headless_pwd_and_cmd() {{
    APPTAINER_PWD_ARGS=(--pwd "$1")
    APPTAINER_EXEC_CMD=("${{USER_CMD_ENV[@]}}" "${{RUN_ARGV[@]}}")
}}
validate_workspace_mount() {{ :; }}
setup_gpu_args() {{ GPU_ARGS=(); }}
build_gpu_lib_dir_candidates() {{ GPU_LIB_DIR_CANDIDATES=(); }}
build_gpu_bin_dir_candidates() {{ GPU_BIN_DIR_CANDIDATES=(); }}
apptainer_user_cmd_prelude_content() {{
    printf '%s\\n' '#!/bin/sh' 'unset LD_PRELOAD LD_AUDIT FAKEROOTKEY FAKEROOTFUID FAKEROOTFGID FAKEROOTSUID FAKEROOTSGID FAKED_MODE FAKEROOT_FD_BASE COMPUTEMCP_SUDO_FAKEROOT_ACTIVE'
}}
build_run_env_args() {{ RUN_ENV_ARGS=("HOME=/home/ubuntu"); }}
check_sandbox_arch() {{ :; }}
check_sandbox_runtime_contract() {{ :; }}
prepare_data_mount_destinations() {{ :; }}
{function}
apptainer_run
"""
    runner = tmp_path / "runner.sh"
    runner.write_text(script, encoding="utf-8")
    env = {
        "PATH": f"{fake_bin}:/usr/bin:/bin",
        "FD_LOG": str(fd_log),
        "ARGV_LOG": str(argv_log),
    }
    result = subprocess.run(
        ["bash", str(runner)], env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    fds = fd_log.read_text(encoding="utf-8").splitlines()
    assert "7" not in [line.strip() for line in fds if line.strip().isdigit()]
    assert "8" not in [line.strip() for line in fds if line.strip().isdigit()]
    argv = argv_log.read_text(encoding="utf-8")
    assert "/usr/bin/fakeroot" not in argv, argv
    assert "computemcp-run-env" in argv, argv
    assert "unset LD_PRELOAD" in argv, argv
    assert "FAKEROOTKEY" in argv, argv
    assert "FAKED_MODE" in argv, argv
    assert "FAKEROOT_FD_BASE" in argv, argv
    assert "FAKEROOTFUID" in argv, argv
    assert "FAKEROOTFGID" in argv, argv
    assert "FAKEROOTSUID" in argv, argv
    assert "FAKEROOTSGID" in argv, argv
    assert "COMPUTEMCP_SUDO_FAKEROOT_ACTIVE" in argv, argv
    assert "/bin/true" in argv, argv


def test_workspace_bind_destination_prepared_for_docker_and_clean_images():
    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    assert "mkdir -p /run/sshd /computemcp/workspace" in container
    assert '"computemcp/workspace"' in container
    assert "Prepared clean image lacks /computemcp/workspace" in container


def _headless_wrapper_script(tmp_path):
    container = (
        BUNDLE_DIR / "computemcp-container.sh"
    ).read_text(encoding="utf-8")
    wrapper_text = _wrapper_source(container)
    env_file = tmp_path / "run.env"
    heartbeat = tmp_path / "heartbeat"
    lock = tmp_path / "job.lock"
    wrapper_text = wrapper_text.replace(
        "/run/computemcp-run.env", str(env_file)
    ).replace(
        "/run/computemcp-heartbeat", str(heartbeat)
    ).replace(
        "/run/computemcp-job.lock", str(lock)
    )
    wrapper = tmp_path / "computemcp-headless-exec"
    wrapper.write_text(wrapper_text + "\n", encoding="utf-8")
    env_file.write_bytes(b"PATH=/usr/bin:/bin\0")
    return wrapper, env_file, heartbeat, lock


def test_headless_wrapper_stale_heartbeat_terminates_child_even_with_lock_held(
    tmp_path,
):
    import fcntl
    import os
    import subprocess
    import time

    wrapper, env_file, heartbeat, lock = _headless_wrapper_script(tmp_path)
    original_heartbeat = str(int(time.time()) - 30) + "\n"
    heartbeat.write_text(original_heartbeat, encoding="utf-8")
    heartbeat.chmod(0o444)
    lock.write_text("", encoding="utf-8")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        started = time.monotonic()
        result = subprocess.run(
            [
                "bash",
                str(wrapper),
                str(env_file),
                str(tmp_path),
                "/bin/sleep",
                "30",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode == 143, result.stderr
        assert time.monotonic() - started < 12
        assert heartbeat.read_text(encoding="utf-8") == original_heartbeat
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def test_headless_wrapper_fresh_heartbeat_allows_command_completion(tmp_path):
    import fcntl
    import os
    import subprocess
    import time

    wrapper, env_file, heartbeat, lock = _headless_wrapper_script(tmp_path)
    heartbeat.write_text(str(int(time.time())) + "\n", encoding="utf-8")
    heartbeat.chmod(0o444)
    lock.write_text("", encoding="utf-8")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        result = subprocess.run(
            [
                "bash",
                str(wrapper),
                str(env_file),
                str(tmp_path),
                "/bin/sleep",
                "2",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 0, result.stderr
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def test_headless_wrapper_invalid_heartbeat_terminates_child(tmp_path):
    import subprocess

    wrapper, env_file, heartbeat, lock = _headless_wrapper_script(tmp_path)
    heartbeat.write_text("", encoding="utf-8")
    lock.write_text("", encoding="utf-8")
    result = subprocess.run(
        [
            "bash",
            str(wrapper),
            str(env_file),
            str(tmp_path),
            "/bin/sleep",
            "30",
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 143, result.stderr


def test_headless_wrapper_tolerates_transient_empty_heartbeat(tmp_path):
    import subprocess
    import threading
    import time

    wrapper, env_file, heartbeat, lock = _headless_wrapper_script(tmp_path)
    heartbeat.write_text(str(int(time.time())) + "\n", encoding="utf-8")
    lock.write_text("", encoding="utf-8")

    def corrupt_temporarily():
        time.sleep(0.4)
        heartbeat.write_text("", encoding="utf-8")
        time.sleep(0.5)
        heartbeat.write_text("17\n", encoding="utf-8")
        time.sleep(0.5)
        heartbeat.write_text(str(int(time.time())) + "\n", encoding="utf-8")

    thread = threading.Thread(target=corrupt_temporarily)
    thread.start()
    try:
        result = subprocess.run(
            [
                "bash",
                str(wrapper),
                str(env_file),
                str(tmp_path),
                "/bin/sleep",
                "3",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 0, result.stderr
    finally:
        thread.join()


def test_job_sh_headless_heartbeat_initialization_failure_fails_job(tmp_path):
    import subprocess

    env, state, log = _fake_headless_bundle(tmp_path)
    (state / "headless-heartbeat").mkdir()
    result = subprocess.run(
        ["bash", str(BUNDLE_DIR / "computemcp-job.sh")],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    payload = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert payload["exit_code"] == 1
    assert "run" not in (
        log.read_text(encoding="utf-8").split() if log.exists() else []
    )
