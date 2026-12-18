# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""TST-1: one combined Gateway HTTP + real mux + real ops helper test.

This integration test drives real Gateway HTTP routes through the real
bundled ``computemcp-mux.py`` subprocess and the real bundled
``computemcp-slurm-ops.py`` helper against the stateful FakeSlurm scheduler.
It covers:

* a slow (>15 s) login ``prepare`` during SUBMIT proving JOB-5 timeout
  propagation end-to-end (gateway provision_timeout -> mux -> helper);
* real-shaped squeue/sinfo rows (partition list, pipe in job name,
  node-state suffixes, parenthesized GRES, one malformed row among good
  rows) through the typed helper and gateway projections;
* managed binding OBSERVE/ATTACH through the real stack;
* managed binding recovery after a simulated crash between scheduler accept
  and durable id persistence, with no duplicate submission.

No live cluster, SSH login or captured real-site output is used.
"""

from __future__ import annotations

import asyncio
import contextlib
import getpass
import json
import os
import shlex
import shutil
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import i1_helpers as H
from compute_mcp import jobs as jobcore
from compute_mcp.bundle import (
    InspectFilters,
    InspectRequest,
    SlurmOpsTransport,
)
from compute_mcp.config import load_config
from compute_mcp.gateway import Gateway
from compute_mcp.ssh_backend import MuxLimits, RouteMuxTransport

SLOW_PREPARE_SECONDS = 17.0
PROVISION_TIMEOUT_SECONDS = 20.0


class _LocalMuxProcess:
    def __init__(self, proc, on_close):
        self._proc = proc
        self._on_close = on_close
        self._released = False
        self.stdin = proc.stdin
        self.stdout = proc.stdout
        self.stderr = proc.stderr
        self.exit_status = None

    @property
    def returncode(self):
        return self._proc.returncode

    def _release(self):
        if not self._released:
            self._released = True
            self._on_close()

    def close(self):
        with contextlib.suppress(Exception):
            self._proc.stdin.close()

    async def wait_closed(self):
        try:
            await asyncio.wait_for(self._proc.wait(), 4.5)
        except asyncio.TimeoutError:
            self._proc.kill()
            await self._proc.wait()
        self.exit_status = self._proc.returncode
        self._release()


class _LocalMuxConnection:
    """AsyncSSH-like single channel host that spawns the real mux helper."""

    def __init__(self, *, env):
        self.env = env
        self._channels = {}
        self.closed = False
        self.commands: list[str] = []
        self.sessions_opened = 0
        self.active_sessions = 0

    def is_closed(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True

    def _release_session(self) -> None:
        self.active_sessions = max(0, self.active_sessions - 1)

    async def create_process(self, command, **kwargs):
        self.sessions_opened += 1
        self.active_sessions += 1
        self.commands.append(command)
        argv = shlex.split(command)
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.env,
        )
        return _LocalMuxProcess(proc, self._release_session)


def _slow_bundle(tmp_path: Path) -> Path:
    """Copy the real bundle; only the login stage stub sleeps once on prepare."""
    dest = tmp_path / "real-mux-bundle"
    shutil.copytree(H.BUNDLE_DIR, dest)
    log = str(tmp_path / "provision.log")
    stub = dest / "computemcp-provision.sh"
    stub.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
ACTION="${1:-}"; JOB_ID="${2:-}"
LOG=__LOG__
{
  printf 'ACTION %s\\n' "$ACTION"
  printf 'JOB_ID %s\\n' "$JOB_ID"
  printf -- '--\\n'
} >> "$LOG"
if [ "$ACTION" = prepare ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"; SYSTEM="${COMPUTEMCP_SYSTEM:?}"
  mkdir -p "$STATE"; chmod 700 "$STATE"
  if [ ! -f "$STATE/.slow_prepare_done" ]; then
    sleep __SLEEP__
    : > "$STATE/.slow_prepare_done"
  fi
  SETTINGS="$STATE/srun-$SYSTEM.settings"
  {
    printf '# computeMCP per-job settings for job %s (slurm none)\\n' "$JOB_ID"
    printf 'export COMPUTEMCP_JOB_ID=%q\\n' "$JOB_ID"
    printf 'export COMPUTEMCP_STATE_DIR=%q\\n' "$STATE"
  } > "$SETTINGS.tmp"
  chmod 600 "$SETTINGS.tmp"
  mv -- "$SETTINGS.tmp" "$SETTINGS"
elif [ "$ACTION" = attach ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"
  printf '127.0.0.1\\n' > "$STATE/ready"
  printf '43210\\n' > "$STATE/container.port"
  printf 'ENDPOINT 127.0.0.1:43210\\n'
elif [ "$ACTION" = detach ]; then
  :
else
  exit 2
fi
exit 0
""".replace("__LOG__", repr(log)).replace(
            "__SLEEP__", str(SLOW_PREPARE_SECONDS)
        ),
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return dest


async def _setup(root: Path, fake_slurm):
    root.mkdir(parents=True, exist_ok=True)
    H.default_fake_slurm_partitions(fake_slurm)
    tools_dir = H.make_clean_tools(root / "tools", fake_slurm)
    bundle_dir = _slow_bundle(root)
    raw = H.managed_raw(root / "storage")
    raw["clients"]["A"]["job_limits"]["rosi"] = 8
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 8
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 100
    raw["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 50
    target = raw["targets"]["rosi"]
    target["user"] = getpass.getuser()
    target["cluster_id"] = "testcluster"
    target["bundle"]["deploy-dir"] = str(bundle_dir)
    target["job_transport"] = "mux"
    target["provision_timeout"] = PROVISION_TIMEOUT_SECONDS
    config_path = root / "config.toml"
    H.write_config(config_path, raw)
    cfg = load_config(config_path)

    child_env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools_dir),
    }
    connection = _LocalMuxConnection(env=child_env)
    route_mux = RouteMuxTransport(
        connection,
        (sys.executable, str(bundle_dir / "computemcp-mux.py")),
        limits=MuxLimits(handshake_timeout=10.0),
    )
    assert await route_mux.start() == 3
    transport = SlurmOpsTransport(
        cfg.targets["rosi"],
        mux=route_mux,
        deploy_dir=str(bundle_dir),
    )

    def make_gateway():
        gw = Gateway(
            cfg,
            state_root=root / "state",
            slurm_transport=transport,
            job_poll_interval=3600.0,
            job_poll_steady_interval=3600.0,
        )

        async def opener(target_cfg, route, factor=None, generation=0):
            return H.ManagedTunnel(
                mux=route_mux, route=route, deploy_dir=str(bundle_dir)
            )

        gw.route_opener = opener
        return gw

    gw = make_gateway()
    await gw.open_target("rosi")
    gw._job_last_cycle = gw._job_clock() + 10**6
    return SimpleNamespace(
        cfg=cfg,
        raw=raw,
        gw=gw,
        make_gateway=make_gateway,
        root=root,
        bundle_dir=bundle_dir,
        tools_dir=tools_dir,
        connection=connection,
        route_mux=route_mux,
    )


def _squeue_row(
    sid, state, partition, job_name, user, comment, *, nodelist, start="N/A"
):
    return (
        f"{sid}\x1f{state}\x1f{partition}\x1f{job_name}\x1f{user}\x1f"
        f"1\x1f1\x1f0:05\x1fNone\x1f{nodelist}\x1f{start}\x1f{comment}"
    )


async def test_combined_gateway_mux_helper_slow_prepare_real_rows_and_recovery(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    env = await _setup(tmp_path / "env", fake_slurm)
    gw2 = None
    try:
        async with H.running_client(env.gw) as client:
            # 1) Slow prepare (>15 s) through HTTP -> gateway -> real mux ->
            # real ops helper -> provision stub.  With provision_timeout=20 the
            # helper allows 17 s and the mux allows timeout_s+5=25 s; the old
            # fixed 15 s mux timeout would have failed this request.
            started = time.monotonic()
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "request_id": "tst1-slow-submit"},
            )
            elapsed = time.monotonic() - started
            assert resp.status == 200, await resp.text()
            assert elapsed >= SLOW_PREPARE_SECONDS - 0.5, elapsed
            job = await resp.json()
            record = env.gw.job_store.load_record(job["job_id"])
            assert record.slurm_job_id is not None
            assert record.charged is True
            assert len(fake_slurm.records("sbatch")) == 1

            # 2) Real-shaped sinfo rows: node-state suffixes and parenthesized
            # GRES with comma inside must project cleanly through the real
            # helper and gateway partitions route.
            fake_slurm.set_command_behavior(
                "sinfo",
                mode="raw",
                stdout=(
                    "gpu-node1|gpu-debug|up|00:30:00|1|idle%|96|256000|"
                    "gpu:a100:4(S:0,2)|gpu\n"
                    "gpu-node2|gpu-debug|up|00:30:00|1|mixed@|96|256000|"
                    "gpu:a100:4(S:0,2)|gpu\n"
                    "gpu-node3|gpu|up|08:00:00|1|idle|96|256000|"
                    "gpu:a100:4(S:0,2)|gpu\n"
                ),
                stderr="",
                exit_code=0,
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            rows = {row["partition"]: row for row in page["rows"]}
            assert set(rows) == {"gpu-debug", "gpu"}
            debug = rows["gpu-debug"]
            assert debug["total_nodes"] == 2
            assert debug["unavailable_nodes"] == 2
            shape = debug["node_shapes"][0]
            assert shape["count"] == 2
            assert shape["gpus"] == [{"type": "a100", "count": 4}]
            assert rows["gpu"]["total_nodes"] == 1

            # 3) Real-shaped squeue rows with managed binding, good ordinary
            # rows (partition list gpu,cpu, pipe in name), and one malformed
            # row among good rows.  The malformed row must not break the page
            # or the managed projection.
            user = getpass.getuser()
            managed_line = _squeue_row(
                record.slurm_job_id,
                "RUNNING",
                record.partition,
                f"computemcp-{record.job_id}",
                user,
                record.correlation_token,
                nodelist="gpu[01-02]",
                start="2026-12-18T12:00:00",
            )
            good_ordinary = _squeue_row(
                "20001",
                "PENDING",
                "gpu,cpu",
                "name|with|pipes",
                user,
                "comment|with|pipes",
                nodelist="",
                start="2026-12-18T12:00:00",
            )
            malformed = (
                "29999\x1fRUNNING\x1fbad partition\x1fbroken\x1f"
                f"{user}\x1f1\x1f1\x1f0:00\x1fNone\x1f\x1fN/A\x1f\n"
            )
            fake_slurm.set_command_behavior(
                "squeue",
                mode="raw",
                stdout="\n".join(
                    [managed_line, good_ordinary, malformed.rstrip("\n")]
                )
                + "\n",
                stderr="",
                exit_code=0,
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "jobs"},
            )
            assert resp.status == 200, await resp.text()
            jobs_page = await resp.json()
            assert jobs_page["unavailable"] is False
            by_job = {
                row["managed_job_id"]: row for row in jobs_page["rows"]
            }
            assert list(by_job) == [record.job_id]
            projected = by_job[record.job_id]
            assert projected["scheduler_id"] == record.slurm_job_id
            assert projected["nodelist"] == "gpu[01-02]"
            dumped = json.dumps(jobs_page)
            assert record.correlation_token not in dumped
            assert "name|with|pipes" not in dumped

            # Also assert the real helper's own typed rows through the real
            # mux stream: both good ordinary rows must be parsed (v4 unit
            # separator, partition list, pipe in name) while only the
            # malformed row is skipped with a bounded warning.
            raw_inspect = await env.gw._slurm_transport().inspect(
                env.cfg.targets["rosi"],
                InspectRequest(
                    request_id="tst1-raw-jobs",
                    op="INSPECT",
                    kind="jobs",
                    filters=InspectFilters(),
                    timeout_s=10,
                    max_output_bytes=262144,
                ),
            )
            assert raw_inspect.status == "ok", raw_inspect
            raw_by_sid = {
                row["scheduler_id"]: row for row in raw_inspect.records
            }
            assert set(raw_by_sid) == {record.slurm_job_id, "20001"}
            assert raw_by_sid["20001"]["partition"] == "gpu,cpu"
            assert raw_by_sid["20001"]["job_name"] == "name|with|pipes"
            assert raw_by_sid["20001"]["comment"] == "comment|with|pipes"
            assert raw_inspect.warnings == (
                "skipped_malformed_squeue_row_3",
            )
            fake_slurm.clear_command_behavior("sinfo")
            fake_slurm.clear_command_behavior("squeue")

            # 4) Managed binding attachment through real mux/helper: the
            # FakeSlurm job advances to RUNNING; gateway polls OBSERVE/ATTACH.
            set_state = fake_slurm.run(
                "slurmctl", "set-state", record.slurm_job_id, "RUNNING"
            )
            assert set_state.returncode == 0, set_state.stderr
            await env.gw.poll_jobs_once()
            ready = env.gw.job_store.load_record(record.job_id)
            assert ready.state == jobcore.READY
            assert ready.charged is True
            assert ready.node == "127.0.0.1"
            assert ready.relay_endpoint == "127.0.0.1:43210"
            assert ready.container_endpoint.endswith(":43210")

            # 5) Binding recovery after a simulated crash between helper
            # accept and durable id persistence.  The fresh gateway recovers
            # the scheduler id by canonical name/comment from FakeSlurm with
            # no second sbatch.
            def crash_after_accept(name, record):
                if name == "after_submit_accept":
                    raise RuntimeError("simulated crash after accept")

            env.gw.jobs._phase_hook = crash_after_accept
            crashed_resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "request_id": "tst1-recover-crash"},
            )
            assert crashed_resp.status >= 500, (
                crashed_resp.status,
                await crashed_resp.text(),
            )
            env.gw.jobs._phase_hook = None
            crashed = next(
                rec
                for rec in env.gw.job_store.scan()
                if rec.request_id == "tst1-recover-crash"
            )
            assert crashed.slurm_job_id is None
            assert crashed.charged is True
            fake_state = fake_slurm.read_state()["jobs"]
            recovered_sid, scheduler_job = next(
                (sid, job)
                for sid, job in fake_state.items()
                if job.get("name") == f"computemcp-{crashed.job_id}"
            )
            assert scheduler_job["comment"] == crashed.correlation_token
            assert fake_slurm.real_submissions == 2

        await env.gw.stop()
        gw2 = env.make_gateway()
        await gw2.open_target("rosi")
        recovered = gw2.job_store.load_record(crashed.job_id)
        assert recovered.slurm_job_id == recovered_sid
        assert recovered.state == jobcore.PENDING
        assert recovered.charged is True
        assert recovered.uncertainty_code is None
        assert fake_slurm.real_submissions == 2
        squeue_records = fake_slurm.records("squeue")
        assert any(
            "%i\x1f%T\x1f%P\x1f%j\x1f%u\x1f%k" in " ".join(rec.argv)
            for rec in squeue_records
        ), [rec.argv for rec in squeue_records]
    finally:
        if gw2 is not None:
            with contextlib.suppress(Exception):
                await gw2.stop()
        with contextlib.suppress(Exception):
            await env.gw.stop()
        with contextlib.suppress(Exception):
            await env.route_mux.close()
