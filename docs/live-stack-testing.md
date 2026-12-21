<!-- SPDX-FileCopyrightText: René Widera -->

<!-- SPDX-License-Identifier: ISC -->

# Live stack testing

`tests_live/` exercises computeMCP against a real, single-host stack created on
a GitHub-hosted `ubuntu-24.04` runner. Unlike the repository unit, integration
and fake-Slurm suites (which remain offline and fake-tested only), these tests
start the real gateway process, a localhost OpenSSH route, munge, `slurmctld`,
`slurmd`, a single-node CPU-only Slurm partition (`CPUs=2`, no GRES/GPU), and a
real Docker or Apptainer runtime.

## Workflow

[`.github/workflows/live-stack.yml`](../.github/workflows/live-stack.yml) runs
on `pull_request` and `workflow_dispatch` with a matrix of
`runtime: [docker, apptainer]` (`fail-fast: false`, 60-minute timeout). It has
`contents: read` permissions, no repository secrets, and a concurrency group
per pull request/ref and runtime. Each job:

1. installs the project with `pip install -e ".[test]"`;
2. runs `scripts/ci/live_stack/provision.sh <runtime>`;
3. runs `scripts/ci/live_stack/run.sh <runtime>` (pytest `tests_live -m live`);
4. uploads `/tmp/cmcp-live-logs` with `if: always()` (gateway, sshd, munge,
   Slurm, container, state and pytest JUnit/log artifacts);
5. always runs `scripts/ci/live_stack/cleanup.sh`.

Only the runner-local synthetic state under `/tmp/cmcp-live-*` is used. Tokens
are generated per run as SHA-256 hashes in a runtime `tokens.toml`; the
plaintext bearer values are written only to a mode-0600 environment file and
are never logged or committed. The configured clients include read-only
`viewer`, quota/concurrency clients, shared-use clients, and an explicit
`admin = true` `operator` client used only for authorized operator job cleanup
and shared-job cancellation in live tests.

## Provisioned layout

`provision.sh` creates:

- `/tmp/cmcp-live-ssh`: generated ed25519 route host key (pinned in config as
  `route_host_key_sha256`), route client key, container client key, localhost-only
  route `sshd` config and a dedicated `ssh_config` alias `cmcp-live-route`;
  provisioning gives the ephemeral route account a random discarded password
  hash so OpenSSH with `UsePAM no` does not reject the locked GitHub runner
  account, while `PasswordAuthentication` and `KbdInteractiveAuthentication`
  remain disabled and cleanup needs no account restore;
- `/tmp/cmcp-live-slurm`: rendered `slurm.conf`, munge key/pid and Slurm state;
- `/tmp/cmcp-live-storage`, `/tmp/cmcp-live-homes`, `/tmp/cmcp-live-host-home`,
  `/tmp/cmcp-live-bundle`: disjoint canonical config v2 target paths owned by
  the non-root route user (`runner` when available, with Docker group access);
  provisioning pre-creates the target home root and workspace parents under
  `/tmp/cmcp-live-homes/live` so the first shared-job prepare cannot fail on a
  missing workspace root before any container prepare creates its home;
- `/tmp/cmcp-live-gateway`: runtime-only config v2, hashed `tokens.toml`,
  durable job state and gateway pid;
- `/tmp/cmcp-live-logs`: gateway/sshd/munge/Slurm/container logs, version
  capture, pytest output and JUnit XML.

The generated target uses `job_transport = "mux"`, the real shipped bundle
(deployed over the route connection), `root_mode = "fakeroot"`, a CPU-only
queue `cpu` with partition `cpu`, site-default account/QoS, `CPUs=2`,
`RealMemory=2048`, and `default-cpus = 1` so one-CPU and two-CPU requests are
both valid while three CPUs are rejected by the node/queue ceiling. Queue-local
`root_mode` is emitted only for Apptainer because config v2 rejects that
environment field for Docker; Docker inherits the target-level `root_mode`.
Slurm accounting is intentionally disabled (`accounting_storage/none`) with no
`slurmdbd`, so the target deliberately omits `cluster_id` (avoiding
`--clusters` queries that open accounting storage) while `slurm.conf` keeps
`ClusterName=cmcp-live`; tests never depend on `sacct` terminal rows and
verify that accounting inspection fails closed as unavailable.

The Docker runtime uses a pre-pulled `ubuntu:24.04` image. The Apptainer matrix
installs pinned official v1.6.1 packages (`apptainer` and `apptainer-suid` for
Ubuntu 24.04 amd64) with SHA-256 verification in
`scripts/ci/live_stack/install-apptainer.sh`, verifies the version, and runs a
real `apptainer exec --fakeroot` probe; missing dependencies or unsupported
hosts fail visibly rather than skipping.

## Test coverage

`tests_live/` skips collection unless `COMPUTEMCP_LIVE_CI=1`; when live CI is
enabled a missing provisioned stack is a hard failure. `tests_live/test_workflows.py`
drives the public HTTP API and asserts:

- health/auth/target open and idempotent route open, helper capabilities and
  `environment_support`;
- private job preview (1/2 CPU valid, 3 CPU and GPU rejected), submit, replay
  and request-id conflict, wait/status, idempotent and frozen settings;
- real runtime-specific container identity/runtime from exec: Apptainer
  root-mapped fakeroot logs in and executes as root/UID 0 with the Apptainer
  runtime contract; Docker runs as non-root `ubuntu` with the Docker entrypoint;
  both are Ubuntu 24.04, plus env/cwd/stdin handling;
- file mkdir/write/read/stat/list/chmod/rename/remove/upload/upload-tar and
  streaming download;
- PTY session create/write/read/resize/close;
- detach and automatic reattach via the next exec with the same scheduler id;
- Slurm inspection `partitions`/`jobs`/`diagnose`/`accounting`, owned-job
  diagnose, and real `sbatch --test-only` validation;
- shared job creation/reuse/cross-client use and non-admin shared stop denial;
  the admin `operator` client cancels the shared job and tests wait for the
  2-CPU Slurm node to become idle before scheduling capacity-sensitive jobs;
- two concurrent one-CPU private jobs from distinct clients running
  simultaneously on the 2-CPU node, a two-CPU job, the three-CPU rejection and
  the per-client private job quota, with admin cleanup between stages;
- structured `slurm_audit` log records (allowing global target-null
  pre-resolution denial records) and absence of bearer tokens in logs;
- private job cancellation/stop semantics.

`tests_live/test_mcp_surface.py` runs the real MCP server (`build_server` with
`GatewayClient`) against the live gateway: tool list and closed schemas,
targets/status, preview/test-only, shared job wait/status/list/diagnose,
inspection, exec and file tools (write/read/upload/base64/download/tar),
session tools, and read-only client denial/isolation. It also checks the
`computeMCP-mcp` module CLI help output.

## Local use

The live stack is intended for GitHub Actions because it installs system
packages and starts root daemons with `sudo`. Locally, run the same scripts
from a disposable Ubuntu 24.04 VM or container with passwordless `sudo`, Docker
or Apptainer support, and the project installed in editable mode:

```bash
python3 -m pip install -e ".[test]"
bash scripts/ci/live_stack/provision.sh docker
bash scripts/ci/live_stack/run.sh docker
bash scripts/ci/live_stack/cleanup.sh
```

For Apptainer, substitute `apptainer` and expect the pinned packages to be
downloaded and SHA-256 verified. `cleanup.sh` stops the gateway, cancels Slurm
jobs, stops `slurmctld`/`slurmd`/munge/route `sshd`, removes matching Docker
containers/derived images or Apptainer instances, and deletes
`/tmp/cmcp-live-*` state.

Failure modes are fail-visible: provisioning exits non-zero with daemon logs
on any Slurm, ssh, Munge or runtime probe failure, and `run.sh` propagates the
pytest exit code after collecting diagnostics.
