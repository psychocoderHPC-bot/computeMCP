<!-- SPDX-FileCopyrightText: René Widera -->

<!-- SPDX-License-Identifier: ISC -->

# Live stack testing

`tests_live/` exercises computeMCP against a real, single-host stack created on
a GitHub-hosted `ubuntu-24.04` runner. Unlike the repository unit, integration
and fake-Slurm suites (which remain offline and fake-tested only), these tests
start the real gateway process, a localhost OpenSSH route, munge, `slurmctld`,
`slurmd`, `slurmdbd` with a local MariaDB accounting database, a single-node
CPU-only Slurm partition (`CPUs=2`, no GRES/GPU), and a real Docker or
Apptainer runtime.

## Workflow

Both CI workflows are active in the final state: `.github/workflows/ci.yml`
runs the full hermetic test matrix on pushes to `main`, pull requests and
`workflow_dispatch` (including the Docker host-identity and live-stack helper
tests listed in its `slurm-shell` job), while
[`.github/workflows/live-stack.yml`](../.github/workflows/live-stack.yml) runs
the real localhost-stack matrix on `pull_request` and `workflow_dispatch` with
a `fail-fast: false` matrix over `runtime: [docker, apptainer]` and
`host_key: [off, secured]` (75-minute timeout). It has `contents: read`
permissions, no repository secrets, and a concurrency group per pull request/ref,
runtime and host-key mode. Each live-stack job:

1. installs the project with `pip install -e ".[test]"`;
2. runs `scripts/ci/live_stack/provision.sh <runtime> <off|secured>`;
3. runs `scripts/ci/live_stack/run.sh <runtime> <off|secured>` (pytest
   `tests_live -m live`);
4. uploads `/tmp/cmcp-live-logs` with `if: always()` (gateway, sshd, munge,
   Slurm, slurmdbd, MariaDB, container, state, accounting summary and pytest
   JUnit/log artifacts);
5. always runs `scripts/ci/live_stack/cleanup.sh`.

Only the runner-local synthetic state under `/tmp/cmcp-live-*` is used. Tokens
are generated per run as SHA-256 hashes in a runtime `tokens.toml`; the
plaintext bearer values are written atomically with mode 0600 to an environment
file and are never logged or committed. The `LiveStack` fixture excludes tokens
from its dataclass repr. `run.sh` runs pytest with stdout/stderr, `--junitxml`
and `--basetemp`/artifact output all under a private unuploaded temp directory
under `LIVE_ROOT`; it redacts that entire tree before moving redacted
`pytest.log`, `pytest.xml` and `pytest-artifacts` into `LIVE_LOGS` and printing
the redacted log. On interrupt, early exit, publication failure or redaction
failure, its EXIT/signal traps delete the raw directory and any pytest outputs
in `LIVE_LOGS`, suppress raw output, and return nonzero (preserving pytest's
exit code when redaction succeeds). Later diagnostics are recursively redacted
before upload, and `provision.sh` removes token variables from the gateway
process environment. The configured
clients include read-only `viewer`, quota/concurrency clients, shared-use
clients, and an explicit `admin = true` `operator` client used only for
authorized operator job cleanup and shared-job cancellation in live tests.

## Host-key modes

Both host-key modes exercise real SSH trust configuration; `host_key_check`
selects the container-hop policy while the localhost route host key remains
pinned by `route_host_key_sha256`:

- `off` is a legitimate operator mode for disposable containers; the managed
  target and the non-Slurm direct target use `host_key_check = "off"`, with no
  queue-environment pin.
- `secured` uses `host_key_check = "on"` with a queue-local environment
  `host_key_sha256` pin on the managed target and
  `host_key_check = "accept-new"` on the non-Slurm direct target. The first
  direct-target container dial probes and TOFU-pins the key back into the
  target table of the generated config; later dials verify that saved pin.

`provision.sh` prebuilds the runtime environment before starting the gateway
and derives the managed container host identity fingerprint from protected
storage under the generated image directory:

- Apptainer builds the shared environment generation and reads the protected
  Dropbear key at `<image-dir>/identity/dropbear_ed25519_host_key`.
- Docker creates an ed25519 OpenSSH host identity at
  `<image-dir>/identity/ssh_host_ed25519_key` (directory `0700`, key `0600`,
  public key `0644`). Job containers bind that directory read-only at
  `/run/computemcp-identity`; the entrypoint stages a root-owned `0600` copy
  for sshd inside the container.

The secured matrix writes the resulting SHA-256 fingerprint into the generated
config's `[targets.live.queues.cpu.environments.ubuntu]` table, so every
managed job verifies the same protected identity rather than a per-start key.

## Provisioned layout

`provision.sh` creates:

- `/tmp/cmcp-live-ssh`: generated ed25519 route host key (pinned in config as
  `route_host_key_sha256`), route client key, container client key, localhost-only
  route `sshd` config and a dedicated `ssh_config` alias `cmcp-live-route`;
  provisioning gives the ephemeral route account a random discarded password
  hash so OpenSSH with `UsePAM no` does not reject the locked GitHub runner
  account, while `PasswordAuthentication` and `KbdInteractiveAuthentication`
  remain disabled and cleanup needs no account restore;
- `/tmp/cmcp-live-slurm`: rendered `slurm.conf`, munge key/pid, Slurm state,
  isolated MariaDB datadir/socket/port (`mariadb/`), and the mode-0600
  `slurmdbd.conf` next to `slurm.conf` (slurmdbd resolves its config from the
  `SLURM_CONF` directory); `slurmdbd` is registered as cluster `cmcp-live`
  with account `live` and an association for the route user, and provisioning
  verifies a real probe job in `sacct` before starting the gateway;
- `/tmp/cmcp-live-storage`, `/tmp/cmcp-live-homes`, `/tmp/cmcp-live-host-home`,
  `/tmp/cmcp-live-bundle`: disjoint canonical config v2 target paths owned by
  the non-root route user (`runner` when available, with Docker group access);
  provisioning pre-creates the target home root, workspace parents and target
  state root under `/tmp/cmcp-live-homes/live` and
  `/tmp/cmcp-live-storage/live` so the first shared/private prepare cannot fail
  on a missing parent;
- `/tmp/cmcp-live-direct-storage`, `/tmp/cmcp-live-direct-homes`,
  `/tmp/cmcp-live-direct-bundle`, `/tmp/cmcp-live-direct-bin`: isolated state,
  persistent shared home, bundle deployment and a symlink-farm tool PATH
  without Slurm commands for the non-Slurm direct target;
- `/tmp/cmcp-live-gateway`: runtime-only config v2, hashed `tokens.toml`,
  durable job state and gateway pid;
- `/tmp/cmcp-live-logs`: gateway/sshd/munge/Slurm/slurmdbd/MariaDB/prebuild/
  container logs, version capture, pytest output and JUnit XML.

The managed target uses `job_transport = "mux"`, the real shipped bundle
(deployed over the route connection), `root_mode = "fakeroot"`, a CPU-only
queue `cpu` with partition `cpu`, site-default account/QoS, `CPUs=2`,
`RealMemory=2048`, `cluster_id = "cmcp-live"`, and `default-cpus = 1` so
one-CPU and two-CPU requests are both valid while three CPUs are rejected by
the node/queue ceiling. Queue-local `root_mode` is emitted only for Apptainer
because config v2 rejects that environment field for Docker; Docker inherits
the target-level `root_mode`.

The non-Slurm direct target `[targets.direct]` shares the same localhost
`cmcp-live-route` alias with its own route pin, storage root, shared home base
and bundle deployment. Its bundle `provision-env` prepends a symlink farm that
omits `sbatch`/`srun`/Slurm tools so the shipped helper takes its direct
(non-Slurm) mode even though the runner also hosts the live Slurm cluster. It
is granted to the `live` and `live2` clients and exercises the persistent
shared-home container path.

The Docker runtime uses a pre-pulled `ubuntu:24.04` image. The Apptainer matrix
installs pinned official v1.6.1 packages (`apptainer` and `apptainer-suid` for
Ubuntu 24.04 amd64) with SHA-256 verification in
`scripts/ci/live_stack/install-apptainer.sh`, verifies the version, and runs a
real `apptainer exec --fakeroot` probe; missing dependencies or unsupported
hosts fail visibly rather than skipping.

## Test coverage

`tests_live/` tests are still collected but are marked skipped by the suite
conftest unless `COMPUTEMCP_LIVE_CI=1`; when live CI is enabled a missing
provisioned stack is a hard failure. `tests_live/test_workflows.py`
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
- terminal cancellation through the API job state (`state = "terminal"`) and
  real `sacct` terminal accounting rows bound to the managed job and scheduler
  id; capacity-sensitive transitions wait for job terminal state instead of
  polling the Slurm node idle;
- shared job creation/reuse/cross-client use and non-admin shared stop denial;
  the admin `operator` client cancels the shared job and cleanup between stages
  waits for terminal job states;
- two concurrent one-CPU private jobs from distinct clients running
  simultaneously on the 2-CPU node, a two-CPU job, the three-CPU rejection and
  the per-client private job quota, with terminal-state cleanup between stages;
- the non-Slurm direct target on the shared route: `target-connect`/exec/stop/
  reconnect via `target-connect`, runtime-specific identity, absence of Slurm
  commands, persistent shared-home file handoff, and host-key mode assertions
  (route pin, secured managed env pin, off-mode absence of container pin,
  secured direct `accept-new` pin written back to config, or off-mode absence
  of direct pin);
- a headless private-job shared-workspace workflow: one job writes a status
  file under `/computemcp/workspace` (`scope = "shared"`, `mode = "rw"`), a
  second job reads and verifies it (`mode = "ro"`), both return bounded logs
  and `result.json` with exit code 0 and terminal `sacct` rows;
- on Apptainer, a bounded fakeroot apt test using the supported `sudo` shim to
  install the tiny `hello` package, verify `/usr/bin/hello`, and run it;
- structured `slurm_audit` log records (allowing global target-null
  pre-resolution denial records and target-bound records for both `live` and
  `direct`) and absence of bearer tokens in logs;
- private job cancellation/stop semantics.

`tests_live/test_mcp_surface.py` runs the real MCP server (`build_server` with
`GatewayClient`) against the live gateway: tool list and closed schemas,
targets/status (including the direct target discovery), preview/test-only,
shared job wait/status/list/diagnose, inspection, exec and file tools
(write/read/upload/base64/download/tar), session tools, and read-only client
denial/isolation with structured not-found errors. It also checks the
`computeMCP-mcp` module CLI help output.

## Local use

The live stack is intended for GitHub Actions because it installs system
packages and starts root daemons with `sudo`. Locally, run the same scripts
from a disposable Ubuntu 24.04 VM or container with passwordless `sudo`, Docker
or Apptainer support, and the project installed in editable mode:

```bash
python3 -m pip install -e ".[test]"
bash scripts/ci/live_stack/provision.sh docker off
bash scripts/ci/live_stack/run.sh docker off
bash scripts/ci/live_stack/cleanup.sh
```

Use `secured` instead of `off` for the pinned host-key mode. For Apptainer,
substitute `apptainer` and expect the pinned packages to be downloaded and
SHA-256 verified. `cleanup.sh` stops the gateway, cancels Slurm jobs, stops
`slurmctld`/`slurmd`/`slurmdbd`/MariaDB/munge/route `sshd`, removes matching
Docker containers/derived images or Apptainer instances, and deletes
`/tmp/cmcp-live-*` state.

Failure modes are fail-visible: provisioning exits non-zero with daemon logs
on any MariaDB/slurmdbd/accounting, Slurm, ssh, Munge, prebuild, host-key or
runtime probe failure, and `run.sh` propagates the pytest exit code after
collecting diagnostics.
