<!-- SPDX-FileCopyrightText: René Widera -->

<!-- SPDX-License-Identifier: ISC -->

# Live stack testing

The live tests answer a question the offline tests cannot: can computeMCP
connect over SSH, submit a job to Slurm and run it in a real container?
Each GitHub Actions runner hosts the gateway, SSH server, scheduler,
accounting database and container runtime on **one machine**. The partition
has two CPUs and no GPUs. A pass does not verify multi-node execution,
GPU access or a site's scheduler policies.

- **Investigating a failure?** Find the runtime and [host-key mode](#host-key-modes)
  in the failed job's name. Download the matching
  `live-stack-logs-<runtime>-<mode>` artifact (retained for seven days).
  Check `pytest.log` for test failures or the service logs if provisioning
  failed before pytest started.
- **Checking scope?** See [test coverage](#test-coverage) and
  [data-directory tests](#data-directory-grant-and-mount-coverage).
- **Reproducing locally?** Read [local use](#local-use) first. The scripts
  install system packages and start daemons with root privileges.

## Workflow

[Regular CI](../.github/workflows/ci.yml) runs offline on pushes to `main`,
pull requests and manual dispatch. The live-stack helper tests in that
workflow do not start a cluster.

[Live stack CI](../.github/workflows/live-stack.yml) runs on pull requests
and manual dispatch. It tests six combinations: Docker, Podman and Apptainer,
each with `off` and `secured` host-key modes. Each job has a 90-minute timeout.
A failure does not cancel other combinations (`fail-fast: false`). A newer run
for the same pull request or ref cancels the previous job for that combination.
The workflow has `contents: read` permissions and uses no repository secrets.

Each job uses a GitHub-hosted `ubuntu-24.04` runner and:

1. installs the editable test extra with `python -m pip install --disable-pip-version-check "setuptools>=68" wheel -e ".[test]"` on Python 3.12;
2. runs `scripts/ci/live_stack/provision.sh <runtime> <off|secured>`;
3. runs `scripts/ci/live_stack/run.sh <runtime> <off|secured>` (pytest
   `tests_live -m live`);
4. uploads `/tmp/cmcp-live-logs` with `if: always()` (gateway, sshd, munge,
   Slurm, slurmdbd, MariaDB, container, state, accounting summary and pytest
   JUnit/log artifacts);
5. always runs `scripts/ci/live_stack/cleanup.sh`.

Provisioning starts OpenSSH, Munge, `slurmctld`, `slurmd`, and `slurmdbd`
with a local MariaDB database. The CPU-only partition has `CPUs=2` and no GRES.

### Credentials and logs

Each run creates synthetic clients and tokens under `/tmp/cmcp-live-*`.
The clients include a read-only `viewer`, clients for quota, concurrency and
shared-use tests, and an `operator` with `admin = true`. The tests use the
operator only for authorized cleanup and shared-job cancellation.

- **Token storage:** `tokens.toml` contains SHA-256 hashes. Setup writes the
  plaintext tokens atomically to a mode-0600 environment file. The `LiveStack`
  fixture omits tokens from its representation, and `provision.sh` removes
  token variables from the gateway process environment.
- **Test output:** `run.sh` captures stdout, stderr, JUnit XML and pytest
  artifacts in a private directory under `LIVE_ROOT`. The capture helper
  redacts the entire directory before printing the log or publishing
  `pytest.log`, `pytest.xml` and `pytest-artifacts` to `LIVE_LOGS`.
  It never uploads the raw directory.
- **Missing logs:** If capture is interrupted or redaction or publication
  fails, cleanup removes the raw directory and any published pytest outputs.
  The job exits with a nonzero status rather than printing raw output.
  On successful capture, `run.sh` preserves pytest failures and redacts
  diagnostics again before upload.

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
- Docker and Podman create an ed25519 OpenSSH host identity at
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
  container logs, version capture, pytest output and JUnit XML, including
  `state/data-store/` (gateway data state), `state/data-artifacts/` (sanitized
  per-target `data-plan.json`, `data-activation-request.json` and
  `data-activation-decision.json` copies) and fixture metadata (never research
  file contents or tokens);
- `scripts/ci/live_stack/gateway_restart.sh` plus the recorded gateway launch
  command/pidfile allow the live restart test to stop and relaunch the real
  gateway with the same config/state and wait for health;
- `/cmcp-live-data-<run-id>`: one neutral CI-owned fixture tree created by
  `scripts/ci/live_stack/provision.sh` through `tests_live/data_fixtures.py`,
  intentionally outside the route home, workspace trees, computeMCP
  state/storage roots and Apptainer's default `/tmp`/cwd binds so a bind mount
  is the only way the data becomes visible. It contains an RO input directory
  (nested files plus relative, absolute and external symlinks), an RW output
  directory (writable for rw approval/job tests), a foreign-client directory,
  an ungranted sibling, an ordinary
  file, a group-owned group-writable research directory (setgid 2775), a
  research directory under a non-setgid world-writable (0777) ancestor, one
  under a non-setgid group-writable (0775) ancestor, one reached through a
  symlinked ancestor, and a research tree whose parent, final directory and
  file are owned by another uid but accessible to the route account (mode
  0777/0666); it also has a relocated directory with relative/absolute links
  plus a headless script directory. Fixture directories are world-writable
  (0777, files 0666) where read-only mount enforcement is tested so a failed
  write proves the bind mode rather than host UNIX permissions; per-test
  subtrees are created uniquely with the same foreign-owned and permissive
  fixtures and only these fixtures/test-owned jobs are cleaned up.

The managed target `live` uses `job_transport = "mux"`, the real shipped bundle
(deployed over the route connection), `root_mode = "fakeroot"`, a CPU-only
queue `cpu` with partition `cpu`, site-default account/QoS, `CPUs=2`,
`RealMemory=2048`, `cluster_id = "cmcp-live"`, and `default-cpus = 1` so
one-CPU and two-CPU requests are both valid while three CPUs are rejected by
the node/queue ceiling. Queue-local `root_mode` is emitted only for Apptainer
because config v2 rejects that environment field for Docker and Podman; both
inherit the target-level `root_mode`. The live config also defines a second
managed Slurm target `live_direct` on the same route/partition with
`job_transport = "direct"` so the scoped data-mount test proves both direct
and mux helper transports carry mount metadata and `DATA_PROBE`/`DATA_ACTIVATE`;
a `late` client that the shared-job test grants `shared-use` by config edit + reload (to test late audience changes), a `live-private`
preset alias granted to `live2` for alias private-start data coverage, and on
Apptainer an `ubuntu-clean` queue-local environment backed by a prepared clean
SIF built during provisioning (Docker and Podman have no clean-root environment).
On the Apptainer host-key `off` cells, provisioning also renders an
`ubuntu-derived` queue-local environment with `root_mode = "clean"`, no
`clean-image`/`image-digest` and no `host_key_sha256` pin, plus an
`ubuntu-inherited` environment that omits `root_mode` (inheriting the target
`fakeroot` default) and carries no `clean-image`, `image-digest` or
`host_key_sha256` pin. Provisioning deliberately does not prebuild a clean SIF
for either environment: derived clean start never builds, so the first derived
build happens through the gateway prepare path during the live test. Secured
cells omit both because derived clean refuses a queue-local host-key pin;
operator `ubuntu-clean` stays unchanged in both Apptainer cells.

The non-Slurm direct target `[targets.direct]` shares the same localhost
`cmcp-live-route` alias with its own route pin, storage root, shared home base
and bundle deployment. Its bundle `provision-env` prepends a symlink farm that
omits `sbatch`/`srun`/Slurm tools so the shipped helper takes its direct
(non-Slurm) mode even though the runner also hosts the live Slurm cluster. It
is granted to the `live` and `live2` clients and exercises the persistent
shared-home container path.

The Docker and Podman runtimes use a pre-pulled `ubuntu:24.04` image. Podman runs
rootless as the route user; provisioning enables lingering for that user, because
the memory limits of the direct target need its systemd instance. The Apptainer matrix
installs pinned official v1.6.1 packages (`apptainer` and `apptainer-suid` for
Ubuntu 24.04 amd64) with SHA-256 verification in
`scripts/ci/live_stack/install-apptainer.sh`, verifies the version, and runs a
real `apptainer exec --fakeroot` probe; missing dependencies or unsupported
hosts fail visibly rather than skipping. For the clean-container module/MPI
test, Apptainer provisioning also installs `environment-modules`,
`openmpi-bin` and `libopenmpi-dev`, writes a host `openmpi` modulefile fixture
under `/tmp/cmcp-live-stack/modulefiles` with a small `/opt/cmcp-live-openmpi`
wrapper prefix, and installs matching OpenMPI packages plus the wrapper inside
the clean SIF sandbox before building `ubuntu-clean.sif`; `cleanup.sh` removes
the `/opt/cmcp-live-openmpi` prefix.

The GitHub-hosted live-stack runners are CPU-only (no NVIDIA/AMD/Intel GPU
devices). `scripts/ci/live_stack/render_config.py` therefore always emits
`gpus = []` and zero GPU ceilings (`max-total-gpus = 0`,
`max-gpus-per-node = 0`), so the live stack cannot schedule GPU jobs or run a
GPU probe. Hardware-specific GPU scenarios are covered by offline
contract/unit tests in `tests/test_data_runtime.py` and
`tests/test_headless_workspace.py` and must be validated manually in targeted
hardware runs: enable the vendor in the container `gpus` list and queue
environment `gpus`, raise `max-total-gpus` and `max-gpus-per-node`, use a
GPU-enabled clean image with the vendor runtime libraries, and run vendor
tools (`nvidia-smi`, `rocm-smi`, `sycl-ls`) inside an `ubuntu-clean` headless
job.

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
  runtime contract; Docker and Podman run as non-root `ubuntu` with the Docker
  entrypoint; all are Ubuntu 24.04, plus env/cwd/stdin handling;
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
  commands, persistent shared-home file handoff, the configured limits and
  `/dev/shm` size with Docker and Podman, and host-key mode assertions
  (route pin, secured managed env pin, off-mode absence of container pin,
  secured direct `accept-new` pin written back to config, or off-mode absence
  of direct pin);
- `target-disable` on the direct target ends a running command and refuses new
  work; `target-enable` makes it usable again;
- `client-revoke` ends a running command of the client and its token is refused,
  while another client keeps its access;
- a headless private-job shared-workspace workflow: one job writes a status
  file under `/computemcp/workspace` (`scope = "shared"`, `mode = "rw"`), a
  second job reads and verifies it (`mode = "ro"`), both return bounded logs
  and `result.json` with exit code 0 and terminal `sacct` rows;
- read-only headless artifact and full-log retrieval over the completed job:
  `computeMCP_job_artifacts`/`computeMCP_job_artifact_download` and
  `/v1/jobs/{job_id}/artifacts`/`/artifacts/read` return exact small and large
  workspace and data-handle bytes with matching `sha256`, list paths/types and
  respect page/cursor caps, and observe current-bytes mutations (added,
  removed and changed files after completion); `computeMCP_job_logs` paging
  reconstructs stdout/stderr over 32 KiB with nonzero exit and result metadata
  while the legacy tail default stays byte-compatible; traversal, absolute
  paths and symlinks are rejected; foreign/unrecorded/revoked data grants and
  revoked shared-workspace shared-use fail closed; expired/missing state and
  closed-route requests return safe codes; an old deployed manifest denies
  retrieval with `unsupported_capability`; and `job_list`/Slurm ids prove no
  second job or scheduler allocation was created; both MCP stdio tools and HTTP
  routes are exercised in every Docker/Podman/Apptainer × host-key
  `off`/`secured` cell;
- on Apptainer, a bounded fakeroot apt test using the supported `sudo` shim to
  install the tiny `hello` package, verify `/usr/bin/hello`, and run it;
- on Apptainer, a clean-root headless module/MPI test that loads the host
  `environment-modules` `openmpi` fixture, forwards the module-derived env map
  (validated absolute `PATH`, `LD_LIBRARY_PATH`, `LIBRARY_PATH`, `CPATH` and
  `OMPI_*` root/oversubscribe variables; `env` map limits 64 entries, 2048
  characters/value, 8192 characters total) into a headless `ubuntu-clean` job,
  verifies the merged `PATH`/`LD_LIBRARY_PATH` and `/.singularity.d/libs` inside
  the clean container, and runs a two-rank `mpirun` smoke test there. Host
  module trees are not auto-bound; only module-derived environment plus
  binaries/libraries present in the image, workspace or data mounts are used;
- derived clean root mode on the Apptainer host-key `off` cell only
  (`tests_live/test_derived_clean.py`; skipped on Docker/Podman and secured
  cells): discovers `ubuntu-derived` through target status and preview
  (`clean_source = "derived"`, `derived_source_revision`, `writable_concurrency
  = null`, `queue_behavior = parallel`, deployed `derived_clean_v1` capability)
  and asserts no clean SIF exists before the first clean job. A temporary admin
  config reload in the same environment shape (`root_mode = "fakeroot"`, queue
  default pinned to `ubuntu-derived`) runs a real shared fakeroot writer job
  that installs `/opt/derived-marker` in the shared sandbox and stops cleanly;
  each prepare and proven stop writes the mode-0600 `<shared sandbox>.stamp`
  with a 32-hex token and releases the writer marker. After restoring the clean
  derived config, the first private headless clean job builds
  `images/<clean generation>/base.sif` (regular file owned by the run user or
  root from the `apptainer-suid` build, mode 0444, `sha256sum` equal to
  manifest `sif_digest`, manifest
  `clean_source = "derived"`, `derived_source_revision`,
  `source_identity.kind = "derived-sandbox"`, `derived_source` shared-sandbox
  stamp, no `.staging-*` left) and sees the marker. Two concurrent clean jobs
  meet a shared-workspace barrier, both see the marker, write distinct outputs
  and overlap in both workspace event timestamps and gateway job record
  intervals. A second shared writer adds a marker and stops cleanly to bump the
  stamp; the next clean job rebuilds `base.sif` in place with the new stamp
  token and `sif_digest` and sees both markers. Finally the test appends a byte
  to `base.sif` and asserts the next clean submission fails closed in prepare
  (`prepare_failed`) with the tampered digest and manifest unchanged and no
  staging directory created, then restores the original `base.sif`, removes
  test markers/workspace files, cancels test jobs and restores the original
  config. The same live test file also covers the inherited-mode operator
  scenario: `ubuntu-inherited` omits `root_mode` and clean artifact keys, a
  plain preview inherits `fakeroot` (`writable_concurrency = 1`,
  `queue_behavior = serialized`), while a preview and headless job requesting
  `root_mode = "clean"` are accepted as derived clean (`writable_concurrency =
  null`, `queue_behavior = parallel`, `COMPUTEMCP_CLEAN_SOURCE = "derived"`,
  `COMPUTEMCP_ROOT_MODE = "clean"`, `COMPUTEMCP_BUILD_LOCATION = "login"`). A
  shared fakeroot writer seeds its shared sandbox/stamp, the first requested
  clean job builds `base.sif` from that fakeroot generation, and two concurrent
  requested-clean jobs overlap through a workspace barrier after
  materialization. The same live test also asserts that the explicitly
  configured `ubuntu` fakeroot environment accepts request `root_mode="clean"`
  as lock-free derived clean in the Apptainer off cell. A concurrent first-time derived build is intentionally not
  asserted as parallel because the generation lock serializes the initial
  build; the parallel assertion covers lock-free start of the immutable SIF.
- Apptainer fakeroot writable-sandbox lock serialization on one node: one
  lock-holding headless job plus two concurrently submitted same-client
  headless jobs all return exit code 0 without exiting 75, log wait/acquire
  evidence, and record non-overlapping start/end events in the shared
  workspace. The live stack runs one host; node-local `flock` behavior needs a
  multi-node site check (same-key writers on different nodes are not excluded
  on a filesystem where `flock` does not coordinate nodes);
- prepared-sandbox reader reuse: after a writer prepare job installs into the
  persistent writable sandbox, two concurrent `prepared_sandbox: true` readers
  overlap, write rootfs probe files that are discarded and invisible to each
  other and to the host sandbox, keep the sandbox tree unchanged, log no lock
  wait/acquire and no exit 75, fail a 128 MiB rootfs write with ENOSPC (not
  EROFS), remove their markers, and report `writable_concurrency: null`,
  `queue_behavior: parallel` with `active_writers == 0`. Gateway admission
  refuses reader/writer conflicts in both directions with 409 `sandbox_busy`,
  and host-created `<sandbox>.writer`/`<sandbox>.readers/<job_id>` markers
  block the opposite role with exit 75;
- preview and usage writer reporting across runtimes: Apptainer fakeroot
  reports `writable_concurrency = 1` and `queue_behavior = serialized`,
  Docker/Podman, Apptainer clean root mode and `prepared_sandbox` readers
  report `null`/`parallel`, and active/queued writer counts become non-zero
  while a lock-holding job runs;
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

## Data-directory grant and mount coverage

`tests_live/test_data_access.py` (`pytest.mark.live`) exercises the real
gateway, real Slurm submission, real Docker/Podman/Apptainer mounts and SSH/SFTP
using `LiveStack`, `LiveHttp`, the operator/client fixtures, the
`data_tree` per-test fixture, the production request/approval flow (never
hand-written state) and the fixture tree above. On Apptainer it also writes
residue into the persistent writable fakeroot sandbox at a data-mount
destination, then verifies an approved rw job quarantines the residue under
the sandbox parent's `data-mount-quarantine` with a 0600 manifest and
preserved payload while mounting and writing real host data.
`tests_live/live_helpers.py` adds real `compute_mcp.control` subprocess helpers (`run_gatewayctl`,
`gatewayctl_ok`, `gatewayctl_error`), `restart_gateway`, `/proc/self/mountinfo`
parsers and job data-mount projection helpers. `tests_live/test_mcp_surface.py`
also adds the stdio MCP flow for the seven data tools and `data_handles`, and
real `computeMCP-gatewayctl` subprocess checks cover the CLI so HTTP-only
success is insufficient. A
missing required helper capability or runtime feature fails required CI rather
than skipping; `tests_live/conftest.py` retains
`COMPUTEMCP_LIVE_CI=1` fail-visible prerequisites.

Required live scenarios (all six Docker/Podman/Apptainer × off/secured matrix cells,
plus a scoped direct job-transport variant so both direct and mux helper
transports carry mount metadata and `DATA_PROBE`/`DATA_ACTIVATE`, and clean
root-mode coverage where the provisioned environment supports it):

| Scenario | Assertions |
|---|---|
| Request → CLI approval → MCP discovery | Agent requests `ro`; pending lists show reason/path/client; bare approve inherits `ro`; returned handle/grant persist across restart; another client cannot see them; filters include approved history separately from active grants. |
| Permission override | Agent requests `rw`; operator approves `ro`; effective mode and actual mount are `ro`. A separate explicit `rw` grant enables writing without changing host permissions. |
| Explicit private selection | One job gets only input; another gets input+output; empty/omitted selection gets neither. Ungranted sibling and unselected approved directory are inaccessible through native or alternative paths. |
| Actual RO/RW | Input read succeeds; create/append/rename/unlink on the `ro` mount fail with a real read-only bind even under container fakeroot where supported; output write persists to host and is visible in a second selected job. Inspect `/proc/self/mountinfo` or equivalent mount metadata in addition to functional I/O. |
| Real symlinks and relocation | Relative internal link works; same-native-path absolute link works; unmounted external target is inaccessible; relocated `--mount-at` destination and relative/absolute link behavior are documented and tested. |
| Permissive and foreign-owned sources | Real approval, proactive grant, and a data-mounted job accept final directories owned by another user and sources under non-setgid group/world-writable or symlinked ancestors (canonical path stored and mounted); readable-but-not-writable final directories accept `ro` while `rw` requires actual write access; rw write/persistence works; ownership alone never restricts access. |
| Conflict and failure | File source, managed-home/system/workspace collision, unsafe path/delimiter, protected path and unknown/foreign handle are rejected before submission; missing source at runtime startup fails without creating an empty host directory; unreadable/noncanonical final sources and nested mountpoints fail closed while permissive/foreign-owned/symlinked ancestors are accepted. |
| Headless | Real headless command reads input, writes output, runs with `cwd` under a selected output mount destination, returns correct logs/exit status and writes no SSH endpoint requirement; coexist with existing workspace selection. |
| Headless retrieval | Completed headless job artifacts from recorded workspace and selected data handle list/download with exact current bytes and `sha256`, including large files and mutations after completion; list/cursor pagination; traversal/absolute/symlink rejection; logs over 32 KiB reconstructed by raw-offset paging with nonzero exit/result; MCP stdio list/download/log paging; foreign-client 404, unrecorded mount, revoked grants and shared-workspace revocation fail closed; expired/missing state and closed route return safe codes; old manifest capability gate; no second job allocation; runs on the provisioned `live` target in each Docker/Podman/Apptainer × host-key `off`/`secured` stack cell (all six cells). This scenario does not send an administrator token or exercise a direct-transport target; owner-only administrator-bypass denial is covered by the offline unit suite. |
| Shared | Grant the same input to all eligible shared clients; start via MCP and reuse via CLI with identical handles; empty/different selection conflicts; missing grant and later policy audience change deny access, including jobless operations; per-client attach ledger is enforced. |
| Cancellation and revocation | Cancel pending request; deny another; revoke approved grant; approved request remains historical; new submits fail. Running private job retains its frozen mount until explicit cancellation, with affected queued/in-flight/running IDs reported; shared revocation closes affected gateway sessions and reports running-process caveat. |
| Queued revocation | Hold/saturate a real Slurm job, revoke before activation, release capacity; startup is refused and the user marker file is never written. Do not fake this solely by calling a validator. |
| Restart | Restart the real gateway with approved grants and queued/running jobs; discover the same handles, preserve the same frozen selection with no duplicate `sbatch`; reattach the existing container without adding mounts. |
| CLI/MCP parity | Invoke actual `computeMCP-gatewayctl` repeatable `--data-handle` flags and MCP stdio tools; compare preview/start metadata and observed filesystem behavior; exercise both private/shared start kinds, both dry-run paths and preset-alias private start. |
| Apptainer sandbox quarantine | Apptainer only: write non-empty residue into the persistent writable fakeroot sandbox destination with a no-data headless job, then run an approved rw data job at that path; assert success, rw mountinfo, host sentinel and initial data, `q-*` quarantine directory under the sandbox parent with 0600 `manifest.json` and preserved payload content/inode/mode/mtime, structured `destination_quarantined` warning in logs, and cleanup. |
| Fresh destination and quiescence | All six Docker/Podman/Apptainer × off/secured cells: a private headless rw job whose destination parents are proven absent inside the container image creates and writes through the mount; a sibling job selecting the same handle is submitted and stopped while a mounted-path barrier holds the live job (Docker/Podman run both concurrently; Apptainer fakeroot serializes B at the writable-sandbox flock before prepare, so that gateway test is barrier/stop smoke there), and the destination directory and final host file survive with no `mount_verify_unavailable`; any verifier failure names `errno=`, `dest=`, `parent_state=` and `mount_matches=`. On the two Apptainer × off/secured cells a helper-level test drives the deployed `computemcp-container.sh` run/prepare path on a fixture sandbox, publishes foreign-host owner A and sibling B references, holds A's destination open and the writable-sandbox lock, then runs the real deployed `stop` cleanup with B's token and asserts the destination, A's owner reference and tracking sidecar survive with no `mount_verify_unavailable` (this fails on the pre-fix parent); the deployed-helper diagnostic guard matches the exact cannot-stat-destination line. Docker/Podman have no destination tracking sidecar. |
| Writable-sandbox lock serialization | Apptainer fakeroot only, single host: one lock-holding headless job plus two concurrently submitted same-client headless jobs finish with exit code 0 (no exit 75), at least one log records waiting and acquiring the writable-sandbox lock, and shared-workspace start/end events are non-overlapping. Node-local `flock` behavior across compute nodes needs a multi-node site check. |
| Prepared-sandbox readers | Apptainer fakeroot only: a writer prepare job installs into the persistent writable sandbox, two concurrent `prepared_sandbox: true` readers overlap with discarded per-job rootfs writes, unchanged sandbox tree, no lock wait and no exit 75, ENOSPC (not EROFS) for a 128 MiB rootfs write, `writable_concurrency = null`/`queue_behavior = parallel` with `active_writers == 0`, 409 `sandbox_busy` in both admission directions, and marker refusals with exit 75 plus cleanup. |
| Writer counts and preview/usage | All runtimes: private/shared previews and status/preview usage report `writable_concurrency = 1` and `queue_behavior = serialized` for Apptainer fakeroot and `null`/`parallel` for Docker, Podman, Apptainer clean root mode and `prepared_sandbox` readers; while an Apptainer job holds the lock, `active_writers >= 1` and `queued_writers >= 1` are reported for target and cpu queue, while readers are excluded from writer counts. |

Approval-time creation of one missing source directory (`DATA_CREATE_SOURCE`,
`data_source_create_v1`) is covered by the offline helper and gateway HTTP
tests (`tests/test_slurm_helper.py`, `tests/test_data_http.py`), not by a live
stack scenario. The live data suite covers the separate runtime missing-source
startup failure path where activation must not recreate an absent directory.

Headless artifact/log retrieval live coverage (`tests_live/test_headless_artifacts.py`)
runs on the provisioned `live` target in each Docker/Podman/Apptainer × host-key
`off`/`secured` stack cell and checks recorded workspace and data-handle exact
bytes/sha256, list/cursor pagination, current-bytes mutations after completion,
>32 KiB stdout/stderr paging and nonzero/result metadata,
traversal/absolute/symlink fixtures, foreign-client 404, unrecorded mount,
revoked-grant/shared-workspace revocation, expired/missing-state and
closed-route safe codes, old deployed manifest capability gating, MCP stdio
list/download/log-paging tools and unchanged `job_list`/Slurm ids. This file
uses only the `live` target and does not exercise a direct-transport target or
an administrator token; owner-only administrator-bypass denial is asserted in
the offline unit suite. Diagnostics in `scripts/ci/live_stack/run.sh` capture
gateway/target state, data activation artifacts and Slurm job logs without
copying artifact bytes or research contents; there is no dedicated
retrieval-metadata capture.

Diagnostics capture activation artifacts (plan/request/decision metadata and
sanitized helper output) without copying research contents or secrets; fixture
and test-owned jobs are cleaned even on assertion failure, and host-side
independent checks verify output persistence and absence of unauthorized
changes. Single-host live CI is not evidence that every external HPC shared
filesystem is available on every node; the mutable-storage threat boundary
(including accepted path replacement through permissive/foreign-owned/symlinked
ancestors) and first-node container launch scope remain documented limitations.

## Local use

The live stack is intended for GitHub Actions because it installs system
packages and starts root daemons with `sudo`. Locally, run the same scripts
from a disposable Ubuntu 24.04 VM or container with passwordless `sudo`, Docker,
Podman or Apptainer support, and the project installed in editable mode:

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
Docker/Podman containers/derived images or Apptainer instances, and deletes
`/tmp/cmcp-live-*` state.

Failure modes are fail-visible: provisioning exits non-zero with daemon logs
on any MariaDB/slurmdbd/accounting, Slurm, ssh, Munge, prebuild, host-key or
runtime probe failure, and `run.sh` propagates the pytest exit code after
collecting diagnostics.
