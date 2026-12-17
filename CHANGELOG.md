# Changelog

All notable changes to computeMCP are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
semantic versioning.

## [Unreleased]

### Added

- Policy-controlled native Slurm extension: named queue profiles under
  `[targets.X.slurm.queues.<alias>]` with partition, explicit account/QoS or
  explicit site-default booleans, complete node/allocation/stage replacement,
  caps and time defaults; aggregate `[resource_pools.<name>]` with partition
  and client narrowing, durable cross-target admission, pool/partition/client
  resource accounting and rolling rate limits.
- Scoped read-only inspection and diagnostics through
  `computeMCP_slurm`, `computeMCP-gatewayctl slurm-inspect` and the
  `computeMCP-slurm` shim (`sinfo`, `squeue`, `sacct`). Operations:
  `partitions`, `jobs`, `accounting`, `diagnose`, `discover_partitions`,
  `own_associations`; principal-bound cache, signed pagination, unavailable,
  stale and zero-capacity flags, and fail-closed malformed/truncated/timeout
  handling.
- Offline target drafts for a physical partition through
  `computeMCP_target_draft` / `computeMCP-gatewayctl target-draft`, immutable
  bounded-lifetime revisions, redacted agent artifacts, separate proposed ACL
  patch, operator local `draft-export`, and local `installer-preview` /
  `installer-apply` with revision and digest checks, locking, backups and
  rollback.
- Dedicated scheduler `sbatch --test-only` validation through
  `computeMCP_job_test` / `computeMCP-gatewayctl target-sbatch-test` for a
  draft revision or configured queue. The path never creates or reserves a job,
  never runs a payload and never falls back to submission; result status is
  `passed`, `rejected`, `inconclusive` or `unsupported` and no job id is
  returned.
- `computeMCP_job_preview`, `computeMCP_job_diagnose`, additive `queue` and
  `walltime` on `computeMCP_job_start` and `target-sbatch`, additive
  `slurm_capabilities` in `computeMCP_status`, and additive enrollment/approval
  grant flags (`--allowed-queue`, `--queue-limit`, `--slurm-discovery`,
  `--slurm-test`, `--shared-create`, `--resource-limit`).
- Fixed typed operations helper `computemcp-slurm-ops.py` and
  `bundle-manifest.json` (helper protocol 1, renderer
  `computemcp-slurm-renderer-v1`), typed `INSPECT`, `TEST_ONLY`, `SUBMIT`,
  `OBSERVE`, `CANCEL`, `ATTACH`, `DETACH` operations over direct helper
  invocation or mux protocol version 3. Typed JSON, fixed scheduler templates,
  clean environment, bounded output/timeouts and process-group cleanup replace
  generic command strings on managed paths.
- Managed Slurm job lifecycle: canonical submission rendering with
  `--comment=<correlation_token>` and a bound trusted script settings path,
  schema-v2 records persisting the frozen rendered plan/settings/scheduler
  binding atomically before dispatch, login `prepare` before `sbatch` writing a
  protected per-job settings file that survives `--export=NONE`, typed
  `ATTACH`/`DETACH` relay operations, and gateway wiring so managed jobs support
  attach, exec, PTY, files, detach, observe and cancel including restart/
  reattach through the persisted binding. Missing/incomplete managed bindings
  and old helper/version-2 peers fail closed without legacy attach or duplicate
  submit.
- Optional top-level `[drafts]` and `[pagination]` defaults. Documented
  configuration examples for queue profiles, resource pools, inspection,
  discovery, tests, client grants and draft/pagination defaults in
  `config.example.toml` and `docs/slurm-managed-queues.md`, including the C05
  worked 1/2/4-GPU include example.
- New CLI shim entry point `computeMCP-slurm = compute_mcp.slurm_cli:main` and
  packaged bundle manifest/helper data in the wheel.
- `cpus` and `memory` in `[targets.X.container]` and in environments limit a
  Docker container, with `0` for no limit. Until now it always got one core and
  20 GiB. A changed value reaches an existing container at its next start.

### Changed and compatibility notes

- Existing legacy configurations, targets, CLI calls, API payloads, persisted
  job fixtures, quota and shared behavior are preserved. The new schema is
  additive and there are no breaking changes for existing legacy configs. Any
  new policy table or key switches the merged configuration to strict
  closed-schema validation; unknown fields and duplicate aliases are rejected.
- Version-2 job records add pool, queue, partition, resource vector, walltime,
  intent/plan digests, policy revision, scheduler binding, charge state,
  uncertainty code, owner bucket and shared flag. Version-1 records load with
  legacy defaults, count against legacy quota and are never relabeled.
- Mux protocol version 3 keeps minimum compatible version 2; version-2 peers
  retain legacy relay and report typed operations as unsupported without
  downgrading TEST_ONLY or opening a second login. Old bundle helpers and legacy
  stages are unchanged; upgrading the bundle redeploys the manifest/helper
  through the existing content-marker mechanism.
- Multi-node plans, bounds and previews are computed, but the shipped
  provisioning helper still rejects `nodes > 1` before `sbatch`.
- Deferred and not part of this change: arbitrary batch payloads, interactive
  allocations, containerized job steps, broad configuration inspection, time
  budgets, exceptional approval, Slurmtainer/backends and raw host shell access.

### Security

- Gateway-managed queue profiles and pools require explicit client grants and
  reject raw parameters, raw scheduler options, account/QoS/partition
  authority, scripts and environment overrides on managed paths. Legacy
  unprofiled payloads remain only for compatibility.
- Discovery, testing, submission and installation remain separate privileges
  and operations. Hidden and absent objects return identical not-found errors.
  Draft artifacts redact host/key paths and mark incomplete output
  undeployable; no MCP tool installs config, edits ACLs or exports unredacted
  artifacts.
- Scheduler checks use fixed helper argv/templates and a clean environment;
  there is no fallback from a failed or unsupported test to live submission and
  no native binary fallback in the shim. Sites unable to guarantee container
  isolation keep the feature disabled.
- All scheduler, parser and site-default validation in this repository uses
  fake Slurm fixtures and temporary state. Site-dependent checks are
  fake-tested only and require the operator checklist before enablement.

### Rollback

- Back up TOML, token files, gateway state root, deployed bundle and active
  job bindings before migration. Roll back by freezing new dispatch and probes
  while keeping observation, reconciliation and cancellation active, draining
  or reconciling new-format intents, and restoring compatible binaries/config
  only when surviving records are compatible. Never delete the state root or
  restore a stale quota snapshot over live jobs. For a rejected fragment
  install, restore the backup config/include and remove the fragment. Details
  are in `docs/slurm-managed-queues.md`.

### Changed and compatibility breaks

- Multi-job Slurm targets no longer need the gateway's state root on storage
  the cluster shares, so a gateway on a workstation can reach a cluster. Before,
  the login-node mux helper read `<state_root>/mux/<target>.json` and failed
  with `registry_unreadable` when the cluster could not see that path.
- Mux protocol version 2: every `OPEN` carries the job's loopback relay
  `endpoint`, and `computemcp-mux.py` no longer takes `--registry`. The helper
  checks that the endpoint is loopback before it dials. Version 1 and 2 peers
  refuse each other in the version handshake. The route redeploys the bundle
  before it starts the helper, so both sides change together.
- A new job keeps its cluster-side state under
  `<storage-root>/<target>/state/jobs/<job_id>/`; the gateway no longer sends
  its own state path as `COMPUTEMCP_STATE_DIR`. Job records carry
  `remote_state`; a record without it keeps the old layout until the job ends.
- The sshd of a Docker container accepts 100 sessions per connection instead of
  10. All clients of a container share one connection.
- The background job monitor now polls transitional jobs every 2 s, stable
  running jobs once per minute, and waits without polling when no active job
  exists. Status and list requests refresh stale jobs on demand, and `job-wait`
  uses the poll interval instead of 50 ms polling.

### Fixed

- The mux helper started from an unresolved `$HOME/...` bundle directory: the
  quoted path reached Python literally and the helper exited before the
  version handshake. The route now resolves the directory on the remote
  account first.
- A failed mux handshake now names what the helper wrote to stderr instead of
  only "did not complete its version handshake".
- Apptainer fakeroot jobs failed at instance start when the writable sandbox
  lacked the `/computemcp-runtime` bind destination; `configure` now creates
  it with the other mount points.
- The login-node mux helper did not restore its receive credit after consuming
  stream data, so the first payload beyond the 256 KiB window was rejected, and
  it sent the resulting per-stream RESET on the control stream and dropped the
  whole mux connection. The helper now restores credit and scopes RESET to its
  stream.

## [0.2.0] - 2026-11-27

### Added

- Durable multi-job Slurm targets. A target with a `[targets.X.slurm]` block
  and a `[targets.X.bundle]` block separates the login route from its jobs.
- `target-open`, `target-shared`, and `target-sbatch` operator commands, plus
  `job-list`, `job-status`, `job-wait`, and `job-stop`.
- `computeMCP_job_start`, `computeMCP_job_list`, `computeMCP_job_status`,
  `computeMCP_job_wait`, and `computeMCP_job_stop` MCP tools. Exec, PTY, and
  file tools accept an optional `job_id`.
- Per-client, per-target private-job quotas through
  `[clients.<id>.job_limits]` and repeated
  `approve --job-limit TARGET=N` entries. The default is one private job per
  authorized Slurm target. A value of `0` disables private submissions.
- Root mode selection (`fakeroot` or `clean`) and home selection for private
  jobs. A request-level `clean_home` wins over the target-level default, and
  both fall back to the private home root. `home_base` and `clean_home` are
  forwarded to the bundle as `COMPUTEMCP_HOME_BASE` and
  `COMPUTEMCP_CLEAN_HOME`.
- Implicit `sbatch` default emissions for calculated fields that no mapping
  names, and the nested `[slurm.sbatch.mapping]` spelling merged with the
  legacy `sbatch-map` table.
- A login-node mux (`computemcp-mux.py`) that carries every job over one
  authenticated outer channel and one stream per job.
- Durable job records under `<state-root>/jobs/<job_id>/` with atomic writes,
  quota reservations, idempotency keys, and crash reconciliation. A job whose
  submission acknowledgement is lost stays `submission_unknown` and is never
  resubmitted automatically.

### Changed and compatibility breaks

These changes apply to a durable multi-job Slurm target unless stated
otherwise.

- `auto_connect = true` on a durable multi-job Slurm target opens the route
  only. It never submits a job or starts a shared container.
- `target-connect` on a durable multi-job Slurm target composes route open and
  shared-job start. It can return `pending` and no longer promises that
  container SSH is immediately available.
- Gateway shutdown, `target-stop`, and `target-refresh` detach a durable
  multi-job Slurm target without cancelling jobs. Cancellation requires an
  explicit `job-stop`.
- The `sbatch` stage emits implicit defaults for calculated fields. A manual
  option that owns a resource family suppresses that default.

### Fixed

- `target-sbatch --2fa` forwards the factor to route opening.
- `gatewayctl approve --job-limit` writes the map into the new client block,
  reloads, and returns the applied `job_limits`.
- The preview route returns `root_mode`, `home`, `clean_home`,
  `shared_reuse`, `settings_conflict`, and `quota_available`.
- The durable state root has no temporary fallback. It comes from
  `--state-dir`, `COMPUTEMCP_STATE_DIR`, or `<config-dir>/state`, and a Slurm
  target requires it on storage shared with the login/compute nodes at one
  absolute path.
- A mux registry that the login node cannot read fails with
  `registry_unreadable` and HTTP 502, not a generic server error.
- `submission_unknown` recovery uses the helper's `--comment` token through
  the bundle adapter's `find_by_token`, with `squeue` first and `sacct` for
  jobs that left the active view.
- The provisioning docs state the Apptainer 1.x, fakeroot, and non-root
  account prerequisites, and that the helper probes them before build or
  start.
- The bundle documentation now names five helper files: provision, container,
  job, relay, and mux.
