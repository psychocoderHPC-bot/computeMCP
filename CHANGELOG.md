# Changelog

All notable changes to computeMCP are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
semantic versioning.

## [Unreleased]

### Added

- Config v2 (`config-version = 2` in the entry file only) queue-local
  environments: `[targets.X.queues.<alias>]` owns physical policy, limits,
  stages, `provision-env`, `test` and local `environments.<name>` tables;
  `[targets.X.environments.<name>]` is a reusable recipe with precedence
  `T.container` -> same-named recipe -> local, scalar/array replacement, no deep
  merge or inheritance chains, and no inherited host pins/private keys/find
  host-home paths. Discovery fields move to `T.slurm.inspect.fields` and tests
  to `Q.test`.
- Config v2 client access trees under `[clients.<id>.access.<target>]`
  (`max-jobs`, `shared-create`, optional `environment-limits`) and
  `.queues.<alias>` (`environments`, `max-jobs`, `test`, `associations`,
  `shared-use`), with omitted queue cap inheriting target, `min(queue, target)`
  effective caps, zero disabling private starts, and no implicit default
  environment or wildcard grants. Explicit v2-only `admin = true` authorizes
  admin routes only and never widens access or limits.
- Config v2 discovery-only stubs (empty/subset `{partition, test}` queues),
  scoped client entry rights, per-queue `Q.test`, ambiguous physical-alias
  rejection, and canonical offline drafts with separate ACL patch, pending
  trust status, no host pins/hooks/secrets and no install/grants.
- Config v2 deployment identity and isolation: per-queue-environment paths
  under `T.container.storage-root` and resolved `home_base`, `container_user`
  precedence (local > recipe > target > `COMPUTEMCP_SSH_USER` > `ubuntu`, never
  root), persistent per-client homes, protected `fakeroot` generation templates
  with per-client/shared writable copies and concurrent-writer locks, and
  `clean` mode requiring an operator-prepared SIF plus `sha256` digest with
  `--fakeroot --containall --writable-tmpfs` and no sandbox build/downgrade.
  Gateway exports frozen v2 identity settings including separate login
  `COMPUTEMCP_PROVISION_ENV` and multi-line `COMPUTEMCP_COMPUTE_PROVISION_ENV`;
  helper manifest/helper advertises additive `environment_support`.
- Config v2 host-key trust: queue-local pins only; `accept-new` writes only to
  the declaring `Q.environments.E` table under lock with atomic reload, and the
  gateway exposes `enroll_environment_host_key`/`pin_queue_environment_host_key`
  for explicit operator enrollment (no HTTP route/CLI subcommand at this
  revision). Missing/stale pins fail closed; manifests exclude host pins.
- Config v2 schema-3 job records freezing `environment`, `deployment_id`,
  `deployment_identity`, `recipe_build_revision` and requested/omitted
  selectors; canonical tuple quota accounting including target-wide
  `environment-limits`, `environment_quota_exceeded`/`unsupported_history`
  mappings, replay across reload/migration, and cleanup without quota release
  on uncertainty.
- Offline operator migration `computeMCP-gatewayctl
  config-migrate-environments --config PATH [--output NEW_DIRECTORY] [--json]`:
  report-only by default, never overwrites, validates the candidate with the
  real loader and compares effective plans/argv/grants/costs/paths/trust;
  blocks wildcards, implicit base/multi-preset identities, unresolved aliases,
  visibility mismatches, unsafe destinations and unpriced/unmapped historical
  charges; report only, no gateway/network/reload/live writes.
- Config v2 CLI/MCP/HTTP/shim selectors: `--environment` on `target-sbatch`,
  `target-shared`, `target-sbatch-test`, `target-draft`, `slurm-inspect` and
  `job-diagnose`; typed `--set` overrides; approve access-tree flags
  (`--access-json`/`--access`, `--access-target`, `--access-environment`,
  `--access-queue-*`, `--access-environment-limit`) that cannot mix legacy
  grants; optional `environment` on the six MCP tools' closed schemas; `--environment`
  on `computeMCP-slurm` `sinfo`/`squeue`/`sacct`; additive capabilities
  `capability_version=2`, `queue_environments`, `config_versions`,
  `environment_support`; sanitized preview/status/usage/effective-rights fields;
  legacy `--preset` deprecation warning and canonical-v2 pre-dispatch rejection.
- Config v2 documentation and fixtures: `examples/config-v2.example.toml`,
  `docs/config-v2.md`, updated `config.example.toml` (v1 preserved, v2
  commented), configuration/operations/provisioning/architecture/troubleshooting
  references, README, skill, and docs-contract tests covering real v2 example
  loading with synthetic tokens, CLI/MCP surface sync, links/anchors and
  security/rollback/migration/site sections. Acceptance summary QE01-QE23 is
  documented for the integration suite.
- PR #52 review remediation (findings 01-12): exact managed job identity
  through scheduler query/cancel/reconcile; one shared binding verifier for
  known-ID observe, inspection, diagnosis, accounting and cancellation
  (partition, cluster, canonical `computemcp-<job_id>` name, authenticated site
  user, durable comment/token kept internal); real Slurm hostlist, separate
  reason/nodelist and array/step row handling; normalized scheduler states
  (`CANCELLED by <uid>`, `CANCELED`, `DEADLINE`, `BOOT_FAIL`) and bounded
  missing-job accounting fallback; timezone-explicit accounting evidence and
  fail-closed unknown times; record revision CAS serializing poll/stop/
  reconcile/ready transitions; per-job dial target using frozen
  `container_user` and pin for direct and mux; operator-only atomic one-time
  `Gateway.adopt_pending_job_host_key(...)` pending-trust bootstrap (no
  HTTP/CLI/MCP route by design); validated store snapshot with unavailable
  `state_corrupt` reporting; helper stdout/stderr separation, `TZ=UTC`,
  sanitized diagnostics and test-only estimate status; build manifest v2 with
  selected build-stage setup digest, helper revision, architecture, canonical
  source identity (mutable OCI tags verified false) and recipe/local
  `build-revision`; protected fakeroot host identity outside writable layers;
  explicit module-initialization preflight; multi-node first-node launch
  wording (`multi_node_scope`) before charging; and migration unique staging/
  no-replace publication/ownership cleanup. Helper manifest adds parser v2,
  `parser_versions` and capabilities `managed_binding_v1`,
  `stdout_stderr_separated`, `test_only_estimate` and `build_manifest_v2`.
- R4 follow-up: public `TEST_ONLY` results expose validated `estimate_status`
  (`parsed`, `absent`, `unparseable`; legacy/malformed `unknown`) across
  draft/HTTP/MCP/CLI JSON and CLI text, with consistency validation and no raw
  helper string echo; non-JSON CLI status and preview render sanitized
  unavailable codes and fail-closed quota admission text. Squeue parser v3
  appends a bounded `%k` comment and requires 12-field rows
  (`parser_version=computemcp-slurm-ops-parser-v3`,
  `parser_versions.squeue=squeue-delimited-v3`), and inspection
  jobs/diagnose verify the exact durable comment/token through the shared
  strict verifier with no fallback.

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

- R5 follow-up compatibility: deployed-manifest reads use a fixed bounded
  remote `head -c 262145 -- <quoted path>` command (one byte past the
  `MAX_HELPER_RESPONSE_BYTES` bound) before buffering, requiring standard GNU
  or busybox `head -c`/`--` support on route login nodes; missing, empty or
  oversized manifests fail closed with manifest validation unchanged. The
  route-cluster mismatch guard now applies to all recorded jobs including
  non-canonical/v1 targets, with strict configured/non-None route cluster
  versus non-None differing record cluster semantics unchanged (unset/None
  allowed); restore matching cluster context to recover, with no silent
  rebind.
- R4 follow-up compatibility: bundle/helper parser contract advances to
  `computemcp-slurm-ops-parser-v3` with `parser_versions.squeue`
  `squeue-delimited-v3`; old v2 helper output (no comment column) fails closed
  and requires a bundle redeploy. The gateway verifies deployed
  `bundle-manifest.json` capability and parser claims over the route
  connection before mux starts, requiring explicit `True` for
  `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`,
  `build_manifest_v2` and `environment_support` and matching parser/response
  versions; helper `--capabilities` is an operator diagnostic. Old
  pre-manifest deploy directories fail closed with `unsupported_capability`
  when auto-deploy is off, and legacy frozen v1 settings without
  `COMPUTEMCP_BUILD_*` keys bypass the build gate for v1 reattach. Public
  `TEST_ONLY` JSON adds `estimate_status`; non-JSON unavailable status/preview
  wording changes and the JSON schema otherwise stays unchanged.
- Route-cluster mismatches now fail closed on pending-trust adoption, per-job
  dial (HTTP 409) and managed attach (no transport) when a configured non-None
  route policy `cluster_id` differs from a non-None record `cluster`; unset
  route cluster or null record cluster remains allowed, and existing bound jobs
  stay blocked on route drift until matching config/record is restored.
- Config v2 is opt-in and never mixed: entry-only `config-version = 2`;
  versionless files with v2 markers fail closed; legacy v1 configurations,
  unprofiled targets, Docker/non-Slurm targets, legacy dotted environments and
  shared behavior are unchanged (QE15). Canonical v2 targets reject preset
  markers before dispatch; legacy targets accept `--preset` with a deprecation
  notice; legacy targets reject `environment`. MCP closed schemas reject
  `preset`. Schema 1/2 records remain readable and reconnect with stored
  bindings; canonical replay against pre-schema-3 history and unmapped active
  pool charges fail closed until reconciled. Old helpers without
  `environment_support` fail closed with `unsupported` and no fallback.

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
- Multi-node plans, bounds and previews are computed, and the typed helper
  accepts a bounded node count; the provisioning lifecycle still starts the
  container and relay on the first allocated node only, with additive
  `multi_node_scope` wording in CLI/MCP results before several nodes are
  charged (per-node container steps and system MPI remain deferred).
- Deferred and not part of this change: arbitrary batch payloads, interactive
  allocations, containerized job steps, broad configuration inspection, time
  budgets, exceptional approval, Slurmtainer/backends and raw host shell access.

### Security

- R5 follow-up hardens route and manifest boundaries: non-canonical/v1 job
  dial/exec and legacy poll/reattach attach now enforce route-cluster drift
  with `JobNotReady(cluster_mismatch)`/HTTP 409 and no dial, forward, run or
  attach and no config/record writes; deployed-manifest reads cap remote
  transfer before buffering with an injection-safe quoted path, so an
  oversized remote manifest cannot force unbounded stdout buffering ahead of
  the size check.
- R4 follow-up hardens route and deployment boundaries: pending-trust
  adoption verifies the configured route policy `cluster_id` and rejects a
  non-None record-cluster mismatch (`ManagedBindingError cluster_mismatch`)
  without config/pin/record writes; per-job dial returns HTTP 409
  `cluster_mismatch` and managed attach refuses without transport on the same
  mismatch; inspection jobs/diagnose always require the exact durable `%k`
  comment/token through the shared verifier (spoofed/recycled same-id rows
  fail closed; comments bounded to 256 characters and control characters or
  extra `|` delimiters rejected); deployed-manifest capability and
  parser-version gates require explicit `True` booleans and matching parser
  and response versions instead of helper runtime probes.
- PR #52 review remediation hardens managed identity and trust boundaries:
  exact-record scheduler operations and binding verification refuse
  mismatched/ambiguous/recycled rows with zero `scancel` calls and retained
  quota (residual verify-to-cancel race documented); public results never
  expose comment/correlation tokens; per-job dials use frozen
  `container_user`/pin with no target-default fallback; a missing pin fails
  closed with `pending_trust` and pending-trust adoption is an atomic one-time
  operator/admin-only API with no HTTP/CLI/MCP route and no relaxed host-key
  checking; fakeroot Dropbear host identity lives in an operator-only
  `0700`/`0600` directory outside writable layers at
  `<image-dir>/identity/dropbear_ed25519_host_key`, bound read-only at
  `/computemcp-identity` (fail closed when unsafe; sites unable to guarantee it
  disable fakeroot); module hooks run in minimal non-interactive Bash and fail
  closed without explicit trusted initialization (no full login environment
  inheritance); helper output separates machine stdout from sanitized stderr
  diagnostics and fixes `TZ=UTC`; incomplete store scans report unavailable
  `state_corrupt` rather than zero capacity.

- Config v2 enforces gateway authority over queue-local environments: local
  tables and recipes cannot add permissions, quota, looser limits, scheduler
  parameters, host shell code, route credentials, storage roots or a more
  permissive root mode; no inherited host pins/private keys/host-home;
  `admin = true` authorizes admin routes only without widening grants; hidden
  and absent names return identical not-found errors; physical-alias grants are
  never unioned. Drafts and agent-facing outputs omit pins, hooks, secrets and
  protected paths; clean SIFs require verified content/digest; fakeroot
  templates are protected from per-client writable copies and concurrent
  writers are refused/serialized.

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

- R4 follow-up rollback notes: restore matching route cluster/record context
  instead of rebinding; parser v3 requires a bundle redeploy and old v2 helper
  output fails closed, so do not downgrade the gateway to v2 parsing after v3
  deployment; keep deployed manifest capability gates fail closed and do not
  bypass them with runtime `--capabilities` checks. Update the acceptance
  matrix when recording new validation evidence.
- PR #52 review remediation rollback notes: a pending-trust adoption commits
  both the config pin and the record binding, so revert only by reviewed
  config restore/reload and never by mutating terminal records or deleting job
  state. Old image generations remain for running jobs; do not delete them
  while referenced. Unavailable `state_corrupt` reporting is never zero usage;
  never restore a stale quota snapshot over live jobs. Sites unable to maintain
  protected identity storage disable fakeroot provisioning rather than
  restoring a shared key in a writable layer. Acceptance matrix status lives in
  `docs/acceptance-matrix.md` (review remediation rows updated separately).

- Config v2 rollback freezes new admissions/probes, reconciles/drains schema-3
  v2 intents, and restores compatible config/client versions only when surviving
  records are compatible. Keep the old format active until the offline migration
  candidate is reviewed; never roll back quota state over live allocations,
  delete legacy deployment directories/job records/client homes, or rely on an
  old parser after a v2 failure. Full instructions are in `docs/config-v2.md`.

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

- R5 follow-up fixes: `_job_dial_target` checks `_route_cluster_mismatch`
  before its non-canonical/v1 early return; `_job_connection` and
  `_job_connection_provider` always resolve via `_job_dial_target`; legacy
  attach in `_reattach_ready_jobs` and `_poll_one_locked` also refuses drift,
  with restore matching cluster recovery. Deployed manifest reads use
  `head -c 262145 -- <quoted path>` before buffering and fail closed on
  non-zero, empty or oversized payloads. Regression tests include
  `tests/test_gateway_multijob.py::test_r5a_v1_route_cluster_drift_fails_closed_on_dial_and_exec`
  plus
  `tests/test_r4d_capability_gates.py::test_deployed_manifest_remote_read_bounds_oversized_payload`
  (11 capability-gate tests); R5 focused validation passed 162 combined and
  55 R5-B tests, full suite 2265 passed locally and on `hal`, wheel
  `computemcp_gateway-0.2.0-py3-none-any.whl` 646262 bytes sha256
  `80bae5e047fa86b8dd848b17c66cd2f012f0f132546541ffdd8368d81789f113`,
  packaging 13 passed, docs-contract 19 passed. Documentation, acceptance
  matrix and R5 evidence/residual updates are refreshed.
- R4 follow-up fixes: `TEST_ONLY` exposes validated public `estimate_status`
  (`parsed`/`absent`/`unparseable`/`unknown`) in draft/HTTP/MCP/CLI JSON and
  CLI text, normalizes legacy or malformed values to `unknown` while
  preserving a valid epoch, and never echoes raw helper strings; non-JSON CLI
  status and preview render sanitized unavailable codes and fail-closed quota
  admission text. Squeue parser v3 emits bounded `%k` comment with 12-field
  rows and inspection jobs/diagnose use the shared strict comment/token
  verifier with no no-comment fallback, redacting public comments/tokens.
  Route-cluster adoption/dial/attach guards, deployed bundle-manifest
  capability/parser gates and response version checks, and explicit
  `source /etc/profile.d/modules.sh` before `module load` in
  `config.example.toml`, `examples/slurm-gpu-apptainer.toml` and setup wizard
  snippets/prompt are included. Documentation, acceptance matrix and R4
  evidence/residual updates are refreshed (`tests/test_docs_contract.py`: 19
  passed).
- PR #52 review remediation fixes: scheduler query/cancel no longer reselect a
  job by non-unique numeric id; config v2 direct/mux dials use the frozen
  `container_user` instead of the route/target default; known-ID lifecycle,
  inspection and cancellation verify binding evidence and fail closed with
  retained quota; multi-node nodelists and unrelated array/step rows parse
  without breaking observation/recovery; purged jobs use bounded accounting
  fallback and cancellation suffixes normalize to terminal; a late poll reply
  cannot revert `stopping` or publish a stale endpoint; preview/status report
  unavailable `state_corrupt` instead of free quota on an unreadable store;
  stdout/stderr separation prevents site warnings from turning a valid
  submission into `submit_ack_malformed`; build generations include selected
  build-stage setup digest/helper revision/architecture/source identity and
  `build-revision`; migration writers stage uniquely, publish without
  replacement and preserve caller directory modes.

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
