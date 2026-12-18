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
- Config v2 nested queue limits: `[targets.<T>.queues.<Q>.limits]` requires
  `nodes` and `time`; `gpus-per-node`, `cpus-per-node` and `mem-per-node` are
  optional and each derives independently from the resolved node shape when
  omitted. Omission tracks the hardware on reload; an explicit equal value is
  an intentional pin. The complete old five-key flat form remains readable for
  compatibility, while mixing flat and nested spellings or dropping a flat cap
  is rejected. Preview carries additive `queue_limits` (`max_nodes`,
  `effective_max_nodes`, per-node cpus/gpus/memory MiB and time minutes) from
  the frozen plan profile; setup, drafts and migration write nested limits
  preserving explicit pins, and migration translates runnable flat caps.
- Config v2 client access trees under `[clients.<id>.access.<target>]`
  (`max-jobs`, `shared-create`, optional `environment-limits`) and
  `.queues.<alias>` (`environments`, `max-jobs`, `test`, `associations`,
  `shared-use`), with omitted queue cap inheriting target, `min(queue, target)`
  effective caps, zero disabling private starts, and no implicit default
  environment or wildcard grants.
- Explicit gateway administrator identity in both legacy v1 and config v2: an
  optional strict boolean `admin = true` authorizes admin routes
  (reload/enrollment/clients/session views/operator job control including
  `job-release`) without granting target, queue or environment access or
  widening limits. `targets = ["*"]` grants target access only and never
  implies `admin`. Bootstrap writes `admin = true` for the generated operator
  client; enrollment and approval reject or never set `admin`; gatewayctl
  admin commands require an admin token; the v1-to-v2 migration preserves an
  explicit `admin = true`. Existing v1 operators that relied on wildcard
  administration must add `admin = true`.
- Config v2 locked presets: root `[presets.<alias>]` definitions with a closed
  lock registry (`target`, `queue`, `environment`, `allocation.nodes`,
  `allocation.mode`, `allocation.gpus-per-node`, `allocation.cpus-per-node`,
  `allocation.mem-per-node`, `slurm.sbatch.time`) and optional single-parent
  `inherits`, plus explicit client grants
  `[clients.<id>.presets.<alias>] max-jobs = N` backed by the physical target
  access anchor. Grants are explicit (missing means deny) and never imply
  direct queue access, admin, shared, test, inspection or draft rights. The
  alias is used in the existing `target` selector for private preview/submit;
  no new `preset` parameter/tool/flag exists and canonical targets reject
  legacy `--preset` markers. Locks are compared exactly after native
  normalization, with `preset_locked` (HTTP 422, canonical path/reason),
  `preset_quota_exceeded` (HTTP 409) and `plan_invalid` as distinct errors.
  Alias selectors are denied on shared, test-only, inspection, draft,
  connect/open/refresh/stop, provisioning, enrollment and admin surfaces.
  Preview adds selector, physical_target, preset, preset_locks, binding/lock
  digests and budgets/preset_slots; discovery lists only granted aliases.
  Alias jobs persist schema-4 records with stored selector/binding identity;
  job-scoped alias operations require an explicit matching job id. Deploy the
  gateway before installing preset tables; old strict parsers reject them and
  old readers fail closed on schema-4 records. Migration reports
  `unsupported_preset_conversion`, writers preserve or explicitly reject
  preset tables, drafts deny alias selectors, and installer fragments reject
  preset tables. No helper/mux/bundle protocol changes are required.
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
- Config v2 schema-3 and schema-4 job records: schema 3 freezes `environment`,
  `deployment_id`, `deployment_identity`, `recipe_build_revision` (the
  operator `build-revision` token) and requested/omitted selectors; schema 4
  adds preset selector/binding digests and parent-chain provenance. Accounting uses canonical tuple keys including
  target-wide `environment-limits` and `(client, alias)` preset slots, with
  replay across reload/migration and no quota release on uncertainty.
- Native host access is now an explicit opt-in: strict boolean
  `native_access = true` (default `false`) allows a containerless non-Slurm
  v1/v2 target. A bare target without `container`, `bundle` or
  `provision_command` is rejected at load unless opted in. Setting
  `native_access = true` rejects any simultaneous `container`, `bundle` or
  `provision_command` and rejects every Slurm target. Endpoint operations run
  with the unsandboxed privileges of the non-root `container_user`; the
  gateway logs a warning on connect. Without a provisioner, tunnel mode
  forwards statically to `remote_host:remote_port`; key-only auth and host-key
  pinning still apply.
- Offline operator migration `computeMCP-gatewayctl
  config-migrate-environments --config PATH [--output NEW_DIRECTORY] [--json]`:
  report-only by default, never overwrites, validates the candidate with the
  real loader and compares effective plans/argv/grants/costs/paths/trust;
  blocks wildcards, implicit base/multi-preset identities, unresolved aliases,
  visibility mismatches, unsafe destinations, preset tables
  (`unsupported_preset_conversion`) and unpriced/unmapped historical charges;
  report only, no gateway/network/reload/live writes.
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
  security/rollback/migration/site sections.
- Locked preset and queue-limit support in the setup wizard, config renderers,
  migration, drafts and installer: optional keyword-only preset definitions and
  client grants can be rendered by setup; all unset optional keys are written
  as commented `# key = default` discovery lines with short documentation
  hints; drafts deny alias selectors and never emit preset tables; installer
  fragments reject preset tables while root/client preset tables and comments
  are preserved; migration blocks preset conversion and translates queue caps
  to nested limits without inventing aliases.
- Operator job release for proven-unsent or confirmed-absent jobs:
  admin-only `computeMCP-gatewayctl job-release <job_id> --reason TEXT
  [--confirm-absent] [--scheduler-evidence TEXT]` and
  `POST /v1/jobs/{job_id}/release`. Proven-unsent reserved intents also abort
  automatically on dispatch failure, restart reconciliation and cancel. A
  stuck `submission_unknown` record without a scheduler id requires explicit
  confirmation and scheduler evidence, runs a fresh binding check, refuses any
  record with a scheduler id, and records reason, operator and evidence in the
  terminal payload and audit log.
- Managed Slurm policy extension: named queue profiles under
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
- Configurable accounting binding lookback
  `targets.<name>.slurm.inspect.accounting-lookback-seconds` (1..2592000,
  default 86400) forwarded only to OBSERVE; site prerequisites
  `AccountingStoreFlags=job_comment` for comment binding and a `TZ=UTC` /
  zone-less `sacct` operator canary.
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
  `computemcp-slurm-renderer-v1`, parser contract
  `computemcp-slurm-ops-parser-v4`), typed `INSPECT`, `TEST_ONLY`, `SUBMIT`,
  `OBSERVE`, `CANCEL`, `ATTACH`, `DETACH` operations over direct helper
  invocation or mux protocol version 3. Typed JSON, fixed scheduler templates,
  clean environment, bounded output/timeouts and process-group cleanup replace
  generic command strings on managed paths.
- Managed Slurm job lifecycle: canonical submission rendering with
  `--comment=<correlation_token>` and a bound trusted script settings path,
  schema-2/3/4 records persisting the frozen rendered plan/settings/scheduler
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

- Config v2 is opt-in and never mixed: entry-only `config-version = 2`;
  versionless files with v2 markers fail closed; legacy v1 configurations,
  unprofiled targets, Docker/non-Slurm targets, legacy dotted environments and
  shared behavior are unchanged. Canonical v2 targets reject preset markers
  before dispatch; legacy targets accept `--preset` with a deprecation notice;
  legacy targets reject `environment`. MCP closed schemas reject `preset`.
  Schema 1/2/3 records remain readable with stored bindings; schema 4 records
  require the new gateway and fail closed on older readers. Old helpers without
  `environment_support` fail closed with `unsupported` and no fallback.
- Queue limits and locked presets are separate operator concepts. A queue
  `limits` value is a ceiling; a preset lock is equality. Preset definitions
  reject `limits`, hardware fields, provisioning hooks, paths and secrets and
  use resolved `QueueProfile` ceilings. A valid lock still bounded by queue
  caps passes normal validation; a lock exceeding a tightened cap fails as
  `plan_invalid`, not `preset_locked`. Tightening limits can invalidate a
  preset/grant on reload; reject the reload atomically and update the preset or
  grant. Deploy the gateway before installing nested `limits` or preset tables
  because older strict parsers reject the new keys.
- Legacy targets keep a single-node ceiling of 1 unless `allocation.max-nodes`
  or a queue profile explicitly allows more nodes; the helper enforces the same
  bound through `COMPUTEMCP_MAX_NODES` (default 1). `proxy_jump` is accepted in
  the strict v1/v2 target schema for tunnel transport and rejected for direct
  transport. Managed stage restrictions apply per target, so a legacy target
  in a mixed strict configuration keeps legacy `export`, `reservation` and
  range `time` syntax.
- Target-level `idle_stop` is inherited only by environment targets; the
  declaring target's default container is not idle-stopped, and only
  environment containers on shared logins are watched. A legacy target with
  only read-only policy keys (`inspect`, `discovery`, `tests`, `cluster_id`)
  keeps the legacy submit/shared path and existing shared-job visibility until
  named queues, pools or managed shared admission are configured.
- Bundle deployment keeps SFTP as the fast path; when SFTP is unavailable the
  base64 fallback streams over stdin into a same-directory temporary file and
  publishes atomically with rename, refusing symlink targets.
- Scheduler projection and helper parser v4 uses unit-separated (`0x1F`)
  squeue/squeue-binding rows so pipes in job names/comments cannot shift
  fields; malformed ordinary rows are isolated with bounded skip warnings while
  managed rows stay fail-closed; bounded comma-separated partition lists and
  documented node-state suffixes are accepted; GRES/features split only outside
  parentheses. Parser v4 requires a bundle redeploy and old helper output fails
  closed. Mux honors validated `timeout_s` for every typed operation and uses
  the 900 s provision default when managed lifecycle requests omit it.
- Scheduler outcome classification treats signaled or unrecognized non-zero
  `sbatch` results with possible acknowledgement as uncertain and never
  releases them; proven scheduler rejection releases, and pre-sbatch prepare
  failures are definitive rejections because `sbatch` was never invoked.
  Submission uncertainty during dispatch, restart or dispatch-authorization
  failure aborts and releases a proven-unsent reserved intent. `REVOKED` is a
  terminal scheduler state, and the background monitor wakes on
  `SubmissionUncertain` and also schedules lone managed no-id submitting or
  `submission_unknown` records (fast transitional polling, steady running
  polling, defaults 30 s / 120 s).
- Version-2 job records add pool, queue, partition, resource vector, walltime,
  intent/plan digests, policy revision, scheduler binding, charge state,
  uncertainty code, owner bucket and shared flag; schema-3/4 add canonical
  environment/deployment identity, `managed_binding_v1` record binding and
  preset binding provenance. Older records load with legacy defaults and are
  never relabeled.
- Mux protocol version 3 keeps minimum compatible version 2; version-2 peers
  retain legacy relay and report typed operations as unsupported without
  downgrading TEST_ONLY or opening a second login. Old bundle helpers and legacy
  stages are unchanged; upgrading the bundle redeploys the
  `build_manifest_v2` manifest/helper through the existing content-marker
  mechanism.
- Multi-node plans, bounds and previews are computed, and the typed helper
  accepts a bounded node count up to the configured ceiling. The provisioning
  lifecycle still starts the container and relay on the first allocated node
  only, with additive `multi_node_scope` wording in CLI/MCP results before
  several nodes are charged (per-node container steps and system MPI remain
  deferred).
- Deferred and not part of this change: arbitrary batch payloads, interactive
  allocations, containerized job steps, broad configuration inspection, time
  budgets, exceptional approval, Slurmtainer/backends and raw host shell access
  on managed Slurm targets. Native host access is a separate explicit
  `native_access = true` opt-in for non-Slurm targets only.

### Security

- Administrator privileges are separated from target access in both schemas:
  `admin = true` is required, wildcard targets never grant admin, enrollment
  and approval cannot set or elevate `admin`, and admin routes reject
  non-admin tokens. Admin identity never widens target/queue/environment access
  or limits; job cleanup through admin control still requires target access.
- Locked presets and queue limits are gateway-enforced policy: aliases never
  grant direct queues, admin, shared, test, inspection or draft rights; denied
  alias surfaces fail closed with `operation_denied` or non-enumerating
  `not_found`; lock conflicts expose only the canonical path and no hidden
  values or other clients' bindings; physical target, queue, environment and
  pool budgets apply to every alias job.
- Native host access is fail-closed by default: bare targets are rejected
  unless `native_access = true`, conflicts and Slurm targets are rejected,
  `container_user` must be non-root, and connect logs an unsandboxed-privilege
  warning. Endpoint auth stays key-only with host-key pinning; the route `user`
  is never dialed as the endpoint account.
- Managed identity and trust boundaries are enforced end to end: exact-record
  scheduler operations and binding verification refuse mismatched, ambiguous
  or recycled rows with zero `scancel` calls and retained quota (residual
  verify-to-cancel race documented); public results never expose
  comment/correlation tokens; per-job dials use frozen `container_user`/pin
  with no target-default fallback; a missing pin fails closed with
  `pending_trust` and pending-trust adoption (`adopt_pending_job_host_key`) is
  an atomic one-time operator/admin-only API with no HTTP/CLI/MCP route and no
  relaxed host-key checking; fakeroot Dropbear host identity lives in an operator-only
  `0700`/`0600` directory outside writable layers at
  `<image-dir>/identity/dropbear_ed25519_host_key`, bound read-only at
  `/computemcp-identity` (fail closed when unsafe; sites unable to guarantee it
  disable fakeroot); module hooks run in minimal non-interactive Bash and fail
  closed without explicit trusted initialization (no full login environment
  inheritance); helper output separates machine stdout from sanitized stderr
  diagnostics and fixes `TZ=UTC`; incomplete store scans report unavailable
  `state_corrupt` rather than zero capacity.
- Deployed-manifest reads use a fixed bounded remote `head -c 262145 -- <quoted
  path>` command before buffering, and capability/parser gates require explicit
  `True` booleans and matching parser/response versions instead of helper
  runtime probes. Route-cluster mismatches fail closed on pending-trust
  adoption, per-job dial (HTTP 409) and managed attach when a configured
  non-None route policy `cluster_id` differs from a non-None record `cluster`;
  unset route cluster or null record cluster remains allowed, and existing
  bound jobs stay blocked on route drift until matching config/record is
  restored.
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

- Config v2 rollback freezes new admissions/probes, reconciles/drains schema-3
  and schema-4 v2 intents, and restores compatible config/client versions only
  when surviving records are compatible. Keep the old format active until the
  offline migration candidate is reviewed; never roll back quota state over
  live allocations, delete legacy deployment directories/job records/client
  homes, or rely on an old parser after a v2 failure. Full instructions are in
  `docs/config-v2.md`.
- Queue-limit and locked-preset rollback: deploy the new gateway before
  installing nested `limits` or preset tables because older strict parsers
  reject them rather than ignoring locks. Old v2 flat queue caps remain
  loadable; do not downgrade the gateway after installing nested limits.
  Schema-4 preset job records are rejected by old readers fail closed, so
  drain/migrate affected records before downgrade; never silently rewrite
  schema 4 to schema 3 or redirect an alias job to a direct target. Migration
  blocks preset tables instead of copying or dropping them.
- Parser v4 requires a bundle redeploy; old v3 helper output fails closed, so
  do not downgrade the gateway to older parsing after v4 deployment. Keep
  deployed manifest capability gates fail closed and do not bypass them with
  runtime `--capabilities` checks.
- A pending-trust adoption commits both the config pin and the record binding,
  so revert only by reviewed config restore/reload and never by mutating
  terminal records or deleting job state. Old image generations remain for
  running jobs; do not delete them while referenced. Unavailable
  `state_corrupt` reporting is never zero usage; never restore a stale quota
  snapshot over live jobs. Sites unable to maintain protected identity storage
  disable fakeroot provisioning rather than restoring a shared key in a
  writable layer.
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
  10. All clients of one container share one connection.
- The background job monitor polls transitional states faster and stable
  running jobs at the steady interval (defaults 30 s and 120 s), wakes
  immediately on submission uncertainty, schedules lone managed no-id
  submitting/unknown records, and waits without polling when nothing is
  active. Status and list requests refresh stale jobs on demand, and `job-wait`
  uses the poll interval instead of 50 ms polling.

### Fixed

- Scheduler query/cancel no longer reselect a job by non-unique numeric id;
  exact managed record identity and binding evidence are required. Config v2
  direct/mux dials use the frozen `container_user` instead of a route/target
  default. Known-ID lifecycle, inspection and cancellation fail closed with
  retained quota on mismatch; multi-node hostlists, array/step rows, pipe
  characters in names/comments, comma-separated partition lists, node-state
  suffixes and depth-aware GRES lists parse correctly. Purged jobs use bounded
  accounting fallback and suffixes including `CANCELLED by <uid>`, `CANCELED`,
  `CANCELLED+`, `DEADLINE`, `BOOT_FAIL` and `REVOKED` normalize to terminal; a
  late poll reply cannot revert `stopping` or publish a stale endpoint.
- Preview and status derive availability and usage from one validated job-store
  snapshot; unreadable or incomplete state reports `unavailable`/`state_corrupt`
  with no zero capacity and blocks admission. The fallback base64 deploy path
  streams payloads over stdin and publishes atomically; a missing SFTP
  subsystem no longer fails with an oversized command line.
- Scheduler submission outcomes distinguish proven rejection from uncertain
  acknowledgement loss; signaled or unrecognized non-zero `sbatch` results keep
  the charge and reconcile, while pre-sbatch prepare failures and proven
  scheduler rejections release once. Proven-unsent reserved intents abort and
  release on authorization failure, restart and cancel; stuck confirmed-absent
  records have an audited admin/operator `job-release` path with evidence and a
  fresh binding check.
- Legacy targets without an explicit `allocation.max-nodes` keep a single-node
  ceiling of 1 in planning and in the provisioning helper; multi-node requires
  explicit `max-nodes` or a queue profile. Strict v1/v2 target schemas accept
  `proxy_jump` for tunnel transport, managed stage controls apply only to
  policy-enabled targets, and target-level `idle_stop` stops environments
  without stopping the declaring default container.
- A legacy target with only read-only policy keys keeps its legacy
  submit/shared path and existing shared-job visibility unless named queues,
  pools or managed shared admission are configured.
- Managed Slurm failures no longer hide behind generic errors: `binding_mismatch`,
  `binding_not_found`, `ambiguous_binding`, `accounting_unavailable`,
  `scheduler_unavailable`, `permission_denied`, `unsupported_capability`,
  `cluster_mismatch` and `state_corrupt` retain quota and expose only sanitized
  diagnostics. The helper separates stdout and stderr, parses records only from
  stdout, enforces `TZ=UTC`, and reports bounded per-row isolation warnings
  while managed rows remain fail-closed.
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
