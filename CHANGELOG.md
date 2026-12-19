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
  an intentional pin. The complete five-key flat form remains readable for
  compatibility, while mixing flat and nested spellings or dropping a flat cap
  is rejected. Preview carries additive `queue_limits` (`max_nodes`,
  `effective_max_nodes`, per-node cpus/gpus/memory MiB and time minutes) from
  the frozen plan profile; setup and other config writers write nested limits
  preserving explicit pins.
- Config v2 client access trees under `[clients.<id>.access.<target>]`
  (`max-jobs`, `shared-create`, optional `environment-limits`) and
  `.queues.<alias>` (`environments`, `max-jobs`, `test`, `associations`,
  `shared-use`), with omitted queue cap inheriting target, `min(queue, target)`
  effective caps, zero disabling private starts, and no implicit default
  environment or wildcard grants.
- Explicit gateway administrator identity in both base legacy v1 and config
  v2: an optional strict boolean `admin = true` authorizes admin routes
  (reload/enrollment/clients/session views/operator job control including
  `job-release`) without granting target, queue or environment access or
  widening limits. `targets = ["*"]` grants target access only and never
  implies `admin`. Bootstrap writes `admin = true` for the generated operator
  client; enrollment and approval reject or never set `admin`; gatewayctl
  admin commands require an admin token. Existing v1 operators that relied on
  wildcard administration must add `admin = true`.
- Config v2 locked presets: root `[presets.<alias>]` definitions with a closed
  lock registry (`target`, `queue`, `environment`, `allocation.nodes`,
  `allocation.mode`, `allocation.gpus-per-node`, `allocation.cpus-per-node`,
  `allocation.mem-per-node`, `slurm.sbatch.time`) and optional single-parent
  `inherits`, plus explicit client grants
  `[clients.<id>.presets.<alias>] max-jobs = N` backed by the physical target
  access anchor. Grants are explicit (missing means deny) and never imply
  direct queue access, admin, shared, test, inspection or draft rights. The
  alias is used in the existing `target` selector for private preview/submit;
  there is no `preset` parameter/tool/flag and raw preset markers are rejected
  before dispatch. Locks are compared exactly after native
  normalization, with `preset_locked` (HTTP 422, canonical path/reason),
  `preset_quota_exceeded` (HTTP 409) and `plan_invalid` as distinct errors.
  Alias selectors are denied on shared, test-only, inspection, draft,
  connect/open/refresh/stop, provisioning, enrollment and admin surfaces.
  Preview adds selector, physical_target, preset, preset_locks, binding/lock
  digests and budgets/preset_slots; discovery lists only granted aliases.
  Alias jobs persist schema-4 records with stored selector/binding identity;
  job-scoped alias operations require an explicit matching job id. Deploy the
  gateway before installing preset tables; old strict parsers reject them and
  old readers fail closed on schema-4 records. Writers preserve or explicitly
  reject preset tables, drafts deny alias selectors, and installer fragments
  reject preset tables. No helper/mux/bundle protocol changes are required.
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
  replay across reload/retry and no quota release on uncertainty.
- Native host access is now an explicit opt-in: strict boolean
  `native_access = true` (default `false`) allows a containerless non-Slurm
  base legacy or config v2 target. A bare target without `container`, `bundle`
  or `provision_command` is rejected at load unless opted in. Setting
  `native_access = true` rejects any simultaneous `container`, `bundle` or
  `provision_command` and rejects every Slurm target. Endpoint operations run
  with the unsandboxed privileges of the non-root `container_user`; the
  gateway logs a warning on connect. Without a provisioner, tunnel mode
  forwards statically to `remote_host:remote_port`; key-only auth and host-key
  pinning still apply.
- Config v2 CLI/MCP/HTTP/shim selectors: `--environment` on `target-sbatch`,
  `target-shared`, `target-sbatch-test`, `target-draft`, `slurm-inspect` and
  `job-diagnose`; typed `--set` overrides; approve access-tree flags
  (`--access-json`/`--access`, `--access-target`, `--access-environment`,
  `--access-queue-*`, `--access-environment-limit`) plus optional
  `--resource-limit`, which cannot mix with base legacy `--job-limit`;
  optional `environment` on the six MCP tools' closed schemas; `--environment`
  on `computeMCP-slurm` `sinfo`/`squeue`/`sacct`; additive capabilities
  `capability_version=2`, `queue_environments`, `config_versions`,
  `environment_support`; sanitized preview/status/usage/effective-rights
  fields; raw preset markers rejected before dispatch.
- Config v2 documentation and fixtures: `examples/config-v2.example.toml`,
  `docs/config-v2.md`, updated `config.example.toml` (base legacy non-policy
  preserved, v2 commented), configuration/operations/provisioning/architecture/
  troubleshooting references, README, skill, and docs-contract tests covering
  real v2 example loading with synthetic tokens, CLI/MCP surface sync,
  links/anchors and security/rollback/clean-start/site sections.
- Locked preset and queue-limit support in the setup wizard, config renderers,
  drafts and installer: optional keyword-only preset definitions and client
  grants can be rendered by setup; deterministic JSON/TOML answers files work
  through `COMPUTEMCP_SETUP_ANSWERS` for non-interactive runs with prompt-time
  validation; all unset optional keys are written as commented
  `# key = default` discovery lines with short documentation hints and no
  active duplicates; drafts deny alias selectors and never emit preset tables;
  installer fragments reject preset tables while root/client preset tables and
  comments are preserved.
- Operator job release for proven-unsent or confirmed-absent jobs:
  admin-only `computeMCP-gatewayctl job-release <job_id> --reason TEXT
  [--confirm-absent] [--scheduler-evidence TEXT]` and
  `POST /v1/jobs/{job_id}/release`. Proven-unsent reserved intents also abort
  automatically on dispatch failure, restart reconciliation and cancel. A
  stuck `submission_unknown` record without a scheduler id requires explicit
  confirmation and scheduler evidence, runs a fresh binding check, refuses any
  record with a scheduler id, and records reason, operator and evidence in the
  terminal payload and audit log.
- Managed Slurm policy clean start: config v2 is required for queues,
  queue-local environments, presets, queue limits, resource pools, inspection
  and accounting; versionless configs accept only base legacy non-policy
  target/client settings, and a policy key on v1 fails load with a
  `config-version = 2` hint. There is no migration tool; users write config v2
  fresh. Canonical queues live under `[targets.X.queues.<alias>]` with nested
  `.limits`, optional node/allocation/stage replacements and queue-local
  environments; aggregate `[resource_pools.<name>]` supports partition and
  client narrowing, durable cross-target admission, resource accounting and
  rolling rate limits. The removed legacy v1 policy schema is not accepted.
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
  `slurm_capabilities` in `computeMCP_status`, and enrollment approval with
  base legacy `--job-limit` or config v2 access-tree flags
  (`--access-json`/`--access`, `--access-target`, `--access-environment`,
  `--access-queue-*`, `--access-environment-limit`, optional
  `--resource-limit`).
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
  config v2 examples for queues, queue-local environments, resource pools,
  inspection fields, per-queue tests, client access trees and draft/pagination
  defaults in `config.example.toml` and `docs/slurm-managed-queues.md`,
  including the C05 worked 1/2/4-GPU include example.
- New CLI shim entry point `computeMCP-slurm = compute_mcp.slurm_cli:main` and
  packaged bundle manifest/helper data in the wheel.
- `cpus` and `memory` in `[targets.X.container]` and in environments limit a
  Docker container, with `0` for no limit. Until now it always got one core and
  20 GiB. A changed value reaches an existing container at its next start.

### Changed and compatibility notes

- Managed config v2 `slurm.sbatch` stages now accept only the provisioning
  helper allocation allowlist: unsupported names such as `requeue`,
  `mail-type` and `chdir` fail at config load, preview and plan, while base
  legacy non-policy `sbatch` syntax remains permissive. A total `ntasks` is
  divided by the allocated node count and must divide evenly to one task per
  node; `ntasks-per-node` is a per-node count. The managed Slurm parser emits
  corrected node-state flags, availability and partition counts under the
  unchanged `sinfo-delimited-v2` and `sacctmgr-delimited-v1` version strings:
  planned and degraded nodes remain available capacity, `sinfo -N` node counts
  derive from distinct accepted rows, and blank or unlimited `MaxNodes` reports
  `max_nodes = null` with `max_nodes_unlimited = true`. Consumers that relied
  on the old suffix labels or per-row `%D` counts should update expectations.
- Config v2 is required for all managed Slurm policy and never mixed:
  entry-only `config-version = 2`; a versionless file with any v1 policy key or
  v2-only marker fails closed naming `config-version = 2`. Base legacy
  non-policy configurations, unprofiled targets, Docker/non-Slurm targets,
  legacy dotted environments and shared behavior are unchanged. There is no
  migration tool; users write config v2 fresh. Canonical v2 targets reject raw
  preset markers before dispatch; there is no `--preset` flag; base legacy
  targets reject `environment`. MCP closed schemas reject `preset`.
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
- Base legacy targets keep a single-node ceiling of 1 unless
  `allocation.max-nodes` explicitly allows more nodes; the helper enforces the
  same bound through `COMPUTEMCP_MAX_NODES` (default 1). `proxy_jump` is
  accepted in the config v2 target schema for tunnel transport and rejected for
  direct transport. Managed stage restrictions apply only to config v2 targets
  with canonical queue stages, so base legacy targets keep legacy `export`,
  `reservation` and range `time` syntax.
- Target-level `idle_stop` is inherited only by environment targets; the
  declaring target's default container is not idle-stopped, and only
  environment containers on shared logins are watched.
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
  pool budgets apply to every alias job. Private preview and submit authorize a
  preset alias selector before body parsing, so an ungranted alias with a
  malformed body returns the same 404 as an unknown target while an authorized
  alias returns 400. Preset slot usage counts only schema-4 records on the
  planned physical target; preview quota fails closed with `state_inconsistent`
  on active-but-uncharged records and unavailable pools on mismatched pool
  membership.
- Route and capability mutations fail closed under reload races: refresh and
  stop re-read the target and re-check the operator-only route gate under the
  target lock before mutation; capability gates fail closed with `stale_policy`
  when a reload removed the target. Fakeroot login prepare and configure take
  the writable-sandbox lock before generation, build, configure and home
  writes, so a concurrent writer exits 75 and leaves files unchanged. Gateway
  lifecycle calls for `OBSERVE` and `CANCEL` use a 905 second client deadline
  matching the 900 second helper budget plus grace.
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
- Config v2 queues, queue-local environments, presets and resource pools
  require explicit client access entries and reject raw parameters, raw
  scheduler options, account/QoS/partition authority, scripts and environment
  overrides on managed paths. Base legacy unprofiled payloads remain only for
  compatibility.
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
  when surviving records are compatible. Keep the previous configuration active
  until the cutover is validated; never roll back quota state over live
  allocations, delete legacy deployment directories/job records/client homes,
  or rely on an old parser after a v2 failure. Full instructions are in
  `docs/config-v2.md`.
- Queue-limit and locked-preset rollback: deploy the new gateway before
  installing nested `limits` or preset tables because older strict parsers
  reject them rather than ignoring locks. Old v2 flat queue caps remain
  loadable; do not downgrade the gateway after installing nested limits.
  Schema-4 preset job records are rejected by old readers fail closed, so
  drain or finish affected records before downgrade; never silently rewrite
  schema 4 to schema 3 or redirect an alias job to a direct target.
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
  job bindings before cutover. Roll back by freezing new dispatch and probes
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

- Configuration loading now enforces exact TOML types and bounded ranges in
  both base legacy and config v2 files: boolean fields accept only
  `true`/`false`, integer fields reject booleans and numeric strings, array and
  argv fields reject bare strings, and ports, counts and timeouts must be in
  range. Errors name the offending config path. Previously tolerated
  coercions fail closed at load.
- Canonical config v2 Slurm targets with runnable queues now require
  `[targets.<name>.bundle]` in addition to `[targets.<name>.container]`;
  discovery-only stub targets may omit the bundle and advertise no preview or
  submit. `container.storage-root` and `home_base` must be absolute safe paths
  validated at load (no `.`/`..`, repeated slashes or `$HOME`/`~`; one trailing
  slash is normalized away).
- Resource pool partition caps on a referenced pool must name a physical
  partition used by a canonical queue or stub on that pool; unused or mistyped
  caps fail load while stub/test caps remain valid. `shared-create = true` is
  validated at load against a canonical Slurm target with a pinned runnable
  shared queue, positive target and queue max-jobs, `shared-use = true` and a
  named grant for the shared default environment.
- Locked preset discovery and authorization intersect explicit grants with
  load-time validated queue/environment candidate pairs; invalid candidates are
  excluded from discovery and return `not_found`. Inspection, draft and
  discovery capabilities now require at least one visible queue, so anchor-only
  and alias-only clients advertise no inspection.
- Shared-job reuse now compares the frozen deployment identity digest
  (including host pin, `home_base`, `container.storage-root`,
  `container.host_home` and target `clean_home`) with the requested plan.
  Rotating any of those settings reports `settings_conflict` in
  preview and `shared_profile_conflict` (409) from `/shared` while the old
  shared job stays active; after it terminates, a new shared plan and job are
  created. Prior frozen identities that lack `container.host_home` or target
  `clean_home` fail closed for shared reuse and reconstruction instead of being
  silently reused.
- Config writers (`setup` renderers and client-appending writers) now render
  literal dotted target, client, pool, partition, queue, environment, preset
  and access names as quoted TOML key components, so generated files
  round-trip through TOML parsers as literal names. Bare identifiers stay
  unquoted.
- Slurm inventory parsing accepts `ALLOCATED+`/`ALLOC+` completing states,
  maps node-state suffixes per Slurm's table (`*` not_responding, `~`
  powered_off, `#` powering_up, `!` pending_power_down, `%` powering_down, `$`
  maintenance, `@` pending_reboot, `^` reboot_issued, `-` planned, `?`
  degraded) with compact base aliases, and counts planned/degraded nodes as
  available capacity. Malformed `sinfo -N` rows are isolated with bounded
  limits (at most 64 skips and 10 warnings) while all-malformed, over-limit and
  conflicting duplicate pages fail closed; partition node counts derive from
  distinct accepted rows, and `own_associations` splits comma-separated QoS
  lists and intersects each literal entry with the test policy.
- Managed Slurm helper environment and transport: the gateway wires
  `COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH` (alias
  `COMPUTEMCP_SLURM_HELPER_PATH`) and `COMPUTEMCP_SLURM_CONF` into direct and
  mux helper launches, composes scheduler `PATH` from trusted tools/site
  directories plus fixed system directories, derives `HOME` from the account
  database, exports `SLURM_CONF`, and strips inherited `SLURM_*`. Batch and
  container scripts append missing fixed system directories to `PATH`, and the
  batch script recovers a stripped `HOME`. Login provision hooks run once
  before Slurm/prerequisite detection and for `attach`/`shell`. `TEST_ONLY`
  parses estimates from sanitized stdout and stderr combined and rejects any
  completed non-zero test-only exit instead of treating it as inconclusive.
- Federation cluster scoping and legacy job states: scancel, sacct recovery,
  relay and shell `srun` carry the tracked `--clusters=<cluster>`, the attach
  reuse key includes it, and legacy observe/provision distinguish state-query
  failures as `unavailable` (never terminal) while requeue, signal, stage,
  reservation-hold, suspend, canceling, power-up, `SPECIAL_EXIT` and unknown
  states stay non-terminal.
- Managed sbatch option and task-layout validation rejects unsupported option
  names at config load, preview and plan verification, and computes effective
  tasks per node from a total `ntasks` divided by the node count with
  divisibility and one-task-per-node enforcement.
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
- Base legacy targets without an explicit `allocation.max-nodes` keep a
  single-node ceiling of 1 in planning and in the provisioning helper;
  multi-node requires explicit `max-nodes` or a config v2 queue bound. The
  config v2 target schema accepts `proxy_jump` for tunnel transport, managed
  stage controls apply only to config v2 targets, and target-level `idle_stop`
  stops environments without stopping the declaring default container.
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

- Managed sbatch stages now reject the submission-only options `comment`,
  `job-name`, `output` and `error` at configuration load, preview, plan
  verification, rendering and binding because the managed binding renderer
  owns them. Base legacy and unmanaged templates keep permissive syntax and
  legacy test-only stripping of those four options. Previously accepted
  managed configurations that set them now fail load until the options are
  removed.
- Setup and config writers harden bootstrap and generated output: a failed
  `--bootstrap` (including `--force` and malformed token files) restores
  overwritten config, token, operator token and target include files with their
  prior content and mode and removes only files created by that run.
  Client-append writers restore the original config on any post-write validation
  failure, including a missing or malformed explicit token file; TOML-aware
  `append_token_hash` and `append_include` preserve comments, quoting and
  multiline arrays without a trailing comma, validate the reparsed table and
  reject malformed files without mutation. Wizard paths reject trailing
  slashes and non-canonical deployment roots while the loader still normalizes
  one trailing slash; memory values render as canonical quoted whole-MiB
  `"<MiB>M"` strings and zero pool-partition/client `resource_limits` memory
  renders as `"0"` while queue/test memory caps still require at least 1 MiB;
  `node.memory` is a non-empty memory string at target and queue scope (a bare
  TOML integer is rejected); manual Slurm option values reject floats, tables,
  dates, `null` and arrays containing bool or float at load and render;
  `bundle.deploy-dir`
  accepts only absolute paths or exact `$HOME`/`~` prefixes. Docker
  `container.memory` rejects fractional, sub-MiB, non-finite and overflowing
  values, and resource-limit writers accept zero or whole-MiB memory strings
  while rejecting unknown dimensions, non-literal pool names and out-of-range
  counts.
- Gateway submission and reconciliation races are closed. Dispatch persists a
  durable lease with a unique `dispatch_owner` during scheduler I/O, rechecks
  the policy revision, plan
  identity and frozen preset binding immediately before transport submit with
  no await gap, and refuses in-flight operator release with HTTP 409. A
  same-host live pid with matching start ticks stays authoritative after lease
  expiry. An authorization failure after the submitting marker is written
  clears the lease and quarantines a charged `authorization_failed` record, and
  reconciliation reloads under the guard and preserves a concurrent live lease.
  A late acknowledgement for a released or absent terminal record quarantines
  and reopens it as `submission_unknown` with `accepted_after_terminal` and the
  charge retained for one-time reconciliation; a conflicting scheduler id for a
  terminal record reopens it as charged `submission_unknown` with
  `scheduler_id_conflict` and preserved superseded terminal evidence. Stop
  rechecks durable state before and after `scancel`. Durable store locks use a
  persistent flock guard with token and inode fencing, publish atomically with
  a guarded no-hard-link fallback, and corrupt or unreadable locks recover as
  stale only without deleting a renewed live lock or one owned by a live local
  process.
- Job records and preset retargeting fail closed. Schema 3 and later records
  require a non-empty correlation token and matching scheduler binding, and
  schema-4 records require a matching stored preset selector and deployment
  identity target metadata. Retargeted alias jobs keep stored-identity
  visibility and cleanup, alias slot counters are keyed by physical target so
  old-target jobs do not consume retargeted grants, and scoped administrators
  need the record target ACL for release. Private slot counters apply only to
  private jobs and never block shared creation.
- Gateway and CLI validation and ACL boundaries are tightened. Malformed or
  non-object JSON bodies, missing parameters and bad integers return 400
  `invalid_request`; `job-diagnose` accepts an owner or an authorized
  operator/admin with target access; route stop and refresh on shared routes
  require an administrator; `gpus-per-node=0` is accepted structurally for
  CPU-only presets; managed `target-shared --dry-run` carries
  `kind = "shared"`; and enrollment resource limits are validated before any
  token or configuration mutation. Managed inspections honor an explicit
  `inspect_kinds` list, and deployed manifest `renderer_revision` or
  `inspect_kinds` mismatches fail closed.
- Slurm federation, cancellation and lifecycle behavior are corrected.
  Accounting rows include `Cluster`, federated `sacct` uses
  `--clusters=<cluster>` or `--local` with row filtering, and shell recovery
  persists and cross-checks the recovered cluster. The gateway threads a
  configured route, policy or unambiguous single-record cluster through all
  INSPECT operations; the helper scopes `sinfo` and `squeue` with
  `--clusters=<cluster>` and `sacctmgr` with `where cluster=<cluster>`. The
  legacy helper rebuilds `squeue` arguments on every state query with the
  current cluster, queries the tracked id with `--jobs --all --states=all` so
  hidden partitions and states are visible, treats only bounded
  invalid-job-id stderr as absence, consults accounting before declaring
  absence, and handles terminal and active rows consistently in observe,
  cancel and provision. Legacy cancel propagates a
  non-zero `scancel` exit and refuses on state or recovery query failure; the
  time parser accepts minutes above 59 and day forms with post-dash hours
  while rejecting non-zero seconds; protected scheduler-id row matching uses
  only the first delimited job-id field; and a signaled sbatch or test-only
  process is inconclusive rather than a rejection. Container start stops a
  started Apptainer instance or newly started Docker container after a
  post-start banner failure, the batch script marks start before invoking the
  container script, fixed system `PATH` directories are restored under a
  minimal scheduler export, the login hook runs once for `attach` and
  `shell`, and the mux uses the 900 second lifecycle timeout default with a
  905 second gateway client deadline for `OBSERVE` and `CANCEL`. Fakeroot
  login prepare and configure acquire the writable-sandbox lock before
  generation, build, configure and home writes so a concurrent writer exits 75
  and leaves writable, home and template files unchanged.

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
