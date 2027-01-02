# Changelog

All notable changes to computeMCP are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
semantic versioning.

## [Unreleased]

### Added

- Derived clean root mode: `root_mode = "clean"` is now valid with both
  `clean-image` and `image-digest` absent (derived) as well as with both
  present (operator, unchanged, and the clean SIF may name an image different
  from fakeroot). Derived clean snapshots the same environment's fakeroot
  generation's shared writable sandbox (preferred when its `<sandbox>.stamp`
  is valid and no `.writer` marker exists) or verified template manifest into
  an immutable `0444` `base.sif`, stripping host identity, home keys, runtime
  state and stale Dropbear files, creating `/computemcp/workspace`, injecting
  a fresh Dropbear host key and startscript path, building with `apptainer
  build --fakeroot`, accepting either an operator-owned SIF (`chmod 0444`) or a
  root-owned SIF from a setuid Apptainer build (regular, non-setuid/setgid, not
  group/other writable and readable, never chmodded; any other owner or unsafe
  mode fails closed), and publishing atomically under the generation lock. The manifest records
  `clean_source="derived"`, `derived_source_revision`,
  `source_identity.kind="derived-sandbox"` (`verified=false`),
  `derived_source={kind,generation,stamp}` and `sif_digest`. Settings emit
  `COMPUTEMCP_CLEAN_SOURCE` and `COMPUTEMCP_DERIVED_SOURCE_REVISION` only for
  clean mode (legacy clean settings without `CLEAN_SOURCE` infer operator when
  both clean keys are present); bundle manifest capability `derived_clean_v1`
  keeps `bundle_revision` 8 and is enforced as a fail-closed gateway preflight
  (`unsupported_capability`) before derived clean dispatch. One-key clean configs, explicit local/recipe
  image or build-location, non-Apptainer runtimes and a queue-local host pin
  are rejected for derived clean. A request `root_mode="clean"` on an
  environment whose `root_mode` is unset or explicitly `fakeroot` also
  resolves to derived clean when both clean keys are absent, the runtime is
  Apptainer, image/build-location are inherited and no `host_key_sha256` pin
  is set; operator clean keeps operator clean and a request `fakeroot` over a
  clean environment stays refused. Existing derived snapshots are reused when
  kind and stamp match and rebuilt in place under the lock when the stamp
  changes; start and headless run verify manifest, `sif_digest` and stamp
  without building or taking the generation/writer lock and fail closed on
  missing/tampered/stale artifacts (`Missing materialized clean base`,
  `Deployment manifest missing`, `Clean snapshot mismatch`, `Clean snapshot is
  stale`). Derived clean jobs stay lock-free and parallel; operator clean and
  its preview/plan/deployment digests and manifest fields are unchanged.
- `prepared_sandbox: true` read-only reuse of a prepared Apptainer fakeroot
  sandbox. After a writer job installs into the persistent writable sandbox (by
  hand or with `sudo apt-get`/`sudo dpkg`), follow-up private Apptainer
  fakeroot jobs with `prepared_sandbox: true` (`target-sbatch
  --prepared-sandbox`, MCP `prepared_sandbox`, HTTP `/preview` and `/sbatch`)
  start that sandbox read-only with `--fakeroot --containall
  --writable-tmpfs`, no `--writable`, no sandbox `flock`, no configure and no
  data-destination preparation. Root filesystem writes go to a per-job tmpfs
  upper layer discarded at job exit (`/run` and `/tmp` are per-job binds);
  durable results belong on an approved `rw` data mount, the workspace or
  `$HOST_HOME`. Preview and the job record echo `prepared_sandbox: true` only
  when set; readers report `writable_concurrency: null` and `queue_behavior:
  parallel`, are excluded from `active_writers`/`queued_writers` and still
  occupy one private job slot. Refusal codes: 400 `invalid_request`
  (non-boolean value; shared job `prepared_sandbox is only permitted for
  private jobs`), 422 `plan_invalid` (`prepared_sandbox requires Apptainer
  fakeroot root mode` for clean root mode and Docker/Podman), 409
  `sandbox_busy` (gateway admission, authoritative cross-node: a reader is
  refused while a same-key writer is non-terminal and a writer is refused while
  a same-key reader is non-terminal; readers overlap each other). Helper exits:
  2 (invalid `COMPUTEMCP_PREPARED_SANDBOX`, non-Apptainer-fakeroot, headless
  without a reader marker), 75 (busy or duplicate marker), 1 (overlay probe or
  sandbox verification failure). Shared-storage backstop markers
  `<WRITABLE_SANDBOX>.writer` (0600, `O_CREAT|O_EXCL|O_NOFOLLOW`) and
  `<WRITABLE_SANDBOX>.readers/<JOB_ID>` (0600 under a 0700 directory) fail
  closed; a stale `.writer` blocks both roles until an operator removes it and
  a stale reader marker is pruned by the next writer only when the job state
  directory carries `terminal.json`. The in-container overlay probe fails
  closed: `/` in `/proc/self/mountinfo` must be `overlay`/`fuse-overlayfs` and
  a rootfs probe write must succeed, else exit 1 with `prepared_sandbox
  requires a writable tmpfs overlay: <detail>` (Apptainer silently disables
  `--writable-tmpfs` on incompatible lower filesystems; GPFS needs
  `fuse-overlayfs`; no fallback to `--writable`). The tmpfs upper layer is
  bounded by the 64 MiB `sessiondir max size` default (larger rootfs writes
  fail ENOSPC). Settings key `COMPUTEMCP_PREPARED_SANDBOX` (`1`/`0`, emitted
  only for readers) is allowlisted and value-checked; bundle manifest declares
  `prepared_sandbox_v1` without changing `bundle_revision` 8; plan and intent
  digests include the flag only when true.

### Fixed

- Apptainer writable-sandbox data-mount cleanup no longer removes a destination
  directory a live job may have mounted: pruning now runs quiescent with
  respect to the writable-sandbox lock (reusing an inherited fd 6/7 lock or
  taking it without waiting), the invoking job's own marker is checked and
  kept while live, cross-node probes under a busy lock and missing owner state
  fail closed by leaving the empty destination tracked, and own references are
  released only after runtime teardown is proven (an instance stop returned 0,
  or a readable instance list proves absence for a direct-interactive start
  whose recorded writable-lock holder PID is live; headless exec stays
  fail-closed because an absent instance does not prove the exec process
  ended, and an unreadable list or a missing/failing awk leaves teardown
  unproven; a failed or unverified stop fails closed and keeps the detached
  writable-lock holder alive as the live marker anchor so a later cleanup
  cannot invalidate the marker and prune a possibly mounted destination;
  data-enabled managed interactive starts also spawn that holder with a
  duplicate of the allocation's writable-sandbox lock). Tracked
  destinations are re-asserted host-side immediately before the bind
  set is mounted for both v2 and legacy headless Apptainer writer runs
  (never inside the container verifier), and a `mount_verify_unavailable`
  destination `stat` failure now reports its errno class, destination state,
  parent presence/listing and raw `stat` error instead of a single conflated
  message.
- Apptainer headless jobs now keep working GPU runtime paths under
  `--cleanenv` (which clears the host environment while preserving the
  image/definition environment): the in-container command launcher is a fixed
  POSIX `/bin/sh` prelude that rebuilds `LD_LIBRARY_PATH` from explicit job
  entries, existing container GPU directories (`/.singularity.d/libs`, NVIDIA,
  AMD ROCm and Intel oneAPI) and the preserved base value, and merges `PATH`
  from module entries, existing GPU tool bin directories, base `PATH` and
  fixed system directories; Docker/Podman headless runs apply the same merges
  (their base `PATH` is the fixed system PATH forced by `docker_run`, not
  arbitrary image ENV PATH entries), strip loader/fakeroot keys, validate
  `ONEAPI_ROOT` as an absolute normalized path, and honor an explicit job
  `ONEAPI_ROOT` while preserving a base `ONEAPI_ROOT` in the child env before
  their clean `env -i` exec. Policy rejects `LD_PRELOAD`, `LD_AUDIT`,
  `COMPUTEMCP_*` and shell-init keys from user `env` maps; the wrapper
  preserves `--pwd`/data-mount verifier ordering, strips loader keys
  defensively plus container/fakeroot keys (`FAKEROOT*`, `FAKED_MODE`, sudo
  marker), and forwards host device visibility variables
  for NVIDIA, AMD and Intel in headless runs and Apptainer interactive starts
  (Docker/Podman interactive SSH sessions do not inherit container `--env`
  values). Apptainer AMD uses `--rocm` without duplicate
  device binds, Intel uses `/dev/dri` only (GPU libraries/tools come from the
  image/workspace/data; no automatic host `/opt/intel/oneapi` bind that could
  fail or mask image content), and the headless `env` map accepts module/MPI
  variables (64 entries / 2048 bytes/value / 8192 bytes total) plus a validated
  colon-separated absolute-directory `PATH`. The live Apptainer CI matrix
  verifies pulling a host `environment-modules` OpenMPI environment into a
  clean container.

### Changed

- Removed the stale `docs/boundary-inventory.md` and `docs/typing.md`
  contributor snapshots; the schema models, tests, `pyrightconfig.json` and
  rendered documentation now state the current boundary contracts.
- Managed Apptainer fakeroot jobs now defer login-side writable-sandbox/home
  configuration for interactive and headless jobs alike (freshly writing a
  per-job `writable-deferred` marker) and wait for the persistent writable
  sandbox lock on the compute node with a bounded, interruptible deadline
  honoring `SLURM_JOB_END_TIME` and `COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS`
  (default 3600 s, maximum 86400 s; setting allowlisted/validated and emitted
  by `write_settings`).
  Concurrent submissions serialize while they contend for the writable-sandbox
  lock on the same compute node instead of exiting 75, while deadline expiry
  still exits 75 with a timeout message and SIGTERM/INT releases without
  starting a container. The lock is an OS `flock` on
  `<WRITABLE_SANDBOX>.lock`; its exclusion holds per compute node and does not
  exclude same-key writers on different nodes where `flock` does not coordinate
  nodes (measured on rosi GPFS: three same-key pairs ran concurrently).
  Docker/Podman (interactive and headless), clean root mode and
  `prepared_sandbox` readers run in parallel; direct/manual start/configure
  contention keeps exit 75. Usage reports and preview advertise additive
  `writable_concurrency` (1 for Apptainer fakeroot, null for clean, other
  runtimes and `prepared_sandbox` readers), `active_writers`/`queued_writers`,
  and preview `queue_behavior` (`serialized`/`parallel`) without changing
  max-jobs admission; readers are excluded from writer counts and still occupy
  one private job slot.
- Documented `computeMCP_exec` timeout and long-running command semantics in
  the tool description, schema description, agent skill and README: the call
  is synchronous, the omitted timeout uses gateway `server.exec_timeout`
  (default 900 s), explicit timeouts accept any finite number with no
  tool-level upper bound (zero/negative expire immediately), and a timeout
  returns HTTP 502 plain text `remote command timed out` with partial output
  discarded and no resumable handle. The MCP tool call fails with an error on
  that response; `computeMCP_exec` routes gateway requests through the
  structured MCP error helpers, so the timeout surfaces a structured
  `GatewayToolError` (`http_502`, `remote command timed out`) without partial
  result fields, and client-side HTTP deadlines surface a structured
  `gateway_unavailable` timeout error. For a positive explicit timeout the MCP
  client waits up to `timeout + 30` seconds. Multi-minute commands belong in
  persistent `computeMCP_session_*` sessions or Slurm `job_*` jobs; no async
  exec handle
  was added, and callers passing small timeouts see no change to timeout
  forwarding.
- Gateway request validation now uses structured boundary models on the wired
  routes `/v1/targets/{target}/slurm`, draft revoke and confirm, job diagnose
  and release. Those five closed-body routes already rejected unknown keys in
  the base commit through `_require_allowed_fields` with code `invalid_request`
  and HTTP 400; unknown-key rejection itself existed before. The observable
  difference for invalid requests is the `message` text, which now names the
  offending field paths (for example `gateway.slurm: invalid request (x: Extra
  inputs are not permitted [extra_forbidden])`), while the base messages were
  terse strings such as `request has unknown fields` and `'max_bytes' must be
  non-negative`; code `invalid_request` and HTTP 400 stay the same. Exec,
  session and file routes keep ignoring unknown top-level keys and their
  documented scalar coercions, and all documented and tested payloads were
  verified unchanged.
- Protected config v2 container host identity now also covers managed Docker
  jobs: the per-generation `<image-dir>/identity` directory stores a protected
  `ssh_host_ed25519_key` (`0700` directory, `0600` key, `0644` public key),
  created under a lock at prebuild/first start, and Docker containers bind the
  directory read-only at `/run/computemcp-identity` while the entrypoint stages
  a root-owned `0600` copy for sshd. This lets a queue-local environment pin
  one stable host key across jobs for both Docker and Apptainer, while the
  protected source remains outside writable layers.
- The Docker runtime entrypoint now adjusts an existing image account
  (`container_user`) to the host home owner's UID/GID when the target UID is
  free, instead of refusing to start; a UID collision with another image
  account still fails closed with an actionable error, and the bind-mounted
  home and SSH file ownership update to the adjusted IDs.
- Managed Slurm binding now uses the single non-secret job-name token
  `computemcp-<20hex>` derived as `sha256("computemcp-job-name-v1:" + job_id)[:20]`
  in the canonical `JobName` (31 characters) mirrored by gateway and helper.
  The `--comment` correlation binding, durable `sacct Comment` validation,
  `squeue %k` binding field and canonical JobName prerequisite
  are removed. Scheduler binding requires the exact canonical job name, plain
  decimal scheduler id, partition, user, cluster, unique allocation row and
  strict accounting timing; comments are ignored. Renderer revision is
  `computemcp-slurm-renderer-v3`, helper parser
  `computemcp-slurm-ops-parser-v8`, binding parsers `squeue-binding-v4` /
  `sacct-binding-v4`, manifest capability `job_name_binding_v1` and
  `bundle_revision` 8. Old comment-based rendered argv and old
  `computemcp-job-<job_id>` names fail closed; no dual mode exists.

### Added

- Admin approval of a pending data request whose source directory is missing
  now creates that single-level directory on the target over the already-open
  route as the route account after pre-validating the canonical parent-derived
  candidate against protected paths, then re-probes and approves normally.
  Approval validates destination/mount selection and request state before
  calling `DATA_CREATE_SOURCE`, so deterministic approval rejection (for
  example protected mount-at or label/identity/bind conflict) leaves the target
  filesystem unchanged, and same-request decisions are serialized in the
  gateway. Only a path reported missing by `DATA_PROBE` is created: an existing
  directory (including a symlink resolving to one) follows normal
  existing-source approval, an existing file or other non-directory returns
  `data_source_not_directory`, and a dangling symlink is never created
  (`data_source_missing`). The new typed helper operation `DATA_CREATE_SOURCE`
  (`target_path`, `expected_parent`) requires the parent to already exist and
  be writable/searchable, creates with mode `0755` masked by the route account
  umask under the canonical `expected_parent`, never creates parents
  recursively, and itself refuses any existing target (file, directory or
  symlink) with `data_source_changed`; missing/non-directory/unwritable
  parents, canonical-parent mismatch, protected candidates
  (`data_source_protected`), mkdir failures and missing capabilities fail
  closed with existing data error codes. `DATA_PROBE` remains read-only and its missing-directory records add
  `parent_canonical_path`, `parent_exists`, `parent_is_directory` and
  `parent_writable`. The bundle adds capability `data_source_create_v1` and
  manifest operation `DATA_CREATE_SOURCE` at remote cost 0, and bumps
  `bundle_revision` to 4. Old deployed helpers/manifests/mux peers stay
  parseable but missing-source approval fails closed with
  `data_capability_missing`/unsupported capability and requires a redeploy;
  deploy the gateway before bundle revision 4 because an old gateway rejects
  the unknown manifest key or operation fail-closed. Scope is pending data
  request approval only: proactive `data-grant`, repeat-approval retries,
  `DATA_PROBE`, `DATA_ACTIVATE`, compute-node and container job startup and the
  data gate never create or repair missing source directories, and runtime
  activation/startup still fails closed on a missing source.
- Persistent writable Apptainer sandbox data-mount conflicts now atomically
  quarantine pre-existing sandbox-local directory/file leaves into
  `<sandbox-parent>/data-mount-quarantine/q-*/payload` with a strict 0600
  manifest, structured `destination_quarantined` warning, idempotent recovery
  (including manifest-less crash windows and preserved entries from a recreated
  sandbox inode) and fail-closed symlink/special-file/live-owner/cross-device/
  tamper checks; clean SIF and Docker image content stays fail-closed. Every
  expected data mount is verified active in the runtime namespace
  (`/proc/self/mountinfo` mountpoint and ro/rw options plus destination source
  dev/inode) before interactive ready/endpoint publication or headless user
  execution, with data-enabled headless Apptainer and Docker runs entering the
  requested cwd only after verification (Docker wrappers check a read-only
  mount spec). Consumed data activation leases recheck expiry before mount.
- An administrator can suspend a target with `target-disable` and resume it with
  `target-enable`, or with the new target key `enabled`. A suspended target is
  not dialed and refuses every operation with `target_suspended` (409); client
  grants and running Slurm jobs stay.
- An administrator can undo the approval of a client with `client-revoke`. It
  removes the client block and token hash, closes the sessions of the client and
  ends its running commands and transfers. `clients` reports `can_revoke`.
- Agent-only bundle targets: with `agent_path` and no key file, the key that the
  login host accepts is also the one authorized and used in the container.
  `client_key_sha256` optionally restricts a target to one agent key.
- `computeMCP-vault-signer` and a systemd user unit serve the SSH keys of a Terok
  vault to the gateway, with one agent socket for each target.
- Read-only headless artifact and full-log retrieval for completed managed
  private headless jobs without allocating a second job, opening an
  SSH/container endpoint, starting a container or mutating job state. MCP adds
  `computeMCP_job_artifacts(job_id, mount, path="", recursive=false,
  cursor=null, limit=50)` and
  `computeMCP_job_artifact_download(job_id, mount, path, local_path)`;
  `computeMCP_job_logs(job_id, stream="both", offset=null, limit=null)` is
  extended additively with raw log-file byte-offset paging (`offset`/`limit`,
  limit 4..32768 default 32768, `limit` without `offset` rejected); the
  legacy 32 KiB tail, its codes and its parser tolerance remain unchanged.
  HTTP adds `GET /v1/jobs/{job_id}/artifacts` and
  `GET /v1/jobs/{job_id}/artifacts/read` and extends
  `GET /v1/jobs/{job_id}/logs` with `offset`/`limit`. Retrieval accepts only
  the recorded `workspace` or exact recorded `data_...` handle and relative
  POSIX paths, rejects traversal/absolute/control paths and symlink
  entries/roots with descriptor-relative `O_NOFOLLOW` opens and device/inode
  checks, and returns current live bytes (`sha256` per page/download,
  `bytes_read`, `size`, `offset`/`next_offset`, `eof`/`complete`/`truncated`,
  guarded `result`). There is no completion snapshot, TTL, gateway copy or
  gateway cleanup; changed, added or removed files after completion are
  visible, and mid-read or between-page mutation returns `artifact_changed`.
  Artifact listing is bounded to 5000 entries and depth 8 with canonical
  base64url cursors <= 4096 chars, page size 1..100; artifact read pages are
  1..65536 bytes; log paging cuts only at valid UTF-8 scalar boundaries or
  bounded ANSI CSI sequences (1024-byte cap, raw page at most `limit + 1024`
  only to complete a CSI starting at the page offset), reconstructs full
  sanitized logs across pages, has no checksum, and guards result metadata on
  every page. Headless log reads (legacy and paging) and artifacts are
  owner-only with no administrator bypass (foreign/unknown/admin non-owner
  return 404); non-headless logs keep existing admin behavior. Data-mount
  retrieval requires a valid recorded plan digest, rechecks current grants
  before and after the helper result and binds the persisted plan digest;
  shared workspace scope rechecks current shared-use before and after, while
  private workspace requires the recorded workspace selection. New safe codes
  and statuses include `job_not_started`, `job_expired`, `job_unavailable`,
  `mount_not_selected`, `artifact_not_found`, `artifact_changed`,
  `incomplete_binding`, `target_mismatch`, `unsupported_capability`,
  `symlink_rejected`, `invalid_cursor`, `data_grant_revoked`,
  `data_access_denied`, `data_not_found`, `data_source_changed` and
  `shared_data_access_conflict`. Retrieval requires a live target route
  (`target-open`), a live helper and deployed capability `job_artifacts_v1`
  (current bundle `bundle_revision` 8, helper protocol 1, mux protocol 3,
  operations unchanged; the gate is the manifest `job_artifacts_v1` boolean,
  added in bundle revision 3); `job_artifacts_v1` is advertised in helper
  `--capabilities` and the manifest. Upgrade the gateway before the bundle: an
  old gateway rejects the unknown manifest key fail-closed, a new gateway on an
  old deployed manifest treats the capability as false and rejects
  artifacts/paged logs with `unsupported_capability` while legacy
  logs/`OBSERVE`/`SUBMIT` remain functional, and an old helper rejects new
  fields as `unknown_field` without silent fallback; the bundle content digest
  triggers redeploy. Audit gains
  `job_artifacts` and `job_artifact_read` operations without relative paths,
  file bytes or host paths. Unit/HTTP/live tests cover exact small/large
  workspace and data-handle bytes, mutations after completion, logs over
  32 KiB, traversal/symlink/foreign/unrecorded/revoked/shared-workspace
  revocation, expired/unavailable/route-closed codes, old-manifest capability
  gating, unchanged job/scheduler ids, MCP stdio tools and Docker/Podman/Apptainer ×
  host-key `off`/`secured` live cells (all six cells).
- Operator-approved research-directory grants and explicit per-job data mounts
  for managed Slurm containers. Durable state under `<state-root>/data/` uses
  strict versioned Pydantic records (`schemas/data.py`: requests `dreq_`,
  resources/handles `data_`, grants `dgrant_`, client identity generations,
  mount plans with `sha256:<64hex>` digests and one-use activation records),
  exclusive locking, atomic replacement, a recoverable approval transaction
  journal, corruption fail-closed handling and bounded pagination/regex
  filtering. Request states are `pending`/`approved`/`denied`/`cancelled` and
  grant states are `active`/`revoked`; approved history survives revocation,
  client removal revokes/tombstones generations while token rotation preserves
  grants, and there is no automatic expiry or data deletion. Operator CLI adds
  `data-requests`, `data-request`, `data-approve`, `data-request-cancel`,
  `data-deny`, `data-revoke`, `data-grant` and `data-grants` (root `--client`
  selects credentials, `--for-client` is the list filter, `--json` is global)
  plus repeatable `--data-handle` on `target-sbatch`/`target-shared`. MCP adds
  seven `computeMCP_data_*` tools and optional `data_handles` on
  `computeMCP_job_start`/`computeMCP_job_preview` for private
  interactive/headless and shared jobs (at most 32 unique handles, normalized
  sorted order; omitted/null/empty means no mounts; no implicit mounts or raw
  mount options). HTTP adds the authenticated `/v1/data/*` routes and extends
  managed `/preview`, `/sbatch` and `/shared` bodies with `data_handles`; the
  read-only `computeMCP-slurm` shim, scheduler TEST_ONLY paths and drafts gain
  no data-mount surface. Pure path validation rejects files, protected
  roots/control/state/identity paths, bind delimiters, unsafe/overlong paths
  and protected/overlapping destinations while accepting group-owned research
  directories. Jobs freeze plans and audience in schema-6 records; shared jobs
  require compatible grants for the eligible non-admin shared-use audience,
  exact reuse matching and a per-client explicit attach ledger for jobless
  paths (`shared_data_access_conflict`/`shared_profile_conflict`). The shipped
  bundle advertises capability `data_mounts_v1` and typed helper operations
  `DATA_PROBE`/`DATA_ACTIVATE`; a compute-node activation gate revalidates
  sources and waits for a bounded one-use gateway decision before any
  container/user command, Docker/Apptainer argv arrays enforce `ro` without
  `-v` or unintended implicit binds, and headless `cwd` may lie under selected
  destinations. Revocation/release blocks future submissions and pre-activation
  queued jobs, reports affected `queued`/`in_flight`/`running` IDs, never
  deletes data or auto-remounts/restarts, and leaves already-running private
  mounts until they end or are explicitly cancelled; shared revocation denies
  new attaches and closes affected gateway sessions. Grants reference mutable
  storage, not snapshots: `ro` is enforced by the mount, not an external-writer
  guarantee; copied data/UNIX privileges/hard links remain outside the grant, and multi-node allocations
  still launch one container on the first allocated node. Unit/boundary,
  documentation-contract, live-stack fixture/scenario and skill updates are
  included; live-stack coverage exercises all Docker/Podman/Apptainer × off/secured
  cells plus direct/mux transport and restart/activation/revocation flows.
- Persistent PTY session foreground completion detection. Bash >= 4.4
  sessions are launched with a per-session rcfile on `/dev/fd/3` that emits
  private OSC 6973 markers (prompt/start/complete) parsed and stripped by
  `session_markers.py` before output reaches callers. Session read/get/list
  responses add `running` (`true`/`false`/`null`), `command_exit_status`, and
  `shell_integration`; `exit_status` keeps its shell-process-on-close meaning.
  `read(wait=...)` now also returns early when a foreground command completes
  even without visible output (including redirected commands), and a write
  ending in a newline reports `running=true` immediately. The bootstrap is
  delivered via POSIX `/bin/sh -c` so fish/csh/tcsh account shells parse only a
  simple command; non-bash shells, missing bash or a missing `/dev/fd` fall
  back to the plain login shell with `shell_integration=false`, `running=null`,
  and `command_exit_status=null` (a missing `/bin/sh` launches the account
  login shell). A session `cwd` is limited to 4096 UTF-8 bytes and rejected
  before any PTY work; when the integrated bootstrap would exceed the bounded
  SSH launch-command size, the session starts a cwd-preserving login shell
  without shell integration instead.
  No new MCP tools or request wire fields are added; `schemas/responses.py`
  gains optional `SessionView`/`SessionReadView` boundary models.
- Opt-in cleaned PTY session reads through the strict boolean `clean` field
  on `computeMCP_session_read` and `POST /v1/sessions/{session}/read`
  (default `false`). With `clean=true`, the response keeps the raw `data`
  field unchanged and adds `text` with plain display text from the decoded
  chunk: complete ANSI OSC/DCS/CSI and short ESC sequences, bracketed-paste
  markers and standalone BEL are removed, and `\r\n` is normalized to `\n`.
  Shell prompts and PTY echo remain, and cleaning is stateless per response
  chunk. Default reads are unchanged and include no `text` field.
- `computeMCP_targets(detail="minimal")` and `GET /v1/targets?detail=minimal`
  return a compact target-pick view with only `name`, `state`, `sharing`,
  `remaining_jobs` and `connected` (`state == "connected"`; `remaining_jobs`
  is `null` when usage is unavailable). The default `detail="full"` response
  remains byte-compatible with the previous target rows, and invalid `detail`
  values return `invalid_request`.
- Pydantic v2 boundary validation models under `src/compute_mcp/schemas/`
  (`base.py`, `mcp.py`, `gateway.py`, `settings.py`, `responses.py`,
  `records.py`), with `pydantic>=2.12,<3` as a direct runtime dependency
  (`mcp>=2,<3` already requires `pydantic>=2.12`, so this is not a new
  resolution step). Closed, strict models cover MCP tool requests and closed
  gateway JSON bodies; `ParsedTextRequest` with pure `parse_*` helpers covers
  environment and CLI text settings (the TOML loader in `config.py` remains
  authoritative and is not migrated); `ForwardResponse` is the
  forward-compatible base pattern for persisted records and sidecars, and
  `schemas/responses.py` models use their own local base with the same policy.
  Validation failures map to
  redacted `BoundaryError`/`FieldIssue` records with dotted field paths and
  never echo submitted values. Closed request models with aliased wire keys
  validate only the published wire names (`validate_by_alias=True`,
  `validate_by_name=False`). Backend capabilities are expressed as
  `typing.Protocol` contracts in `src/compute_mcp/contracts.py`.
- All 42 MCP tools validate raw arguments once at the handler top against their
  `schemas.mcp` model before any gateway call or side effect, and publish the
  closed model JSON schema with `additionalProperties: false`; the MCP SDK
  still builds its lax per-parameter argument model first. Wired gateway routes
  validate JSON bodies before side effects: exec (before any SSH connection),
  slurm, draft revoke and confirm, job diagnose and release, session
  create/write/read/resize, and file write/mkdir/remove/rename/chmod. Boundary
  tests cover model contracts, verbatim documented payloads, receiver ordering
  and static backend conformance (`tests/test_schemas_mcp.py`,
  `tests/test_schemas_gateway.py`, `tests/test_schemas_records.py`,
  `tests/test_schemas_settings.py`, `tests/test_validation_boundaries.py`,
  `tests/test_mcp_boundary.py`, `tests/test_contracts.py`,
  `tests/test_data_paths.py`).
- Staged Pyright static checking with `pyrightconfig.json` enforcing `strict`
  mode over the boundary schema package (`base.py`, `mcp.py`, `gateway.py`,
  `settings.py`, `responses.py`, `records.py`, `data.py`), `contracts.py`,
  `validation.py`, `data_paths.py` and their strict boundary tests at Python
  3.11/Linux settings. Pyright 1.1.414 is available through the new `typecheck` optional
  dependency group for development and CI only. A new `typecheck` CI job on
  Python 3.12 runs `python -m pyright`, and a `boundary-tests` job runs the
  eight boundary test modules on Python 3.11, 3.12 and 3.14. Legacy modules,
  scripts and other tests stay outside the strict scope until migrated
  (measured baseline: 3241 errors in `basic` mode over 173 files).
- Contributor typing guide `docs/typing.md` and boundary inventory
  `docs/boundary-inventory.md` covering schema placement, strict model rules,
  protocol conformance, validation redaction, error mapping, the strict Pyright
  scope, local checks, per-boundary compatibility notes and remaining migration
  work.
- GitHub-hosted live-stack CI on `ubuntu-24.04` (`.github/workflows/live-stack.yml`,
  `scripts/ci/live_stack/`, `tests_live/`): the matrix over Docker/Podman/Apptainer
  and host-key `off`/`secured` modes provisions a localhost SSH route, real
  single-node CPU-only Slurm (`CPUs=2`, no GRES/GPU), Munge, real MariaDB +
  `slurmdbd` accounting (cluster `cmcp-live`, account `live`, verified with a
  probe job in `sacct`), real Docker/Podman/Apptainer runtimes, a non-Slurm
  direct target sharing the localhost route with isolated storage/shared home/bundle,
  and a real gateway using config v2 with the shipped bundle, mux and relay.
  Protected per-generation container host identities are prebuilt and pinned
  in secured mode for both runtimes (Apptainer Dropbear key; Docker ed25519
  OpenSSH key bound read-only and staged root-owned), while off mode exercises
  the legitimate `host_key_check = "off"` operator path; the direct target uses
  `accept-new` first-contact pinning written back to config in secured mode.
  Live tests cover target open, private/shared job preview/start/wait/status/
  inspect/test-only/diagnose, exec, file upload/download/tar, PTY sessions,
  detach/reattach, cancellation with terminal job state and real `sacct` rows,
  concurrency and CPU/quota limits, direct-target route/persistence/host-key
  behavior, a headless shared-workspace write/read workflow, an Apptainer
  fakeroot `hello` apt install through the sudo shim, audit logs and the MCP
  tool surface; logs, accounting summaries and pytest artifacts upload with
  `if: always()` and cleanup always tears down MariaDB/`slurmdbd`/Slurm/Munge/
  daemons, containers and `/tmp/cmcp-live-*` state. Apptainer 1.6.1
  installation is checksum-verified and fails visibly when the host is
  unsupported. Live identity assertions distinguish Apptainer root-mapped
  fakeroot (root/UID 0) from Docker non-root `ubuntu`, and an explicit admin
  `operator` client cancels shared jobs and cleans up between capacity-sensitive
  tests by waiting for terminal job state instead of polling the node idle.
  The full CI workflow (`.github/workflows/ci.yml`) runs on pushes to `main`,
  pull requests and `workflow_dispatch` alongside the live-stack matrix, and
  its `slurm-shell` job includes the new Docker host-identity and live-stack
  helper tests. Documentation:
  [docs/live-stack-testing.md](docs/live-stack-testing.md).
- Apptainer fakeroot sandboxes keep a minimal `/usr/bin/fakeroot` wrapper for
  Dropbear login/setuid/account switching in the root-mapped user namespace
  without subuid mappings; the configured login shell, SFTP subsystem wrapper
  and headless commands strip `LD_PRELOAD`, `FAKEROOT*` (including `FAKEROOTFUID`, `FAKEROOTFGID`, `FAKEROOTSUID`, `FAKEROOTSGID`), `FAKED_MODE` and stale
  sudo-fakeroot marker variables and run without a global libfakeroot preload
  while preserving `PATH`, `CUDA_VISIBLE_DEVICES` and a valid
  `LD_LIBRARY_PATH`. `configure` installs a
  non-setuid `/usr/local/bin/sudo` shim for normal `sudo apt-get`, `sudo dpkg`,
  `sudo gpg`, `sudo tee /etc/...` and `sudo chown` workflows under a short-lived
  `/usr/bin/fakeroot` environment; it accepts `-E`, `-H`, `-n`, `--` and
  `-u root`/`-u 0`, rejects non-root `-u` and interactive `-i`/`-s`, preserves
  stdin/stdout and the exit code, strips stale fakeroot variables and avoids
  nested fakeroot unless live fakeroot state is present. Sandboxes carry a
  runtime contract marker so old global-wrapper v2 templates/writable copies
  fail closed and must be rebuilt by removing the stale generation; non-v2
  sandboxes are upgraded in place by `configure`. A bundle change updates the
  build helper revision and deployment generation. The prerequisite probe
  verifies the plain root-mapped user namespace and fails closed when
  unsupported.
- Streaming folder upload via `computeMCP_file_upload_tar` and
  `PUT /v1/files/upload-tar`: the MCP client streams a plain tar of a local
  directory in one request without a temporary archive file, and the gateway
  validates it incrementally before writing it to one existing target/job
  SSH exec channel running fixed `tar` extraction flags (and quoted `mkdir
  -p` for `parents=true`). Symlinks, devices, FIFOs, sockets, unsafe modes,
  absolute or `..` member paths and unsafe or empty/zero-record PAX headers
  are rejected; no SFTP channel or per-file request is opened. Extraction is non-atomic: malformed,
  truncated, cancelled, client-disconnected or mid-stream oversized uploads
  may leave earlier validated safe members extracted; a declared
  `Content-Length` over the limit is rejected before opening a channel.
  Legacy shared uploads use the connection channel budget/retry without
  discarding active shared connections, and long names via PAX or GNU longname
  metadata are accepted within coherent metadata limits while metadata-only
  PAX headers with ignored keys remain valid. Existing file endpoints and
  tools, including `computeMCP_file_upload_tree`, keep their signatures and
  behavior, and `max_body_bytes`, structured errors, job scoping and audit
  context apply unchanged.
- Headless private managed Slurm jobs with a target-scoped workspace. Additive
  private preview/submit fields `run_mode`, `command`, `env`, `cwd` and
  `workspace` are validated by policy without TOML schema changes; workspace
  paths are fixed at `<home_base>/<target>/workspaces/agents/<client>` or
  `/shared` and mounted at `/computemcp/workspace`, with the same path shared
  across queues of one target. Schema-5 job records persist the fields, skip
  endpoint publication, attach and detach, write `result.json`, and require
  bundle capabilities `headless_jobs_v1` and `target_workspace_v1`.
  Headless submissions capture Slurm stdout/stderr in the protected job state
  directory (`slurm-<id>.out` and `.err`) and expose bounded, sanitized tails
  plus the `result.json` summary through `computeMCP_job_logs` and
  `GET /v1/jobs/{job_id}/logs`.
- Config v2 is the only supported schema and is required for every
  configuration: the entry file must declare `config-version = 2` (and included
  fragments must never carry it). Versionless configs and config version 1 are
  rejected. There is no migration tool, so config v2 is a clean start written
  fresh; the previous configuration stays active until cutover.
- Config v2 queue-local environments: `[targets.X.queues.<alias>]` owns
  physical policy, limits, stages, `provision-env`, `test` and local
  `environments.<name>` tables; `[targets.X.environments.<name>]` is a reusable
  recipe with precedence `T.container` then same-named recipe then local,
  scalar/array replacement, no deep merge or inheritance chains, and no
  inherited host pins, private keys, host-home paths or allocation defaults.
  Discovery fields live in `T.slurm.inspect.fields` and test policy in `Q.test`.
- Config v2 nested queue limits: `[targets.<T>.queues.<Q>.limits]` requires
  `nodes` and `time`; `gpus-per-node`, `cpus-per-node` and `mem-per-node` are
  optional and each derives independently from the resolved node shape when
  omitted. Omission tracks hardware on reload; an explicit equal value is a
  pin. Flat queue cap spellings are rejected. Preview carries additive
  `queue_limits` from the frozen profile; setup and other config writers emit
  nested `limits` only, preserving explicit pins and keeping omitted per-node
  caps omitted.
- Config v2 client access trees under `[clients.<id>.access.<target>]`
  (`max-jobs`, `shared-create`, optional `environment-limits`) and
  `.queues.<alias>` (`environments`, `max-jobs`, `test`, `associations`,
  `shared-use`), with omitted queue caps inheriting the target cap,
  `min(queue, target)` effective caps, zero disabling private starts, and no
  implicit default environment or wildcard grants.
- Explicit gateway administrator identity: a strict boolean `admin = true`
  authorizes admin routes (reload, enrollment approval, clients, session views,
  operator job control including `job-release`) without granting target, queue
  or environment access or widening limits. Access entries never imply
  `admin`. Bootstrap writes `admin = true` for the generated operator client;
  enrollment and approval never set or elevate `admin`.
- Config v2 locked presets: root `[presets.<alias>]` definitions with a closed
  lock registry (`target`, `queue`, `environment`, `allocation.nodes`,
  `allocation.mode`, `allocation.gpus-per-node`, `allocation.cpus-per-node`,
  `allocation.mem-per-node`, `slurm.sbatch.time`) and optional single-parent
  `inherits`, plus explicit client grants
  `[clients.<id>.presets.<alias>] max-jobs = N` backed by the physical target
  access anchor. Grants never imply direct queue access, admin, shared, test,
  inspection or draft rights. A granted alias is passed as the existing
  `target` selector for private preview/submit; there is no `preset`
  parameter, tool or flag, and raw preset markers are rejected before dispatch.
  Locks compare exactly after native normalization with `preset_locked` (HTTP
  422, canonical path/reason), `preset_quota_exceeded` (HTTP 409) and
  `plan_invalid` (422) as distinct errors. Alias selectors are denied on
  shared, test-only, inspection, draft, connect/open/refresh/stop, provisioning,
  enrollment and admin surfaces. Alias jobs use schema-4 records with stored
  selector/binding identity; preview adds selector, physical_target, locks,
  digests, budgets and preset slots, and discovery lists only granted aliases.
- Config v2 discovery-only stubs (empty or `{partition, test}` queues), scoped
  client entry rights, per-queue `Q.test`, ambiguous physical-alias rejection,
  and canonical offline drafts with a separate proposed access patch, pending
  trust status, no host pins/hooks/secrets and no install or grant side effects.
- Config v2 deployment identity and isolation: per-queue-environment paths
  under `T.container.storage-root` and resolved `home_base`, `container_user`
  precedence (local > recipe > target > `COMPUTEMCP_SSH_USER` > `ubuntu`, never
  root), persistent per-client homes, protected `fakeroot` generation templates
  with per-client/shared writable copies and concurrent-writer locks, and
  `clean` mode requiring an operator-prepared SIF plus `sha256` digest with
  `--fakeroot --containall --writable-tmpfs` and no sandbox build or downgrade.
  Gateway exports frozen identity settings including separate login
  `COMPUTEMCP_PROVISION_ENV` and multi-line `COMPUTEMCP_COMPUTE_PROVISION_ENV`;
  helper manifest and helper advertise additive `environment_support`.
- Config v2 host-key trust: queue-local pins only; `accept-new` writes only to
  the declaring `Q.environments.E` table under lock with atomic reload, and
  explicit operator enrollment uses `enroll_environment_host_key` /
  `pin_queue_environment_host_key` (no HTTP route or CLI subcommand at this
  revision). Missing/stale pins fail closed; manifests exclude host pins.
- Pending-trust adoption for an existing job is an admin/operator-only atomic
  one-time API `Gateway.adopt_pending_job_host_key(...)` with no HTTP route,
  CLI subcommand or MCP tool. It requires configured route-cluster match,
  commits the config pin and exact record binding, invalidates only that job's
  cached resources without `scancel`, and rejects stale/conflict/terminal
  evidence. Pinless jobs fail closed with `pending_trust`; frozen identity
  mismatches fail with `identity_mismatch`/`incomplete_binding`.
- Job records support only schema versions 3 and 4: schema 3 freezes
  `environment`, `deployment_id`, `deployment_identity`,
  `recipe_build_revision` (the operator `build-revision` token) and
  requested/omitted selectors; schema 4 adds preset selector/binding digests
  and parent-chain provenance. Records use cluster-side state
  (`remote_state = "target"`); older schemas and gateway-side remote state are
  rejected at load. Job responses expose `scheduler_running`,
  `endpoint_published` and `authenticated_ready` (also under `readiness`;
  `authenticated_ready` requires a verified post-dial mark), and deployed
  manifests pin `job_name_binding_v1` and `build_manifest_v2`. Accounting uses
  canonical tuple keys including target-wide `environment-limits` and
  `(client, alias)` preset slots, with replay across reload/retry and no quota
  release on uncertainty.
- Native host access is an explicit strict opt-in: `native_access = true`
  (default `false`, strict boolean) allows a containerless non-Slurm target. A
  bare target without `container`, `bundle` or `provision_command` is rejected
  at load unless opted in. `native_access = true` rejects any simultaneous
  container, bundle or provision_command and rejects every Slurm target.
  Endpoint operations run with unsandboxed privileges of the non-root
  `container_user`; direct native dials honor `container_user` and `client_key`
  and the gateway logs a warning on connect. Key-only auth and host-key pinning
  still apply.
- CLI, MCP, HTTP and shim selectors: `--environment` on `target-sbatch`,
  `target-shared`, `target-sbatch-test`, `target-draft`, `slurm-inspect` and
  `job-diagnose`; typed `--set` overrides; approval access-tree flags
  (`--access-json`/`--access`, `--access-target`, `--access-environment`,
  `--access-queue-*`, `--access-environment-limit`) plus optional
  `--resource-limit`, requiring an explicit access tree; optional `environment`
  on six MCP tools' closed schemas; `--environment` on `computeMCP-slurm`
  `sinfo`/`squeue`/`sacct`; additive capabilities `capability_version=2`,
  `queue_environments`, `config_versions = [2]` and `environment_support`;
  sanitized preview/status/usage/effective-rights fields; raw preset markers
  rejected before dispatch.
- Operator job release for proven-unsent or confirmed-absent jobs:
  admin-only `computeMCP-gatewayctl job-release <job_id> --reason TEXT
  [--confirm-absent] [--scheduler-evidence TEXT]` and
  `POST /v1/jobs/{job_id}/release`. Proven-unsent reserved intents also abort
  automatically on dispatch failure, restart reconciliation and cancel. A stuck
  `submission_unknown` record without a scheduler id requires explicit
  confirmation and scheduler evidence, runs a fresh binding check, refuses any
  record with a scheduler id, and records reason, operator and evidence in the
  terminal payload and audit log.
- Scoped read-only inspection and diagnostics through `computeMCP_slurm`,
  `computeMCP-gatewayctl slurm-inspect` and the `computeMCP-slurm` shim
  (`sinfo`, `squeue`, `sacct`). Operations: `partitions`, `jobs`, `accounting`,
  `diagnose`, `discover_partitions`, `own_associations`; principal-bound cache,
  signed pagination, unavailable/stale/zero-capacity flags, and fail-closed
  malformed/truncated/timeout handling. Hidden and absent objects return the
  same not-found error.
- Configurable accounting binding lookback
  `targets.<name>.slurm.inspect.accounting-lookback-seconds` (1..2592000,
  default 86400) forwarded to binding-recovery OBSERVE; the canonical JobName
  token is durable without a site accounting-store flag, and a `TZ=UTC` /
  zone-less `sacct` operator canary confirms timestamp behavior. Known-ID
  OBSERVE/CANCEL accounting uses exact `-j <scheduler_id>` with no lookback.
- Offline target drafts for a physical partition through
  `computeMCP_target_draft` / `computeMCP-gatewayctl target-draft`, immutable
  bounded-lifetime revisions, redacted agent output, separate proposed access
  patch, operator local `draft-export`, and local `installer-preview` /
  `installer-apply` with revision and digest checks, locking, backups and
  rollback.
- Dedicated scheduler `sbatch --test-only` validation through
  `computeMCP_job_test` / `computeMCP-gatewayctl target-sbatch-test` for a
  draft revision or configured queue. The path never creates or reserves a job,
  never runs a payload and never falls back to submission; result status is
  `passed`, `rejected`, `inconclusive` or `unsupported` and no job id is
  returned. `estimated_start` and public `estimate_status`
  (`parsed`/`absent`/`unparseable`; missing or unrecognized statuses normalize
  to `unknown`) are exposed.
- `computeMCP_job_preview`, `computeMCP_job_diagnose`, additive `queue`,
  `environment` and `walltime` on `computeMCP_job_start` and `target-sbatch`,
  and additive `slurm_capabilities` in `computeMCP_status`.
- Fixed typed operations helper `computemcp-slurm-ops.py` and
  `bundle-manifest.json` (helper protocol 1, renderer revision
  `computemcp-slurm-renderer-v3`, parser contract
  `computemcp-slurm-ops-parser-v8`), typed `INSPECT`, `TEST_ONLY`, `SUBMIT`,
  `OBSERVE`, `CANCEL`, `ATTACH`, `DETACH`, `DATA_PROBE`, `DATA_ACTIVATE`,
  `DATA_CREATE_SOURCE` operations over direct helper
  invocation or mux protocol version 3. Mux protocol 3 with minimum 3 carries
  the typed operations; older peers fail closed as `unsupported_protocol` with
  no fallback relay. Typed JSON, fixed scheduler templates, clean environment,
  bounded output/timeouts and process-group cleanup replace generic command
  strings on managed paths.
- Managed Slurm job lifecycle: canonical submission rendering with the
  derived `--job-name=computemcp-<20hex>` token and a bound trusted script
  settings path,
  schema-3/4 records persisting the frozen rendered plan/settings/scheduler
  binding atomically before dispatch, login `prepare` before `sbatch` writing a
  protected per-job settings file that survives `--export=NONE`, typed
  `ATTACH`/`DETACH` relay operations, and gateway wiring so managed jobs support
  attach, exec, PTY, files, detach, observe and cancel including restart and
  reattach through the persisted binding. Missing or incomplete managed
  bindings and incompatible helpers fail closed without duplicate submit.
- Optional top-level `[drafts]` and `[pagination]` defaults, plus complete
  config v2 examples for queues, queue-local environments, resource pools,
  inspection fields, per-queue tests, client access trees and draft/pagination
  defaults in `config.example.toml`, `examples/`, and
  `docs/slurm-managed-queues.md`, including the C05 worked 1/2/4-GPU include
  example.
- New CLI shim entry point `computeMCP-slurm = compute_mcp.slurm_cli:main`,
  packaged bundle manifest/helper data in the wheel, and a full loadable config
  v2 reference (`config.example.toml`) with active synthetic placeholder clients
  and every example TOML converted to load through the config v2 loader.
- Setup wizard and config writers: locked preset definitions and client grants
  can be rendered; deterministic JSON/TOML answers files work through
  `COMPUTEMCP_SETUP_ANSWERS` with prompt-time validation; optional keys not
  emitted active are written as commented `# key = <loader default>  # hint`
  lines in their table without duplicate active keys, and grouped optional
  features appear as complete commented blocks; approval and generation use
  explicit access trees; `--bootstrap` always writes config v2.
- `cpus` and `memory` in `[targets.X.container]` and environments limit a
  Docker container, with `0` for no limit.
- `shm-size` in `[targets.X.container]` and environments sets the size of
  `/dev/shm` when a Docker or Podman container is created on a non-Slurm target.
- `runtime = "podman"` runs the container of a target or Slurm job with rootless
  Podman. `memory-swap` limits the total of memory and swap with Docker and
  Podman. `oom-score-adj` lets the kernel kill a Podman container first when the
  host runs out of memory.
- Draft provenance and confirmation: client-proposed associations are labeled
  provisional (`association_source=client-proposed`) with
  `association_operator_confirmation_required`; the draft stays incomplete,
  has no installer artifact, and export/installer preview/apply are blocked
  with 409 `unresolved_artifact`. Only an administrator with target access may
  confirm through the new admin-gated `POST /v1/targets/{target}/drafts/{draft_id}/confirm`
  route or the admin-gated `association_confirmed` create field; clients cannot
  self-confirm (403 `operation_denied`). Confirmation is idempotent for the
  current revision, switches provenance to `client-proposed-operator-confirmed`
  and makes export/install work; non-current or legacy drafts without
  confirmation context fail closed with `stale_draft`.
- Test-policy association sentinel `@site-default`: pairs/accounts/qos require
  the explicit sentinel for a site-default dimension; concrete names cannot
  widen to site default, legacy `@site-account`/`@site-qos` authorize nothing,
  sentinels are skipped in draft candidate expansion, and drafts use the same
  policy matcher. `own_associations` pagination is read completely and fails
  closed on unavailable/incomplete/repeated cursors or cursor-cap pages
  (`incomplete = true`/`cursor_max_offset_exceeded`); draft path-collision
  markers omit foreign target names and treat root `/` as overlapping every
  absolute path.
- Draft store and attempt ledger: per-principal index files, 3600 s prune grace,
  cross-draft rolling attempt ledger keyed per principal/target/partition with
  dynamic global `[drafts]` defaults inherited when queue test-policy limits
  are omitted, history retained up to the effective limit, per-route TEST_ONLY
  concurrency semaphore, exact `process-kill-grace-seconds = 0`, explicit state
  root, and fail-closed corrupt attempts (`rate_state_unavailable`).
- Managed stage/helper enforcement: expanded shared `sbatch`/`srun` allowlist
  with scalar-only values and long option keys only (`ntasks` is the only
  accepted task-count key and short `n` is rejected); order-sensitive
  plan digest versus semantic policy revision; SUBMIT/ATTACH/DETACH bind
  partition/account/QoS/argv/resources and canonical `computemcp-<20hex>` name
  to authoritative frozen settings (`settings_mismatch` on mismatch); policy,
  helper and bundle reject `#SBATCH`/`#PBS`/`#BSUB` script directives.
- Config load enforcement: inspection timeout 1..120 s, max-output
  1..1048576 bytes and `pagination.max <= 500` are rejected at load instead of
  clamped; duration text length is bounded (huge walltime is invalid/400);
  memory parses exact rational whole MiB; full-string identifier/key matching
  rejects trailing newlines; target `login` key rejected; `exclusive`
  allocation requires queue-local node shape equal to the base physical node;
  state/deploy path overlap with configured homes/environments rejected at load
  and layout; canonical Slurm targets (including stubs) reject
  `provision_command` and are route-open only.
- Draft installer ownership/safety: shares persistent `<config>.lock` with other
  config writers, preserves/checks config owner UID/GID (new fragments,
  backups and replacements owned by the config owner; mismatches rejected),
  validates include directory/destination ownership/modes/symlinks, inserts
  includes with a TOML-aware rewrite, rechecks `# draft source target/revision`
  binding (`stale_revision`), requires `expected_revision` (400
  `expected_revision_required`), and retains referenced fragments/backups on
  failed rollback.
- Gateway/jobs/security hardening: shared profile lease auto-renews while remote
  submit is in flight and releases on exit; detached ready jobs report
  `detached: true` and reattach via ATTACH on next use; shutdown/target-stop
  detach concurrently under 5 s; future rate events clamp after clock step-back
  and active plus durable waiting principals get a dynamic fair share with the
  aggregate cap retained (waiting entries store request cost and are
  recorded/refreshed only when it fits effective pool and fair-share principal
  limits; oversized requests denied without waiting/reserving capacity and
  dynamic lower limits prune unservable waiters); corrupt state is scoped by
  surviving target/pool; stale `.tmp-*`
  staging dirs older than 1 h are pruned; parsed inspection records are bounded
  to 8 MiB/50000 rows separate from raw helper output; inspection single-flight
  coalescing, per-principal cache bounds and cache-hit rate charging; rate
  decisions (including both draft TEST_ONLY consume paths) bind their explicit
  policy snapshot under a lock so concurrent reloads cannot change limits
  mid-decision; cursor digest includes observed_at/row set; non-JSON CLI/control
  inspection text renders `incomplete`, optional `code` and `next_cursor`;
  C1/bidi/zero-width sanitization.
- Transport/gateway contract: canonical Slurm targets route-open only; shared
  reuse compares rendered argv fingerprints and deployment identity; closed
  direct/mux routes report `route_not_connected` while missing manifests/tools
  stay `operator_action_required`; helper framing tolerates leading startup
  lines and rejects trailing/control/duplicate/non-finite JSON; tools and site
  PATH final/ancestor ownership, symlink, write-bit, root-sticky-ancestor and
  `O_NOFOLLOW` recheck checks; expected revision
  required on HTTP installer apply; structured errors with
  validated/generated `X-Correlation-ID` and hidden-target parity; shared
  route/MCP reject queue/walltime; reload closes
  routes/jobs/SFTP/PTY/forwards for changed targets and redials; access change
  synchronously detaches and closes sessions and PTY operations revalidate
  current target and queue grants (plus job ownership/target and in-flight
  creation cleanup); enrollment deny removes appended client/token atomically;
  `--generate-tokens` validates v2/include and writes atomically 0600 under lock;
  malformed wizard answers exit 2; bootstrap prints explicit `--access-json`
  approval; `--config-version` only 2; lifecycle transport concurrency bounded
  at 4 (TEST_ONLY 1).
- Client surfaces: safe single-segment path identifiers validated and quoted;
  MCP shared `job_start` rejects queue/walltime locally; closed schemas with
  `additionalProperties: false`; tool read-only/destructive annotations;
  structured control/enrollment errors exit 2; `computeMCP_job_stop` documented;
  shim examples moved out of the operator command block in the skill.
- Structured `slurm_audit` JSON records now cover preview, submit/shared,
  inspection, drafts/draft-confirm, sbatch-test, diagnose, connect/open/refresh,
  cancel, detach, job-release, exec, sessions, files and reload with correlation
  ID, `duration_ms`, resource vector where available and bounded sanitized
  fields. The gateway keeps no audit archive; retention is operator logging
  configuration.

### Changed

- Config v2 is required for every configuration and never mixed: entry-only
  `config-version = 2`, strict closed-schema validation, and flat queue caps,
  sibling stage maps and removed fields rejected. There is no migration tool,
  no versionless schema and no older job record path. Canonical config v2
  Slurm targets with runnable queues require `[targets.<name>.bundle]` in
  addition to `[targets.<name>.container]`; discovery-only stub targets may
  omit the bundle and advertise no preview or submit.
- Managed `slurm.sbatch` stages accept only the provisioning helper allocation
  allowlist: submission-only `comment`, `job-name`, `output` and `error` are
  renderer-owned and rejected at load, preview, plan verification, rendering
  and binding; unsupported names such as `requeue`, `mail-type` and `chdir`
  fail load, preview and plan. A total `ntasks` is divided by the allocated node
  count and must divide evenly to one task per node; `ntasks-per-node` is a
  per-node count.
- Queue limits and locked presets are separate operator concepts. A queue
  `limits` value is a ceiling; a preset lock is equality. Preset definitions
  reject `limits`, hardware fields, provisioning hooks, paths and secrets and
  use resolved `QueueProfile` ceilings. A valid lock still bounded by queue
  caps passes normal validation; a lock exceeding a tightened cap fails as
  `plan_invalid`, not `preset_locked`. Tightening limits can invalidate a
  preset/grant on reload; reject the reload atomically and update the preset or
  grant. Deploy the gateway before installing nested limits or preset tables.
- Targets without an explicit `allocation.max-nodes` keep a single-node ceiling
  of 1; the helper enforces the same bound through `COMPUTEMCP_MAX_NODES`.
  `proxy_jump` is accepted for tunnel transport only. Target-level `idle_stop`
  is inherited only by environment targets; the declaring target's default
  container is not idle-stopped.
- Bundle deployment keeps SFTP as the fast path; when SFTP is unavailable the
  base64 fallback streams over stdin into a same-directory temporary file and
  publishes atomically with rename, refusing symlink targets. The canonical
  bundle source is `computemcp-container`; the historical `computemcp-slurm`
  alias is rejected.
- Scheduler projection and helper parser v5 use unit-separated (`0x1F`)
  squeue/squeue-binding rows so pipes in job names/comments cannot shift
  fields; malformed ordinary rows are isolated with bounded skip warnings while
  managed rows stay fail-closed; bounded comma-separated partition lists and
  documented node-state suffixes are accepted; GRES/features split only outside
  parentheses. Fixed INSPECT uses `sinfo -a` and `squeue --all` so hidden
  partitions and states are visible. Parser v5 requires a bundle redeploy and
  incompatible helper output fails closed. Mux honors validated `timeout_s` for
  every typed operation and uses the 900 s provision default when managed
  lifecycle requests omit it.
- Scheduler outcome classification treats signaled or unrecognized non-zero
  `sbatch` results with possible acknowledgement as uncertain and never
  releases them; proven scheduler rejection releases, and pre-sbatch prepare
  failures are definitive rejections because `sbatch` was never invoked.
  Submission uncertainty during dispatch, restart or dispatch-authorization
  failure aborts and releases a proven-unsent reserved intent. `REVOKED` is a
  terminal scheduler state, and the background monitor wakes on
  `SubmissionUncertain` and schedules lone managed no-id submitting or
  `submission_unknown` records (fast transitional polling 30 s, steady running
  polling 120 s).
- Multi-node plans, bounds and previews are computed, and the typed helper
  accepts a bounded node count up to the configured ceiling. Admission charges
  all requested nodes while the container and relay launch on the first
  allocated node only, with additive `multi_node_scope` wording in CLI/MCP
  results before several nodes are charged (per-node container steps and system
  MPI remain deferred).
- Federation cluster scoping follows the evidence source: `partitions` and
  `discover_partitions` omit the configured cluster (`sinfo --clusters` would
  open accounting storage); `accounting` and `own_associations` use the
  route/policy cluster; `jobs` and `diagnose` use only an unambiguous single
  observed record cluster from `sbatch --parsable` (mixed/unset stays unscoped
  and the configured route cluster is ignored). Shell recovery persists the
  recovered cluster and rejects a conflicting tracked cluster.
- Shell helper behavior: state normalization maps leading tokens, trailing
  `+` flags, `CANCELLED by <uid>`/`CANCELED`/`CANCELLED+` and parenthesized
  suffixes to canonical states; it queries the tracked id with
  `--noheader --user <user> --format '%i|%T|%u' --jobs <id> --all
  --states=all` (adding `--clusters` when tracked), treats only bounded
  invalid-job-id stderr as absence, consults `sacct` (`-X -n -P -j <id>
  -u <user>`, scoped `--clusters` or `--local`), filters rows by
  id/cluster/user/canonical job name and fails closed on ambiguous rows.
  Requeue, signal, stage, reservation-hold, suspend, canceling, power-up,
  `SPECIAL_EXIT` and unknown states remain non-terminal; state-query failure
  reports unavailable. Shell cancel propagates a non-zero `scancel` exit and
  refuses on state/recovery query failure.
- Container lifecycle hardening: the compute batch script recovers stripped
  `HOME`/`USER`/`LOGNAME` from the account database before applying the compute
  hook; a non-Slurm `build-location = "compute"` request warns and falls back
  to building on the login/remote node; direct config v2 starts spawn a
  detached writable-sandbox lock holder that retains the lock for the container
  lifetime and releases it on stop (or when the instance/runtime pid
  disappears), failing closed when the runtime is not observable; a failed
  post-start banner check stops a started Apptainer instance or newly started
  Docker container.
- Deferred and not part of this change: arbitrary batch payloads, interactive
  allocations, containerized job steps, broad configuration inspection, time
  budgets, exceptional approval, alternate backends and raw host shell access
  on managed Slurm targets. Native host access is a separate explicit
  `native_access = true` opt-in for non-Slurm targets only.

### Fixed

- `route_host_key_sha256` accepts the pinned key whatever its type. AsyncSSH 2.25
  asks a host for its Ed25519 key first, older versions for RSA, so a pinned RSA
  key failed with `Host key is not trusted` after an update.
- Live-stack test fixtures exclude plaintext bearer tokens from dataclass
  reprs, `run.sh` recursively redacts configured token values from
  `pytest.log`, `pytest.xml` and all collected diagnostics before upload, and
  the gateway process environment no longer receives plaintext token
  variables. Docker protected host identity handling now fails closed on broad
  or foreign identity directories, symlinks and writable-layer overlap, with
  hermetic generation, permission, regeneration, concurrency and mount/env
  wiring tests; live-stack port allocation is globally unique and cleanup
  remains best-effort with `set +e`.
- MCP job tools (`computeMCP_job_status`, `computeMCP_job_wait`,
  `computeMCP_job_stop`) now translate the CLI-oriented
  `RuntimeError("job not found")` from `GatewayClient.job_request` into a
  structured `GatewayToolError("not_found", ...)` (and preserve other
  structured gateway error codes) instead of surfacing an opaque tool error;
  `GatewayClient.job_request` CLI behavior is unchanged.
- PTY session close against Dropbear-backed Apptainer containers now sends an
  SSH channel `signal HUP` before graceful channel close/abort fallback, with
  a bounded 1.5 s HUP window, so the interactive shell exits and the server
  publishes CHANNEL_CLOSE without closing the shared SSH connection or
  weakening the existing close confirmation.

- Missing remote files and directories on `/v1/files/*` now return HTTP 404
  with bounded structured JSON `not_found` (`"message": "remote path not
  found"`, no path echo) instead of HTTP 502 `transport_error`; genuine
  SSH/SFTP transport failures remain 502, job scoping/auth is unchanged, and
  missing paths are rejected before any open or mutation. MCP file tools
  convert gateway request/stream errors into stable structured tool errors so
  the code/message reaches the caller.
- Session revocation epochs, unservable rate waiters and all-v2 layout
  separation: session operations resolve the live client/config snapshot and
  revocation increments a per-client epoch captured at operation start, so
  revoking target access or the client invalidates in-flight session creation
  even if regranted before completion; the live recheck runs last with no await
  gap before synchronous publication and publishes no PTY/channel. Waiting
  entries persist their request cost and are recorded/refreshed only when the
  cost fits effective pool and fair-share principal limits; oversized requests
  are denied without waiting or reserving capacity, dynamic lower limits prune
  unservable waiters, and oldest-tier fairness is preserved (simultaneous
  denials share the oldest tier). Canonical layout separation applies to every
  v2 container/bundle target, Slurm or non-Slurm, including dotted
  environments; bundle resolution rechecks the deploy layout fail-closed;
  runtime provision/container helpers validate explicit `COMPUTEMCP_STATE_DIR`/
  effective state against homes, `home_base`, `host_home`, deploy,
  environment, image and writable paths and reject a state directory containing
  the storage root (state may live under the storage root); the policy home
  fallback derives the sibling `<storage-root>-homes/...` and rejects storage
  root `/` without an explicit `home_base`. Custom `bundle.deploy-dir` remains
  validated at config load/bundle layout; shell helpers enforce the default
  `<storage-root>/bundle` deploy path.
- Route-login 2FA gate: `--2fa` is SSH route-login interactive authentication
  (password, keyboard-interactive OTP, or encrypted-key passphrase) submitted
  only to the route connector, with no listener-side or per-channel 2FA
  protocol. Provisioning, loopback listener/forward and mux/helper channels run
  only after route authentication succeeds; failed, missing, expired or
  replayed auth or a wrong passphrase opens no listener, forward or channel and
  runs no provisioning, container hops stay key-only, and shared-login reuse
  avoids a second factor for sibling environments. Real in-process SSH-server
  tests cover positive password/OTP, wrong password/OTP/expired/multi-prompt,
  bad key passphrase, missing factor, replay/failover, mux/helper failure and
  listener/channel non-opening.
- Home-base layout and overlap hardening: unset `home_base` derives the safe
  sibling `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
  (direct provision/container fallback `<storage-root>-homes/<deployment_id>`)
  instead of a path inside the storage root; a storage root `/` cannot derive a
  default and requires an explicit home base; resolved homes and
  `container.host_home` reject equal or bidirectional ancestor/descendant
  overlap with storage-root, environment/image/writable, state and deploy paths
  at config load, bundle resolution deploy recheck, layout and helper
  validation, including non-Slurm/direct and dotted v2 environments. Runtime
  helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state and reject
  state containing the storage root. Setup/add-target default
  `home_base` to `/scratch/USER/computemcp-homes`; the direct provision helper
  mirrors the container fallback and checks only the default
  `<storage-root>/bundle` deploy path while custom `bundle.deploy-dir` is
  validated at config load and bundle layout.
- Cluster-mismatch cancellation proof: only transport status `ok` with an
  explicit authoritative proof record (`cancel_unproven = false` plus proof
  fields such as `cancel_status`/`cancel_code` in the allowed set or
  `cancel_requested = true`, matching the scheduler id, with no failure marker)
  rejects with 409 and uncharges. Generic `status = ok`/`code =
  cancel_requested`, `cancel_requested = true` without explicit
  `cancel_unproven = false`, and retry-only responses stay unproven and retain
  a charged uncertain record with the scheduler id and cluster
  (`uncertainty_code = cluster_mismatch`); the helper writes no cluster-side
  `jobid`/`cluster` state files.
- Session revocation and rate-limit fairness: every PTY/session operation
  resolves the live client/config snapshot and revalidates current target and
  queue grants (plus current job ownership/target for job-bound sessions);
  revocation epochs invalidate in-flight creation even when regranted before
  completion, the live recheck runs last with no await gap before synchronous
  publication (no PTY/channel published; created process and connection cleaned
  up), and listing filters no-longer-visible target/job sessions. Waiting
  entries store their request cost and are recorded/refreshed only when it fits
  effective pool and fair-share principal limits; oversized requests are denied
  without waiting or reserving capacity, dynamic lower limits prune unservable
  waiters, and servable entries persist across rolling window boundaries with
  3-window/180 s TTL, bounded 128 per pool per bucket, oldest-tier protection
  and served removal (simultaneous denials share the oldest tier); fair share
  counts active and waiting principals while a lone principal keeps the full
  limit when nobody else is active or waiting. Draft TEST_ONLY consumes bind
  the explicit policy snapshot; trusted PATH/tools validation checks the final
  entry and every ancestor for symlinks, foreign ownership and group/world
  writes with a root-owned sticky `/tmp` ancestor allowed and `O_NOFOLLOW`
  reopen/fstat recheck; non-JSON CLI/control inspection text renders
  `incomplete`, optional `code` and `next_cursor`.
- Configuration loading enforces exact TOML types and bounded ranges: boolean
  fields accept only `true`/`false`, integer fields reject booleans and numeric
  strings, array and argv fields reject bare strings, and ports, counts and
  timeouts must be in range. Errors name the offending config path; previously
  tolerated coercions fail closed at load.
- Resource pool partition caps on a referenced pool must name a physical
  partition used by a canonical queue or stub on that pool; unused or mistyped
  caps fail load while stub/test caps remain valid. `shared-create = true` is
  validated at load against a canonical Slurm target with a pinned runnable
  shared queue, positive target and queue max-jobs, `shared-use = true` and a
  named grant for the shared default environment.
- Locked preset discovery and authorization intersect explicit grants with
  load-time validated queue/environment candidate pairs; invalid candidates are
  excluded from discovery and return `not_found`. Inspection, draft and
  discovery capabilities require at least one visible queue, so anchor-only and
  alias-only clients advertise no inspection.
- Shared-job reuse compares the frozen deployment identity digest (including
  host pin, `home_base`, `container.storage-root`, `container.host_home` and
  target `clean_home`) with the requested plan. Rotating any of those settings
  reports `settings_conflict` in preview and `shared_profile_conflict` (409)
  from `/shared` while the old shared job stays active; after it terminates a
  new shared plan and job are created. Prior frozen identities that lack
  `container.host_home` or target `clean_home` fail closed for shared reuse and
  reconstruction.
- Config writers render literal dotted target, client, pool, partition, queue,
  environment, preset and access names as quoted TOML key components so
  generated files round-trip through TOML parsers as literal names. Bare
  identifiers stay unquoted. Wizard paths reject trailing slashes and
  non-canonical deployment roots while the loader normalizes one trailing
  slash; direct/non-Slurm `storage-root` and `home_base` accept absolute paths
  or exact `$HOME`/`~` prefixes (expanded by the remote shell helpers), while
  canonical Slurm targets require concrete absolute paths and reject
  `$HOME`/`~`; `bundle.deploy-dir`
  accepts only absolute paths or exact `$HOME`/`~` prefixes under the same
  canonical policy, normalizing one trailing slash and rejecting `.`/`..`,
  `//`, root `/` and overlap with the target state path. Memory values
  render as canonical quoted whole-MiB `"<MiB>M"` strings and zero
  pool-partition/client `resource_limits` memory renders as `"0"` while
  queue/test memory caps still require at least 1 MiB; `node.memory` is a
  non-empty memory string at target and queue scope; manual Slurm option values
  reject floats, tables, dates, `null` and arrays containing bool or float at
  load and render. Setup and client-append writers roll back overwritten files
  on failed bootstrap or post-write validation (including `--force` and
  malformed token files); TOML-aware include/token-hash writers preserve
  comments and quoting and reject malformed files without mutation.
- Slurm inventory parsing accepts `ALLOCATED+`/`ALLOC+` completing states,
  maps node-state suffixes per Slurm's table (`*` not responding, `~` powered
  off, `#` powering up, `!` pending power down, `%` powering down, `$`
  maintenance, `@` pending reboot, `^` reboot issued, `-` planned, `?`
  degraded) with compact base aliases, and counts planned/degraded nodes as
  available capacity. Malformed `sinfo -N` rows are isolated with bounded
  limits (64 skips, 10 warnings) while all-malformed, over-limit and
  conflicting duplicate pages fail closed; partition node counts derive from
  distinct accepted rows, and `own_associations` splits comma-separated QoS
  lists and intersects each literal entry with the test policy. Accounting
  projections include `Cluster`, and `sacct` is scoped `--clusters=<cluster>`
  or `--local` with row filtering; the time parser accepts minutes above 59
  and day forms with post-dash hours while rejecting non-zero seconds, and
  protected scheduler-id row matching uses only the first delimited job-id
  field.
- Managed Slurm helper environment and transport: the gateway wires
  `COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH` and
  `COMPUTEMCP_SLURM_CONF` into direct and
  mux helper launches, rejects the removed `COMPUTEMCP_SLURM_HELPER_PATH`
  alias fail-closed, composes scheduler `PATH` from trusted tools/site
  directories plus fixed system directories, requires every tools/site entry
  and all ancestors to be real directories owned by root/current user with no
  symlinks and no group/world write bits (root-owned sticky `/tmp` ancestor
  allowed, final entry never; lstat plus `O_NOFOLLOW|O_DIRECTORY` reopen and
  fstat recheck; helper/mux fail closed; gateway checks visible entries),
  derives `HOME` from the account
  database, exports `SLURM_CONF`, and strips inherited `SLURM_*`. Batch and
  container scripts append missing fixed system directories to `PATH`, and the
  batch script recovers stripped `HOME`/`USER`/`LOGNAME`. Login provision hooks
  run once before Slurm/prerequisite detection and for `attach`/`shell`.
  `TEST_ONLY` parses estimates from sanitized stdout and stderr combined and
  rejects any completed non-zero test-only exit instead of treating it as
  inconclusive.
- Managed sbatch option and task-layout validation rejects unsupported option
  names at config load, preview and plan verification, and computes effective
  tasks per node from a total `ntasks` divided by the node count with
  divisibility and one-task-per-node enforcement.
- Scheduler query/cancel no longer reselects a job by non-unique numeric id;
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
  snapshot; unreadable or incomplete state reports `unavailable` with
  `state_corrupt` and no zero capacity and blocks admission; active
  uncharged records report `state_inconsistent` and mismatched pool membership
  marks the pool unavailable. The fallback base64 deploy path streams payloads
  over stdin and publishes atomically; a missing SFTP subsystem no longer fails
  with an oversized command line.
- Scheduler submission outcomes distinguish proven rejection from uncertain
  acknowledgement loss; signaled or unrecognized non-zero `sbatch` results keep
  the charge and reconcile, while pre-sbatch prepare failures and proven
  scheduler rejections release once. Proven-unsent reserved intents abort and
  release on authorization failure, restart and cancel; stuck confirmed-absent
  records have an audited admin/operator `job-release` path with evidence and a
  fresh binding check.
- Managed Slurm failures no longer hide behind generic errors:
  `binding_mismatch`, `binding_not_found`, `ambiguous_binding`,
  `accounting_unavailable`, `scheduler_unavailable`, `permission_denied`,
  `unsupported_capability`, `cluster_mismatch`, `stale_policy`,
  `authorization_failed`, `scheduler_id_conflict` and `state_corrupt` retain
  quota and expose only sanitized diagnostics. The helper separates stdout and
  stderr, parses records only from stdout, enforces `TZ=UTC`, and reports
  bounded per-row isolation warnings while managed rows remain fail-closed.
- The mux helper resolves `$HOME/...` bundle paths before starting, reports
  helper stderr on a failed handshake, restores receive credit after consuming
  stream data, and scopes stream RESET to its stream. Apptainer fakeroot
  `configure` creates `/computemcp-runtime` with the other mount points.
- Gateway submission and reconciliation races are closed. Dispatch persists a
  durable lease with a unique `dispatch_owner` during scheduler I/O, rechecks
  the policy revision, plan identity and frozen preset binding immediately
  before transport submit with no await gap, and refuses in-flight operator
  release with HTTP 409. A same-host live pid with matching start ticks stays
  authoritative after lease expiry. An authorization failure after the
  submitting marker is written clears the lease and quarantines a charged
  `authorization_failed` record, and reconciliation reloads under the guard and
  preserves a concurrent live lease. A late acknowledgement for a released or
  absent terminal record reopens as `submission_unknown` with
  `accepted_after_terminal` and retained charge for one-time reconciliation; a
  conflicting scheduler id for a terminal record reopens as charged
  `submission_unknown` with `scheduler_id_conflict` and preserved superseded
  terminal evidence. Stop rechecks durable state before and after `scancel`.
  Durable store locks use a persistent flock guard with token and inode
  fencing, publish atomically with a guarded no-hard-link fallback, and corrupt
  or unreadable locks recover as stale only without deleting a renewed live
  lock or one owned by a live local process.
- Job records and preset retargeting fail closed. Schema 3 and later records
  require non-empty legacy internal correlation_token/scheduler_binding state identity, and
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
  `kind = "shared"`; enrollment resource limits are validated before any token
  or configuration mutation. Managed inspections honor an explicit
  `inspect_kinds` list, and deployed manifest `renderer_revision` or
  `inspect_kinds` mismatches fail closed.
- Slurm federation, cancellation and lifecycle behavior are corrected:
  accounting rows include `Cluster`, federated `sacct` uses
  `--clusters=<cluster>` or `--local` with row filtering, and shell recovery
  persists and cross-checks the recovered cluster. Fixed helper INSPECT scopes
  `sinfo`/`squeue` with `--clusters=<cluster>` and `sacctmgr` with
  `cluster=<cluster>`. The shell helper rebuilds `squeue` arguments on every
  state query with the current cluster, queries the tracked id with `--jobs
  --all --states=all` so hidden partitions and states are visible, treats only
  bounded invalid-job-id stderr as absence, consults accounting before
  declaring absence, and handles terminal and active rows consistently in
  observe, cancel and stop. The mux uses the 900 second lifecycle timeout
  default with a 905 second gateway client deadline for `OBSERVE` and `CANCEL`.
- `job-wait` accepts a finite timeout between 0 and 86400 seconds (default 30)
  in CLI, MCP and HTTP; a timeout leaves the job intact. Mux protocol 3
  negotiates minimum 3 and carries typed `ATTACH`/`DETACH`; older peers fail
  closed. Fakeroot login prepare and configure acquire the
  writable-sandbox lock before generation, build, configure and home writes so
  a concurrent writer exits 75 and leaves writable, home and template files
  unchanged.
- Managed Slurm v2 hardening: SUBMIT and the bundle require non-null validated
  plan `constraints` and a `partition` binding (`missing_constraints`/
  `partition_required`; no legacy omission path); the helper verifies
  account/QoS/site-default flags, partition, walltime and per-node resources
  against constraints and frozen settings (including exact login/compute
  provision-env hooks; `COMPUTEMCP_HOST_HOME` resolved per job), and reserves
  up to 10 s for sbatch after prepare (leaving at least 1 s for prepare; sbatch
  capped at 10 s with a 1 s floor). The helper preserves
  a mismatched acknowledgement's scheduler id/cluster, attempts a bounded
  cluster-scoped `scancel`, writes no cluster-side `jobid`/`cluster` files, and
  returns `inconclusive` `cluster_mismatch` with `cancel_unproven = true`; the
  gateway treats that as unproven, retries bounded CANCEL, rejects/uncharges
  only for transport status `ok` with an explicit authoritative proof record
  (`cancel_unproven = false` plus proof fields such as `cancel_status`/
  `cancel_code` in the allowed set or `cancel_requested = true`, matching the
  scheduler id, with no failure marker), and otherwise retains the charged
  uncertain record with the scheduler id/cluster until reconciliation or
  operator action.
- Draft and layout hardening: draft source revision digests all
  render-affecting target inputs (credentials/host keys, connect/provision/
  close commands and modes, transport/container/bundle/slurm stages, recipe
  and queue-environment build revisions, limits/names/scalars); rotating a
  client key blocks stale export/install. Draft indexes are advisory and list
  reconciles valid untracked records while pruning expired orphans. Root `/`
  overlaps every absolute path for draft collisions and layout checks;
  deploy-dir is canonicalized (rejecting relative/`.`/`..`/`//`/root `/`)
  with deploy/state overlap rejected at config load and in
  `environment_deployment_layout`; installer rejects group/world-writable
  configuration root directories. `pagination.cursor-max-offset` must be
  positive (`<= 0` rejected at load), and cursor-cap pages return
  `incomplete = true`/`cursor_max_offset_exceeded` so drafts fail closed.
- Shared-profile reuse also compares persisted `COMPUTEMCP_PROVISION_ENV` and
  `COMPUTEMCP_COMPUTE_PROVISION_ENV` hooks against current recomputed values,
  so hook changes after reload report `settings_conflict`/
  `shared_profile_conflict` even when rendered argv is unchanged. Setup and
  add-target writers use a bounded wait on the shared `<file>.lock` files
  (default 10 s, `COMPUTEMCP_LOCK_WAIT_SECONDS` override, invalid/negative/
  non-finite rejected), acquiring entry config then token/operator-token and
  target include locks in canonical path order (reentrant per thread) while
  preserving atomic rollback of existing files.
- Revocation hardening: reload synchronously detaches and marks closed all
  sessions/PTYs of revoked or access-changed clients before any teardown await,
  and every PTY/session operation resolves the live client/config snapshot and
  revalidates current target existence and the client's current target and
  queue grants (job-bound operations re-check current job ownership/target;
  revocation epochs invalidate in-flight session creation even if regranted
  before completion, live recheck runs last with no await gap before
  synchronous publication and publishes no PTY/channel, created process and
  connection are cleaned up, and listing filters no-longer-visible target/job
  sessions).

### Security

- Administrator privileges are separated from target access: `admin = true` is
  required, access entries never grant admin, enrollment and approval cannot
  set or elevate `admin`, and admin routes reject non-admin tokens. Admin
  identity never widens target/queue/environment access or limits; job cleanup
  through admin control still requires target access.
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
  writes; direct config v2 starts retain the lock through a detached holder
  with fail-closed runtime observation. Gateway lifecycle calls for `OBSERVE`
  and `CANCEL` use a 905 second client deadline matching the 900 second helper
  budget plus grace.
- Native host access is fail-closed by default: bare targets are rejected
  unless `native_access = true`, conflicts and Slurm targets are rejected,
  `container_user` must be non-root, and connect logs an unsandboxed-privilege
  warning. Endpoint auth stays key-only with host-key pinning; the route `user`
  is never dialed as the endpoint account, and direct native dials honor the
  configured `container_user` and `client_key`.
- Managed identity and trust boundaries are enforced end to end: exact-record
  scheduler operations and binding verification refuse mismatched, ambiguous
  or recycled rows with zero `scancel` calls and retained quota (residual
  verify-to-cancel race documented); public results never expose
  internal correlation state; per-job dials use frozen `container_user`/pin
  with no target-default fallback; a missing pin fails closed with
  `pending_trust` and pending-trust adoption (`adopt_pending_job_host_key`) is
  an atomic one-time operator/admin-only API with no HTTP/CLI/MCP route and no
  relaxed host-key checking. Fakeroot Dropbear host identity lives in an
  operator-only `0700`/`0600` directory outside writable layers at
  `<image-dir>/identity/dropbear_ed25519_host_key`, bound read-only at
  `/computemcp-identity` (fail closed when unsafe; sites unable to guarantee it
  disable fakeroot). Module hooks run in minimal non-interactive Bash and fail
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
  writers are refused or serialized.
- Config v2 queues, queue-local environments, presets and resource pools
  require explicit client access entries and reject raw parameters, raw
  scheduler options, account/QoS/partition authority, scripts and environment
  overrides on managed paths.
- Discovery, testing, submission and installation remain separate privileges
  and operations. Hidden and absent objects return identical not-found errors.
  Draft output redacts host/key paths and marks incomplete output undeployable;
  no MCP tool installs config, edits ACLs or exports unredacted drafts.
- Scheduler checks use fixed helper argv/templates and a clean environment;
  there is no fallback from a failed or unsupported test to live submission and
  no native binary fallback in the shim.
- In the hermetic repository suite, all scheduler, parser and site-default
  validation uses fake Slurm fixtures and temporary state. Site-dependent
  checks are fake-tested only in that suite and require the operator checklist
  before enablement; the GitHub-hosted live-stack workflow adds real
  single-host localhost coverage (see
  [docs/live-stack-testing.md](docs/live-stack-testing.md)).

### Rollback

- Config v2 rollback freezes new admissions/probes, reconciles/drains schema-3
  and schema-4 intents, and restores compatible config/client versions only
  when surviving records are compatible. Keep the previous configuration active
  until the cutover is validated; never roll back quota state over live
  allocations, delete deployment directories/job records/client homes, or rely
  on an old parser after a config v2 failure. Full instructions are in
  `docs/config-v2.md`.
- Queue-limit and locked-preset rollback: deploy the new gateway before
  installing nested `limits` or preset tables because older strict parsers
  reject them rather than ignoring locks. Do not downgrade the gateway after
  installing nested limits. Schema-4 preset job records are rejected by old
  readers fail closed, so drain or finish affected records before downgrade;
  never silently rewrite schema 4 to schema 3 or redirect an alias job to a
  direct target.
- Parser v5 requires a bundle redeploy; incompatible helper output fails
  closed, so do not downgrade the gateway to older parsing after v4 deployment.
  Keep deployed manifest capability gates fail closed and do not bypass them
  with runtime `--capabilities` checks.
- A pending-trust adoption commits both the config pin and the record binding,
  so revert only by reviewed config restore/reload and never by mutating
  terminal records or deleting job state. Old image generations remain for
  running jobs; do not delete them while referenced. Unavailable
  `state_corrupt` reporting is never zero usage; never restore a stale quota
  snapshot over live jobs. Sites unable to maintain protected identity storage
  disable fakeroot provisioning rather than restoring a shared key in a
  writable layer.
- Back up TOML, token files, gateway state root, deployed bundle and active job
  bindings before cutover. Roll back by freezing new dispatch and probes while
  keeping observation, reconciliation and cancellation active, draining or
  reconciling new-format intents, and restoring compatible binaries/config only
  when surviving records are compatible. Never delete the state root or
  restore a stale quota snapshot over live jobs. For a rejected fragment
  install, restore the backup config/include and remove the fragment. Details
  are in `docs/slurm-managed-queues.md`.

## [0.2.0] - 2026-11-27

### Added

- Durable multi-job Slurm targets: route state stays separate from job state,
  opening the route never submits a job, and `target-open`, `target-shared`,
  `target-sbatch`, `job-list`, `job-status`, `job-wait` and `job-stop` manage
  allocations explicitly.
- MCP job tools `computeMCP_job_start`, `computeMCP_job_list`,
  `computeMCP_job_status`, `computeMCP_job_wait` and `computeMCP_job_stop`;
  exec, PTY and file tools accept an optional `job_id`.
- Private/shared job accounting: private jobs consume one per-client quota slot
  from the access tree, shared jobs are fixed per target, and requests are
  idempotent by `request_id`.
- Root mode selection (`fakeroot` or `clean`) and per-client private homes
  (`home_base`, optional `clean_home`).
- Nested `[slurm.sbatch.mapping]` and `[slurm.srun.mapping]` calculated-value
  mappings with implicit stage defaults.
- Login-node mux (`computemcp-mux.py`) carrying every job over one outer
  channel, and durable job records with quota reservations, idempotency keys
  and crash reconciliation. A job whose submission acknowledgement is lost
  stays `submission_unknown` and is never resubmitted automatically.

### Changed

- On a durable multi-job Slurm target, `auto_connect = true` opens the route
  only; `target-connect` can return `pending`; shutdown, `target-stop` and
  `target-refresh` detach the route without cancelling jobs; cancellation
  requires `job-stop`.
- The `sbatch` stage emits implicit defaults for calculated fields when no
  mapping names them.

### Fixed

- Documented stale clamp/substitution claims were corrected: inspection bounds
  and `pagination.max <= 500` are enforced at load, `process-kill-grace-seconds
  = 0` is honored, state/home overlap is rejected at load/layout, and installer
  ownership is checked/preserved rather than ignored. README fragment examples
  use the exported `./rosi-long-artifacts/rosi-long.toml` path and
  revision/digest origin, and audit retention is described as operator logging
  configuration rather than a gateway-managed archive.
- `--2fa` is accepted only by `target-connect` and `target-open` for route
  opening; `target-sbatch` reuses an already-open route and has no `--2fa`.
- The preview route reports `root_mode`, `home`, `clean_home`, `shared_reuse`,
  `settings_conflict` and `quota_available`.
- The durable state root has no temporary fallback. It comes from
  `--state-dir`, `COMPUTEMCP_STATE_DIR` or `<config-dir>/state`.
- `submission_unknown` recovery uses the canonical job-name token with
  `squeue` first and `sacct` for jobs that left the active view.
- Provisioning documentation states the Apptainer 1.x, fakeroot and non-root
  account prerequisites, and the helper probes them before build or start.
