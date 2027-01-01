# computeMCP container provisioning bundle

One config-driven bundle replaces the per-system scripts.  Config v2 is
required (`config-version = 2` in the gateway entry file); there is no legacy
config or action path.  The canonical bundle source is `computemcp-container`
(the historical `computemcp-slurm` alias is rejected).  The gateway renders a
resource plan and two argument lists, exports them as `COMPUTEMCP_*` variables,
and runs `computemcp-provision.sh` on the route (login) node.  The helper builds
the container and, when the target has a scheduler, submits one allocation,
starts the container on the first allocated node, starts a relay, and prints
`ENDPOINT host:port` once the forwarded SSH endpoint answers.  On a host without a scheduler it skips `sbatch`/`srun`
and starts the container directly on the route node.

## Files

| File | Role |
| --- | --- |
| `computemcp-provision.sh` | Login-node entry point: `prepare`, `submit`, `observe`, `attach`, `cancel`, `detach`, `stop`, `shell`, `status` (no synchronous `provision`, `teardown` or `close` actions) |
| `computemcp-container.sh` | Runtime dispatcher for `apptainer`, `docker` and `podman`; also hosts the fixed internal `data-gate` action called by the batch script before runtime startup |
| `computemcp-job.sh` | Batch script that runs on the compute node and keeps the allocation alive |
| `computemcp-relay.py` | Loopback relay that carries SSH over `srun` steps |
| `computemcp-mux.py` | Login-node multiplexer for the single-channel proxy (protocol 3, minimum 3; typed operations including `ATTACH`/`DETACH`); dials the relay registered for a `job_id` |
| `computemcp-slurm-ops.py` | Fixed typed operations helper (protocol 1): `INSPECT`, `TEST_ONLY`, `SUBMIT`, `OBSERVE`, `CANCEL`, `ATTACH`, `DETACH`, `DATA_PROBE`, `DATA_ACTIVATE`, `DATA_CREATE_SOURCE` over bounded JSON stdin/stdout |
| `computemcp-sudo.sh` | Required deploy file: fixed fakeroot sudo shim template used by `computemcp-container.sh` for Apptainer `configure`; deployment fails closed if missing |
| `bundle-manifest.json` | Declared bundle revision, helper protocol/capabilities, renderer revision and packaged file list |

## Fixed typed operations helper (protocol 1)

`computemcp-slurm-ops.py` is the managed-path helper.  The shell scripts remain
the fixed login/compute stage implementation used by the typed helper's
`prepare`/`attach`/`detach` stages, direct/non-Slurm targets and manual
`provision_command` workflows; there is no legacy shell-only managed path.
The typed helper reads one bounded JSON object from stdin and writes one JSON
result with `status`, `code`, `records`, `observed_at`, `parser_version` and
`remote_cost`. Requests carry `"protocol_version": 1`; a different or missing
version, a non-JSON frame or an unknown operation returns `"unsupported"`
without running any scheduler command. `--version`, `--capabilities` and
`--help` expose the fixed interface; there is no generic `EXEC` operation.

* Requests use only typed fields. `INSPECT` uses fixed `sinfo -h -N -a`
  (partition filters are applied to parsed rows client-side because Slurm
  rejects `-a` with `-p`), while the `nodes` kind (enabled by default in the
  default inspect policy; omit it from an explicit operations list to opt out)
  uses scoped
  `sinfo -h -N -p <partition> -o '%N|%P|%a|%T|%E|%c|%m|%G|%f'` and requires
  the resolved partition filter,
  `squeue -h -o ... -u <user> --all` (optional `-j`/`-p`; hidden partitions and
  states are visible), `sacct -X -n -P -j <id> -u <user>` and `sacctmgr -n -P
  show assoc where user=<user>` templates. A validated `cluster` filter scopes
  `sinfo` and `squeue` with `--clusters=<cluster>`, `sacct` with
  `--clusters=<cluster>` (or `--local` when no cluster is known) and
  `sacctmgr` with `cluster=<cluster>`; without a cluster no `--clusters` flag
  is added. Cluster scoping follows the code: `partitions`/`discover_partitions`
  omit the configured cluster (`sinfo --clusters` would open accounting
  storage), `accounting` and `own_associations` use the route/policy cluster,
  and `jobs`/`diagnose` use only an observed record cluster from
  `sbatch --parsable` (unambiguous single observed cluster; mixed or unset
  clusters stay unscoped and the configured route cluster is ignored).  `TEST_ONLY` accepts a gateway-rendered
  `sbatch_argv` plus base64 `sbatch_script` and verifies option uniqueness,
  constraints, mandatory `--test-only`, forbidden directives (`--wrap`,
  `--export`, `--get-user-env`, arrays, dependencies, reservations, license and
  plugin flags, and `#SBATCH`/`#PBS`/`#BSUB` lines case-insensitively even with
  leading whitespace in the script) and the renderer revision before
  invoking fixed `sbatch` with the script on stdin.  A failed test never falls
  back to a submission.  The helper's allowed `sbatch` option names match the
  config v2 managed-stage allowlist plus the sbatch-only placement filters
  `exclude` and `nodelist` (validated as bounded native Slurm hostlists and
  canonicalized by the gateway; the managed `srun` allowlist stays unchanged and
  rejects them); unsupported names (for example `requeue`, `mail-type`, `chdir`,
  `uid`, `gid`, `bind`) are rejected as
  `forbidden_option`/`constraint_mismatch`.  Effective sbatch `constraint`,
  `exclude` and `nodelist` options are carried in the plan `constraints` mapping
  and must match the rendered argv; the operator-configured srun constraint is
  carried separately as `srun_constraint` and must match the frozen
  `COMPUTEMCP_SRUN_ARGS` on both SUBMIT and TEST_ONLY (TEST_ONLY carries the
  same bounded newline-separated carrier as a closed `settings` object holding
  only `COMPUTEMCP_SRUN_ARGS`, rejecting unknown keys and over-long values, so
  identical operator sbatch/srun constraints remain valid while agent-only or
  composed sbatch placement leaked into srun is rejected before `sbatch`).
  The helper rejects mismatches and unexpected placement options and advertises
  `test_only_placement_verify_v1` for the TEST_ONLY parity path.  `SUBMIT` additionally requires the
  additive `sbatch_argv`/`sbatch_script` fields, a non-null validated plan
  `constraints` mapping and a non-null `partition` binding
  (`missing_constraints`/`partition_required`; no legacy omission path),
  `--parsable`, the exact canonical job name
  `computemcp-<20hex>` derived from `managed_job_id` (no `--comment`), the
  exact allowlisted per-job `settings` mapping, `settings_path` and
  `renderer_revision`.  SUBMIT binds partition,
  account, QoS, walltime, the frozen rendered argv template and the resource
  vector
  (`ntasks`/`ntasks-per-node` multipliers, exclusive, CPU/GPU and memory
  projections) to both the request constraints and frozen settings; a mismatch
  is `constraint_mismatch`/`settings_mismatch`.  Frozen settings compare the
  login/compute provision-env hooks exactly; `COMPUTEMCP_HOST_HOME` is
  resolved per job.  The lifecycle timeout reserves up to 10 s for sbatch after
  the fixed login `prepare` stage (leaving at least 1 s for prepare; sbatch is
  capped at 10 s with a 1 s floor).  It verifies the script is
  the trusted sibling `computemcp-job.sh` bound to `settings_path`, runs the
  fixed login `prepare` stage (hooks, ensure/configure container, durable state,
  protected settings file) before `sbatch`, and verifies the resulting 0600
  settings file against the request; any prepare/settings/binding failure is
  rejected without calling `sbatch`.  `ATTACH` and `DETACH` require the same
  frozen settings: the request settings and on-disk protected file are compared
  (mismatch returns `unavailable` `settings_mismatch`), `ATTACH` verifies the
  protected settings file and runs the fixed login
  `attach` stage (which applies the configured login hook once for this helper
  invocation, guarded against a second evaluation in the same process) without
  rebuilding the container, returning node/relay/container endpoints; `DETACH`
  stops the relay only.  OBSERVE
  uses fixed `squeue` with a `sacct` fallback; when `scheduler_id` is unknown it
  accepts the managed job id (which derives the canonical job-name token) and
  queries only the authenticated user's jobs with fixed squeue/sacct templates,
  matching the exact canonical job name `computemcp-<20hex>` and failing closed
  on zero, duplicate or ambiguous matches. Comments are ignored. The known-ID `OBSERVE`/`CANCEL` accounting fallback uses
  exact `-j <scheduler_id>` with no lookback window; only binding recovery
  (unknown scheduler id) applies the bounded own-user accounting lookback.  Known-ID `OBSERVE` and `CANCEL` accept the optional
  binding fields `partition`, `cluster` and `site_user` and require the managed
  job id and partition; the helper verifies the exact canonical job-name token,
  partition, authenticated user, exact numeric scheduler id and, when supplied,
  cluster (squeue is scoped with
  `--clusters=<cluster>` and accounting carries `Cluster`) before returning
  state. Federated accounting projections include `Cluster`, `NodeList`,
  `DerivedExitCode` and `Reason`, plus `TimedOut` when the site's `sacct`
  exposes that field; `sacct` runs with
  `--clusters=<cluster>` when a cluster filter/route is known and `--local`
  otherwise, and rows are filtered by `Cluster`. Known-ID and recovery binding
  as well as the shell helper use `--local` when no cluster is tracked, and
  shell recovery persists the recovered cluster while rejecting a cluster that
  conflicts with the tracked one; the gateway sends the additive `cluster`
  filter only when a cluster is configured (a helper that does not accept the
  field fails closed; there is no silent fallback).  `CANCEL` performs that bounded squeue/sacct binding verification
  immediately before the fixed `scancel <scheduler_id>` and never invokes
  `scancel` on a missing, mismatched, contradictory or ambiguous row. CANCEL is
  strict: only a unique active non-terminal squeue row authorizes `scancel`;
  accounting-only, absent or terminal rows never do. A residual scheduler
  query-to-`scancel` reuse race remains documented.
* Scheduler parsing accepts bounded Slurm hostlists (`gpu[01-02,06]`,
  multi-group lists) without expanding ranges, separates `%r` reason text from
  the `%N` node list, and parses then isolates unrelated valid array/step rows
  (`42_1`, `42_[1-9]`, `42.batch`).  `squeue-delimited-v4` and
  `squeue-binding-v4` use the ASCII unit separator for their fixed projections
  so pipes in job names or comments cannot shift fields; the general squeue
  projection keeps the bounded informational `%k` comment (ignored for
  binding), while the five-field binding projection omits `%k` and uses only
  id, state, partition, canonical JobName and user.  Time parsing accepts single
  minutes above 59, `minutes:seconds`, `hours:minutes:seconds` and day forms
  (`days-hours[:minutes[:seconds]]`) with post-dash fields parsed as hours
  (`90`, `90:00`, `1-12` = 2160); a non-zero seconds field remains a lossy
  rejection. Protected scheduler-id row matching is exact or array/step-prefix
  on the first delimited job-id field only, so timestamps or longer unrelated
  ids cannot over-mark malformed rows.  `sinfo-delimited-v2` and `nodes-delimited-v1` cover inventory and
  per-node state/reason, `sacct-delimited-v4` covers accounting,
  `sacctmgr-delimited-v1`
  covers association inventory and `sbatch-delimited-v1` covers submission
  acknowledgment parsing.  Job state normalization maps leading tokens,
  strips trailing `+`/` by <uid>`/parentheses and `CANCELED` to `CANCELLED`,
  with terminal states `COMPLETED`, `CANCELLED`, `FAILED`, `TIMEOUT`,
  `NODE_FAIL`, `PREEMPTED`, `OUT_OF_MEMORY`, `BOOT_FAIL`, `DEADLINE` and
  `REVOKED`; requeue, signal, stage, reservation-hold, suspend, canceling,
  power-up, `SPECIAL_EXIT` and unknown states stay non-terminal.  Accounting
  rows include `Submit,JobName,Comment,Cluster,NodeList,DerivedExitCode,Reason`
  and, when the site's `sacct --helpformat` lists `TimedOut` (Slurm 23.11 lacks
  it; newer versions are expected to expose it, with 24.05 remaining a site
  check), `TimedOut` between `NodeList` and `DerivedExitCode` (17 accounting
  fields); otherwise the helper selects the 16-field projection without it
  (binding rows include `Cluster` and stay 10 fields). The helper
  probes `sacct --helpformat` once per process and caches the result; probe
  failure fails closed as `accounting_unavailable` without a silent fallback.
  The accounting response advertises the selected variant in
  `sacct_field_variant` (`timed_out` or `base`), and the gateway rejects
  unknown or row-mismatched variants. Site operators confirm the installed
  `sacct --helpformat` field list; `NodeList`, `DerivedExitCode` and `Reason`
  are always requested. Rows normalize timestamps with explicit
  `Z`/offsets or numeric epochs to canonical UTC ISO with preserved fractional
  precision; missing/unparseable times remain null. `NodeList` is a validated
  native hostlist bounded to 512 bytes and 256 expanded nodes; `TimedOut`
  (17-field variant only) maps `0`/`1`/empty to bool/null and rejects other
  values; `DerivedExitCode` maps empty to null and otherwise requires `n:m`;
  `Reason` reuses the 128-character sanitized reason/null-normalized rule and
  `Comment` remains non-identity. Parser version strings are pinned in
  `bundle-manifest.json` (`computemcp-slurm-ops-parser-v8` overall, with
  `squeue-binding-v4`, `sacct-binding-v4`, and accounting
  `sacct-delimited-v4`).
* `sinfo -N` inventory parsing and association rows:
  - accepts a single trailing empty `+` segment (`ALLOCATED+`/`ALLOC+`
    completing flag); other empty or interior `+` segments are malformed;
  - isolates malformed ordinary rows with bounded warnings (at most 64 skipped
    rows and 10 warnings); an all-malformed page, more than 64 malformed rows or
    repeated `(partition, node)` rows (identical or conflicting) fail closed;
  - computes `partition_node_count` per partition from distinct accepted node
    rows and validates but ignores the per-row `%D` field; a skipped row can
    temporarily undercount a partition;
  - maps node-state suffixes to projection-safe flags: `*` not_responding,
    `~` powered_off, `#` powering_up, `!` pending_power_down, `%` powering_down,
    `$` maintenance, `@` pending_reboot, `^` reboot_issued, `-` planned and
    `?` degraded.  Planned and degraded remain available capacity; the other
    suffix flags mark the node unavailable.  Compact base aliases (`mix`,
    `alloc`, `comp`, `drng`, `drnd`, `maint`, `resv`, `plnd`, `futr`, `deg`,
    `pow_dn`, `pow_up`, `pow_dl`, `failg`, `block` and similar) normalize to
    their full state names;
  - accepts comma-separated `sacctmgr` QoS lists as separate literal entries
    for draft/test-policy selection (each entry validated and intersected,
    never the joined string), and normalizes blank, `(null)`, `none`,
    `unlimited`, `infinite` and `-1` `MaxNodes` values to `max_nodes = null`
    with `max_nodes_unlimited = true`.
  Parser version strings remain `sinfo-delimited-v2` and
  `sacctmgr-delimited-v1`; `nodes` uses `nodes-delimited-v1` with fixed
  `sinfo -h -N -p <partition> -o '%N|%P|%a|%T|%E|%c|%m|%G|%f'`, rejects
  delimiter/control/bidi/overlong `%E` reasons, null-normalizes empty/`none`/
  `(null)`/`n/a`, and fails closed on any malformed row (no partial page).
* `OBSERVE` with a known scheduler id treats only squeue's bounded single-id
  invalid-job response as a purged job and performs bounded own-user `sacct`
  accounting lookup; controller outage (`scheduler_unavailable`), permission
  failure (`permission_denied`), ambiguous accounting (`accounting_ambiguous`),
  unavailable accounting (`accounting_unavailable`) and missing evidence
  (`binding_not_found`) remain distinct non-terminal outcomes. The shell
  helper normalizes native states (`CANCELLED by <uid>`, `CANCELED`,
  `CANCELLED+`, other trailing `+` flags, parenthesized suffixes and leading
  tokens) to canonical states; it rebuilds its squeue arguments on every state
  query with the current tracked cluster, queries the tracked id with
  `--noheader --user <user> --format <four fields>` (`%i`, `%T`, `%u`, `%j`
  joined by ASCII `0x1F`) `--jobs <id> --all --states=all` so hidden
  partitions and states are visible, requires exact field counts and exact
  job-id/user/JobName binding, and fails closed on duplicates or contradictory
  rows. It treats only the bounded invalid-job-id stderr as absence while any
  other nonzero exit is a query failure. Its `sacct` fallback runs
  `-X -n -P -j <id> -u <user> --format=JobID,State,Cluster,User,JobName` with
  `--clusters=<cluster>` or `--local`, requires exactly five fields and
  filters rows by job id, cluster, user and exact canonical JobName, failing
  closed on malformed, duplicate, ambiguous or contradictory rows. A terminal
  squeue row is left to accounting fallback, and `tracked_job_state` consults
  `sacct` before declaring a tracked id absent; query failures report
  `unavailable` (never terminal).
* `TEST_ONLY` never requires settings or creates submission side effects.
  Successful test-only records carry `diagnostics` from sanitized stderr plus
  `estimated_start` (integer epoch or null) and
  `estimate_status` (`parsed`/`absent`/`unparseable`); the estimate line is
  parsed from sanitized stdout and stderr combined (Slurm 22.05/23.02/24.05
  write it to stderr) with ANSI CSI sequences stripped.  The gateway public
  result validates this closed enum and normalizes missing or unrecognized
  status to `unknown` (preserving a valid epoch).  Any completed
  non-zero test-only exit that is not a timeout or exec error is a definitive
  `rejected`/`scheduler_rejected`, even with an unfamiliar site diagnostic. A
  signaled process (negative/absent return code) is inconclusive
  `submit_outcome_uncertain` for both submit and test-only and is never
  classified as a scheduler rejection.
* Each scheduler child runs with a fixed clean environment (`PATH`, `HOME`,
  `LANG=C`, `LC_ALL=C`, `TZ=UTC`, optional `SLURM_CONF`) and no shell.  The
  helper composes `PATH` from `COMPUTEMCP_SLURM_TOOLS_DIR` (one checked trusted
  absolute directory, first), `COMPUTEMCP_SLURM_PATH` (checked colon-separated
  trusted absolute site directories), then `/usr/local/bin:/usr/bin:/bin`,
  deduplicated.  Tools and every site PATH entry must be existing real
  directories whose final entry and every ancestor are owned by the helper
  account or root with no symlinks and no group/world write bits; a root-owned
  sticky ancestor (notably `/tmp`) is allowed while the final entry never is.
  The helper and mux validate with lstat plus an `O_NOFOLLOW|O_DIRECTORY`
  reopening walk and fstat recheck; fixed system PATH directories are trusted
  constants.  `HOME` is derived from the helper account's `passwd` entry and
  never inherited.  `COMPUTEMCP_SLURM_CONF` (one checked absolute file path) is
  exported to scheduler children as `SLURM_CONF`; inherited `SLURM_*`,
  `SBATCH_*`, loader and shell startup variables are stripped.  Invalid
  tools/site/conf settings (including foreign-owned or group/world-writable
  tools/site directories or missing site directories) fail closed as
  `tool_path_invalid`/unavailable.  The gateway
  reads these variables from its own process environment (no TOML fields),
  rejects the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias fail-closed, and
  wires them into direct helper launches and the persistent mux helper.  The gateway-side decoder of helper stdout tolerates
  leading shell startup lines before one complete trailing JSON object, but
  rejects trailing content, control characters, duplicate JSON keys and
  non-finite numbers; closed direct/mux routes report `route_not_connected`
  while missing manifests/tools/deploy layout report `operator_action_required`.
* stdout and stderr are drained concurrently under one shared byte budget and
  wall-clock deadline; the whole child process group is terminated on timeout,
  truncation or cancellation.  Machine records are parsed from stdout only;
  stderr is sanitized separately into bounded `diagnostics`.  Gateway callers
  pass a 905 s client deadline (900 s helper lifecycle budget plus 5 s mux
  grace) for `OBSERVE`, `CANCEL` and recovery; the transport fallback uses
  `timeout_s + 5` capped at 7205 s or 905 s when absent.  `SUBMIT`
  requires exactly one unambiguous stdout acknowledgment line (`<id>` or
  `<id>;<cluster>`), and warnings on stderr before or after it are accepted;
  multiple stdout ids, malformed acknowledgments and timeouts are inconclusive
  and never retried.  When the configured expected `cluster_id` (passed as the
  request `cluster`) differs from the acknowledged cluster, the real helper
  preserves the parsed scheduler id and returned cluster, attempts a safe
  cluster-scoped `scancel`, writes no cluster-side `jobid`/`cluster` state
  files, and returns `inconclusive` `cluster_mismatch` with an
  `uncertain = true`/`charged = true` record whose `cancel_unproven = true`
  (accepted `scancel` is not terminal proof). The gateway treats that as
  unproven, retries a bounded CANCEL scoped to the returned cluster, and rejects
  with 409 `cluster_mismatch`/uncharge only for a transport status `ok` with
  an explicit authoritative proof record (`cancel_unproven = false` plus proof
  fields such as `cancel_status`/`cancel_code` in the allowed set or
  `cancel_requested = true`, matching the scheduler id, with no failure
  marker). Generic helper `status = ok`/`code = cancel_requested`,
  `cancel_requested = true` without explicit `cancel_unproven = false`, and
  retry-only responses are unproven; the gateway otherwise retains a charged
  uncertain record with the scheduler id and cluster
  (`uncertainty_code = cluster_mismatch`) until reconciliation or operator
  action.
* `bundle-manifest.json` pins the renderer revision
  (`computemcp-slurm-renderer-v3`), `inspect_kinds` and parser version
  (`computemcp-slurm-ops-parser-v8`) consumed by the gateway, plus
  `parser_versions`. The mux honors validated `timeout_s` for every typed
  operation and uses the 900 s provision default when managed lifecycle
  requests, including `OBSERVE` and `CANCEL`, omit it; one-query operations
  keep the 15 s default.  The additive manifest/`--capabilities` fields
  `environment_support`, `job_name_binding_v1`, `stdout_stderr_separated`,
  `test_only_estimate`, `build_manifest_v2`, `headless_jobs_v1`,
  `target_workspace_v1`, `data_mounts_v1`, `job_artifacts_v1`,
  `data_source_create_v1`, `placement_overrides_v1` and
  `test_only_placement_verify_v1` advertise
  optional helper behavior, and `inspect_kinds` lists the exact advertised
  inspection kinds;
  `bundle_revision` is `8`, while `helper_protocol` and
  `min_helper_protocol` stay `1` for the typed helper JSON contract; mux protocol is `3` with minimum `3`, so
  older mux protocol-2/helper peers fail closed
  (`unsupported_protocol`/`unsupported_capability`) with no legacy fallback.
  The gateway verifies the deployed `bundle-manifest.json` over the route
  connection and rejects an operation whose required capability,
  `renderer_revision`, `inspect_kinds` set or parser version is missing/false
  or mismatched instead of falling back; an explicit `inspect_kinds` list is
  authoritative (generic `INSPECT` never widens it and an empty list fails
  closed); `--capabilities` is an operator diagnostic, not a gateway runtime
  probe. Revision 5 added `placement_overrides_v1` and renderer
  `computemcp-slurm-renderer-v3` on top of revision 4's
  `data_source_create_v1`/`DATA_CREATE_SOURCE`; revision 6 added the closed
  `nodes` inspection kind and parser `nodes-delimited-v1`, revision 7 added
  the explicit `sacct` node-failure accounting fields and `sacct-delimited-v4`,
  and revision 8 adds `test_only_placement_verify_v1` with TEST_ONLY
  srun-placement verification;
  deploy the gateway before bundle revision 8 because an old gateway rejects
  the unknown `test_only_placement_verify_v1` manifest key fail-closed, and a
  new gateway rejects an old manifest through the parser v8 and `inspect_kinds`
  contract mismatch for typed operations. A new gateway reading an old deployed manifest treats
  `data_source_create_v1`/`placement_overrides_v1` as false (and an old
  renderer mismatch fails closed) and fails missing-source approval or
  placement operations closed with `data_capability_missing` /
  `unsupported_capability` while existing-source approvals keep working.  Test-policy association selection uses the explicit `@site-default`
  sentinel only for a site-default dimension (concrete names never widen;
  sentinels are skipped in draft candidate expansion); drafts label
  client-proposed associations provisional and block export/install until an
  administrator confirms them (clients cannot self-confirm; legacy drafts fail
  `stale_draft`).  Helper sanitization rejects C1 controls, bidi
  overrides/isolates and zero-width characters.
* **Read-only retrieval and log paging** (`job_artifacts_v1`). The additive
  `OBSERVE` fields are validated strictly and remain disabled for legacy
  requests when absent. `include_logs=true` with `log_offset` (int `>= 0`)
  and optional `log_limit` (`4..32768`, default `32768`) selects byte-offset
  log paging; the legacy 32 KiB tail is returned unchanged and keeps its exact
  record keys when both fields are absent. Paging returns sanitized text for
  both streams plus per-stream `offset`, `next_offset`, `size`, `eof`,
  `complete` and `truncated`, with `paging`, `log_offset`, `log_limit` and
  guarded `result` metadata. Each raw page consumes at most `log_limit` bytes,
  except that a bounded CSI sequence starting at the page offset may complete
  within `log_limit + 1024` bytes; logs have no checksum. The shared
  deterministic byte sanitizer strips bounded CSI sequences of at most 1024
  bytes, maps invalid UTF-8 bytes one-for-one to U+FFFD, and preserves
  page-independent concatenation for all byte inputs including EOF-truncated
  UTF-8 and CSI sequences. `artifact_op` (`list` or `read`) selects read-only
  artifact retrieval and is mutually exclusive with
  `include_logs=true`/`include_data_activation=true`. It requires
  `managed_job_id`, `settings_path`, `artifact_mount` (`workspace` or a
  recorded `data_<handle>`) and `artifact_path` (strict relative POSIX path,
  at most 1024 UTF-8 bytes, components at most 255 bytes, no absolute paths,
  traversal, empty components, controls, backslash or surrogates).
  `artifact_recursive`, `artifact_cursor`, `artifact_entry_limit` (`1..100`,
  default `50`) apply to `list`; `artifact_offset`, `artifact_byte_limit`
  (`1..65536`, default `65536`) and `artifact_version` (64 lowercase hex)
  apply to `read`. Listing uses streaming directory-fd scans capped at 5000
  examined entries (including skipped symlinks and special files) and
  recursion depth 8, globally sorts full relative POSIX paths,
  skips symlinks and special files, and uses canonical base64url cursor JSON
  `{"after":"<path>","v":1}` of at most 4096 chars. Reads use
  `O_NOFOLLOW`/`O_NONBLOCK`, component dev/ino checks, a pread loop for exact
  current bytes, and a pre/post `fstat` identity token (`sha256` of
  dev:ino:size:mtime_ns:ctime_ns) that rejects a supplied-version mismatch,
  mid-read mutation or between-page change as `artifact_changed`. A same-size
  in-place write on a filesystem whose timestamps stay unchanged within a
  coarse timestamp tick can go undetected until metadata changes. Roots come
  only from protected frozen settings and the persisted data plan validated
  against `expected_data_plan_digest` (64 lowercase hex without the `sha256:`
  prefix; null requires no plan file); roots overlapping state, storage,
  environment, image, writable, host home, workspace, home base or bundle
  paths, and final root symlinks, are rejected. Artifact list/read parser
  versions are `computemcp-slurm-artifact-list-v1` and
  `computemcp-slurm-artifact-read-v1`; paging logs keep
  `computemcp-slurm-logs-v1`. Guarded `result.json` metadata returns null on
  missing, unreadable, symlinked, malformed or job/scheduler-id-mismatched
  content without failing the page or artifact request.

## Queue-local environment deployments (config v2)

Canonical v2 Slurm environments use a per-deployment storage layout rooted at
`D = <container.storage-root>/<target>/queues/<queue>/environments/<environment>`:

```text
D/images/<generation>/sandbox/                         protected build template
D/images/<generation>/base.sif                         verified clean artifact
D/images/<generation>/manifest.json                    immutable provenance
D/writable/<generation>/agents/<client>/sandbox/       persistent private root
D/writable/<generation>/shared/sandbox/                shared job root
D/writable/<generation>/shared/sandbox.stamp           clean-source snapshot stamp
```

Target-scoped workspaces live outside `D` at
`R/workspaces/agents/<client>` or `R/workspaces/shared`, where `R` is the
target root (`<home_base>/<target>` or `<storage-root>-homes/<target>`). They
are mounted at `/computemcp/workspace` and use the same path across queues of
one target. The shipped manifest advertises `headless_jobs_v1`,
`target_workspace_v1` and `job_artifacts_v1`; the helper validates
`COMPUTEMCP_WORKSPACE_*` and the
base64 `COMPUTEMCP_RUN_PAYLOAD`, the provisioner creates the safe leaf
directory at mode 0700, and `computemcp-job.sh` calls
`computemcp-container.sh run` when `COMPUTEMCP_RUN_MODE=headless` and writes
`result.json` before exiting with the command status. Headless submissions
render `--output`/`--error` into `slurm-%j.out`/`slurm-%j.err` under the
protected job state directory; `OBSERVE` with `include_logs=true` returns
bounded sanitized tails plus the `result.json` summary for `job_logs`, and
`OBSERVE` with `log_offset` returns byte-offset log pages. Read-only
`OBSERVE` artifact list/read operations expose the recorded workspace or
selected data root with the bounds and path safety described above.

## Data-directory mounts and activation gate

The bundle advertises the `data_mounts_v1` and `data_source_create_v1`
capabilities. A managed Slurm job
submitted with a nonempty `data_handles` selection carries a validated mount
plan in the `SUBMIT` `data_mounts` field. `DATA_PROBE` remains read-only and
missing-directory records include `parent_canonical_path`, `parent_exists`,
`parent_is_directory` and `parent_writable` on the route. The typed
`DATA_CREATE_SOURCE` operation (manifest operation list remote cost 0) accepts
`target_path` and `expected_parent` with strict validation and creates one
missing single-level source directory under the canonical `expected_parent`
for pending-request approval only; it requires the parent to already exist and
be writable/searchable, never creates parents recursively, and itself refuses
any existing target (file, directory or symlink) with `data_source_changed`.
Approval creates only a path reported missing by `DATA_PROBE`; an existing
directory (including a symlink resolving to one) follows normal
existing-source approval, an existing file or other non-directory returns
`data_source_not_directory`, and a dangling symlink is never created
(`data_source_missing`). Approval validates destination/mount selection and
request state before calling `DATA_CREATE_SOURCE`, so deterministic approval
rejection leaves the target filesystem unchanged; same-request decisions are
serialized in the gateway. The provisioning helper writes
`<job_state_dir>/data-plan.json` atomically at mode 0600 before `sbatch`;
requests with no data selection have no plan file and keep the baseline
startup path. For a data-enabled Docker interactive job with
`build-location = login`, the login-side `prepare` stage builds only the
derived image (`prepare-run`) and defers container creation and data mounts to
the compute node after the activation gate in `computemcp-job.sh`. Every
data-enabled Apptainer fakeroot job (interactive private/shared and headless)
similarly defers writable-sandbox and host-home mutation on login: the trusted
helper marks the login-side prepare with
`COMPUTEMCP_DEFER_APPTAINER_WRITABLE=1`, and the helper verifies or builds only
the immutable generation template/manifest under the generation lock. Deferred
template configuration skips host authorized-key installation, so login never
creates or mutates `HOST_HOME` even when the template is built from scratch.
The compute node configures the private/shared writable sandbox, host home and
authorized key after the activation gate and before `start` (interactive) or
through `prepare-run` (headless); login submission therefore does not contend
with a live job holding that writable-sandbox lock. The same deferral applies
to every managed Apptainer fakeroot job (interactive or headless, data or no
data): login `prepare` verifies/builds the immutable template and writes the
per-job `writable-deferred` marker; the compute job configures the writable
sandbox and home under the acquired writable-sandbox lock. The writable-sandbox
lock is an OS `flock` on `<WRITABLE_SANDBOX>.lock`; its exclusion holds per
compute node and does not exclude same-key writers on different nodes where
`flock` does not coordinate nodes (measured on rosi GPFS: three same-key pairs
ran concurrently). Managed jobs wait for that lock with a bounded,
interruptible deadline (`SLURM_JOB_END_TIME` minus a 30 s margin and/or
`COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS`, default 3600 s and maximum 86400 s;
empty/0 uses the default and an unparseable `SLURM_JOB_END_TIME` is ignored)
and serialize while they contend on the same node instead of failing fast; a
bounded deadline expiry still exits 75 with a clear timeout message. The
setting is allowlisted/validated in managed settings and persisted by
`computemcp-provision.sh write_settings` when exported by a login provision-env
hook or supplied in managed settings. Private Apptainer fakeroot jobs with
`prepared_sandbox: true` are lock-free readers of the existing persistent
writable sandbox: they start it read-only with `--fakeroot --containall
--writable-tmpfs` and no `--writable`, write the root filesystem into a
per-job tmpfs upper layer discarded at job exit (`/run` and `/tmp` are
per-job binds), never build, configure or mutate the sandbox, skip
data-destination cleanup and preparation, verify the overlay fail-closed
inside the container (`/` in `/proc/self/mountinfo` must be
`overlay`/`fuse-overlayfs` and a rootfs probe write must succeed, else exit 1
with `prepared_sandbox requires a writable tmpfs overlay: <detail>`; GPFS
needs `fuse-overlayfs`; no fallback to `--writable`), report
`writable_concurrency: null` and `queue_behavior: parallel`, are excluded from
writer counts and still occupy one private job slot. The tmpfs upper layer is
bounded by the 64 MiB `sessiondir max size` default (larger rootfs writes fail
with `No space left on device`). Gateway admission is the authoritative
cross-node guard: a reader is refused with 409 `sandbox_busy` while any
non-terminal writer shares its sandbox key (target, kind, principal or `None`,
queue, environment, generation), and a writer is refused with the same code
while any non-terminal reader shares it; readers overlap each other. Writers
create the shared-storage marker `<WRITABLE_SANDBOX>.writer` (0600,
`O_CREAT|O_EXCL|O_NOFOLLOW`) then scan `<WRITABLE_SANDBOX>.readers/`; readers
create `<WRITABLE_SANDBOX>.readers/<JOB_ID>` (0600, directory 0700) then check
`.writer`; both fail fast with exit 75 and fail closed on stale entries (a
stale `.writer` is removed only by an operator; a stale reader marker is
pruned by the next writer only when the job state directory carries
`terminal.json`). `COMPUTEMCP_PREPARED_SANDBOX` (`1` for readers, absent or `0`
otherwise) is allowlisted and value-checked as `0`/`1`; the manifest declares
`prepared_sandbox_v1` without changing `bundle_revision`; the manifest also
advertises `derived_clean_v1`. Clean root mode keeps disposable per-job writes
and remains parallel without the lock, and
Docker/Podman runs (interactive and headless) skip the persistent sandbox
lock. `usage` and preview report additive `writable_concurrency` (1 for
Apptainer fakeroot, null for clean, non-Apptainer and `prepared_sandbox`
readers) and active/queued writer counts while `max_jobs` remains the
in-flight admission quota. `COMPUTEMCP_DEPLOYMENT_GENERATION` and
`COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` are validated and carried through the
per-job settings file when present.

**Compute-node activation protocol.** `computemcp-job.sh` checks for
`<job_state_dir>/data-plan.json` after per-job state/job-run lock setup and
before the writable-sandbox lock, any container runtime build, start, headless
run or user command. Queued data jobs therefore fail closed or wait for their
activation decision without first contending for an unrelated writer's
writable-sandbox lock. When the file is present it calls the fixed internal
`computemcp-container.sh data-gate` action
with the managed job state path as its only state argument; the action is
dispatched before any runtime prerequisite and rejects a wrong argument count,
a state directory outside `<storage-root>/<target>/state/jobs/<job_id>`, a
mismatched `COMPUTEMCP_SYSTEM`, a plan path outside that state directory or an
unsafe state directory before running its embedded validator. When data
settings (`COMPUTEMCP_DEPLOYMENT_GENERATION` or
`COMPUTEMCP_DATA_ACTIVATION_TIMEOUT`) are present but the expected plan file is
missing, the job fails closed before starting the container or user command;
baseline jobs without a data selection keep the unchanged startup path. The
provisioning helper writes the canonical plan fields `plan_digest`, `shared`,
`handles`, `audience` and `mounts`; the validator requires all of them,
strictly checks the plan (bounded size, at most 32 mounts, sorted unique
handles, unique/non-overlapping destinations, `ro`/`rw`, safe absolute paths
without control characters, `.`/`..`, duplicate separators, `,` or `:`),
recomputes the `sha256:<64hex>` digest for both private plans (full mount spec
including grant identity/revision) and shared plans (client-independent mount
facts plus the frozen audience) exactly as the Python mount-plan schema does,
and fails closed on a missing, stale or mismatched digest. It validates every
source on the allocated compute node, writes
`<job_state_dir>/data-activation-request.json` atomically at mode 0600 with
`job_id` (`COMPUTEMCP_JOB_ID`), `deployment_generation`
(`COMPUTEMCP_DEPLOYMENT_GENERATION`), a random `nonce`, `plan_digest`,
`target` (`COMPUTEMCP_SYSTEM`), `shared`, `handles` and `requested_at`, then
polls `<job_state_dir>/data-activation-decision.json`. The decision must carry
the exact `job_id`, `deployment_generation`, `nonce` and `plan_digest`, have
`allowed: true` and a live `expires_at`. The wait is bounded by
`COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` (default 600 s, allowed range 1..3600 s).
A denied, expired, malformed, mismatched or timed-out decision exits nonzero
before any container runtime or user command. An accepted decision is consumed
atomically (rename + inode check + unlink) and its bounded 0600 lease metadata
(`data-activation-consumed.json`) is persisted before continuing; after any
writable-sandbox lock wait the lease expiry is rechecked and the source
directories are validated again immediately before mounting. The
gateway observes the request through `OBSERVE` and answers through the typed
`DATA_ACTIVATE` helper operation. Pending-request approval of a missing source
uses the typed `DATA_CREATE_SOURCE` helper operation over the same route when
`data_source_create_v1` is advertised.

**Active-mount verification.** Before any interactive container endpoint/ready
publication (after Apptainer instance start or Docker start, before the SSH
banner) and before a headless user command runs, each expected data mount is
verified in the runtime namespace: `/proc/self/mountinfo` must contain exactly
one exact mountpoint entry for the destination with matching `ro`/`rw` options,
and `stat -Lc '%d:%i'` on the destination must equal the validated host source
directory's device/inode. Missing/duplicate mountpoints, sandbox-local inode
mismatches, access-mode mismatches, unreadable mountinfo/stat, or a missing
headless working directory fail closed (`mount_not_active`,
`mount_access_mismatch`, `mount_verify_unavailable`,
`headless_cwd_unavailable`) before ready or user execution; a
`mount_verify_unavailable` destination `stat` failure reports its errno class,
destination state, parent presence/listing and bounded raw `stat` error.
Data-enabled headless Apptainer runs start with `--pwd /` and verify before
changing to the requested cwd. Docker headless runs receive a bounded 0600
verification spec mount at `/run/computemcp-mount-spec` and check it in the
wrapper before `cd` or `exec`.

**Source checks on the compute node.** After gateway approval canonicalizes
a target root symlink and stores the canonical path, every source must exist,
be a real directory, have `realpath` equal to the planned native path, be
readable and searchable (`R_OK | X_OK`), and contain no nested mountpoints
(strictly below the source in `/proc/self/mountinfo`, with octal escapes
decoded). An `rw` approval also requires actual write access on the final
source directory (`W_OK | X_OK` for directories; file probes report `W_OK`
for consistency) via the helper's `writable` field; `ro` accepts readable but
non-writable directories. Intermediate ancestors may be owned by other users, have any
permissions (including non-setgid group-writable or world-writable modes) and
may be symlinks. The final source directory may be owned by another user and
accessed through group/other permissions or ACLs; workspace owner-only
restrictions do not apply to data sources. Probe, activation and compute-node
startup never create a missing source directory. Only explicit operator
approval of a pending data request creates a missing single-level source
directory through `DATA_CREATE_SOURCE` when the parent exists and is
writable/searchable and the canonical parent-derived candidate passes
protected-path validation; the helper itself refuses any existing target (file,
directory or symlink) with `data_source_changed`, creates under the canonical
`expected_parent` with mode `0755` masked by the route account umask and never
creates parents recursively. Only a path reported missing by `DATA_PROBE` is
created: an existing directory follows normal existing-source approval, an
existing file returns `data_source_not_directory`, and a dangling symlink is
never created (`data_source_missing`). This creation path requires capability
`data_source_create_v1`; old helpers and manifests remain parseable but fail
missing-source approval closed with `data_capability_missing`/unsupported
capability. This is a point-in-time check of mutable shared HPC storage:
path-component replacement or permission changes after validation are accepted
residual risks, and paths remain mutable live directories, not snapshots.

**Runtime argv and destination validation.** `computemcp-job.sh` exports the
validated plan path as `COMPUTEMCP_DATA_PLAN_FILE` to
`computemcp-container.sh` for interactive start and headless paths. Container
startup revalidates the plan, sources and destinations immediately before
constructing argv arrays. Destinations must be safe absolute paths and must
not overlap `/root`, `/home/<container_user>`, `/computemcp`,
`/computemcp/workspace`, `/computemcp-identity`, `/computemcp-runtime`,
`/proc`, `/sys`, `/dev`, `/etc`, `/usr`, `/bin`, `/sbin`, `/lib*`, `/run`,
`/tmp`, `/boot`, `/var`, `/opt` or the managed home. Overlapping or duplicate
destinations are rejected, as are selected sources overlapping each other or
the home/workspace binds in contradictory modes (a read-only mount is not
weakened by an overlapping read-write bind). A destination that already exists
as a symlink, symlink ancestor or special file fails closed with
`mount_path_conflict`; Docker images and clean SIFs also fail closed on any
existing file, symlink or non-empty directory. Apptainer sandbox trees are
checked directly and clean SIFs with a bounded `apptainer exec` check. For a
persistent writable Apptainer sandbox (`--writable`, default layer without an
overlay), a non-empty real directory or regular-file leaf at a data destination
is treated as sandbox-local residue after all plan/source/destination/security
validation passes: under the shared tracking lock it is atomically renamed
(never copied or deleted) into `<sandbox-parent>/data-mount-quarantine/q-<UTC
timestamp>-<owner>-<random>/payload`, with a strict 0600 `manifest.json`
recording destination, job/deployment/sandbox identity and payload inode/dev.
A new empty 0755 directory is then tracked and mounted; a structured
`data mount warning [destination_quarantined]` reports the preserved path.
Recovery reconciles interrupted manifest transactions idempotently, including
manifest-less empty or temp-only transaction directories left by a crash before
manifest publication, and does not block future prepares on preserved entries
from an older recreated sandbox inode; it fails closed with
`quarantine_state_invalid` on ambiguous content or tampered state. Symlink
components, non-directory ancestors, nested filesystem boundaries, special
files, cross-device bases and live tracking owners fail closed without moving
content. Quarantine directories are never auto-deleted. The helper never
auto-relocates a conflicting destination. After validation, a writable
Apptainer sandbox gets missing empty mountpoint directories created (including
missing parents) through directory file descriptors with `O_NOFOLLOW`;
existing empty directories are accepted. Created directories are recorded in a container-owned
sibling tracking file (`<sandbox>.data-mount-dirs.json`, mode 0600) bound to
the sandbox path, deployment identity and generation, with strictly validated
relative paths, owner/mode/size/shape checks and directory-fd `O_NOFOLLOW`
traversal. Each tracked entry carries per-job owner references keyed by the
managed job id and its state directory; existing tracked destinations used by
a new job gain that job's reference instead of being adopted or removed.
Prepare merges into valid existing tracking state and claim existing tracked
components along its destinations; a sibling `<sandbox>.data-mount-dirs.lock`
(mode 0600) serializes prepare and cleanup, and cleanup acquires it before any
tracking-file mutation, including when the sandbox root has disappeared. Local
`st_dev`/`st_ino` values are recorded only as metadata and are not compared for
equality, so valid tracking state remains usable across NFS or different
login/compute nodes. Entry-count and byte bounds are enforced before any
directory is created, and any tracking failure rolls back all directories
created by that prepare. Cleanup on `stop`, after a headless run, and before
the next start/run releases references of provably dead jobs (including the
invoking job's own once its runtime teardown is proven: the instance stop
returned 0, or a readable instance list proves absence for a
direct-interactive start whose recorded holder is live; headless exec stays
fail-closed, and an unreadable list or a missing/failing awk leaves teardown
unproven, so a failed or unverified stop fails closed) and removes a tracked directory only when no
reference remains and the directory is still empty; pre-existing directories,
non-empty directories, files and symlinks are never removed or followed.
Cleanup prunes them quiescent with respect to the writable-sandbox lock
(reused from fd 6/7 or taken without waiting after validating the lock path
and opening it without truncation), so no job can be between destination
preparation and its bind, and even while another job holds that lock it
still releases provably dead owners (a same-host marker whose recorded
process is gone) and prunes their now-empty directories, while owners whose
death cannot be proven on the cleaning host (missing owner state, unreadable process
metadata, missing /proc, or a free cross-node holder lock observed under a
busy sandbox lock) keep their reference and tracked empty directory for a
later retry; a free cross-node holder lock observed while cleanup itself holds
the sandbox lock is treated as dead. Both v2 and legacy headless Apptainer
writer runs re-assert tracked destinations host-side under the lock
immediately before the bind set is mounted, never inside the container
verifier; `prepared_sandbox: true` readers bind only existing destinations
and never create or re-assert them. A job is
live while its allocation holds the state
`job-run.lock` or while its per-owner liveness marker
`<state>/data-mount-dirs.active.<token>` identifies a live owner (created by
prepare and removed by cleanup). The marker records the job, sandbox path,
host identity, owner PID and process start time; a matching host identity
checks that exact process, and on another host the matching
`<state>/data-mount-dirs.active.<token>.lock` held by the job or its detached
holder is probed as the cross-node held lock. The marker lock is
acquired before prepare can expose references: direct/detached starts spawn
the detached holder before prepare and before instance start, the holder
creates and locks the marker lock, inherits the writable-sandbox lock for v2
direct starts (legacy starts have no writable-sandbox lock) or a duplicate of
the managed allocation's writable-sandbox lock descriptor for data-enabled
managed interactive starts, is recorded as the marker owner PID, and keeps the
lock for the container lifetime; prepare
refuses to write tracking state if an existing marker lock
is not held; prepare-failure paths stop the holder before any runtime was
started (pre-start, no teardown proof needed), while startup/banner failure
paths stop the holder only after runtime teardown is proven. An unproven stop keeps the holder alive as the
marker's live anchor (its PID and held marker lock stay live, and the
writable-sandbox lock stays held) until the holder's own instance/runtime
observation proves the runtime gone; a later cleanup therefore classifies the
owner as live and never prunes a destination the possibly-live instance may
still have mounted. If the instance list stays unreadable, the kept holder
holds the writable-sandbox lock indefinitely; later managed jobs wait
`COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS` and then exit 75, and the operator
recovers by running `stop` once the runtime is observable or by sending
SIGTERM to the holder PID recorded in `state/writable-lock.holder.pid`.
Headless
runs start a marker-lock holder anchored to the invoking run process before
prepare and hold that lock until the run process exits; managed allocations
already hold the state `job-run.lock` from before prepare. This closes the
cross-node prepare-to-holder startup window: references are never visible
without a held owner lock. If the marker lock cannot be created, validated or
acquired, startup fails closed before creation or reference publication.
Lock-versus-marker precedence is explicit: an actively held `job-run.lock`
proves liveness even when the marker is absent; an existing but unlocked
`job-run.lock` left behind by an earlier managed job never marks a job dead
when its marker still proves a live owner. Dead-process, reused-PID or
unlocked stale markers and job locks identify stale entries, which are pruned
at the next start/run or stop once the cleanup is quiescent; the invoking
job's `job-run.lock` is never probed (its own parent holds it while stop runs),
and its marker is removed only when it is dead. A live job's mountpoint is
preserved across concurrent and sequential headless reuse of the same writable
sandbox.
Invalid, tampered or symlinked tracking state, tracking-lock files, owner job
locks or liveness markers (including their lock files) fail closed without
modifying tracked directories or the tracking file; marker-lock validation
runs before the same-host process check in both prepare and cleanup.

**Upgrading from v1 tracking state.** Tracking files written by the previous
ownerless format have `version: 1` and no per-job owner references. Because
the old format cannot prove whether a recorded directory is still mounted by
a running pre-upgrade container, prepare and cleanup refuse it with
`state_invalid` instead of deleting or adopting its entries. To migrate:
stop any container using the affected sandbox (including containers started by
the previous helper), inspect every path listed in
`<sandbox>.data-mount-dirs.json`, remove the listed directories only if they
are empty and no container uses them, delete the sibling tracking file, and
retry. The refusal is safe and repeatable; it leaves the v1 tracking file and
directories untouched until this cleanup is done.

Immutable clean SIFs are never modified:
`--writable-tmpfs` selects Apptainer's disposable overlay, which creates
missing bind destinations inside the overlay.

The runtime argv is built as arrays, preserving spaces in paths without shell
splitting or `eval`:

```sh
# Docker: --mount never auto-creates a missing source; rw omits readonly.
docker create --mount "type=bind,src=/project/plasma/input,dst=/project/plasma/input,readonly" ...
docker create --mount "type=bind,src=/project/plasma/output,dst=/project/plasma/output" ...
# Apptainer: ro adds the :ro suffix; rw has no suffix.
apptainer instance start --no-mount "home,cwd,hostfs,bind-paths" \
  --bind "/project/plasma/input:/project/plasma/input:ro" \
  --bind "/project/plasma/output:/project/plasma/output" ...
```

Read-only access is enforced by the runtime bind (`readonly` for Docker,
`:ro` for Apptainer), not only by API checks. Apptainer data-enabled starts and
headless runs keep `--no-mount "home,cwd,hostfs,bind-paths"` and `--cleanenv`
where present; inherited `APPTAINER_BIND`, `APPTAINER_BINDPATH`,
`SINGULARITY_BIND` and `SINGULARITY_BINDPATH` are stripped before any
Apptainer invocation, while required home, GPU, `/run`, `/tmp` and runtime
mounts stay in place. Headless Apptainer runs load the validated run spec
before building the environment and pass `HOME`, `PATH`, forwarded host device
visibility variables (`CUDA_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`,
`ROCR_VISIBLE_DEVICES`, `GPU_DEVICE_ORDINAL`, `ZE_AFFINITY_MASK`,
`ONEAPI_DEVICE_SELECTOR`, `SYCL_DEVICE_FILTER`) and all user `run.env` entries
(for example `STATUS_FILE`, `STATUS_TOKEN`, module/MPI variables and a
validated absolute-directory `PATH`) through a fixed in-container POSIX
`/bin/sh` launcher instead of Apptainer `--env`/`APPTAINERENV_` translation
(Apptainer preserves image ENV `PATH`; Docker/Podman `docker_run` forces the
fixed system `PATH=/usr/local/sbin:...`, so the Docker/Podman headless wrapper
base `PATH` is that fixed PATH, not arbitrary image ENV `PATH` entries).
Docker/Podman headless runs merge `LD_LIBRARY_PATH` and `PATH` in the same
explicit-entry, existing-GPU-directory, base order before applying their clean
`env -i` environment, and strip loader/fakeroot keys from staged env. An
explicit job `ONEAPI_ROOT` is used for `LD_LIBRARY_PATH`/`PATH` expansion only
when it is an absolute normalized path: an invalid job value is neither
expanded nor replaced by the container base `ONEAPI_ROOT`; the invalid job
value is exported unchanged and the base `ONEAPI_ROOT` is suppressed. Without
a job `ONEAPI_ROOT`, a container
base `ONEAPI_ROOT` is expanded when valid and preserved in the child
environment. This preserves explicit variables under
`--cleanenv` and avoids Apptainer's refused `HOME`/`PATH` override warnings.
Because `--cleanenv` clears the invoking host environment (image/definition
environment is preserved) including host `LD_LIBRARY_PATH` (and GPU runtime
staging such as `/.singularity.d/libs`), the launcher rebuilds it at exec
time: explicit job entries first, then existing container directories for
`/.singularity.d/libs`, NVIDIA, AMD ROCm and Intel oneAPI, then the preserved
base value, with empty/relative entries dropped and duplicates removed. `PATH`
is merged from module entries first, then existing vendor bin directories
(`/usr/local/cuda/bin`, `/usr/local/cuda-*/bin`, `/usr/local/nvidia/bin`,
`/opt/rocm/bin`, oneAPI bin dirs or `$ONEAPI_ROOT`), base `PATH` and fixed
system directories. The data-mount verifier runs before this environment is
applied and strips loader/fakeroot variables. Policy rejects `LD_PRELOAD`,
`LD_AUDIT`, `COMPUTEMCP_*` and shell-init keys from user `env` maps; launchers
defensively strip those loader keys plus container/fakeroot-generated
`FAKEROOT*`, `FAKED_MODE` and `COMPUTEMCP_SUDO_FAKEROOT_ACTIVE`. Host
`provision-env` environment is not inherited across `--cleanenv` unless passed
in the job `env` map or installed in the image; host module trees are never
auto-bound (module-derived binaries/libraries must live in the image,
workspace or data mounts). Host device visibility variables are forwarded for
all headless runs and Apptainer interactive starts (`APPTAINERENV_*`);
Docker/Podman interactive SSH sessions build their environment from sshd and
do not receive these host visibility variables. No `nosymfollow` option or
extra bind environment is added; ordinary symlinks inside the dataset keep
their container-visible semantics.

**Headless working directory.** `computemcp-container.sh run` accepts a
headless `cwd` equal to or beneath `/home/<container_user>`,
`/computemcp/workspace` (when a workspace is mounted), or any selected data
mount destination, using component-boundary checks. Other host paths and `..`
remain rejected. Mount validation completes before the user command executes.

Homes live outside `D`.  When the target `home_base` is unset, the environment
home base is the disjoint sibling
`<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
(the direct provision/container shell fallback is
`<storage-root>-homes/<deployment_id>`); with an explicit `home_base` it
resolves once to
`<home_base>/<target>/queues/<queue>/environments/<environment>` (no
dotted-environment suffix).  A bare storage root `/`, `$HOME` or `~` is rejected at config
load and by setup (the policy fallback also rejects storage root `/` without
an explicit `home_base`).  Canonical layout separation applies to all v2
container/bundle targets, including non-Slurm/direct targets and dotted
environments, not only Slurm.  The helper adds `agents/<client>`
or `shared` below the base, mounts the resolved directory at
`/home/<container_user>` (and keeps `/root` mapped to the same host home), and
enforces `0700` on the home base/components.  The home path is keyed by client
identity (not the container username) and does not include the generation, so
private data persists across jobs and image rebuilds.  `COMPUTEMCP_CLEAN_HOME`
selects a validated relative subdirectory below `agents/<client>/`; shared
jobs reject it.  Traversal and symlink escapes are rejected at every path
component.
State/deploy paths (`container.storage-root`, state/jobs/settings and deploy
paths) must not equal or overlap (ancestor/descendant in either direction)
configured environment homes (`home_base`, `host_home`, environment paths);
the deploy directory must not overlap the target state path or equal root `/`,
and root `/` overlaps every absolute path.  Config load, bundle resolution
(deploy-layout recheck), the deployment layout helper and the shell
container/provision helpers reject that overlap (including home overlap with
storage/environment/image/writable paths).  The runtime helpers validate an
explicit `COMPUTEMCP_STATE_DIR`/effective state directory against homes,
`home_base`, `host_home`, deploy, environment, image and writable paths and
reject a state directory containing the storage root (state may live under the
storage root).  A custom `bundle.deploy-dir` is validated at config load/bundle
layout, while the direct provision shell helper checks only the default
`<storage-root>/bundle` path.  Same-UID protection relies on the separation plus 0600/0700 modes rather
than UID isolation inside the container.  Configuration writers and the draft installer share the persistent
`<config>.lock` (`<token>.lock` for token files); the installer preserves/checks
config owner UID/GID, rejects untrusted owners/modes and retains referenced
fragments/backups on failed rollback.

The gateway passes the frozen deployment identity and paths in the protected
per-job settings (and helper environment): `COMPUTEMCP_QUEUE`,
`COMPUTEMCP_ENVIRONMENT`, `COMPUTEMCP_DEPLOYMENT_ID`,
`COMPUTEMCP_RECIPE_BUILD_REVISION`, `COMPUTEMCP_ENVIRONMENT_DIR`,
`COMPUTEMCP_IMAGE_DIR`, `COMPUTEMCP_WRITABLE_SANDBOX_DIR`,
`COMPUTEMCP_IMAGE_DIGEST`, optional `COMPUTEMCP_ARCHITECTURE`,
`COMPUTEMCP_COMPUTE_PROVISION_ENV`, `COMPUTEMCP_BUILD_REVISION`,
`COMPUTEMCP_BUILD_SETUP_DIGEST` and `COMPUTEMCP_BUILD_HELPER_REVISION`,
alongside the existing
`COMPUTEMCP_SANDBOX_DIR` (template/build sandbox), `COMPUTEMCP_HOME_BASE`,
`COMPUTEMCP_SSH_USER` (resolved `container_user`), `COMPUTEMCP_ROOT_MODE`,
`COMPUTEMCP_CLEAN_HOME` and `COMPUTEMCP_CLEAN_IMAGE`.  Config v2 is required;
the frozen identity keys are mandatory and there is no legacy layout fallback.

* **fakeroot** builds the protected template once under a per-generation lock
  in a hidden staging directory and publishes the complete generation
  (`sandbox`, `manifest.json`, protected `identity/`) atomically into
  `<environment-dir>/images/<generation>`.  Existing generations are immutable
  and retained for running jobs.  The manifest is versioned
  (`format_version = 2`, `build_manifest_version = 2`) and records the
  generation/recipe revision, target/queue/environment, runtime, root mode,
  container account, architecture, image fields, canonical `source_identity`
  (`clean-sif`, digest-pinned `oci-digest`, explicitly unverified
  `mutable-tag`, or derived clean `derived-sandbox` with `verified=false`),
  `source_identity_verified`, the effective selected
  build-stage hook setup digest (`build_setup_digest`), the actual build helper
  revision (`build_helper_revision`) and the operator `build_revision` token.
  The generation hash is derived from these same versioned inputs, so changing
  the selected build-stage hook setup (login hooks for a login build, compute
  hooks for a compute build), the image/source identity, or the build helper
  rotation forces a new generation; editing the non-selected or runtime-only
  hook stage does not.  A mutable OCI tag never claims digest verification;
  the operator `build-revision` token (passed as `COMPUTEMCP_BUILD_REVISION`,
  default `"0"`) provides explicit rebuild/rotation control, and a digest
  pinned reference (`@sha256:...`) or clean SIF is marked verified.  The
  existing-template path verifies manifest version/digest and fields and fails
  closed on an incomplete or incompatible generation rather than reusing it.
  Writable copies are created per client (private) or one shared copy and are
  never shared across clients.  Login configure and the compute-node
  build/start use the same selected paths; the managed batch job holds an
  exclusive `flock` on its writable sandbox for the allocation lifetime on one
  compute node, waiting with a bounded interruptible deadline instead of
  failing fast on capacity contention (concurrent submissions on one node
  serialize; same-key writers on different nodes are not excluded where
  `flock` does not coordinate nodes, measured on rosi GPFS; a deadline expiry
  still exits 75 with a timeout message).  Login
  `prepare`/`configure` and direct starts acquire that same writable-sandbox
  lock before generation, build, configure or writable/home writes (honoring
  an inherited `COMPUTEMCP_WRITABLE_LOCK_HELD=1` descriptor); manual/direct
  contention still exits 75 with a busy message and leaves writable, home and
  template files unchanged.  Every managed Apptainer fakeroot job defers
  login-side writable/home mutation: login `prepare` acquires only the
  generation lock, verifies/builds the immutable template without touching
  `HOST_HOME`, and writes the `writable-deferred` marker; the compute node
  configures the writable copy, host home and authorized key under the
  acquired writable-sandbox lock after the activation gate (for data jobs)
  and before start/run.  A managed Apptainer fakeroot job with
  `COMPUTEMCP_PREPARED_SANDBOX=1` is a reader: the batch job replaces the lock
  block with `sandbox-marker reader-acquire`, `container.sh` starts the
  existing `COMPUTEMCP_WRITABLE_SANDBOX_DIR` read-only with `--fakeroot
  --containall --writable-tmpfs` and no `--writable` (readers never build or
  configure; a missing or unconfigured sandbox exits 1), proves the overlay
  inside the container (`overlay`/`fuse-overlayfs` root and a rootfs probe
  write, else exit 1 with `prepared_sandbox requires a writable tmpfs
  overlay: <detail>`), skips data-destination cleanup/preparation and stop
  host cleanup, and releases its reader marker in cleanup; a headless reader
  without a held marker exits 2.  Writers additionally hold
  `<WRITABLE_SANDBOX>.writer` and readers `<WRITABLE_SANDBOX>.readers/<JOB_ID>`
  (exit 75 on conflict; stale markers fail closed).  Clean root mode runs
  concurrently without the lock; preview/usage expose additive
  `writable_concurrency` and active/queued writer counts without lowering
  max-jobs admission, and readers report `null`/`parallel`, are excluded from
  writer counts and still occupy one private job slot.
  Direct-v2 `stop` keeps a live detached holder's writable-sandbox lock during
  mountpoint cleanup via a PID-checked stop-hold marker (stale markers from a
  dead stop process are ignored), avoiding a cleanup/start race without
  deadlock.
  Direct v2 starts have no outer job process, so `container.sh start` spawns a
  detached lock holder that inherits the open lock descriptor, records its pid
  in `state/writable-lock.holder.pid`, and keeps the lock for the container
  lifetime: it exits when the instance disappears, when the runtime pid file
  shows the container ended, or when `stop` signals it.  If the runtime is not
  observable the holder stays alive until `stop` (fail closed rather than
  releasing the lock while an instance may still be mutating the sandbox).
  When the instance list stays unreadable the kept holder holds the
  writable-sandbox lock indefinitely; later managed jobs wait
  `COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS` then exit 75, and the operator
  recovers by `stop` once the runtime is observable or by SIGTERM to the
  holder PID.
  Architecture checks compare the selected sandbox and requested
  `COMPUTEMCP_ARCHITECTURE` with the node.
* **clean** has two sources, selected by `COMPUTEMCP_CLEAN_SOURCE`:
  * **operator** (`COMPUTEMCP_CLEAN_SOURCE=operator`, or legacy settings that
    supply both keys) requires the operator-prepared
    `COMPUTEMCP_CLEAN_IMAGE` plus a matching `COMPUTEMCP_IMAGE_DIGEST`
    (`sha256:<64 hex>`).  It verifies the source digest, materializes an
    immutable `0444` copy at `<image-dir>/base.sif` with an immutable manifest
    under a lock, verifies the prepared image supports the configured non-root
    account, and never builds a writable sandbox.  Operator clean may use a
    different image than the fakeroot template and never consults a fakeroot
    generation or stamp.  A missing file, bad digest, tampered base/manifest or
    missing digest fails closed with no warning fallback.
  * **derived** (`COMPUTEMCP_CLEAN_SOURCE=derived` with
    `COMPUTEMCP_DERIVED_SOURCE_REVISION`, both `COMPUTEMCP_CLEAN_IMAGE` and
    `COMPUTEMCP_IMAGE_DIGEST` empty) snapshots the fakeroot generation named by
    the source revision under the same environment directory.  It prefers the
    shared writable sandbox when its `<sandbox>.stamp` is valid and no
    `<sandbox>.writer` marker exists, and otherwise falls back to the verified
    fakeroot template manifest.  The snapshot is staged in
    `images/.staging-<generation>.XXXXXX` (0700, private tmp), stripped of host
    identity, homes, keys, markers and runtime state, given
    `/computemcp/workspace`, a fresh Dropbear host key inside the image and the
    operator host-key path, built with `apptainer build --fakeroot`, verified
    as a regular non-symlink SIF owned by the operator account
    (`chmod 0444`, setuid-built root-owned SIFs fail closed), and published
    atomically under the generation lock (exit 75 when the generation appears
    concurrently).  The manifest records `clean_source="derived"`,
    `derived_source_revision`, `source_identity.kind="derived-sandbox"` with
    `verified=false`, `derived_source={kind,generation,stamp}` and
    `sif_digest`.  Existing derived generations are reused when kind and stamp
    match; a changed stamp/kind rebuilds `base.sif` then `manifest.json` in
    place under the lock.  Start and headless run never build and take no
    generation lock: they verify the manifest, require `base.sif` SHA-256 to
    equal `sif_digest`, and require the current shared-sandbox stamp to match,
    failing closed with `Missing materialized clean base: <path>`,
    `Deployment manifest missing for <image_dir>.`,
    `Clean snapshot mismatch for <path>: expected ..., got ...` or
    `Clean snapshot is stale: <path>`.
  Both modes start with `--fakeroot --writable-tmpfs` and disposable per-job
  `/run` and `/tmp` binds, leaving the base unchanged.  Config v2 clean mode
  always requires the matching digest in operator mode; there is no
  record/warn fallback.
* **Hooks and stages** stay separate: the login stage applies
  `COMPUTEMCP_PROVISION_ENV` (the queue's `login` provision-env) while the
  compute batch job applies `COMPUTEMCP_COMPUTE_PROVISION_ENV` (the queue's
  `compute` provision-env).  Hook lines run in non-interactive Bash with a
  minimal inherited environment; the full login environment is not inherited.
  Production `module` is usually a shell function initialized by site startup
  scripts, so a bare `module load ...` line fails closed with an actionable
  error when `module` is not already defined.  Sites must make initialization
  explicit in each trusted stage hook, for example
  `source /etc/profile.d/modules.sh && module load apptainer` (or the site's
  equivalent), before any `module` command.  Environments cannot inject host
  hooks or command lines.  `INSPECT`, `TEST_ONLY`, validation, previews and
  drafts never run hooks, build images, acquire pins or submit.
* **Deployment binding** is verified through the settings allowlist and the
  immutable manifest: `SUBMIT` prepares only through the fixed bundle stage
  and validates the manifest before `sbatch` (deferring for a compute-node
  build); `ATTACH` requires the manifest to match the frozen deployment id,
  generation, recipe revision, root mode, container account, build manifest
  version, selected build-stage setup digest, build helper revision, build
  revision token and image/source identity, and rejects missing/mismatched
  generations instead of falling back to the current default.  Only
  `format_version = 2` / `build_manifest_v2` manifests are accepted; missing,
  incomplete or mismatched generations and settings fail closed.  `DETACH`
  remains able to clean up a relay even when the manifest was removed.  Host-key
  pins live only in the declaring queue-local environment table and are written
  through the gateway's queue-local pin API, never into a target recipe.
* **Container identity boundary** (fakeroot/Apptainer): the Dropbear SSH host
  key is operator-only identity.  The build generates it inside the staging
  sandbox, immediately moves it into the protected generation directory
  `<image-dir>/identity/dropbear_ed25519_host_key` (directory `0700`, key
  `0600`, operator-owned), and removes every copy from the template and all
  writable sandboxes.  At runtime the directory is bound read-only at
  `/computemcp-identity` and Dropbear reads the key from there; the agent
  account inside the container cannot read or mutate it.  Configuration and
  start fail closed if the protected key is missing, symlinked, wrongly owned
  or too broadly mode-permissioned, if the identity directory overlaps a
  writable layer, or if any writable sandbox still contains a Dropbear host
  key.  If a site cannot guarantee this protected host path and read-only bind
  behavior, fakeroot container provisioning must stay disabled rather than
  falling back to a shared key inside the writable sandbox.  Clean mode uses
  the operator-prepared immutable SIF's own host identity and never copies it
  into a writable sandbox.
* **Container identity boundary** (Docker, config v2): Docker keeps a protected
  ed25519 OpenSSH host identity in the same per-generation protected directory
  at `<image-dir>/identity/ssh_host_ed25519_key` (directory `0700`, private key
  `0600`, public key `0644`, operator-owned).  Creation and missing-public-key
  regeneration use host `ssh-keygen` under a lock and fail closed on symlinked
  paths, foreign ownership, unsafe modes or overlap with a writable layer.
  Docker containers bind `<image-dir>/identity` read-only at
  `/run/computemcp-identity`, and the container entrypoint stages a root-owned
  `0600` copy at `/etc/ssh/ssh_host_ed25519_key` for OpenSSH sshd.  The
  protected mounted source remains outside writable container state.

The gateway ships this bundle as package data and can deploy it for you: a
`[targets.X.bundle]` block in the gateway config makes the gateway upload the
files over the route connection into `deploy-dir`, then run
`computemcp-provision.sh` from there.  The upload happens only when the remote
content marker differs from the gateway's bundle hash, so a repeat connect moves
no bytes and a gateway upgrade re-deploys the new revision on the next connect.
Set `auto-deploy = false` to pin the copy already on the login node.

`deploy-dir` is optional and defaults to `<container.storage-root>/bundle`.  It
accepts an absolute path or the exact runtime-resolvable prefixes `$HOME`,
`$HOME/...`, `~`, `~/...` under the canonical path policy: other prefixes,
control/disallowed characters, relative paths, `.`/`..` components, repeated
slashes and root `/` are rejected, one trailing slash is normalized, and it
must not overlap the target state path (config load, bundle resolution and
runtime layout). It
must be on storage visible to the login node and to the compute nodes: the
batch step runs `computemcp-job.sh` and `computemcp-container.sh` there, so a
per-node `/tmp` breaks multi-node and most batch setups.  Place the bundle files side
by side only when you manage deployment by hand (the manual
`provision_command`/`close_command` path).  No site name, account, partition,
image, or path is hardcoded either way.

## Login-node requirements

Slurm client tools (`sbatch`, `squeue`, `scancel`, `srun`), Bash, `flock`,
`python3` (3.8 or newer), `ssh-keygen` (OpenSSH client tools, required for Docker
v2 protected container host-identity creation/regeneration), and the selected
runtime (`apptainer`, `docker` or `podman`).
The Apptainer configure step uses `python3` on the login node, so Python 3
remains a login node requirement even though the argument bridge itself is pure
Bash.  Compute nodes need the same runtime, `python3` and `ssh-keygen` (for
Docker v2 identity preparation/start paths).

`computemcp-provision.sh` applies `COMPUTEMCP_PROVISION_ENV` once at startup
before Slurm/prerequisite tool detection, and explicitly before the `attach`
and `shell` actions (a guard prevents a second evaluation in the same process),
so a login hook can put module-only `sbatch`, `srun`, `python3` and `flock` on
`PATH`.  `computemcp-job.sh` and `computemcp-container.sh` append
`/usr/local/bin`, `/usr/bin` and `/bin` to `PATH` only when missing and
propagate runtime-tool failures fail closed under a minimal scheduler export;
`computemcp-job.sh` recovers stripped `HOME`, `USER` and `LOGNAME` from the
account database (falling back to `id`/`pwd`) before applying the compute
hook, while `computemcp-container.sh` keeps the caller's `HOME` behavior.
`computemcp-job.sh` marks start as attempted before
invoking `container.sh`, and `container.sh` stops a started Apptainer instance
or a newly started Docker container when the post-start banner/endpoint check
fails so a failed start does not leak a runtime object.

### Podman in Slurm jobs

Podman shares the Docker path, including the container identity.  The container
of a job gets `--cgroups disabled`, so it stays in the cgroup of the job: no
`--cpus` or `--memory` is set, and the allocation limits it.  The job script
hides the systemd user session from Podman, which would otherwise move itself
and the container out of the job.  `--security-opt
label=disable` replaces the private SELinux label, because jobs share mounts.

### Docker prerequisites

`computemcp-container.sh` runs `docker` and `python3` on the Docker host.
Host `ssh-keygen` is required only for config v2 protected container
host-identity creation/regeneration (`docker_ensure_host_key`); a missing
`ssh-keygen` fails closed there with an actionable error, while legacy/non-v2
Docker `stop`, `endpoint` and `build` actions remain unaffected.  Docker v2
binds the protected
`<image-dir>/identity` directory read-only at `/run/computemcp-identity` and
stages a root-owned `0600` `/etc/ssh/ssh_host_ed25519_key` copy in the
container entrypoint for sshd.  The identity directory/key/public-key modes
(`0700`/`0600`/`0644`), ownership, symlink and writable-overlap checks are
enforced fail-closed as described above.

### Apptainer prerequisites

`computemcp-container.sh` probes Apptainer before `build`/`configure`/`start`
and fails with an actionable message instead of letting a later step emit an
opaque error:

* **Apptainer 1.x or newer.**  Legacy Singularity (major version `0`) is
  rejected.  An unparseable `apptainer --version` output is only a warning,
  because a site wrapper may hide it.  Selecting AMD GPUs (`--rocm`) requires
  Apptainer 1.1 or newer; the live CI installs pinned v1.6.1.
* **Working `--fakeroot`.**  The probe runs a bounded
  `apptainer exec --fakeroot ... true` no-op, using the existing sandbox or
  clean SIF when one is present.  When that fails, a setuid install is accepted
  if a setuid `starter-suid` (or legacy `starter`) helper is present, and
  otherwise unprivileged user namespaces are checked with
  `unshare --user --map-root-user true`.  Running as root also satisfies it.
  The CLI binary itself is not setuid on a setuid install, so its mode is never
  used as the test.  When none of these work the helper names the site policy:
  enable unprivileged user namespaces or install the setuid package
  (`apptainer-suid`).
* **Plain root-mapped user namespace.**  For fakeroot sandboxes the helper
  probes `apptainer exec --fakeroot <sandbox> /bin/sh -c ...` with
  `LD_PRELOAD`/`FAKEROOT*` (including `FAKEROOTFUID`, `FAKEROOTFGID`, `FAKEROOTSUID`, `FAKEROOTSGID`)/`FAKED_MODE` and the sudo marker cleared and
  requires `id -u` to be `0`.  This fails closed before start/run when the
  image is absent or the site has only a fakeroot preload over a non-root
  namespace; only the dedicated `COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE`
  test/operator override is honored (the generic
  `COMPUTEMCP_APPTAINER_PROBE` does not bypass this check).
* **A writable sandbox account.**  Some base images ship no `ubuntu` account.
  `%post` creates one when the shadow tools are present, and `configure` creates
  a non-root account with a free UID/GID when the image still has none.

For immutable `clean` root mode, `COMPUTEMCP_IMAGE_DIGEST` (`sha256:<64 hex>`)
is mandatory and pins the expected base-image SHA-256.  A missing or mismatched
digest aborts the run; there is no no-pin record/warn fallback.

## Gateway configuration

Complete config v2 example (queue-local environment + canonical bundle):

```toml
config-version = 2

[resource_pools.site]
max-active-jobs = 8
max-total-nodes = 8
max-total-gpus = 32
max-total-cpus = 192
max-total-memory = "3024000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.example]
ssh_targets = ["example-login"]
user = "agent"
client_key = "/home/USER/.ssh/computemcp_container"
provision_timeout = 960.0
home_base = "/scratch/agent/computemcp-homes"

# Let the gateway deploy and run this bundle; no manual copy or command.
[targets.example.bundle]
source = "computemcp-container"                  # canonical name only
# deploy-dir = "/scratch/agent/computemcp/bundle"  # default <storage-root>/bundle
# auto-deploy = true                               # false pins the deployed copy

[targets.example.node]
cpus = 24
gpus = 4
memory = "378000M"

[targets.example.allocation]
single-node = "gpu-proportional"
multi-node = "exclusive"
max-nodes = 4

[targets.example.container]
runtime = "apptainer"          # or "docker"
storage-root = "/scratch/agent/computemcp"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]              # subset of nvidia, amd, intel
host-home = "/scratch/agent/computemcp-host-home"
sandbox = true

[targets.example.slurm]
resource-pool = "site"
default-queue = "gpu"

[targets.example.queues.gpu]
partition = "REPLACE_WITH_PARTITION_NAME"
account = "REPLACE_WITH_SCHEDULER_ACCOUNT"
qos = "normal"
default-environment = "development"
default-time = "02:00:00"

[targets.example.queues.gpu.limits]
nodes = 4
time = "02:00:00"

[targets.example.queues.gpu.environments.development]
architecture = "x86_64"
root_mode = "fakeroot"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
gpus-per-node = 1
walltime = "02:00:00"

[targets.example.slurm.sbatch]
ntasks-per-node = 1

[targets.example.slurm.sbatch.mapping]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"
exclusive = "exclusive"

[targets.example.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.example.slurm.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[clients.alpaka]
token = "REPLACE_WITH_PROJECT_TOKEN"

[clients.alpaka.access.example]
max-jobs = 1

[clients.alpaka.access.example.queues.gpu]
environments = ["development"]
max-jobs = 1
```

`COMPUTEMCP_SSH_PUBLIC_KEY` is derived by the gateway from the target's
`client_key` (the `.pub` half, or `ssh-keygen -y`); the private key stays on the
gateway host. An explicit `provision_command` target uses the operator-placed
key (or the helper reuses an existing `authorized_keys`).

`provision_command` and `close_command` are only needed for manual deployment; a
`[bundle]` block replaces them, and the gateway derives the command from
`deploy-dir`.  Replace the placeholder target, partition, and paths with site
values.

### Gateway keys to behavior

| `[targets.X.bundle]` key | Behavior |
| --- | --- |
| `source` | Which shipped bundle to deploy. Only canonical `computemcp-container` is accepted; the historical `computemcp-slurm` alias is rejected |
| `deploy-dir` | Remote directory (absolute or exact `$HOME`/`~` prefix, canonical path policy, no root `/` or state overlap), validated at config load, bundle resolution and deployment layout and protected from homes; defaults to `<storage-root>/bundle`. The direct provision shell helper checks only the default deploy path for home overlap. Runtime helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state against homes/deploy/environment/image/writable and reject state containing storage-root. Overwritten only when the content marker differs |
| `auto-deploy` | `true` (default) re-deploys on a hash change; `false` pins the deployed copy |

| `[targets.X.container]` key | Behavior |
| --- | --- |
| `runtime` | Selects the Apptainer or Docker code path; `podman` shares the Docker path |
| `storage-root` | Base for the system state and sandbox directories; canonical Slurm targets require an absolute safe path, while direct/non-Slurm targets also accept `$HOME`/`~` prefixes for subdirectories expanded on the target host; a bare storage root `/`, `$HOME` or `~` is rejected at config load and by setup. All v2 container/bundle targets (Slurm or non-Slurm, including dotted environments) default homes to the disjoint sibling `<storage-root>-homes` (the policy fallback also rejects root `/` without an explicit home base) |
| `image` | Base image; `docker://` for Apptainer, plain reference for Docker and Podman |
| `gpus` | GPU vendors to expose; missing devices are reported and skipped |
| `host-home` | Directory whose `.ssh/authorized_keys` the container trusts; all v2 container/bundle targets (including non-Slurm/direct and dotted environments) reject overlap with storage/environment/image/writable/state/deploy paths |
| `sandbox` | Informational request flag; the helper reads the actual path |
| `build-location` | `login` (default) builds the sandbox or Docker image on the login/head node; `compute` builds or creates the runtime on the first allocated compute node (use on an architecture-mismatched partition such as an ARM partition with x86-64 login nodes). This applies to both runtimes: with `compute` and the Apptainer runtime the login node skips the sandbox build, while with the Docker runtime the login node skips the image build and the compute-node job builds the image and creates the container there. `compute` requires Slurm; on a non-Slurm target the helper warns and falls back to building on the login/remote node |

The gateway exports the resolved values as `COMPUTEMCP_SYSTEM`,
`COMPUTEMCP_STORAGE_ROOT`, `COMPUTEMCP_IMAGE`, `COMPUTEMCP_GPU_VENDORS`,
`COMPUTEMCP_HOST_HOME`, `COMPUTEMCP_CONTAINER_RUNTIME`,
`COMPUTEMCP_BUILD_LOCATION`, and `COMPUTEMCP_SANDBOX`.  It also exports
`COMPUTEMCP_NODES`, `COMPUTEMCP_CPUS_PER_NODE`, `COMPUTEMCP_GPUS_PER_NODE`,
`COMPUTEMCP_MEMORY_PER_NODE_MIB`, `COMPUTEMCP_EXCLUSIVE`, `COMPUTEMCP_MODE`,
`COMPUTEMCP_SBATCH_ARGS`, and `COMPUTEMCP_SRUN_ARGS`.

`COMPUTEMCP_SBATCH_ARGS` and `COMPUTEMCP_SRUN_ARGS` hold one complete argument
per line, with no trailing newline.  An empty value means no arguments.  The
helper parses both with `mapfile -t` into Bash arrays and never uses `eval` or
unquoted expansion.  `sbatch` and `srun` stay separate stages: the helper never
copies submission options into the job step.

Separately, the gateway reads optional Slurm helper settings from its own
process environment and wires them into the typed helper and mux (no TOML
field): `COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH` and
`COMPUTEMCP_SLURM_CONF`; the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias is
rejected fail-closed.  The helper
composes scheduler `PATH` from those trusted directories plus
`/usr/local/bin:/usr/bin:/bin`, requires tools and every site PATH entry to be
an existing real directory whose final entry and every ancestor are owned by
root or the current user with no symlinks and no group/world write bits (a
root-owned sticky ancestor such as `/tmp` is allowed; the final entry never
is; lstat plus `O_NOFOLLOW|O_DIRECTORY` reopen and fstat recheck), derives
`HOME` from the account `passwd` entry, exports `COMPUTEMCP_SLURM_CONF` to
children as `SLURM_CONF`, and strips inherited `SLURM_*`.

## Storage layout

By default the helper uses
`$COMPUTEMCP_STORAGE_ROOT/$COMPUTEMCP_SYSTEM`; when the configuration sets no
storage root the helper config-free fallback is `$HOME/.local/share/computemcp`
(the setup wizard default remote root is `/scratch/USER/computemcp`).  Under
the system directory:

| Path | Contents |
| --- | --- |
| `sandbox/` | Writable Apptainer sandbox for fakeroot jobs (Apptainer runtime) |
| `state/` | Target-level state root |
| (homes) | Canonical v2 container/bundle targets (Slurm or non-Slurm, including dotted environments) default to the disjoint sibling `<storage-root>-homes` (see "Homes" below); a non-managed helper run may use the system-directory home |
| `state/jobs/<job_id>/` | Per-job record: Slurm id, cluster, mode, root mode, home, instance name, readiness node, container port, per-job settings, locks, logs and relay files |
| `state/jobs/<job_id>/runtime/` | Per-job writable runtime directory bound into the instance (port file, Dropbear PID, `/run`, `/tmp`) |

Slurm jobs always use `state/jobs/<job_id>/`; there is no older single-job
`default` layout fallback.  Direct (non-Slurm) Docker targets keep the
target-level `state/` directory.  There is no global `state/jobid` or
`state/relay.ready`: two jobs never share a numeric id, a relay port, a PID
file or a readiness marker.

## Homes

The host directory mounted as the container home comes from
`COMPUTEMCP_HOME_BASE`. Canonical layout separation applies to all v2
container/bundle targets, including non-Slurm/direct and dotted environments.
For a managed config v2 queue-local environment the
gateway resolves it to `<home_base>/<target>/queues/<queue>/environments/<environment>`
or, when `home_base` is unset, to the disjoint sibling
`<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`; a
direct v2 helper invocation without the value derives
`<storage-root>-homes/<deployment_id>` (and exits 2 for a root `/` storage
root). The helper adds `shared/` or `agents/<client>/` below that base. A
a bare storage root `/`, `$HOME` or `~` is rejected at config load and by setup
(the policy fallback also rejects root `/` without an explicit `home_base`).

| Job | Host directory |
| --- | --- |
| Shared job (`COMPUTEMCP_JOB_KIND=shared`, default) | `<home-base>/shared/` |
| Private job (`COMPUTEMCP_JOB_KIND=private`) of client X | `<home-base>/agents/X/` |
| Private job with `COMPUTEMCP_CLEAN_HOME=/benchmarks/run-42` | `<home-base>/agents/X/benchmarks/run-42/` |

`COMPUTEMCP_CLIENT_ID` identifies the authenticated client for a private job.
The helper strips a leading `/` from `COMPUTEMCP_CLEAN_HOME`, so
`benchmarks/run-42` and `/benchmarks/run-42` name the same directory.  It
rejects an empty path, the home root, `..` traversal, client ids containing a
path separator, and symlinks anywhere below the resolved home base.  Missing
directories are created; existing content is preserved.  Shared jobs always use
the shared home, so `COMPUTEMCP_CLEAN_HOME` on a shared job is rejected.

## Root modes

`COMPUTEMCP_ROOT_MODE` selects `fakeroot` (default) or `clean`.

* **fakeroot** keeps one persistent writable Apptainer sandbox per target.
  Running fakeroot jobs on one node see packages installed by another, and
  changes survive job termination.  Dropbear starts under a minimal
  `/usr/bin/fakeroot` wrapper for login/setuid/account switching in
  Apptainer's root-mapped user namespace without subuid mappings;
  `configure` replaces `/usr/lib/sftp-server` and `/usr/libexec/sftp-server`
  with clean wrappers around `/usr/lib/openssh/sftp-server`.  The configured
  login shell, SFTP subsystem wrapper and headless commands strip
  `LD_PRELOAD`, `FAKEROOT*` (including `FAKEROOTFUID`, `FAKEROOTFGID`, `FAKEROOTSUID`, `FAKEROOTSGID`), `FAKED_MODE` and stale sudo-fakeroot marker
  variables and run without a global libfakeroot preload while preserving
  `PATH`, `CUDA_VISIBLE_DEVICES` and a valid
  `LD_LIBRARY_PATH`; Apptainer headless runs use `--cleanenv` (host environment
  cleared; image/definition environment preserved) and a fixed `/bin/sh`
  launcher that rebuilds `LD_LIBRARY_PATH` and `PATH` from explicit job
  entries, existing GPU runtime directories/bins, the preserved base value and
  fixed system directories (see the data-mount and GPU vendor sections).
  `configure` installs a non-setuid `/usr/local/bin/sudo`
  shim into the sandbox.  Normal commands such as `sudo apt-get ...`,
  `sudo dpkg ...`, `sudo gpg ...`, `sudo tee /etc/...` and `sudo chown ...`
  run under a short-lived `/usr/bin/fakeroot` environment.  The shim accepts
  `-E`, `-H`, `-n`, `--` and `-u root`/`-u 0`, rejects non-root `-u` and
  interactive `-i`/`-s`, preserves stdin/stdout and the exact exit code, strips
  stale fakeroot variables and avoids nested fakeroot.  It has no password
  authentication or setuid bit; fake root exists only inside the container
  namespace.  Interactive `sudo -i`/`sudo -s` is unsupported; use the existing
  container session or run `sudo <command>`.  Normal login/headless background
  processes are clean, but do not background long-lived work inside a
  `sudo`/fakeroot command: its descendants inherit `FAKEROOTKEY`, loaded
  `libfakeroot` and the active marker while the short-lived `faked` daemon
  exits with the outer sudo command, so a later nested `sudo` in such a
  background descendant may be misclassified as live and hit a dead-daemon
  semop error.  Keep the outer sudo command alive until background children
  finish or start background builds from the normal login/headless environment.
  Sandboxes carry a runtime contract marker; v2 templates or writable copies
  with a stale or missing runtime contract (including the previous global
  fakeroot wrapper layout) are rejected and must be rebuilt by removing the
  stale generation; a bundle update changes the build helper revision and thus
  the deployment generation, so old fakeroot generations are not reused.
  Non-v2 legacy sandboxes are upgraded in place by `configure`.
* **clean** starts an operator-prepared immutable SIF named by
  `COMPUTEMCP_CLEAN_IMAGE`.  The helper records its SHA-256 in
  `state/jobs/<job_id>/image.digest` and prints the digest; the base is never
  modified.  Each job gets ephemeral writable `/run` and `/tmp` plus its own
  runtime directory.  A prepared clean base must install the gateway SSH
  account/key bootstrap and a start script that reads
  `/computemcp-runtime/container.port`.  Clean mode requires Apptainer.

## Stages

* `prepare` is the fixed login stage used before submission: it validates the
  protected per-job settings file and deployment manifest and writes the
  durable state without calling `sbatch`; typed `SUBMIT` invokes it before the
  scheduler call.
* `submit` builds/configures the container when needed, calls
  `sbatch --parsable`, persists the numeric id and cluster immediately, and
  returns. It never waits in the queue and never starts a relay. Before
  `sbatch` it persists the derived `job_name_token` and passes the canonical
  31-character `--job-name=computemcp-<20hex>`, so a crash between acceptance
  and id persistence is recoverable from the durable JobName without any site
  accounting flag.
* `observe` reads `squeue` and the job's readiness file and prints
  `STATE pending|starting|ready|terminal` without blocking, plus
  `STATE unavailable` when a scheduler state query fails (never terminal).
  It queries the tracked id with `--noheader --user <user> --format <four
  fields>` (`%i`, `%T`, `%u`, `%j` joined by ASCII `0x1F`) `--jobs <id> --all
  --states=all`, rebuilding argv with the current cluster so hidden partitions
  and states are visible; exact field counts and id/user/JobName binding are
  required, only bounded invalid-job-id stderr is absence and other nonzero
  errors remain query failures. Terminal squeue rows and missing active rows
  fall back to `sacct` (`-X -n -P -j <id> -u <user>
  --format=JobID,State,Cluster,User,JobName`, scoped `--clusters=<cluster>`
  or `--local`, exact five-field validation, filtered by id/cluster/user/
  exact canonical JobName and fail-closed on malformed, ambiguous or
  contradictory rows); only a proven absent row
  from successful queries (or a tracked id with no `sacct` installed after a
  successful empty `squeue`) is `terminal` so a quota slot cannot stick.
  Requeue, signal, stage, reservation-hold, suspend, canceling, power-up,
  `SPECIAL_EXIT` and unknown native states map to `starting`, so a transient
  state or future Slurm token never releases quota.
* `attach` polls until the job publishes readiness, starts (or reuses) this
  job's login-node relay, verifies the endpoint and prints
  `ENDPOINT 127.0.0.1:<port>`. It applies the login provision hook exactly once
  per helper invocation before dependency checks (and `shell` does the same
  before locating `srun`), refuses `unavailable` or unknown scheduler state,
  and scopes squeue, accounting and relay `srun` with
  `--clusters=<tracked cluster>` when `sbatch --parsable` returned one; the
  relay start key includes the tracked cluster. If the persisted id was lost,
  `observe`, `attach` and `cancel` recover it by exact canonical JobName via
  `squeue` (`%i`, `%j` separated by ASCII `0x1F`) and then `sacct`
  (`JobID,State,Cluster,JobName`, exact four-field validation including the
  recovered cluster), failing closed on malformed, duplicate or contradictory
  rows before doing anything else.
* `cancel` runs an explicit `scancel` for the tracked job, scoped with
  `--clusters=<tracked cluster>` when known, and stops its relay. A terminal
  row or an id proven absent from both the active view and accounting invokes
  no `scancel` and is an idempotent no-op; a state/recovery query failure
  refuses cancellation with a non-zero exit, and a non-zero `scancel` exit
  status is propagated without reporting success.
* `detach` stops only the relay. It never calls `scancel`; the Slurm job and
  its durable files keep running.
* `stop` stops a direct container (files remain) or, for a Slurm job, behaves
  as `detach` (never `scancel`).
* `shell` applies the login provision hook once before locating `srun` and
  passes `--clusters=<tracked cluster>` when known.
* `status` reports the job identity, numeric Slurm id, cluster, tracked state,
  ready node and relay endpoint without mutating state.

The job id can be passed as the second argument or in `COMPUTEMCP_JOB_ID`; it
is an opaque computeMCP identity, not the numeric Slurm id.  Each job gets a
distinct instance name (`computemcp-<uid>-<system>-<job_id>` unless
`COMPUTEMCP_CONTAINER_NAME` is pinned) and, when
`COMPUTEMCP_CONTAINER_PORT` is `0` or unset, a free dropbear port chosen on the
compute node and published in its own state directory.  Two jobs on one compute
node therefore get distinct instance names, ports and runtime files.

Set `storage-root` on a filesystem reachable from login and compute nodes.
Avoid a small home quota when building images.

## Auto-build and SSH key

The login-node helper checks for the sandbox directory (Apptainer) or the
derived image `computemcp-<system>:latest` (Docker). When it is absent and
`build-location = "login"` (default), the helper builds it on the login node
and then configures the SSH public key. When the container exists, the helper
only configures it. With `build-location = "compute"`, the login node skips the
build for a missing sandbox and the batch job builds it on the first allocated
compute node before starting; `clean` mode does not use this path. On a
non-Slurm target, `build-location = "compute"` emits a warning and falls back
to building on the login/remote node.

The SSH public key comes from `COMPUTEMCP_SSH_PUBLIC_KEY`, then
`COMPUTEMCP_SSH_PUBLIC_KEY_FILE`, then an existing
`$COMPUTEMCP_HOST_HOME/.ssh/authorized_keys`.  A `[bundle]` target gets
`COMPUTEMCP_SSH_PUBLIC_KEY` derived from the gateway `client_key`, so no manual
placement is needed; an explicit `provision_command` target relies on the other
two.  Public-key-only access, per-user UID checks, and symlink-safe config
writes are preserved from the reference scripts.

## SBATCH and SRUN argument transport

The helper parses `COMPUTEMCP_SBATCH_ARGS` into `SBATCH_ARGS` and appends only
protocol options it owns (`--parsable`, `--job-name`, and output/error when
the deck has none). Managed config v2 stages reject `job-name`, `output` and
`error` because the binding renderer owns them, and reject `comment` as an
unsupported option; there is no legacy stripping path. It submits with:

```bash
sbatch "${SBATCH_ARGS[@]}" "${HELPER_ARGS[@]}" "$JOB_SCRIPT" "$SETTINGS"
```

Queue profiles own partition, account, QoS and time; the gateway emits
`--account=<account>` into `COMPUTEMCP_SBATCH_ARGS` when configured, and an
unset or empty value adds nothing. The helper never reads removed manual
resource environment variables.

The settings file carries the container configuration and `COMPUTEMCP_SRUN_ARGS`
for the relay's `--connect` steps, and is passed to the batch script as a
positional argument.  Slurm delivers positional arguments verbatim even under
`--export=NONE`, so the helper does not touch the user's `--export` policy.  An
`--export`-based bridge was rejected because it can silently override or be
overridden by that policy, which the design forbids.  `computemcp-job.sh`
sources it and starts the container DIRECTLY on the batch node (not via `srun`),
so a fakeroot instance is not torn down with a transient step.

## GPU vendors

`gpus` is a comma list drawn from `nvidia`, `amd`, `intel`.  The Apptainer path
adds `--nv` for NVIDIA, `--rocm` for AMD when `/dev/kfd` exists (no duplicate
`/dev/kfd`/`/dev/dri` binds; requires Apptainer 1.1 or newer), and binds
`/dev/dri` for Intel.  CUDA, ROCm and
Intel oneAPI libraries/tools are expected in the image, workspace or selected
data mounts; no automatic host `/opt/intel/oneapi` bind is added, so
image-provided oneAPI paths are never masked and missing sandbox destinations
do not fail startup.  Headless `--cleanenv` runs reconstruct `LD_LIBRARY_PATH`
and `PATH` with existing container GPU runtime library/bin directories when
they exist.  The Docker path adds `--gpus all` for NVIDIA, `/dev/kfd` plus
`seccomp=unconfined` for AMD, and `/dev/dri` for AMD/Intel.  With Podman, NVIDIA
devices come from CDI (`nvidia.com/gpu=all`).  All headless runs and
Apptainer interactive starts (`APPTAINERENV_*`) forward host GPU visibility
variables (`CUDA_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`,
`ROCR_VISIBLE_DEVICES`, `GPU_DEVICE_ORDINAL`, `ZE_AFFINITY_MASK`,
`ONEAPI_DEVICE_SELECTOR`, `SYCL_DEVICE_FILTER`); Docker/Podman interactive
SSH sessions build their environment from sshd and do not receive these host
visibility variables.  The helper pre-checks and skips AMD when `/dev/kfd`
is missing and Intel when `/dev/dri` is missing; NVIDIA relies on the
runtime's own host driver handling (`--nv`, `--gpus`, CDI) without a host
device-node precheck.  Devices are shared; these flags do not reserve GPUs.

## Manual invocation

When `COMPUTEMCP_SBATCH_ARGS` is empty, `SBATCH_ARGS` is empty and Slurm
defaults apply; the helper no longer reads manual resource environment
overrides (`COMPUTEMCP_PARTITION`/`ACCOUNT`/`CPUS`/`GPUS`/`MEMORY`/`TIME_LIMIT`
were removed). Config v2 is required for gateway-managed targets, and the only
accepted bundle source is `computemcp-container`.

Useful variables when running by hand: `COMPUTEMCP_CONTAINER_PORT` (container
SSH port; for Slurm jobs `0` or unset makes the compute node choose a free
ephemeral port, published in the job state directory as `container.port`; for
non-Slurm direct targets and Docker containers the default is 2222),
`COMPUTEMCP_FORWARD_PORT` (optional explicit
login-node relay port; by default the port is chosen dynamically, see below),
`COMPUTEMCP_WAIT_SECONDS` (job wait, default 900), and
`COMPUTEMCP_SSH_WAIT_SECONDS` (banner wait, default 120).

## Environment bootstrap

`computemcp-job.sh` sources the per-job settings file first, so the container
start survives `--export=NONE` or a custom export policy.  The settings file
carries the resolved absolute paths and the site hooks
`COMPUTEMCP_PROVISION_ENV` / `COMPUTEMCP_COMPUTE_PROVISION_ENV` (one
`source`/`module load` line per newline).  The helper applies the login lines
once at startup before Slurm/prerequisite tool detection and explicitly for
`attach`/`shell` actions (the guard prevents duplicate evaluation in one
process), and the batch script recovers stripped `HOME`/`USER`/`LOGNAME` from
the account database before applying the compute lines on the compute node,
where the login-node module environment does not propagate.  Each stage runs in
non-interactive Bash with a minimal environment; if a hook line invokes
`module` before the module system is initialized in that shell, it fails
closed with an actionable message naming the required explicit site
initialization line (for example `source /etc/profile.d/modules.sh`).  The
batch script uses no PTY, and the relay's `srun --connect` steps use no PTY
either.

## Relay port allocation

The helper runs on the login/route node and is the authority for what is free
there, so it lets each relay bind an ephemeral loopback port by default (binding
port `0` and reading the concrete port back from its own
`state/jobs/<job_id>/relay.ready`).  Relay starts pass the job id and an
explicit endpoint file, and publish the ready record atomically, so several
relays can run concurrently on one login node and concurrent starts do not
clobber a shared registry.  Two bundle targets that share one login node
therefore never collide, which a fixed default port would.  The resolved
concrete port is persisted to `state/jobs/<job_id>/relay.port`; a reconnect
against the same job reuses it as long as the tracked relay is still running,
so the endpoint does not move and the relay is not restarted. `detach` and
`stop` remove the relay files, so a fresh attach after a detach picks a new
port.  Setting `COMPUTEMCP_FORWARD_PORT` to an integer
`1..65535` overrides this dynamic choice and is used verbatim; any other value
fails with exit 2.

## Lifecycle

`submit` reuses or creates the tracked allocation and returns after persisting
the scheduler id and cluster. `observe` and `attach` consult active queue state
first and accounting before declaring a tracked job absent; a state-query
failure reports `unavailable` and refuses reuse/attach rather than silently
resubmitting. `cancel` is the only operation that runs `scancel`; a terminal or
proven-absent id is an idempotent no-op, and `detach` and Slurm `stop` leave the
allocation alive. A detached ready gateway job reports `detached: true` while
its state stays `ready` and reattaches through typed ATTACH on the next
exec/file/PTY use (new endpoint generation); gateway shutdown/target-stop
detach concurrently under a 5 s bound. Container homes and immutable base
images are preserved by detach, stop and cancel. On a timeout the job stays
tracked so the next `attach` can reuse it. `SUBMIT`/`ATTACH`/`DETACH` fail
closed with `settings_mismatch` if the frozen settings file or request differs
from the authoritative frozen settings. When a run fails after submission, the helper prints the
job id and cluster so a half-started allocation is never silent. `status`
reports the job id, numeric Slurm id, cluster, state, ready node and relay
endpoint. Multi-node **admission** reserves all requested nodes (and charges
all of them), but the computeMCP **container and relay launch on the first
allocated node only**; per-node container steps and system MPI remain deferred.
CLI/MCP preview, confirmation and status output keep that distinction explicit
before charging several nodes. Node counts outside `1..100000` fail before any
scheduler call.

## Connect-time overrides

The gateway accepts `--set` overrides before it renders the argument lists, for
example `--set gpus-per-node=2` or `--set nodes=2`.  Overrides feed the mappings
and never the other way around.  Multi-node overrides are accepted when the
configured policy permits them and the allocation renders all per-node
resources.
