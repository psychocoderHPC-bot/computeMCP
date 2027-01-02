# Architecture

How the `computeMCP` pieces fit together, where the security boundary is, what
lives in the source tree, and how the gateway talks to a provisioner.
Operator procedures live in [operations.md](operations.md); environment
variables and CLI flags in [configuration.md](configuration.md); the
provisioning bundle and the `provision_command` contract in
[provisioning.md](provisioning.md); the managed Slurm queue, inspection,
drafting and validation policy in
[slurm-managed-queues.md](slurm-managed-queues.md).

## Component diagram

```
OpenCode / agent
  |  MCP over stdio
  v
computeMCP-mcp (inside the Terok container)
  |  authenticated HTTP over the one allowed host endpoint
  v
computeMCP-gateway (on the Terok host, normal user)
  |  authenticated SSH route connections (owned by the gateway)
  +--> agent@myTargetHost development container
  +--> agent@secondTarget development container
```

- **The agent** (OpenCode or another MCP client) only knows the `compute`
  server and its `computeMCP_*` tools.
- **`computeMCP-mcp`** is a small stdio MCP server that runs *inside the Terok
  container*. It speaks only to the gateway over authenticated HTTP, carries
  the bearer token, and holds no SSH credentials, no host SSH config, and no
  file paths on the gateway host.
- **`computeMCP-gateway`** runs on the Terok host as a normal user. It owns all
  SSH: it resolves the configured routes, keeps the route connections alive,
  binds loopback forward ports, and dials the container sshd. It also runs execs
  and file transfers, and owns the persistent PTY sessions.
- **Remote development containers** are any host with Docker/Podman and an
  OpenSSH sshd; minimal and persistent, they provide the durable endpoint the
  gateway dials.

The gateway TOML is the single source of truth for targets: a client can only
name a configured target, and an arbitrary SSH hostname is never accepted.

## The security boundary

- **No host SSH credentials reach the agent.** The Terok container holds only
  its bearer token. `~/.ssh`, host keys, ProxyJump aliases, internal forward
  ports, and the Docker/Podman sockets stay on the host and behind the gateway.
- **The gateway owns the SSH.** It is the only component that knows route
  aliases, resolves them, and opens connections. The MCP bridge cannot steer an
  SSH destination; it can request operations on already configured targets.
- **Tokens are the whole credential surface.** Hash-only on the gateway
  (`sha256:`), compared in constant time, and minted only by
  `--generate-tokens`, an approved enrollment, or `--bootstrap` (which writes
  the hashed operator token to `tokens.toml` and the plaintext `operator.token`).
  Gateway administration is a
  separate explicit `admin = true` strict boolean; it authorizes admin routes
  and synthesizes full target, queue, environment and private-job access across
  every configured target without access-tree entries, bypassing client-level
  slot and resource-limit ceilings while site/pool-level caps still apply.
  Wildcard target access grants targets only and never implies admin,
  bootstrap creates the operator with `admin = true`, and enrollment/approval
  cannot set or elevate admin.
- **Containerless native access is fail-closed by default.** A non-Slurm
  target with no container, bundle or provision command fails config load
  unless the strict boolean `native_access = true` is set (default `false`).
  Enabling it rejects conflicts with container/bundle/provision_command and
  every Slurm target; endpoint exec/PTY/SFTP then run unsandboxed as the
  non-root `container_user`, and connect logs a warning. Without a provisioner
  tunnel mode forwards statically to `remote_host:remote_port`; key-only auth
  and host-key pinning still apply.
- **Locked presets and queue limits are gateway policy.** Config v2 preset
  definitions lock request values and are resolved into the same immutable
  plan as direct requests; exact lock comparison and final rendered-plan
  verification run before any reservation, alias grant exhaustion is a
  separate quota, and alias selectors are denied on shared, test, inspection,
  draft, connect/open/refresh/stop, provisioning, enrollment and admin
  surfaces. Authorization uses grant plus physical anchor (with direct-pair
  intersection for open aliases) and never derives admin/shared/test rights or
  falls back to the physical target. Private preview and submit authorize an
  alias selector before body parsing, so an ungranted alias with a malformed
  body returns the same non-enumerating 404 as an unknown target. Preset slot
  usage counts schema 4, 5, 6 and 7 records on the planned physical target. Queue
  `limits` remain ceilings derived
  from node shape (omission tracks hardware, explicit equal value pins;
  flat/sibling forms rejected; preview carries frozen `queue_limits`), and
  preset definitions reject `limits`. Schema-4 job
  records store selector/binding provenance, and old readers reject them fail
  closed. No helper/mux/bundle protocol change is required.
- **Data-directory grants are explicit operator state, not agent authority.**
  Requests/resources/grants persist under `<state-root>/data/` with strict
  schemas, locking and recoverable transactions; resource handles are
  selection tokens, not credentials, and data grants never grant queue,
  target or environment access. Sources must be canonical absolute
  directories verified over an open authenticated route; `/`, protected
  control/state/identity/credential paths, whole-home roots/ancestors
  containing the configured target host home (symbolic host homes resolve on
  the authenticated route and fail closed when unresolved) and sources exposing
  protected credentials are rejected, while research
  subdirectories under a home are valid when they do not expose protected
  credentials or contradict a managed home/workspace bind; final source
  directories may be owned by another user and reached through permissive or
  symlinked ancestors, with mutable shared-storage path replacement accepted
  as a residual risk; `rw` approval requires actual final-directory write
  access while `ro` accepts readable non-writable directories; only admin
  approval of a pending data request whose source is missing creates that
  single-level directory (canonical parent-derived candidate pre-validated
  against protected paths, parent must exist and be writable/searchable,
  `DATA_CREATE_SOURCE`, mode `0755` masked by umask, no recursive parents;
  only paths reported missing by `DATA_PROBE` are created, an existing
  directory follows existing-source approval, an existing file returns
  `data_source_not_directory`, a dangling symlink returns `data_source_missing`,
  and `DATA_CREATE_SOURCE` itself refuses any existing target with
  `data_source_changed`; approval validates destination/mount selection and
  request state before creating so deterministic rejection leaves the target
  filesystem unchanged; same-request decisions are serialized in the gateway),
  while proactive grants, `DATA_PROBE`,
  activation and runtime startup probe fresh and recreate only an authorized
  `rw` missing single-level source through audited `DATA_CREATE_SOURCE`;
  other missing sources fail activation closed into a terminal failed job;
  protected container destinations include `/computemcp-runtime` and `/libx32` alongside
  the standard system/workspace/home roots; `ro` is enforced by the runtime
  bind (Docker `readonly`, Apptainer `:ro`), not only API checks; no implicit
  mounts or raw mount flags exist. Previews are offline and shared preview
  projects caller-specific grant IDs. Shared selection requires the non-admin shared-use audience
  intersection and exact reuse matching with a per-client explicit attach
  ledger; compute-node startup waits for a one-use gateway activation decision
  bound to job/deployment/nonce/plan digest through helper capability
  `data_mounts_v1`. Headless artifact/log retrieval is read-only over recorded
  workspace/data mounts through `job_artifacts_v1`, with owner-only headless
  access (no administrator bypass), current-bytes reads, path confinement and
  pre/post grant rechecks; it allocates no job and opens no endpoint.
  Revocation blocks queued/pre-activation startup and new
  shared attaches but cannot instantly retract already-running private mounts,
  delete data, or recall copied data; grants reference mutable storage, not
  snapshots, and this is not full hostile-user sandboxing.
- **Config v2 is the only schema.** `config-version = 2` is required in the
  entry file; versionless and v1 schemas, `--config-version` values other than
  2 (the flag defaults to 2 and rejects others), migration tooling, job schema
  1/2 records, `remote_state = "gateway"`, the bundle alias, legacy shell
  provisioner/SlurmProvisioner stages and mux protocol 2 are removed or
  rejected. `allocation.max-nodes` and request nodes are bounded to 100000 at
  load and request time; `COMPUTEMCP_MAX_NODES` and the helper enforce the
  provisioner ceiling (canonical v2 effective queue bound; explicit
  `allocation.max-nodes` or `1` when unset on the generic path). `proxy_jump`
  is accepted for tunnel transport, managed-stage restrictions apply to every
  queue stage (including rejection of queue-owned `partition`, `account`,
  `qos` and `time` in configured stages), and target-level `idle_stop` stops
  environment containers only.
- **Second factors authenticate the route login, not listeners or channels.**
  A `--2fa` prompt value is submitted once to the SSH route-login interactive
  authentication (password, keyboard-interactive OTP, or encrypted-key
  passphrase), never persisted or logged, and never replayed on a re-prompt;
  interactive targets fail closed on route loss rather than reusing a rotated
  factor. The token is not accepted on the command line. Provisioning and the
  loopback listener/forward are installed only after route authentication
  succeeds; failed, missing, expired or replayed authentication, a wrong key
  passphrase, or mux/helper failure opens no listener, forward or channel and
  runs no provisioning. There is no listener-side or per-channel 2FA protocol;
  container hops stay key-only and shared-login reuse avoids a second factor
  for sibling environments. A route key with its own passphrase is an agent
  credential (`agent_path`); the `--2fa` value is then only the interactive
  factor.
- **Commands and recovery scripts are operator TOML, never client input.**
  `provision_command`, `close_command`, and `connect_command` run on the remote
  machine over the authenticated route connection and come only from the
  gateway configuration.
- **Managed Slurm policy is resolved by the gateway, not by clients.** Config
  v2 queues, queue-local environments, presets, resource pools and client
  access trees are operator TOML. The gateway authorizes the authenticated
  principal, resolves one immutable plan, verifies rendered flags against it,
  and persists a durable charge before any scheduler call. Raw scripts, raw
  scheduler options, account/QoS/partition authority and arbitrary parameters
  are rejected. See
  [slurm-managed-queues.md](slurm-managed-queues.md#9-security-and-threat-model).
- **New remote scheduler work goes through fixed typed helpers.** Inspection,
  `--test-only` validation, managed lifecycle calls and read-only headless
  artifact/log retrieval use the fixed
  `computemcp-slurm-ops.py` helper (or mux protocol v3 typed streams) with
  typed JSON, fixed executable paths, fixed scheduler templates, a clean
  environment (`TZ=UTC`) and bounded output/timeouts. Headless retrieval
  extends the existing typed `OBSERVE` operation additively (no new operation)
  and requires deployed capability `job_artifacts_v1`; artifacts list/download
  and raw-offset log paging read current live bytes over the recorded mounts
  without allocating a job, opening an endpoint, starting a container or
  mutating job state. Optional gateway-process
  `COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH` (the removed
  `COMPUTEMCP_SLURM_HELPER_PATH` alias is rejected fail-closed) and
  `COMPUTEMCP_SLURM_CONF` prepend trusted
  tool/site directories to helper and scheduler `PATH`; tools and site
  directories must be existing real directories whose final entry and every
  ancestor are owned by the helper account or root with no symlinks and no
  group/world write bits (a root-owned sticky ancestor such as `/tmp` is
  allowed; the final entry never is; lstat plus `O_NOFOLLOW|O_DIRECTORY`
  reopen and fstat recheck), derive `HOME` from the
  account database, map the explicit conf to `SLURM_CONF`, and keep inherited
  `SLURM_*` stripped. The runner drains stdout
  and stderr concurrently, parses machine records only from stdout and
  sanitizes stderr into bounded diagnostics; there is no generic remote shell
  operation for agent input and no fallback from a test to a live submission.
- **Managed job identity and scheduler evidence are verified.** Scheduler
  query/cancel/reconcile receive the exact managed record; known-ID observe,
  inspection, accounting and cancel verify partition, cluster, exact canonical
  job-name token (`computemcp-<20hex>`, non-secret) and site user; comments are
  ignored. Old deployed manifests without `job_name_binding_v1` or parser v8,
  or with a
  different `renderer_revision` or `inspect_kinds` set, fail closed without
  numeric cancel fallback; capability gates also fail closed with
  `stale_policy` when a reload removed the target. Canonical Slurm targets are
  route-open only and reject `provision_command` at config load; submit passes
  the configured `cluster_id` as expected cluster. An ok-ack cluster mismatch
  is handled through a bounded cluster-scoped CANCEL: only a transport status
  `ok` with an explicit authoritative proof record (`cancel_unproven = false`
  plus proof fields such as `cancel_status`/`cancel_code` in the allowed set
  or `cancel_requested = true`, matching the scheduler id, with no failure
  marker) returns 409 `cluster_mismatch` and uncharges. The real helper
  preserves the parsed scheduler id and returned cluster, attempts a safe
  cluster-scoped `scancel`, writes no cluster-side `jobid`/`cluster` state
  files, and returns `inconclusive` `cluster_mismatch` records with
  `uncertain`, `charged` and `cancel_unproven = true`. Generic `status = ok`/
  `code = cancel_requested`, `cancel_requested = true` without explicit
  `cancel_unproven = false`, and retry-only responses are unproven:
  the gateway retries the bounded CANCEL and keeps the accepted binding as a
  charged uncertain record with the scheduler id/cluster and
  `uncertainty_code = cluster_mismatch` until reconciliation or operator
  action. A configured
  route/config
  `cluster_id` scopes `sacct` accounting and `sacctmgr` `own_associations`
  (`--clusters=<cluster>` or `where cluster=<cluster>`), never `sinfo`/`squeue`
  discovery, `partitions` or jobs inventory; `jobs`/diagnose forward a cluster
  only from an unambiguous observed durable record. `INSPECT` uses `sinfo -a`
  and `squeue --all` so hidden partitions and states stay visible, and known-ID
  `OBSERVE` accounting uses exact `-j`, user and cluster with no lookback while
  only no-ID binding recovery uses the configured lookback. For a known
  scheduler id, only `squeue`'s bounded single-line invalid-job-id stderr
  (empty stdout, bounded length, exact `slurm_load_jobs error:`/`squeue: error:`
  patterns) is proof of absence from the active view and triggers bounded
  `sacct` fallback; any other nonzero `squeue` exit is a query failure
  (`scheduler_unavailable` or `permission_denied`), and a successful empty
  `sacct` result is inconclusive `binding_not_found`, not terminal. Managed
  array/step rows fail closed while unrelated valid rows are ignored, and the
  shared scheduler state vocabulary treats unknown states as non-terminal. The time parser accepts
  day forms with post-dash hours and minutes above 59, rejects non-zero
  seconds, and protected scheduler-id row matching uses only the first
  delimited job-id field. A signaled sbatch/test-only process is inconclusive
  rather than a rejection. Scheduler output is parsed from
  unit-separated (`0x1F`) projections with bounded per-row isolation (ordinary
  malformed rows skipped with bounded warnings; all-malformed/over-limit pages
  and repeated `(partition, node)` rows fail closed; managed rows fail closed), bounded
  comma-separated partition lists, `ALLOCATED+`/`ALLOC+`, documented node-state
  suffixes (planned and degraded remain available capacity), depth-aware GRES
  splitting, distinct-row `sinfo -N` partition counts, and comma-QoS
  `own_associations` with blank `MaxNodes` unlimited. Mux honors validated `timeout_s` for every typed
  operation (managed lifecycle requests including OBSERVE/CANCEL default to a
  900 s helper budget, one-query operations to the bounded 15 s transport
  default when omitted); the gateway forwards a 905 s client deadline for
  OBSERVE/CANCEL/recovery and its transport fallback uses `timeout_s + 5`
  capped at 7205 s or 905 s when absent. Config v2 jobs dial
  their frozen `container_user` and container host-key trust (explicit pin or
  frozen `host_key_check = "off"` opt-out) for direct
  and mux rather than a current target default; a configured route policy
  `cluster_id` must match the record's non-None `cluster` or dial and managed
  attach fail closed with `cluster_mismatch` (HTTP 409 / refused attach; unset
  route cluster or null record cluster allowed). Pending-trust binding of an
  existing job is an operator-only one-time API action with no HTTP/CLI route
  and applies the same route-cluster match (`cluster_mismatch`, no writes).
  Submission outcome classification releases only proven scheduler rejections
  and pre-sbatch prepare failures; signaled/unknown non-zero `sbatch` results
  stay uncertain. Proven-unsent reserved intents auto-abort on dispatch failure,
  restart or cancel; a confirmed-absent `submission_unknown` record without a
  scheduler id can be released only through the admin-only audited
  `job-release` API/CLI with scheduler evidence and a fresh binding check.
  Durable locks use a persistent flock guard with token/inode fencing and
  live-local-pid authority after lease expiry; dispatch carries a unique
  `dispatch_owner`, an authorization failure clears the lease and quarantines
  a charged `authorization_failed` record, reconciliation preserves a
  concurrent live lease under the CAS guard, and a conflicting scheduler id for
  a terminal record reopens it as charged `submission_unknown` with
  `scheduler_id_conflict` and preserved superseded terminal evidence.
  `REVOKED` is terminal alongside the other normalized terminal states.

## Source-code layout

| Path | Role |
| --- | --- |
| `src/compute_mcp/allocation.py` | Slurm allocation planning and `sbatch`/`srun` argument rendering |
| `src/compute_mcp/presets.py` | Locked preset leaf registry, definitions, grants, inheritance resolution and canonical digests |
| `src/compute_mcp/schemas/data.py` | Strict Pydantic record/request/plan/activation models, handle normalization and plan digest for data-directory grants |
| `src/compute_mcp/data_paths.py` | Pure canonical path/destination/mount-selection validation and protected-path rules (no I/O) |
| `src/compute_mcp/data_access.py` | Durable `<state-root>/data/` request/resource/grant store, client generations, filtering/pagination, grant selection/recheck and activation records |
| `src/compute_mcp/gateway_data.py` | Gateway data selector/alias projection, protected source/destination checks, typed `DATA_PROBE` verification and pending-request `DATA_CREATE_SOURCE` creation over the route, shared-job access guards, revocation classification/session closure and audit helpers |
| `src/compute_mcp/data_activation.py` | Background restart-safe activation coordinator: observe compute-node requests, recheck grants/audience atomically, send one-use decisions, mark jobs activated |
| `src/compute_mcp/slurm_policy.py` | Frozen policy snapshot, queue/profile resolution, caps, preset locks, plan digests, rendering and verification |
| `src/compute_mcp/slurm_inspect.py` | Scoped inspection, inventory, diagnostics, cache, pagination and rate-limit enforcement |
| `src/compute_mcp/slurm_draft.py` | Offline target drafts, immutable revisions, TEST_ONLY orchestration and installer artifacts |
| `src/compute_mcp/slurm_cli.py` | `computeMCP-slurm` read-only shim and shared closed-interface helpers |
| `src/compute_mcp/config.py` | TOML loading, validation, includes, and transport selection |
| `src/compute_mcp/auth.py` | Constant-time bearer auth and per-client ACLs |
| `src/compute_mcp/ssh_auth.py` | SSH auth helpers and agent/key selection |
| `src/compute_mcp/factor.py` | Ephemeral interactive second-factor prompt helpers |
| `src/compute_mcp/tunnel.py` | asyncio SSH tunnel manager, route failover, and recovery |
| `src/compute_mcp/ssh_backend.py` | AsyncSSH: exec, PTY sessions, SFTP, and host-key pinning |
| `src/compute_mcp/sessions.py` | Persistent PTY session manager (bounded buffers, quotas, foreground completion state) |
| `src/compute_mcp/session_markers.py` | Private bash OSC marker parser/state helpers and shell-wrapper generator for PTY command completion |
| `src/compute_mcp/files.py` | SFTP file operations |
| `src/compute_mcp/gateway.py` | Route state machine, HTTP API, interactive console, job wiring, and the provisioner environment contract |
| `src/compute_mcp/jobs.py` | Durable job registry, pool admission and rate limits, quota reservations, state graph, and crash reconciliation |
| `src/compute_mcp/mux.py` | Gateway-side frame codec and stream multiplexer for the single outer channel (protocol v3, minimum v3) |
| `src/compute_mcp/enrollment.py` | Unauthenticated request queue and operator approval |
| `src/compute_mcp/setup.py` | Interactive `--bootstrap` / `--add-target` configuration wizard |
| `src/compute_mcp/handshake.py` | `computeMCP-handshake`: request access from inside a container |
| `src/compute_mcp/vault_signer.py` | `computeMCP-vault-signer`: starts one Terok vault signer with an agent socket for each target |
| `src/compute_mcp/mcp_server.py` | `computeMCP-mcp`: MCP server (stdio) exposing `computeMCP_*` tools |
| `src/compute_mcp/control.py` | `computeMCP-gatewayctl` operator CLI |
| `src/compute_mcp/bundle.py` | Bundle manifest/digest, SFTP/stdin-stream bundle deployment, typed helper transport client and managed lifecycle transport |
| `src/compute_mcp/validation.py` | Shared closed-schema validation helpers |
| `src/compute_mcp/contracts.py` | Static backend Protocol/TypedDict contracts imported only by `tests/test_contracts.py` |
| `src/compute_mcp/placement.py` | Placement override grammar, bounds and canonical rendering |
| `src/compute_mcp/tar_stream.py` | Streaming POSIX ustar+PAX tar upload/download codec |
| `src/compute_mcp/schemas/` | Strict boundary Pydantic models (base, mcp, gateway, records, responses, settings, data) |
| `tests/` | Unit and integration tests (`pytest -q`) |
| `tests/e2e/` | End-to-end tests (directory-selected in CI) |
| `tests_live/` | Live localhost-stack tests (`pytest -m live`, run by the live-stack workflow) |
| `scripts/ensure-container.sh` | Reference `connect_command` script (starts a stopped container) |
| `src/compute_mcp/bundles/computemcp-slurm/` | Canonical packaged bundle (`computemcp-container`), including the typed operations helper and manifest |
| `config.example.toml` | Annotated example configuration |
| `systemd/` | The shipped `compute-mcp-gateway.service` unit (run as a normal user) and the optional vault signer unit with its gateway drop-in |
| `skills/` | The agent skill that teaches how to drive the `compute` MCP |

## Routing, transports, and host keys

A target is reached one of two ways, driven by `transport`:

- **Tunnel transport** (selected whenever `ssh_targets` is present): the
  gateway opens an SSH **route connection** to a login/forwarding host named by
  an `ssh_targets` entry (a TOML array of OpenSSH alias strings, tried in
  priority order; the wizard accepts a comma-separated answer), and forwards
  to the endpoint at `remote_host:remote_port`
  (typically `127.0.0.1:2222`). When no provisioner endpoint is published
  (including a native/bare target without bundle or provision command), the
  route installs a static forward to `remote_host:remote_port`; a provisioner's
  reported `host:port` replaces that destination. `remote_host` is not only a
  recovery-probe endpoint. The route connection is long-lived, and
  internal forward ports (always on `127.0.0.1`) are allocated from
  `[ssh] internal_port_min..internal_port_max`.
- **Direct transport** (`transport = "direct"`): the gateway connects straight
  to `remote_host:remote_port` with no tunnel. Used for co-located gateways and
  tests.
- **Native host targets** are explicit opt-in (`native_access = true`) and
  non-Slurm only; bare targets without a container, bundle or provision command
  fail config load. Exec/PTY/SFTP run unsandboxed as the non-root
  `container_user`.

Host-key verification is controlled per hop:

- `host_key_sha256` pins the **container's** sshd (the forwarded endpoint),
  which is what a tunnel reaches. A tunnel maps an ephemeral local port, so a
  `known_hosts` file cannot be used reliably on that hop; fingerprint pinning
  is the recommended mode.
- `route_host_key_sha256` pins the **route/login node**. Unset, the previous
  behavior applies: verification is done against the local
  `~/.ssh/known_hosts`.
- `host_key_algorithms` restricts negotiation (e.g. `["ssh-ed25519"]`). It
  must be set explicitly even with `host_key_check = "off"`; otherwise asyncssh
  can pick an algorithm the server cannot complete key exchange with.
- `host_key_check = "accept-new"` saves the first container fingerprint in
  the target TOML before login. It enforces that pin without changing the policy.
- `host_key_check = "off"` is the default and accepts any key when no
  `host_key_sha256` or `known_hosts` is configured; those remain active trust
  sources. It is only safe when the forwarded endpoint itself is trusted
  (e.g. a single-user dev box); a warning is logged on every connect.
- Config v2 queue-local environments own their pin separately from route trust.
  The target policy defaults to `"off"` and a pinless managed job under that
  policy freezes `"host_key_check": "off"` in its deployment identity; an
  explicit pin always verifies. A pinless job under explicit `"on"` or
  `"accept-new"` fails closed (`pending_trust`); enrolling a config pin does not
  retroactively bind an already-submitted pinless job, so the operator uses the
  admin/operator-only atomic `Gateway.adopt_pending_job_host_key(...)` API once
  for that exact pending deployment/generation (no HTTP/CLI/MCP exposure).
  Adoption also requires the record's non-None `cluster` to match a configured
  route policy `cluster_id` (`cluster_mismatch` otherwise, with no config pin
  or record writes); per-job dial and managed attach refuse route-cluster drift
  with `cluster_mismatch` (HTTP 409 `job ... is not ready (state
  cluster_mismatch)`; attach refused without transport), while an unset route
  cluster or null record cluster stays allowed.
  Fakeroot container SSH host identity lives outside writable layers in
  `<image-dir>/identity/dropbear_ed25519_host_key` (`0700` dir, `0600` key,
  bound read-only at `/computemcp-identity`); build/start fail closed if the
  boundary is unsafe, and sites unable to guarantee it disable fakeroot.
- `connect_mode` controls concurrency per target: `"shared"` multiplexes
  all execs/sessions over one cached SSH connection (bounded by the remote
  sshd's `MaxSessions`); `"dedicated"` opens and closes a connection per
  operation.
- User PTY sessions are direct SSH PTY channels, not Slurm mux/relay streams.
  `SSHBackend.create_session` launches bash with a per-session rcfile on
  `/dev/fd/3` that emits private OSC 6973 markers for command start/complete;
  the gateway's `SessionMarkerParser` strips them and tracks `running`,
  `command_exit_status`, and `shell_integration` in `sessions.py` (no mux or
  packaged bundle changes). The POSIX bootstrap is encoded into a single
  `/bin/sh -c` invocation so non-POSIX login shells (fish/csh/tcsh) parse only
  simple commands; non-bash shells or missing `/dev/fd` fall back to a plain
  login shell with integration unavailable, and missing `/bin/sh` launches the
  account login shell. Bash >= 4.4 with a readonly or array `PROMPT_COMMAND` or
  a readonly `PS0` also leaves hooks disabled. The launch command is capped
  below Dropbear's 9000-byte limit: `cwd` is limited to 4096 UTF-8 bytes, and
  an over-budget integrated bootstrap uses a short cwd-preserving login-shell
  fallback without integration.

`user` is the login/route account for the gateway's SSH hop (it may be empty,
in which case the SSH config decides). `container_user` (default `ubuntu`) is
the account the gateway logs into **inside the development container**; a
mismatch is the usual cause of a target that connects but fails every
`exec`/file call with `502`.

## Route state and job state

A durable multi-job target separates two state machines that the older
single-container path merged.

- **Route state** belongs to the target runtime. It records whether the
  gateway has an authenticated SSH connection to the configured login host,
  which alias answered, the route epoch, and the last route error. Opening the
  route never submits a Slurm job and never starts a container.
- **Job state** belongs to one durable job record. It records the computeMCP
  `job_id`, the native `slurm_job_id`, the owner client, the kind (shared or
  private), the requested settings, the scheduler state, and the endpoint once
  the container reports ready.

The gateway treats these independently. A lost route changes route state and
leaves job records intact. A scheduler state of `RUNNING` proves the allocation
exists; it does not prove that the container sshd answers. A job becomes `ready`
only after the helper publishes a verified endpoint. Public job responses
expose the three readiness phases `scheduler_running`, `endpoint_published`
and `authenticated_ready` (plus `readiness.state`); `authenticated_ready`
requires a verified job dial recorded as `auth_verified`. Poll, stop,
reconciliation and ready publication share a durable record `revision` CAS:
stale observations are discarded, `stopping` is never reverted, terminal is
absorbing and stale endpoints/generations are not published.

The durable multi-job path applies to a target that has both a
`[targets.X.slurm]` block and a `[targets.X.bundle]` block. A target without
the bundle keeps the single-allocation connect path. Non-Slurm Docker targets
keep their shared-container transport.

Job states are `submitting`, `pending`, `starting`, `ready`, `stopping`,
`terminal`, and `submission_unknown`. The native Slurm state is kept in
`scheduler_state`. A job that Slurm queues for hours stays `pending`; computeMCP
imposes no queue deadline.

## One outer route: direct forwards or mux

Multi-job Slurm targets run over one authenticated SSH route connection per
target. The target's `job_transport` chooses how per-job container SSH reaches
the login-node relay on that connection:

- `"direct"` (default) installs one local direct-tcpip forward on the route
  connection per active job and generation, then dials the resulting loopback
  endpoint from the container SSH backend. Each job's forward is fenced,
  drained, and its loopback port released independently when that job stops.
  No helper process is started and the outer connection stays open. This mode
  needs a login node that allows multiple forwarding channels per connection.
- `"mux"` starts the shipped `computemcp-mux.py` helper as a user process on
  the login node over one persistent binary session channel (stdin/stdout, no
  PTY, separately drained stderr). Every job stream rides that one channel, so
  the login node sees exactly one channel per route. Use it on sites with
  `MaxSessions=1`, such as Frontier.

In both modes the route connection stays authenticated once, and the gateway
never dials a second route for a job. Direct mode's per-job direct-tcpip
channels and mux mode's streams are addressed to the job's loopback relay
endpoint from the job record. A canonical config v2 job also builds one
job-specific dial target from its frozen deployment identity: the frozen
`container_user` and host pin are used for both direct and mux container dials
with host-key checking on, while route credentials and pins stay untouched.

In mux mode the gateway and helper speak one bounded length-prefixed protocol.
Each frame has a 12-byte header: version, type, flags, stream id, and payload length.
Stream zero carries control messages as small JSON payloads. Non-zero streams
carry raw `DATA` frames. Flow control is credit based per stream, and `EOF` is
ordered after queued data.

A relay data-plane `OPEN` is explicit JSON carrying `"kind":"relay"`, the
gateway-supplied `job_id`, and a non-empty loopback relay `endpoint`
(`host:port`). The helper requires that explicit kind (missing/unknown/legacy
kinds fail with `unsupported_operation`), rejects a missing or non-string
endpoint with `invalid_request`, refuses any non-loopback endpoint, dials the
loopback endpoint, and pumps opaque container SSH bytes. Typed `OPEN` instead
carries an operation `kind` and `request_id` with no relay endpoint. The gateway
keeps the container SSH key and host-key verification. A slow job stream cannot
stall control messages or another job because the mux schedules streams and
bounds every buffer.

The gateway keys its inner SSH cache, locks, and cleanup by job identity and
endpoint generation. Stopping job B never detaches job A's cached connection.
The gateway takes the endpoint from the job record, which the `attach` stage
filled in when the job became ready. Relay ports stay internal to the gateway
and helper.

The environments of one target share the route connection and, in mux mode,
the helper; in direct mode they share the route while each job gets its own
forward. `TunnelManager` hands out a lease to each of them, and the last
released lease closes the connection. Everything else, such as runtime state,
container, and SSH cache, is kept per environment as if it were a target.

The helper keeps no state and reads no file of the gateway, so the gateway
host and the login node share no storage. In mux mode the route deploys the
bundle (or confirms its marker) before it starts the helper, so the helper
always speaks the gateway's protocol version; direct mode still deploys the
bundle because the job stages run from it. Bundle upload uses SFTP first; when
SFTP is unavailable the fallback streams the base64 payload over stdin into a
same-directory temporary file and publishes atomically with rename, refusing
symlink targets and cleaning its temporary file on failure. The deploy
directory is resolved on the remote account first: a `$HOME` or `~` in it never
reaches the helper command literally. When the helper exits before the version
handshake, the gateway error carries the last lines the helper wrote to
stderr.

Protocol version 3 with minimum protocol version 3 adds negotiated capabilities
and typed operations on the same outer channel. Protocol 2 peers, legacy mux
aliases/actions and legacy relay OPEN compatibility are removed/rejected:

| Capability / field | Behavior |
|---|---|
| `VERSION` | Sends `version` 3, `min_version` 3 and optional `capabilities` (`INSPECT`, `TEST_ONLY`, `SUBMIT`, `OBSERVE`, `CANCEL`, `ATTACH`, `DETACH`, `DATA_PROBE`, `DATA_ACTIVATE`, `DATA_CREATE_SOURCE`). Negotiated version is the minimum of both sides and must be 3. Negotiated capabilities are the local/peer intersection. Older or mismatched peers fail closed. |
| Relay `OPEN` | Explicit `{"type":"OPEN","stream_id":N,"kind":"relay","job_id":"...","endpoint":"127.0.0.1:PORT"}`; the gateway always sends the job id and loopback endpoint, and the helper requires explicit `kind: "relay"`, rejects missing/unknown kinds (`unsupported_operation`), rejects a missing or non-string endpoint (`invalid_request`), and refuses non-loopback endpoints. Implicit/legacy relay OPEN forms are rejected. |
| Typed `OPEN` | Accepted after both sides negotiate protocol 3 and the operation is in the negotiated capability set: `{"type":"OPEN","stream_id":N,"kind":"INSPECT|TEST_ONLY|SUBMIT|OBSERVE|CANCEL|ATTACH|DETACH|DATA_PROBE|DATA_ACTIVATE|DATA_CREATE_SOURCE","request_id":"..."}` with no relay endpoint. Unknown kinds or missing capabilities fail per stream (`unsupported_operation` / `unsupported_capability`) without killing unrelated job traffic. Managed known-ID observe/cancel additionally require the deployed manifest capability `job_name_binding_v1`; build manifest v2 uses `build_manifest_v2`. |
| Typed stream | One bounded JSON helper request is written on the stream, followed by a write-half EOF; the responder writes one bounded JSON result and half-closes. Existing credit, EOF, RESET, cancellation and fair scheduling apply. A per-stream timeout or oversize response resets only that stream. The mux honors a validated `timeout_s` for every typed operation and uses the 900 s provision default when a managed lifecycle request (including `OBSERVE` and `CANCEL`) omits it. |
| Remote handler | The bundled version-3 mux helper validates the typed `OPEN`, executes only the fixed sibling `computemcp-slurm-ops.py` with a clean environment and bounded I/O, and never uses a shell or generic exec. The payload `op` must match the stream `kind`, so a `TEST_ONLY` stream can never turn into `SUBMIT`. |

A protocol-incompatible helper is rejected; the gateway never opens a second
login, never falls back to a live submission or numeric cancellation, and never
downgrades `TEST_ONLY` into `SUBMIT`. The bundle
manifest pins helper protocol 1, renderer `computemcp-slurm-renderer-v3`,
bundle revision 8, parser version `computemcp-slurm-ops-parser-v8` with
`parser_versions`, `inspect_kinds`, and additive capabilities
`environment_support`, `job_name_binding_v1`, `stdout_stderr_separated`,
`test_only_estimate`, `build_manifest_v2`, `headless_jobs_v1`,
`target_workspace_v1`, `data_mounts_v1`, `job_artifacts_v1`,
`data_source_create_v1`, `placement_overrides_v1` and
`test_only_placement_verify_v1`; the manifest operation list includes `DATA_CREATE_SOURCE`
at remote cost 0 for pending-request approval of a missing single-level source.
Helper artifact list/read records use
`computemcp-slurm-artifact-list-v1` and
`computemcp-slurm-artifact-read-v1`, and paged logs keep
`computemcp-slurm-logs-v1`. The gateway verifies these values,
`renderer_revision`, `inspect_kinds` and parser versions from the deployed
`bundle-manifest.json` (enforcing response `parser_version` where expected) and
treats helper `--capabilities` as an operator diagnostic; all bundle files,
including `computemcp-slurm-ops.py` and `bundle-manifest.json`, participate in
the bundle content digest. Deploy the gateway before the bundle revision 8:
an old gateway rejects the unknown `test_only_placement_verify_v1` manifest
key fail-closed, while a new gateway reading an old deployed manifest rejects
typed operations through the parser v8 and `inspect_kinds` contract mismatch
and treats `job_artifacts_v1`, `data_source_create_v1` and
`placement_overrides_v1` as false (and an old renderer mismatch fails closed),
rejects artifacts and paged logs or placement operations with
`unsupported_capability`, and fails approval of a missing source closed with
`data_capability_missing`/unsupported capability
without affecting legacy logs, `OBSERVE`, `SUBMIT` or existing-source
approvals. The gateway-side direct helper decoder tolerates leading
shell startup lines before one complete trailing JSON object, but rejects
trailing content, control characters, duplicate JSON keys and non-finite
numbers. Helper response/record projection rejects C1 controls, bidi
overrides/isolates and zero-width characters; `COMPUTEMCP_SLURM_TOOLS_DIR` and
`COMPUTEMCP_SLURM_PATH` entries must be real directories with final and all
ancestor components owned by the helper account or root, no symlinks, and no
group/world write bits (root-owned sticky ancestor allowed, final entry never;
`O_NOFOLLOW` reopen and fstat recheck). Managed
`sbatch`/`srun` stages share the expanded allowlist (scalar values; long
option keys only, `ntasks` is the only accepted task-count key and short `n`
is rejected; order-sensitive plan digest versus semantic policy
revision), reject submission-only options and `#PBS`/`#BSUB`/`#SBATCH` script
directives, and SUBMIT/ATTACH/DETACH bind partition/account/QoS/argv/resources
to the authoritative frozen settings with `settings_mismatch` on mismatch
(including exact login/compute provision-env hooks). v2 SUBMIT requires a
non-null validated `constraints` mapping and `partition` binding
(`missing_constraints`/`partition_required`; no legacy omission path) and
validates them against the frozen settings; the helper reserves a bounded
sbatch window after the prepare stage. `COMPUTEMCP_SLURM_TOOLS_DIR` and every
`COMPUTEMCP_SLURM_PATH` site directory require an existing real directory whose
final entry and every ancestor are owned by the helper account or root with no
symlinks and no group/world write bits (root-owned sticky `/tmp` ancestor
allowed; final entry never; `O_NOFOLLOW|O_DIRECTORY` reopen and fstat recheck).
Transport concurrency semaphores bound lifecycle and inspect at 4 and
TEST_ONLY at 1 per session/multiplexer; closed direct/mux routes report
`route_not_connected` while missing manifests/tools/deploy layout report
`operator_action_required`.

## Managed Slurm policy, inspection and validation

Config v2 is the only schema: a config v2 target describes canonical queues,
queue-local environments, locked presets, a resource pool, nested queue limits
and scoped inspection and test policies. `config-version = 2` is required in
the entry file; there is no versionless or v1 parser and no migration tool.
`slurm_policy.py` builds a frozen policy snapshot with a canonical revision,
resolves one effective plan from client, target, queue, walltime and typed
overrides, and renders and verifies the submit or test-only argv. `jobs.py`
performs durable pool admission and rate limiting before any remote call.
`slurm_inspect.py` authorizes closed read-only inspection, inventory and
diagnosis operations, applies per-principal cache, signed pagination and
concurrency bounds, and fails closed on unavailable or malformed data.
`slurm_draft.py` stores immutable, bounded-lifetime draft revisions with a
advisory per-principal index and 3600 s prune grace (listing reconciles valid
untracked records and prunes expired orphans; the source revision digests all
render-affecting target inputs, so rotating a client key blocks stale
export/install), runs the dedicated TEST_ONLY path
with a cross-draft rolling attempt ledger (global `[drafts]` defaults inherited
when test-policy limits are omitted, dynamic concurrency semaphore, exact zero
grace) without touching the job manager, and renders redacted agent artifacts
plus a separate operator export and installer path. Client-proposed
associations are provisional/provenance `client-proposed` with
`association_operator_confirmation_required` until an administrator confirms
them through the admin-gated confirm route/create field (clients cannot
self-confirm; legacy drafts fail `stale_draft`); export/installer preview/apply
reject unresolved artifacts. Test-policy matching uses the literal
`@site-default` sentinel (concrete names never widen; sentinels skipped in
candidate expansion), `own_associations` pagination is read completely and
fails closed otherwise (including on `incomplete`/`cursor_max_offset_exceeded`
cursor-cap pages), and path-collision markers omit foreign target names while
root `/` overlaps every absolute path. Non-JSON CLI/control/shim inspection
text emits `incomplete:`, optional `code:` and `next_cursor:` (explicit `null`
when incomplete without a cursor). The installer shares the persistent
`<config>.lock`, rejects root/include group/world-write bits and unsafe owners,
inserts includes with a
TOML-aware rewrite, validates/preserves config owner UID/GID and path safety,
and retains referenced fragments/backups on failed rollback.
Dispatch persists a durable lease with a unique `dispatch_owner` while
scheduler I/O is in flight, rechecks the
snapshot revision, plan identity and frozen preset binding immediately before
transport submit, and refuses in-flight operator release with a conflict. Late
acknowledgement of a released or absent terminal record reopens it as
quarantined `submission_unknown` with `accepted_after_terminal` for one-time
reconciliation; a conflicting scheduler id for a terminal record reopens it as
charged `submission_unknown` with `scheduler_id_conflict` and preserved
superseded terminal evidence. Stop rechecks durable state through CAS before
and after `scancel`; authorization failure clears the lease and quarantines an
`authorization_failed` record; reconciliation preserves a concurrent live lease
under the guard; durable locks use a persistent flock guard with token/inode
fencing, publish atomically with a guarded fallback, and treat a live same-host
pid as authoritative after lease expiry. Schema >= 3 records require matching
legacy internal correlation_token/scheduler_binding identity (new records derive
both from the job-name token), schema-4+ preset records require stored preset
target/deployment identity metadata, and capability gates fail closed with
`stale_policy` when a reload removed the target. Refresh and stop re-read the
target and re-check the route-control (route_control/route-only) gate under
the target lock.
Canonical Slurm targets are route-open only and reject `provision_command`
(config load); shared reuse compares rendered sbatch/srun argv fingerprints,
persisted login/compute provision-env hooks against current recomputed values,
deployment identity and recipe build revision (not the policy revision itself)
so association/stage/identity/hook rotation conflicts instead
of reusing an old job, with an auto-renewing/released shared profile file
lease. Detached ready jobs report `detached: true` and reattach via ATTACH on
next exec/file/PTY use; shutdown/target-stop detach concurrently under 5 s.
Rate limits clamp future-dated events after clock step-back, bind each
decision (including both draft TEST_ONLY consume paths) to the request's exact
policy snapshot under a lock so a concurrent reload cannot change limits
mid-decision, and divide the
pool limit dynamically/fairly across active and durable waiting principals
while retaining the aggregate cap. Waiting entries store their request cost and
are recorded or refreshed only when the cost fits both the effective pool limit
and the fair-share principal limit; requests above either limit are denied
without waiting or reserving capacity, and dynamic lower limits prune
now-unservable waiters. Servable denials persist across window boundaries with
3-window/180 s TTL, bounded 128 per pool per bucket (overflow evicts the oldest excess waiting principals first and retains the current newest principal)
and served removal; older waiters retain priority and simultaneous denials
share the oldest tier, and a lone principal uses the full limit when nobody
else is active or waiting. Corrupt-state scope uses surviving target/pool metadata, stale
`.tmp-*` job staging dirs are pruned after 1 h, and parsed inspection records
have an 8 MiB/50000-record bound separate from the raw helper budget;
inspection single-flight coalescing, per-principal cache bounds and cache-hit
rate charging apply. `control.py`, `mcp_server.py` and `slurm_cli.py` share
the same closed request builders and HTTP contract: safe single-segment
identifiers are validated and URL-quoted; MCP schemas are closed
(`additionalProperties: false`), tools carry read-only/destructive annotations,
and shared `computeMCP_job_start` rejects `queue`/`walltime` locally. Operator
configuration, permissions, workflow,
threat model, rollback and site limitations are documented in
[slurm-managed-queues.md](slurm-managed-queues.md).

## Config v2: queue-local environments and deployment identity

Config v2 (`config-version = 2` in the entry file only) builds on the same
policy snapshot, resolver, renderer, durable admission and helper transport. The
snapshot records `config_version=2`; targets hold canonical `T.queues` entries
(full `QueueProfile` or discovery `StubQueue`) and optional `T.environments`
recipes; clients hold `ClientSlurmPolicy.access` trees. `slurm_policy.py`
resolves a tuple `(client, target, queue, environment,
overrides)` into one immutable plan with recipe/allocation precedence, clears
inherited partial per-node defaults for multi-node full/exclusive plans,
computes recipe build revision and deployment identity, and returns sanitized
selection/defaults-origin fields. Hidden/absent target, queue, environment and
partition names follow one fail-closed not-found path; physical-alias selectors
that match more than one alias are rejected rather than unioning grants.

`bundle.py` owns the pure deployment layout helpers (`S/<target>/queues/
<queue>/environments/<environment>`, generation templates, private/shared
writable roots, resolved `home_base`, container account and manifest payloads).
The gateway merges the resolved identity settings into the managed job's
protected settings last, verifies helper `environment_support`, and freezes the
identity on schema-3 job records before dispatch. Deployment identity and the
policy revision include `container.host_home` and target `clean_home`, so
rotating either yields shared-reuse conflict and prior identities lacking those
fields fail closed. Canonical layout separation applies to all v2
container/bundle targets, including non-Slurm/direct targets and dotted
environments, not only Slurm; state/deploy paths that equal or nest configured
environment homes (`home_base`, `host_home`) or environment paths are rejected
at config load, in bundle resolution (deploy-layout recheck), in the layout
helper and by shell/container helpers in either direction. Unset `home_base`
derives the disjoint sibling `<storage-root>-homes` (policy fallback
`<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`,
direct shell fallback `<storage-root>-homes/<deployment_id>`), a bare storage
root `/`, `$HOME` or `~` is rejected at config load, and setup/add-target
default `home_base` to `/scratch/USER/computemcp-homes`. The deploy directory must not overlap the
target state path or equal root `/`, and root `/` overlaps every absolute path;
the helpers also reject home overlap with storage, environment, image and
writable paths. The runtime shell helpers validate explicit
`COMPUTEMCP_STATE_DIR`/effective state against homes, `home_base`, `host_home`,
deploy, environment, image and writable paths and reject a state directory
containing the storage root. A custom `bundle.deploy-dir` is validated at
config load/bundle layout and protected from homes; the shell helpers enforce
only the default `<storage-root>/bundle` path.
Same-UID protection relies on that separation plus 0600/0700
modes. Reload advances the
per-target generation and closes the old route/job/SFTP/PTY/forward state for
connection-affecting target changes (next request redials with new config),
preserves unchanged targets, and synchronously detaches and marks closed all
PTY/session state for revoked or access-changed clients before any teardown
await. Every PTY/session operation resolves the live client/config snapshot and
revalidates current target existence and client target/queue grants;
job-bound operations also re-check current job ownership/target/queue
authorization. Revocation increments a per-client revocation epoch captured at
operation start, so revoking target access or the client invalidates in-flight
session creation even if the grant or client is restored before completion;
creation runs the live recheck last with no await gap before synchronous
publication, so no PTY/channel is published and the created process/connection
is closed, session listing filters no-longer-visible target/job sessions, and
token-only rotation keeps sessions. Canonical
Slurm targets reject `provision_command` and are route-open only; shared
creation/profile handles use an auto-renewing/released file lease and compare
rendered argv fingerprints plus provision-env hooks. Config writers share
persistent sidecar locks
(`<config>.lock`, `<token>.lock`); setup/add-target use a bounded wait on the
same `<file>.lock` files (default 10 s, `COMPUTEMCP_LOCK_WAIT_SECONDS`
override, reentrant canonical order; entry config held across the transaction,
bootstrap then token/operator-token and target include locks, add-target the
target include lock); failed writes restore bytes and keep the
lock file for cross-process flock; draft installer preserves/checks config
owner UID/GID and rejects root/include group/world-write bits, retains
referenced fragments/backups on failed rollback.
Structured `slurm_audit` JSON records cover preview/submit/shared/inspection/
draft/test/diagnose/connect/open/refresh/cancel/detach/exec/sessions/files/
reload/job_artifacts/job_artifact_read/headless logs with correlation id,
duration and resource vector; retention belongs to
operator logging configuration (no gateway archive). Headless retrieval audit
records omit relative artifact paths, file bytes and host paths. Generation identity is a
versioned build manifest v2 covering selected build-stage setup digest, build
helper revision, architecture, canonical source identity (mutable OCI tags are
verified false) and optional recipe/local `build-revision`; `container.gpus`
deduplicates vendors first-seen, and `build-location = "compute"` warns and
falls back to the login/route node when Slurm is absent. Builds stage under
`.staging-<generation>.XXXXXX` and publish atomically, old generations remain
for running jobs, and capability `build_manifest_v2` gates new builds. The
shipped bundle enforces manifest/clean-SIF verification, protected templates,
per-client writable copies and lifetime write locks, including the
writable-sandbox lock acquired by login prepare and configure before generation,
build, configure and home writes, bounded managed wait/queue serialization on
one compute node (deferred login writable/home configure for every Apptainer
fakeroot job, timeout exit 75) and a detached lock holder that retains the
descriptor for direct container starts until stop/exit; the writable-sandbox
lock is an OS `flock` on `<WRITABLE_SANDBOX>.lock` whose exclusion holds per
compute node and does not exclude same-key writers on different nodes where
`flock` does not coordinate nodes (measured on rosi GPFS); clean root mode
stays parallel, and private Apptainer fakeroot jobs with `prepared_sandbox:
true` run lock-free read-only off the prepared persistent writable sandbox
with a per-job tmpfs overlay (`--writable-tmpfs`, no `--writable`, overlay
probe fail-closed), guarded by gateway admission (`sandbox_busy` 409) plus the
`<sandbox>.writer` and `<sandbox>.readers/<job_id>` markers (exit 75); additive
`writable_concurrency`/active/queued writer fields report effective fakeroot
capacity without changing max_jobs and read `null`/`parallel` for readers, protected fakeroot host
identity outside writable layers (bound read-only at `/computemcp-identity`,
fail-closed if unsafe), login/compute hook separation with explicit module
initialization preflight and once-per-process attach/shell application,
container start cleanup on post-start banner failure, fixed system `PATH`
restoration under minimal scheduler exports, `clean`/`fakeroot` mode
invariants, and multi-node first-node container/relay wording
(`multi_node_scope`) before charging several nodes. Drafts and installers consume the same layout helpers without running
hooks/builds/pins. Config writers publish via unique temporary files/atomic replace, restore
original bytes on validation failure and preserve ownership where applicable,
and validate with the real loader before activation.
Setup renders canonical quoted `"<MiB>M"` pool/partition/queue/test memory,
positive client `resource_limits` memory as integer MiB, and zero
pool-partition/client memory as `"0"`, rejects trailing
slashes and non-canonical deployment paths while the loader normalizes one
trailing slash, accepts `$HOME`/`~` prefixes for direct/non-Slurm
`storage-root`/`home_base` subdirectories and rejects a bare storage root
`/`/`$HOME`/`~` (canonical Slurm requires concrete absolute paths)
and absolute or `$HOME`/`~` bundle deploy prefixes under the same canonical
policy (rejecting `.`/`..`, `//`, root `/` and state overlap), quotes literal dotted identifiers, updates root `include` keys with a
TOML-aware rewrite preserving comments/quoting and multiline forms, and rolls
back existing files when bootstrap fails (including `--force` and malformed
token files). Client-append writers restore the original config on any
post-write validation failure, including malformed/missing token files, and
`append_token_hash`/`append_include` reject malformed TOML without mutation.
`node.memory` is a non-empty memory string at target and queue scope; manual
Slurm option values reject floats, tables, dates, `null` and bool/float arrays
at load and render. Resource-limit writers accept zero or whole-MiB memory
strings and reject unknown dimensions, non-literal pool names and out-of-range
counts; a client value above a partition cap is accepted and effective pool
limits use `min(pool maximum, partition cap, client limit)`. Deployment
identity stores the actual frozen fields and resolved paths rather than
requested effective resources; `container.host_home` and target `clean_home`
are normalized inputs whose rotation changes the digest and prior identities
lacking them fail closed.
See [config-v2.md](config-v2.md) for the schema, trust, rollback, limits and
site checklist.

## Shared and private jobs

A target has at most one active shared job. The shared job uses the
pinned `shared-queue` and its default environment with a pinned operator plan,
requires `shared-use = true` plus the named environment grant for use/attach,
and creation additionally needs `shared-create = true` and positive target and
queue allowances; overrides, queue/environment/walltime switching, root mode
changes and home changes are rejected (the `/shared` route rejects
`queue`/`walltime` fields and MCP rejects them locally). Shared usage is counted once against the resource
pool and partition and charged to the creating principal or operator bucket; it
does not consume a private target, queue, environment or alias slot, and full
private slots never block shared creation. Only an operator may stop or replace it. A
request whose settings differ from the active shared job returns the existing
`job_id` with a settings conflict; reuse additionally requires the rendered
sbatch/srun argv fingerprint (association, stage options, mapped values) and
deployment identity to match, so a changed queue account/QoS/stage reports
`shared_profile_conflict`; shared creation/profile handle leases auto-renew
while remote submit is in flight and release on exit. The gateway never
replaces the job as a side effect.

A private job belongs to the authenticated client that submitted it. It
consumes one quota slot from the moment the gateway reserves the slot, before
`sbatch`, until a definitive submission failure or a scheduler-confirmed
terminal state. On managed targets the atomic pool admission also checks queue
limits, pool/partition/client resource limits, rate limits and idempotency
before any scheduler call. A client sees its own private jobs and each target's
shared job. A foreign job id and an unknown job id return the same public
error.

Exec, PTY, and file operations with no `job_id` address the target's current
shared job only. They never fall back to the caller's single private job. An
explicit `job_id` addresses that job after target and ownership checks.

## Operator-approved data directories and mount activation

Data-directory access is a separate explicit flow from job/queue policy:

1. A client discovers active resources with `computeMCP_data_list`/`GET
   /v1/data/resources`, requests a directory with
   `computeMCP_data_request`/`POST /v1/data/requests` (pending ID promptly,
   no filesystem probe, route open or job allocation), polls status, and waits
   for an operator approval (`computeMCP-gatewayctl data-approve ID` or
   `POST /v1/data/requests/{id}/approve`). Requests (`dreq_`) are historical
   records with states `pending`/`approved`/`denied`/`cancelled`; resources
   (`data_`) are immutable `(target, native_path, mount_path)` revisions;
   grants (`dgrant_`) bind one client identity generation to a resource/mode
   (`active`/`revoked`) and are shared across clients via the resource handle
   without exposing other grants. Approval uses the fixed typed helper
   `DATA_PROBE` over an already-open authorized route (no shell interpolation,
   no silent 2FA, no chmod/chown) and publishes
   resource/grant/request atomically via a recoverable transaction journal.
   `DATA_PROBE` remains read-only and its missing-directory records include
   `parent_canonical_path`, `parent_exists`, `parent_is_directory` and
   `parent_writable` on the route. When the approved source directory is
   missing, approval validates destination/mount selection and request state
   before calling `DATA_CREATE_SOURCE`, so deterministic approval rejection
   (for example protected mount-at or label/identity/bind conflict) leaves the
   target filesystem unchanged; same-request decisions are serialized in the
   gateway. Approval pre-validates the canonical parent-derived candidate
   against protected paths, creates that single-level directory over the same
   route as the route account through typed `DATA_CREATE_SOURCE` (canonical
   `expected_parent`, parent must exist and be writable/searchable, mode `0755`
   masked by umask, no recursive parents), then re-probes and approves
   normally. Only a path reported missing by `DATA_PROBE` is created: an
   existing directory (including a symlink resolving to one) follows normal
   existing-source approval, an existing file or other non-directory returns
   `data_source_not_directory`, and a dangling symlink is never created
   (`data_source_missing`). `DATA_CREATE_SOURCE` itself refuses any existing
   target (file, directory or symlink) with `data_source_changed`. Only
   pending-request approval and authorized `rw` pre-use recovery before mount
   at submission/startup or activation create a missing single-level source;
   pre-use recovery applies only to active `rw` grants with
   `data_source_create_v1`, is audited, and follows the same parent and
   protected-path checks. Proactive `data-grant`, repeat approvals and
   read-only `DATA_PROBE` never create or repair missing sources; other
   activation failures terminate the managed job failed with a diagnostic and
   scheduler cancellation.
2. `slurm_policy`/`jobs` authorize explicit per-job `data_handles` (max 32,
   sorted unique; omitted/empty = none) before scheduler work/reservation,
   build an immutable mount plan (`data_mounts`, revisions, effective modes,
   `audience`, `audience_grants` evidence, `sha256:<64hex>` digest) that
   participates in submission idempotency and deployment fingerprints. Private
   plan digests include full mount specs (grant identity/revision); shared
   digests use client-independent mount facts plus frozen audience, keeping
   per-client grant IDs/revisions as separate audience evidence, and persist
   schema-6 job record fields (`data_handles`, `data_mounts`,
   `data_audience`, `data_audience_grants`, `data_plan_digest`,
   `data_attached_clients`, `data_activated_at`). Shared
   selections require compatible active grants for every eligible non-admin
   shared-use client in the pinned queue/environment; effective mode is `rw`
   only if all have `rw`, else `ro`, and reuse requires exactly matching
   mounts. Jobless shared access requires a recorded per-client
   selection/attach for that exact deployment.
3. The login helper validates the plan and writes
   `<job_state_dir>/data-plan.json` (mode 0600) only when the plan is
   nonempty; an empty selection keeps baseline startup. A nonempty data job
   requires that plan file and fails closed before any container/user command
   when it is missing, malformed, tampered or digest-mismatched. On the
   allocated compute node, `computemcp-job.sh` validates the plan shape and
   digest before any runtime/user command, writes
   `data-activation-request.json` with job ID, deployment generation, nonce and
   plan digest, and polls `data-activation-decision.json`. After the decision
   and immediately before any mount it validates source directories and
   canonical paths (intermediate ancestor ownership, permissions and symlinks
   are intentionally unrestricted; `rw` sources also require final-directory
   write access), allowing an authorized gateway preflight to recreate a
   missing `rw` directory first. The gateway observes the request through
   typed `OBSERVE`, rechecks current grants and shared audience, persists a
   one-use decision (60 s validity window, serialized with grant mutation) and
   answers with typed `DATA_ACTIVATE`; denial/expiry/mismatch/timeout fails
   closed before container start. Accepted decisions are consumed atomically
   and sources are revalidated immediately before runtime argv construction.
   Both helpers/operations are gated by capability `data_mounts_v1` in the
   manifest, helper capabilities and mux negotiation; old helpers fail closed.
   `DATA_CREATE_SOURCE` is gated by `data_source_create_v1`, and missing-source
   approval fails closed with `data_capability_missing`/unsupported capability
   on old manifests, helpers or mux peers; deploy the gateway before bundle
   revision 8. Headless artifact/log retrieval over a data handle requires a valid
   recorded `data_plan_digest`, rechecks current grants before and after the
   helper result and binds the persisted plan digest; a shared workspace
   rechecks current shared-use before and after, and retrieval never
   allocates, mounts, activates or mutates job state.
4. Runtime dispatchers build argv arrays: Docker uses
   `--mount type=bind,src=...,dst=...,readonly` (never `-v`, which creates
   missing sources); Apptainer uses `--bind src:dst[:ro]` plus
   `--no-mount home,cwd,hostfs,bind-paths` and stripped bind environment
   variables for data-enabled starts. Protected destinations, managed
   home/workspace overlaps, duplicate/overlapping destinations and
   contradictory overlapping source modes are rejected (`mount_path_conflict`)
   without auto-relocation. Persistent writable Apptainer sandbox residue at a
   destination leaf is atomically quarantined with a manifest (preserved, not
   deleted) and a fresh empty tracked directory; crash recovery removes
   manifest-less empty/temp-only transaction directories and does not block on
   preserved entries from a recreated sandbox inode; Docker and clean SIF
   content stay fail-closed. Before ready/endpoint or headless execution, each expected
   mount is verified active in the namespace via `/proc/self/mountinfo`
   mountpoint/access options and destination source inode/dev equality, so a
   missing bind cannot silently use the sandbox-local path. Headless `cwd` may
   be under selected mount destinations and is entered only after verification.
5. Revocation/release is idempotent and reports affected `queued`,
   `in_flight` and `running` jobs separately. It blocks future submissions and
   pre-activation queued startup, denies new shared attaches and closes
   affected shared gateway sessions, but leaves already-mounted private jobs
   with frozen mounts until they end or an operator cancels them, deletes no
   data and does not auto-remount/restart. Mutable shared storage, symlinks
   inside datasets, external `ro` writers, copied data and UNIX privileges
   remain outside the grant guarantee; multi-node allocations still launch one
   container on the first allocated node.

Gateway HTTP data routes (`/v1/data/*`) and extended preview/sbatch/shared
handlers use `gateway_data.py` plus the strict `schemas/data.py` models and
`data_access.public_*` projections shared with CLI/MCP; `data_activation.py`
runs the restart-safe decision loop over the same route/mux transport and
records activation evidence under `<state-root>/data/activation/`.
`gateway_data.py` projects permitted selector/alias views without leaking
hidden physical targets, verifies sources through typed `DATA_PROBE` over an
open route, creates a missing pending-request source through typed
`DATA_CREATE_SOURCE` after protected-path pre-validation, and enforces
shared-job access checks on exec, sessions, files,
explicit job IDs, reattach and jobless operations so private creator grants
cannot leak to other shared-use clients. It also classifies revocation effects
and closes affected shared gateway sessions.

## Durable job state

The gateway resolves the durable state root from `--state-dir`, then
`COMPUTEMCP_STATE_DIR`, then `<config-dir>/state`. It has no temporary
fallback: without one of those three, startup fails with
`no durable job state root`. The root is local to the gateway.

On the cluster the bundle keeps each job's runtime files (Slurm id, readiness,
relay port, derived job-name token) under
`<storage-root>/<target>/state/jobs/<job_id>/`, which it derives from
`COMPUTEMCP_STORAGE_ROOT`, `COMPUTEMCP_SYSTEM` and `COMPUTEMCP_JOB_ID`; the
gateway sends no path of its own. The old `remote_state = "gateway"` layout is
rejected.

Job records live under `<state_root>/jobs/<job_id>/`. Each record holds the job
identity, owner, request id and effective parameters, the scheduler id and
cluster, the resolved root mode and home, the ready node and endpoint
generation, and the terminal or uncertain reason. Managed records persist pool
identity, queue, partition, resource vector, walltime minutes, intent and plan
digests, policy revision, scheduler binding, charge state, uncertainty code,
owner bucket and shared flag. Canonical records use schema 3 and add
`environment`, `deployment_id`,
`deployment_identity` (protected internal pin/paths), `recipe_build_revision`
and requested/omitted selectors. Schema-6 records add frozen explicit data-mount selection (`data_handles`,
`data_mounts`), shared `data_audience`/`data_audience_grants`,
`data_plan_digest`, per-client `data_attached_clients` attach ledger and
`data_activated_at`; readable records are schema 3, 4, 5, 6 and 7, with schema 3/4/5/6 loading empty data and placement defaults and schema 7 adding canonical agent `placement_overrides` (nonempty overrides require schema 7); older readers reject newer schema versions including schema 6 and schema 7 fail closed. Schema-4 records for locked-preset alias jobs
add `selector`, `preset_alias`, `preset_binding_digest`, `preset_lock_digest`
and `preset_parent_chain` while keeping the physical target and resource keys.
Additive lifecycle fields include `revision`
(CAS guard), `auth_verified`/`auth_verified_at`, `scheduler_running_at`,
`scheduler_status`/`scheduler_code`, `deployment_binding_digest` and one-time
host-key adoption marker/timestamp. Stored snapshots report unreadable or
incomplete records as unavailable (`state_corrupt`) instead of zero usage:
preview/status return HTTP 200 with `quota_available: false`, while admission
maps it to HTTP 503. Schema 1/2 records are rejected, never relabeled; canonical
replay against a pre-schema-3 record fails closed, old readers reject schema 4
fail closed, and active unmapped history on a pool blocks new admissions until
reconciled.

Writes are atomic: a temp file, `fsync`, `os.replace`, and a directory `fsync`.
A crash leaves the previous or the next complete record; stale `.tmp-*`
staging dirs older than one hour are pruned during snapshots. Shared-job
creation serializes get-or-create under a target-level lock with an
auto-renewing file lease and argv/deployment fingerprint comparison. Quota
reservations take a
client/target transaction and re-read durable records under a cross-process
lock, so concurrent reservations cannot both consume the last slot. Managed
pool admission acquires one pool-wide cross-process guard before narrower locks,
reloads active records for every participating target and alias under that
guard, persists intent and charge before remote I/O, and releases the guard
before waiting on the scheduler. Rate-limit state and immutable draft revisions
also live under the gateway state root (`<state_root>/rate/` and
`<state_root>/drafts/`); rate events are clamped against backward clock steps
and shared fairly across active and durable waiting principals (lone principal
gets the full limit when nobody else is active/waiting, aggregate cap retained;
waiting entries store their request cost and are recorded/refreshed only when it
fits the effective pool and fair-share principal limits, oversized requests are
denied without waiting or reserving capacity, and dynamic lower limits prune
unservable waiters; servable waiters survive window boundaries with
3-window/180 s TTL, bounded 128 per pool per bucket (overflow evicts the oldest excess waiting principals first and retains the current newest principal),
served removal, with simultaneous denials sharing the oldest tier) with each
decision (including both draft TEST_ONLY consume paths) bound to its explicit
policy snapshot. Draft store keeps an advisory per-principal index (list reconciles
valid untracked records and prunes expired orphans) and prunes
expired/revoked entries after 3600 s; corrupt state is scoped by surviving
target/pool metadata so unrelated scopes stay usable. Configuration files and
token files use persistent shared sidecar locks (`<config>.lock`,
`<token>.lock`) across all writers, setup/add-target lock waits are bounded,
and sessions/PTYs of revoked clients are detached synchronously on reload
before teardown.

## Detach versus cancel

Gateway shutdown, route loss, a target stop, and a route refresh detach a Slurm
target. Detach closes the route, the job-keyed SSH connections, and the PTY
sessions, and it never sends `scancel`. The jobs keep running or stay queued.
Detached ready jobs carry `detached: true` (state remains `ready`) and reattach
through typed ATTACH on their next exec/file/PTY use, publishing a new
endpoint generation; shutdown and target-stop detaches run concurrently under
a 5 s bound.

On the multi-job path, only an explicit `job-stop` (or the admin `job-cancel`
console verb) calls `scancel`. Cancellation accepts pending, starting, and
ready jobs, and repeated requests are safe. Stopping one job closes only that
job's PTY, SFTP, and cached SSH resources.

The non-Slurm path keeps its older behavior: an explicit target stop runs
`close_command` and releases the remote allocation.

## Gateway restart and reconciliation

A gateway restart rebuilds the job manager from disk and reconciles before it
accepts new submissions. Reconciliation never calls `sbatch`.

- A record that already has a scheduler id is queried by exact managed record
  identity and verified binding evidence (cluster, id, partition, exact
  canonical job-name token and site user; comments are ignored); stale
  `PENDING`/`RUNNING` replies are discarded by record revision CAS and cannot
  revert `stopping`.
- A record without a scheduler id is passed to the typed helper recovery path:
  user-scoped fixed squeue binding query, then bounded `sacct` binding query
  over the configured `accounting-lookback-seconds` window (default 86400 s,
  range 1..2592000 s), matching the exact canonical job-name token and ignoring
  unrelated valid array/step rows and comments. No site accounting-store flag
  is required; operators confirm the `TZ=UTC` / zone-less `sacct` canary, and
  evidence outside the window is `binding_not_found` with the charge retained.
- A recovered scheduler id moves `submitting` or `submission_unknown` to
  `pending` and keeps the quota slot. A purged job uses the bounded
  missing-job response then bounded accounting fallback; outage, permission,
  unavailable, zone-less or ambiguous accounting never becomes terminal.
  Submission outcome classification releases proven scheduler rejection and
  pre-sbatch prepare failures; signaled or unknown non-zero `sbatch` results
  remain uncertain and reconcile. Proven-unsent reserved intents abort and
  release once on dispatch failure, authorization failure, restart or cancel.
- The background monitor schedules lone managed records without a scheduler id
  while submission is uncertain, wakes on `SubmissionUncertain`, polls
  transitional states fast and running jobs at the steady interval, and waits
  without polling when nothing is active.
- When recovery finds nothing, the job stays `submission_unknown` and keeps
  its slot until operator reconciliation. An administrator can release only a
  proven-unsent or confirmed-absent record without a scheduler id through the
  audited `job-release` API/CLI; the route refuses live scheduler ids except a
  pending-cancel terminal record cleared after terminal scheduler proof or
  explicit confirmation/evidence, requires scheduler evidence and confirmation
  for non-unsent uncertain records, and runs a fresh binding check. The gateway never resubmits automatically.
- A missing `squeue` entry alone does not prove that a submission failed.
- Unreadable state fails closed for preview/status (HTTP 200 with
  `quota_available: false` and sanitized `unavailable`/`state_corrupt`) and
  admission (HTTP 503); state is never reported as zero usage.

After the restart, `target-open` restores the shared-job view and `job-list`
returns the surviving private jobs under their original computeMCP ids. The
job record keeps its scheduler id, owner, and endpoint generation, so a
connection built on one route is not handed out for another. Reopening a route
after a drop or gateway restart re-runs the attach stage for every ready job,
refreshes its relay endpoint and generation, and drops stale job connections
without changing ownership or quota accounting.

## The gateway to provisioner contract (summary)

When a target has any of `[node]`, `[allocation]`, `[slurm]`, `[container]`,
or `[bundle]` configured, the gateway resolves the allocation plan and exports
it as `COMPUTEMCP_*` environment variables around the provision command. The
login node needs only Bash for the argument bridge.

The emitted variables and their semantics are detailed in
[configuration.md](configuration.md) and [provisioning.md](provisioning.md).
For canonical v2 jobs the contract also includes the frozen build identity
settings (`COMPUTEMCP_BUILD_REVISION`, `COMPUTEMCP_BUILD_SETUP_DIGEST`,
`COMPUTEMCP_BUILD_HELPER_REVISION`) and multi-node results carry the additive
`multi_node_scope` notice. Whenever the contract is built (any of `node`,
`allocation`, `slurm`, `container` or `bundle`, or `--set` overrides), the
gateway exports `COMPUTEMCP_SYSTEM`; the plan variables
(`COMPUTEMCP_NODES`, `COMPUTEMCP_MAX_NODES`, `COMPUTEMCP_CPUS_PER_NODE`,
`COMPUTEMCP_GPUS_PER_NODE`, `COMPUTEMCP_MEMORY_PER_NODE_MIB`,
`COMPUTEMCP_EXCLUSIVE`, `COMPUTEMCP_MODE`, `COMPUTEMCP_SBATCH_ARGS`,
`COMPUTEMCP_SRUN_ARGS`) are concrete to the resolved
plan, with numeric per-node fields empty when the plan has no value.
`COMPUTEMCP_MAX_NODES` carries the provisioner node ceiling: canonical v2
effective queue bound `min(limits.nodes, allocation.max-nodes)` (or
`limits.nodes` when unset), otherwise explicit `allocation.max-nodes` or `1`
when unset on the generic path; the helper and typed SUBMIT enforce it. An
explicit `provision_command` runs its argv verbatim with the target identity in
`COMPUTEMCP_SYSTEM` and no positional target-name argument; a bare manual
target with only `provision_command` receives no `COMPUTEMCP_*` exports. The
container description variables mirror the `[targets.X.container]` block,
with empty values when the block is absent. `COMPUTEMCP_SSH_USER` is the
resolved container login account (emitted whenever a `container` or `bundle`
block is present). `COMPUTEMCP_SSH_PUBLIC_KEY` is derived from `client_key`,
or is the key that the login of an agent-only target accepted,
and emitted only for a `[bundle]` target, so no manual `authorized_keys`
placement is needed. `COMPUTEMCP_PROVISION_ENV` carries the bundle's
`provision-env` lines and is emitted only for a `[bundle]` target.

The helper parses `COMPUTEMCP_SBATCH_ARGS` and `COMPUTEMCP_SRUN_ARGS` with
`mapfile -t` into arrays and never uses `eval`; the two stages stay
independent. See [provisioning.md](provisioning.md) for the `sbatch`/`srun`
rendering rules, argument conflict validation, and the full bridge.

## Tests

```bash
pip install -e '.[test]'
pytest -q
```

The suite (`tests/`) covers config validation and reload (including default
path resolution and atomic client/token append), auth/ACL including explicit
admin separation, tunnel allocation and route failover (against a fake `ssh`),
native_access opt-in and rejection rules, `connect_mode` validation, the HTTP
API (auth, discovery, exec, dedicated-connection open/close, session isolation,
streaming upload, reload, malformed-config safety), the enrollment flow
(unauthenticated request, admin approval, one-shot token delivery, bashrc
update, and end-to-end `computeMCP-handshake` against a live gateway), plus
provisioning-bridge and SSH-backend unit tests. Policy and lifecycle suites
cover policy resolution and rendering, nested queue limits, locked presets and
schema 4/5/6/7 jobs, pool admission and crash recovery, typed helper and mux protocol
version 3, parser v8 row/partition/node-state/GRES projections, scoped
inspection, drafts and installer artifacts, CLI/MCP/shim parity and
documentation contracts. Config v2 suites cover queue-local
recipe/allocation resolution, access trees/stubs, deployment
layout/manifest/account/root/home isolation, queue-limit preview and writer
behavior, schema-3/schema-4 replay and recovery, job-release and unsent-intent
semantics, exact managed binding/identity, per-job dial accounts, serialized
transitions, pending-trust adoption, snapshot unavailable reporting,
stdout/stderr separation and build manifest v2/protected host identity.
Headless retrieval suites cover owner-only artifact list/download and log
paging over workspace and data handles, `job_artifacts_v1` and bundle revision 8
compatibility, current-bytes mutation detection, bounded ANSI CSI/UTF-8 log
paging, traversal/symlink rejection, grant and shared-workspace rechecks,
route-closed/expired unavailable codes and absence of extra job allocation.
Data access suites cover strict path/selection validation, durable request/resource/
grant state and transactions, identity generations/tombstones, activation
gate/helper capabilities `data_mounts_v1` and `data_source_create_v1`
(pending-request missing-source creation) plus `placement_overrides_v1`
(queue-gated sbatch placement filters), actual Docker/Podman/Apptainer argv
arrays and read-only semantics, CLI/MCP/HTTP parities and documentation
contracts. The hermetic offline suite uses fake executables, synthetic keys
and temporary state; in that suite site-dependent checks are fake-tested only.
The GitHub-hosted live-stack workflow adds real single-host Slurm,
MariaDB/`slurmdbd`, Munge, Docker/Podman/Apptainer and localhost SSH route
coverage (see [live-stack-testing.md](live-stack-testing.md)). See
[slurm-managed-queues.md](slurm-managed-queues.md) and
[config-v2.md](config-v2.md).
