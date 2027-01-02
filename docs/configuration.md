# computeMCP gateway configuration reference

This is the detailed configuration reference for the computeMCP gateway. The
gateway is configured in TOML; this file documents every key the loader
accepts, with exact key names, types, defaults, constraints, and error
behavior. Examples are realistic but simplified; for a fully commented config
v2 template start from [config.example.toml](../config.example.toml).

Config v2 is the only configuration schema: `config-version = 2` is required in
the entry file, included files stay version-free, and there is no v1 or
versionless parser and no migration tool. It covers target/client route,
runtime, container, bundle, node, allocation, stages, queues, queue-local
environments, presets, queue limits, resource pools, inspection/accounting and
client access trees. See [config-v2.md](config-v2.md) and
[examples/config-v2.example.toml](../examples/config-v2.example.toml). Mixing
schema fields or include files is rejected atomically.

Key conventions used throughout:

- A hyphenated TOML key (`storage-root`) is read by the loader under its
  exact TOML spelling; there is no automatic dash/underscore conversion at the
  field level.
- A group header like `[targets.<name>.container]` names the *role* of the
  table: `<name>` is any concrete target name. The literal table name in the
  file must be, for example, `[targets.myTargetHost.container]`.
- "not set / pass-through" means the key is absent from the file and the
  loader supplies nothing - where a dataclass field exists it takes its
  annotation default, and where no field exists the value simply stays unset.
- "No default" means the loader supplies nothing when the key is absent; the
  field stays unset (`None`) and there is no derived fallback either.
- Fixed value sets are listed in full, with the meaning of each value.
  Unrestricted fields carry a realistic example that is *illustrative*, not
  exhaustive.
- TOML values must already have the schema type: boolean
  fields accept only exact `true`/`false` (strings such as `"false"` are
  rejected), integer fields reject booleans and numeric strings, numeric
  ranges are enforced, and array/argv fields reject bare strings. Load errors
  name the offending config path.
- Literal identifiers containing dots (target, client, pool, partition, queue,
  environment and preset names) must be quoted per TOML key component, for
  example `[targets."site.a"]` or `[clients."ci.bot"]`; the setup renderers and
  client-appending writers render them quoted so generated files parse and load
  as literal names. Bare identifiers stay unquoted.

## 1. Configuration files

The default configuration location is:

    $XDG_CONFIG_HOME/computeMCP-gateway/config.toml

`$XDG_CONFIG_HOME` is honored as-is; when unset the base directory is
`~/.config`. The equivalent default paths for the companion files are:

- `$XDG_CONFIG_HOME/computeMCP-gateway/tokens.toml` - token file holding
  `sha256:` hashes (see [tokens.toml and operator.token](#15-tokenstoml-and-operatortoken-file-level-semantics));
- `$XDG_CONFIG_HOME/computeMCP-gateway/operator.token` - host-local plaintext
  operator token written by `computeMCP-gateway --bootstrap` with mode 0600.
  The operator CLI reads this file so an operator need not export a token at
  all.

The gateway `config.toml` is the **single source of truth** for which targets
exist and how they are reached. Nothing that arrives over the gateway protocol
may be used as an SSH destination; only values loaded from these files are
legal. Every key below is parsed, strictly type-checked, and validated at
gateway start and again at every `computeMCP-gatewayctl reload`; a validation
failure is a `ConfigError` that aborts the start (or rejects the reload) with a
message that names the file and the offending leaf.

Files involved:

| File | Purpose |
|---|---|
| `config.toml` | Operator-owned entry gateway configuration: server, ssh, sessions, auth, clients, targets, and the optional `include` list. Config writers share `<config>.lock`. |
| `tokens.toml` | Token store read at load time; may live elsewhere, but by convention it sits next to `config.toml`. `append_token_hash` and `--generate-tokens` write it atomically under `<token>.lock`, creating it with mode 0600 and preserving the mode of an existing file on update. |
| `operator.token` | Plaintext operator bearer used by `computeMCP-gatewayctl` on the gateway host; created by `--bootstrap` with mode 0600, never read by a client. |
| `systems/<name>.toml` | Per-system include fragment split out of the entry file via `include`. The directory name and layout are convention; installers create the destination with the config owner UID/GID and reject untrusted owners/modes/symlinks; only the files actually named in `include` are read. |

### `include` and merge semantics

`include` is a top-level array of strings, allowed in the entry file and in any
included file. TOML requires it (like any bare key) to precede the first table
of its declaring file. If `include` is present:

- A missing file raises `configuration file not found: <path>`; malformed TOML
  raises `malformed TOML in <path>: <details>`; `include` itself must be a list
  of strings or the load fails.
- Relative entries resolve against the **declaring file's directory**, never
  the process working directory. Absolute entries are used as-is.
- Included files may declare their own `include` lists. Files are visited
  depth-first in first-seen preorder with no configured depth limit; each file
  is visited at most once, so a repeated reference is skipped and a diamond
  include with no cycle is fine. A cycle raises
  `include cycle detected: <chain>`.
- Any configuration table can be split across files: different leaf keys under
  the same table may come from different files. Two files that define the same
  leaf `dotted.key` raise
  `duplicate configuration value '<leaf>': defined in both <prev> and <p>` -
  duplicates are rejected, never silently overridden.
- Preset alias tables are stricter than leaf merging: each definition
  `[presets.<alias>]` and grant `[clients.<id>.presets.<alias>]` must be
  declared in exactly one file. Splitting disjoint keys of one alias across
  files, or repeating even an empty alias declaration, raises
  `duplicate preset alias ...`.
- Empty table declarations are additive: another file may contribute keys to
  the same table, and repeated empty declarations do not collide. Empty tables
  survive flattening so strict load validation and declaring-file write-back
  see them. Semantically meaningful v2 empty tables are accepted: discovery
  queue stubs (`[targets.<name>.queues.<alias>]`), empty client queue/access
  grants, queue-local environment tables, empty resource-pool or preset
  definition/grant tables, and non-Slurm environment tables.
- `config-version = 2` may appear only in the entry file; a version leaf in an
  included file is a load error. `include_paths` records included files in
  first-seen preorder (entry excluded).
- The `include` key itself is stripped from the merged body before the rest
  of the configuration is processed; comment-only files contribute nothing
  and therefore never collide. Strict root validation then applies to the
  merged table, so unknown root keys fail load even when an included file
  declares them.
- `tokens.toml` is not part of the include graph: `load_tokens` parses the
  token file directly and does not process `include`.
- Manual configuration loading resolves include paths but does not apply the
  stricter installer checks. `installer-preview`, `installer-apply`,
  draft-export artifacts and generated target fragments validate include paths
  and reject symlinks, untrusted owners, group/world-writable root/include
  directories and unsafe destination modes; see
  [slurm-managed-queues.md](slurm-managed-queues.md#55-operator-export-and-installer).

One common layout keeps `include` in the entry file and one target table per
file under `systems/`:

````toml
# `config.toml`:
config-version = 2
include = ["systems/myTargetHost.toml", "systems/secondTarget.toml"]

[clients.admin]
token_hash = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
admin = true              # admin routes + full target/queue/environment access; site/pool caps apply

[clients.admin.access.myTargetHost]
max-jobs = 1

[clients.admin.access.myTargetHost.queues.short]
environments = ["development"]
max-jobs = 1
````

````toml
# `systems/myTargetHost.toml`:
[targets.myTargetHost]
native_access = true          # explicit unsandboxed host opt-in; or add container/bundle
user = "alice"
remote_host = "myTargetHost.example.org"
````

A nested include resolves relative to its declaring file:

````toml
# `systems/site.toml`, included by `config.toml`:
include = ["shared/container.toml"]

[targets.myTargetHost]
ssh_targets = ["myTargetHost"]
user = "alice"
host_key_sha256 = "SHA256:example"
````

````toml
# `systems/shared/container.toml`, included by `systems/site.toml`:
[targets.myTargetHost.container]
runtime = "apptainer"
storage-root = "/scratch/alice/computemcp"
````

For the first layout, the merged configuration contains the entry file's
`[clients]` table plus the included files' `[targets]` tables; in general any
table can be split across files. The `include` keys never appear in the
result. The gateway records the *included* files (in first-seen preorder, entry
excluded) as `include_paths` for diagnostics; `config_path` is always the
entry file the operator named.

Configuration writers that append an include entry use a TOML-aware rewrite of
the root-level `include` key. Bare, indented, basic-quoted `"include"` and
literal-quoted `'include'` spellings, comments, quoted elements and multiline
arrays without a trailing comma are preserved; a nested table key named
`include` is never modified, and an entry already present is a no-op. The
rewritten text is reparsed and its table compared against the expected result
before publication; if the text cannot be parsed or the rewritten config does
not load, the writer restores the original file. Malformed TOML raises a
configuration error instead of a raw parser error. Configuration writers
(append client/include/token, enrollment approval/deny, pin updates, draft
installer apply and setup/add-target writers) share the persistent sidecar
`<config>.lock`; token files use `<token>.lock`. A failed writer restores
original bytes and keeps the lock file inode so flock coordination persists
across processes. Setup/add-target lock waits are bounded (default 10 s,
`COMPUTEMCP_LOCK_WAIT_SECONDS` override; invalid/negative/non-finite values
rejected) and fail closed before writes on timeout/error; locks are acquired in
canonical path order (reentrant per thread) with the entry config lock held
across the transaction, bootstrap then taking token/operator-token and target
include locks and add-target taking the target include lock. `draft-export`/installer artifacts and generated target
fragments are owned by the config owner on install (UID/GID checked/preserved;
untrusted or group/world-writable root/include directories, untrusted
destination owners, group/world write bits and symlinks are rejected). Config files are operator-owned; local gateway state
defaults to `<config-dir>/state` when no `--state-dir`/`COMPUTEMCP_STATE_DIR`
is set, and draft services require an explicit/inherited state root with no
temporary fallback.

## 2. Files and token resolution

`tokens.toml` is read at load time and its entries are normalized to
`client_id -> "sha256:<64 lowercase hex>"`. Entries are keyed by client id. Token files are
parsed directly and do not support `include`; see
[`include` and merge semantics](#include-and-merge-semantics).

```toml
# tokens.toml:
[tokens]
# key = client id, value = plaintext (hashed at load time)
"alpaka" = "plaintext-token"
# key = client id, value = already hashed
"opencode" = "sha256:5f6f7c8e9d0a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c"
```

A key starting with `sha256:` (the old hash-as-key form) is rejected. A
`sha256:` value must be `sha256:` followed by 64 lowercase hex characters; it is
used as the hash. Any other value is treated as plaintext and hashed at load
time.

Token resolution precedence for a given client id (highest first):

1. the `token_hash` key in `[clients.<id>]` (must be `sha256:` followed by 64 lowercase hex characters);
2. the `token` key in `[clients.<id>]` (plaintext, hashed at load time);
3. the entry for the same client id in the token file.

If none exists, loading fails:
`[clients.<id>] needs token_hash, token, or an entry in the tokens file`.

Which token file is used follows this order:

1. the `--token-file` CLI flag of the gateway (or of
   `computeMCP-gatewayctl`), if given;
2. `[auth] token_file`;
3. the conventional `tokens.toml` next to the entry config, **only if it
   exists** - a missing conventional file is not an error (inline client
   tokens may be in use), but a missing explicitly named file is.

## 3. `[server]`

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `listen` | optional | string | Address the gateway HTTP server binds to. The gateway is only reachable where this address is reachable; keep it loopback unless placed behind a trusted path. | any address string, e.g. `127.0.0.1` or `::1` | `"127.0.0.1"` |
| `port` | optional | integer | TCP port the gateway HTTP server listens on. Port range 1..65535, no further range check. | `2222` | `2222` |
| `request_timeout` | optional | number (seconds) | Loaded into the server configuration; currently no runtime consumer reads it. Retained for forward compatibility. | `30.0` | `30.0` |
| `exec_timeout` | optional | number (seconds) | Default timeout applied to `computeMCP_exec` requests whose body does not carry an explicit `timeout`. The loader applies minimum `0` and no maximum to this config key `server.exec_timeout` only; `server.exec_timeout = 0` makes omitted-timeout exec expire immediately. An explicit request `timeout` overrides it and accepts any finite number including zero and negative values (no tool-level upper bound). Timeout expiry returns HTTP 502 plain text `remote command timed out`, discards partial stdout/stderr and returns no `exit_status`; use persistent sessions or Slurm jobs for long-running commands. | `900.0` | `900.0` |
| `max_body_bytes` | optional | integer | Maximum HTTP request body size accepted by the server, including streamed `/v1/files/upload` and `/v1/files/upload-tar` transfers. An oversized request is rejected with `413` `request_too_large`; regular upload leaves the destination unchanged, while tar extraction is non-atomic and a mid-stream overflow may leave earlier safe members extracted. | `268435456` (256 MiB) | `268435456` |
| `allow_enrollment` | optional | bool | Enable out-of-band client enrollment (`computeMCP-handshake`). The `--bootstrap` wizard writes `true` unless declined so the handshake works out of the box. The unauthenticated `/v1/enroll` endpoint only queues bounded requests; approval of a pending request is always an explicit operator action, and these keys only bound the unauthenticated surface. | `true` / `false` | `false` |
| `enroll_ttl` | optional | number (seconds) | Lifetime of a pending enrollment request before it expires. | `600.0` | `600.0` |
| `enroll_max_pending` | optional | non-negative integer | Bounds the enrollment queue: the cap counts live PENDING and APPROVED-but-uncollected requests (creation fails when their combined count reaches the limit); a slot is released on consume, deny, or pending expiry, and approved requests do not expire with `enroll_ttl` until collected or denied. It also bounds retained terminal DENIED/CONSUMED/EXPIRED history to `max(0, enroll_max_pending - live)` entries, where live counts PENDING/APPROVED; terminal entries beyond that budget are evicted oldest-first, with live PENDING/APPROVED entries preferred. | `32` | `32` |

The `--listen` and `--port` CLI flags of `computeMCP-gateway` override
`server.listen` / `server.port` after the config loads.

`max_body_bytes` applies to every HTTP request body, including streamed
`PUT /v1/files/upload` and `PUT /v1/files/upload-tar` transfers. An upload
over the limit returns `413` `request_too_large`. A regular
`PUT /v1/files/upload` over the limit leaves the destination file unchanged.
A `PUT /v1/files/upload-tar` whose declared `Content-Length` exceeds the limit
is rejected before opening an exec channel; a chunked or mid-stream overflow
aborts the remote channel, but tar extraction is not atomic and earlier
validated safe members may remain in the destination. Malformed, truncated,
cancelled or client-disconnected tar uploads can likewise leave earlier safe
members extracted. Structured JSON API routes additionally keep their own
64 KiB body cap.

Server values are exact TOML types: `port` must be 1..65535, `max_body_bytes`
and `enroll_max_pending` are bounded integers, timeouts are non-negative finite
numbers, and boolean fields reject strings and numbers; errors name
`server.<key>`.

## 4. `[ssh]`

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `connect_timeout` | optional | number (seconds) | Timeout for SSH alias resolution (`ssh -G`) and the default dial timeout for a tunnel hop. | `10.0` | `10.0` |
| `server_alive_interval` | optional | integer (seconds) | SSH keepalive probe interval passed to asyncssh. | `30` | `30` |
| `server_alive_count_max` | optional | integer | Number of consecutive missed keepalive probes before the connection is dropped. | `3` | `3` |
| `internal_port_min` | optional | integer | Lower bound of the loopback port range scanned when allocating a forwarded port for a target. | `31000` | `31000` |
| `internal_port_max` | optional | integer | Upper bound of the forwarded-port range. Must be ≥ `internal_port_min`. | `31999` | `31999` |
| `config` | optional | string | Path to an SSH client config passed as `ssh -F <path>` for alias resolution (enables custom `Host` blocks and `ProxyJump`). | e.g. `/etc/ssh/computemcp.conf` | not set (no default; pass-through) |

Validation: integer fields reject booleans and numeric strings, internal
ports must be 1..65535, timeouts and keepalive counts are bounded, and
`ssh.internal_port_min > ssh.internal_port_max` raises
`ssh.internal_port_min cannot exceed internal_port_max` with the config path.

## 5. `[sessions]`

Session manager limits for the persistent PTY sessions handed out through
`computeMCP_session_*`.

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `idle_timeout` | optional | number (seconds) | Sessions idle beyond this are closed by the session manager. | `3600.0` | `3600.0` |
| `max_per_client` | optional | integer | Maximum live sessions per client. | `16` | `16` |
| `output_buffer_bytes` | optional | integer | Size of the per-session output buffer (append-only window the consumer can reset); bytes outside it are discarded. | `4194304` (4 MiB) | `4194304` |

Session values are exact TOML types: integer counts and buffer sizes reject
booleans and numeric strings, `idle_timeout` is non-negative, and errors name
`sessions.<key>`.

## 6. `[auth]`

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `token_file` | optional | string | Path to the tokens file for client token lookups. See [Files and token resolution](#2-files-and-token-resolution) for the full precedence chain and acceptance rules. A missing explicitly named file is an error; the conventional default is used only when it exists. | e.g. `/etc/computemcp/tokens.toml` | not set (no default; pass-through) |

`token_file` must be a non-empty string; numbers, booleans and empty strings
fail load with `auth.token_file`.

## 7. `[clients.<id>]` (at least one required)

Each table under `[clients]` registers one authenticated client. The client id
is the table name and must match the target name grammar:
`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$` (at least one client is required).

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `token` | optional (one of `token_hash` / `token` / tokens-file entry is mandatory per client) | string | Plaintext token. Hashed via `sha256:` at load time. Takes precedence over an external tokens-file entry for the same client id; prefer `token_hash` for long-lived deployments. | e.g. `pTc-…` (random string) | not set |
| `token_hash` | optional (same condition) | string | Precomputed token hash. Must be `sha256:` followed by 64 lowercase hex characters. Highest precedence in the token resolution chain. | `sha256:` + 64 lowercase hex characters | not set |
| `admin` | optional | bool | Explicit gateway administrator identity. Strict boolean, default `false`. Authorizes administrator routes and synthesizes full target/queue/environment and private-job access across every configured target without access-tree entries, bypassing client-level slot grants and resource-limit ceilings; site/pool-level caps still apply. `admin = true` is never implied by access entries or wildcard aliases. | `true` / `false` | `false` |
| `label` | optional | string | Free-form human-readable label for this client (shown in list output). | e.g. `"opencode for issue 42"` | not set |
| `access` | required | table | Required client access tree keyed by exact target name (it may be empty). Entries grant private/queue/environment rights; omitted entries hide targets/queues. | see below | required (may be empty) |
| `resource_limits` | optional | table | Per-pool client limits keyed by literal pool name using the five resource dimensions. A value may exceed a partition cap but not the pool maximum; effective limits clamp to `min(pool maximum, partition cap, client limit)`. | `{ "rosi-site" = { max-active-jobs = 2 } }` | not set |
| `presets` | optional | table | Explicit locked-preset grants keyed by alias, each with `max-jobs` only. Requires a physical access anchor. | see [config-v2.md](config-v2.md) | not set |

V1 `targets` and `job_limits` client fields are removed and rejected. Every
client uses the access tree:

```toml
[clients.alpaka]
token = "REPLACE_WITH_PROJECT_TOKEN"
label = "Alpaka development"

[clients.alpaka.access.rosi]
max-jobs = 2
shared-create = false

[clients.alpaka.access.rosi.environment-limits]
development = 1

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development", "benchmark"]
max-jobs = 2
test = false
associations = false
shared-use = false

[clients.alpaka.resource_limits.rosi-site]
max-active-jobs = 2
max-total-nodes = 2
max-total-gpus = 8
```

`access.<target>` accepts `max-jobs` (default 1; `0` disables private starts),
`shared-create` (default `false`), `queues.<alias>` and optional
`environment-limits.<name>`. Queue entries accept `environments`, `max-jobs`
(omitted inherits the target cap; effective `min(queue, target)`), `test`,
`associations` and `shared-use` (booleans default `false`). Missing entries
hide targets/queues; empty queue entries grant filtered inventory only; no
wildcard or implicit default exists. Full semantics are in
[config-v2.md](config-v2.md#3-client-access-trees-limits-and-shared-use).

`resource_limits` narrows pool maxima using the five dimensions
(`max-active-jobs`, `max-total-nodes`, `max-total-gpus`, `max-total-cpus`,
`max-total-memory`). Omitted dimensions inherit; a client value above a
partition cap is accepted and clamps, while values above the pool maximum are
rejected. Positive `max-total-memory` accepts a whole-MiB integer or a quoted
K/M/G/T quantity string (for example `"512000M"`) and is stored as integer MiB;
pool partition and client limits accept zero (`0` or `"0"`). Enrollment,
`--resource-limit`, setup and client-append writers apply the same validation
and reject unknown dimensions, non-literal pool names, pool-maximum overruns
and out-of-range counts.

Uniqueness: two clients must not resolve to the same token hash. The loader
checks this explicitly (ordering is insertion order, so the error names the
two affected ids); a directly built authenticator also fails closed with
`multiple clients share the same token`.

**Administrator identity.** `admin` is an optional strict boolean (default
`false`). It authorizes administrator routes (reload, enrollment
listing/approval, client/session views, operator job control including
`job-release`, draft export/installer and admin views) and synthesizes full
target, queue, environment and private-job access across every configured
target without `[clients.<id>.access.<target>]` entries. No wildcard
configuration is needed, and bootstrap writes `admin = true` for the generated
operator client, which therefore gets full target/queue/environment access
immediately with an empty or commented access tree. Admin bypasses client-level
slot grants and resource-limit ceilings; site/pool-level caps still apply.
Access entries and wildcard aliases never imply admin; enrollment and approval
never accept or set `admin`, so an approved client cannot elevate itself.
Admin route or ACL denial returns
structured JSON `operation_denied` with HTTP 403. `computeMCP-gatewayctl
status` and `targets` print a local-config visibility hint in non-JSON output
for a non-admin client whose access tree hides locally configured targets
(count only, suggesting `[clients.<id>.access.<target>]` plus
`computeMCP-gatewayctl reload`); if an admin response omits locally configured
targets (stale gateway), the note suggests `computeMCP-gatewayctl reload`.
`--json` omits the hint.

**Enrollment.** Human operator approval requires an explicit `access` tree (and
optional `resource_limits`); the unauthenticated request cannot request `admin`
or grants. `computeMCP-gatewayctl enrollments` lists only live PENDING/APPROVED
requests with a STATUS column (terminal DENIED/CONSUMED/EXPIRED history is not
listed and is retained only for requester polling of
`GET /v1/enroll/{request}`) and prints two
suggested commands for each pending request from its target names: shorthand
`computeMCP-gatewayctl approve <request-id> --access-target hal,rosi` (or the
`'<target>'` placeholder when it named none or `*`) plus explicit defaults
repeating `--access-target TARGET=max-jobs=1` per target; the console prints
the same suggestions and supports `deny`. A bare `approve <request-id>`
without an access tree (or `--resource-limit` without access flags) fails
locally with a structured error on stderr and exit 2, including an example
command, instead of posting an empty body; the gateway HTTP 400 remains
authoritative for direct API callers. A concurrent claim/approve returns 409
`EnrollmentBusy`; expiry moves a pending request to EXPIRED and clears its
token.

## 8. `[targets.<name>]` - route and tunnel scalars

A target is one dialable endpoint: a login environment that carries the
gateway's intended work. The table name is the target name, which is the value
operators use everywhere (ACLs, `computeMCP_targets()`, `--system` allow-lists,
`COMPUTEMCP_SYSTEM`). It must match `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`.

### Two distinct accounts: `user` vs `container_user`

- **`user`** is the *route* login account: the human/site account the gateway
  connects with when dialing the route host (the login or gateway host, and
  any proxy hop). It may be empty - an empty value lets the SSH config alias
  or the local account decide.
- **`container_user`** is the account dialed *inside the development
  container*. The container sshd only accepts this dedicated account; the
  provisioning helper creates it (default `ubuntu`). When unset the loader
  resolves it at dial time to `$COMPUTEMCP_SSH_USER` (when exported), else
  `ubuntu`. When set it must match `^[a-z_][a-z0-9_-]*$` and must not be
  `root`.

`container_user` appears in plan, preview and draft outputs because it affects
runtime behavior; true secrets such as private keys, tokens, host pins and
protected paths remain sanitized or redacted. For canonical config v2 managed
jobs, the resolved account and container host-key trust are frozen in the
deployment identity at admission and used to build one job-specific dial target
for both direct and mux paths; an old job never falls back to the current
target/global account or policy. An explicit pin always verifies; otherwise the
target's `host_key_check` policy is frozen, with the default `"off"` disabling
verification and `"on"`/`"accept-new"` failing pinless jobs closed
(`pending_trust`). Identity mismatch fails with `identity_mismatch`, and
configured route-cluster drift with
`cluster_mismatch` (per-job dial 409 / refused attach; unset route cluster or
null record cluster allowed). `cluster_id` scopes `sacct` accounting and
`own_associations`; it never threads through `sinfo`/`squeue` discovery,
`partitions` or jobs inventory. Set `cluster_id` to the scheduler's exact
Slurm `ClusterName` (`scontrol show config`): it is passed as `--clusters`
for accounting/`own_associations` and compared with the `Cluster` returned
in submit acknowledgements and accounting rows (`cluster_mismatch`
otherwise). `jobs`/diagnose scope only by an unambiguous
observed durable record cluster. The deployment identity contains the actual
frozen fields (target, queue, environment, partition, generation, runtime,
image/GPU/build/architecture, account/root/clean inputs, pin, storage/home and
resolved paths, recipe build revision, container key), not the requested
effective resources; `container.host_home` and `clean_home` are normalized
policy inputs that rotate the digest and prior identities lacking them fail
closed.

### Table rows

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `user` | optional | string | *Route* login account used for the gateway → route hop. Empty (or absent) defers the user to the SSH alias or local account. Must be a string. | e.g. `"alice"`, `""` | not set → loader falls back to `""` |
| `container_user` | optional (conditionally mandatory - see note) | string | Endpoint login account dialed inside the container, or the native host account for a `native_access` target (see note above). Required to be valid and non-root when set; `root` is rejected. For a native target set it to the non-root host account and `remote_port` to that host's sshd port (usually 22); the route `user` is never used for the endpoint dial. | e.g. `"ubuntu"`, `"test"` | not set → resolves to `$COMPUTEMCP_SSH_USER` else `"ubuntu"` |
| `client_key` | optional | string | Container private-key path on the gateway. A bundle requires this, `client_public_key` or an enabled `agent_path`. Route authentication uses the SSH alias identities, never this key. The container dial offers only this key: the agent of `SSH_AUTH_SOCK` is not offered, and an opted-in `agent_path` only signs for this key. The agent is never forwarded to the container. | e.g. `"~/.ssh/computemcp_ed25519"` | not set |
| `client_public_key` | optional | string | Public-key path selecting the container agent identity and supplying bundle `authorized_keys`. | e.g. `"~/.ssh/computemcp_ed25519.pub"` | not set |
| `agent_path` | optional | string | Opt into agent authentication. A route `IdentityAgent` overrides this socket, except on an [agent-only target](#agent-only-targets). | `"SSH_AUTH_SOCK"`, socket path, or `"none"` | not set → key-based authentication without an agent |
| `client_key_sha256` | optional (requires an enabled `agent_path` and neither `client_key` nor `client_public_key`) | string | OpenSSH fingerprint of the only agent key this target uses, for the login and for the container. A key that is missing from the agent or rejected by a server is an error, never a fallback. This selects a client key; the `host_key_sha256` settings pin servers. | `"SHA256:"` + 43 characters, as `ssh-add -l` prints | not set → the agent's keys in their order |
| `known_hosts` | optional | string | Path to a known-hosts file. Used when `host_key_sha256` is not set, including with `host_key_check = "off"`; an explicit trust source stays enforced. | e.g. `"~/.ssh/computemcp_known_hosts"` | not set |
| `host_key_sha256` | optional (conditionally mandatory when `host_key_check = "on"` and `known_hosts` is unset) | string | Exact SHA-256 host key fingerprint pinning the **container** host. Must start with `SHA256:` and be at least 12 characters long. | e.g. `"SHA256:aaa…"` (real fingerprint) | not set |
| `route_host_key_sha256` | optional | string | Exact SHA-256 fingerprint pinning the **route/login** host, checked before any container dial. Same shape constraint as `host_key_sha256`. The host may offer other key types too: the gateway asks for each type until the pinned key matches. | e.g. `"SHA256:bbb…"` | not set |
| `host_key_algorithms` | optional | array of strings | Offered host key algorithms (asyncssh negotiation order). Restrict listing changes negotiation; leave unset for the library default. | e.g. `["ssh-ed25519"]` | `()` (library default) |
| `host_key_check` | optional | string | `"off"` (default) accepts any key only when neither `host_key_sha256` nor `known_hosts` is set. `"on"` requires `host_key_sha256` or `known_hosts`. `"accept-new"` pins the first key when neither is set. An explicit fingerprint or `known_hosts` file always wins. | `"on"` / `"accept-new"` / `"off"` | `"off"` |
| `connect_mode` | optional | string | How the gateway contacts this target when it is already connected: `"shared"` reuses an existing connection; `"dedicated"` opens a fresh one. | `"shared"` / `"dedicated"` | `"shared"` |
| `job_transport` | optional (conditionally mandatory - `"mux"` requires `transport = "tunnel"`) | string | How a multi-job Slurm target carries per-job container SSH on its authenticated route connection. `"direct"` installs one direct-tcpip forward on that connection per active job and retires it when the job stops; it skips the mux helper and needs a login node that allows multiple forwarding channels. `"mux"` sends every job stream through one persistent `computemcp-mux.py` helper channel and is required when the login node allows one channel per connection (e.g. Frontier `MaxSessions=1`). Omitting the key selects `"direct"`. | `"direct"` / `"mux"` | `"direct"` |
| `root_mode` | optional | string | Root filesystem mode for private Slurm container jobs. `"fakeroot"` uses the persistent writable sandbox shared by fakeroot jobs. `"clean"` is operator clean when `clean-image` and `image-digest` are both present (operator-prepared immutable SIF plus expected `sha256` digest; the clean SIF may differ from the fakeroot image) or derived clean when both are absent (same image definition as fakeroot; the helper builds `base.sif` from the fakeroot generation shared sandbox or template with a fresh in-SIF Dropbear key and `derived-sandbox` manifest, requires inherited image/build-location, Apptainer, no `host_key_sha256` pin and helper capability `derived_clean_v1` (missing capability fails closed at gateway preflight with 409 `unsupported_capability`), and start never builds). One-key clean configs fail. Clean is the lock-free concurrent mode. A request `root_mode="clean"` on an environment whose `root_mode` is unset or explicit `fakeroot` resolves to derived clean when both clean keys are absent, the runtime is Apptainer, image/build-location are inherited and no `host_key_sha256` pin is set; operator clean keeps operator clean and a request `fakeroot` against a clean environment is refused. Preview/plan summaries expose the selected `root_mode` plus `available_root_modes` (ordered map of selectable modes to origin/source: `fakeroot` -> `local`/`recipe`/`target`, `clean` -> `operator`/`derived`); non-Apptainer runtimes, pinned `host_key_sha256` and explicit image/build-location provenance omit derived clean, operator clean lists only `clean: operator`, and inherited fakeroot can list both modes. Target-level default; a submission can override it. Non-Slurm Docker targets ignore it. Only the underscore key name is accepted; the hyphenated spelling `root-mode` is rejected. | `"fakeroot"` / `"clean"` | `"fakeroot"` |
| `home_base` | optional | string | Host directory under which per-client container homes live. For a queue-local environment the base resolves once to `<home_base>/<target>/queues/<queue>/environments/<environment>`; shared jobs mount `<base>/shared/` and a private job of client X mounts `<base>/agents/X/`. The gateway exports it to the bundle as `COMPUTEMCP_HOME_BASE`. When `home_base` is unset, all v2 container/bundle targets (Slurm or non-Slurm, including dotted environments) derive the disjoint sibling `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>` (direct provision/container fallback `<storage-root>-homes/<deployment_id>`); a bare storage root `/`, `$HOME` or `~` cannot derive a default and is rejected at config load. Resolved homes must not equal or be an ancestor/descendant of `storage-root`, environment/image/writable, target state or bundle deploy paths; `host_home` follows the same rule. Only the underscore key name is accepted; the hyphenated spelling `home-base` is rejected. On config v2 container/bundle targets it must be a canonical safe path validated at load (at most 1024 characters, no control or disallowed characters, no `.`/`..` components or repeated slashes). Direct/non-Slurm targets also accept a leading `$HOME`/`~` prefix for subdirectories (expanded on the target host); canonical Slurm targets reject `$HOME`/`~` and require concrete absolute paths. The loader normalizes one trailing slash away, while the setup wizard rejects any trailing slash before writing. Runtime shell helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state against homes, `home_base`, `host_home`, deploy, environment, image and writable paths and reject a state directory containing the storage root. Setup and add-target default `home_base` to `/scratch/USER/computemcp-homes`. | e.g. `"/scratch/USER/computemcp-homes"` | not set (derived as above) |
| `clean_home` | optional | string | Default home subdirectory for a private job, resolved beneath the authenticated client's home. The request value (`target-sbatch --clean-home`, MCP `clean_home`, HTTP `clean_home`) wins over this target-level default. With neither set, the job uses the private home root `<home_base>/agents/<client>/`. A leading `/` is stripped, so `benchmarks/run-42` and `/benchmarks/run-42` name the same directory. Traversal, the home root, and symlink escapes are rejected. Shared jobs always use the shared home and reject `clean_home`. Only the underscore key name is accepted; the hyphenated spelling `clean-home` is rejected. | e.g. `"benchmarks/run-42"` | not set |
| `cluster_id` | optional | string | Literal scheduler cluster identity (max 128 characters, literal identifier grammar). Set it to the scheduler's exact Slurm `ClusterName` (`scontrol show config`) because it is passed as `--clusters` for `sacct` accounting and `sacctmgr` `own_associations` and compared with the `Cluster` in submit acknowledgements and accounting rows (`cluster_mismatch` on mismatch). It never scopes `sinfo`/`squeue` discovery or partition inventory. May be set either on `[targets.<name>]` or `[targets.<name>.slurm]`, never both (load fails); targets declaring the same `cluster_id` must resolve to the same `resource-pool` reference (a pool or none, so mixing pooled and unpooled targets under one cluster_id fails load). | e.g. `"site-cluster"` | not set |
| `sharing` | optional | string | Whether this system is dedicated to this task or shared with other users/jobs. Exposed via `computeMCP_targets()`; benchmark hygiene depends on it. | `"exclusive"` (dedicated), `"shared"`, `"unknown"` | `"unknown"` |
| `node_info` | optional | array of strings | Free-form operator-authored hints about the system (unstructured; no fixed schema). Exposed to agents via `computeMCP_targets()` / `computeMCP_status()`. Use as a starting hypothesis only; verify actual hardware. | e.g. `["GPU nvidia A30", "x86 CPU", "100GbE"]` | `()` (no hints) |
| `agent` | optional | array of tables | Ordered list of remote AI agents this target can delegate to. Each entry is an inline table with exactly the keys `agent` and `model`, both non-empty strings. List order is the retry priority order; an empty list means no remote agent. Unrelated to the SSH `user` account. | `[{ agent = "opencode", model = "qwen3.6-27b-fp8" }]` | `()` (no agent) |
| `interactive_auth` | optional | bool | Whether the target requires interactive authentication (password/OTP or encrypted-key passphrase) for the SSH route login, supplied via `--2fa` (`target-connect --2fa`). It gates the route connector only; there is no listener-side or per-channel 2FA protocol. Targets with `interactive_auth` skip auto-connect, and a disconnected one refuses `exec`/session/file requests without dialing. Only successful route authentication runs provisioning and installs the loopback listener/forward; failed, missing, expired or replayed auth or a wrong passphrase opens no listener, forward or channel and runs no provisioning. | `true` / `false` | `false` |
| `auto_connect` | optional | bool | Connect the target at gateway start rather than lazily on first use. Interaction rule: targets with `interactive_auth` are never auto-connected. | `true` / `false` | `false` |
| `enabled` | optional | bool | `false` suspends the target: the gateway does not dial it and refuses every operation on it with `target_suspended` (409), while client grants, running Slurm jobs and `status` stay. `computeMCP-gatewayctl target-disable` and `target-enable` write this key; an edit by hand needs a reload. A dotted environment has a switch of its own; Slurm queues and environment recipes have none. | `true` / `false` | `true` |
| `route_control` | optional | string | Who may start/reopen, refresh or stop this target's route. `"client"` keeps the default behaviour: any client with target access may connect/open/refresh/stop and implicitly dial a lazy route. `"operator"` limits route start/reopen/refresh/stop to an administrator (`admin = true`) or the internal gateway operator principal; gateway `auto_connect` startup and internal recovery count as operator starts. Non-admin clients keep target access on an already-live route for exec, files, PTY sessions and job operations. When the route is absent, non-admin connect/open/refresh/stop and implicit lazy-dial paths fail with `operation_denied` (HTTP 403, `route is operator-managed; ask an administrator to run target-connect <target>`). The existing route-only managed Slurm stop/refresh restriction is folded into the same gate. Applies uniformly to Docker, tunnel, direct and Slurm targets. | `"client"` / `"operator"` | `"client"` |
| `idle_stop` | optional | number (seconds) | Inherited by `[targets.<name>.environments.<env>]` containers only. The declaring target's default container is not idle-stopped; an environment container is stopped after this idle time (`0` never stops it). Ignored on Slurm targets. | e.g. `86400`, `0` | `0` |
| `native_access` | optional | bool | Explicit opt-in to containerless native host access for non-Slurm targets. Strict boolean, default `false`. A target with no `container`, `bundle` or `provision_command` fails config load unless `native_access = true`. Enabling it rejects any simultaneous `container`, `bundle` or `provision_command` and rejects every Slurm target (`slurm`, `node`, `allocation` or config v2 queue policy). Exec/PTY/SFTP then run with the full unsandboxed privileges of the non-root `container_user` on the host; configure key-only auth and host-key pinning accordingly. | `true` / `false` | `false` |
| `provision_command` | optional (conditionally mandatory - requires `transport = "tunnel"`) | array of strings (argv) | Trusted argv executed verbatim **on the remote route (login) host** over the authenticated route connection, only after route authentication (including any interactive factor) succeeds and before the loopback listener/forward and container dial; its first `host:port` token on stdout becomes the forwarded endpoint. Not run through a shell; each element is `shlex`-quoted. The gateway adds no positional target-name argument; when the provisioner contract is built (`[node]`, `[allocation]`, `[slurm]`, `[container]`, `[bundle]`, or connect-time `--set` overrides), the target identity is in `COMPUTEMCP_SYSTEM`. A bare manual target with only `provision_command` receives no `COMPUTEMCP_*` exports. Use it for a custom provisioner instead of `[bundle]`. | e.g. `["/home/USER/.config/computeMCP-gateway/myTargetHost-provision.sh"]` | `()` (no provisioner) |
| `provision_timeout` | optional | number (seconds) | Remote process-group deadline for `provision_command` (requires GNU `timeout` and Bash on the route host). | `900.0` | `900.0` |
| `close_command` | optional (conditionally mandatory - requires `transport = "tunnel"`) | array of strings (argv) | Trusted verbatim argv executed **on the remote route host** over the live route connection when the target is stopped (explicit stop, gateway shutdown, or before a refresh). A failure aborts refresh; explicit stop and shutdown log it and continue gateway-side teardown. | e.g. `["scancel", "--signal=KILL"]` | `()` (no stop hook) |
| `close_command_timeout` | optional | number (seconds) | Remote process-group deadline for `close_command`; the SSH reply has an additional 5 s allowance. | `120.0` | `120.0` |
| `connect_command` | optional (conditionally mandatory - requires `transport = "tunnel"`) | array of strings (argv) | Trusted verbatim argv executed **on the remote route host** (through the base alias) when the tunnel probe fails. It is a recovery hook (e.g. start a stopped container) and never moves the endpoint. For a container on a Slurm compute node, the route-host argv must enter the allocation (e.g. `srun --jobid=...`) and start the container there; a local-runtime helper on the login node cannot see it. | e.g. `["docker", "start", "dev"]` | `()` (no recovery hook) |
| `connect_command_timeout` | optional | number (seconds) | Timeout for `connect_command`. | `120.0` | `120.0` |
| `connect_command_mode` | optional | string | When `connect_command` is run: `"on_failure"` (default) only when the initial tunnel probe fails; `"always"` before every connect attempt (the script must be a no-op when the container already runs). | `"on_failure"` / `"always"` | `"on_failure"` |
| `connect_backoff_initial` | optional | number (seconds) | Initial reconnect backoff delay. | `1.0` | `1.0` |
| `connect_backoff_max` | optional | number (seconds) | Upper bound on reconnect backoff delay. | `60.0` | `60.0` |

Transport selection. An explicit `transport` key wins. When absent, an
`ssh_targets` key (even an empty array) selects `tunnel` transport; its
absence selects `direct` transport. All transport keys are at the target root,
not under a nested table:

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `transport` | optional (conditionally mandatory - see note) | string | Force the transport kind for this target, overriding inference. | `"tunnel"` / `"direct"` | inferred: `"direct"` if no `ssh_targets` key, else `"tunnel"` |
| `remote_host` | optional | string | In `direct` mode this is the host the gateway dials directly. In `tunnel` mode with `ssh_targets`, the gateway follows them for the route connection. `remote_host:remote_port` on the route host is the static forward destination used whenever no provisioner endpoint has been published (including native/bare targets and a target without `bundle`/`provision_command`); a provisioner's reported `host:port` replaces that static destination. It is not only a recovery-probe endpoint. | e.g. `"127.0.0.1"`, `"login.example.org"` | `"127.0.0.1"` |
| `remote_port` | optional | integer | Port the endpoint SSH server listens on (container sshd or native host sshd, reachable after the tunnel is up). Must be in 1..65535. | `2222` | `2222` |
| `ssh_targets` | optional (conditionally mandatory when `transport = "tunnel"` and inferred from absence; at least one required) | array of strings | Ordered list of SSH route aliases for the tunnel. Entries are opaque SSH config aliases passed verbatim to `ssh -G`; the gateway does not parse `user@` or `:port` syntax out of an entry, so `user@host:port` and `user@port` forms are not supported. Declare the route login user and any non-standard route port in the SSH config `Host` block for the alias (see `[ssh].config`); the `[user@]host[:port]` grammar applies only to `ProxyJump` elements in the SSH config. Entries are tried in order as route failover candidates for both the legacy connect path and route-only Slurm route open/connect: the first working entry becomes the active route, and if every entry fails the last error is reported. An empty array with `transport = "tunnel"` is a load error. | e.g. `["myTargetHost"]` | `()` (irrelevant unless tunnel) |
| `proxy_jump` | optional (conditionally mandatory - only valid with `transport = "tunnel"`) | string | SSH `ProxyJump` alias for the gateway → first-route-hop. Applies to the hop that reaches the first `ssh_targets` entry, not to the container dial. | e.g. `"myTargetHost"` | not set |

Transport validation (`__post_init__`):

- `kind` must be `"tunnel"` or `"direct"`.
- `remote_port` outside 1..65535 is rejected.
- `transport = "tunnel"` with empty `ssh_targets` is rejected.
- `proxy_jump` with `transport = "direct"` is rejected.
- `job_transport` must be `"direct"` or `"mux"`; `job_transport = "mux"` with
  `transport = "direct"` is rejected because there is no route connection to
  carry the helper.

TOML types and ranges are strict for target fields: boolean fields (for
example `interactive_auth`, `auto_connect`, strict `route_control` choice) reject wrong types or values, integer fields
reject booleans and numeric strings, `remote_port` is 1..65535, timeouts and
backoff are non-negative finite numbers with `connect_backoff_initial <=
connect_backoff_max`, `idle_stop` is non-negative, and argv/list fields
(`ssh_targets`, `provision_command`, `close_command`, `connect_command`,
`host_key_algorithms`, `node_info`) reject bare strings; errors name
`targets.<name>.<key>`.

The `--transport` CLI flag of `computeMCP-gateway` forces the kind for **all**
targets after load. When forcing `tunnel` into a target that has no
`ssh_targets`, the target name becomes the single route entry.

### Native host access (opt-in)

A non-Slurm target can deliberately run with no container. This is disabled by
default: a target with no `[targets.<name>.container]`, no
`[targets.<name>.bundle]` and an empty `provision_command` is a load error
unless `[targets.<name>] native_access = true` is set. `native_access` is a
strict boolean (default `false`). Enabling it rejects any simultaneous
`container`, `bundle` or `provision_command`, and rejects every Slurm target
(`slurm`, `node`, `allocation` or managed queue policy); managed Slurm requires
a container/image. The gateway logs an unsandboxed-privilege warning on
connect.

Native access is not sandboxed: exec, PTY and file operations run with the full
account privileges of the non-root `container_user` on the host. The endpoint
is still dialed with key-only authentication and host-key verification, never
as the route `user`. In tunnel mode with no provisioner, the route connection
forwards statically to `remote_host:remote_port`; use the host sshd port
(usually 22) and `remote_host = "127.0.0.1"`, and set `container_user` to the
non-root host account (`root` is rejected). Config v2 non-Slurm targets use the
same keys; managed Slurm targets reject `native_access`.

```toml
[targets.nativehost]
native_access = true                # explicit opt-in; default false
ssh_targets = ["nativehost"]        # route/login alias, or transport = "direct"
user = "routeuser"                  # route login account (optional)
container_user = "nativeuser"       # non-root endpoint host account
remote_host = "127.0.0.1"
remote_port = 22                    # host sshd port, not the container 2222
client_key = "/home/op/.ssh/computemcp_host"
host_key_sha256 = "SHA256:<host sshd fingerprint>"
host_key_algorithms = ["ssh-ed25519"]
# no [targets.nativehost.container], no [targets.nativehost.bundle],
# no provision_command: exec/PTY/SFTP run as unsandboxed host operations.
```

### Trust on first use

For a new container whose first connection you trust, omit `host_key_sha256`
and `known_hosts`, and set the following in its target table:

```toml
host_key_check = "accept-new"
host_key_algorithms = ["ssh-ed25519"]
```

On the first container SSH dial (not merely opening the route), the gateway
performs a key exchange without user authentication. It writes the resulting
`host_key_sha256` to the TOML file that declared `"accept-new"`, even when
included from another file. It leaves `host_key_check` unchanged. Login
proceeds only after saving the pin and checks it immediately. No reload is needed.
If the configuration changed or cannot be written, the dial fails.

This cannot detect an impostor on first contact. On shared or untrusted
networks, provision a verified fingerprint instead. A changed key is rejected,
never automatically replaced. If you deliberately recreate a container and
trust its next connection, remove the `host_key_sha256` line and run
`computeMCP-gatewayctl reload`. An empty fingerprint is invalid.

For direct targets this policy applies to the direct SSH server. It never
changes how the gateway verifies the route or jump hosts.

On canonical config v2 targets the queue-local environment is the declaration
site and the pin is never inherited from the target or a recipe. The target
`host_key_check` defaults to `"off"`, so a pinless environment runs with
container host-key verification disabled unless the target explicitly sets
`"on"` or `"accept-new"`; that policy is frozen in the job deployment identity
at admission. A job admitted under `"on"`/`"accept-new"` before a pin exists
freezes `host_key_sha256 = null`; enrolling the config pin later does not by
itself make that job dialable, and a later target change to `"off"` does not
retroactively relax it. The operator-only one-time API
`Gateway.adopt_pending_job_host_key(name, queue, environment, job_id,
fingerprint, *, client=None)` (admin/operator client; no HTTP/CLI/MCP route by
design) commits the pin and atomically binds that exact pending
deployment/generation, without `scancel` and without relaxing host-key
checking. Adoption also requires the record's non-None `cluster` to match a
configured route policy `cluster_id` (`cluster_mismatch` otherwise, with no
config pin or record writes); per-job dial and managed attach refuse
route-cluster drift with `cluster_mismatch` (HTTP 409 / refused attach). See
[config-v2.md](config-v2.md#6-host-key-trust-accept-new-and-operator-pins).

### SSH-agent authentication (opt-in)

Omitting `agent_path` preserves existing authentication and key fallback behavior.
Agent support uses the SSH-agent protocol, not a GCR-specific API. OpenSSH
`ssh-agent`, GCR and compatible agents can supply keys, subject to their key
support and unlock/confirmation policies. To check the current shell's agent:

```bash
ssh-add -l
computeMCP-gateway
```

Add these fields to the target (replace `USER`) to select a separate container
key; for one identity on every hop see [agent-only targets](#agent-only-targets):

```toml
agent_path = "SSH_AUTH_SOCK"  # or an absolute socket path
client_public_key = "/home/USER/.ssh/computemcp_container.pub"
```

The public key selects the container identity and supplies bundle `authorized_keys`.
In agent mode, each route hop uses its own `IdentityFile` and `IdentitiesOnly`;
its `IdentityAgent` overrides the target socket. `"none"` disables agent use.
The gateway never forwards the agent in this mode. Services need the socket
in their own environment or an explicit path; see
[SSH agents under systemd](operations.md#ssh-agents-under-systemd).

In both modes the gateway never forwards the agent to a route or jump host,
whatever `ForwardAgent` says in `~/.ssh/config`. A route alias with
`PubkeyAuthentication no` is offered no key file and no agent key.

If the route key has its own passphrase and the site also asks for a second
factor, load the key into the agent and set `agent_path`. In agent mode the
`--2fa` value answers the interactive challenge; it is not used as the key
passphrase. When the route key is encrypted and no separate interactive factor
is configured, its passphrase can serve as the route-login interactive
credential; a wrong passphrase fails authentication and opens no listener,
forward, channel or provisioning. computeMCP prompts for one secret only, so a
key that is not available in the agent cannot combine its passphrase with a
separate 2FA token in one request.

In setup, enter `-` at **Private key path**, then supply the socket and, for a
separate container key, its public key path.
Connection errors prompt a generic connectivity check; no VPN management is added.

#### Agent-only targets

A bundle target with `agent_path` and neither `client_key` nor
`client_public_key` takes every client identity from that socket. It needs no key
file and no identity settings in an SSH alias:

```toml
[targets.builder]
ssh_targets = ["builder"]  # SSH config alias; declare User/Port in its Host block
agent_path = "/run/user/1000/ssh-agent.sock"
# client_key_sha256 = "SHA256:..."  # optional: use exactly this agent key

[targets.builder.container]
runtime = "docker"
storage-root = "/srv/computemcp"
image = "docker.io/library/ubuntu:24.04"

[targets.builder.bundle]
source = "computemcp-container"
```

- **One identity:** the gateway offers the agent's keys in their order. The key
  that the login host accepts is installed in the container and is the only key
  offered there. Certificates in the agent are not offered.
- **`client_key_sha256`** restricts all hops to one key. Set it when the agent
  holds more keys than the server's `MaxAuthTries` allows. It also makes a target
  without a bundle agent-only.
- **Nothing else authenticates:** `IdentityFile`, `IdentityAgent`, default key
  files and the agent of `SSH_AUTH_SOCK` are ignored on every hop, jump hosts
  included. An alias with `PubkeyAuthentication no` is an error.
- **Second factor:** with `interactive_auth = true` the `--2fa` value can follow
  the accepted key. A login that succeeds without an agent key is refused.
- **Slurm jobs** keep the key that was accepted when they were submitted, also
  when a later login accepts another one. The agent must hold that key, and
  `client_key_sha256` must not exclude it, for as long as the job is used.

## 9. `[targets.<name>.node]`

Describes the allocatable capacity of a single compute node. The
`gpu-proportional`, `cpu-proportional`, `full`, and `exclusive` allocation
modes consult these values. All fields are optional descriptions; an unset
field carries no capacity information and is not an error.

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `cpus` | optional | positive integer | Number of Slurm CPUs (under the site SMT policy) allocatable per node. Used by `cpu-proportional` as the full-node baseline; when unset, `allocation.default-cpus` (if set) is used instead. | e.g. `64` | not set (no default; pass-through) |
| `gpus` | optional | positive integer | Number of scheduler-visible GPU units per node. Used by `gpu-proportional` and `full` as the full-node baseline. | e.g. `8` | not set (no default; pass-through) |
| `memory` | optional | string | Allocatable host memory per node as a non-empty Slurm memory string with `K`/`M`/`G`/`T`, optional `i` (binary) and trailing `B` (e.g. `378000M`, `384G`, `384GiB`). The grammar is validated at load; a bare integer or other non-string value is rejected. Applies to both `[targets.<name>.node]` and queue-local `[targets.<name>.queues.<alias>.node]`. Must resolve to at least 1 MiB. | e.g. `"378000M"`, `"384G"` | not set (no default; pass-through) |

A queue-local [targets.<name>.queues.<alias>.node] table is a complete replacement, not a partial override: it requires all three keys `cpus`, `gpus` and `memory`, and queue-local `gpus = 0` is accepted for CPU-only hardware. Target-level [targets.<name>.node] fields remain optional and positive.

Unknown keys under `[targets.<name>.node]` are a load error.

## 10. `[targets.<name>.allocation]`

Default allocation quantities and per-mode policy selection. One node is the
default allocation. A single-node allocation uses `single-node` (defaulting to
`gpu-proportional` when unset); a multi-node allocation uses `multi-node`
(defaulting to `full` when unset).

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `default-gpus` | optional | positive integer | Active default GPU count for a GPU system in config v2 queue allocation; participates in planning, preview and rendering. | e.g. `8` | not set (no default; pass-through) |
| `default-cpus` | optional | positive integer | Active default CPU count for a CPU-only system in config v2 queue allocation; used when `node.cpus` is unset and participates in planning, preview and rendering. | e.g. `32` | not set (no default; pass-through) |
| `single-node` | optional | string | Allocation policy applied when one node is allocated. | one of `gpu-proportional` (scale a partial GPU/CPU request to one GPU or CPU per node), `cpu-proportional` (request CPUs only), `full` (request all node resources), `exclusive` (all node resources plus `--exclusive`) | one of the four listed values | not set → `gpu-proportional` |
| `multi-node` | optional | string | Allocation policy applied when several nodes are allocated. Deliberately restricted. | one of `full` (all resources per node), `exclusive` (all resources per node plus `--exclusive`) | one of the two listed values | not set → `full` |
| `max-nodes` | optional | positive integer | Hard upper bound on the number of nodes a single allocation may request. Values above 100000 fail load; request-time node counts above 100000 or above any configured/queue bound fail validation. | e.g. `4` | not set (absolute ceiling 100000) |

Unknown keys under `[targets.<name>.allocation]` are a load error.

## 11. Slurm stages: sbatch, srun, and their maps

The `[slurm]` table is the per-target Slurm configuration. It holds two
independent stages:

- `sbatch` - manual submission options (and an optional mapping) controlling
  what `sbatch` receives.
- `srun` - manual job-step options (and an optional mapping) controlling what
  `srun` receives inside the batch job.

Nothing is copied between stages: the two can map the same calculated value
differently. A stage's mapping is the nested table
`[targets.<name>.slurm.sbatch.mapping]` (or `srun.mapping`). Sibling
`sbatch-map`/`srun-map` tables are rejected. `mapping` is a reserved word
inside a stage and is never treated as a manual option.

The accepted stage tables are `[targets.<name>.slurm.sbatch]` and
`[targets.<name>.slurm.srun]`. An empty `[targets.<name>.slurm]` table is
equivalent to no slurm block at all. A missing stage becomes an empty stage
configuration (no args rendered).

The setup wizard (`computeMCP-gateway --bootstrap` and
`computeMCP-gatewayctl --add-target`) keeps a short basic path (server/operator,
target connection, container or native/Slurm choice).
`computeMCP-gatewayctl target-add` is the equivalent local subcommand and
accepts `--minimal`; `--minimal` is rejected without a target-add form. Minimal
mode asks only target name, SSH alias, remote user, endpoint/bundle key path,
optional route host-key pin, 2FA, route control (`client` or `operator`,
default `client`), bundle deploy dir, discovery stub token(s)
and a resource pool when the config has multiple pools. It writes no container,
image, runnable queue, node/allocation/stage, environment or provision-env and
prints an explicit client grant snippet instead of mutating ACLs.
The pre-provision prompt asks for one answer line with commands separated by
commas (`source /etc/profile.d/lmod.sh, module load apptainer/1.5.0`). Press
Enter only after the full list; do not press Enter between commands. A `;`-separated single
line stays one shell line; a JSON array string is accepted in noninteractive
answers; the wizard reports the stored line count. When bootstrapping or
adding to a config v2 entry the wizard asks the canonical single queue and
queue-local environment questions; bootstrap also asks for one resource pool
while `--add-target` uses an existing resource pool or, when the config has none,
synthesizes a default `[resource_pools.<name>]` block in the entry config. The wizard does not ask separate grouped prompts for presets,
client access trees or additional pools; those advanced options are
discoverable through commented TOML blocks in the generated configuration
(concrete preset definitions/client grant, client access and resource-limit
examples, drafts/pagination and queue/pool snippets). Declining the container
on a non-Slurm target renders explicit `native_access = true` with an
unsandboxed host-access warning. Every unset optional key in entry, target and
client blocks is written as a commented `# key = default` line with a short
documentation hint, including nested `[limits]` per-node keys,
`[drafts]`/`[pagination]`, preset definitions/grants and native access; no
active admin, native or preset grant is emitted unless explicitly supplied and
no active key is duplicated as a comment. Generated Slurm targets therefore
write active `node`, `allocation`, `slurm.sbatch.mapping`, `slurm.srun.mapping`
and `slurm.inspect` tables so the target is directly previewable, submittable
and inspectable after authorization: sbatch maps `nodes = "nodes"`,
`gpus-per-node = "gres"` (`--gres=gpu:N`), `cpus-per-node = "cpus-per-task"`,
`memory-per-node = "mem"` and `exclusive = "exclusive"`; srun maps `nodes` and
`cpus-per-node`; `[slurm.inspect]` writes active fields and timeouts with the
default operations emitted commented out (loader default: `partitions`, `jobs`,
`accounting`, `diagnose`, `nodes`). A
blank queue account answer reuses an earlier sbatch account when supplied and
otherwise renders `use-site-account = true`; a blank queue QoS answer renders
`use-site-qos = true`; a named answer renders `account` or `qos`. One canonical
queue and queue-local environment are generated per invocation; adding more
queues or environments, clean-image recipes and explicit client access grants
remain manual edits. `prepared_sandbox` is a per-job private Apptainer
fakeroot request field and adds no config key; the per-job settings key
`COMPUTEMCP_PREPARED_SANDBOX` (`1` for a reader, absent or `0` otherwise) is
gateway/helper-managed. Queue `provision-env` login/compute lists override the
target bundle `provision-env` lines per stage; an empty stage list falls back
to the target bundle lines.
Literal dotted identifiers are rendered as quoted TOML key components (for
example `[targets."site.a".queues."gpu.a"]` and `[clients."ci.bot"]`); normal
bare identifiers stay unquoted, so generated and appended target, client,
queue and preset tables round-trip through a TOML parser as literal names.

Setup renders positive pool, partition, queue, test and node memory from
validated whole-MiB input as canonical quoted string `"<MiB>M"` (for example
`"4096M"`): pool/partition limits, queue `limits.mem-per-node` and
`.node.memory`, test-policy `max-mem-per-node`, environment `mem-per-node`,
target node memory and the commented node hint. Positive client
`resource_limits.max-total-memory` renders as integer MiB. Zero pool-partition
and client limit memory renders as the quoted string `"0"`, which round-trips
through the loader; queue/test memory caps still require at least 1 MiB.
Path answers for `container.storage-root`, `home_base` and `deploy-dir`
are validated with the loader's canonical path policy before any file is
written; direct/non-Slurm targets accept `$HOME`/`~` prefixes for
`storage-root` and `home_base`, while canonical Slurm targets require concrete
absolute paths. The default `home_base` is `/scratch/USER/computemcp-homes`
(outside the default storage root); the wizard rejects a trailing slash (the
loader still normalizes one) as well as control characters, repeated slashes,
`.`/`..` components and over-long paths. `--bootstrap` snapshots an existing config,
token file, `operator.token` and `systems/<target>.toml` files before it
writes; if validation or a write fails, including with `--force` and malformed
token files, it restores overwritten files with their prior content and mode
and removes only files the run created. Client-append writers restore the
original config when post-write validation fails in either schema, including a
missing or malformed explicit token file. `append_token_hash` and
`append_include` use a TOML-aware rewrite, preserve comments and quoting,
validate the reparsed table before publishing and reject malformed files
without mutation; `append_token_hash` creates the token file with mode 0600
and preserves an existing file's mode on update.

Deterministic non-interactive setup uses an ordered answers file or sequence.
A JSON file may be a bare array or an object with an `answers` array; a TOML
file carries `answers = [...]`; values are coerced to prompt strings with
booleans mapped to `y`/`n`. Point `COMPUTEMCP_SETUP_ANSWERS` at the file while
running `--bootstrap --non-interactive` (or pass the answers through the setup
API). The same defaults, choices and
validators run as in interactive mode:
prompt-time validation covers ports 1..65535, memory quantities, durations,
literal names for partitions/accounts/QoS/pools, GPU vendors, config v2 image
references and `default-time <= limits.time`. Interactive mode re-prompts;
answers mode fails closed with the answer index and question name on an
invalid or exhausted answer. Without a terminal or answers source,
`--non-interactive` aborts with an error naming
`COMPUTEMCP_SETUP_ANSWERS`.

### Queue-owned scheduler fields (no per-stage account/partition/QoS/time)

In config v2, `partition`, `account`, `qos` and `time` are owned by the queue
profile (`[targets.<T>.queues.<Q>]`): the queue supplies its physical partition,
its account/QoS pair or explicit site-default booleans, and its `default-time`
and `limits.time` bound. None of these may be set in the target-level base
stages (`[targets.<name>.slurm.sbatch]` / `.srun`) or in queue-local
`.stages.sbatch` / `.stages.srun`:

- `account` on a target stage fails load with `account belongs on the queue
  profile, not a target stage`; on a queue-local stage it fails as a reserved
  option.
- `partition`, `qos` and `time` on either target-level or queue-local stages
  fail load as reserved options (use the queue profile fields instead).

The managed policy renderer injects the resolved partition, QoS, walltime and
concrete account into the effective `sbatch` stage (account first when a
concrete account is configured); `srun` never receives those selectors or an
account. The queue profile's `account`/`qos`/`partition`/`default-time` values
are therefore the single source of truth for scheduler association controls.

### Manual options: rendering rules

Keys are Slurm option names **without** the leading `--`. Spelling is
preserved verbatim. The value decides the rendering:

| TOML value form | Rendered argument |
|---|---|
| string or integer (non-empty text) | `--<key>=<value>` |
| string or integer (empty text) | `--<key>` |
| `true` | `--<key>` |
| `false` | omitted (no argument) |
| array of strings/integers | repeated: one `--<key>=<item>` per item; empty array drops the option entirely |
| array containing a bool, float, `null` or other non-string/non-int | load error (array items must be strings or integers) |
| `null`, float, table, date/time or other unsupported type | load error (scalar values must be string, integer or bool; an array must contain only strings or integers) |

Manual option values are validated both at config load and at plan render time,
so an unsupported scalar such as a float or a bad array is rejected before any
scheduler call.

Expected values:

- Option names must be plain tokens: no surrounding whitespace, no
  whitespace or control characters, and must not start with `-`, `,`, `\`,
  `"`, or `'`.
- Values must not contain newline, carriage return, or NUL.
- The reserved protocol options `parsable`, `quiet`, `wrap` (matched
  case-insensitively) are owned by the provisioning helper and are rejected in
  manual options: the helper supplies its own `sbatch --parsable` etc.
- **Managed `slurm.sbatch` option allowlist.** Managed sbatch stages (config
  v2 canonical queue stages, including inherited base stages) accept only the
  provisioning helper's allocation-option names other than the
  queue-owned reserved fields (`account`, `partition`, `qos`, `time`, which are
  rejected in configured stages and injected by the policy renderer into the
  effective stage): `nodes`, `ntasks`, `ntasks-per-node`, `cpus-per-task`,
  `cpus-per-gpu`, `gres`, `gpus`, `gpus-per-node`, `gpus-per-task`, `mem`,
  `mem-per-cpu`, `mem-per-gpu`, `exclusive`, `constraint`, `threads-per-core`,
  `ntasks-per-core`, `cpu-bind`, `mincpus`, `temporary-disk`, `tmp`, plus the
  sbatch-only placement filters `exclude` and `nodelist`. Placement filters are
  bounded native Slurm hostlists (`gv001,gv002` or `gv[006-007]`, optional
  range stride `:n`, at most 512 bytes/64 groups/64 range items per bracket/
  256 expanded nodes; special tokens `none`/`(null)`/`n/a`/`unknown`,
  wildcards, whitespace, control characters and duplicate expanded nodes are
  rejected); managed `srun` stages keep the allocation allowlist without these
  placement filters, and the helper rejects srun placement. Agent placement
  overrides (`constraint`, `exclude`, `nodelist`) are available by default
  when the `placement` table is absent (`mode = "allow"`); the table's closed
  `mode` enum selects `"allow"` (empty list opts out per key), `"allowlist"`
  (present-table default; absent/empty denies, non-empty restricts) or `"deny"`
  (see `docs/config-v2.md`); `constraint` accepts an expression of feature
  atoms using `&`, `|` and
  parentheses (512-byte/16-level limit; an AND-composed operator wrapper adds
  five bytes and one level, leaving the agent expression
  `512 - len(operator) - 5` bytes and 15 levels, with explicit combined-limit
  errors). Operator stage `constraint` values must be strings and malformed
  forms such as `a,,b` or `^` are rejected at load; a queue whose effective
  policy is default `allow` with no list keys (an absent table, or a table
  containing only `mode = "allow"`) omits the canonical placement section and
  keeps existing policy revisions, while a present table with no list keys and
  no `mode` still serializes `mode = "allowlist"` and rotates the revision once
  on upgrade (durable records on rotating queues fail closed on reconstruction
  after the rotation; drain or finish affected jobs first). The
  renderer-owned options `job-name`, `output` and `error` are owned by the
  managed binding renderer (it supplies the canonical `--job-name` and
  output/error handling); setting any of them on a managed stage fails at
  configuration load, including inherited base and queue-local stages, and is
  re-checked by preview, plan verification, rendering and binding with an error
  naming the option. `comment` is rejected as an unsupported option with no
  managed mode. Unsupported names,
  including valid Slurm options such as `requeue`, `mail-type` and `chdir`, fail
  at configuration load and are re-checked by preview/policy plan verification
  with an error naming the option; the helper would otherwise reject them as
  `forbidden_option`. Both managed `slurm.sbatch` and `slurm.srun` stages
  reject the queue-owned reserved fields (`partition`, `account`, `qos`,
  `time`), accept only the expanded allocation allowlist with scalar values
  (arrays are rejected for managed stages), reject renderer-owned
  `job-name`/`output`/`error` (and unsupported `comment`), and reject unlisted or prohibited
  options (`chdir`, `uid`, `gid`, `bind`, `export-file`, etc.): stages accept
  long option keys only, so `ntasks` is the only accepted task-count key and
  short `n` is rejected. Stage option insertion order
  changes rendered argv and the order-sensitive plan digest, while the policy
  revision compares semantic key-sorted canonical JSON. All managed stages
  reject the same
  prohibited forms (`export`, `reservation`, range `time`, submission-only
  options) at load, preview, render and bind; there is no permissive submit
  path. Script directives `#SBATCH`, `#PBS` and `#BSUB` (case-insensitive, any
  leading whitespace) are rejected by policy verification, the helper and the
  bundle. A target-level `login` key is rejected; an `exclusive` allocation
  requires a queue-local node shape matching the base physical node; and
  state/deploy paths may not overlap configured environment homes
  (`home_base`, `host_home`) or environment paths. Canonical layout separation
  applies to every v2 container/bundle target, Slurm or non-Slurm, including
  dotted environments. Resolved homes and `host_home` are rejected on
  equal/ancestor/descendant overlap in either direction with storage,
  environment, image, writable, state and deploy paths (enforced at config
  load, bundle resolution deploy recheck, layout and helper/container checks),
  and an unset `home_base` derives the sibling `<storage-root>-homes` outside
  the storage root (a bare storage root `/`, `$HOME` or `~` is rejected at
  config load). Runtime
  provision/container helpers validate explicit `COMPUTEMCP_STATE_DIR`/
  effective state against homes, `home_base`, `host_home`, deploy,
  environment, image and writable paths and reject a state directory containing
  the storage root. The shell provision helper checks the default
  `<storage-root>/bundle` deploy path only; a custom `bundle.deploy-dir` is
  enforced at config load and bundle layout.

Realistic examples (representative, not a Slurm man page; managed `sbatch`
keys are limited to the allowlist above):

```toml
[targets.myTargetHost.slurm.sbatch]
ntasks-per-node = 1          # --ntasks-per-node=1
constraint = "gpu-v100"      # --constraint=gpu-v100

[targets.myTargetHost.slurm.sbatch.mapping]
gpus-per-node = "gres"
memory-per-node = "mem"

[targets.myTargetHost.slurm.srun]
ntasks-per-node = 1
cpu-bind = "sockets"
```

### Mapping vocabulary (nested `.mapping` table)

A mapping ties a *calculated* plan field to a *concrete* Slurm option the
stage emits. Each mapping key must be one of the vocabulary keys below, and
each value must be one of the listed representations. Unknown key or
out-of-set value is a load error. A mapping entry whose calculated value is
not set in the plan emits nothing:

| Mapping key | Allowed values | Emitted regardless of value? | Meaning |
|---|---|---|---|
| `nodes` | `"nodes"` | yes (when node count > 0) | `--nodes=<N>` |
| `gpus-per-node` | `"gres"`, `"gpus-per-node"` | yes (when > 0) | `--gres=gpu:<N>` or `--gpus-per-node=<N>` |
| `cpus-per-node` | `"cpus-per-task"` | yes (when ≥ 1) | `--cpus-per-task=<N>` - see precondition |
| `memory-per-node` | `"mem"` | yes (when > 0) | `--mem=<MiB>M` |
| `exclusive` | `"exclusive"` | no: only emits `--exclusive` when the resolved plan is exclusive | request all node resources plus `--exclusive` |

### Default emissions without a mapping

The `sbatch` stage emits implicit defaults for calculated fields that a
mapping does not name, even when the target has no mapping table. The `srun`
stage never receives these defaults, so a job step does not inherit the whole
allocation.

| Calculated field | Default emission |
|---|---|
| Positive node count | `--nodes=N` |
| Positive GPU count per node | `--gpus-per-node=N` |
| CPUs per node | `--cpus-per-task=N`. When the task layout is unspecified, the gateway also emits `--ntasks-per-node=1`. An explicitly multi-task layout, or a total `ntasks` that does not divide evenly by the node count to one task per node, is refused. |
| Memory per node in MiB | `--mem=NM` |
| Exclusive allocation requested | `--exclusive` |

A manual option that owns a resource family suppresses the implicit default for
that family. For example, a manual `mem` suppresses the `memory-per-node`
default, and the preview names the manual source. An explicit mapping for the
same family remains a hard conflict with that manual option. An explicit
mapping still owns its field when the plan currently has no value, so no
default is emitted for it.

To change one field's representation without touching the others, map just
that field:

```toml
[targets.frontier.slurm.sbatch.mapping]
gpus-per-node = "gres"
```

Four GPUs then emit `--gres=gpu:4`, and the other fields keep their defaults.

**`cpus-per-node` → `cpus-per-task` precondition.** `--cpus-per-task` pins one
task per node. The mapping is therefore only admitted when the stage's manual
options declare exactly one task per node:

- `ntasks-per-node` is already a per-node count and must be `1`.
- `ntasks` is Slurm's total task count across all allocated nodes. It is
  divided by the node count and must divide evenly and yield one task per node
  (so `ntasks = 1` on one node, or `ntasks = <nodes>` on multiple nodes). A
  non-divisible total or a different per-node count is rejected with an
  actionable message.

An absent or invalid value fails with a message naming the option to set. At
load time a total `ntasks` is checked against the permitted node-count range
when a bound is known (`max-nodes` / queue limits); the exact requested node
count is enforced by `validate_conflicts` at start, every reload and every
plan, so rendered arguments and validation stay consistent.

**Same-stage conflict rules.** An enabled mapping and a conflicting manual
option in the **same stage** is always an error, never a silent precedence
rule:

| Mapping key | Conflicting manual option names |
|---|---|
| `nodes` | `nodes` |
| `gpus-per-node` | `gres`, `gpus`, `gpus-per-task`, `gpus-per-node` |
| `memory-per-node` | `mem`, `mem-per-cpu` |
| `exclusive` | `exclusive` |

Manual options in the *other* stage never conflict. Cross-resource MCP
conflicts (an explicit partial GPU/CPU override against an `exclusive` plan)
are a `conflict` error at plan time, not a mapping-manual issue.

**Render order per stage** is deterministic: the resolved concrete `account`
for the effective `sbatch` stage (when configured on the queue profile), then
manual options in configuration order, then mapped options in mapping order. A
configured target/queue-local stage cannot set its own `account`; `srun` has no
account. If a rendered argument appears twice the gateway raises an internal
assertion (failure indicator, not a user-configurable path).

**`--set` override keys.** The `computeMCP-gatewayctl --set KEY=VALUE` flag
accepts `nodes`, `gpus-per-node`, `cpus-per-node`, `mem-per-node`, `mode`, plus
the managed-queue placement filters `constraint`, `exclude` and `nodelist`
(available by default when the `placement` table is absent; its `mode` enum
`allow`/`allowlist`/`deny` and empty-list opt-out control restrictions;
native Slurm expression/hostlist grammar rules are in `docs/config-v2.md`).
Nonempty
placement overrides persist in schema-7 job records; drafts, persisted draft
revisions and discovery-stub tests reject placement keys, while runnable queue
scheduler tests admit them under the same queue placement policy and draft
source revision/fragments include the queue placement policy for freshness.
Unknown keys are rejected. Overrides resolve before mapping: they feed the
mappings, never the other way around; a multi-node plan with an explicit
partial GPU/CPU override conflicts with `multi-node = "full"`.

`proxy_jump` is accepted for tunnel transport only; direct transport with
`proxy_jump` is rejected. Managed-stage restrictions (for example no
`export`/`reservation`, whole-minute `time`, and the supported `slurm.sbatch`
option allowlist) apply to every queue stage.

## 12. `[targets.<name>.container]`

Describes the development-container runtime the gateway provisions. Present
when the gateway manages a container (apptainer, docker or podman) on the login
or compute node. `runtime` is the only required key.

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `runtime` | required (when this block is present) | string | Container runtime used to provision the development environment. `"podman"` is rootless; see [Podman hosts](provisioning.md#19-podman-hosts). | `"apptainer"` / `"docker"` / `"podman"` | required |
| `storage-root` | optional | string | Storage root visible to both login and compute nodes where apptainer pulls or caches its container. Non-empty. On config v2 container/bundle targets (Slurm or non-Slurm, including dotted environments) it must be a canonical safe path validated at load (at most 1024 characters, no control or disallowed characters, no `.`/`..` components or repeated slashes). Direct/non-Slurm targets also accept a leading `$HOME`/`~` prefix for subdirectories (expanded on the target host); canonical Slurm targets reject `$HOME`/`~` and require concrete absolute paths. A bare storage root `/`, `$HOME` or `~` is rejected at config load and by the setup wizard (it cannot derive a default `home_base` and overlaps every explicit `home_base`); use a subdirectory below `$HOME` or a dedicated absolute directory. The loader normalizes one trailing slash away, while the setup wizard rejects any trailing slash before writing. Unset `home_base` derives a sibling `<storage-root>-homes` outside this root. Runtime helpers reject a state directory containing the storage root. | e.g. `"/scratch/aaa/computemcp"` | not set (no default; pass-through) |
| `image` | optional | string | Container image reference to pull/use. Non-empty. | e.g. `"nvcr.io/nvidia/apptainer:2310"` | not set (no default; pass-through) |
| `gpus` | optional | array of strings | GPU vendors the container can expose. Must be a subset of `nvidia`, `amd`, `intel`; duplicates are deduplicated first-seen. Podman accepts only `nvidia`. Empty means no GPU passthrough. | e.g. `["nvidia"]`, `["nvidia", "amd"]` | `()` (no GPU passthrough) |
| `host-home` | optional | string | Host path to bind-mount into the container as `$HOME`. Non-empty. On config v2 container/bundle targets (Slurm or non-Slurm, including dotted environments) it must not equal or overlap (ancestor/descendant either direction) the storage root, environment/image/writable sandbox, target state or bundle deploy paths. | e.g. `"/home/alice"` | not set (no default; pass-through) |
| `sandbox` | optional | bool | Enable sandbox mode (a writable image layer instead of a read-only run). | `true` / `false` | `false` |
| `build-location` | optional | string | Where the apptainer sandbox is built: `"login"` (default) builds and configures on the login/head node before submitting the allocation; `"compute"` skips the login build and builds on the first allocated compute node (required on an architecture-mismatched partition and requires Slurm). When Slurm is absent, `"compute"` warns and falls back to building on the login/route node. | `"login"` / `"compute"` | `"login"` |
| `cpus` | optional | integer | Cores a Docker or Podman container may use. `0` means no limit. Not for Apptainer, and ignored in Slurm jobs, where the allocation decides. | e.g. `16`, `0` | not set → no limit (all host cores) |
| `memory` | optional | string or integer | Memory a Docker or Podman container may use, using the same memory units as `node.memory`; unlike `node.memory`, a bare integer is interpreted as MiB. `"0"` or integer `0` means no limit. Same scope as `cpus`. Must convert exactly to whole MiB; fractional or sub-MiB values, non-finite numbers and integer overflow are rejected at load. | e.g. `"64G"`, `1024`, `"0"` | not set → 20 GiB |
| `shm-size` | optional | string or integer | Size of `/dev/shm` in a Docker or Podman container, in the units of `memory`; must be positive. MPI and PyTorch workloads often need more than the default. Not for Apptainer, and a load error on a Slurm target. Applied when the container is created: remove an existing container to change it. | e.g. `"4G"`, `512` | not set → the runtime's default (64 MiB) |
| `memory-swap` | optional | string or integer | Total of memory and swap a Docker or Podman container may use, in the units of `memory`. Requires a `memory` limit and must not be below it; equal to `memory` means no swap. Same scope as `shm-size`. | e.g. `"64G"` | not set → the runtime's default (twice `memory`) |
| `oom-score-adj` | optional | integer | OOM score adjustment of a Podman container, `0`..`1000`: when the host runs out of memory, the kernel kills processes with a higher score first. Podman only, and a load error on a Slurm target. Rootless Podman cannot go below the score of the account's own processes. Applied when the container is created: remove an existing container to change it. | e.g. `500` | not set → Podman's default |

A changed `cpus`, `memory` or `memory-swap` reaches an existing container at its
next start. When the runtime refuses the change, the container starts with its
old limits, except that it does not start with another swap limit than the
configured one.
Removing `cpus` removes an existing CPU cap at the next start; because Docker
`update` ignores `--cpus 0`, the helper sets the quota to the host CPU count
instead. Removing `memory` or `memory-swap` keeps the container's current limit.

Unknown keys under `[targets.<name>.container]` are a load error. This block
alone (no node/allocation/slurm) still makes `_env_configured` true so the
`COMPUTEMCP_*` provisioner contract is built (see [Gateway to provisioner contract](#18-gateway-to-provisioner-contract)).

Container values are exact TOML types: `sandbox` requires `true`/`false`,
`gpus` must be an array of vendor strings, `cpus` rejects booleans and strings
and is bounded, `memory` parses exact whole MiB after the `0` unlimited special
case and rejects fractional, sub-MiB and overflowing values, and errors name
`targets.<name>.container.<key>`.

### Several environments: `[targets.<name>.environments.<env>]`

A target describes a connection and one container behind it, the default
environment. `environments` adds further containers behind the same connection:

```toml
[targets.gpu-host.environments.project-a]   # everything as in the target

[clients.client-a]
token = "REPLACE_WITH_PROJECT_TOKEN"

[clients.client-a.access."gpu-host.project-a"]
max-jobs = 1
```

Non-Slurm v2 targets may still address an environment under the quoted dotted
name `<target>.<env>`; access is exact (no sibling grant) and wildcards are
rejected. Slurm queue-local environments use the config v2 queue/environment
selectors described in [config-v2.md](config-v2.md).

| Keyword | Type | Description | Default |
|---|---|---|---|
| `image`, `gpus`, `sandbox`, `build-location`, `cpus`, `memory`, `shm-size`, `memory-swap`, `oom-score-adj` | as in `[container]` | Override the target's container. | the target's value |
| `host-home` | string | Host path mounted as the home. | not set; for a non-Slurm environment the helper's system-directory home default applies. Config v2 container/bundle targets (including non-Slurm/direct and dotted environments) enforce canonical layout separation: unset `home_base` derives the sibling `<storage-root>-homes` outside the storage root, and homes/`host_home` must not overlap storage/environment/image/writable/state/deploy paths. |
| `host_key_sha256` | string | Key pin of this environment's container. With the target's `host_key_check = "accept-new"`, the first key is saved here. | not set |
| `node_info` | array of strings | Operator hints. | the target's value |
| `auto_connect` | bool | Connect at gateway startup. | `false` |
| `enabled` | bool | `false` suspends this environment only. Suspending the target does not suspend its environments. | `true` |
| `idle_stop` | number (seconds) | Stop the environment container after this time without a command, file transfer, or session. Work started in the background does not count as use. `0` never stops it. A target-level `idle_stop` is inherited by environments only; the declaring target's default container is not idle-stopped. Ignored on Slurm targets. | `0` |

Other keys are a load error: everything else describes the connection and comes
from the target. The target needs a `[container]` and a `[bundle]` block. Its
`provision_command`, `connect_command`, and `close_command` act on the default
environment only. With `home_base`, an environment uses `<home_base>/<target>.<env>`.
Non-Slurm dotted environments apply the same canonical layout separation as
Slurm targets (config load and bundle resolution reject overlapping
state/deploy/homes). Only environment containers on a shared login are watched
for crash and idle release; the declaring target's default container keeps
running until stopped.

The container of an environment is created once and then reused, like that of a
target. A changed `image` takes effect after the old container was removed on
the host.

The second factor of an `interactive_auth` target protects the target's SSH
route login (password/keyboard-interactive OTP or encrypted-key passphrase),
not an environment; there is no separate listener-side or per-channel 2FA
protocol, and provisioning, listener and forward are installed only after route
authentication succeeds. Once the login is open, every environment of the
target joins it without a factor, including environments that other clients
use, as far as their ACL grants them. For a separate factor boundary, configure
a separate target with a login of its own, not an environment.

How environments share the connection is described in
[Operations](operations.md#environments).

On a canonical Slurm target in config v2, `T.environments.<name>` tables are
reusable recipes rather than runnable dotted targets. Runnable environments are
declared as `[targets.<name>.queues.<alias>.environments.<env>]`, selected with
the `environment` parameter/flag, and resolved by the v2 recipe/allocation
precedence. See [config-v2.md](config-v2.md#2-queue-local-environments-and-recipes).

## 13. `[targets.<name>.bundle]`

Names the helper bundle the gateway deploys to provision the container.
Requires `transport = "tunnel"` (also `provision-env`). A bundle without
`deploy-dir` and without `container.storage-root` is a load error; a bundle
without `client_key`, `client_public_key` or an enabled `agent_path` is a load
error. Bundle values use
exact TOML types: `source` is a string, `auto-deploy` requires `true`/`false`,
and `provision-env` requires an array of strings (a bare string is rejected);
errors name `targets.<name>.bundle.<key>`. A canonical config v2 Slurm target
with any runnable queue requires this block at load; a pure discovery-only stub
target may omit the container block only when this bundle has an explicit
`deploy-dir`, which keeps live helper inspection possible. A bundle-less stub
target still loads route metadata but cannot execute helper inspection, so
minimal inspection targets always include `[bundle]` with an explicit
`deploy-dir`.

| Keyword | Required / optional | Type | Description | Allowed values / example | Default |
|---|---|---|---|---|---|
| `source` | required (when this block is present) | string | Bundle identifier shipped in the `compute_mcp.bundles` package. Only `"computemcp-container"` is accepted; the old alias is rejected. | `"computemcp-container"` | required |
| `deploy-dir` | optional (conditionally mandatory if `container.storage-root` is not set) | string | Remote directory on shared storage where the bundle is deployed. Accepts an absolute path or the exact runtime-resolvable prefixes `$HOME`, `$HOME/...`, `~`, `~/...` under the canonical path policy; other prefixes such as `$HOMEfoo` or `~other`, control characters, relative paths, `.`/`..` components, repeated slashes and root `/` are rejected, one trailing slash is normalized (double trailing `//` rejected), and the path must not overlap the target state path at load or runtime layout. | e.g. `"/scratch/aaa/computemcp/bundle"`, `"$HOME/computemcp/bundle"` | not set → derived from `container.storage-root` + `/bundle` |
| `auto-deploy` | optional | bool | Upload the bundle when the remote hash marker differs. `false` pins the existing copy and logs a warning when the marker is absent. | `true` / `false` | `true` |
| `provision-env` | optional (requires `transport = "tunnel"`) | array of strings | Shell lines executed on the remote in non-interactive Bash with a minimal environment. The login stage applies `COMPUTEMCP_PROVISION_ENV` once at helper startup before Slurm/prerequisite tool detection and explicitly for `attach`/`shell` actions (a guard prevents a second evaluation in the same process), so a hook can put module-provided tools on `PATH`; the job stage applies `COMPUTEMCP_COMPUTE_PROVISION_ENV` on the compute node. Non-empty; no NUL byte, carriage return or newline. If a line begins with `module` while the module system is undefined, the helper fails closed before prerequisite checks/build/submit with an actionable message naming the stage; add an explicit trusted site initialization line first (for example `source /etc/profile.d/modules.sh`). The full login environment is never inherited. In config v2 the queue `provision-env` table separates `login` and `compute` lists and only the effective selected build stage's hooks feed the build manifest setup digest; an absent queue table or empty stage list falls back to these target bundle `provision-env` lines for that stage, while non-empty queue stage hooks override them. | e.g. `["export CUDA_HOME=/usr/local/cuda-12.4"]` | `()` (no hooks) |

Unknown keys under `[targets.<name>.bundle]` are a load error. When the bundle
is present, `COMPUTEMCP_SSH_PUBLIC_KEY` (from `client_public_key`, `client_key` or the
accepted key of an [agent-only target](#agent-only-targets)) and
`COMPUTEMCP_PROVISION_ENV` (joined `provision-env` lines) are entered into the
provisioner contract; see [Gateway to provisioner contract](#18-gateway-to-provisioner-contract).

## 14. Nested tables, arrays, dynamic names, pass-through

- **Dynamic target names.** Tables under `[targets.<name>]` carry the target
  name in the table name itself. The name is validated against
  `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`. Any number of target tables is legal;
  zero is also legal (the gateway then has nothing to dial and only the
  clients are meaningful). The same regex is used for client ids, `--system`
  entries, and the MCP tool parameter `target`.
- **Nested and inline tables.** `[targets.<name>.node]`,
  `[targets.<name>.allocation]`,
  `[targets.<name>.slurm.{sbatch,srun,inspect}]` with nested `.mapping`
  tables, `[targets.<name>.queues.<alias>]` with nested
  `.limits`/`.node`/`.allocation`/`.stages`/`.provision-env`/`.test`/
  `.environments.<env>`, `[targets.<name>.container]`, and
  `[targets.<name>.bundle]` are all nested tables. Unknown keys inside any of
  them are a load error. Top-level `[resource_pools.<name>]`,
  `[presets.<alias>]`, `[drafts]` and `[pagination]` are also supported (see
  section 20 and [slurm-managed-queues.md](slurm-managed-queues.md)). The `agent` key is not a
  nested table but an array of inline tables with exactly the two keys `agent`
  and `model`.
- **Arrays.** All array-valued keys are open lists. A few arrays carry a fixed
  value set at the element level: `container.gpus` (`nvidia`/`amd`/`intel`),
  `host_key_algorithms` (negotiated strings), `ssh_targets` (alias strings).
  Everything else is unrestricted and examples above are illustrative. The
  removed v1 `client.targets` array is rejected; v2 client grants live in the
  `clients.<id>.access.<target>` tree (see section 7 and
  [config-v2.md](config-v2.md#3-client-access-trees-limits-and-shared-use)).
- **Manual Slurm options.** `slurm.srun` and `slurm.sbatch` use option names
  without leading `--`, subject to the rendering rules in
  [Slurm stages](#11-slurm-stages-sbatch-srun-and-their-maps) and the
  protocol-option rejection list. Managed `slurm.sbatch` is restricted to the
  helper allocation allowlist described in
  [Manual options](#manual-options-rendering-rules); valid Slurm options
  outside it (for example `requeue`, `mail-type`, `chdir`) are configuration
  errors at load, preview and policy planning. The dictionary
  entries above (`ntasks-per-node`, `cpu-bind`, `gres`, `mem`, etc.) are
  representative; `partition`, `account`, `qos` and `time` belong to the queue
  profile and are rejected in v2 stages. This reference does not enumerate the
  Slurm manual options.
- **Pass-through vs. concrete default.** Most keys have no default: absent
  means the dataclass field takes its annotation default (e.g.
  `container_user = None`, `client_key = None`), which the loader records as
  unset. A few keys have concrete loader defaults (e.g.
  `host_key_check = "off"`, `connect_mode = "shared"`,
  `job_transport = "direct"`, `sharing = "unknown"`,
  `provision_timeout = 900.0`, `auto-deploy = True`). "No default" in the
  tables above always means the loader supplies nothing.

## 15. `tokens.toml` and `operator.token` (file-level semantics)

`tokens.toml` and `operator.token` are not renewed by the config loader; they
are companion files:

- `tokens.toml` sits by convention next to the entry config. Its `[tokens]`
  table (or the raw table if the wrapper is absent) is read at load time and
  entries are normalized as described in [Files and token resolution](#2-files-and-token-resolution). The file may hold plaintext or
  hashed entries; hashes are recommended for long-lived setups because a
  plaintext entry in the file is only less exposed than one in `config.toml`,
  not zero.
- `operator.token` is written with mode 0600 by
`computeMCP-gateway --bootstrap`.
  `computeMCP-gatewayctl` reads it (precedence: `--token` flag →
  `operator.token` file → `COMPUTEMCP_TOKEN` env → plaintext in tokens file)
  so an operator on the gateway host does not need to export a token.

## 16. CLI arguments

The CLI surface is separate from the TOML config: a CLI flag either overrides
a specific config value or blocks the whole request.

### `computeMCP-gateway`

| Flag | Required / optional | Default | Meaning |
|---|---|---|---|
| `--config PATH` | optional | default config path (see [Configuration files](#1-configuration-files)) | Path to `config.toml`. |
| `--state-dir PATH` | optional | `COMPUTEMCP_STATE_DIR`, else `<config-dir>/state`; startup fails if none exists | Durable job state root for job records. There is no temporary fallback. It is local to the gateway; the cluster keeps job state under `<storage-root>/<target>/state/jobs/<job_id>/`. |
| `--listen HOST` | optional | from `server.listen` | Override `server.listen` after load. |
| `--port PORT` | optional | from `server.port` | Override `server.port` after load. |
| `--transport {tunnel,direct}` | optional | per-target inference | Force the transport kind for all targets after load; forces `tunnel` into a target with no `ssh_targets` by setting the target name as the single route entry. |
| `--token-file PATH` | optional | from `[auth] token_file` | Override `[auth] token_file` after load. |
| `--no-console` | optional | false | Run headless. Headless is also implied when stdin is not a TTY. |
| `--generate-tokens [OUT]` | optional (arg optional; defaults to the default token path) | - | Validate the full v2 config/include graph with temporary placeholder tokens before minting, generate `sha256:` hashes for every configured client (including included files), write them to OUT (or the default token path) atomically under `<token>.lock`, creating it with mode 0600 and preserving the mode of an existing file, print the plaintext tokens once, and exit without binding. |
| `--bootstrap` | optional | false | Run the setup wizard (short basic path; config v2 Slurm targets ask one canonical queue, queue-local environment and resource pool), default interactive enrollment (`[server] allow_enrollment`) to yes, write the config with every unset optional key commented with a short docs hint and concrete commented advanced examples, optionally add a target, print the shorthand `--access-target` approval command, and exit. Malformed answer files/values or aborted prompts exit 2. |
| `--config-version VERSION` | optional | `2` | With `--bootstrap`, the config schema version to write. Only `2` is accepted (`choices=(2,)`); any other value is rejected by argparse (exit 2), and the setup writer also rejects versions other than 2. |
| `--config-dir DIR` | optional | directory of `--config` | Location to write into when `--bootstrap` runs. |
| `--force` | optional | false | `--bootstrap`: overwrite an existing configuration. A failed run restores any pre-existing config, token, `operator.token` and target include file contents/modes and removes only files created by that run. |
| `--non-interactive` | optional | false | `--bootstrap`: run deterministically from `COMPUTEMCP_SETUP_ANSWERS=/path/to/answers.{json,toml}`. Without a terminal or answers source, fail with a clear error instead of prompting. |
| `--log-level LEVEL` | optional | `INFO` | Logging level. |
| `--version` | optional | - | Print version and exit. |

### `computeMCP-gatewayctl`

Global flags (before the subcommand) plus one subcommand:

Global flags:

| Flag | Required / optional | Default | Meaning |
|---|---|---|---|
| `--config PATH` | optional | default config path | Path to `config.toml` (used to read targets and clients). |
| `--token-file PATH` | optional | from `[auth] token_file` | Override `[auth] token_file`. |
| `--gateway URL` | optional | from env or `http://host:port` | Gateway base URL. `--gateway` wins over `COMPUTEMCP_GATEWAY` env which wins over the host/port pair. |
| `--token TOKEN` | optional | operator default (see [tokens.toml and operator.token](#15-tokenstoml-and-operatortoken-file-level-semantics)) | Operator bearer token for admin operations. Precendence: `--token` → `operator.token` file → `COMPUTEMCP_TOKEN` env → plaintext in tokens file. |
| `--client NAME` | optional | `"admin"` | Client id whose token to use for the `--token` fallback chain. |
| `--json` | optional | false | Print raw JSON instead of human output. |
| `--timeout SECONDS` | optional | derived | Global HTTP timeout. Subcommand-level `--timeout` (if set) overrides this. |
| `--add-target` | optional | false | Interactively write `systems/<name>.toml` with the new target, append its include entry to the entry config (never append a target block to the entry itself), synthesize and append a default `[resource_pools.<name>]` block to the entry when the chosen pool does not exist and the config has no pools, validate the include graph, and exit. No running gateway required. |
| `--minimal` | optional (requires `--add-target` or `target-add`) | false | With target addition, create an inspection-only target: tunnel route, fixed inspection bundle with explicit `deploy-dir`, active `slurm.inspect`, resource pool and discovery-only stub queue(s). No container/image, runnable queue, environment, node/allocation/stage policy or client grant is written. |

Subcommands: `target-add` (local target addition; accepts `--minimal`),
`status`, `targets`, `clients`, `sessions`, `reload`,
`enrollments`, `approve <request_id>`, `deny <request_id>`,
`data-requests`, `data-request <request_id>`,
`data-approve <request_id>`, `data-request-cancel <request_id>`,
`data-deny <request_id>`, `data-revoke <grant_id>`, `data-grant <target>`,
`data-grants`,
`client <name>`, `target-connect <target>`, `target-refresh <target>`,
`target-stop <target>`, `target-disable <target>`, `target-enable <target>`,
`target-open <target>`, `target-shared <target>`,
`target-sbatch <target>`, `slurm-inspect <target> <operation>`,
`target-draft <source>`, `target-sbatch-test <target>`,
`job-list [--target T]`, `job-status <job_id>`, `job-wait <job_id>`,
`job-stop <job_id>`, `job-release <job_id>`, `job-diagnose <job_id>`,
`draft-export <draft_id>`,
`installer-preview`/`installer-apply` (local operator commands),
`client-connect <name> [target]`, `client-refresh <name> [target]`,
`client-stop <name> [target]`, `client-kill <name>` (closes every live session of the client; no target selector),
`client-revoke --fingerprint <token fp> <name>`. The subcommand is
optional at parse time; `main` errors if neither a command nor `--add-target`
is given. The new managed commands and their flags are documented in section 23
and [slurm-managed-queues.md](slurm-managed-queues.md#71-computemcp-gatewayctl).

Data-directory commands use the same global flags: `--client` selects the
caller's credentials (root flag, before the subcommand), `--for-client` is the
list filter for the data entity's client, and `--json` must precede the
subcommand. `data-requests` defaults to `pending` and accepts `--status all`,
`--target`, `--for-client`/`--client-regex`, `--path`/`--path-regex`,
`--approved-by`, `--cursor` and `--limit` (default 50, range 1..200);
`data-grants` defaults to `active` and accepts the same filters with
`active`/`revoked`/`all`. Exact and regex variants of the same field are
mutually exclusive; different filters combine with AND; empty, oversized or
uncompilable regexes are rejected locally with structured `invalid_regex` exit
2; nested-quantifier/backreference/control-character expressions are rejected
by the gateway as `invalid_regex` (HTTP 400, CLI exit 1). `data-approve` accepts
mutually exclusive `--read-only`/`--read-write` (omitting both inherits the
request), optional `--path`, `--mount-at`, `--label`, `--reason`;
`data-grant TARGET` requires `--for-client`, `--path` and exactly one of
`--read-only`/`--read-write`; `data-request-cancel`/`data-deny`/`data-revoke`
accept an exact ID and optional `--reason` (no regex or bulk mutation).
`--path` without `--mount-at` on approval makes the corrected source path the
destination. When the approved source directory is missing, approval validates
destination/mount selection and request state before calling
`DATA_CREATE_SOURCE`, so deterministic approval rejection (for example
protected mount-at or label/identity/bind conflict) leaves the target
filesystem unchanged; same-request decisions are serialized in the gateway.
Pending-request approval creates that single-level directory on the target over
the already-open route as the route account through `DATA_CREATE_SOURCE` only
for a path reported missing by `DATA_PROBE`, after pre-validating the canonical
parent-derived candidate against protected paths, then re-probes and approves
normally; the parent must already exist and be writable/searchable, creation is
`mkdir` mode `0755` masked by umask with no recursive parents, an existing
directory (including a symlink resolving to one) follows normal existing-source
approval, an existing file or other non-directory returns
`data_source_not_directory`, and a dangling symlink is never created
(`data_source_missing`). `DATA_CREATE_SOURCE` itself refuses any existing
target (file, directory or symlink) with `data_source_changed`.
Approval never changes host permissions and never creates for proactive
`data-grant`, repeat-approval retries or read-only `DATA_PROBE`. Job
submission/startup and activation preflight also recreate a missing single-level
source when the active grant is `rw` and helper capability
`data_source_create_v1` is present (audited, same parent/protected/capability
checks); missing `ro` sources or unsupported creation fail closed with a clear
error and activation failures drive the managed job to terminal failed with a
diagnostic. Missing-source approval and authorized pre-use creation require
helper capability `data_source_create_v1`;
old helpers fail closed with `data_capability_missing` or an unsupported
capability error and require redeploy. Pending listings print a suggested
`data-approve ID` command. There are no new TOML keys for data grants: grants
and requests live in the gateway state root under `<state-root>/data/`, and
helper capabilities `data_mounts_v1` and `data_source_create_v1` gate
application. Deploy the gateway before bundle revision 8 because an old
gateway rejects the unknown `test_only_placement_verify_v1` manifest key
fail-closed, while a new gateway rejects an old manifest through the parser v8
and `inspect_kinds` contract mismatch for typed operations.

`target-connect` and `target-open` accept:

- `--2fa`: prompt on the terminal for the route-login second factor
  (password/OTP or encrypted-key passphrase) for `interactive_auth` targets.
  Input is hidden and the token is accepted only as SSH route-login
  authentication (never a listener-side or per-channel protocol); a failed,
  missing, expired or replayed factor opens no listener, forward, channel or
  provisioning. The token is not accepted on the command line. A dry-run never
  prompts. These two commands establish the connection. `target-refresh`,
  `target-shared`, and `target-sbatch` have no `--2fa`: `target-shared` and
  `target-sbatch` run only on an existing live connection. `target-refresh`
  normally reuses a live connection but may redial a reloaded target after a
  route/config change or stale tunnel when it needs no interactive factor; when
  it needs one, refresh refuses. Use `target-open` or `target-connect` first
  when there is no live connection and refresh cannot redial.

`target-connect`, `target-open`, `target-refresh`, `target-shared`, and
`target-sbatch` also accept:

- `--set KEY=VALUE` (repeatable): allocation overrides. Accepted keys are
  `nodes`, `gpus-per-node`, `cpus-per-node`, `mem-per-node`, `mode`, plus the
  private placement filters `constraint`, `exclude` and `nodelist` (available
  by default; restrictable or deniable per queue via `placement.mode` or an
  empty list; queue `job_test` accepts them under queue policy while drafts and
  persisted revisions reject them; see `docs/config-v2.md`).
  `target-open` accepts the flag for symmetry but never allocates, so it
  ignores it.
- `--timeout SECONDS`: per-request timeout override. For connect/refresh/open
  the default is the target's `provision_timeout` plus a 60 s margin. For
  `job-wait` the timeout is finite in 0..86400 seconds, defaults to 30 s, and a
  subcommand `--timeout` overrides the global `--timeout`; a timeout leaves the
  job intact.
- `--dry-run`: preview the allocation without connecting, opening the route,
  starting a shared job, or submitting a private job.

`target-shared` also accepts `--environment ENVIRONMENT` for config v2
canonical targets (the fixed shared queue/default environment is pinned; a
different environment, overrides, root/home changes or downgrade are rejected),
`--root-mode {fakeroot,clean}`, `--clean-home PATH` and repeatable
`--data-handle HANDLE` (explicit normalized sorted selection, at most 32
unique `data_...` handles; omitted/empty selects no data mounts). A shared job
always mounts the shared home, so `--clean-home` changes the recorded request,
not the shared-home mount. Nonempty shared data selection requires compatible
grants for every eligible non-admin shared-use client and exactly matching
mounts on reuse; conflicts never replace the running shared job.
`target-shared` requires an already open route (`target-open` first) and never
opens a connection.

`target-sbatch` also accepts `--queue QUEUE`, `--environment ENVIRONMENT` and
`--walltime HH:MM:SS` for config v2 queues and queue-local environments,
`--root-mode {fakeroot,clean}`, `--clean-home PATH`, repeatable
`--data-handle HANDLE` (explicit normalized sorted selection, at most 32
unique `data_...` handles; omitted/empty selects no data mounts; included in
submission idempotency so the same request id with different mounts conflicts),
and `--request-id ID` (an idempotency key; reusing it with different settings
is rejected). It requires
an already open route (`target-open` first) and never opens a connection.
On a canonical config v2 target, managed submission also requires the target's
`[bundle]` and `[container]` `storage-root`. The gateway checks for an open
route first, so a disconnected target fails closed with `route_closed`
(HTTP 409) before capability checks or any submission; once the route is open,
deployed-manifest capability checks read that manifest over the live route and
fail closed before submission. `--dry-run` calls only the preview route. A config v2 locked-preset
alias is passed as the existing `target` positional argument on private
preview/submit (there is no `--preset` flag); aliases are denied on shared,
test, inspection, draft, connect/open/refresh/stop and admin commands. Other
v2-aware selectors: `target-sbatch-test --environment`,
`target-draft --environment`, `slurm-inspect --environment` and
`job-diagnose --environment` (schema-3/schema-4 records remain readable and
the current reader also matches schema 5/6/7; schema-4 alias diagnosis requires
current direct visibility or an active preset grant, and revoked/no-grant
callers receive the hidden 404). The `job-wait` timeout is
finite 0..86400 seconds (default 30; subcommand overrides global).

`job-release` is an admin/operator-only command for a proven-unsent or
confirmed-absent stuck job without a scheduler id, and for a terminal
pending-activation-cancel record with retained charge:
`job-release <job_id> --reason TEXT [--confirm-absent] [--scheduler-evidence TEXT]`.
Both `--confirm-absent` and bounded `--scheduler-evidence` are required for a
non-unsent `submission_unknown` record and for a pending-cancel terminal record
unless a fresh terminal scheduler observation proves absence. The command
refuses live scheduler ids, runs a fresh binding check and persists the
operator/reason/evidence in the job and terminal payload plus audit log. The
HTTP route is `POST /v1/jobs/{job_id}/release`.

`approve` requires an explicit access tree and accepts `--access-json JSON`
(alias `--access`) for complex trees, shorthand `--access-target TARGET` or
comma-separated `TARGET,TARGET` (defaults: `max-jobs=1`, no queues or
environments), or `--access-target TARGET=max-jobs=N,shared-create=BOOL`,
`--access-environment TARGET:QUEUE:ENV`,
`--access-queue-max-jobs TARGET:QUEUE=N`,
`--access-queue-test TARGET:QUEUE=BOOL`,
`--access-queue-associations TARGET:QUEUE=BOOL`,
`--access-queue-shared-use TARGET:QUEUE=BOOL`, and
`--access-environment-limit TARGET:ENV=N`, plus optional
`--resource-limit POOL:KEY=VALUE`. `--access-json` cannot be mixed with other
access flags; `--job-limit` and v1 grant flags are removed. A bare
`approve <request_id>` without an access tree (or `--resource-limit` without
access flags) fails locally with structured JSON on stderr and exit 2,
including an example command, before any HTTP request is sent; the gateway
HTTP 400 remains authoritative for direct API callers. The gateway writes
the access tree into `[clients.<id>.access.*]` / `resource_limits`, reloads,
and returns the applied grants. Approval, enrollment and client-append writers
validate pool names as literal identifiers, accept only the five resource
dimensions, normalize `max-total-memory` memory strings to whole-MiB integers,
reject unknown dimensions, non-literal pool names, pool-maximum overruns and
out-of-range counts. A value of `0` disables private submissions at that scope.
Grants are never widened by token rotation or reload. A concurrent claim or
approval of the same request returns 409 `EnrollmentBusy`; the `enrollments`
command lists only live PENDING/APPROVED requests with STATUS (terminal
DENIED/CONSUMED/EXPIRED history is not listed and is retained only for
requester polling of `GET /v1/enroll/{request}`) and prints two suggested
commands for each pending request from its
target names: shorthand `--access-target TARGET[,TARGET...]` (or the `'<target>'`
placeholder when none or `*`) and explicit defaults repeating
`--access-target TARGET=max-jobs=1` per target. The console `approve` prints the
same suggestions and does not grant access itself.

The interactive gateway console offers `open`, `shared`, `sbatch`,
`jobs [target]`, `job <job-id>`, `job-cancel <job-id>`, `enrollments`,
`approve [<request-id>]` and `deny <request-id>`; `enrollments` and `approve`
print a concrete suggested CLI command.

### `computeMCP-handshake`

| Flag | Required / optional | Default | Meaning |
|---|---|---|---|
| `client_id` (positional) | required | - | Project/client id to enroll, e.g. `myTaskName`. |
| `--gateway URL` | optional | none | Gateway base URL; overrides env / host / port. |
| `--host HOST` | optional | `host.containers.internal` | Gateway host (used when `--gateway` is unset). |
| `--port PORT` | optional | `2222` | Gateway port (used when `--gateway` is unset). |
| `--system LIST` | optional | none (empty ACL) | Comma-separated target allow-list, e.g. `myTargetHost`; set `--system myTargetHost,secondTarget` for two targets. Omit for an empty ACL; `*` inside the list means all targets. |
| `--label TEXT` | optional | none | Human-readable label for this client. |
| `--bashrc PATH` | optional | `~/.bashrc` | Shell file to update with the exports. |
| `--env-file PATH` | optional | none | Write exports to this file and source it from `--bashrc` (keeps the token out of `~/.bashrc`). |
| `--no-write` | optional | false | Do not touch any file; print the snippet only. |
| `--timeout SECONDS` | optional | `900.0` | Seconds to wait for operator approval. The runtime wait is clamped to the gateway enrollment expiry (`expires_at`) when that is earlier, with a one-line warning on stderr. |
| `--poll-interval SECONDS` | optional | `3.0` | Poll interval for approval status. |
| `--json` | optional | false | Machine-readable result on stdout. |

Exit codes: `0` approved, `1` error/timeout/unexpected status, `2` denied by
the operator, `3` request expired (`expires_at` passed or gateway reported
`expired`; re-run `computeMCP-handshake`), `4` request consumed (token already
collected; re-run `computeMCP-handshake`).

### `computeMCP-mcp`

No CLI arguments. `main()` reads only the runtime environment
(`COMPUTEMCP_GATEWAY` and `COMPUTEMCP_TOKEN`); missing either is a hard
error with a message pointing to the handshake flow.

The managed Slurm MCP tools (`computeMCP_slurm`, `computeMCP_job_preview`,
`computeMCP_target_draft`, `computeMCP_job_test`, `computeMCP_job_diagnose`,
`computeMCP_job_logs` with optional `offset`/`limit` paging,
`computeMCP_job_artifacts` and `computeMCP_job_artifact_download`)
and the additive `queue`/`walltime` options on `computeMCP_job_start` are
documented in section 23 and
[slurm-managed-queues.md](slurm-managed-queues.md#72-mcp-tools). Config v2 adds
an optional `environment` parameter to `computeMCP_job_start`,
`computeMCP_job_preview`, `computeMCP_slurm`, `computeMCP_target_draft`,
`computeMCP_job_test` (queue form) and `computeMCP_job_diagnose`; the closed
schemas reject unknown fields including `preset` before any HTTP call. A locked
preset alias is passed in the existing `target` parameter for private preview
or start; full alias fields (`selector`, `physical_target`, `preset`,
`preset_locks`, binding/lock digests, `budgets`/`preset_slots`) and lock errors
(`preset_locked` 422 with path/reason, `preset_quota_exceeded` 409) pass through
additively. No MCP `preset` argument or native Slurm command is added. Locked
presets, queue limits and native access are summarized in section 24 and fully
specified in [config-v2.md](config-v2.md).

### `computeMCP-slurm`

Read-only shim over the same authenticated gateway route; see
[slurm-managed-queues.md](slurm-managed-queues.md#74-computemcp-slurm-read-only-shim)
for the full contract.

| Flag / view | Meaning |
|---|---|
| `--target TARGET` | Required target name; may precede or follow the view. |
| `sinfo [--queue Q] [--environment ENV]` | Maps to the `partitions` inspection operation. |
| `squeue [--queue Q] [--environment ENV]` | Maps to the `jobs` inspection operation. |
| `sacct -j/--job-id JOB_ID [--environment ENV]` | Maps to the `accounting` inspection operation for one owned managed job. |
| `--cursor CURSOR` | Opaque cursor from a previous page. |
| `--json` | Print the sanitized inspection page JSON instead of a local table. |

Gateway URL and token come only from `COMPUTEMCP_GATEWAY` and
`COMPUTEMCP_TOKEN`. Native `sbatch`, `srun`, `salloc`, `scancel`, `scontrol`
and `sacctmgr` are rejected with exit 2 before parser, network or shell work;
there is no arbitrary format string, shell, environment forwarding or native
binary fallback.

## 17. Environment variables

| Variable | Set by | Read by | Meaning and emission condition |
|---|---|---|---|
| `XDG_CONFIG_HOME` | operator | gateway config loader, `computeMCP-gatewayctl`, `computeMCP-vault-signer` | Base directory for the default `config.toml`, `tokens.toml`, and `operator.token` paths. When unset, `~/.config` is used. No fallback beyond that. |
| `COMPUTEMCP_GATEWAY` | operator (per project) or generated by handshake / MCP | `computeMCP-gatewayctl`, `computeMCP-handshake`, `computeMCP-mcp`, `computeMCP-slurm` | Gateway base URL. For `gatewayctl`: `--gateway` flag wins, then this env, then `http://host:port`. For `handshake`: `--gateway` flag wins, then this env, then `http://host:port`. For `mcp`: required; its absence is a hard error. For `computeMCP-slurm`: environment only with no flag override, and required together with `COMPUTEMCP_TOKEN` (`configuration_missing`, exit 1 when either is unset). |
| `COMPUTEMCP_TOKEN` | operator (per project) or generated by handshake / MCP | `computeMCP-gatewayctl`, `computeMCP-mcp`, `computeMCP-slurm` | Bearer token. For `gatewayctl`: `--token` flag wins, then `operator.token` file, then env, then the plaintext in tokens file (by the `--client` id). For `mcp`: required; its absence is a hard error. For `computeMCP-slurm`: environment only with no flag override, and required together with `COMPUTEMCP_GATEWAY` (`configuration_missing`, exit 1 when either is unset). |
| `COMPUTEMCP_SSH_USER` | operator (exported on the gateway host) | gateway dial path | Alternate login account inside the container when `container_user` is not set in the target (system/global resolution). For canonical config v2 managed jobs, the frozen deployment-identity `container_user` and pin drive the per-job dial and never fall back to this global default. Emits into the provisioner contract (see below) only when a container or bundle block is present. |
| `COMPUTEMCP_STATE_DIR` | operator (exported on the gateway host) | gateway job registry, `computeMCP-gatewayctl draft-export` (local) | Durable job state root. Resolution order: `--state-dir`, this variable, then `<config-dir>/state`. There is no temporary fallback; without one of the three the gateway fails at startup with `no durable job state root`. Job records live under `<state_root>/jobs/<job_id>/`. The root is local to the gateway; the cluster keeps its job state under `<storage-root>/<target>/state/jobs/<job_id>/`. |
| `COMPUTEMCP_SETUP_ANSWERS` | operator | setup wizard | Path to an ordered JSON or TOML answers file for deterministic non-interactive `--bootstrap --non-interactive` runs (bare JSON array or object with `answers` array; booleans become `y`/`n`). |
| `COMPUTEMCP_LOCK_WAIT_SECONDS` | operator | setup/add-target config writers | Bounded wait in seconds for shared `<file>.lock` acquisition (default 10 s; non-negative finite number; invalid, negative or non-finite values fail closed before writes). The entry config lock is held across the transaction (canonical path order, reentrant); bootstrap then takes token/operator-token and target include locks, while add-target takes the target include lock. |
| `COMPUTEMCP_SLURM_TOOLS_DIR` | operator (gateway process environment) | gateway transport, mux and typed Slurm helper | One trusted absolute directory whose scheduler tools (`sbatch`, `squeue`, `sacct`, `sacctmgr`, `scancel`, `srun`) are prepended to the helper/scheduler `PATH` before site directories and `/usr/local/bin:/usr/bin:/bin`. Every component from `/` to the final entry must be a real directory owned by the helper account or root with no symlinks and no group/world write bits (a root-owned sticky ancestor such as `/tmp` is allowed; the final entry never is); validation uses lstat plus an `O_NOFOLLOW|O_DIRECTORY` reopening walk and fstat recheck. Invalid, missing, symlinked, foreign-owned or writable paths fail closed (`tool_path_invalid`/unavailable). Environment-only, no TOML key. |
| `COMPUTEMCP_SLURM_PATH` | operator (gateway process environment) | gateway transport, mux and typed Slurm helper | Optional colon-separated absolute trusted site directories placed after `COMPUTEMCP_SLURM_TOOLS_DIR` and before the fixed system directories, deduplicated. Each entry follows the same final-and-all-ancestors validation as the tools directory (real directories, root or current user owner, no symlinks, no group/world write; root-owned sticky ancestor allowed, final entry never; `O_NOFOLLOW` reopen and fstat recheck); the mux/helper recheck immediately before launch and the gateway best-effort checks entries visible on its own host. Invalid or unsafe paths fail closed. The removed `COMPUTEMCP_SLURM_HELPER_PATH` alias is rejected fail-closed. Environment-only, no TOML key. |
| `COMPUTEMCP_SLURM_CONF` | operator (gateway process environment) | gateway transport, mux and typed Slurm helper | Optional absolute `slurm.conf` path exported to scheduler children as `SLURM_CONF`. Inherited `SLURM_CONF` and all other inherited `SLURM_*` variables stay stripped. Invalid paths fail closed. Environment-only, no TOML key. |

Note on managed Slurm helper environment wiring: these three variables are read
from the gateway process environment (for example via the systemd unit
environment) and wired into direct helper launches and the persistent mux
helper; there are no TOML fields. The helper composes scheduler `PATH` from
`COMPUTEMCP_SLURM_TOOLS_DIR`, then `COMPUTEMCP_SLURM_PATH`, then
`/usr/local/bin:/usr/bin:/bin` (deduplicated), derives `HOME` from the helper
account's `passwd` entry (never inherited), keeps `LANG`/`LC_ALL` as `C` and
`TZ=UTC`, and exports only the explicit `COMPUTEMCP_SLURM_CONF` value as
`SLURM_CONF`. The helper scripts append missing fixed system directories to `PATH`, and
`computemcp-job.sh` recovers a stripped `HOME` from the account database.

Note on `COMPUTEMCP_SSH_USER`: it is both an operator-side env variable (read
by the gateway when resolving `container_user`) **and** a value emitted by the
gateway into the provisioner contract (see next section) when a container or
bundle is present. The two directions use the same resolution
(`container_login_user`).

## 18. Gateway to provisioner contract

When a target has an allocation-configured plan (`node`, `allocation`, or
`slurm` block, or a `--set` override), or a container/bundle block, the
gateway builds a contract of `COMPUTEMCP_*` variables and emits them as
shell-quoted `export NAME='value';` statements prepended to `provision_command`
(or to the bundle provisioner's entry script). When that contract is built, an
explicit `provision_command` receives `COMPUTEMCP_SYSTEM` and the applicable
container/plan exports; its argv is executed verbatim with no positional
target-name argument. A bare manual target with only `provision_command` and
none of those blocks receives no `COMPUTEMCP_*` exports.

The whole contract is built only when `_env_configured(target)` is true -
i.e. any of `[node]`, `[allocation]`, `[slurm]`, `[container]`, `[bundle]` is
present - or when connect-time `--set` overrides are supplied. On the
close/connect-recovery path the gateway falls back to a minimal
`{COMPUTEMCP_SYSTEM}` + container fields when the plan cannot be resolved.

Every contract value containing a NUL or carriage return is rejected with an
error before the provision command is started.

The contract, with the condition under which each variable is emitted:

| Variable | Value / when emitted |
|---|---|
| `COMPUTEMCP_SBATCH_ARGS` | One rendered argv per newline, no trailing newline. Empty string = empty sbatch stage. Emitted on every plan path. |
| `COMPUTEMCP_SRUN_ARGS` | Same, for the srun stage. |
| `COMPUTEMCP_NODES` | `str(plan.nodes)`. Always concrete. |
| `COMPUTEMCP_MAX_NODES` | Provisioner node ceiling as decimal string (at most 100000): canonical v2 effective queue bound `min(limits.nodes, allocation.max-nodes)` (or `limits.nodes` when `allocation.max-nodes` unset), otherwise explicit `allocation.max-nodes` or `1` when unset. Always concrete; the provisioning helper and typed SUBMIT reject a node count above it. Plan validation without any max-nodes bound still retains the absolute 100000 ceiling. |
| `COMPUTEMCP_CPUS_PER_NODE` | Plan value as decimal string, or `""` when the plan has no value. |
| `COMPUTEMCP_GPUS_PER_NODE` | Plan value as decimal string, or `""` when the plan has no value. |
| `COMPUTEMCP_MEMORY_PER_NODE_MIB` | Plan value as decimal string, or `""` when the plan has no value. |
| `COMPUTEMCP_EXCLUSIVE` | `"true"` / `"false"`. Always concrete. |
| `COMPUTEMCP_MODE` | `plan.mode`. Always concrete. |
| `COMPUTEMCP_SYSTEM` | `target.name`. Always emitted. |
| `COMPUTEMCP_CONTAINER_RUNTIME` | `container.runtime` value, or `""` when no container block. Emitted whenever the contract is built. |
| `COMPUTEMCP_STORAGE_ROOT` | `container.storage_root`, or `""`. |
| `COMPUTEMCP_IMAGE` | `container.image`, or `""`. |
| `COMPUTEMCP_GPU_VENDORS` | `container.gpus` joined by `,`, or `""`. |
| `COMPUTEMCP_HOST_HOME` | `container.host_home`, or `""`. |
| `COMPUTEMCP_SANDBOX` | `"true"` iff a container exists and `sandbox` is true; else `"false"`. |
| `COMPUTEMCP_CONTAINER_CPUS` | `container.cpus`; `0` for no limit, `""` when not set or on a Slurm target. An empty value sends no `--cpus` cap. |
| `COMPUTEMCP_CONTAINER_MEMORY_MIB` | `container.memory` in MiB; `0` for no limit, `""` when not set or on a Slurm target. |
| `COMPUTEMCP_CONTAINER_SHM_SIZE_MIB` | `container.shm-size` in MiB. Emitted **only** when set. |
| `COMPUTEMCP_CONTAINER_MEMORY_SWAP_MIB` | `container.memory-swap` in MiB. Emitted **only** when set. |
| `COMPUTEMCP_CONTAINER_OOM_SCORE_ADJ` | `container.oom-score-adj`. Emitted **only** when set. |
| `COMPUTEMCP_BUILD_LOCATION` | `container.build_location` (normalised: `login`/`compute`), or `"login"`. |
| `COMPUTEMCP_SSH_USER` | `container_login_user(target)` - the resolved container dial account. Emitted **only** when a container or bundle block is present. |
| `COMPUTEMCP_SSH_PUBLIC_KEY` | Public key from `client_public_key`, derived from `client_key`, or accepted by the login of an agent-only target. Emitted **only** when a bundle block is present **and** the public key is non-empty. |
| `COMPUTEMCP_PROVISION_ENV` | `bundle.provision_env` lines joined by newline. Emitted **only** when a bundle block is present. An empty tuple yields `""`. |

### Job stage environment

Data-mount feature settings are per-job protected settings, not ambient
operator environment variables: when the deployed helper advertises capability
`data_mounts_v1`, the gateway may include `COMPUTEMCP_DEPLOYMENT_GENERATION`
(non-negative decimal deployment generation) and
`COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` (default 600 s, range 1..3600 s) in the
job settings; the helper validates and rejects invalid values. The typed
helper operation `DATA_PROBE` observes a directory on the route node without
shell interpolation and remains read-only; its missing-directory records add
`parent_canonical_path`, `parent_exists`, `parent_is_directory` and
`parent_writable` on the route. `DATA_CREATE_SOURCE` creates one missing
single-level source directory for pending data-request approval or authorized
`rw` pre-use recovery before job mount under the canonical `expected_parent` as
the route account and only after the gateway pre-validates the canonical
candidate against protected paths; pre-use recovery is restricted to an active
`rw` grant with `data_source_create_v1` and is audited. Only a path
reported missing by `DATA_PROBE` is created; an existing directory (including a
symlink resolving to one) follows normal existing-source approval, an existing
file or other non-directory returns `data_source_not_directory`, and a dangling
symlink is never created (`data_source_missing`). The operation itself refuses
any existing target (file, directory or symlink) with `data_source_changed`; it
fails closed on missing/non-directory/unwritable parents, canonical-parent
mismatch, protected candidates, mkdir failure or missing
`data_source_create_v1`. Approval validates destination/mount selection and
request state before calling `DATA_CREATE_SOURCE`, so deterministic approval
rejection (for example protected mount-at or label/identity/bind conflict)
leaves the target filesystem unchanged; same-request decisions are serialized
in the gateway. `DATA_ACTIVATE` writes the one-use activation
decision file (`data-activation-decision.json`, mode 0600) into the protected
job state directory. Typed `OBSERVE` with `include_data_activation=true` returns the well-formed
compute-node `data_activation_request` object when present and omits/flags a
malformed request fail closed. The compute-node batch script exports the
validated plan path as `COMPUTEMCP_DATA_PLAN_FILE` to the runtime dispatcher. Older helpers reject
unknown operations/settings keys, so the gateway sends data payloads and these
keys only after capability negotiation. No TOML configuration keys control
data grants or mounts; grants remain gateway state and explicit per-job
`data_handles` input.

For a durable multi-job target, the bundle stage adapter adds these values to
the same `COMPUTEMCP_*` environment for each job. They are per job and are not
target-level settings.

| Variable | Value |
|---|---|
| `COMPUTEMCP_JOB_ID` | The computeMCP job id, for example `job-<32 hex>`. |
| `COMPUTEMCP_JOB_KIND` | `shared` or `private`. |
| `COMPUTEMCP_CLIENT_ID` | The owner client id for a private job; `""` for the shared job. |
| `COMPUTEMCP_ROOT_MODE` | The effective `fakeroot` or `clean` mode. A job value wins over `target.root_mode`. |
| `COMPUTEMCP_CLEAN_HOME` | The resolved home path relative to the client's private home; `""` for a shared job or an unset clean home. |
| `COMPUTEMCP_HOME_BASE` | For a managed config v2 queue-local environment, the resolved environment home base: `<home_base>/<target>/queues/<queue>/environments/<environment>` when set, otherwise the derived sibling `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>` (config load rejects bare `/`, `$HOME` and `~` storage roots; the policy fallback also rejects root `/` without an explicit `home_base`). For a non-managed provisioner contract, `target.home_base` or `""` (a direct/non-Slurm `$HOME`/`~` prefix is expanded by the shell helpers on the target host); direct v2 helper invocation without the value derives `<storage-root>-homes/<deployment_id>`. |

There is no `COMPUTEMCP_JOB_NAME_TOKEN` environment variable. The non-secret
job-name token is derived from `COMPUTEMCP_JOB_ID` and embedded in the
canonical `--job-name` by the typed helper; the shell helper also persists it
as `state/job_name_token` before `sbatch` for crash-window recovery.

On a config v2 queue-local environment, the gateway also resolves and exports
the frozen deployment identity: `COMPUTEMCP_QUEUE`, `COMPUTEMCP_ENVIRONMENT`,
`COMPUTEMCP_DEPLOYMENT_ID`, `COMPUTEMCP_RECIPE_BUILD_REVISION`,
`COMPUTEMCP_ENVIRONMENT_DIR`, `COMPUTEMCP_IMAGE_DIR`, `COMPUTEMCP_SANDBOX_DIR`
(template), `COMPUTEMCP_WRITABLE_SANDBOX_DIR` (selected private/shared copy),
`COMPUTEMCP_HOME_BASE` (resolved once), `COMPUTEMCP_SSH_USER` (resolved
container account), `COMPUTEMCP_ROOT_MODE`, `COMPUTEMCP_CLEAN_IMAGE`,
`COMPUTEMCP_IMAGE_DIGEST`, `COMPUTEMCP_ARCHITECTURE`,
`COMPUTEMCP_BUILD_REVISION`, `COMPUTEMCP_BUILD_SETUP_DIGEST`,
`COMPUTEMCP_BUILD_HELPER_REVISION`, `COMPUTEMCP_PROVISION_ENV` (login hooks,
applied once at helper startup before Slurm/prerequisite detection and for
`attach`/`shell`) and `COMPUTEMCP_COMPUTE_PROVISION_ENV` (compute hooks;
multi-line allowed).
These values are protected infrastructure details and are never returned raw
to agents; previews blank protected paths/hooks. The three build keys must be
present together for manifest v2 builds; mixed or partial sets fail closed; see
[config-v2.md](config-v2.md#25-build-manifest-v2-and-image-generations).
Multi-node results add the additive `multi_node_scope` notice: the allocation
reserves N nodes while the container and relay launch on the first allocated
node only (per-node container steps and system MPI are deferred). See
[config-v2.md](config-v2.md#5-deployment-identity-root-modes-and-homes) and
[provisioning.md](provisioning.md#5-config-v2-deployment-identity-and-isolation).

The bundle keeps the job's state under
`<storage-root>/<target>/state/jobs/<job_id>/` on the cluster, which it
derives from `COMPUTEMCP_STORAGE_ROOT`, `COMPUTEMCP_SYSTEM` and
`COMPUTEMCP_JOB_ID`. The old `remote_state = "gateway"` layout is rejected. The
operator-facing `COMPUTEMCP_STATE_DIR` in section 17 is the gateway's state
root.

Out of the gateway → provisioner contract (managed by the bundle, not the
gateway, and listed here only to separate responsibilities):
`COMPUTEMCP_CONTAINER_PORT`, `COMPUTEMCP_SSH_WAIT_SECONDS`,
`COMPUTEMCP_FORWARD_PORT`. The helper also derives missing
`COMPUTEMCP_STATE_DIR` as `<storage-root>/<system>/state` and missing
`COMPUTEMCP_SANDBOX_DIR` as `<storage-root>/<system>/sandbox`
(`<system-dir>/sandbox`) on the direct/non-Slurm container path and env-less
stop/status fallbacks. The runtime provision/container helpers validate an
explicit `COMPUTEMCP_STATE_DIR` and the effective state directory against
homes, `home_base`, `host_home`, deploy, environment, image and writable paths
and reject a state directory containing the storage root (state may live under
the storage root). Config v2 is the only schema; on config v2 managed
targets the gateway exports `COMPUTEMCP_SANDBOX_DIR` as the protected
generation template (`<image-dir>/sandbox`) and
`COMPUTEMCP_WRITABLE_SANDBOX_DIR` as the selected private/shared copy
(`<writable-root>/.../sandbox`), and helpers validate both paths without
treating the template as writable.

Additionally, SSH exec operations (the remote exec surface used by
`computeMCP_exec` / session write) inject per-call environment variables into
the remote shell as `export NAME=...;` statements. This is a separate
contract from the provision environment above and is out of scope for the
gateway configuration file.

## 19. Configuration vs CLI vs environment

| Concern | Decided by |
|---|---|
| Which targets exist, their route and dial parameters | `config.toml` (single source of truth) |
| Which clients may connect, which tokens they use | `config.toml` (`[clients.*]`) plus the tokens file, or inline `token`/`token_hash` |
| Server bind, ports, enrollment behavior | `config.toml` `[server]`; `--listen`/`--port` CLI flags after load |
| Transport mode override for all targets | `computeMCP-gateway --transport` |
| Allocation overrides | `computeMCP-gatewayctl --set` on `target-connect`/`target-refresh` (legacy/non-managed targets only) and typed overrides on `target-open` (ignored), `target-shared`, `target-sbatch`, `target-draft`, `target-sbatch-test` |
| Where a client/MCP finds the gateway and its token | `COMPUTEMCP_GATEWAY` and `COMPUTEMCP_TOKEN` env (or `--gateway` for `gatewayctl`/`handshake` and `--token` for `gatewayctl`; `handshake` never takes a token flag; `computeMCP-slurm` reads both env values only and requires both) |
| Base config dir | `XDG_CONFIG_HOME` env |
| Container login account dial fallback | `container_user` key in the target, else `COMPUTEMCP_SSH_USER` env, else `ubuntu` |
| Per-exec (non-provision) environment | `ssh_backend` exec-phase env, injected as shell exports |

Rule of thumb: if the gateway restarts with a different answer, the answer is
in `config.toml`. If only one project on the gateway host is different, the
answer is in that project's env. If the operator wanted a one-off preview, it
is in `--set` / `--dry-run`. Mixing purposes is allowed but not required:
there is always exactly one source of truth for the gateway's static
behavior (the config file) and exactly one source for per-run decisions
(`--set` / env / CLI).

## 20. Managed Slurm policy (config v2 only)

Managed Slurm policy is accepted only in a config v2 file (`config-version = 2`
in the entry file): queues, queue-local environments, presets, queue limits,
resource pools, inspection, discovery fields and accounting. There is no v1
schema and no migration tool: write a config v2 file fresh. The complete
schema, validation rules, examples and threat model are in
[config-v2.md](config-v2.md) and [slurm-managed-queues.md](slurm-managed-queues.md).
No config key exists for `prepared_sandbox`: it is a per-job private Apptainer
fakeroot request field (per-job settings key `COMPUTEMCP_PREPARED_SANDBOX`;
bundle manifest capability `prepared_sandbox_v1`).

| Config v2 area | Location |
|---|---|
| Physical cluster budgets | `[resource_pools.<name>]` with the eight required maxima `max-active-jobs`, `max-total-nodes`, `max-total-gpus` (0 allowed for CPU-only pools), `max-total-cpus`, `max-total-memory`, `max-submissions-per-minute`, `max-inspections-per-minute`, `max-tests-per-minute`, plus optional `.partitions.<partition>` caps (`max-active-jobs`, `max-total-nodes`, `max-total-gpus`, `max-total-cpus`, `max-total-memory`, each at most the pool maximum; `0` denies a dimension (`"0"` or `0` accepted for `max-total-memory`)). Full rules and example: [slurm-managed-queues.md §3.4](slurm-managed-queues.md#34-resource-pools). |
| Target scheduler defaults and inspection | `[targets.<name>.slurm]` `resource-pool`, `default-queue`, optional `shared-queue`, stage defaults and `inspect` (with `fields` for discovery fields and `accounting-lookback-seconds`). |
| Queues and queue-local environments | `[targets.<name>.queues.<alias>]` with partition, account/QoS or site defaults, `default-environment`, `default-time`, nested `[.limits]` (`nodes` and `time` mandatory; optional derived/pinned `gpus-per-node`, `cpus-per-node`, `mem-per-node`), optional `.node`, `.allocation`, `.stages`, `.placement`, `.provision-env`, `.test` and `.environments.<env>`. |
| Reusable recipes | `[targets.<name>.environments.<name>]` (image/gpus/sandbox/build/architecture/container_user/root mode/clean-image/image digest/build-revision only). |
| Locked presets | `[presets.<alias>]` definitions and `[clients.<id>.presets.<alias>]` grants with `max-jobs`. |
| Client grants and limits | `[clients.<id>.access.<target>]` and `.queues.<alias>` trees with optional `environment-limits`; `resource_limits.<pool>` stays on the client. |

Queue aliases and target names use `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`.
Partition, account, QoS, pool and cluster names are literal identifiers
(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`), never ranges, lists, patterns or
option fragments. Memory must convert exactly to whole MiB; time must convert
exactly to whole minutes and be bounded. Explicit administrator `admin = true`
authorizes admin routes and synthesizes full target/queue/environment and
private-job access across configured targets, bypassing client-level slot and
resource-limit ceilings while site/pool-level caps still apply.
Tiered accounting recovery uses `accounting-lookback-seconds` (default 86400);
the canonical JobName needs no site accounting store flag, and operators run a
`TZ=UTC`/zone-less `sacct` canary before enabling binding recovery.
Canonical v2 Slurm targets with runnable queues require both
`[targets.<name>.bundle]` and `[targets.<name>.container]`;
`container.storage-root` and `home_base` must be absolute safe paths validated
at load (at most 1024 characters, no `.`/`..`/`//`, control or disallowed
characters, or `$HOME`/`~`; the loader normalizes one trailing slash, while the
setup wizard rejects a trailing slash). Direct/non-Slurm targets accept
`$HOME`/`~` prefixes for subdirectories under the same canonical policy and
expand them on the target host; a bare storage root `/`, `$HOME` or `~` is
rejected at config load and by setup. A pure discovery-only stub target may
omit `[container]` only when `[bundle]` has an explicit `deploy-dir` for the
inspection helper; a bundle-less stub loads metadata but cannot run live helper
inspection. Minimal targets always include the explicit bundle deploy-dir. Unset `home_base` derives `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
(`<storage-root>-homes/<deployment_id>` in the direct shell fallback); the
config load rejects a bare storage root `/`, `$HOME` or `~`; the policy
fallback also rejects storage root `/` without an explicit home base.
Canonical layout separation applies to all v2 container/bundle targets,
including non-Slurm/direct targets and dotted environments, not only Slurm.
`bundle.deploy-dir` accepts an absolute path or exact
`$HOME`/`$HOME/...`/`~`/`~/...` prefix under the same canonical policy and
rejects control/disallowed characters, relative paths, `.`/`..` components,
repeated slashes and root `/`; the loader normalizes one trailing slash and
config/runtime layout reject deploy-dir overlap with the target state path. A
custom deploy-dir is validated at config load and bundle layout and is a
protected path for homes; the direct shell provision helper checks only the
default `<storage-root>/bundle` path. The runtime provision/container helpers
validate explicit `COMPUTEMCP_STATE_DIR`/effective state against homes,
`home_base`, `host_home`, deploy, environment, image and writable paths and
reject a state directory containing the storage root (state may live under the
storage root).
State
and deploy paths must not equal or overlap (ancestor/descendant) configured
environment homes (`home_base`, `host_home`) or environment paths in either
direction at load, bundle resolution deploy recheck, layout or helper/container
checks, including home overlap with storage-root, environment, image and
writable paths, and root `/` overlaps every absolute path; setup/add-target
default `home_base` to `/scratch/USER/computemcp-homes`;
canonical Slurm targets (including stubs) reject
`provision_command`; a target-level `login` key is rejected; managed `sbatch`
and `srun` stages reject arrays, unlisted options and submission-only options;
an `exclusive` allocation requires a queue-local node shape matching the base
physical node. On a
referenced resource pool, partition caps must name a partition used by a
canonical queue or stub on that pool; unused caps fail load. TOML types and
numeric ranges are exact as described above; non-finite TOML numbers (`nan`,
`inf`, `-inf`) and negative timeouts are rejected; memory parsing is exact
rational without rounding and duration input length is bounded (huge walltime
is `invalid_request`/validation failure, not a conversion error). Identifier
and TOML key validation uses full-string matching so trailing newlines are
rejected.

## 21. Client access trees (config v2 only)

Config v2 uses a required `access` tree keyed by target plus optional
`environment-limits`, `resource_limits`, `presets` and `admin = true`; see
[config-v2.md](config-v2.md#3-client-access-trees-limits-and-shared-use).
Every v2 client requires `access` (it may be empty). Target
`access.<target>` accepts `max-jobs` (default 1), `shared-create` (default
`false`), `queues.<alias>` and `environment-limits.<name>`. Queue
`access.<target>.queues.<alias>` accepts `environments`, `max-jobs` (inherits
the target cap),   `test`, `associations` and `shared-use` (all boolean flags
default `false`). Missing entries hide targets/queues, empty queue entries
grant only filtered inventory, and no wildcard or implicit default environment
exists. Test-policy association pairs/accounts/qos accept only the explicit
`@site-default` sentinel for a site-default dimension (concrete names never
widen; legacy aliases reject); sentinels are skipped in draft candidate
expansion and the draft matcher uses the same policy matcher. Drafts label
client-proposed associations provisional with
`association_operator_confirmation_required`, block export/installer
(`unresolved_artifact`) until an administrator confirms via the admin-only
confirm route or create field, and fail legacy drafts closed (`stale_draft`);
clients cannot self-confirm. `resource_limits.<pool>` narrows pool maxima with the five resource
dimensions; omitted dimensions inherit, a client value above a partition cap
is accepted and clamps, and values above the pool maximum are rejected.
`max-total-memory` accepts zero, a positive whole-MiB integer or a quoted
K/M/G/T memory quantity string (such as `"512000M"`) and is stored as integer
MiB, including when supplied through
`--resource-limit POOL:max-total-memory=512000M`, enrollment/live-approval
input, setup limit rendering or a client-append writer; setup renders zero as
the quoted string `"0"`, and those writers reject unknown dimensions,
non-literal pool names, pool-maximum overruns and counts above the policy
count bound. Effective per-dimension pool limits take
`min(pool maximum, partition cap, client limit)`, so a later layer never widens
an earlier ceiling. `admin = true` synthesizes full target/queue/environment
and private-job access across configured targets without access-tree entries
and bypasses client-level slot grants and resource-limit ceilings; site and
pool-level caps still apply. `admin = true` is never implied by access entries
or wildcard target access.

## 22. Draft and pagination defaults

Optional top-level `[drafts]` keys: `lifetime-minutes` (30),
`max-live-per-principal-per-source` (8), `max-live-total-per-principal` (16),
`max-revisions` (8), `attempt-budget` (5), `min-interval-seconds` (15),
`test-only-concurrency-per-route` (1), `process-kill-grace-seconds` (2;
zero is honored exactly), `max-stale-display-seconds` (300),
`response-max-bytes` (1048576), `inspect-concurrency-per-route` (4),
`inspect-concurrency-per-principal` (2). Omitted queue test-policy
`max-attempts-per-draft`/`min-interval-seconds` inherit these global defaults
dynamically; the attempt ledger rolls across drafts/revisions per
principal/target/partition, and the draft store keeps an advisory per-principal
index (list reconciles valid untracked records and prunes expired orphans)
with 3600 s prune grace after expiry/revocation; the draft source revision
digests all render-affecting target inputs so credential/host-key, command,
stage, recipe build-revision, limit and name changes block stale export/install.
Optional top-level
`[pagination]` keys: `default` (100), `max` (500), `cursor-ttl-seconds` (600),
`cursor-max-offset` (10000). `pagination.max` must be at least
`pagination.default` and at most 500, and `pagination.cursor-max-offset`
must be positive (values `<= 0` are rejected at load); pages beyond the cap
return `incomplete = true` with `code = cursor_max_offset_exceeded` and drafts
fail closed instead of completing. Non-JSON CLI/control/shim inspection text
renders `incomplete:`, optional `code:` and `next_cursor:` (`null` when
incomplete without a cursor). Inspection
`timeout-seconds` must be 1..120 and `max-output-bytes` 1..1048576 at load.
Drafts require an explicit state root (no temporary fallback); corrupt attempt
state fails `rate_state_unavailable`; `@site-default` is the only test-policy
sentinel for a site-default dimension and concrete names never widen to it.
See the frozen defaults table in
[slurm-managed-queues.md](slurm-managed-queues.md#10-limits-and-defaults).

## 23. Managed Slurm CLI, MCP and shim (config v2 selectors where noted)

New `computeMCP-gatewayctl` commands:

| Command | Key flags |
|---|---|
| `slurm-inspect TARGET OPERATION` | `--queue`, `--job-id`, `--partition`, `--cursor`, v2 `--environment`; operation is one of `partitions`, `jobs`, `accounting`, `diagnose`, `discover_partitions`, `own_associations`, `nodes` (`nodes` requires an explicit authorized `--queue` alias and is enabled by default when target `slurm.inspect.operations` is omitted; an explicit list omitting `nodes` opts out). |
| `target-draft SOURCE` | `--partition`, `--name`, `--set`, `--walltime`, `--account`/`--use-site-account`, `--qos`/`--use-site-qos`, `--previous`, v2 `--environment`. |
| `target-sbatch-test TARGET` | draft selector `--draft-id` + `--revision`, or queue selector `--queue` + optional `--environment`/`--walltime`/`--set`; `--timeout`. Exit 0 only for `status == "passed"`. |
| `job-diagnose JOB_ID` | Owned managed job projection; `--environment` matches schema-3/schema-4 records and schema 5/6/7 records; schema-4 alias diagnosis requires current direct visibility or an active preset grant, and revoked/no-grant callers receive hidden 404. |
| `job-release JOB_ID` | Admin/operator-only audited release of a proven-unsent, confirmed-absent, or pending-cancel terminal job; `--reason` required, `--confirm-absent`/`--scheduler-evidence` required for non-unsent `submission_unknown` or pending-cancel terminal without fresh terminal scheduler proof; refuses live scheduler ids, runs a fresh binding check, and persists provenance. |
| `draft-export DRAFT_ID` | Local operator export; `--revision`, `--owner`, `--state-dir`, `--output-dir`. |
| `installer-preview` / `installer-apply` | Local offline install; `--fragment`, `--target`, `--include-entry`, `--expected-revision`, `--expected-digest`; apply also requires `--confirm-digest`; optional `--redacted`. |

New MCP tools: `computeMCP_slurm`, `computeMCP_job_preview`,
`computeMCP_target_draft`, `computeMCP_job_test`, `computeMCP_job_diagnose`,
plus optional `queue` and `walltime` on `computeMCP_job_start` and additive
`slurm_capabilities` in `computeMCP_status`. There is no MCP tool for
configuration writes, ACL application, unredacted export, reload or raw argv.

HTTP API additions include unauthenticated `GET /v1/health`, managed
`GET /targets/{target}/slurm-capabilities`, `POST /targets/{target}/slurm`,
`POST /targets/{source}/drafts` (admin-only `association_confirmed` field),
`GET /targets/{target}/drafts/{draft_id}`, draft
`revoke`/`confirm`/`export`/`installer-preview`/`installer-apply`,
`POST /targets/{target}/sbatch-test`, `POST /jobs/{job_id}/diagnose`,
`POST /jobs/{job_id}/release` and `POST /jobs/{job_id}/detach`; existing
`/preview`, `/sbatch`, `/shared` and `/cancel` accept additive options
(`/shared` rejects `queue`/`walltime` with 400). `POST .../confirm` and
`association_confirmed` are admin-gated; clients cannot self-confirm an
association, and export/installer reject unresolved artifacts with 409
`unresolved_artifact`. `installer-apply` requires `expected_revision` (400
`expected_revision_required` when absent). Closed direct/mux routes report
`route_not_connected`; missing manifests/tools report
`operator_action_required`. MCP input schemas are closed
(`additionalProperties: false`), tools carry readOnly/destructive annotations,
and shared `computeMCP_job_start` rejects `queue`/`walltime` locally. CLI and
MCP identifiers are validated as single safe segments and URL-quoted;
structured errors carry `correlation_id`; enrollment/approval and local
validation errors exit 2. MCP `computeMCP_job_stop` cancels via the cancel
endpoint. Reload closes old routes/jobs/SFTP/PTY/
forwards for changed targets and redials; access revocation closes sessions and
invalidates in-flight session creation even if target access or the client is
restored before publication (no PTY/channel is published); denying an approved
uncollected enrollment atomically removes the appended client/token.
Admin/ACL denial returns structured JSON `operation_denied` with HTTP 403. The
unauthenticated `/v1/enroll` route returns one uniform unknown-target error and
no target inventory. New routes return structured JSON errors; rate limits use
`Retry-After` on 429, `test_attempts_exhausted` is 409 (not 429), and
`EnrollmentBusy` is 409. Full request, response and error details are in
[slurm-managed-queues.md](slurm-managed-queues.md#7-cli-mcp-http-and-shim-reference).
Managed helper consolidation adds parser version
`computemcp-slurm-ops-parser-v8`, per-scheduler `parser_versions` (including
`squeue-delimited-v4`, `sacct-delimited-v4`, `sinfo-delimited-v2` and
`nodes-delimited-v1`), and
capabilities `job_name_binding_v1`, `stdout_stderr_separated`,
`test_only_estimate`, `build_manifest_v2`, `headless_jobs_v1`,
`target_workspace_v1`, `data_mounts_v1`, `job_artifacts_v1`,
`data_source_create_v1`, `placement_overrides_v1` and
`test_only_placement_verify_v1` (alongside `environment_support`); bundle
revision is 8. Deploy the gateway before bundle revision 8 because an old
gateway rejects the unknown `test_only_placement_verify_v1` manifest key
fail-closed, while a new gateway rejects an old manifest through the parser v8
and `inspect_kinds` contract mismatch for typed operations. The
accounting projection adds optional `NodeList,DerivedExitCode,Reason` fields
and `TimedOut` only when the installed `sacct --helpformat` lists it (Slurm
23.11 uses the 16-field variant without it; newer versions are expected to
expose `TimedOut`, with 24.05 remaining a site check). The helper
probes `sacct --helpformat` once per process, fails closed on probe failure,
and advertises `sacct_field_variant` (`timed_out`/`base`); the gateway rejects
unknown or mismatched variants. `NodeList` has a 512-byte/256-expanded-node
cap, timeout/derived-exit encodings are strict, `Reason` is a 128-character
sanitized reason, and old records without the four fields still validate.
Site operators verify the installed `sacct --helpformat` field list.
Headless artifact list/read
records use `computemcp-slurm-artifact-list-v1` and
`computemcp-slurm-artifact-read-v1`, and paged logs keep
`computemcp-slurm-logs-v1`. Headless retrieval reads current live bytes with
no snapshot/TTL/gateway copy, is owner-only for logs and artifacts with no
admin bypass, rechecks data grants/shared workspace shared-use before and
after the helper result, requires a live route and `job_artifacts_v1`, and
never allocates a second job or mutates state.
Parser v8 uses unit-separated (`0x1F`) squeue/squeue-binding rows so pipes in
names/comments cannot shift fields, isolates malformed ordinary rows with
bounded skip warnings while managed rows fail closed, accepts bounded
comma-separated partition lists and documented node-state suffixes, and splits
GRES/features only outside parentheses. Mux honors validated `timeout_s` for
every typed operation; managed lifecycle requests, including `OBSERVE` and
`CANCEL`, use the 900 s provision default when omitted and one-query
operations keep the bounded 15 s transport default. The gateway reads the deployed `bundle-manifest.json` with a fixed
bounded remote `head -c 262145 -- <quoted path>` read (one byte past the
256 KiB helper
response bound, failing closed on missing, empty or oversized manifests without
unbounded buffering), then verifies its capabilities and parser versions per
typed operation rather than probing helper `--capabilities` at runtime.
Public job responses add `scheduler_running`, `endpoint_published`,
`authenticated_ready` and `readiness`; multi-node responses add
`multi_node_scope`. Preview/status return HTTP 200 with `quota_available:
false` and unavailable `state_corrupt` blocks when the job-store scan is
incomplete; admission maps that state to HTTP 503 with no numeric remaining
capacity rather than zero usage. Scheduler binding/accounting failure codes (`binding_mismatch`,
`binding_not_found`, `ambiguous_binding`, `accounting_unavailable`,
`scheduler_unavailable`, `permission_denied`, `unsupported_capability`) retain
quota and never expose internal correlation state; old helpers fail closed
without numeric cancel fallback. Per-job dials on route-cluster drift fail
closed with 409 `job ... is not ready (state cluster_mismatch)`, and managed
attach is refused without transport. The residual verify-to-cancel race is
documented in [slurm-managed-queues.md](slurm-managed-queues.md#531-managed-job-lifecycle-settings-attach-execptyfiles-detach).

Data-directory tools and fields are additive to the managed surface:
`computeMCP_data_request`, `computeMCP_data_requests`,
`computeMCP_data_request_status`, `computeMCP_data_request_cancel`,
`computeMCP_data_list`, `computeMCP_data_resolve` and
`computeMCP_data_release`, plus optional `data_handles` on
`computeMCP_job_start` and `computeMCP_job_preview` for both private
(interactive/headless) and shared jobs. Job responses and previews add
bounded `data_handles`/`data_mounts` metadata with handle, grant ID, native and
mount path, mode, revisions and availability (`unchecked`, `verified_on_route`,
`missing` or `stale` on live resource listings/resolve, with `auto_created`
after gateway creation). Preview is offline (no route,
helper contact or filesystem probe) and shared preview exposes caller-specific
grant IDs, never another participant's. Approval rejects `/`, protected
credential/control/state/bundle/image/writable/identity storage, whole-home
roots/ancestors containing the configured target host home
(`container.host_home`; symbolic `$HOME`/`~` host homes resolve against the
route account home reported by `DATA_PROBE` or cached from the route-open HOME
probe, cleared on route invalidation, and fail closed when unresolved) and
credential/control components, while allowing
research subdirectories under a home that do not expose protected credentials
or contradict a home/workspace bind; protected
destinations include `/computemcp`, `/computemcp/workspace`,
`/computemcp-identity`, `/computemcp-runtime`, `/proc`, `/sys`, `/dev`, `/etc`,
`/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`, `/lib32`, `/libx32`, `/run`, `/tmp`,
`/boot`, `/var`, `/opt`, `/root`, managed homes and workspace. Data requests
are closed-schema and validated at the MCP boundary; no raw mount path, mount
option or mode override is accepted in a job request, and `computeMCP-slurm`
remains read-only with no data-handle option. Headless artifact/log retrieval
uses recorded `workspace` or exact recorded `data_...` mounts only, requires
the recorded `data_plan_digest` for data handles, and rechecks grants and
shared-workspace shared-use before and after the helper result. Operators use the `data-*` gatewayctl
commands and `/v1/data/*` routes documented in
[slurm-managed-queues.md](slurm-managed-queues.md#56-operator-approved-data-directories-and-job-mounts).

## 24. Config v2 (queue-local environments)

Config v2 is selected only by `config-version = 2` in the entry file and is
required for every gateway configuration. It places queues under
`[targets.<name>.queues.<alias>]`, adds runnable
`[targets.<name>.queues.<alias>.environments.<env>]` tables, keeps
`T.environments.<name>` as reusable recipes, optional queue placement policy
in `Q.placement`, places discovery fields in
`T.slurm.inspect.fields` and queue tests in `Q.test`, consolidates client
policy under `clients.<id>.access.<target>` with optional `environment-limits`,
and accepts the explicit `admin = true` boolean.
Recipe
precedence is `T.container` then same-named recipe then local environment, with
scalars/arrays replacing and no deep merge, inheritance chains, host pin or
privileged-key inheritance. Allocation precedence is queue defaults, local
environment defaults, then typed request overrides.

Queue ceilings in v2 use `[targets.<name>.queues.<alias>.limits]`. `nodes` and
`time` are mandatory; `gpus-per-node`, `cpus-per-node` and `mem-per-node` are
optional and derived independently from the resolved node shape when omitted.
Omission tracks the hardware on reload; an explicit equal value is an
intentional pin. Flat or sibling cap keys and mixed spellings are rejected.
Setup and other config writers render nested `limits` only: setup
preserves explicit pins and the wizard keeps omitted per-node caps omitted,
while drafts write computed caps explicitly. Authorized preview carries
additive `queue_limits` sourced from the frozen profile. Deploy the new gateway
before installing nested-limit configs because older strict parsers reject
`limits`.

V2 also supports operator-defined locked presets: root `[presets.<alias>]`
definitions with a closed 9-path leaf registry (`target`, `queue`,
`environment`, `allocation.nodes`, `allocation.mode`,
`allocation.gpus-per-node`, `allocation.cpus-per-node`,
`allocation.mem-per-node`, `slurm.sbatch.time`; 8 lock paths plus `target`)
and a definition-level optional single-parent `inherits` (not a leaf path),
plus client grants
`[clients.<id>.presets.<alias>] max-jobs = N` backed by the physical target
access anchor. A definition locks request values; a queue limit is a ceiling
and preset definitions reject `limits`, hardware fields, provisioning hooks,
paths and secrets. Grants are explicit (missing means deny) and never imply
direct queues, admin, shared, test or inspection rights. The alias is used in
the existing `target` selector for private preview/submit over HTTP/MCP/CLI;
no `preset` parameter/tool/flag exists, and raw preset markers are rejected
before dispatch. A single explicitly supplied equal value is accepted after
native normalization; different values or unsupported precision fail with
`preset_locked` (HTTP 422, canonical path/reason), alias grant exhaustion with
`preset_quota_exceeded` (HTTP 409), and queue cap failures remain `plan_invalid`
(HTTP 422). Alias selectors are denied on shared, test-only, inspection,
draft, connect/open/refresh/stop, provisioning, enrollment and admin surfaces.
Preview adds `selector`, `physical_target`, `preset`, `preset_locks`,
binding/lock digests and budgets/`preset_slots`; discovery lists only granted
aliases. Alias jobs are durable schema-4 or newer records with stored selector/binding
identity, and job-scoped alias operations require an explicit matching job id.
Deploy the new gateway before installing preset tables; writers preserve or
explicitly reject them, drafts deny alias selectors, and installer fragments
reject preset tables. No helper, mux or bundle protocol change is required.
Open aliases intersect direct grants with load-time validated candidate pairs;
invalid candidates are excluded from discovery and return `not_found`.
Inspection, draft and discovery capabilities require at least one visible
queue, so anchor-only and alias-only clients advertise no inspection. Shared
preview and `/shared` compare the frozen deployment identity digest and the
persisted login/compute provision-env hooks against recomputed current values,
so rotating the pin, `home_base`, `container.storage-root` or either hook
reports `settings_conflict`/`shared_profile_conflict` and creates a new shared
plan after the old job terminates. `shared-create = true` is rejected at load unless
the target has a pinned runnable shared queue, positive target/queue max-jobs,
`shared-use = true` and a named default-environment grant.
Non-Slurm targets may opt into `native_access = true` (strict boolean default
false; conflicts, bare-target load error and Slurm rejection); managed Slurm
targets reject native access.

The full v2 key reference, deployment paths, clean/fakeroot and home contract,
build manifest v2 and `build-revision` (optional recipe/local scalar token,
default `"0"`; local overrides recipe; canonical source identity marks mutable
OCI tags verified false; selected build-stage setup digest, helper revision and
build token drive content-addressed generations staged under
`.staging-<generation>.XXXXXX` and published atomically with old generations
retained), protected fakeroot host identity
(`<image-dir>/identity/dropbear_ed25519_host_key`, `0700`/`0600`, bound
read-only at `/computemcp-identity`, fail-closed, disable fakeroot if unsafe),
explicit module initialization in each trusted hook stage (for example
`source /etc/profile.d/modules.sh`, no full login environment inheritance),
accept-new/operator pin enrollment plus the operator-only one-time
`Gateway.adopt_pending_job_host_key(...)` pending-trust bootstrap (no
HTTP/CLI/MCP route by design; adoption never relaxes verification and per-job
dial/attach require configured route-cluster match with `cluster_mismatch`
refusal), default target `host_key_check = "off"` with a frozen per-job opt-out
(explicit pin always wins; explicit on/accept-new missing pins fail closed),
frozen per-job dial identity/readiness (`scheduler_running`, `endpoint_published`,
`authenticated_ready`) and serialized revision-CAS transitions, CLI/MCP/HTTP/
shim delta including additive `multi_node_scope` and unavailable
`state_corrupt` reporting, writer rollback/ownership preservation, rollback,
security boundaries, limits, site checklist and unsupported/deferred items are
in [config-v2.md](config-v2.md). Complete synthetic fixture:
[examples/config-v2.example.toml](../examples/config-v2.example.toml).
`config-version = 2` is required in the entry file; there is no versionless
schema.

## Cross-references

- Config v2 example configuration: [config.example.toml](../config.example.toml)
- Config v2 synthetic fixture: [examples/config-v2.example.toml](../examples/config-v2.example.toml)
- Config v2 reference: [config-v2.md](config-v2.md)
- Overview and quick start: [README.md](../README.md)
- Managed Slurm queues, inspection, drafts and validation:
  [slurm-managed-queues.md](slurm-managed-queues.md)
- Operator/compute runtime contracts: [skills/computeMCP/SKILL.md](../skills/computeMCP/SKILL.md)
