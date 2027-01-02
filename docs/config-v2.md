# Config v2: queue-local environments

A gateway configuration answers three questions:

1. **Where can jobs run?** A target defines how to reach a system. Each
   runnable queue on that target maps to a Slurm partition and sets limits.
2. **What runs there?** Each queue lists its own environments. An environment
   selects a container recipe and default resources. To request a different
   job size, use a typed override within the limits, not a new environment.
3. **Who can use it?** Client grants specify which targets, queues and
   environments a client can use. A locked preset gives a client a named
   shortcut with settings the client cannot change.

## Where to start

- **New installation:** follow the [authoring checklist](#8-clean-start-and-authoring-config-v2)
  alongside the [example configuration](../examples/config-v2.example.toml).
- **Changing an existing setup:** check [which file owns each setting](#1-version-dispatch-includes-and-ownership),
  [environment defaults](#23-environment-selection-and-default) and
  [queue limits](#26-queue-limits-and-node-ceilings).
- **Granting access:** see [client permissions](#3-client-access-trees-limits-and-shared-use)
  and [locked presets](#32-locked-target-preset-definitions-and-inheritance).
- **Running a job:** use the [managed Slurm guide](slurm-managed-queues.md#53-preview-and-managed-submission).
  For individual keys, see the [configuration reference](configuration.md).

Config v2 is the clean-start schema for every gateway. Put `config-version = 2`
in the entry file only. There is no versionless or v1 configuration path.
The legacy v1 policy schema is removed and there is no migration tool.
Write a fresh configuration rather than changing the version number in an
old file.

**Before enabling queues or grants**, replace the synthetic example values
and complete the [site checklist](#13-site-checklist-and-limitations).
In the offline suite, **site-dependent checks are fake-tested only**.
[Live-stack tests](live-stack-testing.md) run on a single host and cannot
verify your site's policies.

## 1. Version dispatch, includes and ownership

| Question | Authoritative config v2 location |
|---|---|
| Gateway and credentials | Existing `[server]`, `[ssh]`, `[sessions]`, `[auth]`; `[clients.<id>]` keeps token references and `label`, plus optional `admin = true`. Credentials never appear in access trees. |
| Cluster-wide physical limits | `[resource_pools.<pool>]` and `.partitions.<physical>`. Per-client cross-target budgets stay in `clients.<id>.resource_limits.<pool>`. |
| Connection, keys, deployment roots | Target scalars, `T.bundle`, `T.container`, plus `home_base`, `container_user` and `root_mode` defaults. Queue environments cannot override route, storage root or host code. |
| Scheduler defaults and inspection | `T.slurm` keeps `resource-pool`, `default-queue`, `shared-queue`, stage defaults and `inspect`. Discovery fields move to `T.slurm.inspect.fields`. |
| Physical hardware and scheduling policy | `T.queues.<alias>` owns `partition`, account/QoS, durations, hard caps in `.limits`, `.node`, `.allocation`, `.stages`, `.provision-env`, `.test` and `.environments`. |
| Optional reusable software recipe | `T.environments.<name>` provides recipe defaults. A queue-local `Q.environments.<name>` explicitly makes it runnable, applies local values and owns the deployment identity/pin. |
| Target access and limits | `clients.<id>.access.<target>` owns `max-jobs` (default 1), `shared-create` (default `false`) and optional `environment-limits`. |
| Client queue access | `.access.<target>.queues.<alias>` owns `environments`, `max-jobs`, `test`, `associations` and optional `shared-use` (default `false`). |
| Locked target presets | `[presets.<alias>]` defines locked request values under one existing physical target; `[clients.<id>.presets.<alias>]` grants private preview/submit use with `max-jobs` only. Presets are v2-only. |

Rules:

- `config-version = 2` is allowed only in the entry file. A version key in an
  included file or any value other than integer `2` is rejected atomically.
  A missing version key fails closed with a message naming `config-version = 2`;
  a removed v1 field in an already-v2 file fails as an unknown key, an unprofiled Slurm target or another strict-schema error. There is no fallback parser. Empty v2 tables with
  meaning (discovery queue stubs, empty client queue/access grants, queue-local
  environment tables, empty resource-pool or preset definition/grant tables)
  are preserved through includes and merge validation.
- `include` merges config files according to the graph rules in
  [configuration.md](configuration.md#include-and-merge-semantics): included
  files may declare nested includes, traversal is depth-first in first-seen
  preorder, duplicate leaves and preset aliases fail load, and token files are
  not part of the graph.
- TOML types and numeric ranges are strict: booleans require exact
  `true`/`false` (strings are not coerced), integer fields reject booleans and
  strings, array and argv fields reject bare strings, non-finite TOML numbers
  (`nan`, `inf`, `-inf`) and negative timeouts are rejected, and bounded
  counts, timeouts and ports reject out-of-range values. Errors name the
  offending config path.
- Queues live under canonical `T.queues`; removed v1 policy tables and grant
  keys are rejected.
- Non-Slurm targets use the same v2 runtime schema; none of the Slurm recipe
  or queue keys apply to them. An access entry for an exact target or quoted
  dotted environment name grants no sibling environment.
- `cluster_id` is optional and may be set either on `[targets.<name>]` or
  `[targets.<name>.slurm]`, never both (loading both fails); physical coverage
  is declared through resource pools and targets. Targets sharing a configured
  `cluster_id` must resolve to the same `resource-pool` reference (a pool or
  none; mixing pooled and unpooled targets under one cluster_id fails load).
  It scopes accounting and `own_associations`, never `sinfo`/`squeue` discovery
  or partition inventory.
- A canonical Slurm target requires `T.slurm.resource-pool` referencing a
  configured `[resource_pools]` entry. `default-queue` must name a full queue
  when any full queue exists; a pure stub-only target may omit `default-queue`.
  Stubs cannot be `default-queue` or `shared-queue`.
- A canonical Slurm target requires a `[targets.<name>.container]` table with
  `runtime` and a non-empty `storage-root`; a target with any runnable queue
  also requires `[targets.<name>.bundle]`. The container block may be omitted
  only for a pure discovery-only stub target (every queue table is a stub) when
  `[targets.<name>.bundle]` names an explicit `deploy-dir`, so the fixed
  inspection helper can be deployed over the tunnel route without an image or
  container. A stub target without that explicit bundle deploy-dir stays
  rejected at load; live inspection requires the deployed helper, so a
  bundle-less stub target advertises no preview/submit and cannot execute
  helper inspection. Canonical Slurm
  `container.storage-root` and `home_base` must be absolute safe paths validated
  at config load: paths longer than 1024 characters, relative paths,
  `$HOME`/`~`, control or disallowed characters, `.`/`..` components and
  repeated slashes fail, and the loader normalizes one trailing slash away.
  Direct/non-Slurm v2 targets accept `$HOME`/`~` prefixes for `storage-root`
  and `home_base` subdirectories under the same canonical policy; the remote
  shell helpers resolve them to the physical target home. A bare
  `storage-root` of `/`, `$HOME` or `~` is rejected at config load and by the
  setup wizard (it cannot derive a default `home_base` and overlaps every
  explicit `home_base`); use a subdirectory below `$HOME` or a dedicated
  absolute directory. The setup wizard applies the canonical policy and
  rejects any trailing slash before writing; setup and add-target default
  `home_base` to `/scratch/USER/computemcp-homes`. When `home_base` is unset, all v2
  container/bundle targets (Slurm or non-Slurm, including dotted environments)
  derive the disjoint sibling
  `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
  (direct provision/container fallback `<storage-root>-homes/<deployment_id>`);
  the policy fallback also rejects storage root `/` without an explicit
  `home_base`.
  Resolved homes and `container.host_home` reject equal or bidirectional
  ancestor/descendant overlap with storage-root, environment/image/writable,
  state and bundle deploy paths; canonical layout separation applies to all v2
  container/bundle targets, Slurm or non-Slurm.
  `bundle.deploy-dir` accepts an absolute path or the
  exact runtime-resolvable prefixes `$HOME`, `$HOME/...`, `~` and `~/...`
  under the same canonical policy: other prefixes, control/disallowed
  characters, relative paths, `.`/`..` components, repeated slashes and root
  `/` are rejected, one trailing slash is normalized, and deploy-dir must not
  overlap the target state path at config load or runtime layout; a custom
  deploy-dir is a protected path for homes, while the direct shell provision
  helper checks only the default `<storage-root>/bundle` path and bundle
  resolution rechecks the deploy layout fail-closed. Runtime
  provision/container helpers validate explicit `COMPUTEMCP_STATE_DIR`/
  effective state against homes, `home_base`, `host_home`, deploy,
  environment, image and writable paths and reject a state directory containing
  the storage root. On Docker and Podman targets
  `container.memory` accepts `0`/`"0"` as unlimited and otherwise requires an
  exact whole-MiB conversion; fractional, sub-MiB and overflowing values fail
  at load. A missing container block or storage root fails closed even when
  `home_base` is set. Non-Slurm and Docker v2 targets use the same runtime and
  native-access rules. `container.gpus` deduplicates vendors first-seen and
  `gpus = []` clears inherited vendors. `build-location = "compute"` warns and
  falls back to building on the login/route node when Slurm is absent.
- On a referenced `[resource_pools.<pool>]`, every
  `.partitions.<physical>` cap must name a physical partition used by a
  canonical queue or stub on that pool (stubs and test queues contribute their
  declared partition); unused or mistyped caps fail load. Unreferenced pools
  keep their caps.
- `[presets.<alias>]` and `[clients.<id>.presets.<alias>]` require
  `config-version = 2`. No alias, lock or grant is created automatically.
  Preset tables never replace queue-local environments or target deployment
  identity.

Tiny opt-in shape (additive fragment, merge into an existing target):

```toml
config-version = 2

[targets.rosi.slurm]
resource-pool = "rosi-site"
default-queue = "gpu-v100"

[targets.rosi.environments.development]
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]

[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"

[targets.rosi.queues.gpu-v100.limits]
nodes = 2
time = "12:00:00"

[targets.rosi.queues.gpu-v100.node]
cpus = 48
gpus = 4
memory = "300000M"

[targets.rosi.queues.gpu-v100.environments.development]
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
gpus-per-node = 1
walltime = "02:00:00"

[clients.alpaka]
label = "Synthetic example"

[clients.alpaka.access.rosi]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development"]
max-jobs = 2
```

This fragment assumes the existing target already has its route,
`[targets.rosi.bundle]` and `[targets.rosi.container]`; a canonical target
with runnable queues requires them at load.

## 2. Queue-local environments and recipes

### 2.1 Queue policy and local environment keys

A full runnable `[targets.<target>.queues.<alias>]` owns the physical partition,
account/QoS (or explicit site-default booleans), `default-time`, the nested
`.limits` table (`nodes` and `time` mandatory; optional independent per-node
caps), optional complete-replacement `.node` (requires `cpus`, `gpus`, `memory`; `gpus = 0` allowed for CPU-only) / `.allocation` / `.stages`, optional
`.placement`, `.provision-env`, `.test`, `default-environment`, and local
`environments.<name>`. Flat or sibling cap keys are rejected; see
[2.6 Queue limits and node ceilings](#26-queue-limits-and-node-ceilings).

A queue-local environment accepts exactly these keys:

`image`, `gpus`, `sandbox`, `build-location`, `architecture`,
`host_key_sha256`, `container_user`, `root_mode`, `clean-image`,
`image-digest`, `build-revision`, `nodes`, `gpus-per-node`, `cpus-per-node`,
`mem-per-node`, `walltime`.

`prepared_sandbox` is a per-job private request field and is not a TOML key.
Config validation is unchanged; the per-job settings key
`COMPUTEMCP_PREPARED_SANDBOX` (`1` for a reader, absent or `0` otherwise) is
allowlisted and value-checked on the gateway and helper.

A local environment cannot own `partition`, `account`, `qos`, any duration or
hard cap, `stages`, `provision-env`, `runtime`, route/credential fields,
storage root, host-home, private keys, custom commands, trust policy or a more
permissive root mode. Those fields are rejected with an ownership hint.

Target recipes under `[targets.<target>.environments.<name>]` accept only
`image`, `gpus`, `sandbox`, `build-location`, `architecture`, `container_user`,
`root_mode`, `clean-image`, `image-digest` and `build-revision`. They are
reusable defaults, not independent runnable endpoints: they carry no host pin,
allocation defaults, host-home or credentials. A target recipe is never
automatically runnable on a queue; the queue-local table is the grant of
availability.

`build-revision` is an optional literal operator token (default `"0"`,
matching `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`) accepted on recipes and
queue-local tables. Local values replace recipe values as a scalar, and the
resolved value is exported as `COMPUTEMCP_BUILD_REVISION`. It is the explicit
rebuild/rotation control for mutable OCI tags and never changes the SSH host
pin or the route login. Invalid, empty, boolean or non-string values fail load
with a hint to use the dashed key spelling. See
[Build manifest v2 and image generations](#25-build-manifest-v2-and-image-generations).

```toml
[targets.rosi.environments.development]
build-revision = "recipe-2026-01"

[targets.rosi.queues.gpu-v100.environments.development]
build-revision = "dev-rebuild-2026-01"
```

### 2.2 Recipe precedence

Resolution order for one queue-local environment is:

1. target `T.container` defaults;
2. the same-named target recipe `T.environments.<name>`, when present;
3. local `Q.environments.<name>` values.

Scalars and arrays replace as a whole. There is no deep merge, no inheritance
chain between recipe names, and no inheritance of host pins, private keys or
host-home paths. `gpus = []` in a local table explicitly clears inherited GPU
vendor integration; omitting `gpus` inherits. A queue-local name that matches a
target recipe inherits that recipe, but access outside the queue's explicit
grant is never implied. Two different queue environments with the same name on
two queues have isolated deployment identities, pins and writable roots even
when their source image is identical.

The target container runtime must be `apptainer` for Apptainer-only local
settings; Docker/incompatible local settings are rejected. A target
`root_mode = "clean"` cannot be relaxed to `fakeroot` by a local table or
request. A local `root_mode = "clean"` is valid when `clean-image` and
`image-digest` are both present (operator mode, unchanged, and the clean image
may differ from the fakeroot image) or both absent (derived mode, which
snapshots the same environment's fakeroot image). One-key mixed settings fail.
Derived mode requires an inherited `image` and `build-location` from the
container or target, the `apptainer` runtime and no `host_key_sha256` pin;
explicit local/recipe `image` or `build-location` overrides are rejected for
both clean modes. A request override of `root_mode = "clean"` resolves to
derived clean when the environment leaves `root_mode` unset or sets
`root_mode = "fakeroot"` and both clean artifact keys are absent; an
operator-configured clean environment keeps operator clean and a request
`fakeroot` against it is refused. Derived clean also requires helper
capability `derived_clean_v1`.

### 2.3 Environment selection and default

Only explicitly declared queue-local environments are eligible. Selection rules:

- A queue must have at least one local environment to be runnable; stubs cannot
  select an environment.
- With exactly one local environment, omitting `environment` selects it
  implicitly.
- With multiple local environments, `default-environment` must name a local
  entry. Omitting `environment` uses that default.
- A missing, unknown, ungranted or forbidden default fails deterministically
  before any remote call. There is no fallback to another environment or queue.
- An explicit authorized alternative still works even when the default is not
  granted.

### 2.4 Allocation defaults and typed overrides

Queue `allocation.default-gpus` and `allocation.default-cpus` are active v2
queue allocation defaults. Precedence is queue `allocation.default-gpus`/`default-cpus`, then local
environment `nodes`, `gpus-per-node`, `cpus-per-node`, `mem-per-node`, then
explicit typed private-job overrides. Walltime resolves request `walltime`, then
local environment `walltime`, then queue `default-time`.

Proportional CPU and memory are calculated only after merging requests; explicitly
configured CPU/memory stay explicit. When a request selects multiple nodes with
`full` or `exclusive` mode, queue/environment-origin partial per-node defaults
are cleared for the full-node shape; request-origin partial overrides remain an
error and are rejected rather than silently charged lower. A layer that itself
sets `nodes > 1` with partial per-node defaults is rejected at load. Local
environment defaults are conveniences, not caps or fresh quota pools; queue
`.limits`, node shape, `allocation.max-nodes`, queue `limits.time` and pool
limits always apply.

Example E plan table for the complete example (synthetic):

| Request | Nodes | GPUs/node | CPUs/node | Memory/node | Duration |
|---|---:|---:|---:|---:|---|
| No selectors, authorized default | 1 | 1 | 12 | 75000 MiB | 02:00:00 |
| `development`, `gpus-per-node=2` override | 1 | 2 | 24 | 150000 MiB | 02:00:00 |
| `benchmark` | 1 | 4 | 48 | 300000 MiB | 06:00:00 |
| `development`, two full nodes, no partial overrides | 2 | 4 | 48 | 300000 MiB | 02:00:00 |

Typed overrides accept `nodes`, `gpus-per-node`, `cpus-per-node`,
`mem-per-node` and `mode`; account, QoS, partition, limits, scripts and raw
scheduler flags are never overrides. A local environment cannot set scheduler
parameters or host commands. Private managed jobs may additionally use the
placement filter overrides `constraint`, `exclude` and `nodelist`, which are
available by default and can be restricted or denied per queue by the
`placement` table below.

#### 2.4.1 Queue placement policy

The closed `placement` table has an explicit `mode` enum and three optional
list keys:

- `mode = "allow"` (default when the table is absent): all three overrides are
  accepted within the grammar, bounds and plan invariants below. An explicit
  empty list opts out of that single option (`plan_invalid`); a non-empty list
  is a config error and must use `"allowlist"`.
- `mode = "allowlist"` (default when the table is present without `mode`, so
  legacy configs keep their behaviour): only listed atoms/nodes are accepted;
  an absent or empty list denies that override and a non-empty list restricts
  it to its members.
- `mode = "deny"`: all three overrides are rejected. List keys must be absent
  or empty; non-empty lists are a config error.

Unknown mode values (including different case) are rejected at config load.

```toml
[targets.rosi.queues.gpu-v100.placement]
mode = "allowlist"  # omit the table for allow; "deny" disables all three
allowed-constraints = ["gpu", "v100"]
nodelist-nodes = ["gv001", "gv002"]
excludable-nodes = ["gv001", "gv003", "gv004"]
```

- The only accepted keys are `mode`, `allowed-constraints`, `nodelist-nodes`
  and `excludable-nodes` (lists are arrays of strings, at most 256 entries
  each). Duplicate entries are rejected; entries are canonicalized sorted. The
  canonical policy digest/revision covers the effective mode and placement
  lists, so changing to a non-default mode or changing any list rotates the
  policy revision, and `allow` and `allowlist` policies cannot share a
  revision. A queue whose effective policy is the default `allow` with no
  configured list keys (an absent table, or a table containing only
  `mode = "allow"`) omits the `placement` canonical section, so it keeps its
  prior policy revision and existing durable records remain reconstructable on
  upgrade; any non-default mode or explicit list key (including an empty list)
  enters the canonical payload. A table that is present with no list keys and
  no `mode` resolves to `allowlist`, serializes that mode and rotates the
  policy revision once on upgrade; existing durable records on queues whose
  canonical policy rotates fail closed on reconstruction afterward, so drain or
  finish affected jobs before upgrading.
  `allowed-constraints` entries are literal feature atoms
  matching `[A-Za-z0-9][A-Za-z0-9_.:+-]{0,63}`; node lists are literal host
  names matching `[A-Za-z0-9][A-Za-z0-9_.-]{0,127}` (no ranges, wildcards or
  special tokens). Placement tables are runnable-queue policy only; placing one
  in a discovery stub or queue-local environment is rejected.
- `constraint` is a native Slurm feature expression over feature atoms with
  `&` (AND), `|` (OR) and parentheses only; at most 512 bytes and 16 nested
  parenthesis levels. Whitespace, negation (`!`/`~`), wildcards, counts (`*`),
  brackets, commas and shell/control characters are outside the managed
  grammar and rejected. In `allowlist` mode every atom must be approved and an
  absent or empty list denies the override; in `allow` mode an omitted list
  accepts any grammar-valid atom and an empty list denies the override.
  Operator stage `constraint` values must be TOML strings; booleans,
  integers and arrays are rejected at config load with an error naming the
  field, and operator values are validated with the same bounded grammar
  (newly rejecting forms such as `a,,b` and `^`). When a composable operator
  `constraint` is AND-composed with an agent expression, the wrapper
  `(<operator>)&(<agent>)` contributes five bytes and one parenthesis nesting
  level, so the effective agent bounds are `512 - len(operator) - 5` bytes and
  15 parenthesis levels; exceeding either emits an explicit combined-limit
  error distinct from the single-expression grammar errors rather than
  implying the agent expression alone is invalid.
- `exclude` and `nodelist` accept native Slurm hostlist syntax: comma-separated
  literal host names and bracketed numeric ranges such as `gv[006-007]` (or a
  range stride such as `gv[00-04:2]`), at most 512 bytes, 64 comma groups, 64
  range items per bracket and 256 expanded nodes, with literal names at most
  128 bytes. Special tokens (`none`, `(null)`, `n/a`, `unknown`), wildcards,
  empty groups, whitespace/control characters, quotes, shell metacharacters,
  leading `-`, descending ranges and duplicate expanded names are rejected.
  Agent override values are expanded and canonicalized to a sorted
  comma-separated literal hostlist, and both the raw input and the canonical
  literal list must stay within 512 bytes; operator-configured stage values
  are validated with the same bounded grammar and rendered verbatim. In
  `allowlist` mode every expanded node must be in the corresponding list and an
  absent or empty list denies the override; in `allow` mode an omitted list
  accepts any grammar-valid hostlist and an empty list denies the override. The
  `nodelist` expanded node count must equal the effective node count (`nodes`
  override/default), and `exclude` and `nodelist` cannot be combined.
- Placement filters are additive sbatch-only filters: they never alter
  partition, account, QoS, time, nodes/GPU/CPU/memory/mode, queue limits or
  quotas, never enter `srun`, and are included in normalized overrides,
  intent/plan digests, ordered stages and the frozen rendered argv. A
  configured operator stage `constraint` is never replaced: a composable plain
  operator expression is combined as `(<operator>)&(<agent>)`; an operator
  expression containing parentheses/brackets/commas/counts/negation/whitespace
  is rejected as unrepresentable. A configured operator `exclude`/`nodelist`
  on the same option is a hard conflict.
- Placement overrides are rejected for shared jobs, preset aliases, drafts and
  shared jobs, preset aliases, drafts, persisted draft revisions and
  discovery-stub tests, and are not accepted by unmanaged targets. Runnable
  queue scheduler tests (`computeMCP_job_test` queue form / `target-sbatch-test`
  / `POST /v1/targets/{target}/sbatch-test`) admit the same agent placement
  overrides through the selected queue's placement policy (`mode = "deny"` or
  an empty allowlist denies; `mode = "allowlist"` enforces membership; the
  absent-table default `mode = "allow"` admits grammar-valid values with the
  same conflict, composed-constraint and `nodelist` effective-node-count rules
  as submit). Draft creation, persisted draft revision revalidation, shared
  jobs, preset aliases and discovery-stub paths keep the closed five-key
  normalizer and reject placement keys. Draft
  source-revision digests include the queue placement policy (effective mode
  and keys) and draft target fragments carry `mode` plus configured list keys
  (the table is omitted only for default `allow` with no configured keys), so
  changing the mode or lists rotates `source_revision` and reinstalling a
  fragment preserves it. The helper
  capability `placement_overrides_v1` and renderer
  `computemcp-slurm-renderer-v3` gate submit; TEST_ONLY additionally requires
  the `test_only_placement_verify_v1` verification marker and the expected
  `sbatch-delimited-v1` parser identity. An old deployed helper without the
  required capability, marker or parser identity fails closed with
  `unsupported_capability` instead of returning a misleading estimate. Effective sbatch placement options are
  carried in helper constraints and verified against the frozen argv/settings;
  the operator-configured srun constraint is carried separately as
  `srun_constraint` and verified against frozen `COMPUTEMCP_SRUN_ARGS` (for
  TEST_ONLY the same bounded submit carrier subset `{"COMPUTEMCP_SRUN_ARGS":
  ...}` is sent in a closed `settings` field, rejecting unknown keys and
  over-long values), so an identical operator sbatch/srun constraint stays
  valid while leaked agent placement in srun fails before `sbatch`. The managed
  `srun` allowlist is unchanged and rejects placement options.

#### 2.4.2 Rollout and residual risks for shared clusters

Review the placement impact before upgrading a shared cluster. Setting
`mode = "deny"` or a present empty `[targets.<target>.queues.<alias>.placement]`
table keeps the old restrictive default (all three overrides rejected); a
present table without `mode` keeps legacy `allowlist` semantics. With the
default-allow absent table, operators accept these residual risks: `nodelist`
can pin exact nodes on shared partitions; queue aliases backed by one physical
partition lose isolation between aliases when overrides are allowed; a large
`exclude` list can approximate a `nodelist`; managed constraint expressions are
validated locally (including up to 16 nested parentheses) and passed through
unchanged, so Slurm can parse them with different precedence or reject a
managed-grammar expression; pending jobs hold quota and rate; configured
allowlist-mode membership errors form a generic candidate oracle for atoms and
nodes, and default-allow submits still reveal node usability through
accept/pending/rejected outcomes; and preview can show placement that an old
helper without `placement_overrides_v1` rejects at submit.

#### 2.4.3 Node inspection opt-out rollout

Defaulting an omitted `slurm.inspect.operations` key to all five closed
operations makes `nodes` opt-out rather than opt-in. Existing configs with an
explicit four-operation list keep their canonical policy and policy revision,
so their durable schema-7 records remain reconstructable on upgrade. Configs
that previously had no `operations` key could not load; removing an explicit
list from a present `T.slurm.inspect` table resolves to the five-operation
default and rotates the canonical policy revision once, like any other policy
change. Durable records on targets whose canonical policy rotates fail closed
on reconstruction afterward, so drain or finish affected jobs before switching
an explicit list to the omitted default. Targets with no `T.slurm.inspect`
table keep inspection disabled and keep their prior policy revision. An old
deployed helper or manifest whose `inspect_kinds` omits `nodes` still fails
closed for `nodes` requests while the other operations continue to work; no
new manifest marker or renderer revision is introduced.

### 2.5 Build manifest v2 and image generations

Image generations are derived from the versioned build manifest
(`BUILD_MANIFEST_VERSION = 2`, manifest `format_version = 2` and
`build_manifest_version = 2`), not only from the image reference. The canonical
inputs include target/queue/environment, image, GPU vendors, sandbox flag,
build location, architecture, clean image and digest, root mode, container
account, runtime, canonical source identity and its verified flag, the selected
build-stage setup digest, the build helper revision and `build-revision`.

- **Selected build-stage setup digest:** a login build hashes the effective
  `login` hooks; a compute build hashes the effective `compute` hooks. Queue
  `provision-env` login and compute lists resolve independently per stage; an
  absent queue table or an empty stage list falls back to the target bundle
  `provision-env` lines for that stage. Editing runtime-only or non-selected
  hooks does not force a rebuild; editing the effective selected-stage hooks
  does.
- **Build helper revision:** digest of the bundle revision, the full shipped
  bundle content digest and the individual SHA-256 of
  `computemcp-container.sh`, `computemcp-provision.sh` and
  `computemcp-job.sh`. A build helper change therefore rotates the generation.
- **Source identity:** operator `clean` images produce
  `{"kind": "clean-sif", "ref", "digest", "verified"}` (verified when the
  expected `sha256:` digest is present and valid); derived clean images produce
  `{"kind": "derived-sandbox", "ref": <derived_source_revision>, "digest":
  null, "verified": false}` and record `clean_source = "derived"` plus
  `derived_source_revision` in the build manifest inputs (derived-only fields,
  so operator clean and fakeroot revisions stay byte-identical). OCI
  references pinned with `@sha256:<64 hex>` produce `kind = "oci-digest"`,
  `verified = true`; any other mutable tag produces `kind = "mutable-tag"`,
  `digest = null`, `verified = false`. The manifest records
  `source_identity_verified` and rejects an attempt to mark a mutable or
  derived-sandbox source verified. A derived image has no source digest; its
  content is verified against the on-disk manifest `sif_digest` instead. The
  manifest never claims content verification for a mutable tag; use
  `build-revision` to rotate or rebuild deliberately.
- **Protected settings:** the resolved build identity is carried in
  `COMPUTEMCP_BUILD_REVISION`, `COMPUTEMCP_BUILD_SETUP_DIGEST` and
  `COMPUTEMCP_BUILD_HELPER_REVISION` (plus the existing image fields). All
  three must be present together for every build; mixed or partial sets fail
  closed. Manifests require version 2. The helper and bundle advertise the
  additive capability
  `build_manifest_v2: true` and `derived_clean_v1: true` while keeping helper
  protocol 1, renderer `computemcp-slurm-renderer-v3` and current
  `bundle_revision = 8` (revision 3
  added the additive `job_artifacts_v1` retrieval capability, revision 4 added
  `data_source_create_v1`, revision 5 added `placement_overrides_v1` and
  renderer `computemcp-slurm-renderer-v3`, revision 6 added the closed
  `nodes` inspection kind and `nodes-delimited-v1` parser, revision 7 added
  the explicit `sacct` node-failure accounting fields and
  `sacct-delimited-v4`, and revision 8 adds `test_only_placement_verify_v1`
  with helper TEST_ONLY srun-placement verification for queue-gated placement
  overrides; older deployed
  revision 2/3/4 manifests remain accepted, with missing capabilities failing closed for
  their operations).
- **Publication and retention:** fakeroot and clean artifacts stage under a
  hidden same-filesystem directory
  `<environment-dir>/images/.staging-<generation>.XXXXXX`, fsync key files,
  manifest and directories, then atomically rename into
  `<environment-dir>/images/<generation>` under
  `<environment-dir>/images/.generation-<generation>.lock` so the final
  directory is never incomplete. Interrupted staging is left for operator
  inspection and is neither reused nor cleaned by another owner. An existing
  generation verifies manifest version and digest and fails closed on partial
  or incompatible artifacts. Old generations stay intact for running jobs;
  each frozen job keeps its original `COMPUTEMCP_IMAGE_DIR`/generation after a
  config change or rebuild. Rotating the queue-local host pin changes the
  deployment digest, not the recipe revision or generation.

### 2.6 Queue limits and node ceilings

A v2 runnable queue separates physical node shape from the per-job queue
ceiling. A four-GPU machine capped at two GPUs remains a four-GPU machine for
CPU and memory proportionality. Write ceilings under
`[targets.<target>.queues.<alias>.limits]`:

```toml
[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"

[targets.rosi.queues.gpu-v100.node]
cpus = 48
gpus = 4
memory = "300000M"

[targets.rosi.queues.gpu-v100.limits]
nodes = 2
time = "12:00:00"
```

Rules:

- `limits.nodes` and `limits.time` are mandatory. Keep `default-time` on the
  queue table, never inside `limits`; `default-time` must be less than or equal
  to `limits.time`. Environment walltimes must also stay within the cap.
- `limits.gpus-per-node`, `limits.cpus-per-node` and `limits.mem-per-node` are
  optional and independent. An omitted per-node cap is derived from the
  resolved queue or inherited `node` shape on every reload; an explicit value
  stays an explicit absolute ceiling even when it equals today's hardware.
- Omission tracks hardware: a 4 to 8 GPU upgrade permits 8 GPUs when the cap is
  omitted, and keeps 4 GPUs when `gpus-per-node = 4` is pinned. A hardware
  downgrade below a pinned cap fails load. Config editing preserves explicit
  equal-valued pins.
- Explicit `gpus-per-node = 0` is valid for CPU-only hardware and never falls
  back to the node shape. Counts are bounded integers; booleans are rejected.
- Target and queue-local `.node.memory` values must be non-empty Slurm memory
  strings (`K`/`M`/`G`/`T`, optional `i` and trailing `B`); a bare integer in
  TOML is rejected at load. Manual Slurm option values follow the shared
  strict validation for both schemas: floats, tables, dates, `null` and arrays
  containing bool or float are rejected at config load and again at render.
- A cap may not exceed the resolved hardware shape or the target
  `allocation.max-nodes` safety ceiling. The effective planning node ceiling is
  `min(limits.nodes, allocation.max-nodes)`. A request above a cap fails
  `plan_invalid`; configuration validation never clamps or silently lowers
  defaults.
- Queue limits constrain one job. They are not client concurrency quotas or
  pool limits. Client queue `max-jobs`, target safety ceilings and pool limits
  remain separate. Queue test-only policy remains independently configured and
  is never filled from hardware or limits.
- Error diagnostics name the full config path, the environment, the default or
  two-node validation plan, and the conflicting dimension or cap.

A restricted V100 example replaces the queue's single `limits` table and keeps
a compatible benchmark environment:

```toml
[targets.rosi.queues.gpu-v100.limits]
nodes = 1
time = "12:00:00"
gpus-per-node = 2

[targets.rosi.queues.gpu-v100.environments.benchmark]
gpus-per-node = 2
```

Sibling queues resolve independently; do not inherit V100 limits or shape into
an H100 queue:

```toml
[targets.rosi.queues.gpu-h100.node]
cpus = 128
gpus = 8
memory = "1024000M"

[targets.rosi.queues.gpu-h100.limits]
nodes = 1
time = "04:00:00"
```

Compatibility:

- Only the nested `limits` table is accepted. Flat or sibling cap keys and
  mixed spellings are rejected, including across merged include files, so a
  lost restrictive line cannot widen privileges. Unknown nested keys,
  non-table `limits`, wrong types and `limits` elsewhere (recipes,
  environments, presets, client grants) fail with full paths.
- Config writers (`setup` renderers, drafts and draft installer artifacts) write
  nested `limits` only. Wizard per-node caps stay omitted to track hardware;
  drafts and conservative computed caps remain explicit.
- Authorized v2 managed previews add a top-level `queue_limits` summary from
  the same frozen policy used for the plan: `max_nodes`, `effective_max_nodes`,
  `max_gpus_per_node`, `max_cpus_per_node`, `max_mem_per_node_mib` and
  `max_time_minutes`. It is additive to `planned`/`effective_plan` and exposed
  consistently by HTTP, MCP and `gatewayctl` text output. Stubs and test
  probes omit it. Raw omission/pin metadata is not exposed or signed.

## 3. Client access trees, limits and shared use

Client v2 keys are `token`, `token_hash`, `label`, `access`,
`resource_limits`, `admin` and `presets`. Removed v1 client grant keys are
rejected. Every client requires `access` (it may be empty). Tokens and credentials stay on
the client or in the tokens file and never appear in access trees.

`clients.<id>.access.<target>` accepts:

| Key | Meaning |
|---|---|
| `max-jobs` | Non-negative integer (default 1, at most the policy count bound). `0` disables new private starts for this target. |
| `shared-create` | Boolean (default `false`). At load, `true` requires a canonical Slurm target with a pinned runnable `shared-queue` that has a default environment, positive target and queue `max-jobs`, `shared-use = true`, and a named grant for that default environment. |
| `queues.<alias>` | Explicit queue entry. Rights are additive only within listed aliases; an omitted alias is hidden. |
| `environment-limits.<name>` | Optional target-wide private-job cap across all queues for one recipe/local environment name. It grants no access and must name a known target recipe or local environment. |

`clients.<id>.access.<target>.queues.<alias>` accepts:

| Key | Meaning |
|---|---|
| `environments` | Array of local environment names made runnable on this queue. Missing or empty means no runnable environment, even if `max-jobs` is positive. Unknown, duplicate or wildcard names are rejected. |
| `max-jobs` | Optional non-negative integer. Omitted inherits the target cap; effective value is `min(queue, target)`. `0` disables new private starts on the queue. A positive explicit value on a stub, or without environments, is rejected. |
| `test` | Boolean (default `false`). Requires a `Q.test` policy on the target queue. Never grants submission. |
| `associations` | Boolean (default `false`). Requires `own-associations` in `T.slurm.inspect.fields`. Exposes only approved own-account associations. |
| `shared-use` | Boolean (default `false`). Requires a runnable queue and a named environment grant; permits attach/use of the fixed shared plan. Creation needs `shared-create` as well. |

Limits are private-job caps:

- The displayed `max-jobs` counts private pending, running, cancelling and
  uncertain allocations, not attaches, previews or tests.
- A queue cap never raises its parent target cap. `0` at either scope blocks new
  private starts.
- Lowering a cap blocks new work; it never cancels or releases active work.
- Shared jobs are charged once physically to the pool/partition and are
  separate from displayed private caps; shared slots never consume private
  target, queue, environment or alias slot counters.
- Canonical reservations use `(client, target)`, `(client, target, queue)`,
  `(client, target, environment)` and `(client, alias)` tuples; environment
  limits are target-wide across queues for the same client. Concurrency
  checks, reload, restart, reconciliation and release use the guarded durable
  accounting from the managed Slurm layer. These private slot counters apply
  only to `kind = "private"` jobs: a full private target/queue/environment
  slot set never blocks shared creation, which remains gated by `shared-use`,
  `shared-create`, positive allowances and the pool/partition/client resource
  charge.
- Rejections distinguish `job_limit_exceeded`, `queue_quota_exceeded` and
  `environment_quota_exceeded`; sanitized status/usage distinguishes quota
  exhaustion from missing hardware.
- `resource_limits.<pool>` narrows pool maxima using the five resource
  dimensions; omitted dimensions inherit and a client value may exceed a
  partition cap as long as it does not exceed the pool maximum. Effective
  per-dimension limits are `min(pool maximum, partition cap, client limit)`,
  so a higher client value is clamped. `max-total-memory` accepts zero or a
  whole-MiB integer/quoted K/M/G/T memory string such as `"512000M"` and is
  stored as integer MiB. Partition memory accepts zero (`0` or `"0"`) or a
  whole-MiB quantity and setup renders positive partition values quoted as
  `"<MiB>M"`; positive client `resource_limits` memory renders as integer MiB
  and zero client memory renders quoted `"0"`. Queue/test memory caps still
  require at least 1 MiB. The same spelling works with
  enrollment/live-approval input, `--resource-limit
  POOL:max-total-memory=512000M`, setup limit rendering and client-append
  writers. Those writers validate pool names as literal
  identifiers, accept only the five dimensions and reject integer counts above
  the pool maximum or the policy count bound.

Shared jobs:

- The fixed `T.slurm.shared-queue` and its queue default environment are pinned.
  Preview/attach requires `shared-use` on that queue plus the named local
  environment grant.
- Creation additionally requires `shared-create = true` and positive target and
  queue allowances, with `shared-create = true` validated at config load
  (`shared-queue` must be runnable with a default environment, `shared-use =
  true` and the named default-environment grant present). There is no implicit
  creation through PTY, exec, file operations, connect or route refresh.
- Overrides, root-mode/home changes and different requested environments are
  rejected. Attachment checks the persisted environment/deployment identity:
  preview compares the active shared job's frozen identity digest with the
  requested plan, so rotating the host pin, `home_base` or
  `container.storage-root` reports `shared_reuse = false` with
  `settings_conflict = true`, and `/shared` returns `shared_profile_conflict`
  (409) while the old job stays active. After it terminates, a new shared plan
  and job are created with the new identity.
- A shared queue must be a full queue with a default environment; stubs cannot
  be `default-queue` or `shared-queue`.

### 3.1 Admin identity

`[clients.<id>] admin = true` is an explicit boolean (default `false`). It
authorizes administrator-only gateway routes such as reload, enrollment
listing/approval, draft export/installer and operator views, and synthesizes
full target, queue, environment and private-job access across every configured
target without `[clients.<id>.access.<target>]` entries. It bypasses
client-level slot grants and resource-limit ceilings; site/pool-level caps
still apply. It is never implied by access entries or wildcard target access:
`admin = true` never sets a wildcard ACL, never grants alias rights, and never
exempts the client from site/pool ceilings.

- Administrators set `admin = true` explicitly; wildcard access never implies
  administration.
- Bootstrap emits an explicit `admin = true` for its operator client and
  `admin = false` for other generated clients; the operator client gets full
  target/queue/environment access immediately without editing its access tree.
- Enrollment, approval and `append_client` accept no administrator field and
  never create or elevate an administrator. A wildcard enrollment target list
  yields `admin = false`; only a reviewed local config edit sets
  `admin = true`.
- Admin cleanup of another client's job requires an explicit administrator
  principal; full target/queue/environment access across configured targets
  comes from `admin = true`. Wildcard target access alone is not
  administration.

### 3.2 Locked target preset definitions and inheritance

Locked target presets are config v2 only. A preset selects a physical target
and optionally a queue and environment, then fixes request values the caller
cannot change. It is not another target deployment, environment or security
policy. A limit is a ceiling; a preset lock is equality. A preset definition is
a usable parent template and not an implicit grant.

The closed registry has 9 leaf paths: `target`, `queue`, `environment`,
`allocation.nodes`, `allocation.mode`, `allocation.gpus-per-node`,
`allocation.cpus-per-node`, `allocation.mem-per-node` and
`slurm.sbatch.time`. `target` selects the physical target and the other 8 are
lock paths; `inherits` is a definition-level parent selector rather than a leaf
path:

| Path | Meaning |
|---|---|
| `target` | Required on a root definition. Must name a real physical target, never a preset alias. Immutable in descendants. |
| `inherits` | Definition-level selector: exactly one existing parent alias instead of `target`; not a leaf path. Forward references are allowed. |
| `queue` | Optional queue alias under that target, not a partition string. |
| `environment` | Existing queue-local environment name. Requires an effective fixed queue. |
| `allocation.nodes` | Positive integer node request. |
| `allocation.mode` | Existing managed allocation mode. Must match the resolved configured mode and exclusivity. |
| `allocation.gpus-per-node` | Non-negative native per-node GPU count; zero only where the planner proves a CPU-only plan. |
| `allocation.cpus-per-node` | Positive native per-node CPU request. |
| `allocation.mem-per-node` | Exact memory grammar and units, compared as canonical MiB. |
| `slurm.sbatch.time` | Existing exact whole-minute walltime validator, mapped to the managed walltime parameter. |

Example definitions:

```toml
[presets.rosi-base]
target = "rosi"
queue = "gpu-v100"
environment = "development"
slurm.sbatch.time = "02:00:00"

[presets.rosi-short]
inherits = "rosi-base"
slurm.sbatch.time = "00:30:00"
allocation.nodes = 1
allocation.gpus-per-node = 1

[presets.rosi-scaling]
inherits = "rosi-base"
slurm.sbatch.time = "01:00:00"

[presets.rosi-benchmark]
target = "rosi"
queue = "gpu-v100"
environment = "benchmark"
allocation.nodes = 1
allocation.gpus-per-node = 4
slurm.sbatch.time = "06:00:00"

[presets."rosi.quick"]
target = "rosi"
slurm.sbatch.time = "00:15:00"
```

Rules:

- Definitions use strict TOML tables at every depth. Unknown or forbidden keys
  are rejected, including `node.*`, hardware facts, `limits`, partition,
  account, QoS, stages/mappings, routes, pools, SSH, host keys, paths,
  usernames, image, provision-env, module commands, hooks, secrets, raw
  `slurm.srun`/`sbatch` options and flat aliases such as `time`. A quoted literal
  key `"slurm.sbatch.time"` is rejected in place of nested tables.
- Types and names are strict. Booleans are not integers, counts and durations
  are bounded, unsupported precision is rejected rather than rounded, empty or
  invalid names fail, and aliases use the same safe identifier grammar as
  targets. Durations are quoted TOML strings (`"00:30:00"`, `"MM:SS"` or a
  quoted whole-minute string such as `"30"`); a bare TOML integer such as
  `max-time = 30` is rejected. Literal dots require quoted TOML components such as
  `[presets."rosi.quick"]`; identifiers are never split on dots. Alias names
  must not collide with real target or selector names.
- Inheritance is a single-parent graph. Resolution allows forward references,
  rejects missing parents, cycles and depth above 16 definitions inclusive, and
  merges only explicitly present typed leaves. There is no null/unlock, list
  merging, multiple inheritance or implicit environment default in the lock
  set. A parent edit changes child provenance and binding digests.
- A child that changes `queue` must explicitly replace any inherited
  `environment`. Every inherited resource is revalidated. A preset with
  `environment` and no fixed queue is rejected.
- Definitions and grants are validated against runnable state. Discovery-only
  stubs, unknown workflows, impossible fixed shapes, out-of-policy times,
  cap violations and invalid effective pairs fail config load. Per-grant
  candidate evaluation uses the same pure policy checks as preview; a grant
  with no authorized compatible candidate is rejected. Valid (queue,
  environment) candidate pairs are persisted with the loaded policy; open and
  fixed alias discovery and authorization intersect explicit grants with those
  validated candidates, and a candidate that fails validation is excluded from
  discovery and returns `not_found` rather than a planner or mode error. Config
  validation never submits, connects, enrolls a pin or silently selects a
  different pair.
- Grants are never inherited. A parent definition without its own grant is
  hidden from discovery and denied to callers.

### 3.3 Preset grants, authorization and accounting

`[clients.<id>.presets.<alias>]` is a closed grant table with the mandatory
positive integer key `max-jobs` only, not exceeding the client's effective
target ceiling. A missing grant denies. A grant table missing `max-jobs` or
carrying unknown keys, an unknown alias, a missing anchor or a disabled scope
is rejected. The physical budget anchor
`[clients.<id>.access.<target>]` is required even for alias-only clients; it
grants no runnable queue by itself and keeps the v2 rule that a target anchor
alone has no default queue.

```toml
[clients.ci]
label = "Restricted CI"

[clients.ci.access.rosi]
max-jobs = 2

[clients.ci.presets.rosi-short]
max-jobs = 1

[clients.ci.presets.rosi-benchmark]
max-jobs = 1
```

A direct client with access to `rosi` can still submit other direct requests;
grants for mandatory restrictions must not include unrestricted direct queue
access.

| Request | Required access |
|---|---|
| Physical target | Unchanged direct v2 grant and normal queue/environment checks. |
| Alias fixing both queue and environment | Explicit alias grant and physical budget anchor, with the pair present in the load-time validated candidates. This is an independent grant for exactly that pair. A missing direct queue entry does not veto it. If an explicit direct queue entry exists for that queue, its environment grant and positive effective budget must also be satisfied or config load is rejected. |
| Alias leaving queue or environment open | Explicit alias grant, physical budget anchor and existing direct authorization for the entire selected pair, intersected with alias locks and the load-time validated candidate pairs. Never inherit all queues from a target anchor. |
| Shared jobs, raw Slurm, inspection, drafts, provisioning, enrollment, login or administration | Denied for aliases. These require physical permissions and their own supported interface. |

Authorization and execution rules:

- Resolve the submitted selector once against one immutable snapshot. Keep the
  requested selector separate from the physical target for the whole job.
  Unknown or unauthorized selectors return the existing non-enumerating
  `not_found`; an authorized alias on a denied surface returns
  `operation_denied`. Private preview and private submit authorize the alias
  selector before parsing the request body, so an ungranted alias with a
  malformed body still returns the same 404 as an unknown target, while an
  authorized alias with a malformed body returns 400. Never retry as direct
  access after an alias failure.
- Alias operations are private preview and private submit only. Shared preview
  or start, raw inspection, scheduler tests, drafts, installer preview/apply,
  enrollment, host-key enrollment/adoption, target open/connect/refresh/stop,
  login and administration routes deny aliases. Job-scoped job status, list,
  exec, transfer and stop use stored job identity; an alias selector with
  exec/files/sessions requires an explicit matching stored `job_id`, otherwise
  it is denied. A preset-only client can use and stop its own persisted job
  without direct target access. A sibling job or client is denied even when it
  shares the physical target. Removing a direct grant does not revoke a
  separate fixed alias grant; operator output must reflect that distinction.
- Admin identity or wildcard target access never grants alias rights. Alias grants
  never imply admin, shared-use, test, draft or inspection rights. Enrollment
  never creates aliases. Any client/server target allowlist, including
  handshake `--system`, applies to the requested selector string; an alias
  cannot evade an allowlist by resolving to its physical target.
- Preserve omitted versus supplied values across HTTP, MCP and CLI. Collect
  every spelling before map conversion and reject duplicate or conflicting
  representations, including repeated `--set`, before planning. Explicit
  incompatible `null`, `false`, zero or container values on a locked path fail
  with `preset_locked`; booleans, floats and sub-minute or sub-MiB precision
  are unsupported precision and are never rounded into equality.
- A single explicitly supplied normalized value equal to a lock is accepted
  once. A different value, including a smaller value, fails with
  `preset_locked` (HTTP 422) naming the canonical path and a safe reason such
  as `value_conflict`, `unsupported_precision`, `invalid_value` or
  `planner_mismatch`. Error text never includes the caller value, hidden policy
  or other clients' bindings. A structurally valid lock that exceeds a
  tightened policy cap fails `plan_invalid` (422), not `preset_locked`.
- Inject locks as explicit requests before environment defaults, resource
  derivation and full-node expansion. Ordinary planner validation and rendering
  remain authoritative. Verify the final plan and structured `sbatch`/`srun`
  arguments against every lock: queue, environment, walltime, nodes, mode,
  CPU, memory and per-node GPU equality with uniform-shape proof. Reject
  alternate GRES spelling, implicit full/exclusive expansion, generated script
  options or any rendering that changes a lock. A one-GPU-per-node lock alone
  is not a one-GPU total job limit. Never dispatch when equality cannot be
  proved.
- Accounting keeps existing physical target, queue, environment and pool keys
  and adds an active `(client, alias)` counter bounded by the grant
  `max-jobs`, keyed to the alias's physical target. Aliases never create
  separate target budgets. Direct jobs and all aliases compete for the same
  physical target, queue, environment and pool capacity. Count each active,
  submitting and uncertain job once per applicable scope, check idempotency
  before charging, release terminal jobs exactly once, and return
  `preset_quota_exceeded` (HTTP 409) when the alias grant is exhausted. When an
  alias is retargeted, old-target jobs remain charged to the old physical
  target and no longer consume the retargeted alias grant; unsent old-target
  intents still fail the dispatch authorization recheck, while dispatched old
  jobs stay isolated and cleanable. Existing quota codes remain for physical
  scopes. For a strict aggregate queue ceiling across multiple alias-only
  grants, use a physical budget cap if supported or constrain target ceilings
  and grant totals conservatively; never add direct execution rights just to
  set a cap.
- Persist schema-4 managed job provenance with the requested selector, alias,
  binding digest, lock digest and parent chain before side effects. Request-id
  equivalence includes selector and binding: the same ID through another alias
  or direct access is a conflict, and a matching retry returns the original job
  without replanning. Recheck authorization, the current snapshot revision and
  the frozen binding after all capability awaits with no await gap before
  transport submit; revocation or changed parents abort an unsent intent and
  release once, never redirect a queued intent and never resubmit an uncertain
  job. Submitted jobs stay under their original bindings and visibility follows
  the stored schema-4 identity, so owners keep list/refresh/status access after
  retargeting or grant revocation and sibling-target masquerading is rejected.
  Owner cleanup works regardless of the current alias target; administrator
  cleanup uses the stored old physical target identity under the explicit
  admin identity (or an internal operator principal). Older records load as
  direct jobs only; malformed new records are rejected.

### 3.4 Preset discovery, preview and error surfaces

- Target discovery and capability summaries add granted aliases only, as
  `presets` entries under the physical target. Each entry carries the alias,
  physical target, fixed or open pair, safe locks and lock paths, `max_jobs`,
  binding/lock digests, load-time validated permitted choices, `runnable` and
  `can_submit`. Ungranted parents, hidden queue inventory, credentials, hooks,
  pins and parent chains stay hidden. The physical anchor remains listed as a
  non-runnable target with no default queue. Capabilities reuse the existing
  `preview`/`submit` operations plus the additive `presets` map rather than a
  new native Slurm command. Inspection, draft and discovery capabilities
  require at least one visible queue: anchor-only and alias-only clients
  advertise no `inspect`, `drafts`, `discover_partitions` or
  `own_associations`, while a granted alias still advertises `preview`/`submit`.
- Preview keeps existing physical response fields and adds `selector`,
  `physical_target`, `preset`, `preset_locks`, `preset_binding_digest`,
  `preset_lock_digest` and `budgets`. `preset_locks` uses canonical typed
  values: integer counts and MiB, integer minutes for time, and strings for
  mode, queue and environment. `budgets` contains `target`, `queue`,
  `environment`, `preset`, `preset_slots` and `pool` remaining counts;
  `quota_remaining` adds `preset_slots`, and `quota_available` accounts for
  alias slots. Budgets come from the same frozen snapshot as the plan, never a
  fresh lookup after reload. Preset slot usage counts schema 4, 5, 6 and 7
  records whose stored physical target matches the planned physical target,
  matching the jobs usage report; retargeted aliases stay charged to their old
  target and schema-3 direct records never consume preset slots. Direct-request fields
  and byte-stable summaries remain unchanged.
- Preview quota fails closed like admission: an active record that is not
  charged reports `unavailable` with `code = "state_inconsistent"`, and a pool
  member record whose `pool_id` differs from the member pool marks that pool
  unavailable instead of treating the capacity as free.
- The requested selector is passed in existing `target` fields for CLI, MCP
  and HTTP managed private preview/submit. There is no separate `preset` MCP
  argument, no new native Slurm command and no alias-specific job route.
  Agent-facing examples use the alias as `target` with typed overrides:

```bash
computeMCP-gatewayctl target-sbatch rosi-short --dry-run
computeMCP-gatewayctl target-sbatch rosi-scaling --set nodes=2 --dry-run
computeMCP-gatewayctl target-sbatch rosi-short --set gpus-per-node=2 --dry-run
```

```json
{"target": "rosi-short", "kind": "private", "overrides": {"nodes": 1}, "walltime": "00:30:00"}
```

The third command is denied before contacting Slurm because it conflicts with
`allocation.gpus-per-node`. An open alias selects among directly authorized
pairs only:

```json
{"target": "rosi.quick", "queue": "gpu-h100", "environment": "development"}
```

Changing the walltime to `00:10:00` fails on `slurm.sbatch.time`; selecting an
ungranted pair fails authorization. Do not use a real submission to validate
examples.

- Deploy the new gateway before installing a config with presets. Older strict
  parsers reject the new root and client preset tables instead of silently
  ignoring locks. Older job readers reject schema 4 records; drain or finish
  affected records before downgrade. Preset support requires no helper, mux or
  bundle protocol change: helper protocol 1, mux version 3 with minimum
  protocol 3, bundle revision 8 and renderer
  `computemcp-slurm-renderer-v3` remain current. Revision 3 added the additive
  `job_artifacts_v1` capability for headless artifact/log-paging retrieval,
  revision 4 added `data_source_create_v1` and `DATA_CREATE_SOURCE` for
  pending-request approval of a missing single-level source, revision 5 added
  `placement_overrides_v1` and renderer `computemcp-slurm-renderer-v3`, and
  revision 6 added the closed `nodes` inspection kind and parser
  `nodes-delimited-v1`, revision 7 added the explicit `sacct` node-failure
  accounting fields and `sacct-delimited-v4`, and revision 8 adds
  `test_only_placement_verify_v1` with helper TEST_ONLY srun-placement
  verification; deploy the gateway before bundle revision 8 because an old
  gateway rejects the unknown `test_only_placement_verify_v1` manifest key
  fail-closed, and a new gateway rejects an old manifest through the parser v8
  and `inspect_kinds` contract mismatch for typed operations.

## 4. Discovery stubs and scheduler test policy

A queue table is a discovery-only stub when it is empty or contains only a
subset of `partition` and `test`:

```toml
[targets.rosi.queues.cpu-new]

[targets.rosi.queues.next]
partition = "gpu-next"

[targets.rosi.queues.next.test]
pairs = [{account = "project123", qos = "normal"}]
max-nodes = 1
max-gpus-per-node = 1
max-cpus-per-node = 16
max-mem-per-node = "64000M"
max-time = "00:10:00"
max-attempts-per-draft = 5
min-interval-seconds = 15
```

- An absent `partition` on a stub uses its validated literal alias. A misspelled
  key, half-finished runnable queue, or extra field is rejected.
- Stubs never inherit `T.node`, stages, allocation or an environment default.
  They cannot be selected as `default-queue`, cannot select an environment, and
  cannot run `shared` or private submissions. Canonical Slurm targets
  (including stubs) reject `provision_command` and are route-open only.
- Inspection is scoped to configured, visible queues and stubs; there is no
  wildcard or unscoped partition discovery (`@all-visible` is defined only as
  a rejected sentinel, not an implemented scope). A minimal inspection-only
  target therefore accepts one or more stub tokens (`ALIAS=PARTITION` or
  `PARTITION`) and can inspect only those stub partitions. See
  [`examples/minimal-inspection.toml`](../examples/minimal-inspection.toml).
  Managed `slurm.sbatch` and `slurm.srun` stages share the expanded allocation
  allowlist, accept long option keys only (`ntasks` is the only accepted
  task-count key and short `n` is rejected), reject submission-only options and
  array values, and reject unlisted/prohibited options; a target-level `login`
  key is rejected; exclusive allocation requires a queue-local node
  shape matching the base physical node; stage option order changes rendered
  argv and the order-sensitive plan digest while the policy revision compares
  semantic key-sorted canonical JSON. v2 SUBMIT requires non-null validated
  `constraints` and `partition` bindings (`missing_constraints`/
  `partition_required`, no legacy omission path), validates them with the
  frozen settings (including exact provision-env hooks), and reserves up to
  10 s for sbatch after prepare (leaving at least 1 s for prepare; sbatch capped
  at 10 s with a 1 s floor).
- Inspection operations live only in `T.slurm.inspect.operations`. When a
  present `T.slurm.inspect` table omits `operations`, all five closed
  operations (`partitions`, `jobs`, `accounting`, `diagnose`, `nodes`) apply,
  so `nodes` is enabled by default for a present inspect table without an
  explicit list; an absent `T.slurm.inspect` table still leaves inspection
  disabled. An explicit `operations` list omitting `nodes` opts out of node
  inspection (existing four-operation lists keep their exact behaviour and
  canonical revision), and a list containing `nodes` enables it. The setup
  wizard renders the default `operations` line commented so generated target
  TOML uses this opt-out default. Each `nodes` call additionally
  requires an explicit caller queue alias that is authorized and intersects
  returned rows with that queue's authorized partition (rows outside the
  authorized partition are omitted). Node-level visibility within the
  partition remains site-controlled by Slurm filtering and `PrivateData`,
  and malformed rows or `%E` reasons fail closed. Discovery fields live only in
  `T.slurm.inspect.fields` (`partition-limits`, `node-shapes`, `gpu-types`,
  `own-associations`). Per-queue test policy lives
  only in `Q.test`. `Q.test` assoc pairs/accounts/qos support only the literal
  `@site-default` sentinel for a site-default dimension (full runnable queues
  only, not stub test tables); concrete names never
  widen to a site default, legacy `@site-account`/`@site-qos` authorize
  nothing, and sentinels are skipped in draft candidate expansion. Omitted
  `max-attempts-per-draft`/`min-interval-seconds` inherit global `[drafts]`
  defaults dynamically when effective limits are evaluated; explicit queue
  values override them. The draft matcher delegates to the same policy matcher.
- Config load enforces inspection `timeout-seconds` 1..120 and
  `max-output-bytes` 1..1048576, pagination `max <= 500`, exact
  rational whole-MiB memory parsing, bounded duration text (huge input is a
  validation/`invalid_request` 400 failure), and full-string identifier/key
  validation (trailing newlines rejected).
- Two empty tables have distinct jobs: the target stub registers the physical
  partition; a client `access.<target>.queues.<alias>` entry grants scoped
  discovery. Inspection also requires configured `T.slurm.inspect` and the
  requested operation. Neither entry alone grants inspection.
- Client queue entry rights: absent hides even the name; empty entry grants
  filtered inventory and offline draft only; `associations = true` adds
  approved own-account associations when the field is present; `test = true`
  adds a bounded scheduler test when `Q.test` exists; environments plus
  `max-jobs` add runnable rights.
- A `test` grant requires `Q.test` and an approved pair/bound. It never implies
  submission. A test-only user can validate a draft without any runnable
  environment; configured environment tests require that environment grant and
  never create a job.
- Promoting a stub to a full queue does not change any client's rights. Grants
  remain explicit.
- Two logical aliases may map to the same physical partition with separate
  grants. Physical partition selectors that match more than one visible alias
  are rejected as ambiguous; callers must use a logical alias. Grants are never
  unioned across aliases.
- Minimal inspection-only targets omit `[container]`, image, runnable queues,
  environments, node, allocation and stages; they render route fields,
  `[bundle]` with an explicit `deploy-dir`, `[slurm] resource-pool`, active
  `[slurm.inspect]` and stub queues only.
  `computeMCP-gatewayctl --add-target --minimal` and
  `computeMCP-gatewayctl target-add --minimal` collect that shape; `--minimal`
  requires one of those two target-add forms. `admin = true` synthesizes full
  target/queue/environment and private-job access across configured targets,
  while non-admin clients still need explicit `[clients.<id>.access.<T>]`
  entries: an empty queue entry grants filtered inventory and offline drafts
  only until a queue grant adds `associations = true` or a full runnable queue
  and environment grant is configured. Drafts from a container-less source report
  `container_runtime_required` and `environment_image_required` as unresolved
  operator edits.
- Offline drafts generated from discoverable but non-submittable targets/queues
  contain a canonical local config fragment, a separate proposed grant patch,
  pending trust status and validation digest. Drafts omit host pins, hooks,
  secrets and protected paths, never install, and never grant access. Pending
  trust does not by itself block applying a complete fragment, but a canonical
  environment without a pin fails closed at connection/attach until the
  operator enrolls/verifies the pin.
- A client-proposed association is provisional/provenance
  `association_source=client-proposed` with unresolved marker
  `association_operator_confirmation_required`; the draft stays incomplete, has
  no installer artifact, cannot be tested, and export/installer preview/apply
  fail 409 `unresolved_artifact`. Only an administrator (`admin = true`,
  which grants full target/queue/environment access across configured targets) may confirm via
  `POST /v1/targets/{target}/drafts/{draft_id}/confirm`
  (`{"revision": N?}`) or the admin-only `association_confirmed` create field;
  non-admin attempts return 403 `operation_denied` (clients cannot
  self-confirm). Confirmation is idempotent for the current revision and changes
  provenance to `client-proposed-operator-confirmed`; non-current or legacy
  drafts (missing server-side confirmation context) fail closed with
  `stale_draft`. Draft export/validation checks the current source revision and
  fails 409 `stale_policy` when the source target config changed; the revision
  digests all render-affecting source inputs (credentials/host-key settings,
  connect/provision/close commands and modes, transport/container/bundle/slurm
  stages, recipes and queue-environment build revisions, limits, names and
  scalars), so rotating a client key blocks stale export/install; installer
  preview/apply rechecks the embedded `# draft source target/revision` binding
  and fails 409 `stale_revision`. Native
  `association` matching uses the test policy including `@site-default`;
  `own_associations` pagination is read completely and fails closed on
  unavailable/incomplete/repeated-cursor pages (policy candidates only, no
  guessed billing; cursor-cap pages return `incomplete = true` with
  `code = cursor_max_offset_exceeded` and fail draft enumeration closed).
  Drafts use advisory per-principal index files (listing reconciles valid
  untracked records and prunes expired orphans), 3600 s prune grace,
  a cross-draft rolling attempt ledger keyed per principal/target/partition and
  an explicit state root; corrupt attempt state fails `rate_state_unavailable`,
  and `process-kill-grace-seconds = 0` is honored. Path-collision checks avoid
  revealing foreign target names and treat root `/` as overlapping every
  absolute path.

## 5. Deployment identity, root modes and homes

The deployment root is the existing `T.container.storage-root` (`S`). Let
`D = S/<target>/queues/<queue>/environments/<environment>` using validated,
traversal-free components. Paths are host paths on the cluster filesystem:

```text
D/images/<generation>/sandbox/                         protected build template
D/images/<generation>/base.sif                         verified clean artifact
D/images/<generation>/manifest.json                    immutable provenance (format v2)
D/images/<generation>/identity/dropbear_ed25519_host_key  protected Apptainer host identity (0700 dir, 0600 key)
D/images/<generation>/identity/ssh_host_ed25519_key       protected Docker host identity (0700 dir, 0600 key)
D/writable/<generation>/agents/<client>/sandbox/       persistent private root
D/writable/<generation>/agents/<client>/sandbox.writer   shared-storage writer marker
D/writable/<generation>/agents/<client>/sandbox.readers/<job_id>  shared-storage reader marker
D/writable/<generation>/shared/sandbox/                shared job root
D/writable/<generation>/shared/sandbox.stamp           derived clean source stamp
```

Homes live outside `D`. When `T.home_base` is unset, the environment home base
is the disjoint sibling
`<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
(the direct provision and container shell fallback uses
`<storage-root>-homes/<deployment_id>`); when `T.home_base` is set, it
resolves once to
`<home_base>/<target>/queues/<queue>/environments/<environment>`. Below that
base, shared jobs use `shared/` and private client X uses `agents/X/`. A
bare storage root `/`, `$HOME` or `~` is rejected at config load and by setup
(the policy resolver also rejects storage root `/` without an explicit
`home_base`).
Permissions are enforced at the host filesystem boundary. Homes are keyed by authenticated
client identity, not container username, persist across jobs and image
generations, and are not copied or deleted by rebuilds. `clean_home` selects a
safe relative subdirectory under the private client home; it neither wipes the
home nor implies clean root mode. Shared jobs reject `clean_home`.

Per-job settings live under `S/<target>/state/jobs/<job_id>/` (for example
`srun-<target>.settings`); mode 0600/0700 alone does not isolate a same-UID
process inside the container. The `storage-root`/state/deploy tree must stay
disjoint from every host home path mounted into the container (the resolved
`home_base`/`clean_home` path, `host_home`, and environment paths): neither
path may be equal, an ancestor or a descendant of the other, and root `/`
overlaps every absolute path. Unset `home_base` derives the disjoint sibling
`<storage-root>-homes` (shell fallback `<storage-root>-homes/<deployment_id>`);
a bare storage root `/`, `$HOME` or `~` is rejected at config load. Canonical layout separation
applies to all v2 container/bundle targets, including non-Slurm/direct targets
and dotted environments, not only Slurm. Config load, bundle resolution
(deploy-layout recheck), the bundle deployment-layout helper and the shell
container/provision helpers reject this overlap in both directions, including
deploy-dir overlap with homes and the target state path (and deploy-dir root
`/`), and home overlap with storage/environment/image/writable paths. The
runtime helpers validate an explicit `COMPUTEMCP_STATE_DIR`/effective state
directory against homes, `home_base`, `host_home`, deploy, environment, image
and writable paths and reject a state directory containing the storage root
(state may live under the storage root). A custom `bundle.deploy-dir` is
validated at config load/bundle layout and protected from homes, while the
shell helpers enforce only the default `<storage-root>/bundle` deploy path.
Same-UID isolation still relies on that path separation and 0600 modes. Draft installer ownership rules: the
configuration must be an ordinary non-symlink file not group/world-writable
and (for a non-root caller) owned by the current user; the configuration root
directory and include directories must be owned by the config owner or root and
must not be group/world-writable; an existing
destination fragment must be owned by the config owner; new fragments, backups
and replacement root files preserve the config owner UID/GID (fchown attempts
fail closed when ownership cannot be matched); failed rollback retains the
fragment and backup when the configuration still references the fragment or
rollback fails. Configuration writers share the persistent sidecar
`<config>.lock` (token files use `<token>.lock`): append client/include/token,
enrollment approval/deny, pin updates, draft installer apply and setup/add-target
writers serialize on it; setup/add-target waits are bounded (default 10 s,
`COMPUTEMCP_LOCK_WAIT_SECONDS` override; invalid/negative/non-finite rejected)
in canonical path order (reentrant), with the entry config lock held across the
transaction (bootstrap then token/operator-token and target include locks;
add-target the target include lock) and atomic rollback; failed writes restore
bytes and keep the lock file so
flock coordination survives process exits (see [slurm-managed-queues.md](slurm-managed-queues.md)).

Container account (`container_user`) precedence is local environment, then
same-named recipe, then target `container_user`, then trusted gateway
`COMPUTEMCP_SSH_USER`, then `ubuntu`. Effective values must match the
non-root username grammar (`^[a-z_][a-z0-9_-]*$`, never `root`). The route login
(`T.user`) is separate and unchanged. The resolved account drives build,
SSH dial, `AllowUsers`/authorized keys, home ownership checks, files, PTY, mux
and reconnect. A mismatch fails closed; never fall back to root, the site user
or `ubuntu`. Account changes require a new generation and a reviewed home
ownership move; homes are never chowned automatically. `container_user` appears
in plan, preview and draft outputs because it affects runtime behavior; true
secrets such as private keys, tokens, host pins and protected paths remain
sanitized/redacted. `container.host_home` and target `clean_home` are part of
the frozen deployment identity and attach/dial rules: rotation forces a new
shared plan and old identities lacking those fields fail closed.
`prepared_sandbox` is a per-job field and not part of the frozen deployment
identity; the default path takes no new start branch and plan and intent
digests include `prepared_sandbox` only when true, so plans without the flag
keep stable digests and jobs store and echo the flag (additive record field, no
schema version bump).

Each canonical managed job builds one job-specific dial target from its
verified frozen deployment identity: the frozen `container_user` and container
host-key trust are used for both direct and mux container dials, protected
settings are cross-checked against the frozen identity and record, and the
route login user, route pin and all other route fields stay untouched. An
explicit frozen `host_key_sha256` is always verified (`host_key_check = "on"`).
When the target policy `host_key_check = "off"` is frozen in the identity and
the environment has no pin, the job dials with verification disabled; this
opt-out is fixed at admission and a later target policy reload cannot make an
old pinless job bypass verification or make an admitted off job verify.
There is no fallback to the current target or global account/pin. A missing
frozen pin without the frozen `off` opt-out fails closed with `pending_trust`;
a mismatched frozen identity fails closed with `identity_mismatch`; an
incomplete managed binding fails with `incomplete_binding`; a configured route
policy `cluster_id` that differs from the record's non-None `cluster` fails
closed with `cluster_mismatch` (HTTP 409 `job ... is not ready (state
cluster_mismatch)`, and managed attach is refused without a transport call).
An unset route cluster or a null record cluster remains allowed. Reload, cache
eviction, reconnect and restart rebuild the dial target from the persisted
identity, so old jobs keep their original account/pin/policy and newly
submitted jobs use the new configuration.

Root mode resolves local environment, then recipe, then target default. An
explicit local/recipe mode rejects conflicting request overrides. Preview and
plan summaries expose both the selected `root_mode` and
`available_root_modes`, an ordered mapping from each selectable mode to its
origin/source: `fakeroot` maps to `local`, `recipe` or `target`, while `clean`
maps to `operator` (configured `clean-image` + `image-digest`) or `derived`
(both keys absent and derived-clean rules hold). Non-Apptainer runtimes,
pinned `host_key_sha256` and explicit image/build-location provenance list only
`fakeroot`; operator clean environments list only `clean: operator`; configured
derived clean environments list only `clean: derived`. The selected mode
remains `root_mode` with its request/config provenance in
`defaults_origin.root_mode`.

- **`fakeroot`** uses a persistent writable sandbox. The protected generation
  template is built once under a generation lock and never modified. Each
  private client (or the shared job) gets its own persistent writable copy from
  the template; concurrent managed writers to the same copy serialize while
  they contend for the writable-sandbox lock on the same compute node, under a
  bounded interruptible wait (honoring `SLURM_JOB_END_TIME` minus a margin
  and/or `COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS`, default 3600 s and maximum
  86400 s; empty/0 uses the default and unparseable Slurm end time is
  ignored; an expired deadline still exits 75 with a timeout message), while
  manual/direct configure/start contention remains exit 75. The lock is an OS
  `flock` on `<WRITABLE_SANDBOX>.lock`; its exclusion holds per compute node
  and does not exclude same-key writers on different nodes where `flock` does
  not coordinate nodes (measured on rosi GPFS: three same-key pairs ran
  concurrently). Clean root mode and non-Apptainer runtimes (Docker/Podman,
  interactive and headless) have no persistent Apptainer writable sandbox and
  run concurrently. Private Apptainer fakeroot jobs with
  `prepared_sandbox: true` are readers: they start the existing persistent
  writable sandbox read-only with `--fakeroot --containall --writable-tmpfs`
  and no `--writable`, write the root filesystem into a per-job tmpfs upper
  layer that is discarded at job exit, never build, configure, update or
  mutate the sandbox, take no sandbox `flock`, skip data-destination cleanup
  and preparation (Apptainer creates missing bind destinations inside the
  overlay), report `writable_concurrency: null` and `queue_behavior:
  parallel`, and are excluded from `active_writers`/`queued_writers` while
  still occupying one private job slot. Before any user code runs, a reader
  proves the overlay fail-closed inside the container: `/` in
  `/proc/self/mountinfo` must have a fstype containing `overlay` (kernel
  overlay or `fuse-overlayfs`) and a rootfs probe file must create and unlink;
  Apptainer silently disables `--writable-tmpfs` on an incompatible lower
  filesystem (GPFS, Lustre, PanFS, DPC), so the reader exits 1 with
  `prepared_sandbox requires a writable tmpfs overlay: <detail>`. GPFS needs
  `fuse-overlayfs` on the compute-node `PATH` and site overlay enabled; there
  is no fallback to `--writable`. The tmpfs upper layer is bounded by
  Apptainer's `sessiondir max size` (default 64 MiB): rootfs writes beyond
  that capacity fail with `No space left on device`, not `Read-only file
  system`. The selected home is mounted at
  `/home/<container_user>`. For the fakeroot template, the Dropbear host key is
  generated inside the staging build sandbox, immediately moved to the
  protected operator-only
  `<image-dir>/identity/dropbear_ed25519_host_key` (directory `0700`, key
  `0600`, regular non-symlink) and deleted from the sandbox tree. Runtime binds
  the identity directory read-only at `/computemcp-identity`; the sandbox
  startscript and fingerprint read
  `/computemcp-identity/dropbear_ed25519_host_key`. Build, start and configure
  fail closed if a key is present in the template or any writable sandbox, the
  protected key is missing/symlink/non-regular/wrong owner/mode not `0600`,
  the identity directory is a symlink/non-`0700`/overlaps the sandbox or
  writable root, or the protected path cannot be created. The agent account
  cannot read or mutate the `0700`/`0600` identity directory. Sites unable to
  guarantee protected storage and the read-only bind must disable fakeroot
  container provisioning; never restore a shared key in a writable layer. The
  fakeroot template uses
  `<image-dir>/identity/dropbear_ed25519_host_key`. For operator clean, the
  prepared SIF keeps its own host identity inside the SIF. For derived clean,
  the snapshot strips host identity and stale Dropbear files and generates a
  fresh key inside the immutable SIF at
  `/etc/dropbear/dropbear_ed25519_host_key` (`0600`, startscript rewritten to
  that in-image path). For Docker, the same generated environment's protected
  identity directory holds an ed25519 OpenSSH host identity
  `<image-dir>/identity/ssh_host_ed25519_key` (directory `0700`, key `0600`,
  public key `0644`; created under a lock and validated as a regular
  operator-owned file). Docker job containers bind that directory read-only at
  `/run/computemcp-identity`; the entrypoint stages a root-owned `0600` copy
  for sshd inside the container. This gives Docker and Apptainer the same
  stable queue-local environment host pin across jobs while the mounted source
  identity stays outside writable container state. Dropbear starts under a
  minimal `/usr/bin/fakeroot` wrapper for
  login/setuid/account switching in the root-mapped user namespace without
  subuid mappings; the configured login shell, SFTP subsystem wrapper and
  headless launchers defensively strip loader keys (`LD_PRELOAD`, `LD_AUDIT`)
  and strip `FAKEROOT*` (including `FAKEROOTFUID`, `FAKEROOTFGID`, `FAKEROOTSUID`, `FAKEROOTSGID`), `FAKED_MODE` and stale
  sudo-fakeroot marker variables and run without a global libfakeroot preload
  while preserving `PATH`, `CUDA_VISIBLE_DEVICES` and a valid
  `LD_LIBRARY_PATH`. Apptainer headless jobs keep `--cleanenv` (host
  environment cleared, image/definition environment preserved) and use a fixed
  POSIX `/bin/sh` launcher that rebuilds `LD_LIBRARY_PATH` at exec time from
  explicit job entries, existing GPU runtime directories
  (`/.singularity.d/libs`, NVIDIA, AMD ROCm and Intel oneAPI paths) and the
  preserved base value, and merges `PATH` from module entries, existing GPU
  tool bin directories, base `PATH` and fixed system directories. Host
  module/MPI variables and a validated absolute-directory `PATH` can be passed
  through the headless `env` map (64 entries / 2048 characters/value / 8192
  characters total); host module trees are not auto-bound, so module
  binaries/libraries must exist in the image, workspace or data mounts. GPU libraries/tools
  (CUDA, ROCm, oneAPI) are image/workspace/data provided; Apptainer exposes
  devices with `--nv` (NVIDIA), `--rocm` (AMD when `/dev/kfd` exists and
  Apptainer is 1.1 or newer) and `/dev/dri` (Intel), without duplicate AMD
  binds or an automatic `/opt/intel/oneapi` host bind. Host device visibility variables
  (`CUDA_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`, `ROCR_VISIBLE_DEVICES`,
  `GPU_DEVICE_ORDINAL`, `ZE_AFFINITY_MASK`, `ONEAPI_DEVICE_SELECTOR`,
  `SYCL_DEVICE_FILTER`) are forwarded when set for headless runs and
  Apptainer interactive starts; Docker/Podman interactive SSH sessions do not
  receive these host visibility variables. Docker/Podman headless runs merge
  `LD_LIBRARY_PATH` and `PATH` with the same explicit/GPU/base order, but
  their base `PATH` is the fixed system PATH passed by `docker_run` rather
  than arbitrary image ENV `PATH` entries. Policy rejects `LD_PRELOAD`,
  `LD_AUDIT`, `COMPUTEMCP_*` and shell-init keys from user `env` maps;
  launchers strip loader keys defensively and strip container/fakeroot keys
  (`FAKEROOT*`, `FAKED_MODE`, `COMPUTEMCP_SUDO_FAKEROOT_ACTIVE`). Explicit
  `ONEAPI_ROOT` values must be absolute normalized paths and a base
  `ONEAPI_ROOT` is preserved in the child environment.
  `configure` installs a non-setuid `/usr/local/bin/sudo` shim for normal
  package and ownership commands (`sudo apt-get`, `sudo dpkg`, `sudo gpg`,
  `sudo tee /etc/...`, `sudo chown ...`), which run under a short-lived
  `/usr/bin/fakeroot` environment.  The shim accepts `-E`, `-H`, `-n`, `--`
  and `-u root`/`-u 0`, rejects non-root `-u` and interactive `-i`/`-s`,
  preserves stdin/stdout and the exit code, strips stale fakeroot variables
  and avoids nested fakeroot; it has no password authentication or setuid bit
  and grants fake root only inside the container namespace.  Use
  `sudo <command>` in the existing session instead of interactive `sudo -i`/`-s`.
  Normal login/headless background processes are clean; do not background
  long-lived work inside a `sudo`/fakeroot command, because descendants inherit
  `FAKEROOTKEY`, loaded `libfakeroot` and the active marker while `faked` exits
  with the outer sudo command, so a later nested `sudo` can hit a dead daemon.
  Keep the outer sudo command alive until background children finish or start
  background builds from the normal login/headless environment.
  Sandboxes carry a runtime contract marker; v2 templates and writable copies
  with an old runtime contract fail closed and must be rejected by
  removing/rebuilding the generation (a bundle update changes the build helper
  revision and thus the deployment generation).  Non-v2 legacy sandboxes are
  upgraded in place by `configure`.
- **`clean`** has two sources selected by the clean configuration fields.
  * **Operator mode** (`clean-image` and `image-digest` both present, or legacy
    settings without `COMPUTEMCP_CLEAN_SOURCE` that carry both keys) requires
    an operator-approved prepared SIF and its expected SHA-256
    (`image-digest`, `sha256:<64 hex>`). The gateway verifies the regular
    non-symlink source and digest, materializes an immutable 0444 `base.sif`
    only if absent, verifies the matching manifest/identity and uses
    `--fakeroot --containall --writable-tmpfs` with disposable job writes. The
    operator clean image may differ from the fakeroot image and never consults
    a fakeroot generation or stamp.
  * **Derived mode** (`clean-image` and `image-digest` both absent) snapshots
    the same environment's fakeroot generation named by the config-only
    `derived_source_revision` (the fakeroot recipe revision). It prefers the
    shared writable sandbox when its `<sandbox>.stamp` is valid and no
    `<sandbox>.writer` marker exists, and otherwise falls back to the fakeroot
    template manifest. Configure verifies the source stamp, or for template
    fallback the fakeroot template manifest. The snapshot is staged under
    `images/.staging-<generation>.XXXXXX`, stripped of host identity, home
    keys, runtime state and stale keys, given `/computemcp/workspace`, a fresh
    internal Dropbear host key and the `/etc/dropbear` startscript path, built
    with `apptainer build --fakeroot`, verified as a regular non-symlink SIF
    that is either owned by the operator account (`chmod 0444`) or root-owned
    from a setuid Apptainer build (accepted only when not setuid/setgid, not
    group/other writable and readable by the operator, and never chmodded; any
    other owner, unsafe mode or unreadable root-owned file fails closed), and
    published atomically under the generation lock. The
    manifest records `clean_source = "derived"`, `derived_source_revision`,
    `source_identity.kind = "derived-sandbox"` with `verified = false`,
    `derived_source = {kind, generation, stamp | "template"}` and
    `sif_digest`. An existing derived generation is reused when kind and stamp
    match and rebuilt in place under the lock when the stamp changes. Start
    and headless run never build and take no generation or writer lock: they
    verify only their own derived manifest, require `base.sif` SHA-256 to
    equal `sif_digest` and, for shared-sandbox sources, require the current
    stamp to match, failing closed otherwise.
  Both modes use `--fakeroot --containall --writable-tmpfs` with disposable
  job writes; `clean` is not a strictly read-only filesystem, does not disable
  fakeroot and does not erase the home. Clean mode never builds a writable
  sandbox. A missing file, digest mismatch, missing/incompatible account,
  malformed or one-key clean config, runtime other than Apptainer, host pin
  or conflicting explicit image/build setting fails closed; an inherited
  generic default is not an explicit conflict. Trusted provisioning must supply
  the scoped SSH identity; a host key embedded in a shared SIF is never cloned.
  Operator clean keeps the operator-prepared immutable SIF's own host identity
  within the SIF; derived clean generates a fresh key inside the immutable SIF.
  A request with `prepared_sandbox: true` under `root_mode = "clean"` or a
  non-Apptainer runtime is rejected with 422 `plan_invalid` (`prepared_sandbox
  requires Apptainer fakeroot root mode`). Settings emit
  `COMPUTEMCP_CLEAN_SOURCE` (`operator` or `derived`) and
  `COMPUTEMCP_DERIVED_SOURCE_REVISION` (derived only, empty for operator) only
  for `root_mode = "clean"`; previews keep `COMPUTEMCP_IMAGE_DIGEST` for
  operator clean and blank `COMPUTEMCP_CLEAN_IMAGE`.
  * **Migrate operator clean to derived:** remove both `clean-image` and
    `image-digest` from the queue-local environment (or legacy settings), keep
    the inherited `image`/`build-location` and `apptainer` runtime, remove any
    queue-local `host_key_sha256` pin, and run configure or prepare on the clean
    environment. The fakeroot recipe revision
    (`COMPUTEMCP_DERIVED_SOURCE_REVISION`) and `clean_source` rotate the clean
    generation; old generations stay for running jobs.
  * **Writer changes to the shared sandbox:** a configured prepare and a proven
    writer stop bump `<shared sandbox>.stamp` before the writer marker is
    released. The next clean configure or prepare sees the changed stamp and
    rebuilds `base.sif` and its derived manifest in place under the generation
    lock. Existing clean jobs keep their SIF and are not restarted; start never
    rebuilds and fails closed with `Clean snapshot is stale` until configure or
    prepare runs.
  * **Fresh Dropbear host key per derived rebuild:** every derived rebuild
    generates a new key at `/etc/dropbear/dropbear_ed25519_host_key` inside
    `base.sif`. Refresh host-key trust (`known_hosts`) or reconnect on the new
    job; a queue-local `host_key_sha256` pin is refused for derived clean and
    does not apply there.
- Docker handling keeps its runtime behavior; Apptainer-only local settings on
  another runtime are rejected. Docker container memory accepts `0`/`"0"` as
  unlimited or a positive exact whole-MiB quantity.

Each deployment identity stores the actual frozen fields: target, queue,
environment, selected physical partition, generation, runtime, image/GPU/build
and architecture inputs, resolved container account/root mode, clean
image/digest, storage/home roots and resolved paths, recipe build revision,
container key and the queue-local host pin. Clean modes normalize the effective
build location to `login` in settings, deployment identities and manifests
even when `container.build_location = "compute"`. It does not include the requested
effective resource vector. `container.host_home` and target `clean_home` are
normalized policy inputs included in the queue-local deployment fingerprint and
prior identities lacking them fail closed. The
canonical target base used for the policy revision includes `container.host_home`
and target `clean_home`, so changing either rotates the deployment digest and
shared identity. Existing deployment identities that lack these keys fail
closed for shared reuse and identity reconstruction instead of silently reusing
the old shared job. The gateway persists schema-3/schema-4 job records (with
schema 5 headless/workspace, schema 6 data-mount/attach and schema 7
placement-override additions also readable) with a frozen `deployment_identity`, `environment`, `deployment_id`,
`requested_selectors` and `recipe_build_revision` before dispatch; schema 1/2
records are rejected. Running,
pending and reattached jobs use the stored identity plus current authorization;
they never re-resolve current defaults. Preview/status expose sanitized
selected values including `container_user`, defaults origin and digests, never
pins, protected paths, hooks or credentials.

Shared-job reuse uses this frozen identity: preview and `/shared` compare the
stored frozen deployment identity digest (and durable binding digest when
present) with the requested plan's `deployment_digest`, and compare persisted
`COMPUTEMCP_PROVISION_ENV` and `COMPUTEMCP_COMPUTE_PROVISION_ENV` hooks for
both stages against values recomputed from current config. Pin, `home_base`,
`container.storage-root`, `container.host_home`, target `clean_home` or either
provision-env hook rotation
therefore yields `settings_conflict` in preview and `shared_profile_conflict`
(409) on `/shared` while the old shared job stays active; once it terminates,
the next request creates a new plan and job.

Queue `provision-env` login and compute lists are independently resolved per
stage, and an empty stage list or absent queue table falls back to the target
bundle `provision-env` lines for that stage; `COMPUTEMCP_PROVISION_ENV` carries
login hooks and the multi-line `COMPUTEMCP_COMPUTE_PROVISION_ENV` carries
compute hooks. Environments cannot
inject host code, and previews/inspection/drafts never run either hook. The
login stage applies its hook once at helper startup before Slurm/prerequisite
tool detection and explicitly for `attach`/`shell` actions (a guard prevents a
second evaluation in the same process), so a hook can supply module-only tools
on `PATH`; the compute stage applies its hook in the batch job. Hooks run in
non-interactive Bash with a minimal environment. If a hook line starts with
`module` and `type -t module` is undefined, the provision/job preflight fails
closed with an actionable error naming the stage and the required explicit
trusted site initialization line (for example
`source /etc/profile.d/modules.sh`) before `module load`. Earlier hook lines
can define the function; the full login environment is never inherited.

Manifest JSON uses format version 2 and records target/queue/environment,
deployment id/generation, recipe revision, root mode, container account,
runtime, image/GPUs/build location, architecture, clean identity, canonical
source identity with `source_identity_verified`, `build_manifest_version`,
`build_setup_digest`, `build_helper_revision` and `build_revision` (see
[2.5](#25-build-manifest-v2-and-image-generations)). Derived clean manifests
add `clean_source = "derived"`, `derived_source_revision`,
`derived_source = {kind: "shared-sandbox"|"template", generation, stamp}` and
`sif_digest`; operator clean and fakeroot manifests keep their previous shape.
It deliberately excludes
the host pin; a rotated pin changes the deployment digest while image
generation reuse remains possible. Submit/attach verify the manifest and clean
artifact; mismatches fail closed with `manifest_missing`/`deployment_mismatch`.
Cleanup/detach remains available.

Multi-node admission is not multi-node container launch. A request for
`nodes > 1` reserves and charges all requested nodes, and CLI output plus
MCP/HTTP results carry an additive `multi_node_scope` notice: the allocation
reserves N nodes; the computeMCP container and relay launch on the first
allocated node only; per-node container steps and system MPI are deferred.
This wording is printed/applied before several nodes are charged (preview,
submission confirmation, job/status and test/draft rendering) and does not
change the allocation charge.

### 5.1 Scheduler binding, state transitions and readiness

- **Exact managed identity:** scheduler query, cancel and reconciliation receive
  the exact managed job record rather than a numeric job id. Resolution uses
  the unique managed id, target, cluster and generation; a numeric adapter is
  strictly target-scoped and rejects ambiguous matches instead of returning the
  first row. Frozen target/cluster must agree with the route.
- **One binding verifier:** known-ID observation, inspection, diagnosis,
  accounting/terminal evidence and cancellation share one verifier requiring
  cluster (when known), exact plain decimal `scheduler_id`, expected partition,
  exact canonical job-name token `computemcp-<20hex>` (non-secret, derived from
  the immutable job id), authenticated site user; comments are ignored.
  Accounting additionally requires submit identity for that canonical job name
  and timing
  evidence. Mismatches, duplicates, contradictory rows, array/step rows that
  mention the managed binding, or recycled numbers fail closed with sanitized
  codes such as `binding_mismatch`, `binding_not_found`, `ambiguous_binding`,
  `accounting_unavailable`, `accounting_ambiguous`, `scheduler_unavailable` or
  `permission_denied`; uncertain evidence retains quota and never transitions
  to terminal or releases it. Cancellation verifies one unique matching row
  immediately before the fixed `scancel <scheduler_id>`; mismatch, ambiguity
  or error invokes zero cancels. Residual race: Slurm has no atomic
  verify-and-cancel binding, so the numeric id could be recycled between the
  verification query and `scancel`; the helper narrows but cannot eliminate
  that window. Helpers without `job_name_binding_v1` fail closed with
  `unsupported_capability`; there is no numeric cancel fallback.
- **Real rows and parser v8:** the helper runs scheduler children with a fixed
  `TZ=UTC` clean environment. Squeue and squeue-binding projections use the
  ASCII unit separator `0x1F` so a pipe in a job name, comment or other free
  text cannot shift fields (`%i`, `%T`, `%P`, `%j`, `%u`, `%C`, `%D`, `%M`, `%r`, `%N`, `%S`, `%k`
  and the five-field binding projection `%i`, `%T`, `%P`, `%j`, `%u`; the
  general `%k` comment is informational and ignored for binding). The parser accepts bounded
  real Slurm host lists (comma groups and bracketed numeric ranges/items/strides;
  at most 512 bytes, 64 groups, 64 range items and 18-digit range endpoints;
  never expanded), bounded comma-separated partition lists (at most 16 entries),
  array/step id syntax (`42_1`, `42_[1-9]`, `42_[1-9,12-14]`, `42.batch`,
  `42_1.0`, `42+1`) and documented node-state suffixes mapped to
  projection-safe flag words as listed below. GRES and feature entries split
  only on top-level commas so commas inside parentheses such as
  `gpu:a100:4(S:0,2)` stay intact. Malformed ordinary job and binding rows are
  isolated and skipped with bounded warnings (at most 64 skips and 10 warnings,
  and an all-invalid page fails); any malformed row, array/step row or
  conflicting row that mentions a managed canonical job name or managed id
  remains fail-closed; comment fields are ignored.
- **Sinfo inventory and node states:** `sinfo -N` accepts one trailing empty
  `+` segment (`ALLOCATED+`/`ALLOC+` completing flag); other empty or interior
  `+` segments are malformed. Malformed ordinary sinfo rows are isolated with
  bounded warnings (at most 64 skipped rows and 10 warnings); an all-malformed
  page, more than 64 malformed rows or repeated `(partition, node)` rows
  (identical or conflicting) fail closed. `configured_node_count`
  (`partition_node_count`) is computed per partition from distinct accepted
  node rows; the per-row `%D` field is validated but ignored. Documented
  node-state suffixes map to projection-safe flags: `*` not_responding, `~`
  powered_off, `#` powering_up, `!` pending_power_down, `%` powering_down, `$`
  maintenance, `@` pending_reboot, `^` reboot_issued, `-` planned and `?`
  degraded. Planned and degraded nodes remain available capacity (counted with
  idle), while the other suffix flags mark the node unavailable; compact base
  aliases (`mix`, `alloc`, `comp`, `drng`, `drnd`, `maint`, `resv`, `plnd`,
  `futr`, `deg`, `pow_dn`, `pow_up`, `pow_dl`, `failg`, `block` and similar)
  normalize to their full state names.
- **Association rows:** `own_associations` QoS values may be comma-separated
  sets; draft/association selection validates each literal entry and
  intersects each with the approved test policy, never the joined string.
  Blank, `(null)`, `none`, `unlimited`, `infinite` and `-1` `MaxNodes` values
  normalize to `max_nodes = null` with `max_nodes_unlimited = true`. Parser
  version strings remain `sinfo-delimited-v2` and `sacctmgr-delimited-v1`.
- **States:** state normalization takes the leading token, strips trailing
  `+`, maps `CANCELED` to `CANCELLED`, ignores ` by <uid>` and parenthetical
  suffixes; terminal states are `COMPLETED`, `CANCELLED`, `FAILED`, `TIMEOUT`,
  `NODE_FAIL`, `PREEMPTED`, `OUT_OF_MEMORY`, `BOOT_FAIL`, `DEADLINE` and
  `REVOKED`; pending are `PENDING`/`CONFIGURING`; running are
  `RUNNING`/`COMPLETING`; requeue variants (`REQUEUED`, `REQUEUE_HOLD`,
  `REQUEUE_FED`), `SUSPENDED`, `STOPPED`, `RESIZING`, `SIGNALING`, `STAGE_OUT`,
  `SPECIAL_EXIT`, `POWER_UP_NODE`, `RESV_DEL_HOLD`, `CANCELLING` and unknown
  states stay charged until definitive evidence. Known-ID `OBSERVE` accounting
  uses exact `-j`, authenticated user and cluster with no lookback; only
  no-ID binding recovery uses `targets.<name>.slurm.inspect.accounting-lookback-seconds`
  (integer 1 to 2592000, default 86400 preserving `now-1days`). The gateway
  forwards the additive OBSERVE field only when widened, and jobs outside the
  no-ID recovery window fail closed as `binding_not_found` with the charge
  retained. Outage, permission failure and ambiguous/missing accounting stay
  distinct and never become terminal. No site accounting-store flag is
  required; operators confirm via canary that the helper's fixed `TZ=UTC`
  matches how the site renders zone-less local timestamps.
- **Accounting evidence:** federated accounting rows include `Cluster` and the
  optional node-failure fields `NodeList`, `DerivedExitCode` and `Reason`
  (`NodeList` capped at 512 bytes and 256 expanded nodes, 128-char sanitized
  `Reason`, `Comment` non-identity), plus `TimedOut` only when the installed
  `sacct --helpformat` lists it (Slurm 23.11 uses the 16-field variant without
  it; newer versions are expected to expose it, with 24.05 remaining a site
  check). The helper probes `--helpformat` once per process, fails
  closed on probe failure, and advertises `sacct_field_variant`
  (`timed_out`/`base`); the gateway rejects unknown or mismatched variants.
  Operators verify the installed `sacct --helpformat` field list, and
  `sacct` is scoped by `--clusters=<cluster>` or `--local`; shell recovery
  persists the recovered cluster when the tracked job id was lost, and a
  recovered cluster that conflicts with the tracked cluster fails closed. The
  helper normalizes timestamps to canonical UTC
  ISO-8601 with explicit `Z` and preserved fractional precision, or `null` for
  `Unknown`/unparseable. The gateway accepts only explicit `Z`/offset ISO or
  numeric epoch; missing/unparseable times are unknown/unavailable, never
  affirmative. Evidence requires submit identity for the canonical `JobName`,
  scheduler id/partition/user/cluster, order (`submit <= start <= end` with
  tolerance) and bounds against record admission/terminal time. A
  cancellation-before-start (`start = null`) is accepted only for a definitive
  normalized `CANCELLED` or `REVOKED` row with submit/end and identity. Empty
  accounting is available-empty; conflicting, duplicate or insufficient rows
  are unavailable. Quota releases exactly once on definitive terminal state.
- **Serialized transitions and readiness:** lifecycle mutations carry a durable
  record `revision`. Poll and reconciliation capture revision and identity
  before scheduler I/O, then compare-and-swap under the record guard after the
  I/O; stale observations are discarded instead of overwriting newer state.
  `STOPPING` is never reverted by a late `PENDING`/`RUNNING` reply and `stop`
  re-reads durable state through the CAS/guard immediately before `scancel`,
  then re-reads again after the cancel await. Only a terminal transition or a
  changed `(job_id, correlation_token, generation)` identity suppresses
  `scancel`: the terminal branch returns the latest terminal state and releases
  quota idempotently, while an identity change returns the current durable
  state and marks quota. A newly tracked or changed scheduler id is cancelled as
  an unresolved id. Stale `ready` generations are not published, and
  `mark_ready`/`reattach_ready` reject `STOPPING`, terminal or stale-generation
  publication. The gateway reloads the durable record before attach and never
  holds pool/admission locks across scheduler RPCs. Durable dispatch rechecks
  the current snapshot revision, plan/record identity and frozen preset
  binding digests after capability awaits with no await gap before transport
  submit; a reload that changes policy aborts the pending intent instead of
  redirecting or resubmitting it. Store locks are published atomically
  (temporary file, fsync, guarded atomic link; when hard links are unavailable,
  a guard-held absence check plus atomic rename publishes the complete file
  without exposing a torn or empty lock). A persistent exclusive flock guard
  next to each lock serializes acquire, renew, release and stale cleanup; renew
  and release verify the token and inode under the guard and refuse lost
  ownership. Readers classify a lock as missing, valid or corrupt/unreadable,
  treat only a genuinely missing lock as absent, and recover
  corrupt/unreadable/non-dict or non-finite-lease locks as stale. Stale cleanup
  compares the observed token and inode under the guard, and a same-host live
  pid with matching start ticks remains authoritative after its wall-clock lease
  expires; only a dead or recycled pid, a different boot, or an expired remote
  lease is stale. The guard file persists next to the lock and requires
  filesystem flock support. Public job
  responses distinguish `scheduler_running` (non-terminal and
  starting/ready/stopping or scheduler running class), `endpoint_published`
  (`ready` with a verified relay/container endpoint) and
  `authenticated_ready` (endpoint published and `auth_verified`, set only
  after a verified job dial); they also expose the same three booleans under
  `readiness` with `state`. Scheduler `RUNNING` alone does not prove the
  container sshd answers.
- **Submission outcomes, unsent intents and recovery:** managed intents persist
  `status = "intent"` and `dispatch_state = "reserved"` before any scheduler
  call; only `authorize_dispatch` advances the marker to `submitting` before
  scheduler I/O. Dispatch authorization persists a durable `dispatch_lease`
  (host, boot id, pid, start ticks, deadline and unique `dispatch_owner`) while
  quota/shared locks are released before scheduler I/O; acknowledgement,
  rejection, uncertainty, terminal state, abort and unwinding
  exceptions/cancellation clear the lease, and an unwind clear is fenced to the
  owning `dispatch_owner` so it cannot erase a successor dispatch. A live
  in-flight submission refuses operator release with a conflict (HTTP 409) and
  reconciliation skips no-id transitions while the live lease is active,
  retaining the charge. A same-host live pid/start ticks blocks release even
  after the lease deadline expires; a remote lease blocks until its deadline; a
  dead or recycled process or expired remote lease permits the existing crash
  recovery. Records written before dispatch leases existed (a `submitting`
  submission with no `dispatch_lease` key) keep a bounded crash-recovery grace
  of `DISPATCH_LEASE_SECONDS` (300 s) after a numeric `authorized_at`; when
  `authorized_at` is missing or non-numeric they stay in flight until resolved
  explicitly. A present `dispatch_lease` key with value `null` is an explicitly
  cleared gate. If dispatch authorization fails after writing the submitting
  marker but before the record save, the lease is cleared and the record is
  quarantined as charged `submission_unknown` with
  `uncertainty_code = authorization_failed`, so reconciliation or operator
  release is not blocked until process death; a still-reserved intent aborts
  once. Reconciliation reloads record and submission under the record guard
  after `abort_unsent_intent` and rechecks in-flight markers inside the CAS
  mutation, so a stale unsent snapshot cannot erase a concurrent
  authorization's live lease. A reserved or aborted intent proves `sbatch` was
  never called. Such an unsent intent is aborted and released once on dispatch
  failure, restart reconciliation, cancel or operator release. A lone managed
  record whose submission outcome is unknown keeps the background monitor
  scheduled at the steady interval, and `SubmissionUncertain` wakes the monitor
  without waiting for another job with a scheduler id. Pre-sbatch prepare
  failures, including prepare timeout/truncation/exec error, are definitive
  rejections (`prepare_failed`) that release the reservation because no
  allocation can exist; bounded sanitized helper diagnostics (10 lines of 240
  chars; ANSI/control stripped; bearer/token, URL userinfo, exact sensitive
  header/quoted-key and shell assignment values, PEM/SSH key blocks and
  configured record tokens or sensitive-key settings values of at least 4
  chars redacted) are kept as optional `failure_diagnostics` in
  `terminal.json` and `submission.json` and surfaced to the owner or an
  administrator on job views and unavailable diagnose results, and to the
  owner only on the owner-only `job_not_started` logs envelope. A nonzero
  `sbatch` is a definitive `scheduler_rejected`
  release only when its stderr proves a scheduler validation/admission
  rejection and stdout has no possible acknowledgement. A signal,
  timed-out/truncated/unavailable command, possible stdout acknowledgement or
  unrecognized failure is inconclusive (`submit_outcome_uncertain` or
  timeout/truncated/unavailable) and retains the charge for binding
  reconciliation without resubmission. An unexpected-cluster acknowledgment is
  cancelled with a bounded cluster-scoped CANCEL: only a transport status `ok`
  with an explicit authoritative proof record (`cancel_unproven = false` plus
  proof fields such as `cancel_status`/`cancel_code` in the allowed set or
  `cancel_requested = true`, matching the scheduler id, with no failure
  marker) yields 409 `cluster_mismatch` and uncharge. The real helper returns
  `inconclusive` `cluster_mismatch` with the parsed scheduler id/cluster and
  `cancel_unproven = true` (no cluster-side `jobid`/`cluster` state files);
  generic `status = ok`/`code = cancel_requested`, `cancel_requested = true`
  without explicit `cancel_unproven = false`, and retry responses without that
  proof are unproven, so the gateway retries CANCEL and otherwise retains a
  charged uncertain record with the scheduler id/cluster and
  `uncertainty_code = cluster_mismatch` until reconcile/operator action. A late acknowledgement for a released or
  absent terminal record never drops an accepted id: the record is
  quarantined and reopened as `submission_unknown` with the scheduler id, the
  charge retained, `uncertainty_code = accepted_after_terminal` and late
  scheduler/submission/terminal evidence, and reconciliation owns it and
  terminalizes/releases once. A duplicate acknowledgement for an already
  persisted terminal id stays idempotent. A conflicting scheduler id that
  arrives for a terminal record reopens it as charged `submission_unknown` with
  `uncertainty_code = scheduler_id_conflict`, preserves the old terminal
  evidence as superseded (`terminal.json` superseded marker and
  `submission.superseded_terminal`), records the new and previous ids in
  `scheduler.json`, and is owned by reconciliation for one-time terminalization
  and release. Terminal absorption therefore has two constrained reopenings:
  previously id-less accepted-after-terminal and conflicting-id
  scheduler_id_conflict.
- **Record load validation:** schema 3 and schema 4 records load unchanged;
  the current validator also loads schema 5 (headless/workspace), schema 6
  (explicit data mounts/shared attach ledger) and schema 7 (canonical agent
  placement overrides) records; schema 1/2 records are rejected. Durable records fail closed at load when any readable schema
  (3/4/5/6/7) has a missing, empty or blank legacy internal `correlation_token`
  or a missing/mismatched `scheduler_binding` (binding must equal the token;
  new records derive both from the non-secret job-name token). Schema-4+
  preset records require `requested_selectors.target == {"named":
  `<preset_alias>`}` and consistent `deployment_identity` target,
  `deployment_id`, queue, environment and partition fields when present;
  non-mapping selectors or identity are rejected. Older readers reject newer
  schema 5/6 records fail closed; schema 7 records likewise fail closed on
  older readers and nonempty placement overrides are rejected under schema
  3/4/5/6. Capability gates
  (`environment_support`, `build_manifest_v2`, `stdout_stderr_separated`) fail
  closed with `stale_policy` when a reload removed the target instead of
  returning early. `refresh_target` and `stop_target` re-read the target and
  re-check the route-control gate (`route_control = "operator"` or the
  route-only managed Slurm restriction; non-admin denial is `operation_denied`
  403) under the per-target lock before mutation, closing the reload race
  between the HTTP pre-check and the operation.
- **Operator release:** `POST /v1/jobs/{job_id}/release` and
  `computeMCP-gatewayctl job-release JOB_ID --reason TEXT
  [--scheduler-evidence TEXT] [--confirm-absent]` are explicit administrator
  operations. They refuse live scheduler records except a pending-cancel
  terminal record cleared after a fresh terminal scheduler observation or
  explicit confirmation plus evidence, and refuse a live in-flight submission
  with a conflict (HTTP 409). Unsent reserved intents
  release directly, while a `submission_unknown` record requires
  `--confirm-absent`, non-empty scheduler evidence and a fresh binding check.
  Explicit `admin = true` synthesizes full target/queue/environment access
  across configured targets, so no separate access-tree entry is required; for
  a removed or retargeted target cleanup uses the stored deployment identity,
  never a sibling target. The operator, reason, evidence and confirmation are
  stored in submission and terminal payloads and the audit log. Uncertain
  records are never deleted or automatically released without proof.
- **Mux timeouts and protocol:** mux protocol version 3 is required with
  minimum protocol 3; the typed table includes `INSPECT`, `TEST_ONLY`, `SUBMIT`,
  `OBSERVE`, `CANCEL`, `ATTACH`, `DETACH`, `DATA_PROBE`, `DATA_ACTIVATE`, `DATA_CREATE_SOURCE`, and protocol 2 peers plus
  legacy aliases/actions are rejected. The mux honors a validated integer
  `timeout_s` for every typed operation that carries it, not only INSPECT. Managed lifecycle
  requests, including `OBSERVE` and `CANCEL` whose squeue+sacct verification
  can exceed a single query budget, default to the 900 s provision budget when
  no timeout is supplied; one-query operations keep the bounded 15 s transport
  default. The gateway forwards a 905 s client deadline (900 s helper lifecycle
  default plus 5 s mux grace) for `OBSERVE`, `CANCEL` and recovery, and its
  transport fallback uses `timeout_s + 5` capped at 7205 s for a valid
  `timeout_s`, or 905 s when none is supplied, instead of the old 15 s generic
  default. An explicit timeout is honored and bounded to 7200 s plus 5 s grace
  (maximum 7205 s). Timeout kills the process group and exposes no partial
  parseable data.
- **Data/diagnostic separation:** the helper drains stdout and stderr
  concurrently under one byte and time budget, parses machine records only from
  stdout and sanitizes stderr separately into bounded `diagnostics`. Submission
  requires exactly one unambiguous stdout acknowledgement; empty, multiple or
  conflicting ids yield `inconclusive`/`submit_ack_malformed` with no retry.
  `TEST_ONLY` parses the documented estimate into integer epoch
  `estimated_start` (or `null`); the public result exposes validated
  `estimate_status` (`parsed`, `absent` or `unparseable`) with `parsed`
  requiring a non-null epoch and `absent`/`unparseable` requiring null.
  Malformed helper records missing or carrying an unrecognized status
  normalize to `unknown` (valid epoch preserved) rather than pretending
  `parsed`, and raw helper strings are never echoed; CLI test-only text renders
  `estimate_status:`. An unavailable estimate is distinct from an ignored one.
  Timeout/truncation kills the process group and exposes no
  partial parseable data. The helper advertises parser version
  `computemcp-slurm-ops-parser-v8` and `parser_versions` for
  `sinfo-delimited-v2`, `nodes-delimited-v1`, `squeue-delimited-v4`,
  `sacct-delimited-v4`, `sacctmgr-delimited-v1`, `squeue-binding-v4`,
  `sacct-binding-v4` and `sbatch-delimited-v1`, plus the additive capabilities `job_name_binding_v1`,
  `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`,
  `headless_jobs_v1`, `target_workspace_v1`, `data_mounts_v1`,
  `job_artifacts_v1`, `data_source_create_v1`, `placement_overrides_v1` and
  `test_only_placement_verify_v1`. Queue-test placement overrides require the
  same queue policy (`mode = "deny"` or an empty allowlist denies,
  `mode = "allowlist"` enforces membership) and drafts, persisted revisions,
  shared jobs, preset aliases and discovery stubs keep rejecting them.
  TEST_ONLY requires the placement
  capability, `test_only_placement_verify_v1`, renderer v3 and the expected
  `sbatch-delimited-v1` parser identity before any dispatch, and carries the
  bounded operator srun carrier so the helper rejects the same srun placement
  leak as submit.
  Artifact list/read records use parser versions
  `computemcp-slurm-artifact-list-v1` and
  `computemcp-slurm-artifact-read-v1`; paged logs keep
  `computemcp-slurm-logs-v1`.
  The gateway reads and validates the deployed `bundle-manifest.json` over the
  route connection with a fixed bounded remote `head -c 262145 -- <quoted path>`
  read (one byte past the 256 KiB helper response bound, so missing, empty or
  oversized manifests fail closed without unbounded buffering; the local shipped
  manifest is used only for in-process adapters), rejects a deployed contract
  that differs from its shipped `parser_version`/`parser_versions`,
  `renderer_revision` or `inspect_kinds` set, and enforces the relevant
  capability and response `parser_version` per typed operation instead of
  probing helper `--capabilities` at runtime. An explicitly advertised
  `inspect_kinds`/`inspect_operations` list is authoritative: a generic
  `INSPECT` operation never widens it to unlisted kinds and an empty list fails
  closed. The helper's sbatch/test-only outcome classifier treats a signaled or
  otherwise negative/absent return code as inconclusive
  `submit_outcome_uncertain` for both submit and test-only, never as a
  scheduler rejection; a completed non-zero test-only exit remains rejected.
  The helper time parser accepts Slurm `minutes`, `minutes:seconds`,
  `hours:minutes:seconds` and day forms (`days-hours`, `days-hours:minutes`,
  `days-hours:minutes:seconds`); a single minute field may exceed 59, post-dash
  day fields are hours (for example `1-12` is 2160 minutes), and non-zero
  seconds stay a lossy rejection. Managed-row matching for a protected scheduler
  id is exact or array/step-prefix on the first delimited job-id field only, so
  timestamps or longer unrelated ids never over-mark malformed rows. Accounting
  projections include `Cluster`; federated `sacct` queries are scoped with
  `--clusters=<cluster>` when the configured route cluster is known and `--local`
  `--clusters=<cluster>` when the configured route cluster is known and `--local`
  otherwise, and rows are filtered by `Cluster`. The accounting projection
  carries 16 or 17 columns (`Cluster,NodeList,DerivedExitCode,Reason` added;
  `TimedOut` is added between `NodeList` and `DerivedExitCode` only when
  `sacct --helpformat` lists it; Slurm 23.11 uses 16 fields without it and newer
  versions are expected to expose it, with 24.05 remaining a site check; binding
  rows stay 10) and `sacct-delimited-v4`: the helper probes
  `--helpformat` once per process, fails closed on probe failure, and
  advertises `sacct_field_variant` (`timed_out`/`base`); the gateway rejects
  unknown or mismatched variants. `NodeList` is a validated
  native hostlist bounded to 512 bytes and 256 expanded nodes (explicit error,
  never truncation), `TimedOut` maps `0`/`1`/empty to bool/null and rejects
  other values, `DerivedExitCode` maps empty to null and otherwise requires
  `n:m`, and `Reason` reuses the 128-character sanitized/null-normalized rule
  (`Comment` remains non-identity). The new fields are optional in gateway
  records so old rows still validate, while old helpers/new gateways fail
  closed through the manifest contract.

### 5.1.1 Writable locks, inspection scope and CLI bounds

- Login `prepare` and `configure` acquire the writable-sandbox and generation
  locks before any generation, build, configure or home mutation; a concurrent
  manual/direct writer exits 75 without changing writable/home/template files.
  Managed Apptainer fakeroot jobs defer login-side writable/home configuration
  (login writes a `writable-deferred` marker after template verification) and
  wait for the writable-sandbox lock on the compute node with a bounded
  interruptible deadline (default 3600 s, maximum 86400 s) before
  configuring/starting; a timeout exits 75. The setting is allowlisted and
  validated in managed settings and emitted by `write_settings` when present
  (for example exported by a login provision-env hook).
  A direct v2 container start acquires the writable lock and holds it through a
  detached lock holder that inherits the open descriptor until the container
  exits or `stop` runs. The holder is recorded in the job state directory and
  exits when the instance disappears or the runtime pid file shows exit. The
  writable-sandbox lock is an OS `flock` on `<WRITABLE_SANDBOX>.lock`; its
  exclusion holds per compute node and does not exclude same-key writers on
  different nodes where `flock` does not coordinate nodes (measured on rosi
  GPFS). Writers (ordinary fakeroot jobs, `prepare`, `configure`, `update`,
  direct starts) create the shared-storage marker `<WRITABLE_SANDBOX>.writer`
  (0600, `O_CREAT|O_EXCL|O_NOFOLLOW`), then scan
  `<WRITABLE_SANDBOX>.readers/`; `prepared_sandbox: true` readers take no lock
  and create `<WRITABLE_SANDBOX>.readers/<JOB_ID>` (0600) before checking
  `.writer`. Both sides fail fast with exit 75 (`Prepared sandbox <path> is
  busy: readers are active or a writer marker is present.`, `Prepared sandbox
  <path> is being written; refusing a reader.`, `Prepared sandbox reader
  marker <path> already exists.`). Gateway admission is the authoritative
  cross-node guard: a reader submission is refused with 409 `sandbox_busy`
  while any non-terminal writer shares its sandbox key (target, kind, principal
  or `None`, queue, environment, generation; an unknown generation groups with
  every generation), and a writer submission is refused with the same code
  while any non-terminal reader shares it. Markers fail closed: a leftover
  `.writer` blocks readers and writers until an operator removes it; a
  leftover `.readers/<id>` blocks writers unless the job state directory
  carries `terminal.json`, in which case the next writer prunes it; an unknown
  reader job is treated as live. Terminal evidence is
  `<storage-root>/<system>/state/jobs/<id>/terminal.json` (the job's
  `$COMPUTEMCP_STATE_DIR/terminal.json`), written atomically by managed job
  cleanup or container stop and mirrored by the gateway when visible; pruning
  requires a non-empty regular non-symlink JSON file whose `job_id` matches the
  marker and records terminal state. Readers never prune. Direct reader starts
  and markers without a managed job identity (default job id) are refused with
  exit 2. Marker release happens only after the container is stopped and
  cleaned up; a failed stop keeps the marker.
- `INSPECT` runs `sinfo -a` and `squeue --all` so hidden partitions and states
  stay visible; `sinfo` partition filters are applied client-side because Slurm
  rejects `-a` combined with `-p`. A configured `cluster_id` scopes `sacct`
  accounting and `sacctmgr` `own_associations` queries only; it never threads
  through `sinfo`/`squeue` discovery, `partitions` or jobs inventory. `jobs` and
  `diagnose` forward `--clusters=<cluster>` only for an unambiguous cluster
  observed on a federated durable record; mixed or missing clusters stay
  unscoped.
- Known-ID `OBSERVE` accounting queries exact `-j`, user and cluster with no
  lookback. The configured `accounting-lookback-seconds` window applies only to
  no-ID binding recovery by the persisted canonical job-name token. Managed array/step rows
  fail closed while unrelated valid rows are ignored; the shared scheduler
  state vocabulary treats unknown states as non-terminal.
- `job-wait` accepts a finite timeout in 0..86400 seconds (default 30); a
  subcommand `--timeout` overrides the global `--timeout`. `job-diagnose
  --environment` matches readable schema-3, 4, 5, 6 or 7 records; schema-4 alias diagnosis
  requires current direct visibility or an active preset grant, and
  revoked/no-grant callers receive the hidden 404.

### 5.2 Native host access for non-Slurm targets

Non-Slurm targets keep the v2 runtime schema plus strict `proxy_jump` (tunnel
transport only; rejected on direct transport) and `native_access`.
Containerless host access is explicit opt-in, never a default:

- `native_access` is a strict boolean default `false`. A target with no
  `[targets.<name>.container]`, no bundle and no `provision_command` is rejected
  at config load unless `native_access = true` is set.
- `native_access = true` rejects any container, bundle or provision_command
  conflict and is rejected for every Slurm target (node, allocation, slurm or
  Slurm policy present). Managed Slurm queues always require a container and
  image.
- Native access still dials the target endpoint as `container_user` (target or
  queue value, then `COMPUTEMCP_SSH_USER`, then `ubuntu`; never `root`, which is
  rejected by the username grammar) and retains route host-key verification,
  client ACLs, key-only endpoint authentication, and optional interactive 2FA
  on the SSH route login only (container hops stay key-only; there is no
  listener-side or per-channel 2FA protocol). It provides
  full unsandboxed exec/PTY/SFTP privileges on that host account; connecting
  logs an explicit unsandboxed host-privilege warning.
- The setup wizard keeps container and bundle enabled by default and renders
  `native_access = true` explicitly when the operator declines the container
  question. Do not use `native_access` on managed Slurm examples.

A minimal v2 non-Slurm native target fragment:

```toml
[targets.barehost]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 22
user = "routeuser"
container_user = "nativeuser"
client_key = "/home/operator/.ssh/computemcp_host"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
native_access = true

[clients.alpaka]
label = "Synthetic example"

[clients.alpaka.access.barehost]
max-jobs = 1
```

## 6. Host-key trust: accept-new and operator pins

Route trust (`route_host_key_sha256`, `known_hosts`) and container/deployment
trust are separate. A canonical queue-local environment owns its own
`host_key_sha256`; target-level pins and target recipes are never inherited.

- The target `host_key_check` policy defaults to `"off"`: a pinless container
  host key is accepted when no queue-local environment pin is configured. A
  newly admitted managed job freezes `"host_key_check": "off"` in its
  deployment identity so verification stays disabled for that job without
  falling back to later target policy changes. `host_key_algorithms` still
  restricts SSH negotiation (for example `["ssh-ed25519"]` for the bundle's
  Dropbear sshd).
- An explicit queue-local environment `host_key_sha256` always wins over the
  `"off"` policy and forces verification on.
- `host_key_check = "on"` requires an already verified local environment pin (or
  applicable route/known-hosts configuration). Missing pins fail closed.
- With `host_key_check = "accept-new"`, if the target has no pin and no
  `known_hosts`, the gateway may accept the first container key for an explicit
  valid runnable queue and local environment (and authorized client when one is
  supplied). It writes the pin only to the single declaring
  `[targets.<T>.queues.<Q>.environments.<E>]` table in the declaring file under a
  lock, preserves comments and mode, atomically rewrites, validates through the
  real loader and publishes the new config/policy snapshot atomically. It never
  writes a target recipe, target table, sibling queue/environment or another
  queue's same-named environment.
- Missing, ambiguous, unknown, stub, recipe-only, unauthorized or non-accept-new
  contexts fail closed and write nothing. An existing local pin is reused as
  the effective dial target without rewriting.
- Pin enrollment, `append_client` and installer root updates preserve existing
  preset definition and client grant tables, comments and literal dotted alias
  keys. Pins are never written into preset tables and alias definitions never
  change where a pin is stored. Enrollment approval accepts no preset or
  administrator field and never creates or elevates an alias grant.
- The explicit operator trust path is
  `Gateway.enroll_environment_host_key(name, queue, environment, fingerprint,
  client=None)` (and the underlying
  `config.pin_queue_environment_host_key`/`bundle.pin_environment_host_key`
  helpers). No HTTP route or `gatewayctl` subcommand is exposed for it at this
  revision; operators enroll through the gateway API or edit the reviewed local
  environment table and reload.
- A canonical environment/job with no pin under `"on"` or `"accept-new"`
  (pending trust) fails closed at connection/attach (`pending_trust`) until a
  pin is verified; automatic first-key exchange over a live job stream is not
  implemented. A later target policy change to `"off"` does not retroactively
  relax an already admitted pinless job that froze no opt-out; stop and
  resubmit or use the operator adoption flow below.
- **Pending-trust bootstrap for an existing allocation:** config pin
  enrollment alone does not make an already-submitted pinless job dialable,
  because that job froze `host_key_sha256 = null` in its deployment identity at
  admission. The complete flow for an existing job is the explicit
  operator/admin-only, atomic, one-time API
  `Gateway.adopt_pending_job_host_key(name, queue, environment, job_id,
  fingerprint, *, client=None)`; no HTTP route, CLI subcommand or MCP tool
  exposes it by design (`client=None` is the local operator path; otherwise
  `client.is_admin` must be true, with no operator-id bypass: a configured
  client using the reserved `operator` id qualifies only when
  `admin = true`). It
  requires a canonical v2 target with `host_key_check = "accept-new"` and no
  target pin/known_hosts, a valid `SHA256:...` fingerprint, an environment pin
  absent or equal to the fingerprint (mismatch is `binding_conflict`),
  a record matching target/queue/environment, the record's non-None `cluster`
  matching a configured route policy `cluster_id` (unset route cluster or null
  record cluster is allowed), an active (not stopping/terminal) job with a
  scheduler id, and a frozen deployment identity equal to the current resolved
  environment identity excluding only the host pin. Stale, conflicting or
  non-pending jobs and route-cluster mismatch fail closed with
  `stale_generation`, `binding_conflict`, `not_pending`,
  `scheduler_id_required`, `binding_incomplete`, `cluster_mismatch` or
  `invalid_fingerprint` before configuration is touched. It commits the pin
  through the existing atomic config write-back, CAS-binds that exact record (pin,
  `deployment_binding_digest`, adoption marker/timestamp, auth reset), and
  invalidates only that job's cached forward, connection, sessions and files
  without `scancel` or touching another job or the route pin. A retry with the
  same fingerprint is idempotent; a different fingerprint or generation
  conflicts. After binding, the same job dials the verified pin without
  resubmission, including after restart, and its readiness still exposes the
  separate scheduler/endpoint/authenticated phases. Sites that cannot
  guarantee operator pin handling must require verified pins before admission
  (disable pending trust) or explicitly configure the target
  `host_key_check = "off"` before submission.
- Rotating/recreating a container changes its key: verify the new fingerprint
  and replace only that local environment's pin, then reattach/refresh. Old
  jobs reattach to their stored deployment identity and pin; stale generations
  fail closed.

## 7. CLI, MCP, HTTP and shim delta

Canonical v2 targets and preset aliases reject raw preset fields and old
preset markers before any HTTP request or dispatch, including mixed
selectors. There is no `--preset` CLI flag and MCP has no `preset` parameter;
its closed schema rejects it locally. Config v2 locked presets use a granted
alias in the existing target selector on private preview/submit, and raw
preset/binding input is rejected rather than converted or invented.

### 7.1 `computeMCP-gatewayctl`

New or extended selectors:

| Command | Config v2 flags |
|---|---|
| `target-sbatch TARGET` | `--environment ENV`, `--queue Q`, `--set K=V` typed overrides, `--walltime`, `--root-mode`, `--clean-home`, `--prepared-sandbox`, `--request-id`, `--dry-run`. `TARGET` may be a granted preset alias for private preview/submit; repeated or conflicting `--set` keys are rejected locally. `--prepared-sandbox` emits `prepared_sandbox: true` for private Apptainer fakeroot jobs only (`target-shared` has no such flag). `--dry-run` calls only `/preview`. |
| `target-shared TARGET` | `--environment ENV`, `--set`, `--root-mode`, `--clean-home`, `--dry-run`. Pins the fixed shared queue/environment; downgrades/changes rejected. |
| `target-sbatch-test TARGET` | queue form `--queue Q`, `--environment ENV`, `--walltime`, `--set`; draft form `--draft-id`/`--revision`; mixed selectors rejected locally. |
| `target-draft SOURCE` | `--environment ENV`, `--partition`, `--name`, `--set`, `--walltime`, association flags, `--previous`. |
| `slurm-inspect TARGET OP` | adds `--environment ENV` to the existing `--queue`, `--job-id`, `--partition`, `--cursor`. |
| `job-diagnose JOB_ID` | `--environment ENV` matches a schema-3 or schema-4 record (current reader also matches schema 5/6/7); schema-4 alias diagnosis requires current direct visibility or an active preset grant, and revoked/no-grant callers get the hidden 404. |
| `approve REQUEST_ID` | Tree flags: `--access-json JSON` (alias `--access`) for complex trees, shorthand `--access-target TARGET` or comma-separated `TARGET,TARGET` (defaults: `max-jobs=1`, no queues/environments), or `--access-target TARGET=max-jobs=N,shared-create=BOOL`, `--access-environment TARGET:QUEUE:ENV`, `--access-queue-max-jobs TARGET:QUEUE=N`, `--access-queue-test TARGET:QUEUE=BOOL`, `--access-queue-associations TARGET:QUEUE=BOOL`, `--access-queue-shared-use TARGET:QUEUE=BOOL`, `--access-environment-limit TARGET:ENV=N`; optional `--resource-limit`. `--access-json` cannot be mixed with other access flags; `--job-limit` and legacy grant fields are removed. Approval requires a human operator and never sets `admin`. |
| `job-release JOB_ID` | Administrator-only release of a proven-unsent intent (`--reason TEXT`), confirmed-absent submission, or pending-cancel terminal record (`--reason`, plus `--scheduler-evidence`/`--confirm-absent` unless a fresh terminal scheduler observation proves absence). Refuses live scheduler ids; writes reason, operator and evidence to the job/terminal record and audit log. |

`--set gpus-per-node=0` is structurally valid for CPU-only presets; the
gateway decides preset lock equality and range bounds. On a managed target
`target-shared --dry-run` sends `kind = "shared"` in its preview body. Target
`route_control` defaults to `"client"`; `"operator"` limits route
start/reopen/refresh/stop to `admin = true` or the internal operator principal
(gateway auto-connect/recovery counts as an operator start). Non-admin clients
keep access to an already-live route for exec, files, PTY sessions and jobs;
when the route is absent, connect/open/refresh/stop and implicit lazy-dial paths
fail with `operation_denied` (403, `route is operator-managed; ask an
administrator to run target-connect <target>`). Route-only managed Slurm
stop/refresh uses the same check. `job-stop`, `job-diagnose` and
`job-release` enforce target-level authorization; `admin = true` synthesizes
full target/queue/environment access across configured targets (bypassing
client-level slot and resource-limit ceilings; site/pool caps still apply). The
`enrollments` command lists
only live PENDING and APPROVED requests with a STATUS column (terminal
DENIED/CONSUMED/EXPIRED history is not listed and is retained only for
requester polling of `GET /v1/enroll/{request}`); approval requires an explicit
access tree (see the bootstrap note in
[operations.md](operations.md)), and a concurrent claim/approve of the same
request returns 409 `EnrollmentBusy`. Pending TTL expiry clears tokens and
moves the request to EXPIRED.
`--environment` uses the same literal name grammar as target names
(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`), with wildcards rejected locally before
any HTTP call. `status`/`clients`/`client` render sanitized `effective_rights`
and `usage` blocks with actual fields: target `max-jobs`, `effective-max-jobs`,
`shared-create`, `environment-limits`; queue `runnable`, `max-jobs`,
`effective-max-jobs`, `environments`, `default-environment`, `submit`, `test`,
`associations`, `shared-use`, `reasons`; preset `fixed-pair`, `runnable`,
`can-submit`, `max-jobs`, `locks`; and usage `target`/`queues`/`environments`
with `used`/`remaining`. `client <name>` renders name, label, fingerprint,
`allow_all`, `admin`, targets, sessions and effective rights. Preview text adds `environment`, `deployment_id`,
`defaults_origin`, `requested_selectors`, `usage`, `queue_limits` and, for
alias requests, `selector`, `physical_target`, `preset`, `preset_locks`,
digests, `budgets` and `preset_slots`; job output adds safe selection fields
and never prints `deployment_identity`, parent chains or internal correlation state.
Non-JSON CLI/control/shim inspection text renders `incomplete:`, optional
`code:` and `next_cursor:` (explicit `null` when incomplete without a cursor).
Alias selectors are rejected locally on non-private preview/submit surfaces
with `operation_denied` when granted and non-enumerating `not_found` when
ungranted. For `nodes > 1`, preview,
submission confirmation, status and test/draft rendering add the
`multi_node_scope` notice (allocation reserves N nodes; container/relay launch
on the first allocated node only; per-node container steps and system MPI are
deferred). There is no legacy or versionless target mode; `--environment`,
`--queue` and `--walltime` are valid only on managed v2 queue targets, and a
non-Slurm/non-managed target rejects them with HTTP 400 `invalid_request`
(`'queue'`/`'environment'`/`'walltime' requires a managed Slurm target) rather
than ignoring them.

Approval example:

```sh
computeMCP-gatewayctl approve REQ \
  --access-target rosi=max-jobs=2,shared-create=true \
  --access-environment rosi:gpu-v100:development \
  --access-queue-max-jobs rosi:gpu-v100=2 \
  --access-queue-test rosi:gpu-v100=true \
  --access-queue-shared-use rosi:gpu-v100=true \
  --access-environment-limit rosi:development=1
```

Bootstrap guidance prints the shorthand approval command, for example
`computeMCP-gatewayctl approve <request-id> --access-target rosi` (or explicit
defaults `--access-target rosi=max-jobs=1`; complex trees use
`--access-json '{"rosi":{"max-jobs":2,"queues":{"gpu-v100":{"environments":["development"],"max-jobs":2}}}}'`).
The interactive console lists requests and supports `deny`; it does not grant
access itself and prints the same shorthand and explicit-default approval
commands.
Enrollment requests cannot ask for `admin`, and approval never sets it.

Headless private jobs and target-scoped workspaces add no TOML schema keys.
They use existing private queue/environment grants and, for a shared workspace,
the target's existing shared-use grant. The private request fields `run_mode`,
`command`, `env`, `cwd` and `workspace` are additive on private managed preview
and submit; the workspace path is computed by the target and mounted at
`/computemcp/workspace` as described in
[slurm-managed-queues.md](slurm-managed-queues.md#532-headless-private-jobs-and-target-scoped-workspace).
Schema-5 job records store those fields while legacy schema-3 and schema-4
records remain readable. Headless execution requires the bundle manifest
capabilities `headless_jobs_v1` and `target_workspace_v1`; completed headless
artifact listing/download and log paging additionally require
`job_artifacts_v1` (and `data_mounts_v1` for data handles). Retrieval reads
recorded `workspace` or exact recorded `data_...` mounts with relative paths
only, current live bytes (no snapshot, TTL or gateway copy), owner-only
headless authorization (no administrator bypass for headless logs or
artifacts), owner-private terminal headless jobs, a live target route,
pre/post grant and shared-workspace shared-use rechecks, and no new job,
endpoint, container, activation or mutation. Safe codes include
`job_not_started`, `job_expired`, `job_unavailable`, `mount_not_selected`,
`artifact_not_found`, `artifact_changed`, `symlink_rejected`, `invalid_cursor`
and `unsupported_capability`. On `job_status`/`job_list`, the `job_not_started`
logs envelope and unavailable `job_diagnose` results, jobs rejected before
dispatch may also carry optional bounded sanitized `failure_diagnostics`.
Non-headless logs keep existing admin behavior;
legacy log tails keep the 32 KiB default and need no `job_artifacts_v1`.

### 7.2 MCP tools

The tool set now has 42 tools, including `computeMCP_job_logs`,
`computeMCP_job_artifacts` and `computeMCP_job_artifact_download`.
`computeMCP_job_logs` adds optional `offset`/`limit` raw-byte paging while
omitting both keeps the legacy tail; `computeMCP_job_artifacts(job_id, mount,
path="", recursive=false, cursor=null, limit=50)` and
`computeMCP_job_artifact_download(job_id, mount, path, local_path)` use closed
schemas and recorded mounts. Additive
`environment: str | None = None` is accepted on six tools:

- `computeMCP_job_start(target, ..., environment?)` (private and shared)
- `computeMCP_job_preview(target, ..., environment?)`
- `computeMCP_slurm(target, operation, ..., environment?)`
- `computeMCP_target_draft(source_target, ..., environment?)`
- `computeMCP_job_test(target, ..., environment?)` (queue form only; draft plus
  environment is rejected locally)
- `computeMCP_job_diagnose(job_id, environment?)`

`computeMCP_job_preview` and `computeMCP_job_start` also accept a granted preset
alias in their existing `target` argument for private preview/submit; shared
preview with an alias is denied. Both accept additive `prepared_sandbox: bool`
(closed `StrictBool | None`; non-boolean rejected locally) between `run_mode`
and `command` for private Apptainer fakeroot jobs; it is a field of the
private request models only, so shared starts/previews supplying it are
rejected locally by the closed schema. Preview and public job responses echo
`"prepared_sandbox": true` only when set; a reader preview reports
`writable_concurrency: null` and `queue_behavior: parallel`. The bridges preserve omitted versus explicitly
supplied fields so explicit `null` values reach gateway lock validation instead
of being dropped. Their closed input schemas (`additionalProperties: false`)
still reject unknown fields, including `preset`, before any HTTP call. Additive
preview fields (`selector`, `physical_target`, `preset`, `preset_locks`,
binding/lock digests and `budgets`) and `queue_limits` pass through when
provided. Handshake `--system` accepts physical target identifiers or `*` only;
alias strings never enroll or widen the list. Public job responses
(`computeMCP_job_start`, `computeMCP_job_status`, `computeMCP_job_list`) add the
three readiness booleans (`scheduler_running`, `endpoint_published`,
`authenticated_ready`) and `readiness`; multi-node preview/start/test/draft
results carry additive `multi_node_scope` when nodes exceed one. There is no
MCP tool for configuration writes, reload, ACL application, unredacted
export, host-key enrollment/adoption (`adopt_pending_job_host_key` is operator
API only) or raw scheduler argv. Hidden target/queue/environment
names and absent names return the same not-found error.

Capabilities (`slurm_capabilities` / `GET /targets/{target}/slurm-capabilities`)
keep `version = 1` and add `capability_version = 2`, `queue_environments`,
`config_versions = [2]` and `environment_support` (from the helper/manifest).
The deployed bundle manifest declares the optional capability
`prepared_sandbox_v1` without changing `bundle_revision` 8; it is manifest-only
and is not propagated into gateway capability checks, so a mixed-version submit
relies on the old deployed bundle rejecting a reader's
`COMPUTEMCP_PREPARED_SANDBOX` settings file with
`invalid_settings`/`settings_mismatch` instead of downgrading to `--writable`.
Per visible queue, `environments` lists permitted names with resolved default
resources/architecture, plus `default_environment`, `max_jobs`,
`effective_max_jobs`, `can_submit`, `can_test`, `can_associate`, `runnable`,
`discovery_only`, `stub` and sanitized `reasons`. No pins, protected paths,
shell lines, credentials or hidden names appear. If the helper/manifest reports
`environment_support = false`, a canonical environment plan fails closed with
`unsupported` and zero dispatch; never silently downgrade. Inspection, draft
and discovery capabilities (including `inspect` advertisement) require at least
one visible queue; anchor-only and alias-only clients expose no inspection,
while a granted alias still exposes `preview` and `submit`.

### 7.3 HTTP contract

`GET /v1/health` is unauthenticated and returns `{"status":"ok","version":...}`.
The endpoint table also includes `GET /v1/targets/{target}/drafts/{draft_id}`,
`POST /v1/targets/{target}/drafts/{draft_id}/revoke`,
`POST /v1/targets/{target}/drafts/{draft_id}/confirm`,
`POST /v1/targets/{target}/drafts/{draft_id}/export`,
`POST /v1/targets/{target}/drafts/{draft_id}/installer-preview`,
`POST /v1/targets/{target}/drafts/{draft_id}/installer-apply`,
`POST /v1/jobs/{job_id}/detach`, `GET /v1/jobs/{job_id}/logs` (optional
`offset`/`limit` paging), `GET /v1/jobs/{job_id}/artifacts` and
`GET /v1/jobs/{job_id}/artifacts/read` (owner-only terminal headless retrieval
over recorded workspace/data mounts with structured errors).
`POST /v1/targets/{target}/shared` rejects
`queue` and `walltime` fields with 400 `invalid_request` (MCP also rejects them
locally for shared starts); it accepts open-route shared use with no
queue/walltime. Admin/ACL denial returns structured JSON `operation_denied`
with HTTP 403. The unauthenticated `POST /v1/enroll` route returns one uniform
unknown-target error and never echoes a selector or enumerates configured
targets. `POST /v1/targets/{target}/drafts` accepts admin-only
`association_confirmed`; `installer-apply` requires `expected_revision` (400
`expected_revision_required` when absent); unresolved artifacts (including
unconfirmed client-proposed associations) are rejected. Closed status/input
schemas use `additionalProperties: false`; MCP tools carry explicit
readOnly/destructive annotations. CLI/MCP structured errors include
`correlation_id` when available; gateway errors carry `X-Correlation-ID` and a
caller-supplied id is accepted only when it matches
`^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$`, otherwise one is generated. Malformed
JSON/overflow/non-finite numbers (e.g. `1e400`, NaN/Infinity) and duplicate keys
are 400 `invalid_request`; hidden and unknown targets return the same status,
code and message. Closed direct/mux routes report `route_not_connected`;
missing manifests/tools/deploy layout report `operator_action_required`.
Reload closes old routes/jobs/SFTP/PTY/forwards for changed targets and redials
with the new config; granting/removing access synchronously detaches and marks
closed sessions/PTYs for revoked or access-changed clients before teardown,
every session/PTY operation resolves the live client/config snapshot and
revalidates current target existence and the client's current target and queue
grants, and token-only rotation keeps sessions. Revocation increments a
per-client revocation epoch captured at operation start, so revoking target
access or the client invalidates in-flight session creation even if the grant
or client is restored before completion. Job-bound session operations also
re-check current job ownership and target/queue authorization; session creation
runs the live recheck last with no await gap before synchronous publication, so
a revoked or removed client publishes no PTY or channel and closes/terminates
the created process and connection, and session listing filters sessions whose
target or job is no longer visible. Denying an approved but uncollected
enrollment removes the appended client block and token hash atomically.

Closed request bodies gain optional `environment` on:

- `POST /v1/targets/{T}/preview`, `/sbatch`, `/shared`
- `POST /v1/targets/{T}/slurm`
- `POST /v1/targets/{T}/sbatch-test` (queue form; draft form rejects environment)
- `POST /v1/targets/{source}/drafts`
- `POST /v1/jobs/{id}/diagnose`

`POST /v1/targets/{T}/preview` and `/sbatch` also accept optional
`prepared_sandbox` (boolean) on private Apptainer fakeroot plans
(`TargetSbatchRequest` and `PreviewRequest` gain `prepared_sandbox: bool |
None = None` after `run_mode`; `TargetSharedRequest` does not); `/shared`
rejects `prepared_sandbox` with 400 `invalid_request` (`prepared_sandbox is
only permitted for private jobs`) and shared preview rejects the key the same
way. A non-boolean value returns 400 `invalid_request` (`prepared_sandbox must
be a boolean`); `root_mode = "clean"` and non-Apptainer runtimes return 422
`plan_invalid` (`prepared_sandbox requires Apptainer fakeroot root mode`);
writer/reader admission conflicts return 409 `sandbox_busy` with no job record
and no scheduler call. Preview and public job responses echo
`"prepared_sandbox": true` only when set; a reader preview reports
`writable_concurrency: null` and `queue_behavior: parallel`.

Example preview body:

```json
{"queue": "gpu-v100", "environment": "development", "overrides": {"gpus-per-node": 2}, "prepared_sandbox": true}
```

The same managed private preview/submit routes accept a granted preset alias in
the `{target}` path. Preview responses keep existing physical fields and add
`selector`, `physical_target`, `preset`, `preset_locks`,
`preset_binding_digest`, `preset_lock_digest`, `budgets` and `queue_limits`
when applicable. Denied alias surfaces return `operation_denied` for an
authorized alias and `not_found` otherwise; private preview and private submit
authorize the alias selector before request-body parsing, so an ungranted alias
with a malformed body still returns the same 404 as an unknown target, while
an authorized alias validates its body and returns 400 on a malformed payload.
Alias job routes require a stored matching explicit `job_id`.
`POST /v1/jobs/{job_id}/release` is an explicit
administrator release operation with the same unsent/confirmed-absent and
pending-cancel terminal recovery rules as the CLI.

Malformed JSON or non-object request bodies, missing path/target parameters
and non-integer query/body integers map to `invalid_request` (400) across exec,
session create/write/read/resize and file stat/list/read/write/upload/upload-tar/
mkdir/remove/rename/chmod routes. Malformed or non-object bodies on job release are
mapped to 400 after the caller is authorized as an explicit administrator
(`admin = true` grants full target/queue/environment access across configured targets).
A release of a live in-flight submission returns 409 conflict. A shared dry-run
on a managed v2 target carries `kind = "shared"` in the preview body. On an
operator-managed route (`route_control = "operator"`) or route-only managed
Slurm stop/refresh, non-admin callers receive `operation_denied` (403) with the
operator-managed route message. `job-diagnose` authorizes an owner or an
operator/admin caller; with
`environment`, it matches schema-3/schema-4 records and schema 5/6/7 records, and schema-4 alias
diagnosis requires current direct visibility or an active preset grant with
revoked/no-grant callers receiving the hidden 404.

V2 error mapping additions: `sandbox_busy` → 409 (writer/reader admission
conflict for the same sandbox key; no job record and no scheduler call),
`preset_locked` → 422 with additive safe `path` and
`reason` (`value_conflict`, `unsupported_precision`, `invalid_value` or
`planner_mismatch`), `preset_quota_exceeded` → 409,
`environment_quota_exceeded` → 409, `unsupported_history` → 409,
`acl_not_in_fragment` → 400; `test_attempts_exhausted` → 409 (not 429 and no
`Retry-After`), `draft_limit_exceeded`/`draft_revision_limit` → 409,
`unresolved_artifact`/`stale_draft`/`shared_profile_conflict` → 409,
`expected_revision_required`/`confirmation_required`/`invalid_fragment`/
`invalid_include_path`/`symlink_rejected` → 400, `unsafe_permissions` → 403,
`lock_busy` → 409, `validation_failed` → 422, `apply_failed` → 500,
`route_closed` → 409, `cluster_mismatch` → 409, `EnrollmentBusy` → 409;
existing `shared_create_denied` (403),
`pool_state_unpriced` (503), `not_found` (404, identical for hidden/absent
objects), `invalid_request` (400), `plan_invalid` (422) and rate-limit
`Retry-After` behavior remain. Admission and state error codes: 409
`pool_quota_exceeded`/`partition_quota_exceeded`/`client_quota_exceeded`
(pool/partition/client limit exceeded; no scheduler call),
409 `already_dispatched` (dispatch authorization attempted for a record that is
no longer a reserved intent), 422 `invalid_resources` (invalid/unpriced plan
resource vector), 503 `state_write_failed` (durable intent/settings write
failed; no charge), 503 `rate_state_unavailable` (submission rate state
unavailable/corrupt), and 503 `rate_limit_unavailable` (inspection/draft rate
state unavailable). A lost/ambiguous submit raises HTTP 503 with audit code
`submission_uncertain` (`record.uncertainty_code = submit_uncertain`), retaining
the charge for reconciliation. Duplicate JSON keys, repeated or conflicting
override representations and explicit null or wrong-typed values on locked
paths fail before planning; a valid lock over a tightened cap remains
`plan_invalid`. Preview and status return HTTP 200 with
`quota_available: false` and unavailable `state_corrupt` blocks; admission maps
`state_corrupt` (and other unavailable store states) to HTTP 503 until state is
reconciled. Job-scoped
exec/session/file dials on a non-dialable managed job return 409 with
`job ... is not ready (state ...)` for states such as `pending_trust`,
`identity_mismatch`, `incomplete_binding` or `cluster_mismatch` (configured
route-cluster drift also refuses managed attach without transport); a
pending-trust prerequisite is resolved only by the operator-only API above,
never by an agent route. Capability gates (`environment_support`,
`build_manifest_v2`, `stdout_stderr_separated`) return `stale_policy` when a
reload removed the target. `refresh_target` and `stop_target` re-read the
target and re-check the route-control gate under the target lock before
mutation, so a concurrent reload cannot bypass the route-control/route-only
restriction.
Scheduler observation failures persist sanitized
`scheduler_status`/`scheduler_code` on the record (for example
`binding_mismatch`, `binding_not_found`, `accounting_unavailable`,
`scheduler_unavailable`, `permission_denied`, `unsupported_capability`) and
never transition state or release quota; public projections omit internal
correlation state. Public job responses add
`scheduler_running`/`endpoint_published`/`authenticated_ready` and `readiness`,
and multi-node preview/start responses add additive `multi_node_scope`.
Preview/status derive usage from one validated store snapshot; when the scan is
incomplete they return HTTP 200 with `quota_available: false`,
`quota_remaining: {"unavailable": true, "code": "state_corrupt"}` and
`usage: {"unavailable": true, "code": "state_corrupt"}` with no numeric/zero
capacity counters (never `[]` zero usage), while admission returns HTTP 503
`state_corrupt`. Preview quota also fails closed on
an active-but-uncharged record (`state_inconsistent`) and on a pool member
record whose stored pool id differs from the member pool (pool unavailable),
mirroring admission. Old preset/binding fields remain rejected 400 before
dispatch on canonical targets and aliases. Shared v2 pins
the queue default environment and rejects differing environment/overrides/root/home.
A rotated deployment identity (`container.host_home`, target `clean_home`, pin,
`home_base` or `storage-root`) or changed persisted login/compute provision-env
hook returns 409 `shared_profile_conflict` while the
prior shared job stays active and creates a new shared job after it terminates.
Prior frozen identities that lack `host_home` or `clean_home` fail closed for
shared reuse and reconstruction rather than being silently reused.

Installers reject fragments containing `config-version` (`invalid_fragment`) or
`clients` (`acl_not_in_fragment`); ACL patches stay separate and are never
applied automatically. V2 fixture/installer artifacts omit hooks and the
queue-local deployment pin; `trust_status` is `pending` unless a local pin is
present.

### 7.4 `computeMCP-slurm` shim

`--environment ENV` filters `sinfo` (`partitions`), `squeue` (`jobs`) and
`sacct` (`accounting`) and is forwarded as `"environment"` when supplied. The
same validation, sanitization, read-only enforcement, argv[0] inference and
native-command rejection (`sbatch`, `srun`, `salloc`, `scancel`, `scontrol`,
`sacctmgr`) remain. Invalid environment names fail locally with structured
`invalid_request` exit 2.

### 7.5 Data-directory grants and mount delta

Data-directory grants add no TOML configuration keys, target/environment/preset
defaults or client access-tree grants; grants remain durable operator state
under `<state-root>/data/` and job selection is always an explicit per-job
`data_handles` input. The shipped bundle advertises capability
`data_mounts_v1` (also in helper `--capabilities` and manifest/gateway
negotiation) and the typed helper operations `DATA_PROBE` (route-node
directory observation without shell interpolation) and `DATA_ACTIVATE`
(one-use activation decision file write). Top-level target status
`data.{supported,request,mounts,job_kinds,max_handles,capability}` reports
target eligibility (multijob and policy-enabled) offline and is not
helper-negotiated; `capability` is always `"data_mounts_v1"` and does not
imply helper support. `slurm_capabilities.data.mounts` and
`slurm_capabilities.helper_protocol_capabilities.data_mounts_v1` are the
helper-gated values, and are what callers must gate data mounts on (on the
`/v1/targets/{target}/slurm-capabilities` payload
`helper_protocol_capabilities` is at the top level). `DATA_PROBE` remains
read-only and its missing-directory records include `parent_canonical_path`,
`parent_exists`, `parent_is_directory` and `parent_writable` on the route.
Revision 4 added
capability `data_source_create_v1` (included in current bundle revision 8) and typed operation
`DATA_CREATE_SOURCE` (remote cost 0): admin approval of a pending data request
whose source directory is missing, and authorized pre-use recovery before job
mount at submission/startup or activation, create that single-level directory
on the target over the already-open route as the route account, after
pre-validating the canonical parent-derived candidate against protected paths,
then re-probe; pre-use recovery applies only to an active `rw` grant with
`data_source_create_v1` and is audited, while missing `ro` sources or failed
creation deny activation and terminate the managed job failed with a
diagnostic and scheduler cancellation. Approval validates destination/mount
selection and request state before calling `DATA_CREATE_SOURCE`, so
deterministic approval rejection (for example protected mount-at or
label/identity/bind conflict) leaves the target filesystem unchanged, and
same-request decisions are serialized in the gateway. The parent must already
exist and be writable/searchable; creation is `mkdir` mode `0755` masked by
umask with no recursive parents. Only a path reported missing by `DATA_PROBE`
is created: an existing directory (including a symlink resolving to one)
follows normal existing-source approval, an existing file or other
non-directory returns `data_source_not_directory`, and a dangling symlink is
never created (`data_source_missing`). `DATA_CREATE_SOURCE` itself refuses any
existing target (file, directory or symlink) with `data_source_changed`.
Proactive `data-grant`, repeat-approval retries and read-only `DATA_PROBE`
never create or repair missing sources; submission/startup and activation
preflight recreate a missing `rw` source only through the authorized
single-level `DATA_CREATE_SOURCE` path. Older helpers without the capabilities reject data
payloads/operations and fail closed; the gateway sends data fields and
operations only after capability negotiation, and approval of a missing source
fails closed with `data_capability_missing`/unsupported capability without
`data_source_create_v1`. Current bundle revision 8 advertises
`job_artifacts_v1`, `data_source_create_v1`, `placement_overrides_v1` and
`test_only_placement_verify_v1` in addition to `data_mounts_v1`; deploy the
gateway first because an old gateway rejects the unknown
`test_only_placement_verify_v1` manifest key fail-closed, and a new gateway
rejects an old manifest through the parser v8 and `inspect_kinds` contract
mismatch for typed operations. Headless artifact/log-paging
retrieval of a data handle reuses the recorded plan: the gateway requires a
valid recorded `data_plan_digest`, sends it to the helper, rechecks current
grants before and after the helper result and discards output on revocation or
source change; a shared workspace rechecks current shared-use before and after.

The gatewayctl additions are the eight `data-*` commands (`data-requests`,
`data-request`, `data-approve`, `data-request-cancel`, `data-deny`,
`data-revoke`, `data-grant`, `data-grants`) plus repeatable `--data-handle` on
`target-sbatch`/`target-shared` (including `--dry-run`). Global `--client`
(credentials) and `--json` stay before the subcommand; `--for-client` is the
data list filter. MCP adds seven `computeMCP_data_*` tools and optional
`data_handles` on `computeMCP_job_start`/`computeMCP_job_preview` for private
(interactive/headless) and shared jobs; HTTP adds `/v1/data/*` and extends
`/v1/targets/{target}/preview`, `/sbatch` and `/shared` with `data_handles`.
Normalized sorted handles (max 32) are part of planning/idempotency; empty or
omitted means no data mounts, with no implicit selection. Preview is strictly
offline (no route open, helper contact or filesystem probe), reports
availability `unchecked`, and shared preview exposes caller-specific grant IDs
rather than another participant's. Private plan digests include grant
identity/revision; shared plan digests use client-independent mount facts plus
the frozen audience, with per-client grants kept in `audience_grants` evidence
outside the digest. The helper validates plan contents/digest and fails a
nonempty data job closed when the plan file is missing, malformed or
digest-mismatched.
Job record schema 6 adds `data_handles`, `data_mounts`, `data_audience`,
`data_audience_grants`, `data_plan_digest`, `data_attached_clients` and
`data_activated_at`, and schema 7 adds canonical agent `placement_overrides`;
schema 3/4/5/6 records remain readable with empty data/placement defaults. Per-job protected helper settings add
`COMPUTEMCP_DEPLOYMENT_GENERATION` and `COMPUTEMCP_DATA_ACTIVATION_TIMEOUT`
(default 600 s, range 1..3600 s) only for data-capable helpers; these are not
ambient operator environment or TOML keys. Full contracts are in
[slurm-managed-queues.md](slurm-managed-queues.md#56-operator-approved-data-directories-and-job-mounts).

## 8. Clean start and authoring config v2

Start with [the example TOML](../examples/config-v2.example.toml) or run
`computeMCP-gateway --bootstrap` for guided setup. The checklist below is for
managed Slurm. For a direct host without a container, see
[native host access](#52-native-host-access-for-non-slurm-targets).

Authoring checklist:

1. Put `config-version = 2` in the entry file only; included fragments stay
   version-free.
2. Declare `[resource_pools.<pool>]` maxima and optional partition budgets;
   every canonical Slurm target references one configured pool, and every
   partition cap on a referenced pool names a partition used by a queue or stub
   on that pool.
3. Define `[targets.<T>]` route, bundle and container settings plus optional
   reusable recipes under `T.environments.<name>`. A canonical target with any
   runnable queue requires `[targets.<T>.bundle]` and
   `container.storage-root`; a pure discovery-only stub target may omit
   `[container]` only with an explicit bundle `deploy-dir` for helper
   deployment. A bundle-less stub still loads route metadata but cannot run
   live helper inspection.
   Check the [path and memory rules](#paths-and-memory-values) below.
4. Define `T.queues.<alias>` with partition, account/QoS or explicit site
   defaults, nested `.limits` (`nodes`, `time`, optional per-node caps),
   `.node`, and optional `.allocation`, `.stages`, `.provision-env`, `.test`
   and queue-local `.environments`.
5. Configure `T.slurm.inspect` and its `fields` for observation, discovery and
   accounting; accounting lookback is
   `slurm.inspect.accounting-lookback-seconds`.
6. Write `clients.<id>.access.<target>` trees with explicit environments,
   max-jobs, test, associations and shared-use, plus optional
   `environment-limits`, `resource_limits` and `admin = true` only on explicit
   operator clients.
7. Add `[presets.<alias>]` definitions and `[clients.<id>.presets.<alias>]`
   grants only when locked aliases are wanted.
8. Validate with the real loader and preview plans, then complete the
   [site checklist](#13-site-checklist-and-limitations). Keep the previous
   config active until cutover and roll back per [section 12](#12-rollback).

### Paths and memory values

Keep homes separate from storage, environments, images, writable layers,
state and deployment files. Neither directory may contain the other. This
also applies to `host_home`, direct targets and dotted environments.

- **Storage:** On canonical Slurm targets, use absolute paths for
  `storage-root` and `home_base`. Direct targets also accept subdirectories
  under `$HOME` or `~` on the remote host. Never set the storage root to
  `/`, `$HOME` or `~` itself. Omit the trailing slash: the loader removes one,
  but the wizard rejects it.
- **Homes:** Setup and add-target default `home_base` to
  `/scratch/USER/computemcp-homes`. If you omit it in a hand-written config,
  the policy derives
  `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`.
  The direct shell fallback uses `<storage-root>-homes/<deployment_id>`.
- **Deployment:** `bundle.deploy-dir` accepts an absolute path, `$HOME`, `~`
  or a subdirectory under either. Relative paths, `.`, `..`, `//`, root `/`
  and overlap with state are invalid. Config and bundle validation protect
  custom deployment paths from overlap with homes. The direct provision
  shell helper checks only the default `<storage-root>/bundle`.
- **State:** The runtime helpers check the effective state directory
  (including explicit `COMPUTEMCP_STATE_DIR`) against homes, `home_base`,
  `host_home`, deployment, environment, image and writable paths. The state
  directory cannot contain the storage root.

| Memory setting | Format |
| --- | --- |
| `container.memory` | `0`, `"0"` or an exact whole-MiB quantity |
| `node.memory` | Non-empty Slurm memory string, not a bare TOML integer |
| Positive pool, partition, queue or test memory written by setup | Quoted `"<MiB>M"` |
| Positive client `resource_limits` memory written by setup | Integer MiB |
| Zero pool-partition or client memory written by setup | Quoted `"0"` |

Manual Slurm options reject floats, tables, dates, `null` and arrays containing
booleans or floats at load and render time.

### How the tools write files

- Config writers use unique temporary files, publish changes atomically and
  preserve ownership during cleanup. If bootstrap fails, setup restores
  overwritten files, even with `--force` or a malformed token file.
- Adding a client restores the original config if validation fails, including
  when an explicit token file is missing or malformed. `append_token_hash` and
  `append_include` preserve TOML comments and quoting, validate the reparsed
  table and leave malformed files untouched.
- Setup and client writers quote dotted identifiers so TOML treats them as
  literal names: `[clients."ci.bot"]`, `[targets."site.a".queues."gpu.a"]`,
  `[resource_pools."pool.a"]` and `[presets."pre.a"]`. Bare names stay unquoted.
- `draft-export` uses no-replace semantics (`O_EXCL`). It refuses existing
  files and symlink destinations.

## 9. Legacy compatibility and deprecation

The legacy v1 policy schema is removed and there is no migration tool. Config
v2 is the only parser: `config-version = 2` is required in the entry file,
versionless files fail load, and removed v1 config keys, job schema 1/2
records, `remote_state = "gateway"`, the legacy bundle alias
(`computemcp-slurm`), legacy shell provisioner/SlurmProvisioner stages, mux
protocol 2 and legacy mux aliases/actions are rejected or removed.

- There is no `--preset` CLI flag, MCP `preset` parameter or legacy preset
  forwarding. Canonical v2 targets and preset aliases reject raw preset fields
  before dispatch on every managed route, including mixed selectors.
- `queue`, `environment` and `walltime` are valid only on managed v2 queue
  targets. A non-Slurm/non-managed target rejects them (and other policy-only
  body fields) with HTTP 400 `invalid_request`; they are never ignored, and
  there is no silent downgrade to a versionless plan.
- Old request IDs remain replay-safe: replay checks current authorization, then
  compares the persisted original intent. Identical canonical intent returns the
  original record; changed intent conflicts. Schema 1/2 records fail load; an
  old pre-schema-3 history on a pool member returns `unsupported_history` for
  canonical replay and `pool_state_unpriced` until reconciled/drained.
- Managed known-ID observation/cancellation requires the deployed
  bundle-manifest capability `job_name_binding_v1`; a manifest reporting
  `false`/missing fails closed (`unsupported_capability`, zero `scancel` calls)
  with no numeric fallback. `INSPECT` uses `sinfo -a` and `squeue --all` for
  hidden partitions/states; a configured `cluster_id` scopes accounting and
  `own_associations` only; `jobs`/diagnose forward only an unambiguous observed
  record cluster; known-ID accounting uses exact `-j` user/cluster with no
  lookback. Build generation requires `build_manifest_v2`; mixed/partial build
  settings fail closed, and helper protocol 1, renderer
  `computemcp-slurm-renderer-v3`, bundle revision 8 and additive capabilities
  `job_artifacts_v1`, `data_source_create_v1` and `placement_overrides_v1` are
  current. Headless
  artifact/log-paging retrieval requires `job_artifacts_v1` (plus
  headless/workspace and data-mount capabilities as applicable), a live target
  route and a terminal private headless record; an old deployed manifest
  returns `unsupported_capability` while legacy logs work, and a new bundle
  deployed to an old gateway fails closed on the unknown
  `test_only_placement_verify_v1` manifest key (deploy gateway first), while a
  new gateway rejects an old manifest through the parser v8 and `inspect_kinds`
  contract mismatch for typed operations. Legacy log tails keep their 32 KiB
  output/codes and require no `job_artifacts_v1`. Missing-source approval
  requires `data_source_create_v1` and fails closed with
  `data_capability_missing`/unsupported capability on an old deployed manifest
  while existing-source approvals keep working.
- Target-level `idle_stop` is inherited by environment targets only; the
  declaring target keeps its default container out of the idle watcher.
- Managed-stage validation (prohibited stage options such as `export` or
  `reservation`, unsupported `slurm.sbatch` option names outside the
  provisioning helper allowlist, exact whole-minute stage time values) applies
  to every queue stage at load, preview, render and bind. A total `ntasks`
  value must divide evenly to one task per node; `ntasks-per-node` must be `1`
  when `cpus-per-node` maps to `cpus-per-task`.
- `proxy_jump` is accepted for tunnel transport and rejected for direct
  transport. `native_access` is strict, defaults to `false`, and follows
  [5.2](#52-native-host-access-for-non-slurm-targets).
- Administrator identity requires explicit `admin = true`; it authorizes admin
  routes and synthesizes full target, queue, environment and private-job access
  across every configured target without access-tree entries, bypassing
  client-level slot and resource-limit ceilings while site/pool-level caps
  still apply. Wildcard access never implies administration.

### 9.1 Upgrading from v1 (checklist)

- Removed v1 keys fail closed at load: client `targets` and `job_limits`
  (moved to `clients.<id>.access.*`), unprofiled Slurm targets (use
  `[targets.<T>.queues.<Q>]`), `sbatch-map`/`srun-map` (use stage `mapping`),
  target-level environment recipe host pins on canonical Slurm targets
  (queue-local `[targets.<T>.queues.<Q>.environments.<E>]` owns
  `host_key_sha256`; non-Slurm v2 dotted environments still accept
  `host_key_sha256`; target pins are never inherited), and
  `bundle.source = "computemcp-slurm"` (only `computemcp-container`).
- CLI/approval breaking flags: `approve` takes
  `--access-json`/`--access-target`/`--access-*` plus optional
  `--resource-limit`; `--job-limit` and legacy grant flags are removed; there
  is no `--preset` flag; new subcommands are listed in §7.1.
- HTTP: new routes and structured JSON errors with correlation IDs; an unknown
  remote path returns 404 `not_found` (not 502 `transport_error`); malformed
  bodies return 400 `invalid_request`; `/shared` rejects `queue`/`walltime`
  (§7.3).
- Bundle: redeploy revision 8 (renderer v3, parser v8, helper protocol 1,
  manifest capabilities incl. `placement_overrides_v1`,
  `test_only_placement_verify_v1`); deploy the gateway before the bundle; with
  `auto-deploy = false` the deployed copy stays pinned with a warning, and
  typed/capability-gated operations against the old helper fail closed until
  the operator copies the new bundle manually.
- Job records: no migration; record envelope `version = 2` is required (other
  envelope versions are rejected); schema 1/2 records and
  `remote_state = "gateway"` are rejected; schema 3-7 are readable. Drain
  schema 4-7 jobs before downgrading (§12).
- Host-key pins: queue-local `host_key_sha256`/accept-new rules in §6; a
  pinless job admitted under `accept-new` needs operator-only
  `Gateway.adopt_pending_job_host_key`; `pending_trust` jobs fail closed until
  pinned (see also operations.md operator pins).
- MCP surface: added `computeMCP_job_preview`, `computeMCP_slurm`,
  `computeMCP_target_draft`, `computeMCP_job_test`, `computeMCP_job_diagnose`;
  optional `environment` on the routes in §7.3; closed schemas
  (`additionalProperties: false`), readOnly/destructive annotations, `job_wait`
  timeout 0..86400, no `preset` parameter (§7.2).

## 10. Security boundaries and threat model

- Gateway TOML and operator control-plane actions are trusted input. Client
  requests are never authority for account, QoS, partition, stages, host
  modules, scripts, storage roots, host paths, credentials or pins. A local
  environment cannot inject scheduler parameters, host shell code, extra quota
  or looser limits; its hooks are only the operator-reviewed queue
  `provision-env` login/compute lists resolved per stage.
- Access is denied by default. Missing target/queue/environment/partition
  entries are hidden; hidden and absent objects return identical `not_found`.
  Access trees are additive only within explicitly listed queues; no cross-alias
  union and no implicit default environment. Admin identity requires explicit
  `admin = true`, authorizes admin routes and synthesizes full
  target/queue/environment and private-job access across every configured
  target without access-tree entries, bypassing client-level slot and
  resource-limit ceilings while site/pool-level caps still apply. Wildcard
  target access and alias grants never imply administration, and
  administration never implies alias rights.
- Interactive second factors authenticate only the SSH route login (password,
  keyboard-interactive OTP, or encrypted-key passphrase); there is no
  listener-side or per-channel 2FA protocol. Provisioning, the loopback
  listener/forward and mux/helper channels are created only after route
  authentication succeeds; failed, missing, expired or replayed auth or a wrong
  passphrase opens none, container hops stay key-only, and sibling environments
  reuse an authenticated shared login without a second factor. Real in-process
  SSH-server tests cover positive password/OTP, wrong/expired/multi-prompt and
  bad-passphrase rejection, missing factor, replay/failover, mux/helper failure
  and listener/channel non-opening.
- Preset locks are frozen operator policy. Client requests cannot unlock,
  widen, round or replace them, and a lock never raises a cap. Fixed alias
  grants are independent of direct queue grants; removing a direct grant does
  not revoke the fixed alias grant, and shared aliases never inherit all target
  queues. Verification checks structured managed arguments and uniform per-node
  shape before dispatch. Schema-4 records fail closed on old readers; operator
  release is explicit, audited administrator action limited to proven-unsent,
  confirmed-absent, or pending-cancel terminal records; a live scheduler id is
  refused, while a pending-cancel terminal record requires terminal scheduler
  proof or explicit confirmation/evidence.
- Containerless native host access requires explicit `native_access = true`,
  is rejected for Slurm targets and is logged as unsandboxed host privileges on
  connect. It is not a container sandbox and must be used only for
  non-Slurm targets the operator intentionally exposes to a host account.
- Drafts and agent-facing outputs never contain tokens, credentials, host pins,
  private keys, shell hooks, protected storage/home/clean paths or other clients'
  inventory. Drafts never run provisioning hooks, builds, key generation or
  scheduler probes; `TEST_ONLY`/inspection never build containers or acquire
  pins.
- Separate privilege boundaries remain: discovery, draft generation, scheduler
  test, submission, configuration installation and host pin enrollment. A test
  grant or discovery grant never grants submission; a passing test returns no
  job id; an installer never edits ACLs or reloads; no MCP/agent tool mutates
  configuration or policy.
- `fakeroot` templates are protected from writable copies; private writable
  roots and homes are per client; a shared writable root is distinct. Concurrent
  managed writers serialize while they contend for the writable-sandbox lock on
  the same compute node (preview/usage report `writable_concurrency=1` and
  active/queued writer counts; a bounded wait timeout still exits 75),
  including deferred login prepare/configure acquiring the same lock on compute;
  manual/direct contention is refused. The lock is an OS `flock` whose
  exclusion holds per compute node and does not exclude same-key writers on
  different nodes where `flock` does not coordinate nodes (measured on rosi
  GPFS). `prepared_sandbox: true` readers take no lock, run read-only off the
  prepared sandbox with a per-job tmpfs overlay, report
  `writable_concurrency=null` and `queue_behavior=parallel`, and are guarded by
  gateway admission (`sandbox_busy` 409) plus the `<sandbox>.writer` and
  `<sandbox>.readers/<job_id>` markers (exit 75). `clean` uses an
  operator-verified SIF and digest or a derived snapshot of the same
  environment's fakeroot shared sandbox/template, has `writable_concurrency=null`,
  runs concurrently without the lock, and never downgrades to a writable build.
  Host-key pins live only in
  the declaring queue-local environment table; never copy target pins into
  recipes or new queues, and never expose or clone a host key embedded in a SIF.
- Protected container host identity is outside writable layers: the fakeroot
  Dropbear key lives in the `0700`/`0600` operator-only
  `<image-dir>/identity/dropbear_ed25519_host_key`, is bound read-only at
  `/computemcp-identity`, and fails closed if missing, unsafe or overlapping a
  writable tree. Sites unable to guarantee that boundary must keep fakeroot
  provisioning disabled. Operator clean keeps the prepared SIF's own identity;
  derived clean generates a fresh key at
  `/etc/dropbear/dropbear_ed25519_host_key` inside the derived SIF on every
  rebuild.
- Managed job dials use the frozen container account and pin for both direct
  and mux paths; an old job never falls back to a current target default, and
  a missing pin fails closed. Pending-trust binding of an existing job is an
  atomic, one-time operator/admin-only API action (`adopt_pending_job_host_key`)
  with no HTTP/CLI/MCP exposure and requires a configured route cluster to
  match the record's non-None `cluster` (`cluster_mismatch`, no writes); no
  relaxed host-key mode or key copy is allowed. Scheduler binding checks retain
  quota on uncertainty, attempt only the bounded cluster-scoped mismatch
  `scancel` (no numeric fallback) and require explicit authoritative cancel
  proof (`cancel_unproven = false` plus proof fields); generic status/code or
  retry-only results stay unproven and charged uncertain with the scheduler
  id/cluster. Internal correlation state is dropped from public output, and
  only explicit-timezone/epoch accounting evidence is accepted. The residual
  scheduler verify-to-cancel race is documented, not assumed away.
- Hook execution uses a minimal non-interactive Bash environment and never
  inherits the login environment. The login hook applies once at helper startup
  before Slurm/prerequisite detection and for `attach`/`shell`; a bare `module`
  without explicit trusted initialization fails closed before prerequisite
  checks/build/submit/start. Optional gateway Slurm helper settings
  (`COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH`, `COMPUTEMCP_SLURM_CONF`;
  the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias is rejected) are process
  environment only; they compose the helper `PATH` (tools dir, site dirs,
  `/usr/local/bin:/usr/bin:/bin`), and tools/site directories must be existing
  real directories whose final entry and every ancestor are owned by the
  helper account or root with no symlinks and no group/world write bits (a
  root-owned sticky ancestor such as `/tmp` is allowed; the final entry never
  is), enforced with lstat plus an `O_NOFOLLOW|O_DIRECTORY` reopening walk and
  fstat recheck. Fixed system PATH directories are trusted constants. The
  helper derives `HOME` from the account database, maps
  `COMPUTEMCP_SLURM_CONF` to child `SLURM_CONF`, and keeps inherited `SLURM_*`
  stripped.
- Preview/status and inspection derive capacity from one validated store
  snapshot; unreadable state reports `unavailable` with `state_corrupt` and no
  numeric remaining capacity rather than zero usage. Runner output separates
  machine stdout from sanitized stderr diagnostics so a site warning cannot
  manufacture submission uncertainty.
- Site isolation gates remain mandatory: untrusted container code must not
  authenticate directly to Slurm, reach scheduler sockets, modify trusted
  helpers/state or read other clients' homes. PATH shims are not enforcement.
  Sites unable to guarantee isolation keep v2 queues disabled.

Data-directory access extends the v2 threat model with explicit
operator-approved directories: grants do not grant queues, environments or
resource rights, and resource handles are not bearer credentials. Sources are
canonical absolute directories verified over an open authenticated route
(`DATA_PROBE`); `/`, protected state/bundle/image/writable/identity/credential
paths, whole-home roots/ancestors containing the configured target host home
(`container.host_home`; symbolic `$HOME`/`~` host homes resolve against the
route account home reported by `DATA_PROBE` or cached from the route-open HOME
probe, cleared on route invalidation, and fail closed when unresolved), and
sources containing or under protected
credential/control components are rejected, while research subdirectories
under a home are valid when they do not expose such credentials or contradict
a managed home/workspace bind. Final source directories may be owned by
another user and accessed through group/other permissions or ACLs; intermediate
ancestors may have any ownership, permissions and symlinks, with mutable
shared-storage path replacement accepted as a residual risk. An `rw`
approval additionally requires actual write access on the final source
directory, while `ro` accepts readable non-writable directories. Pending-request
approval is the only path that may create a missing single-level source
directory: it validates destination/mount selection and request state before
calling `DATA_CREATE_SOURCE`, pre-validates the canonical parent-derived
candidate against protected paths, requires the parent to exist and be
writable/searchable, then creates the directory via `DATA_CREATE_SOURCE` under
the canonical expected parent as the route account (mode `0755` masked by
umask, no recursive parents). Only a path reported missing by `DATA_PROBE` is
created: an existing directory (including a symlink resolving to one) follows
normal existing-source approval, an existing file or other non-directory
returns `data_source_not_directory`, and a dangling symlink is never created
(`data_source_missing`); `DATA_CREATE_SOURCE` itself refuses any existing
target (file, directory or symlink) with `data_source_changed`. Deterministic
approval rejection leaves the target filesystem unchanged and same-request
decisions are serialized in the gateway. Proactive grants, repeat
approvals and read-only `DATA_PROBE` never create or repair missing sources;
authorized `rw` pre-use recreation before mount at submission/startup or
activation uses the same single-level creation path and is audited, while
missing `ro` or failed creation fails activation closed into a terminal failed
job. Protected container
destinations include `/computemcp`, `/computemcp/workspace`,
`/computemcp-identity`, `/computemcp-runtime`, `/proc`, `/sys`, `/dev`, `/etc`,
`/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`, `/lib32`, `/libx32`, `/run`, `/tmp`,
`/boot`, `/var`, `/opt`, `/root` and the actual managed home(s)/workspace;
approval and selection reject protected/overlapping destinations and
contradictory source modes. The compute-node gate revalidates plan contents,
source directories and canonical paths before any container or user command, fails closed
on a missing/malformed/digest-mismatched plan for a nonempty selection, then
waits for a one-use gateway activation decision (`DATA_ACTIVATE`,
`data_mounts_v1`) bound to job ID, deployment generation, nonce and plan
digest. Runtime binds enforce `ro`; Docker uses
`--mount` (never `-v`) and Apptainer strips bind environment variables and
unwanted implicit builds. Shared selections use the non-admin shared-use
audience intersection and exact reuse matching, with a per-client explicit
attach ledger for jobless paths. Grants reference mutable shared HPC storage:
point-in-time checks narrow but do not eliminate replacement races; datasets
are not snapshots or hashes; `ro` is not an external-writer guarantee;
symlinks inside a tree retain container semantics; copied data and UNIX
privileges/hard links remain outside the grant; revocation blocks queued
startup and new shared attaches, closes affected shared sessions, and cannot
retract already-running private processes/mounts until they end or are
cancelled. Headless artifact/log retrieval is read-only over recorded
workspace/data mounts with relative paths, descriptor-relative `O_NOFOLLOW`
opens, device/inode checks and pre/post identity tokens; it rechecks recorded
data grants and shared-workspace shared-use before and after the helper result,
never accepts host paths, never allocates a job or endpoint, and reads current
live bytes with no snapshot/TTL/gateway copy. This is not full hostile-user sandboxing. Audit records include
actor/target/request/grant/job IDs, revisions and correlation IDs without
data contents or credentials.

## 11. Limits and defaults

| Item | Default / bound |
|---|---|
| Target `access.max-jobs` | 1 when omitted; `0` disables private starts; non-negative integer within policy count bound |
| Queue `access.max-jobs` | Inherits target cap when omitted; effective `min(queue, target)`; positive value requires environments and a non-stub queue |
| `environment-limits.<name>` | Optional non-negative target-wide cap across queues; grants no access; names a known recipe/local environment |
| Preset definitions and grants | v2 only. Closed leaf registry; single parent; forward references allowed; maximum chain depth 16 definitions inclusive; requires physical target anchor and explicit `max-jobs` grant within effective target ceiling |
| Preset error codes | `preset_locked` 422 with safe canonical `path`/`reason`; `preset_quota_exceeded` 409; valid lock over tightened cap remains `plan_invalid` 422 |
| `shared-create` / `shared-use` | `false` by default; creation also requires positive target/queue allowances, `shared-use = true`, named default-environment grant and is validated at load; shared reuse requires a matching frozen deployment identity digest that includes `container.host_home` and target `clean_home`, pin, `home_base` and `storage-root`, and compares persisted login/compute provision-env hooks with recomputed current values; prior identities lacking these fields fail closed |
| `node.memory` and manual Slurm options | `node.memory` is a non-empty memory string at target and queue scope (bare integer rejected); manual option scalars are string, integer or bool and arrays contain only strings/integers; floats, tables, dates, `null` and bool/float arrays fail load and render |
| Preset slot scope | Active preset slot counters count schema 4, 5, 6 and 7 records of the same client/alias on the planned physical target only; retargeted jobs remain on their old target and schema-3 records do not count |
| Inspect timeout / output / cache | Defaults 10 s / 262144 bytes / 30 s (`cache-seconds = 0` disables). Config enforces `timeout-seconds` 1..120 and `max-output-bytes` 1..1048576 at load; out-of-range values fail load instead of clamping |
| Accounting lookback | `targets.<name>.slurm.inspect.accounting-lookback-seconds` integer 1..2592000, default 86400 (`now-1days`); additive OBSERVE field forwarded only when widened |
| Pagination | Configurable `pagination.default`/`pagination.max` (defaults 100/500; `max >= default` and `max <= 500` enforced at load), cursor 600 s (bound to observed_at/row digest), max offset 10000 requiring a positive integer (`<= 0` rejected at load); effective page size is `min(default, max)`; rows beyond the cap return `incomplete = true`/`code = cursor_max_offset_exceeded` and drafts fail closed |
| Draft lifetime / live drafts / revisions | 30 min / 8 per principal per source, 16 total / 8 |
| Test attempts / min interval | 5 per draft lifetime / 15 s; rate limits remain per pool/principal |
| Process kill grace | Default 2 s; `process-kill-grace-seconds = 0` is honored exactly (no substitution) |
| Queue nested limits | `[targets.<T>.queues.<Q>.limits]` requires `nodes` and `time`; optional independent `gpus-per-node`/`cpus-per-node`/`mem-per-node` derive from resolved node when omitted (hardware tracking) and pin when explicit; `default-time` stays on queue table and `default-time <= limits.time`; effective max nodes `min(limits.nodes, allocation.max-nodes)`; flat/sibling and mixed forms rejected; `allocation.max-nodes` and request nodes are bounded to 100000 |
| Queue `default-time` | Required quoted duration string resolving to exact whole minutes (`"00:30:00"`, `"MM:SS"` or minutes such as `"30"`; a bare TOML integer is rejected) on the queue table; `default-time <= limits.time` |
| Queue allocation defaults | `allocation.default-gpus` and `allocation.default-cpus` are active queue allocation defaults and participate in planning, preview and rendering |
| Client `resource_limits` | Values at or below the pool maximum are accepted even when above a partition cap; effective per-dimension limit is `min(pool maximum, partition cap, client limit)`; positive memory is stored as integer MiB |
| Drafts and state | Advisory per-principal index (list reconciles valid untracked records and prunes expired orphans), 3600 s prune grace, full render-affecting source-revision digest (credential/host-key rotation blocks stale export/install), cross-draft attempt ledger with dynamic global `[drafts]` defaults, `@site-default` sentinel matching, admin confirmation for client-proposed associations (no client self-confirm; legacy drafts `stale_draft`), explicit state root, corrupt attempts fail `rate_state_unavailable`, failed installer rollback retains fragments/backups, config owner UID/GID and root/include ownership/no group-world-write preserved/checked; state/deploy overlap with homes or each other rejected at config load/bundle resolution/layout/shell helpers, runtime helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state against homes/deploy/environment/image/writable and reject state containing storage-root, and deploy-dir cannot be root `/` (custom deploy-dir validated at config load/bundle layout; shell helpers enforce the default path) |
| Jobs and audit | Shared profile lease auto-renews/releases, detached ready jobs show `detached: true` and reattach via ATTACH on next use, shutdown/target-stop detach concurrently under 5 s, future rate events clamped, rate decisions bound to explicit locked policy snapshots (including both draft TEST_ONLY consume paths), dynamic fair per-principal share across active and waiting principals with aggregate cap (waiting entries store their request cost and are recorded/refreshed only when it fits effective pool and fair-share principal limits; oversized requests denied without waiting or reserving capacity; dynamic lower limits prune unservable waiters; servable entries survive window boundaries with 3-window/180 s TTL, bounded 128 per pool per bucket (overflow evicts the oldest excess waiting principals first and retains the current newest principal) and served removal with simultaneous denials sharing the oldest tier; lone principal uses full limit when nobody else is active/waiting), inspection cache hits consume rate budget, parsed records bounded to 8 MiB separate from raw helper budget, corrupt-state scope uses surviving target/pool, stale `.tmp-*` pruned after 1 h, structured `slurm_audit` records with duration/resource vector and operator-controlled log retention |
| Mux typed timeouts | Validated `timeout_s` honored for every typed operation; managed lifecycle default (including OBSERVE/CANCEL) 900 s helper budget plus 905 s gateway client deadline, one-query operations 15 s; transport fallback uses `timeout_s + 5` capped at 7205 s or 905 s when absent; explicit bound 7200 s plus 5 s grace (max 7205 s) |
| Native host access | `native_access` strict boolean default `false`; bare targets without container, bundle or provision_command reject load; requires no container/bundle/provision_command; rejected for all Slurm targets |
| Environment seed/revision hashes | `sha256:` recipe build revision hashes the versioned build manifest v2 (target/queue/environment, image/gpus/build/architecture, canonical source identity, selected build-stage setup digest, build helper revision, `build-revision`) without the host pin; deployment digest includes the local pin, `container.host_home` and target `clean_home`; prior identities without those fields fail closed for shared reuse and reconstruction |
| `build-revision` | Optional safe token matching `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`; default `"0"`; recipe scalar overridden by local; manifest v2 `build_manifest_version = 2`; mutable OCI tags remain `source_identity_verified = false` |
| Scheduler parser/hostlist bounds | Helper parser `computemcp-slurm-ops-parser-v8`; squeue and squeue-binding projections use `0x1F` delimiter; parser versions `sinfo-delimited-v2`, `nodes-delimited-v1`, `squeue-delimited-v4`, `sacct-delimited-v4`, `sacctmgr-delimited-v1`, `squeue-binding-v4`, `sacct-binding-v4`, `sbatch-delimited-v1`, pinned in `bundle-manifest.json`; `nodes` is enabled by default when a present target `slurm.inspect` table omits `operations` (or includes `nodes`), disabled when an explicit `operations` list omits it, and requires an explicit caller queue alias; its fixed helper argv is `sinfo -h -N -p <partition> -o` with `%N|%P|%a|%T|%E|%c|%m|%G|%f`, gateway partition intersection omits hidden/unauthorized rows, and any malformed/wrong-field-count row or invalid/overlong `%E` reason fails closed (no partial page; reason cap 128 in helper and gateway; delimiter/control/C1/Cf/Cs/Zl/Zp/bidi rejected; empty/`none`/`(null)`/`n/a` normalized to null); accounting rows use the fixed 16- or 17-field `sacct` projection selected by a once-per-process `sacct --helpformat` probe (`TimedOut` included only when listed; Slurm 23.11 uses 16 fields without it and newer versions are expected to expose it, with 24.05 remaining a site check; `NodeList`, `DerivedExitCode` and `Reason` always requested; probe failure fails closed; response advertises `sacct_field_variant` `timed_out`/`base` and the gateway requires it on accounting `ok` results and rejects unknown/mismatched variants), `NodeList` bounded to 512 bytes/256 expanded nodes (explicit error, never truncation), `TimedOut` `0`/`1`/empty as bool/null, `DerivedExitCode` empty or `n:m`, and 128-character sanitized/null-normalized `Reason` (new fields optional for old records); nodelists at most 512 bytes, 64 comma groups, 64 range items, 18-digit range endpoints, and 256 expanded nodes without returning the expanded form; partition lists at most 16 entries; squeue comments bounded at 256 characters without control characters; malformed ordinary rows isolated with at most 64 skips and 10 warnings, managed rows fail closed; all-malformed/over-limit pages and repeated `(partition, node)` rows fail closed; `sinfo -N` partition node counts derive from distinct accepted rows; `ALLOCATED+`/`ALLOC+` and node-state suffix flags (`-` planned and `?` degraded remain available) normalized; blank `MaxNodes` becomes unlimited |
| `image-digest` | `sha256:` plus 64 lowercase hex for clean images; must appear together with `clean-image` (operator clean) or both absent (derived clean) |
| `clean_source` / derived source | Clean-only settings keys `COMPUTEMCP_CLEAN_SOURCE` (`operator` or `derived`) and `COMPUTEMCP_DERIVED_SOURCE_REVISION` (fakeroot recipe revision, derived only); legacy clean settings infer operator when `clean-image` and `image-digest` are present; derived requires inherited image/build-location provenance, Apptainer runtime, no host pin and a shared-sandbox/template source; derived manifest source identity kind `derived-sandbox` with `verified = false` and content check via `sif_digest`; configure verifies the source stamp or template manifest and start verifies only its own derived manifest, `sif_digest` and shared-sandbox stamp without building or taking the generation/writer lock |
| `prepared_sandbox` | Job field, private Apptainer fakeroot jobs only, boolean; no TOML key; settings key `COMPUTEMCP_PREPARED_SANDBOX` `1`/`0`; shared rejected (MCP local; HTTP 400 `invalid_request` `prepared_sandbox is only permitted for private jobs`); non-boolean 400 `invalid_request` (`prepared_sandbox must be a boolean`); clean or non-Apptainer 422 `plan_invalid`; admission conflict 409 `sandbox_busy`; helper exit 2/75/1 (validation/headless marker, busy or duplicate marker, overlay probe or sandbox verification); markers `<sandbox>.writer` (0600, `O_CREAT\|O_EXCL`) and `<sandbox>.readers/<job_id>` (0600); reader preview `writable_concurrency: null`, `queue_behavior: parallel`; one private job slot, excluded from writer counts; bundle manifest capability `prepared_sandbox_v1` |
| Job record schema | Readable canonical records are schema 3 (frozen environment/deployment identity), schema 4 (locked-preset selector/alias/binding lock digests/parent chain), schema 5 (headless/workspace fields), schema 6 (explicit data mounts/shared attach ledger) and schema 7 (canonical agent placement overrides); schema 1/2 records are rejected, never relabeled. All readable schemas require non-empty legacy internal `correlation_token` and matching `scheduler_binding` at load; schema-4+ preset records require matching `requested_selectors.target` and deployment identity target/deployment_id/queue/environment/partition metadata. Additive fields include `revision` (CAS), `auth_verified`/`auth_verified_at`, `scheduler_running_at`, `scheduler_status`/`scheduler_code`, `deployment_binding_digest`, `dispatch_lease`, `prepared_sandbox`, and one-time host-key adoption marker/timestamp. Schema 6 adds frozen `data_handles`, `data_mounts`, `data_audience`, `data_audience_grants`, `data_plan_digest`, `data_attached_clients` and `data_activated_at`; schema 7 adds frozen canonical `placement_overrides` (`constraint`/`exclude`/`nodelist`) and rejects nonempty placement overrides under schema 3/4/5/6; schema 3/4/5/6 records remain readable with empty data/placement defaults, and old readers reject newer schema versions including schema 6 fail closed; schema 7 likewise fails closed on older readers |
| Data-directory grants | State under `<state-root>/data/`; record schema `schema_version = 1`; 32 pending requests per client/target (`rate_limited` 422); list limit 1..200 default 50; bounded regex <= 256 chars / <= 50000 scanned records; malformed/tampered/wrong-context cursor returns `invalid_cursor` 400; 32 unique handles per job sorted normalized; plan digest `sha256:<64hex>` (private includes full mount spec; shared uses client-independent mount facts/audience, excluding per-client grant IDs/revisions); activation decision window 60 s; `COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` default 600 s range 1..3600 s; paths <= 1024 UTF-8 bytes and bind-safe (no `,`/`:`), protected destinations/roots (`/computemcp-runtime`, `/libx32`, managed homes/workspace) rejected; no expiry in v1 (`expires_at: null`); no TOML keys; helper capabilities `data_mounts_v1` and `data_source_create_v1`; pending-request approval and authorized `rw` pre-use recreation before mount at submission/startup or activation create a missing single-level source via `DATA_CREATE_SOURCE` (parent must exist and be writable, canonical candidate protected-checked, `0755` masked by umask; only paths reported missing by `DATA_PROBE` are created, existing directory follows existing-source approval, existing file returns `data_source_not_directory`, dangling symlink returns `data_source_missing`, `DATA_CREATE_SOURCE` refuses any existing target with `data_source_changed`; creation validates destination/mount selection and request state before creating, pre-use recovery requires an active `rw` grant and `data_source_create_v1`, is audited, and same-request decisions are serialized in the gateway); proactive grants, repeat approvals and read-only `DATA_PROBE` never create or repair missing sources, and activation failure terminates the managed job failed with diagnostic and scheduler cancellation; no implicit mounts, no automatic remount/restart/delete, single-node container launch scope; headless retrieval rechecks grants/shared-use pre/post helper with the recorded plan digest |
| Headless artifact and log retrieval | Tools `computeMCP_job_artifacts`/`computeMCP_job_artifact_download` and paged `computeMCP_job_logs`; routes `GET /v1/jobs/{job_id}/artifacts`, `/artifacts/read` and extended `/logs`; recorded `workspace` or `data_[A-Za-z0-9_-]{16,64}` mount only; relative POSIX paths <= 1024 UTF-8 bytes, components <= 255 bytes; list limit 1..100 default 50, streaming scan cap 5000 examined entries (including skipped entries), depth cap 8, canonical base64url cursor <= 4096 chars; read page 1..65536 default 65536; log paging offset >= 0 raw bytes, limit 4..32768 default 32768, bounded ANSI CSI 1024 bytes (`limit + 1024` raw page only for a CSI starting at the page offset); page text <= 65536 chars; helper response 256 KiB, gateway 262144 bytes; `sha256`/`artifact_version` 64 lowercase hex; atomic local download temp+replace with symlink/directory refusal and no partial output; current-bytes only, no snapshot/TTL/gateway copy/retention cleanup; owner-only headless logs and artifacts (no admin bypass), non-headless logs unchanged; bundle revision 3 capability `job_artifacts_v1`, gateway-first deploy |
| State/draft permissions | State/draft dirs 0700, files 0600; protected deployment templates/manifests are read-only during jobs |

## 12. Rollback

Roll back v2 by stopping new work while keeping observation and cleanup:

0. Deploy the gateway before installing configs with locked presets or nested
   queue limits. Older strict parsers reject new root, target and client tables
   instead of ignoring locks or ceilings. Drain or finish schema 4 preset jobs
   before downgrading because older job readers reject schema 4 records. A
   frozen deployment identity that lacks `container.host_home` or target
   `clean_home` fails closed for shared reuse and reconstruction; there is no
   migration, so drain the old shared job before rotating those settings.
1. Freeze new admissions and scheduler probes (remove/zero affected grants or
   restore the prior config on a validated reload); keep status, reconciliation
   and operator cancellation/detach active. Keep the old format active until an
   approved cutover.
2. Drain or reconcile every schema-3/v2 intent and account for pending,
   uncertain and running jobs before downgrading. Export active state. Never
   restore a stale quota snapshot over live allocations and never roll back
   quota state over live jobs.
3. Stop new admissions, reconcile active jobs, then restore compatible
   configuration and client versions. If downgrade cannot interpret surviving
   schema-3 records or v2 queue-local deployment state, stay on the v2 gateway
   in disabled mode until jobs drain.
4. Never delete the state root, job records, deployment directories or
   client homes during rollback. Restore configuration backups and separate ACL
   patches under operator review; reload explicitly.
5. For a rejected draft/installer change, use the installer's rollback output or
   restore the backup config/include, remove the added fragment and reload. ACL
   changes and host pin enrollment/adoption are manual operator actions. A
   one-time `adopt_pending_job_host_key` call commits both the config pin and
   the record binding/digest; to revert the pin, restore the reviewed config and
   reload, but never mutate a non-pending/terminal record or delete the job
   record. Old image generations remain intact for running jobs; do not remove
   them while referencing jobs exist, and do not restore a shared host key into
   a writable sandbox. If protected identity storage cannot be guaranteed,
   disable fakeroot provisioning rather than weakening the check.

Data-directory grants are durable under `<state-root>/data/`. Do not delete
this directory, grant/request records or activation evidence during rollback;
back it up with the state root and keep historical requests separate from
active/revoked grants. Upgrading requires a bundle helper advertising
`data_mounts_v1`; freeze nonempty data submissions and drain schema-6 data jobs
before downgrading to a gateway/helper that cannot read schema 6 or accept
`DATA_PROBE`/`DATA_ACTIVATE`/`DATA_CREATE_SOURCE` (older helpers fail closed).
Freeze missing-source approvals before downgrading to a helper without
`data_source_create_v1` (they fail closed with `data_capability_missing` or an
unsupported capability error). Headless artifact and
log-paging retrieval requires bundle revision 3 capability `job_artifacts_v1`;
deploy the gateway before the bundle, freeze retrieval before downgrading the
gateway (an old gateway rejects the unknown `test_only_placement_verify_v1`
manifest key fail-closed, and a new gateway rejects an old manifest through the
parser v8 and `inspect_kinds` contract mismatch for typed operations), and keep
legacy log tails and existing-source approvals working without the capability. Retrieval reads current live
bytes with no snapshot/TTL/gateway copy and never deletes workspace, data or
job state. Revocation/release
never deletes underlying data and requires explicit operator cancellation when
full removal from a running container is needed.

Queue placement overrides use schema-7 job records whenever nonempty
`placement_overrides` are persisted; schema 3/4/5/6 records reject nonempty
placement overrides and old readers reject schema 7 fail closed, so drain or
finish schema-7 placement jobs before downgrading. Deploy the gateway before
bundle revision 8/renderer `computemcp-slurm-renderer-v3`: an old deployed
manifest/renderer fails capability negotiation on the new gateway (and old
helpers fail closed for placement operations), while an old gateway rejects the
unknown `test_only_placement_verify_v1` manifest key fail-closed. Placement overrides are available
by default when the placement table is absent (`mode = "allow"`). A queue whose
effective policy is the default `allow` with no list keys (an absent table, or
a table containing only `mode = "allow"`) omits the canonical section and keeps
its policy revision and existing records unchanged across the upgrade; a
present table with no list keys and no `mode` (including legacy `#554`
allowlist tables and present empty tables) resolves to `mode = "allowlist"`,
serializes that mode and rotates the policy revision once, and any non-default
mode or explicit list key (including an empty list) rotates as documented
above. Existing durable records on queues whose canonical policy rotates fail
closed on reconstruction after the upgrade; drain or finish affected jobs
before upgrading, or expect pending/uncertain submissions to require operator
reconciliation.
Operator stage `constraint` validation is stricter at config
load: non-string TOML values and malformed expressions such as `a,,b` or `^`
are rejected and must be corrected before reload; draft `source_revision` and
fragments include queue placement policy, so pre-upgrade drafts that
referenced placement policy are invalidated for fresh authoring.

Operator actions for stuck states: keep state; use stable managed identity,
managed job id and sanitized scheduler evidence for reconciliation. Missing
accounting stays unavailable, not zero. A lost route is reopened with
`target-open` (and `--2fa` when required). Proven-unsent reserved intents are
released automatically; a stuck `submission_unknown` record without a scheduler
id can be released only by an explicit administrator `job-release` operation
with `--confirm-absent`, scheduler evidence and a fresh binding check, which is
recorded in the job and audit log. A pending-cancel terminal record (retained
charge) is released after a fresh terminal scheduler observation or explicit
confirmation plus evidence; never release a live scheduler record;
escalate unclear records with target, managed job id and sanitized scheduler
evidence, and never resubmit or relabel.

## 13. Site checklist and limitations

Operator-only site validation, separate from repository tests:

- Verify scheduler authentication is unreachable from untrusted containers,
  trusted state/launchers are not writable and scheduler sockets cannot be
  reached directly.
- Verify route/mux behavior under site `MaxSessions` limits, including PTY
  traffic alongside inspect/test/submit/observe/attach/detach/cancel and slow
  lifecycle operations under the propagated typed-operation timeouts.
- Verify data-directory grants on real storage before enabling them: canonical
  readable and searchable source directories, group-owned research directories,
  permissive/foreign-owned/symlinked ancestors and foreign-owned accessible
  final directories accepted (with `rw` requiring final-directory write access
  and `ro` accepting readable non-writable directories); files, missing paths,
  nested mountpoints, protected/control paths, noncanonical/symlinked plan
  roots and non-writable `rw` sources rejected; destination protected paths/managed homes/workspace
  collisions rejected; real Docker/Podman/Apptainer read-only enforcement and
  output persistence with spaces in paths; activation gate denial/expiry/revocation
  before startup and one-use decision consumption; no automatic runtime source
  creation or remount/restart (pending-request approval and authorized `rw`
  pre-use recreation before mount at submission/startup or activation create a
  missing single-level source via `DATA_CREATE_SOURCE` when the parent exists
  and is writable and the canonical candidate passes protected validation);
  activation denial/missing-source failure terminates the managed job failed
  with a diagnostic and scheduler cancellation; shared
  audience/exact-reuse/jobless attach checks and session closure on revocation;
  and document the mutable-storage threat boundary and single-node container
  launch scope. Helper capabilities `data_mounts_v1` and
  `data_source_create_v1` must be advertised by the deployed manifest and both
  direct and mux transports must dispatch `DATA_PROBE`, `DATA_CREATE_SOURCE`
  and `DATA_ACTIVATE`.
- Verify Apptainer 1.x, fakeroot path, UID/GID mapping, operator clean SIF
  content and its SHA-256, derived clean snapshot rebuild and
  `derived-sandbox` manifest, per-client home ownership/permissions and shared
  home isolation. Confirm `container_user` exists with the expected home,
  permissions and UID/GID policy in the prepared image and that the route login
  `user` is unchanged.
- Verify `prepared_sandbox` on the site filesystem: on a compute node,
  `command -v fuse-overlayfs` and the in-container `/` mountinfo fstype must
  report `overlay`/`fuse-overlayfs` (Apptainer 1.x silently disables
  `--writable-tmpfs` on an incompatible lower filesystem and the reader probe
  exits 1 otherwise); two concurrent readers of one prepared sandbox must
  overlap, discard rootfs writes per job, write outputs to an approved `rw`
  data mount/workspace/`$HOST_HOME`, and report `writable_concurrency: null`,
  `queue_behavior: parallel` with `active_writers == 0`; a rootfs write beyond
  the 64 MiB `sessiondir max size` default must fail ENOSPC, not EROFS;
  `O_CREAT|O_EXCL` and readdir visibility of `<sandbox>.writer` and
  `<sandbox>.readers/<job_id>` across two compute nodes must block the opposite
  role with exit 75; gateway admission must refuse both directions with 409
  `sandbox_busy`. Confirm the `flock` scope across compute nodes before
  relying on the writable-sandbox lock for any exclusion.
- Verify filesystem boundary permissions and no symlink/traversal escape in
  `storage-root` and `home_base`; confirm login and compute nodes see the same
  sandbox paths and shared storage.
- Verify scheduler `sinfo`/`squeue`/`sacct`/`sacctmgr` output formats and site
  wrappers, including parser v8 (`0x1F` squeue/squeue-binding delimiter), pending
  reasons, multi-node hostlist ranges, bounded comma partition lists,
  `ALLOCATED+`/`ALLOC+` and the node-state suffix vocabulary (`*` not
  responding, `~` powered off, `#` powering up, `!` pending power down, `%`
  powering down, `$` maintenance, `@` pending reboot, `^` reboot issued, `-`
  planned, `?` degraded; planned and degraded remain available; compact base
  aliases), `sinfo -N` malformed-row isolation (64 skips/10 warnings,
  all-malformed/over-limit pages and repeated `(partition, node)` rows fail closed) and distinct-row
  `configured_node_count`, comma-separated `own_associations` QoS policy
  intersection and blank/`unlimited` `MaxNodes`, GRES entries with commas
  inside parentheses, pipe characters in job names/comments, malformed-row
  isolation warnings, unrelated array/step rows, terminal suffixes
  (`CANCELLED by <uid>`, `CANCELED`, `DEADLINE`, `BOOT_FAIL`, `REVOKED`),
  purged-job missing-id stderr, `sacct` submit identity
  (`JobName`/`Submit`, comments ignored) and missing/unknown accounting
  behavior. The canonical JobName needs no site accounting flag; confirm the helper's fixed `TZ=UTC`
  matches how the site renders zone-less local timestamps, and validate captured
  sanitized scheduler output offline before enabling. Note that `sacct` and
  `sacct`-binding rows remain pipe-delimited: the accounting projection now
  carries a 16- or 17-field row (`Cluster,NodeList,DerivedExitCode,Reason`
  added; `TimedOut` only when `sacct --helpformat` lists it; Slurm 23.11 lacks
  it and newer versions are expected to expose it, with 24.05 remaining a site
  check; binding rows stay 10), so a literal `|` in a job name, comment,
  reason or other field fails closed as `parser_error` (inconclusive, no rows)
  for the whole page, while squeue/squeue-binding rows use parser v8 `0x1F`
  isolation. `NodeList` over 512 bytes or 256 expanded nodes, invalid
  `TimedOut`/`DerivedExitCode`, and invalid/overlong/control/bidi `Reason`
  reject explicitly and are never truncated. Federated accounting is scoped with
  `--clusters=<cluster>` when the route/record cluster is known and `--local`
  otherwise, and rows are filtered by `Cluster`; shell recovery persists the
  recovered cluster and rejects a conflicting tracked cluster. Tune
  `slurm.inspect.accounting-lookback-seconds` (default 86400, maximum 2592000)
  only as needed; jobs outside the window fail closed as `binding_not_found`.
  Confirm the public TEST_ONLY result exposes validated `estimate_status`
  (`parsed`/`absent`/`unparseable`; malformed missing status `unknown`).
  Verify `sbatch --test-only` behavior, account/QoS pairs and site-default
  syntax, pool coverage (every physical-capacity user enrolled), and that native
  scheduler limits agree with gateway accounting.
- Verify deployed `bundle-manifest.json` capability and contract negotiation
  (and helper `--capabilities` as an operator diagnostic) for
  `environment_support`, `job_name_binding_v1`, `stdout_stderr_separated`,
  `test_only_estimate`, `build_manifest_v2`, `headless_jobs_v1`,
  `target_workspace_v1`, `data_mounts_v1`, `job_artifacts_v1`,
  `data_source_create_v1`, `placement_overrides_v1`,
  `test_only_placement_verify_v1`, `prepared_sandbox_v1` and
  `derived_clean_v1`, `bundle_revision` 8,
  `parser_version`/
  `parser_versions` (v8 overall; binding v4), `renderer_revision`/`inspect_kinds` equality,
  protected settings and manifest v2 verification, clean SIF/derived
  snapshot/account verification, generation and writable locks, and that a
  second concurrent
  writer waits/serializes for managed Apptainer fakeroot jobs on the same
  compute node (or is refused on manual/direct contention), including login
  prepare and configure acquiring the writable-sandbox lock before generation,
  build, configure or home writes; clean root, non-Apptainer modes and
  `prepared_sandbox` readers remain parallel. Confirm the `flock` is node-local
  on this filesystem (same-key writers on different nodes are not excluded) and
  that admission refuses reader/writer conflicts with 409 `sandbox_busy`; a
  `prepared_sandbox: true` reader needs the declared `prepared_sandbox_v1`
  capability and an overlay-capable sandbox filesystem. Confirm an old deployed manifest fails
  closed for typed inspection/TEST_ONLY, managed known-ID observe/cancel and
  new builds (and fails headless artifact/log-paging retrieval with
  `unsupported_capability` while legacy logs work), and that a custom
  accounting lookback requires a helper that
  accepts the additive OBSERVE field. Verify headless retrieval on real
  storage for exact workspace/data-handle bytes and sha256, current-bytes
  mutations, logs over 32 KiB reconstruction, traversal/symlink rejection,
  grant/shared-workspace revocation fail-closed codes, route-closed/expired
  codes, owner-only no-admin-bypass, no extra job allocation and
  Docker/Podman/Apptainer x host-key off/secured coverage (all six cells). Exercise federated accounting with and
  without a configured cluster: `--clusters=<cluster>`, `--local`, `Cluster`
  row filtering and cluster recovery from `sacct`. Confirm the helper scopes
  `sacct`/`sacctmgr` with the configured route cluster and uses `--local`
  without one. Confirm `sinfo -a`/`squeue --all` expose hidden
  partitions/states, a configured `cluster_id` scopes accounting/`own_associations`
  only, `jobs`/diagnose scope only by an unambiguous observed record cluster,
  and discovery/partitions stay unscoped. Known-ID accounting uses exact `-j` user/cluster with no lookback;
  only no-ID binding recovery uses the configured lookback. Verify array/step
  managed rows fail closed while unrelated valid rows are ignored and the
  shared unknown-state vocabulary remains non-terminal. Confirm `job-wait`
  timeout bounds 0..86400 (default 30) and subcommand override, and
  `job-diagnose --environment` behavior for schema-3/schema-4 alias jobs;
  schema 7 placement records stay readable across the same alias rules
  including hidden 404 after revocation.
- Verify module initialization in both trusted stages: hooks run in
  non-interactive Bash with a minimal environment, so each stage that calls
  `module` must first run its explicit site initialization line (for example
  `source /etc/profile.d/modules.sh`). The login hook applies once at helper
  startup before Slurm/prerequisite tool detection and explicitly for
  `attach`/`shell`, so a module-only site can supply `sbatch`, `srun`, `python3`
  and `flock`; the compute hook applies in the batch job. Test a fixture where
  `module` is not pre-defined and confirm the fail-closed message before
  prerequisite checks/build/submit; do not inherit the full login environment as
  a workaround. Also verify gateway helper environment wiring
  (`COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH`, `COMPUTEMCP_SLURM_CONF`;
  the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias must fail closed),
  site-directory final/ancestor ownership/mode/symlink checks with
  `O_NOFOLLOW` revalidation (root-owned sticky `/tmp` ancestor allowed),
  `HOME` derivation from the account database, and stripped inherited
  `SLURM_*`.
- Verify the protected host identity boundary on a controlled deployment:
  `<image-dir>/identity/dropbear_ed25519_host_key` is operator-owned regular
  `0600` in a `0700` directory outside templates/writable sandboxes, bound
  read-only at `/computemcp-identity`, and unreadable/unwritable by the agent
  account. Confirm the fail-closed checks and the documented disable path for
  sites that cannot guarantee it. Also verify the actual resolved
  `container_user` (not only a numeric non-root UID) can use its home, and
  exercise a cold-cache first compute-node build, a second client on the same
  recipe, rebuild/rotation, missing source and interrupted publication. Confirm
  existing homes/storage remain isolated and old generations still serve
  running jobs.
- Verify locked preset behavior with synthetic tokens: parent edits invalidate
  child bindings; fixed alias preview/submit works without a direct queue grant
  but an explicit contradictory direct queue entry is rejected; open aliases
  intersect direct pairs and load-time validated candidate pairs, invalid
  candidates are absent from discovery and return `not_found`, and anchor-only
  or alias-only clients advertise no inspection; reserved controls and hardware
  fields are rejected; equal normalized values are accepted once while
  different values report `preset_locked` with the canonical path; alias-only
  grants enforce `preset_quota_exceeded`; discovery and `--system` filters
  expose only granted aliases and never parent chains;
  shared/test/draft/inspect/admin alias paths deny; and schema 4/5/6/7 jobs survive
  restart and reject old readers.
- Verify queue limits and node ceilings with the real loader: nested `limits`
  requires nodes/time, omitted per-node caps track hardware upgrades while
  explicit pins hold, flat/sibling or mixed caps fail, effective max nodes
  respects `min(limits.nodes, allocation.max-nodes)`, `max-nodes` is bounded to
  100000 at load and request time, and preview responses carry `queue_limits`
  from the frozen snapshot. Confirm `allocation.default-gpus`/`default-cpus`
  affect v2 queue allocation, `container.gpus` deduplicates first-seen,
  `container_user` appears in plan/preview/draft output while true secrets stay
  sanitized, and client limits above a partition cap clamp to the effective
  minimum.
- Verify deployment identity rotation: changing `container.host_home` or target
  `clean_home` changes the policy revision and deployment digest, reports
  `settings_conflict` in preview and 409 `shared_profile_conflict` on `/shared`
  while the old shared job stays active, and prior frozen identities lacking
  those fields fail closed for shared reuse instead of being silently reused.
  Verify preview preset slot accounting counts schema 4, 5, 6 and 7 records on the
  planned physical target, preview quota fails closed with `state_inconsistent`
  on an active-but-uncharged record and pool unavailable on a mismatched
  `pool_id`, and an ungranted alias with a malformed body returns the same 404
  as an unknown target while an authorized alias returns 400.
- Verify job lock and lifecycle hardening: the persistent flock guard serializes
  acquire/renew/release/stale cleanup on the site filesystem, token and inode
  fencing refuses lost ownership, a same-host live pid with matching start ticks
  stays authoritative after lease expiry, and hard-link-less filesystems fall
  back to guarded atomic rename. Confirm `dispatch_owner` fences lease clears,
  `authorization_failed` clears the lease and quarantines a charged uncertain
  record, reconciliation preserves a concurrent live lease under the CAS guard,
  and a conflicting scheduler id for a terminal record reopens it as charged
  `submission_unknown` with `scheduler_id_conflict` while preserving superseded
  terminal evidence. Confirm refresh and stop re-read the target and re-check
  the route-control/route-only gate under the target lock, capability gates return
  `stale_policy` when a reload removed the target, and OBSERVE/CANCEL use the
  905 s gateway client deadline.
- Verify pending-trust operation: with no fixed pin or `accept-new` operation,
  a pinless job refuses dial (`pending_trust`); the operator-only
  `adopt_pending_job_host_key` flow binds exactly that pending
  deployment/generation once, invalidates only its resources, survives restart
  and rejects stale/conflicting evidence. Confirm pending-trust adoption and
  per-job dial/attach enforce a configured route cluster against the record's
  non-None `cluster`: adoption rejects `cluster_mismatch` with no writes, dial
  returns 409 `job ... is not ready (state cluster_mismatch)` and attach is
  refused, while an unset route cluster or null record cluster stays allowed.
  Confirm no HTTP/CLI/MCP route exposes it and that sites unable to handle
  operator pins disable pending trust and require pins before admission. Confirm
  the residual verify-to-cancel race and binding/accounting failure handling
  (quota retained, zero cancel calls on mismatch) match the site's scheduler
  behavior.
- Verify native host behavior only on intentionally exposed non-Slurm targets:
  `native_access = true` is required, conflicts with container/bundle/
  provision_command and Slurm fields are rejected, `container_user` is a
  non-root host account, and connect logs the unsandboxed host-privilege
  warning. Confirm the wizard keeps container defaults and emits explicit
  `native_access = true` only when the container is declined.
- Verify multi-node admission messaging before charging several nodes: CLI
  preview/submit/status and MCP results state that the allocation reserves N
  nodes while the container and relay launch on the first allocated node only,
  with per-node container steps and system MPI deferred. Confirm `max-nodes` is
  bounded to 100000 at load and request time and the helper enforces the
  configured ceiling.
- Pilot read-only inspection first, then authorized test-only on a small known
  shape, then one bounded managed canary under separate explicit approval with
  accounting, cleanup and cancellation checks. Sites unable to enforce
  isolation remain disabled.

Explicit limitation of the hermetic offline suite: **site-dependent checks are fake-tested only**. Tests use
fake Slurm/Apptainer executables, synthetic keys, temporary roots and isolated
routes. They do not contact a live cluster, validate a real Slurm/Apptainer
version or plugin, prove accounting visibility, verify site-default syntax,
check real host-key pins or prove production filesystem durability. The
separate GitHub-hosted live-stack workflow (`tests_live/`, documented in
[live-stack-testing.md](live-stack-testing.md)) adds real single-host
Slurm/MariaDB/`slurmdbd`/Munge/Docker/Podman/Apptainer coverage on localhost, but
site-specific policy, storage and scheduler checks remain the operator's
responsibility.

Unsupported/deferred at this revision:

- Config v2 locked presets use a closed first-release leaf registry with
  single-parent inheritance and one physical target; there is no multiple
  inheritance, null/unlock, list merging, alias-as-target or automatic alias
  creation.
- No per-queue SSH login/credentials, no fourth selector, no cross-product
  targets, no plugin system, no new system MPI, no separate provisioning
  allocation, no automatic deployment and no arbitrary host shell.
- No config conversion, wildcard access, implicit base environments,
  multi-preset identities, split/multi-queue environment identities, homes or
  deployment directories; author v2 fresh. There is no automatic home
  chown/copy/delete or key cloning.
- No HTTP route or CLI subcommand for queue-local host pin enrollment at this
  revision; use the gateway API/operator config edit. Pending-trust bootstrap
  for an existing pinless job is also operator-only by design:
  `Gateway.adopt_pending_job_host_key(...)` is not exposed on HTTP/CLI/MCP and
  never relaxes host-key verification. Automatic first-key exchange during
  managed job attach is not implemented; enroll the pin before admission, use
  the operator-only one-time adoption API for an already-submitted pinless job,
  or disable pending trust and require a verified pin before submission.
- No automatic clean/fakeroot downgrade, no missing-SIF fallback, no retry as
  root or ubuntu, no data deletion on rebuild.
- `prepared_sandbox: true` readers are private Apptainer fakeroot jobs only:
  there is no shared reader, no reader build or configure, no fallback to
  `--writable` when the overlay probe fails, and no automatic repair of readers
  on a site without `fuse-overlayfs`. Reader rootfs writes are a per-job tmpfs
  upper layer bounded by the 64 MiB `sessiondir max size` default and are
  discarded at job exit, so durable results belong on an approved `rw` data
  mount, the workspace or `$HOST_HOME`. The writable-sandbox `flock` remains
  node-local; cross-node exclusion relies on gateway admission and the
  shared-storage markers, whose cross-node coherence is a site check.
- No MCP/config-write/install/reload tool; no raw scheduler options or
  scripts; no multi-node per-node container steps or system MPI (multi-node
  admission charges all requested nodes, while the container/relay launch on
  the first allocated node only and results carry `multi_node_scope`).
- Fakeroot container provisioning stays disabled on sites that cannot provide
  protected operator-only host-identity storage and the read-only
  `/computemcp-identity` bind; a shared key in a writable sandbox is never
  restored.
- Native host access is unavailable for managed Slurm targets and cannot be
  combined with container, bundle or provision_command blocks. Interactive
  allocations, raw host commands and arbitrary batch payloads remain
  prohibited.

## 14. Behavior coverage guidance

The hermetic repository tests exercise these behaviors offline with fake
schedulers, temporary stores, synthetic tokens and deterministic barriers
rather than a live cluster; the GitHub-hosted live-stack workflow additionally
covers a real single-host localhost stack (see
[live-stack-testing.md](live-stack-testing.md)):

- Config v2 loading, includes, recipe precedence, access trees and stubs.
- Queue-local environment selection, defaults, proportional resources, full and
  exclusive expansion, build manifest v2, generations and host trust.
- Nested queue limits, omission versus pin reloads, effective node ceilings and
  preview parity across HTTP, MCP and CLI.
- Locked preset definitions, inheritance graphs, leaf validation, grants,
  fixed/open pair authorization, lock injection and structured argument
  verification, discovery, quotas, schema-4 persistence and lifecycle.
- Scheduler binding verification, parser v8 row isolation and formats, terminal
  states, accounting evidence, operator release, mux timeout propagation and
  monitor recovery.
- Admin separation, enrollment non-elevation, native access opt-in and
  v2-only config rejection cases.

Every negative planning case asserts no scheduler submission and no leaked
reservation. Sites must still complete the operator checklist above before
enabling queues, presets or grants.
