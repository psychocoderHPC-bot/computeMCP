# Managed Slurm queues, inspection and validation

A **queue** is a name the operator gives to a Slurm partition and its rules.
Choose a queue to decide **where** a job runs. Choose an **environment** on
that queue to decide **what software and default resources** the job uses.
For example, two queues can share a partition but give clients different
environments or limits.

## Where to start

| I want to… | Read |
| --- | --- |
| Run a job on an existing queue | [Check permissions](#2-permissions-matrix), then [preview and submit](#53-preview-and-managed-submission) |
| Use a research directory | [Request access and select mounts](#56-operator-approved-data-directories-and-job-mounts) **before** preview |
| Run without an interactive shell | [Headless jobs and workspaces](#532-headless-private-jobs-and-target-scoped-workspace), then [retrieve output](#artifact-and-full-log-retrieval-for-completed-headless-jobs) |
| Find out why a job is waiting | [Diagnose an owned job](#54-diagnose-an-owned-job) |
| Set up a new queue | [Inspect available partitions](#4-inspection-operations), [draft a target](#51-discover-and-draft) or review the [worked GPU example](#6-worked-gpu-example-c05) |
| Look up a command or API | [CLI, MCP, HTTP and read-only shim reference](#7-cli-mcp-http-and-shim-reference) |

**Operators:** Every gateway requires `config-version = 2` in the entry file.
There is no migration tool for v1 or versionless files. Start with the
[config v2 guide](config-v2.md) and [example](../examples/config-v2.example.toml).
See the [key reference](configuration.md) and [operator procedures](operations.md)
for individual settings and commands.

**Before enabling a queue or grant**, complete the
[site checklist](#13-site-checklist-and-unsupported-cases). Replace synthetic
paths, tokens and fingerprints. In the offline suite,
**site-dependent checks are fake-tested only**. The
[live stack](live-stack-testing.md) runs real services on one host, not on
your cluster.

## 1. Modes and clean-start schema

The gateway distinguishes these operating modes from the operator configuration:

| Mode | Configuration shape | Behavior |
|---|---|---|
| config v2 target | `config-version = 2` entry file (always required) | Closed schema with canonical queues, queue-local environments, nested queue limits, locked presets, resource pools, scoped inspection, accounting and client access trees. Target keys define route, bundle, container, node, allocation and stage defaults. |
| canonical queue | Full `T.queues.<alias>` table | Owns partition, account/QoS or explicit site defaults, nested `.limits`, node shape, stages, hooks, optional test policy and queue-local environments. Requires a resource pool and (for a full queue) an explicit default queue. |
| stub queue | Empty or subset `{partition, test}` queue table | Registers discovery-only hardware; never runnable, cannot be default/shared, grants nobody access. A client needs its own empty queue entry to see and draft it. |
| minimal inspection-only target | Pure stub target with optional container omitted, `[bundle]` explicit `deploy-dir`, route fields and active `slurm.inspect` | Created by `--add-target --minimal`/`target-add --minimal`; opens the tunnel route, deploys the fixed inspection helper and allows scoped inspection/drafts only. No image, runnable queue, environment, node/allocation/stage or job/exec/PTY/SFTP/native access; non-admin client grants remain required (`admin = true` synthesizes full target/queue/environment access). |
| pooled target | References a `[resource_pools.<pool>]` entry | The target joins durable aggregate admission, resource accounting and rate limits. Membership is an operator declaration. |
| native host target | Non-Slurm v2 target with `native_access = true` | Containerless explicit opt-in with unsandboxed host privileges and a connect warning; rejected on Slurm targets and with container/bundle/provision_command. |

The entry file must declare `config-version = 2`; included files never carry
it. There is no versionless or v1 parser, no legacy schema, and no conversion
tool; the base legacy v1 configuration schema is rejected. Missing version keys
and removed v1 fields fail closed at load.

A client is authenticated by its bearer token; its principal is never a request
parameter. A target identifies a route and runtime. A queue is a policy alias.
A partition, account and QoS are literal scheduler identifiers, never option
fragments, lists, ranges or patterns. Queue aliases use the target-name grammar
`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`; quote dotted TOML components.

Closed-schema validation applies everywhere: unknown keys, duplicate table
leaves, duplicate option aliases, inconsistent alias spellings and invalid
references fail the load or reload atomically. Managed-stage validation (prohibited
stage options such as `export` or `reservation`, unsupported `slurm.sbatch`
option names outside the provisioning helper allowlist, exact whole-minute
stage times) applies to config v2 targets with canonical queue stages. `proxy_jump`
is accepted for tunnel transport only. Target-level `idle_stop` is inherited by
environment targets only; the declaring target keeps its default container out
of the idle watcher. Containerless host access requires explicit
`native_access = true` and is rejected for Slurm targets.

## 2. Permissions matrix

| Operation | Necessary authority in addition to authenticated target access |
|---|---|
| Visible managed inventory (`partitions`, `jobs`) | `slurm.inspect.operations` entry and the corresponding `inspect` operation enabled; standard views also honor the client's access queue entries. No host command access. |
| Per-node inventory (`nodes`) | `slurm.inspect.operations` includes `nodes` (enabled by default when a present `slurm.inspect` table omits `operations`; an explicit list omitting `nodes` opts out) and an explicit caller queue alias authorized for that principal; rows are intersected server-side with the selected authorized partition (rows outside it are omitted), while node-level visibility remains site-controlled by Slurm filtering and `PrivateData`; malformed rows or `%E` reasons fail closed. No host command access. |
| Discovery outside runnable queues (`discover_partitions`) | `T.slurm.inspect.fields` configured on the target and a client stub or queue access entry for the physical queue/partition; intersection with site visibility. |
| Own billing associations (`own_associations`) | Discovery access plus the `"own-associations"` entry in `T.slurm.inspect.fields` and `associations = true` on the client queue access entry. |
| Offline draft generation | Client queue access entry for the physical partition and a permitted template; explicit `association` must fit the queue's `Q.test` policy (including the explicit `@site-default` sentinel) if one is configured. Client-proposed associations stay provisional until an administrator confirms them; no submission grant is created. |
| Scheduler TEST_ONLY validation | Current source access, discovery access through a client queue entry, `test = true` on that entry, a configured `Q.test` policy, an open route, and a validated immutable plan or draft revision. |
| Private preview/start | Target access and a granted queue alias with a named environment, plus applicable target, queue, environment, pool and resource limits. Start also needs an open route and an atomic reservation. Discovery or test grants are not required. Config v2 locked preset aliases require an explicit alias grant and physical budget anchor; fixed pairs do not need a direct queue entry, while open pairs intersect direct authorization. |
| Preset alias preview/start | Private preview and private submit only: explicit `[clients.<id>.presets.<alias>]` grant and physical anchor. Alias grants never confer shared, test, inspection, draft, provisioning, login or admin rights. Job-scoped exec/files/sessions require an explicit matching stored `job_id`. |
| Shared start/use | Pinned `T.slurm.shared-queue` with its default environment, `shared-use = true` and named environment grant on that queue for attach/use; creation additionally needs `shared-create = true` and positive target/queue allowances, with `shared-create = true` validated at load against the pinned runnable shared queue, `shared-use` and named default-environment grant. No overrides, root/home changes or queue switching. |
| Status, wait, diagnose, accounting | Current access to the owned record. Scheduler queries additionally require the enabled inspection operation. Another client's private job is never exposed. |
| Stop | Existing authorized private owner or operator, with exact managed-record and verified scheduler binding to the live job. Ambiguous/recycled/mismatched evidence refuses cancellation (zero `scancel` calls) and retains quota; a documented residual verify-to-cancel race remains because Slurm has no atomic verify+scancel. After revocation, operator cleanup and reconciliation remain available. |
| Data-directory request/approval/mounts | Request creation/list/cancel/status and own-grant release need the authenticated client; operator approval, denial, proactive grants, cross-client inspection and revocation of others require explicit `admin = true`. Effective job selection requires an active grant for the caller's current identity generation and target; shared jobs require audience-wide compatible grants (eligible non-admin shared-use clients for the pinned queue/environment) and exactly matching mounts on reuse. A data grant never grants queue, target or environment access; handles are not authorization. |
| Headless artifact list/download and log paging | Owner-only for private managed headless jobs: the owning client with current target access and an open target route. `admin = true` has no bypass for headless log reads (legacy or paging) or artifacts; an administrator requesting another owner's headless job receives the same 404 `not_found` as a foreign or unknown job id. Non-headless logs keep the existing administrator behavior. Artifacts require a terminal record, complete managed binding and a recorded `workspace` or `data_...` mount; data mounts recheck current grants before and after the helper call, and shared workspace scope rechecks current shared-use before and after the helper call. Retrieval never allocates or mutates a job, endpoint, container or mount. |
| Install, reload, change policy, edit ACLs | Existing operator control plane only. No MCP tool exists for configuration writes, installation, reload or raw argv. Draft confirmation and the `association_confirmed` create field are admin-only (`admin = true`, which grants full target/queue/environment access across configured targets); clients cannot confirm their own proposed association. |

Administrative `computeMCP-gatewayctl` credentials may substitute for client
grants only on operator paths. New operations still require target feature
opt-in and hard bounds. The operator bearer token is never forwarded to MCP,
the shim, or a remote job.

Config v2 permissions are expressed only by the client access tree:
`clients.<id>.access.<target>` (`max-jobs`, `shared-create`,
`environment-limits`) and `.queues.<alias>` (`environments`, `max-jobs`,
`test`, `associations`, `shared-use`). Missing entries hide targets/queues;
empty queue entries grant filtered inventory and offline draft only; test and
association flags require `Q.test` and `T.slurm.inspect.fields`; a shared job
needs `shared-use` plus the named environment grant, and creation also needs
`shared-create` and positive allowances. Locked preset aliases add
`[clients.<id>.presets.<alias>]` with `max-jobs` only and require the physical
access anchor even for alias-only clients; the anchor grants no runnable queue.

Administrator identity requires explicit `admin = true`. Wildcard access never
makes a client an administrator. Enrollment, approval and generated clients
cannot set or elevate `admin`; bootstrap emits `admin = true` only for the
operator client. `admin = true` authorizes admin routes and synthesizes full
target, queue, environment and private-job access across every configured
target without access-tree entries, bypassing client-level slot grants and
resource-limit ceilings while site/pool-level caps still apply; admin never
grants alias rights. See
[config-v2.md](config-v2.md#3-client-access-trees-limits-and-shared-use).

## 3. Configuration (config v2)

### 3.1 Schema selection and clean start

Put `config-version = 2` in the entry file only (never in an included
fragment). The removed v1 schema is not accepted and there is no migration
tool. Author v2 fresh.
Target, queue and environment names use `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`;
partition, account, QoS, pool and cluster names are literal identifiers
(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`). Shared route, transport, container,
bundle, node, allocation, stage-option, target and explicit `admin` keys use
the same closed v2 schema.

TOML types and numeric ranges are strict: boolean fields
accept only `true`/`false` (a string such as `"false"` is rejected), integer
fields reject booleans and numeric strings, array and argv fields reject bare
strings, and bounded counts, timeouts and ports reject out-of-range values.
Errors name the offending config path.

Every canonical v2 Slurm target requires `[targets.<name>.container]` with
`runtime` and a non-empty `storage-root`; load rejects a missing container
block or storage root even when `home_base` is set. The one exception is a
pure discovery-only stub target (every queue table is a stub) whose
`[targets.<name>.bundle]` names an explicit `deploy-dir`: that inspection-only
target may omit `[container]` because route-open helper deployment needs no
image or runtime. Without that explicit bundle deploy-dir the stub target
stays rejected. A target with any runnable queue requires
`[targets.<name>.bundle]`; a bundle-less stub loads route metadata but cannot
execute helper inspection and advertises no preview or submit. Minimal
inspection targets therefore always render `[bundle]` with `source` and
`deploy-dir`. Canonical
`container.storage-root` and `home_base` must be absolute safe paths: load
rejects relative paths, `$HOME`/`~`, control or disallowed characters, `.`/`..`
components and repeated slashes, and normalizes one trailing slash away. When
`home_base` is unset, the layout derives the sibling
`<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`;
the shell provisioner and direct container fallback derive
`<storage-root>-homes/<deployment_id>`. A bare storage root `/`, `$HOME` or `~` is rejected at config load and
by setup (the policy fallback also rejects storage root `/` without an
explicit `home_base`). Resolved homes
and `container.host_home` must stay disjoint (no equal,
ancestor or descendant overlap in either direction) from `storage-root`, the
environment tree, image and writable sandboxes, target state and bundle deploy
paths; canonical layout separation applies to all v2 container/bundle targets,
including non-Slurm/direct targets and dotted environments, and config load,
bundle resolution (deploy-layout recheck), deployment layout and
helper/settings validation enforce this. Runtime provision/container helpers
validate explicit `COMPUTEMCP_STATE_DIR`/effective state against homes,
`home_base`, `host_home`, deploy, environment, image and writable paths and
reject a state directory containing the storage root (state may live under the
storage root). `bundle.deploy-dir` accepts an absolute path or exact `$HOME`/`~`
prefixes and uses the same canonical policy: reject relative paths,
control/disallowed characters, `.`/`..` components, repeated slashes and the
filesystem root `/`, normalize one trailing slash away (double trailing `//`
rejected), and reject any overlap with the target state path at config load,
bundle resolution and in the runtime deployment-layout helper; it is also a
protected path for homes (shell helpers enforce the default path only).
Non-Slurm v2 targets keep the existing container and native-access
rules, including canonical `$HOME`/`~` prefixes for `storage-root`,
`home_base` and `bundle.deploy-dir` that the shell helpers expand on the
target host.

`computeMCP-gatewayctl --add-target --minimal` and
`computeMCP-gatewayctl target-add --minimal` collect the inspection-only
target. Prompts cover target name, SSH alias (tunnel route), remote user,
endpoint/bundle key path, optional `SHA256:...` route host-key pin, 2FA, route
control (`client` or `operator`, default `client`), bundle deploy directory,
one or more discovery stubs (`ALIAS=PARTITION` or
`PARTITION`) and a resource pool only when the config has multiple pools;
noninteractive `COMPUTEMCP_SETUP_ANSWERS` uses the same order. The output has
route fields, `[bundle]`, `[slurm] resource-pool`, active `[slurm.inspect]` and
stub queues only. It writes no container/image, runnable queue, environment,
node/allocation/stages, default-queue, shared-queue, provision-env, token or
client grant. The completion output prints an explicit grant snippet
(`[clients.<id>.access.<target>] max-jobs = 0` plus one empty queue entry per
stub; add `associations = true` for own associations). `admin = true`
synthesizes full target/queue/environment and private-job access across
configured targets without those entries, while non-admin clients still need
them for inspection, test and private-job rights. Current
discovery scope covers only configured,
visible stub partitions, so add one stub per partition; wildcard/unscoped
discovery is not implemented. After reload, `target-open` opens the route and
deploys the fixed helper without starting a container or job; then
`slurm-inspect`/`computeMCP_slurm` can run `partitions`, `jobs`, `accounting`,
`diagnose`, `discover_partitions`, queue-scoped `nodes` (enabled by default
because the minimal wizard leaves `operations` commented out; an explicit list
omitting `nodes` opts out) and (with `associations = true`) `own_associations`,
and `target-draft`/`computeMCP_target_draft` can produce an incomplete full
TOML fragment. Drafts from a container-less source report
`container_runtime_required` and `environment_image_required`; the operator
adds `[container]` runtime/storage-root, image or clean recipe, node/allocation
stages and queue-local environment pins before enabling runnable queues.

### 3.2 Queue policy and nested limits

A full runnable `[targets.<name>.queues.<alias>]` table selects one physical
partition and one account/QoS pair or explicit site defaults. Required keys are
`partition`, either `account` or `use-site-account = true`, either `qos` or
`use-site-qos = true`, `default-time`, and nested `.limits.nodes`/`.limits.time`.
A queue-local `node` or `allocation` table is a complete replacement and may
not exceed the target/base node capacities or `allocation.max-nodes` safety
ceiling. Queue-local `stages` tables are complete `sbatch`/`srun` pairs. Both
target-level base stages and queue-local `.stages` tables reject the
queue-owned reserved options `partition`, `account`, `qos` and `time` at load
(the profile builder also strips them defensively before injecting the queue's
partition, QoS, walltime and concrete account into the effective `sbatch`
stage). Both managed `slurm.sbatch` and `slurm.srun` stages share the expanded
allocation-option allowlist (`nodes`, `ntasks`, `ntasks-per-node`,
`cpus-per-task`, `cpus-per-gpu`, `gres`, `gpus`, `gpus-per-node`,
`gpus-per-task`, `mem`, `mem-per-cpu`, `mem-per-gpu`, `exclusive`,
`constraint`, `threads-per-core`, `ntasks-per-core`, `cpu-bind`, `mincpus`,
`temporary-disk`, `tmp`); managed `slurm.sbatch` additionally accepts the
sbatch-only placement filters `exclude` and `nodelist` with bounded native
Slurm hostlist values, while managed `slurm.srun` keeps the unchanged
allocation allowlist and rejects those placement filters. Stages accept only
scalar values (array values are rejected), reject renderer-owned
`job-name`/`output`/`error`, reject
`comment` as an unsupported option with no comment-binding mode, and reject
unlisted or prohibited options. Stages accept long option keys only: `ntasks`
is the only accepted task-count key and short `n` is rejected. Stage option
insertion order is preserved in rendered argv and is included in the
order-sensitive plan digest; the policy revision uses canonical key-sorted
JSON, so it compares semantically and is order-insensitive. Queue caps
may not exceed the effective node shape; when an allocation mode is
`exclusive`, a queue-local `node` shape must match the base physical node
shape exactly. A target-level `login` key is rejected (queue-local
environments derive their login from the declaring target).

`max-mem-per-node`/`limits.mem-per-node` accept exact whole-MiB quantities
(`64000M`, `64G`, or an integer MiB) parsed with exact rational arithmetic
(no rounding, including long fractional strings). Durations must be quoted TOML
strings (a bare integer such as `max-time = 30` is rejected), bounded (the
duration text length is capped, so huge inputs fail as validation or
`invalid_request` HTTP 400 rather than a conversion error) and exact whole
minutes (`"00:30:00"`, `"MM:SS"` or a quoted minute string such as `"30"`);
`UNLIMITED`, `INFINITE`, `INF`, fractional minutes and lossy conversions are
rejected. Counts are bounded integers; booleans are rejected. Identifier,
target and option-key validation uses full-string matching, so trailing
newlines never bypass validation. `limits.gpus-per-node = 0` is valid for
CPU-only queues. Canonical targets reject `provision_command` (including
discovery-only stubs); canonical Slurm targets are route-open only and never
run legacy provisioning. Canonical layout separation applies to all v2
container/bundle targets, Slurm or non-Slurm, including dotted environments.
State/deploy path overlap with configured environment
homes (`home_base`, `host_home`) or environment directories is rejected at
config load, by bundle resolution (deploy-layout recheck), by the deployment
layout helper and by the shell helpers. The shell helpers reject home overlap
with storage, environment, image and writable paths, validate explicit
`COMPUTEMCP_STATE_DIR`/effective state against homes, `home_base`,
`host_home`, deploy, environment, image and writable paths and reject a state
directory containing the storage root (state may live under the storage root);
the direct provision helper also rejects the target state tree and the default
`<storage-root>/bundle` deploy path, while a custom `bundle.deploy-dir` is
validated at config load and by bundle/layout helpers (the shell provision
path does not receive a custom deploy-dir). The
deploy directory must not overlap the target state path either, and root `/`
overlaps every absolute path (an absolute root home or root deploy path is
rejected or fails closed). Setup and add-target default `home_base` to
`/scratch/USER/computemcp-homes`, outside the default storage root.

Nested queue limits are the canonical v2 form:

```toml
[targets.rosi.slurm]
resource-pool = "rosi-site"
default-queue = "gpu-v100"
shared-queue = "gpu-v100"

[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "proj"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"

[targets.rosi.queues.gpu-v100.limits]
nodes = 2
time = "12:00:00"
# Optional per-node ceilings; omitted keys derive from the resolved queue node.
# gpus-per-node = 4
# cpus-per-node = 48
# mem-per-node = "300000M"

[targets.rosi.queues.gpu-v100.node]
cpus = 48
gpus = 4
memory = "300000M"
```

Rules:

- `limits.nodes` and `limits.time` are mandatory; `default-time` stays on the
  queue table and must not exceed `limits.time`. Environment walltimes stay
  within the cap.
- Optional `gpus-per-node`, `cpus-per-node` and `mem-per-node` derive from the
  resolved queue node on every reload when omitted (hardware tracking). An
  explicit equal value is a pin and holds even after a hardware upgrade; a
  hardware downgrade below a pin fails load.
- The effective planning node ceiling is
  `min(limits.nodes, allocation.max-nodes)`. A request above a cap fails
  `plan_invalid`; validation never clamps or silently lowers defaults.
- Queue caps use the nested `limits` table only. Flat or sibling limit keys
  and mixed spellings fail load, including across merged include files.
- Authorized managed previews add a top-level `queue_limits` summary from the
  frozen policy: `max_nodes`, `effective_max_nodes`, `max_gpus_per_node`,
  `max_cpus_per_node`, `max_mem_per_node_mib` and `max_time_minutes`. Stub
  queues and test probes omit it.
- Full and exclusive allocations charge the complete node shape; partial
  per-node GPU/CPU/memory overrides are rejected instead of being charged as a
  smaller request.

Explicit site defaults use the boolean form and never fabricate a name:

```toml
[targets.rosi.queues.site-default]
partition = "gpu-v100-int"
use-site-account = true
use-site-qos = true
default-environment = "development"
default-time = "00:30:00"

[targets.rosi.queues.site-default.limits]
nodes = 1
time = "04:00:00"
```

A CPU-only queue with complete replacement tables:

```toml
[targets.rosi.queues.cpu]
partition = "cpu"
account = "proj"
qos = "normal"
default-environment = "development"
default-time = "00:20:00"

[targets.rosi.queues.cpu.limits]
nodes = 1
time = "02:00:00"
gpus-per-node = 0

[targets.rosi.queues.cpu.node]
cpus = 64
gpus = 0
memory = "128000M"

[targets.rosi.queues.cpu.allocation]
single-node = "cpu-proportional"
multi-node = "full"
max-nodes = 1

[targets.rosi.queues.cpu.stages.sbatch]
ntasks-per-node = 1

[targets.rosi.queues.cpu.stages.sbatch.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"

[targets.rosi.queues.cpu.stages.srun]
ntasks-per-node = 1

[targets.rosi.queues.cpu.stages.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"
```

Defining a queue grants nobody access. Explicit client access entries are
required. A GPU request on a CPU queue fails and never falls through to another
queue. Separate targets are used for incompatible runtimes or hardware
architectures.

### 3.3 Inspection, discovery fields and per-queue test policy

Inspection policy accepts any non-empty subset of the five standard
operations when `operations` is listed. When a present `T.slurm.inspect` table
omits `operations`, all five operations including `nodes` apply; an explicit
list that omits `nodes` opts out of node inspection, and an absent
`T.slurm.inspect` table disables inspection. Discovery fields and accounting
lookback live in the same `T.slurm.inspect` table; there is no separate
discovery table or target-wide tests table.

```toml
[targets.rosi.slurm.inspect]
operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]
# omit "nodes" from an explicit operations list to opt out of node inspection
fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]
timeout-seconds = 10
max-output-bytes = 262144
cache-seconds = 30
accounting-lookback-seconds = 86400
```

`fields` is a subset of `partition-limits`, `node-shapes`, `gpu-types` and
`own-associations`; an empty or omitted list loads and disables discovery,
while the `computeMCP-gateway --bootstrap` and
`computeMCP-gatewayctl --add-target --minimal`/`target-add --minimal` wizards
write the four default fields and omit an empty answers value; a fields list
with empty operations is rejected (`config v2 inspect fields require
inspect_operations`). `own-associations` gates the
`own_associations` operation and also requires a client `associations = true`
queue grant. Inspect operations are bounded by timeout/output/cache settings;
`cache-seconds = 0` disables caching. `timeout-seconds` (default 10) must be an
integer 1..120 and `max-output-bytes` (default 262144) an integer
1..1048576; out-of-range values are rejected at configuration load instead of
silently clamped, and request/parser boundaries also reject values above the
maxima. `accounting-lookback-seconds` is an
integer 1..2592000 (default 86400, `now-1days`) used only by no-ID OBSERVE
binding recovery and forwarded only when
widened.

Test policy is keyed by queue and stored under `Q.test`. Supply either `pairs`
or both `accounts` and `qos`, never a mixed form; a cartesian product is not
inferred unless explicitly intended by listing `accounts` and `qos` together.
All five bounds (`max-nodes`, `max-gpus-per-node`, `max-cpus-per-node`,
`max-mem-per-node`, `max-time`) are required; `max-attempts-per-draft` and
`min-interval-seconds` (0 allowed) are omitted unless set, inheriting the global
`[drafts]` defaults (5 and 15) at effective-limit time while an explicit queue
value overrides them. Test-policy association pairs/accounts/qos may contain
the literal sentinel `@site-default` for a site-default dimension. A
site-default dimension is authorized only by that explicit sentinel; concrete
names never widen to a site default, and legacy `@site-account`/`@site-qos`
spellings authorize nothing. The sentinel is accepted in full runnable-queue
test policies, not discovery stub test tables. Sentinel entries are skipped
when expanding draft
candidate associations; the draft matcher delegates to the same policy
matcher.

```toml
[targets.rosi.queues.gpu-debug]
partition = "gpu-debug"
account = "proj"
qos = "debug"
default-environment = "development"
default-time = "00:10:00"

[targets.rosi.queues.gpu-debug.limits]
nodes = 1
time = "00:30:00"

[targets.rosi.queues.gpu-debug.test]
pairs = [{ account = "proj", qos = "debug" }]
max-nodes = 1
max-gpus-per-node = 1
max-cpus-per-node = 24
max-mem-per-node = "64000M"
max-time = "00:30:00"
max-attempts-per-draft = 5
min-interval-seconds = 15
```

A test grant never confers submission rights. Account and QoS choices must be
approved combinations; split rules if not every combination is valid. A test
request against a queue with an explicit site-default account or QoS is allowed
only when the queue explicitly authorized that site default, the client has
`test = true` on that queue, the test policy exists, any concrete dimension
matches the approved pairs/list, and the bounds pass.

### 3.4 Resource pools

Every canonical Slurm target references a `[resource_pools.<name>]` table. All
eight root maxima are required. `max-total-gpus` may be 0 for CPU-only pools.
Rate limits are positive count maxima per rolling 60-second window per pool.

```toml
[resource_pools.rosi-site]
max-active-jobs = 8
max-total-nodes = 8
max-total-gpus = 32
max-total-cpus = 768
max-total-memory = "2048000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[resource_pools.rosi-site.partitions.gpu-v100-int]
max-active-jobs = 3
max-total-nodes = 4
max-total-gpus = 16
```

Partition and client narrowing tables accept `max-active-jobs`,
`max-total-nodes`, `max-total-gpus`, `max-total-cpus` and `max-total-memory`.
Omitted dimensions inherit the pool maximum; `0` denies consumption of that
dimension (`"0"` or `0` for memory). Setup limit writers accept zero and render
it as the quoted string `"0"`, which round-trips through the loader. Negative,
non-integer, boolean, overflowing
or above-pool values are rejected.

On a referenced pool, every `.partitions.<physical>` cap must name a physical
partition used by a canonical queue or stub on that pool (stubs and test queues
contribute their declared partition); unused or mistyped caps fail load.
Unreferenced pools keep their caps. Partition `max-total-memory` accepts zero (`0` or `"0"`) or a quoted/integer
whole-MiB quantity and setup renders positive partition values quoted as
`"<MiB>M"`; positive client `resource_limits.max-total-memory` is stored as an
integer MiB and setup renders it as an integer, while zero client memory
renders quoted `"0"`.

Pool membership is operator-declared. Every target using the same physical
capacity must join the pool, including generated aliases. Targets that declare
the same `cluster_id` must resolve to the same `resource-pool` reference (a
pool or none); inconsistent target/pool membership or references on targets
sharing a `cluster_id` are configuration errors. `cluster_id` may be declared on `[targets.<name>]` or
`[targets.<name>.slurm]`, never both (setting both fails load). An unmanaged parallel gateway is
outside local enforcement: use one durable authority, disjoint budgets or
native scheduler limits. Do not claim a site-wide bound if coverage is
incomplete.

### 3.5 Client access trees, shared use and presets

Config v2 client policy uses target access trees plus client-level resource
limits and preset grants. Target names, queue aliases, environments and pools
must exist. There are no wildcard queue grants and no implicit default
environment.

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

- `access.<target>`: `max-jobs` (default 1, `0` disables private starts),
  `shared-create` (default `false`), `queues.<alias>` and optional
  `environment-limits.<name>` (target-wide private cap across queues; grants no
  access). Missing target/queue entries hide them; rights are additive only
  within explicit queues; no fallback to a base partition.
- `access.<target>.queues.<alias>`: `environments` (missing or empty means no
  runnable environment), `max-jobs` (omitted inherits target cap; effective
  `min(queue, target)`), and the boolean `test`, `associations` and `shared-use`
  flags (default `false`). Test requires `Q.test`, associations require
  `own-associations` in `T.slurm.inspect.fields`, and shared-use requires a
  runnable queue with a named environment grant.
- Shared jobs pin the fixed `shared-queue` and its default environment. Attach
  or use requires `shared-use = true` plus the named environment grant;
  creation additionally requires `shared-create = true` and positive target and
  queue allowances. Private target, queue, environment and alias slot counters
  apply only to private jobs; a full private slot set never blocks shared
  creation. `shared-create = true` is validated at config load: the
  target must be canonical Slurm with a pinned runnable shared queue that has a
  default environment, positive target and queue max-jobs, `shared-use = true`
  and a named grant for that default environment; an ungrantable combination
  fails load. Overrides, root/home changes and different environments are
  rejected. Preview compares the active shared job's frozen deployment identity
  digest with the requested plan: rotating the pin, `home_base`,
  `container.storage-root`, `container.host_home` or target `clean_home`
  reports `settings_conflict` with no shared reuse, and `/shared` returns
  `shared_profile_conflict` (409) while the old job stays active; after it
  terminates a new shared plan and job are created. Reuse also compares the
  persisted `COMPUTEMCP_PROVISION_ENV` and `COMPUTEMCP_COMPUTE_PROVISION_ENV`
  hook strings for both stages against the values recomputed from current
  config, so editing either hook after reload reports the same conflict even
  when sbatch/srun argv is unchanged. Prior frozen identities that lack
  `host_home` or `clean_home` fail closed for shared reuse and reconstruction.
- `resource_limits.<pool>` narrows pool maxima using the five resource
  dimensions; omitted dimensions inherit and a client value may exceed a
  partition cap as long as it does not exceed the pool maximum. Effective
  per-dimension limits are `min(pool maximum, partition cap, client limit)`,
  so a higher client value is clamped rather than rejected. `max-total-memory`
  accepts zero, a whole-MiB integer or a quoted K/M/G/T memory quantity string
  such as `"512000M"` and is stored as integer MiB; setup renders zero as the
  quoted string `"0"` for pool-partition and client limits while queue/test
  memory caps require at least 1 MiB. The same spelling works with
  enrollment/live-approval input,
  `--resource-limit POOL:max-total-memory=512000M` and client-append writers.
  Those writers validate pool names as literal identifiers, accept only the
  five dimensions and reject integer counts above the pool maximum or the
  policy count bound.
- Locked presets are root `[presets.<alias>]` definitions and explicit
  `[clients.<id>.presets.<alias>]` grants with `max-jobs` only. A preset fixes
  target, queue, environment and optional lock paths and may inherit from one
  parent; grants never imply direct queues, admin, shared, test or inspection
  rights. A granted alias is passed in the existing `target` selector for
  private preview/submit; there is no `--preset` flag or MCP parameter. See
  [config-v2.md](config-v2.md#3-client-access-trees-limits-and-shared-use) for
  the lock registry, error surfaces and denied operations.

Human enrollment approval requires an explicit access tree. Admin approval uses
`--access-json JSON` (alias `--access`) for complex trees, shorthand
`--access-target TARGET` or comma-separated `TARGET,TARGET` (defaults
`max-jobs=1`, no queues/environments), `--access-target TARGET=OPTIONS`,
`--access-environment`, `--access-queue-max-jobs`, `--access-queue-test`,
`--access-queue-associations`, `--access-queue-shared-use`,
`--access-environment-limit` and optional `--resource-limit`. The removed
`--job-limit` flag and legacy grant fields are rejected, and approval never
grants `admin`. The gateway console lists requests and supports `deny`; it
prints the matching shorthand `computeMCP-gatewayctl approve <request-id>
--access-target ...` and explicit-default commands for approval.

```sh
computeMCP-gatewayctl approve REQ \
  --access-target rosi=max-jobs=2,shared-create=true \
  --access-environment rosi:gpu-v100:development \
  --access-queue-max-jobs rosi:gpu-v100=2 \
  --access-queue-test rosi:gpu-v100=true \
  --access-queue-shared-use rosi:gpu-v100=true \
  --access-environment-limit rosi:development=1
```

### 3.6 Draft and pagination defaults

These optional top-level config v2 tables override the frozen defaults shown.
Omitting a table keeps the defaults. All values are positive integers except
where zero is explicitly allowed.

```toml
[drafts]
lifetime-minutes = 30
max-live-per-principal-per-source = 8
max-live-total-per-principal = 16
max-revisions = 8
attempt-budget = 5
min-interval-seconds = 15
test-only-concurrency-per-route = 1
process-kill-grace-seconds = 2
max-stale-display-seconds = 300
response-max-bytes = 1048576
inspect-concurrency-per-route = 4
inspect-concurrency-per-principal = 2

[pagination]
default = 100
max = 500
cursor-ttl-seconds = 600
cursor-max-offset = 10000
```

`min-interval-seconds`, `process-kill-grace-seconds` and
`max-stale-display-seconds` accept zero, while `pagination.cursor-max-offset`
requires a positive integer (`<= 0` is rejected at config load).
`process-kill-grace-seconds = 0` is honored exactly (no substitution of the
2 s default) by TEST_ONLY processes.
`pagination.default` and `pagination.max` accept positive integers with
`pagination.max <= 500` and `pagination.max >= pagination.default`; 100 and 500
are the defaults and `PaginationPolicy` is configurable within that enforced
maximum. Effective page size is `min(pagination.default, pagination.max)`.
Global `[drafts]` defaults also cover live-draft/revision limits, response size,
concurrency and pruning history behavior; omitted test-policy limits inherit
the global attempt budget and minimum interval dynamically when the ledger is
evaluated.

### 3.7 Complete config v2 example

The following single-file configuration loads with the real config v2 loader.
It is synthetic and uses tunnel transport with an SSH alias and the shipped
container bundle so the example is self-contained.

```toml
config-version = 2

[server]
listen = "127.0.0.1"
port = 2222

[ssh]
connect_timeout = 10
server_alive_interval = 30
server_alive_count_max = 3
internal_port_min = 31000
internal_port_max = 31999

[sessions]
idle_timeout = 3600.0
max_per_client = 16
output_buffer_bytes = 4194304

[auth]
# token_file omitted in this synthetic example; clients use inline tokens

[resource_pools.rosi-site]
max-active-jobs = 8
max-total-nodes = 8
max-total-gpus = 32
max-total-cpus = 768
max-total-memory = "2048000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[resource_pools.rosi-site.partitions.gpu-v100-int]
max-active-jobs = 3
max-total-nodes = 4
max-total-gpus = 16

[drafts]
lifetime-minutes = 30
max-live-per-principal-per-source = 8
max-live-total-per-principal = 16
max-revisions = 8
attempt-budget = 5
min-interval-seconds = 15

[pagination]
default = 100
max = 500
cursor-ttl-seconds = 600
cursor-max-offset = 10000

[clients.alpaka]
token = "synthetic-alpaka-token"
label = "synthetic example client"

[clients.alpaka.access.rosi]
max-jobs = 2
shared-create = false

[clients.alpaka.access.rosi.environment-limits]
development = 1

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development", "benchmark"]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-debug]
environments = ["development"]
max-jobs = 1
test = true

[clients.alpaka.access.rosi.queues.cpu-new]

[clients.alpaka.resource_limits.rosi-site]
max-active-jobs = 2
max-total-nodes = 2
max-total-gpus = 8

[clients.restricted]
token = "synthetic-restricted-token"
label = "synthetic restricted client"

[clients.restricted.access.rosi]
max-jobs = 1

[clients.restricted.access.rosi.queues.gpu-v100]
environments = ["development"]
max-jobs = 1

[targets.rosi]
transport = "tunnel"
ssh_targets = ["rosi"]
user = "agent"
container_user = "ubuntu"
client_key = "/home/operator/.ssh/computemcp_container"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
host_key_algorithms = ["ssh-ed25519"]
sharing = "exclusive"
root_mode = "fakeroot"
home_base = "/scratch/operator/rosi-homes"

[targets.rosi.bundle]
source = "computemcp-container"

[targets.rosi.container]
runtime = "apptainer"
storage-root = "/scratch/operator/rosi"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]

[targets.rosi.environments.development]
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]

[targets.rosi.node]
cpus = 96
gpus = 4
memory = "320000M"

[targets.rosi.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 2

[targets.rosi.slurm]
resource-pool = "rosi-site"
default-queue = "gpu-v100"
shared-queue = "gpu-v100"

[targets.rosi.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi.slurm.sbatch.mapping]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"

[targets.rosi.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.rosi.slurm.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.rosi.slurm.inspect]
operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]
# omit "nodes" from an explicit operations list to opt out of node inspection
fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]
timeout-seconds = 10
max-output-bytes = 262144
cache-seconds = 30
accounting-lookback-seconds = 86400

[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "proj"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"

[targets.rosi.queues.gpu-v100.limits]
nodes = 2
time = "12:00:00"
gpus-per-node = 4
cpus-per-node = 48
mem-per-node = "300000M"

[targets.rosi.queues.gpu-v100.node]
cpus = 48
gpus = 4
memory = "300000M"

[targets.rosi.queues.gpu-v100.environments.development]
architecture = "x86_64"
root_mode = "fakeroot"
host_key_sha256 = "SHA256:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA"
gpus-per-node = 1
walltime = "02:00:00"

[targets.rosi.queues.gpu-v100.environments.benchmark]
architecture = "x86_64"
container_user = "runner"
root_mode = "clean"
clean-image = "/scratch/operator/prepared/benchmark.sif"
image-digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
host_key_sha256 = "SHA256:CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCA"
gpus-per-node = 4
walltime = "06:00:00"

[targets.rosi.queues.gpu-debug]
partition = "gpu-debug"
account = "proj"
qos = "debug"
default-environment = "development"
default-time = "00:10:00"

[targets.rosi.queues.gpu-debug.limits]
nodes = 1
time = "00:30:00"

[targets.rosi.queues.gpu-debug.node]
cpus = 24
gpus = 1
memory = "64000M"

[targets.rosi.queues.gpu-debug.environments.development]
architecture = "x86_64"
root_mode = "fakeroot"
host_key_sha256 = "SHA256:DDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDA"
gpus-per-node = 1
walltime = "00:20:00"

[targets.rosi.queues.gpu-debug.test]
pairs = [{ account = "proj", qos = "debug" }]
max-nodes = 1
max-gpus-per-node = 1
max-cpus-per-node = 24
max-mem-per-node = "64000M"
max-time = "00:30:00"
max-attempts-per-draft = 5
min-interval-seconds = 15

[targets.rosi.queues.cpu-new]
```

## 4. Inspection operations

`computeMCP_slurm(target, operation, ...)` and `slurm-inspect TARGET OPERATION`
use a closed operation enum:

| Operation | Filters | Required policy | Row content |
|---|---|---|---|
| `partitions` | optional `queue` alias | `inspect.operations` includes `partitions` | One row per observed partition: `partition`, `queues`, `partition_state`, `partition_unavailable`, `time_limit_minutes`, `time_limit_unlimited`, `configured_node_count`, `total_nodes`, `idle_nodes`, `mixed_nodes`, `allocated_nodes`, `unavailable_nodes`, `unknown_nodes`, `total_cpus`, `total_gpus`, `total_memory_mib`, `memory_complete`, `heterogeneous`, `features`, `node_shapes`. |
| `nodes` | required authorized `queue` alias | `inspect.operations` includes `nodes` | One row per node of the selected queue's partition in deterministic `(partition, node)` order: `node`, `partition`, `queues`, `state`, `state_flags`, `unavailable`, `reason` (sanitized `%E`, 128-char cap, null-normalized), `cpus`, `memory_mib`, `gres`, `gpus`, `gpu_count`, `features`, `partition_state`, `partition_unavailable`. Helper runs fixed `sinfo -h -N -p <partition> -o ...`; gateway omits rows outside the authorized partition server-side (node-level visibility remains site-controlled by Slurm filtering/`PrivateData`) and fails closed on malformed/wrong-field-count rows or invalid reasons. |
| `jobs` | optional `queue` alias | `inspect.operations` includes `jobs` | Caller-visible registry jobs enriched only from verified scheduler matches: `managed_job_id`, `scheduler_id`, `state` (canonical), `partition`, `queue`, `job_name`, `cpus`, `nodes`, `time`, `nodelist`, `reason`, `estimated_start`. |
| `accounting` | owned `job_id` | `inspect.operations` includes `accounting` | Selected fields for one owned job after binding and accounting-evidence checks: `managed_job_id`, `scheduler_id`, canonical `state`, `partition`, `account`, `elapsed`, `exit_code`, `start`, `end` (canonical UTC ISO with `Z` or null), plus optional `node_list` (validated native hostlist, <=512 bytes and <=256 expanded nodes, explicit error never truncation), `derived_exit_code` (empty -> null or `n:m`), and `reason` (128-char sanitized/null-normalized; delimiter/control/bidi reject; `Comment` remains non-identity). `timed_out` (`0`/`1`/empty -> bool/null; other values reject) is requested only when the site's `sacct --helpformat` lists `TimedOut` (Slurm 23.11 uses the 16-field variant without it; newer versions are expected to expose it, with 24.05 remaining a site check). The helper probes `--helpformat` once per process, fails closed on probe failure, and advertises `sacct_field_variant` (`timed_out`/`base`); the gateway requires that variant on accounting `ok` results and rejects unknown or mismatched variants. The four fields are optional in stored/old records. Active nonterminal rows are verified read-only observations with nullable `start`/`end` and are never terminal or authoritative evidence; terminal rows retain strict end/ordering/interval bounds. |
| `diagnose` | owned `job_id` | `inspect.operations` includes `diagnose` | `job_id`, `state`, `reason`, `estimated_start`, `observed_at`, `suggestion`, `unavailable`, `stale`. |
| `discover_partitions` | optional physical `partition` | discovery scope intersection | Same partition and node-shape projection as `partitions`, restricted to authorized discovery partitions. Remote cost is 2. |
| `own_associations` | optional physical `partition` | discovery scope plus `own-associations` field | `account`, `partition`, `qos`, `default_qos`, `max_nodes`, `max_nodes_unlimited`. `qos` may be a comma-separated set from `sacctmgr`; blank/unlimited `MaxNodes` normalize to null plus `max_nodes_unlimited = true`. Multiple rows are retained; no billing default is guessed. |

Repeated `(partition, node)` rows (identical or conflicting) fail closed.
Planned and degraded
nodes count as idle available capacity; unavailable state precedes idle; unknown
state is its own bucket. `configured_node_count` is the distinct accepted node
count observed for the partition from `sinfo -N` rows; the per-row `%D` field is
validated but ignored. A skipped malformed row is absent from that count, so a
bounded-warning page can undercount a partition until a clean query. Missing
memory stays null rather than becoming unlimited. `total_cpus`, `total_gpus` and
`total_memory_mib` aggregate observed shapes without multiplying a
representative node by the partition count. Overlapping partitions are not
additive. Idle capacity does not guarantee schedulability.

Responses carry `observed_at`, `stale`, `unavailable`, `zero_capacity`,
`incomplete`, `code` when set, `next_cursor` and `policy_revision`. Non-JSON
CLI, control and shim inspection text renders `incomplete:` always, optional
`code:` (for example `cursor_max_offset_exceeded`) and `next_cursor:`
(explicit `null` when the page is incomplete without a cursor). Unavailable
accounting, stale data and zero capacity are distinct. Hidden or absent queues, partitions, jobs and
drafts return indistinguishable not-found errors. Accounting and diagnose use
the owned record's scheduler binding and partition; no caller-supplied
scheduler ID is accepted. Recycled scheduler IDs and same-UID rows are verified
by binding, partition, cluster (when known), canonical managed name and
submit/terminal time bounds (active nonterminal rows use submit/start/current
bounds with nullable end); ambiguous or unmatched rows fail closed as
unavailable, never guessed.

Binding and row rules for inspection:

- Cluster scoping is operation-specific. A configured route/config `cluster_id`
  scopes `sacct` accounting and `sacctmgr` own-association queries
  (`--clusters=<cluster>` or `where cluster=<cluster>`); it never threads
  through `sinfo`/`squeue` discovery, `partitions`, `discover_partitions` or
  jobs inventory, which run unscoped because `sinfo`/`squeue` have no reliable
  cluster column. Set `cluster_id` to the scheduler's exact Slurm
  `ClusterName` (`scontrol show config`): the helper passes it as
  `--clusters` for accounting, and the gateway compares it with the `Cluster`
  returned in submit acknowledgements and accounting rows (`cluster_mismatch`
  on mismatch). `jobs` and `diagnose` forward `--clusters=<cluster>` only
  for an unambiguous cluster observed on a federated durable record; mixed or
  missing record clusters stay unscoped. The helper uses `--local` for local
  accounting and `--clusters=<cluster>` when a cluster is configured or
  observed.
- General squeue `jobs`/`diagnose` rows may carry an informational comment
  (`%k`) in the fixed bounded projection, using the ASCII unit separator
  `0x1F` for both squeue and squeue-binding projections so a pipe in a job name,
  comment or other free text cannot shift fields. The parser accepts only
  bounded, control-free comment text (at most 256 characters) but ignores
  comment fields for binding. Managed rows must match the exact canonical
  job-name token `computemcp-<20hex>`, the exact decimal scheduler ID,
  partition, site user from the target configuration and cluster (present must
  match; absent is supplied by the authenticated route). A missing or
  mismatched job-name token, recycled numeric ID with spoofed managed name or
  other foreign metadata fails closed as unavailable; unrelated rows that do
  not mention the managed identity are filtered out. Accounting rows
  additionally require durable submit identity for the canonical `JobName`,
  partition, user, cluster/id and valid timing. Public projections and errors
  never include internal correlation state; errors are static and sanitized.
- Parser v8 isolates malformed ordinary job and binding rows: it skips them
  with bounded warnings (at most 64 skipped rows and 10 warnings, and an
  all-invalid page fails). Any malformed row, array/step row or conflicting row
  that mentions a managed canonical job name or managed id still fails closed;
  comments are ignored.
- `sinfo -N` ordinary rows use the same bounded isolation: at most 64 skipped
  malformed rows and 10 warnings; an all-malformed page, more than 64 malformed
  rows or repeated `(partition, node)` rows (identical or conflicting) fail
  closed. `ALLOCATED+`/`ALLOC+` is accepted as the completing flag
  (one trailing empty `+` segment); other empty or interior `+` segments are
  malformed. `partition_node_count` (surfaced as `configured_node_count`) is
  computed from distinct accepted node rows per partition; the per-row `%D`
  field is validated but not trusted.
- State normalization is shared with lifecycle handling: leading token,
  trailing `+` stripped, `CANCELED` → `CANCELLED`, ` by <uid>` and
  parenthetical suffixes ignored; terminal states include `COMPLETED`,
  `CANCELLED`, `FAILED`, `TIMEOUT`, `NODE_FAIL`, `PREEMPTED`,
  `OUT_OF_MEMORY`, `BOOT_FAIL`, `DEADLINE` and `REVOKED`; requeue variants
  (`REQUEUED`, `REQUEUE_HOLD`, `REQUEUE_FED`), `SUSPENDED`, `STOPPED`,
  `RESIZING`, `SIGNALING`, `STAGE_OUT`, `SPECIAL_EXIT`, `POWER_UP_NODE`,
  `RESV_DEL_HOLD`, `CANCELLING` and unknown remain non-terminal. Pending
  reasons and nodelists are separate fields: a pending reason is bounded
  sanitized text, and a node list accepts bounded real Slurm hostlist syntax
  (comma groups and bracketed numeric ranges/items/strides, at most 512 bytes,
  64 groups, 64 range items and 18-digit endpoints; never expanded). Partitions
  accept bounded comma-separated Slurm partition lists (at most 16 entries).
  Documented node-state suffixes map to projection-safe flag words: `*`
  not_responding, `~` powered_off, `#` powering_up, `!` pending_power_down,
  `%` powering_down, `$` maintenance, `@` pending_reboot, `^` reboot_issued,
  `-` planned and `?` degraded. Planned and degraded suffixes remain available
  capacity; the other suffix flags mark the node unavailable. Compact base
  aliases (`mix`, `alloc`, `comp`, `drng`, `drnd`, `maint`, `resv`, `plnd`,
  `futr`, `deg`, `pow_dn`, `pow_up`, `pow_dl`, `failg`, `block` and similar)
  normalize to their full state names. GRES and feature entries split only on
  top-level commas so commas inside parentheses such as
  `gpu:a100:4(S:0,2)` stay intact. Unrelated valid array/step rows (`42_1`,
  `42_[1-9]`, `42_[1-9,12-14]`, `42.batch`, `42_1.0`, `42+1`) are excluded
  from output; a malformed row or an array/step row that mentions the managed
  name/token fails closed.
- `own_associations` accepts comma-separated `sacctmgr` QoS sets as separate
  literal entries: draft/association selection validates each entry and
  intersects each with the approved test policy, never the joined string.
  Blank, `(null)`, `none`, `unlimited`, `infinite` and `-1` `MaxNodes` values
  normalize to `max_nodes = null` with `max_nodes_unlimited = true`.
- Accounting evidence is timezone-correct and fail-closed: the helper runs
  scheduler children with fixed `TZ=UTC` and emits canonical UTC ISO timestamps
  with explicit `Z` and preserved fractional precision (or null for
  `Unknown`/unparseable). The gateway accepts only explicit `Z`/offset ISO or
  numeric epoch; missing/unparseable times are unknown/unavailable, never
  affirmative. Evidence requires submit identity, identity/partition/user/
  cluster fields, `submit <= start <= end` ordering with tolerance and bounds
  inside the record's admission/terminal interval; cancellation before start
  (`start = null`) is accepted only for a definitive normalized `CANCELLED` or
  `REVOKED` row with submit/end and identity. Empty accounting is
  available-empty; conflicting, duplicate or insufficient rows are unavailable.
  Active nonterminal rows (`pending`, `running`, other known nonterminal) with
  canonical binding, null `end`, parseable `submit`, a valid `start` when
  present and nullable `start` only while pending return as verified
  observations bounded by the record's admission/submit/current interval; they
  never terminalize, release quota or authorize cancellation. Terminal rows
  retain the strict end/ordering/interval checks; a terminal durable record
  with an active row or a terminal row with missing/unparseable end stays
  unavailable.
  Own-user binding recovery uses
  `targets.<name>.slurm.inspect.accounting-lookback-seconds` (integer 1 to
  2592000, default 86400 preserving `now-1days`, i.e.
  `--starttime=now-1days`) only for no-ID binding recovery; the gateway
  forwards the additive OBSERVE field only when widened and jobs outside the
  window fail closed as `binding_not_found` with the charge retained. No site
  accounting-store flag is required; confirm via canary that the fixed `TZ=UTC`
  matches local zone-less timestamps. Jobs inventory uses one `JobStore.snapshot()`; an
  incomplete/corrupt store returns unavailable with no scheduler RPC.

Cache and pagination:

- Cache keys include principal, target, operation, resolved filters and policy
  revision. Entries are never shared across principals. TTL comes from
  `inspect.cache-seconds` (default 30). `partitions`, `discover_partitions` and
  `jobs` may show stale rows with `stale = true` up to the configured maximum
  stale display age (default 300 s) when refresh fails. `accounting`,
  `diagnose` and `own_associations` never serve stale rows beyond TTL.
- Pagination uses `pagination.default` (default 100) and `pagination.max`
  (default 500; both configurable positive integers with `max >= default` and
  `max <= 500` enforced at load). Effective page size is `min(default, max)`.
  Cursors are opaque, HMAC-signed, bound to principal, operation, target,
  filter digest, policy revision, observed_at and a digest of the bound row
  set, expire after 600 s, and are bounded by `pagination.cursor-max-offset`
  (default 10000; requires a positive integer, `<= 0` rejected at load).
  When rows remain beyond the offset cap the page returns
  `incomplete = true` with `code = cursor_max_offset_exceeded` and no next
  cursor rather than reporting a complete result set; draft association
  enumeration treats such a page as incomplete and fails closed instead of
  completing from partial rows. Refetching a different row set or observed_at
  for the same cursor fails as `invalid_request`. Invalid, foreign, tampered,
  expired or out-of-range cursors fail with the same `invalid_request` error.
- Remote failures (truncated, control characters, oversized, timeout,
  unavailable, unsupported capability or missing helper) fail closed with no
  partial rows and no cache write. Malformed ordinary rows are isolated with
  bounded warnings as described above. Identical in-flight queries are
  coalesced (single-flight) per cache key so concurrent callers share one
  remote fetch; cache entries are bounded globally (256) and per principal
  (64) with LRU eviction that cannot evict another principal's entries. Every
  inspection request, including a cache hit, consumes the rate budget. Each
  rate decision binds the request's exact policy snapshot explicitly under a
  lock, so a concurrent reload cannot change limits mid-decision. Draft
  TEST_ONLY consumption passes the caller policy snapshot explicitly on both
  consume paths under the same lock.
- The helper bounds its serialized JSON response to the same 256 KiB
  transport/mux response limit and returns a typed `truncated`/
  `output_truncated` result with no partial rows when JSON row expansion would
  exceed it, so an oversized inspection response never reaches the mux cap and
  never forces the mux to kill the helper. The gateway also independently
  bounds parsed records to 8 MiB and 50000 records for in-process adapters.
  Text fields reject C1 controls, bidi overrides/isolates and zero-width
  characters (inspection sanitizer and helper sanitizer). Stale `.tmp-*` job
  publication directories older than one hour are pruned during job-store
  snapshots. Corrupt-state scoping uses the surviving target/pool metadata
  (`job.json` or `submission.json`) so an unrelated target or pool remains
  usable while only the affected scope fails closed.

## 5. Discovery, drafting, testing and installation workflow

Choose the action that answers your question. These operations are independent;
a successful check does not grant permission to take the next step.

| Question | Action | Effect |
| --- | --- | --- |
| What can I see? | Inspect the open route | Reads authorized scheduler inventory. |
| What would a new target look like? | Create a draft | Saves a proposed configuration, not a live target. |
| Would Slurm accept this request now? | Run TEST_ONLY | Checks the scheduler without submitting a job. |
| Which resources would this job use? | Preview | Shows the plan and quota without reserving resources. |
| How do I start the job? | Submit | Revalidates the plan and reserves resources on admission. |

Installing a draft is a separate [operator procedure](#55-operator-export-and-installer).
If the queue already exists, you do not need a draft to use it.

### 5.1 Discover and draft

Use an existing open route and source target. Discovery requires an operator
grant; it does not grant submission rights.

```sh
# Read-only inventory of visible managed queues/partitions.
computeMCP-gatewayctl slurm-inspect rosi partitions
computeMCP-gatewayctl slurm-inspect rosi discover_partitions --partition gpu-long

# Offline draft for a physical partition that has no runnable queue yet.
computeMCP-gatewayctl target-draft rosi --partition gpu-long --name rosi-long
computeMCP-gatewayctl target-draft rosi --partition gpu-long --name rosi-long \
  --set gpus-per-node=2 --walltime 00:10:00 --account proj-a --qos normal
```

MCP equivalents:

```python
computeMCP_slurm(target="rosi", operation="partitions")
computeMCP_slurm(target="rosi", operation="discover_partitions", partition="gpu-long")
draft = computeMCP_target_draft(
    source_target="rosi", partition="gpu-long", name="rosi-long",
    overrides={"gpus-per-node": 2},
    association={"account": "proj-a", "qos": "normal"},
)
```

`association` is a closed object with exactly one of `account` or
`use-site-account = true`, and exactly one of `qos` or `use-site-qos = true`.
A client-proposed association is labeled provisional/provenance
`association_source=client-proposed` and adds the unresolved marker
`association_operator_confirmation_required`; the revision stays `incomplete`,
has no installer artifact, cannot be tested, and export/installer preview/apply
are blocked (HTTP 409 `unresolved_artifact`). Only an administrator may confirm
it through `POST /v1/targets/{target}/drafts/{draft_id}/confirm` (body
`{"revision": N?}`, admin `admin = true`) or by supplying the
admin-only `association_confirmed = true` create field; a non-admin attempt is
403 `operation_denied`, so a client cannot self-confirm. Confirmation is
idempotent for the current revision and switches provenance to
`client-proposed-operator-confirmed` before export/install work; confirming an
older/non-current or modified revision fails `stale_draft`, and legacy drafts
stored without the server-side confirmation context fail confirmation closed
with `stale_draft` (create a fresh revision). `previous` is a previous draft id
or `{draft_id, revision}` reference for a new immutable revision.

Draft generation reads authorized discovery inventory only. It never writes
live configuration, reserves capacity, submits or tests a job. Results are
immutable `DraftRevision` records with:

- `draft_id`, `revision`, `expires_at`, `source_target`, `partition`, `name`,
  `observed_at`, `source_revision`, `policy_revision`, `digest`, `status`
  (`complete`, `incomplete`, `expired`, `revoked`), `tested_shapes` and
  `unresolved`.
- `artifacts`: `toml_fragment`, `acl_patch`, `report`, `digest`,
  `redaction_markers`, `unresolved`, `installer`, `queue_profile_fragment`,
  `toml_filename` and `installer_filename`.

The generated fragment reuses compatible route, transport, bundle and runtime
settings, uses a deterministic serializer, allocates distinct state/home/build
paths, flags path collisions, and never copies tokens, private keys, client
grants or raw shell hooks. Host/key references (`client_key`,
`client_public_key`, `agent_path`, `client_key_sha256`, `known_hosts`,
`host_key_sha256`, `route_host_key_sha256`) are redacted in agent-facing artifacts, and the draft
is marked `incomplete` because redacted output is never deployable. The
separate `acl_patch` is a proposed additive client grant snippet; it is never
applied automatically. When the source has no reusable pool, a proposed pool
and budget question are reported and the draft remains incomplete until the
operator reconciles membership.

Draft store and bounds: drafts live under `<gateway-state-root>/drafts/` with
restrictive permissions (directory 0700, files 0600), opaque ids, default
30-minute lifetime, at most 8 live drafts per principal per source target, 16
total live drafts per principal, at most 8 revisions per draft. Per-principal
index files (`.index-<sha256>.json`) are advisory: record files are
authoritative, so listing reconciles valid untracked `draft-*.json` files back
into their principal index, surfaces expired untracked orphans for the normal
prune pass, and rebuilds an unreadable index. Expired or revoked records are
pruned from the store/index after a 3600 s grace period. The draft service requires an explicit state root (argument,
inherited producing service/job store, or `COMPUTEMCP_STATE_DIR`) with no
temporary fallback; a corrupt/unreadable attempts ledger fails closed with
`rate_state_unavailable` before any scheduler call. Expired, revoked, edited,
cross-client or policy-stale references cannot be tested or exported. A new
revision marks prior revisions superseded.

Cross-revision attempt ledger: the rolling test-attempt budget is keyed per
principal/target/partition and shared across all drafts and revisions within
the draft-lifetime window, so creating a new draft never resets the allowance.
Queue probes keep up to the effective attempt-limit history (not capped at 50).
Effective attempt budget and minimum interval come from the queue test policy
when explicitly set, otherwise from global `[drafts]` defaults (5 / 15 s),
evaluated dynamically from the snapshot. Per-route TEST_ONLY concurrency uses a
semaphore configured by `test-only-concurrency-per-route` (default 1); the
process-kill grace value is passed exactly, including `0`. Association candidate
enumeration reads `own_associations` across all pagination pages, skips
`@site-default` sentinels, intersects per-literal QoS entries with the test
policy, and fails closed (falling back to policy candidates, without guessing)
when a page is unavailable, repeats a cursor, or never completes within the
1024-page bound. Path collision checks detect equal or ancestor/descendant
overlap with other targets' home/storage/host_home/deploy paths, with root `/`
overlapping every absolute path, and report an
`unresolved: <field> path collision with another target` marker without
revealing the foreign target name.

### 5.2 Scheduler TEST_ONLY validation

A discovery-only client may receive an explicit test grant and validate a
draft. `target-sbatch-test` and `computeMCP_job_test` use a dedicated
non-submitting path; they never call the job manager, create a job record or
fall back to submission.

```sh
# Validate an immutable draft revision.
computeMCP-gatewayctl target-sbatch-test rosi \
  --draft-id draft-aaaaaaaaaaaaaaaaaaaaaaaa --revision 1

# Validate an already configured queue under its physical test grant.
computeMCP-gatewayctl target-sbatch-test rosi \
  --queue short --walltime 00:10:00 --set gpus-per-node=1
```

```python
computeMCP_job_test(target="rosi", draft_id="draft-aaaaaaaaaaaaaaaaaaaaaaaa", revision=1)
computeMCP_job_test(target="rosi", queue="short", walltime="00:10:00",
                    overrides={"gpus-per-node": 1})
```

Supply exactly one selector form: `{draft_id, revision}` or
`{queue, walltime?, overrides?}`. Mixed payloads and unknown fields are
rejected locally and at the gateway before any remote call. The queue form
accepts the same agent placement overrides (`constraint`, `exclude`,
`nodelist`) as submit, subject to the selected queue's placement policy;
drafts, persisted draft revisions and discovery-stub paths reject them.
TEST_ONLY never contains placement in `srun`; the helper verifies the bounded
operator srun carrier and rejects leaked placement exactly like submit. The gateway
rechecks current discovery and test grants, the exact approved association,
policy revision, source revision and bounds, resolves the plan through the
production resolver, renders the test-only variant of the same allocation
options and trusted script, and invokes fixed `sbatch --test-only` through the
typed helper. No job is created, reserved or provisioned, and no payload runs.

Example result (synthetic):

```json
{
  "status": "passed",
  "policy_valid": true,
  "submitted": false,
  "resources_allocated": false,
  "authorization_guaranteed": false,
  "tested_at": "2026-12-17T12:00:00Z",
  "estimated_start": null,
  "estimate_status": "absent",
  "plan_digest": "sha256:example",
  "diagnostics": []
}
```

Inspect `status`, not merely HTTP success. Statuses are `passed`, `rejected`,
`inconclusive` and `unsupported`. A rejected result may carry a stable
sanitized category such as `invalid_account`, `unsupported_gres`, `time_limit`
or `invalid_partition`. Unavailable accounting, missing estimate, timeout,
malformed or truncated output are distinct from rejection. The result's
`estimated_start` is an integer epoch or null when unavailable, and
`estimate_status` is a validated closed enum: `parsed` requires a non-null
integer epoch, while `absent` and `unparseable` require null. The helper
parses the documented `to start at <timestamp>` line from sanitized stdout and
stderr combined (Slurm 22.05/23.02/24.05 write it to stderr), stripping ANSI
CSI sequences; malformed or incomplete helper records missing or carrying an
unrecognized status normalize to `unknown` (a valid epoch is preserved) rather
than pretending `parsed`, and raw helper tokens are never echoed. Any completed
non-zero test-only exit that is not a timeout or exec error is a definitive
`rejected`/`scheduler_rejected`, even when the site diagnostic is unfamiliar;
timeouts, truncation and exec errors remain distinct non-rejection outcomes.
CLI test-only text renders `estimate_status:`, so an ignored estimate cannot be
confused with an unavailable one. A test pass proves only
this request on this site at this time; it does not prove runtime GPU
visibility, `srun` behavior, MPI support, payload validity or future capacity.
No successful test returns a job id. A failed test is never retried as a real
submission.

The runner separates data and diagnostics: it drains stdout and stderr
concurrently under one byte and time budget, parses machine records only from
stdout, and sanitizes stderr separately into bounded `diagnostics`. A successful
site wrapper warning on stderr before or after a valid numeric stdout line is
accepted without turning a pass into uncertainty; multiple, empty or
conflicting stdout acknowledgements fail closed (`submit_ack_malformed`,
`inconclusive`) with exactly one scheduler invocation and no retry. Timeout or
truncation kills the process group and exposes no partial parseable data.

Alternative GPU representation handling: a first revision uses the source
stage mapping (`gres` by default). If a rejected result evidences a GPU/GRES
rejection, a new revision with `previous=<draft_id>` switches deterministically
to the alternate representation within the shared attempt budget. Attempts are
shared across revisions (default 5), `min-interval-seconds` (default 15) is
enforced per principal and physical partition, and configured queue probes use
the same rolling attempt allowance per draft-lifetime window. Attempts, minimum
intervals and rate limits are persisted and charged before the remote call;
failures count. New drafts never reset the limits.

### 5.3 Preview and managed submission

The examples below show two different jobs: a ten-minute CLI job and a
one-hour GPU job through MCP. Choose one interface. **Run the preview first**,
check the queue, resources, walltime and quota, then submit only if the plan
matches your intent. Preview reserves nothing. Submission revalidates the
plan and atomically reserves resources.

```sh
# Strictly offline preview through /preview only.
computeMCP-gatewayctl target-sbatch rosi --queue short --walltime 00:10:00 --dry-run

# Real managed submission; requires the route to be open.
computeMCP-gatewayctl target-sbatch rosi --queue short --walltime 00:10:00 \
  --request-id bench-17
```

```python
computeMCP_job_preview(target="rosi", queue="long", walltime="01:00:00",
                       overrides={"gpus-per-node": 2})
computeMCP_job_start(target="rosi", kind="private", queue="long",
                     walltime="01:00:00", overrides={"gpus-per-node": 2},
                     request_id="bench-42")
```

**What to check in the preview:**

- **Placement:** effective queue, partition and association. If you omit
  `queue` and lack access to the default queue, the request fails. There is
  no fallback to the base partition.
- **Resources:** node shape, charged resources, walltime and remaining quota.
- **Execution:** effective `container_user`, rendered `sbatch` and `srun`
  arguments, and plan digest.

The preview shows sanitized values. It does not open a route, allocate
capacity, create a job or change the configuration.

Preview and status derive availability and usage from one validated
`JobStore.snapshot()`. If any record is missing/malformed/unreadable or the
store scan is incomplete, the preview/status call still returns HTTP 200 with
`quota_available: false`, `quota_remaining: {"unavailable": true, "code":
"state_corrupt"}` (and `usage: {"unavailable": true, "code": "state_corrupt"}`
when an environment is selected) and no numeric or zero remaining-capacity
counters; admission maps the same corrupt state to HTTP 503 `state_corrupt`
until the store is reconciled. Preview quota also
fails closed on an active-but-uncharged record (`state_inconsistent`) and on a
pool member record with a mismatched `pool_id` (pool unavailable). Preset slot
usage counts schema 4, 5, 6 and 7 records whose stored physical target matches the
planned target, matching the jobs usage report. Private preview and submit
authorize a preset alias selector before body parsing, so an ungranted alias
with a malformed body returns the same 404 as an unknown target while an
authorized alias returns 400. Failed reads are
never represented as `[]` zero usage. Multi-node admission is not multi-node
container launch: requesting `nodes > 1` reserves and charges all requested
nodes, while CLI preview/submit/status and MCP results add the additive
`multi_node_scope` notice that the container and relay launch on the first
allocated node only and per-node container steps/system MPI are deferred.

Typed overrides accept `nodes`, `gpus-per-node`, `cpus-per-node`,
`mem-per-node` and `mode`. Private managed jobs may also use the queue
placement overrides `constraint`, `exclude` and `nodelist`
(`[targets.<target>.queues.<alias>.placement]` with closed `mode` enum and
optional `allowed-constraints`, `nodelist-nodes` and `excludable-nodes`; an
absent table means `mode = "allow"` where overrides are accepted and an empty
list opts out per key; a present table without `mode` defaults to `"allowlist"`
where absent/empty denies and non-empty restricts; `mode = "deny"` rejects all
three; non-empty lists with `allow`/`deny` are config errors). `constraint` is
a boolean expression over feature atoms with `&`, `|` and parentheses only;
`exclude`/`nodelist` accept bounded native Slurm hostlists (comma-separated
literal names and bracketed numeric ranges, canonicalized to sorted literal
hostlists), requiring every expanded node to be approved in allowlist mode and
`nodelist` count to equal the effective node count, and rejecting
`exclude`+`nodelist` combinations. Agent `constraint` expressions are capped at
512 bytes and 16 parenthesis levels; operator stage `constraint` values must be
TOML strings (booleans/integers/arrays are rejected at config load naming the
field) and are validated with the same bounded grammar, newly rejecting
malformed legacy forms such as `a,,b` and `^`. Neither filter changes
partition, account, QoS, time, resources, queue limits or quotas; they render to
`sbatch` only and enter normalized overrides, digests and frozen
argv/constraints. A configured operator `constraint` is AND-combined as
`(<operator>)&(<agent>)` when composable and otherwise rejected; the wrapper
adds five bytes and one parenthesis level, so an AND-composed agent expression
is effectively bounded to `512 - len(operator) - 5` bytes and 15 levels, with
combined overflows reported as explicit combined-limit errors. Same-option
operator `exclude`/`nodelist` conflicts are rejected. Shared jobs, preset
aliases, drafts, persisted draft revisions and discovery-stub tests reject
placement overrides; runnable queue scheduler tests admit the same placement
overrides through the selected queue policy with the same grammar, conflict,
composition and `nodelist` count rules, while the helper verifies TEST_ONLY
srun placement via the bounded submit carrier format and the capability gate
requires `placement_overrides_v1`, `test_only_placement_verify_v1`, renderer v3
and the expected `sbatch-delimited-v1` parser identity; draft
`source_revision` digests and target fragments include the queue placement
policy (effective mode plus configured keys; omitted only for default `allow`
with no keys) so policy changes rotate the draft revision and reinstall
preserves them. Nonempty placement overrides persist in schema-7
job records with frozen plan digests. Account, QoS, partition, time, scripts
and raw scheduler options are never overrides. Queues whose effective policy
is default `allow` with no list keys (an absent table, or a table containing
only `mode = "allow"`) omit the canonical `placement` section so their policy
revision and existing record reconstruction stay stable across upgrade; any
non-default mode or explicit list key (including an empty list) enters
canonical policy and rotates the revision, and a present table without `mode`
(including legacy `#554` allowlist and empty tables) rotates once on upgrade
(durable records on rotating queues fail closed on reconstruction, so drain or
finish affected jobs before upgrading). Same
`client`/`target`/`request_id` with the same canonical intent returns the
original job; a changed queue or setting is a conflict. Pending and uncertain
jobs keep their charge.

### 5.3.1 Managed job lifecycle: settings, attach, exec/PTY/files, detach

Managed submission uses one frozen per-job binding for the whole lifecycle:

- Managed sbatch stages permit only the allocation option allowlist. The
  renderer-owned options `job-name`, `output` and `error` are rejected at config
  load, preview, plan verification, rendering and binding with an option-naming
  error, and `comment` is rejected as an unsupported option with no managed
  mode. The canonical submission rendering keeps the resolved allocation
  options and adds exactly one `--job-name=computemcp-<20hex>` (derived from
  `managed_job_id`) and `--parsable`; no `--comment` is emitted. The trusted `computemcp-job.sh` script is bound to the
  protected per-job settings path through an injected
  `export COMPUTEMCP_SRUN_SETTINGS_FILE='<state>/srun-<system>.settings'` line
  placed before the script's `SETTINGS=` lookup, so it survives
  `--export=NONE` and custom Slurm export policies. `render_plan` produces the
  plan template and test-only rendering; `bind_submit_rendering` produces the
  wire-valid per-job rendering and `verify_rendered_plan` verifies both.
- Before the first scheduler call the gateway atomically persists the frozen
  rendered plan (`sbatch_argv`, `srun_argv`, trusted script digest, renderer
  revision), the plan digest/policy revision, the legacy internal
  correlation_token/scheduler_binding identity (derived from the job-name
  token), the canonical settings path and the protected per-job settings
  mapping in the schema-3/schema-4 `JobRecord` (schema 5 headless/workspace,
  schema 6 data-mount/attach and schema 7 canonical placement-override
  additions are also readable; older readers
  reject newer schema 5/6 records fail closed; schema 7 likewise fails closed
  on older readers and nonempty placement overrides require schema 7; job directory 0700,
  record/settings files 0600, no secrets). The cluster-side settings file is
  `<storage-root>/<target>/state/jobs/<job_id>/srun-<target>.settings`; its
  protection depends on layout separation, because mode 0600 does not isolate
  a same-UID process inside the container. Keep the storage-root state/settings
  tree disjoint from every host home mounted into the container (the resolved
  `home_base`/`clean_home` path, `host_home` and environment paths): neither may
  be equal, an ancestor or a descendant of the other, and root `/` overlaps
  every absolute path. Canonical layout separation applies to all v2
  container/bundle targets, including non-Slurm/direct and dotted environments.
  Config load, bundle resolution (deploy-layout recheck) and the deployment
  layout helper reject this state/deploy overlap with configured
  homes/environments, reject a deploy directory that overlaps the target state
  path or is root `/`, and the helper also rejects a home base inside
  image/writable roots. The runtime shell helpers validate explicit
  `COMPUTEMCP_STATE_DIR`/effective state against homes, `home_base`,
  `host_home`, deploy, environment, image and writable paths and reject a state
  directory containing the storage root (state may live under the storage
  root). Unset `home_base`
  derives the disjoint sibling `<storage-root>-homes` (policy fallback
  `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`,
  provision/direct container fallback `<storage-root>-homes/<deployment_id>`);
  an explicit `home_base` resolves once to
  `<home_base>/<target>/queues/<queue>/environments/<environment>`; a bare
  storage root `/`, `$HOME` or `~` is rejected at config load (the policy
  fallback also rejects root `/` without an explicit `home_base`). The direct provision shell helper validates the default deploy
  path only; custom `bundle.deploy-dir` overlap is enforced at config load and
  by bundle/layout helpers. Same-UID
  protection still relies on that separation plus 0600/0700 modes. Immediately before
  transport submit, after all capability awaits and with no await gap, dispatch
  rechecks the current snapshot revision, plan/record identity and frozen
  preset binding digests; a reload or policy change aborts the pending intent
  rather than redirecting or resubmitting it. Schema >= 3 records without a
  non-empty legacy internal `correlation_token` or with a missing/mismatched
  `scheduler_binding` fail closed at load, and schema-4+ preset records require
  consistent `requested_selectors.target` and stored deployment identity
  target/deployment_id/queue/environment/partition metadata. Schema 1/2
  records are rejected, never backfilled. Records also carry additive
  `revision`, readiness/auth and binding fields described below.
- The trusted typed helper validates the rendered argv, the bound script and
  the exact settings allowlist/path consistency, then runs the fixed login-side
  `computemcp-provision.sh prepare` stage (operator login hooks applied once
  before Slurm/prerequisite detection, ensure/build container, durable job
  state, protected `srun-<system>.settings`) **before** invoking fixed
  `sbatch`. The lifecycle timeout reserves up to 10 s for sbatch after prepare
  (leaving at least 1 s for prepare); sbatch is capped at 10 s with a 1 s
  floor, so prepare cannot consume the whole budget. A prepare or settings failure rejects the submission
  without calling `sbatch`, so an allocation can never exist without the
  settings needed to start its container. `TEST_ONLY` never requires or creates
  settings, never runs `prepare`, and never allocates.
- `ATTACH` and `DETACH` are additive fixed operations in helper protocol 1 and
  in the mux v3 capability set (`INSPECT`, `TEST_ONLY`, `SUBMIT`, `OBSERVE`,
  `CANCEL`, `ATTACH`, `DETACH`, `DATA_PROBE`, `DATA_ACTIVATE`,
  `DATA_CREATE_SOURCE`), available over direct and `MaxSessions=1` mux
  without a second session or login. The mux honors a validated integer
  `timeout_s` for every typed operation that carries it, not only INSPECT:
  managed lifecycle requests, including `OBSERVE` and `CANCEL` whose
  squeue+sacct verification can exceed one query budget, default to the 900 s
  provision budget; one-query operations keep the bounded 15 s default, and
  explicit values are bounded to 7200 s plus 5 s grace. The gateway uses a
  905 s client deadline (900 s helper budget plus 5 s mux grace) for
  `OBSERVE`, `CANCEL` and recovery, and its transport fallback uses
  `timeout_s + 5` capped at 7205 s or 905 s when absent instead of the old
  15 s generic default. Timeout kills the process group with no partial
  parseable output. `ATTACH` requires the frozen settings and
  an existing protected settings file with the matching job header; it writes
  the authoritative scheduler id into the job state and runs the fixed login
  `attach` stage (start/reuse relay; applies the configured login hook once for
  this helper invocation) without rebuilding the container, returning
  node/relay/container endpoints. `DETACH` stops the login
  relay and never calls `scancel`. `OBSERVE` with a known scheduler id requires the
  gateway's expected managed binding (`managed_job_id`, expected `partition`,
  `cluster` when known and authenticated `site_user`) and the helper capability
  `job_name_binding_v1`; the helper derives the canonical job name from
  `managed_job_id`, queries fixed squeue/sacct projection templates (scoping
  squeue, accounting fallback and `scancel` with `--clusters=<cluster>` when a
  cluster is known) and verifies one unique row (plain decimal id, partition,
  cluster, exact canonical `computemcp-<20hex>` job name and authenticated site
  user). Squeue rows use the parser v8 `0x1F` delimiter;
  malformed ordinary rows are isolated with bounded warnings while managed
  identities stay fail-closed. For a known scheduler id only squeue's bounded
  single-line invalid-job-id stderr (empty stdout, bounded length, exact
  `slurm_load_jobs error:`/`squeue: error:` invalid-job-id patterns) is treated
  as absence from the active view; any other nonzero squeue exit is a query
  failure (`scheduler_unavailable` or `permission_denied`), never absence. Only
  after that bounded missing-job response does the helper query `sacct` with
  exact `-j`, authenticated user and configured/observed cluster and no
  lookback; successful empty accounting is inconclusive `binding_not_found`,
  not terminal. Accounting-sourced terminal state
  additionally requires valid submit identity/timing evidence for the canonical
  JobName; no site accounting-store flag is required, and a `TZ=UTC` zone-less
  timestamp canary confirms site behavior. Mismatch, duplicates, ambiguity, outage,
  permission failure or insufficient accounting return sanitized fail-closed
  codes (`binding_mismatch`, `binding_not_found`, `ambiguous_binding`,
  `accounting_unavailable`, `scheduler_unavailable`, `permission_denied`) with
  no state transition or quota release; a deployed manifest reporting
  `job_name_binding_v1 = false`/missing is `unsupported_capability`. Federated
  accounting rows include `Cluster,NodeList,DerivedExitCode,Reason` and include
  `TimedOut` only when the site's `sacct --helpformat` lists it (Slurm 23.11
  omits it; newer versions are expected to expose it, with 24.05 remaining a
  site check), and `sacct` runs with `--clusters=<cluster>`
  when a cluster is known and `--local` otherwise, filtering rows by cluster;
  configured route `cluster_id` scopes accounting and `own_associations`,
  while no-ID recovery uses the configured or observed record cluster. Shell
  recovery persists the recovered cluster and fails closed when it conflicts
  with the tracked cluster. The helper time parser accepts single minutes above 59,
  `minutes:seconds`, `hours:minutes:seconds` and day forms
  (`days-hours[:minutes[:seconds]]`), with post-dash day fields parsed as hours
  (`90`, `90:00`, `1-12` = 2160 minutes) and non-zero seconds still rejected.
  A signaled or negative-return-code sbatch/test-only run is inconclusive
  `submit_outcome_uncertain`; a completed non-zero test-only exit remains a
  definitive rejection. Protected scheduler-id matching is exact or
  array/step-prefix on the first delimited job-id field only. The login hook
  applies once for `attach` and `shell` (one hook per helper process), and the
  container start path cleans up a started Apptainer instance or newly started
  Docker container when the post-start banner fails; `computemcp-job.sh` marks
  start as attempted before invoking `container.sh` so a post-start failure
  still stops the runtime object. When the id
  was lost after scheduler acceptance but before acknowledgment, `OBSERVE`
  accepts the managed job id (which derives the canonical job-name token) and
  queries only the authenticated user's jobs with fixed user-scoped squeue then
  bounded sacct templates, ignoring unrelated valid array/step rows and matching
  the exact canonical job name; comments are ignored. A matching
  array/step row or duplicate/ambiguous evidence fails closed. A unique match
  recovers the scheduler id and keeps the charge; zero, multiple, ambiguous or
  conflict-verifying evidence leaves the record uncertain and retryable through
  reconciliation/drain without resubmission. `CANCEL` verifies one unique
  matching binding row immediately before the fixed `scancel <scheduler_id>`
  call; mismatch, ambiguity or error invokes zero cancels and there is no
  numeric fallback. Residual race: Slurm has no atomic verify-and-cancel
  binding, so the numeric id could be recycled between verification and
  `scancel`; this verify-to-cancel window is narrowed but cannot be eliminated.
  Public job responses, errors and logs never include internal correlation
  state.
- Gateway polling moves a managed job from `starting` to `ready` through typed
  `ATTACH`; `exec`, PTY sessions and job-scoped files then use the existing
  job-keyed container connection under the same ownership, queue-grant,
  shared-use and revocation checks as all managed jobs. An authorized owner or
  administrator can stop the relay explicitly with
  `POST /v1/jobs/{job_id}/detach`; target stop, explicit cancel/terminal
  cleanup and gateway shutdown detach managed relays best-effort while keeping
  the scheduler allocation and charge semantics intact. A detached ready job
  reports `detached: true` (its canonical `state` stays `ready`) in job status
  responses; the next exec/file/PTY use reattaches it through typed `ATTACH`
  using the frozen settings/binding, publishes a new endpoint generation and
  clears `detached` (target-open/route reconnect also reattaches ready jobs).
  Shutdown and target-stop detaches run concurrently for all affected managed
  jobs under the shared 5 s bound (`SHUTDOWN_DETACH_TIMEOUT_S`) so one stalled
  relay cannot block teardown. Shared-job creation/profile checks use a durable
  file lease with auto-renewal while a remote submit is in flight and release
  on every exit path; reloads that change a target close the old route, job,
  SFTP, PTY and forwarding state and the next request redials with the new
  config (unchanged targets preserve live state). After a gateway restart
  or route reconnect, ready jobs are reattached through the persisted settings
  and scheduler binding (new endpoint generation, same owner and charge, no
  duplicate submit).
- State transitions are serialized with a durable record `revision` CAS under
  the per-record guard. Poll and reconciliation capture revision and identity
  before scheduler I/O, then apply only if the revision/identity still match;
  a stale `PENDING`/`RUNNING` reply never reverts `STOPPING`, terminal state is
  absorbing (with the two constrained late-acknowledgement reopenings below),
  and only definitive terminal evidence leaves `STOPPING`. `stop` re-reads
  durable state through the CAS/guard immediately before `scancel` and again
  after the cancel await. Only a terminal transition or a changed
  `(job_id, correlation_token, generation)` identity suppresses `scancel`: the
  terminal branch returns the latest terminal state and releases quota
  idempotently, while an identity change returns the current durable state and
  marks quota. A newly tracked or changed scheduler id is tracked as an
  unresolved id and cancelled. Durable
  store locks are published atomically (temporary file, fsync, guarded atomic
  link; hard-link-less filesystems use a guard-held absence check plus atomic
  rename so no torn or empty lock is published). A persistent exclusive flock
  guard serializes acquire, renew, release and stale cleanup; renew and release
  verify token and inode and refuse lost ownership, and stale removal compares
  the observed token and inode under the guard so a renewed live lock is never
  deleted. A same-host live pid with matching start ticks remains authoritative
  after its wall-clock lease expires; only a dead or recycled pid, another boot
  or an expired remote lease is stale. The guard file persists next to the
  lock and requires filesystem flock support. The
  gateway reloads the durable record before `ATTACH`, rejects stale
  `ready` generations, and `mark_ready`/`reattach_ready` reject `STOPPING`,
  terminal or stale-generation publication. Pool/admission locks are never
  held across scheduler RPCs. Public job responses add `scheduler_running`,
  `endpoint_published` and `authenticated_ready` (and a nested `readiness`
  object with `state`): scheduler running means non-terminal with
  starting/ready/stopping or a running scheduler class; endpoint published
  means ready with a verified relay/container endpoint; authenticated ready
  means endpoint published plus `auth_verified`, set only after a verified job
  container dial. Each canonical job dials its frozen `container_user` and
  host pin for direct and mux paths with host-key checking on, verifying
  protected settings agree; it never falls back to a current target default,
  and a missing pin fails closed with `pending_trust` (identity mismatch with
  `identity_mismatch`).   A configured route policy `cluster_id` is checked
  against the record's non-None `cluster` before dial and managed attach: a
  mismatch fails closed with `cluster_mismatch` (HTTP 409 `job ... is not
  ready (state cluster_mismatch)`; managed attach is refused without a
  transport call), while an unset route cluster or a null record cluster stays
  allowed. Operator pending-trust adoption applies the same check before any
  config pin or record write and raises `ManagedBindingError` code
  `cluster_mismatch` on mismatch. At submission the configured `cluster_id` is
  passed as the expected cluster, so it must equal the scheduler's exact Slurm
  `ClusterName` (`scontrol show config`); the helper uses it as `--clusters`
  for cluster-scoped accounting and CANCEL, and a mismatch against the
  submitted or accounting `Cluster` fails closed. It is not used for
  `sinfo`/`squeue` discovery. A helper/transport `ok` acknowledgment
  returning a different cluster is cancelled through a bounded cluster-scoped
  CANCEL (`--clusters=<returned cluster>`). The real helper preserves the
  parsed scheduler id and returned cluster, attempts a safe cluster-scoped
  `scancel`, writes no cluster-side `jobid`/`cluster` state files, and returns
  `inconclusive` `cluster_mismatch` with `uncertain = true`/`charged = true`
  and `cancel_unproven = true`. Only a transport status `ok` carrying an
  explicit authoritative proof record (`cancel_unproven = false` plus a proof
  field such as `cancel_status`/`cancel_code` in the allowed set or
  `cancel_requested = true`, matching the scheduler id, with no failure or
  rejection marker) rejects with HTTP 409 `cluster_mismatch` and releases the
  charge. Generic helper `status = ok`/`code = cancel_requested`, a CANCEL
  record with `cancel_requested = true` but no explicit `cancel_unproven =
  false`, and a bounded retry response without that explicit proof are all
  unproven. Accepted `scancel`, unavailable, rejected, timed-out, ambiguous or
  retry-only results keep the accepted binding (scheduler id and returned
  cluster) as a charged uncertain record with `uncertainty_code =
  cluster_mismatch` (`submission_unknown`, HTTP 503) until authoritative
  reconciliation or operator action. A helper `inconclusive` `cluster_mismatch`
  without a usable allocation binding marks the submission uncertain with
  `uncertainty_code = cluster_mismatch`. A matching cluster is accepted
  normally.
- Managed records with a missing/incomplete frozen settings or binding fail
  closed (`incomplete_binding`/`managed_binding_missing`): no old stage
  attach is attempted, no duplicate submission is dispatched, and container
  connections/exec/PTY/files return a not-ready conflict. Revocation blocks new
  client use through the existing visibility checks, while operator cleanup
  (attach/detach/cancel) remains available. Helpers without `ATTACH`/`DETACH`
  report `unsupported`; there is no fallback to an old stage or a live
  re-submit.

- Managed submission classification and release: proven-unsent intents persist
  `status = "intent"` and `dispatch_state = "reserved"` before any scheduler
  call and are aborted and released once on dispatch failure, restart
  reconciliation, cancel or operator release. Dispatch authorization persists a
  durable dispatch lease (host, boot id, pid, start ticks, deadline and unique
  `dispatch_owner`) while quota/shared locks are released before scheduler I/O;
  all ack/reject/uncertain/terminal/abort/unwind paths clear it, and unwind
  clears are fenced to the owning `dispatch_owner`. A live in-flight
  submission refuses operator release with HTTP 409 conflict and reconciliation
  skips no-id transitions while the live lease is active, retaining the
  charge; a same-host live pid with matching start ticks blocks release even
  after the lease deadline expires, while a dead or recycled process, another
  boot or an expired remote lease permits crash recovery. Records written
  before dispatch leases existed (`submitting` submissions with no
  `dispatch_lease` key) keep a bounded crash-recovery grace of
  `DISPATCH_LEASE_SECONDS` (300 s) after a numeric `authorized_at`; if
  `authorized_at` is absent/non-numeric the gate remains closed until resolved
  explicitly. A `dispatch_lease` key explicitly present with value `null` is a
  cleared gate. If dispatch authorization
  fails after writing the submitting marker but before the record save, the
  lease is cleared and the record is quarantined as charged
  `submission_unknown` with `uncertainty_code = authorization_failed`, so
  reconciliation or operator release is not blocked until process death.
  Reconciliation reloads record and submission under the record guard after
  `abort_unsent_intent` and rechecks in-flight markers inside the CAS mutation
  so a stale unsent snapshot cannot erase a concurrent authorization's live
  lease. A late acknowledgement for a released/absent terminal record
  quarantines and reopens it as `submission_unknown` with the scheduler id,
  `uncertainty_code = accepted_after_terminal`, late evidence and the charge
  retained; reconciliation terminalizes and releases once. A duplicate ack for
  an already persisted terminal id is idempotent. A conflicting id for a
  terminal record reopens it as charged `submission_unknown` with
  `uncertainty_code = scheduler_id_conflict`, preserving the old terminal
  evidence as superseded in `terminal.json` and
  `submission.superseded_terminal` and recording the new and previous ids in
  `scheduler.json`; reconciliation terminalizes and releases once. Pre-sbatch
  prepare failures
  (including timeout/truncation/exec error) are definitive `prepare_failed`
  rejections and release the reservation because no allocation exists.
  Rejected helper diagnostics are persisted as optional bounded, sanitized
  `failure_diagnostics` (at most 10 lines of 240 characters; ANSI/control
  characters stripped; bearer, `cmcp-*`/`tok-*`, URL userinfo, exact sensitive
  header/colon and quoted-key values such as `Authorization:`,
  `Authentication:`, `*api-key:`, `password:` and `credential:`, prefixed
  quoted keys such as `access_token`/`client_secret`, sensitive assignments
  such as `sensitive_key = value`/`password=value` with the full value/tail
  redacted, shell `export`/`declare -x` and `COMPUTEMCP_*` assignments
  including quoted values, complete PEM/SSH key blocks, and configured
  record correlation/binding tokens plus sensitive-key settings values of at
  least 4 characters redacted; shorter configured values are ignored to avoid
  mangling text, and ordinary paths/digests remain readable) in `terminal.json`
  and `submission.json`, and exposed to the owner or an administrator on
  `job_status`, `job_list` and unavailable `job_diagnose` results, and to the
  owner only on the `job_not_started` `job_logs` envelope (headless logs keep
  their no-admin-bypass rule) without changing `terminal_reason` or rejection
  semantics. A
  nonzero `sbatch` releases as `scheduler_rejected` only when stderr proves a
  scheduler validation/admission rejection and stdout has no possible
  acknowledgement; signals, timeouts, truncation, unavailable transport,
  possible stdout acknowledgements and unrecognized failures stay inconclusive
  (`submit_outcome_uncertain` or timeout/truncated/unavailable) with the charge
  retained for binding reconciliation and no resubmission. A lone managed
  record without a scheduler id keeps the background monitor scheduled at its
  steady interval, and `SubmissionUncertain` wakes the monitor. Administrators
  may explicitly release a stuck record with
  `POST /v1/jobs/{job_id}/release` or `computeMCP-gatewayctl job-release
  JOB_ID --reason TEXT [--scheduler-evidence TEXT] [--confirm-absent]`; a live
  scheduler record is refused, except a terminal pending-activation-cancel
  record whose cancellation is unconfirmed (released after fresh terminal
  scheduler observation or explicit confirmation plus evidence). An unsent
  intent releases directly, and `submission_unknown` requires
  `--confirm-absent`, scheduler evidence and a fresh binding check. Operator,
  reason, evidence and confirmation are recorded in the job, terminal payload
  and audit log. A terminal scheduler observation records the observed outcome
  (`scheduler_completed`, `scheduler_failed`, `scheduler_timeout`, ...) while
  operator-confirmed absence without observation records
  `scheduler_absent_confirmed`; `scheduler_absent` is observation-only and
  `confirmed_absent` records the operator confirmation separately.

### 5.3.2 Headless private jobs and target-scoped workspace

A headless job uses the normal managed private submission path and stops
before the SSH/relay endpoint. The gateway skips endpoint publication, attach
and detach for schema-5 records with `run_mode = "headless"`. Job state
follows the scheduler from `pending` to `starting` and then `terminal`; only
`computeMCP_job_wait` is meaningful for completion, and job exec, PTY, files
and detach return `headless_no_endpoint`. The job result is written to
`<storage-root>/<target>/state/jobs/<job_id>/result.json` with `exit_code`,
`state`, `job_id`, `slurm_job_id` and `finished_at`. Operators keep the normal
quota, pool and cancellation rules. Apptainer fakeroot headless jobs still
acquire the persistent writable-sandbox lock shared with interactive jobs for
the same client and environment, waiting with a bounded interruptible deadline
(`SLURM_JOB_END_TIME` minus margin and/or
`COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS`, default 3600 s, maximum 86400 s;
empty/0 uses the default and unparseable Slurm end time is ignored) so
concurrent managed submissions serialize while they contend on the same
compute node instead of failing fast (deadline expiry exits 75). The lock is an
OS `flock` on `<WRITABLE_SANDBOX>.lock`; its exclusion holds per compute node
and same-key writers on different nodes are not excluded where `flock` does
not coordinate nodes (measured on rosi GPFS: three same-key pairs ran
concurrently). The setting is allowlisted/validated in managed settings and
emitted by `write_settings`. Login prepare for every managed Apptainer fakeroot
job defers writable/home configuration to the compute node via the per-job
`writable-deferred` marker. Docker and Podman runs (interactive and headless)
have no persistent Apptainer writable sandbox, skip that lock, and may run
concurrently. Clean root mode is lock-free at start: it uses disposable tmpfs
writes, has no persistent writable sandbox, takes no writable-sandbox lock, and
derived clean starts also take no generation lock, so concurrent jobs run in
parallel. Operator clean uses an approved `clean-image`/`image-digest` pair;
derived clean leaves both keys absent and snapshots the same environment's
fakeroot shared sandbox or template. Configure verifies the source stamp or
template manifest; start verifies only its own derived manifest
(`clean_source = "derived"`, `derived_source_revision`, source identity
`derived-sandbox`, `sif_digest`), requires the shared-sandbox stamp to match
and never builds. Settings emit `COMPUTEMCP_CLEAN_SOURCE` and
`COMPUTEMCP_DERIVED_SOURCE_REVISION`; helper capability `derived_clean_v1`
gates derived clean (the gateway fails closed before dispatch with 409
`unsupported_capability` when the deployed helper manifest lacks it). A shared-sandbox writer stamp bump rebuilds on the next
clean configure or prepare while existing clean jobs keep their SIF, and every
derived rebuild generates a fresh in-SIF Dropbear key at
`/etc/dropbear/dropbear_ed25519_host_key`. Example:

```toml
[targets.rosi.queues.gpu-v100.environments.benchmark]
architecture = "x86_64"
container_user = "runner"
root_mode = "clean"
# Operator mode (may name a different image than fakeroot):
# clean-image = "/scratch/operator/prepared/benchmark.sif"
# image-digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
# Derived mode: omit clean-image and image-digest and omit host_key_sha256;
# image and build-location are inherited from the container or target.
gpus-per-node = 4
walltime = "06:00:00"
```

Preview/usage report additive `writable_concurrency` (1 for Apptainer fakeroot,
null for clean, non-Apptainer and `prepared_sandbox` readers) and active/queued
writer counts without changing max-jobs admission.

A private Apptainer fakeroot job with `prepared_sandbox: true` is a reader: it
starts the existing persistent writable sandbox read-only with `--fakeroot
--containall --writable-tmpfs` and no `--writable`, writes the root filesystem
into a per-job tmpfs upper layer discarded at job exit (`/run` and `/tmp` are
per-job binds), never builds, configures or mutates the sandbox, takes no
sandbox `flock`, skips data-destination cleanup and preparation, reports
`writable_concurrency: null` and `queue_behavior: parallel`, is excluded from
`active_writers`/`queued_writers`, and still occupies one private job slot.
Put durable results on an approved `rw` data mount, the workspace or
`$HOST_HOME`. The overlay is verified fail-closed inside the container: `/` in
`/proc/self/mountinfo` must have a fstype containing `overlay` (kernel overlay
or `fuse-overlayfs`) and a rootfs probe file must create and unlink; otherwise
the job exits 1 with `prepared_sandbox requires a writable tmpfs overlay:
<detail>` (Apptainer silently disables `--writable-tmpfs` on GPFS/Lustre/PanFS/
DPC lowers, and GPFS needs `fuse-overlayfs` on the compute-node `PATH`). The
tmpfs upper layer is bounded by Apptainer's `sessiondir max size` default of
64 MiB, so larger rootfs writes fail with `No space left on device`. Gateway
admission is the authoritative cross-node guard: a reader is refused with 409
`sandbox_busy` while any non-terminal writer shares its sandbox key (target,
kind, principal or `None`, queue, environment, generation), and a writer is
refused with the same code while any non-terminal reader shares it; readers
may overlap each other. Shared-storage markers `<WRITABLE_SANDBOX>.writer`
(0600, `O_CREAT|O_EXCL|O_NOFOLLOW`) and
`<WRITABLE_SANDBOX>.readers/<JOB_ID>` (0600 under a `0700` directory) fail
fast with exit 75 and fail closed on stale entries; a leftover `.writer` is
removed only by an operator, and a leftover reader marker is pruned by the
next writer only when the job state directory carries non-empty terminal
evidence in `terminal.json` (a regular non-symlink JSON file whose `job_id`
matches and records terminal state). Direct reader starts or markers without a
managed job identity exit 2; marker release follows container stop and cleanup,
and a failed stop keeps the marker.

The additive request fields are available on private managed
`computeMCP_job_preview`, `computeMCP_job_start` and HTTP `/preview`/`/sbatch`:

- `run_mode`: `"interactive"` (the default) or `"headless"`.
- `prepared_sandbox`: boolean, private Apptainer fakeroot jobs only (CLI
  `--prepared-sandbox` on `target-sbatch`). Starts a lock-free read-only reader
  off the existing persistent writable sandbox (see above). Shared jobs reject
  `prepared_sandbox`: the private-only MCP request models reject it locally,
  and HTTP `/shared` and shared preview return 400 `invalid_request`
  (`prepared_sandbox is only permitted for private jobs`). A non-boolean value
  fails local MCP validation (`StrictBool`) and returns 400 `invalid_request`
  (`prepared_sandbox must be a boolean`) on HTTP and CLI; `root_mode = "clean"`
  and non-Apptainer runtimes reject it with 422 `plan_invalid`
  (`prepared_sandbox requires Apptainer fakeroot root mode`); admission
  conflicts return 409 `sandbox_busy`. Preview and the job record echo
  `prepared_sandbox: true` only when set; a reader preview reports
  `writable_concurrency: null` and `queue_behavior: parallel` and needs bundle
  manifest capability `prepared_sandbox_v1`.
- `command`: a string (run as `/bin/bash --noprofile --norc -c`) or a non-empty
  argv list whose entries are non-empty. The executable path is resolved inside
  the image or the mounted workspace/home. There is no command registry and no
  TOML change. The canonical base64 run payload is bounded to 16 KiB.
- `env`: optional string map applied only to the command (limits: at most 64
  entries, 2048 characters per value, 8192 characters total). Keys starting with
  `COMPUTEMCP_`, keys `BASH_ENV`, `ENV`, `BASHOPTS`, `SHELLOPTS`,
  `IFS`, `CDPATH`, `GLOBIGNORE`, `PS4`, `PROMPT_COMMAND`, `LD_PRELOAD` and
  `LD_AUDIT`, and NUL/CR values are rejected; `LD_LIBRARY_PATH` remains
  allowed for staged shared libraries. `PATH` is allowed only as a
  colon-separated list of absolute normalized directories (empty, relative,
  `.`/`..`, duplicate-slash and trailing-slash entries are rejected); module
  entries are prepended ahead of existing GPU tool bin directories
  (`/usr/local/cuda/bin`, `/usr/local/cuda-*/bin`, `/usr/local/nvidia/bin`,
  `/opt/rocm/bin`, oneAPI bin dirs or `$ONEAPI_ROOT`), the base container
  `PATH` and fixed system directories so shell and wrapper tools stay
  reachable. Apptainer preserves image ENV `PATH`; Docker/Podman `docker_run`
  forces the fixed system `PATH=/usr/local/sbin:...`, so the Docker/Podman
  headless wrapper's base `PATH` is that fixed PATH rather than arbitrary
  image ENV `PATH` entries. Module/MPI variables such as `LIBRARY_PATH`,
  `CPATH`, `CMAKE_PREFIX_PATH`, `PKG_CONFIG_PATH`, `MANPATH`, `MODULEPATH`,
  `OMPI_*`, `PMI_*` and `SLURM_*` are accepted, so host module-system setup
  (including MPI) can be passed explicitly without copying the whole host
  environment. `ONEAPI_ROOT` must be an absolute normalized path (no
  `.`/`..`, `//`, trailing slash, colon or control characters) and launchers
  ignore non-normalized values. Host module trees themselves are not
  auto-bound; module-derived binaries/libraries must already be in the image,
  workspace or selected data mounts (there is no arbitrary host bind).
  Docker/Podman headless runs stage the remaining variables, strip forbidden
  loader/fakeroot keys, and apply them only after dropping to the container
  user; their clean `env -i` exec rebuilds `LD_LIBRARY_PATH` and `PATH` with
  the same explicit-entry, existing GPU directory and base merge order, and
  preserves an explicit job `ONEAPI_ROOT` over or a container base
  `ONEAPI_ROOT` into the child environment. Apptainer fakeroot and clean
  headless runs execute as UID 0 inside the fakeroot user namespace and always
  pass `--cleanenv`; the data-mount verifier runs first in the clean container
  environment, then the saved command environment is applied only for the user
  process through a fixed POSIX `/bin/sh` launcher, stripping any
  Apptainer-injected `LD_PRELOAD`, `LD_AUDIT`, `FAKEROOT*` (including `FAKEROOTFUID`, `FAKEROOTFGID`, `FAKEROOTSUID`, `FAKEROOTSGID`), `FAKED_MODE` and stale
  sudo-fakeroot marker variables. Policy separately rejects `LD_PRELOAD`,
  `LD_AUDIT`, `COMPUTEMCP_*` and shell-init keys from user `env` maps, while
  launchers strip the loader keys defensively and strip container/fakeroot
  keys (`FAKEROOT*`, `FAKED_MODE`, `COMPUTEMCP_SUDO_FAKEROOT_ACTIVE`).
  Because `--cleanenv` clears the invoking
  host environment (image/definition environment is preserved) including host
  `LD_LIBRARY_PATH`, the launcher rebuilds it at exec time by merging explicit
  job entries first, then existing container GPU runtime directories
  (`/.singularity.d/libs`, NVIDIA `/usr/local/nvidia/lib*` and
  `/usr/local/cuda/lib64`, AMD `/opt/rocm/lib*`, Intel oneAPI directories under
  `/opt/intel/oneapi` or `$ONEAPI_ROOT`) and finally the preserved base value,
  dropping empty/relative entries and deduplicating; `PATH` is merged the same
  way with existing vendor bin directories before the base and fixed system
  directories. Host device
  visibility variables `CUDA_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`,
  `ROCR_VISIBLE_DEVICES`, `GPU_DEVICE_ORDINAL`, `ZE_AFFINITY_MASK`,
  `ONEAPI_DEVICE_SELECTOR` and `SYCL_DEVICE_FILTER` are forwarded when set in
  headless runs and Apptainer interactive starts; Docker/Podman interactive
  SSH sessions build their environment from sshd and do not receive these host
  visibility variables; Apptainer exposes NVIDIA via `--nv`, AMD via `--rocm` when
  `/dev/kfd` exists (requires Apptainer 1.1 or newer), and Intel via `/dev/dri`,
  leaving GPU libraries/tools to the image or mounted workspace/data paths;
  writes under the container root persist in the writable sandbox, so use clean
  root mode when disposable container writes are required.  Dropbear starts under a minimal
  `/usr/bin/fakeroot` wrapper for login/setuid/account switching in the
  root-mapped user namespace without subuid mappings; the configured login
  shell and SFTP subsystem wrapper strip fakeroot variables and run clean.
  Normal fakeroot sandboxes install a non-setuid `/usr/local/bin/sudo` shim for
  `sudo apt-get`, `sudo dpkg`, `sudo gpg`, `sudo tee /etc/...` and `sudo chown`
  under a short-lived `/usr/bin/fakeroot` environment without a global
  libfakeroot preload; `sudo -i`/`sudo -s` are rejected, so use the existing
  session or `sudo <command>`.  Normal login/headless background processes are clean, but
  do not background long-lived work inside a `sudo`/fakeroot command: its
  descendants inherit the short-lived fakeroot environment and marker, and a
  nested `sudo` after the outer fakeroot exits may hit a dead `faked` daemon;
  keep the outer sudo command alive until background children finish or start
  background builds from the normal login/headless environment.  Old
  runtime-contract v2 generations with the previous global wrappers fail
  closed and must be rebuilt by removing the stale generation; non-v2 legacy
  sandboxes are upgraded by `configure`.
- `cwd`: optional absolute directory without `..`, `.` or control characters.
  It must be inside the container home, `/computemcp/workspace` or a selected
  data mount destination subtree (component-boundary check; empty/omitted
  data selection does not admit any data path). Data mounts must exist before
  the headless user command executes.
- `workspace`: optional `{scope: "private"|"shared", mode: "ro"|"rw"}`. The
  host directory is fixed by the target, not supplied by the client:
  `<home_base>/<target>/workspaces/agents/<client>` for a private workspace and
  `<home_base>/<target>/workspaces/shared` for a shared workspace (or the
  equivalent under `<storage-root>-homes/<target>`). It is mounted at
  `/computemcp/workspace`; fakeroot sandboxes, derived clean SIFs and derived
  Docker images create that directory, and operator clean root images must
  already contain it. A shared workspace requires the target's existing
  shared-use grant; shared jobs always mount the shared workspace read-write.
  The path is identical across CPU and GPU queues of the same target, so one
  queue can write a simulation output and another queue can analyse it without
  copying. Existing TOML schema keys and grants are unchanged.

In a managed headless job, a wrapper script uploaded into the mounted workspace
(for example `computeMCP_file_upload(target, local_path="/tmp/run.sh",
remote_path="/computemcp/workspace/run.sh")`) can set `PATH`, export variables
and `cd`; invoke it with
`command=["/bin/bash", "/computemcp/workspace/run.sh"]`. The example requires
the job to use `workspace={"scope": "shared", ...}` plus the shared-use
grant: the upload targets the shared workspace, while a private-scope
headless job mounts `workspaces/agents/<client>` at
`/computemcp/workspace` and cannot see the script. The script is user
content: the gateway validates the request fields (`command`, `env`, `cwd`),
not the script body; the script cannot select mounts or provide central
validation, and `workspace` and `data_handles` stay explicit per job because
mount selection is gateway authorization. No server-side client profile is
needed: a reusable local profile or request fragment kept in your home
directory stays client-side, and validated central defaults in the target
configuration remain optional.

Slurm writes a headless job's stdout and stderr to protected per-job files
`<storage-root>/<target>/state/jobs/<job_id>/slurm-<slurm_job_id>.out` and
`.err`; the same directory holds `result.json` with `exit_code`, `state`,
`job_id`, `slurm_job_id` and `finished_at`. `computeMCP_job_logs` (or
`GET /v1/jobs/{job_id}/logs?stream=both|stdout|stderr`) defaults to at most
32 KiB per selected stream, sanitized for control characters, plus the small
result summary. Missing logs while a job is pending report `available: false`
with a safe `code`; an owner-requested rejected-before-dispatch job additionally
includes its bounded sanitized `failure_diagnostics` on the `job_not_started`
envelope. A foreign, admin non-owner or unknown job id returns the same
not-found answer. Start-time Slurm rejection messages still appear in the
submission error diagnostics; logs are bounded and owner-scoped.

Headless log reads (legacy tail and paging) are owner-only with no
administrator bypass. An `admin = true` client requesting another owner's
headless job receives the same 404 `not_found` as a foreign or unknown job id.
Non-headless logs keep their existing authorization behavior, including the
administrator non-headless 400 path.

Headless submission and shared-job workspace mounting are gated on helper
manifest capabilities `headless_jobs_v1` and `target_workspace_v1`. The helper validates the payload
and workspace path before writing protected settings; `computemcp-provision.sh`
creates the expected leaf directory with mode `0700`; and
`computemcp-job.sh` executes the container `run` action and records the exit
code. Symlink, traversal and overlap checks reject a workspace that crosses
state, deploy, environment, image or home trees. The workspace exposes shared
data only inside the container namespace; it does not grant host access.

#### Artifact and full-log retrieval for completed headless jobs

Completed headless jobs have no SSH or container endpoint, but they can expose
recorded workspace files, one recorded data-handle directory and complete
stdout/stderr without allocating a second job, opening an endpoint, starting a
container, activating data or mutating job state. Retrieval reads current file
bytes over the existing authenticated target route and typed `OBSERVE` helper
operation; it accepts only the job's recorded mounts and relative paths, never
host paths, and every call is a read-only operation.

MCP surface (HTTP routes in section 7.3). Existing `computeMCP_file_*` tools
remain endpoint-scoped and still return `headless_no_endpoint` for a headless
job; retrieval uses only the dedicated tools and routes below:

- `computeMCP_job_artifacts(job_id, mount, path="", recursive=false,
  cursor=null, limit=50)` lists directories and regular files under the
  recorded workspace or one recorded data handle. `mount` is `workspace` or
  the exact recorded handle matching `data_[A-Za-z0-9_-]{16,64}`, never a raw
  path or destination alias. `path` is relative POSIX text, empty only for the
  mount root. Entries
  contain relative `path`, `type` (`file` or `directory`) and `size` (`null`
  for directories); symlinks and special files are skipped, never followed.
  `limit` is 1..100 (default 50), the cursor is opaque canonical base64url
  (no padding) of canonical JSON with at most 4096 characters, and non-canonical
  or malformed cursors return 400 `invalid_cursor`. Entries are sorted
  globally by full relative POSIX path string for both flat and recursive
  listings, so resumption with a cursor is stable across sibling
  directories. A page cut by `limit` returns `next_cursor` with
  `truncated=false` and `complete=false`; the bounded scan cap (5000 examined
  entries including skipped symlinks and special files) or recursion depth cap
  (8) returns the gathered entries with
  `truncated=true`, `complete=false`, `next_cursor=null`; `complete` is true
  only when `next_cursor` is null and not truncated. The response carries
  `job_id`, `target`, `run_mode="headless"`, `mount`, `path`, `recursive`,
  `entries`, `next_cursor`, `truncated`, `complete` and guarded `result`.
- `computeMCP_job_artifact_download(job_id, mount, path, local_path)`
  downloads the exact current bytes of one recorded workspace or data-handle
  file to a local Terok path atomically. `path` must be a non-empty relative
  file path. The handler refuses a symlink or directory destination, creates
  missing parent directories, writes to a same-directory temporary file
  created exclusively, hashes the exact bytes, preserves the existing file
  mode when replacing, and atomically replaces the destination only after the
  full verified page loop succeeds. Any failure removes the temporary file
  and leaves the destination untouched; zero-byte files create an empty file.
  The response carries `job_id`, `target`, `mount`, `path`, `local_path`,
  `size`, `bytes_written`, cumulative `sha256`, `complete=true`,
  `truncated=false`, `pages` and guarded `result`.
- The internal read route `GET /v1/jobs/{job_id}/artifacts/read` serves bounded
  exact-byte pages to the download loop. Query `mount`, non-empty relative
  `path`, optional `offset` (default 0, at least 0), optional `limit` (1..65536,
  default 65536) and optional `version` (64 lowercase hex). A page response
  carries `size`, `offset`, `next_offset`, `eof`, `complete`, `truncated`,
  `bytes_read`, lowercase hex `sha256` of the raw page, strict base64
  `data_base64`, opaque 64-hex `artifact_version` and guarded `result`.
  `offset == size` and `offset > size` return an empty EOF page with
  `next_offset=size`; negative or non-integer offsets are rejected at the
  boundary. The download loop passes the previous page's `artifact_version` as
  `version` on the next request and requires constant size, contiguous offsets,
  matching page checksum, a stable version, progress unless EOF and the final
  total size; a version, size or content change between pages or during a page
  returns 409 `artifact_changed` and publishes no partial file. There is no MCP
  page-read tool; large exact-byte downloads stay out of the MCP JSON response,
  matching `computeMCP_file_download`.
- `computeMCP_job_logs(job_id, stream="both", offset=null, limit=null)` keeps
  the legacy 32 KiB tail byte-compatible when both `offset` and `limit` are
  omitted. Supplying `offset` switches to raw log-file byte-offset paging;
  `limit` defaults to 32768 and accepts 4..32768, and `limit` without `offset`
  returns 400 `invalid_request`. Paging adds `paging=true`, `offset` and
  `limit` and returns per selected stream: sanitized page text, `present`,
  `offset`, `next_offset`, `size`, `eof`, `complete`, `truncated` and guarded
  `result`. `stream="stdout"` or `"stderr"` removes the other stream's fields
  exactly like legacy; `stream="both"` returns both streams at the same
  requested offset and callers must continue each stream independently with
  its own offsets and size. An absent log file reports `present=false`, empty
  text, `size=null`, `next_offset=offset`, `eof=true`, `complete=true`,
  `truncated=false`. A page returns at most `limit` raw bytes except that a
  valid bounded ANSI CSI sequence (at most 1024 bytes) starting at the page
  offset may complete within `limit + 1024` raw bytes; callers always continue
  with the returned `next_offset`. Non-EOF pages cut only at a valid UTF-8
  scalar boundary or before a bounded CSI sequence; EOF pages sanitize all
  remaining bytes. Sanitization is deterministic per byte and shared with the
  legacy tail: controls map to spaces except newline/tab, invalid UTF-8 bytes
  map to `U+FFFD` one byte at a time, ANSI CSI sequences up to 1024 bytes are
  stripped and longer or incomplete sequences stay literal. Concatenating
  pages from offset 0 by following `next_offset` equals the full sanitized log.
  Logs have no checksum because sanitization transforms raw bytes; artifacts
  return `sha256`. Result metadata is guarded on every page: a missing,
  unreadable, symlinked or malformed `result.json`, or one whose `job_id` or
  `slurm_job_id` disagrees with the record, becomes `result=null` and never
  fails the page. Legacy log output, codes, truncation booleans, parser
  compatibility and result handling are otherwise unchanged.

Current-bytes semantics, route prerequisite and retention:

- Workspace and data files are read from the live recorded storage at request
  time. Mutations after job completion are visible on the next request: added
  or removed files change listings, and changed content yields new bytes and
  new `sha256`. There is no completion snapshot, no gateway copy, no TTL and no
  gateway-managed artifact retention or cleanup. Changing a file during a page
  or between download pages returns `artifact_changed` instead of mixed bytes.
  Change detection compares dev/inode/size/mtime_ns/ctime_ns around each read;
  a same-size in-place write on a filesystem whose timestamps stay unchanged
  within a coarse timestamp tick can go undetected until metadata changes.
  Sites own cleanup of cluster job state, workspaces and data directories;
  retrieval never deletes workspace, data files or job state. An owned
  terminal record whose cluster state, settings or data plan is missing returns
  `job_expired`; other unavailable or unsafe states return `job_unavailable`.
- Both artifact routes and log paging require the target's authenticated route
  to be live before helper dispatch. A closed or disconnected route returns
  503 `job_unavailable` (`target-open` with `--2fa` when required reopens it);
  legacy log tail keeps its existing capability-fallback behavior. Missing
  deployed helper capability `job_artifacts_v1` returns 409
  `unsupported_capability`; an unavailable helper, timeout, truncated output,
  malformed page or transport failure returns 503 `job_unavailable` before
  dispatch or an HTTP 200 `available=false` envelope for post-dispatch legacy
  and paging log failures per section 7.3. Retrieval never allocates an extra
  job or scheduler allocation; the job, scheduler id, record and mounts stay
  unchanged.

Authorization, mounts, path confinement and grants:

- Artifact requests accept owner-private managed terminal headless records
  only. Unknown, foreign, hidden or administrator non-owner headless job ids
  return 404 `not_found`; shared, non-headless or non-private records return
  400 `invalid_request`; incomplete managed bindings return 409
  `incomplete_binding`; owned non-terminal records return 409
  `job_not_started`. The owner must still have current target access. Headless
  log reads in both modes enforce the same owner-only 404 rule with no
  administrator bypass.
- Workspace access requires the recorded `workspace_scope` and
  `workspace_mode`, the recorded `workspace_dir` matching the target layout and
  a deployed `target_workspace_v1`; missing or unrecorded selections return 409
  `mount_not_selected` for artifact workspace requests, while a layout mismatch
  or unavailable root returns 503 `job_unavailable`. Paged log retrieval
  applies the same recorded workspace layout check when the record has a
  workspace selection and accepts a log record with no workspace selection. A
  shared workspace scope additionally requires current shared-use authorization
  before helper dispatch and again after the helper result; absent or revoked
  authorization returns 403 `data_access_denied` and discards any helper
  result. Private workspace scope has no shared-use check.
- Data-handle access requires the exact handle in the record's recorded
  `data_handles`/`data_mounts`; an unrecorded handle returns 409
  `mount_not_selected`. The gateway requires a valid `sha256:<64hex>`
  `record.data_plan_digest` when data handles are recorded (otherwise 503
  `job_unavailable`), reconstructs the frozen plan and rechecks current grants
  both before helper dispatch and after the helper result. Paged log retrieval
  rechecks all recorded data handles this way even though logs do not select a
  single mount. Current grant or source failures map to `data_grant_revoked`
  409, `data_not_found` 404, `data_access_denied` 403, `data_source_changed`
  422 and `shared_data_access_conflict` 409 (unknown failures map to
  `data_access_denied`), and discard helper bytes. The helper derives allowed
  roots only from protected frozen settings and the persisted `data-plan.json`,
  requires the plan digest to match the expected digest sent by the gateway and
  rejects missing, malformed or mismatched plans.
- Paths are confined to the derived root with component-by-component
  descriptor-relative traversal and no symlink following at the root, any
  intermediate component or the final entry. The root and every directory open
  use `O_DIRECTORY|O_NOFOLLOW` with device/inode verification; final reads use
  `O_RDONLY|O_NOFOLLOW|O_NONBLOCK` so FIFO or device swaps cannot block, and a
  regular-file device/inode/size/mtime/ctime identity token is computed before
  and after the read. Requested paths reject absolute paths, `.`/`..`
  components, duplicate or trailing slashes, backslashes, NUL/control/Cc/Cf
  characters, non-UTF-8/surrogate text, components over 255 bytes and paths
  over 1024 UTF-8 bytes; static errors never echo submitted paths. A root
  overlapping protected state, storage, environment, image, writable, host
  home or bundle paths, or root `/`, is rejected. Symlinks return 400
  `symlink_rejected`, traversal or existing wrong types return 400
  `invalid_request`, and missing components (intermediate directory or final
  entry) return 404 `artifact_not_found`.
- Retrieval writes nothing: no workspace or data writes even when the recorded
  mount is `rw`, no chmod, rename, unlink, remount, data activation, container
  start, job submission, cancellation or job-record mutation. Audit records
  use operations `job_artifacts` and `job_artifact_read` (logs keep
  `job_logs`) and carry principal, target, job id, code/status and correlation
  id without relative artifact paths, file bytes, host paths or raw helper
  output.

Safe code and status contract:

| Condition | Artifact routes | Log paging (`offset` supplied) | Legacy log tail |
|---|---|---|---|
| Invalid params or `limit` without `offset` | 400 `invalid_request` | 400 `invalid_request` | 400 `invalid_request` |
| Unknown/foreign job or admin non-owner headless | 404 `not_found` | 404 `not_found` | 404 `not_found` (owner-only headless) |
| Non-headless/shared/non-private; non-headless admin | 400 `invalid_request` | 400 `invalid_request` | 400 `invalid_request` (existing) |
| Incomplete binding / missing target | 409 `incomplete_binding` / 404 `not_found` | HTTP 200 `available=false` same codes | HTTP 200 `available=false` existing codes |
| Owned non-terminal artifact request; pending/no slurm id logs | 409 `job_not_started` | HTTP 200 `available=false, code="job_not_started"` | HTTP 200 `available=false, code="job_not_started"` |
| Terminal owned record missing cluster state/settings/plan | 409 `job_expired` | HTTP 200 `available=false, code="job_expired"` (non-terminal `logs_unavailable`) | existing helper code mapping |
| Unreadable/unsafe helper state, settings, plan or mount root; corrupt persisted data plan in record | 503 `job_unavailable` or 503 `state_corrupt` (corrupt persisted data plan in record) | 503 `state_corrupt` (corrupt persisted data plan in record) or 503 `job_unavailable` (missing/invalid recorded digest); helper state/settings/plan/mount-root failures return HTTP 200 `available=false` mapped code | existing helper code mapping |
| Route closed or helper unavailable pre-dispatch | 503 `job_unavailable` | 503 structured `job_unavailable` | existing capability fallback |
| Missing required deployed capability, or old helper `unknown_field`/`unsupported_operation` | 409 `unsupported_capability` | 409 structured `unsupported_capability` pre-dispatch; HTTP 200 `code="unsupported_capability"` post-dispatch | existing codes; legacy tail requires no `job_artifacts_v1` |
| Helper transport failure, timeout, truncated or malformed output/parser post-dispatch | 503 `job_unavailable` | HTTP 200 `available=false, code="job_unavailable"` | existing `logs_unavailable` / `malformed_logs_response` |
| Unrecorded/malformed workspace or handle | 409 `mount_not_selected` | n/a for request handles (no mount selection; absent workspace selection is valid); malformed recorded workspace returns 409 `mount_not_selected` or 503 `job_unavailable`, layout mismatch returns 503 `job_unavailable` | n/a |
| Shared workspace shared-use absent/revoked | 403 `data_access_denied` | 403 `data_access_denied` (when workspace scope is shared) | n/a |
| Data grant/source revoked, missing, changed or denied | 409 `data_grant_revoked` / 404 `data_not_found` / 422 `data_source_changed` / 403 `data_access_denied` / 409 `shared_data_access_conflict` | same mapping for all recorded data handles | existing |
| Path traversal, absolute, control or wrong type | 400 `invalid_request` | n/a | n/a |
| Symlink root/component/final | 400 `symlink_rejected` | n/a | n/a |
| Missing artifact file or intermediate directory | 404 `artifact_not_found` | n/a | n/a |
| Mid-read mutation or page version mismatch | 409 `artifact_changed` | n/a | n/a |
| Non-canonical or malformed cursor | 400 `invalid_cursor` | n/a | n/a |
| List scan/depth cap | HTTP 200 `truncated=true, complete=false, next_cursor=null` | n/a | n/a |
| Offset at or beyond size | HTTP 200 empty EOF page (`next_offset=size`) | HTTP 200 empty EOF page | n/a |
| Logs not created | n/a | HTTP 200 `available=false, code="logs_not_created"` (unless result present) | HTTP 200 `available=false, code="logs_not_created"` |

Capability compatibility and deploy order:

- Retrieval is an additive capability flag `job_artifacts_v1` on the shipped
  bundle manifest (helper protocol 1, mux protocol 3; the existing `OBSERVE`
  operation accepts additive request fields and returns new artifact
  list/read and log-paging records). The manifest `bundle_revision` is 8
  (revision 3 added `job_artifacts_v1`, revision 4 added
  `data_source_create_v1`, revision 5 added `placement_overrides_v1` and
  renderer `computemcp-slurm-renderer-v3`, revision 6 added the closed `nodes`
  inspection kind and parser `nodes-delimited-v1`, revision 7 added the
  explicit `sacct` node-failure accounting fields and `sacct-delimited-v4`,
  and revision 8 adds `test_only_placement_verify_v1` with helper TEST_ONLY
  srun-placement verification);
  the helper advertises
  `job_artifacts_v1`, `data_source_create_v1`, `placement_overrides_v1` and
  `test_only_placement_verify_v1` in `--capabilities`. Artifact list/read
  responses use
  `computemcp-slurm-artifact-list-v1` and
  `computemcp-slurm-artifact-read-v1`; paged logs keep
  `computemcp-slurm-logs-v1`. These response parser checks are separate from
  the manifest `parser_versions` mapping.
- Upgrade the gateway first, then deploy the bundle. An old gateway rejects
  the unknown `test_only_placement_verify_v1` manifest key fail-closed and
  reports the helper unavailable; never rely on it ignoring the key. Revision
  4 added
  capability `data_source_create_v1` and typed operation `DATA_CREATE_SOURCE`
  (remote cost 0) for pending-request approval of a missing source; revision 5
  added `placement_overrides_v1` and renderer `computemcp-slurm-renderer-v3`,
  revision 6 added the closed `nodes` inspection kind and parser
  `nodes-delimited-v1`, revision 7 added the explicit `sacct` node-failure
  accounting fields and `sacct-delimited-v4`, and revision 8 adds
  `test_only_placement_verify_v1` with helper TEST_ONLY srun-placement
  verification;
  an old gateway rejects the unknown `test_only_placement_verify_v1` manifest
  key fail-closed, while a new gateway reading an old deployed manifest rejects
  typed operations through the parser v8 and `inspect_kinds` contract mismatch,
  treats
  `data_source_create_v1` as false and fails approval of a missing path closed
  with `data_capability_missing` or an unsupported capability error without
  affecting existing probe, grant or runtime behavior. A new gateway reading
  an old deployed manifest treats `job_artifacts_v1` as false and rejects
  artifacts and paged logs with 409 `unsupported_capability` while legacy logs,
  `OBSERVE` and `SUBMIT` remain functional. An old helper that receives the
  additive fields rejects them with `unknown_field`; the gateway maps that to
  409 `unsupported_capability` for artifacts and paged logs (HTTP 200 envelope
  `code="unsupported_capability"` for paged logs post-dispatch). There is no
  silent fallback and no auto-redeploy bypass; the bundle content digest
  triggers redeploy of the changed bundle on the next connect. Deployed
  revision 2 remains readable: `bundle_revision` 8 signals the capability
  additions (including `placement_overrides_v1`, the explicit `sacct`
  accounting fields, renderer v3 and `sacct-delimited-v4`) and has no
  functional equality gate.

Retrieval response and helper bounds stay below the existing limits: helper
request 65536 bytes and response 256 KiB; gateway response 262144 bytes with
`ensure_ascii=False` (an unexpected overflow maps to `response_too_large` 503);
artifact page bytes 1..65536; artifact list page 1..100 default 50; scan cap
5000 examined entries including skipped entries and depth cap 8; relative path
at most 1024 UTF-8 bytes and each
component at most 255 bytes; canonical cursor at most 4096 characters; log page
4..32768 default 32768 with at most 1024 extra raw bytes only to complete a
bounded CSI sequence starting at the page offset; log page text at most 65536
characters. Artifact and log-paging `OBSERVE` requests cost 1 remote operation
like other `OBSERVE` calls.

### 5.4 Diagnose an owned job

```sh
computeMCP-gatewayctl job-diagnose job-example
```

```python
computeMCP_job_diagnose(job_id="job-example")
```

The result reports projected state, raw sanitized reason code, optional
`estimated_start`, observation time, `unavailable`/`stale` flags and a safe
suggestion. It never cancels or resubmits, and it never starts a diagnostic
job. An owned job or any job visible to an authorized operator/admin with
target access can be diagnosed; a foreign or revoked-owner job id and an
unknown job id return the identical not-found error to unauthorized callers. Missing estimates stay null. If the job disappeared from `squeue`, the
trusted registry state is reported with a review suggestion, never guessed
success.

### 5.5 Operator export and installer

Agent-facing drafts are redacted and may be incomplete. Full operator export
is a local operator command and never an MCP tool:

```sh
computeMCP-gatewayctl --config /etc/computemcp/config.toml draft-export \
  draft-aaaaaaaaaaaaaaaaaaaaaaaa --revision 1 --owner alpaka \
  --state-dir /var/lib/computemcp/state --output-dir ./rosi-long-artifacts
```

The command writes `rosi-long.toml` (the candidate target fragment),
`acl-patch.toml`, `report.txt`, an optional
`queue-profile-alternative.toml`, and `configure-rosi-long.sh` (when the
artifact is complete and non-redacted) under the output directory with mode
0600 (installer script 0700), refusing symlinks and overwrites. Artifact names
are validated against path traversal. Each new output is created with
no-replace `O_EXCL` semantics and fsynced (no staging or overwrite option); an
existing file, symlink or missing output directory fails with
`conflict`/`invalid_request` before writing. The command prints JSON with `artifacts`
and `written_files`; the fragment argument for the installer is that exported
file path (for example `./rosi-long-artifacts/rosi-long.toml`), not a
`systems/` path (the installer itself writes `systems/<target>.toml` by
default).

Installer preview and apply are local, offline commands. Preview is read-only:
it stages and validates the merged include graph in a temporary directory using
the real loader, checks target/include collisions, path safety and
file/directory permission bits (no group/world-writable bits, directory owned
by the configuration owner or root), symlink rejection, and UID/GID ownership,
and shows a diff. The configuration root directory and existing include
directories must be owned by the config owner or root and must not be
group/world-writable; the configuration file itself must not be
group/world-writable. For a non-root caller the configuration file must be
owned by the current user; an existing destination fragment must be owned by
the config owner. The installer preserves the config owner
UID/GID: new fragments, backups and any replacement root file are written with
the config owner's UID/GID (fchown attempts fail closed if ownership cannot be
matched; backup/fragment owner mismatches are rejected). Run it as the gateway
account so ownership checks pass. It prints `fragment_digest` (SHA-256 of the
exact fragment file text), `config_revision_before` (the current root config
policy revision, `policy_snapshot.revision`) and `config_revision_after`; pass
`config_revision_before` as `--expected-revision` and `fragment_digest` as
`--expected-digest` (preview) or `--confirm-digest` (apply). Draft export/validation rechecks the current source target configuration and
fails 409 `stale_policy` when it changed; the fragment's embedded source
binding (`# draft source target:` and `# draft source revision:`) is rechecked
by installer preview/apply, which fail 409 `stale_revision` on a changed
source. Apply is a separate explicit action
that requires the expected root config policy revision (non-empty), the exact
fragment digest and (in the staged script) `COMPUTEMCP_INSTALL_CONFIRM=<fragment_digest>`.
Apply acquires the shared persistent `<config>.lock` (the same lock used by
other config writers and enrollment/token/pin/draft paths; busy returns
`lock_busy`), rechecks revisions and digests, backs up, atomically installs the
fragment and updates the root include with a TOML-aware rewrite (preserving
comments/quoting and multiline include arrays, verified by reparsing), validates
the full include graph, unwinds failures without overwriting concurrent edits,
and is idempotent on retry. On rollback the staged fragment is removed only
when the configuration no longer references it; if rollback fails or the root
still references the fragment, the fragment and backup copy are retained with
recovery notes for manual cleanup. It never edits the ACL patch, never reloads
the gateway and never starts a job.

```sh
computeMCP-gatewayctl --config /etc/computemcp/config.toml installer-preview \
  --fragment ./rosi-long-artifacts/rosi-long.toml --target rosi-long \
  --expected-revision sha256:example --expected-digest sha256:frag

computeMCP-gatewayctl --config /etc/computemcp/config.toml installer-apply \
  --fragment ./rosi-long-artifacts/rosi-long.toml --target rosi-long \
  --expected-revision sha256:example --confirm-digest sha256:frag
```

Redaction or unresolved placeholders in a fragment are always rejected for
installation. Draft surfaces require physical permissions: an authorized alias
is denied with `operation_denied` and an unknown or ungranted alias returns
not-found, never falling back to the physical target. Draft fragments and
candidate configs never emit preset tables; installer target fragments carrying
top-level `presets` are rejected as `invalid_fragment`, while root and client
preset definition/grant tables and comments in an existing configuration are
preserved byte-safely or rejected for unsupported edits. After apply, the
operator reviews and applies the separate ACL patch and runs
`computeMCP-gatewayctl reload` or `systemctl --user reload compute-mcp-gateway`
explicitly. A generated standalone target does not turn a restricted target
into an unrestricted submission path; add its config v2 pool,
queue/environment and explicit access grants before enabling agents.

### 5.6 Operator-approved data directories and job mounts

Directory grants give managed Slurm containers explicit access to
operator-approved research directories without exposing them automatically or
through raw mount flags. The implementation is scoped to managed Slurm
containers; data requests/selections on non-Slurm, native or legacy
containerless paths fail explicitly. Multi-node allocations still launch the
container/relay on the first allocated node only (per-node mounts are
deferred). A data grant never grants queue, environment, target or compute
resource access, and a resource handle is a selection token, not bearer
authorization.

**Which ID do I need?** Track approval with the request ID (`dreq_…`).
After approval, put the resource handle (`data_…`) in `data_handles` on
both preview and start. Keep the grant ID (`dgrant_…`) for releasing access.
Inside the job, use the approved container path, which can differ from the
path on the host.

Jump to the [operator CLI](#operator-cli), [MCP calls](#mcp-tools-and-job-fields)
or [HTTP routes](#http-routes-and-schemas).

#### Entities, identifiers and durable state

| Entity | ID and states | Key properties |
|---|---|---|
| Request | `dreq_<16..64 url-safe>`; `pending`/`approved`/`denied`/`cancelled` | Immutable authenticated client identity/generation, requested target selector/physical target, native path, requested mode, reason, optional label, timestamps and idempotency key; decision actor/reason/time and effective approved source path, destination path, mode, resource/grant IDs |
| Resource | `data_<16..64 url-safe>` (the job handle); revision | Immutable `(target, native_path, mount_path)` directory reference, label and source validation metadata; reused internally across clients/grant IDs for the same physical directory and destination |
| Grant | `dgrant_<16..64 url-safe>`; `active`/`revoked` | Resource/revision, client and identity generation, mode `ro`/`rw`, grant revision, approval actor/time, optional provenance request, revocation actor/time/reason; `expires_at` is null (no automatic expiry in v1) |
| Mount plan | plan digest `sha256:<64hex>` | Sorted normalized handles (<= 32), ordered specs with handle/grant/native path/mount path/mode/resource revision/grant revision, shared flag and sorted audience, plus sorted unique `audience_grants` evidence (handle, client, grant ID, access, resource/grant revisions). Private digests include full mount specs (grant identity/revision); shared digests use client-independent facts only (handles, each shared mount's handle/native path/mount path/access/resource revision, shared flag, audience), excluding per-client grant IDs/revisions, availability, label and `audience_grants` |

Identifiers are unpredictable fixed-prefix IDs, not path-derived and not
credentials. Requests are immutable apart from decisions; to change a pending
request cancel it and create another. Operator overrides preserve requested
versus effective values. Identical repeat approval/denial/cancel/revoke is
idempotent, a differing decision or competing decision returns conflict with a
single winner, and an approved request remains historical after its linked
grant is revoked (grant state is exposed separately). Approval atomically
publishes resource, grant and request through a recoverable transaction
journal. There is no hard-delete UI or bulk approval/revocation; operator
retention may archive terminal records without altering data.

State lives under `<state-root>/data/` (`requests/`, `resources/`, `grants/`,
`identities.json`, `activation/`, `tx/`, `.lock`, `.cursor_key`) with strict
versioned Pydantic record schemas (`schema_version = 1`), exclusive `flock`
mutations, temp-file + fsync + atomic replacement and corrupt-file
quarantine: corrupt request/resource/grant records are skipped by record scans
and never grant access, while direct loads, identities, activation, the cursor
key and transactions fail closed (`state_corrupt`). Client identities carry
generations (`idg_<hex>`): token rotation for a present client keeps grants;
client removal revokes its grants with a durable tombstone, so recreating the
same name gets a new generation and never resurrects old grants. Grants and
activation evidence survive gateway restart and config reload; reload
re-evaluates current client/target existence and authorization. A client has
at most one unambiguous active grant per resource; modes are never implicitly
unioned. Repeating an identical
proactive grant returns it; an explicit mode change creates an audited grant
revision and does not change mounts frozen into running jobs.

#### Operator CLI

Global flags (including `--client` credentials and `--json`) precede the
subcommand. Root `--client` selects the caller's token; `--for-client` is the
data list filter. Admin rights are required for approval/denial/proactive
grants/cross-client inspection/revoking others; clients may inspect/cancel
their own requests and relinquish their own grants. Pending listings print a
shell-quoted suggested `data-approve ID` command.

```bash
computeMCP-gatewayctl --client operator --json data-requests
computeMCP-gatewayctl data-request dreq_aaaaaaaaaaaaaaaa
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --read-only
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --read-write
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --mount-at /mounts/input
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --path /project/plasma/input
computeMCP-gatewayctl data-request-cancel dreq_aaaaaaaaaaaaaaaa --reason "No longer needed"
computeMCP-gatewayctl data-deny dreq_aaaaaaaaaaaaaaaa --reason "Use the project dataset"
computeMCP-gatewayctl data-revoke dgrant_aaaaaaaaaaaaaaaa --reason "Campaign finished"
computeMCP-gatewayctl data-grant jupiter --for-client picongpu-agent --path /project/plasma/input --read-only --label picongpu-input
computeMCP-gatewayctl data-requests --status approved --target jupiter
computeMCP-gatewayctl data-requests --status all --for-client picongpu-agent
computeMCP-gatewayctl data-requests --status approved --approved-by operator
computeMCP-gatewayctl data-requests --status approved --path-regex '^/project/plasma(/|$)' --client-regex '^picongpu-'
computeMCP-gatewayctl data-grants --target jupiter --for-client picongpu-agent
```

| Command | Flags | Behavior |
|---|---|---|
| `data-requests` | `--status` (`pending` default, `approved`, `denied`, `cancelled`, `all`), `--target`, `--for-client` xor `--client-regex`, `--path` xor `--path-regex`, `--approved-by`, `--cursor`, `--limit` 1..200 (default 50) | Calls `GET /v1/data/requests`; admin sees all, non-admin only own. Exact/regex variants of the same field are mutually exclusive; different filters AND; regex is case-sensitive, bounded <= 256 chars with linear-time/isolated evaluation and <= 50000 scanned records; empty, oversized or uncompilable expressions fail locally with `invalid_regex` (exit 2), while nested quantifiers, backreferences and control characters are rejected by the gateway with HTTP 400 (`invalid_regex`, CLI exit 1). Request path matching checks requested or approved effective path and returns `matched_field` (`requested`/`approved`). Cursor binds principal/filters/sort. |
| `data-request REQUEST_ID` | exact ID | Calls `GET /v1/data/requests/{id}`; shows requested vs effective path/mode, destination, decision and linked grant state. Foreign/unknown -> `data_not_found`. |
| `data-approve REQUEST_ID` | optional `--read-only` xor `--read-write`, `--path`, `--mount-at`, `--label`, `--reason` | Calls `POST /v1/data/requests/{id}/approve`. No mode flag inherits request; explicit `ro`->`rw` elevation is printed and audited. `--path` without `--mount-at` sets destination to corrected source. Source verified on an already-open authorized route or returns `route_required` (no silent 2FA). |
| `data-request-cancel REQUEST_ID` | optional `--reason` | Calls `POST .../cancel`; pending only (caller/admin). Cancelled repeat is idempotent; approved returns `request_state_conflict` instructing grant revocation. |
| `data-deny REQUEST_ID` | optional `--reason` | Calls `POST .../deny` (admin); pending only, identical repeat idempotent, differing decision conflict. |
| `data-revoke GRANT_ID` | optional `--reason` | Calls `POST /v1/data/grants/{id}/revoke` (admin or owner relinquishing); idempotent; prints `affected.queued`, `affected.in_flight` and `affected.running` job lists plus running-job notice and closed shared-session count. |
| `data-grant TARGET` | required `--for-client`, `--path`, exactly one of `--read-only`/`--read-write`; optional `--mount-at`, `--label`, `--reason` | Calls `POST /v1/data/grants` on a physical target or configured preset alias (admin); the alias resolves to its physical target. Proactive provision without a request; mode must be chosen. Identical active grant returns same record; mode change creates audited revision. |
| `data-grants` | `--status` (`active` default, `revoked`, `all`), other filters as `data-requests` | Calls `GET /v1/data/grants`; path filters effective resource `native_path`; admin sees all, non-admin own. |

Mutations take exact IDs (no regex/wildcard/bulk). CLI errors follow existing
structured JSON conventions (local exit 2, gateway exit 1, success 0);
tokens are never printed or embedded in examples. Pending requests print the
suggested approval command; approval completes in one action.

Job submission selection uses repeatable `--data-handle HANDLE` on
`target-sbatch` and `target-shared` (including `--dry-run`):

```bash
computeMCP-gatewayctl --client picongpu-agent --json target-sbatch jupiter --queue gpu --environment picongpu --request-id campaign42-run1 --data-handle data_aaaaaaaaaaaaaaaa --data-handle data_bbbbbbbbbbbbbbbb
computeMCP-gatewayctl target-sbatch jupiter --data-handle data_aaaaaaaaaaaaaaaa --dry-run
computeMCP-gatewayctl target-shared jupiter --data-handle data_cccccccccccccccc --dry-run
```

Handles normalize to sorted unique order, reject duplicates/invalid IDs/lists
over 32 locally, and omitted/empty selects no data mounts. `target-shared`
denies preset aliases and preserves pinned queue/environment rules. The
baseline CLI does not expose every MCP headless/workspace flag; use MCP/HTTP
for headless data mounts. Do not invent mount flags on `target-open`,
`target-connect`, `target-refresh`, `target-draft`, `target-sbatch-test`,
`job_test` or the read-only `computeMCP-slurm` shim; `--set` never accepts
mount overrides.

#### MCP tools and job fields

| Tool | Arguments / behavior |
|---|---|
| `computeMCP_data_request` | `target`, `path`, `access` (`ro`/`rw`, explicit), `reason`, optional `label`, `request_id` (idempotency key 1..128 chars). Returns promptly with pending ID; never blocks, probes the filesystem, opens a route or allocates a job. |
| `computeMCP_data_requests` | optional `target`, `status` (default `pending`; `pending`/`approved`/`denied`/`cancelled`/`all`), `cursor`, `limit` (1..200). Caller's own requests only. |
| `computeMCP_data_request_status` | `request_id`; caller's request with decision and approved resource/grant metadata or denial; foreign/unknown share `data_not_found`. |
| `computeMCP_data_request_cancel` | `request_id`, optional `reason`; pending only; approved returns `request_state_conflict`. |
| `computeMCP_data_list` | `target`, optional exact native `path`, `cursor`, `limit`; active accessible resources only, including native/container paths, granted mode, handle and grant ID. |
| `computeMCP_data_resolve` | `target`, native `path`, `access` (`ro`/`rw`); lookup under approved roots with component boundaries (`/input2` is not under `/input`) and live route probe for availability (`verified_on_route`/`missing`/`stale`). Returns handle, relative suffix, prospective container path and availability, or explicit `ambiguous`/`no_match` choices; `rw` cannot match `ro`. |
| `computeMCP_data_release` | `grant_id`, optional `reason`; relinquish caller's own grant idempotently, returning `grant`, `affected`, `notice` and `closed_shared_sessions` with the same running-job caveat as operator revocation. |

`computeMCP_job_start` and `computeMCP_job_preview` gain
`data_handles: list[str] | None = None` for both `kind="private"`
(interactive/headless) and `kind="shared"`. Omitted, `null` or `[]` normalize
to no selection; wrong types, empty strings, malformed IDs, duplicates and
more than 32 handles are rejected. Valid handles normalize to sorted order for
equality/digests. There is no raw path, mount option or mode override in job
requests. Queue/environment names in examples are placeholders; discover valid
names first. Request/list/resolve work with granted preset aliases by resolving
authorization through selector policy while binding resources to physical
storage internally and projecting only permitted selectors; proactive grant
commands accept a physical target or configured preset alias and bind to the
physical target. Tool responses are structured objects, unknown or foreign IDs
share 404, and new requests never probe the filesystem or open a route.

Example:

```python
computeMCP_data_request(
    target="jupiter", path="/project/plasma/input", access="ro",
    reason="Read PIConGPU density inputs for campaign 42",
    request_id="campaign42-input-request",
)
computeMCP_data_request_status(request_id="dreq_aaaaaaaaaaaaaaaa")
computeMCP_data_list(target="jupiter")
computeMCP_data_resolve(
    target="jupiter", path="/project/plasma/input/density.h5", access="ro"
)
computeMCP_job_preview(
    target="jupiter", kind="private", queue="gpu", environment="picongpu",
    data_handles=["data_aaaaaaaaaaaaaaaa", "data_bbbbbbbbbbbbbbbb"],
)
computeMCP_job_start(
    target="jupiter", kind="private", queue="gpu", environment="picongpu",
    data_handles=["data_aaaaaaaaaaaaaaaa", "data_bbbbbbbbbbbbbbbb"],
    request_id="campaign42-run1",
)
```

Job metadata: preview and job status/list/diagnose/start responses expose a
bounded `data_mounts` list to authorized callers:

```json
{
  "data_handles": ["data_aaaaaaaaaaaaaaaa"],
  "data_mounts": [{
    "handle": "data_aaaaaaaaaaaaaaaa",
    "grant_id": "dgrant_bbbbbbbbbbbbbbbb",
    "native_path": "/project/plasma/input",
    "mount_path": "/project/plasma/input",
    "access": "ro",
    "resource_revision": 1,
    "grant_revision": 1,
    "availability": "unchecked"
  }]
}
```

Availability is `unchecked`, `verified_on_route`, `missing` or `stale`
(resource listings/resolve probe the live route; missing/stale keep the last
successful `verified_at`; resource metadata carries `verified_at`, observed
uid/gid/mode when available, and `auto_created`/`auto_created_at` after
gateway creation) or `verified_at_start`, and is reported separately from grant
state; route visibility is not compute-node proof. Read-only listings/resolve
run a bounded, deduplicated, concurrent probe budget and do not rewrite durable
verification metadata; plan mount availability remains restricted to
`unchecked`/`verified_on_route`/`verified_at_start` while resource responses
also report `missing`/`stale`. Preview is offline and reports availability `unchecked`
without opening a route, contacting the helper or probing filesystem storage;
helper capability and source checks run at submission/startup. Shared preview
and job status/list/diagnose/start metadata expose the caller's own grant IDs
and revisions, never another client's grant identity; operator diagnostic
projections may include full `data_audience`, `data_audience_grants` and
`data_plan_digest` evidence. Requested paths/modes and effective values remain
distinguishable; non-admin request/grant projections show only permitted
selectors/aliases and omit hidden physical targets.

#### HTTP routes and schemas

Under `/v1`, all data routes require an already-authenticated client; there is
no unauthenticated data-request endpoint. Strict closed schemas reject unknown
fields, wrong types and non-finite values; unknown/foreign IDs share the same
404; responses are structured JSON objects.

| Method and route | Scope |
|---|---|
| `POST /v1/data/requests` | Caller creates a request; body `{"target","path","access","reason","label"?,"request_id"?}` |
| `GET /v1/data/requests` | Caller's requests; admin filters all with `status` default `pending`, `target`, `for_client` xor `client_regex`, `path` xor `path_regex`, `approved_by`, `cursor`, `limit` |
| `GET /v1/data/requests/{id}` | Caller/admin request detail |
| `POST /v1/data/requests/{id}/cancel` | Caller/admin pending cancellation (optional `reason`) |
| `POST /v1/data/requests/{id}/approve` | Admin approval (optional `access`, `path`, `mount_at`, `label`, `reason`) |
| `POST /v1/data/requests/{id}/deny` | Admin denial (optional `reason`) |
| `GET /v1/data/resources` | Caller's active accessible resources (`target`, optional exact `path`, `cursor`, `limit`) |
| `POST /v1/data/resolve` | Authorized metadata lookup (`target`, `path`, `access`) |
| `GET /v1/data/grants` | Caller's grants; admin filters all (`status` default `active`, same filters) |
| `POST /v1/data/grants` | Admin proactive grant (`target`, `for_client`/client, `path`, `access`, optional `mount_at`, `label`, `reason`) |
| `POST /v1/data/grants/{id}/revoke` | Admin or grant owner relinquishing (optional `reason`) |

Managed `POST /v1/targets/{target}/preview`, `/sbatch` and `/shared` extend
their closed bodies with `data_handles` and preserve idempotency and resource
admission. Preview is strictly offline: it opens no route, contacts no helper,
probes no filesystem and returns projected mounts with availability
`unchecked`; shared preview projects caller-specific grant IDs and never
another client's grant identity. Helper capability is checked at
submission/startup, not preview. `/shared` never ignores `data_handles`; a
mismatching reuse or unsafe selection is a conflict. A workspace wrapper
script cannot select mounts; `workspace` and `data_handles` stay explicit per
job because mount selection is gateway authorization (see §5.3.2).
`POST /v1/targets/{target}/slurm` (inspection)
and `/sbatch-test` (scheduler TEST_ONLY) do not accept data handles; their
success says nothing about data mounts. Request body examples:

```json
{"target": "jupiter", "path": "/project/plasma/input", "access": "ro", "reason": "Read campaign inputs", "request_id": "campaign42-input"}
```

```json
{"access": "ro", "mount_at": "/mounts/input", "reason": "read-only is enough"}
```

#### Source and destination validation

Sources must be absolute canonical directories (not files) readable and
searchable (`R_OK`/`X_OK`) by the actual remote account, verified through the
fixed typed `DATA_PROBE` helper operation over an existing authenticated route
without shell interpolation. `DATA_PROBE` is read-only; missing-directory
records include `parent_canonical_path`, `parent_exists`,
`parent_is_directory` and `parent_writable` on the route.
ComputeMCP never chmods/chowns a source or grants UNIX permissions the account
lacks. Runtime preflight (job submission/startup) and the data activation gate probe
sources fresh and may create one missing source directory when the active grant
is `rw` and the helper supports `data_source_create_v1`, after the same
canonical-parent and protected-path validation, single-level `mkdir` semantics
and capability checks; creation is audited. Missing `ro` sources, missing
authorization or missing helper capability fail closed; activation denial
drives the managed job to terminal failed with a diagnostic and scheduler
cancellation. Proactive `data-grant`, repeat-approval retries and read-only
`DATA_PROBE` never create or repair a missing source. Admin approval of a
pending data request remains the creation path when no authorized `rw` grant
exists. When the source path being
approved does not exist, approval validates destination/mount selection and
request state before calling `DATA_CREATE_SOURCE`, so deterministic approval
rejection (for example protected mount-at or label/identity/bind conflict)
leaves the target filesystem unchanged; same-request decisions are serialized
in the gateway. Only a path reported missing by `DATA_PROBE` is created:
approval derives the canonical candidate from the existing canonical parent,
pre-validates that candidate against protected paths, creates that single-level
directory on the target over the already-open route as the route account
through typed `DATA_CREATE_SOURCE` with `target_path` and `expected_parent`,
then re-probes and approves normally. An existing directory, including a
symlink resolving to one, follows normal existing-source approval; an existing
file or other non-directory returns `data_source_not_directory`; a dangling
symlink is never created (`data_source_missing`). The helper validates the
request strictly, requires the parent to already exist and be
writable/searchable by the route account, creates the directory under
`expected_parent` using a directory file descriptor, uses `mkdir` mode `0755`
masked by the route account umask, never creates parents recursively, and
itself refuses any existing target (file, directory or symlink) with
`data_source_changed`. Missing, non-directory or unwritable parents,
canonical-parent mismatch, a protected canonical candidate
(`data_source_protected`), mkdir failure and missing capabilities fail closed
with the existing data-source error codes (`data_source_missing`,
`data_source_not_directory`, `data_source_changed`, `data_source_unavailable`,
`data_source_protected`, `data_capability_missing`, `route_required`). This
creation path requires helper/manifest capability `data_source_create_v1` and
operation `DATA_CREATE_SOURCE`; old deployed helpers, manifests and mux peers
remain parseable but approval of a missing path fails closed with
`data_capability_missing` or an unsupported capability error and requires
redeploy. Deploy the gateway before bundle revision 8 because an old gateway
rejects the unknown `test_only_placement_verify_v1` manifest key fail-closed,
and a new gateway rejects an old manifest through the parser v8 and
`inspect_kinds` contract mismatch for typed operations. The final source
directory may be owned by another user and accessed through group/other
permissions or ACLs (workspace owner-only restrictions do not apply). Intermediate ancestors may
be owned by other users, have any permissions (including non-setgid
group-writable or world-writable modes) and may be symlinks; approval
canonicalizes symlinked roots and ancestors before storing the plan. Only the
final source existence/type/access, canonical plan-path equality and
nested-mountpoint checks apply; path replacement or permission changes on
mutable shared storage after validation are accepted residual risks. An `rw`
approval additionally requires actual write access on the final source
directory (the `DATA_PROBE` `writable` field, `W_OK | X_OK` for directories;
file probes report `W_OK`); `ro` accepts readable non-writable directories.
Grant roots
equal to, containing or contained by `/` or protected credentials/control
roots are rejected (`data_source_protected`): system/control trees `/etc`,
`/proc`, `/sys`, `/dev`, `/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`, `/lib32`,
`/libx32`, `/boot`, `/run`, `/root`, `/var`, `/opt`, `/computemcp`,
`/computemcp-identity`, `/computemcp-runtime`; gateway state and config/token
paths; target client keys/known_hosts; container storage root, home base,
workspaces and environment/image/writable/bundle deploy storage. Whole-home
grant roots and ancestors containing the configured target host home
(`container.host_home`) are rejected; symbolic `$HOME`/`~` host homes are
resolved against the route account home reported by the authenticated
`DATA_PROBE` operation or cached from the route-open HOME probe, cleared on
route invalidation (never the gateway host `$HOME`), and fail closed when
unresolved; a research subdirectory beneath a home is valid when it does not
expose protected credentials or control paths. Path components matching
credential/control names (for example `.ssh`, `.gnupg`, `.aws`, `.azure`,
`.kube`, `.docker`, `.netrc`, `.git-credentials`, `known_hosts`,
`authorized_keys`, `id_rsa`, `id_dsa`, `id_ecdsa`, `id_ed25519`,
`tokens.toml`, `.terok`, `.computemcp`) also reject a source. Request narrower
research directories rather than relying on exclusion mounts. Approval also
checks source overlap with the target's managed home/workspace binds: a `ro`
source overlapping a read-write home/workspace bind is rejected as
contradictory (a `rw` grant does not contradict a `rw` bind). A symlinked
root/ancestor is resolved
during approval with explicit canonical-path reporting and the canonical root
is stored and revalidated at startup; ordinary symlinks inside a dataset are
not rejected. Nested mountpoints under a source are rejected unless a tested
runtime policy can enforce the intended behavior. V1 paths are bounded to 1024
UTF-8 bytes, absolute, without NUL/control characters, empty/`.`/`..`
components, duplicate separators or leading option-marker/whitespace confusion;
a trailing slash is normalized except rejected `/`; commas and colons are
rejected because Docker/Apptainer bind grammars use them as delimiters. Spaces
are supported through argv-safe arrays; no path is split on whitespace or
passed through `eval`.

Destinations default to the effective canonical native source, or an explicit
operator `--mount-at`/`mount_at`. Container destinations protect the actual
managed home(s), workspace, `/computemcp`, `/computemcp/workspace`,
`/computemcp-identity`, `/computemcp-runtime` and runtime/bundle/identity
mounts, `/proc`, `/sys`, `/dev`, `/etc`, `/usr`, `/bin`, `/sbin`, `/lib`,
`/lib64`, `/lib32`, `/libx32`, `/run`, `/tmp`, `/boot`, `/var`, `/opt` and
`/root`; path-component overlap is checked in both directions rather than
string prefixes. Destinations that are symlinks/files, symlink ancestors,
nonempty image directories essential files or overlap another
destination/source contradictorily are rejected with `mount_path_conflict` and
an operator-actionable suggestion; nothing is auto-relocated. New empty
mountpoint directories use runtime-supported mechanisms. Approval validates
the source and destination against protected roots and the target's managed
home/workspace binds; job selection rechecks selected destinations/sources for
duplicate or overlapping roots and contradictory modes (including homes,
workspaces and other binds), rejecting a `ro` source that overlaps a `rw`
bind. A read-only view is not a read-only guarantee if the same files are
writable through another exposed path. `ro` is enforced by the bind mount itself (`readonly` for Docker,
`:ro` for Apptainer), not only API checks. Data-enabled Apptainer starts strip
inherited bind environment variables and disable unintended home/cwd/hostfs/
site binds while keeping required home/GPU/runtime mounts. Runtime argv is
constructed as arrays (`docker create --mount type=bind,src=...,dst=...,readonly`
or without `readonly`; `apptainer instance start --bind src:dst[:ro]`), never
`-v` (which would auto-create missing sources). Relative symlinks inside a
bound tree and absolute links to container-visible targets work; links to
unmounted host-only paths do not import them, and links may reach another
already-authorized visible mount (per-grant symlink confinement is not
promised). A destination symlinked to an unapproved path or writable alias is a
conflict.

For persistent writable Apptainer sandboxes, a non-empty real directory or
regular-file destination leaf is quarantined instead of rejected: after full
plan/source/security validation, an atomic same-filesystem rename moves it to
`<sandbox-parent>/data-mount-quarantine/q-<UTC>-<owner>-<random>/payload` with a
bounded strict 0600 `manifest.json` (destination, job/deployment/sandbox
identity, payload inode/dev, removed tracking paths), a structured
`data mount warning [destination_quarantined]` report, and a fresh tracked
0755 empty mountpoint. Recovery reconciles prepared/aborted/complete manifests idempotently,
including manifest-less empty/temp-only crash windows and preserved entries
from an older recreated sandbox inode; symlinks, non-directory ancestors,
special files, filesystem boundaries, live tracking owners, tampered
quarantine state and all clean-SIF or Docker existing content remain
fail-closed `mount_path_conflict` or
`quarantine_state_invalid`/`quarantine_failed` without deleting or copying
content. Quarantine directories require manual operator inspection/cleanup.
Before any interactive endpoint/ready publication or headless user command,
each data destination is verified active in the runtime namespace: exact
`/proc/self/mountinfo` mountpoint match, matching `ro`/`rw` options, and
destination `stat -Lc '%d:%i'` equal to the validated host source directory;
failures (`mount_not_active`, `mount_access_mismatch`,
`mount_verify_unavailable`, `headless_cwd_unavailable`) stop the instance/container
or fail the headless job before ready or user execution; a
`mount_verify_unavailable` destination `stat` failure names its errno class
(`enoent`, `eacces`, `enotdir`, `estale` or `other`), the destination state,
the parent directory presence/listing and the raw `stat` error. Tracked empty
Apptainer destinations are created and re-asserted on the host before the
bind set is mounted for both v2 and legacy headless runs (never inside the
container verifier); `prepared_sandbox: true` readers are exempt and bind
only destinations that already exist, never creating or re-asserting them.
Cleanup prunes them quiescent with respect to the
writable-sandbox lock: it reuses or takes the lock, so no job can be
between destination preparation and its bind, and even while another job
holds that lock it still releases provably dead owners (a same-host
marker whose recorded process is gone) and prunes their now-empty
destinations, while owners whose death cannot be proven on
the cleaning host (missing owner state, unreadable process metadata, missing
/proc, or a free cross-node holder lock observed under a busy sandbox lock)
fail closed and keep their empty destination tracked for a later retry; a
free cross-node holder lock observed while cleanup itself holds the sandbox
lock is treated as dead. Own references are released only once instance
teardown is proven: the stop returned 0, or a readable instance list proves
absence for a direct-interactive start whose recorded writable-lock holder
PID is live; headless exec stays fail-closed because an absent instance does
not prove the exec process ended, and an unreadable list or a missing/failing
awk leaves teardown unproven, so a failed or unverified stop fails closed and
keeps the detached lock holder alive as the live marker anchor so a later
cleanup cannot prune a possibly mounted destination. Data-enabled headless
Apptainer runs use `--pwd /` and verify before entering the requested cwd;
Docker headless wrappers verify a read-only `/run/computemcp-mount-spec` mount
before `cd`/exec.

#### Shared jobs: audience intersection, frozen plan and attach ledger

A shared job can be used by several clients, so private creator mounts are not
enough. For a nonempty shared selection:

1. Resolve the eligible audience from current target/queue/environment policy:
   sorted non-admin clients with `shared-use` plus the named environment grant
   on the pinned shared queue. Administrators keep authority but are excluded,
   so their personal data grants cannot expose data to ordinary users.
2. Every audience participant (creator plus each eligible client) must have an
   active grant for every selected resource with the required destination.
   Missing grants/revoked grants are `shared_data_access_conflict`; the plan
   records sorted `audience` and per-resource effective mode: `rw` only if all
   participants have `rw`, otherwise `ro` if all have at least `ro`. A caller
   needing `rw` chooses a private job when shared resolves to `ro`.
3. Freeze mount specs, audience and grant evidence in the shared deployment
   record. On reuse, each caller's current grant must remain sufficient for the
   frozen mode; a stronger grant never upgrades the running mount, and an
   audience change requiring a mode change is a conflict, not a remount.
4. Reuse requires the exact same normalized handle/mount selection. Empty
   selection never attaches a caller to an existing data-mounted shared
   container. A mismatch returns `shared_profile_conflict` with safe metadata;
   only an operator may stop/replace the shared job.
5. Every access path to a shared job (exec, sessions, files, jobless target
   operations, explicit job IDs and reattach) checks current data-grant
   eligibility for the actual mounted plan. A newly granted shared-use client
   without data grants cannot gain access through the existing container.
   Jobless operations require a prior successful explicit selection/attach for
   the exact shared deployment, recorded per client in the shared attach ledger
   (`data_attached_clients`), so implicit access cannot bypass the
   empty-selection rule.
6. Grant revocation denies new shared accesses/attaches for the affected
   client and closes its gateway-managed sessions, while reporting that
   already-running processes may retain access until the shared container
   stops. Other users' work is not auto-cancelled; full removal requires an
   explicit operator cancellation.

#### Planning, activation gate, restart and revocation

Authorization of target/alias, queue/environment and selected handles happens
before scheduler work or quota reservation; any invalid/unavailable handle
rejects the entire request. The immutable plan captures resource/grant
revisions, physical scope, effective paths/mode and normalized handles, and is
included in submission idempotency and deployment fingerprints. Same
`request_id` plus different mounts conflicts; reordered identical handles are
the same selection. Job records use schema 6 fields `data_handles`,
`data_mounts`, `data_audience`, `data_audience_grants`, `data_plan_digest`,
`data_attached_clients` and `data_activated_at`; schema 3/4/5 records remain
readable with empty data, and schema 7 adds canonical placement overrides
(`placement_overrides` rejected when nonempty under schema 3/4/5/6).
Workspace behavior is preserved and data destinations may not overlap
`/computemcp/workspace` or a writable alias of a selected `ro` source.
Headless `cwd` validation admits selected mount destination subtrees without
admitting arbitrary host paths. Mounts exist before user commands.

Because a Slurm job may wait for hours, managed jobs with a nonempty selection
use a pre-container activation gate:

- The login helper validates the plan and writes
  `<job_state_dir>/data-plan.json` (mode 0600) before `sbatch`; an empty
  selection has no plan file and keeps unchanged baseline startup. A nonempty
  data job requires that plan file: missing, malformed, tampered or
  digest-mismatched plan contents fail closed before any container or user
  command. The compute-node gate validates the helper-written plan shape,
  sources and canonical digest against the actual plan contents; private plan
  digests include full mount specs (grant identity/revision), while shared
  plan digests use client-independent mount facts plus the frozen audience and
  keep per-client grant IDs/revisions as separate audience evidence.
- On the first allocated compute node, `computemcp-job.sh` validates the plan
  shape/digest before any container runtime build/start/headless run/user
  command, publishes `<job_state_dir>/data-activation-request.json` (mode 0600)
  with job ID, `deployment_generation` (`COMPUTEMCP_DEPLOYMENT_GENERATION`),
  random nonce, `plan_digest`, target (`COMPUTEMCP_SYSTEM`), shared flag,
  handles and `requested_at`, then polls
  `<job_state_dir>/data-activation-decision.json`. Sources are validated after
  the gateway decision and immediately before any mount so an authorized
  gateway preflight can recreate a missing `rw` directory first; denied or
  invalid decisions fail before source validation or mount. This uses the
  existing route/helper/mux channel: no new public gateway port, Matrix
  credentials, client token in the job or arbitrary shell API exists.
- The gateway observes the request through typed `OBSERVE`, rechecks current
  grants and shared audience, persists an atomic one-use decision bound to job
  ID/generation/nonce/digest and sends it via typed `DATA_ACTIVATE`; the
  decision validity window is bounded (`ACTIVATION_WINDOW_SECONDS = 60`).
  Decisions are protected from replacement/replay and serialized with grant
  mutation; duplicate identical requests replay the stored decision and
  conflicting requests reject.
- Startup waits at most `COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` (default 600 s,
  range 1..3600 s). Denied, expired, stale, malformed, mismatched or timed-out
  decisions fail nonzero before any container or user command; there is no
  silent fallback to the submission-time snapshot. An accepted decision is
  consumed atomically (rename + inode check + unlink) before continuing, and
  source validation runs immediately before mount/runtime construction.
  Activation denial/missing-source failure drives the managed job to a terminal
  failed state with `terminal_reason` and best-effort scheduler cancellation so
  no live Slurm allocation remains stuck without an endpoint.
  Gateway outage or restart resumes safely; no duplicate container or `sbatch`
  is created. Accepted activation is the start-authorization linearization
  point: revocation before it blocks launch; revocation after it may race with
  final runtime startup and is reported as activated/in-flight like running
  jobs. No instantaneous distributed revocation is claimed. Empty selections
  require no activation gate and retain baseline behavior.
- Sources are rechecked on the compute node: real directory (not symlink,
  file or missing), canonical path equal to plan, readable and searchable
  (`R_OK`/`X_OK`), no nested mountpoints. `rw` sources additionally require
  actual final-directory write access (`W_OK`/`X_OK`) at approval and on the
  compute-node recheck; `ro` only needs readable/searchable access. Intermediate ancestor ownership,
  permissions and symlinks are intentionally unrestricted (the final source
  may also be owned by another user if its permissions/ACL allow access).
  Shared HPC storage remains mutable; path replacement or permission changes
  after validation are accepted residual risks, not race-free guarantees or
  snapshots.

Revocation blocks future submissions and pre-activation startup of queued
jobs. The revoke response returns affected `queued`, `in_flight` and `running`
job IDs separately. Scheduler accounting/charge is preserved until confirmed
terminal; a mount/startup failure never early-uncharges. Already-mounted
private jobs may retain their original mounts until they end or an operator
explicitly cancels them, and access to an existing mount is not a new grant.
No automatic remount, chmod, data deletion or container restart happens; a
source that disappears is recreated only through the audited authorized `rw`
single-level `DATA_CREATE_SOURCE` pre-use path, while missing `ro` sources or
identity/permission changes cause a clear terminal activation failure with
scheduler cancellation. Mount
selections cannot be changed in a running container;
request a new job/container only with the intended authorization rather than
stopping a running simulation to add a mount. Detach/reattach to the same
running container preserves frozen mounts; recreating a container is a new
activation requiring current authorization.

Headless artifact listing/download and log-paging retrieval recheck the
recorded data selection on every request. The gateway requires a valid
`sha256:<64hex>` `record.data_plan_digest` when data handles are recorded (else
fail closed with 503 `job_unavailable`), strips the prefix to send
`expected_data_plan_digest` to the helper, reconstructs the frozen plan and
rechecks current grants before helper dispatch and again after the helper
result (`data_grant_revoked` 409, `data_not_found` 404, `data_access_denied`
403, `data_source_changed` 422, `shared_data_access_conflict` 409; unknown
failures map to `data_access_denied`). The helper derives data roots only from
validated frozen settings and the persisted `data-plan.json`, requires the plan
digest to match `sha256:` plus the expected digest and rejects missing,
malformed or mismatched plans; a workspace-only job sends null and rejects an
unexpected plan. Retrieval also verifies the recorded workspace layout when a
workspace selection is recorded, and a shared workspace scope rechecks current
shared-use authorization before and after the helper result (403
`data_access_denied` when absent or revoked). Retrieval never mounts,
activates, remounts or mutates data.

#### Errors, audit and limitations

Stable codes: `data_not_found` (404), `data_access_denied` (403),
`data_grant_revoked` (409), `data_source_missing`,
`data_source_not_directory`, `data_source_changed`, `data_source_unavailable`,
`data_source_protected`, `data_source_invalid` (422),
`mount_path_conflict` (409), `shared_data_access_conflict` (409),
`data_activation_timeout` (504), `data_capability_missing` (409),
`request_state_conflict` (409), `route_required` (409), `invalid_regex` (400),
`invalid_cursor` (400 for malformed, tampered or cross-context pagination
cursors; data cursors carry no timestamp or TTL and do not expire), plus
`state_corrupt` (503). Pending request cap failures return
`rate_limited` (422 in the data API; scheduler rate limits remain 429).
Hidden/foreign handles, requests and grants collapse to the same
public not-found answer without leaking paths or existence through timing,
probe messages or pagination. New requests are capped (32 pending per
client/target), identical pending requests deduplicate, and `request_id` is an
idempotency key per client (same payload replays the same record; different
payload conflicts).

Audit records cover request creation/decision, grant/revoke, plan selection,
startup validation/activation and mount failures with actor, target,
request/grant/job IDs, revisions and correlation ID, without logging data
contents, credentials or complete sensitive environment values. Paths are
visible to their grantee/operator, not globally logged in discovery. Older
helpers without capability `data_mounts_v1` reject nonempty mount payloads;
the gateway checks the deployed manifest/capabilities before sending data
fields and fails closed with `data_capability_missing`/unsupported capability.
Limits and threat boundary: managed Slurm container launch on the first
allocated node only; no implicit mounts or automatic mounting of all grants;
no raw mount flags; no per-grant symlink confinement; no snapshot/hash of
datasets; `ro` prevents writes through that mount, not external writers;
grants reference mutable shared HPC storage and cannot recall data already
copied elsewhere or override UNIX account privileges/hard links. Do not
present this as full hostile-user sandboxing.

## 6. Worked GPU example (C05)

Synthetic config v2 target fragment for `systems/rosi-long.toml`:

```toml
[resource_pools.rosi-long-pool]
max-active-jobs = 2
max-total-nodes = 1
max-total-gpus = 4
max-total-cpus = 96
max-total-memory = "256000M"
max-submissions-per-minute = 4
max-inspections-per-minute = 8
max-tests-per-minute = 2

[resource_pools.rosi-long-pool.partitions.gpu-long]
max-active-jobs = 2
max-total-nodes = 1
max-total-gpus = 4
max-total-cpus = 96
max-total-memory = "256000M"

[targets.rosi-long]
ssh_targets = ["rosi"]
job_transport = "mux"
user = "agent"
container_user = "ubuntu"
client_key = "/home/operator/.ssh/computemcp_container"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
host_key_algorithms = ["ssh-ed25519"]
sharing = "exclusive"
auto_connect = false
provision_timeout = 960.0
root_mode = "fakeroot"
home_base = "/scratch/operator/rosi-long-homes"

[targets.rosi-long.bundle]
source = "computemcp-container"

[targets.rosi-long.node]
cpus = 96
gpus = 4
memory = "256000M"

[targets.rosi-long.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 1

[targets.rosi-long.slurm]
resource-pool = "rosi-long-pool"
default-queue = "gpu-long"

[targets.rosi-long.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi-long.slurm.sbatch.mapping]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"

[targets.rosi-long.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.rosi-long.slurm.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.rosi-long.queues.gpu-long]
partition = "gpu-long"
account = "proj-a"
qos = "normal"
default-environment = "long"
default-time = "01:00:00"

[targets.rosi-long.queues.gpu-long.limits]
nodes = 1
time = "12:00:00"

[targets.rosi-long.queues.gpu-long.environments.long]
architecture = "x86_64"
root_mode = "fakeroot"

[targets.rosi-long.container]
runtime = "apptainer"
storage-root = "/scratch/operator/rosi-long"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
host-home = "/scratch/operator/rosi-long-host-home"
sandbox = true
build-location = "compute"
```

Root include and synthetic client:

```toml
config-version = 2
include = ["systems/rosi-long.toml"]

[clients.ci]
token = "synthetic-ci-token"

[clients.ci.access.rosi-long]
max-jobs = 1

[clients.ci.access.rosi-long.queues.gpu-long]
environments = ["long"]
max-jobs = 1
```

With this include loaded by the real configuration loader and the policy
renderer, requesting one, two or four GPUs through `overrides` produces:

| GPUs requested | CPUs | Memory | Partition | Account | QoS | Time |
|---|---|---|---|---|---|---|
| 1 | 24 | 64000M | gpu-long | proj-a | normal | 01:00:00 |
| 2 | 48 | 128000M | gpu-long | proj-a | normal | 01:00:00 |
| 4 | 96 | 256000M | gpu-long | proj-a | normal | 01:00:00 |

Rendered allocation options for two GPUs (the submit renderer appends
`--parsable`; the test-only renderer strips the renderer-owned protocol flags
`job-name`/`output`/`error` and adds `--test-only`; `comment` is unsupported):

```text
sbatch: --account=proj-a --partition=gpu-long --qos=normal --time=01:00:00 --ntasks-per-node=1 --nodes=1 --gres=gpu:2 --cpus-per-task=48 --mem=128000M
srun:   --ntasks-per-node=1 --cpu-bind=none --nodes=1 --cpus-per-task=48
```

The rendered `srun` line is the job-step stage, not an agent command and not
the container provisioning step: `computemcp-job.sh` starts the container
directly on the batch node without `srun`, while the login-node relay builds its
own fixed one-task `srun --connect` step and takes only `--cpu-bind` (default
`none`) from `COMPUTEMCP_SRUN_ARGS`. CPU and
memory values are synthetic Slurm units, not socket counts or GPU VRAM. A
four-GPU test does not prove a different memory request. Do not copy this
example into production; the all-A fingerprint is fictitious.

## 7. CLI, MCP, HTTP and shim reference

### 7.1 `computeMCP-gatewayctl`

New commands and flags:

| Command | Flags | Behavior |
|---|---|---|
| `slurm-inspect TARGET OPERATION` | `--queue`, `--job-id`, `--partition`, `--cursor`, and v2 `--environment` | Calls `POST /v1/targets/{target}/slurm` with a closed operation body. Prints a local table or JSON; structured errors go to stderr. |
| `target-draft SOURCE` | `--partition P` (required), `--name N` (required), `--set K=V` (repeatable), `--walltime`, `--account`, `--qos`, `--use-site-account`, `--use-site-qos`, `--previous DRAFT_ID`, and v2 `--environment` | Calls `POST /v1/targets/{source}/drafts`. Association sides are mutually exclusive. Prints artifacts or JSON. |
| `target-sbatch-test TARGET` | draft form `--draft-id ID --revision REV`; queue form `--queue Q`, v2 `--environment E`, `--walltime`, `--set K=V`; `--timeout` | Calls the dedicated `/sbatch-test` route. Exit code 0 only when `status == "passed"`; other completed results print structured JSON and exit 1. Mixed selectors exit 2 locally. |
| `target-shared TARGET` | `--environment E`, `--set`, `--root-mode`, `--clean-home`, `--dry-run`; pins the fixed shared queue/default environment | `--dry-run` sends `kind = "shared"` on managed targets. No `--preset` flag. |
| `target-sbatch TARGET` | adds `--queue Q`, v2 `--environment E`, `--walltime` to existing `--set`, `--root-mode`, `--clean-home`, `--prepared-sandbox`, `--request-id`, `--dry-run`, `--timeout`; a granted v2 preset alias is accepted for private preview/submit; there is no `--preset` flag and `target-shared` has no `--prepared-sandbox` | `--dry-run` still calls only `/preview` and is strictly offline. `--set gpus-per-node=0` is structurally valid for CPU-only presets; the gateway decides preset lock equality and range bounds. Repeated or conflicting `--set` keys are rejected locally. Managed submission uses `/sbatch` and requires an open route. |
| `job-diagnose JOB_ID` | `--environment E` | Calls `POST /v1/jobs/{job_id}/diagnose` for an owned managed job; `--environment` matches readable schema-3, 4, 5, 6 or 7 records. Schema-4 alias diagnosis requires current direct visibility or an active preset grant; revoked/no-grant callers receive the hidden 404. An operator/admin with `admin = true` (full target/queue/environment access across configured targets) may diagnose a revoked owner's job. |
| `draft-export DRAFT_ID` | `--revision`, `--owner`, `--state-dir`, `--output-dir` | Local operator export of full artifacts from the draft store; no gateway call. |
| `installer-preview CONFIG` | `--fragment FILE`, `--target NAME`, `--include-entry`, `--expected-revision`, `--expected-digest`, `--redacted` | Local read-only preview using the real loader. |
| `installer-apply CONFIG` | same plus required `--expected-revision`, `--confirm-digest` | Explicit local apply with shared config lock, backups, owner-preserving writes and rollback; missing/empty `--expected-revision` fails `expected_revision_required`, busy lock fails `lock_busy`, and failed rollback retains referenced fragments/backups. |
| `approve REQUEST_ID` | shorthand `--access-target TARGET[,TARGET...]` (defaults `max-jobs=1`, no queues/environments), `--access-target TARGET=OPTIONS`, `--access-json JSON`/`--access` for complex trees and `--access-*` tree flags plus optional `--resource-limit POOL:KEY=VALUE` | Approves enrollment and writes an explicit access tree plus optional pool limits; no `--job-limit` or legacy grant fields exist. `--resource-limit` accepts whole-MiB memory strings and rejects unknown dimensions, non-literal pool names, pool-maximum overruns and out-of-range counts; enrollment input is validated before any token/config mutation. |
| `job-release JOB_ID` | `--reason TEXT`, `--scheduler-evidence TEXT`, `--confirm-absent` | Administrator-only explicit release of a proven-unsent intent, confirmed-absent `submission_unknown`, or pending-cancel terminal record (fresh terminal scheduler observation or confirmation plus evidence required). Refuses live scheduler ids and a live in-flight submission with 409 conflict, requires explicit `admin = true` before body validation, uses stored target identity for removed/retargeted targets, and persists operator, reason and evidence in the job/terminal record and audit log. |
| `data-requests` / `data-grants` | `--status`, `--target`, `--for-client` xor `--client-regex`, `--path` xor `--path-regex`, `--approved-by`, `--cursor`, `--limit` 1..200 | List requests (`pending` default) or grants (`active` default) over `GET /v1/data/requests` / `/v1/data/grants`; admin sees all, non-admin own; pending output prints suggested `data-approve ID` commands. |
| `data-request ID` / `data-approve ID` | exact ID; approve optional `--read-only` xor `--read-write`, `--path`, `--mount-at`, `--label`, `--reason` | Inspect one request or approve it (admin); mode inheritance by default, explicit `ro`->`rw` elevation displayed/audited; source override without `--mount-at` sets destination. |
| `data-request-cancel ID` / `data-deny ID` / `data-revoke ID` | exact ID, optional `--reason` | Cancel own/admin pending request, deny pending request (admin), or revoke/release grant (admin or owner); revoke idempotent and prints affected queued/in-flight/running job IDs. |
| `data-grant TARGET` | required `--for-client`, `--path`, one of `--read-only`/`--read-write`; optional `--mount-at`, `--label`, `--reason` | Admin proactive grant on a physical target or configured preset alias via `POST /v1/data/grants`; the alias resolves to its physical target. |
| `target-sbatch` / `target-shared` | adds repeatable `--data-handle HANDLE` (including `--dry-run`; sorted unique, <= 32; empty/omitted = no mounts) | Explicit job mount selection on private/shared submission/preview; shared requires audience-wide compatible grants and exact reuse matching; no raw mount options or `--set` mount keys. |

New-route errors use structured JSON (`{"code","message"[,"retry_after"[,"path","reason","correlation_id"]]}`)
on stderr; local validation/enrollment errors exit 2 with the same structured
shape, gateway errors exit 1, successful commands exit 0 (except non-passed
scheduler tests, which exit 1). CLI identifiers are encoded as single URL path
segments, so `/`, `?` and `%` cannot split routes. `computeMCP-gateway`
`--config-version` accepts only `2` (default 2); `--generate-tokens` validates
the full v2 config/include graph with placeholder tokens before minting and
writes the hash file atomically under `<token>.lock` with mode 0600. Malformed
JSON/TOML/type wizard answers (for example through `COMPUTEMCP_SETUP_ANSWERS`)
exit 2, and bootstrap prints the shorthand `--access-target` approval command (complex trees use `--access-json`).

### 7.2 MCP tools

| Tool | Signature / behavior |
|---|---|
| `computeMCP_slurm` | `computeMCP_slurm(target, operation, queue=None, job_id=None, partition=None, cursor=None, environment=None)`. Read-only closed operation enum: `partitions`, `jobs`, `accounting`, `diagnose`, `discover_partitions`, `own_associations`, `nodes` (`nodes` is enabled by default when `slurm.inspect.operations` is omitted and requires an explicit authorized `queue` alias; an explicit operations list omitting `nodes` opts out). Operation-specific filters are validated locally and at the gateway; v2 `environment` narrows visible inventory/accounting. |
| `computeMCP_job_preview` | `computeMCP_job_preview(target, kind="private", queue=None, environment=None, walltime=None, overrides=None, root_mode=None, clean_home=None, run_mode=None, prepared_sandbox=None, command=None, env=None, cwd=None, workspace=None, data_handles=None)`. Sanitized preview, reserves nothing, opens nothing and probes no filesystem; validates explicit sorted `data_handles` (<= 32; null/empty = none) for both kinds and projects `data_mounts` with availability `unchecked`. Private preview accepts the additive headless/workspace and `prepared_sandbox` fields and returns top-level `run_mode`, `workspace` and (only when set) `prepared_sandbox: true` metadata; a reader preview reports `writable_concurrency: null` and `queue_behavior: parallel`. `prepared_sandbox` is a `StrictBool | None` field of the private preview model only: a shared preview supplying it is rejected locally, and a non-boolean value fails local validation. `target` may be a physical target, a queue/local target, or a granted v2 preset alias for private preview; additive `selector`/`physical_target`/`preset`/`preset_locks`/digests/`budgets` and `queue_limits` pass through. |
| `computeMCP_job_start` | `computeMCP_job_start(target, kind="private", overrides=None, root_mode=None, clean_home=None, request_id=None, queue=None, environment=None, walltime=None, run_mode=None, prepared_sandbox=None, command=None, env=None, cwd=None, workspace=None, data_handles=None)`. Private starts accept the additive headless/workspace fields, data handles and `prepared_sandbox`; `prepared_sandbox` is a `StrictBool | None` field of the private start model only, so shared starts supplying it (or a non-boolean value) fail local validation, while shared starts reject headless/workspace fields (`invalid_request`) and accept `data_handles` under audience/exact-selection rules. A reader submission is refused with 409 `sandbox_busy` while a same-key writer is non-terminal; the public job record echoes `prepared_sandbox: true` only when set. A granted preset alias is accepted for private submit only; explicit supplied `null` values are forwarded to lock validation rather than dropped. There is no separate `preset` argument. `kind="shared"` rejects `queue` and `walltime` locally (`invalid_request`) because the shared plan is pinned; the HTTP `/shared` route rejects those fields with 400 as well. |
| `computeMCP_target_draft` | `computeMCP_target_draft(source_target, partition, name, overrides=None, walltime=None, association=None, previous=None, environment=None)`. Offline draft with redacted artifacts and incomplete markers; v2 pending trust omits the host pin. |
| `computeMCP_job_test` | `computeMCP_job_test(target, draft_id=None, revision=None, queue=None, walltime=None, overrides=None, environment=None)`. Dedicated TEST_ONLY route; exactly one selector form (draft form rejects environment); queue overrides accept queue-gated placement `constraint`/`exclude`/`nodelist`; never creates a job. |
| `computeMCP_job_diagnose` | `computeMCP_job_diagnose(job_id, environment=None)`. Owned job projection; no cancellation or resubmission. |
| `computeMCP_job_artifacts` | `computeMCP_job_artifacts(job_id, mount, path="", recursive=False, cursor=None, limit=50)`. Owner-only terminal headless artifact listing for recorded `workspace` or exact recorded `data_...` handle; relative POSIX paths, bounded 1..100 page, canonical cursor <= 4096 chars, 5000-entry/8-depth caps, symlinks/special files skipped; returns entries with path/type/size, next_cursor, truncated, complete and guarded result. |
| `computeMCP_job_artifact_download` | `computeMCP_job_artifact_download(job_id, mount, path, local_path)`. Owner-only atomic exact-current-bytes download of one recorded workspace/data-handle file to a local Terok path via bounded internal read pages; refuses symlink/directory destination, removes temp on failure, returns size, bytes_written, cumulative sha256, complete=true, truncated=false, pages and guarded result. |
| `computeMCP_job_logs` | `computeMCP_job_logs(job_id, stream="both", offset=None, limit=None)`. Bounded, sanitized Slurm stdout/stderr and result summary for a headless private job; omitting both paging params keeps the legacy 32 KiB tail; `offset` selects raw-byte paging (`limit` 4..32768 default 32768) with paging, offset/next_offset/size/eof/complete/truncated fields per stream; `stream` is `both`, `stdout` or `stderr`; returns `available: false` with a safe `code` when logs are not created yet. Legacy tail requires no `job_artifacts_v1`. |
| `computeMCP_data_request` | `computeMCP_data_request(target, path, access, reason, label=None, request_id=None)`. Request approval for a directory (`ro`/`rw` explicit); returns pending request promptly; never blocks/probes/grants. `request_id` is an idempotency key. |
| `computeMCP_data_requests` | `computeMCP_data_requests(target=None, status="pending", cursor=None, limit=None)`. Own requests; status `pending`/`approved`/`denied`/`cancelled`/`all`; limit 1..200; returns `{"items","next_cursor"}`. |
| `computeMCP_data_request_status` | `computeMCP_data_request_status(request_id)`. Own request detail including decision and approved resource/grant metadata; foreign/unknown share `data_not_found`. |
| `computeMCP_data_request_cancel` | `computeMCP_data_request_cancel(request_id, reason=None)`. Cancel own pending request; approved returns `request_state_conflict`. |
| `computeMCP_data_list` | `computeMCP_data_list(target, path=None, cursor=None, limit=None)`. Active accessible resources on target with native/container paths, effective access, handle, grant ID, revisions and live route-probed availability (`verified_on_route`/`missing`/`stale`/`unchecked`, last `verified_at`, `auto_created`). |
| `computeMCP_data_resolve` | `computeMCP_data_resolve(target, path, access)`. Lookup under approved roots with component boundaries and a live route probe for availability (`verified_on_route`/`missing`/`stale`); explicit ambiguity/no-match; `rw` cannot match `ro`. |
| `computeMCP_data_release` | `computeMCP_data_release(grant_id, reason=None)`. Relinquish own grant idempotently; returns grant, affected queued/in-flight/running jobs, notice and closed shared-session count; never deletes data or restarts containers. |
| `computeMCP_job_stop` | `computeMCP_job_stop(job_id)`. Cancels via `POST /v1/jobs/{job_id}/cancel`; private owner or operator for the shared job; safe to repeat. |
| `computeMCP_status` | Existing fields plus additive `slurm_capabilities` (visible queues, inspection operations, drafts/scheduler_test flags, shared policy, helper protocol, policy revision). Its closed input schema sets `additionalProperties: false`. |

No MCP tool installs configuration, applies an ACL, exports unredacted
artifacts, reloads the gateway, releases jobs or accepts raw scheduler argv.
MCP input schemas are closed (`additionalProperties: false`) and reject unknown
parameters locally; every tool carries explicit MCP annotations
(`readOnlyHint`/`destructiveHint`, never both true). Hostile job/session ids,
dot segments, slashes, query markers, percent escapes, whitespace or control
characters are rejected locally by single-segment validation before quoting any
URL path segment. Handshake `--system` accepts physical target identifiers or
`*` only and cannot be widened by an alias. Tool errors carry safe JSON
payloads with `code`, `message`, additive `correlation_id` and when applicable
`preset_locked` `path`/`reason`, without tokens or hidden inventory.

### 7.3 HTTP contract

New or extended endpoints, relative to `/v1`:

| HTTP | Purpose |
|---|---|
| `GET /health` | Unauthenticated health check returning `{"status":"ok","version":...}`. |
| `GET /targets/{target}/slurm-capabilities` | Client-visible capability set; `GET /targets/{target}` also carries additive `slurm_capabilities`. A missing capability forbids optional flags and is not permission to retry without them. Config v2 adds `capability_version=2`, `queue_environments`, `config_versions=[2]`, `environment_support` and permitted queue environment metadata. |
| `POST /targets/{target}/slurm` | Closed inspection operation body `{operation, queue?, job_id?, partition?, cursor?, environment?}`; returns the sanitized page. |
| `POST /targets/{target}/preview` and `/sbatch`, `/shared` | Existing bodies remain valid; optional `queue`, v2 `environment`, optional `walltime`, and on private preview/sbatch the additive `run_mode`, `prepared_sandbox`, `command`, `env`, `cwd` and `workspace` fields (`TargetSbatchRequest` and `PreviewRequest` gain `prepared_sandbox: bool | None = None` after `run_mode`; `TargetSharedRequest` does not); preview returns sanitized effective plan and quota plus top-level `run_mode`, `workspace` and (only when set) `prepared_sandbox: true`. Managed targets use the shared resolver and atomic admission; canonical shared pins its fixed queue/default environment and `/shared` rejects `queue`/`walltime` fields with 400 `invalid_request` and rejects `prepared_sandbox` with 400 `invalid_request` (`prepared_sandbox is only permitted for private jobs`); shared preview rejects the key the same way. A non-boolean `prepared_sandbox` returns 400 `invalid_request` (`prepared_sandbox must be a boolean`); clean root mode or a non-Apptainer runtime returns 422 `plan_invalid` (`prepared_sandbox requires Apptainer fakeroot root mode`); a same-key writer/reader admission conflict returns 409 `sandbox_busy` with no job record and no scheduler call. A reader preview reports `writable_concurrency: null` and `queue_behavior: parallel`. |
| `POST /targets/{source}/drafts` | Closed body `{partition, name, overrides?, walltime?, association?, association_confirmed?, previous?, environment?}`; returns the immutable draft revision. `association_confirmed = true` is admin-only (403 `operation_denied` for non-admins) and requires an explicit association. |
| `GET /targets/{target}/drafts/{draft_id}` | Fetch an owned immutable draft revision (optional `revision` query). |
| `POST /targets/{target}/drafts/{draft_id}/revoke` | Revoke an owned draft revision. |
| `POST /targets/{target}/drafts/{draft_id}/confirm` | Admin-only confirmation of a client-proposed association for the current revision (`{"revision": N?}`); idempotent when already confirmed, `stale_draft` for non-current/legacy revisions. |
| `POST /targets/{target}/drafts/{draft_id}/export` | Admin-only full artifact export; blocked 409 `unresolved_artifact` while unresolved (for example an unconfirmed client-proposed association). |
| `POST /targets/{target}/drafts/{draft_id}/installer-preview` / `installer-apply` | Admin-only offline installer preview/apply with expected revision/digest; apply requires `expected_revision` (400 `expected_revision_required` when absent); unresolved artifacts are rejected. |
| `POST /targets/{target}/sbatch-test` | Closed body with exactly one of `{draft_id, revision}` or `{queue, walltime?, overrides?, environment?}`; returns `SchedulerTestResult`; never creates a job record. |
| `POST /jobs/{job_id}/diagnose` | Owned/operator-visible job diagnosis mapping; v2 optional `environment` filter. |
| `GET /jobs/{job_id}/logs` | Headless job logs (`stream=both|stdout|stderr`); optional `offset` (at least 0) and `limit` (4..32768, requires `offset`) select raw-byte paging, omitted keeps the legacy 32 KiB tail. Headless log reads are owner-only with no administrator bypass (non-headless logs keep existing authorization); sanitized stdout/stderr, guarded `result.json` summary and safe unavailable codes; paging returns per-stream offset/next_offset/size/eof/complete/truncated fields. |
| `GET /jobs/{job_id}/artifacts` | Owner-only terminal headless artifact listing over recorded `workspace` or exact `data_...` mount; query `mount`, optional `path` (default empty root), `recursive` (`true`/`false` strict), `cursor` (canonical <= 4096 chars), `limit` (1..100 default 50); unknown query keys rejected 400; returns entries, `next_cursor`, `truncated`, `complete` and guarded `result`; structured errors. |
| `GET /jobs/{job_id}/artifacts/read` | Owner-only terminal headless bounded exact-current-bytes page read for download: query `mount`, non-empty relative `path`, optional `offset` (>= 0, default 0), `limit` (1..65536 default 65536), `version` (64 lowercase hex); returns size, offsets, eof/complete/truncated, bytes_read, page sha256, strict base64 data, `artifact_version` and guarded `result`; unknown query keys rejected 400; structured errors. |
| `POST /jobs/{job_id}/cancel` | Existing job stop retained. |
| `POST /jobs/{job_id}/detach` | Detach the job relay without cancelling the scheduler job. |

New routes reject duplicate JSON keys, unknown nested fields, non-finite
numbers (including `NaN`/`Infinity` constants and overflowing exponents such as
`1e400`), booleans used as integers, inconsistent aliases and raw parameters.
Payloads follow the closed config v2 request schemas. Structured errors carry
`{code,message,correlation_id}` (or `include_correlation_id` omitted on plain
HTTP exception parity paths) plus `X-Correlation-ID`; a caller header is used
only when it matches `^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$`, otherwise a fresh
`corr-...` is generated. Hidden/forbidden and unknown objects return the same
status, code and message (correlation ids differ per request) with no target
inventory leakage. Missing/closed direct or mux routes return
`route_not_connected` (unavailable) for inspection/operation calls, while
missing manifests, tools or bundle configuration remain
`operator_action_required`. Access/grant changes that revoke a client close its
open PTY sessions on reload; token-only rotation keeps existing sessions. On
reload, all sessions/PTYs for revoked or access-changed clients are detached
and marked closed synchronously before any teardown await. Every PTY/session
operation resolves the live client/config snapshot and revalidates the current
target existence and the client's current target and queue grants; job-bound
operations also re-check current job ownership and target/queue authorization.
Revocation increments a per-client revocation epoch captured at operation
start, so revoking target access or the client invalidates in-flight session
creation even if the grant or client is restored before completion. Session
creation runs the live recheck last with no await gap before synchronous
publication, so a revoked or removed client publishes no PTY or channel and
terminates/closes the created process and connection; session listing filters
out sessions whose target or job is no longer visible. A revoked or removed target returns the hidden
session-not-found path.

Data-directory routes (all authenticated, strict closed schemas, structured
JSON responses; unknown/foreign IDs share the same 404):

| HTTP | Purpose |
|---|---|
| `POST /v1/data/requests` | Caller creates a directory request; body `target`, `path`, `access`, `reason`, optional `label`, `request_id`; returns pending request promptly (no filesystem probe/route/job). |
| `GET /v1/data/requests` | Caller's requests; admin filters all (`status` default `pending`, `target`, `for_client` xor `client_regex`, `path` xor `path_regex`, `approved_by`, `cursor`, `limit` 1..200); returns `{"items","next_cursor"}`. |
| `GET /v1/data/requests/{id}` | Caller/admin request detail with decision and linked grant state. |
| `POST /v1/data/requests/{id}/cancel` | Caller/admin pending cancellation; optional `reason`; approved returns 409 `request_state_conflict`. |
| `POST /v1/data/requests/{id}/approve` | Admin approval; optional `access` (`ro`/`rw`), `path`, `mount_at`, `label`, `reason`; source verified on open route or 409 `route_required`. |
| `POST /v1/data/requests/{id}/deny` | Admin denial; optional `reason`. |
| `GET /v1/data/resources` | Caller's active accessible resources (`target`, optional exact `path`, `cursor`, `limit`). |
| `POST /v1/data/resolve` | Authorized lookup (`target`, `path`, `access`) with live route probe for availability. |
| `GET /v1/data/grants` | Caller's grants; admin filters all (`status` default `active`, same filters). |
| `POST /v1/data/grants` | Admin proactive grant (`target`, `for_client`, `path`, `access`, optional `mount_at`, `label`, `reason`). |
| `POST /v1/data/grants/{id}/revoke` | Admin or owner relinquishing (optional `reason`); returns `grant`, `affected: {queued, in_flight, running}`, a running-job `notice` and `closed_shared_sessions`. |

Managed `POST /v1/targets/{target}/preview`, `/sbatch` and `/shared` extend
their closed bodies with explicit `data_handles` (same normalization and
32-handle bound as MCP; omitted/null/empty selects no mounts; no raw mount
path/options/mode). `/preview` is offline and marks availability `unchecked`;
`/sbatch` and `/shared` preserve idempotency and admission. `/shared` requires
audience-wide compatible grants, freezes the effective mount plan/audience,
requires exactly matching mounts on reuse, and never replaces a running shared
container. `/slurm` and `/sbatch-test` reject data handles; their success says
nothing about data mounts. Shared job access paths enforce the frozen plan and
per-client explicit attach ledger; jobless operations need prior successful
selection/attach for the exact deployment. Job views add bounded
`data_handles` and `data_mounts` metadata (`JobDataMountView`: handle,
grant_id, native_path, mount_path, access, resource_revision, grant_revision,
availability) and capability discovery advertises `data_mounts_v1`
where supported. No data route/field is added to `computeMCP-slurm`.

Error mapping for new interfaces:

| Condition | Response / action |
|---|---|
| Malformed/non-object JSON body, missing path/target parameter, bad integer, unknown field, forbidden override or raw parameters | 400 `invalid_request`; no scheduler I/O. Exec, session and file routes share the same validation; `job-release` requires explicit `admin = true`, which grants full target/queue/environment access across configured targets. |
| Missing identity | 401; no token echo. |
| Known target or object but operation forbidden | Structured JSON 403 `operation_denied`; no hidden inventory. |
| Unknown or inaccessible job, draft, partition or alias | Identical 404 per object type (`not_found`). The unauthenticated `POST /enroll` route returns one uniform unknown-target error with no target inventory. |
| Different intent for same key, stale revision, closed route, active quota, live in-flight release or draft state conflict | 409 with distinct stable code and safe remediation (for example `request_id_conflict`, `stale_policy`, `stale_draft`, `draft_expired`, `draft_revoked`, `draft_invalidated`, `draft_incomplete`, `test_attempts_exhausted`, `conflict`). |
| Structurally valid but impossible plan | 422 `plan_invalid`; expose only permitted bounds. A valid preset lock that exceeds a tightened cap stays `plan_invalid`. |
| Preset lock conflict or unsupported precision | 422 `preset_locked` with additive safe `path` and `reason`; no caller value or hidden policy is disclosed. |
| Rate limit exceeded | 429 `rate_limited` with `Retry-After`; honor the delay, do not busy-loop or create a new draft to reset limits. |
| Draft attempt budget exhausted or draft limits exceeded | 409 `test_attempts_exhausted` (not 429, no `Retry-After`) or `draft_limit_exceeded`/`draft_revision_limit`; use a new draft after resolving the rejection or wait for a live draft to expire. |
| Draft confirmation/installer preconditions | 409 `stale_draft` for non-current/legacy/modified revision, 409 `unresolved_artifact` for unconfirmed client-proposed or redacted/incomplete artifacts, 400 `expected_revision_required` for missing apply revision, 400 `confirmation_required` for missing/wrong apply digest, 409 `lock_busy` when `<config>.lock` is held, 422 `validation_failed` when candidate config fails the loader, 409 `stale_policy` on draft export/validation when source config changed and 409 `stale_revision` when installer root/source revision changed, 400 `invalid_fragment`/`acl_not_in_fragment`/`invalid_include_path`/`symlink_rejected` for bad fragment paths, 403 `unsafe_permissions` for owner/mode violations. |
| Closed route or unsupported operation | 409 `route_closed` for canonical shared/private submit without an open route; `route_not_connected`/`operator_action_required` for closed direct/mux route versus missing manifest/tools/deploy layout; `unsupported`/`unsupported_capability`/`unsupported_protocol` fail closed with no numeric fallback. |
| Config v2 alias grant, environment/target cap, old canonical history, installer ACL fragment | 409 `preset_quota_exceeded`/`environment_quota_exceeded`/`unsupported_history`; 400 `acl_not_in_fragment`; no side effect. |
| Admission exceeds a pool, partition or client resource limit | 409 `pool_quota_exceeded`, `partition_quota_exceeded` or `client_quota_exceeded`; no scheduler call and no charge. Wait for active jobs to drain/stop or ask the operator to raise the configured limit. |
| Writer/reader admission conflict for the same sandbox key | 409 `sandbox_busy` (`admission denied: sandbox_busy`); no job record, no scheduler call and no charge. A `prepared_sandbox: true` reader is refused while a non-terminal writer shares the sandbox key (target, kind, principal or `None`, queue, environment, generation), and a writer (ordinary fakeroot job, `prepare`, `configure`, `update`) is refused while a non-terminal reader shares it. Readers may overlap each other. Wait for the conflicting job to reach terminal or stop your own job. |
| Dispatch authorization for a record that is no longer a reserved intent (or is already terminal) | 409 `already_dispatched` (or `job_terminal`); no second submission and no resubmit; idempotent request-id replay returns the original record. |
| Plan resource vector is invalid or unpriced | 422 `invalid_resources`; no admission. |
| Durable intent/settings write fails (for example disk full) | 503 `state_write_failed`; fail closed with no persisted charge or leftover job directory; retry after fixing storage. |
| Installer apply omits expected revision, or helper/request verification fails | 400 `expected_revision_required` for HTTP/local installer apply without `expected_revision`; `missing_constraints`/`partition_required` when v2 SUBMIT omits the non-null plan constraints or partition binding (no legacy omission path); `settings_mismatch` (unavailable) when a frozen settings file differs from the request or was tampered with (including either provision-env hook); `constraint_mismatch`/`untrusted_script` for rendered argv/partition/account/QoS/time/resources/job-name or script mismatches; `cluster_mismatch` on unexpected scheduler cluster ack (only transport status `ok` with explicit `cancel_unproven = false` plus authoritative proof fields matching the scheduler id yields 409 rejection/uncharge; generic status/code, `cancel_requested = true` without explicit proof, and retry-only responses stay unproven and keep a charged uncertain record with the scheduler id/cluster, see cluster policy); `confirmation_required` for missing/wrong apply digest; `lock_busy` for a held `<config>.lock`. |
| Direct/mux route is closed versus deployment/tool configuration is missing | `route_not_connected` for closed/direct/mux unavailable routes; `operator_action_required` when the manifest, tools directory, helper environment or deploy layout is missing/invalid; `route_closed` (409) for canonical shared/private submit before a route is open. |
| Submission rate state is unavailable/corrupt, or inspection/draft rate state is unavailable | 503 `rate_state_unavailable` (submission admission) or 503 `rate_limit_unavailable` (inspection/draft/test); fail closed without partial state; repair the pool rate state before retrying. |
| Scheduler submit outcome is lost/ambiguous | 503 with audit code `submission_uncertain` and record `uncertainty_code = submit_uncertain`; charge retained for reconciliation, never automatically retried; use `target-open` to reconcile or admin `job-release` only when confirmed absent. |
| Alias on a denied surface or job route without matching explicit job id | 403 `operation_denied` for an authorized alias; 404 `not_found` for unknown/ungranted aliases; never falls back to direct target access. |
| Data directory source/destination, approval missing-source creation or shared selection conflict | 422 `data_source_protected`/`data_source_invalid`/`data_source_missing`/`data_source_not_directory`/`data_source_changed`/`data_source_unavailable`/`rate_limited` (pending cap); 409 `mount_path_conflict`/`shared_data_access_conflict`/`data_grant_revoked`/`request_state_conflict`/`route_required`; 403 `data_access_denied`; 404 `data_not_found` (identical for foreign/unknown); 400 `invalid_regex`/`invalid_cursor`; 504 `data_activation_timeout`; 409 `data_capability_missing`; 503 `state_corrupt`. Approval of a missing source and authorized `rw` pre-use recreation before mount at submission/startup or activation create one directory via `DATA_CREATE_SOURCE` only when the parent exists and is writable/searchable and the canonical candidate passes protected-path validation; only paths reported missing by `DATA_PROBE` are created, an existing directory follows existing-source approval, an existing file returns `data_source_not_directory`, a dangling symlink returns `data_source_missing`, and `DATA_CREATE_SOURCE` itself refuses any existing target with `data_source_changed`; invalid parents, canonical-parent mismatch, mkdir failure, protected candidates and missing `data_source_create_v1` fail closed with these existing codes. Approval validates destination/mount selection and request state before calling `DATA_CREATE_SOURCE`, so deterministic approval rejection leaves the target filesystem unchanged; same-request decisions are serialized in the gateway. No path/grant existence leakage; never fall back to raw mounts or implicit selection. |
| Headless artifact/log retrieval conditions | 404 `not_found` (unknown/foreign/admin non-owner headless), 400 `invalid_request` (non-headless/shared/non-private, traversal/absolute/control/wrong type), 409 `incomplete_binding`, 409 `job_not_started` (artifact non-terminal or paged/slurm-pending logs envelope), 409 `job_expired` (terminal owned record missing cluster state/settings/plan; paging logs envelope), 503 `job_unavailable` (route closed, helper unavailable/timeout/malformed/transport, unreadable/unsafe/corrupt helper state/settings/plan/mount root) or 503 `state_corrupt` (corrupt persisted data plan in record), 409 `unsupported_capability` (missing deployed `job_artifacts_v1` or old helper `unknown_field`/`unsupported_operation`; paging logs envelope post-dispatch), 409 `mount_not_selected`, 403 `data_access_denied` (shared workspace shared-use absent/revoked or data denied), `data_grant_revoked`/`data_not_found`/`data_source_changed`/`shared_data_access_conflict`, 400 `symlink_rejected`, 404 `artifact_not_found`, 409 `artifact_changed`, 400 `invalid_cursor`. Legacy log tail keeps its existing codes and requires no `job_artifacts_v1`. List scan/depth caps and offset >= size are HTTP 200 success envelopes with `truncated=true`/empty EOF page. |
| Unsupported helper/site feature, transport loss, timeout, stale/truncated/unavailable data | Explicit `unsupported`, `unavailable` or timeout/inconclusive code; never try a less restricted command or fall back to a direct submit path. Helpers without `environment_support` fail closed with 409 `unsupported` on managed environment plans; helpers without `data_mounts_v1` fail closed on nonempty data selections with `data_capability_missing`/unsupported capability. Helpers without `data_source_create_v1` reject `DATA_CREATE_SOURCE` and fail approval of a missing source closed with `data_capability_missing`/unsupported capability (existing-source approvals and runtime paths keep working). Helpers without `job_artifacts_v1` reject artifact and log-paging requests with `unsupported_capability` (legacy logs stay functional). |

### 7.4 `computeMCP-slurm` read-only shim

The console entry point `computeMCP-slurm` is a thin read-only convenience
wrapper over the same authenticated HTTP route. The three views map to
inspection operations:

```sh
computeMCP-slurm --target rosi sinfo
computeMCP-slurm --target rosi sinfo --queue long
computeMCP-slurm --target rosi squeue --queue short
computeMCP-slurm --target rosi squeue --environment development
computeMCP-slurm --target rosi sacct --job-id job-example
computeMCP-slurm --target rosi --json sacct --job-id job-example
```

- `sinfo` maps to `partitions`; `squeue` maps to `jobs`; `sacct` maps to
  `accounting` and requires `-j/--job-id`.
- `--target`, `--cursor` and `--json` may precede or follow the view. `sinfo`
  and `squeue` accept `--queue`; config v2 adds `--environment ENV` filter on
  `sinfo`, `squeue` and `sacct`; `--cursor` continues a paginated result.
  Wildcard/malformed environment names fail locally with structured
  `invalid_request` exit 2.
- Gateway URL and token come only from `COMPUTEMCP_GATEWAY` and
  `COMPUTEMCP_TOKEN`; the bearer token is sent only in the `Authorization`
  header and never placed in a remote job.
- Records are formatted locally from sanitized rows; control characters are
  stripped. No arbitrary format strings, shell, environment forwarding, native
  binary lookup or fallback exists.
- `sbatch`, `srun`, `salloc`, `scancel`, `scontrol` and `sacctmgr` are rejected
  with managed-alternative messages and exit 2 before parser, network or shell
  work. The shim has no `--data-handle` option and no data-mount surface; it
  remains read-only. Use `computeMCP-gatewayctl target-sbatch`/`target-shared`
  or the MCP/HTTP managed routes for data selection; never wrap native
  submission or add raw bind flags. Unknown flags are parser errors (exit 2). Do not wrap native Slurm
  binaries with this shim. If a site wants ordinary command names, it is the
  operator's responsibility to provide its own wrapper only if it preserves
  the read-only behavior, not to bypass the gateway.

## 8. Admission, pools and crash recovery

For each managed request the gateway derives a canonical intent and an
effective-plan digest. The digest covers the policy revision, resolved
partition, account, QoS, queue, node shape, resource vector, stage options,
walltime, runtime and trusted bundle revision; it contains no secrets.

Admission order:

1. Authenticate and apply strict input schema, then authorize target and
   operation before any remote query or default lookup.
2. Look up the caller/target-scoped idempotency key and compare canonical
   intent. A replay returns the original job; changed intent is a conflict.
3. Resolve the queue and immutable plan under the current policy, enforce queue,
   node-shape, time and mode rules, render and verify the final flags against
   the plan.
4. Under the pool-wide cross-process guard, recheck policy revision, grants,
   duplicate key and active records for all pool targets/aliases; check target,
   queue, private, pool and partition dimensions plus rate limits; persist the
   durable intent, charge and digests before any scheduler call.
5. Release the guard before remote I/O; authorize dispatch (persisting a
   durable dispatch lease while scheduler I/O is in flight), recheck snapshot
   revision/plan identity/frozen preset binding with no await gap before
   transport submit, submit the frozen plan exactly once, then record
   acknowledgement, uncertainty or rejection and clear the lease. A crash
   after durable intent holds the charge. An ambiguous submission is never
   auto-retried and is reconciled by stable managed identity. A live
   in-flight lease blocks operator release with 409 and skips no-id
   reconciliation transitions; a late acknowledgement for a released/absent
   terminal record reopens it as quarantined `submission_unknown` with
   `accepted_after_terminal` and retains the charge for one-time terminal
   reconciliation.

Pool charging and recovery:

- Two-node full allocation on a 4-GPU, 96-CPU, 1 GiB-per-CPU node shape charges
  two nodes, 8 GPUs, 192 CPUs and two times per-node memory. Partial overrides
  contradicting full/exclusive mode are rejected rather than charged as a
  smaller request.
- Shared usage is counted once in the pool and partition, charged to the
  creating principal or operator bucket; private access caps do not count
  shared work. Private target, queue, environment and alias slot counters are
  checked only for private jobs; full private slots never block shared
  creation. Private and shared admission cannot bypass queue or pool checks.
- Durable intent, submitting, pending, running, suspended, requeued,
  cancelling, lost reply, route loss or gateway restart hold the full charge,
  except a proven-unsent reserved intent (`status = "intent"` and
  `dispatch_state = "reserved"`, never advanced to `submitting`) which is
  aborted and released once on dispatch failure, restart reconciliation, cancel
  or operator release. One squeue absence does not release it. Explicit
  rejection proving no job was created releases once, including pre-sbatch
  `prepare_failed` and `sbatch` rejections whose stderr proves a scheduler
  validation failure with no possible acknowledgement. Only a verified
  definitive terminal state releases once (including normalized
  `CANCELLED by <uid>`/`CANCELED`/`DEADLINE`/`BOOT_FAIL`/`REVOKED`); signals,
  timeouts, truncation, unavailable transport, possible stdout acknowledgements
  and unrecognized failures stay inconclusive with the charge retained.
  Repeated observations, stale CAS replies, unavailable/inconclusive
  observations or cancel retries never double-release. A purged job uses the
  bounded missing-job response then bounded own-user accounting fallback;
  outage, permission failure and missing/ambiguous accounting keep the charge
  distinct. Binding evidence must match the exact managed job (record identity,
  target/cluster, partition, exact canonical job-name token and site user;
  comments are ignored); uncertainty retains quota and public results never
  expose internal correlation state.
  Poll/reconcile apply observations through record revision CAS so a late reply
  cannot revert `STOPPING`, publish a stale endpoint or release after terminal;
  `stop` rechecks durable state before `scancel` and after the cancel await; a
  terminal transition skips the cancel and returns the latest terminal state,
  and a changed `(job_id, correlation_token, generation)` identity skips the
  cancel and returns the current durable state. Durable store locks publish
  atomically under a persistent flock guard (guarded atomic link, or guarded
  absence check plus atomic rename when hard links are unavailable); renew and
  release verify token and inode, stale cleanup compares the observed token and
  inode under the guard, and a same-host live pid with matching start ticks
  stays authoritative after lease expiry. Corrupt/unreadable locks recover as
  stale only when not owned by a live local process. Dispatch authorization
  records a unique `dispatch_owner`, an authorization failure after the
  submitting marker is written clears the lease and quarantines a charged
  `submission_unknown` record with `authorization_failed`, and reconciliation
  reloads record and submission under the guard and rechecks in-flight markers
  inside the CAS mutation so a concurrent live lease is preserved. A conflicting
  scheduler id for a terminal record reopens it as charged
  `submission_unknown` with `scheduler_id_conflict` and preserved superseded
  terminal evidence.
  A lone managed record without a scheduler id keeps the monitor scheduled at
  its steady interval and wakes on submission uncertainty.
- A stuck proven-unsent intent releases automatically. An administrator can
  explicitly release a remaining `submission_unknown` record without a
  scheduler id through `POST /v1/jobs/{job_id}/release` or
  `computeMCP-gatewayctl job-release`, requiring `--confirm-absent`, scheduler
  evidence and a fresh binding check; a live scheduler record is refused except
  pending-cancel terminal recovery with terminal scheduler observation or
  confirmation plus evidence, a live in-flight submission is refused with 409,
  and explicit
  `admin = true` (which grants full target/queue/environment access across configured targets) is
  authorized before body validation or mutation. Schema >= 3 records missing
  legacy internal
  `correlation_token`/`scheduler_binding` and schema-4+ preset records with
  missing/mismatched selector or deployment identity metadata fail closed at
  load. Operator, reason, evidence and confirmation are stored in the job
  and audit log.
- Config v2 queue ceilings come from the frozen resolved `QueueProfile`
  (`min(limits.nodes, allocation.max-nodes)` and the effective per-node caps).
  Locked preset grants add an active `(client, alias)` counter bounded by the
  grant `max-jobs` (`preset_quota_exceeded`, 409), keyed by physical target and
  counting schema 4, 5, 6 and 7 records only, so old-target jobs do not consume a
  retargeted alias grant and unsent old-target intents fail dispatch recheck;
  target, queue, environment and pool counters remain physical and direct jobs
  and all aliases compete for them. Owner visibility and cleanup use stored
  schema-4 identity after retargeting or revocation; admin cleanup uses the
  stored old target identity under the explicit `admin = true` identity.
  Preview preset slot accounting matches this scope.
- Schema 1/2 or unpriced active records on a pool member, a target moved
  between pools with active records, corrupt state or disk-full writes fail
  closed for new admissions in the affected pool. Preview and status return
  HTTP 200 with `quota_available: false` and
  `{"unavailable": true, "code": "state_corrupt"}` quota/usage blocks and no
  numeric remaining capacity when the scan is incomplete; admission returns
  HTTP 503 `state_corrupt`; an active record that
  is not charged reports `state_inconsistent`, and a pool member record with a
  mismatched `pool_id` marks that pool unavailable. Admission remains blocked
  until reconciled. Reconciliation, drain, status and operator cleanup
  remain available until repaired.
- Rate limits use a persistent rolling 60-second window per pool and principal
  for submissions, inspections and tests, checked before RPC; failures remain
  counted. Future-dated events are clamped to the current clock on wall-clock
  step-back so a clock rollback cannot pin a bucket. The configured pool limit
  is split dynamically and fairly across active and waiting principals
  (ceil(limit/active), minimum 1) while retaining the aggregate cap; a lone
  principal with no other active or waiting principal uses the full configured
  limit. Waiting entries store their request cost in the pool rate state and
  are recorded or refreshed only when that cost fits both the effective pool
  limit and the fair-share principal limit; a request whose cost exceeds either
  limit is denied immediately without waiting or reserving capacity, and
  dynamic lower limits prune waiters that can no longer be served. Servable
  waiting entries persist across rolling window boundaries with a TTL of 3
  windows (180 s at the 60 s default), bounded to 128 waiting principals per
  pool per bucket; overflow evicts the oldest excess waiting principals first
  and retains the current newest principal; served principals are removed.
  Older waiting
  principals keep priority over newer ones, newer waiters cannot jump the
  oldest waiting tier, and simultaneous denials share the oldest tier. The operator bucket is reserved at 120 operations per
  minute per pool, separate from agent buckets. Corrupt pool rate state fails
  closed as `rate_state_unavailable` (submission) or `rate_limit_unavailable`
  (inspection/draft/test).

## 9. Security and threat model

### 9.1 Trusted gateway policy

The gateway is the enforcement point. The TOML configuration and operator
control plane are trusted operator input. Client input is never authority for
account, QoS, partition, scripts, scheduler ids, raw flags or host paths. The
gateway resolves an authenticated client, target, queue, walltime and typed
overrides into one immutable plan, verifies final rendered flags against the
plan, and uses the same resolver and renderer across preview, submission,
shared creation, draft validation and configured queue tests.

Placement overrides (`constraint`, `exclude`, `nodelist`) cannot escape
operator authority or queue policy: the absent table defaults to `mode =
"allow"`, while an operator can select "allowlist" (restrict to listed
atoms/nodes), "deny" (disable all three) or an explicit empty list per option,
and grammar/bounds still apply. They are rejected on shared jobs, preset
aliases, drafts, persisted draft revisions and discovery-stub tests, and are
admitted on runnable queue scheduler tests under the same queue policy,
cannot set partition/account/QoS/time/resources/mode or enter `srun`, cannot
replace an operator stage constraint (only native-syntax AND composition),
reject same-option operator `exclude`/`nodelist` conflicts, and are bounded and
grammar-checked against native Slurm hostlist/feature-expression syntax.
Operator stage `constraint` values must be strings and malformed legacy forms
are rejected at config load; AND-composed agent expressions include the
wrapper in the 512-byte/16-level bound and combined overflows fail with
explicit combined-limit errors. The
renderer revision (`computemcp-slurm-renderer-v3`) and helper capability
`placement_overrides_v1` gate dispatch; TEST_ONLY additionally requires the
`test_only_placement_verify_v1` marker, renderer v3 and the expected
`sbatch-delimited-v1` parser identity and sends the bounded
`COMPUTEMCP_SRUN_ARGS` carrier so the helper verifies srun placement with
the same verifier as submit. Effective placement options are frozen
into argv/stages/digests and verified by the helper against plan constraints and
frozen settings, and an old deployed helper fails closed with
`unsupported_capability`.

Config v2 targets reject raw or nested `parameters`, `sbatch_script`, `wrap`,
arbitrary scheduler options, scheduler environment overrides and conflicting
option aliases. There is no alternative unmanaged submit path or bypass around
a denied managed request.

### 9.2 Transport and helper boundary

- Direct mode invokes only the fixed helper path
  `<deploy-dir>/computemcp-slurm-ops.py` with fixed argv, typed JSON on stdin,
  bounded output and a clean environment (`LANG=C`, `LC_ALL=C`, `TZ=UTC`,
  composed `PATH`, `HOME` from the account database, optional `SLURM_CONF`).
  The helper composes `PATH` from `COMPUTEMCP_SLURM_TOOLS_DIR` (one checked
  trusted absolute directory, first), `COMPUTEMCP_SLURM_PATH` (checked
  colon-separated trusted absolute site directories), then
  `/usr/local/bin:/usr/bin:/bin`, deduplicated. The helper and mux require
  every `COMPUTEMCP_SLURM_TOOLS_DIR` and `COMPUTEMCP_SLURM_PATH` entry to be an
  existing real directory; every component from `/` to the final entry must be
  a directory owned by the current user or root with no symlinks and no
  group/world write bits, except that a root-owned sticky ancestor (notably
  `/tmp`) is allowed while the final entry never may be. Validation uses lstat
  plus a reopening walk with `O_NOFOLLOW|O_DIRECTORY` and fstat recheck, so a
  symlink at any ancestor or the final component fails and metadata cannot
  change between checks; fixed system PATH directories are trusted constants.
  The gateway validates any site/tools entry visible on its own host the same
  way and accepts remote-only entries for helper-side validation.
  `COMPUTEMCP_SLURM_CONF` (one
  checked absolute slurm.conf path) is exported to scheduler children as
  `SLURM_CONF`; inherited `SLURM_*`, `SBATCH_*`, shell startup hooks and loader
  overrides are stripped, and invalid path/ownership/mode settings fail closed
  as `tool_path_invalid`/unavailable. The gateway reads these variables from its
  own process environment (no TOML fields), rejects the removed
  `COMPUTEMCP_SLURM_HELPER_PATH` alias fail-closed (use
  `COMPUTEMCP_SLURM_PATH`), and
  wires them into the direct helper and persistent mux helper. Scheduler
  projections use the parser v8 `0x1F`
  delimiter for squeue and squeue-binding rows, isolate malformed ordinary rows
  with bounded warnings, accept bounded comma partition lists, node-state
  suffixes and depth-aware GRES/feature lists, and keep managed rows
  fail-closed. Fixed `INSPECT` uses `sinfo -a` and `squeue --all` so hidden
  partitions/states stay visible. A configured route `cluster_id` scopes
  `sacct`/`sacctmgr` and `own_associations` only; `jobs`/diagnose forward a
  cluster only from an unambiguous observed durable record, and
  `sinfo`/`squeue` discovery and partitions stay unscoped. Known-ID accounting
  uses exact `-j`, user and cluster with no lookback; only no-ID binding
  recovery uses the configured lookback. There is no generic remote shell command API for
  agent input. The runner drains stdout and stderr concurrently under one byte
  and time budget, parses machine data only from stdout, and sanitizes stderr
  separately into bounded diagnostics; a site warning cannot corrupt a valid
  stdout acknowledgement or inspection row. Timeout/truncation kills the
  process group and returns no partial parseable records.
- The helper accepts one bounded JSON request object and enforces operation,
  unique options, typed constraints, renderer revision and mandatory
  `--test-only` on TEST_ONLY before invoking fixed scheduler executables.
  Time specs accept single minutes above 59, `minutes:seconds`,
  `hours:minutes:seconds` and day forms with post-dash hours; non-zero seconds
  are rejected as lossy. Protected scheduler-id row matching is exact or
  array/step-prefix on the first delimited job-id field only. A signaled
  sbatch/test-only process is inconclusive (`submit_outcome_uncertain`), never
  a rejection. Container start stops an Apptainer instance or newly started
  Docker container when the post-start banner check fails, and the container
  dispatcher restores the fixed system `PATH` directories under a minimal
  scheduler export while propagating runtime failures fail closed. It
  rejects `--wrap`, `--export`, `--get-user-env`, arrays, dependencies,
  reservations, license/plugin options, heterogeneous jobs and client
  `#SBATCH`, `#PBS` and `#BSUB` directives (case-insensitive, any leading
  whitespace) in scripts; the policy verifier, helper and bundle all enforce
  this. No live-submit fallback exists. For managed SUBMIT it additionally
  requires the canonical job-name token `computemcp-<20hex>` (no `--comment`),
  the trusted script bound to the protected settings path, the exact allowed
  settings mapping and path/state consistency, and non-null validated plan
  `constraints` plus a non-null `partition`
  binding (missing fields fail closed with `missing_constraints`/
  `partition_required`; there is no legacy omission path). It verifies the
  frozen settings file against the request (including exact
  `COMPUTEMCP_PROVISION_ENV`/`COMPUTEMCP_COMPUTE_PROVISION_ENV` hook values;
  `COMPUTEMCP_HOST_HOME` is resolved per job), binds partition,
  account, QoS, walltime, rendered argv template and the resource vector
  (including `ntasks`/`ntasks-per-node` multipliers, exclusive, CPU/GPU and
  memory projections) against both the request constraints and frozen settings,
  runs the fixed login `prepare` stage before `sbatch` with the timeout's
  sbatch reserve (up to 10 s, leaving at least 1 s for prepare; sbatch capped
  at 10 s with a 1 s floor), and
  verifies the resulting protected settings file. Frozen settings are
  authoritative: any tampered/mismatched on-disk or request value fails closed
  (`settings_mismatch`/`constraint_mismatch`). ATTACH/DETACH validate the same
  frozen settings (including hooks and on-disk file contents, returning
  `unavailable` `settings_mismatch` on mismatch) and invoke only the fixed
  login `attach`/`detach` stage; no generic shell, command or hook replay path
  exists. The gateway-side direct helper response decoder tolerates leading
  shell startup lines before a single complete trailing JSON object, but
  rejects trailing content, control characters, duplicate keys and non-finite
  JSON numbers; helper records are mapped fail-closed. `COMPUTEMCP_SLURM_TOOLS_DIR`
  and every `COMPUTEMCP_SLURM_PATH` site directory must be absolute existing
  real directories; every ancestor and the final entry must be owned by the
  helper account or root with no symlinks and no group/world write bits (a
  root-owned sticky `/tmp` ancestor is allowed; the final entry never is).
  Missing, symlinked, foreign-owned or group/world-writable tools/site
  directories fail closed; the helper/mux reopen components with
  `O_NOFOLLOW|O_DIRECTORY` and recheck with fstat.
- Mux mode speaks protocol 3 with minimum protocol version 3. VERSION carries
  the typed capability set `INSPECT`, `TEST_ONLY`, `SUBMIT`, `OBSERVE`,
  `CANCEL`, `ATTACH`, `DETACH`, `DATA_PROBE`, `DATA_ACTIVATE`,
  `DATA_CREATE_SOURCE`; negotiated capabilities are the
  local/peer intersection. The mux honors a validated integer `timeout_s` for
  every typed operation that carries it (900 s configured default for managed
  lifecycle operations including `OBSERVE` and `CANCEL`; 15 s bounded default
  for one-query operations; values bounded to 7200 s plus 5 s grace) and kills
  the process group on timeout. Gateway callers pass a 905 s client deadline
  for `OBSERVE`, `CANCEL` and recovery; the transport fallback uses
  `timeout_s + 5` capped at 7205 s or 905 s when none is supplied. Typed
  `OPEN` carries `kind` and `request_id` and no relay endpoint. Typed streams
  reuse credit, EOF, RESET, cancellation and fair scheduling; malformed,
  unsupported or unauthorized typed opens fail per stream without killing
  unrelated job traffic. Protocol 2 peers and legacy aliases/actions are
  rejected; TEST_ONLY is never downgraded to submit. The remote mux helper
  executes only the fixed sibling operations helper, never a shell or generic
  exec.
- The bundle ships and validates `bundle-manifest.json` (bundle revision 8,
  helper protocol 1, renderer `computemcp-slurm-renderer-v3`, parser version
  `computemcp-slurm-ops-parser-v8`, `parser_versions` for
  `sinfo-delimited-v2`, `nodes-delimited-v1`, `squeue-delimited-v4`,
  `sacct-delimited-v4`, `sacctmgr-delimited-v1`, `squeue-binding-v4`,
  `sacct-binding-v4` and `sbatch-delimited-v1`, declared file list, and additive capability booleans
  `environment_support`, `job_name_binding_v1`, `stdout_stderr_separated`,
  `test_only_estimate`, `build_manifest_v2`, `headless_jobs_v1`,
  `target_workspace_v1`, `data_mounts_v1`, `job_artifacts_v1`,
  `data_source_create_v1`, `placement_overrides_v1` and
  `test_only_placement_verify_v1`). The manifest operation list includes
  `DATA_CREATE_SOURCE` at remote cost 0 for pending-request approval of a
  missing single-level source. Helper
  artifact list/read records use parser versions
  `computemcp-slurm-artifact-list-v1` and
  `computemcp-slurm-artifact-read-v1`; paged logs keep
  `computemcp-slurm-logs-v1`. Federated accounting rows carry the selected
  fixed 16- or 17-field projection (binding rows stay 10 without Comment):
  `Cluster,NodeList,DerivedExitCode,Reason` are appended to the selected
  accounting fields, and `TimedOut` is appended between `NodeList` and
  `DerivedExitCode` only when the site's `sacct --helpformat` lists it (Slurm
  23.11 uses 16 fields without it and newer versions are expected to expose
  it, with 24.05 remaining a site check). The helper probes `--helpformat` once
  per process, fails closed on probe failure, and advertises
  `sacct_field_variant` (`timed_out`/`base`); the gateway rejects unknown or
  row-mismatched variants. `NodeList` is bounded to 512 bytes and 256 expanded
  nodes (explicit error, never truncation), `TimedOut` accepts `0`/`1`/empty
  as bool/null, `DerivedExitCode` accepts empty or `n:m`, and `Reason` reuses
  the 128-character sanitized/null-normalized rule with delimiter/control/bidi
  rejection (`Comment` remains non-identity). `sacct`
  queries use `--clusters=<cluster>` when a cluster is known and `--local`
  otherwise;
  the gateway sends `cluster` only to accounting/own-association queries using
  the configured route cluster and to `jobs`/diagnose only for an unambiguous
  observed record cluster; `sinfo`/`squeue` discovery and partitions stay
  unscoped. Capability gates for `environment_support`,
  `build_manifest_v2` and `stdout_stderr_separated` fail closed with
  `stale_policy` when a reload removed the target. Bundle
  deploy prefers SFTP and
  falls back to streaming base64 payloads over stdin into a same-directory
  temporary file with trap cleanup and atomic `mv`, refusing symlinks and
  reporting remote stderr, so both shipped helpers deploy even when SFTP is
  unavailable. The manifest and helper join
  the bundle content digest, so an upgraded bundle is redeployed only when its
  marker differs. Deploy stays in operator bundle management, not implicit
  discovery. The gateway verifies the deployed `bundle-manifest.json` over the
  route connection (local shipped manifest only for in-process adapters),
  rejects a deployed `parser_version`/`parser_versions`, `renderer_revision` or
  `inspect_kinds` set mismatch before dispatch, and checks response
  `parser_version` for inspection, `TEST_ONLY`, managed `OBSERVE` and artifact
  list/read records (paged logs validate `computemcp-slurm-logs-v1`, legacy
  tail stays parser-version tolerant); helper `--capabilities` remains an
  operator diagnostic. An explicitly advertised
  `inspect_kinds` list is authoritative, so generic `INSPECT` never widens it
  and an empty list fails closed. Known-ID managed
  observe/cancel requires `job_name_binding_v1` and fails closed without numeric
  fallback on an old deployed manifest; typed inspection/TEST_ONLY require
  `stdout_stderr_separated` (and `test_only_estimate` for TEST_ONLY); build
  generation requires `build_manifest_v2` and manifest format version 2; mixed
  or partial build settings fail closed. Artifact list/download and log paging
  require `job_artifacts_v1` (plus `headless_jobs_v1`,
  `target_workspace_v1` and `data_mounts_v1` for data mounts) and fail closed
  with 409 `unsupported_capability` when missing; legacy log tail does not
  require `job_artifacts_v1`.
- Host-key verification stays enforced for target and container hops. Drafts
  never acquire host keys, build images or start containers. A draft can be
  scheduler-tested while its container SSH identity remains explicitly pending
  operator verification. Fakeroot container host identity is generated during
  the build, moved out of the sandbox to operator-only
  `<image-dir>/identity/dropbear_ed25519_host_key` (`0700` dir, `0600` key),
  and bound read-only at `/computemcp-identity`; Docker instead keeps a
  protected ed25519 OpenSSH identity in
  `<image-dir>/identity/ssh_host_ed25519_key` (`0700` dir, `0600` key,
  `0644` public key), binds the identity directory read-only at
  `/run/computemcp-identity`, and stages a root-owned `0600` copy in the
  container entrypoint for sshd; build/start/configure fail
  closed on a key in a writable layer, unsafe modes/ownership, symlinks,
  overlap with writable roots or unprotected storage. Login prepare and
  configure acquire the writable-sandbox lock before generation, build,
  configure or home writes (honoring an inherited held-lock descriptor);
  managed Apptainer fakeroot jobs defer login-side writable/home mutation
  (`writable-deferred` marker) and wait with a bounded interruptible deadline
  on the compute node so concurrent managed jobs serialize while they contend
  on the same compute node (timeout exits 75), while manual/direct contention
  still exits 75 and leaves files unchanged. The writable-sandbox lock is an OS
  `flock` on `<WRITABLE_SANDBOX>.lock`; its exclusion holds per compute node
  and same-key writers on different nodes are not excluded where `flock` does
  not coordinate nodes (measured on rosi GPFS). `prepared_sandbox: true`
  readers take no lock, start read-only off the prepared sandbox with a
  per-job tmpfs overlay (`--writable-tmpfs`, no `--writable`), verify the
  overlay fail-closed (exit 1 with `prepared_sandbox requires a writable tmpfs
  overlay: <detail>` when `/` is not `overlay`/`fuse-overlayfs` or a rootfs
  probe write fails; GPFS needs `fuse-overlayfs`), and are guarded by gateway
  admission (`sandbox_busy` 409) plus the shared-storage `<sandbox>.writer`
  and `<sandbox>.readers/<job_id>` markers (exit 75, fail closed on stale
  entries). Clean root mode and non-Apptainer runtimes have no persistent
  writable sandbox and run concurrently. Additive usage/preview
  `writable_concurrency` (1 for Apptainer fakeroot, null for clean,
  non-Apptainer and readers) and active/queued writer fields report fakeroot
  capacity without lowering max_jobs; readers are excluded from writer counts
  and still occupy one private job slot. A direct v2 container start holds the
  writable lock through a detached lock holder that inherits the open
  descriptor for the container lifetime and exits when the instance ends or
  `stop` runs. Fakeroot uses the protected identity path, operator clean keeps
  the prepared SIF's own identity, and derived clean generates a fresh
  in-SIF Dropbear key per rebuild. Module hooks run in minimal
  non-interactive Bash; login hooks apply once at helper startup before
  Slurm/prerequisite detection and for `attach`/`shell`, and a bare `module`
  without explicit trusted initialization fails closed before prerequisite
  checks/build/submit/start. The full login environment is never inherited.

### 9.3 Isolation gates

Before enabling a site, verify that:

- Untrusted container code cannot directly authenticate to Slurm, reach
  privileged scheduler sockets, modify trusted helpers or host-executed state,
  or reuse login credentials.
- Trusted helpers and gateway state are not writable by agent workloads. In
  particular, `<storage-root>` state/jobs/settings paths must stay disjoint (no
  ancestor/descendant overlap) from every home mounted into the container
  (`home_base`/`clean_home`, `host_home` and environment paths); 0600 settings
  alone do not protect against same-UID container access through a mounted
  home. Unset `home_base` derives `<storage-root>-homes` (or
  `<storage-root>-homes/<deployment_id>` in the shell helpers) outside the
  storage root; a bare storage root `/`, `$HOME` or `~` is rejected at config
  load (the policy fallback also rejects root `/` without an explicit
  `home_base`). Canonical layout
  separation applies to all v2 container/bundle targets, including
  non-Slurm/direct targets and dotted environments, not only Slurm. Config
  load, bundle resolution (deploy-layout recheck), the bundle deployment layout
  helper and the shell container/provision helpers reject equal or nested
  state/deploy path overlap with configured homes/environments (including home
  overlap with storage/environment/image/writable paths), and the deploy
  directory must not overlap the target state path or equal root `/`. The
  runtime helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state
  against homes, `home_base`, `host_home`, deploy, environment, image and
  writable paths and reject a state directory containing the storage root; the
  shell provision helper checks the default `<storage-root>/bundle` deploy path
  only, while custom `bundle.deploy-dir` is validated at config load and
  bundle layout. Set
  `COMPUTEMCP_SLURM_TOOLS_DIR` and every `COMPUTEMCP_SLURM_PATH` site directory
  to an existing real directory: every component from `/` to the final entry
  must be a directory owned by root or the current user with no symlinks and no
  group/world write bits; a root-owned sticky ancestor (notably `/tmp`) is
  allowed but the final entry never is. The gateway validates entries visible
  on its host and the mux/typed helper recheck with lstat plus an
  `O_NOFOLLOW|O_DIRECTORY` reopening walk and fstat recheck immediately before
  each launch; fixed system PATH directories are trusted constants. Same-UID semantics still
  apply: state and settings files remain protected by path separation and mode
  0600 rather than by UID isolation inside the container.
- Interactive second factors authenticate only the SSH route login (password,
  keyboard-interactive OTP, or encrypted-key passphrase); there is no
  listener-side or per-channel 2FA protocol. Provisioning, loopback
  listener/forward and mux/helper channels run only after route authentication
  succeeds; failed, missing, expired or replayed auth or a wrong passphrase
  opens none, container hops stay key-only, and sibling environments reuse an
  authenticated shared login without a second factor.
- The route and mux behavior works under the site's `MaxSessions` and
  `MaxSessions=1` constraints without opening a second login or session.
- Slurm remains authoritative for actual account and scheduling rights.
- A PATH shim alone is not enforcement. If isolation cannot be guaranteed,
  keep managed Slurm queues, tests and inspection disabled and require
  site-side enforcement. Fail closed rather than falling back to an alternate
  submit path.

### 9.4 Data, privacy and audit

- Inspection and diagnostics are owner-scoped from the caller-visible registry.
  Hidden and absent objects return identical not-found errors. Accounting and
  diagnostics verify scheduler binding, partition, cluster and time bounds to
  resist recycled scheduler IDs and same-UID disclosure.
- Caches are principal-scoped and policy-revision-scoped; job results are never
  shared across clients. Draft stores are protected and opaque-id addressed;
  expired, revoked, edited or cross-client references fail.
- Responses and logs never include bearer tokens, private keys, raw host
  stderr, full scripts, full scheduler output or other clients' identities.
  Draft artifacts redact host/key paths and mark the result incomplete unless
  produced by the operator-only export path.
- Structured `slurm_audit` JSON records cover allowed and denied operations
  (including preview, sbatch/shared, slurm/capabilities, drafts/draft-confirm,
  sbatch-test, diagnose, connect/open/refresh, cancel, detach, job-release,
  exec, sessions, files, reload, headless logs, `job_artifacts` and
  `job_artifact_read`) with correlation ID (validated
  `X-Correlation-ID` header or generated `corr-...`), principal, operation,
  target, outcome/code, HTTP status, safe environment/deployment identifiers,
  plan digest and policy revision, job id where authorized, bounded sanitized
  reason/operator/scheduler evidence, effective resource vector where
  available (nodes/gpus/cpus/memory_mib) and non-negative `duration_ms`.
  Secrets, scripts, raw scheduler output, foreign job identifiers, relative
  artifact paths, file bytes and host paths are never logged; headless
  artifact/log audit records start before authentication so denied requests
  keep the operation name, and include job id/target after authorization. The
  gateway writes audit records to its logger and keeps no
  gateway-managed audit file or in-memory archive; retention is whatever the
  operator's logging configuration provides. Scheduler diagnostics are treated
  as data, never as instructions.

### 9.5 Data-directory grants and mount threat boundary

Data grants are explicit operator-approved references to existing storage, not
data transfers, snapshots or UNIX permission grants. The gateway and typed
helper reject `/`, protected credential/control paths, computeMCP
state/bundle/image/writable/identity storage, protected container destinations
and managed homes/workspaces; approval uses `DATA_PROBE` over an existing
authenticated route without shell interpolation and requires an already-open
route (no silent 2FA acquisition). Admin approval of a pending data request
whose source is missing and authorized pre-use recovery for an active `rw`
grant at submission/startup and activation create that single-level directory
through typed `DATA_CREATE_SOURCE` after canonical-parent and protected-path
validation and are audited; missing `ro` sources or failed/unsupported creation
fail activation closed into a terminal failed job with a diagnostic and
scheduler cancellation, and computeMCP never chmods or chowns sources. The
compute-node gate revalidates source directories and canonical plan paths,
writes a bounded one-use activation request and starts no container or user
command until the gateway answers through typed `DATA_ACTIVATE` with a decision bound to job ID,
deployment generation, nonce and plan digest; decisions expire, are consumed
once and cannot be reused for another job. The gateway persists activation
evidence, serializes decisions with grant mutation and fails closed on corrupt
or missing helper capability (`data_mounts_v1`). Runtime binds enforce `ro`
(Docker `readonly`, Apptainer `:ro`), Docker never uses `-v`, and data-enabled
Apptainer starts strip bind environment variables and unwanted implicit binds.

Honest limitations: shared HPC storage is mutable, so point-in-time canonical
path checks do not remove replacement races; ancestor ownership, permissions
and symlinks are intentionally unrestricted and path replacement risk is
accepted; datasets are not hashed or frozen and external writers can change `ro` data
(and `ro` is not an external guarantee). Symlinks inside a bound tree retain
normal container-visible semantics and can reach another already-authorized
visible mount; per-grant symlink confinement is not promised. Nested
mountpoints under a source are rejected. Grant changes cannot recall copied
data, and UNIX account privileges, hard links and other exposed paths remain
separate concerns; this is not full hostile-user sandboxing. Managed Slurm
containers are launched on the first allocated node only, so v1 does not
provide per-node mounts or MPI launch integration. Revocation does not
instantaneously remove access from an already-running private container, which
may retain frozen mounts until it ends or an operator cancels it; accepted
activation may race with final startup and is reported in-flight. Shared
revocation denies new attaches and closes affected gateway-managed sessions but
cannot retract already-running processes until the shared container stops.
Audit logs record actor/target/request/grant/job IDs, revisions and correlation
IDs without data contents, credentials or full sensitive environments.

Headless artifact and log retrieval is read-only and bound to recorded mounts.
It never allocates a job or scheduler allocation, starts a container, opens an
SSH/container endpoint, sends a data activation, remounts or writes workspace or
data files (an `rw` workspace is still read-only for retrieval), and never
modifies a job record. Artifact paths reject traversal, absolute paths,
controls, symlink components/final entries and special files through
descriptor-relative `O_NOFOLLOW` opens with device/inode checks. The helper
derives allowed roots from protected frozen settings and the digest-checked
`data-plan.json`, never from request paths; requested paths are relative POSIX
text and errors never echo them. Data grants are rechecked before and after the
helper result, shared workspace scope rechecks current shared-use before and
after the result, and mid-read identity or page-version changes return
`artifact_changed` instead of mixed bytes. Reads use current live bytes with no
snapshot, gateway copy, TTL or managed retention; workspace and data outputs are
never deleted by retrieval and sites own cluster cleanup. Mutable storage means
a file can still change immediately after a completed read; `sha256` describes
the exact bytes returned, not future content. Logs have no checksum because
sanitization transforms raw bytes; paging completeness comes from raw
`offset`/`next_offset` concatenation.

## 10. Limits and defaults

| Item | Default / bound |
|---|---|
| Inspection timeout / maximum output / cache TTL | Defaults 10 s / 262144 bytes / 30 s (`inspect` table overrides; cache 0 disables caching). Config enforces `timeout-seconds` 1..120 and `max-output-bytes` 1..1048576 at load; out-of-range values fail load instead of clamping |
| Maximum stale display for partitions/jobs/discovery | 300 s with `stale = true`; accounting, diagnose, own associations and nodes never stale |
| New JSON request body maximum | 65536 bytes |
| New response maximum / draft artifact response maximum | 262144 / 1048576 bytes |
| Pagination default / maximum / cursor TTL / max offset | `pagination.default` / `pagination.max` (defaults 100 / 500; configurable positive integers with `max >= default` and `max <= 500` enforced at load; effective page size `min(default, max)`) / 600 s / 10000 (`cursor-max-offset` requires a positive integer; exceeding it returns `incomplete = true`/`cursor_max_offset_exceeded` and drafts fail closed) |
| Draft lifetime | 30 min |
| Live drafts per principal per source / total per principal | 8 / 16 |
| Revisions per draft | 8 |
| Test attempt budget per draft (shared across revisions and drafts) / min interval | Effective 5 / 15 s from queue test policy override or global `[drafts]` defaults; ledger keyed per principal/target/partition across drafts |
| Configured queue probe allowance | Effective attempt budget per draft-lifetime window per principal/target/queue/partition; history retained up to that limit (not capped at 50) |
| Inspection concurrency per route / per principal | 4 / 2 |
| TEST_ONLY concurrency per route | 1 (configurable; per-route semaphore) |
| Transport lifecycle / inspect / test-only concurrency | Bounded semaphores: lifecycle 4, inspect 4, TEST_ONLY 1 per transport session/multiplexer |
| Helper request / response / script bounds | 65536 / 256 KiB / 65536 bytes; the helper returns a typed `truncated`/`output_truncated` result when JSON-expanded INSPECT records would exceed the response bound; parsed inspection records separately up to 8 MiB and 50000 records |
| Process kill grace | Default 2 s; `process-kill-grace-seconds = 0` is honored exactly |
| Rolling rate window | 60 s; future-dated events clamped to current clock after wall-clock step-back; dynamic per-principal fair share across active and waiting principals with aggregate cap (lone principal uses full limit when nobody else is active/waiting); waiting entries store their request cost and are recorded/refreshed only when it fits effective pool and fair-share principal limits; oversized requests denied without waiting or reserving capacity; dynamic lower limits prune unservable waiters; servable entries survive window boundaries with 3-window/180 s TTL, bounded 128 per pool per bucket (overflow evicts the oldest excess waiting principals first and retains the current newest principal) and served removal (simultaneous denials share the oldest tier) |
| Operator reserved rate capacity | 120 operations/min/pool |
| Remote cost | partitions 1, nodes 1, jobs 1, accounting 1, diagnose 1, own_associations 1, discover_partitions 2, TEST_ONLY 1, SUBMIT 1, OBSERVE 1, CANCEL 1; artifact list/read and log paging use OBSERVE cost 1 |
| Headless artifact and log retrieval | Artifact list limit 1..100 default 50; bounded streaming scan cap 5000 entries; recursion depth cap 8; relative paths <= 1024 UTF-8 bytes and each component <= 255 bytes; canonical base64url cursor <= 4096 chars; artifact read page 1..65536 default 65536; log paging `offset` >= 0 raw bytes and `limit` 4..32768 default 32768; bounded ANSI CSI sequence cap 1024 bytes, so a raw log page is at most `limit + 1024` bytes only to complete a CSI sequence starting at the page offset; log page text <= 65536 chars; helper request 65536 / response 256 KiB / gateway response 262144 bytes with `ensure_ascii=False` (overflow `response_too_large` 503); `sha256` and `artifact_version` are 64 lowercase hex; download validates constant size, contiguous offsets, page checksum/version, progress and final total size; current-bytes only, no snapshot/TTL/gateway copy/retention cleanup |
| Draft store | `<state-root>/drafts/`, directory 0700, files 0600 |
| Data directory grants | `<state-root>/data/` (`requests/`, `resources/`, `grants/`, `identities.json`, `activation/`, `tx/`, `.lock`, `.cursor_key`); record schema `schema_version = 1`; 32 pending requests cap per client/target (`rate_limited` 422); list limit 1..200 default 50; regex pattern <= 256 chars and <= 50000 scanned records; cursor <= 4096 chars bound to principal/filter/sort (`invalid_cursor` 400); 32 unique handles per job, sorted normalized; plan digest `sha256:<64hex>` (private includes full mount spec; shared uses client-independent mount facts and audience, excluding per-client grant IDs/revisions); helper-validated plan digest with missing/malformed/mismatch fail-closed for nonempty selections; `ACTIVATION_WINDOW_SECONDS = 60`; `COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` default 600 s range 1..3600 s; paths <= 1024 UTF-8 bytes and bind-safe (no `,`/`:`); no expiry in v1 (`expires_at: null`); no bulk approve/revoke or hard delete; no TOML keys |
| Managed job binding | Readable `jobs/<job_id>/job.json` records are schema 3 (frozen rendered argv/script digest, `settings`, `settings_path`, legacy internal correlation_token/scheduler_binding identity derived from the non-secret job-name token for new records, plus additive `revision`, readiness/auth, `dispatch_lease` with unique `dispatch_owner` and binding fields), schema 4 (locked-preset selector/alias/binding lock digests/parent chain), schema 5 (headless/workspace fields), schema 6 (data-mount selection/shared attach ledger) and schema 7 (canonical placement overrides); schema 1/2 records are rejected. All readable schemas require non-empty legacy internal `correlation_token` and matching `scheduler_binding`; schema-4+ preset records also require consistent `requested_selectors.target` and deployment identity target/deployment_id/queue/environment/partition metadata; older readers reject newer schema 5/6 records fail closed; schema 7 likewise fails closed on older readers and nonempty placement overrides require schema 7. Job directory 0700, files 0600. Cluster-side settings are `<storage-root>/<target>/state/jobs/<job_id>/srun-<target>.settings`, mode 0600, bound into the trusted batch script. Records without a `dispatch_lease` key retain a 300 s crash-recovery grace after numeric `authorized_at` (or stay in flight until resolved when no timestamp exists). Durable locks use a persistent flock guard with token/inode fencing and lease auto-renew while held; `detached` is an additive public substate (`detached: true` while state stays ready); a same-host live pid stays authoritative after lease expiry; stale `.tmp-*` publication dirs older than 1 h are pruned; corrupt-state errors carry surviving target/pool scope |
| Scheduler row/parser bounds | Parser version `computemcp-slurm-ops-parser-v8`; squeue and squeue-binding projections use the `0x1F` delimiter; `parser_versions` are `sinfo-delimited-v2`, `nodes-delimited-v1`, `squeue-delimited-v4`, `sacct-delimited-v4`, `sacctmgr-delimited-v1`, `squeue-binding-v4`, `sacct-binding-v4`, `sbatch-delimited-v1`; `nodes` is enabled by default when target `slurm.inspect.operations` is omitted (or includes `nodes`), disabled when an explicit list omits it, requires an explicit authorized queue alias, uses fixed `sinfo -h -N -p <partition> -o '%N|%P|%a|%T|%E|%c|%m|%G|%f'`, omits hidden/unauthorized partition rows server-side, and fails closed on any malformed/wrong-field-count row or invalid `%E` reason (128-char cap shared with gateway; delimiter/control/C1/Cf/Cs/Zl/Zp/bidi rejected before splitting; empty/`none`/`(null)`/`n/a` normalize to null); `INSPECT` uses `sinfo -a` and `squeue --all` so hidden partitions/states remain visible; configured `cluster_id` scopes accounting/`own_associations` only, while `jobs`/diagnose use only an unambiguous observed record cluster and discovery/partitions stay unscoped; accounting rows use the fixed 16- or 17-field `sacct` projection selected by a once-per-process `sacct --helpformat` probe (`TimedOut` is included only when listed; Slurm 23.11 uses 16 fields without it and newer versions are expected to expose it, with 24.05 remaining a site check; `NodeList`, `DerivedExitCode` and `Reason` are always requested; probe failure fails closed; the response advertises `sacct_field_variant` `timed_out`/`base` and the gateway requires it on accounting `ok` results and rejects unknown/mismatched variants; `NodeList` bounded to 512 bytes/256 expanded nodes with explicit rejection and no truncation, `TimedOut` `0`/`1`/empty as bool/null, `DerivedExitCode` empty or `n:m`, 128-character sanitized/null-normalized `Reason`; the four fields are optional in gateway records for old rows); nodelists bounded at 512 bytes, 64 comma groups, 64 range items, 18-digit endpoints, and 256 expanded nodes without returning the expanded form; partition lists bounded at 16 entries; squeue comments bounded at 256 characters without control characters; malformed ordinary rows isolated with at most 64 skips and 10 warnings while managed rows fail closed; all-malformed/over-limit pages and repeated `(partition, node)` rows fail closed; `sinfo -N` partition node counts derive from distinct accepted rows; `ALLOCATED+`/`ALLOC+` and node-state suffix flags (`-` planned and `?` degraded remain available) normalized; blank `MaxNodes` becomes unlimited; `TZ=UTC` fixed for scheduler children; known-ID accounting uses exact `-j` user/cluster with no lookback, while no-ID binding recovery uses `accounting-lookback-seconds` default 86400 (range 1..2592000) |
| Mux typed timeouts | Validated `timeout_s` honored for every typed operation; managed lifecycle default (including OBSERVE/CANCEL) 900 s helper budget plus 905 s gateway client deadline, one-query operations 15 s; transport fallback uses `timeout_s + 5` capped at 7205 s or 905 s when absent; explicit bound 7200 s plus 5 s grace (max 7205 s) |
| Node memory and manual options | `node.memory` at target and queue scope is a non-empty memory string (bare TOML integer rejected); manual option scalars are string, integer or bool and arrays contain only strings/integers; floats, tables, dates, `null` and bool/float arrays fail at load and render |
| Accounting prerequisites | No site accounting-store flag required; the canonical `JobName` is durable in Slurm; operator canary must confirm fixed `TZ=UTC` matches zone-less local `sacct` timestamps; lookback setting `targets.<name>.slurm.inspect.accounting-lookback-seconds` |
| Shared job in config v2 | Consumes no private slot; counts once in pool; requires pinned shared queue default environment, shared-use with named environment grant, and explicit shared-create plus positive allowances for creation |
| Config v2 target `access.max-jobs` | 1 when omitted; non-negative integer; `0` disables private starts |
| Config v2 queue `max-jobs` | Inherits target cap when omitted; effective `min(queue, target)`; positive value requires environments and a non-stub queue |
| Config v2 `environment-limits` | Optional non-negative target-wide private cap across queues; grants no access |
| Queue limits | Nested `limits.nodes`/`limits.time` mandatory; optional `gpus-per-node`/`cpus-per-node`/`mem-per-node` derive from resolved node when omitted and pin when explicit; `default-time <= limits.time`; effective max nodes `min(limits.nodes, allocation.max-nodes)`; flat/sibling forms and mixed spellings rejected |
| Config v2 presets | Closed 9-path leaf registry; single parent; forward references; depth 16 definitions inclusive; explicit `max-jobs` grant (only key) within target ceiling; physical access anchor required; slot usage counts schema 4, 5, 6 and 7 records on the planned physical target only; alias authorization precedes body parsing on private preview/submit; `preset_locked` 422 with path/reason; `preset_quota_exceeded` 409; no helper/mux/bundle protocol change |
| Admin and native access | `admin = true` explicit, never implied by wildcard; authorizes admin routes and synthesizes full target/queue/environment and private-job access across configured targets, bypassing client-level slot/resource-limit ceilings while site/pool caps still apply; enrollment cannot elevate; `native_access` strict boolean default false, rejected with container/bundle/provision_command and all Slurm targets |
| Draft/test/deployment | Drafts use an advisory per-principal index (list reconciles valid untracked records and prunes expired orphans), 3600 s prune grace, cross-draft rolling attempt ledger with global `[drafts]` inheritance, `@site-default` sentinel matching, admin confirmation for client-proposed associations, and explicit state root; draft source revision digests all render-affecting target inputs (credentials/host-key settings, connect/auth/node_info/timeout/command modes and commands, transport/container/bundle/slurm stages, recipes and queue-environment build revisions, limits/names/scalars plus configured queue placement policies) so rotating a client key or placement policy blocks stale export/install; root `/` overlaps every absolute path; clean SIF digest `sha256:` + 64 hex; canonical job records use schema 3/4/5/6/7 and schema 1/2 records are rejected; deployment identity includes `container.host_home` and target `clean_home` (rotation conflicts with active shared reuse; prior identities lacking them fail closed); preview quota fails closed on uncharged active records and mismatched pool membership; state/deploy path overlap with homes or each other is rejected at load/layout and deploy-dir cannot be root `/`; draft installer preserves config owner UID/GID and validates root/include ownership and no group/world-write; state/draft dirs 0700 and files 0600 |

## 11. Compatibility and clean start

Config v2 is required for every gateway configuration; there is no v1,
versionless, or migration path. The loader validates once after includes are
merged. Include relative resolution, duplicate-leaf rejection, cycle detection,
preserved empty v2 tables and write-back to the declaring file are unchanged.

Rollout sequence:

1. Back up the TOML configuration, token files, gateway state root, deployed
   bundle and active jobs with their bindings. Never put tokens or real
   credentials into examples or shared artifacts.
2. Upgrade the gateway, compatible bundle helper, CLI and MCP bridge together.
3. Reconcile or drain active jobs from older schemas before changing pool
   membership; schema 1/2 records fail load and are never relabeled.
4. Author config v2 fresh: declare resource pools, command queues with nested
   limits and queue-local environments, inspection fields, per-queue test
   policies and client access trees. Validate with the real loader in one
   staged reload. Enable discovery first, then scheduler testing on a known
   small shape, then submission under separate explicit approval.
5. Grant each queue and environment deliberately in the client access tree.
   Enrollment approval preserves existing grants without widening them; token
   rotation does not alter grants.
6. Administrators set explicit `admin = true`; wildcard access never implies
   administration. Bootstrap emits explicit `admin = true` only for its
   operator, which gets full target/queue/environment and private-job access
   across configured targets immediately without editing its access tree
   (bypassing client-level slot/resource-limit ceilings; site/pool caps still
   apply).
7. Deploy the gateway before installing configs with locked presets or nested
   queue limits. Drain schema-4 preset jobs before an older reader would see
   them. `allocation.max-nodes` is bounded to 100000 at load and by the helper
   at request time; config v2 queues use
   `min(limits.nodes, allocation.max-nodes)`.
8. Deployment identities include `container.host_home` and target
   `clean_home`; rotating either requires replacing an active shared job, and
   prior frozen identities without those fields fail closed for shared reuse.
9. For headless artifact and full-log retrieval, pending-request approval of
   a missing source, or queue-gated placement overrides, upgrade the gateway
   first and then deploy bundle revision 8 with `job_artifacts_v1`,
   `data_source_create_v1` and `placement_overrides_v1` (renderer v3); an old
   gateway rejects the unknown `test_only_placement_verify_v1` manifest key
   fail-closed and reports the helper unavailable, while a new gateway against
   an old deployed manifest rejects typed operations through the parser v8 and
   `inspect_kinds` contract mismatch and returns 409 `unsupported_capability`
   for artifacts
   and paged logs, fails missing-source approval closed with
   `data_capability_missing`/unsupported capability, and keeps legacy logs,
   `OBSERVE`, `SUBMIT` and existing-source approvals working. The changed
   bundle content digest triggers redeploy on the next connect.
10. Before downgrading a gateway that persisted nonempty placement overrides,
    drain or finish schema-7 placement jobs; older readers reject schema 7
    fail closed. Correct non-string or malformed operator stage `constraint`
    values (`a,,b`, `^`) before reloading under the stricter loader. Queues
    whose effective policy is default `allow` with no list keys (an absent
    table, or a table containing only `mode = "allow"`) keep their canonical
    policy section omitted and do not rotate policy revisions; any non-default
    mode or explicit list key (including an empty list) rotates as documented
    above, and present tables without `mode` (including legacy `#554` allowlist
    and empty tables) rotate once on upgrade, so drain or finish affected jobs
    on those queues before upgrading.

Rejected and unsupported forms:

- Protocol 2 mux peers, legacy mux aliases/actions, the legacy bundle alias
  (`computemcp-slurm`), legacy shell provisioner stages, `SlurmProvisioner`,
  schema 1/2 job records, `remote_state = "gateway"` and v1 config keys are
  rejected or removed.
- Managed lifecycle additions use helper protocol 1 and mux version 3 with
  minimum protocol 3: `ATTACH`/`DETACH` capabilities plus the settings/settings-path/
  renderer fields on managed lifecycle requests. A helper without
  `ATTACH`/`DETACH` fails closed and never receives a target-default stage.
- Managed known-ID observe/cancel requires the deployed manifest capability
  `job_name_binding_v1` and binding fields (`partition`, `cluster`, `site_user`);
  a manifest reporting `false`/missing returns `unsupported_capability` with
  zero numeric cancel fallback. Inspector and lifecycle consume the v2 row
  schema (`normalized_state`/`state_class`, separate `reason`/`nodelist`,
  canonical `start`/`end`/`submit`, `job_name`, `cluster`) and
  reject a response whose `parser_version` differs from the expected
  `parser_versions`. The shipped helper parser contract is v8 (`0x1F` squeue
  delimiter, isolated ordinary rows, partition lists, corrected node-state
  suffixes with planned and degraded capacity, depth-aware GRES/features,
  distinct-row `sinfo -N` partition counts, comma-QoS and blank-`MaxNodes`
  association normalization). A mismatched deployed parser contract,
  `renderer_revision` or `inspect_kinds` set fails closed before dispatch.
- Managed sbatch stages reject submission-only
  `comment` as unsupported and `job-name`/`output`/`error` as renderer-owned at
  load/preview/render/bind. Build
  manifest v2 uses `build_manifest_version = 2`,
  `source_identity`/`source_identity_verified`, `build_setup_digest`,
  `build_helper_revision` and `build-revision`; mixed/partial build settings
  fail closed; helper protocol 1, renderer
  `computemcp-slurm-renderer-v3`, bundle revision 8 and capabilities
  `job_artifacts_v1`, `data_source_create_v1` and `placement_overrides_v1` are
  current. An older deployed
  manifest remains accepted for existing operations, but artifact and
  log-paging retrieval without `job_artifacts_v1` and missing-source approval
  without `data_source_create_v1` fail closed with 409 `unsupported_capability`
  or `data_capability_missing`; legacy logs, `OBSERVE`, `SUBMIT` and
  existing-source approvals remain functional. A new bundle on an old gateway
  fails closed on the unknown `test_only_placement_verify_v1` manifest key; a
  new gateway rejects an old manifest through the parser v8 and `inspect_kinds`
  contract mismatch for typed operations; deploy gateway-first.
- Target-level `idle_stop` is inherited by environment targets only. The
  declaring target keeps its default container out of the idle watcher.
- Managed-stage validation applies to all queue stages: prohibited options,
  the managed `slurm.sbatch` allowlist and exact whole-minute time values are
  enforced at load, preview, render and bind. A total `ntasks` value is divided
  by the allocated node count and must divide evenly to one task per node;
  `ntasks-per-node` must be `1` when `cpus-per-node` maps to `cpus-per-task`.
- `proxy_jump` is accepted for tunnel transport and rejected for direct
  transport. `native_access` is strict, defaults to `false`, and follows
  [native host access](config-v2.md#52-native-host-access-for-non-slurm-targets).
- Deployment directories are never auto-deleted.

Data-mount compatibility: existing jobs without `data_handles` retain empty
mounts and baseline startup with no activation gate. Job record schema 6 adds
frozen `data_handles`/`data_mounts`/`data_audience`/`data_plan_digest`/
`data_attached_clients`/`data_activated_at`; schema 3/4/5 records remain
readable with empty data. Schema 7 adds canonical placement overrides with
nonempty overrides rejected under schema 3/4/5/6; older gateway readers reject
schema-7 records fail closed. Older gateway readers reject schema-6 records fail
closed, and helpers without `data_mounts_v1` reject nonempty mount payloads
and unknown `DATA_PROBE`/`DATA_ACTIVATE` operations, while helpers without
`data_source_create_v1` reject unknown `DATA_CREATE_SOURCE`; the gateway sends
data fields and operations only after manifest/capability negotiation and
approval of a missing source fails closed with
`data_capability_missing`/unsupported capability without that capability.
Upgrading requires deploying
a data-capable helper before submitting nonempty selections; drain schema-6
jobs before downgrading, and keep `<state-root>/data/` intact across
restart/reload. Persisted grants survive restart but client removal tombstones
generations; token rotation preserves grants. Historical approved requests
remain distinct from active/revoked grants.

Placement-override compatibility: placement overrides are allowed by default
when the [`placement`] table is absent (`mode = "allow"`); a queue whose
effective policy is default `allow` with no list keys (an absent table, or a
table containing only `mode = "allow"`) omits the canonical `placement`
section, so its policy revision and existing durable-record reconstruction stay
unchanged on upgrade. Legacy `#554` configs with a present `placement` table
but no `mode` keep `allowlist` semantics, serialize that mode and rotate the
policy revision once; a present empty table rotates the same way, and any
non-default mode or explicit list key (including an empty list) rotates the
policy revision. Existing durable records on queues whose canonical policy
rotates fail closed on reconstruction after the upgrade, so drain or finish
affected jobs before upgrading. Nonempty agent
`placement_overrides` persist only in schema-7 job records (schema 3/4/5/6
reject them and older readers reject schema 7 fail closed); drain or finish
schema-7 placement jobs before downgrading. Draft `source_revision` and target
fragments include the effective mode and queue placement policy, so policy
changes rotate revisions and fragments preserve them.
Operator stage `constraint` loading is stricter: non-string values and
malformed expressions such as `a,,b` or `^` fail config load and must be
fixed before reload. Queue placement requires the gateway-first bundle
revision 8 upgrade and renderer `computemcp-slurm-renderer-v3`; an old deployed
manifest fails capability/renderer negotiation and placement dispatch fails
closed with `unsupported_capability`.

## 12. Rollback

Roll back by freezing new dispatch and probes while keeping observation,
reconciliation and cancellation active:

0. Deploy the gateway before installing configs that use locked presets or
   nested queue limits, and drain or finish schema-4 preset jobs before
   downgrading because older strict parsers reject new root, target and client
   tables and older job readers reject schema 4 records. Flat v2 queue files
   need no rewrite for rollback if the current gateway stays in place.
1. Remove the new queues, access grants and pool membership or restore the
   previous configuration backup on a validated reload. Keep the new gateway
   running in disabled mode if downgrade cannot interpret surviving job
   records.
2. Drain or reconcile every new-format intent. Export active state and record
   transitions before restoring compatible binaries/configuration. Never restore
   a stale quota snapshot over live jobs.
3. Restore the previous gateway, bundle helper, CLI and bridge only while
   survivors are compatible. If downgrade cannot interpret survivors, stay on
   the new gateway in disabled mode until jobs drain.
4. For a rejected draft target fragment install, use the installer's automatic
   rollback output or restore the backup config and root include, remove the
   added fragment, and reload. ACL changes are always manual and are reverted
   manually from operator review.

Config v2 rollback follows the same sequence: stop new admissions/probes,
reconcile/drain schema-3/v2 intents, restore compatible config/clients only
when survivors are compatible, keep observation/cleanup available, and never
delete job state, deployment directories, client homes or referenced old
image generations, or restore a stale quota snapshot over live allocations
(including one derived from an incomplete store scan, where unavailable is not
zero). Keep the previous configuration active until the cutover is validated. A
one-time `adopt_pending_job_host_key` call commits a config pin and record
binding; revert only by reviewed config restore/reload and never by mutating a
terminal/non-pending record or deleting job state. Do not restore a shared host
key into a writable layer: if protected identity storage cannot be maintained,
disable fakeroot provisioning. Preset definitions, grants and nested limits are
config-only additions; rolling them back never deletes schema-4+ preset job records or
changes already stored physical bindings. See
[config-v2.md](config-v2.md#12-rollback).

Operator actions for stuck states: keep the state root; do not delete job
records. Proven-unsent reserved intents release automatically. For a remaining
`submission_unknown` record without a scheduler id, an explicit administrator
`job-release` call with `--reason`, `--confirm-absent`, scheduler evidence and
a fresh binding check records the release in the job and audit log; pending
cancellation retries clear retained terminal charges, and never release a live
scheduler record except that pending-cancel terminal recovery. Otherwise reconcile by stable managed
identity and use trusted scheduler evidence. For missing accounting, keep
cleanup available and treat results as unavailable rather than zero. For a lost
route, reopen the route with `target-open` (with `--2fa` when required) and let
reconciliation adopt or report the job. Escalate unclear records with the
target, managed job id and sanitized scheduler evidence.

## 13. Site checklist and unsupported cases

Operator-only site checklist, separate from automated tests:

- Validate `nodes` node visibility on the target site: confirm the site's
  `sinfo -h -N -p <partition>` output and any Slurm `PrivateData`/filtering
  expose only intended node rows and `%E` reasons. The gateway omits rows
  outside the authorized partition but cannot filter node-level visibility
  within a partition.
- Verify scheduler authentication is unavailable inside untrusted containers,
  trusted state and launchers are not writable, and scheduler sockets cannot be
  reached directly.
- Verify route and mux behavior under the site's channel limits, including
  interactive PTY traffic alongside inspect, test, submit, observe, attach/
  detach and cancel under `MaxSessions=1`, and confirm slow lifecycle operations
  complete under a propagated typed-operation `timeout_s` instead of the fixed
  15 s non-INSPECT cutoff. Confirm `DATA_PROBE`, `DATA_CREATE_SOURCE` and
  `DATA_ACTIVATE` dispatch over both direct and mux transports and that old
  helpers fail closed on `data_mounts_v1` payloads and missing-source approval
  without `data_source_create_v1`.
- Verify data-directory mounts on real site storage: source paths canonical,
  readable and searchable (`rw` additionally writable, `ro` accepting readable
  non-writable directories); final directories owned by other users/groups and
  reached through permissive or symlinked ancestors accepted; files, missing
  directories, nested mountpoints, protected/control paths, noncanonical or
  symlinked plan roots and non-writable `rw` sources rejected; destinations protected/managed-home/workspace
  overlaps rejected with `mount_path_conflict`; read-only writes fail under
  Docker, Podman and Apptainer (including fakeroot), output persistence is
  visible, spaces in paths work, and data-enabled starts do not invent default
  home/cwd/hostfs/bind environment mounts. Confirm the compute-node gate
  blocks startup after revocation/pre-activation, times out within
  `COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` without creating user markers, consumes
  decisions once, and never auto-creates or repairs a missing source (only
  pending-request approval may create the single missing directory through
  `DATA_CREATE_SOURCE`). Confirm shared
  audience/selection/reuse/jobless attach checks and revocation session
  closure/affected job reports match the documented semantics, and document
  the mutable-storage threat boundary (`ro` is mount-level only; no dataset
  snapshots/hashes; single-node container launch scope).
- Verify headless artifact and full-log retrieval on real storage and both
  direct and mux routes: exact bytes and `sha256` for small and large workspace
  and data-handle files, list paths/types/sizes and pagination caps,
  current-bytes mutations after completion (add/remove/change visible), logs
  over 32 KiB reconstructed from raw-offset pages for both stdout and stderr
  with nonzero exit and result metadata, traversal/absolute/symlink/special
  file rejection, foreign/unrecorded/revoked data grant/shared workspace
  revoked fail-closed codes, expired/missing state and closed-route safe codes,
  old deployed manifest capability gate, owner-only no administrator bypass for
  headless logs and artifacts, and confirmation that retrieval allocates no
  second job or new scheduler id (`job_list`/Slurm ids unchanged). Cover
  Docker/Podman/Apptainer × host-key `off`/`secured` (all six live-stack
  matrix cells).
- Verify pool coverage: every target using the same physical capacity, including
  aliases, is enrolled in the pool; confirm membership and native scheduler
  limits. Do not claim a site-wide bound if coverage is
  incomplete.
- Verify account and QoS policy, approved pairs, whether site-default account or
  QoS is permitted, and that the authorized account is not silently guessed by
  the scheduler.
- Verify the exact `sinfo`, `squeue`, `sacct` and `sacctmgr` output formats and
  parser behavior on the installed Slurm version and any site wrappers.
  Federated sites must exercise `sacct` with `--clusters=<cluster>` and
  `--local`, the selected 16- or 17-field accounting projection
  (`Cluster,NodeList,DerivedExitCode,Reason`, plus `TimedOut` only when
  `sacct --helpformat` lists it: Slurm 23.11 lacks it and newer versions are
  expected to expose it, with 24.05 remaining a site check) and row
  filtering, shell
  recovery of the cluster after a lost id, and refusal when a recovered
  cluster conflicts with the tracked cluster; time-spec fixtures must cover
  `90`, `90:00`, `1-12`, `1-12:00`, `1-12:30` and reject non-zero seconds.
  Confirm the helper scopes `sacct`/`sacctmgr` with the configured route
  `cluster_id`, scopes `squeue` for jobs/diagnose only by an unambiguous observed
  record cluster, and leaves `sinfo`/`squeue` discovery and partitions unscoped;
  `INSPECT` runs `sinfo -a` and `squeue --all` so hidden partitions/states stay
  visible. Known-ID accounting uses exact `-j`, user and cluster with no
  lookback; only no-ID binding recovery uses the configured lookback. Also
  verify:
  parser v8 `0x1F` squeue/squeue-binding delimiters, pending reasons, multi-node
  compressed hostlists (comma groups and bracket ranges), bounded comma
  partition lists, `ALLOCATED+`/`ALLOC+` and the node-state suffix vocabulary
  (`*` not responding, `~` powered off, `#` powering up, `!` pending power
  down, `%` powering down, `$` maintenance, `@` pending reboot, `^` reboot
  issued, `-` planned, `?` degraded; planned and degraded remain available;
  compact base aliases), `sinfo -N` row isolation (64 skips/10 warnings;
  all-malformed/over-limit pages and repeated `(partition, node)` rows fail closed) and
  distinct-row `configured_node_count`, comma-separated `own_associations` QoS
  policy intersection and blank/`unlimited` `MaxNodes`, GRES entries with commas
  inside parentheses such as `gpu:a100:4(S:0,2)`, pipes in job
  names/comments (squeue safe via `0x1F`; `sacct`/binding rows remain
  pipe-delimited and fail closed), isolated malformed ordinary rows with
  bounded warnings,
  unrelated array/step rows, cancellation suffixes (`CANCELLED by <uid>`,
  `CANCELED`, `DEADLINE`, `BOOT_FAIL`, `REVOKED`), purged-job missing-id stderr,
  `sacct` `JobName`/`Submit` presence (comments ignored), missing/`Unknown`
  times, and whether the helper's fixed `TZ=UTC` matches the site's zone-less
  Slurm timestamps; no site accounting-store flag is required. Validate captured sanitized
  scheduler output offline before enabling managed jobs. Set
  `slurm.inspect.accounting-lookback-seconds` only if the default 86400 s window
  is too short (range 1..2592000); jobs outside it fail closed as
  `binding_not_found`.
- Verify `sbatch --test-only` behavior, site plugins and job-submit hooks before
  enabling tests. A pass is not evidence of runtime GPU visibility, `srun`
  behavior, payload validity or future availability. Confirm machine output is
  parsed only from stdout and stderr warnings become bounded sanitized
  diagnostics; confirm the public `estimated_start`/`estimate_status`
  distinguish parsed, absent and unparseable estimates, malformed missing or
  unrecognized status normalizes to `unknown`, estimate lines are read from sanitized
  stdout+stderr (Slurm versions vary), and any completed non-zero test-only exit
  is rejected rather than treated as inconclusive.
- Verify the login `prepare`/`attach`/`detach` stages against the site's shell
  environment and storage permissions. Confirm the container dispatcher
  restores the fixed system `PATH` directories under a minimal scheduler export
  and propagates runtime failures fail closed, that a post-start banner failure
  stops a started Apptainer instance or newly started Docker container
  (including when `computemcp-job.sh` marked start before invoking
  `  container.sh`), and that the login hook runs once for `attach` and `shell`
  as well as at helper startup: protected per-job settings under the
  shared state root, container ensure/configure before `sbatch` (including the
  writable-sandbox lock acquired before generation, build, configure and home
  writes so a concurrent same-node writer exits 75; confirm the `flock` scope
  across compute nodes because same-key writers on different nodes are not
  excluded where `flock` does not coordinate nodes), `--export=NONE`
  transport through the bound batch script, relay start/reuse, and detach
  without cancellation. Verify `prepared_sandbox` on the site filesystem: an
  overlay-capable sandbox lower (`overlay`/`fuse-overlayfs` at `/` inside the
  container; `fuse-overlayfs` on the compute-node `PATH` for GPFS), two
  concurrent readers overlapping with discarded per-job rootfs writes, outputs
  on an approved `rw` data mount/workspace/`$HOST_HOME`,
  `writable_concurrency: null`/`queue_behavior: parallel` with
  `active_writers == 0`, gateway 409 `sandbox_busy` in both directions,
  `O_CREAT|O_EXCL` visibility of `<sandbox>.writer`/`<sandbox>.readers/<job_id>`
  across two nodes with exit 75 on the opposite role, and ENOSPC for rootfs
  writes beyond the 64 MiB `sessiondir max size` default. Confirm container exec, PTY and file access work on the
  attached job and that revocation leaves operator detach/cancel available.
  Verify the managed binding checks and failure behavior on this scheduler:
  mismatch/duplicate/recycled-row evidence retains quota and invokes zero
  cancels, array/step managed rows fail closed while unrelated valid rows are
  ignored, accounting fallback follows only the bounded missing-job response,
  and the residual verify-to-cancel race is understood and accepted for the
  site. Confirm module hooks run in minimal non-interactive Bash, the login hook
  applies once at helper startup before Slurm/prerequisite detection and for
  `attach`/`shell`, and hooks fail closed before prerequisite checks/build/submit
  unless each stage initializes the module system explicitly (for example
  `source /etc/profile.d/modules.sh`); never inherit the full login environment
  as a workaround. Confirm gateway helper environment wiring
  (`COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH` — the removed
  `COMPUTEMCP_SLURM_HELPER_PATH` alias is rejected — and `COMPUTEMCP_SLURM_CONF`),
  site-directory ownership/mode checks, `HOME` derivation from the account
  database, and stripped inherited `SLURM_*`.
- Config v2 additional checks: verify Apptainer 1.x/fakeroot, operator clean
  SIF content and SHA-256, derived clean snapshot rebuild and fresh in-SIF
  Dropbear key, UID/GID and per-client home ownership, Apptainer
  account verification, host-key pin enrollment (`accept-new` with no target
  pin or via the gateway API), pending-trust operator-only one-time
  `adopt_pending_job_host_key` flow (including restart and stale/conflicting
  refusal; no HTTP/CLI/MCP exposure; disable pending trust where operator pin
  handling cannot be guaranteed), configured route-cluster drift refused at
  adoption (`cluster_mismatch`, no writes) and per-job dial/attach (409
  `job ... is not ready (state cluster_mismatch)`; attach refused without
  transport; unset route cluster or null record cluster allowed), deployed
  `bundle-manifest.json` `environment_support`, `job_name_binding_v1`,
  `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`,
  `headless_jobs_v1`, `target_workspace_v1`, `data_mounts_v1`,
  `job_artifacts_v1`, `data_source_create_v1`, `placement_overrides_v1`,
  `test_only_placement_verify_v1`, `prepared_sandbox_v1` and
  `derived_clean_v1`, `renderer_revision`/`inspect_kinds`
  equality and parser-version matching (plus helper `--capabilities` as an
  operator diagnostic) with parser v8/`0x1F` and capability checks,
  accounting `--clusters`/`--local` and
  `Cluster` field checks, manifest v2 verification, mutable-tag
  source-identity boundary and `build-revision` rotation, generation/writable
  locks, and filesystem boundary isolation under `storage-root`/`home_base`.
  Exercise nested queue limits with the real loader: mandatory `nodes`/`time`,
  omitted per-node caps tracking hardware upgrades, explicit pins holding,
  unsupported flat/sibling forms rejected, effective max nodes
  `min(limits.nodes, allocation.max-nodes)`, and preview `queue_limits`. Exercise locked presets: closed leaf registry, single-parent
  inheritance and parent-edit invalidation, fixed/open pair authorization,
  physical anchor without runnable queues, granted-alias discovery, lock
  equality and precision handling, `preset_locked` path/reason, alias quota,
  denied surfaces and schema-4 restart/downgrade behavior. Confirm explicit
  administrator `admin = true` in both schemas, wildcard non-admin, and
  non-elevating enrollment.
- Verify the protected fakeroot host identity boundary outside writable
  layers: operator-owned `0700` identity dir and `0600` key, read-only bind at
  `/computemcp-identity`, unreadable/unwritable by the agent account,
  fail-closed checks, and the disable path for sites unable to guarantee it.
  Exercise a cold-cache first compute-node build, a second client on the same
  recipe, rebuild/rotation, missing source and interrupted publication; confirm
  existing homes/storage remain isolated and the actual `container_user`
  account (not just a numeric UID) can use its home.
- Verify multi-node wording before charging several nodes: CLI/MCP preview,
  submission and status state that the allocation reserves N nodes while the
  container and relay launch on the first allocated node only, with per-node
  container steps and system MPI deferred. Confirm `max-nodes` is bounded to
  100000 at load and request time and the provisioning helper enforces the
  configured ceiling from `COMPUTEMCP_MAX_NODES`.
- Verify native host access only on intentionally exposed non-Slurm targets:
  explicit `native_access = true` is required, conflicts with container/bundle/
  provision_command and all Slurm fields are rejected, the endpoint dial uses
  the non-root `container_user`, and connect logs an unsandboxed host-privilege
  warning. Confirm the wizard keeps container and bundle defaults and emits
  explicit `native_access = true` only when the container is declined.
- Verify job release and classification controls: reserved unsent intents
  release automatically on dispatch failure, restart, cancel or operator
  action; pre-sbatch prepare failures and proven scheduler rejections release
  once; signaled/unknown `sbatch` outcomes remain uncertain; a lone no-id
  managed record stays under monitor reconciliation; administrator `job-release`
  refuses scheduled jobs and live in-flight dispatch leases (409) and requires
  confirmation plus scheduler evidence for `submission_unknown`; a late
  acknowledgement for a released/absent terminal record reopens as quarantined
  `submission_unknown` with `accepted_after_terminal`, and a conflicting
  scheduler id for a terminal record reopens as charged `submission_unknown`
  with `scheduler_id_conflict` and preserved superseded terminal evidence; stop
  CAS rechecks before and after `scancel`; durable locks use a persistent flock
  guard with token/inode fencing, a same-host live pid stays authoritative
  after lease expiry, and corrupt/unreadable locks recover as stale without
  deleting a renewed lock; `dispatch_owner` fences lease clears,
  `authorization_failed` clears the lease and quarantines uncertain charge, and
  reconciliation preserves a concurrent live lease; administrator release
  requires explicit `admin = true` (full target/queue/environment access across configured targets).
- Pilot read-only inspection first, then authorized test-only on a known small
  shape, then, only under separate explicit approval, one bounded managed canary
  with accounting, cleanup and cancellation verification. Sites unable to
  enforce isolation remain disabled.

Explicit limitation of the hermetic offline suite: **site-dependent checks are fake-tested only**. The
repository's hermetic tests use fake Slurm executables, synthetic fixtures and
temporary state. They do not contact a live cluster, validate a real Slurm
version or plugin, verify real accounting visibility, prove site-default
syntax, check real host-key pins or verify filesystem durability on the
production gateway host. The GitHub-hosted live-stack workflow provides real
single-host localhost coverage for Slurm, MariaDB/`slurmdbd`, Munge,
Docker/Podman/Apptainer, SSH routes and config v2
(see [live-stack-testing.md](live-stack-testing.md)); site-specific checks
remain the site operator's responsibility before enabling any queue or grant.

Failure modes and unsupported cases:

- `sacct -P` accounting and binding-recovery rows remain pipe-delimited:
  `parse_sacct_rows` requires exactly the selected variant's 17 fields (with
  `TimedOut`, when `sacct --helpformat` lists it) or 16 fields (without
  `TimedOut`, as on Slurm 23.11) and `parse_sacct_binding_rows` exactly 10. A literal
  `|` in a managed accounting
  row (for example in its job name, comment or reason) fails closed as
  `parser_error` (inconclusive, no rows) for the whole page; unrelated malformed
  sacct rows keep the bounded skip-with-warnings isolation and an all-malformed
  page still fails closed. Squeue and squeue-binding rows use parser v8 `0x1F`
  row isolation instead. `NodeList` over 512 bytes or 256 expanded nodes,
  invalid `TimedOut`/`DerivedExitCode`, and invalid/overlong/control/bidi
  `Reason` fail closed explicitly (never truncated); the four new fields remain
  optional for old records.
- Missing route, missing helper, protocol-incompatible helper, missing
  capability (`environment_support`, `job_name_binding_v1`,
  `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`,
  `headless_jobs_v1`, `target_workspace_v1`, `data_mounts_v1`,
  `job_artifacts_v1`, `data_source_create_v1`, `placement_overrides_v1`,
  `test_only_placement_verify_v1`), unsupported site feature or renderer
  mismatch: explicit unavailable or unsupported result; operator action
  required; never fall back to alternate submission, numeric cancellation, an
  old attach stage or a second login. Helpers without `job_name_binding_v1`
  refuse managed known-ID observe/cancel with zero `scancel` calls; missing
  `job_artifacts_v1` refuses artifact and log-paging retrieval while legacy
  log tails stay available.
- Missing or insecure (`group/world-readable`) per-job settings, an untrusted or
  misbound batch script, or a managed record with an incomplete frozen
  settings/binding fail closed before `sbatch`/attach/exec; inspect the job
  record, fix the target container storage root/permissions or redeploy the
  bundle, and do not delete records or resubmit silently.
- A record whose non-None `cluster` differs from a configured route policy
  `cluster_id` fails closed with `cluster_mismatch`: operator pending-trust
  adoption raises `ManagedBindingError` with no config pin or record writes,
  and per-job dial/attach returns 409 `job ... is not ready (state
  cluster_mismatch)` with attach refused before transport. Restore the matching
  route cluster context; an unset route cluster or null record cluster stays
  allowed.
- Unavailable accounting, stale cache, zero capacity and missing start estimate
  are reported distinctly (`estimated_start` null; public `estimate_status`
  parsed/absent/unparseable, with malformed missing/unrecognized status
  normalized to `unknown`). Stale accounting/diagnose/association rows
  beyond TTL are unavailable. Malformed ordinary scheduler rows are isolated
  with bounded warnings; truncated, oversized, control-character, mixed or
  managed-identity-malformed output fails closed with no cache poisoning.
  Unreadable or incomplete job-store state is reported as HTTP 200 preview /
  status payloads with `quota_available: false` and unavailable
  `state_corrupt` blocks (never zero usage or available slots); admission maps
  it to HTTP 503 until reconciled. Definite missing-job errors trigger only a bounded
  accounting fallback inside the configured lookback; outage, permission,
  out-of-window and ambiguous accounting stay distinct and never release
  quota.
- Bundle deployment prefers SFTP and falls back to streaming base64 over stdin
  into a same-directory temporary file with symlink refusal, trap cleanup,
  atomic `mv` and remote stderr reporting. It does not embed bundle payloads in
  command arguments, so oversized helpers deploy without `E2BIG`. Canonical
  Slurm targets (including bundle-less stub targets) are route-open only and
  reject `provision_command` at config load; legacy provisioning can never run
  for them. Minimal container-less inspection-only stubs deploy the same fixed
  helper over the route with no container/build step. Closed direct/mux routes
  report `route_not_connected`; missing manifests/tools/deploy layouts report
  `operator_action_required`. Shared-job
  reuse compares the rendered sbatch/srun argv fingerprint (association, stage
  options and mapped values), the persisted `COMPUTEMCP_PROVISION_ENV` and
  `COMPUTEMCP_COMPUTE_PROVISION_ENV` hooks against current recomputed values,
  deployment identity and recipe
  build revision (policy revision itself is not compared), queue,
  environment, partition, walltime and resources, so a changed queue
  account/QoS/stage or hook rotation after reload reports
  `settings_conflict`/`shared_profile_conflict` rather
  than reusing an old profile; the shared creation profile lease auto-renews
  while remote submit is in flight and is released on exit.
- Containerless targets without `native_access = true`, `native_access = true`
  with container/bundle/provision_command, and `native_access = true` on any
  Slurm target are rejected at config load before connection. Native connects
  log an unsandboxed host-privilege warning and still require a non-root
  `container_user` and verified host keys.
- Preset definition, grant, lock or rendering violations fail closed before
  dispatch: `preset_locked` (422) reports only a safe canonical path/reason,
  `plan_invalid` (422) remains for cap/planner failures, and
  `preset_quota_exceeded` (409) blocks alias grant exhaustion. Invalid reloads
  keep the previous snapshot; unsent preset intents abort after revocation and
  submitted jobs keep their stored bindings for owner/operator cleanup. Older
  strict parsers reject preset and nested-limit tables and old job readers
  reject schema-4+ preset records rather than dropping locks.
- Draft generation can remain incomplete for heterogeneous node shapes,
  missing CPU/memory/time limits, missing cluster id, missing/ambiguous or
  client-proposed unconfirmed association
  (`association_operator_confirmation_required`), proposed pool
  budget/membership, path collisions (foreign target name omitted), omitted
  provision hooks or redacted host/key fields. Incomplete or redacted drafts
  are not deployable and have no generated installer artifact; export and
  installer preview/apply reject unresolved artifacts with
  `unresolved_artifact` until an administrator confirms a client-proposed
  association. Clients cannot self-confirm through the create body or confirm
  route; legacy drafts without server-side confirmation context fail closed
  with `stale_draft`.
- Scheduler tests can be rejected, inconclusive or unsupported. Bounded attempt
  budgets, minimum intervals and rate limits return `rate_limited` (429) with
  `Retry-After`; an exhausted cross-draft attempt budget returns
  `test_attempts_exhausted` (409), not 429; corrupt/unreadable attempt state
  fails closed with `rate_state_unavailable`; future-dated events are clamped
  after a wall-clock step-back. Limits are not bypassed by creating a new draft
  or revision. Never retry a failed test as a real submission.
- `computeMCP-slurm` rejects native `sbatch`, `srun`, `salloc`, `scancel`,
  `scontrol`, `sacctmgr`, and arbitrary format strings; there is no native
  binary fallback or shell.
- Multi-node allocations use the existing provisioning lifecycle: the
  allocation reserves/charges all requested nodes, while the container and
  relay run on the first allocated node only. CLI/MCP results state this with
  `multi_node_scope` before charging several nodes. Per-node container steps
  and system MPI are not implemented by module loading. Arbitrary batch
  payloads, interactive allocations and raw host commands remain prohibited,
  not hidden feature flags.


## 14. Config v2 summary and unsupported cases

Config v2 is required for every gateway configuration and is selected only by
`config-version = 2` in the entry file; there is no versionless schema or
migration tool. The full schema and examples are in
[config-v2.md](config-v2.md) and
[examples/config-v2.example.toml](../examples/config-v2.example.toml).

| Area | Config v2 |
|---|---|
| Queue collection | `[targets.<name>.queues.<alias>]`; removed v1 policy tables are rejected. |
| Runnable software selection | `Q.environments.<name>` local tables; `T.environments.<name>` are reusable recipes only. |
| Recipe precedence | `T.container` -> same-named recipe -> local; scalars/arrays replace; no deep merge, chains, host pins/private keys/host-home inheritance; `gpus = []` clears inherited GPU vendors. |
| Required target setup | Canonical v2 Slurm targets require `[targets.<name>.container]` with `runtime` and non-empty `storage-root`; a pure discovery-only stub target may omit `[container]` only when `[targets.<name>.bundle]` has an explicit `deploy-dir` for live helper inspection. Targets with any runnable queue also require `[targets.<name>.bundle]`; a bundle-less stub loads metadata but cannot execute helper inspection and advertises no preview/submit. Minimal inspection targets always include the explicit bundle deploy-dir. `storage-root` and `home_base` must be absolute safe paths validated at load (at most 1024 characters, no `.`/`..`/`//`, control or disallowed characters, `$HOME`/`~`; loader normalizes one trailing slash, setup rejects it); unset `home_base` derives `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>` (direct shell fallback `<storage-root>-homes/<deployment_id>`); a bare storage root `/`, `$HOME` or `~` is rejected at config load (the policy fallback also rejects root `/` without an explicit `home_base`), and resolved homes/`host_home` reject bidirectional overlap with storage/environment/image/writable/state/deploy paths. Canonical layout separation applies to all v2 container/bundle targets including non-Slurm/direct and dotted environments, and runtime helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state against homes/deploy/environment/image/writable and reject state containing storage-root. Setup/add-target default `home_base` to `/scratch/USER/computemcp-homes`. `bundle.deploy-dir` accepts an absolute or exact `$HOME`/`~` prefix under the same canonical rules and rejects root `/` and state-path overlap at config load, bundle resolution and runtime layout (custom deploy-dir is a protected path for homes; direct shell overlap checks cover only the default deploy path). `container.gpus` deduplicates vendors first-seen. |
| TOML schema | Exact TOML types and bounded ranges: booleans require `true`/`false`, integers reject booleans and strings, array/argv fields reject bare strings, non-finite numbers (`nan`/`inf`/`-inf`) and negative timeouts reject, and errors name the config path. |
| Resource pool caps | On a referenced pool, `.partitions.<physical>` caps must name a partition used by a canonical queue or stub on that pool; unused or unknown caps fail load; unreferenced pools keep caps. |
| Allocation defaults | queue defaults -> local environment `nodes`/`gpus-per-node`/`cpus-per-node`/`mem-per-node` -> typed request overrides; walltime request -> environment -> queue default; full/exclusive multi-node clears queue/environment partial defaults. |
| Queue limits | nested `T.queues.<alias>.limits` with mandatory `nodes`/`time`; optional per-node caps derive from resolved node when omitted (tracking hardware) or pin when explicit; `default-time` stays on queue and must be `<= limits.time`; effective max nodes `min(limits.nodes, allocation.max-nodes)`; flat/sibling forms rejected; config writers emit nested only. |
| Locked target presets | `[presets.<alias>]` closed 9-path leaf registry, single-parent inheritance depth 16 inclusive, physical target immutable, optional queue/environment, request locks only; `[clients.<id>.presets.<alias>]` requires physical anchor and `max-jobs` only; fixed pairs independent of direct queue grants, open pairs intersect direct authorization with load-time validated candidate pairs, invalid candidates are excluded from discovery and return `not_found`; alias selectors private preview/submit only and authorized before body validation so ungranted aliases return the same 404; preset slots count schema 4, 5, 6 and 7 records on the planned physical target; preview quota fails closed on uncharged active records and mismatched pool membership; `preset_locked` 422 path/reason vs `plan_invalid`, `preset_quota_exceeded` 409; no helper/mux protocol change. |
| Discovery and test policy | discovery fields live in `T.slurm.inspect.fields`; test policy lives in `Q.test` per queue/stub; inspection, draft and discovery capabilities require at least one visible queue, so anchor-only and alias-only clients advertise no inspection. |
| Client policy | `clients.<id>.access.<target>` and `.queues.<alias>` trees; optional `environment-limits`; `resource_limits` retained; explicit `admin = true` authorizes admin routes and synthesizes full target/queue/environment/private-job access across configured targets, bypassing client-level slot/resource-limit ceilings while site/pool caps still apply; `presets.<alias>` grants; enrollment never elevates admin or aliases; no wildcards or v1 grant lists. |
| Stubs | empty/subset `{partition, test}` queue tables; two distinct empty entries (target partition registration vs client discovery grant); no implicit defaults, allocation, env, shared or submission; promotion grants no rights. |
| Environment selection | explicit local env or configured default (sole local env may be implicit); missing/unauthorized default fails closed with no fallback. |
| Shared | pinned `shared-queue` default environment, `shared-use` + named environment grant for attach, `shared-create` + positive target/queue allowances for creation with `shared-create = true` validated at load; preview and `/shared` compare the frozen deployment identity digest including `container.host_home` and target `clean_home`, and compare persisted login/compute provision-env hooks against recomputed current values, so pin/`home_base`/`storage-root`/`host_home`/`clean_home` or hook rotation reports `settings_conflict`/`shared_profile_conflict` and creates a new plan after the old job terminates; prior identities lacking the new fields fail closed; no overrides/root/home/env switching. |
| Deployment paths | `D = S/<target>/queues/<queue>/environments/<environment>` holds `{images/<generation>,identity,writable/<generation>}`; a sandbox carries shared-storage markers `<sandbox>.writer` and `<sandbox>.readers/<job_id>`; homes default to the disjoint sibling `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>` (direct shell fallback `<storage-root>-homes/<deployment_id>`) or `<home_base>/<target>/queues/<queue>/environments/<environment>` when `home_base` is set, with per-client directories; a bare storage root `/`, `$HOME` or `~` is rejected at config load (the policy fallback also rejects root `/` without explicit `home_base`); runtime helpers validate explicit state against homes/deploy/environment/image/writable and reject state containing storage-root; fakeroot host identity in protected `images/<generation>/identity/dropbear_ed25519_host_key` (`0700`/`0600`, bound `:ro` at `/computemcp-identity`), or for Docker `images/<generation>/identity/ssh_host_ed25519_key` (`0700`/`0600`, bound `:ro` at `/run/computemcp-identity` and staged root-owned for sshd); login prepare/configure take the writable-sandbox lock before any generation/build/configure/home write. |
| Container account/root | local > recipe > target > `COMPUTEMCP_SSH_USER` > `ubuntu`; frozen per-job `container_user`+pin dial for direct/mux with no target-default fallback; `fakeroot` private persistent writable copy with protected host identity and fail-closed boundary, plus lock-free `prepared_sandbox: true` readers (`--writable-tmpfs`, no `--writable`, overlay probe fail-closed, gateway `sandbox_busy` admission and `<sandbox>.writer`/`<sandbox>.readers/<job_id>` markers, `writable_concurrency: null`/`queue_behavior: parallel`); `clean` operator SIF + digest or derived shared-sandbox/template snapshot with `--fakeroot --containall --writable-tmpfs`; no downgrade; manifest v2 + `build-revision` + selected-stage setup/helper/source identity drive generations; `prepared_sandbox_v1` and `derived_clean_v1` manifest capabilities; module hooks need explicit trusted init. |
| Host trust | queue-local env pin only; target `host_key_check` defaults to `off` and newly admitted pinless jobs freeze that opt-out in their deployment identity while an explicit env pin always wins; explicit `on`/`accept-new` missing pins fail closed; accept-new writes only the declaring `Q.environments.E` table; operator enrollment via gateway API; config enrollment alone does not bind an existing pinless job, and the operator-only atomic one-time `Gateway.adopt_pending_job_host_key` (no HTTP/CLI/MCP) binds that exact pending deployment; adoption and per-job dial/attach require configured route-cluster match (`cluster_mismatch` otherwise); pending-trust drafts omit pin/hooks/secrets; later policy reloads never relax existing frozen jobs. |
| Native host access | explicit `native_access = true` required for containerless non-Slurm targets; conflicts with container/bundle/provision_command; rejected for Slurm; connect warns; managed Slurm with runnable queues requires container/image and rejects `native_access`; a pure discovery-only minimal stub may omit the container only with an explicit bundle deploy-dir for helper inspection; wizard keeps container defaults and opts in explicitly when declined. |
| Selectors and CLI | granted preset alias works in the existing `target` selector for private preview/submit; no `--preset` flag, MCP `preset` argument or raw preset markers; `--environment` exists on sbatch/shared/sbatch-test/draft/slurm-inspect/job-diagnose and MCP six tools and shim views. |
| Freeze/persistence | canonical schema-3 records freeze environment/deployment identity, requested selectors and recipe revision plus additive revision/CAS, auth/readiness, dispatch lease with `dispatch_owner` and binding fields; schema-4 preset records add selector/alias/binding/lock/parent chain and fail closed on old readers; schema-7 records add canonical placement overrides and fail closed on old readers; durable store locks use a persistent flock guard with token/inode fencing and live-local-pid authority after lease expiry; running jobs never re-resolve defaults; readiness exposes `scheduler_running`/`endpoint_published`/`authenticated_ready`; schema 1/2 records are rejected. |
| Rollback | stop new admissions/probes, reconcile/drain schema-3/v2 intents, restore compatible config/clients only when survivors are compatible, keep observation/cleanup available; deploy gateway before preset/nested configs; never delete deployment dirs/old generations/schema-4+ preset records or restore quota over stale jobs or incomplete-scan zero usage. |

CLI/MCP/HTTP additions:

- `computeMCP-gatewayctl target-sbatch TARGET --queue Q --environment E
  --set gpus-per-node=2 --dry-run`; `target-shared TARGET --environment E`;
  `target-sbatch-test TARGET --queue Q --environment E`;
  `target-draft SOURCE --environment E`; `slurm-inspect TARGET partitions
  --environment E`; `job-diagnose JOB_ID --environment E`; a granted preset
  alias may be used as `target-sbatch TARGET` for private preview/submit;
  `job-release JOB_ID --reason TEXT [--scheduler-evidence TEXT]
  [--confirm-absent]` is administrator-only.
- `approve REQUEST_ID --access-target TARGET[,TARGET...]` (defaults:
  `max-jobs=1`, no queues/environments), or `--access-target
  TARGET=max-jobs=N,shared-create=BOOL --access-environment TARGET:QUEUE:ENV
  --access-queue-max-jobs TARGET:QUEUE=N --access-queue-test TARGET:QUEUE=BOOL
  --access-queue-associations TARGET:QUEUE=BOOL --access-queue-shared-use
  TARGET:QUEUE=BOOL --access-environment-limit TARGET:ENV=N` or
  `--access-json JSON`/`--access JSON` for complex trees; no legacy grant
  flags exist.
- MCP tools keep their names and closed schemas; optional `environment` is
  accepted on `computeMCP_job_start`, `computeMCP_job_preview`,
  `computeMCP_slurm`, `computeMCP_target_draft`, `computeMCP_job_test` and
  `computeMCP_job_diagnose`. `slurm_capabilities` adds `capability_version=2`,
  `queue_environments`, `config_versions = [2]` and `environment_support`.
- HTTP preview/sbatch/shared/slurm/sbatch-test/drafts/diagnose bodies accept
  optional `environment`; responses add sanitized `environment`,
  `deployment_id`, `deployment_digest`, `recipe_build_revision`,
  `defaults_origin`, `requested_selectors`, `usage` and `effective_rights` where
  applicable, never `deployment_identity`, pins, protected paths or hooks.
  Managed preview adds frozen `queue_limits`; alias preview adds `selector`,
  `physical_target`, `preset`, `preset_locks`, binding/lock digests, `budgets`
  and `preset_quota_exceeded`/`preset_locked` error mapping. `POST
  /v1/jobs/{job_id}/release` is administrator-only. Shared content remains
  physical; aliases are denied there and on inspection, test, draft, installer
  and admin routes. MCP and CLI preserve omitted versus supplied fields so
  explicit `null` reaches lock validation. Parser v8 (`0x1F` delimiter) and
  `queue_limits`/preset additive fields appear consistently across HTTP, MCP
  and CLI.

Unsupported or deferred in config v2: locked presets use a closed
first-release leaf registry with single-parent inheritance, no multiple
inheritance, no null/unlock, no list merging and no automatic alias creation;
raw preset input is rejected, never converted or cloned. Also unavailable:
per-queue SSH credentials, fourth selector, plugin systems, system MPI,
separate provisioning allocations, automatic deployment, automatic home
chown/copy/delete, HTTP/CLI/MCP
endpoint for queue-local pin enrollment or pending-trust job adoption
(`adopt_pending_job_host_key` is an operator-only API action by design),
automatic first-key exchange during managed job attach, clean or fakeroot
downgrade, relaxed host-key checking, native access on Slurm targets, fakeroot
provisioning on sites without protected identity storage/read-only bind, and
any raw scheduler/host shell input. Multi-node admission charges all requested
nodes while container/relay launch remain first-node only. In the hermetic
offline suite site-dependent checks remain fake-tested only; the live-stack
workflow covers a real single-host localhost stack
([live-stack-testing.md](live-stack-testing.md)), and the site checklist in
[config-v2.md](config-v2.md#13-site-checklist-and-limitations) supplements the
checklist above.
