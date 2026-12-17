# Config v2: queue-local environments

Config v2 adds queue-local environments to the policy-controlled native Slurm
extension. An operator defines a target once, its physical queues, and the
environments each queue may run. A client selects a queue and a queue-local
environment; that choice fixes the container recipe and default requested
resources. Changing only a job size uses a typed override, not a new
environment.

Config v2 is opt-in: `config-version = 2` in the entry configuration file only.
An absent `config-version` keeps the legacy v1 parser and behavior unchanged.
The complete synthetic example is
[examples/config-v2.example.toml](../examples/config-v2.example.toml). Legacy
queue profiles, discovery, test policies and client grant lists remain
documented in [slurm-managed-queues.md](slurm-managed-queues.md) for existing
deployments.

All examples are synthetic. No test contacts a live cluster or scheduler:
**site-dependent checks are fake-tested only**. The operator must complete the
site checklist below before enabling v2 queues or grants.

## 1. Version dispatch, includes and ownership

| Question | Authoritative config v2 location |
|---|---|
| Gateway and credentials | Existing `[server]`, `[ssh]`, `[sessions]`, `[auth]`; `[clients.<id>]` keeps token references and `label`, plus optional `admin = true`. Credentials never appear in access trees. |
| Cluster-wide physical limits | `[resource_pools.<pool>]` and `.partitions.<physical>`. Per-client cross-target budgets stay in `clients.<id>.resource_limits.<pool>`. |
| Connection, keys, deployment roots | Target scalars, `T.bundle`, `T.container`, plus `home_base`, `container_user` and `root_mode` defaults. Queue environments cannot override route, storage root or host code. |
| Scheduler defaults and inspection | `T.slurm` keeps `resource-pool`, `default-queue`, `shared-queue`, stage defaults and `inspect`. Discovery fields move to `T.slurm.inspect.fields`. |
| Physical hardware and scheduling policy | `T.queues.<alias>` owns `partition`, account/QoS, durations, hard caps, `.node`, `.allocation`, `.stages`, `.provision-env`, `.test` and `.environments`. |
| Optional reusable software recipe | `T.environments.<name>` provides recipe defaults. A queue-local `Q.environments.<name>` explicitly makes it runnable, applies local values and owns the deployment identity/pin. |
| Target access and limits | `clients.<id>.access.<target>` owns `max-jobs` (default 1), `shared-create` (default `false`) and optional `environment-limits`. |
| Client queue access | `.access.<target>.queues.<alias>` owns `environments`, `max-jobs`, `test`, `associations` and optional `shared-use` (default `false`). |

Rules:

- `config-version = 2` is allowed only in the entry file. A version key in an
  included file, any value other than integer `2`, or a mixed v1/v2 include
  graph is rejected atomically.
- A versionless file containing v2-only markers (`targets.*.queues`,
  `clients.*.access`) fails closed with a migration hint. Never rely on an old
  loader to ignore v2 access controls: stage separately, run a minimum-version
  preflight, and never fall back to the old parser after a v2 load failure.
- Within one merged configuration a target uses either legacy
  `T.slurm.queues` or canonical `T.queues`, never both. Queue
  `bindings`/`presets`/`default-preset` and legacy target-wide client grant
  keys are rejected in v2 with migration hints.
- Non-Slurm targets keep legacy runtime configuration; none of the Slurm v2
  recipe/queue keys apply to them. A v2 access entry for an exact target or
  quoted dotted environment name replaces old `targets` membership and grants
  no sibling environment.
- `cluster_id` remains optional in v2 even for pooled or discovery targets;
  physical coverage is declared through resource pools and targets.
- A canonical Slurm target requires `T.slurm.resource-pool` referencing a
  configured `[resource_pools]` entry. `default-queue` must name a full queue
  when any full queue exists; a pure stub-only target may omit `default-queue`.
  Stubs cannot be `default-queue` or `shared-queue`.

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
max-time = "12:00:00"
max-nodes = 2
max-gpus-per-node = 4
max-cpus-per-node = 48
max-mem-per-node = "300000M"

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

## 2. Queue-local environments and recipes

### 2.1 Queue policy and local environment keys

A full runnable `[targets.<target>.queues.<alias>]` owns the physical partition,
account/QoS (or explicit site-default booleans), `default-time`, `max-time`,
`max-nodes`, `max-gpus-per-node`, `max-cpus-per-node`, `max-mem-per-node`,
optional complete replacement `.node`/`.allocation`/`.stages`, optional
`.provision-env`, optional `.test`, `default-environment`, and local
`environments.<name>`.

A queue-local environment accepts exactly these keys:

`image`, `gpus`, `sandbox`, `build-location`, `architecture`,
`host_key_sha256`, `container_user`, `root_mode`, `clean-image`,
`image-digest`, `nodes`, `gpus-per-node`, `cpus-per-node`, `mem-per-node`,
`walltime`.

A local environment cannot own `partition`, `account`, `qos`, any duration or
hard cap, `stages`, `provision-env`, `runtime`, route/credential fields,
storage root, host-home, private keys, custom commands, trust policy or a more
permissive root mode. Those fields are rejected with an ownership hint.

Target recipes under `[targets.<target>.environments.<name>]` accept only
`image`, `gpus`, `sandbox`, `build-location`, `architecture`, `container_user`,
`root_mode`, `clean-image` and `image-digest`. They are reusable defaults, not
independent runnable endpoints: they carry no host pin, allocation defaults,
host-home or credentials. A target recipe is never automatically runnable on a
queue; the queue-local table is the grant of availability.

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
request. A local `root_mode = "clean"` requires `clean-image` and `image-digest`
and rejects explicit local/recipe `image` or `build-location` overrides.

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

Precedence is queue `allocation.default-gpus`/`default-cpus`, then local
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
`max-*`, node shape, `allocation.max-nodes`, `max-time` and pool limits always
apply.

Example E plan table for the complete example (synthetic):

| Request | Nodes | GPUs/node | CPUs/node | Memory/node | Duration |
|---|---:|---:|---:|---:|---|
| No selectors, authorized default | 1 | 1 | 12 | 75000 MiB | 02:00:00 |
| `development`, `gpus-per-node=2` override | 1 | 2 | 24 | 150000 MiB | 02:00:00 |
| `benchmark` | 1 | 4 | 48 | 300000 MiB | 06:00:00 |
| `development`, two full nodes, no partial overrides | 2 | 4 | 48 | 300000 MiB | 02:00:00 |

Typed overrides accept only `nodes`, `gpus-per-node`, `cpus-per-node`,
`mem-per-node` and `mode`; account, QoS, partition, limits, scripts and raw
scheduler flags are never overrides. A local environment cannot set scheduler
parameters or host commands.

## 3. Client access trees, limits and shared use

Client v2 keys are `token`, `token_hash`, `label`, `access`, `resource_limits`
and `admin`. Legacy `targets`, `job_limits`, `allowed_queues`, `queue_limits`,
`slurm_discovery`, `slurm_tests` and `shared_create` are rejected in v2 with
migration hints. Every v2 client requires `access` (it may be empty). Tokens
and credentials stay on the client or in the tokens file and never appear in
access trees.

`clients.<id>.access.<target>` accepts:

| Key | Meaning |
|---|---|
| `max-jobs` | Non-negative integer (default 1, at most the policy count bound). `0` disables new private starts for this target. |
| `shared-create` | Boolean (default `false`). Shared creation additionally needs a pinned shared queue, `shared-use` and named environment grant on that queue, and positive target/queue allowances. |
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
  separate from displayed private caps.
- Canonical reservations use `(client, target)`, `(client, target, queue)` and
  `(client, target, environment)` tuples; environment limits are target-wide
  across queues for the same client. Concurrency checks, reload, restart,
  reconciliation and release use the guarded durable accounting from the
  managed Slurm layer.
- Rejections distinguish `job_limit_exceeded`, `queue_quota_exceeded` and
  `environment_quota_exceeded`; sanitized status/usage distinguishes quota
  exhaustion from missing hardware.

Shared jobs:

- The fixed `T.slurm.shared-queue` and its queue default environment are pinned.
  Preview/attach requires `shared-use` on that queue plus the named local
  environment grant.
- Creation additionally requires `shared-create = true` and positive target and
  queue allowances. There is no implicit creation through PTY, exec, file
  operations, connect or route refresh.
- Overrides, root-mode/home changes and different requested environments are
  rejected. Attachment checks the persisted environment/deployment identity.
- A shared queue must be a full queue with a default environment; stubs cannot
  be `default-queue` or `shared-queue`.

### 3.1 Admin identity

`[clients.<id>] admin = true` is a config-v2-only explicit boolean (default
`false`). It authorizes administrator-only gateway routes such as reload,
enrollment listing/approval and operator views. It is never implied by access
entries and does not widen the access tree: `admin = true` does not set a
wildcard target ACL, does not bypass queue/environment checks, and does not
exempt the client from its own `max-jobs` or pool limits. The client still needs
explicit `access` entries for target, queue and environment operations. Legacy
v1 administrators remain the old `targets = ["*"]` wildcard; v1 ignores an
unknown `admin` key.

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
  cannot run `shared` or private submissions.
- Discovery fields live only in `T.slurm.inspect.fields` (`partition-limits`,
  `node-shapes`, `gpu-types`, `own-associations`). There is no v2
  `slurm.discovery` list. Per-queue test policy lives only in `Q.test`; there is
  no v2 `slurm.tests` table.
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
- Offline drafts generated from discoverable but non-submittable targets/queues
  contain a canonical local config fragment, a separate proposed grant patch,
  pending trust status and validation digest. Drafts omit host pins, hooks,
  secrets and protected paths, never install, and never grant access. Pending
  trust does not by itself block applying a complete fragment, but a canonical
  environment without a pin fails closed at connection/attach until the
  operator enrolls/verifies the pin.

## 5. Deployment identity, root modes and homes

The deployment root is the existing `T.container.storage-root` (`S`). Let
`D = S/<target>/queues/<queue>/environments/<environment>` using validated,
traversal-free components. Paths are host paths on the cluster filesystem:

```text
D/images/<generation>/sandbox/                         protected build template
D/images/<generation>/base.sif                         verified clean artifact
D/images/<generation>/manifest.json                    immutable provenance
D/writable/<generation>/agents/<client>/sandbox/       persistent private root
D/writable/<generation>/shared/sandbox/                shared job root
D/home/agents/<client>/                                default private home
D/home/shared/                                         default shared home
```

When `T.home_base` is set, the home base resolves once to
`<home_base>/<target>/queues/<queue>/environments/<environment>` instead of
`D/home` (never on top of a legacy dotted-environment suffix). Permissions are
enforced at the host filesystem boundary. Homes are keyed by authenticated
client identity, not container username, persist across jobs and image
generations, and are not copied or deleted by rebuilds. `clean_home` selects a
safe relative subdirectory under the private client home; it neither wipes the
home nor implies clean root mode. Shared jobs reject `clean_home`.

Container account (`container_user`) precedence is local environment, then
same-named recipe, then target `container_user`, then trusted gateway
`COMPUTEMCP_SSH_USER`, then `ubuntu`. Effective values must match the
non-root username grammar (`^[a-z_][a-z0-9_-]*$`, never `root`). The route login
(`T.user`) is separate and unchanged. The resolved account drives build,
SSH dial, `AllowUsers`/authorized keys, home ownership checks, files, PTY, mux
and reconnect. A mismatch fails closed; never fall back to root, the site user
or `ubuntu`. Account changes require a new generation and a reviewed home
ownership move; homes are never chowned automatically. Inventory does not
expose the account or protected paths.

Root mode resolves local environment, then recipe, then target default. An
explicit local/recipe mode rejects conflicting request overrides.

- **`fakeroot`** uses a persistent writable sandbox. The protected generation
  template is built once under a generation lock and never modified. Each
  private client (or the shared job) gets its own persistent writable copy from
  the template; concurrent writers to the same copy are serialized or rejected
  (a second job exits 75 before build/start). The selected home is mounted at
  `/home/<container_user>`.
- **`clean`** requires an operator-approved prepared SIF (`clean-image`) and its
  expected SHA-256 (`image-digest`, `sha256:<64 hex>`). The gateway verifies the
  regular non-symlink source and digest, materializes an immutable 0444
  `base.sif` only if absent, verifies the matching manifest/identity and uses
  `--fakeroot --containall --writable-tmpfs` with disposable job writes.
  `clean` is not a strictly read-only filesystem, does not disable fakeroot
  and does not erase the home. It never builds a writable sandbox. A missing
  file, digest mismatch, missing/incompatible account or conflicting explicit
  image/build setting fails closed; an inherited generic default is not an
  explicit conflict. Trusted provisioning must supply the scoped SSH identity;
  a host key embedded in a shared SIF is never cloned.
- Docker/legacy handling is unchanged. Apptainer-only local settings on another
  runtime are rejected.

Each deployment identity includes target, queue, environment, selected physical
partition, effective resources, resolved container account/root mode, clean
image/digest, image/gpu/build recipe, storage/home roots, recipe build revision
and the queue-local host pin. The gateway persists schema-3 job records with a
frozen `deployment_identity`, `environment`, `deployment_id`,
`requested_selectors` and `recipe_build_revision` before dispatch. Running,
pending and reattached jobs use the stored identity plus current authorization;
they never re-resolve current defaults. Preview/status expose only sanitized
selection, defaults origin and digests, never pins, protected paths, hooks or
credentials.

Queue `provision-env` login and compute lists are independently resolved per
stage; `COMPUTEMCP_PROVISION_ENV` carries login hooks and the multi-line
`COMPUTEMCP_COMPUTE_PROVISION_ENV` carries compute hooks. Environments cannot
inject host code, and previews/inspection/drafts never run either hook.

Manifest JSON records target/queue/environment/deployment id/generation/recipe
revision, root mode, container account, runtime, image/gpus/build-location,
architecture and clean identity. It deliberately excludes the host pin; a
rotated pin changes the deployment digest while image generation reuse remains
possible. Submit/attach verify the manifest and clean artifact; mismatches fail
closed with `manifest_missing`/`deployment_mismatch`. Cleanup/detach remains
available.

## 6. Host-key trust: accept-new and operator pins

Route trust (`route_host_key_sha256`, `known_hosts`) and container/deployment
trust are separate. A canonical queue-local environment owns its own
`host_key_sha256`; target-level pins and target recipes are never inherited.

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
- The explicit operator trust path is
  `Gateway.enroll_environment_host_key(name, queue, environment, fingerprint,
  client=None)` (and the underlying
  `config.pin_queue_environment_host_key`/`bundle.pin_environment_host_key`
  helpers). No HTTP route or `gatewayctl` subcommand is exposed for it at this
  revision; operators enroll through the gateway API or edit the reviewed local
  environment table and reload.
- A canonical environment/job with no pin (pending trust) fails closed at
  connection/attach until operator pin enrollment; automatic first-key exchange
  over a live job stream is not implemented. Do not relax to `"off"` as a workaround.
- Rotating/recreating a container changes its key: verify the new fingerprint
  and replace only that local environment's pin, then reattach/refresh. Old
  jobs reattach to their stored deployment identity and pin; stale generations
  fail closed.

## 7. CLI, MCP, HTTP and shim delta

All existing v1 flags and payloads stay byte-compatible when the new selectors
are omitted. Canonical v2 targets reject `--preset`/preset markers before any
HTTP request or dispatch, including mixed selectors. Legacy `--preset` is
accepted and forwarded with a deprecation warning on legacy targets; MCP has no
`preset` parameter and its closed schema rejects it locally. This branch's v1
schema has no named presets: legacy preset forwarding exists only for
compatibility, and migration blocks raw preset/binding input rather than
inventing identities.

### 7.1 `computeMCP-gatewayctl`

New or extended selectors:

| Command | Config v2 flags |
|---|---|
| `target-sbatch TARGET` | `--environment ENV`, `--queue Q`, `--set K=V` typed overrides, `--walltime`, `--root-mode`, `--clean-home`, `--request-id`, `--dry-run`; legacy `--preset` (deprecated). `--dry-run` calls only `/preview`. |
| `target-shared TARGET` | `--environment ENV`, `--set`, `--root-mode`, `--clean-home`, `--dry-run`; legacy `--preset` (deprecated). Pins the fixed shared queue/environment; downgrades/changes rejected. |
| `target-sbatch-test TARGET` | queue form `--queue Q`, `--environment ENV`, `--walltime`, `--set`; draft form `--draft-id`/`--revision`; mixed selectors rejected locally. |
| `target-draft SOURCE` | `--environment ENV`, `--partition`, `--name`, `--set`, `--walltime`, association flags, `--previous`. |
| `slurm-inspect TARGET OP` | adds `--environment ENV` to the existing `--queue`, `--job-id`, `--partition`, `--cursor`. |
| `job-diagnose JOB_ID` | adds `--environment ENV` (must match the schema-3 record). |
| `approve REQUEST_ID` | v2 tree flags: `--access-json JSON` (alias `--access`), `--access-target TARGET=max-jobs=N,shared-create=BOOL`, `--access-environment TARGET:QUEUE:ENV`, `--access-queue-max-jobs TARGET:QUEUE=N`, `--access-queue-test TARGET:QUEUE=BOOL`, `--access-queue-associations TARGET:QUEUE=BOOL`, `--access-queue-shared-use TARGET:QUEUE=BOOL`, `--access-environment-limit TARGET:ENV=N`; optional `--resource-limit`. Legacy grant flags cannot be mixed with access flags. |
| `config-migrate-environments` | `--config PATH` (or global `--config`), `--output NEW_DIRECTORY`, `--json`; offline only, never contacts the gateway. |

`--environment` uses the same literal name grammar as target names
(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`), with wildcards rejected locally before
any HTTP call. `status`/`clients`/`client` render sanitized `effective_rights`
and `usage` blocks when the gateway supplies additive v2 fields. Preview text
adds `environment`, `deployment_id`, `defaults_origin`, `requested_selectors`
and `usage`; job output adds safe selection fields and never prints
`deployment_identity`. Legacy targets reject `--environment` with
`invalid_request` rather than silently ignoring it.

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

### 7.2 MCP tools

The 31 tool names are unchanged. Additive `environment: str | None = None` is
accepted on six tools:

- `computeMCP_job_start(target, ..., environment?)` (private and shared)
- `computeMCP_job_preview(target, ..., environment?)`
- `computeMCP_slurm(target, operation, ..., environment?)`
- `computeMCP_target_draft(source_target, ..., environment?)`
- `computeMCP_job_test(target, ..., environment?)` (queue form only; draft plus
  environment is rejected locally)
- `computeMCP_job_diagnose(job_id, environment?)`

Their closed input schemas (`additionalProperties: false`) still reject unknown
fields, including `preset`, before any HTTP call. There is no MCP tool for
configuration writes, migration, reload, ACL application, unredacted export or
raw scheduler argv. Hidden target/queue/environment names and absent names
return the same not-found error.

Capabilities (`slurm_capabilities` / `GET /targets/{target}/slurm-capabilities`)
keep `version = 1` and add `capability_version = 2`, `queue_environments`,
`config_versions = [1, 2]` and `environment_support` (from the helper/manifest).
Per visible queue, `environments` lists permitted names with resolved default
resources/architecture, plus `default_environment`, `max_jobs`,
`effective_max_jobs`, `can_submit`, `can_test`, `can_associate`, `runnable`,
`discovery_only`, `stub` and sanitized `reasons`. No pins, protected paths,
shell lines, credentials or hidden names appear. If the helper/manifest reports
`environment_support = false`, a canonical environment plan fails closed with
`unsupported` and zero dispatch; never silently downgrade.

### 7.3 HTTP contract

Closed request bodies gain optional `environment` on:

- `POST /v1/targets/{T}/preview`, `/sbatch`, `/shared`
- `POST /v1/targets/{T}/slurm`
- `POST /v1/targets/{T}/sbatch-test` (queue form; draft form rejects environment)
- `POST /v1/targets/{source}/drafts`
- `POST /v1/jobs/{id}/diagnose`

Example preview body:

```json
{"queue": "gpu-v100", "environment": "development", "overrides": {"gpus-per-node": 2}}
```

V2 error mapping additions: `environment_quota_exceeded` → 409,
`unsupported_history` → 409, `acl_not_in_fragment` → 400; existing
`shared_create_denied` (403), `pool_state_unpriced` (503), `not_found` (404,
identical for hidden/absent objects), `invalid_request` (400), `plan_invalid`
(422) and rate-limit `Retry-After` behavior remain. Canonical v2 preset/binding
fields are rejected 400 before dispatch. Shared v2 pins the queue default
environment and rejects differing environment/overrides/root/home.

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

## 8. Migration from legacy v1

Run the offline translation and inspect its report before changing live files:

```sh
computeMCP-gatewayctl config-migrate-environments --config /etc/computemcp/config.toml
computeMCP-gatewayctl config-migrate-environments --config /etc/computemcp/config.toml \
  --output /tmp/computemcp-v2-candidate --json
```

Behavior:

- Default is report-only: no file is created or modified, no gateway/network
  access occurs, and no reload or live probe runs. `--output NEW_DIRECTORY`
  writes exactly `<NEW_DIRECTORY>/gateway.v2.toml` (0700 directory, 0600 file,
  `O_EXCL`) only into a new or empty real directory; existing files, non-empty
  directories, symlinks and symlinked ancestors are refused. It never overwrites.
- The candidate is validated with the real loader before and after write and is
  compared with the old effective plan, rendered sbatch/srun argv, grants and
  limits, resource cost, deployment path roots and trust for representative
  clients and named selections. Mismatches are blocking and exit nonzero.
- Source includes are resolved; the candidate is self-contained with a
  provenance header. Inputs are untouched. Raw tokens are never copied; existing
  inline `token_hash` values are preserved and `[auth] token_file` is omitted
  from the candidate. Reports contain no raw credentials, pins or secrets.
- Translation moves `T.slurm.queues.*` to `T.queues.*`, converts explicit
  `T.environments.*` to recipes, intersects old target/queue/grant rights into
  `clients.<id>.access.<target>` (preserving job/queue/environment limits and
  shared rights), maps `slurm.discovery.fields` to `slurm.inspect.fields`, maps
  `slurm.tests` to `Q.test`, and keeps non-Slurm/Docker targets unchanged with
  exact access entries.
- Blocking conditions include: wildcards (`targets = ["*"]`,
  `@all-visible`), implicit base access, multiple environments per queue or one
  environment shared across queues, unresolved partition/test aliases,
  visibility or submission-visibility mismatches, duplicate aliases with
  unequal rights, unsupported legacy environment keys, raw
  presets/bindings/provisioning keys, legacy unprofiled Slurm targets, mixed or
  already-v2 inputs, candidate validation failure, plan mismatch, unpriced or
  unmapped historical charges, and unsafe output directories. Never widen
  visibility to make migration succeed.
- Legacy v1 has no queue-local deployment directories; relocation to
  `S/<target>/queues/<queue>/environments/<environment>` and home moves are
  reported as `path_changes` plus a `path_relocation` warning. The operator
  reviews data movement before activation; nothing is moved or deleted
  automatically. Old format stays active until the operator approves and applies
  the candidate. No identity/key cloning occurs.

## 9. Legacy compatibility and deprecation

- An absent `config-version` keeps the previous parser, including legacy
  unprofiled targets, Docker/non-Slurm targets, legacy dotted environment
  addressing, shared behavior and quota semantics (QE15).
- Legacy `--preset` on legacy targets is accepted, warns that it is deprecated
  and forwards the selector unchanged. Canonical v2 targets reject preset
  fields before dispatch on every managed route, including mixed selectors.
- Legacy targets reject `--environment`/`environment` with `invalid_request`.
  There is no silent downgrade from a v2 environment request to a legacy plan.
- Old request IDs remain replay-safe: replay checks current authorization, then
  compares the persisted original intent. Identical canonical intent returns the
  original record; changed intent conflicts. Old schema 1/2 records remain
  readable and reconnect with stored bindings; canonical replay against a
  pre-schema-3 record returns `unsupported_history` and canonical admission on a
  pool with unmapped active history fails with `pool_state_unpriced` until
  reconciled/drained. Unsupported historical requests fail closed with no side
  effects.
- Old helper/mux peers without `environment_support` keep legacy relay behavior
  but cannot execute canonical v2 environment plans (`unsupported`, no second
  login or fallback). Upgrading the gateway before helpers is safe in
  compatibility mode; enable v2 only after compatible helper/manifest
  preflight.
- Legacy unprofiled Slurm targets either stay versionless or migrate to one
  reviewed canonical queue; they never receive new Slurm queue access through a
  legacy wildcard. Legacy deployment directories are never auto-deleted.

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
  union and no implicit default environment. Admin identity authorizes admin
  routes only and never bypasses target/queue/environment authorization or
  limits.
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
  writers are serialized or rejected. `clean` uses an operator-verified SIF and
  digest and never downgrades to a writable build. Host-key pins live only in
  the declaring queue-local environment table; never copy target pins into
  recipes or new queues, and never expose or clone a host key embedded in a SIF.
- Site isolation gates remain mandatory: untrusted container code must not
  authenticate directly to Slurm, reach scheduler sockets, modify trusted
  helpers/state or read other clients' homes. PATH shims are not enforcement.
  Sites unable to guarantee isolation keep v2 queues disabled.

## 11. Limits and defaults

| Item | Default / bound |
|---|---|
| Target `access.max-jobs` | 1 when omitted; `0` disables private starts; non-negative integer within policy count bound |
| Queue `access.max-jobs` | Inherits target cap when omitted; effective `min(queue, target)`; positive value requires environments and a non-stub queue |
| `environment-limits.<name>` | Optional non-negative target-wide cap across queues; grants no access; names a known recipe/local environment |
| `shared-create` / `shared-use` | `false` by default; creation also requires positive target/queue allowances and pinned shared queue/environment grant |
| Inspect timeout / output / cache | 10 s / 262144 bytes / 30 s (`cache-seconds = 0` disables) |
| Pagination | Default 100 / max 500 / cursor 600 s / max offset 10000 |
| Draft lifetime / live drafts / revisions | 30 min / 8 per principal per source, 16 total / 8 |
| Test attempts / min interval | 5 per draft lifetime / 15 s; rate limits remain per pool/principal |
| Queue `max-time` / `default-time` | Required exact whole-minute durations; `default-time <= max-time` |
| Environment seed/revision hashes | `sha256:` recipe build revision hashes target/queue/environment recipe identity without the host pin; deployment digest includes the local pin |
| `image-digest` | `sha256:` plus 64 lowercase hex for clean images |
| Job record schema | New canonical records persist schema 3 with frozen environment/deployment identity; legacy schema 1/2 records remain readable and are never relabeled |
| State/draft permissions | State/draft dirs 0700, files 0600; protected deployment templates/manifests are read-only during jobs |

## 12. Rollback

Roll back v2 by stopping new work while keeping observation and cleanup:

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
   in disabled/legacy mode until jobs drain.
4. Never delete the state root, job records, legacy deployment directories or
   client homes during rollback. Restore migration backups and separate ACL
   patches under operator review; reload explicitly.
5. For a rejected draft/installer change, use the installer's rollback output or
   restore the backup config/include, remove the added fragment and reload. ACL
   changes and host pin enrollment are manual operator actions.

Operator actions for stuck states: keep state; use stable managed identity,
correlation token and sanitized scheduler evidence for reconciliation. Missing
accounting stays unavailable, not zero. A lost route is reopened with
`target-open` (and `--2fa` when required). Escalate unclear records with target,
managed job id, correlation token and evidence; never resubmit or relabel.

## 13. Site checklist and limitations

Operator-only site validation, separate from repository tests:

- Verify scheduler authentication is unreachable from untrusted containers,
  trusted state/launchers are not writable and scheduler sockets cannot be
  reached directly.
- Verify route/mux behavior under site `MaxSessions` limits, including PTY
  traffic alongside inspect/test/submit/attach/detach/cancel.
- Verify Apptainer 1.x, fakeroot path, UID/GID mapping, prepared clean SIF
  content and its SHA-256, per-client home ownership/permissions and shared
  home isolation. Confirm `container_user` exists with the expected home,
  permissions and UID/GID policy in the prepared image and that the route login
  `user` is unchanged.
- Verify filesystem boundary permissions and no symlink/traversal escape in
  `storage-root` and `home_base`; confirm login and compute nodes see the same
  sandbox paths and shared storage.
- Verify scheduler `sinfo`/`squeue`/`sacct`/`sacctmgr` output formats and site
  wrappers, `sbatch --test-only` behavior, account/QoS pairs and site-default
  syntax, pool coverage (every physical-capacity user enrolled), and that
  native scheduler limits agree with gateway accounting.
- Verify helper/manifest `environment_support` negotiation, protected settings
  and manifest verification, clean SIF/account verification, generation and
  writable locks, and that a second concurrent writer is refused or serialized.
- Pilot read-only inspection first, then authorized test-only on a small known
  shape, then one bounded managed canary under separate explicit approval with
  accounting, cleanup and cancellation checks. Sites unable to enforce
  isolation remain disabled.

Explicit limitation: **site-dependent checks are fake-tested only**. Tests use
fake Slurm/Apptainer executables, synthetic keys, temporary roots and isolated
routes. They do not contact a live cluster, validate a real Slurm/Apptainer
version or plugin, prove accounting visibility, verify site-default syntax,
check real host-key pins or prove production filesystem durability.

Unsupported/deferred at this revision:

- Named presets/bindings are absent from this branch's v1 schema. Legacy
  `--preset` exists only as a compatibility flag; v2 rejects it. Migration
  reports raw preset/binding input as blocking and never clones keys or invents
  identities.
- No per-queue SSH login/credentials, no fourth selector, no cross-product
  targets, no plugin system, no new system MPI, no separate provisioning
  allocation, no automatic deployment and no arbitrary host shell.
- No automatic migration of wildcard access, implicit base environments,
  multi-preset identities, split/multi-queue environment identities, homes or
  deployment directories; no automatic home chown/copy/delete or key cloning.
- No HTTP route or CLI subcommand for queue-local host pin enrollment at this
  revision; use the gateway API/operator config edit. Automatic first-key
  exchange during managed job attach is not implemented; enroll the pin first.
- No automatic clean/fakeroot downgrade, no missing-SIF fallback, no retry as a
  legacy/root/ubuntu account, no data deletion on rebuild.
- No MCP/config-write/install/reload/migration tool; no raw scheduler options or
  scripts; no multi-node per-node container steps or system MPI (multi-node
  plans use the first allocated node's container/relay as before).

## 14. Acceptance coverage summary (QE01–QE23)

The repository integration and module tests cover the following follow-up
acceptance behaviors with fake schedulers, temporary stores and synthetic keys.
The current status matrix lives in `docs/acceptance-matrix.md`.

| ID | Covered behavior |
|---|---|
| QE01 | Load examples A–D with a complete fixture/includes; two runnable queues, three deployments, recipe precedence, no synthetic targets. |
| QE02 | Single environment implicit default; multiple without default, missing reference and unauthorized default fail deterministically with no fallback. |
| QE03 | Example E plan/rendered argv table, CPU-only queue, over-cap overrides and full-node conflicts rejected before submission. |
| QE04 | Two users, local/inherited environments, dotted aliases, wildcards, cache/pagination; no second-entry access or hidden-name disclosure. |
| QE05 | Deny privileged local keys, injected scheduler parameters and ambiguous legacy/canonical merges; reload atomic; no bypass or shell input. |
| QE06 | Concurrent benchmark/development requests competing for the last queue slot; exactly one dispatch, one bucket, same pool after restart. |
| QE07 | Same recipe on two queues, rotated pin, stale generation, direct and mux reconnect; isolated paths/keys and original-deployment reattach. |
| QE08 | Distinct login/compute hooks and builds, offline preview and scheduler-only test; correct stage/path, never builds/runs hooks/submits. |
| QE09 | Agent draft on a discoverable non-submittable partition; canonical local config, pending trust marked, no install or grants. |
| QE10 | Offline migration of a single binding/include graph/explicit grants; effective plan, ACL, cost, path and pin preserved; no live writes. |
| QE11 | Multi-preset shared identity, implicit base, changed defaults and unresolved aliases produce blocking reports; no key cloning or silent changes. |
| QE12 | Old CLI/MCP on legacy, preset on migrated target and unsupported gateway: old semantics preserved or explicit failure; flags never dropped. |
| QE13 | Replay across reload/migration, lost ack, revoked user, pending job and rollback; no duplicate, no quota release on uncertainty, cleanup works. |
| QE14 | CLI, HTTP and MCP parity on the same normalized fixtures; equal plans, costs, errors, filtered inventory and documented help. |
| QE15 | Legacy unprofiled environment, Docker and prior shared jobs keep old loader, addressing, pins, idle policy and home isolation. |
| QE16 | Two container accounts behind one route, precedence, invalid/root user, mismatched SIF and reattach; route user unchanged and fail closed. |
| QE17 | Explicit `home_base`/fallback, separate clients/queues/environments, shared/`clean_home`, traversal and rebuild; mounted account home persists. |
| QE18 | Fixed clean/fakeroot across HTTP/MCP/CLI, missing artifact, bad digest, temporary writes and concurrent sandbox users; no downgrade or cross-write. |
| QE19 | Empty stub with/without matching client entry; defaults, guessed alias, shared, direct HTTP and test yield only authorized inspection/draft; no allocation. |
| QE20 | Stub test grant, missing pair, hidden association and activation; only authorized test-only probes; becoming runnable grants no submission. |
| QE21 | Race across V100 environments/H100 under example caps, restart and lower caps; inheritance and zero semantics enforced. |
| QE22 | Split includes, credentials, legacy quotas, dotted grants, wildcard, aliases and unpriced history; no expansion/duplicate counters/secret disclosure; blocking conversion. |
| QE23 | Complete v2 fixture through real loader, approval UI/CLI and reload; mixed ACL/schema and misspelled stub keys rejected atomically; legacy suite passes. |
