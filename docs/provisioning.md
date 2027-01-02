# Provisioning the remote development container

The gateway needs a persistent, key-only SSH endpoint inside a remote
development container to dial. Handing it to the gateway is one of two
workflows; you use whichever matches your system. This page organizes the
provisioning content that used to sit across several README sections.

| Workflow | When to use it |
| --- | --- |
| **A: computeMCP-managed provisioning** via `[targets.X.bundle]` | The route connection is your only trusted path to the machine and you want the gateway to deploy, build, start, and keep the container alive. Cover: bare Docker host, Slurm login node, Slurm + Apptainer. |
| **B: Existing or custom environment** via `provision_command` / `close_command` / `connect_command` | The container (or tool) already exists, the scheduler is site-specific and out of band, or the site scripts already own the job. The operator maintains the recreation logic by hand. |
| **C: Native host access (opt-in)** via `native_access = true` | You deliberately want an agent to use a non-root host account directly with no container sandbox on a non-Slurm target. This is disabled by default because exec/PTY/SFTP run unsandboxed; see section 2.9. |

Key ownership rule that applies to both under workflow A: **the gateway
deploys "and runs" the bundle over the route connection, so no manual
`docker run` and no manual `apptainer build` are required.** Manual creation
scripts in [`examples/`](../examples/) are for workflow B only (or for testing
wiring in workflow A); they are never "required" when a `[bundle]` block is
selected.

Every example lives under
[`examples/`](../examples/) and is indexed at
[`examples/README.md`](../examples/README.md).

---

## 1. Workflow A: computeMCP-managed provisioning

### 1.1 Select the bundle

Add a `[targets.X.bundle]` block. The only declared bundle identifier is
`source = "computemcp-container"` for the shipped package
(`src/compute_mcp/bundles/computemcp-slurm/`); the old `computemcp-slurm`
bundle alias is rejected.

All other configuration is placed in the surrounding target block:
`[targets.X]`, `[targets.X.node]`, `[targets.X.allocation]`,
`[targets.X.slurm.*]`, `[targets.X.container]`.

```toml
[targets.example]
ssh_targets = ["example-login"]
user = "agent"
client_key = "/home/USER/.ssh/computemcp_container"
host_key_sha256 = "SHA256:REPLACE_WITH_CONTAINER_HOST_KEY_FINGERPRINT"
host_key_algorithms = ["ssh-ed25519"]

[targets.example.bundle]
source = "computemcp-container"
# deploy-dir = "$HOME/computemcp/bundle"    # default: <container.storage-root>/bundle
# auto-deploy = true                        # default; false pins the deployed copy
# provision-env = ["source /etc/profile.d/modules.sh", "module load apptainer"] # site init first; one shell line per entry

[targets.example.container]
runtime = "apptainer"                       # or "docker", "podman"
storage-root = "/scratch/USER/computemcp"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]                           # subset of nvidia, amd, intel
host-home = "/scratch/USER/computemcp-host-home"
# build-location = "login"                  # or "compute" (Slurm only)
```

Because a bundle block is present, `provision_command` is **not** required:
the gateway itself runs the deployed helper. Canonical Slurm targets reject a
non-empty `provision_command` at config load and always use the shipped bundle;
only a non-Slurm bundle target may set `provision_command` alongside `[bundle]`
to opt back into manual management.

The gateway deploys the bundle over the route connection. It creates
`deploy-dir` with `mkdir -p` over the exec channel first, uploads over SFTP,
and closes the SFTP channel before the provision command runs. When SFTP is
unavailable the fallback streams the base64 payload over stdin into a
same-directory temporary file and publishes atomically with rename (refusing
a symlink target and removing its temporary file on failure), so the payload
never enters a command argument. Deploy and provision therefore use one
session channel at a time, which a login node with `MaxSessions 1` requires.
A reconnect with an unchanged bundle skips the upload (content hash marker);
`auto-deploy = false` pins the deployed copy.


### 1.2 Bundle keys

| Key | Type | Behavior |
| --- | --- | --- |
| `source` | string | `computemcp-container` only; the old alias is rejected. |
| `deploy-dir` | string | Remote directory on shared storage. Accepts an absolute path or the exact runtime-resolvable prefixes `$HOME`, `$HOME/...`, `~`, `~/...` under the canonical path policy: control/disallowed characters, `.`/`..` components, repeated slashes, relative paths and root `/` are rejected; one trailing slash is normalized (double trailing `//` rejected); the path is validated at config load, bundle resolution deploy recheck and runtime deployment layout, must not overlap the target state path, and is a protected path for resolved homes/`host_home`. Default: `<container.storage-root>/bundle`. The direct shell provision helper checks only the default `<storage-root>/bundle` deploy path for home overlap; custom `deploy-dir` is enforced at config/bundle layout. Runtime provision/container helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state against homes, `home_base`, `host_home`, deploy, environment, image and writable paths and reject a state directory containing the storage root (state may live under the storage root). Must be visible to **both** login and compute nodes. |
| `auto-deploy` | bool | `true` (default) re-uploads when the content marker differs; `false` pins the copy already on the login node. |
| `provision-env` | list of strings | Each entry is one shell line executed in non-interactive Bash with a minimal environment. Login lines apply once at helper startup before Slurm/prerequisite tool detection and explicitly for `attach`/`shell` actions (a guard prevents a second evaluation in the same process), so a hook can put module-provided tools on `PATH`; compute lines apply inside the container-start path on the job node. In config v2 an absent queue `provision-env` table or an empty stage list falls back to these target bundle lines for that stage, while non-empty queue stage hooks override them. If a line calls `module`, an earlier line must initialize the site module system (for example `source /etc/profile.d/modules.sh`). A bare `module` without initialization fails closed before prerequisite checks/build/submit with an actionable message; the full login environment is never inherited. |

The setup wizard asks for `provision-env` as one answer line. Separate
multiple commands with commas (`source /etc/profile.d/lmod.sh, module load
apptainer/1.5.0`) and press Enter only after the full list; do not press Enter
between commands. A line containing shell separators such as `;` stays one
entry and runs through bash. Noninteractive answers also accept a JSON array
of strings, and the wizard reports the stored line count. An empty answer is a
no-op.

### 1.2.1 Minimal inspection-only target (no container/image)

To discover queues and node shapes before choosing a runtime or image, create
an inspection-only target with `computeMCP-gatewayctl --add-target --minimal`
or `computeMCP-gatewayctl target-add --minimal` (`--minimal` requires one of
those target-add forms). The flow asks target name, SSH alias (tunnel route),
remote user, endpoint/bundle key path, optional route host-key fingerprint
(`SHA256:...`; blank uses local `~/.ssh/known_hosts` and never disables
verification), 2FA, route control (`client` or `operator`, default `client`),
bundle deploy directory, one or more discovery stubs
(`ALIAS=PARTITION` or `PARTITION`) and a resource pool only when several pools
exist. It writes route fields, `[bundle]` with `source = "computemcp-container"`
and explicit `deploy-dir`, `[slurm] resource-pool`, active `[slurm.inspect]`
and stub queues only. No `[container]`, image, runnable queue, environment,
node/allocation/stages, default-queue, shared-queue, provision-env, token or
client grant is written.

A pure stub target may omit `[container]` only with that explicit bundle
deploy dir; runnable queues still require container runtime and storage-root.
Route open (`target-open`, no job) deploys the fixed inspection helper. Allowed
operations are route open, `slurm.inspect` (`partitions`, `jobs`, `accounting`,
`diagnose`, `nodes` — enabled by default when a present `slurm.inspect` table
omits `operations`, and disabled by an explicit list omitting `nodes`),
`discover_partitions`, `own_associations` (queue-scoped `nodes` requires an
explicit authorized queue alias) when explicitly granted,
and offline drafts. Jobs/preview/submit/test, exec, PTY, SFTP, native host
access and raw host shells remain unavailable. `admin = true` synthesizes full
target/queue/environment and private-job access across configured targets; for
non-admin clients the printed snippet adds `[clients.<id>.access.<T>]
max-jobs = 0` plus empty queue entries (add `associations = true` per queue
for own associations). Current discovery scope
covers only configured, visible stub partitions, so supply each partition as a
stub; wildcard/unscoped discovery is not implemented. After inspection, generate
a full target TOML with `target-draft`/`computeMCP_target_draft` and add
`[container]` runtime/storage-root, image or clean recipe, node/allocation/stage
policy and queue-local environment pins; drafts from this source report
`container_runtime_required` and `environment_image_required`.

Login-node prerequisites: Slurm client tools (`sbatch`, `squeue`, `scancel`,
`srun`), Bash, `flock`, `python3`, and the selected runtime (`apptainer` or
`docker`). Compute nodes need the same runtime, `python3`, Bash, and `flock`.

Optional Slurm helper environment is configured on the gateway process, not in
TOML: `COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH` and
`COMPUTEMCP_SLURM_CONF`; the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias is
rejected fail-closed. The gateway wires them into direct helper launches and the
persistent mux helper. Scheduler child `PATH` is the tools directory, then site
directories, then `/usr/local/bin:/usr/bin:/bin` (deduplicated); `HOME` is
derived from the helper account's `passwd` entry; `COMPUTEMCP_SLURM_CONF` is
exported as `SLURM_CONF`; inherited `SLURM_*` variables stay stripped. Invalid
or missing configured paths fail closed as `tool_path_invalid`.
`COMPUTEMCP_SLURM_TOOLS_DIR` and every `COMPUTEMCP_SLURM_PATH` site directory
must be absolute existing real directories: every component from `/` to the
final entry must be a directory owned by the helper account or root (foreign
owner rejected) with no symlinks and no group/world write bits; a root-owned
sticky ancestor (notably `/tmp`) is allowed but the final entry never is. The
helper and mux validate with lstat plus an `O_NOFOLLOW|O_DIRECTORY` reopening
walk and fstat recheck immediately before launch; the gateway applies the same
best-effort check to entries visible on its own host and leaves remote-only
entries to the helper. Fixed system PATH directories are trusted constants.
The gateway-side direct helper
response decoder tolerates leading shell startup lines before one complete
trailing JSON object but rejects trailing content, control characters,
duplicate JSON keys and non-finite numbers. The batch script and container
dispatcher append missing fixed system directories to `PATH` and propagate a
runtime-tool failure fail closed; the batch script recovers a stripped `HOME`
from the account database. See
[configuration.md section 17](configuration.md#17-environment-variables).

### 1.3 What the helper does

When the gateway deploys and runs `computemcp-provision.sh`:

1. **Build or reuse the sandbox / image** on the login (or compute) node
   depending on `container.build-location`. The default location builds on
   the login node. On Apptainer, the sandbox is content-addressed by the
   gateway bundle hash when `auto-deploy = true` (the default), so a gateway
   upgrade re-builds only when needed.
2. **Install the container SSH key**. For a bundle target the gateway
   reads `client_public_key` or derives it from `client_key` (the `.pub` half, or `ssh-keygen -y` if
   only the private half is present). For an
   [agent-only target](configuration.md#agent-only-targets) it is the key that the
   login host accepted. The private key stays on the gateway
   host; only the public half travels.
3. **Submit a single-node Slurm allocation** when
   `[targets.X.slurm.sbatch]` / `[targets.X.container]` are present and
   Slurm is on PATH. Direct (non-Slurm) hosts skip this step entirely and
   the container starts on the login/route node.
4. **Start a relay** on the login node (`computemcp-relay.py`) that persists
   the concrete forwarded port across reconnects, so several targets on one
   login node never collide. The default is an ephemeral loopback port; a
   fixed override is possible via `COMPUTEMCP_FORWARD_PORT`.
5. **Print `ENDPOINT host:port`** to stdout. The gateway follows the
   endpoint through `ssh_targets` and dials into the container's sshd.

For a durable multi-job Slurm target the same provisioner exposes the
`submit`, `observe`, `attach`, `cancel`, and `detach` actions. The gateway calls
`submit` for `target-sbatch` and `target-shared`, polls `observe`, calls
`attach` when the allocation runs, and calls `cancel` only for an explicit
`job-stop`. Teardown calls `detach`, which never signals the scheduler. Each
job gets its own `state/jobs/<job_id>/` directory, relay, container instance,
and runtime files. By default the gateway reaches each relay through a
direct-tcpip forward on the shared route connection; a login node that allows
only one channel per connection uses the optional `job_transport = "mux"`,
where a login-node `computemcp-mux.py` multiplexes those per-job relays over
the single outer channel.

Federated accounting projections include `Cluster`, optional `NodeList`,
`DerivedExitCode` and `Reason` (hostlist <=512 bytes/<=256 expanded nodes,
128-char sanitized reason, `Comment` non-identity), plus optional `TimedOut`
only when the installed `sacct --helpformat` lists it (Slurm 23.11 omits it;
newer versions are expected to expose it, with 24.05 remaining a site check).
The helper probes `--helpformat` once per process, fails
closed on probe failure, and advertises `sacct_field_variant`
(`timed_out`/`base`); the gateway rejects unknown or mismatched variants.
Operators confirm the installed `sacct --helpformat` field list. A configured route/config
`cluster_id` scopes `sacct` accounting and `sacctmgr` `own_associations`
queries (`--clusters=<cluster>` or `where cluster=<cluster>`); it never threads
through `sinfo`/`squeue` discovery, `partitions`, `discover_partitions` or jobs
inventory, which stay unscoped. `jobs` and `diagnose` forward
`--clusters=<cluster>` only for an unambiguous observed durable record.
`INSPECT` uses `sinfo -a` and `squeue --all` so hidden partitions and states
remain visible. Known-ID `OBSERVE` accounting uses exact `-j`, user and cluster
with no lookback; only no-ID binding recovery uses the configured
`accounting-lookback-seconds` window. Managed array/step rows fail closed while
unrelated valid rows are ignored; the shared scheduler state vocabulary treats
unknown states as non-terminal. The helper time parser accepts single minutes
above 59, `minutes:seconds`, `hours:minutes:seconds` and day forms
(`days-hours[:minutes[:seconds]]`) with post-dash day fields as hours and
non-zero seconds rejected. A signaled or negative-return-code sbatch/test-only
run is inconclusive `submit_outcome_uncertain`; a completed non-zero test-only
exit remains rejected. Protected scheduler-id matching is exact or
array/step-prefix on the first delimited job-id field only. Container start
stops a started Apptainer instance or newly started Docker container when the
post-start banner fails, and `computemcp-job.sh` marks start as attempted
before invoking `container.sh`. A direct v2 container start holds the
writable-sandbox lock through a detached lock holder that inherits the open
descriptor until stop/exit; login `prepare`/`configure` acquire the same lock
before generation, build, configure or home writes, so a concurrent writer
exits 75 without changing writable, home or template files.

The bundle ships the fixed helpers (`computemcp-provision.sh`,
`computemcp-container.sh`, `computemcp-job.sh`, `computemcp-relay.py`,
`computemcp-mux.py`, `computemcp-sudo.sh` and the typed operations helper
`computemcp-slurm-ops.py`), `bundle-manifest.json` and its `README.md`.
Managed profiles, inspection, drafts and `sbatch --test-only` use the typed
operations helper through fixed argv or mux protocol version 3 with minimum
protocol 3 over the same route; see
[slurm-managed-queues.md](slurm-managed-queues.md). Managed `sbatch`/`srun`
stages use the expanded allocation allowlist with scalar values and long
option keys only (`ntasks` is the only accepted task-count key and short `n`
is rejected), reject submission-only options and
`#SBATCH`/`#PBS`/`#BSUB` script directives, require non-null `constraints` and
`partition` bindings on v2 SUBMIT (`missing_constraints`/`partition_required`;
no legacy omission path), bind partition/account/QoS/argv/resources to the
frozen settings (`settings_mismatch`/`constraint_mismatch` on mismatch,
including exact provision-env hooks), require the
canonical `computemcp-<20hex>` job-name token, reserve up to 10 s for sbatch after
prepare (leaving at least 1 s for prepare; sbatch capped at 10 s with a 1 s
floor), and on an unexpected cluster ack preserve the parsed scheduler
id/cluster, attempt a safe cluster-scoped `scancel`, and return `inconclusive`
`cluster_mismatch` with `cancel_unproven = true` and no cluster-side
`jobid`/`cluster` state files. The gateway retries bounded CANCEL; only a
transport status `ok` with an explicit authoritative proof record
(`cancel_unproven = false` plus proof fields such as `cancel_status`/
`cancel_code` in the allowed set or `cancel_requested = true`, matching the
scheduler id, with no failure marker) rejects with 409 and uncharges. Generic
`status = ok`/`code = cancel_requested`, `cancel_requested = true` without
explicit `cancel_unproven = false`, and retry responses without that proof are
unproven and keep the charged uncertain record with its scheduler id/cluster
until reconcile/operator action.
Closed direct/mux routes report `route_not_connected`; missing manifests,
tools or deploy layout report `operator_action_required`. The manifest pins helper
protocol 1, renderer revision `computemcp-slurm-renderer-v3`, parser version
`computemcp-slurm-ops-parser-v8` with per-scheduler `parser_versions`
(including `squeue-delimited-v4`, `sacct-delimited-v4` and
`sinfo-delimited-v2`, `nodes-delimited-v1`), `inspect_kinds`, bundle revision 8, and additive capabilities
`environment_support`, `job_name_binding_v1`, `stdout_stderr_separated`,
`test_only_estimate`, `build_manifest_v2`, `headless_jobs_v1`,
`target_workspace_v1`, `data_mounts_v1`, `job_artifacts_v1`,
`data_source_create_v1`, `placement_overrides_v1`,
`test_only_placement_verify_v1` and `derived_clean_v1`; its operation list adds `DATA_CREATE_SOURCE` at
remote cost 0 for pending-request approval of a missing single-level source. It
participates in the bundle content digest so an upgraded bundle is redeployed
on the next connect. Deploy the gateway before deploying this bundle revision:
an old gateway rejects the unknown `test_only_placement_verify_v1` manifest key
fail-closed, while a new gateway rejects an old manifest through the parser v8
and `inspect_kinds` contract mismatch for typed operations, treats missing
capabilities as false on an old deployed manifest, returns 409
`unsupported_capability` for artifact/log-paging retrieval, and fails approval
of a missing source closed
with `data_capability_missing`/unsupported capability while legacy logs,
`OBSERVE`, `SUBMIT` and existing-source approvals remain functional. Parser
v8 uses unit-separated (`0x1F`) squeue/squeue-binding projections so pipes in
job names/comments cannot shift fields, isolates malformed ordinary rows with
bounded skip warnings while managed identities fail closed, accepts bounded
comma-separated partition lists and documented node-state suffixes, and splits
GRES/features only outside parentheses. Mux honors a validated `timeout_s` for
every typed operation and uses the 900 s provision default when managed
lifecycle requests, including `OBSERVE` and `CANCEL`, omit it; gateway callers
pass a 905 s client deadline (helper 900 s plus 5 s mux grace), and the
transport fallback uses `timeout_s + 5` capped at 7205 s or 905 s when absent.
The gateway reads the deployed `bundle-manifest.json` over the route connection
with a fixed bounded remote `head -c 262145 -- <quoted path>` read (one byte
past the 256 KiB helper response bound, so missing, empty or oversized
manifests fail closed without unbounded buffering) and applies
operation-specific capability/parser gates (`job_name_binding_v1` for managed
known-ID observe/cancel, `stdout_stderr_separated` for typed
inspection/TEST_ONLY/managed results, `test_only_estimate` for TEST_ONLY,
`build_manifest_v2` for new builds, `data_mounts_v1` for data-mount plans,
probes, activation decisions and `COMPUTEMCP_DEPLOYMENT_GENERATION`/
`COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` settings, `data_source_create_v1` for
pending-request `DATA_CREATE_SOURCE` creation of a missing single-level source,
`job_artifacts_v1` for artifact
list/download and log paging over the additive `OBSERVE` fields,
`renderer_revision` and `inspect_kinds` equality, and manifest
`parser_version`/`parser_versions`; artifact list/read responses must carry
`computemcp-slurm-artifact-list-v1` and
`computemcp-slurm-artifact-read-v1` respectively and paged-log responses
`computemcp-slurm-logs-v1`, with these response parser checks separate from
the manifest `parser_versions` mapping); helper `--capabilities` remains an
operator diagnostic. Legacy log tails do not require `job_artifacts_v1`. Artifact reads
are current-bytes reads over recorded workspace/data roots with descriptor-
relative `O_NOFOLLOW` traversal, pre/post identity tokens and no job/endpoint/
mutation; log paging uses raw byte offsets with bounded UTF-8/ANSI CSI safe
cuts (`limit + 1024` maximum raw page only for a CSI sequence starting at the
page offset). The helper exposes typed `DATA_PROBE` (pure-Python route-node
directory observation without shell interpolation; read-only, with parent
metadata on missing-directory records), `DATA_CREATE_SOURCE` (single-level
`mkdir` under canonical `expected_parent` as the route account for
pending-request approval of a missing source, mode `0755` masked by umask,
no recursive parents; only paths reported missing by `DATA_PROBE` are created,
existing directory follows existing-source approval, existing file returns
`data_source_not_directory`, dangling symlink returns `data_source_missing`,
and `DATA_CREATE_SOURCE` itself refuses any existing target (file, directory
or symlink) with `data_source_changed`) and `DATA_ACTIVATE`
(atomic mode-0600 one-use activation decision write); `SUBMIT` carries an
additive `data_mounts` plan only when nonempty and supported, the provisioning
helper validates the plan and writes protected `<job_state_dir>/data-plan.json`
before `sbatch` (private digest includes full mount specs; shared digest uses
client-independent mount facts plus audience, with per-client grant
IDs/revisions as separate audience evidence), and `computemcp-job.sh` runs the
compute-node activation gate before any container or user command. The gate
validates the helper-written plan shape, sources and digest; a nonempty data
job with a missing, malformed, tampered or digest-mismatched plan file fails
closed, while an empty selection keeps baseline startup (see the bundle README's
data-directory section for source/destination checks and argv encoding). An
explicit `inspect_kinds` list is authoritative and generic `INSPECT` never
widens it. A helper without parser v8 or `job_name_binding_v1` fails closed and
requires a bundle redeploy; no numeric cancel fallback exists. Mux mode carries
the typed streams `INSPECT`, `TEST_ONLY`, `SUBMIT`, `OBSERVE`, `CANCEL`,
`DATA_PROBE`, `DATA_CREATE_SOURCE`, `DATA_ACTIVATE`, `ATTACH` and `DETACH` on
the existing single channel; protocol 2 peers and
legacy mux aliases/actions are rejected. The helper drains stdout/stderr
concurrently under one byte/time budget, parses machine records only from
stdout and sanitizes stderr into bounded diagnostics. The gateway's state root
needs no storage shared with the login node; see
[operations.md](operations.md).

Headless artifact and full-log retrieval uses the same typed helper route and
existing `OBSERVE` operation additively (no new typed operation). Artifact list/download and raw-offset log paging are read-only over
recorded workspace/data roots with relative-only paths, descriptor-relative
`O_NOFOLLOW` opens, required dev/ino matches, current live bytes and pre/post
identity checks; no job, endpoint, container, activation or mutation is
created. Data-handle retrieval requires matching persisted `data-plan.json`
contents and digest; missing cluster state on an owned terminal record returns
`job_expired`, closed route or helper failure returns `job_unavailable`.
Retrieval never deletes workspace/data state or job state; sites own cleanup,
and there is no snapshot, TTL or gateway copy.

### 1.3.1 Apptainer prerequisites

`computemcp-container.sh` probes Apptainer before `build`, `configure`, or
`start`, so a broken install fails with a direct message instead of an opaque
later error.

- **Apptainer 1.x or newer.** The helper rejects old Singularity (major
  version `0`). If `apptainer --version` is unparseable it logs a warning and
  continues, because a site wrapper may hide the real output.
- **Working `--fakeroot`.** This needs one of: the root user, a setuid-root
  Apptainer install (`starter-suid`), or unprivileged user namespaces
  (`unshare --user --map-root-user true`). When none works the helper names
  both remedies.
- **A non-root SSH account in the image.** Some base images ship no `ubuntu`
  account. The build's `%post` creates one when the shadow tools are present.
  `configure` creates a non-root account with a free UID/GID when the image
  still has none.

For immutable `clean` root mode, `COMPUTEMCP_IMAGE_DIGEST` pins the expected
base-image SHA-256. A mismatch aborts the run. Without a pin, the first digest
is recorded and a later change is reported as a warning.

### 1.4 Sensible defaults

- **GPU default** on a Slurm allocation is **one GPU per node** in
  `gpu-proportional` mode. Setting `node.gpus` and `allocation.single-node =
  "gpu-proportional"` is the minimal configuration for a typical
  HPC cluster.
- **CPU-only targets** set `allocation.single-node = "cpu-proportional"`,
  optionally `allocation.default-cpus = N`.
- **`allocation.default-gpus`** and **`allocation.default-cpus`** are active
  queue allocation defaults in config v2 and participate in planning, preview
  and rendering. They override the mode's implicit GPU/CPU default where the
  planner consults queue allocation defaults.

### 1.5 Slurm blocks

The four Slurm blocks are filled in only when the target sits on a Slurm
cluster. Their full semantics are documented in
[README `Slurm allocation and container configuration`](../README.md#slurm-allocation-and-container-configuration):

- `[targets.X.node]` - per-node capacity (`cpus`, `gpus`, `memory`).
- `[targets.X.allocation]` - mode and defaults
  (`single-node`, `multi-node`, `default-gpus`, `default-cpus`, `max-nodes`).
- `[targets.X.slurm.sbatch]` / `.srun` - manual scheduler options and optional
  nested mappings. In config v2, `partition`, `account`, `qos` and `time` are
  owned by the queue profile (`T.queues.<alias>`) and are rejected in both
  target-level and queue-local stages; `srun` never receives those reserved
  selectors. Both managed `sbatch` and `srun` stages accept only the provisioning
  helper allocation allowlist with scalar values and long option keys only
  (`ntasks` is the only accepted task-count key and short `n` is rejected;
  valid names such as `requeue`, `mail-type`, `chdir`, `uid`, `gid` and `bind`
  fail load/preview/plan; arrays and submission-only options are rejected).
  `#SBATCH`/`#PBS`/`#BSUB` script directives are
  rejected by policy/helper/bundle. A total `ntasks` is divided by the node
  count and must
  divide evenly to one task per node when `cpus-per-node` maps to
  `cpus-per-task`; see
  [configuration.md](configuration.md#11-slurm-stages-sbatch-srun-and-their-maps).
- `[targets.X.slurm.sbatch.mapping]` / `.srun.mapping` for mappings from the
  gateway-computed plan to scheduler flags; sibling `*-map` tables are
  rejected. The `sbatch` stage also
  emits implicit defaults for fields the mapping does not name (see
  [`../examples/slurm-gpu-apptainer.toml`](../examples/slurm-gpu-apptainer.toml)
  for a concrete combination, and
  [`../examples/non-slurm-docker-host.toml`](../examples/non-slurm-docker-host.toml)
  for the same target tree with no Slurm blocks).

The `[targets.X.container]` block is described in
[section 2.7](#27-targetsxcontainer-block) below. Managed queues,
resource pools, inspection and typed helper transport are described in
[slurm-managed-queues.md](slurm-managed-queues.md). Config v2 queue-local
environments, deployment paths, clean/fakeroot root modes and isolation are
described in [config-v2.md](config-v2.md) and section 5 below.

### 1.6 Multi-node allocations

The gateway computes the allocation plan whenever a request carries `N > 1`
nodes, and the rendered `COMPUTEMCP_SBATCH_ARGS` includes `--nodes=N`.
`allocation.max-nodes` and request-time node counts are bounded to 100000 at
load and request time; when neither `allocation.max-nodes` nor a queue-profile
bound is set, plan validation retains the absolute 100000 ceiling (there is no
legacy single-node default there). The provisioner contract is separate: on a
canonical v2 queue target `COMPUTEMCP_MAX_NODES` is the effective queue node
bound `min(limits.nodes, allocation.max-nodes)` (or `limits.nodes` when
`allocation.max-nodes` is unset), while the generic provision path with no
explicit `allocation.max-nodes` currently exports `1` and the provisioning
helper defaults a missing variable to `1`; set `allocation.max-nodes` explicitly
to export a higher ceiling on that path. The helper and typed SUBMIT path reject
a node count above `COMPUTEMCP_MAX_NODES` before any scheduler call. Multi-node admission is not multi-node
container launch: the allocation reserves and charges all requested nodes,
while the existing provisioning lifecycle starts the container and relay on
the first allocated node only; per-node container steps and system MPI remain
deferred. CLI preview/submit/status and MCP results carry the additive
`multi_node_scope` notice before several nodes are charged.

### 1.7 `build-location`

- `login` (default): the sandbox (Apptainer) or image (Docker) is built or
  pulled on the login node, then reused across allocations.
- `compute`: the build happens on the **first allocated compute node**. Use
  this when the architecture of the login/head nodes does not match the
  architecture of the compute partition (e.g. x86-64 login with an ARM
  compute partition) so a login-node-built image would not run on a
  compute node. Only meaningful for Apptainer: the Docker runtime pulls the
  image on the node where it starts, so `build-location` is orthogonal for
  Docker. `compute` **requires Slurm**; when Slurm is absent the helper emits a
  warning and falls back to building on the login/route node. On Slurm, the
  build happens inside the
  allocation, and there is no allocation on a non-Slurm host.

### 1.8 Non-Slurm Docker hosts

The regular `[targets.X.bundle]` block covers hosts without a scheduler
(`myTargetHost`-style dev boxes). No `[targets.X.slurm.*]` block is needed;
the helper detects the absence of Slurm tools, skips the submission path,
builds or reuses the container on the route (login) node, starts it there, and
prints `ENDPOINT 127.0.0.1:<relay-port>` through the relay.
See [`../examples/non-slurm-docker-host.toml`](../examples/non-slurm-docker-host.toml).

### 1.9 Podman hosts

`runtime = "podman"` runs the container with rootless Podman, as the route
account and without a daemon. On a host without Slurm:

```toml
[targets.myTargetHost.container]
runtime = "podman"
storage-root = "/srv/computemcp"
image = "docker.io/library/ubuntu:24.04"
gpus = ["nvidia"]
memory = "64G"
memory-swap = "64G"      # memory plus swap; equal to memory means no swap
oom-score-adj = 500      # killed first when the host runs out of memory
```

The container is built, started, stopped and reached like a Docker container.
These points differ:

- The oldest tested version is Podman 4.9.
- The route account needs a range in `/etc/subuid` and `/etc/subgid`. Run
  `loginctl enable-linger <account>` on the host; otherwise the container can
  stop when the account's last SSH session ends.
- Name the registry in `image`. Podman may ask which registry to use for a
  short name such as `ubuntu:24.04`, and nobody can answer here.
- Files in the container's home belong to the route account on the host. The
  home gets a private SELinux label, so no other container can use it.
- `gpus` accepts only `nvidia`. The devices come from the CDI specification of
  the NVIDIA Container Toolkit (`nvidia-ctk cdi generate`), and the container
  runs without SELinux separation, which would deny access to them.
- Changing `cpus`, `memory` or `memory-swap` of an existing container needs
  Podman 5.4 or later. Earlier versions lose the change at the next start or
  reset other limits.
- `shm-size` and `oom-score-adj` apply only to a new container.

On a Slurm target the container of a job differs in these points:

- It runs in the cgroup of the job, so Slurm can end it with the job. The
  limits are those of the allocation, as far as the cluster enforces them:
  `cpus` and `memory` do not apply, and `shm-size`, `memory-swap` and
  `oom-score-adj` are load errors.
- It runs without SELinux separation, because jobs share their mounts.
- Podman keeps images and containers in the storage of the route account on one
  node. Set `build-location = "compute"` unless the login node is also the
  compute node.
- The homes and `storage-root` may be on a network file system, but not the
  storage of Podman, which is in the account's home by default. Set
  `rootless_storage_path` in `/etc/containers/storage.conf` to a local disk.
- The compute nodes also need the ranges in `/etc/subuid` and `/etc/subgid`.

A host where `sbatch` and `srun` are found refuses Podman for a target without
Slurm queues.

---

## 2. Workflow B: existing or custom environment

### 2.1 When you use it

Pick this workflow when:

- The container (or tool) already exists on the remote host and you do not
  want the gateway to build it.
- The site's Slurm / LSF / SGE setup has custom naming, a site-specific
  wrapper, or a queue plugin that is simpler to run by hand.
- You want to control `authorized_keys` placement.

Then you write `provision_command` yourself. Route authentication completes
first, including the interactive second factor (password, keyboard-interactive
OTP or encrypted-key passphrase) when the target requires it; provisioning, the
local loopback listener/forward and mux/helper channels run only after that
route auth succeeds. Failed, missing, expired or replayed authentication, an
extra prompt or a wrong key passphrase opens no listener, forward or channel
and runs no provisioning. The gateway:

1. Runs `provision_command` on the **remote** machine over the authenticated
   route (login-node) connection - it is **not** a local subprocess and it is
   **not** a separate `ssh -T`.
2. Parses stdout for the **first** `host:port` token (an optional `ENDPOINT `
   prefix is accepted).
3. Forwards that endpoint back over the same route connection.

`provision_command` semantics:

- Must be idempotent (route loss auto-reconnects and re-runs it).
- Prints `host:port` (optionally with `ENDPOINT ` prefix) on stdout.
- Typically: (a) ensure a Slurm job exists for this target (reuse or submit),
  (b) ensure a loopback listener on the login node forwards to the container
  SSH port on the compute node, (c) print the endpoint.
- Site-specific scheduler differences stay in this script; the gateway never
  guesses scheduler syntax.

### 2.2 `client_key` and public-key placement

The route connection (gateway → login node) authenticates with the gateway
user's SSH key, which the alias in `~/.ssh/config` names. That is separate
from the key the **container** sshd accepts, except on an
[agent-only target](configuration.md#agent-only-targets), where the accepted login
key is also the container key:

- **Bundle target.** The gateway reads `client_public_key`, or derives the
  **public** key from `client_key` (`.pub` half or `ssh-keygen -y`). The bundle receives
  it as `COMPUTEMCP_SSH_PUBLIC_KEY` and the helper installs it into the
  container's `authorized_keys`. Manual placement is **not** needed.
- **Manual target.** The public key must go into the `container_user`
  account **inside the container**, not the route login account. Derive the
  public half on the gateway host (only the public half leaves the gateway);
  the gateway's `client_key` is this same path:

  ```bash
  cat ~/.ssh/computemcp_container.pub
  # or: ssh-keygen -y -f ~/.ssh/computemcp_container
  ```

  Then install that single line into the container account, using the
  container runtime on the route host, e.g.:

  ```bash
  docker exec <container> install -d -m700 -o <container_user> -g <container_user> /home/<container_user>/.ssh
  printf '%s\n' '<public-key-line>' | docker exec -i <container> tee -a /home/<container_user>/.ssh/authorized_keys
  ```

  Do **not** use `ssh <login-alias> 'cat >> ~/.ssh/authorized_keys'`: that
  writes the route login account and does not authorize the container.
  The private key stays on the gateway host; only the public key is placed.

### 2.3 Route `user` vs in-container `container_user`

Three accounts exist per target, and confusing any two is the most common
source of `502 Bad Gateway`:

| Name | Where it applies |
| --- | --- |
| `user` | The SSH login account used for the **route** connection (gateway → login node). Can be empty: in that case the `~/.ssh/config` alias decides. |
| `container_user` | The account the gateway dials **inside** the container. Default `ubuntu`. |
| (host user) | The OS user on the route host that actually runs the provision script. The gateway does not dial this user directly; the connection is already established through `user`. |

Docker and Podman **create** the `container_user` account inside the image when it is
absent (the entrypoint runs `useradd`, or reuses an existing account already at
the host home owner's UID). When the image already defines `container_user`
with a different UID/GID, the entrypoint moves that account to the host home
owner's UID/GID when the target UID is free and updates the bind-mounted home
and SSH file ownership. If the target UID belongs to a different image
account, it fails closed with an actionable error; set `container_user` to an
unused name. Apptainer **renames** the existing `ubuntu` account to the target
`container_user` while preserving its `uid` / `gid` and rewriting the home to
`/home/<container_user>`. Either way
the resolved name is the same source of truth the gateway exports as
`COMPUTEMCP_SSH_USER`, so the helper and the gateway dial disagree only when
the operator sets `container_user` to a name the container has no account
for. In that case every `exec` / file call fails with `502`.

For canonical config v2 managed jobs, each job freezes its resolved
`container_user` and host pin in its deployment identity at admission and
builds one job-specific dial target from it. Both direct and mux container
dials use that frozen account and pin with host-key verification on; they
never fall back to the current target/global account or pin. Reload, cache
eviction, reconnect and restart rebuild from persisted identity, so old jobs
keep their original account/pin and new jobs use new config. A missing pin
fails closed with `pending_trust`, identity mismatch fails with
`identity_mismatch`, and a configured route policy `cluster_id` differing from
the record's non-None `cluster` fails per-job dial/attach with
`cluster_mismatch` (HTTP 409 / refused attach; unset route cluster or null
record cluster allowed).

### 2.4 `host_key_sha256` pinning

`host_key_sha256` pins the **container** host key (the sshd on `remote_port`,
usually 2222). `route_host_key_sha256` pins the **login-node** host key.
Only the latter defaults to the local `~/.ssh/known_hosts`. For the container,
set a pin, configure `known_hosts`, or explicitly opt into
[trust on first use](configuration.md#trust-on-first-use).

To obtain the container fingerprint:

```bash
# On the host, via the ssh alias that reaches the container:
ssh <alias> 'cat /etc/ssh/ssh_host_ed25519_key.pub' | ssh-keygen -lf - | awk '{print $2}'
#    -> SHA256:xxxxxx...   (this is the value for host_key_sha256)

# Or, scanning the container port on the login node's own loopback:
ssh <alias> 'ssh-keyscan -t ed25519 -p 2222 127.0.0.1 2>/dev/null' | ssh-keygen -lf - | awk '{print $2}'
```

Restrict `host_key_algorithms` to the algorithm of the container's host key
(e.g. `["ssh-ed25519"]`). If recreating the container changes its host key,
update the verified pin or, with `"accept-new"` and a trusted first connection,
remove the pin. Run `computeMCP-gatewayctl reload` to apply the edit.

### 2.5 `provision_command` argv constraints

- It must be a list of strings, in `argv` form (the gateway quotes each
  element with `shlex.quote` before echoing into the remote shell). There is
  no shell interpolation; the elements are passed verbatim in order, so put
  any script arguments you need directly in the argv list.
- The configured argv is executed verbatim (each element shell-quoted); the
  gateway adds no positional target-name argument. The target identity is
  supplied in the environment through `COMPUTEMCP_SYSTEM`.
- The `COMPUTEMCP_*` variables in [section 3](#3-environment-transport-contract) (the environment transport contract) accompany the command whenever the contract is built (the target has `[node]`, `[allocation]`, `[slurm]`, `[container]` or `[bundle]`, or connect-time `--set` overrides are supplied). In that case `COMPUTEMCP_SYSTEM` carries the target name even for an explicit manual `provision_command`. A bare manual target with only `provision_command` and none of those blocks receives no `COMPUTEMCP_*` exports at all.

### 2.6 `connect_command` for recovery - see [section 4.2](#42-connect_command-recovery)

A stopped container (not a lost route) is recovered with `connect_command`
rather than `provision_command`. The shipped reference is
[`scripts/ensure-container.sh`](../scripts/ensure-container.sh).

### 2.7 `[targets.X.container]` block

The container block describes the runtime to the provisioning helper (bundle
or manual). Keys:

| Key | Type | Notes |
| --- | --- | --- |
| `runtime` | `"apptainer"`, `"docker"` or `"podman"` | Required when the block is present. `"podman"` is rootless (see [section 1.9](#19-podman-hosts)). |
| `storage-root` | string | Base for state and sandbox directories; the default for `bundle.deploy-dir` derives from this. Canonical Slurm targets require an absolute safe path (no `$HOME`/`~`); direct/non-Slurm targets also accept `$HOME`/`~` prefixes for subdirectories expanded on the target host; a bare storage root `/`, `$HOME` or `~` is rejected at config load and by setup (use a subdirectory below `$HOME` or a dedicated absolute directory). All v2 container/bundle targets (Slurm or non-Slurm, including dotted environments) default homes to the disjoint sibling `<storage-root>-homes` (not inside this root); the policy fallback also rejects a root `/` storage root without an explicit `home_base`, and runtime helpers reject a state directory containing the storage root. |
| `image` | string | Base image. `docker://<ref>` for Apptainer, plain reference for Docker and Podman. |
| `gpus` | string array | Subset of `nvidia`, `amd`, `intel`; only `nvidia` with Podman. Missing device nodes are reported and skipped. |
| `host-home` | string | Host directory carrying `.ssh/authorized_keys` that the container trusts. On all v2 container/bundle targets (Slurm or non-Slurm, including dotted environments) it must not equal or overlap (either direction) the storage root, environment/image/writable, state or bundle deploy paths. |
| `sandbox` | boolean | Informational flag; the helper reads the actual sandbox path. |
| `build-location` | `"login"` or `"compute"` | Where the sandbox is built (see [section 1.7](#17-build-location)). |
| `shm-size` | string or integer | Size of `/dev/shm` in a new Docker or Podman container, e.g. `"4G"`; non-Slurm targets only. |
| `memory-swap` | string or integer | Total of memory and swap of a Docker or Podman container; equal to `memory` means no swap. Non-Slurm targets only. |
| `oom-score-adj` | integer | OOM score adjustment (`0`..`1000`) of a new Podman container; non-Slurm targets only. |

A `[container]` block alone is enough to build the `COMPUTEMCP_*` transport
contract even on a manual target (see [section 3](#3-environment-transport-contract)).

### 2.8 Manual-target `toml` example

The manual-target configuration has the same `user` / `client_key` /
`host_key_sha256` / `provision_command` / `connect_command` / `close_command`
shape as a bundle target; the only differences are (a) no `[bundle]` block and
(b) `provision_command` and `close_command` point at operator scripts the
operator already maintains.
See [`../examples/manual-connect-recovery.toml`](../examples/manual-connect-recovery.toml)
for a full working example. All three commands run on the login route host;
its `connect_command` is a site-specific recovery script that enters the
Slurm allocation to restart the compute-node container, not
`ensure-container.sh`.

### 2.9 Native host access (opt-in)

A non-Slurm target with no container can deliberately use native host access,
but only with the explicit strict boolean `native_access = true` (default
`false`). A target with no `[targets.X.container]`, no `[targets.X.bundle]`
and an empty `provision_command` now fails configuration load unless
`native_access = true` is set. Setting `native_access = true` rejects any
simultaneous container, bundle or provision command and rejects every Slurm
target; managed Slurm requires a container/image.

This mode is not sandboxed: exec, PTY and file operations run with the full
account privileges of the non-root `container_user` on the host. The endpoint
is still dialed with key-only authentication and host-key verification, never
as the route `user`. In tunnel mode with no provisioner the route connection
forwards statically to `remote_host:remote_port`; set `remote_host = "127.0.0.1"`,
`remote_port` to the host sshd port (usually 22), and `container_user` to the
non-root host account (`root` is rejected). The gateway logs an
unsandboxed-privilege warning on connect. Config v2 non-Slurm targets use the
same keys; managed Slurm rejects native access.

```toml
[targets.nativehost]
native_access = true
ssh_targets = ["nativehost"]        # route/login alias; or transport = "direct"
user = "routeuser"                  # route login account (optional)
container_user = "nativeuser"       # non-root host account
remote_host = "127.0.0.1"
remote_port = 22                    # host sshd port
client_key = "/home/op/.ssh/computemcp_host"
host_key_sha256 = "SHA256:<host sshd fingerprint>"
host_key_algorithms = ["ssh-ed25519"]
# no [targets.nativehost.container], no [targets.nativehost.bundle],
# no provision_command: exec/PTY/SFTP are unsandboxed host operations.
```

---

## 3. Environment transport contract

When the contract is built (any of `[node]`, `[allocation]`, `[slurm]`,
`[container]`, `[bundle]`, or connect-time `--set` overrides), the gateway
exports the resolved plan and container description as `COMPUTEMCP_*`
environment variables around both the bundle helper and any manual
`provision_command`, over the authenticated route connection. A bare manual
target with only `provision_command` gets no `COMPUTEMCP_*` exports.

The table below lists every variable the **gateway** emits. A few other
variables are consumed by the bundle helper but set or derived by the helper on
the direct/non-Slurm container path and stop/status fallbacks
(`COMPUTEMCP_STATE_DIR` defaulting to `<storage-root>/<system>/state`,
`COMPUTEMCP_SANDBOX_DIR` defaulting to `<storage-root>/<system>/sandbox`
(`<system-dir>/sandbox`), `COMPUTEMCP_CONTAINER_PORT`,
`COMPUTEMCP_SSH_WAIT_SECONDS`, `COMPUTEMCP_FORWARD_PORT`). The runtime
provision/container helpers validate an explicit `COMPUTEMCP_STATE_DIR` and the
effective state directory against homes, `home_base`, `host_home`, deploy,
environment, image and writable paths and reject a state directory containing
the storage root (state may live under the storage root); canonical layout
separation applies to all v2 container/bundle targets, including non-Slurm/
direct and dotted environments. Config v2 is the
only configuration schema; on config v2 managed targets the gateway owns the
protected paths: `COMPUTEMCP_SANDBOX_DIR` is always the immutable generation
template (`<image-dir>/sandbox`) and `COMPUTEMCP_WRITABLE_SANDBOX_DIR` is the
selected private/shared writable copy (`<writable-root>/.../sandbox`). Helpers
validate both paths and never treat the template as writable; an operator can
pre-set `COMPUTEMCP_FORWARD_PORT` to pin the relay port.

### 3.1 Always (plan path)

| Variable | Value |
| --- | --- |
| `COMPUTEMCP_NODES` | Plan node count (concrete integer). |
| `COMPUTEMCP_MAX_NODES` | Provisioner node ceiling: canonical v2 effective queue bound `min(limits.nodes, allocation.max-nodes)` (or `limits.nodes` when `allocation.max-nodes` is unset), otherwise explicit `allocation.max-nodes` or `1` when unset. Concrete integer, at most 100000. The helper and typed SUBMIT reject a node count above it. |
| `COMPUTEMCP_CPUS_PER_NODE` | Plan value or empty. |
| `COMPUTEMCP_GPUS_PER_NODE` | Plan value or empty. |
| `COMPUTEMCP_MEMORY_PER_NODE_MIB` | Plan value or empty. |
| `COMPUTEMCP_EXCLUSIVE` | `"true"` / `"false"`. |
| `COMPUTEMCP_MODE` | Plan allocation mode name. |
| `COMPUTEMCP_SYSTEM` | Target name. |

### 3.2 Scheduler (only with `[node]`, `[allocation]`, or `[slurm]`)

| Variable | Value |
| --- | --- |
| `COMPUTEMCP_SBATCH_ARGS` | One rendered argv entry per line, **no** trailing newline. Empty string means an empty argv. |
| `COMPUTEMCP_SRUN_ARGS` | Same for the `srun` stage. |

Parsing rule for receivers: read the value as a string, split on `\n` with a
Bash `mapfile -t` (no `eval`, no unquoted expansion), iterate the resulting
array.

**Stage separation.** `sbatch` and `srun` are separate, independent stages:

- `SBATCH_ARGS` only ever appear on `sbatch`.
- `SRUN_ARGS` describe job-step options, not submission options. The shipped
  managed helper starts the container directly and parses `SRUN_ARGS` only for
  `--cpu-bind` (default `none`) for the relay's fixed one-task
  `srun --connect` steps and shell step; it does not copy the full `SRUN_ARGS`
  deck into `sbatch` or the container start.
- The batch script itself (the file passed to `sbatch`) sources a settings
  file and starts the container **directly** on the batch node, **not** inside
  an `srun` step, so a fakeroot Apptainer instance is not killed when an
  `srun`-scoped step ends.
- A mapping or manual option configured in the `sbatch` stage never leaks into
  the `srun` stage and vice versa.

### 3.3 Container (only with `[container]`)

| Variable | Value |
| --- | --- |
| `COMPUTEMCP_CONTAINER_RUNTIME` | `apptainer`, `docker` or `podman`, from `container.runtime`. |
| `COMPUTEMCP_STORAGE_ROOT` | `container.storage-root`. |
| `COMPUTEMCP_IMAGE` | `container.image`. |
| `COMPUTEMCP_GPU_VENDORS` | Comma-joined `container.gpus`. |
| `COMPUTEMCP_HOST_HOME` | `container.host-home`. |
| `COMPUTEMCP_SANDBOX` | `"true"` only if a container block exists and `sandbox = true`; else `"false"`. |
| `COMPUTEMCP_BUILD_LOCATION` | `container.build-location` or literal `login`. |
| `COMPUTEMCP_CONTAINER_CPUS` | `container.cpus`; `0` for no limit, empty when not set or on a Slurm target. |
| `COMPUTEMCP_CONTAINER_MEMORY_MIB` | `container.memory` in MiB; `0` for no limit, empty when not set or on a Slurm target. |
| `COMPUTEMCP_CONTAINER_SHM_SIZE_MIB` | `container.shm-size` in MiB, passed as `--shm-size` when the container is created. Emitted only when set. |
| `COMPUTEMCP_CONTAINER_MEMORY_SWAP_MIB` | `container.memory-swap` in MiB, passed as `--memory-swap`. Emitted only when set. |
| `COMPUTEMCP_CONTAINER_OOM_SCORE_ADJ` | `container.oom-score-adj`, passed as `--oom-score-adj` when the container is created. Emitted only when set. |

A Docker or Podman container is created without `--cpus` when neither `container.cpus`
nor a Slurm allocation sets a CPU count, so it can use all host cores. An
existing container with an older cap is reconciled at its next start; a Slurm
job with no rendered plan CPU value falls back to its scheduler allocation
(`SLURM_CPUS_ON_NODE` or `SLURM_JOB_CPUS_PER_NODE`), then to one core. Apptainer
starts take no Docker CPU argument and inherit the host or Slurm cgroup.

### 3.4 Bundle-only (only with `[bundle]`)

| Variable | Value |
| --- | --- |
| `COMPUTEMCP_SSH_USER` | The account the container sshd must allow (see [section 2.3](#23-route-user-vs-in-container-container_user)). Emitted whenever a `[container]` or `[bundle]` block exists. |
| `COMPUTEMCP_SSH_PUBLIC_KEY` | Public key from `client_public_key`, derived from `client_key`, or accepted by the login of an agent-only target. Emitted only for a `[bundle]` target with a public key. Manual targets do not get it. |
| `COMPUTEMCP_PROVISION_ENV` | `provision-env` lines joined with a single newline. Empty tuple → empty string (helper no-ops). Applied once at helper startup before Slurm/prerequisite detection and explicitly for `attach`/`shell`. |

### 3.5 `sbatch` / `srun` stage separation in practice

Minimal Bash receiver pattern:

```bash
SBATCH_ARGS=()
if [ -n "${COMPUTEMCP_SBATCH_ARGS:-}" ]; then
    mapfile -t SBATCH_ARGS <<< "$COMPUTEMCP_SBATCH_ARGS"   # from shorter string
fi
SRUN_ARGS=()
if [ -n "${COMPUTEMCP_SRUN_ARGS:-}" ]; then
    mapfile -t SRUN_ARGS <<< "$COMPUTEMCP_SRUN_ARGS"
fi

# GPU submission: pass only SBATCH_ARGS to sbatch.
sbatch --parsable "${SBATCH_ARGS[@]}" batch.sh

# The batch script launches the container directly on the node (it sources
# the settings file, then runs the runtime dispatcher "start").
# The shipped managed helper reads only --cpu-bind from SRUN_ARGS for the
# relay's fixed one-task srun --connect steps; it does not pass the full deck.
```

The shipped bundle follows this exactly (see
`src/compute_mcp/bundles/computemcp-slurm/computemcp-provision.sh`
"SBATCH and SRUN argument transport" section of its own README).

---

## 4. `connect_command` / `close_command` recovery and release semantics

### 4.1 `close_command`

Mirrors `provision_command`: when the target acquires a Slurm job,
`close_command` is the argv that **releases it**. Runs **on the remote
machine** over the live route (login-node) connection.

Semantic rule (**mandatory**):

| Trigger | `close_command` runs |
| --- | --- |
| Explicit operator stop (`target-stop`, `client-stop`, console `stop`, `stop-all`) | **Yes** |
| Gateway shutdown | **Yes** |
| Refresh (`target-refresh`, `client-refresh`, console `refresh`: normally requires a live connection and releases the old allocation before the new `provision_command` starts; `target-refresh` may also redial after a reload route/config change or stale tunnel when no interactive factor is needed) | **Yes** |
| Config reload that **removes** a target | **No** |
| Config reload that **modifies** an existing target | **No** (active changed targets are marked `needs_refresh`; a container-only change inherited by a never-connected or stopped environment only updates its applied config; release happens on the next refresh / stop) |

Recovery rule: refresh normally runs only while the target connection is live,
except that `target-refresh` may redial after a reload route/config change or
stale tunnel when the target needs no interactive factor. After any other route
loss (or when an interactive factor is required), use `target-open` (multi-job)
or `target-connect` to establish a connection; a half-dead target with no
tracked job just calls `provision_command` again (the job is no longer
resolvable by name and an orphaned Slurm allocation typically times out or is
picked up by the site's cleanup job).

Behavior notes:

- Timeout defaults to 120 s (`close_command_timeout`).
- Exit status is advisory: a non-zero exit is logged as a warning and the
  teardown path continues.
- An explicit `close_command` always wins, even when a `[bundle]` block is
  present; the gateway runs that argv on the live route as the release
  command. When `[bundle]` is present and `close_command` is unset, the
  gateway derives the deployed helper's `stop` action as the release command
  (with the same `COMPUTEMCP_*` contract). Without a `[bundle]` and without an
  explicit `close_command`, no release command runs.

### 4.2 `connect_command` recovery

A healthy tunnel with a **stopped** development container is different from
a lost route: `provision_command` re-discovers an endpoint but does not
start the container; `connect_command` **does**. The command runs on the
remote route host (the login node), never inside the container or on a
compute node. When the container itself runs on the route host,
`scripts/ensure-container.sh` can start it directly. When the container runs
in a Slurm allocation on a compute node, the route-host command must enter
that allocation (for example with `srun --jobid=<id>`) and start the
container there; a local-runtime script such as `ensure-container.sh` only
sees Docker/Podman on the login node and cannot recover a compute-node
container. See
[`../examples/manual-connect-recovery.toml`](../examples/manual-connect-recovery.toml).

Configuration keys:

| Key | Type | Notes |
| --- | --- | --- |
| `connect_command` | argv | Same argv form as `provision_command`. |
| `connect_command_timeout` | number | Default 120.0. |
| `connect_command_mode` | string | `"on_failure"` (default) or `"always"`. |

Mode semantics:

- `"on_failure"` (default): the command runs **only after** the container
  connection has failed, then the gateway retries the connection once. A
  healthy container never pays the cost.
- `"always"`: the command runs **before every** connection attempt. The
  reference script `scripts/ensure-container.sh` is a **no-op** when the
  container is already running, so `"always"` mode is safe with it. A custom
  script **must** be an idempotent no-op under `"always"`.

The gateway always re-probes the container after `connect_command` and only
reports success if the container is really reachable; a non-zero exit is logged
as a warning and the gateway still retries once.

### 4.3 `scripts/ensure-container.sh`

The reference recovery script for a container that runs on the route host
(use it only there, or invoke it inside the compute node from a route-host
allocation-entering `connect_command`):

```bash
connect_command = ["/home/USER/.config/computeMCP-gateway/ensure-container.sh"]
connect_command_timeout = 120.0
connect_command_mode = "on_failure"
```

It inspects `COMPUTEMCP_CONTAINER_NAME` (default `computeMCP-container`),
starts it if the runtime is not running, and waits for it to reach
`running`. Supports both Docker and Podman. When both CLIs are installed it
probes them with `container inspect` and selects the first runtime that knows
the container, so an unreachable Docker daemon or missing socket permission
falls back to Podman. If no installed runtime can inspect the container, the
script exits with an error naming the runtimes it tried. Full source:
[`scripts/ensure-container.sh`](../scripts/ensure-container.sh).

To install it on a remote host today:

```bash
scp scripts/ensure-container.sh <remote-host>:~/.config/computeMCP-gateway/
ssh  <remote-host> chmod +x  ~/.config/computeMCP-gateway/ensure-container.sh
```

---

## 5. Config v2 deployment identity and isolation

Config v2 (`config-version = 2` in the entry file only) resolves a queue-local
environment into one frozen deployment identity before build, submit or
reattach. The deployment root is the existing `T.container.storage-root` (`S`);
let `D = S/<target>/queues/<queue>/environments/<environment>`:

```text
D/images/<generation>/sandbox/                         protected build template
D/images/<generation>/base.sif                         verified clean artifact
D/images/<generation>/manifest.json                    immutable provenance (format v2)
D/images/<generation>/identity/dropbear_ed25519_host_key  protected Apptainer host identity (0700 dir, 0600 key)
D/images/<generation>/identity/ssh_host_ed25519_key       protected Docker host identity (0700 dir, 0600 key)
D/writable/<generation>/agents/<client>/sandbox/       persistent private root
D/writable/<generation>/shared/sandbox/                shared job root
D/writable/<generation>/shared/sandbox.stamp           derived clean source stamp
```

- Homes are disjoint from `D`: when `T.home_base` is unset the environment home
  base resolves to the sibling
  `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
  (the direct provision and container shell fallback uses
  `<storage-root>-homes/<deployment_id>`); when `T.home_base` is set it
  resolves once to
  `<home_base>/<target>/queues/<queue>/environments/<environment>`. Below that
  base, shared jobs use `shared/` and private client X uses `agents/X/`.
  A bare storage root `/`, `$HOME` or `~` is rejected at config load and
  by setup (the policy fallback also rejects storage root `/` without an
  explicit `home_base`).
  Canonical layout separation applies to all v2 container/bundle targets,
  including non-Slurm/direct targets and dotted environments, not only Slurm.
  Resolved homes and `container.host_home` are rejected on equal
  or bidirectional ancestor/descendant overlap with storage-root,
  environment/image/writable, target state and bundle deploy paths at config
  load, bundle resolution deploy recheck, deployment layout and
  helper/settings validation; the direct provision shell helper checks the
  default `<storage-root>/bundle` deploy path only and custom
  `bundle.deploy-dir` overlap is enforced at config load and bundle layout. The
  runtime helpers validate explicit `COMPUTEMCP_STATE_DIR`/effective state
  against homes, `home_base`, `host_home`, deploy, environment, image and
  writable paths and reject a state directory containing the storage root
  (state may live under the storage root).
  Setup and add-target default `home_base` to
  `/scratch/USER/computemcp-homes`, outside the default storage root.
  Components are validated against traversal and symlink escapes.
  Homes are keyed by authenticated client, persist across jobs and generations,
  and are never copied, chowned or deleted by rebuilds. `clean_home` is a safe
  relative subdirectory below the private home; shared jobs reject it. The
  frozen deployment identity stores the actual fields (target, queue,
  environment, partition, generation, runtime, image/GPU/build/architecture,
  account/root/clean inputs, pin, storage/home and resolved paths, recipe build
  revision, container key), not the requested effective resource vector.
  `container.host_home` and target `clean_home` are normalized policy inputs;
  rotating either reports `settings_conflict`/`shared_profile_conflict` while
  an old shared job stays active, and prior frozen identities lacking those
  fields fail closed for shared reuse and reconstruction. Shared reuse also
  compares persisted `COMPUTEMCP_PROVISION_ENV` and
  `COMPUTEMCP_COMPUTE_PROVISION_ENV` hooks against recomputed current config,
  so hook changes after reload conflict even when argv is unchanged.
- Container account precedence is local environment > same-named recipe >
  target `container_user` > gateway `COMPUTEMCP_SSH_USER` > `ubuntu`. The route
  login `user` is unchanged. The effective account must be a valid non-root
  username and is used for the build generation, `COMPUTEMCP_SSH_USER`, SSH
  server `AllowUsers`/authorized keys, container home, file/PTY/mux/reconnect
  paths. A mismatch fails closed; never retry as root/site/ubuntu.
- `root_mode` resolves local > recipe > target. `fakeroot` builds the protected
  generation template once under a lock, verifies its manifest and gives each
  client (or the shared job) an isolated persistent writable copy; login
  prepare and configure acquire the writable-sandbox lock before generation,
  build, configure or home writes and honor an inherited held-lock descriptor;
  manual/direct contention exits 75 before build/start and leaves writable,
  home and template files unchanged. The writable-sandbox lock is an OS `flock`
  on `<WRITABLE_SANDBOX>.lock`; its exclusion holds per compute node and
  same-key writers on different nodes are not excluded where `flock` does not
  coordinate nodes (measured on rosi GPFS: three same-key pairs ran
  concurrently). Managed Apptainer fakeroot jobs defer login-side
  writable/home configuration (`writable-deferred` marker) and wait with a
  bounded interruptible deadline (default 3600 s, maximum 86400 s, honoring
  `SLURM_JOB_END_TIME` minus 30 s and `COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS`;
  the setting is allowlisted/validated and emitted by `write_settings`) so
  concurrent jobs on one node serialize and timeout exits 75; clean root mode
  runs concurrently. Private Apptainer fakeroot jobs with `prepared_sandbox:
  true` are lock-free readers of the existing persistent writable sandbox
  (`--fakeroot --containall --writable-tmpfs`, no `--writable`, per-job tmpfs
  rootfs writes discarded at exit, no build/configure/data-destination
  preparation; overlay probe fail-closed; gateway admission `sandbox_busy` 409
  plus `<sandbox>.writer`/`<sandbox>.readers/<job_id>` markers with exit 75).
  A direct v2 container start
  holds the writable-sandbox lock through a detached lock holder that inherits
  the open descriptor until the container exits or `stop` runs; the holder
  exits when the instance disappears or the runtime pid file shows exit. The
  fakeroot template Dropbear host key is
  generated inside the staging build sandbox, immediately moved to
  operator-only `<image-dir>/identity/dropbear_ed25519_host_key` (`0700`
  directory, `0600` regular non-symlink key) and deleted from the sandbox; the
  identity directory is bound read-only at `/computemcp-identity` and the
  sandbox startscript reads `/computemcp-identity/dropbear_ed25519_host_key`.
  Build/start/configure fail closed if a key is present in the template or any
  writable sandbox, the protected key is missing/symlink/non-regular/wrong
  owner/mode not `0600`, the identity directory is a symlink/non-`0700`/
  overlaps a writable tree, or the protected path cannot be created. The agent
  account cannot read or mutate that identity directory. Sites unable to
  guarantee protected storage and the read-only bind must disable fakeroot
  provisioning; never restore a shared key in a writable layer. `clean` has
  two sources. Operator mode (`clean-image` and `image-digest` both present,
  unchanged, and the clean image may differ from the fakeroot image) verifies
  the regular non-symlink source and `sha256:<64 hex>` digest, materializes an
  immutable 0444 `D/images/<gen>/base.sif` if absent, verifies the prepared
  image account and runs with `--fakeroot --containall --writable-tmpfs`. A
  missing artifact, digest/account mismatch or explicit image/build conflict
  fails closed. A host key embedded in a shared SIF is never cloned; operator
  clean keeps the SIF's own host identity. Derived mode applies when both clean
  keys are absent: it selects the same environment's fakeroot generation named
  by `COMPUTEMCP_DERIVED_SOURCE_REVISION`, prefers the shared writable sandbox
  when its `<sandbox>.stamp` is valid and no `<sandbox>.writer` marker exists,
  and falls back to the verified fakeroot template manifest. Configure verifies
  the source stamp or template fallback manifest; start never verifies the
  source template manifest. The snapshot is
  staged under `D/images/.staging-<gen>.XXXXXX` (private tmp), stripped of host
  identity, homes, SSH keys, runtime state and stale Dropbear files, given
  `/computemcp/workspace`, a fresh Dropbear host key inside the image and the
  `/etc/dropbear/dropbear_ed25519_host_key` startscript path, built with
  `apptainer build --fakeroot`, verified as a regular non-symlink SIF that is
  either owned by the operator account (`chmod 0444`) or root-owned from a
  setuid Apptainer build (accepted only when not setuid/setgid, not group/other
  writable and readable by the operator, and never chmodded; any other owner,
  unsafe mode or unreadable root-owned file fails closed), and published
  atomically under the generation lock. The manifest
  records `clean_source="derived"`, `derived_source_revision`,
  `source_identity.kind="derived-sandbox"` with `verified=false`,
  `derived_source={kind, generation, stamp}` and `sif_digest`. Reuse requires
  matching kind and stamp; a changed stamp rebuilds `base.sif` then
  `manifest.json` in place under the lock. Clean start never builds and takes
  no generation or writer lock: it verifies only its own derived manifest,
  requires `base.sif` SHA-256 to equal `sif_digest`, and requires the current
  shared stamp to match, failing closed otherwise (`Missing materialized clean
  base`, `Deployment manifest missing`, `Clean snapshot mismatch`, `Clean
  snapshot is stale`). Derived limits: it snapshots only the same environment's
  shared sandbox or template under the same environment directory; an explicit
  host pin, one-key clean config, explicit local/recipe image or build-location,
  non-Apptainer runtime or an active/stale `.writer` marker is refused; a
  client override of `root_mode="clean"` selects derived clean when the
  environment leaves `root_mode` unset or `fakeroot` and both clean artifact
  keys are absent.
  Migrating from operator clean removes both clean artifact keys and any
  queue-local `host_key_sha256` pin, then runs configure or prepare; the
  fakeroot recipe revision (`COMPUTEMCP_DERIVED_SOURCE_REVISION`) and
  `clean_source` rotate the clean generation. A configured prepare or proven
  writer stop bumps `<shared sandbox>.stamp` before the writer marker is
  released; the next clean configure or prepare rebuilds `base.sif` and its
  manifest in place while existing clean jobs keep their SIF. Every derived
  rebuild generates a fresh Dropbear key at
  `/etc/dropbear/dropbear_ed25519_host_key`, so refresh `known_hosts` or
  reconnect; the operator `host_key_sha256` pin is refused and does not apply.
  `prepared_sandbox: true` under `clean` or a non-Apptainer runtime is rejected
  with 422 `plan_invalid` (`prepared_sandbox requires Apptainer fakeroot root
  mode`). Headless retrieval never rebuilds, starts or mounts containers; it
  reads recorded workspace/data paths and protected job state directly over
  the route.
- Gateway → helper v2 settings add the frozen identity and protected paths.
  `bundle.environment_settings_for_plan` emits `COMPUTEMCP_QUEUE`,
  `COMPUTEMCP_ENVIRONMENT`, `COMPUTEMCP_DEPLOYMENT_ID`,
  `COMPUTEMCP_RECIPE_BUILD_REVISION`, `COMPUTEMCP_ENVIRONMENT_DIR`,
  `COMPUTEMCP_IMAGE_DIR`, `COMPUTEMCP_SANDBOX_DIR` (template),
  `COMPUTEMCP_WRITABLE_SANDBOX_DIR`, `COMPUTEMCP_HOME_BASE`,
  `COMPUTEMCP_SSH_USER`, `COMPUTEMCP_ROOT_MODE`, `COMPUTEMCP_CLEAN_IMAGE`,
  `COMPUTEMCP_IMAGE_DIGEST`, `COMPUTEMCP_CLEAN_SOURCE` and
  `COMPUTEMCP_DERIVED_SOURCE_REVISION` (both emitted only for clean mode;
  legacy clean settings without `CLEAN_SOURCE` infer operator when both clean
  artifact keys are present), `COMPUTEMCP_ARCHITECTURE`,
  `COMPUTEMCP_BUILD_REVISION`, `COMPUTEMCP_BUILD_SETUP_DIGEST`,
  `COMPUTEMCP_PREPARED_SANDBOX` (emitted only as `1` for
  `prepared_sandbox: true` readers; allowlisted and value-checked as `0`/`1`),
  `COMPUTEMCP_BUILD_HELPER_REVISION`, `COMPUTEMCP_PROVISION_ENV` (login
  hooks) and `COMPUTEMCP_COMPUTE_PROVISION_ENV` (compute hooks; multi-line
  allowed). Login and compute hooks are independently resolved from the queue
  `provision-env` table and execute in non-interactive Bash with a minimal
  environment. Login hooks apply once at helper startup before Slurm and
  prerequisite tool detection and explicitly for `attach`/`shell` actions;
  compute hooks apply in the batch job. A hook line that begins with `module`
  while `type -t module` is undefined fails closed before prerequisite
  checks/build/submit/start with an actionable message naming the stage and an
  explicit trusted init line (for example `source /etc/profile.d/modules.sh`);
  earlier hook lines can define the function and the full login environment is
  never inherited. Only the selected
  build stage's hooks feed the build manifest v2 setup digest. Environments
  cannot inject host code. Previews blank protected paths and hooks; they never
  expose pins, storage/home roots, clean-image paths or credentials.
- Manifests use format version 2 (`build_manifest_version = 2`) and record
  target/queue/environment/deployment id/generation, recipe revision, root
  mode, account, runtime, image/GPUs/build location, architecture, canonical
  source identity with `source_identity_verified`, selected build-stage setup
  digest, build helper revision and `build-revision`; the host pin is
  deliberately excluded. Derived clean manifests add `clean_source="derived"`,
  `derived_source_revision`, `derived_source={kind, generation, stamp}` and
  `sif_digest`, with source identity kind `derived-sandbox` and `verified =
  false` (the on-disk SIF digest is the content check); operator clean and
  fakeroot manifests keep their previous fields. Mutable OCI tags are recorded
  `verified = false`
  (never content-verified); an OCI `@sha256:` ref or operator clean SIF with
  digest is verified. `build-revision` (optional token default `"0"`, recipe value
  overridden by local) is the explicit rebuild/rotation control. Builds stage
  under a hidden same-filesystem
  `.staging-<generation>.XXXXXX` directory and publish atomically to
  `images/<generation>` under a generation lock; interrupted staging is left
  untouched, existing generations verify manifest/digest and fail closed on
  partial/incompatible artifacts, and old generations are retained for running
  jobs (frozen jobs keep their original image dir). Submit and attach verify
  the manifest and clean artifact; mismatches return
  `manifest_missing`/`deployment_mismatch` and fail closed. Detach/operator
  cleanup remains available. Rotating the queue-local pin changes the
  deployment digest while generation reuse stays possible; old jobs reattach
  only through their stored identity. The helper advertises
  `build_manifest_v2`; old frozen settings without all three
  `COMPUTEMCP_BUILD_*` keys fail closed as mixed/partial sets.
- Host-key trust: route trust is separate from container deployment trust.
  Queue-local environments own `host_key_sha256` (never inherited from target
  or recipe). The target `host_key_check` policy defaults to `"off"`, so a
  pinless managed job freezes `"host_key_check": "off"` in its deployment
  identity and dials with verification disabled; an explicit environment pin
  always wins and verifies. Explicit `"on"`/`"accept-new"` with no pin remains
  fail-closed (`pending_trust`). `host_key_check = "accept-new"` with no target
  pin/known_hosts may write an accepted pin only to the declaring
  `[targets.T.queues.Q.environments.E]` table under lock while preserving
  comments/mode and reloading atomically. Operator enrollment uses
  `Gateway.enroll_environment_host_key`/`config.pin_queue_environment_host_key`;
  no CLI/HTTP route is exposed at this revision. Config enrollment alone does
  not bind an already-submitted pinless job, whose frozen deployment identity
  kept `host_key_sha256 = null`. The complete bootstrap for an existing job is
  the operator/admin-only atomic one-time API
  `Gateway.adopt_pending_job_host_key(name, queue, environment, job_id,
  fingerprint, *, client=None)` (no HTTP/CLI/MCP route by design). It requires
  `accept-new` with no target pin/known_hosts, an environment pin absent or
  equal, an active job with scheduler id, a frozen identity equal to the
  current environment excluding the pin, and the record's non-None `cluster`
  matching a configured route policy `cluster_id` (`cluster_mismatch`, no
  config pin or record writes; unset route cluster or null record cluster
  allowed). It commits the config pin, CAS-binds that exact record (binding
  digest/adoption/auth reset), and invalidates only that job's cached
  forward/connection/sessions/files without `scancel`. Stale/conflicting/
  terminal/stopping evidence or `cluster_mismatch` fails closed; a
  same-fingerprint retry is idempotent. Per-job dial and managed attach also
  refuse configured route-cluster drift with `cluster_mismatch` (HTTP 409
  `job ... is not ready (state cluster_mismatch)`; attach refused without
  transport). Pinless jobs under explicit `"on"`/`"accept-new"` fail closed
  (`pending_trust`); a later policy reload does not retroactively relax them.
  Sites unable to handle operator pins must require pins before admission and
  disable pending trust.
- Public job responses expose three readiness phases: `scheduler_running`,
  `endpoint_published` and `authenticated_ready` (also under `readiness` with
  `state`). `authenticated_ready` requires a published endpoint plus
  `auth_verified`, set only after a verified job dial. Lifecycle mutations use
  a record revision CAS so a late poll reply cannot revert `STOPPING`, publish
  a stale endpoint or release after terminal; terminal is absorbing except for
  two constrained reopenings: a previously id-less terminal record on late
  acknowledgement (`accepted_after_terminal`) and a terminal record on a
  conflicting scheduler id (`scheduler_id_conflict`, charged, with superseded
  terminal evidence preserved). Pool locks are not held across scheduler RPCs.
  Dispatch persists a durable lease with a unique `dispatch_owner`, rechecks
  snapshot revision/plan identity/frozen binding before submit, refuses
  in-flight release with 409, and `stop` rechecks before and after `scancel`.
  A same-host live pid with matching start ticks remains authoritative after
  lease expiry; durable locks use a persistent flock guard with token/inode
  fencing and guarded atomic publish. An authorization failure after the
  submitting marker is written clears the lease and quarantines a charged
  `submission_unknown` record with `authorization_failed`; reconciliation
  reloads record and submission under the guard and rechecks in-flight markers
  inside the CAS mutation so a concurrent live lease is preserved.
- Run staging/draft validation without building, running hooks or acquiring
  pins. Inspection, preview and `TEST_ONLY` never run provisioning hooks,
  build images, start containers or submit jobs. If the deployed manifest lacks
  `environment_support`, `stdout_stderr_separated`, `test_only_estimate`,
  `build_manifest_v2`, `job_name_binding_v1`, `job_artifacts_v1`,
  `headless_jobs_v1`, `target_workspace_v1`, `data_mounts_v1`,
  `data_source_create_v1`, `placement_overrides_v1` and
  `test_only_placement_verify_v1`, a matching
  `renderer_revision`, an exact `inspect_kinds` set or matching parser v8
  contracts as required by the operation, canonical actions fail closed with
  `unsupported` / `unsupported_capability` and no numeric fallback.
  Missing-source approval also requires `data_source_create_v1` and fails
  closed with `data_capability_missing`/unsupported capability on an old
  deployed manifest, while existing-source approvals keep working. Artifact
  and log-paging retrieval also require a live target route: a closed route
  returns 503 `job_unavailable` before helper dispatch, while legacy log
  tails keep their existing behavior.
- Queue limits and locked presets are operator config only and require no
  helper/mux/bundle protocol change. Test policies use the literal
  `@site-default` sentinel only for site-default dimensions (concrete pairs
  never widen; sentinels skipped in draft candidate expansion); draft/attempt
  ledgers roll across drafts with global `[drafts]` inheritance, advisory
  per-principal index (list reconciles valid untracked records and prunes
  expired orphans)/3600 s prune grace, full source-revision digest of
  render-affecting target inputs (credentials/host keys, connect/provision/close
  commands and modes, transport/container/bundle/slurm stages, recipe and
  queue-environment build revisions, limits/names/scalars; rotating a client
  key blocks stale export/install), explicit state root and fail-closed corrupt
  attempts (`rate_state_unavailable`). Config v2 is required for every gateway
  configuration; there is no migration tool, so write config v2 fresh. Setup
  and drafts write nested `[targets.T.queues.Q.limits]` tables only: setup
  preserves explicit pins (the wizard keeps omitted per-node caps omitted) and
  drafts write computed caps explicitly. Flat or sibling cap forms stay
  rejected. Preset definitions and
  client grants live only in the v2 entry/root include layer and
  `[clients.<id>]`; setup can
  render them optionally, config writers/pin/append paths preserve them or fail
  explicitly, drafts deny alias selectors, and installer fragments reject
  preset tables while preserving root/client tables and comments. Deploy the
  new gateway before installing nested limits or preset tables because older
  strict parsers reject the new keys; old readers reject schema-4 preset job
  records fail closed. The setup wizard keeps a short basic path and asks one canonical target
  form per invocation: the full flow (one canonical queue/queue-local
  environment plus pool) or `--minimal` inspection-only target (route, explicit
  bundle deploy-dir, active inspect, stub queues, pool only when multiple pools
  exist). The pre-provision prompt keeps multiple commands in one comma-
  separated answer line (`source /etc/profile.d/lmod.sh, module load
  apptainer/1.5.0`; press Enter only after the full list; do not press Enter
  between commands), keeps a `;`-separated single line as one shell entry, accepts a
  JSON array string in noninteractive answers and reports the stored count.
  Minimal mode writes no client grants and prints an explicit access snippet;
  an empty queue entry grants filtered inspection and drafts only. The full
  flow asks one canonical queue/queue-local-environment question set plus a
  resource pool for a config v2 Slurm target; presets, client access trees and
  additional pools are not separate prompts. Generated Slurm targets include active sbatch/srun
  mappings (`gpus-per-node = "gres"`), active safe `slurm.inspect`
  operations/fields, and per-stage fallback from empty queue `provision-env`
  lists to the target bundle `provision-env` lines. A blank queue QoS answer
  selects `use-site-qos = true` and a blank queue account without an earlier
  sbatch account selects `use-site-account = true`; extra queues or
  environments, clean-image recipes and explicit client access grants remain
  manual edits. Those advanced
  options and every unset optional key are discoverable as commented
  `# key = default` lines and concrete commented TOML blocks in the generated
  config (preset definitions/client grant, client access/resource limits,
  nested limits, native access, drafts/pagination and queue/pool snippets).
  The wizard supports deterministic JSON/TOML answers
  files through `COMPUTEMCP_SETUP_ANSWERS` for non-interactive runs and
  validates prompts (ports, memory, durations, literal names, image references
  and `default-time <= limits.time`); no active admin, native or preset grant
  is emitted unless explicitly supplied.
  The setup wizard validates `container.storage-root`, `home_base` and
  `deploy-dir` answers with the loader's canonical path policy and rejects a
  trailing slash (the loader normalizes one), repeated slashes, `.`/`..`
  components and control characters before writing; direct/non-Slurm targets
  accept canonical `$HOME`/`~` prefixes for `storage-root` and `home_base`
  while canonical Slurm targets require concrete absolute paths. The setup and
  add-target default `home_base` is `/scratch/USER/computemcp-homes`; the
  loader applies the full canonical `$HOME`/`~` deploy-dir policy (including
  root `/` and state overlap) at load; `--bootstrap`
  snapshots existing config, token, `operator.token` and target include files
  and restores overwritten content/mode on failure, removing only files created
  by that run, including with `--force` and malformed token files. Malformed
  wizard answers (JSON/TOML/type or aborted prompts) exit 2, and bootstrap
  prints the shorthand `--access-target` approval command (complex trees use `--access-json`). Config writers share the
  persistent sidecar `<config>.lock` (token files `<token>.lock`); setup and
  add-target acquire those locks in canonical path order with a bounded wait
  (default 10 s, `COMPUTEMCP_LOCK_WAIT_SECONDS` override; invalid/negative/
  non-finite values fail closed), holding the entry config lock across the
  transaction; bootstrap then takes token/operator-token and target include
  locks while add-target takes the target include lock (reentrant per thread);
  failed writes restore bytes and keep the lock file. `--config-version` accepts only 2; `--generate-tokens`
  validates the full v2/include graph with placeholder tokens before minting and
  writes atomically under `<token>.lock` with mode 0600. State/deploy paths may
  not equal or overlap configured environment homes (`home_base`, `host_home`)
  or environment paths in either direction at config load, bundle resolution,
  layout and helper checks; canonical layout separation applies to all v2
  container/bundle targets including non-Slurm/direct and dotted environments.
  Unset `home_base` derives `<storage-root>-homes` (or
  `<storage-root>-homes/<deployment_id>` in shell fallback); a bare storage
  root `/`, `$HOME` or `~` is rejected at config load. Runtime helpers validate explicit
  `COMPUTEMCP_STATE_DIR`/effective state against homes, `home_base`,
  `host_home`, deploy, environment, image and writable paths and reject a state
  directory containing the storage root. Deploy-dir must not overlap the target
  state path or equal root `/` (root `/` overlaps every absolute path); a
  custom deploy-dir is a protected path at config load and bundle layout while
  the direct provision shell helper checks only the default
  `<storage-root>/bundle` path. Helpers also reject home
  overlap with storage, environment, image and writable paths; canonical Slurm targets
  reject `provision_command`; a target-level `login` key is rejected; managed
  stage arrays/unlisted options and `exclusive` queue node-shape mismatch are
  rejected; config enforces inspection timeout 1..120, max-output 1..1048576,
  pagination max <= 500, positive `pagination.cursor-max-offset` (cursor-cap
  pages return `incomplete = true`/`cursor_max_offset_exceeded` and drafts fail
  closed), exact rational memory and bounded durations.
  Client-proposed draft associations stay provisional until admin confirmation
  (clients cannot self-confirm; export/installer 409 `unresolved_artifact`,
  legacy drafts `stale_draft`); the installer checks/preserves config owner
  UID/GID, rejects group/world-writable root/include directories and unsafe
  owners, shares `<config>.lock`, uses TOML-aware include insertion and
  retains referenced fragments/backups on failed rollback. Every rendered pool/partition/queue/test/node memory quantity is an exact
  whole-MiB quantity emitted as canonical quoted `"<MiB>M"` (pool/partition,
  queue limits/node, test policy, environment, target node and commented node
  hint); positive client `resource_limits.max-total-memory` renders as integer
  MiB, and zero pool-partition/client memory renders as the quoted string
  `"0"` and round-trips through the loader, while queue/test memory caps
  require at least 1 MiB. Resource-limit
  writers accept zero
  or whole-MiB memory strings for `max-total-memory`, reject unknown dimensions,
  validate literal pool names and cap integer counts at the pool maximum and
  policy count bound; a client value above a partition cap is accepted and
  clamped, with effective limits taking `min(pool maximum, partition cap, client
  resource_limits)`. Target and queue-local `.node.memory` must be
  non-empty memory strings (a bare TOML integer is rejected), and manual Slurm option
  values reject floats, tables, dates, `null` and arrays containing bool or
  float at config load and render. Client-append writers restore the original
  config on post-write validation failure in either schema, including a
  missing or malformed explicit token file; `append_token_hash` and
  `append_include` use a TOML-aware rewrite preserving comments and quoting,
  validate the reparsed table and reject malformed files without mutation.
  Config writers quote literal dotted identifiers as TOML key components and
  update a root `include` key even when it is indented, multiline without a
  trailing comma, or basic/literal quoted.
  `computeMCP-gateway --bootstrap` always writes config v2 with
  `config-version = 2` and explicit access trees.
- Managed binding recovery uses `targets.<name>.slurm.inspect.accounting-lookback-seconds`
  (default 86400, range 1..2592000) forwarded only to no-ID OBSERVE binding
recovery; known-ID accounting uses exact `-j` user/cluster with no lookback.
The canonical JobName token is durable without site accounting flags; run the
  `TZ=UTC` / zone-less `sacct` canary, and an out-of-window job fails closed as
  `binding_not_found` with the charge kept.

In the hermetic offline suite, site-dependent checks remain fake-tested only:
the GitHub-hosted live-stack workflow adds real single-host
Docker/Podman/Apptainer, Slurm, MariaDB/`slurmdbd` and localhost SSH route
coverage (see [live-stack-testing.md](live-stack-testing.md)), while site-specific
checks still require operator verification. Verify Apptainer 1.x/fakeroot,
operator clean SIF content and SHA-256, derived clean snapshot rebuild,
manifest and fresh in-SIF Dropbear key, UID/GID and home permissions, protected
operator-only host-identity storage and read-only bind, module initialization
in both trusted stages (login hooks once before Slurm/prerequisite detection
and for `attach`/`shell`), cold-cache/rebuild/interrupted publication behavior,
shared storage visibility/locks, pending-trust operator flow (including route
cluster match), gateway helper environment wiring
(`COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH`, `COMPUTEMCP_SLURM_CONF`;
the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias fails closed), site-directory
final/ancestor ownership/mode/symlink checks with `O_NOFOLLOW` revalidation
(root-owned sticky `/tmp` ancestor allowed), `HOME` derivation and stripped
inherited `SLURM_*`,
zone-less `sacct` `TZ=UTC` canary behavior,
federated `sacct` `--clusters`/`--local` scoping, accounting/`own_associations`
cluster scoping, unscoped `sinfo -a`/`squeue --all` discovery, the `Cluster`
column and recovery conflict handling, `container.host_home` and target `clean_home`
deployment identity rotation with shared-reuse conflict and fail-closed prior
identities,
writable-sandbox locks during login prepare and configure plus bounded managed
Apptainer fakeroot wait/queue serialization on one compute node (deferred
compute configure, timeout exit 75), the measured `flock` scope across compute
nodes, the detached holder for direct container starts, clean-mode and
`prepared_sandbox` reader parallelism (overlay probe with `fuse-overlayfs` on
GPFS, per-job tmpfs rootfs writes discarded at exit, ENOSPC beyond the 64 MiB
`sessiondir max size`, gateway 409 `sandbox_busy` and shared-storage marker
`<sandbox>.writer`/`<sandbox>.readers/<job_id>` behavior including stale-marker
cleanup), and additive usage/preview `writable_concurrency` reporting,
filesystem flock support with token/inode fencing and live-local-pid lease authority, hidden partition/state visibility
and array/step fail-closed handling, known-ID exact accounting versus no-ID
lookback recovery, OBSERVE/CANCEL 905 s client deadline, container
POST-start cleanup and minimal-`PATH`
failure propagation, parser v8 row/partition/node-state/GRES formats (including `ALLOCATED+`/`ALLOC+`,
corrected suffix flags with planned and degraded capacity, sinfo row isolation
bounds and distinct-row node counts, comma-QoS associations and blank
`MaxNodes`), and scheduler output/timezone/accounting formats on the real site
before enabling v2 environments. See
[config-v2.md](config-v2.md#5-deployment-identity-root-modes-and-homes) and
[config-v2.md](config-v2.md#13-site-checklist-and-limitations).

---

## 6. Examples index

The full five-column table is at
[`examples/README.md`](../examples/README.md). Inline summary:

| Example | Purpose | Prerequisites | Required customization | Execution location | Related configuration |
| --- | --- | --- | --- | --- | --- |
| [`examples/dev-container-nvidia.sh`](../examples/dev-container-nvidia.sh) | Docker + NVIDIA dev-container creation (manual, workflow B) | Docker on remote host, NVIDIA kernel driver on host, keypair `~/.ssh/computemcp_container` on gateway host | `SSH_PUBLIC_KEY`, `HOST_HOME`, `CONTAINER_NAME` | Remote host | Manual target, `provision_command`, `connect_command`; or pre-existing container for a bundle target |
| [`examples/dev-container-amd.sh`](../examples/dev-container-amd.sh) | Docker + AMD/ROCm dev-container creation (manual, workflow B) | Docker on remote host, `amdgpu` kernel driver on host, keypair `~/.ssh/computemcp_container` on gateway host | `SSH_PUBLIC_KEY`, `HOST_HOME`, `CONTAINER_NAME` | Remote host | Manual target, `provision_command`, `connect_command`; or pre-existing container for a bundle target |
| [`examples/ensure-container.sh`](../examples/ensure-container.sh) | `connect_command` recovery for a container on the route host (no-op when running); probes Docker and Podman and falls back when the first runtime cannot inspect the container | Docker or Podman on the route host, container created on that host | `COMPUTEMCP_CONTAINER_NAME` (optional) | Route host (not a Slurm compute node) | `connect_command`, `connect_command_mode`, `connect_command_timeout` |
| [`examples/slurm-gpu-apptainer.toml`](../examples/slurm-gpu-apptainer.toml) | Slurm + GPU + Apptainer bundle target (workflow A) | Slurm cluster, Apptainer on login and compute nodes, login/compute shared storage | `ssh_targets`, `client_key`, `host_key_sha256`, `storage-root`, `partition` | Gateway config parse; helper runs on login/compute nodes | `[targets.X.bundle]`, `[targets.X.container]`, `[targets.X.slurm.*]` |
| [`examples/non-slurm-docker-host.toml`](../examples/non-slurm-docker-host.toml) | Non-Slurm Docker-host bundle target (workflow A) | Docker on the route host; no Slurm needed | `ssh_targets`, `client_key`, `host_key_sha256`, `storage-root` | Gateway config parse; helper runs on the route node | `[targets.X.bundle]`, `[targets.X.container]` |
| [`examples/manual-connect-recovery.toml`](../examples/manual-connect-recovery.toml) | Manual target: `provision_command` + `connect_command` + `close_command` (workflow B) with a Slurm compute-node container | Operator-maintained scripts on the login route host, Slurm allocation and compute-node container exist | `provision_command` / `close_command` / `connect_command` absolute paths; recovery script enters the Slurm allocation | Gateway config parse; scripts run on the login route host | `provision_command`, `close_command`, `connect_command` (no `[bundle]` block) |
| [`examples/config-v2.example.toml`](../examples/config-v2.example.toml) | Complete synthetic config v2 fixture: queue-local environments, access trees, stubs, clean/fakeroot and deployment identity | Config v2 compatible gateway/helper, Apptainer prepared SIF for clean mode, synthetic token file for loading | SSH aliases, pins, images, modules, accounts, paths, hardware, token file | Gateway config loader/tests; helper runs on login/compute nodes | `config-version = 2`, `T.queues`, `Q.environments`, `clients.<id>.access`, `T.slurm.inspect.fields`, `Q.test` |
| [`examples/minimal-inspection.toml`](../examples/minimal-inspection.toml) | Complete synthetic config v2 example for an inspection-only Slurm target: no container/image/runnable queue, explicit bundle deploy-dir, active `slurm.inspect`, stub queues and explicit empty queue grants | Tunnel SSH route; fixed inspection helper bundle; no container runtime needed for inspection | SSH alias, route pin or local known_hosts, bundle deploy-dir, stub partitions, token/grant | Route open and helper inspection; agent drafts a full target TOML | `--add-target --minimal`/`target-add --minimal`, `[bundle] deploy-dir`, `slurm.inspect`, discovery stubs |

`examples/README.md` holds the index page with usage and prerequisites. It is
not itself an executable example, so it is not listed in the table above.
