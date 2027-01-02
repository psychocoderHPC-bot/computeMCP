<p align="center">
  <img src="docs/logo/computeMCP_logo.svg" alt="computeMCP gateway" width="360">
</p>

computeMCP gives AI agents controlled access to remote machines and HPC
clusters—from small development systems to complex simulation workflows.
Through one MCP interface, agents can develop software, run experiments,
manage Slurm jobs and work with research data across multiple systems.

A trusted gateway keeps SSH credentials outside the agent environment and lets
operators control access to systems, compute resources and data. Containerized
execution provides an additional isolation boundary for agent workloads on
remote systems, enabling productive research while limiting their access to
the host environment.

computeMCP integrates with [Terok](https://github.com/terok-ai/terok) and also
works independently with other MCP-compatible agent environments.

The system has two halves. A host gateway, `computeMCP-gateway`, runs on the
machine that owns the SSH accounts; it holds the private keys, keeps the SSH
route connections alive, and dials into each remote development container. An
in-container MCP bridge, `computeMCP-mcp`, runs beside the agent and speaks
only to that gateway over authenticated HTTP, carrying a small per-project
bearer token. The agent never sees the host's `~/.ssh`, its key pairs, or its
SSH configuration; the token is the only credential inside the container. A
client can only name a target the operator has configured, so no arbitrary
SSH hostname is ever accepted from the agent.

Operators decide which systems exist and how each one is reached. For systems
that support containers, computeMCP can prepare and run an isolated development
container for you, so you do not create it by hand. It can also connect to an
operator-approved setup that runs directly on the host without a container.
Containerized execution is the default isolation boundary; direct host access
requires a deliberate operator opt-in and gives up that boundary. In either
case, clients can only use the systems the operator has made available.

Quick links: [Quick start](#quick-start) · [Documentation](#documentation).

## Quick start

One recommended path. The gateway **builds and starts the remote development
container for you** (the wizard's *Should the gateway build and start this
container?* answer `Yes`); you do not create it by hand. The automatically
provisioned container is **`ubuntu`-based only** - a hand-built container
(expert topic, linked below) can be any distribution.

Three machines, named by the step captions:

- **Gateway host** - owns the SSH accounts; runs `computeMCP-gateway`.
- **Terok agent container** - runs the agent and the `computeMCP-mcp` bridge.
- **Remote host** - where the gateway provisions the development container.

Prerequisites: on the gateway host, `pipx`, Python 3.11+ (CI tests 3.11, 3.12,
and 3.14), and an SSH alias that already reaches the remote host (here
`myTargetHost`, from `~/.ssh/config`); in the agent container, `pipx` and `git`.

### 1. Gateway host - install

```bash
git clone <computeMCP-repo-url> && cd computeMCP   # run from the repo root
pipx install .                                     # gateway, gatewayctl, handshake, mcp, slurm shim
pipx ensurepath                                    # once, if ~/.local/bin is not on PATH
ssh-keygen -t ed25519 -f ~/.ssh/computemcp_container -C computeMCP-gateway
```

The key is the gateway's identity for the container. Do not reuse your personal
key.

An existing SSH agent is an [opt-in alternative](docs/configuration.md#ssh-agent-authentication-opt-in),
also with keys from a [Terok vault](docs/operations.md#terok-vault-signer).

### 2. Gateway host - configure (bootstrap)

```bash
computeMCP-gateway --bootstrap   # always writes config-version = 2
```

Config v2 is the only supported schema. Bootstrap always writes
`config-version = 2`; `--config-version 2` is accepted as an explicit no-op
choice, and any other version (including versionless config) is rejected.
There is no migration tool: write config v2 fresh.

Answer the wizard to keep the gateway-managed container (this is the recommended
path). Questions appear in this order; conditional groups are skipped when the
preceding answer excludes them:

1. **Server**: `Listen address` (`127.0.0.1`), `Port` (`2222`),
   `Allow interactive enrollment (handshake)?` (default **Yes**, so the step 6
   `computeMCP-handshake` workflow works out of the box; the unauthenticated
   `/v1/enroll` endpoint only queues bounded requests and approval stays manual.
   Disable it now or later via `[server] allow_enrollment`).
2. **Target selection**: `Set up a target now?` (**Yes**), `Target name`
   (`myTargetHost`), `Transport` (`tunnel`).
3. **Connection**: for `tunnel`, `SSH alias` (`myTargetHost`), `Remote user`
   (Enter for the current user, `-` to leave unset), `Private key path`
   (`~/.ssh/computemcp_container`); entering `-` instead asks `Container public
   key path` and `SSH agent socket`. For `direct`, it asks `Remote host`,
   `Remote port`, and `Endpoint login user` and uses
   `~/.ssh/computemcp_container` as the key.
4. **Trust**: `Container host-key fingerprint` (`accept-new` to trust and save
   the first key, a verified `SHA256:...` pin, or blank to disable
   verification); a supplied pin asks `Host-key algorithms`. Then `Does the
   login node require a second factor?` and, if no, `Automatically connect
   this target on gateway start?`.
5. **Route control**: `Route control` (default `client`, choices `client`,
   `operator`) selects who may start, reopen, refresh or stop the route.
6. **Container**: `Configure the development container?` (**Yes**). Accept
   defaults or edit: `Container runtime` (`apptainer`), `Storage root`
   (`/scratch/USER/computemcp`; canonical absolute path; direct/non-Slurm
   targets also accept a `$HOME`/`~` prefix, while canonical Slurm targets
   require concrete absolute paths), `Base image` (`docker://ubuntu:24.04`
   for Apptainer, `ubuntu:24.04` for Docker,
   `docker.io/library/ubuntu:24.04` for Podman), `GPU vendors` (blank for
   CPU-only).
7. **Bundle**: `Should the gateway build and start this container?` (**Yes**
   when tunnel transport and a public identity are available). The bundle
   deploy directory prompt is skipped when the storage root is set; otherwise
   it asks `Bundle deploy directory` (`$HOME/computemcp/bundle`; accepts
   absolute or `$HOME`/`~` prefixes). It then asks `Pre-provision shell lines
   (one line; separate multiple commands with commas)`: put all commands on
   one answer line separated by commas and press Enter only after the full
   list. Do not press Enter between commands. Example:
   `source /etc/profile.d/lmod.sh, module load apptainer/1.5.0`. A single line
   with shell separators such as `;` stays one shell line and runs through
   bash; a JSON array of strings is accepted in noninteractive answers. Empty
   is a no-op and the wizard reports the stored line count.
8. **Slurm** (only for a bundle target): `Is this target behind a Slurm
   scheduler?`. If yes, `Job transport` (default `direct`; choose `mux` when
   the login node allows one channel per connection, such as Frontier), then
   optionally `Configure the Slurm node capacities and allocation policy?`
   (`CPUs per node`, `GPUs per node`, `Memory per node`, `Single-node
   allocation mode`, `Multi-node allocation mode`, `Maximum nodes`, `Slurm
   partition`, `Time limit`, `Slurm account`, `srun cpu-bind`). The wizard then
   asks the config v2 queue fields: `Queue alias`, `Queue partition`, `Queue
   account` (blank reuses an earlier sbatch account when supplied, otherwise
   `use-site-account = true`), `Queue QoS` (blank uses `use-site-qos = true`),
   `Environment name`, `Environment image`, `Maximum
   time`, `Default time`, and `Resource pool`. Generated Slurm targets contain
   active sbatch/srun mappings (`gpus-per-node = "gres"` emits `--gres=gpu:N`)
   and active `[slurm.inspect]` fields/timeouts with the default operations
   emitted commented out (loader default: `partitions`, `jobs`, `accounting`,
   `diagnose`, `nodes`). Queue `provision-env` login/compute hooks override the
   target bundle `provision-env` lines per stage; an empty stage list falls back
   to the target bundle hooks, so wizard pre-provision lines apply on both login
   and compute nodes.
9. **Additional targets**: `Add another target?` (default **No**). Answering
   yes repeats the target questions from `Target name` through the Slurm
   section; server questions are asked only once.

### Minimal inspection-only target (`--minimal`)

To inspect queues and node shapes before choosing a container runtime or image,
create an inspection-only target with either spelling:

```bash
computeMCP-gatewayctl --config config.toml --add-target --minimal
computeMCP-gatewayctl --config config.toml target-add --minimal
```

`--minimal` is rejected without `--add-target` or `target-add`. The command is
local: it needs no running gateway and no token. It asks for target name, SSH
alias (tunnel route), remote user, endpoint/bundle key path, optional
`SHA256:...` route host-key pin (blank uses local `~/.ssh/known_hosts`; never
`accept-new` or verification off), 2FA, `Route control` (default `client`,
choices `client`, `operator`), bundle deploy directory, one or more
discovery stubs (`ALIAS=PARTITION` or `PARTITION`, comma-separated), and a
resource pool only when the config has more than one existing pool. With no
existing pool it synthesizes `<target>-pool`. Deterministic answers use the
same ordered `COMPUTEMCP_SETUP_ANSWERS` file support as the full wizard.

The generated include contains only the tunnel route fields, `[bundle]` with
`source = "computemcp-container"` and an explicit `deploy-dir`, `[slurm]`
`resource-pool`, active `[slurm.inspect]` fields/timeouts with the default
operations emitted commented out (loader default: `partitions`, `jobs`,
`accounting`, `diagnose`, `nodes`), and discovery-only stub queues. It emits no
container, image, runnable queue,
environment, node, allocation, stage/mapping, default-queue, shared-queue or
provision-env. A canonical target may omit `[container]` only when every queue
is a discovery-only stub and `[bundle]` has an explicit `deploy-dir`; runnable
queues still require container runtime and storage-root at load.

Minimal mode allows route open (`target-open`/`target-connect` route-only, no
job), deployment of the fixed inspection helper bundle, `slurm.inspect`
operations `partitions`, `jobs`, `accounting`, `diagnose`, `discover_partitions`,
`own_associations` and queue-scoped `nodes` (enabled by default when a present
`slurm.inspect` table omits `operations`; an explicit list omitting `nodes`
opts out) when explicitly granted, and offline drafts. It never
grants preview/submit/test jobs, exec, PTY, SFTP, native host access or a raw
host shell. No client grants or tokens are written. `admin = true` synthesizes
full target/queue/environment access across every configured target and
bypasses client-level slot and resource-limit ceilings (site/pool-level caps
still apply), while non-admin clients still require the printed explicit
access entries for inspection, test and private-job rights. Add the printed
grant snippet to the entry config, for example:

```toml
[clients.alpaka.access.rosi_min]
max-jobs = 0

[clients.alpaka.access.rosi_min.queues.gpu-v100-int]

[clients.alpaka.access.rosi_min.queues.gpu-h100]
# associations = true  # explicit opt-in for own_associations
```

Current inspection scope covers only configured, visible stub partitions, so
supply one stub per partition to inspect; there is no wildcard or unscoped
partition discovery (`@all-visible` is unimplemented and rejected as a literal
name). After granting access and reloading, open the route and inspect with
`computeMCP_slurm(operation="partitions"|"discover_partitions"|"own_associations"|"nodes")`
or `computeMCP-gatewayctl slurm-inspect`. Then generate a full reviewed target
TOML with `target-draft`/`computeMCP_target_draft` (or by hand), adding
`[container]` runtime/storage-root, image or clean recipe, node/allocation/stage
policy and queue-local environment host pins. Drafts from such a source report
`container_runtime_required` and `environment_image_required` as unresolved
operator edits. See [`examples/minimal-inspection.toml`](examples/minimal-inspection.toml).

The wizard defaults to a short basic path: server/operator, target connection,
container or native choice, and for a Slurm target one canonical queue with its
queue-local environment and a resource pool. It does not ask separate grouped
prompts for presets, client access trees or additional resource pools; adding
extra queues or environments, clean-image recipes and explicit client access
grants remain manual config edits. Every
optional schema key the loader accepts appears either active (when the wizard
sets it) or as a commented `# key = <loader default>  # hint` line in its
table; keys already emitted active are skipped so no duplicate active key is
written, and direct targets omit tunnel-only options. Grouped optional features
are emitted as concrete commented TOML blocks (preset definitions plus a client
grant, client access/resource limits, drafts/pagination, queue and pool
snippets); commented values use loader defaults or valid concrete examples so
uncommenting a single optional line still loads. Declining the container for a
non-Slurm target renders the strict opt-in `native_access = true` with an
unsandboxed host-access warning and asks for a non-root host account; direct
native host dials honor the configured `container_user` and `client_key` (the
wizard ensures those are set). `native_access` conflicts with any container,
bundle or provision_command and is rejected on Slurm targets. The generated
operator client has explicit `admin = true` and an empty or commented access
tree. It gets full target, queue, environment and private-job access across
every configured target immediately without editing the access tree, and
bypasses client-level slot and resource-limit ceilings (site/pool-level caps
still apply). Explicit `[clients.<id>.access.<target>]` entries remain the
only grant source for non-admin clients. `admin = true` authorizes admin
routes and synthesizes the full access scope; access entries and wildcard
targets never imply admin, and enrollment/approval never grants or elevates
admin. `computeMCP-gatewayctl status` and `targets` print a local-config note
for a non-admin client when its access tree hides locally configured targets
(count only, suggesting `[clients.<id>.access.<target>]` plus
`computeMCP-gatewayctl reload`); if an admin response omits locally configured
targets (stale gateway), the note suggests `computeMCP-gatewayctl reload`.
`--json` omits the note.

For scripts, supply deterministic ordered answers through
`COMPUTEMCP_SETUP_ANSWERS=/path` (a JSON/TOML answers file) with
`--bootstrap --non-interactive`; the same validators run, including prompt-time
checks for ports, memory, durations, literal names, image references and
`default-time <= limits.time`. The pre-provision answer accepts comma-separated
commands or a JSON array string; a line with `;` stays one shell line.

The wizard writes `config.toml`, `tokens.toml`, `operator.token`, and
`systems/myTargetHost.toml` (entry-only `config-version = 2`; include fragments
never carry it), then exits. It validates deployment paths with the canonical
policy (rejecting a trailing slash that the loader normalizes; direct/non-Slurm
targets accept `$HOME`/`~` prefixes while canonical Slurm requires concrete
absolute roots), renders memory as canonical
quoted `"<MiB>M"` whole-MiB strings and zero pool-partition/client
`resource_limits` memory as `"0"`, quotes literal dotted identifiers, and rolls
back pre-existing config/token/operator/target files to their prior content and
mode if bootstrap fails, including with `--force` and malformed token files.
Client-append writers restore the original config on post-write validation
failure (including a missing or malformed token file); TOML-aware
`append_token_hash` and `append_include` preserve comments and quoting, validate
the reparsed table and reject malformed files without mutation. `node.memory`
is a non-empty memory string (a bare TOML integer is rejected), and manual
Slurm option values reject floats, tables, dates, `null` and bool/float arrays
at load and render.

### 3. Gateway host - start and check

```bash
computeMCP-gateway            # foreground; keep it running. Or use the shipped unit:
                              #   cp systemd/compute-mcp-gateway.service ~/.config/systemd/user/
                              #   systemctl --user daemon-reload && systemctl --user start compute-mcp-gateway
```

In a second terminal on the gateway host:

```bash
curl -fsS http://127.0.0.1:2222/v1/health   # -> {"status": "ok", ...}
computeMCP-gatewayctl status                # 'myTargetHost' -> connected (first build takes a while)
```

### 4. Terok agent container - install the bridge

The agent container is not the remote development container; it hosts the agent
and the MCP bridge.

```bash
git clone <computeMCP-repo-url> && cd computeMCP   # run from the repo root
sudo chown -R dev:dev ~/.local                     # Terok only: ~/.local starts root-owned
pipx install .                                     # exposes computeMCP-mcp and computeMCP-handshake
pipx ensurepath                                    # once, if ~/.local/bin is not on PATH
```

### 5. Terok agent container - reach the gateway (Terok Shield)

Terok Shield is default-deny. The gateway is reached at
`host.containers.internal:2222`, but a Shield `allow` entry for that hostname is
not enough: Terok's reserved `localhost:PORT` host-service grant is what opens
the gateway's port on the host (the client still dials
`host.containers.internal`). Check the connection, add the grant to the
project's `project.yml`, and recreate the task:

```bash
getent hosts host.containers.internal        # should resolve, e.g. 10.0.2.2
curl -fsS http://host.containers.internal:2222/v1/health
```

```yaml
# ~/.config/terok/projects/<project>/project.yml
shield:
  allow:
    - "localhost:2222"   # host-service grant opens the gateway port on the host
```

After changing `project.yml`, rebuild the project's container; the change only
takes effect in new Terok tasks. An already-running task keeps the old Shield
settings.

### 6. Terok agent container - request access

```bash
computeMCP-handshake myTaskName --port 2222 --system myTargetHost
# note the request id; this command waits for approval
```

`--system myTargetHost` is the target allow-list (`*` for all, omit for none).

### 7. Gateway host - approve

```bash
computeMCP-gatewayctl enrollments            # prints two suggested approve commands per pending request
computeMCP-gatewayctl approve <request-id> --access-target myTargetHost
computeMCP-gatewayctl approve <request-id> \
    --access-target myTargetHost=max-jobs=1  # explicit defaults
```

`computeMCP-gatewayctl enrollments` prints two suggested commands for each
pending request using its requested target names: shorthand
`computeMCP-gatewayctl approve <request-id> --access-target hal,rosi`
(comma-separated for multiple targets) and explicit defaults
`--access-target hal=max-jobs=1 --access-target rosi=max-jobs=1`, or an
`--access-target '<target>'` placeholder when the request named no target or `*`.
The gateway console prints the same suggestions. Approval requires an explicit
config v2 access tree; a bare `approve <request-id>` grants nothing and fails
locally before any HTTP call with a structured error on stderr (exit 2) and an
example command; the gateway HTTP 400 remains authoritative for API callers.
Use repeatable
`--access-target TARGET` or comma-separated `--access-target TARGET,TARGET`
(defaults: `max-jobs=1`, no queues/environments) or `--access-target TARGET=max-jobs=N,shared-create=BOOL`,
`--access-environment TARGET:QUEUE:ENV`,
`--access-queue-max-jobs TARGET:QUEUE=N`,
`--access-queue-test/-associations/-shared-use TARGET:QUEUE=BOOL`,
`--access-environment-limit TARGET:ENV=N`, or a single `--access-json '<json>'`
(which cannot mix with the other access flags); optional
`--resource-limit POOL:KEY=VALUE` attaches pool budgets and also requires
access flags. The request never chooses these grants, approval cannot set
`admin`, and other quota flags are not accepted. The gateway appends the
client, reloads, and hands the token back once.

### 8. Terok agent container - configure the MCP and smoke-test

A running agent does not see new shell variables; put the two values the
handshake printed into the MCP entry:

```json
{
  "mcp": {
    "compute": {
      "type": "local",
      "command": ["computeMCP-mcp"],
      "enabled": true,
      "environment": {
        "COMPUTEMCP_GATEWAY": "http://host.containers.internal:2222",
        "COMPUTEMCP_TOKEN": "<token-printed-by-the-handshake>"
      }
    }
  }
}
```

Then, in the agent: `computeMCP_targets()` lists `myTargetHost`, and
`computeMCP_exec(target="myTargetHost", command="hostname")` returns the remote
hostname. That is the full chain - agent, MCP bridge, gateway, routed SSH,
gateway-provisioned container - with no host SSH credentials in the agent.

`computeMCP_targets()` and `GET /v1/targets` return the full target rows by
default. For a cheap target pick, pass `detail="minimal"` to the MCP tool or
`GET /v1/targets?detail=minimal` to the HTTP API; each row then contains only
`name`, `state`, `sharing`, `remaining_jobs` and `connected` (`state ==
"connected"`; `remaining_jobs` is `null` when usage is unavailable). Use
`computeMCP_status(target)` or `GET /v1/targets/{target}` for the full detail
of one target.

### Command timeouts and long-running commands

`computeMCP_exec` is a synchronous call with no async handle. On normal
completion it returns `exit_status`, `stdout` and `stderr`; a non-zero exit
status is still a normal result. An omitted `timeout` uses the gateway's
`server.exec_timeout` default (`900` s). An explicit timeout may be any finite
number of seconds with no tool-level upper bound; bools, numeric strings and
non-finite values are rejected, and `0` or a negative value expires
immediately. For a positive explicit timeout, the MCP client waits up to
`timeout + 30` seconds for the gateway result.

When the timeout fires, the gateway returns HTTP 502 plain text
`remote command timed out`; the MCP tool call fails with an error instead of
returning result fields. Partial `stdout` and `stderr` are discarded, no
`exit_status` is returned, and there is no resumable handle. Do not rely on
the remote process being killed.

Use `computeMCP_exec` only for short commands. For anything that may run for
minutes (full test suites, long builds, debuggers, servers) or needs output
before completion, use a persistent session (`computeMCP_session_create` and
related tools) or, on Slurm targets, start and wait on a job with
`computeMCP_job_start`/`computeMCP_job_wait` and address it with `job_id`.

## Create the remote development container

You normally do not create it. When the wizard answer *Should the gateway build
and start this container?* is **Yes** and the target keeps its `[targets.X.bundle]`
block (both are the defaults in the quick start), the gateway **deploys the
shipped provisioning bundle and builds and starts the container for you** on the
remote host. The auto-provisioned container is `ubuntu`-based.

Deselect that answer only if you want to manage the container yourself. That is
expert knowledge: the recipes, including **non-`ubuntu`** hand-built containers
and AMD/ROCm variants, live in [docs/provisioning.md](docs/provisioning.md) and
the [`examples/`](examples/README.md) directory
([NVIDIA](examples/dev-container-nvidia.sh), [AMD](examples/dev-container-amd.sh)).
A hand-built container works with any distribution; you then point the target at
it with a manual `provision_command` (workflow B).

## Slurm allocation and container configuration

Targets on a Slurm cluster carry per-node capacity, an allocation policy,
and manual `sbatch`/`srun` options, and an optional container runtime.
The shipped provisioning bundle reads the gateway-computed plan from its
`COMPUTEMCP_*` environment variables and submits a single-node Slurm
allocation when present.

Full semantics for every key are in [docs/configuration.md](docs/configuration.md);
complete loadable config v2 examples are in
[examples/slurm-gpu-apptainer.toml](examples/slurm-gpu-apptainer.toml)
(Slurm + GPU + Apptainer canonical queue target),
[examples/non-slurm-docker-host.toml](examples/non-slurm-docker-host.toml)
(a non-Slurm Docker bundle target), and
[examples/manual-connect-recovery.toml](examples/manual-connect-recovery.toml)
(a workflow B target with manual `provision_command`, `connect_command`,
and `close_command`).

### Connect-time overrides and previews

On legacy/non-managed targets, `computeMCP-gatewayctl target-connect <t>` and
`target-refresh <t>` accept repeatable `--set KEY=VALUE` entries, and the
`--dry-run` flag renders the allocation without connecting. Valid `--set` keys:
`nodes`, `gpus-per-node`, `cpus-per-node`, `mem-per-node`, `mode`. The HTTP
equivalent for those targets is `POST /v1/targets/{target}/preview` with the
same override body.

The examples below apply only to legacy/non-managed targets:

```bash
computeMCP-gatewayctl target-connect myTargetHost --set gpus-per-node=2
computeMCP-gatewayctl target-connect myTargetHost --set nodes=2 --set cpus-per-node=12 --set mem-per-node=100G
computeMCP-gatewayctl target-connect myTargetHost --set gpus-per-node=2 --dry-run
computeMCP-gatewayctl target-refresh myTargetHost --set gpus-per-node=2
```

Managed config v2 Slurm targets (policy-enabled targets, or targets with
`[targets.X.slurm]` queues or resource pools) reject `--set` on
`target-connect` and `target-refresh`, including with `--dry-run`, exiting 2
with `invalid_request`. On those targets `/connect` accepts only `factor`,
`/refresh` accepts no body fields, and typed overrides go to `/preview` (or
`/sbatch`). See [docs/operations.md](docs/operations.md) for the full
contract.

For the `sbatch`/`srun` argument transport, the `account` field,
the mapping vocabulary, the conflict rules, the
`COMPUTEMCP_SBATCH_ARGS` / `COMPUTEMCP_SRUN_ARGS` stage semantics, and
the preview contract, see
[docs/configuration.md](docs/configuration.md)
and [docs/provisioning.md](docs/provisioning.md).

See [docs/operations.md](docs/operations.md) for the `target-connect` /
`target-refresh` / `target-stop` lifecycle, `--2fa` route-login second factors,
timeout precedence, the enrollment lifecycle, and the MCP bridge setup inside
an agent container. `--2fa` authenticates only the SSH route login (password or
keyboard-interactive OTP, or an encrypted-key passphrase); there is no
listener-side or per-channel 2FA protocol. Provisioning, the loopback
listener/forward and mux/helper channels are installed only after route auth
succeeds; failed, missing, expired or replayed auth or a wrong passphrase opens
no listener, forward or channel and runs no provisioning. Container hops stay
key-only, and sibling environments reuse an authenticated shared login without
a second factor. `target-refresh` has no `--2fa`: it normally reuses an existing
live connection, but a reload route/config change or stale tunnel may redial a
target that needs no interactive factor; otherwise it points to `target-open`
or `target-connect` (with `--2fa` when required).

## Multi-job Slurm targets

A config v2 canonical Slurm target (queues under `[targets.X.queues]` plus
`[targets.X.slurm]` and `[targets.X.bundle]`) runs the durable multi-job path.
The gateway keeps the login route separate from the jobs. Opening the route
never submits a Slurm job and never starts a container.

```bash
computeMCP-gatewayctl target-open frontier --2fa     # route only, reconcile jobs
computeMCP-gatewayctl target-shared frontier         # target-wide shared job
computeMCP-gatewayctl target-sbatch frontier \
    --root-mode clean --clean-home /benchmarks/run-42   # private clean job
computeMCP-gatewayctl job-list --target frontier
computeMCP-gatewayctl job-wait job-<id> --timeout 3600
computeMCP-gatewayctl job-stop job-<id>              # explicit cancel
```

`root_mode = "clean"` uses operator mode when `clean-image` and `image-digest`
are both present (the clean SIF may differ from the fakeroot image) and derived
mode when both are absent: derived mode snapshots the same environment's
fakeroot generation's shared sandbox or template into an immutable SIF and
starts lock-free without building. Configure verifies the source stamp or
template manifest; derived start verifies only its own derived manifest,
`sif_digest` and the shared-sandbox stamp and never builds. The helper
advertises `derived_clean_v1`, and settings emit `COMPUTEMCP_CLEAN_SOURCE` and
`COMPUTEMCP_DERIVED_SOURCE_REVISION` for clean mode. One-key clean configs,
explicit local/recipe image or build-location, non-Apptainer runtimes and an
explicit host pin are rejected for derived clean; a client override of
`root_mode = "clean"` selects derived clean when the environment leaves
`root_mode` unset or `fakeroot` and both clean artifact keys are absent. To migrate from operator
clean, remove both keys and run configure or prepare; a shared-sandbox stamp
bump rebuilds on the next clean configure or prepare while existing clean jobs
keep their SIF, and every derived rebuild generates a fresh Dropbear host key
inside the SIF, so refresh `known_hosts` and do not expect a host pin to apply.
For a read-only reader of a prepared fakeroot
sandbox, use `prepared_sandbox: true` (`target-sbatch --prepared-sandbox`); see
[Prepare and reuse a prepared sandbox](#prepare-and-reuse-a-prepared-sandbox).

- On a multi-job Slurm target, `target-connect` is route-only like
  `target-open`: it opens or recovers the login route and reconciles jobs,
  never creates or starts the shared job, and never returns the shared-job
  `pending` state. Run `target-shared` explicitly to create the shared job;
  `target-shared` and `target-sbatch` can return `pending`, and container SSH
  is not promised until the job is ready.
- `target-stop`, gateway shutdown, and route loss detach the route and leave
  Slurm jobs alone. `target-refresh` normally reuses the live route and
  reattaches ready jobs; a reload route/config change or stale tunnel may redial
  a target that needs no interactive factor. If the route is gone otherwise (or
  the target needs an interactive factor), use `target-open`. Only `job-stop`
  calls `scancel`.
- A private job consumes one per-client, per-target quota slot from the client
  access tree (`max-jobs`, default 1; `0` disables private starts). Per-queue
  `max-jobs` inherits the target cap and `environment-limits` caps one
  environment name across queues. The shared job consumes no private slot and
  full private slots never block shared creation, which additionally requires
  `shared-create = true`, `shared-use = true` and a named environment grant.
- `job-wait` accepts a finite timeout between `0` and `86400` seconds (default
  30); the same bound applies to `computeMCP_job_wait` and the HTTP wait
  query. A timeout leaves the job intact; call wait again instead of
  resubmitting.
- Scheduler query/cancel/reconcile use the exact managed job record, and
  observed rows must prove the managed binding (cluster, scheduler id,
  partition, canonical `computemcp-<20hex>` job-name token, authenticated site
  user). The job-name token is a non-secret routing identity derived from the
  immutable job_id; it appears as the Slurm JobName and cannot prevent same-UID
  spoofing. Mismatched, ambiguous or recycled rows retain the charge and refuse
  cancellation; internal correlation state never appears in public responses.
  Deployed manifests without `job_name_binding_v1` fail closed without numeric
  cancel fallback, as do deployed manifests whose `renderer_revision` or
  `inspect_kinds` set differs. A residual scheduler verify-to-cancel race
  remains because Slurm has no atomic verify+scancel.
- Poll/stop/reconcile/ready publication share a durable record revision CAS:
  late scheduler replies cannot revert `stopping`, terminal is absorbing except
  for two constrained reopenings: a previously id-less terminal record on late
  acknowledgement (`accepted_after_terminal`) and a terminal record on a
  conflicting scheduler id (`scheduler_id_conflict`, charged with superseded
  terminal evidence preserved). Stale endpoints are not published and pool locks
  are not held across scheduler RPCs. `stop` rechecks durable state through CAS
  before and after `scancel`; dispatch persists a durable lease with a unique
  `dispatch_owner` while scheduler I/O is in flight, refuses in-flight release
  with 409, and rechecks policy
  revision/plan identity/frozen binding with no await gap before submit. An
  authorization failure after the submitting marker is written clears the lease
  and quarantines a charged `authorization_failed` record; reconciliation
  reloads under the guard and preserves a concurrent live lease. Durable locks
  publish atomically under a persistent flock guard with token/inode fencing
  (guarded fallback without hard links), and a same-host live pid with matching
  start ticks stays authoritative after lease expiry; corrupt/unreadable locks
  recover as stale only when not owned by a live local process. Job responses
  distinguish `scheduler_running`,
  `endpoint_published` and `authenticated_ready` (`authenticated_ready` needs
  a verified post-dial mark); a scheduler `RUNNING` state alone does not prove
  the container sshd answers.
- Multi-node admission charges all requested nodes, while the container and
  relay launch on the first allocated node only; CLI/MCP results carry the
  additive `multi_node_scope` notice before charging several nodes.
- Jobs survive a gateway restart. `target-open` reconciles them, and
  `job-list` shows the survivors under their original computeMCP ids. A job
  whose submission acknowledgement was lost stays `submission_unknown` and is
  never resubmitted automatically.
- Slurm jobs travel over one authenticated route connection. The default
  `job_transport = "direct"` adds one direct-tcpip forward per active job on
  that connection; `job_transport = "mux"` sends every job through one
  persistent mux helper channel instead. Use `"mux"` on sites that allow only
  one channel per SSH connection, such as Frontier (`MaxSessions=1`). Mux
  speaks protocol version 3 with minimum version 3 and carries the typed
  operations `INSPECT`, `TEST_ONLY`, `SUBMIT`, `OBSERVE`, `CANCEL`, `ATTACH`,
  `DETACH`, `DATA_PROBE`, `DATA_ACTIVATE`, `DATA_CREATE_SOURCE`; an older
  protocol peer fails closed with
  `unsupported_protocol` and there is no fallback relay.
- Older v2-only builds accepted schema versions 3 and 4 (schema 4 adds
  locked-preset provenance); current durable job records accept schema versions
  3, 4, 5, 6 and 7 (schema 5 adds headless/workspace fields, schema 6 adds
  explicit data-mount selection and shared attach state, schema 7 adds canonical
  agent placement overrides); the cluster-side state
  layout (`remote_state = "target"`) is unchanged. Schema 1/2 records and newer
  unknown schemas fail closed at load; older readers reject schema 5/6 fail
  closed and schema 7 likewise fails closed, and gateway-side remote state
  fails closed.
- Set a durable state root with `--state-dir` or `COMPUTEMCP_STATE_DIR`. It
  is local to the gateway and needs no storage shared with the cluster, so the
  gateway can run on a workstation. On the cluster each job keeps its state
  under `<storage-root>/<target>/state/jobs/<job_id>/`. There is no temporary
  fallback.
- Optional Slurm helper wiring is read from the gateway process environment
  (no TOML field): `COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH` and
  `COMPUTEMCP_SLURM_CONF` (the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias is
  rejected fail-closed). The helper
  composes scheduler `PATH` from the tools directory, site directories and
  `/usr/local/bin:/usr/bin:/bin`, derives `HOME` from the account database,
  exports `SLURM_CONF`, and strips inherited `SLURM_*`. Tools and every site
  directory must be existing real directories whose final entry and every
  ancestor are owned by the helper account or root with no symlinks and no
  group/world write bits (a root-owned sticky `/tmp` ancestor is allowed; the
  final entry never is; lstat plus `O_NOFOLLOW|O_DIRECTORY` reopen and fstat
  recheck); invalid or unsafe paths fail closed. The shell helper
  normalizes `CANCELLED by <uid>`, `CANCELED`, `CANCELLED+` and other trailing
  `+` flags, parenthesized suffixes and leading tokens into canonical states;
  it queries the tracked id with a four-field `%i`, `%T`, `%u`, `%j`
  projection separated by ASCII `0x1F` (`--noheader --user <user> --jobs <id>
  --all --states=all`) so hidden partitions and states are visible, adds
  `--clusters=<cluster>` when a federation cluster is tracked, requires exact
  field counts and id/user/JobName binding, treats only bounded
  invalid-job-id stderr as absence, consults `sacct` (`-X -n -P -j <id> -u
  <user>`, scoped `--clusters=<cluster>` or `--local`) before declaring
  absence, validates exactly five columns and filters accounting rows by job
  id, cluster, user and exact canonical JobName, failing closed on malformed,
  duplicate, ambiguous or contradictory matches. Query failures report `STATE unavailable`
  (never terminal); requeue, signal, stage, reservation-hold, suspend,
  canceling, power-up, `SPECIAL_EXIT` and unknown states remain non-terminal.
  Shell cancel propagates a non-zero `scancel` exit and refuses on
  state/recovery query failure; shell recovery persists the recovered cluster
  and rejects a cluster conflicting with the tracked one. Known-ID typed
  `OBSERVE`/`CANCEL` query accounting with exact `-j <id>` and no lookback
  window, while binding recovery (no scheduler id) uses the bounded own-user
  lookback described below. The compute batch script recovers stripped
  `HOME`/`USER`/`LOGNAME` from the account database before applying the
  compute hook; a non-Slurm `build-location = "compute"` request warns and
  falls back to building on the login/remote node. Direct config v2 container
  starts spawn a detached writable-sandbox lock holder that keeps the lock for
  the container lifetime and releases it only after a proven stop (or when the
  instance/runtime pid disappears), failing closed when the runtime is not
  observable; an unproven stop keeps the holder alive so later data-mount
  cleanup cannot prune a destination the possibly-live instance may still have
  mounted. Data-enabled managed interactive starts also spawn the detached
  holder inheriting a duplicate of the allocation's writable-sandbox lock.
  The container start path also cleans up a started runtime object
  after post-start banner failure. Managed Apptainer fakeroot jobs wait/queue
  on the writable-sandbox lock with a bounded interruptible deadline instead of
  failing fast; clean root mode remains concurrent, and preview/usage expose
  `writable_concurrency` and active/queued writer counts alongside max_jobs;
  derived clean starts take no generation lock and never build; lock-wait
  budget defaults to 3600 s (maximum 86400 s, configurable through
  `COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS`). The writable-sandbox lock is an
  OS `flock` on `<WRITABLE_SANDBOX>.lock`; its exclusion holds per compute
  node. On a filesystem where `flock` does not coordinate nodes, same-key
  writers on different nodes are not excluded (measured on rosi GPFS: three
  same-key pairs ran concurrently). A fakeroot job with `prepared_sandbox:
  true` starts read-only off the prepared persistent writable sandbox with a
  per-job tmpfs overlay (`--writable-tmpfs`, no `--writable`), takes no sandbox
  `flock`, reports `writable_concurrency: null` and `queue_behavior: parallel`,
  and is guarded by gateway admission (`sandbox_busy` 409) plus the
  shared-storage `<WRITABLE_SANDBOX>.writer` and
  `<WRITABLE_SANDBOX>.readers/<job_id>` markers (exit 75). Gate parallel work
  on `active_writers` and `prepared_sandbox`; never rely on the lock for
  cross-node exclusion.

Agent tools: `computeMCP_job_start`, `computeMCP_job_list`,
`computeMCP_job_status`, `computeMCP_job_wait`, `computeMCP_job_stop`,
`computeMCP_job_logs`, `computeMCP_job_artifacts` and
`computeMCP_job_artifact_download`.
Exec, PTY, and file tools accept an optional `job_id`. With no `job_id` they
address the target's current shared job only. Existing file tools remain
endpoint-scoped and return `headless_no_endpoint` for a headless job. Persistent PTY sessions report
foreground completion from the session API: `running`, `command_exit_status`,
and `shell_integration` on read/get/list, and `computeMCP_session_read(wait=...)`
returns early when a command completes (including redirected output). Bash
>= 4.4 sessions use private shell-integration markers; the bootstrap is parsed
through POSIX `/bin/sh`, so non-POSIX account shells (fish/csh/tcsh) and
non-bash shells fall back to a plain login shell with
`shell_integration=false` and `running=null` (and a missing `/bin/sh` uses the
account login shell directly). Bash >= 4.4 with a readonly or array
`PROMPT_COMMAND` or a readonly `PS0` also leaves hooks disabled
(`shell_integration=false`). A session `cwd` is limited to 4096 UTF-8 bytes;
when an integrated bootstrap would exceed the bounded SSH exec command size,
the session starts a cwd-preserving login shell without shell integration.

Managed Slurm private jobs can run headless without an SSH endpoint. Additive
private preview/start fields `run_mode`, `prepared_sandbox`, `command`, `env`,
`cwd` and `workspace` start a one-shot command and mount a target-scoped workspace at
`/computemcp/workspace`; CPU and GPU queues of the same target share that
workspace path, so data stays in place between simulation and analysis. No new
TOML schema keys are required; existing private and shared-use grants still
apply. Private Apptainer fakeroot preview/start also accept
`prepared_sandbox: true` (`target-sbatch --prepared-sandbox`, MCP
`prepared_sandbox`, closed HTTP `/preview` and `/sbatch` bodies); preview and
the job record echo `prepared_sandbox: true` only when set, and preview reports
`writable_concurrency: null` and `queue_behavior: parallel`. Shared jobs reject
the field (the private-only MCP request models reject it locally; HTTP
`/shared` and shared preview return 400 `invalid_request` `prepared_sandbox is
only permitted for private jobs`); a non-boolean value is rejected locally by
MCP `StrictBool` and with 400 `invalid_request` (`prepared_sandbox must be a
boolean`) on HTTP and CLI; `root_mode = "clean"` and non-Apptainer runtimes
reject it with 422 `plan_invalid`. Private interactive and headless
jobs also accept explicit
`data_handles` for operator-approved research directories; omitted/empty means
no data mounts, and handles never select a queue or environment. Headless jobs
capture Slurm stdout/stderr under the protected job state
and expose both the legacy 32 KiB tail and raw-byte offset paging through
`computeMCP_job_logs` (`offset`/`limit`, returned `next_offset`, overflow up to
`limit + 1024` only to complete a bounded ANSI CSI sequence, no log checksum).
Completed headless jobs also list and download current bytes from the recorded
workspace or one recorded `data_...` handle with
`computeMCP_job_artifacts`/`computeMCP_job_artifact_download` and
`GET /v1/jobs/{job_id}/artifacts` plus `/artifacts/read`: relative paths only,
symlink/traversal rejection, `sha256` exact bytes, bounded list pages/cursor and
atomic local download. Retrieval reads current live bytes with no completion
snapshot, TTL, gateway copy or gateway retention cleanup; files changed, added
or removed after completion are visible, and mid-read mutation returns
`artifact_changed`. Headless artifact access and log reads (legacy or paging)
are owner-only with no administrator bypass; foreign/unknown ids return the
same 404. Data-mount retrieval requires a valid recorded plan digest and
rechecks current grants before and after the helper call; a shared workspace
rechecks current shared-use before and after; private workspace requires the
recorded workspace selection. Retrieval requires a live target route and the
deployed `job_artifacts_v1` capability (introduced in bundle revision 3), allocates no
second job, changes no scheduler id, opens no endpoint/container and mutates no
job state or files. Legacy log tails keep their existing output and codes and
do not require `job_artifacts_v1`. Upgrade the gateway before deploying the
bundle; an old gateway rejects the unknown `test_only_placement_verify_v1`
manifest key fail-closed, a new gateway rejects an old manifest through the
parser v8 and `inspect_kinds` contract mismatch for typed operations, and an
old deployed manifest returns `unsupported_capability` for artifacts and paged
logs. Missing cluster state for an owned terminal record returns `job_expired`;
unavailable/closed route/helper failures return `job_unavailable`. See
[docs/slurm-managed-queues.md](docs/slurm-managed-queues.md) for the
path rules, schema-5/schema-6/schema-7 lifecycle, data-mount activation, retrieval
contract and helper capability gates.

See [docs/architecture.md](docs/architecture.md) for the route/job state split
and the job transport, [docs/operations.md](docs/operations.md) for the operator
workflow, quotas, and reconciliation, and
[docs/configuration.md](docs/configuration.md) for client access grants
(`max-jobs`, `environment-limits`), `root_mode`, `home_base`, `clean_home`,
and the mapping precedence.

### Prepare and reuse a prepared sandbox

A private Apptainer fakeroot job can prepare the persistent writable sandbox
and follow-up jobs can reuse that sandbox read-only in parallel. The reuse
flag is the per-job boolean `prepared_sandbox` and requires Apptainer fakeroot
root mode. No config change is involved.

| Situation | Use | Check before |
| --- | --- | --- |
| Install or edit inside the persistent sandbox | plain private Apptainer fakeroot job (interactive or `run_mode = "headless"`) | preview `writable_concurrency: 1`, `queue_behavior: serialized`; `active_writers` in `usage` |
| N parallel jobs from one prepared rootfs | private Apptainer fakeroot job with `prepared_sandbox: true` (`target-sbatch --prepared-sandbox`) | no other non-terminal job on the same sandbox key; preview `writable_concurrency: null`, `queue_behavior: parallel` |
| Operator-prepared clean SIF | `root_mode = "clean"` with operator `clean-image` and `image-digest` | keys are operator-only; may name a different SIF than fakeroot |
| Derived clean SIF (same fakeroot image) | `root_mode = "clean"` with both `clean-image` and `image-digest` absent | inherited image/build-location, Apptainer runtime, no queue-local `host_key_sha256` |

```bash
# 1. Prepare: ordinary private fakeroot job; install by hand or with sudo
# apt-get/dpkg inside the container.
computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 \
    --environment development --root-mode fakeroot --request-id prep1
computeMCP-gatewayctl job-wait job-<prep-id> --timeout 3600
# 2. Reuse read-only, in parallel: no --writable, per-job tmpfs overlay.
computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 \
    --environment development --root-mode fakeroot --prepared-sandbox \
    --request-id run1
```

Headless readers set `run_mode: "headless"` plus `command`, `env`, `cwd` and
`workspace` through MCP `computeMCP_job_start`/`computeMCP_job_preview` or the
HTTP `/preview` and `/sbatch` bodies; the CLI `target-sbatch` exposes
`--prepared-sandbox` and the existing selectors only. Add `--data-handle` on
readers exactly as on writer jobs to mount approved `rw` data directories.

Rules:

- A reader starts the existing persistent writable sandbox
  (`COMPUTEMCP_WRITABLE_SANDBOX_DIR`) with `--fakeroot --containall
  --writable-tmpfs` and no `--writable`. Root filesystem writes land in a
  per-job tmpfs upper layer and are discarded when the job ends; `/run` and
  `/tmp` are per-job binds from the job state runtime directory. Write results
  to keep to an approved `rw` data mount, the workspace or `$HOST_HOME`.
- A reader never builds, configures, updates or mutates the sandbox, takes no
  sandbox `flock`, skips data-destination cleanup and preparation (missing
  bind destinations are created inside the overlay), and reports
  `writable_concurrency: null` and `queue_behavior: parallel`. Preview and the
  job record echo `prepared_sandbox: true` only when set.
- The overlay is verified fail-closed inside the container before any user
  command: `/` in `/proc/self/mountinfo` must have a fstype containing
  `overlay` (kernel overlay or `fuse-overlayfs`) and a rootfs probe file must
  create and unlink. Apptainer silently disables `--writable-tmpfs` on an
  incompatible lower filesystem (GPFS, Lustre, PanFS, DPC) and leaves the
  rootfs read-only with only a warning. On GPFS the reader requires
  `fuse-overlayfs` on the compute-node `PATH` and site overlay enabled;
  otherwise it exits 1 with `prepared_sandbox requires a writable tmpfs
  overlay: <detail>` (`root filesystem is <fstype>, not overlay` or `root
  filesystem write failed: <shell error>`). There is no fallback to
  `--writable`.
- The tmpfs upper layer is bounded by Apptainer's `sessiondir max size`
  (default 64 MiB): rootfs writes beyond that capacity fail with `No space
  left on device`, not `Read-only file system`.
- A reader requires a prepared sandbox: a missing writable sandbox or a
  sandbox that was never configured exits 1 (`Missing writable sandbox` or
  `Prepared sandbox is not configured (missing startscript); run a writer
  configure job.`). A reader never builds or configures.
- Refusals: a non-boolean value fails local MCP `StrictBool` validation and
  returns 400 `invalid_request` (`prepared_sandbox must be a boolean`) on HTTP
  and CLI; shared jobs reject the field (the private-only MCP request models
  reject it locally, and HTTP `/shared`/shared preview return 400
  `invalid_request` `prepared_sandbox is only permitted for private jobs`);
  `clean` root mode or a non-Apptainer runtime returns 422 `plan_invalid`
  (`prepared_sandbox requires Apptainer fakeroot root mode`); a
  same-key writer/reader conflict at admission returns 409 `sandbox_busy` with
  no job record and no scheduler call. The helper mirrors the runtime check
  with exit 2 (`prepared_sandbox requires Apptainer fakeroot root mode, not
  clean or Docker/Podman.`), exits 75 on a busy or duplicate marker, and exits
  1 on the overlay probe or a sandbox verification failure.
- Gateway admission is the authoritative cross-node guard. A reader
  submission is refused with 409 `sandbox_busy` while any non-terminal writer
  for the same sandbox key exists; a writer submission (ordinary fakeroot job,
  `prepare`, `configure`, `update`) is refused with the same code while any
  non-terminal reader exists for that key. Readers may overlap each other. A
  reader still occupies one private job slot under `max_jobs` and is excluded
  from `active_writers`/`queued_writers`.
- Shared-storage markers back up admission next to the sandbox:
  `<WRITABLE_SANDBOX>.writer` (0600, `O_CREAT|O_EXCL|O_NOFOLLOW`) and
  `<WRITABLE_SANDBOX>.readers/<JOB_ID>` (0600) under the `0700` directory
  `<WRITABLE_SANDBOX>.readers/`. A writer creates `.writer` then scans
  `.readers`; a reader creates its marker then checks `.writer`; both fail
  fast with exit 75 (`Prepared sandbox <path> is busy: readers are active or a
  writer marker is present.`, `Prepared sandbox <path> is being written;
  refusing a reader.`, `Prepared sandbox reader marker <path> already
  exists.`). Markers fail closed: a leftover `.writer` blocks readers and
  writers until an operator removes it; a leftover `.readers/<id>` blocks
  writers unless the job state directory carries `terminal.json`, in which
  case the next writer prunes it. A direct/legacy reader invocation with no
  managed job identity (default job id) is refused with exit 2; reader markers
  require a per-job id. See [docs/troubleshooting.md](docs/troubleshooting.md)
  for cleanup.
- The writable-sandbox lock is an OS `flock` on `<WRITABLE_SANDBOX>.lock`
  whose exclusion holds per compute node; same-key writers on different nodes
  are not excluded on a filesystem where `flock` does not coordinate nodes
  (measured on rosi GPFS). Readers are lock-free by design and are guarded by
  gateway admission plus the markers.

### Route and job lifecycle notes

- On a durable multi-job Slurm target, `auto_connect = true` opens the route
  only. It never starts a shared container or submits a job.
- On a durable multi-job Slurm target, `target-connect` is route-only like
  `target-open`: it opens or recovers the route and reconciles jobs, never
  creates or starts the shared job, and never returns the shared-job `pending`
  state. `target-shared` creates the shared job and `target-sbatch` submits a
  private job; both can return `pending`, and container SSH is not promised
  until the job is ready.
- On a durable multi-job Slurm target, gateway shutdown and `target-stop`
  detach jobs instead of cancelling them. `target-refresh` normally reuses the
  live route and reattaches ready jobs without cancelling any job; a reload
  route/config change or stale tunnel may redial a target that needs no
  interactive factor.
- The `sbatch` stage emits implicit defaults for calculated fields when no
  mapping names them.

## Managed Slurm queues, inspection and validation

Managed Slurm policy is a clean start on config v2: `config-version = 2` in the
entry file is required for every configuration (queues, queue-local
environments, presets, queue limits, resource pools, inspection and
accounting). Versionless configs and config version 1 are rejected; there is
no migration tool, so write config v2 fresh. The full schema, permissions
matrix, JSON/TOML examples, C05 worked GPU example, rollback and site checklist
are in [docs/slurm-managed-queues.md](docs/slurm-managed-queues.md) and
[docs/config-v2.md](docs/config-v2.md).

A minimal config v2 shape (synthetic excerpt):

```toml
config-version = 2

[resource_pools.rosi-site]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 16
max-total-cpus = 384
max-total-memory = "4096000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.rosi.slurm]
resource-pool = "rosi-site"
default-queue = "gpu-v100"

[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "proj"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"

[targets.rosi.queues.gpu-v100.limits]
nodes = 2
time = "12:00:00"

[targets.rosi.queues.gpu-v100.environments.development]
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
gpus-per-node = 1
walltime = "02:00:00"

[clients.alpaka]
[clients.alpaka.access.rosi]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development"]
max-jobs = 2
```

The excerpt omits the target route, `[targets.rosi.bundle]`,
`[targets.rosi.container]` and client credentials; a canonical target with
runnable queues requires the bundle and container at load, with absolute safe
`storage-root` and `home_base` paths and any pool partition cap matching a
queue or stub partition.

Operator CLI examples:

```sh
computeMCP-gatewayctl slurm-inspect rosi partitions
computeMCP-gatewayctl slurm-inspect rosi discover_partitions --partition gpu-long
computeMCP-gatewayctl target-draft rosi --partition gpu-long --name rosi-long
computeMCP-gatewayctl target-sbatch-test rosi --draft-id draft-aaaaaaaaaaaaaaaaaaaaaaaa --revision 1
computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 --environment development --dry-run
computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 --environment development --request-id bench-17
computeMCP-gatewayctl job-diagnose job-example --environment development
computeMCP-gatewayctl --config /etc/computemcp/config.toml draft-export \
  draft-aaaaaaaaaaaaaaaaaaaaaaaa --revision 1 --owner alpaka \
  --state-dir /var/lib/computemcp/state --output-dir ./rosi-long-artifacts
# installer-preview prints config_revision_before and fragment_digest;
# pass those as --expected-revision and --expected-digest (preview) or
# --confirm-digest (apply). Use the exported fragment path, not systems/.
computeMCP-gatewayctl --config /etc/computemcp/config.toml installer-preview \
  --fragment ./rosi-long-artifacts/rosi-long.toml --target rosi-long \
  --expected-revision sha256:REPLACE_WITH_CONFIG_REVISION_BEFORE \
  --expected-digest sha256:REPLACE_WITH_FRAGMENT_DIGEST
computeMCP-gatewayctl --config /etc/computemcp/config.toml installer-apply \
  --fragment ./rosi-long-artifacts/rosi-long.toml --target rosi-long \
  --expected-revision sha256:REPLACE_WITH_CONFIG_REVISION_BEFORE \
  --confirm-digest sha256:REPLACE_WITH_FRAGMENT_DIGEST
```

`draft-export` writes `rosi-long.toml` (candidate fragment),
`acl-patch.toml`, `report.txt`, optional `queue-profile-alternative.toml` and
`configure-rosi-long.sh` when complete/non-redacted, with 0600 modes (script
0700), no symlink/overwrite, and an explicit state root. The fragment carries
`# draft source target:` / `# draft source revision:` bindings; the revision
digests all render-affecting source inputs (credentials/host-key settings,
connect/provision/close commands and modes, transport/container/bundle/slurm
stages, recipe and queue-environment build revisions, limits/names/scalars), so
rotating a client key blocks stale export/install; draft export and
validation recheck the current source revision and fail 409 `stale_policy` if
it changed, while installer preview/apply recheck the fragment source binding
and fail 409 `stale_revision`.
Installer apply requires non-empty `expected_revision`
(`expected_revision_required` when missing), shares the persistent
`<config>.lock`, validates/preserves config owner UID/GID, inserts includes
TOML-aware, and retains referenced fragments/backups on failed rollback.
Client-proposed draft associations are provisional/provenance
`client-proposed` with `association_operator_confirmation_required`; export and
installer preview/apply reject them as 409 `unresolved_artifact` until an
administrator confirms through the admin-gated
`POST /v1/targets/{target}/drafts/{draft_id}/confirm` route (or admin-only
`association_confirmed` create field; clients cannot self-confirm, legacy
drafts fail `stale_draft`).

MCP tools: `computeMCP_slurm`, `computeMCP_job_preview`,
`computeMCP_target_draft`, `computeMCP_job_test`, `computeMCP_job_diagnose`,
`computeMCP_job_artifacts`, `computeMCP_job_artifact_download` and additive
log-paging parameters on `computeMCP_job_logs`,
plus optional `queue`/`walltime` on `computeMCP_job_start` and additive
`slurm_capabilities` in `computeMCP_status`. The read-only shim:

```sh
computeMCP-slurm --target rosi sinfo
computeMCP-slurm --target rosi squeue --queue short
computeMCP-slurm --target rosi sacct --job-id job-example
```

- `computeMCP-slurm` never runs a shell or native Slurm binary; it rejects
  `sbatch`, `srun`, `salloc`, `scancel`, `scontrol` and `sacctmgr` with managed
  alternatives.
- Discovery, scheduler testing, submission and configuration installation are
  separate. A test grant never grants submission, a test pass returns no job
  id, drafts never write live config, and installers never edit ACLs or reload
  automatically.
- Managed targets reject raw parameters and raw scheduler options; only typed
  overrides (`nodes`, `gpus-per-node`, `cpus-per-node`, `mem-per-node`,
  `mode`), queue aliases and bounded walltime are accepted. Missing capability,
  old helper/protocol, unavailable accounting, malformed output and unsupported
  site behavior fail closed with no fallback.
- The typed helper runs with fixed `TZ=UTC`, drains stdout/stderr concurrently,
  parses machine records only from stdout and sanitizes stderr into bounded
  diagnostics. Fixed INSPECT templates use `sinfo -h -N -a` and
  `squeue -h -u <user> --all` (optional `-j`/`-p`) so hidden partitions and
  states are visible; `sacct -X -n -P -j <id> -u <user>` runs with
  `--clusters=<cluster>` or `--local`, and `sacctmgr` runs
  `where user=<user> [cluster=<cluster>]`. Cluster scoping follows the
  evidence source: `partitions` and `discover_partitions` omit the configured
  cluster (`sinfo --clusters` would open accounting storage), `accounting` and
  `own_associations` use the route/policy cluster, and `jobs`/`diagnose` use
  only an observed record cluster from `sbatch --parsable` (an unambiguous
  single observed cluster; mixed or unset clusters stay unscoped and the
  configured route cluster is ignored). The shell helper rebuilds `squeue`
  argv per query with the current cluster, queries the tracked id with a
  four-field `%i`, `%T`, `%u`, `%j` projection separated by ASCII `0x1F`
  (`--noheader --user <user> --jobs <id> --all --states=all`) and a user check
  so hidden partitions/states are visible, requires exact field counts and
  id/user/JobName binding, treats only bounded invalid-job-id stderr as
  absence, consults `sacct` before declaring absence, validates exact fields
  and filters rows by cluster/user/canonical JobName with malformed, duplicate,
  ambiguous or contradictory rows fail-closed, and handles terminal/active
  states in observe, cancel and stop. Strict cancel requires a unique active
  non-terminal squeue row with the exact tracked id, user and canonical job
  name; accounting-only or absent rows never authorize scancel.
  Parser v8 uses unit-separated (`0x1F`) squeue/squeue-binding
  projections so pipes in job names/comments cannot shift fields, isolates
  malformed ordinary rows with bounded skip warnings (64 skips/10 warnings;
  all-malformed/over-limit pages and repeated `(partition, node)` rows fail closed) while
  managed rows fail closed, accepts bounded comma-separated partition lists
  and documented node-state suffixes, and splits GRES/features only outside
  parentheses. `sinfo -N` accepts `ALLOCATED+`/`ALLOC+`, derives partition node
  counts from distinct accepted rows, and maps suffixes as `*` not responding,
  `~` powered off, `#` powering up, `!` pending power down, `%` powering down,
  `$` maintenance, `@` pending reboot, `^` reboot issued, `-` planned and `?`
  degraded, with planned/degraded available and compact base aliases.
  `own_associations` comma-separated QoS sets are matched literals per policy
  intersection and blank/unlimited `MaxNodes` normalize to unlimited; parser
  version strings `sinfo-delimited-v2` and `sacctmgr-delimited-v1` stay
  unchanged. The `nodes` inspection kind (enabled by default when a present
  `slurm.inspect` table omits `operations`; an explicit operations list
  omitting `nodes` opts out) uses `nodes-delimited-v1` and
  `sinfo -h -N -p <partition> -o '%N|%P|%a|%T|%E|%c|%m|%G|%f'`: it requires
  the target operation entry, an explicit caller queue alias,
  gateway-side partition intersection, and fails closed on any malformed row
  or invalid `%E` reason. Federated accounting projections include the fixed
  16- or 17-field projection (`JobID,State,Partition,Account,User,Elapsed,
  ExitCode,Start,End,Submit,JobName,Comment,Cluster,NodeList,DerivedExitCode,
  Reason`, plus `TimedOut` between `NodeList` and `DerivedExitCode` only when
  the site's `sacct --helpformat` lists it: Slurm 23.11 omits it, and newer
  versions are expected to expose it, with 24.05 remaining a site check). The helper probes `--helpformat` once per process, fails closed
  on probe failure, and advertises `sacct_field_variant` (`timed_out`/`base`);
  the gateway rejects unknown or mismatched variants. `NodeList` is a validated
  native hostlist bounded to 512 bytes and 256 expanded nodes, `TimedOut`
  accepts `0`/`1`/empty as bool/null, `DerivedExitCode` is empty or `n:m`,
  and `Reason` reuses the 128-character sanitized reason rule with null
  normalization (`Comment` remains non-identity); the four new fields are
  optional for old records and
  `sacct` is scoped `--clusters=<cluster>` or `--local` with row
  filtering; the time parser accepts minutes above 59 and day forms with
  post-dash hours while rejecting non-zero seconds, and protected scheduler-id
  row matching uses only the first delimited job-id field. Scheduler rows accept bounded Slurm host lists and ignore
  unrelated array/step rows; state normalization handles `CANCELLED by <uid>`,
  `CANCELED`, `CANCELLED+`, `DEADLINE`, `BOOT_FAIL` and `REVOKED`; requeue,
  signal, stage, reservation-hold, suspend, canceling and unknown states retain
  the charge, and a recognized purged-job response triggers only a bounded
  own-user accounting fallback. Accounting requires
  submit identity, valid timezone-explicit timestamps and ordering/bounds
  evidence; missing/unknown time is unavailable, never affirmative. Active
  nonterminal accounting rows are verified read-only observations with nullable
  start/end and never terminal or authoritative evidence; terminal rows keep
  strict end/ordering/interval bounds. Binding
  recovery uses configurable `accounting-lookback-seconds` (default 86400,
  range 1..2592000) and requires no site accounting-store flag; a `TZ=UTC`/
  zone-less `sacct` canary confirms timestamp behavior, and out-of-window or
  zone-less evidence stays inconclusive
  (`binding_not_found`/`accounting_unavailable`).
  `TEST_ONLY` exposes integer epoch `estimated_start` or
  null plus validated public `estimate_status` (`parsed`/`absent`/`unparseable`;
  missing or unrecognized status normalizes to `unknown`),
  parses the estimate from sanitized stdout and stderr combined, and treats any
  completed non-zero test-only exit as rejected (a signaled/absent return code
  is inconclusive `submit_outcome_uncertain`); CLI test-only text renders
  `estimate_status`. Helper manifest
  capabilities add `environment_support`, `job_name_binding_v1`,
  `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`,
  `headless_jobs_v1`, `target_workspace_v1`, `data_mounts_v1`,
  `job_artifacts_v1`, `data_source_create_v1`, `placement_overrides_v1`,
  `test_only_placement_verify_v1`, `prepared_sandbox_v1` and
  `derived_clean_v1`; the bundle manifest declares `prepared_sandbox_v1` and
  `derived_clean_v1` without changing `bundle_revision`
  8 (revision 5 added `placement_overrides_v1` and
  renderer `computemcp-slurm-renderer-v3`; revision 6 added the closed `nodes`
  inspection kind and `nodes-delimited-v1` parser; revision 7 added the
  explicit `sacct` node-failure accounting fields and `sacct-delimited-v4`;
  revision 8 adds `test_only_placement_verify_v1` and helper TEST_ONLY
  srun-placement verification).
  Deploy the gateway before
  bundle revision 8: an old gateway rejects the unknown
  `test_only_placement_verify_v1` manifest key fail-closed, while a new gateway
  rejects an old manifest through the parser v8 and `inspect_kinds` contract
  mismatch for typed operations, treats missing capabilities as false on an old
  deployed manifest and fails
  approval of a missing source closed with `data_capability_missing` or an
  unsupported capability error. The manifest also pins
  `renderer_revision` and `inspect_kinds`, whose mismatch fails closed. Nonempty
  placement overrides persist in schema-7 job records with frozen digests and
  are rejected on shared/preset/draft/persisted-revision/stub-test paths, while
  runnable queue `job_test` admits them under the queue placement policy with
  the same capability gate (`placement_overrides_v1`,
  `test_only_placement_verify_v1`, renderer v3 and the expected sbatch parser
  identity) and helper TEST_ONLY srun verification as submit. Placement overrides are
  available by default when the `placement` table is absent (`mode = "allow"`);
  the closed `mode` enum can restrict to an `"allowlist"`, disable them with
  `"deny"`, or an empty list can opt out per option. A queue whose effective
  policy is default `allow` with no list keys (an absent table, or a table
  containing only `mode = "allow"`) keeps its prior policy revision; a present
  table with no list keys and no `mode` still serializes `mode = "allowlist"`
  and rotates the policy revision once on upgrade, so durable records on such
  queues fail closed on reconstruction after the rotation until drained or
  reconciled. The manifest pins
  parser version
  `computemcp-slurm-ops-parser-v8` and per-scheduler `parser_versions`
  (including `squeue-delimited-v4`, `sacct-delimited-v4` and
  `sinfo-delimited-v2` and `nodes-delimited-v1`). Artifact list/read helper records use
  `computemcp-slurm-artifact-list-v1` and
  `computemcp-slurm-artifact-read-v1`; paged logs keep
  `computemcp-slurm-logs-v1`. Mux honors validated `timeout_s` for every typed
  operation; managed lifecycle requests including `OBSERVE` and `CANCEL`
  default to the 900 s provision budget when omitted and one-query operations
  keep the bounded 15 s transport default. Mux speaks protocol 3 (minimum 3)
  and carries typed `ATTACH`/`DETACH` with the other operations; older
  protocol peers fail closed with `unsupported_protocol`. The gateway forwards a 905 s
  client deadline for OBSERVE/CANCEL/recovery and its transport fallback uses
  `timeout_s + 5` capped at 7205 s or 905 s when absent. The gateway verifies
  these values from the deployed
  `bundle-manifest.json` (and response `parser_version` where applicable)
  rather than probing helper
  `--capabilities` at runtime. Incompatible helper output or missing capability
  gates fail closed and require a bundle redeploy; capability gates fail closed
  with `stale_policy` when a reload removed the target.
- Preview/status derive availability and usage from one validated job-store
  snapshot; missing/malformed/unreadable records report `unavailable` with
  `state_corrupt` and no numeric/zero capacity counters, an active-but-uncharged
  record reports `state_inconsistent`, and a pool member record with a
  mismatched `pool_id` marks that pool unavailable, while admission stays
  blocked until reconciled. Preview preset slots count schema 4, 5, 6 and 7 records on the planned physical target; private preview/submit authorize an alias
  selector before body parsing so an ungranted alias with a malformed body
  returns the same 404 while an authorized alias returns 400. Submission
  outcomes release only proven scheduler
  rejection and pre-sbatch prepare failures; signaled or unknown non-zero
  `sbatch` results stay uncertain and reconcile. Proven-unsent reserved intents
  auto-abort on dispatch failure, restart or cancel. The background monitor
  schedules lone managed no-id records while uncertain, wakes on
  `SubmissionUncertain`, and uses fast transitional / steady running polling
  (defaults 30 s / 120 s). An administrator (`admin = true`) can release a
  proven-unsent or confirmed-absent job without a scheduler id, or a
  pending-cancel terminal record with retained charge, through the audited
  `job-release` API/CLI with reason, confirmation/scheduler proof and scheduler
  evidence; full target/queue/environment access to all configured targets comes from the admin
  identity, a live in-flight dispatch lease returns 409, and a same-host live
  pid remains authoritative after lease expiry. Schema >= 3 records missing
  token/binding and schema-4+ preset records with mismatched selector/deployment identity
  metadata fail closed at load; retargeted alias visibility/cleanup uses the
  stored identity and counters are keyed by physical target.
- Inspect `status` and sanitized `diagnostics`, not just HTTP success; new
  managed failure codes (`binding_mismatch`, `binding_not_found`,
  `ambiguous_binding`, `accounting_unavailable`, `scheduler_unavailable`,
  `permission_denied`, `unsupported_capability`, `cluster_mismatch`,
  `state_corrupt`, `state_inconsistent`, `stale_policy`) retain quota and never
  fall back to a less restricted path. Fakeroot login prepare and configure
  acquire the writable-sandbox lock before generation, build, configure and
  home writes; managed Apptainer fakeroot jobs defer login writable/home
  configuration and wait with a bounded interruptible deadline on the compute
  node so concurrent submissions on one node serialize (timeout exits 75),
  while manual/direct contention exits 75 and leaves files unchanged. The lock
  is an OS `flock` on `<WRITABLE_SANDBOX>.lock` whose exclusion holds per
  compute node; on rosi GPFS same-key writers on different nodes ran
  concurrently, so read `active_writers` instead of assuming the lock
  serializes across nodes. Clean root mode runs concurrently.
  Usage/preview report additive `writable_concurrency` (1 for Apptainer
  fakeroot, null for clean, non-Apptainer and `prepared_sandbox` readers) and
  active/queued writer counts without lowering max-jobs admission; a
  `prepared_sandbox: true` reader reports `queue_behavior: parallel`, is
  excluded from writer counts and still occupies one job slot.
- Config v2 is the only schema and uses strict closed-schema validation.
  `config-version = 2` is required in the entry file only; versionless and
  version 1 configs fail load, and there is no migration tool. Targets without
  an explicit `allocation.max-nodes` keep a single-node ceiling of 1 (the
  helper enforces `COMPUTEMCP_MAX_NODES`), `proxy_jump` is accepted for tunnel
  transport only, and managed-stage rules apply to every canonical queue
  target. No environment-variable expansion is performed. Older helpers and mux
  peers fail closed (`unsupported_capability` / `unsupported_protocol`) with
  no fallback relay; redeploy the bundle after upgrading.
- Rollback freezes new starts and probes, keeps observation/reconciliation/
  cancellation active, drains new-format intents and restores compatible
  binaries/config only when surviving records are compatible. Never delete job
  state or restore a stale quota snapshot over live jobs.
- The hermetic repository test suite uses fake Slurm fixtures and temporary
  state. In that suite **site-dependent checks are fake-tested only**; the
  GitHub-hosted live-stack workflow adds real single-host Docker/Podman/Apptainer,
  Slurm, MariaDB/`slurmdbd`, host-key and MCP coverage
  ([docs/live-stack-testing.md](docs/live-stack-testing.md)). Complete the
  operator site checklist before enabling any queue or grant.

## Operator-approved research directories and data mounts

Directory access is separate from queue/environment access and from job
creation. Operators grant directories through authenticated gateway HTTP/CLI
calls; agents request access through MCP tools, discover approved resources by
native and container path, and explicitly select resource handles per job.
There are no implicit mounts, no handle-as-bearer authorization, no raw mount
flags in job requests and no persistent defaults in targets, environments or
presets. A data grant never grants queue, target or environment access.

Data model and flow:

- **Request** (`dreq_<opaque>`): immutable requested target/path/mode/reason
  plus authenticated client identity; states `pending`, `approved`, `denied`,
  `cancelled`. Approval keeps requested and effective values distinct, may
  inherit or explicitly override `ro`/`rw`, may correct the source path and
  may relocate the container destination (`--mount-at`). Approved requests
  remain historical after the linked grant is revoked.
- **Resource** (`data_<opaque>`): immutable physical `(target, native_path,
  mount_path)` directory reference with a revision; grants for the same
  physical directory and destination reuse the resource handle without sharing
  grant IDs. The handle is a selection token, not a credential.
- **Grant** (`dgrant_<opaque>`): client- and identity-generation-bound access
  mode (`ro`/`rw`), state `active`/`revoked`, revision and provenance. Token
  rotation for the same client keeps grants; removing a client revokes its
  grants and tombstones its identity generation so recreating the name never
  resurrects old grants. No automatic expiry exists in v1 (`expires_at` is
  null). The allowed `ro`/`rw` modes are enforced by the container bind, not
  only by API checks.
- **Plan**: explicit normalized sorted handles (at most 32 unique `data_...`
  IDs) become frozen per-job mount metadata (`data_handles` and
  `data_mounts`) with a `sha256:<64hex>` plan digest. Private plan digests
  cover handles, full mounts (handle, grant, native/mount path, mode,
  resource/grant revisions), shared flag and audience. Shared plan digests use
  client-independent facts only (sorted handles, each shared mount's
  handle/native path/mount path/mode/resource revision, shared flag and
  audience), so the same selection is identical across eligible clients;
  per-client grant IDs and revisions are frozen as `audience_grants` evidence
  outside the digest and stored as `data_audience_grants` in schema-6 (and
  schema-7) job
  records. Operator diagnostics may expose full audience evidence while
  callers see only their own grant IDs in previews and job metadata. Resource
  listings report `unchecked`, `verified_on_route`, `missing` or `stale`
  (live route probe; missing/stale keep the last successful `verified_at`);
  previews report `unchecked`; job `data_mounts` may report `verified_at_start`
  after activation. Availability is reported separately from grant state. Submission
  idempotency includes the selection: reordered identical handles replay the
  same job; the same `request_id` with different mounts conflicts.

Operator CLI (`computeMCP-gatewayctl`, global flags before the subcommand;
root `--client` selects the caller's token while `--for-client` is the data
filter; `--json` is global):

```bash
computeMCP-gatewayctl --client operator --json data-requests
computeMCP-gatewayctl data-request dreq_aaaaaaaaaaaaaaaa
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --read-only --mount-at /mounts/input
computeMCP-gatewayctl data-grant jupiter --for-client picongpu-agent \
  --path /project/plasma/input --read-write --label picongpu-input
computeMCP-gatewayctl data-grants --target jupiter --for-client picongpu-agent
```

Pending lists print a shell-quoted suggested `data-approve ID` command. No
mode flag on approval inherits the request; `--read-only`/`--read-write` are
mutually exclusive and an explicit `ro` to `rw` elevation is displayed and
audited. `--path` without `--mount-at` moves the destination to the corrected
source. When approval targets a source directory that does not exist, approval
validates destination/mount selection and request state before calling
`DATA_CREATE_SOURCE`, so deterministic approval rejection (for example a
protected `--mount-at` or a label, identity or bind conflict) leaves the target
filesystem unchanged; same-request decisions are serialized in the gateway.
Only a path reported missing by `DATA_PROBE` is created: approval pre-validates
the canonical parent-derived candidate against protected paths, creates that
single-level directory on the target over the already-open route as the route
account, then re-probes and approves normally. The parent must already exist
and be writable/searchable; creation uses `mkdir` mode `0755` masked by the
route account umask with no recursive parent creation. An existing directory,
including a symlink resolving to one, follows normal existing-source approval;
an existing file or other non-directory returns `data_source_not_directory`; a
dangling symlink is never created (`data_source_missing`). The
`DATA_CREATE_SOURCE` operation itself refuses any existing target (file,
directory or symlink) with `data_source_changed`. A missing source may also be
recreated before use (job submission/startup and activation preflight) when the
active grant is `rw` and the helper supports `data_source_create_v1`; creation
is audited, is limited to the exact granted single-level path under its
validated parent, and does not bypass protected-path, identity or capability
checks. Pending request approval remains the path for missing sources without
an authorized `rw` grant. Both paths require helper capability
`data_source_create_v1` (older helpers fail closed with
`data_capability_missing` or an unsupported capability error and require
redeploy). Proactive `data-grant` and repeat-approval retries never create or
repair missing sources; missing `ro` sources or failed creation fail
activation closed and drive the job to a terminal failed state with a
diagnostic.
`data-request-cancel`, `data-deny` and `data-revoke` require exact IDs
(no regex or bulk mutation); cancelling an approved request returns
`request_state_conflict`. Lists default to `pending` for requests and `active`
for grants and accept `--status all`, exact or regex client/path filters
(mutually exclusive per field, case-sensitive, bounded), `--approved-by`,
`--cursor` and `--limit` (1..200, default 50). Registered jobs can select data
with repeatable `--data-handle HANDLE` on `target-sbatch` and `target-shared`
(including `--dry-run`); the read-only `computeMCP-slurm` shim, `job_test`,
`target-sbatch-test`, drafts and open/connect/refresh do not accept data
handles.

Agent MCP tools are `computeMCP_data_request`, `computeMCP_data_requests`,
`computeMCP_data_request_status`, `computeMCP_data_request_cancel`,
`computeMCP_data_list`, `computeMCP_data_resolve` and
`computeMCP_data_release`. `computeMCP_job_start` and
`computeMCP_job_preview` accept `data_handles` for both private (interactive
or headless) and shared jobs. A request returns promptly with a pending ID and
never blocks or probes the filesystem; tell the user, continue independent
work, and poll status after the operator runs
`computeMCP-gatewayctl data-approve ID`. Honor the effective path and mode.
`data_resolve` looks up paths using component boundaries (so `/input2` is not
under `/input`) and probes the matched source on the live route for
availability; `rw` never matches a `ro` grant. `computeMCP_data_release` relinquishes the caller's own grant.
Job preview is strictly offline: it opens no route, contacts no helper, probes
no filesystem and reports availability `unchecked`; shared preview projects
the caller's own grant IDs and never another participant's grant identity.
Completed headless jobs reuse the same recorded selection for artifact and
log-paging retrieval: the gateway requires the recorded `data_plan_digest` for
data handles, rechecks current grants before and after the helper result and
rechecks current shared-use for a shared workspace; revoked grants or changed
sources fail closed and discard helper output.

```python
computeMCP_data_request(target="jupiter", path="/project/plasma/input",
                        access="ro", reason="Campaign 42 inputs",
                        request_id="campaign42-input")
computeMCP_data_list(target="jupiter")
computeMCP_data_resolve(target="jupiter",
                        path="/project/plasma/input/density.h5", access="ro")
computeMCP_job_preview(target="jupiter", kind="private", queue="gpu",
                       environment="picongpu",
                       data_handles=["data_aaaaaaaaaaaaaaaa", "data_bbbbbbbbbbbbbbbb"])
computeMCP_job_start(target="jupiter", kind="private", queue="gpu",
                     environment="picongpu",
                     data_handles=["data_aaaaaaaaaaaaaaaa", "data_bbbbbbbbbbbbbbbb"],
                     request_id="campaign42-run1")
```

HTTP routes under `/v1`: `POST /v1/data/requests`,
`GET /v1/data/requests`, `GET /v1/data/requests/{id}`,
`POST /v1/data/requests/{id}/cancel`,
`POST /v1/data/requests/{id}/approve`, `POST /v1/data/requests/{id}/deny`,
`GET /v1/data/resources`, `POST /v1/data/resolve`, `GET /v1/data/grants`,
`POST /v1/data/grants` and `POST /v1/data/grants/{id}/revoke`. Managed
private/shared preview and start bodies extend `data_handles` with the same
validation; shared jobs require every eligible non-admin shared-use client in
the pinned queue/environment to hold a compatible grant (effective mode is
`rw` only when all have `rw`, otherwise `ro`), freeze the audience and plan,
and require exactly matching mounts on reuse. Preview is offline and reports
`unchecked` availability; shared preview exposes caller-specific grant IDs and
never another client's grant identity. Helper capability is checked at
submission/startup, not preview. Jobless shared access requires a
recorded prior selection/attach for the exact shared deployment; empty or
different selection returns a conflict and never inherits another client's
mounts.

Validation and runtime enforcement:

- Persistent writable Apptainer sandboxes automatically quarantine pre-existing
  sandbox-local residue at a data destination leaf (directory or regular file)
  by atomic same-filesystem rename into
  `<sandbox-parent>/data-mount-quarantine/q-*/payload` with a strict 0600
  `manifest.json` recording destination, identity and inode/dev metadata, then
  create and track an empty 0755 mountpoint. Content is preserved, never
  copied or deleted, and a structured `destination_quarantined` warning names
  the manifest; interrupted quarantine transactions (including manifest-less
  empty/temp-only crash windows and preserved entries from an older recreated
  sandbox inode) recover idempotently, while tampered/ambiguous state,
  symlinks, special files, live owners, cross-device bases and clean-SIF/Docker
  existing content fail closed. Operators inspect and clean quarantine
  directories manually; nothing is auto-deleted.
- Before container ready/endpoint publication or headless user execution,
  every expected data mount is verified active inside the runtime namespace:
  exact `/proc/self/mountinfo` mountpoint plus `ro`/`rw` match and destination
  inode/dev equal to the validated host source directory (`mount_not_active`,
  `mount_access_mismatch`, `mount_verify_unavailable`). Data-enabled headless
  Apptainer runs use `--pwd /` and change to the requested cwd only after
  verification; Docker headless wrappers verify `/run/computemcp-mount-spec`
  before `cd`/exec.

- Sources must be existing absolute canonical directories that are readable
  and searchable (`R_OK`/`X_OK`) by the actual remote account; `rw` approval and
  grants additionally require actual final-directory write access (`W_OK`/`X_OK`),
  while `ro` accepts readable non-writable directories; runtime preflight and
  activation recreate a deleted `rw` source only through the authorized
  single-level `DATA_CREATE_SOURCE` path described above, while missing `ro`
  sources or unauthorized/unsupported creation fail activation closed into a
  terminal failed job with a diagnostic, and permissions the account lacks are
  never granted. `DATA_PROBE` stays
  read-only; missing-directory records include `parent_canonical_path`,
  `parent_exists`, `parent_is_directory` and `parent_writable` on the route.
  Intermediate ancestors may be owned by other users, have any permissions and
  be symlinks (permissive/foreign-owned/symlinked ancestors accepted; mutable
  shared-storage path replacement risk is accepted), and a final directory
  owned by another user/group or accessed via ACL is valid. Protected state, bundle, image,
  writable-root, identity, credential/control paths and `/` are rejected, as
  are whole-home grant roots, ancestors containing the configured target host
  home (`container.host_home`), and sources containing or under protected
  credential/control components (for example `.ssh`, `.gnupg`, `tokens.toml`).
  A research subdirectory beneath a home is valid when it does not expose such
  protected credentials or contradict a managed read-write home/workspace bind.
  Group-owned research directories are valid. Paths are bounded to 1024 UTF-8
  bytes, reject
  control characters, empty/`.`/`..` components, duplicate separators and
  comma/colon bind delimiters, preserve spaces via argv arrays and never use
  shell interpolation. Symlinked roots are canonicalized with explicit
  reporting and revalidated; ordinary internal symlinks keep normal
  container-visible semantics. Nested mountpoints under a source are rejected.
- Destinations default to the effective canonical native path or an explicit
  `--mount-at`; protected container paths (`/computemcp`,
  `/computemcp/workspace`, `/computemcp-identity`, `/computemcp-runtime`,
  `/proc`, `/sys`, `/dev`, `/etc`, `/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`,
  `/lib32`, `/libx32`, `/run`, `/tmp`, `/boot`, `/var`, `/opt`, `/root`), the
  actual managed home(s), workspace and overlapping destinations or image
  files are rejected with `mount_path_conflict` and an actionable suggestion.
  No automatic relocation occurs. Approval checks source/destination against
  protected roots and the target's managed home/workspace binds; job selection
  rechecks duplicate/overlapping destinations and contradictory overlapping
  source modes (including homes, workspaces and other binds; a `ro` source
  overlapping a `rw` bind is rejected).
- Jobs with nonempty data selections pass a strict activation gate. The
  helper validates the plan and writes `data-plan.json` before `sbatch`; the
  compute-node gate validates the plan shape, sources and digest against the
  actual plan contents. Private plan digests include grant identity/revision;
  shared plan digests are client-independent with per-client grant
  IDs/revisions kept as separate audience evidence. A nonempty data job with a
  missing, malformed or digest-mismatched plan file fails closed before any
  container or user command; an empty selection has no plan file and keeps
  baseline startup. On the allocated compute node `computemcp-job.sh`
  revalidates sources and publishes a bounded `data-activation-request.json`
  (job ID, deployment generation, nonce, plan digest). The gateway rechecks
  current grants/shared audience and answers through typed helper
  `DATA_ACTIVATE` (`data-activation-decision.json`). Startup waits at most
  `COMPUTEMCP_DATA_ACTIVATION_TIMEOUT` (default 600 s, range 1..3600 s) and
  fails closed before any container or user command on denial, expiry,
  mismatch or timeout; accepted decisions are consumed once and sources are
  revalidated immediately before runtime argv construction. `computeMCP-slurm`
  remains read-only and rejects native submission; older helpers without
  capability `data_mounts_v1` fail closed on nonempty plans.
- Docker uses `--mount type=bind,...` (never `-v` which creates missing
  sources; `readonly` for `ro`) and Apptainer uses `--bind src:dst[:ro]` with
  `--no-mount home,cwd,hostfs,bind-paths` and bind environment variables
  stripped for data-enabled starts. Relative links inside a bound tree and
  absolute links to container-visible targets work; links to unmounted
  host-only paths do not import them. Read-only enforcement is runtime bind
  semantics; `ro` does not guarantee external writers cannot change the same
  storage, and grants reference mutable live directories rather than snapshots
  (approval does not hash datasets).
- This scope requires managed Slurm containers and the first allocated node;
  multi-node allocations still launch one container/relay on the first node.
  Non-Slurm/native/containerless paths reject data requests or selections
  explicitly. Startup checks narrow but do not eliminate races on mutable
  shared HPC storage, and container privileges, hard links or copied data
  remain outside the grant.
- Revocation and client release are idempotent, delete no data and trigger no
  automatic remount, chmod, restart or cancellation. They block future
  submissions and pre-activation startup of queued jobs, report affected
  `queued`, `in_flight` and `running` job IDs separately, and leave already
  mounted private jobs with their frozen mounts until they end or an operator
  explicitly cancels them. Shared access denies new attaches and closes the
  affected client's gateway-managed sessions while reporting that running
  processes may retain access until the shared container stops; full removal
  needs explicit operator cancellation. Grants and activation evidence persist
  beneath `<state-root>/data/` with strict schemas, locking, atomic writes,
  recoverable approval transactions, fail-closed corruption handling for
  direct loads with corrupt per-record files excluded from scans, bounded
  pagination/regex filters and audit records; they survive restart and config
  reload re-evaluates client/target existence. Historical approved
  requests remain separate from active grants.
- Stable error codes include `data_not_found`, `data_access_denied`,
  `data_grant_revoked`, `data_source_missing`, `data_source_not_directory`,
  `data_source_changed`, `data_source_unavailable`, `data_source_protected`,
  `data_source_invalid`, `mount_path_conflict`,
  `shared_data_access_conflict`, `data_activation_timeout`,
  `data_capability_missing`, `request_state_conflict`, `route_required`,
  `invalid_regex`, `invalid_cursor` (400) and `state_corrupt` (503). Pending
  request cap failures return `rate_limited` (422 in the data API). Foreign or
  unknown IDs collapse to the same not-found response; messages never leak
  foreign paths or grant existence.

See [docs/slurm-managed-queues.md](docs/slurm-managed-queues.md) for the full
CLI/MCP/HTTP reference, permissions, validation, shared-job and activation
contracts, and [docs/operations.md](docs/operations.md) for operator procedures
and revocation handling.

## Config v2: queue-local environments

Config v2 (`config-version = 2` in the entry file only) is the only supported
and clean-start schema for every target/client configuration; versionless
configs and config version 1 are rejected, and there is no migration tool, so
write config v2 fresh. A target defines queues once, each queue owns physical
policy/limits/stages/test policy, and each queue-local environment owns its
recipe, preferred resources, deployment identity and optional host pin.
Changing only job size uses a typed override instead of a new environment. The
complete synthetic fixture is
[examples/config-v2.example.toml](examples/config-v2.example.toml); the full
reference, deployment paths, rollback, limits, security boundaries and site
checklist are in [docs/config-v2.md](docs/config-v2.md).

```toml
config-version = 2

[resource_pools.rosi-site]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 16
max-total-cpus = 384
max-total-memory = "4096000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.rosi.slurm]
resource-pool = "rosi-site"
default-queue = "gpu-v100"

[targets.rosi.environments.development]
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
# Optional operator rebuild/rotation token (default "0"; local overrides recipe).
build-revision = "recipe-2026-01"

[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "project123"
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
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
build-revision = "dev-rebuild-2026-01"   # local override; rotates the generation
gpus-per-node = 1
walltime = "02:00:00"

[clients.alpaka]
# token/token_hash/label stay on the client; credentials never go in access.
[clients.alpaka.access.rosi]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development"]
max-jobs = 2
```

This excerpt also omits the target route, `[targets.rosi.bundle]`,
`[targets.rosi.container]` and client credentials. A runnable canonical target
requires the bundle and container at load, absolute safe `storage-root` and
`home_base` paths, and any pool partition cap matching a queue or stub
partition.

- `T.environments.<name>` tables are reusable recipes, not runnable targets.
  Precedence is `T.container` defaults, same-named recipe, then local
  `Q.environments.<name>`; scalars/arrays replace, there are no deep merges or
  inheritance chains, and host pins/private keys/host-home/allocation defaults
  are never inherited. Discovery fields move to `T.slurm.inspect.fields`; test
  policy moves to `Q.test`. Stubs are empty/subset `{partition, test}` queues.
- Client policy is `clients.<id>.access.<target>` (`max-jobs` default 1,
  `shared-create` false, optional `environment-limits`) and
  `.queues.<alias>` (`environments`, `max-jobs` inheriting the target cap,
  `shared-use` false, `test`, `associations`). Missing/empty environments mean
  no runnable environment; `0` disables new private starts; no wildcards or
  hidden-name disclosure. `admin = true` (strict boolean) is an explicit
  admin-route identity that synthesizes full target/queue/environment and
  private-job access across every configured target without access-tree
  entries, bypassing client-level slot and resource-limit ceilings while
  site/pool-level caps still apply; wildcard targets are not supported and
  access entries never imply admin, bootstrap creates the operator with
  `admin = true`, and enrollment cannot elevate admin.
  `status` and `targets` print a local-config note for a non-admin client when
  its access tree hides locally configured targets (count only, suggesting
  `[clients.<id>.access.<target>]` plus `computeMCP-gatewayctl reload`); if an
  admin response omits locally configured targets (stale gateway), the note
  suggests `computeMCP-gatewayctl reload`; `--json` omits the note.
- Managed config v2 `sbatch` and `srun` stages share the expanded allocation
  allowlist and accept only scalar values; submission-only `comment`,
  `job-name`, `output` and `error` are renderer-owned and rejected at
  load/preview/render/bind, and unlisted/prohibited names such as `requeue`,
  `mail-type`, `chdir`, `uid`, `gid` and `bind` fail load/preview/plan. A total
  `ntasks` is divided by the allocated node count and must divide evenly to one
  task per node; `ntasks-per-node` is a per-node count. Stages accept long
  option keys only: `ntasks` is the only accepted task-count key and short `n`
  is rejected. Stage option order changes rendered argv and the order-sensitive
  plan digest while the policy revision compares semantic key-sorted JSON.
  `#SBATCH`/`#PBS`/`#BSUB` script directives are rejected by policy/helper/
  bundle. A target-level `login` key is rejected; `exclusive` allocation
  requires a queue-local node shape matching the base physical node.
- Config load enforces inspection timeout 1..120 s and max-output
  1..1048576 bytes, `pagination.max <= 500`, positive
  `pagination.cursor-max-offset` (cursor-cap pages return `incomplete = true`/
  `cursor_max_offset_exceeded`; drafts fail closed), exact rational whole-MiB memory,
  bounded duration length (huge walltime is invalid/400, not a conversion
  error), and full-string identifier/key matching (trailing newline rejected).
  JSON bodies reject duplicate keys and non-finite/overflow numbers
  (400 `invalid_request`). Test-policy pairs/accounts/qos accept only the
  literal `@site-default` sentinel for a site default; concrete pairs never
  widen to site defaults, legacy `@site-account`/`@site-qos` authorize nothing,
  and sentinels are skipped when expanding draft candidates.
- Drafts use an advisory per-principal index (listing reconciles valid
  untracked records and prunes expired orphans) and 3600 s prune grace, a cross-draft
  rolling attempt ledger keyed per principal/target/partition (effective
  limits inherit global `[drafts]` defaults when queue limits are omitted;
  history retained up to the effective limit), an explicit state root,
  fail-closed corrupt attempts (`rate_state_unavailable`), and exact
  `process-kill-grace-seconds = 0`. `own_associations` pagination is read
  completely and fails closed on unavailable/incomplete/repeated cursors;
  path-collision markers omit foreign target names.
- State/deploy paths must not equal or overlap configured environment homes
  (`home_base`, `host_home`) or environment paths; canonical layout separation
  applies to all v2 container/bundle targets, including non-Slurm/direct
  targets and dotted environments, not only Slurm. Config load, bundle
  resolution (deploy-layout recheck), bundle layout and the shell
  container/provision helpers reject home overlap with storage, environment,
  image and writable paths in either direction, reject deploy-dir overlap with
  the target state path, and reject deploy-dir root `/` (root `/` overlaps every
  absolute path). Runtime helpers validate explicit `COMPUTEMCP_STATE_DIR`/
  effective state against homes, `home_base`, `host_home`, deploy,
  environment, image and writable paths and reject a state directory containing
  the storage root (state may live under the storage root). Unset `home_base`
  derives the disjoint sibling `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
  (`<storage-root>-homes/<deployment_id>` in direct shell fallback), a storage
  root `/` requires an explicit home base, and setup/add-target default
  `home_base` to `/scratch/USER/computemcp-homes`. A custom `bundle.deploy-dir`
  is validated at config load/bundle layout and is a protected path for homes,
  while the direct provision shell helper checks only the default
  `<storage-root>/bundle` path. Same-UID isolation relies on that separation
  plus 0600/0700 modes. Canonical Slurm targets (including stubs) reject
  `provision_command` and are route-open only.
- Managed `sbatch`/`srun` SUBMIT and ATTACH/DETACH bind partition, account, QoS,
  rendered argv, resource vector and the canonical `computemcp-<20hex>` job
  name to the authoritative frozen settings file (`settings_mismatch` on
  tamper/mismatch, including exact login/compute provision-env hooks). v2 SUBMIT
  requires a non-null validated `constraints` mapping and `partition` binding
  (`missing_constraints`/`partition_required`; no legacy omission path);
  helper validation also checks account/QoS/site-default flags, partition,
  walltime and per-node resources against the constraints, and reserves up to
  10 s for sbatch after prepare (leaving at least 1 s for prepare; sbatch is
  capped at 10 s with a 1 s floor). Closed direct/mux routes
  report `route_not_connected`;
  missing manifests/tools/deploy layout report `operator_action_required`.
  Helper projection rejects C1/bidi/zero-width text; `COMPUTEMCP_SLURM_TOOLS_DIR`
  and every `COMPUTEMCP_SLURM_PATH` site directory must be existing real
  directories whose final entry and every ancestor are owned by the current
  helper user or root with no symlinks and no group/world write bits (a
  root-owned sticky `/tmp` ancestor is allowed; the final entry never is),
  checked by lstat plus an `O_NOFOLLOW|O_DIRECTORY` reopening walk and fstat
  recheck; the gateway decoder tolerates leading helper startup lines but
  rejects trailing content, control characters, duplicate keys and non-finite
  JSON.
  `cluster_id` is passed as expected cluster at submit: the helper preserves a
  mismatched scheduler id/cluster, attempts a bounded cluster-scoped `scancel`,
  writes no cluster-side `jobid`/`cluster` files, and returns `inconclusive`
  `cluster_mismatch` with `cancel_unproven = true`. The gateway retries a
  bounded CANCEL and rejects with 409 `cluster_mismatch`/uncharge only for a
  transport status `ok` with an explicit authoritative proof record
  (`cancel_unproven = false` plus proof fields such as `cancel_status`/
  `cancel_code` in the allowed set or `cancel_requested = true`, matching the
  scheduler id, with no failure marker). Generic `status = ok`/
  `code = cancel_requested`, `cancel_requested = true` without explicit
  `cancel_unproven = false`, and retry-only responses are unproven and keep a
  charged uncertain record with the scheduler id/cluster
  (`uncertainty_code = cluster_mismatch`) until reconcile/operator action.
- Shared-job reuse compares rendered sbatch/srun argv fingerprints (association,
  stage options/mapping), persisted `COMPUTEMCP_PROVISION_ENV` and
  `COMPUTEMCP_COMPUTE_PROVISION_ENV` hooks against
  current recomputed values, deployment identity and recipe build revision
  (policy revision itself is not compared), queue/environment/partition/
  walltime/resources, so association/stage/hook rotation reports
  `settings_conflict`/`shared_profile_conflict`; the shared profile lease
  auto-renews during remote submit and releases on exit. `/shared` and shared
  MCP `job_start` reject `queue`/`walltime` fields (400/local error).
- Detached ready jobs expose `detached: true` while state stays `ready` and
  reattach via typed ATTACH on next exec/file/PTY use (new endpoint
  generation); shutdown/target-stop detach concurrently under 5 s. Rate limits
  clamp future-dated events after wall-clock step-back and give each active and
  waiting principal a dynamic fair share while retaining the aggregate cap (a
  lone principal with no other active/waiting principal can use the full
  limit). Waiting entries store their request cost and are recorded/refreshed
  only when it fits effective pool and fair-share principal limits; requests
  above either limit are denied without waiting or reserving capacity, and
  dynamic lower limits prune unservable waiters. Servable waiting entries
  persist across rolling window boundaries with 3-window/180 s TTL, bounded 128
  per pool per bucket (overflow evicts the oldest excess waiting principals first and retains the current newest principal) and removal when served;
  simultaneous denials share the oldest tier. Rate decisions (including both
  draft TEST_ONLY consume paths) bind the explicit locked policy snapshot. Corrupt state is scoped by surviving target/pool
  metadata, stale `.tmp-*` job dirs older than 1 h are pruned, and parsed
  inspection records are bounded to 8 MiB/50000 rows separately from raw helper
  output; identical inspection queries coalesce single-flight, cache entries
  are bounded globally 256/per-principal 64, and cache hits consume rate
  budget. Inspection cursor binding includes observed_at and row-set digest;
  non-JSON CLI/control/shim inspection text renders `incomplete:`, optional
  `code:` and `next_cursor:` (`null` when incomplete without a cursor).
- Reload advances per-target generations and closes old route/job/SFTP/PTY/
  forward state for changed targets (next request redials with new config),
  preserves unchanged targets, and synchronously detaches and marks closed
  sessions/PTYs for revoked or access-changed clients before teardown
  (token-only rotation keeps sessions); every PTY/session operation resolves
  the live client/config snapshot and revalidates current target existence and
  the client's current target and queue grants, job-bound operations re-check
  current job ownership and target/queue authorization, and revocation
  increments a per-client revocation epoch captured at operation start so
  revoking target access or the client invalidates in-flight session creation
  even if restored before completion. Session creation runs the live recheck
  last with no await gap before synchronous publication (publishing no
  PTY/channel and closing the created process/connection); session listing
  filters no-longer-visible target/job sessions.
  Denying an approved but uncollected enrollment removes the appended client block and
  token hash atomically. Structured `slurm_audit` JSON records cover preview/submit/shared/
  inspection/draft/test/diagnose/connect/open/refresh/cancel/detach/
  job-release/exec/sessions/files/reload/job_artifacts/job_artifact_read/headless
  logs with validated/generated correlation
  ID, duration_ms, resource vector where available and sanitized fields (no
  relative artifact paths, file bytes or host paths); the
  gateway keeps no audit archive (retention is operator logging configuration).
  Config writers share persistent `<config>.lock` (`<token>.lock` for tokens);
  setup/add-target waits are bounded (default 10 s,
  `COMPUTEMCP_LOCK_WAIT_SECONDS` override) in canonical path order with the
  entry config lock held across the transaction (bootstrap then token/
  operator-token and target include locks; add-target the target include lock)
  and atomic rollback; failed writes restore bytes and keep the lock file. `--generate-tokens`
  validates the full v2/include graph with placeholder tokens and writes
  atomically 0600 under `<token>.lock`; malformed wizard answers exit 2;
  bootstrap prints an explicit access-tree approval command;
  `--config-version` accepts only 2. MCP schemas are closed
  (`additionalProperties: false`), tools carry explicit read-only/destructive
  annotations, identifiers are validated as safe single segments and quoted,
  and structured CLI/control errors exit 2 with correlation IDs.
- Queue limits are `[targets.<T>.queues.<Q>.limits]`: mandatory `nodes` and
  `time`, optional per-node `gpus-per-node`/`cpus-per-node`/`mem-per-node`
  derived independently from node shape when omitted. Omission tracks hardware
  on reload; an explicit equal value is a pin. Flat queue caps are rejected;
  only the nested `[limits]` table spelling is accepted. Setup and other config
  writers write nested `limits` only: setup preserves explicit pins and keeps
  omitted per-node caps omitted, while drafts write computed caps explicitly.
  Preview adds `queue_limits` from the frozen profile. Deploy the gateway
  before installing nested-limit configs because older gateways reject
  `limits`.
- Locked presets are config v2 root `[presets.<alias>]` definitions (closed
  lock leaves `target`, `queue`, `environment`, allocation counts/mode,
  `slurm.sbatch.time`; optional single-parent `inherits`) and explicit
  `[clients.<id>.presets.<alias>] max-jobs = N` grants backed by the physical
  target anchor. Grants never imply direct queues, admin, shared, test,
  inspection or draft rights, and definitions reject `limits`, hardware,
  hooks, paths and secrets. Pass a granted alias as the existing `target`
  selector for private preview/submit over HTTP/MCP/CLI; there is no `preset`
  parameter, flag or command, and raw preset markers are rejected before
  dispatch. Equal supplied values are accepted, conflicts return
  `preset_locked` (422, canonical path/reason), alias slot exhaustion
  `preset_quota_exceeded` (409) and queue-cap failures `plan_invalid` (422).
  Alias selectors are denied on shared/test/inspection/draft/connect/open/
  refresh/stop/admin/enrollment surfaces; alias preview adds selector,
  physical_target, locks, digests and budgets, preset slots count schema-4
  records on the planned physical target, private preview/submit authorize the
  alias before body parsing (ungranted malformed body returns the same 404),
  and discovery lists only
  granted aliases. Alias jobs use schema-4 or newer records with stored identity;
  deploy the gateway before preset tables; drafts deny aliases and installer
  fragments reject preset tables. The current mux protocol 3 already carries
  the typed operations preset jobs need.
- Non-Slurm targets support an explicit `native_access = true` opt-in (strict
  bool default false; bare target load error; conflicts with
  container/bundle/provision_command and every Slurm target rejected; non-root
  unsandboxed host account with a connect warning). Direct native host dials
  honor the configured non-root `container_user` and `client_key`. Managed
  Slurm rejects native access.
- Deployment paths are
  `S/<target>/queues/<queue>/environments/<environment>/{images,identity,writable}`
  with homes outside the storage root: unset `home_base` derives the disjoint
  sibling `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`
  (`<storage-root>-homes/<deployment_id>` in direct shell fallback), explicit
  `home_base` resolves once to
  `<home_base>/<target>/queues/<queue>/environments/<environment>`, and a
  storage root `/` requires an explicit home base (the policy fallback rejects
  it without one). Canonical layout separation applies to all v2
  container/bundle targets, including non-Slurm/direct targets and dotted
  environments, not only Slurm. Resolved homes and
  `host_home` reject bidirectional overlap with storage/environment/image/
  writable/state/deploy paths; runtime helpers validate explicit
  `COMPUTEMCP_STATE_DIR`/effective state against homes, `home_base`,
  `host_home`, deploy, environment, image and writable paths and reject state
  containing the storage root; setup/add-target default `home_base` to
  `/scratch/USER/computemcp-homes`.
  Direct/non-Slurm `storage-root`/`home_base` accept absolute paths or exact
  `$HOME`/`~` prefixes under the canonical policy (the remote shell helpers
  expand them to the physical target home), while canonical Slurm
  `storage-root`/`home_base` reject `$HOME`/`~`; the loader normalizes one
  trailing slash and setup rejects it. `bundle.deploy-dir` accepts an absolute
  or exact `$HOME`/`~` prefix under the
  same canonical policy (rejecting `.`/`..`/`//`, root `/` and state overlap),
  is validated at config load/bundle layout and protected from homes (bundle
  resolution rechecks the deploy layout fail-closed; the direct provision shell
  helper checks only the default `<storage-root>/bundle` path),
  and
  the helper's config-free storage fallback is `$HOME/.local/share/computemcp`
  while the wizard default is `/scratch/USER/computemcp`; `container.memory`
  parses exact whole MiB after the `0` unlimited case;
  `node.memory` at target/queue scope is a non-empty memory string (bare TOML
  integer rejected) and manual Slurm options reject floats, tables, dates,
  `null` and bool/float arrays at load and render;
  homes are per client. The frozen deployment
  identity and policy revision include `container.host_home` and target
  `clean_home`; rotating either conflicts with an active shared job, and prior
  identities lacking those fields fail closed for shared reuse and
  reconstruction. `container_user`
  precedence is local > recipe > target > `COMPUTEMCP_SSH_USER` > `ubuntu`;
  each canonical job dials its frozen `container_user` and pin for direct and
  mux paths and never falls back to a current target default.
  `fakeroot` uses a protected generation template plus isolated persistent
  writable copies (concurrent writers serialize when they contend for the
  writable-sandbox lock on the same compute node and are not excluded across
  nodes; the lock is an OS `flock` on `<WRITABLE_SANDBOX>.lock`; login
  prepare/configure acquire it before generation, build, configure and home
  writes, and direct starts spawn a detached lock holder that retains it until
  the instance ends or a proven stop releases it, failing closed when the
  runtime is not observable or a stop is unproven). A fakeroot job with
  `prepared_sandbox: true` is a read-only
  reader off the existing persistent writable sandbox: `--fakeroot
  --containall --writable-tmpfs`, no `--writable`, per-job tmpfs rootfs writes
  discarded at exit, no sandbox lock, no configure or data-destination
  preparation, gateway admission `sandbox_busy` 409 plus
  `<sandbox>.writer`/`<sandbox>.readers/<job_id>` markers, and
  `writable_concurrency: null`/`queue_behavior: parallel`. Dropbear
  starts under a minimal `/usr/bin/fakeroot` wrapper for login/setuid/account
  switching in the root-mapped user namespace without subuid mappings; the
  configured login shell, SFTP subsystem wrapper and headless commands strip
  Apptainer/fakeroot-injected `LD_PRELOAD`, `FAKEROOT*` (including `FAKEROOTFUID`, `FAKEROOTFGID`, `FAKEROOTSUID`, `FAKEROOTSGID`), `FAKED_MODE` and stale
  sudo-fakeroot marker variables and run without a global libfakeroot preload
  while preserving `PATH`, `CUDA_VISIBLE_DEVICES` and a valid
  `LD_LIBRARY_PATH`. A non-setuid `/usr/local/bin/sudo` shim installed by
  `configure` runs normal `sudo apt-get`, `sudo dpkg`, `sudo gpg`,
  `sudo tee /etc/...` and `sudo chown` commands under a short-lived
  `/usr/bin/fakeroot` environment; it accepts `-E`, `-H`, `-n`, `--` and
  `-u root`/`-u 0`, rejects non-root `-u` and interactive `-i`/`-s`, preserves
  stdin/stdout and exit status, strips stale fakeroot variables and avoids
  nested fakeroot. Normal login/headless background processes are clean; do not
  background long-lived work inside a `sudo`/fakeroot command because its
  descendants inherit `FAKEROOTKEY`/loaded `libfakeroot`/active marker and a
  nested `sudo` after the outer fakeroot exits may hit a dead `faked` daemon.
  Keep the outer sudo command alive until background children finish or start
  background builds from the normal login/headless environment. Sandboxes
  carry a runtime contract marker; v2 stale
  templates/writable copies fail closed and must be rebuilt by removing the
  stale generation, while non-v2 sandboxes are upgraded by `configure`. A
  bundle update changes the build helper revision and deployment generation.
  `clean` uses operator mode (`clean-image` + `image-digest`, unchanged) or
  derived mode (both absent, snapshotting the same environment's fakeroot
  shared sandbox/template, recorded with `clean_source="derived"`,
  `derived_source_revision`, `derived_source`, `sif_digest` and source identity
  `derived-sandbox` verified false; settings emit `COMPUTEMCP_CLEAN_SOURCE` and
  `COMPUTEMCP_DERIVED_SOURCE_REVISION`, capability `derived_clean_v1`). Both
  use `--fakeroot --containall --writable-tmpfs`, never downgrade or build a
  writable sandbox, and start lock-free; configure verifies the source stamp
  or template manifest, and derived start verifies only its own derived
  manifest, `sif_digest` and shared-sandbox stamp and never builds. A
  shared-sandbox writer stamp bump rebuilds on the next clean configure or
  prepare while existing clean jobs keep their SIF; every derived rebuild
  creates a fresh in-SIF Dropbear key at
  `/etc/dropbear/dropbear_ed25519_host_key`, so refresh host-key trust and the
  derived clean rejects a queue-local host pin. A root-owned SIF from a setuid
  Apptainer build is accepted only when regular, non-setuid/setgid, not
  group/other writable and readable (never chmodded); any other owner or unsafe
  mode fails closed.
  Fakeroot Dropbear host identity is generated during the
  build and moved out of writable layers to
  `<image-dir>/identity/dropbear_ed25519_host_key` (`0700` dir, `0600` key),
  bound read-only at `/computemcp-identity`; build/start/configure fail closed
  if missing/unsafe or overlapping a writable tree, and sites unable to
  guarantee that boundary disable fakeroot provisioning. Queue-local pins are
  written only to the declaring local environment table under `accept-new`;
  operator pin enrollment uses the gateway API (no CLI/HTTP route at this
  revision), and pending-trust drafts omit pins, hooks and secrets and never
  install or grant access.
- Image generations use versioned build manifest v2: selected build-stage setup
  digest (login hooks for login builds, compute hooks for compute builds;
  runtime-only/non-selected edits do not rebuild), build helper revision,
  architecture, canonical source identity (operator clean SIF digest or OCI
  `@sha256:` verified; derived clean `derived-sandbox` unverified; mutable OCI
  tags `verified = false`) and optional recipe/local
  `build-revision` token (default `"0"`, scalar local override; explicit
  rebuild/rotation control). Builds stage under `.staging-<generation>.XXXXXX`
  and publish atomically to `images/<generation>`; interrupted staging is not
  reused, partial/incompatible generations fail closed, old generations stay
  for running jobs, and capability `build_manifest_v2` gates new builds
  (missing, stale or incomplete manifests/settings fail closed; the three
  `COMPUTEMCP_BUILD_*` keys are required). Hooks run in minimal non-interactive
  Bash:
  login hooks apply once at helper startup before Slurm/prerequisite tool
  detection and for `attach`/`shell`; initialize the module system explicitly
  in each trusted stage (for example `source /etc/profile.d/modules.sh`) before
  `module load`; a bare `module` fails closed and the full login environment is
  never inherited.
- Pending-trust bootstrap for an existing job: enrolling a pin does not bind a
  job whose frozen identity captured `host_key_sha256 = null`. The operator
  uses the admin/operator-only atomic one-time API
  `Gateway.adopt_pending_job_host_key(name, queue, environment, job_id,
  fingerprint, *, client=None)` (no HTTP/CLI/MCP route by design) to commit the
  config pin and bind that exact pending deployment/generation once (requiring
  the record's non-None `cluster` to match a configured route policy
  `cluster_id`, otherwise `cluster_mismatch` with no writes), invalidate only
  its cached resources without `scancel`, and reject stale/conflicting/
  terminal/stopping evidence (`stale_generation`, `binding_conflict`,
  `not_pending`, `scheduler_id_required`, `cluster_mismatch`). A pinless job
  fails closed with `pending_trust`; configured route-cluster drift fails jobs
  closed with `cluster_mismatch` at per-job dial (HTTP 409 `job ... is not
  ready (state cluster_mismatch)`) and managed attach (refused without
  transport), while an unset route cluster or null record cluster stays
  allowed. Never relax host-key checking. Sites unable to handle operator pins
  must require pins before admission and disable pending trust.
- Job responses add `scheduler_running`, `endpoint_published`,
  `authenticated_ready` and `readiness` (`authenticated_ready` requires a
  verified dial); lifecycle transitions use record revision CAS so `stopping`
  is never reverted, `stop` rechecks before/after `scancel`, in-flight
  dispatch holds a lease with a unique `dispatch_owner`, authorization failure
  after the submitting marker clears the lease and quarantines a charged
  `authorization_failed` record, reconciliation preserves a concurrent live
  lease, late terminal acknowledgement uses `accepted_after_terminal`, a
  conflicting scheduler id on a terminal record reopens as charged
  `submission_unknown` with `scheduler_id_conflict` and preserved superseded
  terminal evidence, durable locks use a persistent flock guard with token/inode
  fencing and live-local-pid authority after lease expiry, and stale endpoints
  are not published. Incomplete store
  scans report `quota_available: false` and
  `{"unavailable": true, "code": "state_corrupt"}` quota/usage blocks with no
  numeric capacity; active uncharged records report `state_inconsistent` and
  mismatched pool membership marks the pool unavailable; admission remains
  blocked. Multi-node requests charge all
  requested nodes while the container/relay launch on the first allocated node
  only, stated by `multi_node_scope` in CLI/MCP results. Accepted terminal
  states include `CANCELLED by <uid>`, `CANCELED`, `CANCELLED+`, `DEADLINE`,
  `BOOT_FAIL` and `REVOKED`; proven scheduler rejection releases once, while
  signaled/unknown non-zero `sbatch` results and out-of-window or zone-less
  accounting stay uncertain. Proven-unsent reserved intents auto-abort and
  release on dispatch failure, restart or cancel; an administrator can release
  a proven-unsent or confirmed-absent record without a scheduler id, or a
  terminal pending-activation-cancel record with retained charge, through the
  audited `computeMCP-gatewayctl job-release` command / release HTTP route with
  reason, confirmation/scheduler proof and scheduler evidence. Deployment identity and the
  policy revision include `container.host_home` and target `clean_home`;
  rotating either conflicts with an active shared job, and prior identities
  lacking those fields fail closed for shared reuse and reconstruction. Target
  `route_control` defaults to `"client"`; `"operator"` limits route
  start/reopen/refresh/stop to admin/operator while non-admin clients keep an
  already-live route for exec/files/PTY/jobs and absent-route control returns
  403 `operation_denied`. Refresh and stop re-read the target and re-check the
  route-control/route-only gate under the target lock.
- The setup wizard keeps a short basic path (server/operator, target
  connection, container/native or Slurm, and one canonical queue with its
  queue-local environment and resource pool for config v2 Slurm targets);
  advanced options are discoverable as concrete commented TOML blocks in the
  generated config, including preset definitions/client grants, client
  access/resource-limit examples, drafts/pagination and queue/pool snippets.
  Deterministic JSON/TOML answers files work through `COMPUTEMCP_SETUP_ANSWERS`
  for non-interactive runs, and prompt-time validators cover ports, memory,
  durations, literal names, image references and `default-time <= limits.time`.
  Malformed answer files/values exit 2, and bootstrap prints the explicit
  explicit access-tree approval command.
  Optional schema keys not emitted active are written as commented
  `# key = <loader default>  # hint` lines in their table (keys active in the
  same table are skipped; grouped features use complete commented blocks, and
  no implicit admin/native/preset grant is written). Setup renders zero
  pool-partition/client `resource_limits` memory as `"0"`, validates deployment
  paths/memory rules, rolls back overwritten files (including malformed token
  files) on failed bootstrap, and client-append writers restore the original
  config on post-write validation failure; TOML-aware include/token-hash
  writers preserve comments and quoting and reject malformed files without
  mutation. `computeMCP-gateway --bootstrap` always writes config v2;
  `--config-version 2` is accepted and only integer 2 is supported.
- CLI/MCP/API additions: `--environment` on `target-sbatch`, `target-shared`,
  `target-sbatch-test`, `target-draft`, `slurm-inspect` and `job-diagnose`;
  MCP optional `environment` on six tools; shim `--environment` on
  `sinfo`/`squeue`/`sacct`; approve access-tree flags (`--access-target`,
  `--access-environment`, `--access-queue-*`, `--access-environment-limit`,
  `--access-json`) that require an explicit access tree; approval never sets
  `admin` and request-level quota flags are not accepted. A bare `approve`
  without an access tree fails locally with a structured error (exit 2) and an
  example command before contacting the gateway; the gateway HTTP 400 remains
  authoritative. `enrollments` and the console print shorthand and explicit-default suggested approval commands for pending requests.
  Capabilities add `capability_version=2`, `queue_environments`,
  `config_versions = [2]` and `environment_support`; helpers without it fail
  closed with `unsupported`. Private Apptainer fakeroot preview/start accept
  the additive `prepared_sandbox: true` field (`--prepared-sandbox` on
  `target-sbatch` only; MCP optional `prepared_sandbox`; HTTP `/preview` and
  `/sbatch`); admission conflicts return 409 `sandbox_busy`.
- Clean start: config v2 is required for every configuration; versionless
  configs and config version 1 fail load, and there is no migration command or
  tool. Users write config v2 fresh and keep the previous config active until
  cutover. Canonical targets reject raw preset markers before dispatch; MCP
  closed schemas reject `preset`.
- Rollback and security: freeze new admissions/probes, reconcile/drain active
  jobs, then restore compatible config/clients; never restore stale quota (or
  incomplete-scan zero usage) over live allocations, delete state/deployment
  dirs/homes/old referenced generations, or rollback schema-3/schema-4 work to
  an incompatible parser. Deploy the new gateway before installing nested
  `limits` or preset tables; old strict parsers reject them and old readers
  reject schema-4 records fail closed. Parser v8 requires a bundle redeploy and
  incompatible helper output fails closed. A pending-trust adoption commits both config
  pin and record binding; revert only by reviewed config restore/reload.
  Prior frozen deployment identities lacking `container.host_home` or target
  `clean_home` fail closed for shared reuse and reconstruction; there is no
  migration, so drain the old shared job before rotating them.
  Queue-local environments cannot add permissions, quota, host code, scheduler
  parameters, credentials or a more permissive root mode; native access is an
  explicit unsandboxed opt-in; drafts never apply themselves. Hermetic
  repository tests are fake-tested only; the live-stack workflow adds real
  single-host localhost coverage
  ([docs/live-stack-testing.md](docs/live-stack-testing.md)); complete the
  config v2 site checklist before enabling.

## Host-key verification

Container host-key verification defaults to `host_key_check = "off"` (disabled);
the wizard uses that policy if you leave the fingerprint blank. If you trust
the first connection, enter `accept-new` at that prompt to set
[`host_key_check = "accept-new"`](docs/configuration.md#trust-on-first-use)
instead. The gateway saves the first fingerprint in the
target TOML without changing the policy. It rejects a different key while
the pin is present. If you cannot trust first contact, set a verified pin
beforehand instead.

`host_key_sha256` pins the **container** sshd host key; `route_host_key_sha256`
pins the **login node's** key. Read the container key with one of these:

```bash
# read from inside the container:
docker exec computeMCP-container ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub
# or sweep the container's published port on the route host:
ssh myTargetHost 'ssh-keyscan -t ed25519 -p 2222 127.0.0.1 2>/dev/null' | ssh-keygen -lf -
```

Set the result as `host_key_sha256` in the `myTargetHost` target, add
`host_key_algorithms = ["ssh-ed25519"]`, and set `host_key_check = "on"` to
require verification; then `computeMCP-gatewayctl reload`. A recreation of the
container changes its host key, so re-read it and `target-refresh myTargetHost`
after recreating. Full reference in [docs/provisioning.md](docs/provisioning.md).

Config v2 queue-local environments own their pin separately and never inherit
target/recipe pins. The target `host_key_check` defaults to `"off"`, so a
pinless canonical job freezes that opt-out in its deployment identity and dials
without verification unless the target explicitly sets `"on"` or `"accept-new"`
(under which a pinless job fails closed with `pending_trust`); an explicit
environment pin always wins. Enrolling a config pin afterward does not by
itself bind an already-submitted pinless job, and a later policy change does
not retroactively relax it. The operator resolves pending trust with the
admin/operator-only atomic one-time `Gateway.adopt_pending_job_host_key(...)`
API (no HTTP/CLI/MCP route by design), or by stopping and resubmitting under
the desired policy. Adoption requires a configured route
policy `cluster_id` to match the record's non-None `cluster` (`cluster_mismatch`,
no writes); per-job dial and managed attach also refuse route-cluster drift
with `cluster_mismatch` (HTTP 409 / refused attach). Fakeroot container host
identity also lives outside writable layers (`<image-dir>/identity/dropbear_ed25519_host_key`,
`0700`/`0600`, read-only bind at `/computemcp-identity`); see
[docs/config-v2.md](docs/config-v2.md#6-host-key-trust-accept-new-and-operator-pins).

## Common pitfalls

- **`connected` but every `computeMCP_exec`/file call is `502`**: the container
  sshd is refusing the dialed account. The dialed account is `container_user`
  (default `ubuntu`), never the route `user`. Keep `container_user` in sync with
  the account the container was built for, then `target-refresh <t>`. See
  [docs/troubleshooting.md](docs/troubleshooting.md).
- **Concurrent file reads intermittently return `502`**: the target's sshd
  refused an SFTP channel (`SFTP subsystem`, `Session request failed`). Retry
  the call, or set `connect_mode = "dedicated"` for contended targets so
  each file operation dials its own connection. See
  [docs/troubleshooting.md](docs/troubleshooting.md).
- **`Host key is not trusted`**: the container was recreated (new host key) or
  the pin is a placeholder. Read the new fingerprint and re-pin, then refresh;
  see [Host-key verification](#host-key-verification).
- **Config load error about a missing container, bundle or provision_command**:
  bare targets are rejected by default. Add a container plus bundle/provision
  command, or deliberately set the strict opt-in `native_access = true` on a
  non-Slurm target with a non-root `container_user`, key-only auth and
  host-key pin. Direct native dials use the configured `container_user` and
  `client_key`. Native access is unsandboxed; conflicts with
  container/bundle/provision_command and any Slurm target are rejected.
- **`403` on admin routes or gatewayctl `clients`/`reload`/`job-release`**:
  access grants target rights only and never imply administrator privileges.
  Add explicit `admin = true` to the operator client; bootstrap writes the
  admin flag automatically and enrollment cannot elevate admin. `admin = true`
  synthesizes full target/queue/environment/private-job access across every
  configured target and bypasses client-level slot and resource-limit ceilings
  (site/pool caps still apply); non-admin clients still need explicit access
  entries.
- **`status` or `targets` notes that locally configured targets are hidden
  from the client**: a non-admin client's access tree omits those targets; add
  `[clients.<id>.access.<target>]` (for example `max-jobs = 1`) and run
  `computeMCP-gatewayctl reload`. The hint is count-only for non-admin clients.
  If an admin response omits locally configured targets, the gateway is stale
  and the note suggests `computeMCP-gatewayctl reload`. `--json` omits the
  note.
- **`preset_locked` or unexpected queue-cap error**: a preset locks exact
  request values; omit a locked field or supply one equal normalized value.
  Keep queue caps in `[targets.T.queues.Q.limits]` with mandatory `nodes`
  and `time` (flat queue caps are rejected), and deploy the gateway before
  installing nested limits or preset tables.
- **Data request pending, mount conflict or revoked data access**: directory
  access requires explicit operator approval; a pending request grants nothing
  and a handle is not authorization. Pass only the necessary `data_handles`
  to both preview and start, use the returned container mount paths, and never
  omit handles to bypass shared selection rules. Revoking or releasing a grant
  blocks queued startup and new shared attaches but does not delete data or
  unmount already-running private jobs until they end or are explicitly
  cancelled. See [docs/troubleshooting.md](docs/troubleshooting.md) and
  [docs/slurm-managed-queues.md](docs/slurm-managed-queues.md).
- **A stuck `submission_unknown` job**: reconcile with `target-open`; proven
  unsent intents auto-release, while confirmed-absent no-id records and
  pending-cancel terminal records need the admin `job-release` command with
  reason, confirmation/scheduler proof and scheduler evidence.
  Never resubmit or delete job state.
- **Handshake or MCP cannot reach the gateway**: Terok Shield is default-deny.
   Add `localhost:2222` to `project.yml` `shield.allow` (the reserved
  host-service grant) and create a new task;
  see [docs/operations.md](docs/operations.md).
- **`pipx install .` permission error in the agent container**: `~/.local` is
  root-owned in Terok containers; run `sudo chown -R dev:dev ~/.local` once.
  See [Quick start, step 4](#4-terok-agent-container---install-the-bridge).

## Documentation

- [docs/configuration.md](docs/configuration.md) - full configuration key
  reference: every key, type, default, and constraint.
- [docs/provisioning.md](docs/provisioning.md) - the provisioning workflows
  (A: shipped bundle, B: manual `provision_command`, C: explicit opt-in native
  host access), the `COMPUTEMCP_*` environment transport contract, and the
  `provision_command` / `close_command` / `connect_command` semantics.
- [docs/operations.md](docs/operations.md) - running the gateway, the
  `computeMCP-gatewayctl` operator CLI, the enrollment lifecycle, the shipped
  systemd unit, the HTTP API, the MCP bridge setup, and the Terok Shield.
- [docs/config-v2.md](docs/config-v2.md) - config v2 queue-local environments,
  access trees, stubs, nested queue limits, locked presets, deployment
  identity/clean/fakeroot/homes, host trust, native opt-in, CLI/MCP/HTTP/shim
  delta, clean start and config v2 authoring, rollback, security boundaries,
  limits and site checklist.
- [examples/config-v2.example.toml](examples/config-v2.example.toml) - complete
  synthetic config v2 fixture.
- [docs/slurm-managed-queues.md](docs/slurm-managed-queues.md) - managed Slurm
  queues, resource pools, permissions, operator-approved data directories and
  per-job mounts, inspection, drafts, scheduler validation, CLI/MCP/HTTP/shim
  reference, C05 worked example, clean start, rollback and site limitations.
- [docs/troubleshooting.md](docs/troubleshooting.md) - how to read
  `last_error` and a symptom-to-fix table.
- [docs/architecture.md](docs/architecture.md) - component diagram, the
  security boundary, transport and host-key model, and source layout.
- [examples/README.md](examples/README.md) - worked provisioning examples
  (non-Slurm Docker host, Slurm + Apptainer, manual recovery, NVIDIA/AMD
  container scripts), indexed.
- [config.example.toml](config.example.toml) - the annotated reference
  configuration.
- [skills/computeMCP/SKILL.md](skills/computeMCP/SKILL.md) - the agent skill
  that teaches how to drive the `compute` MCP server.

## Reference configuration

A minimal working `~/.config/computeMCP-gateway/config.toml` (config v2) for a
non-Slurm Docker-host bundle target. Replace the placeholder paths and token
hash. It starts with host-key verification off, as when you leave the wizard
prompt blank; pin the container key later (see
[Host-key verification](#host-key-verification)). The canonical
`computemcp-container` bundle name is the only accepted source. The full
annotated reference is [config.example.toml](config.example.toml).

```toml
config-version = 2

[server]
listen = "127.0.0.1"
port = 2222
exec_timeout = 900.0
allow_enrollment = true          # bootstrap defaults to true; required for computeMCP-handshake / enrollment

[sessions]
idle_timeout = 3600.0
max_per_client = 16

[clients.admin]
token_hash = "sha256:0000000000000000000000000000000000000000000000000000000000000000"  # replace with the operator token hash
admin = true                     # admin routes + full target/queue/environment access; site/pool caps apply

[clients.admin.access.myTargetHost]
max-jobs = 1

[targets.myTargetHost]
ssh_targets = ["myTargetHost"]   # SSH alias(es) of the route login node, tried in order
user = "agent"                   # route login account (may be empty -> SSH config decides)
client_key = "/home/USER/.ssh/computemcp_container"
host_key_algorithms = ["ssh-ed25519"]
host_key_check = "off"           # verification off; pin the container key later (see Host-key verification)
auto_connect = true
route_control = "client"         # client (default) or operator; operator gates route control to admin/operator

[targets.myTargetHost.bundle]
source = "computemcp-container"  # canonical bundle name
deploy-dir = "$HOME/computemcp/bundle"
provision-env = ["if [ -r /etc/profile.d/docker.sh ]; then source /etc/profile.d/docker.sh; fi"]  # optional site hook

[targets.myTargetHost.container]
runtime = "docker"
storage-root = "/scratch/USER/computemcp"
image = "ubuntu:24.04"
gpus = ["nvidia"]
```

Every key here is documented, with defaults and constraints, in
[docs/configuration.md](docs/configuration.md). For Slurm clusters, Apptainer,
CPU-only, and manual (`provision_command`) targets, see
[docs/provisioning.md](docs/provisioning.md) and [examples/](examples/README.md).

### Include and per-target files

A top-level `include` key splits the configuration across files. Relative
entries resolve against the declaring file's directory; absolute entries are
used as-is. Included files may declare their own `include` lists; see
[docs/configuration.md](docs/configuration.md#include-and-merge-semantics) for
the full merge, duplicate and preset-alias rules. Each included file keeps its
full `[targets.NAME]` structure and never carries `config-version = 2` (the
entry file owns that key only).
`--bootstrap` and `--add-target` give every target its own `systems/<name>.toml`
file and list it under `include`:

```
~/.config/computeMCP-gateway/
  config.toml            # server, auth, clients, include list
  tokens.toml            # hashed client tokens
  operator.token         # operator bearer (written by --bootstrap, mode 0600)
  systems/
    myTargetHost.toml    # [targets.myTargetHost] and its nested tables
```

Add a target without restarting the gateway: `computeMCP-gatewayctl --add-target`
writes the file and appends the include (no running gateway needed), then
`computeMCP-gatewayctl reload` (or `systemctl --user reload compute-mcp-gateway`)
applies it. The gateway re-parses, validates, and applies the full graph
atomically; a malformed file keeps the previous configuration live.
