# Provisioning examples

Runnable example scripts and TOML configurations that pair with
[`docs/provisioning.md`](../docs/provisioning.md).

Every example follows the same four-axis convention:

- **Who runs it** (gateway-side parse vs. remote-host script).
- **Which workflow it belongs to** (A: bundle, or B: manual).
- **Which GPU / scheduler variant is covered** (NVIDIA, AMD,
  scheduler-less Docker, Slurm + Apptainer, Slurm + Docker, CPU-only).
- **Whether it exercises the gateway transport contract**
  (`COMPUTEMCP_*` variables, `sbatch` / `srun` stages).

## Shell scripts (remote-host)

These run **on the remote machine** (over the route connection). Gateway
commands typically reference them by absolute path; an argv element may also
be an executable name resolved through the remote account's `PATH`.

| Script | Purpose | Prerequisites | Customize to | Execution location |
| --- | --- | --- | --- | --- |
| [`dev-container-nvidia.sh`](./dev-container-nvidia.sh) | Creates a persistent, GPU-aware Docker dev-container (NVIDIA flavor) | Docker, NVIDIA kernel driver on host, gateway-host keypair, shared `HOST_HOME` bind | `SSH_PUBLIC_KEY`, `HOST_HOME`, `CONTAINER_NAME` | Remote host |
| [`dev-container-amd.sh`](./dev-container-amd.sh) | Same, but with AMD/ROCm device flags | Docker, `amdgpu` kernel driver on host, gateway-host keypair, shared `HOST_HOME` bind | same as above | Remote host |
| [`ensure-container.sh`](./ensure-container.sh) | `connect_command` recovery for a container on the route host: start the dev-container if it is stopped, no-op if it is running; probes installed Docker and Podman runtimes and selects the first that knows the container (fallback when Docker is unreachable); errors naming the tried runtimes when none can inspect it | Docker or Podman on the route host, container created on that host | `COMPUTEMCP_CONTAINER_NAME` (optional) | Route host (not a Slurm compute node) |

These scripts are the authoritative NVIDIA / AMD dev-container recipes;
[`README.md`](../README.md#create-the-remote-development-container) links here
instead of duplicating them.
They use the exact same idempotent entrypoint (the `bash -euc` Cmd that
re-runs on every container start), the same loopback-only port binding, and
the same key-only sshd hardening.

## TOML target examples (gateway config)

All `.toml` examples are complete, loadable config v2 entry files
(`config-version = 2`), not fragments. Config v2 is required for every
configuration: versionless files and config version 1 are rejected, and there
is no migration tool, so author config v2 fresh. The examples use placeholder
inline tokens hashed on load; replace every value and never install an example
over an existing file or use real credentials. See
[docs/config-v2.md](../docs/config-v2.md) for the full schema.

Each example is TOML-valid and loads through `computeMCP.config.load_config`
(`examples/config-v2.example.toml` needs a synthetic tokens file matching its
`[auth] token_file`, as in the tests). Entries use only valid v2 target/client
tables: canonical Slurm queues with `[resource_pools]`, nested stage
`mapping`/`limits` tables, explicit client access trees and the canonical
`computemcp-container` bundle source.

| Example file | Purpose | Prerequisites | Customize to | Execution location |
| --- | --- | --- | --- | --- |
| [`slurm-gpu-apptainer.toml`](./slurm-gpu-apptainer.toml) | Complete config v2 example: Slurm + GPU + Apptainer bundle target (workflow A, canonical HPC) with queue-local environment and resource pool | Slurm on the cluster, Apptainer on login+compute, shared storage | `ssh_targets`, `client_key`, host pin, `storage-root`, partition/account, pool limits, token | Gateway config loaded at start/reload; helper runs on remote |
| [`non-slurm-docker-host.toml`](./non-slurm-docker-host.toml) | Complete config v2 example: non-Slurm Docker-host bundle target (workflow A, single dev box) | Docker on the route host; no scheduler needed | `ssh_targets`, `client_key`, host pin, `storage-root`, token | Gateway config loaded at start/reload; helper runs on remote |
| [`manual-connect-recovery.toml`](./manual-connect-recovery.toml) | Complete config v2 example: manual target with `provision_command` + `connect_command` + `close_command` (workflow B, no `[bundle]` block) and a Slurm compute-node container | Operator-maintained scripts on the login route host; Slurm allocation and compute-node container exist | The three command argvs (absolute paths or PATH-resolved names such as `scancel`); recovery script enters the Slurm allocation to restart the container | Gateway config loaded at start/reload; scripts run on the login route host |
| [`config-v2.example.toml`](./config-v2.example.toml) | Complete synthetic config v2 fixture: queue-local environments, nested queue `limits`, access trees, stubs, clean/fakeroot and deployment identity, recipe/local `build-revision`, and commented discovery defaults for optional features | Config v2 compatible gateway/helper (`environment_support`, `job_name_binding_v1`, `build_manifest_v2`); Apptainer prepared SIF and synthetic token file for loading | SSH aliases, pins, images, modules (explicit site init line before `module`), accounts, paths, hardware, `[auth] token_file` | Full gateway configuration loaded by the gateway/tests |
| [`minimal-inspection.toml`](./minimal-inspection.toml) | Complete synthetic config v2 example: inspection-only Slurm target with no container/image/runnable queue, active `slurm.inspect`, discovery-only stub queues and explicit access | Tunnel SSH route and bundle deploy dir; no container runtime or image needed for inspection | SSH alias, endpoint key path, route pin (or local `known_hosts`), bundle deploy dir, stub partitions (`ALIAS=PARTITION` or partition), token/grant | Route open and fixed inspection helper on the login node; agent inspects and drafts a full target TOML |

## Quick start for each example

**NVIDIA dev-container (workflow B, or pre-existing container for A):**

Run from the `examples/` directory (or pass the full path to `dev-container-nvidia.sh`):

```bash
# ON THE GATEWAY HOST: print the public half; the private key never leaves it.
cat ~/.ssh/computemcp_container.pub      # or: ssh-keygen -y -f ~/.ssh/computemcp_container

# ON THE REMOTE HOST: pass the printed public line as --public-key.
bash dev-container-nvidia.sh \
  --name computeMCP-container \
  --home-dir /home/USER/workspace/computemcp-container \
  --public-key 'ssh-ed25519 AAAA... gateway'

# read the new fingerprint and set it as host_key_sha256 in your config:
docker exec computeMCP-container ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub
```

**AMD dev-container:**

```bash
# ON THE GATEWAY HOST: print the public half; the private key never leaves it.
cat ~/.ssh/computemcp_container.pub      # or: ssh-keygen -y -f ~/.ssh/computemcp_container

# ON THE REMOTE HOST: pass the printed public line as --public-key.
bash dev-container-amd.sh \
  --name computeMCP-container \
  --home-dir /home/USER/workspace/computemcp-container \
  --public-key 'ssh-ed25519 AAAA... gateway'
```

**`connect_command` recovery (container on the route host):**

```bash
scp ensure-container.sh <remote-host>:~/.config/computeMCP-gateway/
ssh <remote-host> chmod +x ~/.config/computeMCP-gateway/ensure-container.sh

# gateway config (the relevant target block when its container runs on the
# route host):
#   connect_command = ["/home/USER/.config/computeMCP-gateway/ensure-container.sh"]
#   connect_command_mode = "on_failure"   # or "always"
```

`connect_command` executes on the route host over the SSH route connection. A
local-runtime script such as `ensure-container.sh` only sees containers on that
host. For a container inside a Slurm allocation on a compute node, as in
`manual-connect-recovery.toml`, the recovery command must enter the allocation
on the login node and start the container there; see
[`docs/provisioning.md`](../docs/provisioning.md#42-connect_command-recovery).

**Config v2 queue-local environments:**

The complete synthetic fixture is [`config-v2.example.toml`](./config-v2.example.toml).
It uses placeholder pins/images/paths and requires a tokens file; load it with
synthetic tokens in tests or replace every value for a real site after reviewing
[docs/config-v2.md](../docs/config-v2.md) and the site checklist.
The fixture demonstrates explicit module-system initialization in login/compute
hooks, a recipe `build-revision` overridden locally for the development
environment, nested queue `[limits]` tables, commented optional keys with
short docs hints, and comments for the protected fakeroot host-identity
boundary, pending-trust operator adoption and readiness fields. Login hooks run
once at helper startup before Slurm/prerequisite detection and for
`attach`/`shell`; managed `sbatch` and `srun` keys share the provisioning
helper allowlist (scalar values only, long option keys only; `ntasks` is the
only accepted task-count key and short `n` is rejected; no submission-only
or unlisted options) and a total `ntasks` must divide evenly by the node count;
`#SBATCH`/`#PBS`/`#BSUB` directives are rejected. Test-policy associations use
only the literal `@site-default` sentinel for site defaults (concrete names
never widen; sentinels skipped in draft candidate expansion); inspection
timeout/max-output, `pagination.max <= 500` and positive
`pagination.cursor-max-offset` (cursor-cap pages report `incomplete = true`/
`cursor_max_offset_exceeded`, drafts fail closed) are enforced at load; duration
text is bounded and memory parsing is exact rational; target `login` key,
`provision_command` on canonical Slurm targets, `exclusive` queue node-shape
mismatch, and state/deploy overlap with configured homes/environments or
deploy-dir with state (root `/` rejected) are rejected. Canonical layout
separation applies to all v2 container/bundle targets, including non-Slurm/
direct targets and dotted environments, not only Slurm. Unset `home_base`
derives the disjoint sibling `<storage-root>-homes` (policy fallback
`<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`,
direct shell fallback `<storage-root>-homes/<deployment_id>`), a storage root
`/` requires an explicit home base (the policy fallback rejects it without one),
resolved homes/`host_home` reject bidirectional overlap with
storage/environment/image/writable/state/deploy paths, runtime helpers validate
explicit `COMPUTEMCP_STATE_DIR`/effective state against homes/deploy/
environment/image/writable and reject state containing storage-root,
setup/add-target default `home_base` to `/scratch/USER/computemcp-homes`, and a
custom `bundle.deploy-dir` is validated at config load/bundle layout (bundle
resolution rechecks deploy layout fail-closed; the direct provision shell
helper checks only the default `<storage-root>/bundle` path).
Client-proposed draft associations stay provisional until an admin
confirms them (clients cannot self-confirm; export/installer blocked until
confirmed; legacy drafts fail `stale_draft`); installer shares `<config>.lock`,
preserves/checks config owner UID/GID and retains referenced fragments/backups
on failed rollback. Optional
Slurm helper wiring (`COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH`,
`COMPUTEMCP_SLURM_CONF`; the removed `COMPUTEMCP_SLURM_HELPER_PATH` alias is
rejected, and tools/site directories require existing real directories whose
final entry and every ancestor are root/helper-owned with no symlinks and no
group/world write bits, a root-owned sticky `/tmp` ancestor allowed but never
the final entry, with `O_NOFOLLOW` reopen/fstat recheck) is gateway process
environment only, not TOML. All shipped TOML examples set explicit target provisioning
(container/bundle or manual provision command); a non-Slurm native host needs
the explicit strict `native_access = true` opt-in and runs unsandboxed as the
non-root `container_user`. Site-dependent checks are fake-tested only.

**Workflow A targets (bundle):**

Use the relevant TOML file as a complete entry config (or copy its
`[targets.X]` block, matching nested tables and client access entry, into your
own config v2 file), then run `computeMCP-gatewayctl --config ... reload` (or
restart the daemon under systemd). No `docker run`, no `apptainer build`, no
manual deploy: the gateway deploys the canonical `computemcp-container` bundle
over the route connection and runs it.

## Gateway-generated vs. user-maintained vs. shipped files

| File type | Where | Ownership |
| --- | --- | --- |
| Gateway-generated (deployed over the route) | `<bundle.deploy-dir>/{computemcp-provision.sh, computemcp-container.sh, computemcp-job.sh, computemcp-relay.py, computemcp-mux.py, computemcp-sudo.sh, computemcp-slurm-ops.py, bundle-manifest.json, README.md}` on the remote | Gateway process (both flows re-use the same payload; re-deployed when content marker changes) |
| User-maintained gateway config | `~/.config/computeMCP-gateway/config.toml` (and `include`d per-system files) | Human operator |
| Shipped provisioning scripts (in this repo) | `examples/` (this directory), `scripts/ensure-container.sh` | Human operator (may be modified to match the site) |
| Optional custom recipes | anywhere on the remote; conventional `~/.config/computeMCP-gateway/*.sh` | Human operator |

None of the files in this directory contain tokens, private keys, or
library-specific site values. Placeholders are flagged `REPLACE_WITH_...`,
`USER`, or `<remote-host>`; substitute them before running.
