# Operations

How to run the `computeMCP-gateway`, manage its targets and clients on a daily
basis, enroll Terok tasks, and reach it from the agent side. Environment
variable and CLI-flag reference: [configuration.md](configuration.md). Dynamic
nodes, the provisioning bundle, and the `provision_command` contract:
[provisioning.md](provisioning.md).

## Running the gateway

The gateway reads its TOML configuration and token store, then serves its
authenticated HTTP API. It runs either in the foreground with an operator
console or headless as a service.

```bash
# interactive (operator console); uses the default config location
computeMCP-gateway

# headless (systemd)
computeMCP-gateway --no-console

# or point at an explicit file
computeMCP-gateway --config /path/to/config.toml
```

The console is enabled automatically on a TTY and disabled with `--no-console`
(or when standard input is not a TTY). Console commands: `targets`,
`status [target]`, `connect`, `refresh`, `reconnect`, `stop`, `open`,
`shared`, `sbatch`, `jobs [target]`, `job <job-id>`, `job-cancel <job-id>`,
`connect-all`, `stop-all`, `reload`, `clients`, `client <name>`,
`client-refresh|connect|stop <name> [target]`, `client-kill <name>`,
`sessions [target]`, `close-session <id>`, `enrollments`,
`approve [<request-id>]`, `deny <request-id>`, `quit`. `connect` accepts `--2fa`
for an interactive target; the token is prompted on the terminal with hidden
input, for example `connect --2fa myTargetHost`. `open` accepts `--2fa` too.
`refresh`, `shared`, and `sbatch` have no `--2fa` and normally reuse an
existing live connection. `refresh` may redial a reloaded target after a
route/config change or stale tunnel when the target needs no interactive
factor; an interactive target without an existing login still refuses and
needs `open --2fa`.

The console `approve` does not grant access directly; it prints two suggested
commands built from the pending request's target names: shorthand
`computeMCP-gatewayctl approve <request-id> --access-target hal,rosi` (or the
`'<target>'` placeholder when the request named none or `*`) and explicit
defaults repeating `--access-target TARGET=max-jobs=1` per target. The console
`enrollments` command prints the same suggestions for each pending request. Use
the operator CLI with an explicit access
tree (or edit the client access tree and reload) after reviewing the request.
A bare `computeMCP-gatewayctl approve <request-id>` without an access tree
fails locally with structured error output and exit 2 plus an example command
instead of posting an empty body; the gateway HTTP 400 remains authoritative.
The console supports `deny`.

Every configuration change, new target, or token rotation is applied with
`reload`: the full include graph is re-parsed and validated, the token file is
re-read, and unchanged connected targets keep their live tunnels. A malformed
file keeps the previous configuration active.

### The shipped systemd unit

[systemd/compute-mcp-gateway.service](../systemd/compute-mcp-gateway.service)
runs the gateway headless as a normal user (never root):

```ini
[Service]
Type=simple
ExecStart=%h/.local/bin/computeMCP-gateway --no-console
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=3
NoNewPrivileges=true
PrivateTmp=false
```

- `ExecStart` invokes the pipx shim directly, so the service needs no shell
  and no PATH. `--config` is omitted on purpose: the gateway defaults to
  `~/.config/computeMCP-gateway/config.toml` (and its sibling `tokens.toml`).
- `ExecReload` sends `SIGHUP`; the daemon re-parses the configuration and token
  file without dropping live tunnels. A malformed file is logged and the
  previous configuration is kept.
- `NoNewPrivileges` prevents privilege gains through execution; it does not
  replace running the service as a non-root user.
- `PrivateTmp=false` preserves host file ownership as seen by SSH. In a user
  service, enabling it implicitly enables a user namespace which can make
  root-owned SSH configuration files appear owned by an unmapped UID.
  `ssh -G` then rejects them with `Bad owner or permissions`. This choice
  forgoes private `/tmp` and `/var/tmp` directories and their cleanup on stop;
  normal filesystem permissions still apply. See
  [systemd's namespace behavior](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#PrivateTmp=).

For an already installed unit, use
`systemctl --user edit compute-mcp-gateway.service` and add:

```ini
[Service]
PrivateTmp=false
```

Then run `systemctl --user daemon-reload` and
`systemctl --user restart compute-mcp-gateway.service` (interrupts connections).
A gateway configuration reload does not apply unit changes. Do not change the
ownership or permissions of system SSH configuration files to work around this.

Optional managed Slurm helper wiring is read from the gateway process
environment, not TOML: `COMPUTEMCP_SLURM_TOOLS_DIR`, `COMPUTEMCP_SLURM_PATH`
and `COMPUTEMCP_SLURM_CONF` for direct helper and mux launches (the removed
`COMPUTEMCP_SLURM_HELPER_PATH` alias is rejected fail-closed). The helper
composes scheduler `PATH` (tools directory,
site directories, `/usr/local/bin:/usr/bin:/bin`), derives `HOME` from the
account database, maps `COMPUTEMCP_SLURM_CONF` to child `SLURM_CONF`, and keeps
inherited `SLURM_*` stripped. Tools and every site directory must be absolute
existing real directories whose final entry and every ancestor are owned by the
helper account or root with no symlinks and no group/world write bits (a
root-owned sticky ancestor such as `/tmp` is allowed; the final entry never is;
lstat plus `O_NOFOLLOW|O_DIRECTORY` reopening walk and fstat recheck); invalid
or unsafe paths fail closed (`tool_path_invalid`
/ unavailable). Under systemd set these in the unit environment
or an `EnvironmentFile`; see
[configuration.md section 17](configuration.md#17-environment-variables).

### SSH agents under systemd

The shipped user service is agent-neutral: it neither starts an SSH agent nor
requires GCR. Enable agent authentication explicitly in the target configuration
(`agent_path = "SSH_AUTH_SOCK"` or an explicit socket path). Existing targets
without `agent_path` keep their previous behavior.

User services inherit the **user manager's** environment, not the shell that
runs `systemctl`. They do not source `.bashrc` or `.profile`; `PassEnvironment=`
is unnecessary for a user service. Check whether the desktop already supplies:

```bash
systemctl --user show-environment | grep '^SSH_AUTH_SOCK='
```

Choose one socket configuration pattern:

- **Inherited:** if the manager already has the correct socket, no override is
  needed. For a one-session setup, run `systemctl --user import-environment
  SSH_AUTH_SOCK` from a shell with a working agent, then restart the gateway.
  This is not persistent configuration; import only this variable, not the
  whole shell environment. An explicit service override takes precedence.
- **Service-specific:** use `systemctl --user edit compute-mcp-gateway.service`
  to set `Environment=SSH_AUTH_SOCK=...` in `[Service]`. Prefer a stable socket
  path. Alternatively, set an explicit `agent_path` in the target configuration.
- **User-wide:** define `SSH_AUTH_SOCK` in
  `~/.config/environment.d/60-ssh-agent.conf` if all user services should use
  that agent. Unlike `Environment=` in a unit, this file supports variable
  expansion, e.g. `SSH_AUTH_SOCK=${XDG_RUNTIME_DIR}/gcr/ssh`. Run
  `systemctl --user daemon-reload` and restart affected services after changes.

#### Example: GCR

For an installation providing `gcr-ssh-agent.socket`, use this optional
service drop-in (other agents need their own socket paths/unit names):

```ini
[Unit]
Wants=gcr-ssh-agent.socket
After=gcr-ssh-agent.socket

[Service]
Environment=SSH_AUTH_SOCK=%t/gcr/ssh
```

`%t` is the user's runtime directory. Apply and start the installed unit:

```bash
systemctl --user daemon-reload
systemctl --user enable --now compute-mcp-gateway.service
# If it was already running, apply the new environment:
systemctl --user restart compute-mcp-gateway.service
journalctl --user -u compute-mcp-gateway.service -n 50 --no-pager
```

Stop a manually running gateway first to avoid a port conflict. Use
`computeMCP-gatewayctl` for approvals when the service runs headless.

Socket availability is not key readiness: a locked keyring, hardware token or
confirmation-required key may need operator interaction. Starting the gateway
before login (for example with user lingering) does not unlock those keys.
Do not launch an agent inside the gateway, scan for arbitrary sockets, or load
private keys automatically as a workaround.

#### Agent diagnostics

| Error | Check |
| --- | --- |
| Resolves to no socket | Set the gateway's environment or an explicit `agent_path`. |
| Socket does not exist | Check the path and start the intended agent/socket unit. |
| No agent is listening | The socket may be stale; check the agent service. |
| Cannot access the socket | Run as the intended user; inspect permissions, not world-writable fixes. |
| Agent did not respond | Check agent responsiveness; this is not a target network timeout. |
| No identities | Load/unlock the required key in that agent. |
| No matching identity | Check `IdentityFile`/`IdentitiesOnly` or `client_public_key` against loaded keys. |
| No public key identity matching `client_key_sha256` | Compare the fingerprint with `ssh-add -l` for this socket. |
| Accepted the login without an agent key | The login host must accept a public key of this agent; a password or code alone is refused. |

Inspect the **same socket the gateway uses** with
`SSH_AUTH_SOCK=/path/to/agent.sock ssh-add -l`. Route `IdentityAgent` settings can
override the target socket, except on an
[agent-only target](configuration.md#agent-only-targets). A listed key can still
refuse signing or be rejected by the server; these diagnostics do not claim every
authentication failure is an empty agent. Agent forwarding remains disabled in opt-in agent mode.

References: [systemd service environments](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#Environment),
[environment.d](https://www.freedesktop.org/software/systemd/man/latest/environment.d.html),
[manager environment commands](https://www.freedesktop.org/software/systemd/man/latest/systemctl.html#Environment%20Commands).

### Terok vault signer

If the gateway runs under the same account as Terok, its SSH keys can stay in the
Terok vault. `computeMCP-vault-signer` reads the gateway configuration and starts
one `terok ssh serve` process, which provides these SSH-agent sockets in
`$XDG_RUNTIME_DIR/computeMCP-vault`. This needs terok-sandbox 0.7.2a1 or later:

| Socket | Keys |
| --- | --- |
| `<target>.sock` | Vault scope `@computeMCP.<target>`; if it has no keys, `@computeMCP` |
| `.default.sock` | Vault scope `@computeMCP` |

Environments (`<target>.<environment>`) use the login and the socket of their base
target. Do not mount these sockets into a container.

1. Assign vault keys to the scopes:

   ```bash
   terok ssh list
   terok ssh link '@computeMCP' --key-id 42
   terok ssh link '@computeMCP.builder' --key-id 57   # optional, replaces the default keys
   ```

2. Authorize the public key on the login host and set the socket in the target.
   An [agent-only target](configuration.md#agent-only-targets) needs no key file:

   ```toml
   [targets.builder]
   ssh_targets = ["builder"]  # SSH config alias; declare User/Port in its Host block
   agent_path = "/run/user/1000/computeMCP-vault/builder.sock"
   ```

3. Install the signer unit and the gateway drop-in from the repository root:

   ```bash
   install -Dm644 -t ~/.config/systemd/user systemd/compute-mcp-vault-signer.service
   install -Dm644 -t ~/.config/systemd/user/compute-mcp-gateway.service.d \
     systemd/compute-mcp-gateway.service.d/vault.conf
   systemctl --user daemon-reload
   systemctl --user restart compute-mcp-gateway.service
   ```

The unit expects `computeMCP-vault-signer` and `terok` in `~/.local/bin`. If the
gateway has `--config` or `--token-file`, give the signer the same options in a
unit override.

- The gateway starts after all sockets are ready. The signer stops and restarts
  with the gateway. The drop-in limits the gateway shutdown to five seconds.
- After you add or remove a target, **restart** the gateway: a `reload` does not
  change the sockets.
- If the vault is locked, unlock it with Terok and restart the gateway. Stop the
  gateway before you change the vault passphrase.
- Removing a key from a scope does not close connections that already use it.
  Restart the gateway to close them.

### Reloading

Two equivalent triggers re-read the full graph (config, tokens, `systems/`):

```bash
# re-read config.toml + tokens.toml on the running gateway
computeMCP-gatewayctl reload

# under systemd, equivalent and cleaner:
systemctl --user reload compute-mcp-gateway.service     # sends SIGHUP
```

A reload replaces the policy snapshot atomically for new work. Per-target
connection changes (route/transport/user/credentials/pin/connect_mode/
job_transport and related connection fields) advance the per-target generation,
close the old route, job connections, SFTP state, PTY sessions and forwards,
mark the target disconnected/needs_refresh, and the next request redials with
the reloaded config; unchanged targets preserve live routes and PTYs, removed
targets close their resources, and an in-flight container dial racing a reload
cannot cache the old config. Removing a client grant or client closes open PTY
sessions for the affected principal at reload; token-only rotation keeps
existing sessions. Sessions/PTYs of revoked or access-changed clients are
detached and marked closed synchronously before any teardown await, and every
PTY/session operation resolves the live client and config snapshot and
revalidates current target existence and the client's current target and queue
grants; job-bound operations also re-check current job ownership and
target/queue authorization. Revocation increments a per-client revocation epoch
captured when an operation starts: revoking target access or the client
invalidates an in-flight session creation even if the same grant or client is
restored before the backend await resumes. Creation runs the job check first
and the live recheck last, with no await gap before synchronous publication, so
a revoked or removed client publishes no PTY or channel and the created process
and connection are terminated/closed; session listing filters sessions whose
target or job is no longer visible. A pending
dispatch rechecks the current snapshot revision, plan/record identity and
frozen preset binding digests after capability awaits and with no await gap
immediately before transport submit; a reload that changes policy aborts the
unsent intent and releases it once instead of redirecting or resubmitting it.
Already-submitted jobs keep their stored identity and survive reload; lowering
limits blocks new work only. Structured `slurm_audit` records are written to
the gateway logger (with `correlation_id`/`duration_ms`/resource vector and no
secret/script/raw output); the gateway keeps no audit archive, so retention is
controlled by the operator's logging configuration.

## Operator workflow

The typical day-to-day sequence on the host:

```bash
# 1. Add a system (wizard; no running gateway needed).
computeMCP-gatewayctl --add-target
# Same action spelled as a subcommand:
computeMCP-gatewayctl target-add
# Inspection-only target (route + helper bundle + stubs + slurm.inspect; no
# container/image/runnable queue/job grant):
computeMCP-gatewayctl --add-target --minimal
computeMCP-gatewayctl target-add --minimal

# 2. Make a running gateway pick up new/changed files (config, tokens, systems/).
computeMCP-gatewayctl reload

# 3. Connect a target and watch its state.
computeMCP-gatewayctl target-connect myTargetHost
computeMCP-gatewayctl status

# 4. Preview an allocation change before committing it to a live target
#    (legacy/non-managed targets; managed config v2 Slurm targets reject --set
#    with exit 2, including with --dry-run).
computeMCP-gatewayctl target-connect myTargetHost --set gpus-per-node=2 --dry-run

# 5. Re-apply corrected settings to an already-connected target (legacy/
#    non-managed targets; releases the old allocation via close_command, then
#    provisions a new one).
computeMCP-gatewayctl target-refresh myTargetHost --set gpus-per-node=2

# 6. Stop a target, releasing its allocation (runs close_command on the remote).
computeMCP-gatewayctl target-stop myTargetHost

# 7. Manage enrollment from inside a Terok task: the task runs the handshake,
#    you approve or deny the request on the host with an explicit access tree.
computeMCP-gatewayctl enrollments
computeMCP-gatewayctl approve <request-id> --access-json \
  '{"myTargetHost":{"max-jobs":1,"queues":{"gpu":{"environments":["development"],"max-jobs":1}}}}'
computeMCP-gatewayctl deny <request-id>
```

`--add-target` and `target-add` write one `systems/<name>.toml` file and append
its include entry to the main config; neither appends a target block to the
entry file. They use an existing resource pool or, when the config has no
resource pool table (minimal: when no pool exists), synthesize and append a
default `[resource_pools.<name>]` block to the entry config. `--minimal` is
accepted only with `--add-target` or `target-add`; it creates an
inspection-only target (route, explicit bundle deploy-dir, active
`slurm.inspect`, stub queues) with no container/image, runnable queue,
environment, node/allocation/stage policy, provision-env or client grant, and
prints an explicit grant snippet plus the inspection/draft workflow. Its
discovery scope covers only configured visible stub partitions, so name each
partition as a stub (`ALIAS=PARTITION` or `PARTITION`); wildcard/unscoped
discovery is not implemented. The full wizard's pre-provision prompt expects
one answer line with comma-separated commands
(`source /etc/profile.d/lmod.sh, module load apptainer/1.5.0`). Press Enter
only after the full list; do not press Enter between commands. A `;`-separated single line
stays one shell entry and noninteractive answers also accept a JSON array of
strings; the wizard reports the stored line count. It then re-validates the whole include graph and rolls back the entry
file and removes the new target file on failure. It needs no gateway and no
token. `reload` is what a running gateway then needs to see the new file.
`--bootstrap` and `--add-target` accept only config v2 (gateway
`--config-version` accepts only 2), support deterministic JSON/TOML answers via
`COMPUTEMCP_SETUP_ANSWERS`, exit 2 on malformed answer files/values or an
aborted wizard, and bootstrap prints the shorthand `--access-target` approval
command (complex trees use `--access-json`). Configuration writers (append client/include/token helpers, enrollment
approval/deny, pin updates, draft installer apply and the setup/add-target
writers) share the persistent sidecar `<config>.lock` (token files use
`<token>.lock`); failed writes restore bytes and keep the lock file so flock
coordination persists. Setup/add-target lock acquisition is timeout-bounded
(default 10 s; `COMPUTEMCP_LOCK_WAIT_SECONDS` override) and fails closed before
writes on timeout/error; bootstrap holds the entry config lock across the
transaction, then acquires token/operator-token locks and target include locks
(canonical path order, reentrant per thread), while add-target holds the entry
config lock then the target include lock; invalid/negative/non-finite timeout
values are rejected. `computeMCP-gateway --generate-tokens` validates the
full v2 config/include graph with placeholder tokens before minting and writes
the hash file atomically under `<token>.lock`, creating it with mode 0600 and
preserving the mode of an existing file.

The interactive console of a running `computeMCP-gateway` offers the same verbs
without a separate CLI call.

## Operator-approved data directories

Research-directory access is a separate operator approval flow from target,
queue and environment grants. A handle (`data_...`) is a selection token, not
authorization, and data grants never grant queue, target or environment
access. Requests, resources, grants and activation evidence persist under
`<state-root>/data/` (`requests/`, `resources/`, `grants/`,
`identities.json`, `activation/`, `tx/`, `.lock`, `.cursor_key`) using strict
versioned schemas, exclusive file locking, atomic replacement and a
recoverable approval transaction journal. Corrupt identities, transaction
journal, activation files, cursor key and directly-addressed
request/resource/grant records fail closed with `state_corrupt` (503); corrupt
individual request/resource/grant files are excluded from list/scan results
and never grant access, and scan-based job/handle selection returns
`data_not_found`; client identity generations revoke grants on client removal
so recreating a client name does not resurrect old grants, while token
rotation keeps them.

States and entities:

- Requests (`dreq_<opaque>`): `pending`, `approved`, `denied`, `cancelled`.
  Requests are immutable except for decision state; to change a request,
  cancel it and create another. An approved request remains approved history
  after its linked grant is revoked; inspect its grant state separately.
  Public request/grant views include current linked grant state; non-admin
  projections show permitted selectors/aliases and hide physical target
  internals, while admin views may include `physical_target`. Identical
  repeat approvals/denies are idempotent; differing decisions and
  concurrent approve/deny/cancel have one winner (`request_state_conflict`).
  Cancelling an approved request returns a conflict instructing you to revoke
  the linked grant.
- Resources (`data_<opaque>`): immutable `(target, native_path, mount_path)`
  reference with revision and optional source metadata (`verified_on_route`,
  `verified_at`, uid/gid/mode when observed). Approvals for the same physical
  directory and destination reuse the resource handle internally across
  clients/grant IDs without exposing other clients' grants. Moving a
  source/destination requires an explicit new approval/grant revision.
  Resource listings and resolve probe the granted source on the live route and
  report availability `unchecked`, `verified_on_route`, `missing` or `stale`
  (missing/stale retain the last successful `verified_at` and include
  `availability_code`; successful auto-creation reports `auto_created` and
  `auto_created_at`). Resource listings/resolve use a bounded concurrent probe
  budget and do not rewrite durable verification metadata; same-request handle
  probes are deduplicated. Previews report `unchecked`; job `data_mounts` may
  report `verified_at_start` after activation. Availability is reported
  separately from grant state.
- Grants (`dgrant_<opaque>`): `active`/`revoked`, bound to client identity
  generation, access mode (`ro`/`rw`) and resource revision. Revocation is
  idempotent. V1 has no automatic expiry; responses carry
  `expires_at: null`. There is no hard-delete UI or bulk approval/revocation;
  terminal records remain for audit/retention.

Operator commands use `computeMCP-gatewayctl` over authenticated HTTP; there is
no privileged local-file bypass. All global flags (including `--client` to pick
the caller's credentials and `--json` for raw output) precede the subcommand.
Use `--for-client` to filter/list another client's data; it is distinct from
root `--client`. Admin/operator rights are required for approval, denial,
proactive grants, inspecting others and revoking others; a client may inspect
or cancel its own requests and relinquish its own grant.

```bash
# Global flags first; --client selects the caller's credentials.
computeMCP-gatewayctl --client operator --json data-requests

# Inspect one request before deciding.
computeMCP-gatewayctl data-request dreq_aaaaaaaaaaaaaaaa

# Inherit requested ro/rw. No extra mode flag is required.
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa

# Optional mutually exclusive overrides.
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --read-only
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --read-write

# Explicit relocation or corrected target-side source path.
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --mount-at /mounts/input
computeMCP-gatewayctl data-approve dreq_aaaaaaaaaaaaaaaa --path /project/plasma/input

# Remove a pending request, reject it, or remove approved access.
computeMCP-gatewayctl data-request-cancel dreq_aaaaaaaaaaaaaaaa --reason "No longer needed"
computeMCP-gatewayctl data-deny dreq_aaaaaaaaaaaaaaaa --reason "Use the project dataset"
computeMCP-gatewayctl data-revoke dgrant_aaaaaaaaaaaaaaaa --reason "Campaign finished"

# Proactively provide a directory without waiting for a request.
computeMCP-gatewayctl data-grant jupiter \
  --for-client picongpu-agent --path /project/plasma/input \
  --read-only --label picongpu-input

# History and active-access filters.
computeMCP-gatewayctl data-requests --status approved --target jupiter
computeMCP-gatewayctl data-requests --status all --for-client picongpu-agent
computeMCP-gatewayctl data-requests --status approved --approved-by operator
computeMCP-gatewayctl data-requests --status approved \
  --path-regex '^/project/plasma(/|$)' --client-regex '^picongpu-'
computeMCP-gatewayctl data-grants --target jupiter --for-client picongpu-agent
```

Request IDs match `dreq_[A-Za-z0-9_-]{16,64}` and grant IDs match
`dgrant_[A-Za-z0-9_-]{16,64}`; the MCP tools reject malformed IDs locally, and
the CLI rejects IDs containing characters outside `[A-Za-z0-9_-]` locally with
`invalid_request` (exit 2) and forwards length-malformed format-valid IDs to
the gateway (404 `data_not_found`).

Command rules:

- `data-requests` defaults to `pending`; `data-grants` defaults to `active`.
  Both accept `--status all`, `--target`, `--for-client` or `--client-regex`
  (mutually exclusive), `--path` or `--path-regex` (mutually exclusive),
  `--approved-by`, `--cursor` and `--limit` (default 50, range 1..200). `all`
  combines every state vocabulary value; `data-requests` accepts
  `pending`/`approved`/`denied`/`cancelled`/`all`, `data-grants` accepts
  `active`/`revoked`/`all`. Exact and regex filters combine with AND across
  fields; regex is anchored only when the expression includes anchors,
  case-sensitive and bounded (pattern <= 256 characters, <= 50000 scanned
  records); empty, oversized or uncompilable expressions are rejected locally
  with exit 2; bounded-pattern violations (nested
  quantifiers/backreferences/control characters) are rejected by the gateway
  as `invalid_regex` (HTTP 400, CLI exit 1). Request path filters match the
  requested or approved effective path and report `matched_field`
  (`requested`/`approved`); grant path filters use the effective source path.
  Pagination cursors are bound to principal/filters/sort.
- `data-request REQUEST_ID` shows the caller's request (or an admin view):
  requested versus effective path and mode, destination, decision and linked
  grant state. Unknown and foreign IDs return the same `data_not_found`.
- `data-approve REQUEST_ID` accepts optional mutually exclusive
  `--read-only`/`--read-write`, `--path`, `--mount-at`, `--label` and
  `--reason`. Omitting a mode inherits the request; overriding `ro` to `rw` is
  an explicit elevation displayed in output and audited. A source override
  without `--mount-at` defaults the destination to the corrected source path.
  Approval expects the source to be verified over an already-open authorized
  route (or returns `route_required`) and never acquires 2FA. When the approved
  source directory is missing, approval validates destination/mount selection
  and request state before calling `DATA_CREATE_SOURCE`, so deterministic
  approval rejection (for example protected `--mount-at` or label/identity/bind
  conflict) leaves the target filesystem unchanged; same-request decisions are
  serialized in the gateway. Only a path reported missing by `DATA_PROBE` is
  created; approval pre-validates the canonical parent-derived candidate
  against protected paths, creates that single-level directory on the target
  over the same route as the route account through typed `DATA_CREATE_SOURCE`,
  then re-probes and approves normally. The parent must already exist and be
  writable/searchable; an existing directory (including a symlink resolving to
  one) follows normal existing-source approval, an existing file or other
  non-directory returns `data_source_not_directory`, and a dangling symlink is
  never created (`data_source_missing`). `DATA_CREATE_SOURCE` itself refuses
  any existing target (file, directory or symlink) with `data_source_changed`;
  creation is `mkdir` mode `0755` masked by the route account umask with no
  recursive parents. This requires helper capability `data_source_create_v1`;
  older helpers fail closed
  with `data_capability_missing` or an unsupported capability error and require
  redeploy. Authorized pre-use recovery at job submission/startup and
  activation also creates a vanished single-level source only when the grant is
  `rw` and `data_source_create_v1` is supported, using the same parent,
  protected-path and capability checks and audited creation; missing `ro`
  sources or failed/unsupported creation deny activation and drive the managed
  job to a terminal failed state with a diagnostic and scheduler cleanup.
  Proactive `data-grant` and repeat-approval retries never create or repair
  missing sources, and approval never chmods or chowns sources.
- `data-grant TARGET` requires `--for-client`, `--path` and exactly one of
  `--read-only`/`--read-write` (no request exists to inherit), plus optional
  `--mount-at`, `--label`, `--reason`. `TARGET` is normally a physical target; an
  administrator may pass a configured preset alias, which resolves to its physical
  target, and the gateway enforces admin policy. Identical active grants return the same
  record; changing mode within the same destination is an audited grant
  revision that does not change mounts frozen into running jobs.
- `data-request-cancel`, `data-deny` and `data-revoke` take exact IDs, not
  regexes or bulk lists; `--reason` is optional. Mutation errors use the same
  structured JSON conventions and exit codes as enrollment.
- Pending request listings print a shell-quoted suggested
  `computeMCP-gatewayctl data-approve ID` command plus requested mode,
  requester, target and native path. Approval is a complete action, with no
  second confirmation prompt. Output never prints bearer tokens.

Revocation and release behavior:

- `data-revoke GRANT_ID` (admin or owner relinquishing) returns the grant plus
  `affected: {queued, in_flight, running}` job ID lists, a running-job
  `notice` and `closed_shared_sessions`. It blocks future
  submissions and pre-activation startup of queued jobs; queued jobs stay
  listed until their startup attempt fails/closes. Jobs whose one-use
  activation decision was already accepted are reported `in_flight`, and
  already-running private jobs are reported `running`; revocation cannot
  revoke an accepted activation instantaneously.
- Mount selections cannot be changed in a running container; request a new
  job/container with the intended authorization rather than stopping a running
  simulation to add a mount. Detach/reattach preserves frozen mounts and
  recreating a container is a new activation needing current authorization.
- Already-mounted private jobs retain their frozen mounts until they end or an
  operator explicitly cancels them. Revocation never deletes data, chmods
  sources, restarts containers, automatically remounts or cancels other
  users' work, and no automatic remount/restart is attempted. For shared jobs
  it denies new attaches/accesses for affected clients and closes their
  gateway-managed sessions, while honestly reporting that already-running
  processes may retain access until the shared container stops; full removal
  requires explicit operator cancellation of the shared job. Jobs accepted
  before upgrade have no data mounts; old helpers lack capability
  `data_mounts_v1` and reject nonempty mount plans. Headless artifact and
  log-paging retrieval rechecks current grants before and after the helper
  result and requires the recorded `data_plan_digest`; shared workspace
  retrieval also rechecks current shared-use before and after. Upgrade the
  gateway before deploying bundle revision 8 with `job_artifacts_v1`,
  `data_source_create_v1` and `test_only_placement_verify_v1`; an old gateway
  rejects the unknown `test_only_placement_verify_v1` manifest key fail-closed,
  while a new gateway reading an old deployed manifest rejects typed operations
  through the parser v8 and `inspect_kinds` contract mismatch and returns 409
  `unsupported_capability` for artifacts and paged logs, fails approval of a
  missing source closed with
  `data_capability_missing`/unsupported capability, and keeps legacy logs and
  existing-source approvals working.

Top-level target status
`data.{supported,request,mounts,job_kinds,max_handles,capability}` reports
target eligibility (multijob and policy-enabled) offline and is not
helper-negotiated; `capability` is always `"data_mounts_v1"` and does not
imply helper support. `slurm_capabilities.data.mounts` and
`slurm_capabilities.helper_protocol_capabilities.data_mounts_v1` are the
helper-gated values, and are what callers must gate data mounts on (on the
`/v1/targets/{target}/slurm-capabilities` payload,
`helper_protocol_capabilities` is at the top level).

Approval validates source and destination against protected roots and managed
homes: `/`, credential/control/state/bundle/image/writable/identity storage,
whole-home roots/ancestors containing the configured target host home
(`container.host_home`) and credential/control components are rejected, with
symbolic `$HOME`/`~` host homes resolved against the route account home
reported by `DATA_PROBE` or cached from the route-open HOME probe (cleared on
route invalidation; fail closed when unresolved), while
research subdirectories under a home are valid
when they do not expose protected credentials or contradict a read-write
home/workspace bind (`ro` over a `rw` bind is rejected). Protected container
destinations include `/computemcp`, `/computemcp/workspace`,
`/computemcp-identity`, `/computemcp-runtime`, `/proc`, `/sys`, `/dev`, `/etc`,
`/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`, `/lib32`, `/libx32`, `/run`, `/tmp`,
`/boot`, `/var`, `/opt`, `/root`, managed homes and workspace. Preview is
offline (no route/helper/filesystem probe) and shared preview exposes only the
caller's grant IDs. Private plan digests include grant identity/revision;
shared plan digests use client-independent mount facts plus frozen audience,
with per-client grants in `audience_grants` evidence; the helper validates the
plan digest and fails a nonempty data job closed when `data-plan.json` is
missing, malformed or mismatched. `DATA_PROBE` remains read-only and its
missing-directory records include `parent_canonical_path`, `parent_exists`,
`parent_is_directory` and `parent_writable` on the route; runtime activation
and startup probe the source fresh, auto-create a missing `rw` source when
authorized and supported, and otherwise fail closed with a terminal failed job
and diagnostic.

For job selection, `target-sbatch TARGET` and `target-shared TARGET` accept
repeatable `--data-handle HANDLE` (including with `--dry-run`). Handles are
normalized to sorted unique order, bounded to 32 per job, and omitted/empty
means no data mounts: there are no implicit mounts and no automatic mounting of
all grants. Never use `--set` or raw bind flags for mounts. Private
preview/submit on config v2 accepts preset aliases, shared does not. Headless
data mounts use the MCP/HTTP paths; no extra CLI headless mount flags are
invented. The target route must be open for approval source probes and for
submission; `computeMCP-slurm` remains read-only and rejects native submission.

### Quarantine of sandbox-local data destinations

Persistent writable Apptainer sandboxes atomically move pre-existing
sandbox-local data-destination content into
`<sandbox-parent>/data-mount-quarantine/q-<timestamp>-<owner>-<random>/` and
preserve it at `payload` with a `manifest.json` (destination, sandbox/job
identity, inode/dev metadata, removed tracking paths). The job log carries a
structured `data mount warning [destination_quarantined]` line naming the
quarantine directory and manifest. Nothing is copied or deleted, and quarantine
directories are never auto-removed: inspect the manifest to recover files,
then remove the `q-*` directory manually when retention is no longer needed
and account for disk usage under the client sandbox parent. Interrupted
transactions (including manifest-less empty/temp-only crash windows and
preserved entries from an older recreated sandbox inode) are reconciled on the
next prepare; ambiguous or tampered quarantine state, symlinks, special files
and live owners fail closed without touching content. Before ready/endpoint or headless execution, every data
destination must verify as an active bind mount with matching access mode and
host source device/inode; failures stop the container before user code runs.

## Environments

The environments of a target (see
[Configuration](configuration.md#several-environments-targetsnameenvironmentsenv))
have separate containers but use one SSH login:

- The first one to connect logs in. The others join without a second factor,
  including environments used by other clients whose ACL grants them. The
  factor protects the target's login; for a separate factor boundary, configure
  a separate target, not an environment.
- `target-stop gpu-host.project-a` stops that container only. The login closes
  with the last environment; `gpu-host` is the default one and not special.
- After a lost connection the gateway logs in once and reconnects every
  environment that was connected. If the login needs a second factor, it does so
  as soon as `target-connect --2fa` renewed it for one of them.
- The gateway checks the containers every 30 seconds. One that stopped is started
  again. If it does not answer for five minutes, it is stopped, its login share is
  released, and `last_error` tells why.
- With `idle_stop`, an unused environment container is stopped as well. Files
  are kept, and the next command starts it again. A target-level `idle_stop` is
  inherited by environments only; the declaring target's default container is
  not idle-stopped.
- A container-only reload of the declaring target updates inherited environment
  settings. A never-connected or stopped environment is not marked
  `needs_refresh` and is not auto-provisioned; a connected environment keeps
  its route and reconciles cached container state without arming an automatic
  restart. Explicit stop and `idle_stop` clear `needs_refresh` and recovery
  state, so the environment stays stopped across reloads and recovery scans
  until an explicit connect/refresh or command starts it again.

The crash-recovery and idle-stop rules apply to environment containers of such
a target only. A target without environments, and the declaring target's own
default container, keep running until stopped.

On a Slurm target the environments also share the route connection and, in
mux mode, the single mux channel; with direct job transport each job has its
own direct-tcpip forward on that route. Each environment has its own sandbox,
shared job and explicit v2 access-tree entry. `target-refresh` normally reuses
the live route and reattaches ready jobs; a reload route/config change or stale
tunnel may redial a target that needs no interactive factor, while an absent
route otherwise (or one that needs an interactive factor) requires `target-open`
(with `--2fa` when required).

A login host that limits `MaxSessions` must allow one session per environment
that is being provisioned at the same time. If a connected target gets its first
environment through a reload, that environment logs in itself; both share one
login after the target was reconnected.

## Native host targets (opt-in)

A non-Slurm target can run without a container only with the explicit strict
boolean `native_access = true` (default `false`). A bare target with no
`[targets.X.container]`, no `[targets.X.bundle]` and an empty
`provision_command` fails configuration load until `native_access = true` is
set or a container/bundle/provision command is added. `native_access = true`
rejects any simultaneous container, bundle or provision command and every
Slurm target; managed Slurm requires a container/image. `container_user` must
name the non-root host account, and the endpoint dial uses key-only auth plus
host-key pinning. With no provisioner the tunnel forwards statically to
`remote_host:remote_port` (use the host sshd port, usually 22). Exec, PTY and
file operations run with the unsandboxed privileges of that host account; the
gateway logs a warning on connect. See
[configuration.md](configuration.md#native-host-access-opt-in).

## Multi-job Slurm workflow

A target that has both `[targets.X.slurm]` and `[targets.X.bundle]` uses the
durable multi-job path. The target's route and its jobs are separate: opening
the route never submits a job and never starts a container.

```bash
# 1. Open or reuse the login route. This authenticates once, starts nothing,
#    and reconciles surviving jobs. Auto-connect does the same at startup.
computeMCP-gatewayctl target-open frontier --2fa

# 2. Use the target-wide shared job. A config v2 target requires the pinned
#    shared-queue default environment, shared-use plus named environment grant,
#    and shared-create plus positive target/queue allowances for creation.
computeMCP-gatewayctl target-shared frontier

# 3. Submit one private job owned by the calling client. This returns as soon
#    as Slurm accepts the submission, often with state "pending".
computeMCP-gatewayctl target-sbatch frontier \
  --root-mode clean --clean-home /benchmarks/run-42 \
  --set gpus-per-node=1

# 4. Inspect, wait for, or cancel jobs.
computeMCP-gatewayctl job-list --target frontier
computeMCP-gatewayctl job-status job-<id>
computeMCP-gatewayctl job-wait job-<id> --timeout 3600
computeMCP-gatewayctl job-stop job-<id>
```

On a multi-job Slurm target, `target-connect frontier` is route-only like
`target-open`: it opens or recovers the login route and reconciles jobs, never
creates or starts the shared job, and never returns the shared-job `pending`
state. The response reports `state` and `route_state` for the route. Run
`target-shared` explicitly to create the shared job; `target-shared` and
`target-sbatch` can return `pending`, and container SSH is not promised until
the job is ready. On a non-Slurm Docker target `target-connect` keeps its old
ready-container behavior.

Managed bundle stages report `pending`, `starting`, `ready` and `terminal`;
scheduler observation failures surface as unavailable codes and are never
treated as terminal. Requeue, signal, stage, reservation-hold, suspend,
canceling, power-up, `SPECIAL_EXIT` and unknown native states stay
non-terminal; the gateway and helper share this state vocabulary. When
`sbatch --parsable` returns a federation cluster, the durable record stores the
observed cluster; known-ID observe/cancel and accounting carry
`--clusters=<cluster>` when configured or observed, while discovery and
partition queries stay unscoped.

A `--dry-run` on `target-open`, `target-shared`, `target-sbatch`,
`target-connect`, or `target-refresh` renders the allocation and exits. It does
not authenticate, dial, reserve a slot, start a shared job, or submit.

The CLI prints a stable block. The gateway preview returns the job-selection
fields as well as the plan:

```
settings:
  root_mode: clean
  home: benchmarks/run-42
  shared_reuse: false
  settings_conflict: false
  quota_available: true
planned:
  mode: gpu-proportional
  nodes: 1
  ...
args:
  sbatch: ["--nodes=1", "--gres=gpu:1"]
  srun: []
COMPUTEMCP_SBATCH_ARGS:
...
```

- `root_mode` is the effective request or target-level mode, and `fakeroot`
  when neither is set.
- `home` is the resolved private home path from the request or target config,
  or `-` when neither is set. The JSON body also carries it as `clean_home`.
- `shared_reuse` is the active shared `job_id`, or `false` when no shared job
  exists or the active managed shared job's frozen deployment identity does not
  match the requested plan.
- `settings_conflict` is `true` when the requested settings differ from the
  active shared job, including a rotated host pin, `home_base` or
  `container.storage-root` for managed targets.
- `quota_available` is `true` when the caller has a free private slot, `false`
  when the limit is reached or set to `0`, and `-` for a target without
  private jobs. On an incomplete/corrupt store, preview and target status
  return HTTP 200 with an unavailable `state_corrupt` block; preview returns
  `quota_available: false` (and managed preview an unavailable
  `quota_remaining` block), while target status carries only the unavailable
  `usage` block and omits `quota_available` and `quota_remaining`. Admission
  maps the same state to HTTP 503. Non-JSON preview prints
  `quota_remaining: unavailable code=<code>; admission blocked (fail closed until state is reconciled)`. Non-JSON
  `status` prints `usage (<target>):` followed by `unavailable: true code=<code>`
  for an unavailable usage report, and omits the usage header when there are no
  lines.

`target-shared --dry-run` and `target-sbatch --dry-run` forward their
`--root-mode` and `--clean-home` values into the preview body through
`_preview_body`, so the preview shows the requested values. The submit
`--request-id` is omitted from a preview.

### State root

A multi-job target needs a durable state root. The gateway resolves it from
`--state-dir`, then `COMPUTEMCP_STATE_DIR`, then `<config-dir>/state`. There is
no temporary fallback; without one of the three, startup fails with
`no durable job state root`.

```bash
computeMCP-gateway --state-dir /scratch/agent/computemcp/state
# or
export COMPUTEMCP_STATE_DIR=/scratch/agent/computemcp/state
```

The state root is local to the gateway; the cluster does not need to see it.
The login-node job transport (a direct-tcpip forward per job, or the mux
helper's explicit `kind: "relay"` `OPEN` frame carrying the job id and loopback
endpoint in mux mode) gets each job's relay endpoint from the job record, and
the bundle keeps each job's cluster-side files under
`<storage-root>/<target>/state/jobs/<job_id>/`. Headless artifact and log
retrieval reads those cluster-side logs, protected settings, `result.json` and
persisted `data-plan.json` plus the recorded workspace/data paths through the
same route, with no gateway copy or snapshot. Missing cluster state for an owned
terminal record returns `job_expired`; workspace and data outputs are never
deleted by retrieval, and sites own cleanup of cluster job state, workspaces
and data directories. The runtime shell helpers
validate an explicit `COMPUTEMCP_STATE_DIR` and the effective state directory
against homes, `home_base`, `host_home`, deploy, environment, image and
writable paths and reject a state directory containing the storage root. A
gateway on a workstation therefore reaches a cluster it shares no file system
with.

Jobs submitted by a gateway before this layout keep their cluster-side files
under the gateway's state root until they end, so upgrade such a gateway with
its state root still where the cluster sees it.

Durable store locks are written to a temporary file, fsynced and published
atomically under a persistent flock guard: the atomic link refuses to replace a
live lock, and filesystems without hard links fall back to a guard-held absence
check plus atomic rename so another process never observes an empty or partial
lock. The same guard serializes acquire, renew, release and stale cleanup;
renew verifies the token and inode and refuses lost ownership, and release
unlinks only the observed inode and token. Lock inspection distinguishes a
missing lock from a corrupt or unreadable one: only a genuinely absent lock is
treated as unlocked, while a corrupt/unreadable/non-object or non-finite-lease
lock is recovered as stale. A same-host live pid with matching start ticks
remains authoritative after its wall-clock lease expires; only a dead or
recycled pid, another boot or an expired remote lease is stale. The guard file
persists next to the lock and requires filesystem flock support.

### Quotas

Private jobs are governed by the client v2 access tree:
`clients.<id>.access.<target>.max-jobs` defaults to 1 and `0` disables private
submissions for that target; queue `max-jobs` inherits the target cap and the
effective cap is `min(queue, target)`. The shared job, exec, PTY and file
operations consume no private slot. The slot is reserved before `sbatch` and
released only after a definitive submission failure or a scheduler-confirmed
terminal state. A disconnected client or a lost route does not free a slot.

Lowering a limit on reload keeps existing jobs and blocks new submissions until
usage permits. Private target, queue, environment and preset alias slot counters
apply only to private jobs; a full private slot set never blocks shared
creation, which remains gated by the shared-use/shared-create grants, positive
allowances and the pool/partition/client resource charge. Preset slot usage
counts schema 4, 5, 6 and 7 records whose stored physical target matches the planned
target, so a retargeted alias keeps old-target jobs on the old physical target
and schema-3 records do not consume alias slots. Preview quota fails closed on
an active-but-uncharged record (`state_inconsistent`) or a pool member record
with a mismatched `pool_id` (pool unavailable), mirroring admission.
Client `resource_limits.<pool>` values at or below the pool maximum are
accepted even when above a partition cap; the effective limit is
`min(pool maximum, partition cap, client limit)`. Set access and pool limits at
enrollment approval with the explicit access tree, for example:

```bash
computeMCP-gatewayctl approve <request-id> \
  --access-json '{"frontier":{"max-jobs":2,"queues":{"gpu":{"environments":["development"],"max-jobs":2}}}}' \
  --resource-limit frontier-pool:max-active-jobs=2
```

### Second factor

A `target-open` or `target-connect` against an `interactive_auth` target needs
`--2fa`. The factor is used once for a fresh login, never persisted or logged,
and never replayed. A dry-run never prompts. `target-refresh`, `target-shared`,
and `target-sbatch` have no `--2fa`: they reuse an existing live connection
without a factor. `target-refresh` may redial a reloaded target after a
route/config change or stale tunnel when the target needs no interactive factor;
when it needs an interactive factor, refresh still refuses and requires
`target-open --2fa`. `target-shared` and `target-sbatch` never open a new login.

Opening the connection and running a job command are separate operations. Run
`target-open <t>` (with `--2fa` when required) first; on a multi-job Slurm
target `target-connect` is route-only like `target-open` and keeps its `--2fa`
for the route login. Direct target connect keeps its `--2fa` as well.

`--2fa` is interactive authentication of the SSH route login itself: the
factor is a password or keyboard-interactive OTP, or the passphrase of an
encrypted route key when that is the route's interactive credential. The route
connector submits it only to the route login; there is no separate
listener-side or per-channel 2FA protocol. Provisioning and the local loopback
listener/direct-tcpip forward are created only after route authentication
succeeds. Failed, missing, expired or replayed authentication, an extra prompt,
or a wrong key passphrase opens no listener, forward or channel and runs no
provisioning. Mux and helper channels likewise start only after route
authentication; container hops stay key-only, and sibling environments reuse an
already authenticated shared login without a second factor. Real in-process
SSH-server tests cover positive password and keyboard-interactive OTP, wrong
password/OTP, expired OTP, multi-prompt rejection, bad key passphrase, missing
factor, single-use replay/failover, mux/helper failure, and no listener/channel
opening.

### Submission uncertainty and reconciliation

The typed helper derives the non-secret job-name token from the managed job
identity and passes the canonical `--job-name=computemcp-<20hex>`; the shell
helper also persists `state/job_name_token` before `sbatch`. If the acknowledgement is lost, the job becomes
`submission_unknown` and keeps its quota slot. The gateway never resubmits it
automatically. On an unexpected-cluster `sbatch` acknowledgment the helper
preserves the parsed scheduler id and returned cluster, attempts a bounded
cluster-scoped `scancel`, writes no cluster-side `jobid`/`cluster` state files,
and returns `inconclusive` `cluster_mismatch` with `cancel_unproven = true`.
The gateway retries a bounded CANCEL scoped to the returned cluster and rejects
with 409 `cluster_mismatch`/uncharges only for a transport status `ok` with an
explicit authoritative proof record (`cancel_unproven = false` plus proof
fields such as `cancel_status`/`cancel_code` in the allowed set or
`cancel_requested = true`, matching the scheduler id, with no failure marker).
Generic `status = ok`/`code = cancel_requested`, `cancel_requested = true`
without explicit `cancel_unproven = false`, and retry-only responses are
unproven and keep a charged uncertain record with the scheduler id and cluster
(`uncertainty_code = cluster_mismatch`) until reconciliation or operator
action.

`target-open` runs reconciliation. A record with a persisted scheduler id is
queried by exact managed record identity and verified binding evidence
(cluster when known, plain decimal id, partition, exact canonical
`computemcp-<20hex>` job-name token and authenticated site user; comments are
ignored); uncertainty retains the charge. A record without an id uses the
typed helper's user-scoped recovery path: a fixed squeue binding query and,
when needed, a bounded `sacct` binding query over the configured
`accounting-lookback-seconds` window (default 86400 s; range 1..2592000 s)
matching the exact canonical job-name token and ignoring unrelated valid
array/step rows. A unique match moves the record to `pending` and keeps
the slot; zero/multiple/ambiguous/mismatched evidence keeps it uncertain.
The non-secret job-name token appears as the scheduler JobName; internal
correlation state is never returned in public results or logs. Managed
known-ID observe/cancel requires deployed manifest capability
`job_name_binding_v1`; an old deployed manifest fails closed with
`unsupported_capability` and no numeric cancel fallback. The background job
monitor also schedules lone managed records without a scheduler id while
submission is uncertain, wakes on `SubmissionUncertain`, polls transitional
states fast and running jobs at the steady interval (defaults 30 s and 120 s),
and does not release on its own.

Durable dispatch persists a dispatch lease (host, boot id, pid, start ticks,
deadline and unique `dispatch_owner`) before scheduler I/O while quota/shared
locks are released; all acknowledgement, rejection, uncertainty, terminal,
abort and unwinding paths clear it, and an unwind clear is fenced to the
owning `dispatch_owner`. While the lease is live, reconciliation skips no-id
transitions and retains the charge, and `job-release` refuses an in-flight
submission with a conflict (HTTP 409). A same-host live pid with matching start
ticks stays authoritative after the lease deadline expires; a dead or recycled
process, another boot or an expired remote lease reopens crash recovery.
Legacy `submitting` submissions written before leases existed (no
`dispatch_lease` key) retain a bounded crash-recovery grace of 300 s
(`DISPATCH_LEASE_SECONDS`) after a numeric `authorized_at`; without a numeric
`authorized_at` they stay in flight until resolved explicitly, while an explicit
`dispatch_lease: null` is a cleared gate. If
dispatch authorization fails after writing the submitting marker but before the
record save, the lease is cleared and the record is quarantined as charged
`submission_unknown` with `uncertainty_code = authorization_failed`, so
reconciliation or operator release is not blocked until process death.
Reconciliation reloads record and submission under the record guard after
aborting an unsent intent and rechecks in-flight markers inside the CAS
mutation, so a stale snapshot cannot erase a concurrent authorization's live
lease.

A late acknowledgement for a released or absent terminal record never drops an
accepted scheduler id. The record is quarantined and reopened as
`submission_unknown` with its scheduler id, `uncertainty_code =
accepted_after_terminal`, the charge retained and late scheduler/submission/
terminal evidence stored; reconciliation owns it, terminalizes once and
releases once. A duplicate acknowledgement for an already persisted terminal
id is idempotent. A different scheduler id accepted for a terminal record
reopens it as charged `submission_unknown` with `uncertainty_code =
scheduler_id_conflict`; the old terminal evidence is preserved as superseded in
`terminal.json` and `submission.superseded_terminal`, `scheduler.json` records
the new and previous ids, and reconciliation terminalizes and releases once.

Scheduler submission outcomes are classified conservatively: a proven
scheduler rejection releases once, pre-sbatch prepare failures are definitive
rejections because `sbatch` was never invoked, and signaled or unrecognized
non-zero `sbatch` results with a possible acknowledgement stay uncertain and
reconcile. `CANCELLED by <uid>`, `CANCELED`, `CANCELLED+`, `DEADLINE`,
`BOOT_FAIL` and `REVOKED` are terminal states; unavailable, zone-less or
out-of-window accounting evidence stays inconclusive. No site accounting-store
flag is required; operators run the `TZ=UTC`/zone-less `sacct` operator canary,
and outside the lookback window the result is `binding_not_found` with the
charge retained.

Proven-unsent reserved intents abort and release automatically on dispatch
failure, restart reconciliation or cancel; an authorization failure after the
submitting marker was written clears the lease and quarantines the record as
charged `submission_unknown` with `authorization_failed` for reconciliation or
operator release. Operator action when a job stays uncertain:

1. Run `computeMCP-gatewayctl target-open <target>` to trigger reconciliation.
   It runs once per gateway process. If that process already reconciled,
   restart the gateway so it runs again.
2. If recovery still finds nothing, derive or read the job-name token from the
   managed job record, then check the scheduler:
   `squeue --format '%i %T %j'` and
   `sacct -o JobID,State,JobName -S now-30days` (or your configured lookback).
3. If the job exists, restart the gateway so the next reconciliation pass
   adopts it. If it is definitely gone, do not resubmit the same request. For a
   still-uncertain record without a scheduler id, an administrator may release
   it with `computeMCP-gatewayctl job-release <job_id> --reason TEXT
   --confirm-absent --scheduler-evidence TEXT` (HTTP
   `POST /v1/jobs/{job_id}/release`). The command requires an explicit
   `admin = true` identity, refuses live scheduler records except a terminal
   pending-activation-cancel record whose cancellation is unconfirmed (released
   only after a fresh terminal scheduler observation or explicit confirmation
   and bounded scheduler evidence), runs a fresh binding check, refuses a live
   in-flight submission with 409 conflict, requires confirmation and bounded
   scheduler evidence for `submission_unknown`, releases the slot once, and
   records the reason, operator and evidence in the terminal payload, job
   record and audit log. A terminal scheduler observation records the observed
   outcome (`scheduler_completed`, `scheduler_failed`, `scheduler_timeout`, ...)
   while operator-confirmed absence without an observation records
   `scheduler_absent_confirmed`; `scheduler_absent` is observation-only and
   `confirmed_absent` records the operator confirmation separately. Administrator identity (`admin = true`)
   synthesizes full target/queue/environment access across configured targets,
   so no separate access-tree entry is required; cleanup of a removed or
   retargeted target uses the stored deployment identity rather than a sibling
   target. Otherwise
   keep the charge and
   escalate with the target, `job_id`, token and evidence.

A missing `squeue` entry alone does not prove that the submission failed.

### Detach and cancel

Gateway shutdown, route loss, and `target-stop` detach a Slurm target. They
close the route, job connections, and PTY sessions and leave the scheduler
alone. No `scancel` is sent. Only `job-stop` cancels a job. Cancellation
persists `stopping` under a record revision compare-and-swap, then verifies one
unique managed binding row immediately before fixed `scancel <scheduler_id>`;
mismatch, ambiguity or error invokes zero cancels and keeps the charge.
Immediately before `scancel` and again after the cancel await, `stop` re-reads
durable state through the CAS/guard. Only a terminal transition or a changed
`(job_id, correlation_token, generation)` identity suppresses `scancel`: the
terminal branch returns the latest terminal state and releases quota
idempotently, while an identity change returns the current durable state and
marks quota. A newly tracked or changed scheduler id is cancelled as an
unresolved id. A late poll reply cannot revert `stopping`; terminal is
absorbing except for constrained late-acknowledgement reopening of a
previously id-less terminal record as `submission_unknown` with
`accepted_after_terminal`, and reopening a terminal record when a
conflicting scheduler id arrives as charged `submission_unknown` with
`scheduler_id_conflict` and preserved superseded terminal evidence. Stale
endpoints are not published. Residual race: Slurm has no atomic
verify-and-cancel binding, so the numeric id could be recycled between
verification and `scancel`; the window is narrowed but remains.
`target-refresh` does not detach a matching live route: it reuses the live
route and reattaches ready jobs. After a reload route/config change or a stale
tunnel it may redial a target that needs no interactive factor; otherwise a
missing route requires `target-open` (with `--2fa` when required). Target-level
`route_control` defaults to `"client"`.
With `route_control = "operator"`, only an administrator (`admin = true`) or
the internal gateway operator principal may start/reopen, refresh or stop the
route (gateway `auto_connect` startup and recovery count as operator starts);
non-admin clients keep access on an already-live route for exec, files, PTY
sessions and job operations. An absent operator-managed route rejects
non-admin connect/open/refresh/stop and implicit lazy dials with
`operation_denied` (403, `route is operator-managed; ask an administrator to
run target-connect <target>`). Route-only managed Slurm stop/refresh uses the
same gate. Both refresh and stop re-read the target and re-check that
route-control gate under the target lock before mutation, so a concurrent
reload cannot bypass the check between the HTTP gate and the teardown or
refresh.
Public job responses distinguish `scheduler_running`, `endpoint_published`
and `authenticated_ready` (`authenticated_ready` requires a verified post-dial
mark) and add `multi_node_scope` for multi-node jobs.

After a restart, `target-open` restores the shared-job view and `job-list`
returns surviving private jobs under their original `job_id`s. When a route is
reopened after a drop or gateway restart, the gateway also re-runs the `attach`
stage for every ready job, refreshes its relay endpoint and generation, and
keeps the original owner, private-job rights, and quota reservation. A shared
job that terminated during the outage is replaced only by an explicit new
`target-shared` call, which gets a new `job_id`.

## Managed Slurm queues, inspection and validation

Policy-controlled queues, queue-local environments, resource pools, scoped
inspection, offline drafts, `sbatch --test-only` validation, locked preset
aliases, the read-only `computeMCP-slurm` shim and their CLI/MCP/HTTP parity are
described in full in [slurm-managed-queues.md](slurm-managed-queues.md). Config
v2 is required for every gateway configuration; there is no base legacy mode.

Federated accounting projections include the fixed 16- or 17-field row
(`Cluster`, `NodeList`, `DerivedExitCode`, `Reason`, plus `TimedOut` when the
site's `sacct --helpformat` exposes it; Slurm 23.11 omits `TimedOut`, and
newer versions are expected to expose it, with 24.05 remaining a site check).
The helper probes `sacct --helpformat` once per process,
fails closed as `accounting_unavailable` on probe failure, and advertises the
selected `sacct_field_variant` (`timed_out` or `base`) in the accounting
response; the gateway rejects unknown or mismatched variants. The four fields
are optional for old records, `NodeList` is bounded to 512 bytes/256 expanded
nodes without truncation, `TimedOut` maps `0`/`1`/empty to bool/null,
`DerivedExitCode` maps empty to null or `n:m`, and `Reason` uses the
128-character sanitized rule with `Comment` non-identity. Operators verify
`sacct --helpformat` lists the installed Slurm's fields. A configured route/config
`cluster_id` scopes `sacct` accounting and `sacctmgr` `own_associations`
queries (`--clusters=<cluster>` or `where cluster=<cluster>`); it does not
thread through `sinfo`/`squeue` discovery, `partitions`, `discover_partitions`
or jobs inventory, which stay unscoped. `jobs` and `diagnose` forward
`--clusters=<cluster>` only for an unambiguous cluster observed on a federated
durable record; mixed or missing record clusters stay unscoped. The helper runs
`sacct` with `--clusters=<cluster>` when configured or observed and `--local`
otherwise, filters rows by `Cluster`, and persists a recovered cluster, refusing
a recovered cluster that conflicts with the tracked one. `INSPECT` uses
`sinfo -a` and `squeue --all` so hidden partitions and states remain visible.
Known-ID `OBSERVE` accounting uses exact `-j`, user and cluster with no
lookback; only no-ID binding recovery uses the configured
`accounting-lookback-seconds` window. For a known scheduler id only squeue's
bounded single-line invalid-job-id stderr (empty stdout, bounded length, exact
`slurm_load_jobs error:`/`squeue: error:` patterns) is proof of absence from
the active view and permits the bounded `sacct` fallback; any other nonzero
squeue exit is a query failure (`scheduler_unavailable`/`permission_denied`),
and successful empty accounting is inconclusive `binding_not_found`, not
terminal. Managed array/step rows fail closed while
unrelated valid rows are ignored; the shared scheduler state vocabulary treats
unknown states as non-terminal. The helper time parser accepts single minutes
above 59, `minutes:seconds`, `hours:minutes:seconds` and day forms
(`days-hours[:minutes[:seconds]]`), with post-dash day fields parsed as hours
and non-zero seconds still rejected.
Deployed manifests must also match `renderer_revision` and the advertised
`inspect_kinds` set; stale bundles fail closed with `unsupported_capability`,
and capability checks fail closed with `stale_policy` if a reload removed the
target. OBSERVE and CANCEL use the 900 s helper lifecycle budget and a 905 s
gateway client deadline.

Typical operator sequence (synthetic target `rosi`):

```bash
# 1. Inspect configured queues and capacity. Read-only, no host shell.
computeMCP-gatewayctl slurm-inspect rosi partitions
computeMCP-gatewayctl slurm-inspect rosi jobs --queue short
computeMCP-gatewayctl slurm-inspect rosi accounting --job-id job-example
computeMCP-gatewayctl slurm-inspect rosi discover_partitions --partition gpu-long

# 2. Generate an offline draft for a physical partition with no profile yet.
computeMCP-gatewayctl target-draft rosi --partition gpu-long --name rosi-long

# 3. Validate an immutable draft revision or a configured queue with TEST_ONLY.
computeMCP-gatewayctl target-sbatch-test rosi \
  --draft-id draft-aaaaaaaaaaaaaaaaaaaaaaaa --revision 1
computeMCP-gatewayctl target-sbatch-test rosi --queue short --walltime 00:10:00

# 4. Preview offline, then submit a managed private job on an open route.
computeMCP-gatewayctl target-sbatch rosi --queue short --dry-run
computeMCP-gatewayctl target-sbatch rosi --queue short --walltime 00:10:00 \
  --request-id bench-17

# 5. Diagnose an owned managed job without cancelling or resubmitting it.
computeMCP-gatewayctl job-diagnose job-example

# 5a. An administrator confirms a client-proposed association (the client
# cannot self-confirm): POST /v1/targets/rosi/drafts/<id>/confirm with
# {"revision": 1}; export/installer stay 409 unresolved_artifact until then,
# and legacy drafts without confirmation context fail with stale_draft.

# 6. Operator-only full export and explicitly reviewed local installation.
# draft-export writes ./rosi-long-artifacts/rosi-long.toml (plus ACL/report
# and configure-rosi-long.sh when complete). installer-preview prints
# config_revision_before and fragment_digest: pass those as
# --expected-revision and --expected-digest/--confirm-digest below.
computeMCP-gatewayctl --config /etc/computemcp/config.toml draft-export \
  draft-aaaaaaaaaaaaaaaaaaaaaaaa --revision 1 --owner alpaka \
  --state-dir /var/lib/computemcp/state --output-dir ./rosi-long-artifacts
computeMCP-gatewayctl --config /etc/computemcp/config.toml installer-preview \
  --fragment ./rosi-long-artifacts/rosi-long.toml --target rosi-long \
  --expected-revision sha256:REPLACE_WITH_CONFIG_REVISION_BEFORE \
  --expected-digest sha256:REPLACE_WITH_FRAGMENT_DIGEST
computeMCP-gatewayctl --config /etc/computemcp/config.toml installer-apply \
  --fragment ./rosi-long-artifacts/rosi-long.toml --target rosi-long \
  --expected-revision sha256:REPLACE_WITH_CONFIG_REVISION_BEFORE \
  --confirm-digest sha256:REPLACE_WITH_FRAGMENT_DIGEST
```

Read-only shim:

```bash
computeMCP-slurm --target rosi sinfo
computeMCP-slurm --target rosi sinfo --queue long
computeMCP-slurm --target rosi squeue --queue short
computeMCP-slurm --target rosi sacct --job-id job-example
```

The shim never invokes a shell or a native Slurm binary and rejects `sbatch`,
`srun`, `salloc`, `scancel`, `scontrol` and `sacctmgr` with managed
alternatives.

The managed workflow keeps four permissions and actions separate: discovery,
scheduler testing, submission and configuration installation. A discovery
grant does not grant submission. A test grant does not grant submission. A test
pass is not a job and returns no job id. A draft never writes live
configuration, and the installer never edits ACLs or reloads the gateway
automatically. New config v2 queues, pools and grants are enabled with an
explicit validated `reload` after backup. The permissions matrix is in
[slurm-managed-queues.md](slurm-managed-queues.md#2-permissions-matrix).

Overrides accept `gpus-per-node=0` as structurally valid for CPU-only presets;
the gateway decides preset lock equality and range bounds. On a managed target
`target-shared --dry-run` carries `kind = "shared"` in its preview body.
Malformed or non-object JSON
bodies, missing path/target parameters and bad integer parameters map to
`invalid_request` (400) across exec, session and file routes. `job-diagnose`
authorizes an owner or an operator/admin caller, so an operator can diagnose a
job whose owner access was revoked while the revoked owner still receives 404.
`approve --resource-limit`, enrollment input and client-append writers accept
zero or whole-MiB memory strings for `max-total-memory` (positive client memory
is rendered as integer MiB; zero pool-partition/client memory as quoted
`"0"`), reject unknown dimensions, validate literal pool names and cap integer
counts at the pool maximum and policy count bound.

### Config v2: queue-local environments and access trees

Config v2 (`config-version = 2` in the entry file only) is required for every
gateway configuration. Queues live in `T.queues`, environments are queue-local
`Q.environments.<name>` tables, discovery fields live in
`T.slurm.inspect.fields`, tests live in `Q.test`, and client grants use
`clients.<id>.access.<target>` trees. There is no versionless or v1 parser and
no migration tool: author config v2 fresh and validate it with the real loader
before reload. Non-Slurm/non-managed targets reject `--queue`, `--environment`
and `--walltime` (and other policy-only body fields) with 400
`invalid_request`; those selectors are never silently ignored. Exact TOML types and bounded ranges are enforced: string
booleans, booleans or strings in integer fields, bare-string arrays and
out-of-range values fail load with the config path. Canonical v2 Slurm targets with runnable queues require
`[targets.<name>.bundle]`, `[targets.<name>.container]`, and absolute safe
`storage-root`/`home_base` paths validated at load. A pure discovery-only stub
target may omit `[container]` only with an explicit bundle `deploy-dir` for
live helper inspection; a bundle-less stub cannot execute helper inspection.
Minimal inspection targets always include the explicit bundle deploy-dir. Pool partition caps must match a queue or stub partition on that
pool, and `shared-create = true` is validated at load against a pinned runnable
shared queue, positive target/queue caps, `shared-use` and a named
default-environment grant. Complete schema, deployment paths, trust, rollback,
limits and site checklist: [config-v2.md](config-v2.md); synthetic fixture:
[examples/config-v2.example.toml](../examples/config-v2.example.toml).

Configured operator flow with the synthetic `rosi` fixture:

```bash
# Read-only inspection, narrowed to one permitted queue-local environment.
computeMCP-gatewayctl slurm-inspect rosi partitions --environment development
computeMCP-gatewayctl slurm-inspect rosi jobs --queue gpu-v100 --environment development
computeMCP-slurm --target rosi squeue --queue gpu-v100 --environment development

# Offline preview with an explicit environment and typed override.
computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 \
  --environment benchmark --dry-run
computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 \
  --environment development --set gpus-per-node=2 --dry-run

# Scheduler TEST_ONLY with an explicit queue/environment (never submits).
computeMCP-gatewayctl target-sbatch-test rosi --queue gpu-v100 --environment development

# Private submission and owned-job diagnosis on an open route.
computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 \
  --environment development --set gpus-per-node=2 --request-id example-42
computeMCP-gatewayctl job-diagnose job-example --environment development
```

Non-JSON CLI, control and shim inspection text renders `incomplete:` always,
optional `code:` (for example `cursor_max_offset_exceeded`) and `next_cursor:`
(explicit `null` when the page is incomplete without a cursor).

- `environment` is optional and uses the literal target-name grammar; wildcards
  fail locally with structured `invalid_request` exit 2. An omitted environment
  resolves only to the configured default (or the sole local environment); a
  missing/ungranted default fails closed with no fallback.
- Shared jobs pin the fixed `shared-queue` and its default environment. Preview
  and attach require `shared-use` plus the named environment grant; creation
  also needs `shared-create = true` and positive target/queue allowances,
  validated at config load (runnable pinned shared queue with default
  environment, `shared-use = true`, named default-environment grant).
  Different environments, overrides, root modes or homes are rejected. Preview
  and `/shared` compare the active shared job's frozen deployment identity
  digest; rotating the pin, `home_base`, `container.storage-root`,
  `container.host_home` or target `clean_home` reports `settings_conflict` in
  preview and `shared_profile_conflict` (409 on `/shared`) while the old job
  stays active, and a new shared plan and job are created after it terminates.
  Reuse also compares persisted `COMPUTEMCP_PROVISION_ENV` and
  `COMPUTEMCP_COMPUTE_PROVISION_ENV` hook strings against recomputed current
  values, so hook changes after reload conflict even when argv is unchanged.
  Deployment identity reconstruction fails closed for prior frozen identities
  that lack `host_home` or `clean_home`. Never create shared work implicitly
  through connect/refresh/exec/PTY/files.
- There is no `--preset` flag: a granted locked-preset alias uses the existing
  `target` selector for private preview/submit, and raw preset markers are
  rejected before any HTTP call (exit 2). MCP closed schemas reject `preset`
  locally on every target.
- `clients`/`client`/`status` show sanitized `effective_rights` and `usage`
  blocks with the actual rendered fields: per-target `max-jobs`,
  `effective-max-jobs`, `shared-create` and `environment-limits`; per-queue
  `runnable`, `max-jobs`, `effective-max-jobs`, `environments`,
  `default-environment`, `submit`, `test`, `associations`, `shared-use` and
  `reasons`; granted preset `fixed-pair`/`runnable`/`can-submit`/`max-jobs`/
  `locks`; usage `target`/`queues`/`environments` with `used` and `remaining`;
  and `client <name>` identity fields (`name`, `label`, `token fp`,
  `allow_all`, `admin`, `targets`, `sessions`). No hidden names, pins,
  protected paths or internal deployment identity are printed.
- `approve` accepts access-tree flags (`--access-target TARGET` or
  comma-separated `TARGET,TARGET` for defaults `max-jobs=1` with no queues or
  environments, `--access-target TARGET=OPTIONS`, `--access-environment`,
  `--access-queue-max-jobs`, `--access-queue-test`,
  `--access-queue-associations`, `--access-queue-shared-use`,
  `--access-environment-limit`, or `--access-json JSON`/`--access JSON` for
  complex trees).
  The removed `--job-limit` flag and v1 grant flags are not accepted. Approval
  requires a human operator and writes an explicit `access` payload to the
  gateway, which reloads and returns applied rights.
- Administrator routes require an explicit admin identity. `admin = true` is a
  strict boolean and authorizes reload/enrollment/client/session/operator views
  and `job-release`, and synthesizes full target, queue, environment and
  private-job access across every configured target without access-tree
  entries. Admin bypasses client-level slot grants and resource-limit ceilings;
  site/pool-level caps still apply. Wildcard access never implies admin.
  Bootstrap writes `admin = true` for the operator client, which gets full
  target/queue/environment access without editing its access tree; enrollment
  and approval cannot set or elevate `admin`. Other clients receive structured
  JSON `operation_denied` with HTTP 403.
- Config v2 grants use the access tree flags above, `T.slurm.inspect.fields`
  for discovery/association visibility and `Q.test` for scheduler tests.
- Operator pin enrollment for a canonical queue-local environment uses the
  gateway API (`Gateway.enroll_environment_host_key`) or an edited reviewed
  local environment table plus reload; no CLI/HTTP route is exposed at this
  revision. Drafts with pending trust omit pins/hooks/secrets and never install
  or grant access. Enrolling/editing the config pin does not by itself bind an
  existing pinless job (its frozen identity captured `host_key_sha256 = null`):
  use the operator/admin-only atomic one-time API
  `Gateway.adopt_pending_job_host_key(name, queue, environment, job_id,
  fingerprint, *, client=None)`; no HTTP/CLI/MCP route exposes it. It requires
  `accept-new` with no target pin/known_hosts, a config pin absent or equal,
  the exact current environment identity (excluding pin) and an active job
  with a scheduler id, and when the route policy configures `cluster_id` the
  record's non-None `cluster` must match it (`cluster_mismatch` with no config
  pin or record writes; unset route cluster or null record cluster stays
  allowed). It commits the config pin, CAS-binds only that record
  (binding digest/adoption marker/auth reset), invalidates only its cached
  forward/connection/sessions/files without `scancel`, and is idempotent only
  for the same fingerprint. Stale/conflicting/terminal/stopping jobs and
  `cluster_mismatch` fail closed. Pinless jobs under explicit `"on"` or
  `"accept-new"` fail closed (`pending_trust`); the default target
  `host_key_check = "off"` freezes an opt-out for newly admitted local
  environments without a pin, and a later policy reload does not retroactively
  relax an already admitted pending-trust job. Sites unable to handle operator
  pins must require pins before admission and disable pending trust.
- Per-job dial and readiness on config v2: each job dials its frozen
  `container_user` and container host-key trust for direct and mux (explicit
  pin verifies; frozen `host_key_check = "off"` with no pin disables
  verification), never a current target default;
  `pending_trust`/`identity_mismatch`/`incomplete_binding`
  and a configured route policy `cluster_id` differing from the record's
  non-None `cluster` (`cluster_mismatch`; HTTP 409 dial, managed attach refused
  without transport; unset route cluster or null record cluster allowed) fail
  closed. Public job responses add `scheduler_running`,
  `endpoint_published`, `authenticated_ready` and `readiness`; scheduler
  `RUNNING` does not prove the container sshd answers. Poll/stop/reconcile/ready
  transitions are serialized by record revision CAS (`stopping` is never
  reverted; terminal is absorbing except for constrained late-acknowledgement
  quarantine reopening a previously id-less terminal record as
  `submission_unknown` with `accepted_after_terminal`, and reopening a terminal
  record on a conflicting scheduler id as charged `submission_unknown` with
  `scheduler_id_conflict` and preserved superseded terminal evidence; `stop`
  rechecks before/after `scancel`).
- Build identity and host identity: optional recipe/local `build-revision`
  (default `"0"`, literal token; local overrides recipe) feeds build manifest
  v2 together with selected build-stage setup digest, helper revision,
  architecture and canonical source identity; mutable OCI tags are verified
  false. Generations stage under `.staging-<generation>.XXXXXX` and publish
  atomically to `images/<generation>`, old generations stay for running jobs,
  and deployed manifest capability `build_manifest_v2` gates new builds. Fakeroot Dropbear
  host identity lives outside writable layers at
  `<image-dir>/identity/dropbear_ed25519_host_key` (`0700` dir, `0600` key),
  bound read-only at `/computemcp-identity`; build/start fail closed if unsafe
  and sites unable to guarantee this must disable fakeroot. Module hooks run in
  minimal non-interactive Bash: initialize the module system explicitly in the
  trusted login/compute hook (for example `source /etc/profile.d/modules.sh`)
  before `module load`; never inherit the full login environment.
- Preview/status unreadable-state reporting: preview/status use one validated
  job-store snapshot and return HTTP 200 with no numeric/zero capacity when
  incomplete; admission stays blocked. Preview reports `quota_available: false`
  plus an unavailable `{"unavailable": true, "code": "state_corrupt"}` quota
  block (managed preview also returns the unavailable `quota_remaining` block)
  and an unavailable `usage` block. Target status reports only the unavailable
  `{"unavailable": true, "code": "state_corrupt"}` `usage` block and omits
  `quota_available` and `quota_remaining`. Non-JSON
  `status` renders `usage (<target>):` with `unavailable: true code=<code>` for
  an unavailable usage report, and non-JSON preview renders
  `quota_remaining: unavailable code=<code>; admission blocked (fail closed until state is reconciled)`;
  the JSON payload shape is unchanged. Preview/status return HTTP 200 for these
  unavailable reports, while admission returns HTTP 503 `state_corrupt`.

### Locked presets (config v2)

Config v2 accepts operator-defined `[presets.<alias>]` definitions and
`[clients.<id>.presets.<alias>]` grants (`max-jobs` only). A preset selects
among targets, queues and environments and fixes request values; a queue limit
remains a ceiling. Full schema, inheritance and authorization rules are in
[config-v2.md](config-v2.md).

- Schema: definitions are v2-only root tables with one of `target` or
  `inherits` and a closed 9-path leaf registry (`target`, `queue`,
  `environment`, `allocation.nodes`, `allocation.mode`,
  `allocation.gpus-per-node`, `allocation.cpus-per-node`,
  `allocation.mem-per-node`, `slurm.sbatch.time`; the other 8 paths are lock
  paths, and `inherits` is a definition selector, not a leaf path). Dotted alias names must be quoted (`[presets."a.b"]`);
  unknown leaves, `limits`, hardware/account/QoS/partition/stage/hook/secret
  keys, booleans used as integers and non-whole duration/memory values are
  rejected. Inheritance is single-parent, acyclic, bounded to 16 definitions;
  a child changing queue needs its own explicit environment, and a parent is a
  definition, not a grant. No alias is created automatically.
- Grants and anchor: a grant table has exactly mandatory positive `max-jobs`
  and requires the explicit physical target access anchor
  `[clients.<id>.access.<target>]`; the anchor alone grants no runnable queue
  or default selection. A fixed queue/environment alias is authorized by its
  grant plus the anchor (and must satisfy any explicit direct queue entry for
  that queue; contradictory grants fail config load). An open alias intersects
  direct authorized queue/environment pairs with load-time validated candidate
  pairs and is rejected if it has no compatible candidate; invalid candidates
  are excluded from discovery and return `not_found`. Removing a direct grant
  does not revoke a separate fixed alias grant. `admin = true` and wildcard
  access never grant alias rights, and aliases never imply shared, test,
  inspection or draft rights.
- Selector and locks: pass the alias as the existing `target` selector for
  private preview/submit over HTTP, MCP and `gatewayctl`; there is no new
  `preset` argument/flag/command. Locks are exact equality after native
  normalization: an omitted field takes the lock, one explicitly supplied equal
  value is accepted, and different values, null/false/zero, unsupported
  precision or rendered-plan mismatch fail with `preset_locked` (HTTP 422,
  additive safe canonical `path`, optional `reason`). Queue-cap failures stay
  `plan_invalid` (HTTP 422), distinct from `preset_locked`; exceeding a
  `(client, alias)` slot returns `preset_quota_exceeded` (HTTP 409).
- Denied surfaces and data routes: alias selectors are accepted for private
  preview/submit, job-scoped operations with an explicit stored alias job id,
  and data-access routes that resolve selectors (`POST`/`GET /v1/data/requests`,
  `GET /v1/data/resources`, `POST /v1/data/resolve`, `GET`/`POST /v1/data/grants`).
  Data routes resolve alias selectors with the same grant, physical anchor and
  pair authorization as private preview for non-admin callers (ungranted or
  unknown aliases return non-enumerating `not_found` 404); administrators
  resolve any configured alias without an alias grant (`admin=True`). Data
  requests record `requested_selector`, while stored records and admin views
  use the physical target. Private preview and private submit authorize the
  alias selector before parsing the request body, so an ungranted alias with a
  malformed body returns the same non-enumerating 404 as an unknown target
  while an authorized alias validates its body and returns 400. Shared jobs,
  test-only, raw Slurm, inspection, all draft/installer routes,
  connect/open/refresh/stop, login/provisioning, enrollment and other
  admin/operator routes deny aliases (`operation_denied` 403 for an authorized
  alias, non-enumerating `not_found` 404 for unknown/ungranted). An alias never
  falls back to its physical target.
- Preview and discovery: alias preview responses add additive `selector`,
  `physical_target`, `preset`, `preset_locks`, `preset_binding_digest`,
  `preset_lock_digest` and `budgets`/`preset_slots`; physical response fields
  stay stable. Preset slot usage counts schema 4, 5, 6 and 7 records on the planned
  physical target, matching the jobs usage report. Preview quota fails closed
  on an active-but-uncharged record (`state_inconsistent`) and on a pool member
  record with a mismatched `pool_id` (pool unavailable). Discovery,
  effective-rights and capability output lists only granted
  aliases under a `presets` entry, never ungranted parents or hidden inventory.
  Inspection, draft and discovery capabilities require at least one visible
  queue; anchor-only and alias-only clients advertise `preview`/`submit` when
  granted but no inspection. Capability gates return `stale_policy` when a
  reload removed the target.
- Jobs and rollout: alias jobs are durable schema-4 or newer records storing selector,
  alias, binding/lock digests and parent chain; `target` remains physical for
  routes/scheduler/trust/home/quota keys. Job visibility and refresh use the
  stored identity, so the owner keeps access after retargeting or grant
  revocation and sibling-target masquerading jobs are denied. Owner cleanup
  works regardless of the current alias target; administrator cleanup uses the
  stored old physical target identity under the explicit admin identity.
  Alias slot counters are keyed by physical target and count schema 4, 5, 6 and 7 records
  only, so old-target jobs do not consume a retargeted alias grant and unsent
  old-target intents fail dispatch authorization. Schema >= 3 records fail load
  when legacy internal `correlation_token` or
  `scheduler_binding` is missing/blank/mismatched; schema-4+ preset records fail load
  when `requested_selectors.target` or deployment identity target,
  deployment_id, queue, environment or partition metadata is missing or
  inconsistent. Deploy the new gateway before installing preset tables; older
  strict parsers reject new root/client preset tables and old readers reject
  schema-4+ preset records fail closed. Config writers, pin/append paths and installer
  preserve preset tables or fail explicitly; drafts deny alias selectors and
  target fragments with preset tables. Setup can render optional preset
  definitions/client grants.
  No helper, mux or bundle protocol change is required.

### Queue limits (config v2)

Config v2 queue ceilings use `[targets.<name>.queues.<alias>.limits]`. `nodes`
and `time` are mandatory; `gpus-per-node`, `cpus-per-node` and
`mem-per-node` are optional and derived independently from the resolved node
shape when omitted. `default-time` stays a queue key and must be within
`limits.time`; environment walltimes are checked against the same cap. The
effective planning node ceiling is `min(limits.nodes, allocation.max-nodes)` and
the target safety ceiling remains enforced.

- Omission versus pin: an omitted per-node ceiling tracks the hardware on
  reload, while an explicit value equal to today's hardware is an intentional
  pin. A 4 to 8 GPU hardware upgrade allows 8 when omitted but keeps 4 when
  pinned; a downgrade below a pin fails reload. Explicit pins are preserved by
  setup and drafts; raw presence metadata is not exposed in preview and not
  included in semantic plan digests.
- Compatibility: only the nested `limits` table is accepted. Flat or sibling
  cap keys, partial forms or any mix of them with `limits` (including across
  merged includes) are rejected.
- Errors and preview: over-cap load is a `ConfigError` naming the path,
  environment and dimension/cap context; over-cap requests fail as
  `plan_invalid` (HTTP 422) and are never clamped. Authorized v2 previews add
  additive `queue_limits` with `max_nodes`, `effective_max_nodes`,
  `max_gpus_per_node`, `max_cpus_per_node`, `max_mem_per_node_mib` and
  `max_time_minutes`, sourced from the frozen plan profile; requested totals
  remain under `resources`. Discovery stubs and test policies get no
  manufactured limits.
- Writers and rollout: setup and drafts write nested `limits` only. Setup
  preserves explicit pins and the wizard keeps omitted per-node caps omitted to
  track hardware; drafts write computed caps explicitly (pinned). Config
  writers publish via unique temporary files with rollback on validation
  failure; draft-export creates each artifact with no-replace `O_EXCL`
  semantics and refuses existing/symlink destinations; installer apply backs
  up an explicit target before replacement. Tightening
  limits can invalidate a preset
  definition or grant on reload; reject that reload atomically and update the
  preset/grant rather than clamping or repricing existing jobs.

### Managed quotas and admission

Every client requires an access tree; there is no `job_limits` field or
versionless config. Target `max-jobs` defaults to 1; omitted queue `max-jobs` inherits the target cap;
effective queue cap is `min(queue, target)`; `0` disables new private starts;
`environment-limits` is an optional target-wide cap across queues that grants
no access; preset grants add a `(client, alias)` private slot without adding a
new target budget; per-pool and per-client `resource_limits` and aggregate pool
maxima remain explicit, with effective per-dimension limits taking the minimum
across pool maximum, partition cap and client `resource_limits`. Displayed `max-jobs` counts private
pending, running, cancelling and uncertain jobs, not attaches/previews/tests;
shared work is counted once physically in the pool and is separate from
displayed private caps. Lowering a cap blocks new work only. Canonical
reservations use `(client, target)`, `(client, target, queue)`,
`(client, target, environment)` and `(client, alias)` tuple accounting. Pool
admission is durable and cross-process: intent
and charge are persisted before `sbatch`; pending, running, suspended,
requeued, cancelling and uncertain jobs hold their charge; only verified
definitive terminal state (including normalized `CANCELLED by <uid>`,
`CANCELED`, `CANCELLED+`, `DEADLINE`, `BOOT_FAIL`, `REVOKED`) releases once;
unavailable/inconclusive evidence and ambiguous submissions retain the charge
and are never auto-retried. Private target, queue, environment and alias slot
counters apply only to private jobs; shared creation is never blocked by full
private slots and remains gated by shared-use/shared-create, positive
allowances and pool/partition/client charge. Proven-unsent reserved intents
abort and release once on dispatch failure, restart or cancel; an authorization
failure after the submitting marker was written clears the lease and
quarantines a charged uncertain record (`authorization_failed`). Preview/status
derive usage from one validated snapshot and return HTTP 200 payloads instead
of zero capacity on incomplete state: preview reports `quota_available: false`
and unavailable `state_corrupt` quota/usage blocks, while target status reports
only the unavailable `state_corrupt` usage block and omits `quota_available`
and `quota_remaining`; admission maps that to HTTP 503.
An active-but-uncharged record returns `state_inconsistent`, and a pool member
record with a mismatched `pool_id` marks that pool unavailable. Admission stays
blocked until reconciled. Shared
work on managed targets is counted once in the pool and charged to the creator
or operator bucket. Rate limits apply per rolling 60-second window per pool and
principal for submissions, inspections and tests; fair share counts active and
durable waiting principals, and a lone principal uses the full limit when
nobody else is active or waiting. Waiting entries store their request cost and
are recorded or refreshed only when that cost fits both the effective pool
limit and the fair-share principal limit; a request whose cost exceeds either
limit is denied immediately without waiting or reserving capacity. Dynamic
lower limits prune waiters that can no longer be served. Servable waiting
entries persist across window boundaries with 3-window/180 s TTL, at most 128
per pool per bucket (overflow evicts the oldest excess waiting principals first and retains the current newest principal) and removal when served; older
waiters retain priority and simultaneous denials share the oldest tier. The
operator bucket is reserved separately. Rate decisions (including both draft TEST_ONLY consume paths) bind
the explicit locked policy snapshot. Operator cancellation, reconciliation and audited
`job-release` of a proven-unsent, confirmed-absent, or pending-cancel terminal
record remain available after grant revocation; never release a live scheduler
record except the pending-cancel terminal case with scheduler proof or explicit
operator confirmation/evidence.
`job-release` requires an explicit administrator (`admin = true`, which covers
full target/queue/environment access to configured targets) and refuses a live in-flight
dispatch lease with 409 conflict. Route start/reopen/refresh/stop on an
operator-managed route (`route_control = "operator"` or route-only managed
Slurm stop/refresh) are admin/operator-only and return `operation_denied` (403)
with the operator-managed route message to non-admin callers; non-admin
callers on absent routes also fail connect/open and implicit lazy dials with
403 `operation_denied`. Non-admin clients keep target access on an already-live
route for exec, files, PTY sessions and job operations; `job-diagnose` accepts
an owner or an operator/admin caller (admin full target/queue/environment
access applies to all configured targets; site/pool caps still apply).

### Rollback and site limitations

Rollback freezes new dispatch and probes while keeping observation,
reconciliation and cancellation available: restore the previous configuration
(or remove the new policy/grants and pool membership) on a validated reload,
drain or reconcile new-format intents, and restore compatible binaries only
when surviving records are compatible. Never delete the state root or restore
a stale quota snapshot over live jobs. If downgrade cannot interpret surviving
records, stay on the new gateway in disabled mode until jobs drain. Full
instructions are in [slurm-managed-queues.md](slurm-managed-queues.md#12-rollback).

Config v2 rollback keeps the same discipline and additionally never deletes
deployment directories, client homes or image generations referenced by
running jobs, never restores a stale quota snapshot (or incomplete-scan zero
usage) over live allocations, requires compatible clients/helpers for
surviving schema-3/4/5/6/7 canonical records, and fails closed on prior
frozen deployment identities that lack `container.host_home` or target
`clean_home` (drain the old shared job before rotating those settings; no
migration rewrites them). A pending-trust adoption
commits both a config pin and record binding; revert only by reviewed config
restore/reload, never by mutating terminal records or deleting job state, and
never restore a shared host key into a writable layer (disable fakeroot if
protected identity storage is unavailable). Keep the previous configuration
active until the cutover is validated explicitly. Deploy the new gateway before
installing nested `limits` or preset tables; old strict parsers reject those
keys and old readers reject schema-4+ preset records fail closed, so drain or finish
affected records before downgrade and never rewrite schema 4 or redirect an
alias job to a direct target. Parser v8 requires a bundle
redeploy and old v3 helper output fails closed. Schema-7 placement-override
jobs fail closed on older readers: drain or finish them before downgrading.
`prepared_sandbox: true` readers require `COMPUTEMCP_PREPARED_SANDBOX` settings
support: the manifest capability `prepared_sandbox_v1` is manifest-only and not
enforced as a gateway capability gate, so a mixed-version submit relies on an
older deployed bundle rejecting the reader settings file with
`invalid_settings`/`settings_mismatch` instead of downgrading to `--writable`;
deploy the new bundle before admitting readers and drain or finish readers
before downgrading.
Queue placement overrides are available by default when the `placement` table
is absent (`mode = "allow"`); `mode = "allowlist"` keeps legacy restrictive
behaviour and `mode = "deny"` disables them. Queues whose effective policy is
default `allow` with no list keys (an absent table, or a table containing only
`mode = "allow"`) keep the canonical placement section omitted and do not
rotate policy revisions on upgrade, while any non-default mode or explicit list
key (including an empty list) rotates and drafts include the mode/policy in
source revision and fragments. A present placement table without `mode`
(including legacy `#554` allowlist and empty tables) rotates the policy
revision once on upgrade; existing durable records on rotating queues fail
closed on reconstruction, so drain or finish affected jobs before upgrading.
Operator stage `constraint` values must now be strings and malformed
expressions such as `a,,b` or `^` fail config load; bundle revision 8/renderer
v3 is required for queue placement and deploys gateway-first. Runnable queue
scheduler tests admit queue-gated placement overrides under the same policy and
require `placement_overrides_v1`, `test_only_placement_verify_v1`, renderer v3
and the expected `sbatch-delimited-v1` parser identity; the helper verifies the
bounded operator `COMPUTEMCP_SRUN_ARGS` carrier on TEST_ONLY so a leaked srun
placement is rejected exactly like submit; drafts, persisted revisions, shared
jobs, preset aliases and discovery stubs still reject placement. Full v2 steps are in
[config-v2.md](config-v2.md#12-rollback).

The hermetic repository test suite uses fake Slurm fixtures and temporary
state. In that suite **site-dependent checks are fake-tested only**. The
GitHub-hosted live-stack workflow adds real single-host localhost Slurm,
MariaDB/`slurmdbd`, Munge, Docker/Podman/Apptainer and SSH route coverage
([live-stack-testing.md](live-stack-testing.md)), but does not replace
site-specific verification. The operator checklist in
[slurm-managed-queues.md](slurm-managed-queues.md#13-site-checklist-and-unsupported-cases)
and the config v2 checks in
[config-v2.md](config-v2.md#13-site-checklist-and-limitations)
must be completed on the real site before enabling managed queues or grants.

## The operator CLI (`computeMCP-gatewayctl`)

The CLI talks to the running gateway's authenticated API; nothing is stopped or
restarted. Under systemd (where the gateway runs `--no-console`) it is the
operator's interface.

### Token resolution order

1. `--token` flag (explicit bearer token)
2. the `operator.token` file next to `--config` (written mode 0600 by
   `--bootstrap`, which writes config v2; `--config-version` accepts only 2
   and defaults to 2); this outranks the environment so a stray ambient
   `COMPUTEMCP_TOKEN` cannot shadow the gateway the command was pointed at
3. the `COMPUTEMCP_TOKEN` environment variable
4. a **plaintext** token under the configured `--client` (default `admin`) in
   the `[auth] token_file` tokens file; hashed entries cannot be used

If none of these is available the CLI exits with an actionable error naming
the four ways to fix it (`--bootstrap`, `COMPUTEMCP_TOKEN`, `--token`, or a
plaintext token in the tokens file).

### Subcommands

| Command | Purpose |
| --- | --- |
| `status [target]` | Target states (default: all); one target with detail. Administrators see every configured target; non-JSON output prints a count-only local-config note for a non-admin client whose access tree hides locally configured targets, suggesting `[clients.<id>.access.<target>]` plus `computeMCP-gatewayctl reload`. If an admin response omits locally configured targets (stale gateway), the note suggests `computeMCP-gatewayctl reload`. `--json` omits the note |
| `targets` | List targets allowed by the caller's ACL, with `admin = true` returning every configured target. Non-JSON output prints the same hidden-target note for non-admin clients (count-only, when the visible list is empty) or the reload suggestion for a stale admin gateway; `--json` omits it |
| `clients` | All clients: label, target ACL, session count (admin) |
| `client <name>` | One client: labels, short token fingerprint, ACL, sessions (admin) |
| `sessions [target]` | The caller's sessions; `--client <name>`/`--all` for admins |
| `client-connect <name> [target]` | Connect all (or one) of a client's ACL targets |
| `client-refresh <name> [target]` | Refresh live connections for a client's targets; targets without a live connection refuse |
| `client-stop <name> [target]` | Stop a client's targets |
| `client-kill <name>` | Close all of a client's sessions |
| `target-connect <target>` | Connect a target (allocation defaults; `--set` overrides apply only to legacy/non-managed targets); accepts `--2fa`. Managed config v2 Slurm targets accept only `factor` on `/connect` and reject `--set` with exit 2, including with `--dry-run`; use `/preview` or `/sbatch` for typed overrides. On a multi-job Slurm target this is route-only like `target-open`: it opens or recovers the route and reconciles jobs, never creates or starts the shared job, and never returns the shared-job `pending` state; use `target-shared` to create the shared job |
| `target-refresh <target>` | Re-apply retained settings (and `--set` overrides on legacy/non-managed targets) over an existing live connection, recreating the allocation. Managed config v2 Slurm targets reject `--set` with exit 2, including with `--dry-run`; `/refresh` accepts no body fields, and typed overrides go to `/preview` or `/sbatch`. On a multi-job Slurm target this normally reuses the live route, reattaches ready jobs, and never cancels jobs; a reload route/config change or stale tunnel may redial a target that needs no interactive factor. Otherwise, without a live connection or when an interactive factor is required, use `target-open` or `target-connect`. Re-reads the target and re-checks the route-control gate under the target lock before mutation; non-admin callers on an operator-managed or route-only route receive `operation_denied` (403) |
| `target-stop <target>` | Stop a target and release its allocation (`close_command`). On a multi-job Slurm target this detaches and never cancels jobs. Re-reads the target and re-checks the route-control gate under the target lock before mutation; non-admin callers on an operator-managed or route-only route receive `operation_denied` (403) |
| `target-disable <target>` / `target-enable <target>` | Suspend or resume a target and save the state in its TOML file (admin); see [Suspend a target](#suspend-a-target) |
| `target-open <target>` | Open or reuse the login route, reconcile jobs, never submit |
| `target-shared <target>` | Get or create the target's shared job on an already open route; optional v2 `--environment` (pins the fixed shared queue/default environment), repeatable `--data-handle HANDLE` (explicit sorted selection, <= 32; requires audience-wide compatible grants and exact reuse); `--dry-run` sends `kind = "shared"` on managed v2 targets; no `--preset` flag; no `--2fa` |
| `target-sbatch <target>` | Submit one private Slurm job for the caller on an already open route; optional `--queue`, v2 `--environment`, `--set` typed overrides, `--walltime` and repeatable `--data-handle HANDLE` (explicit sorted selection, <= 32; included in idempotency); `--set gpus-per-node=0` is valid for CPU-only presets (gateway decides lock/range); `--root-mode`/`--clean-home`; `--dry-run` stays offline; a granted preset alias uses the target selector; no `--2fa` |
| `slurm-inspect <target> <operation>` | Read-only managed inspection (`partitions`, `jobs`, `accounting`, `diagnose`, `discover_partitions`, `own_associations`, `nodes`; `nodes` is enabled by default when target `slurm.inspect.operations` is omitted, an explicit list omitting `nodes` opts out, and every `nodes` call requires an explicit authorized `--queue` alias) with `--queue`, `--job-id`, `--partition`, `--cursor`, and v2 `--environment` |
| `target-draft <source>` | Generate an offline immutable draft target with `--partition`, `--name`, optional `--set`, `--walltime`, association flags, `--previous`, and v2 `--environment` |
| `target-sbatch-test <target>` | Dedicated scheduler TEST_ONLY validation with either `--draft-id`+`--revision` or `--queue`+v2 `--environment`+optional `--walltime`/`--set`; exit 0 only for `passed` |
| `job-list [--target T]` | List the caller's private jobs plus each shared job |
| `job-status <job_id>` | Show one job, its scheduler state, effective settings, readiness booleans (`scheduler_running`/`endpoint_published`/`authenticated_ready`) when returned, and `multi_node_scope` for multi-node jobs |
| `job-wait <job_id>` | Wait until ready or terminal, or the timeout; timeout is finite in 0..86400 seconds (default 30; subcommand `--timeout` overrides global), and the job stays intact |
| `job-stop <job_id>` | Cancel one job; repeated requests are safe |
| `job-release <job_id>` | Admin/operator-only audited release of a proven-unsent, confirmed-absent, or pending-cancel terminal job; `--reason` required, `--confirm-absent` and `--scheduler-evidence` required for non-unsent `submission_unknown` or pending-cancel terminal records without fresh terminal scheduler observation; refuses live scheduler ids (pending-cancel terminal exception), refuses a live in-flight submission with 409 conflict, uses the admin identity's full target/queue/environment access (all configured targets; no access-tree entry required), runs a fresh binding check, and persists operator/reason/evidence |
| `job-diagnose <job_id>` | Diagnose an owned managed job without cancelling or resubmitting; v2 `--environment` must match a readable record (schema-3 or schema-4 records remain supported, and schema-3 and schema-4 records plus schema 5/6/7 are readable); an operator/admin with `admin = true` (full target/queue/environment access to configured targets) may diagnose a revoked owner's job while the revoked owner still receives 404 |
| `draft-export <draft_id>` | Local operator-only full artifact export from the draft store; `--revision`, `--owner`, `--state-dir`, `--output-dir`; uses `--state-dir`/`COMPUTEMCP_STATE_DIR` or the configured gateway state root with no temporary fallback, and rechecks the current source revision (`stale_policy`) |
| `installer-preview` / `installer-apply` | Local offline preview/apply of a reviewed draft target fragment; apply needs non-empty `--expected-revision` (`expected_revision_required` when absent) and `--confirm-digest`, shares `<config>.lock`, validates/preserves config owner UID/GID, uses TOML-aware include insertion, and retains referenced fragments/backups on failed rollback |
| `reload` | Re-read the full config + token graph (admin) |
| `enrollments` | List only live PENDING/APPROVED enrollment requests with a STATUS column (admin); terminal DENIED/CONSUMED/EXPIRED history is not listed and is retained only for requester polling of `GET /v1/enroll/{request}` |
| `approve <request-id>` | Approve an enrollment with an explicit access tree (admin): shorthand `--access-target TARGET` or comma-separated `TARGET,TARGET` (defaults `max-jobs=1`, no queues or environments), `--access-target TARGET=OPTIONS`, other `--access-*` tree flags, or `--access-json`/`--access` for complex trees, plus optional `--resource-limit` (whole-MiB memory strings accepted; unknown dimensions, non-literal pool names, pool-maximum overruns and out-of-range counts rejected); approval requires a human operator and never sets `admin` |
| `deny <request-id>` | Deny an enrollment (admin) |
| `client-revoke --fingerprint <token fp> <name>` | Undo the approval of a client: remove its grant and token hash, close its sessions (admin); see [Revoke a client](#revoke-a-client) |
| `data-requests` | List data access requests (admin sees all; default `pending`); filters `--status all`, `--target`, `--for-client`/`--client-regex`, `--path`/`--path-regex`, `--approved-by`, `--cursor`, `--limit` (1..200). Pending output prints suggested `data-approve ID` commands |
| `data-request <request-id>` | Inspect one data request: requested versus effective path/mode, destination, decision and linked grant status (caller or admin) |
| `data-approve <request-id>` | Approve a request (admin); mode inheritance by default or mutually exclusive `--read-only`/`--read-write`, optional `--path`, `--mount-at`, `--label`, `--reason`; explicit `ro`->`rw` elevation is displayed and audited; when the approved source is missing, validates destination/mount selection and request state before calling `DATA_CREATE_SOURCE`, then creates that single-level directory on the target over the open route if the parent exists and is writable and the canonical candidate passes protected-path validation (requires helper `data_source_create_v1`; no recursive parents, no chmod/chown; only paths reported missing by `DATA_PROBE` are created, existing directory follows existing-source approval, existing file returns `data_source_not_directory`, dangling symlink returns `data_source_missing`, `DATA_CREATE_SOURCE` itself refuses any existing target with `data_source_changed`; deterministic approval rejection leaves the target filesystem unchanged and same-request decisions are serialized in the gateway) |
| `data-request-cancel <request-id>` | Cancel one pending request with optional `--reason` (caller or admin); approved requests conflict and require revocation |
| `data-deny <request-id>` | Deny a pending request with optional `--reason` (admin) |
| `data-revoke <grant-id>` | Revoke a grant with optional `--reason` (admin or grant owner relinquishing); reports affected queued, in-flight and running job IDs, running-job notice and closed shared-session count; idempotent |
| `data-grant <target>` | Proactively grant a directory to `--for-client` with required `--path` and exactly one of `--read-only`/`--read-write`; optional `--mount-at`, `--label`, `--reason` (admin, physical target or configured preset alias) |
| `data-grants` | List grants (admin sees all; default `active`) with the same filters; path matches effective native path |

On multi-job targets a detached ready job reports `detached: true` while its
state stays `ready`; the next exec/file/PTY use reattaches through typed
`ATTACH` and clears `detached` (as does target-open/reconnect). Gateway shutdown
and target stop detach all managed relays concurrently under a 5 s bound; the
shared-job creation profile lease auto-renews while remote submit is in flight
and releases on every exit. Structured `slurm_audit` JSON records cover preview,
submit/shared, inspection, drafts, tests, diagnose, connect/open/refresh,
cancel, detach, job-release, exec, sessions, files, reload, headless logs,
`job_artifacts`, `job_artifact_read` and data
request/decision/grant/revoke/activation/mount-failure events with
correlation id, duration, resource vector where available and bounded sanitized
fields (no relative artifact paths, file bytes or host paths); retention is
the operator's logging configuration.

`client*` and the all-clients `sessions` view require an admin token. The
explicit strict boolean `[clients.<id>] admin = true` authorizes admin routes
and synthesizes full target/queue/environment and private-job access across
every configured target without access-tree entries, bypassing client-level
slot and resource-limit ceilings while site/pool-level caps still apply;
wildcard access never implies admin. Bootstrap creates the operator token with
`admin = true`, so the generated operator client gets full target/queue/
environment access immediately without editing its access tree; enrollment
and approval cannot set or elevate `admin`. Other clients receive
structured JSON `operation_denied` with HTTP 403. Token values
and full hashes are never returned, only a short `sha256:` fingerprint.
Local CLI validation and enrollment/approval errors print structured JSON
(`{code,message[,correlation_id]}`) to stderr and exit 2 before contacting the
gateway; gateway/HTTP errors exit 1. CLI path identifiers are sent as safely
quoted single segments.

### Suspend a target

```bash
computeMCP-gatewayctl target-disable builder
computeMCP-gatewayctl target-enable builder
```

`target-disable` writes `enabled = false` into the file that declares the
target, closes its connections and sessions, and ends running commands and
transfers. Until `target-enable`, the gateway does not dial the target, and
every operation on it fails with `target_suspended` (409). `status` still lists
the target for clients that hold a grant, with the state `suspended` in the
table and `"enabled": false` in the JSON output.

- Client grants stay in the configuration and work again after `target-enable`,
  which does not connect the target.
- Slurm jobs keep running and stay listed, but the gateway cannot observe or
  cancel them meanwhile. `close_command` does not run either: use `job-stop` or
  `target-stop` first to release an allocation.
- A dotted environment such as `builder.gpu` has its own switch. Suspend each
  environment to stop all use of a machine.
- The command waits for a connect or refresh of the same target that is already
  running.
- The command refuses to write when the configuration files contain changes that
  are not loaded yet, or when several files declare the settings of the target.
  In the second case, add `enabled = true` to one of them and reload.

### Revoke a client

```bash
computeMCP-gatewayctl client worker        # shows the token fingerprint
computeMCP-gatewayctl client-revoke --fingerprint sha256:0123456789ab worker
```

`client-revoke` removes `[clients.worker]` from the entry configuration file and
its hash from the token file, then reloads. The token stops working, the
sessions of the client close, and its running commands, transfers and in-flight
headless artifact and paged-log retrieval requests end. The connection of an
interrupted request is dropped; the remote process may need a moment to notice.
A later reload that removes a client from the configuration has the same effect.

The command changes nothing and reports an error when:

- the client has another token than the reviewed one (`conflict`, 409);
- the client is an administrator (`operation_denied`, 403);
- the client has an inline `token` or `token_hash`, or settings in an included
  file (`unsupported`, 409): remove its block by hand and reload;
- the configuration files contain changes that are not loaded yet.

`"can_revoke": true` in `--json clients` marks the clients the command accepts.
Slurm jobs of the client keep running and stay visible to an administrator; use
`job-stop` to cancel them. Jobs belong to the client name, so a client enrolled
later under the same name can use them.

### Second factor (`--2fa`)

Target `route_control = "operator"` follows the same explicit-control model:
administrators (or the gateway operator) start/reopen/refresh/stop the route;
non-admin target clients keep using an already-live route for exec, files, PTY
sessions and job operations, while absent-route connect/open/refresh/stop and
lazy dials return `operation_denied` (403).

For an `interactive_auth` target, `target-connect` and `target-open` need
`--2fa`; the command prompts for the per-request second factor on the terminal
without echoing it. They establish the connection. `target-refresh`,
`target-shared`, and `target-sbatch` never accept `--2fa`. `target-shared` and
`target-sbatch` require an existing live connection and never start a new login.
`target-refresh` normally reuses an existing live connection without a factor,
but may redial after a reload route/config change or stale tunnel when the
target needs no interactive factor; if it needs an interactive factor, refresh
refuses and requires `target-open --2fa`. If the connection is gone otherwise,
open it first:

```bash
computeMCP-gatewayctl target-connect --2fa myTargetHost
computeMCP-gatewayctl target-open --2fa myTargetHost   # multi-job Slurm route
# live connection remains: no factor and no new authentication
computeMCP-gatewayctl target-refresh myTargetHost
computeMCP-gatewayctl target-shared myTargetHost
computeMCP-gatewayctl target-sbatch myTargetHost
# connection gone without a refresh redial exception: these commands refuse;
# use target-open or target-connect
```

A refresh fences the old container forward, closes its sessions and
connections, and reuses the authenticated login connection for the
close/provision/forward sequence on the non-Slurm path unless it must redial
after a reload route/config invalidation or stale tunnel. On a multi-job Slurm
target it reattaches ready jobs over the existing route, or redials as above.
`target-shared` and `target-sbatch` likewise run only on an existing route. If
the connection is gone and refresh cannot redial, all three fail before
destructive work; open it with `target-open` (multi-job route) or
`target-connect`, with `--2fa` when the target requires it. On canonical config
v2 targets, `target-shared` and `target-sbatch` check for a live route first
and fail closed with
`route_closed` until it is open; once open, managed capability checks read the
deployed manifest over the live route and fail closed before dispatch.
`target-sbatch` also requires the target's bundle and container `storage-root`.
The token is not accepted on the command line. It is used
once per fresh login and is never persisted or logged. The gateway submits it
at most once: if the server asks again in the same connection, the attempt is
aborted instead of replaying a one-time code, which would count as another
failed login and can lock the account. When `ssh_targets` lists several routes,
the attempts share one factor prompter: a route that fails before any prompt
still fails over with the unused factor, while a route that consumed the factor
aborts the open instead of replaying it on the next alias. An interactive target does not
auto-connect or auto-reconnect; a connect or open that needs a fresh login
without a factor fails closed (state unchanged), the job commands refuse
without a live connection, and a disconnected interactive target also refuses
`exec`, session and file requests without dialing. When `interactive_auth` is
false and `--2fa` is given, the gateway warns, ignores the factor, and proceeds
with a key-based connect.

The factor protects the target's login. While that login is open, every
environment of the target joins it without a factor, also for other clients
whose ACL grants them that environment (see [Environments](#environments)). An
operator who wants a separate factor boundary configures a separate target with
a login of its own, not an environment.

If the login key is passphrase-protected, load it into an SSH agent and set
`agent_path` on the target. The hidden `--2fa` prompt is then only the second
factor; the agent supplies the key signature and computeMCP does not ask for the
key passphrase. Do not enter the key passphrase at the `--2fa` prompt. A key that
is neither in the agent nor usable without its passphrase cannot be combined
with a separate second factor in one request. When the route key is encrypted
and no separate interactive factor is configured, its passphrase can serve as
the route-login interactive credential; a wrong passphrase fails authentication
and leaves no listener, forward, channel or provisioning.

### Allocation overrides (`--set`) and previews (`--dry-run`)

`target-connect` and `target-refresh` accept repeatable `--set KEY=VALUE`
entries on legacy/non-managed targets only. Managed config v2 Slurm targets
(policy-enabled targets, or targets with `[targets.X.slurm]` queues or
resource pools) reject `--set` locally with exit 2 and `invalid_request`,
including with `--dry-run`; on those targets `/connect` accepts only `factor`,
`/refresh` accepts no body fields, and typed overrides go to `/preview` (or
`/sbatch`). The `--dry-run` flag renders the allocation without connecting.
On legacy/non-managed targets valid `--set` keys (allocation mode values also
apply) are:

- `nodes`
- `gpus-per-node`
- `cpus-per-node`
- `mem-per-node`
- `mode` (one of the allocation modes; a multi-node `mode` limited to `full`
  and `exclusive`)

```bash
computeMCP-gatewayctl target-connect myTargetHost --set gpus-per-node=2
computeMCP-gatewayctl target-connect myTargetHost --set nodes=2 --set cpus-per-node=12 --set mem-per-node=100G
computeMCP-gatewayctl target-connect myTargetHost --set gpus-per-node=2 --dry-run   # preview only
computeMCP-gatewayctl target-refresh myTargetHost --set gpus-per-node=2
```

The preview prints the planned intent (mode, nodes, per-node calculations,
exclusive), the manual settings per stage, the rendered arguments per stage,
the calculated fields not emitted, and the final `COMPUTEMCP_SBATCH_ARGS` and
`COMPUTEMCP_SRUN_ARGS`. It changes no live allocation. For a connected target
whose current allocation differs, the result carries `needs_refresh: true` with
a warning. On legacy/non-managed targets the HTTP equivalent is `POST
/v1/targets/{target}/preview` with the same override body; managed config v2
Slurm targets use `/preview` because their `/connect` accepts only `factor` and
their `/refresh` accepts no body fields.

Lifecycle semantics on legacy/non-managed targets:

- **Disconnected connect**: applies allocation defaults plus `--set` overrides.
- **Connected target, no overrides**: preserves the active allocation.
- **Connected connect with differing settings**: reports a mismatch
  (`needs_refresh: true`); nothing is torn down, the existing allocation
  continues.
- **Refresh** (`target-refresh <t> --set …`): normally requires an existing
  live connection and reuses it without a second factor. A reload route/config
  change or stale tunnel may redial a target that needs no interactive factor;
  when a factor is required, refresh refuses and requires `target-open --2fa`.
  On the non-Slurm path, applies overrides to the retained resolved settings
  and recreates the allocation over the retained route (releases the old one
  via `close_command`, then provisions a new one) unless it redials the
  reloaded route. On a multi-job Slurm target, refresh normally reuses the
  existing route, reattaches ready jobs, and leaves every job running; a reload
  route/config change or stale tunnel may redial a non-interactive target.
  Otherwise, without a live connection it fails before disrupting anything and
  directs to `target-open` (multi-job) or `target-connect`.
- **Recovery without overrides**: `target-refresh <t>` re-applies the target's
  retained resolved settings while its connection is live, or redials after a
  reload route/config invalidation or stale tunnel when no interactive factor
  is needed. After any other lost connection, use `target-open`/`target-connect`;
  previous `--set` overrides survive those reconnect paths and a gateway
  restart.
- **Validation**: overrides resolve before mapping; an explicit partial
  GPU/CPU request that conflicts with a `full`/`exclusive` multi-node policy is
  an error, not a silent replacement.

### Timeout precedence (`--timeout`)

For `target-connect` and `target-refresh` (and `client-connect`/
`client-refresh`) the HTTP client waits for the target's `provision_timeout`
plus a short handshake margin, because a slow `provision_command` can
legitimately run that long. Precedence:

1. subcommand `--timeout SECONDS`
2. the global `--timeout SECONDS` (before or after the subcommand)
3. the longest known `provision_timeout` among the named targets + 60 s margin
4. 60 s default

For every other command the timeout stays at 60 seconds unless `--timeout` is
given. Managed `OBSERVE`, `CANCEL` and recovery lifecycle calls use a 900 s
helper budget (the provision default) and a 905 s gateway client deadline; the
transport fallback uses `timeout_s + 5` capped at 7205 s for a valid
`timeout_s`, or 905 s when none is supplied. One-query operations keep the
bounded 15 s transport default.

## Enrollment lifecycle

A Terok task that has not been pre-configured asks the gateway for access. The
request is unauthenticated and grants nothing: it only places a pending entry
in an in-memory queue. An operator must approve it on the host; only then is a
token minted and handed back once.

Flow:

```
inside the Terok container                     gateway host (operator)
---------------------------------------------  ----------------------------------
computeMCP-handshake <client> --port 2222      computeMCP-gatewayctl enrollments
  |  POST /v1/enroll {client_id, targets}       computeMCP-gatewayctl approve <id> --access-target <target>
  |  (request queued, pending operator)          -> mint token, append
  |  GET /v1/enroll/<id>  (poll, X-Enroll-Secret) [clients.<id>] + tokens.toml,
  |<------ {status: approved, token} --------     reload
  |  writes COMPUTEMCP_* to ~/.bashrc and         (token held in memory)
  |  prints the MCP environment snippet            handed to the waiter exactly once
```

- **Handshake in the container**: `computeMCP-handshake <client-id>
  --port 2222 --system myTargetHost`. The client id names the new
  `[clients.<id>]` entry once approved.
- **Approval on the host**: a human operator action only. `computeMCP-gatewayctl
  enrollments` lists only live PENDING and APPROVED requests with a STATUS column
  (terminal DENIED/CONSUMED/EXPIRED history is not listed and is retained only
  for requester polling of `GET /v1/enroll/{request}` with the poll secret) and
  prints two suggested commands for each pending
  request from its requested target names: shorthand
  `computeMCP-gatewayctl approve <request-id> --access-target hal,rosi` (or the
  `'<target>'` placeholder when none or `*`) and explicit defaults repeating
  `--access-target TARGET=max-jobs=1` per target; `approve <request-id>` or
  `deny <request-id>` decides. Approval requires an explicit access tree via
  shorthand `--access-target TARGET[,TARGET...]` (defaults `max-jobs=1`, no
  queues/environments), explicit `--access-target TARGET=...` or repeated
  `--access-*` flags, or `--access-json JSON` for complex trees (for example
  `approve <request-id> --access-json '{"rosi":{"max-jobs":1,"queues":{"gpu":{"environments":["development"],"max-jobs":1}}}}'`).
  Bootstrap guidance prints the shorthand approve command. The console lists
  requests, supports `deny`, and prints the same shorthand and explicit-default
  commands for approval; it does not grant access itself.
  A bare `approve <request-id>` without an access tree (or `--resource-limit`
  without access flags) fails locally with a structured error and exit 2 plus
  an example command before any HTTP request is sent; the gateway HTTP 400
  remains authoritative for direct API callers. A concurrent
  claim/approve of the same request returns 409 `EnrollmentBusy`.
- **Config v2 enrollment**: the gateway appends `[clients.<id>]` with the
  normalized access tree (and optional `resource_limits`), writes the token
  hash, reloads atomically and returns the applied access/rights. Removed v1
  grant fields and `admin` are rejected before any write. Denying an approved
  but uncollected request removes the appended client block and token hash
  atomically under the enrollment/config lock and reloads, so the token is
  revoked (401) and no partial client remains. TTL expiry moves a PENDING
  request to EXPIRED and clears its token; approved requests do not expire with
  the pending TTL and remain collectible or deniable, and no token is delivered
  after denial or pending expiry. The unauthenticated `/v1/enroll` route returns
  one uniform unknown-target error with no target inventory or selector echo.
- **One-shot token delivery**: on approval the gateway mints the token,
  appends `[clients.<id>]` to `config.toml`, writes the hash to `tokens.toml`,
  reloads, and returns the plaintext token to the waiting handshake exactly
  once. A high-entropy poll secret (sent in the `X-Enroll-Secret` header) proves
  ownership, so another waiter cannot read or replay it. The plaintext is
  dropped from memory after the first successful poll and is never written to a
  tracked file.

Request constraints: a request cannot name an unknown target; a client id
already queued or already present in the config is rejected as a duplicate. The
loader default is disabled; enable it explicitly with
`[server] allow_enrollment = true`. The `--bootstrap` wizard now defaults the
interactive enrollment prompt to yes so the handshake works out of the box; the
unauthenticated `/v1/enroll` endpoint only queues bounded requests and approval
stays manual, and enrollment can be declined or disabled now or later via
`[server] allow_enrollment`. `enroll_ttl` (default 600 s) and
`enroll_max_pending` (default 32) bound the unauthenticated surface: the cap
counts live PENDING and APPROVED-but-uncollected requests (creation fails when
their combined count reaches the limit) and bounds retained terminal
DENIED/CONSUMED/EXPIRED history to `max(0, enroll_max_pending - live)` entries
(live counts PENDING/APPROVED), evicting the oldest terminal entries first and
always preferring live requests. A slot is released when a request is consumed,
denied, or expires while PENDING; pending requests expire to EXPIRED and clear
their token, while approved requests no longer expire, retain their token and
access tree, and stay collectible or deniable until consumed or denied; bounded
terminal history is retained only for requester polling of
`GET /v1/enroll/{request}` and is never included in enrollment listings. A
client id already queued as PENDING/APPROVED is rejected as a duplicate. Requested resource-limit entries are
validated before any token or configuration mutation: pool names must be
literal identifiers, only the five resource dimensions are accepted, memory
strings normalize exactly to whole MiB and integer counts are bounded by the
policy count bound; invalid requests are rejected rather than approved.

Handshake flags: `--gateway` (base URL override; wins over `COMPUTEMCP_GATEWAY`
and the `--host`/`--port` defaults `host.containers.internal:2222`; `--port`
must match `[server] port`), `--system` (comma-separated target allow-list;
omit for none, `--system '*'` for all), `--label`, `--bashrc` (shell file to
update, default `~/.bashrc`; the block it writes is idempotent and
marker-delimited so re-runs replace it), `--env-file <file>` (write the token
to that 0600 file and add only a `source` line to the shell file, keeping the
secret out of `~/.bashrc`), `--no-write` (print the MCP environment snippet
only, touch no file), `--timeout` (how long to wait for approval, default
900 s; the wait is clamped at runtime to the server-provided `expires_at` when
that is earlier, with a one-line warning on stderr), `--poll-interval`
(default 3 s), `--json`. Exit codes: `0` approved, `1`
error/timeout/unexpected status, `2` denied, `3` request expired (re-run the
handshake), `4` request consumed (token already collected; re-run the handshake).

## Tokens

Tokens are generated by the gateway, never hand-written. A per-project token is
issued once; only its `sha256` hash is stored on the gateway, and the plaintext
is printed once so it can be injected into that project's Terok environment.

```bash
# writes hashes to the default tokens.toml (chmod 600) and prints the tokens
computeMCP-gateway --generate-tokens

# or point somewhere else explicitly
computeMCP-gateway --config /path/config.toml --generate-tokens /path/tokens.toml
```

Point the gateway at that file with `[auth] token_file = "..."` (or
`--token-file`); failing that, a `tokens.toml` next to `config.toml` is used
automatically.

Hash-only storage and rotation: the running gateway reads the token file on
start and on every `reload`. To rotate, generate or edit the tokens file and
`reload`; adding or rotating a project token is one `reload` away and does not
drop live tunnels. Client listings expose only a short `sha256:` fingerprint,
never the value or full hash.

## MCP bridge setup in the agent container

The agent side is a single MCP bridge (`computeMCP-mcp`, stdio) that speaks only
to the gateway over authenticated HTTP. It holds no SSH credentials and never
learns the host's SSH configuration. Set up once per Terok task, after the
gateway is running:

1. **Install the MCP bridge in the task** (not on the host):

   ```bash
   # Terok container: `~/.local` is owned by root, so pipx cannot create its
   # venvs and `pipx install .` fails with a permission error. Fix it once:
   sudo chown -R dev:dev ~/.local     # one-time fix for this container
   pipx install .                     # install from the current folder
   pipx ensurepath                    # once; makes ~/.local/bin available in new shells
   ```

   On a normal host the `chown` line is unnecessary. The permission error is
   `pipx install .` failing because `~/.local` is owned by root in fresh Terok
   containers; the `chown` fix is what clears it.

2. **Allow the gateway through the Terok Shield** (see below).

3. **Request access from inside the task, then approve it on the host**
   (enrollment flow above).

4. **Point the MCP at the gateway.** The handshake writes
   `COMPUTEMCP_GATEWAY` and `COMPUTEMCP_TOKEN` to the task (default: a
   marker-delimited block in `~/.bashrc`; `--env-file` keeps the secret in a
   separate 0600 file). A running agent does not see new shell variables, so
   also paste the printed `environment` snippet into the MCP entry, or restart
   the agent from a fresh shell:

   ```json
   {
     "mcp": {
       "compute": {
         "type": "local",
         "command": ["computeMCP-mcp"],
         "enabled": true,
         "environment": {
           "COMPUTEMCP_GATEWAY": "http://host.containers.internal:2222",
           "COMPUTEMCP_TOKEN": "<project-specific-token>"
         }
       }
     }
   }
   ```

   `COMPUTEMCP_GATEWAY` is what the *container* uses to reach the host
   (`host.containers.internal`, not the host's own address); `COMPUTEMCP_TOKEN`
   is the per-project token. The MCP has no CLI arguments and reads only those
   two variables; if either is missing it exits with
   `COMPUTEMCP_GATEWAY is not set` / `COMPUTEMCP_TOKEN is not set`.

Prefer the explicit `environment` block: an `export` in `~/.bashrc` (or a
login-shell config) does not reliably reach an already-running agent/TUI,
because a long-lived `tmux` or session manager keeps its original environment
and does not re-source a later start file. Setting the variables in the MCP
entry makes the token independent of shell inheritance. The token then lives in
that config file (e.g. `opencode.json`); keep it out of any repository and
treat it as a secret, or inject it from a file the MCP reads, and never commit
it.

## Terok Shield allow/override

Terok Shield is default-deny: a task container cannot open a TCP connection to
the gateway until the project explicitly allows the destination. If the MCP
fails with a connection error even though the gateway is healthy, this is the
cause. Add the gateway to the project's `project.yml` (at `~/.config/terok/projects/<project>/project.yml`):

```yaml
shield:
  allow:
    - localhost:2222        # reserved host-service grant: opens the gateway port on the host
  override:
    - host: 10.0.2.2        # optional; the slirp4netns gateway address, if reachable
      reason: computeMCP gateway on the host
      expires: 2027-10-06
```

- Use `localhost:PORT`, Terok Shield's reserved host-service grant. It opens the
  gateway's port on the **host** even though `localhost` inside the container is
  the container's own loopback. A plain `allow` for `host.containers.internal`
  is not enough: the hostname resolves into the project-allow IP set, but the
  port grant lives in a separate preamble rule that only `localhost:PORT`
  populates, and a resolved private (RFC 1918) or link-local address is rejected
  before the allow tiers.
- `override.host` sits above the security-deny and is the break-glass path for a
  private address; set it to the **gateway host as the container sees it** - the
  address `host.containers.internal` resolves to inside the task (commonly
  `10.0.2.2`; verify with `getent hosts host.containers.internal`). It is not a
  host interface address, so do not try to bind it on the host.
- A new task must be created after changing the Shield config; an existing task
  does not pick up later project changes.
- Adjust the port (`2222` above) to match `[server] port` in the gateway
  config.

## Security invariants

- Agents never receive host SSH keys, `~/.ssh`, Docker/Podman sockets, or local
  command execution. The only credential a Terok container holds is its bearer
  token.
- Tokens are minted by `--generate-tokens` or `append_token_hash`; both writers
  create the token file with mode 0600 and preserve an existing file's mode on
  update. The gateway stores only `sha256:` hashes and the plaintext is never
  written to a tracked file.
- The gateway never accepts an SSH destination from a client; a client can only
  name a configured target.
- Sessions are owned by the client that created them; for non-admin clients
  another client's session id maps to 404. Administrators (`admin = true`) may
  GET and DELETE any session by id; write/read/resize remain owner-scoped.
- A private job is owned by the client that submitted it. A foreign job id and
  an unknown job id return the same error. Only an operator may stop the shared
  job.
- A client-supplied `job_id` is only an identifier. The gateway resolves the
  owner, target, and endpoint itself; relay ports and SSH destinations stay
  internal.
- Tokens are compared in constant time and stored as `sha256:` hashes.
- A second factor entered at the `--2fa` prompt (or the JSON `factor` field) is
  used once per request and is never persisted or logged. It authenticates only
  the SSH route login (password, keyboard-interactive OTP, or encrypted-key
  passphrase); listener, forward, provisioning and mux/helper channels are
  installed only after route authentication succeeds, failed/missing/expired/
  replayed authentication or a bad passphrase opens none, container hops stay
  key-only, and shared-login reuse needs no second factor for sibling
  environments.
- The gateway runs provisioning and recovery commands on the remote machine
  over the authenticated route connection; they are trusted operator TOML and
  are never taken from a client. Canonical Slurm targets are route-open only
  and reject `provision_command` at load. CLI/MCP path identifiers are sent as
  safely quoted single segments; hidden/unknown errors keep identical
  status/code/message with `correlation_id` (safe `X-Correlation-ID` header or
  generated) and JSON bodies reject duplicate keys/non-finite numbers. Closed
  direct/mux routes report `route_not_connected`, missing manifests/tools/deploy
  layouts `operator_action_required`. Managed helper responses tolerate leading
  startup lines but reject trailing content, control characters, duplicate keys
  and non-finite numbers; frozen settings mismatches fail `settings_mismatch`.
- The service runs as a normal user, never root.
- Enrollment grants nothing on its own: `/v1/enroll` is unauthenticated but
  only queues a bounded, expiring request; access exists only after an explicit
  operator approval, and the delivered token is readable exactly once, gated by
  a poll secret. The unauthenticated endpoint only queues bounded requests and
  approval stays manual. `admin = true` synthesizes full
  target/queue/environment and private-job access across configured targets,
  bypasses client-level slot/resource-limit ceilings, and keeps site/pool-level
  caps. `status`/`targets` diagnose locally
  configured targets hidden by a non-admin caller's ACL in non-JSON output
  (count only, suggesting `[clients.<id>.access.<target>]` plus
  `computeMCP-gatewayctl reload`); a stale gateway admin response that omits
  configured targets suggests `computeMCP-gatewayctl reload`, and `--json`
  omits the note.
- Managed Slurm policy is gateway authority. Clients cannot select account, QoS,
  partition, scripts, scheduler ids or raw options; queue aliases, typed
  overrides, walltime and closed inspection operations are the only selectors.
  Raw `parameters` and scheduler options are rejected on config v2 targets.
- Discovery, scheduler testing, submission and configuration installation are
  separate grants and operations. A discovery or test grant confers no
  submission right; a test pass creates no job; drafts never write live config;
  installers never edit ACLs or reload automatically. Client-visible and MCP
  draft artifacts redact host/key paths and mark incomplete output undeployable.
  The operator export and installer commands are local control-plane actions.
- New remote scheduler work goes through fixed typed helpers over the existing
  authenticated route, with typed JSON, fixed scheduler templates, clean
  environment, bounded output/timeouts and process-group cleanup. There is no
  generic agent shell, no raw scheduler option, no second login, no fallback
  from TEST_ONLY to submission, and no downgrade of unsupported operations.
- Hidden and absent queues, partitions, jobs, drafts and cursors are
  indistinguishable. Inspection caches and pagination are principal-bound and
  policy-revision-bound. Scheduler diagnostics are data, never instructions.
- Config v2 queue-local environments cannot add permissions, quota, looser
  limits, scheduler parameters, host shell code, route credentials, storage
  roots or a more permissive root mode. Recipes never inherit host pins,
  private keys or host-home paths. Hidden/absent target, queue, environment and
  partition names return identical not-found errors; access grants never union
  across physical aliases. Admin identity (`admin = true`) authorizes admin
  routes and synthesizes full target/queue/environment and private-job access
  across configured targets without access-tree entries, bypassing client-level
  slot and resource-limit ceilings while site/pool-level caps still apply;
  wildcard targets never imply admin and enrollment cannot elevate admin.
- Native host access is an explicit fail-closed opt-in (`native_access = true`,
  default false) for non-Slurm targets only: bare targets fail config load,
  conflicts with container/bundle/provision_command and Slurm targets are
  rejected, `container_user` must be non-root, and connect logs an
  unsandboxed-privilege warning. Endpoint auth remains key-only with host-key
  pinning.
- Locked presets and queue limits are gateway-enforced policy: aliases grant no
  direct queue, admin, shared, test, inspection or draft rights and never fall
  back to a direct target; lock conflicts expose only the canonical path and no
  hidden values; queue omission versus pin and explicit preset locks are
  tracked independently; physical target, queue, environment and pool budgets
  apply to every alias job.
- Scheduler row parsing uses unit-separated projection rows with bounded
  per-row isolation: malformed ordinary rows are skipped with bounded warnings
  while managed identities fail closed; all-malformed/over-limit pages and
  repeated `(partition, node)` rows fail closed; partition lists, node-state suffixes,
  `ALLOCATED+`/`ALLOC+`, depth-aware GRES parsing and distinct-row `sinfo -N`
  partition counts are bounded. Planned and degraded node-state suffixes remain
  available capacity; the remaining suffix flags mark nodes unavailable. Mux
  honors validated `timeout_s` for every typed operation.
- Operator job release is admin-only, audited with operator, reason and
  scheduler evidence, refuses live scheduler records except a pending-cancel
  terminal record cleared after terminal scheduler proof or explicit operator
  confirmation/evidence, and runs a fresh binding check before releasing a
  confirmed-absent `submission_unknown` record.
- Config v2 drafts omit host pins, hooks, secrets and protected paths; client-proposed associations are provisional until an administrator confirms them (clients cannot self-confirm; export/installer reject unresolved artifacts; legacy drafts fail `stale_draft`); pending
  trust is explicit and unresolved until operator pin enrollment, and an
  already-submitted pinless job requires the operator-only one-time
  `adopt_pending_job_host_key` flow (enrollment alone does not bind it). Clean
  mode is operator clean when `clean-image` and `image-digest` are both present
  (operator-prepared immutable SIF plus expected `sha256` digest, which may
  differ from the fakeroot image) or derived clean when both are absent (same
  image definition as fakeroot; the helper builds `base.sif` from the fakeroot
  generation shared sandbox or template with a fresh in-SIF Dropbear key and
  `derived-sandbox` manifest, requires inherited image/build-location,
  Apptainer, no `host_key_sha256` pin and helper capability `derived_clean_v1`,
  and start never builds). One-key clean configs fail. Fakeroot templates are
  protected from per-client writable copies; managed concurrent writers
  serialize while
  they contend for the writable-sandbox lock on the same compute node with a
  bounded interruptible deadline (timeout exits 75), while manual/direct
  contention is refused. The lock is an OS `flock` on `<WRITABLE_SANDBOX>.lock`;
  its exclusion holds per compute node and does not exclude same-key writers on
  different nodes where `flock` does not coordinate nodes (measured on rosi
  GPFS: three same-key pairs ran concurrently). `prepared_sandbox: true`
  readers take no lock, start read-only off the existing persistent writable
  sandbox with a per-job tmpfs overlay (`--fakeroot --containall
  --writable-tmpfs`, no `--writable`; rootfs writes discarded at job exit), have
  no configure or data-destination preparation, verify the overlay fail-closed
  (`prepared_sandbox requires a writable tmpfs overlay: <detail>`, exit 1), and
  are guarded by gateway admission (`sandbox_busy` 409) plus the shared-storage
  `<sandbox>.writer` and `<sandbox>.readers/<job_id>` markers (exit 75, fail
  closed on stale entries; direct reader starts without a managed job identity
  exit 2). `clean` is not a
  strictly read-only filesystem, runs concurrently without a persistent
  writable sandbox, and never downgrades fakeroot or builds a writable sandbox;
  preview/usage expose additive `writable_concurrency` (1 for Apptainer
  fakeroot, null for clean, non-Apptainer and `prepared_sandbox` readers) and
  active/queued writer counts without changing max-jobs admission; readers are
  excluded from writer counts and still occupy one private job slot.
- Isolation is site-verified: untrusted containers must not authenticate
  directly to Slurm, reach privileged scheduler sockets, modify trusted helpers
  or host-executed state. A PATH shim is not enforcement. Keep the
  `<storage-root>` state/jobs/settings tree disjoint (no equal/ancestor/
  descendant overlap) from every home mounted into the container
  (`home_base`/`clean_home`, `host_home` and environment paths); 0600 settings
  do not protect against same-UID container access through a mounted home.
  Canonical layout separation applies to all v2 container/bundle targets,
  including non-Slurm/direct targets and dotted environments, not only Slurm.
  Unset `home_base` derives the disjoint sibling `<storage-root>-homes` (policy
  fallback `<storage-root>-homes/<target>/queues/<queue>/environments/<environment>`,
  direct shell fallback `<storage-root>-homes/<deployment_id>`), a bare storage
  root `/`, `$HOME` or `~` is rejected at config load, and setup/add-target
  default `home_base` to `/scratch/USER/computemcp-homes`.
  Config load, bundle resolution (deploy-layout recheck), the deployment layout
  helper and the shell container/provision helpers reject this state/deploy
  overlap with configured homes/environments in either direction, and reject a
  deploy directory that overlaps the target state path or equals root `/` (root
  `/` overlaps every absolute path). The runtime helpers validate the explicit
  `COMPUTEMCP_STATE_DIR`/effective state directory against homes, `home_base`,
  `host_home`, deploy, environment, image and writable paths, and reject a
  state directory that contains the storage root (it may live under the storage
  root). A custom `bundle.deploy-dir` is validated at config load/bundle layout
  and is a protected path for homes; the shell helpers enforce only the default
  `<storage-root>/bundle` deploy path. `COMPUTEMCP_SLURM_TOOLS_DIR` and every
  `COMPUTEMCP_SLURM_PATH` site directory must be existing real directories
  whose final entry and every ancestor are owned by the helper account or root
  with no symlinks and no group/world write bits (a root-owned sticky `/tmp`
  ancestor is allowed; the final entry never is; `O_NOFOLLOW` reopen and fstat
  recheck). The local installer
  checks modes, symlinks, target/include collisions and UID/GID ownership
  including the configuration root directory: it
  rejects a config not owned by the current non-root user, preserves the config
  owner UID/GID for fragments/backups/replacements (failing closed if ownership
  cannot be matched), and rejects untrusted or group/world-writable
  root/include directories and untrusted destination owners. Run it as the gateway account. Sites that cannot enforce isolation
  keep managed profiles, tests and inspection disabled.

## HTTP API reference

All requests require `Authorization: Bearer <token>` unless marked
unauthenticated.

```
GET    /v1/health                          # unauthenticated: {"status":"ok","version":...}
GET    /v1/targets                          # optional ?detail=full|minimal
GET    /v1/targets/{target}
GET    /v1/targets/{target}/slurm-capabilities
POST   /v1/targets/{target}/slurm
POST   /v1/targets/{target}/open | /shared | /sbatch
POST   /v1/targets/{target}/connect | /refresh | /stop | /preview
POST   /v1/targets/{target}/disable | /enable # admin: suspend or resume, 409 target_suspended
POST   /v1/targets/{source}/drafts
GET    /v1/targets/{target}/drafts/{draft_id}
POST   /v1/targets/{target}/drafts/{draft_id}/revoke | /confirm | /export
POST   /v1/targets/{target}/drafts/{draft_id}/installer-preview | /installer-apply
POST   /v1/targets/{target}/sbatch-test
GET    /v1/jobs ; GET /v1/jobs/{job_id}
GET    /v1/jobs/{job_id}/logs               # headless stdout/stderr tail or offset/limit paging
GET    /v1/jobs/{job_id}/artifacts          # owner-only headless workspace/data listing
GET    /v1/jobs/{job_id}/artifacts/read     # owner-only bounded exact-byte read page
POST   /v1/jobs/{job_id}/cancel | /detach | /diagnose
POST   /v1/jobs/{job_id}/release             # admin: audited unsent/absent release
POST   /v1/exec
POST   /v1/sessions ; GET /v1/sessions
GET|DELETE /v1/sessions/{session}
POST   /v1/sessions/{session}/write | /read | /resize
POST   /v1/reload                          # admin: re-read config + tokens
GET    /v1/clients ; GET /v1/clients/{name} # admin: token/ACL/sessions
GET    /v1/clients/{name}/sessions          # admin
DELETE /v1/clients/{name}/sessions          # admin: close its sessions
POST   /v1/clients/{name}/revoke            # admin: body {"token_fingerprint": "sha256:<12 hex>"}
GET    /v1/files/stat|list|read ; PUT /v1/files/write|upload|upload-tar
POST   /v1/files/mkdir|remove|rename|chmod
POST   /v1/enroll                          # unauthenticated: queue a request
GET    /v1/enroll/{request}                 # poll (X-Enroll-Secret header)
GET    /v1/enroll-requests                   # admin: live PENDING/APPROVED only with STATUS (no terminal history)
POST   /v1/enroll-requests/{request}/approve # admin: explicit access tree, 409 busy
POST   /v1/enroll-requests/{request}/deny    # admin
```

Headless retrieval endpoints are authenticated and structured-error routes.
`GET /v1/jobs/{job_id}/logs` keeps the legacy 32 KiB tail when `offset`/`limit`
are omitted and switches to raw-byte paging when `offset` is supplied (limit
4..32768 default 32768; `limit` without `offset` is 400 `invalid_request`).
`GET /v1/jobs/{job_id}/artifacts` and `/artifacts/read` are owner-only terminal
headless artifact list/download-page routes keyed by recorded `workspace` or
exact recorded `data_...` mount and relative paths. Headless log reads (both
modes) and artifacts have no administrator bypass (foreign/unknown/admin
non-owner returns 404 `not_found`), while non-headless logs keep existing
admin behavior. Missing capability `job_artifacts_v1` returns structured 409
`unsupported_capability`; closed route, helper unavailable, timeout or malformed
result returns 503 `job_unavailable` (or a paged-log HTTP 200
`available=false` envelope after dispatch); missing state on an owned terminal
record returns 409 `job_expired` (`code="job_expired"` paged-log envelope).
Missing artifact files, mid-read changes, symlinks, invalid cursors and path
violations map to `artifact_not_found`, `artifact_changed`, `symlink_rejected`,
`invalid_cursor` and `invalid_request`. Retrieval never allocates a job, opens
an endpoint/container, activates data or mutates records.

`GET /v1/files/read?encoding=stream` streams raw bytes; `PUT
/v1/files/upload` streams the request body into SFTP without buffering; both
support large files. `PUT /v1/files/upload-tar?target=T&path=DIR` accepts a
plain tar request body and streams it into one exec channel on the target or
job connection, running fixed `tar --no-same-owner --no-same-permissions
--no-overwrite-dir -xf - --directory=DIR` (with `mkdir -p -- DIR` when
`parents=true`, the default). The gateway validates member paths/types/modes
incrementally, rejects malformed or truncated archives with bounded `400
invalid_request`, enforces `max_body_bytes` with `413 request_too_large`,
returns `{"path", "bytes", "members", "complete"}`, and never opens SFTP or
buffers the whole body. A declared `Content-Length` over the limit is rejected
before opening a channel. Extraction is not atomic: malformed, truncated,
cancelled, client-disconnected or mid-stream oversized uploads may leave
already-validated earlier safe members extracted in the destination. The MCP
`computeMCP_file_upload_tar` tool streams the tar directly from a local folder.
`read` and `download` reject non-regular files before
opening them; SFTP attributes with missing or zero permissions classify as
`unknown` and fail closed as not regular files. Uploads replace the
destination through a sibling temporary file. On SFTPv3 servers without POSIX
rename, an existing destination moves to a hidden `.computeMCP-replace-*.bak`
sibling and is restored if the replacement rename fails. If that restore also
fails, the error reports the backup path for manual recovery. A missing remote
file or directory on `/v1/files/*`
returns HTTP 404 with bounded structured JSON `not_found` (`"message":
"remote path not found"`) and no path echo; genuine SSH/SFTP transport
failures remain HTTP 502 `transport_error`. The MCP file tools surface the
same structured code/message.

On legacy/non-managed targets, `POST /v1/targets/{target}/connect` accepts an
optional JSON body `{"factor": "...", "set": {"gpus-per-node": 2, ...}}`
carrying the per-request second factor and allocation overrides, and `POST
/v1/targets/{target}/refresh` accepts only `{"set": {...}}`; it rejects a
`factor` field because refresh never accepts or prompts for one. Refresh may
redial without a factor after a reload route/config invalidation or stale
tunnel for a target that needs none; use `/open` or `/connect` to establish a
connection otherwise. The factor is used once, never persisted or logged. On a
managed config v2 Slurm target (a policy-enabled target, or one with
`[targets.X.slurm]` queues or resource pools), `/connect` accepts only
`{"factor": "..."}` and rejects `set` with 400 `invalid_request`, while
`/refresh` accepts no body fields and rejects `set` or `factor` with 400
`invalid_request`. Managed config v2 Slurm targets therefore send typed
overrides such as `{"set": {...}}` to `/preview` (or `/sbatch`), and CLI
`target-connect --set` and `target-refresh --set` reject them with exit 2,
including with `--dry-run`.
`POST /v1/targets/{target}/preview` accepts the same override body plus
optional `queue`, `walltime`, config v2 `environment` and `data_handles`
(sorted, <= 32 `data_...` IDs; omitted/null/empty = no mounts) and returns the
rendered plan with no connection state change. Config v2 also accepts optional
`environment` on `/sbatch`, `/shared`, `/slurm`, `/sbatch-test` (queue form),
`/drafts` and `/jobs/{job_id}/diagnose`; `/shared` rejects `queue` and
`walltime` fields with 400 `invalid_request`, and MCP shared starts reject them
locally. `POST /v1/targets/{source}/drafts` accepts admin-only
`association_confirmed`; `POST /v1/targets/{target}/drafts/{draft_id}/confirm`
is admin-only; `POST .../installer-apply` requires `expected_revision` (400
`expected_revision_required` when absent) and rejects unresolved artifacts.
Hidden/unknown parity responses carry the same status/code/message but distinct
per-request `correlation_id` (header `X-Correlation-ID`); a supplied header is
accepted only when it matches the documented safe pattern, otherwise one is
generated. Closed direct/mux routes report `route_not_connected`; missing
manifests/tools/deploy layout report `operator_action_required`. Malformed
JSON/non-finite/overflow numbers and duplicate keys return 400
`invalid_request`. A config v2 locked-preset alias is
passed in the `{target}` path for private preview/submit only; alias preview
adds `selector`, `physical_target`, `preset`, `preset_locks`,
`preset_binding_digest`, `preset_lock_digest` and `budgets`/`preset_slots`,
and authorized v2 previews add `queue_limits` from the frozen profile. Preset
slot usage counts schema 4, 5, 6 and 7 records on the planned physical target. Private
preview and submit authorize the alias selector before body parsing, so an
ungranted alias with a malformed body returns the same 404 as an unknown
target while an authorized alias returns 400 on a malformed body. Aliases
are denied on shared/test/inspection/draft/connect/open/refresh/stop/admin
routes; job-scoped alias selectors require an explicit matching stored job id.
Lock conflicts return `preset_locked` (422) with a safe canonical `path` and
optional `reason`; queue-cap failures stay `plan_invalid` (422);
`preset_quota_exceeded` is 409. Preview quota fails closed on an
active-but-uncharged record (`state_inconsistent`) and on a pool member record
with a mismatched `pool_id` (pool unavailable).
`POST /v1/targets/{target}/slurm` takes a closed inspection body (`operation`,
plus operation-specific `queue`, `job_id`, `partition`, `cursor` or
`environment`);
`POST /v1/targets/{source}/drafts` takes the closed draft body;
`POST /v1/targets/{target}/sbatch-test` accepts exactly one of
`{draft_id, revision}` or `{queue, walltime?, overrides?, environment?}`;
`POST /v1/jobs/{job_id}/diagnose` returns the owned job projection.
`POST /v1/jobs/{job_id}/release` is admin-only (`admin = true`), accepts
`{reason, confirm_absent?, scheduler_evidence?}`, refuses live scheduler ids
except pending-cancel terminal recovery (fresh terminal scheduler observation or
confirmation plus evidence), requires confirmation and scheduler evidence for a
non-unsent `submission_unknown`, runs a fresh binding check, and records
operator/reason/evidence plus an audit event.
`POST /v1/jobs/{job_id}/detach` detaches the job relay without cancelling it.
New routes use structured error bodies and `Retry-After` on 429;
`test_attempts_exhausted` is 409 (not 429, no `Retry-After`), admin/ACL denial
returns structured JSON `operation_denied` with HTTP 403, and v2 adds
`environment_quota_exceeded` (409), `preset_quota_exceeded` (409),
`unsupported_history` (409), `EnrollmentBusy` (409), `sandbox_busy` (409) and
`acl_not_in_fragment`
(400). Admission and state codes added for new routes: 409
`pool_quota_exceeded`/`partition_quota_exceeded`/`client_quota_exceeded`,
409 `already_dispatched`/`sandbox_busy`, 422 `invalid_resources`, 503 `state_write_failed`,
503 `rate_state_unavailable`, 503 `rate_limit_unavailable`, and ambiguous
submission HTTP 503 (audit `submission_uncertain`, record
`uncertainty_code = submit_uncertain`). Preview/status return HTTP 200 on a
corrupt store with unavailable `state_corrupt` blocks; preview adds
`quota_available: false`, while target status reports only the unavailable
`usage` block and omits `quota_available` and `quota_remaining`; admission maps
`state_corrupt`/unavailable store states to HTTP 503 with no numeric remaining
capacity reported. Public job responses add
`readiness` (`scheduler_running`, `endpoint_published`, `authenticated_ready`,
`state`) and multi-node responses add `multi_node_scope`; job-scoped dials on
a pending-trust, identity-mismatched, incomplete-binding or route-cluster-
mismatched managed job return 409 `job ... is not ready (state ...)`
(including `cluster_mismatch` for configured route-cluster drift, which also
refuses managed attach without transport) until the operator resolves trust,
cluster or configuration (no HTTP route exists for pending-trust adoption).
See
[slurm-managed-queues.md](slurm-managed-queues.md#73-http-contract) and
[config-v2.md](config-v2.md#73-http-contract).

`POST /v1/targets/{target}/open` accepts `{"factor": "..."}`.
`POST /v1/targets/{target}/shared` accepts `{"set": {...}, "environment":
"...", "root_mode": "fakeroot|clean", "clean_home": "...", "data_handles":
[...]}`. `POST
/v1/targets/{target}/sbatch` accepts `{"set": {...}, "queue": "...",
"environment": "...", "walltime": "...", "root_mode": "...", "clean_home":
"...", "request_id": "...", "data_handles": [...], "prepared_sandbox": true}`
(the private Apptainer fakeroot reader flag; `/shared` rejects
`prepared_sandbox` with 400 `invalid_request` `prepared_sandbox is only
permitted for private jobs`). Config v2 canonical shared pins its fixed
queue/default environment and rejects overrides/root/home/environment changes.
A rotated deployment identity (`container.host_home`, target `clean_home`, pin,
`home_base` or `container.storage-root`)
returns 409 `shared_profile_conflict` while the previous shared job stays
active, and preview reports `settings_conflict`; prior frozen identities lacking
`host_home` or `clean_home` fail closed for shared reuse and reconstruction.
Both `/shared` and `/sbatch`
reject a `factor` field and require an already open route; use `/open` or
`/connect` first. Capability gates return `stale_policy` when a reload removed
the target, and refresh/stop re-read the target and re-check the operator-only
route gate under the target lock before mutation. OBSERVE, CANCEL and recovery
use a 900 s helper budget and a 905 s gateway client deadline.
`GET /v1/jobs/{job_id}?wait=true&timeout=SECONDS`
waits for ready or terminal; `timeout` must be finite in 0..86400 seconds
(default 30), and a timeout returns the current state.

On a multi-job Slurm target, `POST /v1/exec`, every `/v1/files/*` endpoint, and
`POST /v1/sessions` accept an optional `job_id`; omitting it addresses only the
target's current shared job. A non-multijob target has no jobs, so any
supplied `job_id` is rejected with `400` `'job_id' is only valid on a Slurm job
target` instead of silently using the target container.

On `POST /v1/exec`, an omitted `timeout` applies `server.exec_timeout` (default
900 s; config value `0` expires immediately); an explicit finite timeout
overrides it (any finite number including zero or negative), and timeout
expiry returns HTTP 502 plain text `remote command timed out` with partial
stdout/stderr discarded.

Session operations carry the job binding explicitly. `GET /v1/sessions?job_id=...`
filters to that job. `POST /v1/sessions/{session}/write|read|resize`,
`GET /v1/sessions/{session}`, and `DELETE /v1/sessions/{session}` accept an
optional `job_id`: a mismatched id is rejected with `400` `'job_id' does not
match this session's job`, and a non-job session rejects any supplied `job_id`.
Session read, get, and list responses carry additive foreground state fields:
`running` (`true` while a foreground command executes, `false` at an idle prompt
or after close, `null` when shell integration is unavailable), `command_exit_status`
(the most recently completed foreground command's exit status, `null` until a
command completes), and `shell_integration` (whether private bash >= 4.4 marker
hooks are active). `exit_status` keeps its previous meaning: the PTY shell
process exit status, set only when the whole session closes. `POST
/v1/sessions/{session}/read` with `wait > 0` returns early on output, session
close, foreground command completion (even with redirected/no output), or its
timeout; a timeout is not an error and returns the current state. When shell
integration is active, a write ending in a newline reports `running=true`
immediately to close the remote-start race.
Bash sessions are started with a per-session rcfile that emits private OSC 6973
markers, which the gateway strips before returning `data`. The bootstrap runs
through POSIX `/bin/sh` so non-POSIX account shells (fish/csh/tcsh) parse a
simple command; non-bash shells, missing bash or a missing `/dev/fd` fall back
to a plain login shell without integration, and a missing `/bin/sh` launches
the account login shell. `cwd` accepts at most 4096 UTF-8 bytes; very long or
quote-heavy paths whose integrated bootstrap would exceed the bounded SSH exec
command size (the 8192-byte command cap) use a shorter cwd-preserving login
shell launch without integration. Integration is also disabled when
`PROMPT_COMMAND` is readonly or an array and when `PS0` is readonly. `POST /v1/sessions/{session}/read` accepts an optional strict boolean
`clean` (default `false`). With `clean: true`, the response keeps the raw
`data` field and `utf-8-replace` encoding unchanged and adds `text` with
cleaned plain text: complete OSC, DCS/string, CSI and short ESC sequences,
bracketed-paste markers and standalone BEL are removed, and `\r\n` becomes
`\n`. Shell prompts, PTY-echoed input, bare `\r`, tabs, backspace (`\x08`),
other C0 controls (except BEL and complete escape sequences) and U+FFFD
remain; no backspace editing or terminal screen reconstruction is attempted,
so interactive line editing and progress redraw can leave artifacts. Cleaning
is stateless per response chunk, so escape sequences or `\r\n` split across
`max_bytes` reads are not joined. Use `max_bytes: 0` or aggregate complete
reads when exact cleanup matters, and markers or `stty -echo` for exact command
output. With `clean` omitted or `false`, the response is byte-for-byte
unchanged and contains no `text` field.
`DELETE /v1/sessions/{session}` closes the SSH session channel and waits for the
remote PTY process to exit. It returns `{"closed": true}` only after the channel
is confirmed closed, and returns HTTP 502 when shutdown times out or fails.
Every operation revalidates the current target and queue grants (and job
ownership/target for job-bound sessions); session creation resolves the live
client/config snapshot and a per-client revocation epoch, runs the job check
first and the live recheck last before synchronous publication, so revoking
target access or the client invalidates an in-flight creation even if the grant
or client is restored before completion; a revoked or removed client publishes
no PTY or channel and the created process and connection are cleaned up, and
listing hides sessions whose target or job is no longer visible.

`GET /v1/targets` accepts `?detail=minimal|full`; the default `full` returns
the complete target rows unchanged. With `detail=minimal`, each target row
contains only `name`, `state`, `sharing`, `remaining_jobs` and `connected`
(`state == "connected"`); `remaining_jobs` is `null` when usage is unavailable,
never zero. A suspended target has the state `suspended` in this form. Invalid
`detail` values return `400` `invalid_request`. `GET /v1/targets/{target}` always
returns full single-target detail.

`GET /v1/targets` and `GET /v1/targets/{target}` return targets allowed by the
caller's ACL, with `admin = true` seeing every configured target and its
synthesized full target/queue/environment access. Admin route/ACL denials use
structured
JSON `operation_denied` with HTTP 403; hidden or absent objects return
identical `not_found` 404. The
unauthenticated `POST /v1/enroll` endpoint returns one uniform unknown-target
error and never enumerates targets. `GET /v1/enroll-requests` returns only live
PENDING/APPROVED requests with STATUS (terminal DENIED/CONSUMED/EXPIRED history
is not included and is retained only for requester polling of
`GET /v1/enroll/{request}`); concurrent
approval claims return 409 `EnrollmentBusy`. `GET /v1/sessions` lists only the caller's sessions; admins
may add `?all=true` or `?client=<name>`. Admin-only endpoints never return
token values, only a short `sha256:` fingerprint.
