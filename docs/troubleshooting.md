# Troubleshooting

Symptoms mapped to the most likely cause and the fix. For configuration
details see [configuration.md](configuration.md); for the provisioning bundle
and the `provision_command` contract see [provisioning.md](provisioning.md);
for managed Slurm queues, inspection, drafts and validation see
[slurm-managed-queues.md](slurm-managed-queues.md).

## Reading `last_error` and target status

Before changing anything, read the state:

- **`computeMCP-gatewayctl status [target]`** (or the console `status`) shows
  each target's state, active route, session count, the announced
  `provisioned_endpoint` (when a container target has an endpoint), and
  `last_error`.
- **`GET /v1/targets/{target}`** carries the same detail for one target.
- **`last_error`** is the gateway's own failure record for a target. Provision
  and connect scripts run on the remote over the route connection, so the
  gateway captures their output: when `provision_command`, `close_command`, or
  `connect_command` fails, its **stderr is embedded in `last_error`**. Checking
  it is the first step for every `disconnected` target.
- The MCP layer surfaces the gateway's HTTP status code as-is, so a `502 Bad
  Gateway` in `computeMCP_exec` / `computeMCP_file_*` output maps to a
  gateway-side dial failure on the table below.
- `provisioned_endpoint` shows the address the gateway currently dials (the
  container's published loopback host:port, or the allocation relay's local
  port); `null` means no endpoint is active.

## Symptom table

| Symptom | Cause | Fix |
| --- | --- | --- |
| Target is `connected` but every `exec`/file call fails with `502` | The container dial is refused by the container's sshd. Docker enforces `AllowUsers <container_user>` (key-only); Apptainer's Dropbear serves the account the sandbox was configured with. An explicit `container_user` that does not name an account the container has is rejected; the dialed account is `container_user`, or the `COMPUTEMCP_SSH_USER` override, or `ubuntu`, never the route `user` | Make `container_user` name the in-container account (the bundle default is `ubuntu`); unset it to get the helper default. For Apptainer the sandbox account is renamed to it on the next `configure`/`target-refresh`, so an explicit name works there too. Then `target-refresh <t>`. The route `user` (login) is fine as is; keep `container_user` in sync with the account the container was built for |
| Concurrent file reads (`GET /v1/files/*`) intermittently fail with `502` and the message names the `SFTP subsystem`, `Session request failed`, or `MaxSessions` | The remote sshd caps session channels per connection, and a burst of file operations on one shared connection exhausts that budget. The gateway serializes SFTP opens, retries transient failures, caps open SFTP channels at 8, and drops the cached connection after the retries are exhausted | Retry the call; the next request dials a fresh connection. On targets with a low `MaxSessions`, set `connect_mode = "dedicated"` so each file operation gets its own connection |
| Fresh bundle deploy fails with `bundle deploy ... failed: open failed`, or `No such file` during the upload | Two route-side conditions. `No such file` comes from SFTP directory creation; `open failed` is the login sshd refusing a session channel while the SFTP channel is still open. A login node can cap session channels per connection (`MaxSessions 1`, as on Frontier) | Use a build with the awaited SFTP close and the channel retry, then `target-connect --2fa`. The gateway creates the deploy directory over the exec channel first. Workaround: create the directory by hand, copy the bundle with `tar` over ssh, and pin it with `auto-deploy = false` |
| Repeated `target-connect --2fa` failures, then the account is locked ("banned") | A one-time code was replayed or reused: an expired code, or the same code on a second attempt. Older builds answered up to three prompts with the same secret, so one bad attempt could count as several failed logins | Generate the code immediately before the request, enter it at the hidden
`--2fa` prompt, and use it once. Current builds submit the factor at most once and abort on a re-prompt. Wait for the lock to clear or ask site support, then verify the token with a plain `ssh` login before retrying through the gateway |
| Route login needs a key passphrase and a separate second factor | computeMCP uses one per-request secret; the legacy path treats `--2fa` as the key passphrase or the interactive factor, not both | Load the route key into an SSH agent, set `agent_path` on the target, and enter only the second factor at the `--2fa` prompt. A key outside the agent cannot combine its own passphrase with a separate 2FA token |
| `pip install`, `apt`, or `git clone` on a compute node hangs or times out | Compute nodes commonly have no outbound internet even when DNS resolves. `curl https://pypi.org` times out from the target container | If the target has egress, install directly. Otherwise download on the login node or in the Terok container, upload with `computeMCP_file_upload`/`computeMCP_file_upload_tree`, and install with `python3 -m pip install --no-index --find-links DIR --target DIR2`. See the `computeMCP` skill section "Offline installs" |
| `connected` + `502`, or the dial cannot reach the container at all | Stale endpoint: on a Slurm target the allocation was recycled or lost a node; on Docker a daemon restart re-published the container on a new ephemeral host port | `computeMCP-gatewayctl target-refresh <t>` re-runs provisioning, follows the new node/port, and refreshes the recorded endpoint (the helper queries the live published port instead of trusting its cached mapping). On a recreate, also update `host_key_sha256` (see "Host key not trusted" below) |
| Target fails to connect: `no host-key verification` / `Host key is not trusted` | Missing pin or stale pin: the container was recreated (new sshd host keys), or `host_key_sha256` is still a placeholder | Read the new fingerprint from the container and set `host_key_sha256` (+ `host_key_algorithms`), then `target-refresh <t>` |
| Target fails to connect: `Host key is not trusted for host` | Route or container key pin mismatch after recreate, or the alias now reaches a different sshd | Same as above; verify with `ssh-keygen -lf` on the key the gateway dials. Remember the pin covers the container sshd at the forwarded endpoint, not the login node |
| Route connects, but the container never starts ("container not built") | Missing `[targets.X.bundle]` block (and no manual `provision_command`): the gateway connected the route but is not told to build the container | Add the `[targets.X.bundle]` block (with `container.storage-root` or `bundle.deploy-dir`), `reload`, then `target-connect <t>`; see [provisioning.md](provisioning.md) |
| Bundle target fails to deploy: missing client key / missing deploy directory | Requires `client_public_key` or `client_key`, and a deployment location | Set the key path and either `bundle.deploy-dir` or `container.storage-root`; login and compute nodes must see that location |
| "Route works but nothing listens" (the provisioned endpoint never answers) | The container is not running (a stopped container keeps its files but has no listener), or the published/fetched port no longer matches the state the helper recorded after a start | Check on the remote: `docker ps -a` / `apptainer instance list`. To bring the container back automatically, set `connect_command` (a trusted remote script such as the shipped `scripts/ensure-container.sh`, or the bundle's own start path); otherwise start it by hand and run `target-refresh <t>` |
| Handshake cannot reach the gateway (connection refused/timeout from inside a Terok task) | Terok Shield is default-deny: the task cannot open the gateway endpoint until the project allows it | Add the reserved `localhost:<port>` host-service grant to the project's `project.yml` `shield.allow` (e.g. `localhost:2222`) and create a new task; a `host.containers.internal` allow alone does not open the port. See operations.md, "Terok Shield allow/override" |
| MCP tools fail with `COMPUTEMCP_GATEWAY is not set` / `COMPUTEMCP_TOKEN is not set` / `invalid token` | `COMPUTEMCP_GATEWAY`/`COMPUTEMCP_TOKEN` are missing from the MCP process environment, or a stale/rotated token | Re-run the handshake (or set the token per project); after a rotation, `reload` the gateway. A running agent does not see later `export`s, so paste the `environment` block into the MCP entry or start the agent from a fresh shell; see operations.md, "MCP bridge setup in the agent container" |
| `pipx install .` fails with a permission error in a fresh Terok container | `~/.local` is owned by root in Terok containers | `sudo chown -R dev:dev ~/.local` once |

## Multi-job Slurm targets

These symptoms apply to a target with both `[targets.X.slurm]` and
`[targets.X.bundle]`, where the route and the jobs are separate.

| Symptom | Cause | Fix |
| --- | --- | --- |
| `400` `'job_id' is only valid on a Slurm job target` | The target is a legacy/non-multijob container with no jobs, or a legacy session was given `job_id` | Omit `job_id` for that target; use `job_id` only with a target that has both `[slurm]` and `[bundle]` and an active job |
| `target-open` succeeds but an exec or file call returns `job not found` or `job ... is not ready` | The route is open. `job not found` means no shared job exists. `is not ready` means the shared job is pending, starting, stopping, or terminal. Route state and job state are independent | Start or reuse the shared job with `target-shared <t>`, or submit a private job and address it by `job_id`. Then `job-list` and `job-wait` |
| `target-connect` returns `pending` and container SSH is not yet available | On a multi-job Slurm target, connect means open the route and get or create the shared job. A queued Slurm job can stay pending for hours | Keep the `job_id` and call `job-wait <job_id>`. Do not submit again or repeat connect in a loop |
| `job-wait` times out | The timeout is a wait bound, not a job failure. The Slurm job stays intact | Call `job-wait` again, or `job-status`, with the same `job_id` |
| `target-stop` or `target-refresh` did not cancel a job | `target-stop` detaches the route; `target-refresh` reuses the live route and reattaches ready jobs. Cancellation is a separate job operation | Call `job-stop <job_id>` |
| A running job is unreachable after the route connection dropped and was reopened | The login-node relay may have stopped or moved its loopback port with the old route | Reopen the route with `target-open <t>` (with `--2fa` when required). The gateway re-runs the job's attach stage, updates the endpoint/generation on the existing record, and keeps the original owner and quota slot |
| A private submit is rejected with a quota error | The client reached its per-target private-job limit. Pending and uncertain jobs count | Wait for a job to finish, stop one with `job-stop`, or ask the operator to raise `job_limits`. The shared job consumes no slot |
| `target-shared` returns the existing `job_id` with `settings_conflict` | The active shared job has different settings. The gateway never replaces it automatically | Use the existing shared job, or ask an operator to stop it and start a new one |
| A job stays `submission_unknown` | `sbatch` may have been accepted, but the gateway lost the acknowledgement. The record keeps its quota slot | Run `target-open <t>` to reconcile. A persisted scheduler id is queried directly. For a managed record without an id, the typed helper `OBSERVE` queries only the authenticated user's jobs with fixed squeue/sacct templates and matches the persisted `computemcp-<job_id>` job name and correlation-token comment; a unique match binds the id and keeps the charge, while zero, multiple or conflicting matches stay uncertain and retry through reconcile/poll/drain without resubmitting. Legacy targets keep the bundle adapter's `find_by_token` token lookup. If the job is definitely gone, do not resubmit; the record stays uncertain and holds its slot. Escalate with the token from `<state_root>/jobs/<job_id>/correlation_token` and the scheduler evidence |
| Job `exec` or file calls fail with `Connection lost` or `MaxSessions` on a multi-job Slurm target | The default `job_transport = "direct"` opens one direct-tcpip forward per active job, so the login node needs several forwarding channels per route connection | If the login node allows only one channel per connection (e.g. Frontier `MaxSessions=1`), set `job_transport = "mux"` on the target and reload |
| `route mux helper did not complete its version handshake: <detail>` | The helper exited before it answered. `<detail>` is the end of its stderr: for example an old Python, or `version mismatch` from a helper of another computeMCP version | Fix what `<detail>` names. A version mismatch clears once the route redeploys the bundle; check that `bundle.auto-deploy` is not `false` |
| `502` with `OPEN for '<job>' names no relay endpoint` or a connect error | The job has no relay endpoint yet, or its relay on the login node stopped | Run `job-status <job_id>`; `job-wait` until it is `ready`, or reopen the target |
| Gateway startup fails with `no durable job state root` | No `--state-dir`, no `COMPUTEMCP_STATE_DIR`, and no config file path to derive `<config-dir>/state` | Pass `--state-dir`, set `COMPUTEMCP_STATE_DIR`, or start with a config file. There is no temporary fallback |
| A stale shared `job_id` reports `terminal` or `job not found` | The shared job terminated, and a replacement has a new `job_id`. A stale id never selects the replacement | Re-run `target-shared <t>` (or `job-list`) and use the current shared id |
| A private job belongs to another client | Job ids are owner-scoped. A foreign id and an unknown id return the same error | Use your own `job_id`, or the shared job. An operator token can see owners |
| The preview shows `quota_available: false` | The client reached its per-target private-job limit, or the limit is `0` | Stop one job with `job-stop`, or ask the operator to raise `job_limits`. The shared job consumes no slot |
| `Apptainer 1.x or newer is required` or `Apptainer --fakeroot is unavailable` | The helper's startup probe rejected legacy Singularity, or the Apptainer install has no working fakeroot path | Install Apptainer 1.x or newer. Provide fakeroot through root, a setuid-root install (`starter-suid`), or unprivileged user namespaces. The probe runs before `build`/`configure`/`start` |

`target-open` and `target-connect` may require `--2fa` on an
`interactive_auth` target. A dry-run never prompts. `target-refresh`,
`target-shared`, and `target-sbatch` have no `--2fa`; they only work on an
existing live connection and never start a new login. If the connection is
gone, use `target-open` (multi-job route) or `target-connect` (legacy target),
with `--2fa` when required. The job commands fail with
`requires a live route connection; run 'target-open <target> first'` until
the route is open.

## Managed Slurm queues, inspection and validation

These symptoms apply to policy-enabled targets with a resource pool, queue
profiles, discovery/test policies or the typed helper bundle. Full reference:
[slurm-managed-queues.md](slurm-managed-queues.md).

| Symptom | Cause | Fix |
| --- | --- | --- |
| Configuration load or reload fails with unknown key, duplicate alias, or reference error | Any new policy table switches the merged configuration to strict closed-schema validation; fields, queues, pools, targets or grants may be misspelled or inconsistent | Read the error's field path. Check queue aliases, `default-queue`, `resource-pool`, `cluster-id`, known queue names in client grants, and that targets sharing a cluster reference the same pool. Fix the config and reload atomically; the previous valid configuration stays active. |
| `not_found` or 404 on a configured queue, discovery partition, job, draft or cursor | The object is absent, hidden by ACL/grant, or the request used a queue alias for a discovery filter or a physical partition for a queue filter | Use the granted queue alias for `partitions`/`jobs`, a discovery-authorized physical partition for `discover_partitions`/`own_associations`, and an owned managed job id for `accounting`/`diagnose`. An operator may need to add an explicit client grant. |
| `operation_denied` or 403 | Target access exists but the specific inspection operation, discovery field, test grant, queue grant, shared-create grant or pool limit is missing; or a legacy shared/profile rule applies | Check the permissions matrix and client grants. Discovery and test grants never confer submission rights. On profiled targets the default queue and shared queue need explicit grants. |
| `plan_invalid` or 422 | Requested resources, walltime, mode, overrides or association violate queue caps, node shape, full/exclusive rules, test policy or time bounds | Read the permitted bounds in the sanitized error. Reduce the request or ask the operator to change policy. No scheduler call was made. |
| `429` with `Retry-After`, `rate_limited`, `test_attempts_exhausted`, or minimum-interval errors | Rolling 60-second pool/principal rate limit, shared draft attempt budget or test minimum interval was reached | Wait the stated seconds. Do not busy-loop, create new drafts to reset limits or retry a failed test as a real submission. If the operator's reserved cleanup capacity is needed, use operator reconciliation/cancel paths. |
| `stale_policy`, `stale_draft`, `draft_expired`, `draft_revoked` or `draft_invalidated` | Configuration or policy changed after the plan/draft was created, or the draft expired, was revoked, was edited, or had a prior rejection | Preview again and create a fresh draft revision from current policy/inventory. Revalidate on submit. Do not retry a rejected test as `sbatch`. |
| `draft_incomplete` or redacted draft artifacts | Missing or ambiguous node shape, memory/time limits, billing association, proposed pool budget/membership, path collision, omitted hooks or redacted host/key values | Complete the listed operator decisions. Redacted artifacts are not deployable; use the local operator `draft-export` after review, then preview/apply the installer explicitly. |
| Test result is `rejected`, `inconclusive` or `unsupported` | Scheduler rejected the request, accounting/estimate evidence is unavailable or ambiguous, site/helper/test-only mode is unsupported, or output was malformed/truncated | Inspect `status` and sanitized `diagnostics`, not just HTTP success. A rejected GPU/GRES mapping may need a new draft revision with the approved alternate. Unsupported or unavailable means stop and ask the operator; no live fallback or second login exists. |
| `unsupported` / `unsupported_protocol` / `unsupported_capability` on typed operations, or manage known-ID observe/cancel refused | Old version-2 helper or mux peer, missing/false or mismatched deployed-manifest capability/parser contract (`environment_support`, `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`, `parser_version`/`parser_versions`), stale deployed bundle or unsupported site feature | Redeploy the current bundle through operator bundle management (`auto-deploy = true` or an explicit controlled refresh), verify the deployed `bundle-manifest.json` matches the gateway (parser v3 + capabilities; helper `--capabilities` is an operator diagnostic), and confirm the site supports the operation. Legacy relay keeps working; never downgrade a test to submission or numeric cancellation. |
| Managed job stops transitioning or cancel refused with `binding_mismatch`, `binding_not_found`, `ambiguous_binding`, `accounting_unavailable`, `scheduler_unavailable`, `permission_denied` | The scheduler row does not prove this exact managed job (partition, cluster, canonical name, comment/token, authenticated user, submit/timing identity), rows are duplicate/contradictory or an array/step row mentions the binding, or scheduler/accounting is unavailable. Quota is retained and zero cancels are sent on mismatch | Keep the record and charge; inspect sanitized `scheduler_status`/`scheduler_code` and route identity. Do not delete state or fall back to numeric cancel. Verify site `squeue`/`sacct` formats, missing-id stderr, accounting visibility and fixed `TZ=UTC` behavior; escalate with managed job id and sanitized evidence. The residual verify-to-cancel race cannot be eliminated by Slurm; treat repeated mismatch as an operator incident. |
| Preview/status reports `quota_available: false` or `usage`/`quota_remaining` with `{"unavailable": true, "code": "state_corrupt"}`, or API 503 `state_corrupt` | A job record is missing/malformed/unreadable or the store scan is incomplete; availability is never reported from partial state and admission is blocked | Inspect the gateway state root and repair/reconcile the reported job records; do not treat unavailable as zero usage or raise limits to compensate. Admission resumes only after the store snapshot is complete. Non-JSON CLI status prints `usage (<target>):` with `unavailable: true code=state_corrupt`, and non-JSON preview prints `quota_remaining: unavailable code=state_corrupt; admission blocked (fail closed until state is reconciled)`. |
| `job ... is not ready (state identity_mismatch|incomplete_binding|pending_trust|cluster_mismatch)` | Managed frozen deployment identity disagrees with protected settings/record, the record's frozen settings/binding is incomplete, the pin is absent on a canonical job, or a configured route policy `cluster_id` differs from the record's non-None `cluster` (route-cluster drift; an unset route cluster or null record cluster is allowed) | For `pending_trust`, use the operator-only one-time `Gateway.adopt_pending_job_host_key(...)` flow (no HTTP/CLI/MCP route) or resubmit after enrolling a pin; for `identity_mismatch`/`incomplete_binding`/`cluster_mismatch`, restore the matching config/record or route cluster and keep the charge; `cluster_mismatch` refuses per-job dial with HTTP 409 and managed attach without a transport call, and the gateway never silently rebinds. Never relax host-key verification or delete state. |
| `config-migrate-environments --output` fails with `output_write_failed`, `unsafe_output_directory` or a competing-writer `EEXIST` | The destination is unsafe/non-empty/symlinked, a write failed/short-wrote, or another writer published first (no-replace publication) | Choose a new or empty real directory. The writer stages a unique `0600` temp file, publishes via no-replace hardlink, and cleans up only artifacts it created and still owns; a competing writer's output and an existing directory's mode are preserved. Never delete the competing candidate; review and retry. |
| Inspection returns `unavailable=true` or `stale=true` | Route/helper unavailable, scheduler query failed, accounting unavailable, output truncated/malformed, or cache refresh failed | `stale=true` means displayed rows are older than the cache TTL within the stale window. `accounting`, `diagnose` and `own_associations` never serve stale rows. Reopen the route or let cache TTL elapse; check sanitized code/error. No partial rows were cached. |
| `installer-apply` fails with `unresolved_artifact`, `digest_mismatch`, `stale_revision`, `duplicate_target`, `duplicate_include`, `symlink_rejected` or `unsafe_permissions` | Fragment is redacted/incomplete, confirmation differs, config changed since preview, target/include collides, or path lacks safe permissions | Re-run `installer-preview` on the current config, review the diff, verify the target/include collision, and apply with the exact expected revision and confirmation digest. The engine backs up and unwinds failures; inspect its recovery notes. Never edit the ACL patch or reload automatically. |
| Managed `sbatch` fails with `managed_settings_invalid`/`managed_plan_invalid` (422) or `managed_binding_missing` (409) | The target has no `container.storage-root`, the root is not an absolute safe path, or a persisted managed job record lacks the frozen rendered plan/settings/binding | Set an absolute `[targets.X.container] storage-root` (and bundle) on the managed target and reload, then submit with a fresh request id. For an existing record with incomplete binding, do not delete records; inspect `<state_root>/jobs/<job_id>/job.json`, keep charge/cleanup, and escalate rather than resubmitting. No legacy attach or duplicate submit is attempted. |
| Managed job stays `starting` or `POST /v1/jobs/{id}/detach` fails with `managed attach/detach is unavailable` / `unsupported_capability` | The deployed helper or mux peer is an older version without typed `ATTACH`/`DETACH`, the bundle is stale, or the frozen settings file is missing/insecure (`settings_missing`, `settings_insecure`) | Redeploy the current bundle through operator bundle management (`auto-deploy = true` or a controlled refresh); verify the helper advertises `ATTACH`/`DETACH` and that the per-job `srun-<system>.settings` file is mode 0600 under the job state directory. The gateway never falls back to the legacy attach stage or opens a second login. |
| `POST /v1/jobs/{job_id}/detach` returns `200` but `exec`/file calls later report `job ... is not ready` or connection refused | Detach stops the login-node relay without cancelling the Slurm job; the record remains `ready` with its last endpoint until a reattach republishes it | Reopen the target (`target-open <t>`) or refresh the route so ready managed jobs reattach through their frozen binding and increment the endpoint generation. Cancellation remains a separate `job-stop`/cancel operation. |
| `computeMCP-slurm` exits 2 with a managed-alternative message | Native `sbatch`/`srun`/`salloc`/`scancel`/`scontrol`/`sacctmgr`, an unknown flag or a format string was used | Use `computeMCP-gatewayctl`/MCP managed operations or the shim's `sinfo`/`squeue`/`sacct` views. There is no shell or native binary fallback. |
| API/CLI/MCP request uses raw parameters or untyped scheduler options on a managed target | Managed profiles accept only typed overrides `nodes`, `gpus-per-node`, `cpus-per-node`, `mem-per-node`, `mode`; account/QoS/partition/time/scripts/raw flags are never authority | Remove the raw fields. Use queue/walltime and typed overrides. Legacy unprofiled compatibility paths are not a substitute for managed enforcement; enable profile and pool policy for managed targets. |
| Config load fails mentioning `config-version`, mixed v1/v2 fields or a migration hint | `config-version = 2` was placed in an included file, an unsupported version/mixed include graph was used, or v1-only keys (`slurm.queues`, `slurm.discovery`, `slurm.tests`, legacy client lists, queue `bindings`/`presets`) remain in a v2 file | Keep `config-version = 2` only in the entry file; move queue tables to `T.queues`, discovery fields to `T.slurm.inspect.fields`, tests to `Q.test`, and client policy to `clients.<id>.access.*`. Run `computeMCP-gatewayctl config-migrate-environments --config PATH` for a blocking report/candidate; keep the old config active and reload atomically. |
| Config v2 caller cannot see a configured queue/environment, or gets `not_found` | Access tree omission hides names; missing/empty `environments` grants no runnable environment; omitted default is ungranted; or a stub/queue capability is missing | Add the explicit queue entry and environment grant (and `max-jobs` positive for runnable work); check `test`/`associations` prerequisites (`Q.test`, `inspect.fields`); remember `admin = true` never grants target access. |
| A v2 job is rejected with `job_limit_exceeded`, `queue_quota_exceeded` or `environment_quota_exceeded` | Target, effective queue (`min(queue, target)`) or target-wide `environment-limits` private cap reached or zero | Wait for a job to finish, stop one, or ask the operator to raise the grant. Lowering caps never cancels active jobs; shared work is counted physically and is separate from displayed private caps. |
| Shared v2 start fails with `shared_create_denied` or a pinned-plan/override error | Missing `shared-use` or named environment grant, missing `shared-create = true`, non-positive allowances, or different environment/override/root/home | Use the pinned `shared-queue` default environment with no overrides; verify the client access tree and that the shared queue is a full queue with a default environment. Never create shared work implicitly via connect/exec/refresh. |
| Submit fails with `unsupported` and zero dispatch on a v2 environment plan | The deployed helper/manifest lacks `environment_support` (old bundle) | Redeploy the current bundle through operator bundle management and verify `bundle-manifest.json` advertises `environment_support`. Do not fall back to a legacy submit path. |
| Clean v2 job fails at prepare/attach with `manifest_missing` or `deployment_mismatch`, or digest/account error | `clean-image` missing/not regular/symlink, `image-digest` mismatch, prepared image lacks the resolved `container_user`/home/UID/GID, stale generation, or manifest/image mismatch | Verify the operator-prepared SIF and SHA-256, container account/home permissions and `image-digest`, redeploy/reload, and reattach. Clean mode never downgrades to fakeroot or retries as root/ubuntu; no writable sandbox is built. |
| Fakeroot job exits 75 or reports a locked writable sandbox | Another job for the same client/environment currently owns the persistent writable root | Wait for the other allocation to finish or use a different client/environment/clean_home; concurrent writers are serialized or refused. Templates remain unchanged; private copies are per client. |
| Fakeroot build/start fails closed on protected host identity, or the agent can read the container host key | The Dropbear key is missing/symlink/non-regular/wrong owner or mode not `0600`, the identity directory is not `0700` or overlaps a writable tree, a key was found in the template/writable sandbox, or `/computemcp-identity` is not bound read-only | Fix ownership/modes and protected storage outside writable layers (`<image-dir>/identity/dropbear_ed25519_host_key`, bound `:ro` at `/computemcp-identity`); never copy a shared key back into a writable layer. If the site cannot guarantee protected storage and the read-only bind, disable fakeroot container provisioning. |
| Login/compute hook fails with "runs 'module' but the module system is not initialized" | Hooks run in non-interactive Bash with a minimal environment; a bare `module load` cannot see shell-function modules, and the full login environment is never inherited | Add an explicit trusted site initialization line before the first module call in the affected queue `provision-env` stage (for example `source /etc/profile.d/modules.sh`, or the site's equivalent), then reload. Earlier hook lines may define the function. |
| Job is rejected/not terminal after editing build inputs, or a mutable image tag is reported unverified | Image generations use build manifest v2: selected build-stage setup digest, build helper revision, architecture, canonical source identity and `build-revision`. A mutable OCI tag is `source_identity_verified = false`; non-selected hook edits and pin rotation do not change the generation | Change the token deliberately with recipe/local `build-revision` (safe token, default `"0"`; local overrides recipe) to force a rebuild/rotation, or pin the image with `@sha256:`/prepared clean SIF digest. Old generations are retained for running jobs; interrupted `.staging-*` directories are not reused and may be inspected/removed by the operator. Mixed/partial legacy `COMPUTEMCP_BUILD_*` settings fail closed. |
| Multi-node job starts only one container/relay even though N nodes were charged | Multi-node admission reserves and charges all requested nodes, but the computeMCP provisioning lifecycle launches the container and relay on the first allocated node only; per-node container steps and system MPI are deferred | Expect one container/relay on the first node and the additive `multi_node_scope` notice in preview/submit/status and MCP results. Do not assume N containers or MPI launch. |
| Job `exec`/file returns 502 after changing `container_user` or image | The resolved account (local > recipe > target > `COMPUTEMCP_SSH_USER` > `ubuntu`) does not exist or has mismatched home/UID/GID in the prepared image; canonical jobs dial their frozen account/pin and keep it across reload/restart | Verify the image supports the account and home path; changing the account requires a new generation and reviewed home ownership move (no automatic chown). Old jobs retain their frozen account; new jobs use the changed config. `pending_trust`/`identity_mismatch` fail closed. Never fall back to root/site/ubuntu. |
| Canonical v2 host fails with `Host key is not trusted`/missing pin, or an existing job returns `job ... is not ready (state pending_trust)` | The queue-local environment has no verified pin, the pin is stale after container recreate, or the job was admitted while the pin was absent and froze `host_key_sha256 = null`; target/recipe pins are never inherited. Adoption also fails with `cluster_mismatch` when a configured route policy `cluster_id` differs from the record's non-None `cluster` | With `host_key_check = "accept-new"` and no target pin/known_hosts, explicit authorized first-key enrollment writes only the declaring `[targets.T.queues.Q.environments.E]` table. Config enrollment alone does not bind an already-submitted pinless job: the operator (admin/operator client only; no HTTP/CLI/MCP route by design) calls `Gateway.adopt_pending_job_host_key(name, queue, environment, job_id, fingerprint, client=...)` to commit the pin and atomically bind that exact pending deployment/generation once, invalidating only its cache/sessions/files without `scancel`. Stale/conflicting/terminal/stopping jobs fail closed (`stale_generation`, `binding_conflict`, `not_pending`, `scheduler_id_required`), as does `cluster_mismatch` (`ManagedBindingError`, no config pin or record writes; an unset route cluster or null record cluster stays allowed). Per-job dial/attach on the same route-cluster drift fails with `cluster_mismatch` (HTTP 409 `job ... is not ready (state cluster_mismatch)`; attach refused without transport). Never relax host-key checking with `"off"`; sites unable to handle operator pins must require pins before admission and disable pending trust. |
| Legacy CLI `--preset` is rejected on a canonical target, or `--environment` is rejected on a legacy target | Preset selectors are rejected before dispatch on v2 canonical targets; `environment` is only valid on canonical v2 targets | Use `--queue`/`--environment` on canonical targets and remove preset markers; use legacy selectors only on legacy targets. MCP closed schemas reject `preset` locally. Never drop flags and submit. |
| Draft export/installer fails with `acl_not_in_fragment`, `invalid_fragment`, `unresolved_artifact` or pending trust note | Fragment contains `config-version`/`clients`, is redacted/incomplete, or has pending trust with omitted hooks/pins | Keep ACLs in a separate patch and `config-version` in the entry; complete operator review/export, enroll/verify pins explicitly, and apply through the local installer. Installers never edit ACLs or reload. |

All scheduler, parser, site-default and isolation checks in this repository use
fake Slurm fixtures and temporary state. **Site-dependent checks are
fake-tested only**. The operator checklist in
[slurm-managed-queues.md](slurm-managed-queues.md#13-site-checklist-and-unsupported-cases)
and the config v2 checks in
[config-v2.md](config-v2.md#13-site-checklist-and-limitations)
must be completed on the real site before enabling managed queues or grants.
The row-by-row acceptance status matrix lives in `docs/acceptance-matrix.md`.

## HPC / dynamic nodes

On an HPC system the login node is fixed, but the development container runs in
a Slurm job on a compute node whose name (and the forwarded port) only exist
once the job starts. The gateway supports this with `provision_command` (or the
shipped bundle), a trusted script that acquires the node and prints the
endpoint to dial. For the full contract, the worked examples, and the relay
port behavior, see [provisioning.md](provisioning.md).

Troubleshooting a dynamic target:

- **Run the provision script by hand first.** The gateway logs its stdout and
  includes its stderr in the target's `last_error`; the discovered address is
  reported as `provisioned_endpoint` in `status` and in
  `GET /v1/targets/{name}`. A script that prints the endpoint as
  `host:port` (an optional `ENDPOINT ` prefix is allowed; other log lines are
  fine) is the only contract.
- **Stale endpoint after a node recycle**: the allocation was recycled or lost
  a node, or a Docker daemon restart re-published the container on a new
  ephemeral host port. On the legacy single-allocation path, `target-refresh
  <t>` re-runs provisioning, follows the new node/port, and refreshes the
  recorded endpoint while the connection is live. On a multi-job target,
  refresh reattaches ready jobs over the existing route; if the route is gone,
  use `target-open` first, then `job-status`/`job-stop`, and submit again if
  the job itself is gone. On a recreate, also fix the stale `host_key_sha256`.
- **Relayed port moved**: the shipped bundle persists the concrete relay port;
  a reconnect against the same state directory reuses it while the tracked
  relay is still running. A `stop`/`close` removes the relay state, so a fresh
  provision picks a new port.

## The manual script paths

The reference `connect_command` script ships as
[`scripts/ensure-container.sh`](../scripts/ensure-container.sh). It inspects the
`computeMCP-container` (override with `COMPUTEMCP_CONTAINER_NAME`), starts it if
it is not running, waits for `running`, and is a no-op when it already runs, so
it is safe with `connect_command_mode = "always"`. Docker and Podman are both
supported. Copy it to the remote host and reference its absolute path; run it by
hand first to verify it detects and starts the container before wiring it into
the gateway.

Run the script by hand first for any manual `provision_command` or
`connect_command`: the gateway logs its stdout and includes its stderr in the
target's `last_error`. The full `provision_command` reference script (job
reuse, wait for the node, login-node forward, `ENDPOINT` output) and the
`connect_command` guidance live in [provisioning.md](provisioning.md), not here.

## Provisioning is busy or a refresh fails

The bundle waits at most **10 seconds** for its provisioning lock, independently
of the allocation timeout. A busy error includes the lock path. Let an active
operation finish before retrying; do not delete the lock file.

Provision and stop commands require **GNU `timeout` and Bash on the route host**.
At the configured deadline the remote helper process group is killed, including
waiting children. Detached container monitors and scheduler allocations are not
killed by this cleanup. The gateway allows another five seconds for the SSH
reply; a missing reply means cleanup could not be confirmed. Partial build or
allocation state may remain: inspect it before retrying. A failed stop aborts
refresh rather than provisioning another allocation. Explicit stop and gateway
shutdown still perform best-effort gateway-side teardown and log stop failures.

If an interactive-authentication route is lost, refresh refuses because it only
works on an existing live connection. Inspect and stop the old remote allocation
manually before reconnecting with `target-open`/`target-connect --2fa`;
connecting may otherwise provision another allocation.

For a stuck Docker/Podman target (including locks inherited by older versions):

1. Stop the gateway to prevent further attempts.
2. On the **route host**, as the provisioning user, inspect the reported lock:
   ```bash
   target=my-dev-target                     # your target name
   lock="$HOME/computemcp/$target/state/provision.lock"  # adjust storage root
   sudo fuser -v "$lock"
   ps -u "$USER" -o pid,ppid,stat,args
   ```
3. If helpers are abandoned, send `kill -TERM` only to their freshly verified
   Bash/flock PIDs. `fuser` lists open descriptors, not necessarily lock owners;
   do not kill every listed process or kill `conmon` directly.
4. If an old container monitor still holds the lock, stop that container normally
   (this interrupts its workloads, but does not remove its storage):
   ```bash
   podman stop --time 10 "computemcp-$(id -u)-$target"  # docker for Docker targets
   sudo fuser -v "$lock"                            # should now be empty
   ```
5. Install the current gateway, restart it, then run
   `computeMCP-gatewayctl target-connect "$target"`. The updated bundle deploys
   automatically. For Slurm, inspect the tracked allocation with the scheduler
   instead of using the container-stop command above.
