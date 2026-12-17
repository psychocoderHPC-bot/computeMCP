# Changelog

All notable changes to computeMCP are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
semantic versioning.

## [Unreleased]

### Added

- `[targets.X.job-profiles.<name>]`, also in environments, holds further sbatch
  options, such as a partition or a time limit, that a Slurm job picks by name:
  `--profile` for `target-shared` and `target-sbatch`, `profile` in
  `computeMCP_job_start` and in the HTTP API. The target status lists the
  profiles as `job_profiles`.
- `cpus` and `memory` in `[targets.X.container]` and in environments limit a
  Docker container, with `0` for no limit. Until now it always got one core and
  20 GiB. A changed value reaches an existing container at its next start.
- `docker-args` in `[targets.X.container]` and in environments adds
  `docker create` flags, such as `--memory-swap=2g` for a container without
  swap. Flags that computeMCP sets itself or that reach the host are refused,
  each with its reason. A stopped container whose flags changed is recreated at
  its next start; only its home directory is kept.

### Changed and compatibility breaks

- Multi-job Slurm targets no longer need the gateway's state root on storage
  the cluster shares, so a gateway on a workstation can reach a cluster. Before,
  the login-node mux helper read `<state_root>/mux/<target>.json` and failed
  with `registry_unreadable` when the cluster could not see that path.
- Mux protocol version 2: every `OPEN` carries the job's loopback relay
  `endpoint`, and `computemcp-mux.py` no longer takes `--registry`. The helper
  checks that the endpoint is loopback before it dials. Version 1 and 2 peers
  refuse each other in the version handshake. The route redeploys the bundle
  before it starts the helper, so both sides change together.
- A new job keeps its cluster-side state under
  `<storage-root>/<target>/state/jobs/<job_id>/`; the gateway no longer sends
  its own state path as `COMPUTEMCP_STATE_DIR`. Job records carry
  `remote_state`; a record without it keeps the old layout until the job ends.
- The sshd of a Docker container accepts 100 sessions per connection instead of
  10. All clients of a container share one connection.
- The background job monitor now polls transitional jobs every 2 s, stable
  running jobs once per minute, and waits without polling when no active job
  exists. Status and list requests refresh stale jobs on demand, and `job-wait`
  uses the poll interval instead of 50 ms polling.

### Fixed

- The mux helper started from an unresolved `$HOME/...` bundle directory: the
  quoted path reached Python literally and the helper exited before the
  version handshake. The route now resolves the directory on the remote
  account first.
- A failed mux handshake now names what the helper wrote to stderr instead of
  only "did not complete its version handshake".
- Apptainer fakeroot jobs failed at instance start when the writable sandbox
  lacked the `/computemcp-runtime` bind destination; `configure` now creates
  it with the other mount points.
- The login-node mux helper did not restore its receive credit after consuming
  stream data, so the first payload beyond the 256 KiB window was rejected, and
  it sent the resulting per-stream RESET on the control stream and dropped the
  whole mux connection. The helper now restores credit and scopes RESET to its
  stream.

## [0.2.0] - 2026-11-27

### Added

- Durable multi-job Slurm targets. A target with a `[targets.X.slurm]` block
  and a `[targets.X.bundle]` block separates the login route from its jobs.
- `target-open`, `target-shared`, and `target-sbatch` operator commands, plus
  `job-list`, `job-status`, `job-wait`, and `job-stop`.
- `computeMCP_job_start`, `computeMCP_job_list`, `computeMCP_job_status`,
  `computeMCP_job_wait`, and `computeMCP_job_stop` MCP tools. Exec, PTY, and
  file tools accept an optional `job_id`.
- Per-client, per-target private-job quotas through
  `[clients.<id>.job_limits]` and repeated
  `approve --job-limit TARGET=N` entries. The default is one private job per
  authorized Slurm target. A value of `0` disables private submissions.
- Root mode selection (`fakeroot` or `clean`) and home selection for private
  jobs. A request-level `clean_home` wins over the target-level default, and
  both fall back to the private home root. `home_base` and `clean_home` are
  forwarded to the bundle as `COMPUTEMCP_HOME_BASE` and
  `COMPUTEMCP_CLEAN_HOME`.
- Implicit `sbatch` default emissions for calculated fields that no mapping
  names, and the nested `[slurm.sbatch.mapping]` spelling merged with the
  legacy `sbatch-map` table.
- A login-node mux (`computemcp-mux.py`) that carries every job over one
  authenticated outer channel and one stream per job.
- Durable job records under `<state-root>/jobs/<job_id>/` with atomic writes,
  quota reservations, idempotency keys, and crash reconciliation. A job whose
  submission acknowledgement is lost stays `submission_unknown` and is never
  resubmitted automatically.

### Changed and compatibility breaks

These changes apply to a durable multi-job Slurm target unless stated
otherwise.

- `auto_connect = true` on a durable multi-job Slurm target opens the route
  only. It never submits a job or starts a shared container.
- `target-connect` on a durable multi-job Slurm target composes route open and
  shared-job start. It can return `pending` and no longer promises that
  container SSH is immediately available.
- Gateway shutdown, `target-stop`, and `target-refresh` detach a durable
  multi-job Slurm target without cancelling jobs. Cancellation requires an
  explicit `job-stop`.
- The `sbatch` stage emits implicit defaults for calculated fields. A manual
  option that owns a resource family suppresses that default.

### Fixed

- `target-sbatch --2fa` forwards the factor to route opening.
- `gatewayctl approve --job-limit` writes the map into the new client block,
  reloads, and returns the applied `job_limits`.
- The preview route returns `root_mode`, `home`, `clean_home`,
  `shared_reuse`, `settings_conflict`, and `quota_available`.
- The durable state root has no temporary fallback. It comes from
  `--state-dir`, `COMPUTEMCP_STATE_DIR`, or `<config-dir>/state`, and a Slurm
  target requires it on storage shared with the login/compute nodes at one
  absolute path.
- A mux registry that the login node cannot read fails with
  `registry_unreadable` and HTTP 502, not a generic server error.
- `submission_unknown` recovery uses the helper's `--comment` token through
  the bundle adapter's `find_by_token`, with `squeue` first and `sacct` for
  jobs that left the active view.
- The provisioning docs state the Apptainer 1.x, fakeroot, and non-root
  account prerequisites, and that the helper probes them before build or
  start.
- The bundle documentation now names five helper files: provision, container,
  job, relay, and mux.
