# Shared fake Slurm and transport fixtures

Pure test infrastructure for the native Slurm extension. Nothing in
`tests/fakes/` talks to a real scheduler, SSH login node, network host or
cluster. Every fixture is per-test (`tmp_path`), deterministic and safe for
parallel pytest workers.

## Fixture source and remaining site gap

These fixtures are hand-built from documented Slurm CLI behavior; no sanitized
captured per-site `sinfo`/`squeue`/`sacct` output is shipped. The fake models
the documented real quirks: unknown/purged
`squeue -j` exits nonzero with `slurm_load_jobs error: Invalid job id
specified` (use `set_squeue_missing_job_mode("empty")` for the optional
empty-success compatibility mode), node-state suffixes such as `idle%`/`mixed@`/`mixed-`,
parenthesized GRES (`gpu:a100:4(S:0,2)`), comma-separated partition lists and
`|` in job names. `set_sacct_timestamp_mode("zoneless")` models zone-less
local-time accounting output under the helper's fixed `TZ=UTC` environment;
the default stays UTC `Z` for existing tests. Captured cluster fixtures and
the real-site TZ/canonical-JobName operator canary remain a
site-deployment gap and must not be claimed as tested here; no site
AccountingStoreFlags entry is required.

## Imports and fixtures

Classes live in `tests/fakes/slurm_ops.py` (plus the standalone executable
`tests/fakes/fake_slurm.py`):

```python
from fakes.slurm_ops import (
    Barrier, BarrierTimeout, DirectSession, DuplicateFrameError,
    FakeClock, HarnessTimeoutError, HarnessViolationError,
    LocalBarrier, MuxFrame, MuxSession, MuxStream, MuxTestHarness,
    NodeSpec, PtyProcess, PtySession, RecordedCommand,
    RecordingSlurmHelper, RouteConnection, SessionLimitExceeded,
    UnsupportedProtocolError,
)
```

`tests/conftest.py` re-exports these pytest fixtures globally, and
`tests/fakes/conftest.py` defines them for direct imports:

| Fixture | What it returns |
|---|---|
| `fake_clock` | A new `FakeClock()` (wall time starts at `1_700_000_000.0`). |
| `file_barrier` | A barrier factory `file_barrier(name, parties, timeout=10.0)` rooted under `tmp_path/barriers`; also `.in_process(name, parties)` and `.file(...)`. Cleaned up after the test. |
| `recording_helper` | A `RecordingSlurmHelper(protocol=3)` rooted under `tmp_path/recording-helper`; also `recording_helper_factory(name=..., protocol=..., capabilities=...)`. |
| `mux_harness` | A `MuxTestHarness(max_sessions=1, protocol=3)` rooted under `tmp_path/mux-harness`; also `mux_harness_factory(name=..., max_sessions=..., protocol=..., timeout=..., helper=..., clock=...)`. |
| `fake_slurm` | Alias of `fake_slurm_env` exposing the frozen `FakeSlurm` builder/recorder API. |
| `fake_slurm_env` | Existing per-test fake Slurm environment (`PATH` contains `sbatch`, `squeue`, `scancel`, `srun`, `sinfo`, `slurmctl`, `sacct`, `sacctmgr`, `scontrol`). Also `fake_slurm_factory(name=..., cluster=...)` for extra isolated clusters. |
| `fake_slurm_ctl` | Existing callable wrapper around `slurmctl`. |

Existing tests importing `from fakes.conftest import fake_slurm_env,
fake_slurm_ctl` keep working; the objects are the same fixture functions.

---

## FakeClock

```python
clock = FakeClock(start=1_700_000_000.0, monotonic_start=0.0)
clock.now()            # wall epoch seconds (float, UTC)
clock.advance(30.0)    # wall += 30, monotonic += 30 (seconds must be >= 0)
clock.set(1_800_000_000.0)  # set wall; monotonic never moves backwards
clock.monotonic()      # non-decreasing counter
clock.wall             # property alias for now()
clock.iso()            # "YYYY-MM-DDTHH:MM:SSZ"
clock.sleep(5.0)       # fake sleep == advance(5.0); never blocks
clock()                # same as now()
```

Use `monkeypatch.setattr(module, "time", ...)` or explicit clock injection in
product code; no test ordering depend on real sleeps. `FakeSlurm` timestamps
can be frozen with `fake_slurm.set_clock_epoch(epoch)` (writes `clock_epoch`
into the fake config, used by `_now()`/`started_at`).

## Barrier / LocalBarrier

```python
barrier = Barrier(name="q01-last-slot", parties=2, root=tmp_path / "barriers",
                  timeout=10.0)
barrier.arrive()       # blocks until all parties arrive; raises BarrierTimeout
barrier.wait(timeout=5.0)
barrier.cleanup()      # or use as context manager
```

* File/FIFO based and usable across separate processes with the same
  `name`/`parties`/`root`. Waiting uses `select()` on a private FIFO and an
  exclusive `flock` around state; there is **no polling sleep**. A waiter that
  exceeds `timeout` raises `BarrierTimeout` and removes its own FIFO.
* The barrier is reusable for multiple rounds. Each round resets state when
  the last party arrives and notifies all waiting FIFOs.
* When `root` is omitted, the directory is
  `$FAKE_BARRIER_ROOT` or `$TMPDIR/cm-fake-barriers-<uid>/<safe-name>`.
  For tests always pass a per-test root (the `file_barrier` fixture does) or
  call `cleanup()`.
* `LocalBarrier(name, parties, timeout=10.0)` wraps `threading.Barrier` with
  the same `arrive()/wait()` API and raises `BarrierTimeout` on timeout/broken
  barrier. `file_barrier.in_process(...)` returns one.

Q01 example (two processes race for the last pool slot):

```python
barrier = file_barrier("q01", 2)
child_env = fake_slurm.environment()
# Each process constructs Barrier("q01", 2, root=barrier.root) and arrives
# immediately before invoking the product admission path.
```

## RecordedCommand

Every fake Slurm log entry, fake helper invocation and transport operation is
converted to a frozen `RecordedCommand`:

```python
command: str                 # sbatch / sacct / INSPECT / argv[0] basename
argv: tuple[str, ...]        # exact argv as invoked
env: Mapping[str, str]       # exact process environment (or clean helper env)
stdin: str                   # exact decoded stdin bytes
cwd: str
started_at: float
exit_code: int | None = None
stdout: str = ""             # when captured
stderr: str = ""
raw: Mapping[str, Any]       # full source log entry (test_only, result, ...)
```

Helpers:

* `cmd.has_flag("--test-only")`, `cmd.option_values("--nodes")`,
  `cmd.test_only`.
* `cmd.assert_no_host_shell()` – rejects `argv[0]` in `sh/bash/dash/zsh/...`,
  `/bin/sh` paths and shell `-c` payloads.
* `cmd.assert_no_shell_interpolation()` – rejects `;`, `&&`, `||`, `|`, `$(`, backticks,
  and newlines in argv tokens (except `--key=value` values).
* `cmd.assert_no_wrap_or_script(allowed_scripts=(), allowed_paths=())` –
  rejects `--wrap` and unexpected `.sh`/`.py`/paths.
* `cmd.hostile_env(allowed=(), allow_prefixes=())` – returns sorted hostile
  keys present: `BASH_ENV`, `ENV`, `IFS`, `LD_PRELOAD`, `LD_LIBRARY_PATH`,
  `PYTHONPATH`, `PYTHONSTARTUP`, etc., plus any `SBATCH_*`/`SLURM_*` not
  explicitly allowed by prefix/key.
* `cmd.assert_clean_env(...)`, `cmd.assert_env_allowlist(allowed,
  allow_prefixes=())`, `cmd.injected_flags(forbidden=None)`,
  `cmd.assert_no_injected_flags()`. Default forbidden scheduler flags are
  `PROHIBITED_SBATCH_FLAGS` (`--wrap`, `--export`, `--get-user-env`, `--array`,
  `--dependency`, `--reservation`, `--licenses`, `--plugin`, ...).
* `cmd.assert_managed_clean(allowed_env=(), allow_env_prefixes=(),
  allowed_scripts=())` runs all of the above for managed/helper paths.

T01 pattern: inspect `fake_slurm.records("sbatch")` or
`recording_helper.invocations` and call `assert_managed_clean`.

---

## NodeSpec and FakeSlurm

### NodeSpec

```python
NodeSpec(
    name="n1",
    cpus=64,              # optional; derived from sockets*cores*threads if None
    gpus=0,
    memory_mib=64000,     # None means unknown/missing (never fabricated as 0)
    state="idle",         # idle | mixed | allocated | down | draining | ...
    gpu_type=None,        # e.g. "a100"; used for %G / Gres
    features=("cpu",),
    sockets=None,
    cores_per_socket=None,
    threads_per_core=None,   # SMT: set sockets/cores/threads and cpus
    alloc_cpus=None,
    alloc_memory_mib=None,
    alloc_gpus=None,
    reason=None,
    gres=None,            # explicit override for %G/Gres
    extra={},             # extra key/values projected into scontrol/sinfo %{key}
)
```

`NodeSpec.effective_cpus()` derives total CPUs when `cpus` is omitted.
`to_dict()` is the JSON shape stored in the fake config.

### Builder API (`FakeSlurm`)

All methods write a per-test JSON config atomically and take effect for the
next fake executable invocation (cross-process safe).

```python
fake_slurm.add_partition(
    name,
    *,
    nodes: list[NodeSpec | dict],
    max_time_minutes: int | None = None,
    memory_semantics: str = "per-node",   # "per-node" | "per-cpu"
    features=(),
    gpu_type=None,
    max_nodes=None,
    **extra,                              # e.g. avail="down", default=True,
                                          # timelimit="...", state="UP"
) -> None

fake_slurm.add_sinfo_row({...})           # explicit raw/duplicate sinfo row
fake_slurm.remove_partition(name)

fake_slurm.add_account_qos_pair(account, qos)  # valid pair + association
fake_slurm.add_association(account, qos=None, *,
                           user=None, partition=None, default=False, **extra)

fake_slurm.set_node_state(node, state, *, partition=None)  # KeyError if absent

fake_slurm.set_command_behavior(command, *,
    stdout="", stderr="", exit_code=0, delay=0.0, mode="ok", **extra)
fake_slurm.set_command_sequence(command, [ {...}, {...} ])  # last repeats
fake_slurm.clear_command_behavior(command=None)

fake_slurm.set_accounting_mode("ok" | "unavailable" | "malformed" | "truncated")
fake_slurm.set_sacctmgr_mode("ok" | "unavailable" | "malformed" | "truncated")
fake_slurm.set_sacct_timed_out_supported(bool = True)  # False models 23.11
fake_slurm.set_accounting_rows([...])
fake_slurm.add_accounting_row({...})
fake_slurm.set_clock_epoch(epoch_or_None)
fake_slurm.forbid_real_submissions(bool = True)
fake_slurm.expect_test_only()             # context manager: forbid + assert zero
fake_slurm.assert_no_real_submissions()

fake_slurm.records(command=None) -> list[RecordedCommand]
fake_slurm.count(command, *, test_only=None) -> int
fake_slurm.real_submissions -> int        # non-test-only sbatch invocations
fake_slurm.test_only_calls -> int         # sbatch invocations with --test-only
fake_slurm.cancel_calls -> int            # scancel invocations
fake_slurm.log_path / queue_path / read_log() / read_state() / commands_logged()
fake_slurm.config -> dict                 # deep copy of current config
fake_slurm.configure(**raw_keys)          # escape hatch merge
```

Existing helpers remain unchanged: `environment(extra=None)`, `run(command,
*args, ...)`, `submit(script=None, *args, ...)`.

The ``fake_slurm_env`` fixture yields the object and, if
`forbid_real_submissions()` was enabled, fails the test during teardown when a
real submission occurred. The fake `sbatch` also writes
`state/VIOLATION-real-submission` and exits 99 immediately for a forbidden real
submission, so a validation path cannot silently submit.

### Behavior modes (`set_command_behavior`)

`command` may be a real command name (`sbatch`, `squeue`, `scancel`, `srun`,
`sinfo`, `sacct`, `sacctmgr`, `scontrol`, `slurmctl`), `*`, or the virtual
`sbatch-test-only` (matched first for sbatch with `--test-only`).

| `mode` | Effect |
|---|---|
| `ok` (default) | Run normal command. Non-empty `stdout`/`stderr` replace output; non-zero `exit_code` makes the call fail closed **without** state mutation. |
| `raw` | Skip command logic; write exact `stdout`/`stderr` and return `exit_code` (default 0). |
| `malformed` | Write malformed bytes (default `{"jobs": [{"job_id": `) and return 0/`exit_code`; no state mutation. |
| `truncated` | Write truncated bytes (default `123|RUN`, no newline); no state mutation. |
| `control` | Write control characters (`\x00\x01\x1b[31m...\x07\x1b[0m`) unless `stdout` overrides. |
| `huge_stderr` | Write `stderr` or `size` bytes of `E` (default 1,000,000) to stderr. |
| `unavailable` | Exit 1 (or >0 `exit_code`) with `stderr` or `<cmd>: unavailable`. |
| `reject` / `error` | Exit 1 (or >0 `exit_code`) with `stderr` or `<cmd>: rejected by fake scheduler`. |
| `hang` | Append a log entry immediately, optionally spawn a child sleeper (`spawn_child=True` or `child=True`), sleep `delay` (default 30 s) and exit 124. The early log entry contains `pid`, `child_pid`, `hang_seconds`, `result="hang"`, so tests that kill the process (or its process group) still see the invocation. |

`set_command_sequence` consumes one response per invocation; the final response
repeats. This models D02 (reject first GPU mapping, accept second) without
sleeps. `delay` is honoured before non-hang modes too.

Log records include `env`, `stdin`, `cwd`, `started_at`, `test_only`,
`result`, `exit_code` and command-specific fields (`job_id`, `comment`,
`cancelled`, `rows`, ...). Stdout is not stored in the fake Slurm log (use
`set_command_behavior`/`raw` or `RecordingSlurmHelper` for output bytes).

### `sbatch` semantics

* `--test-only` (anywhere in argv) is **not** a submission: no job is added,
  `next_id` is not advanced, no barrier/max-active check runs, and the log
  record has `test_only=true`, `result="test-only"`, `real_submission=false`.
  Default stdout is `sbatch: Job validation passed (test-only)\n` (no job id).
* Real `sbatch` keeps the existing durable JSON queue, parsable output
  (`jobid;cluster`), argument parsing, `--wrap`, script file, stdin script
  fallback, barrier and max-active behavior. `real_submissions` counts every
  non-test-only sbatch invocation; `test_only_calls` counts every invocation
  carrying `--test-only` (including rejected/behavior-overridden ones).
* `forbid_real_submissions()` flips the fake into validation-only mode.
* `--parsable` behavior and existing tests are unchanged.

### `squeue` semantics

Default `squeue` reports only non-terminal jobs (unless `-t/--states` names a
terminal state) and hides jobs in partitions configured with
`add_partition(..., hidden=True)` and states listed in the optional
`squeue_hidden_states` config key (for example `["SUSPENDED"]`). Explicit
`-j/--jobs`, `--all` (`-a`), or `-p/--partition` for the job's partition reveal
a hidden-partition row. Configured hidden states are revealed by `-j/--jobs`,
`--all`, or `--states=all` (`-t all`). `--states=all` keeps terminal rows
rather than skipping them. `--user`, `--clusters` (`-M`), `--partition`,
`--name`, and `--jobs` filter rows as documented. Unknown `-j` ids still fail
by default; `set_squeue_missing_job_mode("empty")` selects the optional
empty-success compatibility mode.

### `sinfo` semantics

When no partitions/rows are configured, `sinfo` keeps the fallback one-line
output (`<partition> up infinite 1 idle fake-node`, 64 CPUs / 128000 MB).

With configured partitions, `sinfo` emits **one row per configured node
entry** (never aggregates), so duplicate rows and shared-node partitions are
observable directly. Add explicit raw rows with `add_sinfo_row`. Supported
format tokens (use `--format`/`-o`, with or without `--noheader`/`-h`):

| Token | Meaning |
|---|---|
| `%P` | partition |
| `%a` | availability (`up`; configurable via `avail=`) |
| `%l` | time limit (`infinite` when `max_time_minutes=None`) |
| `%D` | node count for the row (`1` per node entry; overridable via node `node_count`) |
| `%t` / `%T` | short / long node state (`idle`, `mix`/`mixed`, `alloc`/`allocated`, `down`, `drng`/`draining`, ...) |
| `%N` | node name |
| `%c` | total CPUs |
| `%m` | memory MiB (`""` when missing/unknown) |
| `%G` | GRES (`gpu:<type>:<n>` / `gpu:<n>`, empty for CPU-only) |
| `%f` | comma-separated features (partition + node union) |
| `%C` | CPUs `allocated/idle/other/total` |
| `%z`, `%Y` | sockets, threads-per-core (SMT) |
| `%r`, `%e` | reason, free memory |
| `%{Name}` | custom token from node/partition `extra` or known row keys |

Partition filters (`-p`/`--partition`) select matching rows. Partitions
configured with `add_partition(..., hidden=True)` are omitted from the default
view unless `-a`/`--all` (or an explicit `-p` naming that partition) is given.
Combining `-a`/`--all` with `-p`/`--partition` fails with Slurm's conflicting
options error and exit 1.
With configured partitions, `--clusters`/`-M` scopes rows to partitions whose
config `cluster` matches (defaulting to the fake's local cluster); an
unconfigured partition row is emitted only when the local cluster is selected.
Missing memory is empty, never `0` or `infinite`.

### `scontrol` semantics (read-only)

Only `scontrol show partition [names]`, `scontrol show node [names]` and
`scontrol show job [ids|names]` are accepted. `-o`/`--oneline` and `-d`
collapse blocks to one line. All other subcommands (`update`, `reconfigure`,
`requeue`, `cancel`, `hold`, ...) are rejected with exit 1, no state mutation
and a logged rejection. `scontrol show config` is explicitly denied (`result:
"denied"`, stderr mentions disabled), including with `--json`.

Projected fields:

* `show partition`: `PartitionName`, `Default`, `DefaultTime`, `MaxTime`,
  `Nodes`, `TotalCPUs`, `TotalNodes`, `State`, `Features`,
  `MemorySemantics`, `MaxNodes`, plus partition `extra` keys.
* `show node`: unique node identity with `Partitions` (union across shared
  partitions), `Arch`, `CoresPerSocket`, `CPUAlloc`, `CPUEfctv`, `CPUTot`,
  `CPUs`, `Sockets`, `ThreadsPerCore`, `State` (uppercase long), optional
  `Gres`, optional `RealMemory`/`AllocMem` (omitted when memory is missing),
  `Features`, `Reason`, node `extra`.
* `show job`: `JobId`, `JobName`, `UserId`, `Partition`, `Account`, `QOS`,
  `JobState`, `Reason`, `Comment`, `SubmitTime`, `StartTime`, `EligibleTime`,
  `NumNodes`, `NumCPUs`, `NodeList`, `WorkDir`, and `EstimatedStartTime` only
  when the job record has a non-empty `estimated_start` (missing estimate is
  omitted, never fabricated).

### `sacct` semantics (accounting)

Defaults synthesize one allocation row from every queue job (`JobID`, `State`,
`Comment`, `User`, `Partition`, `Cluster`, ...), which preserves the
provision-helper fallback behavior. If `accounting_rows` is configured with at
least one row, only those explicit rows are returned (plus their `_steps`).

Explicit row fields: any of `JobID, JobName, State, User, UID, Account, QOS,
Partition, Cluster, Comment, Submit, Start, End, Elapsed, NodeList, ExitCode,
TimedOut, DerivedExitCode, Reason, AllocCPUS, AllocGPUS, ReqCPUS, ReqMem,
WorkDir, EstimatedStart, private, _steps`. A `_steps` list creates step rows (e.g. `500.batch`); `-X` /
`--allocations` selects allocation rows only (`JobID` without `.`). Multiple
rows may share a scheduler `JobID` (recycled IDs) and the same `User`/`UID`
(shared login) with different `Comment`/submission identity. `private: true`
rows are filtered out when a `-u/--user` query names a different user.
`Reason` supports unknown values; empty/missing `EstimatedStart` is returned as
empty (missing estimate).

`--helpformat` lists the supported field names (used by the helper probe).
By default the fake advertises the Slurm 24.05+ field set including
`TimedOut`; `set_sacct_timed_out_supported(False)` models Slurm 23.11 by
omitting `TimedOut` from `--helpformat` and rejecting any query whose
`--format` requests it with `Invalid field requested: "TimedOut"`.

Supported fixed flags/options: `-X/--allocations`, `-n/--noheader`,
`-P/--parsable2` (no trailing delimiter), `-p/--parsable` (trailing `|`),
`-j/--jobs`, `-u/--user`, `--uid`, `-S/--starttime`, `-E/--endtime`,
`-M/--clusters` (also `--cluster`; comma lists and repeated options are
unioned), `--local`, `-r/--partition`, `-A/--account`, `-q/--qos`,
`-s/--state`, `-N/--nodelist`, `-o/--format`/`--output`, `--delimiter`,
`--name`, `--json`. Filters implemented as in the helper: `-j/--jobs` matches
the base job id before `.`; `-u/--user` matches the row user and also filters
`private: true` rows belonging to another user; `--uid` matches the numeric
UID; `--starttime`/`--endtime` accept Slurm relative forms (`now`,
`now-1days`, `now-2hours`, ...), UTC/zoned ISO timestamps, and `HH:MM[:SS]`,
selecting a row when its active interval overlaps the window (completed rows
with `End` before starttime or `Start` after endtime are filtered out;
open-ended rows with no `End` stay active); `--clusters` scopes rows to the
listed clusters and `--local` scopes to the fake's local cluster
(`env.cluster`), matching the helper/provision rule that an unset federated
route must not return a foreign cluster's row for the same numeric job id.
Default format is `JobID,State,Comment`.

Delimited output uses `|` for parsable modes (or `--delimiter=...`) and spaces
otherwise; header is emitted unless `--noheader`. `--json` returns
`{"jobs": [{job_id, name, user, uid, account, partition, cluster, comment,
state: {current, reason}, job_state, reason, nodes, node_list, exit_code,
submit, start, end, elapsed, alloc_cpus, alloc_gpus, req_cpus, req_mem,
work_dir, estimated_start, ...}]}`.

`set_accounting_mode("unavailable")` exits 1 with accounting-disabled stderr;
`"malformed"` writes unparseable JSON bytes; `"truncated"` writes `123|RUN`
without newline. Per-command behavior modes (`malformed`, `truncated`,
`control`, `huge_stderr`, `hang`, ...) can also inject raw/oversized output.

`set_sacct_timestamp_mode("zoneless")` strips the UTC `Z` suffix from
`Submit`/`Start`/`End` in delimited and `--json` output to model a site whose
Slurm renders zone-less local timestamps. The default `"utc"` keeps `Z`.

### `sacctmgr` semantics (read-only associations)

Accepts `sacctmgr show|list assoc|associations|account|user|qos|cluster` with
`-n/--noheader`, `-P/-p/--parsable*`, `-o/--format` or positional
`format=...`, `--account`, `--user`, `--qos`, `--partition`, `--clusters`
(alias `--cluster`; comma lists and `where clusters=...` normalize to the
`Cluster` column), and simple `where Field=Value` filters. Default columns:
`Account,User,Partition,QOS,DefaultQOS`; output is `|`-delimited in parsable
mode and space-delimited otherwise, with a header unless `-n`. Rows come from
`add_association` / `add_account_qos_pair` (fields also include
`DefaultAccount`, `Default`, `Cluster`, `Parent`, `Shares`, `Priority`).
Mutating subcommands (`add`, `create`, `delete`, `remove`, `modify`, `update`,
`load`, `clear`, ...) and unknown objects are rejected with exit 1 and a
logged rejection. `set_sacctmgr_mode("unavailable")` exits 1 with
accounting-disabled stderr; malformed/truncated modes emit raw garbage.

---

## RecordingSlurmHelper

Fake typed helper implementing the current helper contract: protocol 3
transport gate (helper JSON protocol 1) and the typed operations `INSPECT`,
`TEST_ONLY`, `SUBMIT`, `OBSERVE`, `CANCEL`, `ATTACH`, `DETACH`, while recording
every request and exact invocation. Capability names are exactly these
operation names; there is no legacy action list, generic `EXEC` operation or
protocol-2 typed path. This recording fake models the transport/capability
envelope only; it does not reproduce the real helper's deep per-job
settings/argv/resource binding (`settings_mismatch`, `constraint_mismatch`,
canonical job-name, `ntasks`/`ntasks-per-node` handling and short-option
rejection, `#PBS`/`#BSUB` directive rejection,
required v2 SUBMIT non-null constraints/partition and
`missing_constraints`/`partition_required`, cluster-scoped cancel evidence with
`cancel_unproven` and explicit `cancel_unproven = false` proof, cluster ack
mismatch) or tools/site PATH final/ancestor ownership, symlink, write-bit,
sticky-ancestor and `O_NOFOLLOW` recheck behavior. In particular the thin `session.submit` wrapper
above sends the minimal envelope keys; the shipped bundle/helper enforce the
v2 SUBMIT binding. Tests for those use
the shipped `computemcp-slurm-ops.py` against the fake scheduler executables,
and gateway tests configure explicit `RecordingSlurmHelper.set_result(...)`
responses for status/code paths. Gateway helper-response decoding accepts
leading shell startup lines but rejects trailing/control/duplicate-key/
non-finite JSON; fake raw `payload` bytes model malformed/truncated framing.

```python
helper = RecordingSlurmHelper(
    *, protocol=3,
    capabilities=("INSPECT", "TEST_ONLY", "SUBMIT", "OBSERVE", "CANCEL",
                  "ATTACH", "DETACH"),
    root=None,       # optional state dir; temp dir auto-cleaned if omitted
    clock=None,
)
```

Attributes and methods:

* `helper.script_path` – standalone executable Python script (fixed helper
  path for SSH/PTY/mux harnesses). `helper.root` holds `config.json`,
  `results.json`, and `calls/*.json`.
* `helper.set_result(op, *, status="ok", code="", records=(), payload=b"",
  delay=None, exit_code=None, observed_at=None, parser_version=None,
  remote_cost=None)` – configure the response for `op`:
  * `status="ok" | "rejected" | "inconclusive" | "unavailable"` → JSON response.
  * `status="unsupported"` → JSON response (`code` usually
    `unsupported_capability`; capability/protocol fences still apply).
  * `status="malformed"` / `"truncated"` → raw malformed/truncated bytes
    unless `payload` is supplied.
  * `status="timeout"` → executable sleeps `delay` (default 30 s) then exits
    124; in-process `handle` returns a timeout JSON response immediately.
  * Non-empty `payload` (`bytes` or `str`) overrides output with exact raw
    bytes (including control characters). `exit_code` overrides process exit.
* `helper.set_protocol(protocol, capabilities=None)`,
  `helper.set_capabilities(...)`, `helper.clean_env(extra=None)`,
  `helper.cleanup()`.
* `helper.run(request, *, env=None, cwd=None, argv=None, timeout=30.0,
  text=False)` → `subprocess.CompletedProcess` (bytes by default; pass
  `text=True` or use `run_text` for strings). Default env is clean
  `PATH` + `LANG=C`; pass `env=` to simulate hostile/extra environment.
* `helper.handle(request, *, argv=None, env=None, cwd=None, record=True)` →
  raw response `bytes` in-process; `helper.handle_json(request, **kwargs)` →
  parsed dict (raises on malformed raw bytes).

Recording properties:

* `helper.requests -> list[dict]` – parsed requests in invocation order
  (malformed stdin is stored as `{"_malformed": True, "raw": ...}`).
* `helper.invocations -> list[RecordedCommand]` – exact argv, stdin, env, cwd,
  start time and exit code of every executable/in-process call.
* `helper.responses -> list[dict]` – per-call response metadata.
* `helper.violations -> list[dict]` – e.g.
  `{"op": "TEST_ONLY", "code": "missing_test_only"}`.
* `helper.test_only_calls` / `test_only_requests`,
  `helper.submission_requests` / `submission_calls`,
  `helper.real_submissions` (accepted `SUBMIT` executions),
  `helper.test_only_without_flag`.

Protocol rules enforced by the fake helper:

* Protocol `< 3` (old helper) or an op outside `capabilities`/the typed
  operation set returns a JSON response
  `{"status": "unsupported", "code": "unsupported_capability", ...}` and never
  increments `real_submissions` or invokes the scheduler. Only protocol `3`
  advertises typed capabilities.
* `TEST_ONLY` **must** contain the exact token `--test-only` in
  `sbatch_argv`; otherwise it returns `status="rejected"`,
  `code="missing_test_only"`, records a violation, and does not count as a
  submission. A valid `TEST_ONLY` request also never increments submission
  counters, regardless of configured result status.
* Requests are one bounded JSON object in stdin; response JSON contains helper
  `protocol: 1` (the typed helper JSON contract, distinct from mux protocol
  3), `request_id`, `op`, `status`, `code`, `records`, `observed_at`,
  `parser_version`, `remote_cost`.
* `SUBMIT` with configured status `ok`/`accepted`/empty sets
  `executed_submission=true` and increments `real_submissions`.

---

## MuxTestHarness

In-process SSH route / MaxSessions / mux / PTY simulator. No real SSH sockets,
no network, no child processes required.

```python
harness = MuxTestHarness(
    *, max_sessions=1, protocol=3, timeout=5.0,
    helper=None,     # creates RecordingSlurmHelper(protocol=protocol)
    root=None, clock=None,
)
```

Connections and sessions:

* `await harness.open_route(name="default") -> RouteConnection` – opens (or
  returns existing open) connection; increments `connections_opened` on new
  connections. Multiple named routes model separate SSH connections (e.g.
  login vs container).
* `await harness.open_mux(*, protocol=None, route="default") -> MuxSession` –
  requires/auto-opens route; negotiates `min(client, server)`; minimum is 3,
  and a client or server below 3 raises `UnsupportedProtocolError` and records
  `bad_version`. Negotiated 3 exposes `session.capabilities` (the typed
  operations); there is no protocol-2 fallback, and a typed op unsupported by
  helper capability returns `{"status": "unsupported", "code":
  "unsupported_capability"}` without calling the helper.
* `await harness.open_direct(*, route="default") -> DirectSession` – direct
  fixed-helper channel; missing helper capability returns
  `unsupported_capability` without invoking the helper.
* `await harness.direct_request(op, payload=None, *, route="default",
  request_id=None, timeout=None) -> dict` – one-shot direct session.
* `await harness.open_pty(*, route="default", echo=True) -> PtySession` –
  live PTY channel.
* Every successful open consumes one session on that connection; exceeding
  `max_sessions` sets `second_session_detected=True`, records a
  `second_session` violation and raises `SessionLimitExceeded` (no
  `sessions_opened` increment; `sessions_attempted` increments).
* `await harness.disconnect(name=None)` closes sessions/streams/processes on
  named/all routes, marks connections closed, counts leaked streams/processes
  and increments `connections_closed`. Sessions used afterwards raise
  `ConnectionClosedError`.
* `await harness.close()` disconnects and cleans owned temp state; also an
  async context manager.

Session API (shared by `MuxSession` and `DirectSession`):

```python
await session.request(op, payload=None, *, request_id=None, timeout=None) -> dict
await session.inspect(kind="partitions", *, filters=None, request_id=None, timeout=None)
await session.test_only(sbatch_argv, *, sbatch_script=b"", constraints=None,
                        plan_digest="plan-digest",
                        renderer_revision="computemcp-slurm-renderer-v3",
                        request_id=None, timeout=None)
await session.submit(*, plan_digest=None, managed_job_id=None,
                     request_id=None)
await session.observe(*, managed_job_id=None, scheduler_id=None, request_id=None)
await session.cancel(*, managed_job_id=None, scheduler_id=None, request_id=None)
await session.close()
```

* `request` reuses `RecordingSlurmHelper` logic; `TEST_ONLY` without
  `--test-only` returns rejected and records `test_only_missing_flag`. A
  `status == "timeout"` response from helper config records `deadlock` and
  raises `HarnessTimeoutError`.
* Duplicate request IDs are flagged as `duplicate_frame` and raise
  `DuplicateFrameError`.
* Every typed op is appended to `harness.commands` as a `RecordedCommand`
  (`command` is the op name, `argv` is `("computemcp-mux.py", op, request_id)`
  for mux or `(helper.script_path, op, request_id)` for direct, `stdin` is the
  JSON request, `stdout` the JSON response; direct records the clean env).

Mux session extras:

* `session.negotiated_protocol`, `session.capabilities`,
  `session.is_open`, `session.route`.
* `session.send_frame(kind, payload=b"", *, request_id=None, seq=None)` –
  queue a frame; duplicate `(kind, request_id, seq)` sets
  `duplicate_frames_detected`, records violation and raises
  `DuplicateFrameError`.
* `session.inject_duplicate_frame(frame=None)` – re-deliver a duplicate and
  raise.
* `await session.recv_frame(timeout=None)` – pop the next frame; an explicit
  timeout records starvation and raises `HarnessTimeoutError`.
* `session.open_stream(kind="relay", request_id=None) -> MuxStream` with
  `.send(data)`, `.recv()`, `.close()`, `.reset()`. Streams not closed before
  session/route close increment `harness.leaked_streams` and record
  `leaked_stream`.

PTY session extras:

* `await pty.write(data)` / `await pty.read(timeout=None)` (echoed bytes when
  `echo=True`; timeout records starvation), `await pty.resize(rows, cols)`,
  attributes `window`, `writes`, `resizes`.
* `await pty.run(argv, *, env=None, cwd=None, stdin="", background=False)` –
  records a `PTY` command (`command` = argv[0] basename) and returns a
  `PtyProcess`; foreground processes finish immediately, `background=True` or
  `start_process(...)` leaves a running logical process.
* A running process not terminated before session close increments
  `harness.leaked_processes` and records `leaked_process`, then terminates.

Fault injection:

```python
harness.schedule_fault("deadlock", op="INSPECT")
harness.schedule_fault("starvation", op="OBSERVE", count=2)
harness.schedule_fault("duplicate_frame", op="SUBMIT")
```

Faults are consumed deterministically for the matching op (or `*`) and raise
`HarnessTimeoutError` (deadlock/starvation) or `DuplicateFrameError`
(duplicate frame), setting the corresponding flags and recording a violation.

Introspection / assertions:

* `harness.sessions_opened`, `sessions_attempted`, `connections_opened`,
  `connections_closed`, `active_sessions`/`sessions_active`,
  `open_connections`, `negotiated_protocol`.
* `harness.commands -> list[RecordedCommand]`, `harness.violations`,
  `harness.helper` (the `RecordingSlurmHelper`), `harness.clock`.
* `harness.second_session_detected`, `duplicate_frames_detected`,
  `duplicate_frames`, `deadlock_detected`, `starvation_detected`,
  `leaked_streams`, `leaked_processes`.
* `harness.assert_clean(allow=())` raises `HarnessViolationError` if any
  violation kind other than `allow` was recorded.

T02 example (MaxSessions=1 mux + separate container PTY):

```python
await harness.open_route("login")
mux = await harness.open_mux(route="login")          # consumes 1 session
await mux.inspect("partitions")
await mux.test_only(["sbatch", "--test-only", "job.sh"])
await mux.submit(managed_job_id="job-1")
await mux.observe(managed_job_id="job-1")
await mux.cancel(managed_job_id="job-1")
await harness.open_route("container")
pty = await harness.open_pty(route="container")
await pty.write("id\n")
assert await pty.read() == b"id\n"
await harness.disconnect("login")
```

---

## Acceptance-fixture mapping

* **Q01**: `file_barrier` coordinates two processed aliases racing for the
  last pool slot; fake scheduler is irrelevant to the pool lock itself.
* **Q03**: product crash tests can use `FakeSlurm` + `FakeClock` and the
  process/`slurmctl` interface; durable state stays per-test.
* **T01**: Exact argv/env/stdin/cwd are recorded by `FakeSlurm.records`,
  `RecordingSlurmHelper.invocations` and `MuxTestHarness.commands`; use
  `RecordedCommand.assert_managed_clean()` and
  `assert_no_real_submissions()`.
* **T02**: `MuxTestHarness` exposes connection/session/stream/process
  accounting, MaxSessions enforcement, protocol 3 negotiation and typed
  capabilities, direct vs mux paths, PTY traffic, disconnect and
  duplicate-frame/deadlock/starvation probes.
* **T03**: a protocol-2 helper reports explicit `unsupported_capability`
  without scheduler invocation, while `open_mux(protocol=2)` and
  `open_mux(protocol=1)` (or a protocol-2 server) fail closed with
  `UnsupportedProtocolError` and record `bad_version`.
* **I02/I03/I04**: `FakeSlurm` models heterogeneous GPU shapes, CPU-only, SMT,
  missing memory, multiple projects/unavailable sacctmgr, recycled IDs,
  same-UID rows, private accounting, missing estimates/unknown reasons, and
  malformed/truncated/control-character/huge-stderr/hang behavior modes.
