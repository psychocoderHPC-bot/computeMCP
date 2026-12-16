---
name: computeMCP
description: Use the Terok `compute` MCP to work on remote development/compute containers. Covers discovering available systems, running commands, persistent parallel PTY sessions, durable shared and private Slurm jobs, and transferring files. Trigger on remote compute, remote build/test/debug, run on another machine, GPU job, Slurm job list/wait/stop, multiple jobs, parallel remote sessions, copy files to/from a remote system, offline install without internet, computeMCP_targets, computeMCP_exec, computeMCP_job_*, computeMCP_session_*, computeMCP_file_*.
---

# computeMCP

A single MCP named **`compute`** gives access to one or more remote
development containers. All operations run **inside the remote development
container**, never on the gateway or compute host, and never on this container
unless a tool says so. You hold no SSH credentials; the gateway does the SSH.

The connection model is:

```
you (this container) --> compute MCP --> gateway --> remote dev container
```

## Before you act: load this skill

Read this entire skill before the first `computeMCP_*` call. Loading it is
mandatory for every compute MCP action: discovery, exec, sessions, file
transfer, and remote-agent delegation. Do not call `computeMCP_targets()`,
open a session, transfer a file, or delegate to a remote agent before you
have read this document. Skipping the load has already caused missed rules,
such as the non-TTY stdin warning in the "Run a command" section.

## 0. Tool names and client namespacing

This document names tools as the MCP server defines them (`computeMCP_targets`,
`computeMCP_exec`, `computeMCP_file_upload`, `computeMCP_session_*`, …).

Some MCP clients name-space every tool with the **server name**. In the Terok
container this server is registered as `compute` (see the MCP entry in
`opencode.json`), so such a client exposes a tool as `<server>_<tool>` — for
example, under **opencode**:

| Server tool (this doc) | opencode-visible tool |
| --- | --- |
| `computeMCP_exec` | `compute_computeMCP_exec` |
| `computeMCP_targets` | `compute_computeMCP_targets` |
| `computeMCP_file_upload` | `compute_computeMCP_file_upload` |
| `computeMCP_session_read` | `compute_computeMCP_session_read` |

The leading `compute_` is only the client's server-name prefix; the tool itself
is called `computeMCP_*`. Call whatever name the client exposes. Clients that
do not name-space (or a direct MCP call) use the bare `computeMCP_*` names
above.

## 1. Always discover first

Call `computeMCP_targets()` before anything else. It lists the systems this task
is allowed to use, with their state. Use **only** target names it returns —
targets are ACL-scoped and any other name is rejected.

```
computeMCP_targets()
```

Then, optionally, inspect one:

```
computeMCP_status(target)      # state, active route, clients, sharing, node_info, agent, last_error
```

A name such as `gpu-host.project-a` is one of several separate containers on the
same machine; `environment_of` then names the target it belongs to. They do not
see each other's files or processes, but they share the CPU and GPU, which
matters for benchmarks.

Each target also carries a **`sharing`** field, which matters for benchmarks:

- `"exclusive"` — the system is dedicated to this task (e.g. a Slurm
  allocation). Timings are meaningful.
- `"shared"` — other users/jobs may run concurrently. Benchmark results can be
  noisy; measure repeatedly and report the variance.
- `"unknown"` — the operator did not declare it. Treat as potentially shared.

Before running or reporting a benchmark, check `sharing` and say which it was.

Each target also carries a **`node_info`** field: an optional list of free-form
strings the operator wrote about the system, such as hardware, architecture, or
accelerators. For example:

```
["GPU nvidia", "x86 CPU", "AMD GPU"]
```

There is no fixed schema and no limited vocabulary — the operator can put any
human-readable text there. `computeMCP_targets()` and
`computeMCP_status(target)` return it per target.

An empty list means the operator provided no hints. You get no extra information
and must determine the system yourself (for example, inspect `/proc/cpuinfo`,
`nvidia-smi`, or `lscpu`) or ask the user.

Treat the hints as a starting hypothesis, understand them with your own
reasoning, and verify them against the actual system. They are guidance, never a
hard constraint.

### Remote AI agents (`agent`)

Each target may carry an **`agent`** field: an optional ordered list of remote
AI agents that the operator configured for that system, such as a different
model with different strengths. Each entry is a table with exactly two keys,
`agent` and `model`, both non-empty strings; spaces are allowed in both. For
example:

```toml
agent = [{ agent = "opencode", model = "GWen 3.5" }, { agent = "codex", model = "Sole" }]
```

`computeMCP_targets()` and `computeMCP_status(target)` return it as a list of
objects:

```
[{"agent": "opencode", "model": "GWen 3.5"}, {"agent": "codex", "model": "Sole"}]
```

An empty list means the operator configured no remote agent for the target. The
list order is the **priority order**: try the entries in order and fall back to
the **first working one**. The field is unrelated to the SSH `user = "agent"`
account name.

**Delegation workflow.** You can delegate a bounded task — for example running a
test matrix or drafting an implementation — to a remote agent on the target.
Start probes with an agent you can invoke there (for example `opencode` or
`codex` in a session), move to the next entry if it is unavailable, and keep the
work scoped and reviewable.

**Mandatory local review.** Remote agents do **not** have the Terok skills,
rules, or context. Treat their output as an untrusted draft: bring every result
back into this container and review it locally under the Terok rules before
using or reporting it. Never let a remote agent's claims stand as evidence.

If `computeMCP_targets` does not return a system you expect, or a target shows
`state != "connected"` with an error, report the gateway status. If the MCP
cannot reach the gateway at all (connection refused/timeout while
`COMPUTEMCP_GATEWAY` is set), the Terok Shield is likely blocking the
destination — the project `shield.allow`/`override` must permit the gateway host
(see the project's `project.yml`). **Do not try to bypass the gateway** (no
direct `ssh`, no host access).

If the `compute` MCP is not configured at all (no tools available, or
`COMPUTEMCP_GATEWAY`/`COMPUTEMCP_TOKEN` unset), you can request access
with the `computeMCP-handshake` tool **inside this container**:

```
computeMCP-handshake <project-id> --port <gateway-port> [--system myTargetHost]
```

It queues a request; a human must approve it **on the gateway host, not inside
this container** (`computeMCP-gatewayctl approve <request-id>`, or the console
`approve <request-id>`). Tell the human the request id and that it is waiting.
On approval the token is written to `~/.bashrc`, but the running agent will not
see it until restarted (tmux keeps its old environment) — the command prints an
`environment` block to paste into the MCP config. Never attempt to bypass the
gateway while waiting.

## 1.1 Choose the job

Some Slurm targets expose jobs instead of one fixed container. The gateway
reports route state and job state separately. A `computeMCP_job_start` result
for `kind="shared"` carries `route`, `route_state`, `job`, and `job_state`. A
route can be `connected` while the shared job is `pending`, and `RUNNING` from
the scheduler does not prove that the container sshd answers. A job becomes
`ready` only after the gateway verifies its endpoint.

Job states: `submitting`, `pending`, `starting`, `ready`, `stopping`,
`terminal`, `submission_unknown`.

Tools:

```
computeMCP_job_start(target, kind="private"|"shared", overrides?, root_mode?, clean_home?, request_id?)
computeMCP_job_list(target?)                  # own private jobs + each shared job
computeMCP_job_status(job_id)                 # state, slurm_job_id, root_mode, home, base_digest, node
computeMCP_job_wait(job_id, timeout=30.0)     # wait for ready or terminal
computeMCP_job_stop(job_id)                   # cancel, safe to repeat
```

Rules:

- The target route must already be open before `computeMCP_job_start`.
  Starting a job never opens a connection and never accepts a second factor.
  If a call fails with `requires a live route connection`, ask the operator to
  run `target-open <target>` (with `--2fa` when required), then retry.
- `kind="shared"` gets or creates the target's one shared job. Any authorized
  client may start it. If the active shared job has different settings, the
  result carries `settings_conflict` and the existing `job_id`; the gateway
  does not replace it.
- `kind="private"` submits a private Slurm job owned by your client and
  consumes one quota slot. It is rejected on a non-Slurm Docker target.
- `clean_home` selects the private job's home. Your value wins over the
  target's configured default. With neither set, the job uses the client's
  private home root. A leading `/` is accepted and stripped.
- A successful submit can return `pending`. Keep the `job_id` and call
  `computeMCP_job_wait` with the same id. Do not submit again because the job
  is queued.
- A `job_wait` timeout is not a failure. The Slurm job stays intact; wait
  again.
- Omit `job_id` on `computeMCP_exec`, `computeMCP_session_*`, and every
  `computeMCP_file_*` call to use the target's **current shared job only**.
  With no shared job, the call fails with `job not found`. With a shared job
  that is still pending, it fails with `job ... is not ready`.
- Pass `job_id` explicitly for a private job or for a specific shared job.
  Omitting it never selects your only private job. A `job_id` is valid only on
  a job-enabled Slurm target; a non-Slurm/legacy target rejects it with `400`
  `'job_id' is only valid on a Slurm job target` rather than silently using its
  container. On session operations, a supplied `job_id` must match the
  session's job; `computeMCP_sessions(..., job_id=...)` filters the list.
- `computeMCP_job_list` and `computeMCP_job_status` show your private jobs and
  the shared job. A foreign job id and an unknown id return the same
  `job not found` error.
- Only an operator may stop the shared job. You can stop your own private
  jobs.
- There is no MCP dry-run at this revision. Inspect quota with
  `computeMCP_job_list`/`computeMCP_job_status` before submitting. The
  operator CLI has `--dry-run`.
- A `submission_unknown` job may recover when the gateway reconciles by its
  `--comment` token. Do not resubmit it.
- A 502 that says `route mux helper did not complete its version handshake`
  carries the helper's own error after the colon. Report that text; retrying
  will not help.

On a non-Slurm Docker target there are no jobs. The shared container stays the
default, so plain calls work without a `job_id`:

```
computeMCP_exec(target="hal", command="nvidia-smi")
computeMCP_file_upload(target="hal", local_path="/tmp/run.sh", remote_path="/work/run.sh")
```

`computeMCP_job_start(target="hal", kind="shared")` returns
`target does not use Slurm jobs`.

## 2. Run a command

For short, non-interactive commands use `computeMCP_exec`. It returns
`exit_status`, `stdout`, `stderr`.

```
computeMCP_exec(target="myTargetHost", command="nvidia-smi")
computeMCP_exec(target="myTargetHost", command="cmake --build build -j", cwd="/work/picongpu")
```

- `cwd` is a directory **inside the remote container** (the shell runs there).
- `env` sets environment variables for the command (e.g. `OMP_NUM_THREADS`,
  `CUDA_VISIBLE_DEVICES`, `LD_LIBRARY_PATH`). They are exported in the remote
  shell, so they work even when the container sshd does not accept env.
- `stdin` pipes text to the command's standard input.
- `timeout` is in seconds; use it for commands that may hang.
- For anything expected to run more than a few seconds (builds, tests,
  debuggers, servers), use a persistent session instead — see below.

```
computeMCP_exec(target="myTargetHost", command="make -j", cwd="/work/proj",
             env={"OMP_NUM_THREADS": "32", "CUDA_VISIBLE_DEVICES": "0"})
computeMCP_exec(target="myTargetHost", command="wc -l", stdin="a\nb\nc\n")
```

### Non-TTY stdin can block stdin-reading CLIs

`opencode run ...` launched through `computeMCP_exec` can hang right after
logging `init` and never create a session. The process parks in `ep_poll` with
no network or DB activity, and only a hard kill ends it.

`computeMCP_exec` runs the command over SSH with no input payload, so the
remote command's stdin is an open pipe that never reaches EOF. Reading that
pipe blocks until the tool timeout. Redirect stdin explicitly:

```bash
opencode run "..." </dev/null
```

Passing a finite `stdin` payload through `computeMCP_exec` writes the input and
closes the channel, so a finite stdin payload closes the pipe after the input.
An interactive terminal gives a TTY, which is why the same command does not
block there.

Other non-TTY CLIs that read stdin can block the same way. Redirect stdin with
`</dev/null` unless the command consumes input.

## 3. Persistent and parallel sessions

Long-running work belongs in a PTY session. Sessions are **independent**: you
can open several on the **same target** and they run concurrently, so a long
build in one does not block another call or another session. Use a second
session to inspect a running build (`ps`, `tail`, `nvidia-smi`).

```
sid = computeMCP_session_create(target="myTargetHost", cwd="/work/picongpu")["session_id"]

computeMCP_session_write(sid, "cmake --build build -j32\n")   # include the newline
# ... start a second session while the build runs ...
sid2 = computeMCP_session_create(target="myTargetHost")["session_id"]
computeMCP_session_write(sid2, "nvidia-smi\n")

computeMCP_session_read(sid2)              # drain buffered output (max_bytes=0 = all)
computeMCP_session_read(sid)               # poll the build; exit_status set when done

computeMCP_session_resize(sid, columns=200, rows=50)
computeMCP_session_close(sid)              # terminates the remote process
```

Rules of thumb:

- `computeMCP_session_write` sends raw input; end commands with `\n`.
- `computeMCP_session_read` **returns and clears** the buffer. Pass `wait=<seconds>`
  to block until new output arrives, the session closes, or the timeout — this
  is the right way to watch a build without polling. The response carries
  `exit_status` (set once the process exits) and `closed`.

  ```
  computeMCP_session_read(sid, wait=30)     # wait for the next output, up to 30 s
  ```
- Always `computeMCP_session_close` sessions you no longer need.
- `computeMCP_sessions(target=None)` lists your sessions (optionally per target).

## 4. Transfer files

Two styles:

**Small text / inline** — content goes in the tool call/response:

```
computeMCP_file_write(target="myTargetHost", path="/work/notes.txt", content="hello\n")
computeMCP_file_read(target="myTargetHost", path="/work/notes.txt")
computeMCP_file_read_base64(target="myTargetHost", path="/work/blob.bin")   # binary read
computeMCP_file_write(target="myTargetHost", path="/work/x.bin", content="<base64>", encoding="base64")
```

**Large / binary / artifacts — streamed, nothing in context:**

```
computeMCP_file_upload(target="myTargetHost", local_path="/tmp/build.tar.gz", remote_path="/work/build.tar.gz")
computeMCP_file_download(target="myTargetHost", remote_path="/work/results.dat", local_path="/tmp/results.dat")
```

**Whole directory trees — also streamed per file:**

```
computeMCP_file_upload_tree(target="myTargetHost", local_path="/work/src", remote_path="/work/src")
computeMCP_file_download(target="myTargetHost", remote_path="/work/build", local_path="/tmp/build", recursive=True)
```

`computeMCP_file_upload_tree` mirrors a directory tree. It is incremental: re-run
with `skip_existing=True` to send only files still missing remotely, and use
`include=["*.cpp", "*.h"]` / `exclude=["build/*", "*.o"]` to filter.
`computeMCP_file_download(..., recursive=True)` mirrors a remote tree to disk.

- For `computeMCP_file_upload`/`computeMCP_file_download`, `local_path` is **in this
  container**, `remote_path` is **in the remote container**. Prefer these for
  anything large so file bytes never enter the conversation.
- Other file tools: `computeMCP_file_list(target, path)`,
  `computeMCP_file_stat(target, path)`, `computeMCP_file_mkdir`,
  `computeMCP_file_remove`, `computeMCP_file_rename(target, source, destination)`,
  `computeMCP_file_chmod(target, path, mode)` (octal, e.g. `"755"`).
- All paths are paths **inside the remote container**. The gateway host
  filesystem is not accessible.

## 4.1 Offline installs: compute nodes usually have no internet

Do not assume the remote container can reach the network. Many HPC compute
nodes resolve DNS but block outbound TCP. Test before installing:

```
computeMCP_exec(target="...", command="curl -sS -m 5 -o /dev/null -w '%{http_code}\n' https://pypi.org/simple/")
```

A 2xx status means the target has egress. Use it and install directly on the
target with `pip install`, `apt-get install`, or `git clone`; the staging
workflow below is only for a target whose test fails or times out.

A timeout or a non-2xx status means no egress. Do not build a tunnel to bypass
the site. Ask the operator if a proxy path is officially approved. Only then
fetch the dependencies here (this container has internet), upload the
artifacts, and install them offline:

The distro release matters for two things: the Python ABI (`cp312` vs `cp314`)
and system packages. A pure-Python `py3-none-any` wheel works across Ubuntu
releases; a CPython-specific binary wheel must match the target Python and a
manylinux tag its glibc satisfies. `.deb` files must come from the target
release.

1. Match the target first: `python3 -V`, `uname -m`, `/etc/os-release`. For the
   same Python and platform:
   `pip download --only-binary=:all: -d /tmp/wheels -r requirements.txt`.
   For a different Python or platform add
   `--python-version 3.12 --implementation cp --abi cp312 --platform manylinux2014_x86_64`
   (only together with `--only-binary=:all:`). Prefer wheels; a source build
   needs a compiler and headers on the target.
2. Record hashes (`sha256sum /tmp/wheels/*`) and upload the directory with
   `computeMCP_file_upload_tree(..., skip_existing=True)`. Put it on shared
   storage when login and compute nodes must both see it.
3. Install with no index:
   `python3 -m pip install --no-index --find-links DIR --target /path/pylibs -r requirements.txt`
   then run with `PYTHONPATH=/path/pylibs`, or install into a venv. For system
   packages, download matching `.deb` files and use `apt-get install
   --no-download` or `dpkg -i`. For conda, `conda-pack` an environment here and
   unpack it on the target.

Worked example: `pip download tabulate` here, upload the wheel, then on the
target `pip install --no-index --find-links DIR --target pylibs tabulate` and
`PYTHONPATH=pylibs python3 -c 'import tabulate; print(tabulate.__version__)'`.

## 5. Tool reference

| Tool | Purpose |
| --- | --- |
| `computeMCP_targets()` | List available systems + `sharing`/`node_info`/`agent` (do this first) |
| `computeMCP_status(target)` | State/route/clients/`sharing`/`node_info`/`agent`/errors for one system |
| `computeMCP_exec(target, command, cwd?, timeout?, env?, stdin?, job_id?)` | Short non-interactive command |
| `computeMCP_job_start(target, kind?, overrides?, root_mode?, clean_home?, request_id?)` | Start the shared job or submit a private Slurm job |
| `computeMCP_job_list(target?)` | List your private jobs plus shared jobs |
| `computeMCP_job_status(job_id)` | One job's state and effective settings |
| `computeMCP_job_wait(job_id, timeout?)` | Wait for ready or terminal; leaves the job intact |
| `computeMCP_job_stop(job_id)` | Cancel one job (operator-only for the shared job) |
| `computeMCP_session_create(target, cwd?, columns?, rows?, job_id?)` | New PTY session |
| `computeMCP_session_write(session_id, data, job_id?)` | Send input to a session |
| `computeMCP_session_read(session_id, max_bytes?, wait?, job_id?)` | Read+clear output; `wait` blocks for new output |
| `computeMCP_session_resize(session_id, columns, rows, job_id?)` | Resize terminal |
| `computeMCP_session_close(session_id, job_id?)` | Close session (kills remote process) |
| `computeMCP_sessions(target?, job_id?)` | List your sessions |
| `computeMCP_file_read(target, path, job_id?)` | Read text file |
| `computeMCP_file_read_base64(target, path, job_id?)` | Read binary file |
| `computeMCP_file_write(target, path, content, encoding?, job_id?)` | Write text/base64 |
| `computeMCP_file_upload(target, local_path, remote_path, append?, parents?, recursive?, job_id?)` | Stream upload (file or dir) |
| `computeMCP_file_upload_tree(target, local_path, remote_path, skip_existing?, include?, exclude?, job_id?)` | Recursive incremental upload |
| `computeMCP_file_download(target, remote_path, local_path, recursive?, job_id?)` | Stream download (file or dir) |
| `computeMCP_file_chmod(target, path, mode, job_id?)` | Change permissions |
| `computeMCP_file_list(target, path, job_id?)` | List directory |
| `computeMCP_file_stat(target, path, job_id?)` | Stat a path |
| `computeMCP_file_mkdir(target, path, job_id?)` | Create directory (+parents) |
| `computeMCP_file_remove(target, path, job_id?)` | Remove file/dir |
| `computeMCP_file_rename(target, source, destination, job_id?)` | Rename/move |

## 6. Workflow example (remote build + test on a GPU system)

```
systems = computeMCP_targets()                       # 1. discover
computeMCP_status("myTargetHost")                             #    check it is connected

sid = computeMCP_session_create(target="myTargetHost", cwd="/work/alpaka")["session_id"]
computeMCP_session_write(sid, "cmake -S . -B build -DCMAKE_BUILD_TYPE=Release\n")
computeMCP_session_write(sid, "cmake --build build -j\n")

# while it builds, use a second session to watch
sid2 = computeMCP_session_create(target="myTargetHost")["session_id"]
computeMCP_session_write(sid2, "nvidia-smi; ps -eo pid,pcpu,comm --sort=-pcpu | head\n")
computeMCP_session_read(sid2)
computeMCP_session_close(sid2)

computeMCP_session_read(sid)                         # poll until exit_status is set
computeMCP_session_write(sid, "ctest --test-dir build --output-on-failure\n")
computeMCP_session_read(sid)
computeMCP_file_download(target="myTargetHost", remote_path="/work/alpaka/build/results.xml",
                      local_path="/tmp/results.xml")
computeMCP_session_close(sid)
```

## 6.1 Two-job Slurm example

Run two independent benchmarks side by side and keep their job ids apart:

```
# 1. Inspect the target. The route may be open before any job is ready.
#    If it is absent, ask the operator to run `target-open frontier` first.
computeMCP_status("frontier")

# 2. Submit two private jobs with different clean homes. Both may stay pending.
a = computeMCP_job_start(
    target="frontier", kind="private",
    overrides={"gpus-per-node": 1},
    root_mode="clean", clean_home="/benchmarks/run-42",
)
b = computeMCP_job_start(
    target="frontier", kind="private",
    overrides={"gpus-per-node": 1},
    root_mode="clean", clean_home="/benchmarks/run-43",
)
a_id, b_id = a["job_id"], b["job_id"]

# 3. Wait without resubmitting. A timeout leaves both jobs intact.
computeMCP_job_wait(a_id, timeout=3600)
computeMCP_job_wait(b_id, timeout=3600)
computeMCP_job_list(target="frontier")

# 4. Address each job explicitly on exec, sessions, and transfers.
computeMCP_exec(target="frontier", job_id=a_id, command="nvidia-smi")
computeMCP_file_upload(
    target="frontier", job_id=b_id,
    local_path="/tmp/bench.tar.gz", remote_path="/bench/bench.tar.gz",
)

# 5. Stop your own job. The other job keeps running.
computeMCP_job_stop(a_id)
```

An unqualified call such as `computeMCP_exec(target="frontier", command="hostname")`
would address the target's shared job, not `a_id` or `b_id`. That is why the
`job_id` is passed on every call that must reach a private job.

To reuse one environment across two jobs, start the shared job once and omit
`job_id`:

```
shared = computeMCP_job_start(target="frontier", kind="shared")
computeMCP_exec(target="frontier", command="hostname")
computeMCP_exec(target="frontier", job_id=shared["job_id"], command="nvidia-smi")
```

## 7. Rules

- Read this skill before the first `computeMCP_*` call; loading is mandatory
  for all compute MCP actions.
- Call `computeMCP_targets()` first; use only returned target names.
- All `computeMCP_*` operations run inside the **remote development container**,
  not on the host and not on the gateway.
- Use `computeMCP_exec` for short commands; sessions for anything long-running.
- Use multiple sessions on the same target for parallelism.
- On a job-enabled Slurm target, keep every `job_id`. Omit `job_id` only for
  the current shared job.
- A pending job is not a failure. Wait with `computeMCP_job_wait`; never
  resubmit to make a queued job start sooner.
- Stop only your own private jobs. Only an operator may stop the shared job.
- Check route state and job state separately. A connected route can still have
  no ready job.
- Use `computeMCP_file_upload`/`computeMCP_file_download` for large or binary files.
- Check egress before installing. If the target has internet, install there
  directly. Only when it does not, download the dependencies in this container,
  upload them with `computeMCP_file_upload*`, and install with
  `--no-index --find-links`.
- If a target is unavailable, report the `computeMCP_status`/error — do not try to
  reach the host directly.
- Close sessions you create.
- Check `sharing` before trusting benchmark numbers; only `"exclusive"` systems
  give stable measurements.
- Read `node_info` and treat it as a hypothesis, not ground truth; verify it
  against the actual system.
- Try `agent` entries in list order and fall back to the first working one.
  Remote agents lack the Terok skills: review every result locally before
  trusting or reporting it.
