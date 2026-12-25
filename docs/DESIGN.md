# dacq design

dacq (Distributed Agent Compute Queue) is one small Go binary that queues heavy commands started by
coding agents, so several agents can share a machine, and can send portable commands to an idle
machine on the same Tailscale network.

This file is the contract between packages. If code and this file disagree, fix one of them in the
same PR.

## Goals

- **Light.** One static binary. Daemon under 20 MB RSS and about 0% CPU when idle. Three
  dependencies: `golang.org/x/sys`, `github.com/Microsoft/go-winio`, `github.com/BurntSushi/toml`.
- **Transparent.** `dacq run -- X` has X's output, exit code and signals.
- **Never the reason work stops.** No daemon, no hub or no network means the command still runs.
- **Local first.** Every machine protects itself. The hub only adds placement.
- **Windows and Linux are equal.** macOS should compile; it is not a target yet.

Non-goals: multi-user scheduling, containers, preemption, a web UI, running untrusted code.

## The real fleet (measured 2026-12-24)

| Node | OS | CPU | RAM | Notes |
|---|---|---|---|---|
| desktop | Windows 11 | i5-1145G7, 4c/8t | 32 GB | No Go or gcc on PATH, little free disk |
| lapless | Ubuntu 26.04 | i7-8650U, 4c/8t | 15 GB | Often runs a 6 GB VM. Reaches 95-98 C under any load |
| linuxbox (latitude7370) | Mint | m7-6Y75, 2c/4t, fanless | 15 GB | Always on, runs the user's services. Natural hub |

Lessons that shape the scheduler:

- **Free swap is not a signal.** Both Linux machines sit at 91-97% swap used while healthy, with
  gigabytes available. Gate on `MemAvailable` and on memory *pressure* (PSI), never on free swap.
- **Temperature is a weak signal.** lapless is at 95 C with one busy core. A temperature gate may
  reduce concurrency to one job. It must never stop the only job.
- **Load is bursty.** Machines are idle most of the day, then get five jobs in a minute.

## Execution model

**A foreground `run` executes in the client, not in the daemon.** The client asks the daemon for a
lease, waits, then starts the command itself. This keeps the terminal, environment, sandbox, cgroup
and permissions of whoever called it. A daemon that ran commands for clients would be a way out of an
agent's sandbox. The daemon only counts.

`submit` and jobs arriving from another node have no client to run in, so the daemon runs those.
Both paths use `internal/proc`.

### Lease lifecycle

1. Client opens `POST /v1/lease` and keeps the response open. Events arrive as NDJSON.
2. `queued` (position, reason) is sent at once if it cannot start, then when position or reason
   changes, at most every 5 s, plus a keepalive every 15 s.
3. `granted`: client starts the command and posts `/v1/jobs/{id}/started` with its `TreeRef`.
4. Client posts `/v1/jobs/{id}/finished` with exit code and usage, then closes.
5. If the stream drops without `finished`, the client died. The daemon releases the lease once the
   process tree is gone, and kills the tree if it is still alive after 5 s. If `started` never came,
   it releases at once.

### Waiting longer than a tool timeout

Agents' tools time out. With `--max-wait D`, a client that is still queued after D exits **75**. Its
ticket is *parked*: it keeps its place. Running the same command again from the same directory and
session reclaims it. A parked ticket never blocks others; it is skipped while nobody is there to run
it. It expires after `park_ttl` (10 min).

### Nesting

`DACQ_JOB` is set in the environment of every job. `run` inside a job runs the command directly. Any
other rule deadlocks a one-slot machine.

### Exit codes

| Code | Meaning |
|---|---|
| the command's own | It ran |
| 75 | Still queued; place kept. Run the same command again |
| 76 | Infrastructure failed after a remote command started; result unknown |
| 124 | Time limit reached; tree killed |
| 125 | dacq was used wrongly or failed before running anything |
| 130 | Cancelled |

dacq's own messages go to stderr, prefixed `dacq: `. A job that starts at once prints nothing.

## Scheduler (`internal/sched`)

Pure and deterministic: no I/O, no goroutines, no clock. Time and metrics are arguments. That is what
makes it testable, so keep it that way.

- **Classes.** `heavy` jobs take `weight` of `heavy_slots`. `light` jobs take one of `light_slots`.
  Default is heavy; a command becomes light on request or once history shows it is short and small
  (p90 under 20 s and 400 MB, after 3 runs).
- **Order.** First come, first served per class. A later job may start first only if it cannot delay
  an earlier one (backfill). A blocked heavy job reserves its slots and memory, so small jobs cannot
  starve it.
- **Memory.** A job needs a budget: explicit, else learned p90 peak x 1.2, else a class default. It
  starts if `MemAvailable - unmaterialised budgets - budget >= mem_floor`. A job's unmaterialised
  budget is its budget minus its current RSS, for its first 60 s, then zero.
- **Pressure.** On Linux, no new job while PSI memory `some avg10` exceeds `mem_pressure_max`.
- **CPU.** No *additional* heavy job while CPU idle is under `cpu_idle_min`.
- **Temperature.** If `temp_max` is set, no *additional* heavy job above it.
- **Settle.** After starting a heavy job, wait `settle` (3 s) before the next, so metrics catch up.
- **No external deadlock.** With none of our jobs running, CPU and temperature gates do not apply, and
  memory gates relax after `mem_patience` (2 min) unless available memory is under a hard 256 MB.
- **Exclusive key.** Jobs with the same `lock_key` never overlap. Off by default.
- **Every wait has a reason** a person can read: "waiting for memory: needs 2.0 GB, 1.1 GB free".

## Processes (`internal/proc`)

Killing a job kills the whole tree. Nothing survives a cancel, a time limit or a dead client.

- **Linux:** own process group, `PR_SET_PDEATHSIG` on the direct child, SIGTERM then SIGKILL after
  10 s. If the caller is in the foreground of a terminal, hand the terminal over so Ctrl-C and
  prompts work.
- **Windows:** a Job Object with `KILL_ON_JOB_CLOSE`, assigned before the child runs (start suspended).
  Nested jobs are normal: agents run inside Job Objects too. Resolve `.cmd`/`.bat` shims such as
  `npm`, and quote arguments for `cmd.exe` correctly; that is a known injection hazard.
- `TreeRef` carries PID and start time, so a reused PID is never signalled.
- Jobs run at lower CPU priority by default (`nice 5`, `BELOW_NORMAL_PRIORITY_CLASS`).

## Local API (`internal/ipc`, `internal/daemon`)

HTTP/JSON over a Unix socket (mode 0600, in a 0700 directory) or a named pipe (current user only).
Types are in `internal/proto`.

| Method and path | Purpose |
|---|---|
| `POST /v1/lease` | Acquire; NDJSON `Event` stream held for the life of the job |
| `POST /v1/jobs/{id}/started`, `/finished` | Lease reports |
| `POST /v1/jobs` | Submit; returns `Job` |
| `POST /v1/offload` | Body is `JobSpec`. NDJSON `Event` stream: output and `finished`, or `local` meaning nothing started and the client should take a lease. Dropping the stream cancels the job |
| `GET /v1/jobs`, `GET /v1/jobs/{id}` | Read |
| `GET /v1/jobs/{id}/wait?timeout=` | Long poll until the job ends |
| `GET /v1/jobs/{id}/logs?follow=&tail=` | Raw output |
| `POST /v1/jobs/{id}/cancel` | Cancel |
| `GET /v1/status` | `NodeStatus` |
| `GET /v1/fleet` | `Fleet`, asked from the hub |

State is a directory of small files: a JSONL history used for learning, and one log file per daemon-run
job, with size and age limits. No database. After a restart the daemon must not over-admit: it
re-adopts live trees from its state and marks dead ones `lost`.

## Fleet (`internal/hub`)

Control goes through the hub. **Job data goes directly between nodes**, since the hub is the weakest
machine.

1. Each daemon with a `[fleet]` section posts a `Heartbeat` every 5 s, and at once when a job starts or
   ends. A node missing for 20 s gets no work.
2. For an offloadable job, the origin daemon asks the hub to place it (`POST /v1/hub/place`, long poll).
   The hub answers with a node, or `local`. If nothing fits yet, the request waits in the **global
   queue**, in order.
3. The origin talks to the worker: `POST /v1/remote/prepare`, then `POST /v1/remote/jobs`. The worker
   puts the job in its own **local queue**, so its own limits always win. Checkout and dependency setup
   run inside the job's slot (`daemon.Prepare`), since `npm ci` can be as heavy as the job.
4. Output streams back to the origin, which relays it to the client.

Placement is a pure function of fleet state and request. Filter by requirements (`os`, `arch`, tools,
free memory, `accept_remote`), then prefer: a free slot, then a warm repo, then the most headroom, then
the lowest name. Prefer local when local could start now. Placed jobs count against a node until its
next heartbeat reports them, so a burst does not all land on one machine.

Failures: hub unreachable, or worker lost **before** the command started: run locally. Worker lost
**after** it started: exit 76. Never silently run a command twice.

### Security

A node that accepts remote jobs runs commands sent over the network. So:

- `accept_remote` is **false** by default.
- The network listener binds only to the machine's Tailscale address, never `0.0.0.0`. It refuses to
  start if there is none. A loopback address is allowed for tests.
- Every network request needs the fleet token (`Authorization: Bearer`), compared in constant time.
  The token is a 0600 file, never a flag, log line or error message.
- Only the environment variables in `env_pass` are forwarded. The caller's environment is not sent.
- The network listener serves only `/v1/remote/*`, `/v1/hub/*` and the job routes for remote jobs.
- Request bodies and path components have limits. IDs from the network never reach a path unvalidated.

## Workspaces (`internal/workspace`)

A remote job runs on an exact copy of the caller's working tree, dirty files included.

- **Snapshot without touching the caller's repo.** Temporary index (`GIT_INDEX_FILE`) and temporary
  object directory (`GIT_OBJECT_DIRECTORY`, with the real one as alternate). After a snapshot the
  user's index, refs, objects and files are byte for byte unchanged.
- Includes tracked, modified, deleted and untracked files. Ignored files stay behind unless
  `.dacq.toml` lists them.
- **Send only what is missing.** The worker says which recent commits it has; the origin sends a thin
  pack. No `git fetch` from GitHub, so workers need no credentials.
- **Warm trees.** Each worker keeps a few reusable checkouts per repo. Moving one to a new snapshot
  rewrites only changed files, keeping mtimes and ignored files such as `node_modules`, and removes
  untracked leftovers. One job per tree at a time.
- **Dependencies are native to the worker.** Never copy `node_modules`. Run the setup command (from
  `.dacq.toml`, else detected from the nearest lockfile) only when the lockfile hash changed.
- Remote paths in output are rewritten to the caller's, including across chunk boundaries.
- `--pull GLOB` copies matching outputs back, and refuses paths outside the tree.
- Not supported yet: submodules, Git LFS. Say so and run locally.

## Commands

| Command | Owner |
|---|---|
| `run`, `submit`, `wait`, `logs`, `cancel`, `status`, `doctor`, `agents` | client |
| `daemon` | core |
| `hub`, `token` | fleet |
| `service` | platform |

`dacq run [--light|--heavy] [--weight N] [--mem 2g] [--max-wait 90s] [--time-limit 20m] [--lock KEY]
[--offload] [--where os=linux,tool=node] [--pull GLOB] -- command args...`

## Files

| What | Linux | Windows |
|---|---|---|
| Config | `~/.config/dacq/config.toml` | `%APPDATA%\dacq\config.toml` |
| State, logs, caches | `~/.local/state/dacq` | `%LOCALAPPDATA%\dacq` |
| Endpoint | `$XDG_RUNTIME_DIR/dacq/dacq.sock` | `\\.\pipe\dacq-<user SID>` |

`DACQ_HOME` moves all of them under one directory. Every test uses it.
