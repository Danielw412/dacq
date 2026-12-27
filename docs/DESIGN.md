# dacq design

dacq (Distributed Agent Compute Queue) is one small Rust binary that queues heavy commands started by
coding agents, so several agents can share a machine, and can send portable commands to an idle
machine on the same Tailscale network.

This file is the contract between packages. If code and this file disagree, fix one of them in the
same PR.

## Goals

- **Light.** One binary. Daemon under 10 MB RSS and about 0% CPU when idle. One thread, no HTTP in the daemon, no
  database. Dependencies are listed in `Cargo.toml`; each one costs build time on small laptops.
- **Transparent.** `dacq run -- X` has X's output, exit code and signals.
- **Never the reason work stops.** No daemon, no hub or no network means the command still runs.
- **Local first.** Every machine protects itself. The hub only adds placement.
- **Windows and Linux are equal.** macOS should compile; it is not a target yet.

Non-goals: multi-user scheduling, containers, preemption, web control of jobs, running untrusted code.

## Scheduling on small machines

- **Free swap is not a signal.** Linux laptops can sit at 91-97% swap used while healthy, with
  gigabytes available. Gate on `MemAvailable` and on memory *pressure* (PSI), never on free swap.
- **Temperature is a weak signal.** A laptop can reach 95 C with one busy core. A temperature gate may
  reduce concurrency to one job. It must never stop the only job.
- **Load is bursty.** Machines are idle most of the day, then get five jobs in a minute.

## Execution model

**A foreground `run` executes in the client, not in the daemon.** The client asks the daemon for a
lease, waits, then starts the command itself. This keeps the terminal, environment, sandbox, cgroup
and permissions of whoever called it. A daemon that ran commands for clients would be a way out of an
agent's sandbox. The daemon only counts.

`submit` and jobs arriving from another node have no client to run in, so the daemon runs those.
Both paths use `proc`.

### Lease lifecycle

1. The client connects and sends `Request::Lease`.
2. `Queued` (position, reason) comes back at once if the job cannot start, then when position or reason
   changes, at most every 5 s.
3. `Granted`: the client starts the command and sends `Report::Started` with its `TreeRef`.
4. The client sends `Report::Finished` with the outcome, then closes.
5. If the connection drops without `Finished`, the client died. The daemon releases the lease once the
   process tree is gone, and kills the tree if it is still alive after 5 s. If `Started` never came, it
   releases at once.

A client that is stuck loses its lease: 10 s to take an event, 30 s from `Granted` to `Started`. While the
connection is open and the command runs, nothing else ends a lease.

`dacq cancel` on a running lease sends `Cancelled` to the client, which kills its own tree, reports
`Finished` and exits 130. The daemon steps in only if `Finished` has not come after 15 s.

If the connection drops while the client is still queued, the client redials for 5 s before it runs the
command unqueued, so that a daemon restart does not start the whole line at once. A daemon listens before
it does anything slow.

### Waiting longer than a tool timeout

Agents' tools time out. With `--max-wait D`, a client that is still queued after D exits **75**. Its
ticket is *parked*: it keeps its place. Running the same command again from the same directory and
session reclaims it. A parked ticket never blocks others; it is skipped while nobody is there to run
it. It expires after `park_ttl` (10 min).

The optional project and purpose labels have no effect on placement, learning or ticket identity.
Reclaiming a parked ticket replaces its labels with those of the retry.

The session is the ID that Claude Code, Codex, OpenCode or Antigravity puts in the environment of the
commands it runs; without one, command and directory decide. A lease carries the first 4 KB of the command
line. If there is more, a last word such as `... 99200 more, 1.7 MB, 5d41402abc4b2a76` stands for the rest;
it ends in a hash, so that different commands stay different.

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

## Scheduler (`sched`)

Pure and deterministic: no I/O, no tasks, no clock. Time and metrics are arguments. That is what
makes it testable, so keep it that way.

- **Classes.** `heavy` jobs take `weight` of `heavy_slots`. `light` jobs take one of `light_slots`.
  Default is heavy; a command becomes light on request or once history shows it is short and small
  (p90 under 20 s and 400 MB, after 3 runs).
- **Order.** First come, first served per class. A later job may start first only if it cannot delay
  an earlier one (backfill). In its own class it may pass only jobs that wait for a lock, and only if
  all of them would still fit beside it. The first job in each line, and those that wait for a lock,
  keep their memory from every later job, so small jobs cannot starve a heavy one.
- **Memory.** A job needs a budget: explicit, else learned p90 peak x 1.2, else a class default. It
  starts if `MemAvailable - unmaterialised budgets - budget >= mem_floor`. A job's unmaterialised
  budget is its budget minus its current RSS, for its first 60 s, then zero.
- **Pressure.** On Linux, no new job while PSI memory `some avg10` exceeds `mem_pressure_max`.
- **CPU.** No *additional* heavy job while CPU idle is under `cpu_idle_min`.
- **Temperature.** If `temp_max` is set, no *additional* heavy job above it.
- **Settle.** After starting a heavy job, wait `settle` (3 s) before an additional one, so metrics catch
  up. "Additional" always means that another heavy job runs; light ones do not count. A job that was
  passed by a later one is spared the CPU, temperature and settle gates, or the later one would delay it.
- **No external deadlock.** With none of our jobs running, CPU and temperature gates do not apply, and
  memory gates relax after `mem_patience` (2 min) unless available memory is under a hard 256 MB. The
  two minutes go on while a client is away with a parked ticket.
- **Exclusive key.** Jobs with the same `lock_key` never overlap. Off by default.
- **Pause.** `dacq pause` holds back every job, those of other machines too, except those with one lock key.
  Jobs that run go on. A held job keeps no slot or memory from one that may start. A pause always has an
  end, at most 12 h away, since whoever asked for it may be gone by then; it survives a daemon restart. The
  same request again starts the time anew, and any other is refused, so that one agent cannot cut short
  what another one measures. `dacq resume` ends it, whoever asks: a person must always be able to.
- **Every wait has a reason** a person can read: "waiting for memory: needs 2.0 GB, 1.1 GB free".

## Processes (`proc`)

Killing a job kills the whole tree. Nothing survives a cancel, a time limit or a dead client.

- **Linux:** each command runs below a *guard*, a fork of dacq that never execs. It is a child subreaper,
  so `setsid` and double forks do not escape it. `PR_SET_PDEATHSIG` tells it when dacq dies (it follows
  the thread that started the guard; dacq has one), and it then kills the tree at once, also without a
  daemon or in a sandbox with PIDs of its own. A cancel is SIGTERM, then SIGKILL after 10 s. Children left
  behind by a finished command get 0.2 s to finish, then SIGTERM, then SIGKILL after 2 s. The command has
  its own process group. If the caller is in the foreground of a terminal, hand the terminal over so
  Ctrl-C and prompts work: at the start if both stdin and stdout are the terminal, else when the command
  first asks for it, so that `dacq run -- X | less` works. `proc/linux.rs` lists what still escapes.
- **Windows:** a Job Object with `KILL_ON_JOB_CLOSE`, assigned before the child runs (start suspended).
  Nested jobs are normal: agents run inside Job Objects too. Resolve `.cmd`/`.bat` shims such as
  `npm`, and quote arguments for `cmd.exe` correctly; that is a known injection hazard.
  A kill is immediate, since Windows can only ask a whole console to stop. A tree's memory is what it has
  committed: Windows does not overcommit, so that is what runs out.
- `TreeRef` carries PID and start time, so a reused PID is never signalled.
- Jobs run at lower CPU priority by default (`nice 5`, `BELOW_NORMAL_PRIORITY_CLASS`).

## Connections (`wire`, `ipc`, `daemon`)

Every connection, local or not, carries the same frames: a kind byte, a big-endian u32 length, and the
bytes. JSON frames hold messages; output and packs travel as raw bytes. One request per connection, and
closing a connection means "I am gone", which is how a dead client or node is noticed without
heartbeats. These connections never carry HTTP.

Locally that is a Unix socket (mode 0600, in a 0700 directory) or a named pipe (current user only). The
first frame is a `proto::Request`; the replies to each are documented there. JSON replies are wrapped in
`proto::Reply`, so an error can always be told apart. `Lease` and `Offload` reply with a sequence of
`Event`s, each wrapped the same way.

State is a directory of small files: a JSONL history used for learning (1 MB), a performance log (1 MB), the
jobs that have not ended, a pause, and the output of daemon-run jobs. Of each job's output the first 4 MB and at least the last 4 MB
are kept, for 7 days and up to 100 MB in all. No database. On a full disk history and output get lost, never
jobs. A caller's environment is never stored or shown.

After a restart the daemon must not over-admit: it re-adopts live trees from its state and marks dead ones
`lost`. Until that is done it admits nothing. A daemon that is told to stop ends the jobs it runs itself
and closes every connection; clients' jobs go on, and count in the next daemon. `Tied` asks which jobs
would end: its own, among them those of other nodes, and those it has sent away, since a closed connection
cancels them.

Learned budgets and classes are per command and repository, whichever worktree it runs in. Runs that
failed may have stopped early: without a good one they never lower a budget, and only good ones count
towards the 3 runs that make a command light. Nothing is learned from jobs of other nodes: the queue does
not know their repository.

A daemon-run job whose command could not be started ends with code 125, a reason and no `started_ms`.

### What is written down about performance

`dacq stats` reads two files, also without a daemon, and nothing else depends on them.

- **The history** says of each job when it got its slot and how long it waited, by cause. A job behind another
  one waits for what that one waits for. The time from its slot to `started_ms` is setup. A job that was
  offloaded has these only in the history of the machine that ran it.
- **`perf.jsonl`** has a reading of the machine every 30 s while there are jobs, and none without, so an idle
  daemon still does nothing. CPU use counts from one reading to the next, so the first one after a quiet time
  is left out. It also says what became of each request to offload, and why if it ran here after all.

Both stay on their machine. Causes are for counting and are not sent to other nodes; the reason is for people.

## Fleet (`hub`)

Control goes through the hub. **Job data goes directly between nodes**, since the hub is the weakest
machine.

1. Each daemon with a `[fleet]` section keeps a connection to the hub and sends its
   `NodeStatus` every 5 s, and at once when a job starts or ends. A node missing for 20 s gets no work.
2. For an offloadable job, the origin daemon asks the hub to place it. The hub answers with a node, or
   "local". If nothing fits yet, the request waits in the **global
   queue**, in order.
3. The origin connects to the worker, asks which commits it has, and sends the pack and the job. The
   worker puts the job in its own **local queue**, so its own limits always win. Checkout and dependency setup
   run inside the job's slot (`daemon::Prepare`), since `npm ci` can be as heavy as the job.
4. Output streams back to the origin, which relays it to the client. When the job is done, files that
   match `--pull` follow.

Placement is a pure function of fleet state and request. Filter by requirements (`os`, `arch`, tools, free
memory, `accept_remote`), then prefer: a free slot, then a warm repo, then the most headroom, then the
lowest name. Prefer local when local could start now. A paused node gets no jobs, and a paused origin sends
its own away; only a job that can run nowhere else waits for the end of a pause. Placed jobs count against a
node until its next heartbeat reports them, so a burst does not all land on one machine. A job waits only
for nodes that can take it later, and a later job of its class does not take their room. The requirements
bind the origin too: if it does not meet them, "local" is only the answer when no node that is online ever
could, and says why. For its first 16 s a hub does not say that, since the nodes are still connecting.

`--max-wait` covers the global queue too. When it passes, the daemon withdraws the job and answers
`Local`; the client then takes a lease with no wait left, and exits 75 if there is no room. Only the side
that placed the job can tell whether it started, so the client never decides this by hanging up.

Failures: hub unreachable, worker lost **before** the command started, or no such program there: run
locally. Worker lost **after** it started: exit 76. Never silently run a command twice.

`--where` binds the origin too: if it names another OS, architecture or node, the client exits 125 (or 75
once `--max-wait` has passed) instead of running the command locally.

So that the origin always knows which it is, the worker asks before it starts: when the job has its slot
and its files are ready it sends `Ready`, and the command starts only after the origin's `Go`. No `Go`
sent means that nothing ran and nothing will. So when a wait runs out before that, the origin just hangs up
and answers `Local` at once; the worker then cancels the job.

Both ends of a network connection send a sign of life every 5 s and give up after 20 s without one, since
a sleeping laptop closes nothing. An origin that hangs up on purpose says so, and its job is cancelled at
once; one that is lost leaves its job 5 s to finish.

On the worker a command gets the daemon's own environment plus the forwarded variables. What setup prints
goes to stderr, so that stdout is the command's alone. Without a git repository (only with `--where
node=NAME`) it runs in an empty directory. If `--pull` fails after the command succeeded, the exit code is
76: the caller must not go on with files that never came.

### Security

A node that accepts remote jobs runs commands sent over the network. So:

- `accept_remote` is **false** by default.
- The network listener binds only to the machine's Tailscale address, never `0.0.0.0`. It refuses to
  start if there is none. If `fleet.hub` is itself a loopback address, as in tests, everything stays on
  loopback instead. Peers outside the Tailscale ranges are dropped, and a node sends its token only over a
  connection that runs through Tailscale: with Tailscale down, the hub's name can lead to a stranger.
- The first frame of a network connection carries the fleet token, compared in constant time. Nothing
  else is read before it, and a stranger gets no hint of what is listening. The token is a 0600 file,
  never a flag, log line or error message. Tailscale encrypts the traffic.
- Only the environment variables in `env_pass` are forwarded, and the worker applies its own `env_pass`
  again. The caller's environment is not sent. Statuses sent to the hub carry no environment at all.
- The network understands only `hub::NetRequest`, a separate type from the local `proto::Request`.
- Frames, streams, waiting times and connection counts have limits. IDs from the network never reach a path unvalidated.

## Read-only dashboard (`cli`)

`dacq dashboard` is a separate foreground client on any machine with a daemon. It binds only
to 127.0.0.1. Tailscale Serve can provide private HTTPS access under the host's tailnet policy.
Only this client speaks HTTP, with bounded requests, timeouts and a connection limit.
It serves an embedded page and a summary of `Request::Fleet`. A daemon without a fleet returns
`None`, in which case the client reads `Request::Status`. A failed request leaves the last
snapshot marked stale in the browser until a refresh succeeds.

The browser polls every five seconds while visible. Concurrent viewers share a short cache.
There is no polling without viewers. The page keeps recent CPU readings in memory in the tab.
The summary includes program basenames and the public job labels. The viewer maps known tools
and subcommands to fixed activity names without forwarding arguments. A running job without
`started_ms` holds a slot but is still starting. Its elapsed time counts from creation until
the command starts, then from launch. The origin uses the repository
lookup for learning to name the project, or uses the caller's override. It resolves the name before
offloading so the worker needs no origin path. The agent supplies the purpose in the same call.
The optional `JobSpec.label` and `PlaceRequest.label` fields carry this information. The hub
returns up to 50 labels with origins in `Fleet.waiting` alongside the total number awaiting placement.
The dashboard translates queue reasons into fixed messages so lock keys and pause text stay private. Offline nodes
retain their last-seen time but contribute no jobs or capacity. The demo needs no daemon.

## Workspaces (`workspace`)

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
- **Line endings are the repository's** on every worker, whatever git is set to there. `.gitattributes`
  still counts.
- **Each tree has a small `.git` of its own**, because many tools ask git about the files around them. HEAD
  is the caller's commit, without history, and the caller's changes are staged. It is made new for every job.
- **A tree is reused only if it was given back whole.** A `ready` file says so; a crash or a cancelled
  setup leaves none, and the tree is thrown away.
- **Dependencies are native to the worker.** Never copy `node_modules`. Run the setup command (from
  `.dacq.toml`, else detected from the nearest lockfile) only when the lockfile hash changed.
- Remote paths in output are rewritten to the caller's, including across chunk boundaries.
- `--pull GLOB` copies matching outputs back. The caller's side checks every name again, and refuses
  files that do not match and paths outside the tree: the worker does not decide what is written.
  Patterns are relative to the job's directory. Only files that the job created or changed are sent.
- Not supported yet: submodules, Git LFS and other filters, nested repositories, SHA-256 repositories. Say
  so and run locally.

`.dacq.toml` at the root of a repository. All of it is optional, and patterns are relative to the root:

```toml
setup = "npm ci --legacy-peer-deps"  # shell command; "" for none. Default: what the nearest lockfile needs
setup_key = ["package-lock.json"]    # files that decide when it runs again. Default: that lockfile
include = [".env.test"]              # ignored files that jobs need
```

## Commands

| Command | Owner |
|---|---|
| `run`, `submit`, `wait`, `logs`, `cancel`, `pause`, `resume`, `status`, `stats`, `dashboard`, `doctor`, `agents` | client |
| `daemon` | core |
| `hub`, `token` | fleet |
| `service` | platform |

`dacq run [--project NAME] [--purpose TEXT] [--light|--heavy] [--weight N] [--mem 2g] [--max-wait 90s] [--time-limit 20m] [--lock KEY]
[--offload] [--where os=linux,tool=node] [--pull GLOB] -- command args...`

`dacq stats [--since 24h] [--json]` shows what jobs waited for and where the time went.

`dacq pause [--for 30m] [--except-lock KEY] [--wait] REASON` and `dacq resume`: see Pause under Scheduler.

`dacq agents install|uninstall|status` manages a short rule in the global instruction files of coding
agents. By default it asks for `dacq run --purpose "..." --`. With `offload = true` under `[agents]` in `config.toml`,
it also says when to use `--offload`; run `dacq agents install` after changing that.

`dacq service install|uninstall|status [hub]` manages what starts at login: this machine's daemon, or with
`hub` the fleet's hub, which runs on Linux only for now. On Linux these are two systemd user units,
`dacq.service` and `dacq-hub.service`. systemd starts either again after every failure and never gives up,
because the reason may pass by itself: at boot, the hub can be there before Tailscale. Installing or
uninstalling the daemon's service stops the daemon. If that would cancel jobs, both list them, change
nothing and exit 125; `--force` goes on anyway. A daemon that does not answer is not stopped either, and
one that does not know `Tied` counts all its jobs. The hub has no jobs, so it is not asked.

## Files

| What | Linux | Windows |
|---|---|---|
| Config | `~/.config/dacq/config.toml` | `%APPDATA%\dacq\config.toml` |
| State, logs, caches | `~/.local/state/dacq` | `%LOCALAPPDATA%\dacq` |
| Endpoint | `$XDG_RUNTIME_DIR/dacq/dacq.sock` | `\\.\pipe\dacq-<user SID>` |

On Linux, `/run/user/<uid>` is used when `XDG_RUNTIME_DIR` is not set. `DACQ_HOME` moves all of them under one directory. Every test uses it.
