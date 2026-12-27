# Using the queue

`dacq run -- COMMAND` starts the command in the caller's directory, terminal and environment
when the daemon grants it a turn. For shell syntax, run a shell explicitly.

```sh
dacq run -- bash -c "npm ci && npm test"
dacq run --mem 4g --time-limit 30m -- cargo test
dacq run --lock integration-db -- pytest
```

A lock name is local to one machine. Jobs with the same key never overlap while queued.
Nested `dacq run` calls run immediately to avoid waiting on their own parent.
If the daemon can't be reached, `run` warns and bypasses the queue. Use `dacq doctor` to
troubleshoot. The queue is a coordination tool. It cannot enforce limits on other processes.

## Long jobs and timeouts

- `dacq submit -- npm test` prints a job ID. It runs locally with no interactive input.
  `dacq logs --tail 100 ID` prints recent output. `dacq wait ID` returns the job's exit code.
  `dacq cancel ID` stops the whole process tree. Avoid secrets in arguments or output.
- `dacq run --max-wait 60s -- npm test` limits time spent waiting. A timeout parks your
  place for ten minutes by default. Repeat the same command from the same directory and
  agent session. `--time-limit` limits execution time separately.
- For a benchmark, choose a unique key and run `dacq pause --for 30m --except-lock bench42 --wait "benchmark"`.
  After existing work finishes, run `dacq run --lock bench42 -- cargo bench`. Run `dacq resume`
  when finished, even on failure. Only resume your own pause. Pauses expire automatically.

Commands pass through their own exit codes. Use the accompanying `dacq:` diagnostic on stderr
to distinguish these conditions from a program returning the same number.

| Code | Meaning | What to do |
|---|---|---|
| 75 | Still waiting | Repeat the same command to reclaim your place |
| 76 | Result unknown or output transfer failed | Check for side effects before retrying locally |
| 124 | Execution time limit reached | Investigate or increase the limit |
| 125 | Invalid invocation or could not start | Read the diagnostic and check `dacq run --help` |
| 130 | Cancelled | Check why it was stopped |

## Finding out what is slow

`dacq stats` sums up the last 24 hours of this machine. Use `--since 72h` for more and `--json` for a script.
Run it on each machine of a fleet, since each one keeps its own history.

| What it shows | What may help |
|---|---|
| Long waits for a slot while the CPU was mostly idle | A higher `heavy_slots`, or `--offload` |
| Long waits for a lock | Use the lock for less, such as the measurement but not the build before it |
| Long waits for memory | `--mem` for commands that need less than was set aside |
| More memory used than set aside | `--mem` for those commands, or a higher `heavy_mem` |
| Much setup before the command | A `setup` command and `setup_key` in `.dacq.toml` |
| Requests to offload that did not run elsewhere | The reasons are listed |

Waiting times are sums over all jobs, so ten jobs that wait for the same hour count as ten hours. Jobs from
older versions of dacq show up as "not recorded".

## Tuning

Start with the defaults. The queue uses CPU availability and memory headroom, plus memory
pressure on Linux. Heavy slots default to one per four CPU threads (at least one), light slots
to one per two threads (at least two). The initial heavy memory estimate is 1 GiB. The queue
learns from history per command and repository. `--heavy` and `--light` override classification.

For a laptop that struggles with overlapping builds, create `config.toml` with just these lines.

```toml
[queue]
heavy_slots = 1
mem_floor = "2g"
```

This reserves more headroom when deciding when to start a job. It doesn't cap a running
process's memory. Other options include `heavy_mem`, `light_slots`, `light_mem`, `cpu_idle_min`,
`temp_max` (°C), `settle`, `park_ttl` and `low_priority`. Use `"500ms"`, `"30s"`, `"2m"` or
`"1h"` for durations. See the [defaults](../src/config.rs) and [scheduler rules](DESIGN.md#scheduler-sched).
Unknown keys are errors. Run `dacq doctor` to check the file. Restart the daemon when idle
with `dacq service install` to apply changes.

## Files

| Purpose | Linux | Windows |
|---|---|---|
| Optional config | `~/.config/dacq/config.toml` | `%APPDATA%\dacq\config.toml` |
| History, logs and workspace cache | `~/.local/state/dacq` | `%LOCALAPPDATA%\dacq` |

The optional `fleet.token` lives beside the config. Linux respects `XDG_CONFIG_HOME` and
`XDG_STATE_HOME`. For isolated testing, `DACQ_HOME` relocates config, state, the local endpoint
and agent detection. Avoid installing services with that variable set.
