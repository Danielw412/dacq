//! `dacq stats`: what jobs waited for and where the time went, from the files that the daemon keeps.
//! It reads them itself, so it works without a daemon.

use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, Result};
use lexopt::prelude::*;
use serde::Serialize;
use tokio::task::spawn_blocking;

use super::{
    pause::count,
    show, span,
    status::{Row, clip, command, line, project, table},
};
use crate::{
    config::{Config, Paths, Size, parse_duration},
    proto::{State, now_ms},
    sched::Cause,
    store::{Perf, Record, Store},
};

const HELP: &str = "\
Shows what the jobs of this machine waited for and where the time went, to find
out what would make it faster.

  dacq stats [--since 24h] [--json]

It covers jobs that ended in that time, as far back as the history goes.
";

/// Shorter waits do not count as waiting.
const NOTICEABLE_MS: u64 = 1000;
/// Rows of a list that could be long.
const TOP: usize = 8;

pub async fn main(mut p: lexopt::Parser) -> Result<i32> {
    let (mut since, mut json) = ("24h".to_owned(), false);
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                return Ok(0);
            }
            Long("since") => since = p.value()?.string()?,
            Long("json") => json = true,
            _ => return Err(arg.unexpected().into()),
        }
    }
    let length = parse_duration(&since)?;
    let paths = Paths::find()?;
    let name = Config::load(&paths)?.node.name;
    let store = Store::new(&paths.state);
    let read =
        spawn_blocking(move || Ok::<_, std::io::Error>((store.finished()?, store.perf_log()?)));
    let (history, perf) = read.await?.context("cannot read the history")?;
    let from = now_ms().saturating_sub(length.as_millis() as u64);
    let stats = Stats::new(&history, &perf, from);
    show(&match json {
        true => format!("{:#}\n", serde_json::to_value(&stats)?),
        false => render(&stats, &format!("{name}, last {}", since.trim())),
    })?;
    Ok(0)
}

/// Times are sums over jobs, so they can be longer than the time covered.
#[derive(Debug, Default, Serialize)]
struct Stats {
    /// Run here. The others below are among them.
    jobs: usize,
    failed: usize,
    cancelled: usize,
    lost: usize,
    from_others: usize,
    run_ms: u64,
    cpu_ms: u64,
    waits: Vec<Wait>,
    locks: Vec<Lock>,
    /// Between getting a slot and starting the command.
    setup: Total,
    over_budget: OverBudget,
    machine: Option<Machine>,
    offload: Offload,
    commands: Vec<Command>,
}

#[derive(Debug, Default, Serialize)]
struct Total {
    jobs: usize,
    total_ms: u64,
    longest_ms: u64,
}

impl Total {
    fn add(&mut self, ms: u64) {
        if ms >= NOTICEABLE_MS {
            self.jobs += 1;
            self.total_ms += ms;
            self.longest_ms = self.longest_ms.max(ms);
        }
    }
}

#[derive(Debug, Serialize)]
struct Wait {
    /// None for jobs from before dacq wrote it down. Their time includes setup.
    cause: Option<Cause>,
    #[serde(flatten)]
    time: Total,
}

#[derive(Debug, Default, Serialize)]
struct Lock {
    key: String,
    jobs: usize,
    held_ms: u64,
    waited_ms: u64,
}

#[derive(Debug, Default, Serialize)]
struct OverBudget {
    jobs: usize,
    /// The job that exceeded its budget the most.
    peak: u64,
    budget: u64,
}

/// From readings taken while there were jobs.
#[derive(Debug, Default, Serialize)]
struct Machine {
    readings: usize,
    cpu_idle: Option<f32>,
    cpu_idle_while_jobs_waited: Option<f32>,
    least_mem_available: Option<u64>,
    most_mem_pressure: Option<f32>,
    highest_temp: Option<f32>,
}

#[derive(Debug, Default, Serialize)]
struct Offload {
    ran_elsewhere: usize,
    waited_ms: u64,
    /// Requests that no other machine completed, by reason, the most frequent first.
    not: Vec<(String, usize)>,
}

#[derive(Debug, Default, Serialize)]
struct Command {
    project: String,
    command: String,
    runs: usize,
    total_ms: u64,
    median_ms: u64,
    peak_rss: u64,
}

impl Stats {
    fn new(history: &[Record], perf: &[Perf], from: u64) -> Stats {
        let mut s = Stats::default();
        let mut waits: BTreeMap<Option<Cause>, Total> = BTreeMap::new();
        let mut locks: BTreeMap<&str, Lock> = BTreeMap::new();
        let mut commands: BTreeMap<String, (Command, Vec<u64>)> = BTreeMap::new();
        for r in history {
            let j = &r.job;
            let Some(end) = j.ended_ms.filter(|t| *t >= from) else {
                continue;
            };
            // Another machine ran it, and has it in its own history.
            if j.node.is_some() {
                continue;
            }
            s.jobs += 1;
            s.from_others += usize::from(j.origin.is_some());
            match j.state {
                State::Exited => {
                    s.failed += usize::from(j.outcome.is_none_or(|o| o.code != 0));
                }
                State::Lost => s.lost += 1,
                _ => s.cancelled += 1,
            }

            let mut waited: u64 = r.waited.values().sum();
            for (cause, ms) in &r.waited {
                waits.entry(Some(*cause)).or_default().add(*ms);
            }
            if r.waited.is_empty() && r.granted_ms.is_none() {
                waited = j.started_ms.unwrap_or(end).saturating_sub(j.created_ms);
                waits.entry(None).or_default().add(waited);
            }
            if let Some(granted) = r.granted_ms {
                s.setup
                    .add(j.started_ms.unwrap_or(end).saturating_sub(granted));
            }

            let run = j.started_ms.map_or(0, |t| end.saturating_sub(t));
            let outcome = j.outcome.unwrap_or_default();
            s.run_ms += run;
            s.cpu_ms += outcome.cpu_ms;
            if let Some(key) = &j.spec.lock_key {
                let lock = locks.entry(key).or_default();
                lock.jobs += 1;
                lock.held_ms += r
                    .granted_ms
                    .or(j.started_ms)
                    .map_or(0, |t| end.saturating_sub(t));
                // Older jobs may have waited for something else too.
                lock.waited_ms += match r.granted_ms {
                    None if r.waited.is_empty() => waited,
                    _ => r.waited.get(&Cause::Lock).copied().unwrap_or_default(),
                };
            }
            let over = |peak: u64, budget: u64| peak.saturating_sub(budget);
            if outcome.peak_rss > j.budget {
                let worst = &mut s.over_budget;
                worst.jobs += 1;
                if over(outcome.peak_rss, j.budget) > over(worst.peak, worst.budget) {
                    (worst.peak, worst.budget) = (outcome.peak_rss, j.budget);
                }
            }
            if j.started_ms.is_some() {
                let text = command(&j.spec.argv);
                let project = project(j);
                // The key ignores which worktree it was, but jobs of other machines have none.
                let id = match r.key.is_empty() {
                    true => format!("{project} {text}"),
                    false => r.key.clone(),
                };
                let (c, runs) = commands.entry(id).or_default();
                c.project = project.into();
                c.command = text;
                c.peak_rss = c.peak_rss.max(outcome.peak_rss);
                runs.push(run);
            }
        }

        waits.retain(|_, t| t.jobs > 0);
        s.waits = waits
            .into_iter()
            .map(|(cause, time)| Wait { cause, time })
            .collect();
        s.waits.sort_by_key(|w| std::cmp::Reverse(w.time.total_ms));
        s.locks = locks
            .into_iter()
            .map(|(key, l)| Lock {
                key: key.into(),
                ..l
            })
            .collect();
        s.locks.sort_by_key(|l| std::cmp::Reverse(l.waited_ms));
        s.locks.truncate(TOP);
        s.commands = commands
            .into_values()
            .map(|(c, mut runs)| {
                runs.sort_unstable();
                Command {
                    runs: runs.len(),
                    total_ms: runs.iter().sum(),
                    median_ms: runs.get(runs.len() / 2).copied().unwrap_or_default(),
                    ..c
                }
            })
            .collect();
        s.commands.sort_by_key(|c| std::cmp::Reverse(c.total_ms));
        s.commands.truncate(TOP);
        s.read_perf(perf, from);
        s
    }

    fn read_perf(&mut self, perf: &[Perf], from: u64) {
        let (mut idle, mut idle_waiting) = (Vec::new(), Vec::new());
        let mut reasons: BTreeMap<&str, usize> = BTreeMap::new();
        for entry in perf.iter().filter(|e| e.at_ms() >= from) {
            match entry {
                Perf::Sample {
                    waiting,
                    metrics: m,
                    ..
                } => {
                    let all = self.machine.get_or_insert_default();
                    all.readings += 1;
                    idle.extend(m.cpu_idle);
                    idle_waiting.extend(m.cpu_idle.filter(|_| *waiting > 0));
                    // None sorts before every reading, which is wrong for the least.
                    let least = [all.least_mem_available, m.mem_available];
                    all.least_mem_available = least.into_iter().flatten().min();
                    let most = |a: Option<f32>, b: Option<f32>| {
                        [a, b].into_iter().flatten().reduce(f32::max)
                    };
                    all.most_mem_pressure = most(all.most_mem_pressure, m.mem_pressure);
                    all.highest_temp = most(all.highest_temp, m.temp);
                }
                Perf::Offload {
                    waited_ms, reason, ..
                } => match reason {
                    None => {
                        self.offload.ran_elsewhere += 1;
                        self.offload.waited_ms += waited_ms;
                    }
                    Some(r) => *reasons.entry(r).or_default() += 1,
                },
            }
        }
        let mean = |v: &[f32]| (!v.is_empty()).then(|| v.iter().sum::<f32>() / v.len() as f32);
        if let Some(m) = &mut self.machine {
            m.cpu_idle = mean(&idle);
            m.cpu_idle_while_jobs_waited = mean(&idle_waiting);
        }
        let reasons = reasons.into_iter().map(|(r, n)| (r.to_owned(), n));
        self.offload.not = reasons.collect();
        self.offload.not.sort_by_key(|r| std::cmp::Reverse(r.1));
    }
}

fn long(ms: u64) -> String {
    span(Duration::from_millis(ms))
}

fn words(cause: Option<Cause>) -> &'static str {
    match cause {
        Some(Cause::Lock) => "a lock",
        Some(Cause::Slot) => "a slot",
        Some(Cause::Memory) => "memory",
        Some(Cause::Cpu) => "the CPU",
        Some(Cause::Temperature) => "the CPU to cool",
        Some(Cause::Settle) => "a new job to settle",
        Some(Cause::Pause) => "the end of a pause",
        Some(Cause::Parked) => "its own client",
        Some(Cause::Other) => "something else",
        None => "not recorded",
    }
}

fn render(s: &Stats, title: &str) -> String {
    let mut out = String::new();
    let mut facts = vec![count(s.jobs)];
    for (n, what) in [
        (s.failed, "failed"),
        (s.cancelled, "cancelled"),
        (s.lost, "lost"),
        (s.from_others, "from others"),
    ] {
        if n > 0 {
            facts.push(format!("{n} {what}"));
        }
    }
    line(&mut out, &format!("{title}: {}", facts.join(", ")));
    if s.run_ms > 0 {
        let cores = s.cpu_ms as f64 / s.run_ms as f64;
        let text = format!(
            "They ran for {} in all, each on {cores:.1} CPU threads on average.",
            long(s.run_ms)
        );
        line(&mut out, &text);
    }

    if !s.waits.is_empty() {
        out.push('\n');
        let rows = s.waits.iter().map(|w| Row {
            cells: [
                words(w.cause).into(),
                w.time.jobs.to_string(),
                long(w.time.total_ms),
                long(w.time.longest_ms),
            ],
            note: String::new(),
        });
        let rows: Vec<_> = rows.collect();
        table(&mut out, ["WAITED FOR", "JOBS", "TOTAL", "LONGEST"], &rows);
    }
    if s.locks.iter().any(|l| l.waited_ms >= NOTICEABLE_MS) {
        out.push('\n');
        let rows = s.locks.iter().map(|l| Row {
            cells: [
                clip(&l.key, 24),
                l.jobs.to_string(),
                long(l.held_ms),
                long(l.waited_ms),
            ],
            note: String::new(),
        });
        let rows: Vec<_> = rows.collect();
        table(&mut out, ["LOCK", "JOBS", "HELD", "WAITED FOR"], &rows);
    }
    if !s.commands.is_empty() {
        out.push('\n');
        let rows = s.commands.iter().map(|c| Row {
            cells: [
                clip(&c.project, 16),
                c.runs.to_string(),
                long(c.total_ms),
                long(c.median_ms),
                Size(c.peak_rss).to_string(),
                c.command.clone(),
            ],
            note: String::new(),
        });
        let rows: Vec<_> = rows.collect();
        let head = ["PROJECT", "RUNS", "TOTAL", "MEDIAN", "PEAK", "COMMAND"];
        table(&mut out, head, &rows);
    }

    let mut notes = Vec::new();
    if s.setup.jobs > 0 {
        notes.push(format!(
            "Setup before the command: {} for {}, {} at most.",
            long(s.setup.total_ms),
            count(s.setup.jobs),
            long(s.setup.longest_ms)
        ));
    }
    if s.over_budget.jobs > 0 {
        let o = &s.over_budget;
        notes.push(format!(
            "More memory than set aside: {}, at worst {} instead of {}.",
            count(o.jobs),
            Size(o.peak),
            Size(o.budget)
        ));
    }
    if let Some(m) = &s.machine {
        if let Some(idle) = m.cpu_idle {
            let waiting = m.cpu_idle_while_jobs_waited;
            let waiting = waiting.map(|i| format!(", {i:.0}% while others waited"));
            notes.push(format!(
                "CPU idle while there were jobs: {idle:.0}%{}.",
                waiting.unwrap_or_default()
            ));
        }
        let mut worst = Vec::new();
        worst.extend(
            m.least_mem_available
                .map(|b| format!("{} of memory free", Size(b))),
        );
        worst.extend(
            m.most_mem_pressure
                .map(|p| format!("memory pressure {p:.0}%")),
        );
        worst.extend(m.highest_temp.map(|t| format!("{t:.0} C")));
        if !worst.is_empty() {
            notes.push(format!("Worst readings: {}.", worst.join(", ")));
        }
    }
    let (o, others) = (&s.offload, s.offload.not.iter().map(|r| r.1).sum::<usize>());
    if o.ran_elsewhere + others > 0 {
        let mean = o.waited_ms / (o.ran_elsewhere as u64).max(1);
        notes.push(format!(
            "Offloading: {} ran elsewhere after {} on average, {others} did not.",
            o.ran_elsewhere,
            long(mean)
        ));
        let why = o.not.iter().take(TOP);
        notes.extend(why.map(|(reason, n)| format!("  {n}x {reason}")));
    }
    if !notes.is_empty() {
        out.push('\n');
        notes.iter().for_each(|n| line(&mut out, n));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        client::fake,
        proto::{Job, Metrics, Outcome},
    };

    const S: u64 = 1000;
    const MIN: u64 = 60 * S;

    /// Created at 0, it waited `waited` for `cause`, was set up for a second and ran for a minute.
    fn ran(command: &str, cause: Cause, waited: u64) -> Record {
        Record {
            key: command.into(),
            ours: false,
            granted_ms: Some(waited),
            waited: BTreeMap::from([(cause, waited)]),
            job: Job {
                state: State::Exited,
                started_ms: Some(waited + S),
                ended_ms: Some(waited + S + MIN),
                outcome: Some(Outcome {
                    code: 0,
                    peak_rss: 512 << 20,
                    cpu_ms: 2 * MIN,
                }),
                ..fake::job("a", command)
            },
        }
    }

    fn sample(at_ms: u64, waiting: u32, idle: f32, free: u64) -> Perf {
        Perf::Sample {
            at_ms,
            heavy: 1,
            light: 0,
            waiting,
            metrics: Metrics {
                cpu_idle: Some(idle),
                mem_available: Some(free),
                temp: Some(idle + 20.0),
                ..Metrics::default()
            },
        }
    }

    fn offload(reason: Option<&str>) -> Perf {
        Perf::Offload {
            at_ms: MIN,
            project: "shop".into(),
            waited_ms: 4 * S,
            node: None,
            reason: reason.map(Into::into),
        }
    }

    #[test]
    fn a_report() {
        let mut bench = ran("cargo bench", Cause::Lock, 100 * MIN);
        bench.job.spec.lock_key = Some("bench".into());
        bench.waited.insert(Cause::Slot, 5 * MIN);
        let mut big = ran("npm test", Cause::Slot, 0);
        big.job.outcome.as_mut().unwrap().peak_rss = 3 << 30;
        big.job.outcome.as_mut().unwrap().code = 1;
        let mut old = ran("npm test", Cause::Other, 9 * MIN);
        (old.granted_ms, old.waited) = (None, BTreeMap::new());
        let mut sent = ran("elsewhere", Cause::Slot, 9 * MIN);
        sent.job.node = Some("linuxbox".into());
        let perf = [
            sample(MIN, 0, 80.0, 4 << 30),
            sample(MIN, 2, 40.0, 2 << 30),
            offload(None),
            offload(Some("nobody is free")),
            offload(Some("nobody is free")),
        ];
        let got = render(
            &Stats::new(&[bench, big, old, sent], &perf, 0),
            "n, last 24h",
        );
        let want = "\
n, last 24h: 3 jobs, 1 failed
They ran for 3m00s in all, each on 2.0 CPU threads on average.

WAITED FOR    JOBS  TOTAL  LONGEST
a lock        1     1h40m  1h40m
not recorded  1     9m01s  9m01s
a slot        1     5m00s  5m00s

LOCK   JOBS  HELD   WAITED FOR
bench  1     1m01s  1h40m

PROJECT  RUNS  TOTAL  MEDIAN  PEAK    COMMAND
shop     2     2m00s  1m00s   3 GB    npm test
shop     1     1m00s  1m00s   512 MB  cargo bench

Setup before the command: 2s for 2 jobs, 1s at most.
More memory than set aside: 1 job, at worst 3 GB instead of 1 GB.
CPU idle while there were jobs: 60%, 40% while others waited.
Worst readings: 2 GB of memory free, 100 C.
Offloading: 1 ran elsewhere after 4s on average, 2 did not.
  2x nobody is free
";
        assert_eq!(got, want, "\n{got}");
    }

    #[test]
    fn only_the_time_asked_for_counts() {
        let history = [ran("x", Cause::Slot, 0), ran("y", Cause::Slot, 10 * MIN)];
        let perf = [sample(MIN, 0, 1.0, 1), sample(9 * MIN, 0, 2.0, 2)];
        let s = Stats::new(&history, &perf, 5 * MIN);
        assert_eq!((s.jobs, s.machine.unwrap().readings), (1, 1));
        let none = render(&Stats::new(&history, &perf, u64::MAX), "n, last 1s");
        assert_eq!(none, "n, last 1s: 0 jobs\n");
    }
}
