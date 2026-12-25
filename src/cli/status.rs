//! `dacq status`: this machine, then the fleet.

use std::{fmt::Write, path::Path, time::Duration};

use anyhow::Result;
use lexopt::prelude::*;

use super::{connect, pause::describe, say, show, span};
use crate::{
    config::Size,
    proto::{Class, Fleet, Job, NodeStatus, State, now_ms},
};

const HELP: &str = "\
Shows what is running and waiting on this machine, why it waits, and the fleet
if there is one.

  dacq status [--json]
";

/// No line is longer.
const WIDTH: usize = 80;
/// Finished jobs to show, and for how long.
const RECENT: usize = 5;
const RECENT_MS: u64 = 3_600_000;

pub async fn main(mut p: lexopt::Parser) -> Result<i32> {
    let mut json = false;
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                return Ok(0);
            }
            Long("json") => json = true,
            _ => return Err(arg.unexpected().into()),
        }
    }
    let node = connect().await?.status().await?;
    let mut finished = connect().await?.jobs().await?;
    finished.retain(|j| j.state.is_final());
    let fleet = connect().await?.fleet().await.unwrap_or_else(|e| {
        say(format_args!("cannot show the fleet: {e}"));
        None
    });
    if json {
        let all = serde_json::json!({ "node": node, "finished": finished, "fleet": fleet });
        show(&format!("{all:#}\n"))?;
    } else {
        show(&render(&node, &finished, fleet.as_ref(), now_ms()))?;
    }
    Ok(0)
}

fn render(node: &NodeStatus, finished: &[Job], fleet: Option<&Fleet>, now: u64) -> String {
    let mut out = String::new();
    let m = &node.metrics;
    let mut facts = vec![
        format!("heavy {}/{}", node.heavy_used, node.heavy_slots),
        format!("light {}/{}", node.light_used, node.light_slots),
    ];
    facts.extend(m.cpu_idle.map(|idle| format!("CPU {:.0}%", 100.0 - idle)));
    if let (Some(free), Some(total)) = (m.mem_available, m.mem_total) {
        facts.push(format!("{} of {} free", Size(free), Size(total)));
    }
    facts.extend(m.temp.map(|t| format!("{t:.0} C")));
    line(&mut out, &format!("{}: {}", node.name, facts.join(", ")));
    if let Some(p) = &node.paused {
        line(&mut out, &format!("New jobs are {}", describe(p, now)));
    }

    let mut jobs: Vec<&Job> = node.jobs.iter().collect();
    // Running ones have no position, and None sorts first.
    jobs.sort_by_key(|j| (j.state == State::Parked, j.position, j.created_ms));
    let recent = |j: &&Job| {
        j.ended_ms
            .is_some_and(|t| now.saturating_sub(t) < RECENT_MS)
    };
    jobs.extend(finished.iter().filter(recent).take(RECENT));
    if jobs.is_empty() {
        line(&mut out, "Nothing is running or waiting.");
    } else {
        let rows: Vec<Row> = jobs.iter().map(|j| job_row(j, now)).collect();
        out.push('\n');
        table(
            &mut out,
            ["ID", "STATE", "TIME", "CLASS", "MEM", "PROJECT", "COMMAND"],
            &rows,
        );
    }

    if let Some(f) = fleet {
        let waiting = match f.queued {
            0 => String::new(),
            n => format!(", {n} waiting for a machine"),
        };
        out.push('\n');
        line(&mut out, &format!("Fleet, hub {}{waiting}", f.hub));
        let rows: Vec<Row> = f.nodes.iter().map(|n| node_row(n, now)).collect();
        table(
            &mut out,
            ["NODE", "HEAVY", "LIGHT", "CPU", "FREE", "JOBS", "STATUS"],
            &rows,
        );
    }
    out
}

struct Row {
    cells: [String; 7],
    note: String,
}

fn job_row(j: &Job, now: u64) -> Row {
    let state = match (j.state, j.position, j.outcome) {
        (State::Running, ..) => "running".into(),
        (State::Queued, Some(n), _) => format!("number {n}"),
        (State::Exited, _, Some(o)) => format!("exit {}", o.code),
        (s, ..) => format!("{s:?}").to_lowercase(),
    };
    let since = j.started_ms.unwrap_or(j.created_ms);
    let mut notes = Vec::new();
    if !j.state.is_final() {
        notes.extend(j.reason.clone());
    }
    notes.extend(j.origin.as_ref().map(|n| format!("from {n}")));
    notes.extend(j.node.as_ref().map(|n| format!("on {n}")));
    // Both separators, since a job may come from the other kind of machine.
    let dir = j.spec.dir.trim_end_matches(['/', '\\']);
    let project = dir.rsplit(['/', '\\']).next().unwrap_or_default();
    Row {
        cells: [
            j.id.clone(),
            state,
            span(Duration::from_millis(
                j.ended_ms.unwrap_or(now).saturating_sub(since),
            )),
            match j.class {
                Class::Heavy => "heavy".into(),
                Class::Light => "light".into(),
            },
            Size(j.budget).to_string(),
            clip(project, 16),
            command(&j.spec.argv),
        ],
        note: notes.join(", "),
    }
}

/// Without the directory of the program, which would fill the line.
fn command(argv: &[String]) -> String {
    let mut words = argv.iter().map(String::as_str);
    let program = words.next().unwrap_or_default();
    let name = Path::new(program).file_name().and_then(|n| n.to_str());
    let mut text = name.unwrap_or(program).to_owned();
    for w in words {
        text.push(' ');
        text.push_str(w);
    }
    text
}

fn node_row(n: &crate::proto::NodeState, now: u64) -> Row {
    let (s, m) = (&n.node, &n.node.metrics);
    let unknown = || "-".to_owned();
    let status = if !n.online {
        let away = Duration::from_millis(now.saturating_sub(n.last_seen_ms));
        format!("offline for {}", span(away))
    } else if let Some(p) = &s.paused {
        let left = Duration::from_millis(p.until_ms.saturating_sub(now));
        format!("paused, {} left", span(left))
    } else if s.accept_remote {
        "takes jobs".into()
    } else {
        "own jobs only".into()
    };
    let cells = if n.online {
        [
            format!("{}/{}", s.heavy_used, s.heavy_slots),
            format!("{}/{}", s.light_used, s.light_slots),
            m.cpu_idle
                .map_or_else(unknown, |idle| format!("{:.0}%", 100.0 - idle)),
            m.mem_available
                .map_or_else(unknown, |b| Size(b).to_string()),
            s.jobs.len().to_string(),
        ]
    } else {
        [(); 5].map(|()| unknown())
    };
    let [heavy, light, cpu, free, jobs] = cells;
    Row {
        cells: [clip(&s.name, 20), heavy, light, cpu, free, jobs, status],
        note: String::new(),
    }
}

/// Columns as wide as their content. The last one gets what is left.
fn table(out: &mut String, head: [&str; 7], rows: &[Row]) {
    let head = head.map(String::from);
    let mut widths = [0; 7];
    for cells in rows.iter().map(|r| &r.cells).chain([&head]) {
        for (w, c) in widths.iter_mut().zip(cells) {
            *w = c.chars().count().max(*w);
        }
    }
    let row = |cells: &[String; 7]| {
        let mut text = String::new();
        for (c, w) in cells.iter().zip(widths) {
            let _ = write!(text, "{c:w$}  ");
        }
        text
    };
    line(out, &row(&head));
    for r in rows {
        line(out, &row(&r.cells));
        if !r.note.is_empty() {
            line(out, &format!("{:w$}  {}", "", r.note, w = widths[0]));
        }
    }
}

fn line(out: &mut String, text: &str) {
    out.push_str(clip(text, WIDTH).trim_end());
    out.push('\n');
}

/// Shortens a text to `max` characters. Commands may come from other machines, so nothing in them
/// reaches the terminal as a control character.
fn clip(text: &str, max: usize) -> String {
    let mut chars = text
        .trim_end()
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c });
    let mut short: String = chars.by_ref().take(max).collect();
    if chars.next().is_some() {
        short.truncate(short.char_indices().nth(max - 3).map_or(0, |(i, _)| i));
        short.push_str("...");
    }
    short
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        client::fake,
        proto::{Metrics, NodeState, Outcome, Pause},
    };

    const NOW: u64 = 10_000_000;

    fn node(name: &str, jobs: Vec<Job>) -> NodeStatus {
        NodeStatus {
            name: name.into(),
            version: "0.1.0".into(),
            os: "windows".into(),
            arch: "x86_64".into(),
            tools: vec![],
            accept_remote: false,
            addr: None,
            heavy_slots: 2,
            light_slots: 4,
            heavy_used: 1,
            light_used: 0,
            metrics: Metrics {
                cpus: 8,
                cpu_idle: Some(77.0),
                mem_total: Some(32 << 30),
                mem_available: Some(3 << 29),
                mem_pressure: None,
                temp: Some(61.6),
            },
            jobs,
            warm_repos: vec![],
            paused: None,
        }
    }

    #[test]
    fn a_machine_and_its_fleet() {
        let running = Job {
            created_ms: NOW - 80_000,
            started_ms: Some(NOW - 72_000),
            ..fake::job("k3f9", "/usr/bin/npm test")
        };
        let waiting = |id: &str, position| Job {
            state: State::Queued,
            position: Some(position),
            reason: Some("waiting for memory: needs 2.0 GB, 1.1 GB free".into()),
            created_ms: NOW - 20_000,
            started_ms: None,
            budget: 2 << 30,
            ..fake::job(id, "cargo build --release")
        };
        let done = Job {
            state: State::Exited,
            started_ms: Some(NOW - 9_000),
            ended_ms: Some(NOW - 5_000),
            outcome: Some(Outcome {
                code: 101,
                ..Outcome::default()
            }),
            ..fake::job("k3f1", "cargo test")
        };
        let old = Job {
            ended_ms: Some(1),
            ..done.clone()
        };
        let here = node(
            "desktop",
            vec![waiting("k3fb", 2), waiting("k3fa", 1), running],
        );
        let state = |name: &str, online| NodeState {
            node: node(name, vec![]),
            last_seen_ms: NOW - 200_000,
            online,
        };
        let fleet = Fleet {
            hub: "linuxbox:7711".into(),
            nodes: vec![state("desktop", true), state("lapless", false)],
            queued: 2,
        };
        let got = render(&here, &[done, old], Some(&fleet), NOW);
        let want = "\
desktop: heavy 1/2, light 0/4, CPU 23%, 1.5 GB of 32 GB free, 62 C

ID    STATE     TIME   CLASS  MEM   PROJECT  COMMAND
k3f9  running   1m12s  heavy  1 GB  shop     npm test
k3fa  number 1  20s    heavy  2 GB  shop     cargo build --release
      waiting for memory: needs 2.0 GB, 1.1 GB free
k3fb  number 2  20s    heavy  2 GB  shop     cargo build --release
      waiting for memory: needs 2.0 GB, 1.1 GB free
k3f1  exit 101  4s     heavy  1 GB  shop     cargo test

Fleet, hub linuxbox:7711, 2 waiting for a machine
NODE     HEAVY  LIGHT  CPU  FREE    JOBS  STATUS
desktop  1/2    0/4    23%  1.5 GB  0     own jobs only
lapless  -      -      -    -       -     offline for 3m20s
";
        assert_eq!(got, want, "\n{got}");
    }

    #[test]
    fn a_pause_shows() {
        let mut here = node("desktop", vec![]);
        here.paused = Some(Pause {
            until_ms: NOW + 90_000,
            reason: "video".into(),
            except_lock: None,
        });
        let fleet = Fleet {
            hub: "h".into(),
            nodes: vec![NodeState {
                node: here.clone(),
                last_seen_ms: NOW,
                online: true,
            }],
            queued: 0,
        };
        let got = render(&here, &[], Some(&fleet), NOW);
        assert!(
            got.contains("\nNew jobs are paused for 1m30s more: video\n"),
            "{got}"
        );
        assert!(got.contains("  paused, 1m30s left\n"), "{got}");
    }

    #[test]
    fn long_and_hostile_text_stays_in_its_lines() {
        let job = Job {
            origin: Some("n\x1b[2J".into()),
            reason: Some("é".repeat(200)),
            ..fake::job(
                &"i".repeat(30),
                "bash -c a\nb\x1b[31m ééééééééééééééééééééééééééééééé",
            )
        };
        let got = render(&node("n", vec![job]), &[], None, NOW);
        assert_eq!(got.lines().count(), 5, "{got}");
        for l in got.lines() {
            assert!(l.chars().count() <= WIDTH, "{l}");
            assert!(!l.contains(|c: char| c.is_control()), "{l:?}");
        }
        assert!(render(&node("n", vec![]), &[], None, NOW).contains("Nothing is running"));
    }
}
