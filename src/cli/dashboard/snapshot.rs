//! Project the daemon reply onto a small allowlist. Never serialize a Job or NodeStatus directly.

use anyhow::Result;
use serde_json::{Value, json};

use crate::{
    client::Client,
    config::Paths,
    proto::{Fleet, Job, NodeState, State, now_ms},
};

pub(super) async fn read(paths: &Paths) -> Result<Vec<u8>> {
    let fleet = Client::connect(paths).await?.fleet().await?;
    let local = fleet.is_none();
    let fleet = match fleet {
        Some(fleet) => fleet,
        None => {
            let node = Client::connect(paths).await?.status().await?;
            Fleet {
                nodes: vec![NodeState {
                    node,
                    online: true,
                    last_seen_ms: now_ms(),
                }],
                ..Fleet::default()
            }
        }
    };
    let nodes: Vec<_> = fleet.nodes.iter().map(machine).collect();
    let placement: Vec<_> = fleet
        .waiting
        .iter()
        .take(50)
        .map(|w| {
            let label = w.label.display();
            json!({"origin": w.origin, "project": label.project, "purpose": label.purpose})
        })
        .collect();
    Ok(serde_json::to_vec(&json!({
        "now": now_ms(), "local": local, "waiting": fleet.queued, "placement": placement, "nodes": nodes
    }))?)
}

pub(super) fn machine(state: &NodeState) -> Value {
    let n = &state.node;
    let mut row = json!({
        "name": n.name, "os": n.os, "online": state.online, "seen": state.last_seen_ms
    });
    if state.online {
        let m = n.metrics;
        let jobs: Vec<_> = n
            .jobs
            .iter()
            .filter(|j| !j.state.is_final())
            .map(job)
            .collect();
        row["cpu"] = json!(
            m.cpu_idle
                .map(|idle| (100.0 - idle).clamp(0., 100.).round() as u8)
        );
        row["free"] = json!(m.mem_available);
        row["total"] = json!(m.mem_total);
        row["temp"] = json!(m.temp.map(|t| t.round() as i32));
        row["heavy"] = json!([n.heavy_used, n.heavy_slots]);
        row["light"] = json!([n.light_used, n.light_slots]);
        row["remote"] = json!(n.accept_remote);
        row["paused"] = json!(n.paused.as_ref().map(|p| p.until_ms));
        row["jobs"] = json!(jobs);
    }
    row
}

fn leaf(path: &str) -> String {
    path.trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or_default()
        .chars()
        .take(64)
        .collect()
}

// Only classify familiar command forms. Never send script names, flags or shell text to the page.
fn activity(program: &str, argv: &[String]) -> Option<&'static str> {
    let name = program.to_ascii_lowercase();
    let tool = name
        .strip_suffix(".exe")
        .or_else(|| name.strip_suffix(".cmd"))
        .unwrap_or(&name);
    let mut args = argv.iter().skip(1).map(String::as_str);
    let verb = args.next().unwrap_or_default();
    match (tool, verb) {
        ("cargo" | "go" | "dotnet", "test") | ("pytest" | "jest" | "vitest", _) => Some("Tests"),
        ("python" | "python3", "-m") if matches!(args.next(), Some("pytest" | "unittest")) => {
            Some("Tests")
        }
        ("cargo" | "go" | "dotnet", "build") => Some("Build"),
        ("cargo", "check") => Some("Type check"),
        ("cargo", "clippy") | ("eslint", _) => Some("Lint"),
        ("cargo", "bench") => Some("Benchmark"),
        ("npm" | "pnpm" | "yarn" | "bun", _) => {
            let script = match verb {
                "run" | "run-script" => args.next()?,
                "ci" | "install" => return Some("Dependencies"),
                "test" => return Some("Tests"),
                _ if tool != "npm" => verb,
                _ => return None,
            };
            match script {
                "test" => Some("Tests"),
                "build" => Some("Build"),
                "lint" => Some("Lint"),
                "typecheck" | "type-check" => Some("Type check"),
                _ => None,
            }
        }
        _ => None,
    }
}

fn job(j: &Job) -> Value {
    let program = j.spec.argv.first().map(|s| leaf(s)).unwrap_or_default();
    let mut label = j.spec.label.display();
    if label.project.is_empty() {
        label.project = leaf(&j.spec.dir);
    }
    let mut row = json!({
        "program": program, "project": label.project, "purpose": label.purpose,
        "state": j.state, "class": j.class,
        "budget": j.budget, "position": j.position, "origin": j.origin,
        "since": j.started_ms.unwrap_or(j.created_ms), "reason": reason(j)
    });
    if let Some(kind) = activity(&program, &j.spec.argv) {
        row["activity"] = json!(kind);
    }
    // The scheduler grants a slot before workspace preparation and process launch.
    if j.state == State::Running && j.started_ms.is_none() {
        row["state"] = json!("starting");
    }
    row
}

// Reasons can contain user-supplied lock keys and pause messages. Translate known scheduler
// reasons, and do not pass through unexpected text from a daemon running a different version.
fn reason(j: &Job) -> Option<&'static str> {
    match j.state {
        State::Parked => return Some("Place held until the command is retried"),
        State::Queued => {}
        _ => return None,
    }
    let why = j.reason.as_deref().unwrap_or_default();
    Some(if why.starts_with("behind an earlier") {
        "Behind an earlier job"
    } else if why.starts_with("waiting for memory pressure") {
        "Waiting for memory pressure to ease"
    } else if why.starts_with("waiting for memory") {
        "Waiting for available memory"
    } else if why.starts_with("waiting for the CPU to cool") {
        "Waiting for the CPU to cool down"
    } else if why.starts_with("waiting for the CPU") {
        "Waiting for CPU capacity"
    } else if why.starts_with("waiting for the lock") {
        "Waiting for a lock"
    } else if why.starts_with("this machine is paused") {
        "Machine paused"
    } else if why.starts_with("waiting for the job") {
        "Another job just started"
    } else if why.contains("heavy slot") {
        "Waiting for heavy slots"
    } else if why.contains("light slot") {
        "Waiting for a light slot"
    } else {
        "Waiting for the scheduler"
    })
}
