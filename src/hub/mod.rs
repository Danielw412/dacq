//! Joins machines into a fleet: the hub itself, the heartbeat each node sends, the network listener that
//! accepts remote jobs, and the Router that sends them.
//!
//! `net` is what all of them share: who may connect, and how a dead peer is noticed.

use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{Arc, OnceLock, atomic::AtomicBool},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use tokio::{sync::Notify, task::JoinSet};

use crate::{
    config::{self, Config, Paths},
    daemon::{Queue, Router},
    proto::{Class, Job, JobSpec, NodeStatus},
    workspace::Snapshot,
};

mod net;
mod node;
mod place;
mod router;
mod server;
#[cfg(test)]
mod tests;
mod token;
mod worker;

// The only seam in front of workspaces: this module's own tests use a scripted stand-in.
#[cfg(not(test))]
use crate::workspace;
#[cfg(test)]
use tests::workspace;

pub use place::{PlaceRequest, Placement, place};
pub use server::Hub;
pub use token::Token;

/// The only requests a network listener understands. The first frame of a network connection proves
/// knowledge of the fleet token; nothing else is read before that.
///
/// Replies are wrapped in [`crate::proto::Reply`]. Either side can hang up to end the conversation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum NetRequest {
    /// To the hub: this node is here. Reply: `()`, once. More [`NodeStatus`] messages follow.
    Node { status: Box<NodeStatus> },
    /// To the hub: find a node for a job. Replies: [`Placed`], the last one not `Wait`. The job counts
    /// against the chosen node until the origin hangs up, so it does that once the node has the job.
    Place { request: PlaceRequest },
    /// To the hub. Reply: [`crate::proto::Fleet`].
    Fleet,
    /// To a worker: run a job. With a `repo` the worker first says what it has, then takes a pack and
    /// an [`Order::Snapshot`]. Then come [`Progress`] messages and output frames.
    Run {
        origin: String,
        spec: Box<JobSpec>,
        repo: Option<Repo>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Repo {
    pub id: String,
    /// Commits the origin could build a pack on, newest first.
    pub commits: Vec<String>,
}

/// The hub's answer to [`NetRequest::Place`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Placed {
    Node { name: String, addr: String },
    Local { reason: String },
    Wait { position: u32, reason: String },
}

/// What a worker tells the origin.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Progress {
    /// Which of the origin's commits are here already.
    Have {
        commits: Vec<String>,
    },
    /// The job is in the worker's queue.
    Accepted {
        id: String,
    },
    Queued {
        position: u32,
        reason: String,
    },
    /// The job has its slot and its files are at `root`. The command starts only after
    /// [`Order::Go`], so an origin that did not send it knows that nothing ran.
    Ready {
        root: String,
    },
    /// The job is final. With `files`, those that match `pull` follow as a tar stream.
    Finished {
        job: Box<Job>,
        files: bool,
    },
}

/// What an origin tells the worker after [`NetRequest::Run`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Order {
    /// Ends the pack.
    Snapshot(Snapshot),
    Go,
}

/// What the tasks of one node share.
struct Node {
    config: Config,
    hub: String,
    token: Token,
    queue: Arc<dyn Queue>,
    /// Only if this node accepts remote jobs.
    cache: Option<Arc<workspace::Cache>>,
    /// Holds an empty directory for each job that came without a repository.
    scratch: PathBuf,
    /// Set once the listener is up.
    addr: OnceLock<SocketAddr>,
    hub_up: AtomicBool,
    /// Send a status now.
    news: Notify,
}

impl Node {
    fn name(&self) -> &str {
        &self.config.node.name
    }

    /// Largest pack or set of files taken from another machine.
    fn max_stream(&self) -> u64 {
        self.config.workspace.max_cache.0
    }
}

/// Starts this node's side of the fleet: heartbeats, and the network listener if `accept_remote` is
/// set. `dacq daemon` calls it when a hub is configured. The fleet stops when the Router is dropped.
///
/// An error means a setting that a person has to fix. The machine then works alone.
pub async fn join(
    config: &Config,
    paths: &Paths,
    queue: Arc<dyn Queue>,
) -> Result<Arc<dyn Router>> {
    let hub = config.fleet.hub.clone().context("fleet.hub is not set")?;
    ensure!(
        hub.rsplit_once(':')
            .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok()),
        "fleet.hub must be host:port, such as \"linuxbox:7711\""
    );
    ensure!(
        valid_id(&config.node.name),
        "node.name may only have letters, digits, dots and dashes; set it in config.toml"
    );
    let scratch = paths.state.join("scratch");
    let cache = if config.fleet.accept_remote {
        // Left over from a daemon that was killed.
        let old = scratch.clone();
        let _ = tokio::task::spawn_blocking(|| std::fs::remove_dir_all(old)).await;
        let dir = paths.state.join("workspaces");
        Some(workspace::Cache::open(&dir, &config.workspace)?)
    } else {
        None
    };
    let node = Arc::new(Node {
        config: config.clone(),
        hub,
        token: Token::load(paths)?,
        queue,
        cache,
        scratch,
        addr: OnceLock::new(),
        hub_up: AtomicBool::new(false),
        news: Notify::new(),
    });
    let mut tasks = JoinSet::new();
    if let Some(cache) = &node.cache {
        tasks.spawn(worker::listen(node.clone(), cache.clone()));
    }
    tasks.spawn(node::report(node.clone()));
    Ok(Arc::new(router::Remote::new(node, tasks)))
}

/// The address to listen on: this machine's Tailscale address. Only a fleet whose hub is a loopback
/// address, as in tests, stays on loopback.
fn listen_ip(fleet: &config::Fleet) -> Result<IpAddr> {
    let hub = fleet
        .hub
        .as_ref()
        .and_then(|h| h.parse::<SocketAddr>().ok());
    match hub.map(|h| h.ip()) {
        Some(ip) if ip.is_loopback() => Ok(ip),
        _ => net::tailnet()
            .first()
            .copied()
            .context("this machine has no Tailscale address; start Tailscale first"),
    }
}

/// Names of nodes and repositories, and job IDs. Safe as a file name and on a terminal.
fn valid_id(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && !s.starts_with(['.', '-'])
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// The variables that both lists allow. Each side applies its own `env_pass`.
fn passed(pass: &[String], env: &[(String, String)]) -> Vec<(String, String)> {
    env.iter()
        .filter(|(k, _)| pass.iter().any(|p| same_var(p, k)))
        .cloned()
        .collect()
}

fn same_var(a: &str, b: &str) -> bool {
    if cfg!(windows) {
        a.eq_ignore_ascii_case(b)
    } else {
        a == b
    }
}

fn random_id() -> Result<String> {
    let mut raw = [0u8; 8];
    getrandom::fill(&mut raw).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
    Ok(token::hex(&raw))
}

fn slots(class: Class, weight: u32) -> u32 {
    match class {
        Class::Heavy => weight.max(1),
        Class::Light => 1,
    }
}
