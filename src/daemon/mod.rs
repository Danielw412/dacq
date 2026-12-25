//! The per-machine agent: it owns the local queue and answers local clients.

use std::{path::PathBuf, sync::Arc, time::Duration};

use anyhow::Result;
use tokio::sync::{mpsc, watch};

use crate::{
    BoxFuture,
    config::{Config, Paths},
    proto::{Event, Fleet, Job, JobSpec, NodeStatus},
};

/// A piece of a job's output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

/// What the network side needs from the local queue. [`Daemon`] implements it.
pub trait Queue: Send + Sync {
    /// Queues a job that the daemon runs. `origin` is the node that sent it.
    fn submit(
        &self,
        spec: JobSpec,
        origin: Option<String>,
        prepare: Option<Prepare>,
    ) -> Result<Job>;
    fn job(&self, id: &str) -> Option<Job>;
    /// Resolves once the job is final.
    fn wait<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Job>>;
    /// A daemon-run job's output from the start, in order. With `follow` it ends when the job does.
    fn logs(&self, id: &str, follow: bool) -> Result<mpsc::Receiver<Output>>;
    fn cancel(&self, id: &str) -> Result<()>;
    fn status(&self) -> NodeStatus;
    /// Changes whenever a job starts or ends.
    fn changes(&self) -> watch::Receiver<u64>;
}

/// Gets a job's directory ready, such as checking out a workspace and installing packages. It runs once
/// the job is admitted, inside its slot, because it can be as heavy as the job itself. What it sends
/// joins the job's output. Dropping the future cancels it. An error means the command never started.
pub type Prepare =
    Box<dyn FnOnce(mpsc::Sender<Output>) -> BoxFuture<'static, Result<Prepared>> + Send>;

pub struct Prepared {
    pub dir: PathBuf,
    /// Dropped when the job has ended, however it ends.
    pub guard: Box<dyn Send>,
}

/// Runs jobs on other nodes. The hub module provides it; a machine without a hub has none.
pub trait Router: Send + Sync {
    /// Places the job, relays its progress and output, and resolves when it is final. Dropping the
    /// future cancels the job.
    ///
    /// If the command has not started after `max_wait`, withdraw it. A job that already reached a
    /// worker may be starting at that moment, so ask the worker: `Local` only once it confirms that the
    /// command never started, otherwise carry on as if there were no limit.
    fn run(
        &self,
        spec: JobSpec,
        max_wait: Option<Duration>,
        relay: mpsc::Sender<Relay>,
    ) -> BoxFuture<'_, Result<Routed>>;
    fn fleet(&self) -> BoxFuture<'_, Result<Fleet>>;
}

pub enum Relay {
    /// `Queued` or `Started`.
    Event(Event),
    Output(Output),
}

pub enum Routed {
    Done(Box<Job>),
    /// Nothing started anywhere; the job belongs in the local queue. Says why.
    Local(String),
}

pub struct Daemon {}

#[expect(unused_variables, reason = "not implemented yet")]
impl Daemon {
    pub fn new(config: Config, paths: Paths) -> Result<Arc<Daemon>> {
        anyhow::bail!("the daemon is not implemented yet")
    }

    /// Set once, before `run`. The Router needs the queue first, hence not in `new`.
    pub fn set_router(&self, router: Arc<dyn Router>) {}

    /// Serves until `stop` resolves, then ends the jobs it runs itself. Clients' jobs go on.
    pub async fn run(&self, stop: impl Future<Output = ()>) -> Result<()> {
        anyhow::bail!("the daemon is not implemented yet")
    }
}
