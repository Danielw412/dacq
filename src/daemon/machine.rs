//! What the daemon needs from the machine it runs on. Tests put a fake one in its place.

use std::{io, sync::Mutex};

use tokio::select;

use super::lock;
use crate::{
    BoxFuture,
    metrics::Sampler,
    proc,
    proto::{Metrics, Outcome, TreeRef},
};

pub trait Machine: Send + Sync {
    fn sample(&self) -> Metrics;
    /// The command is ended, politely at first, when `stop` resolves.
    fn start(&self, spec: proc::Spec, stop: BoxFuture<'static, ()>) -> io::Result<Child>;
    fn alive(&self, tree: TreeRef) -> bool;
    fn rss(&self, tree: TreeRef) -> Option<u64>;
    fn kill(&self, tree: TreeRef) -> BoxFuture<'static, io::Result<()>>;
}

pub struct Child {
    pub tree: TreeRef,
    pub stdout: Option<proc::Output>,
    pub stderr: Option<proc::Output>,
    /// Resolves once the whole tree is gone. Dropping it kills the tree.
    pub end: BoxFuture<'static, io::Result<Outcome>>,
}

#[derive(Default)]
pub struct Real(Mutex<Sampler>);

impl Machine for Real {
    fn sample(&self) -> Metrics {
        lock(&self.0).sample()
    }

    fn start(&self, spec: proc::Spec, stop: BoxFuture<'static, ()>) -> io::Result<Child> {
        let mut process = proc::Process::start(spec)?;
        Ok(Child {
            tree: process.tree(),
            stdout: process.take_stdout(),
            stderr: process.take_stderr(),
            end: Box::pin(async move {
                select! {
                    outcome = process.wait() => return outcome,
                    () = stop => {}
                }
                process.kill().await?;
                process.wait().await
            }),
        })
    }

    fn alive(&self, tree: TreeRef) -> bool {
        proc::alive(tree)
    }

    fn rss(&self, tree: TreeRef) -> Option<u64> {
        proc::tree_rss(tree).ok()
    }

    fn kill(&self, tree: TreeRef) -> BoxFuture<'static, io::Result<()>> {
        Box::pin(proc::kill_tree(tree))
    }
}
