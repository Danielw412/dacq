//! Keeps the hub informed about this machine.

use std::{sync::Arc, sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::{Context, Result};
use tokio::time::{Instant, sleep, sleep_until};

use super::{NetRequest, Node, net};
use crate::proto::{Job, JobSpec, NodeStatus};

const RETRY_MIN: Duration = net::pace(1_000, 50);
/// Many short jobs must not turn into as many messages.
const SPACING: Duration = net::pace(200, 5);

/// Connects to the hub again and again. Says so once when the hub goes away and once when it is back.
pub async fn report(node: Arc<Node>) {
    let mut retry = RETRY_MIN;
    let mut quiet = false;
    loop {
        let Err(e) = connect(&node).await;
        if node.hub_up.swap(false, Relaxed) {
            (retry, quiet) = (RETRY_MIN, false);
        }
        if !quiet {
            eprintln!(
                "dacq: no connection to the hub at {}, so jobs stay on this machine: {e:#}",
                node.hub
            );
            quiet = true;
        }
        sleep(retry).await;
        retry = (retry * 2).min(net::RETRY_MAX);
    }
}

/// Reports until the connection fails.
async fn connect(node: &Node) -> Result<std::convert::Infallible> {
    let mut changes = node.queue.changes();
    let status = Box::new(node.status());
    let mut link = net::dial(&node.hub, &node.token, &NetRequest::Node { status }).await?;
    link.rx.reply::<()>().await.map_err(|e| {
        // A hub says nothing to a stranger, so silence usually means another token.
        match e.is::<std::io::Error>() {
            true => e.context("it hung up; compare `dacq token status` on both machines"),
            false => e,
        }
    })?;
    node.hub_up.store(true, Relaxed);
    eprintln!("dacq: connected to the hub at {}", node.hub);
    loop {
        let next = Instant::now() + net::HEARTBEAT;
        sleep(SPACING).await;
        tokio::select! {
            _ = sleep_until(next) => {}
            _ = node.news.notified() => {}
            c = changes.changed() => c.context("the queue has ended")?,
            r = link.rx.recv() => {
                r?.context("the hub has stopped")?;
                continue;
            }
        }
        link.tx.send(&node.status()).await?;
    }
}

impl Node {
    /// The queue's status, plus what only the fleet side knows, minus what is nobody else's business.
    fn status(&self) -> NodeStatus {
        let mut s = self.queue.status();
        s.name = self.name().into();
        s.addr = self.addr.get().map(|a| a.to_string());
        s.accept_remote = s.addr.is_some();
        s.warm_repos = self.cache.as_ref().map(|c| c.warm()).unwrap_or_default();
        s.jobs = s.jobs.into_iter().take(50).map(summary).collect();
        s
    }
}

/// Enough to recognise a job. Its environment can hold secrets, and its arguments can be very long.
fn summary(job: Job) -> Job {
    let short = |a: String| a.chars().take(100).collect();
    Job {
        spec: JobSpec {
            label: job.spec.label.display(),
            argv: job.spec.argv.into_iter().take(20).map(short).collect(),
            dir: job.spec.dir,
            ..JobSpec::default()
        },
        ..job
    }
}
