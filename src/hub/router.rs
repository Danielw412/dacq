//! Sends jobs of this machine to other nodes.
//!
//! One rule matters most here: a command never runs twice. It starts on a worker only after this side
//! sent [`Order::Go`]. Until then any failure means "run it here". From then on it means exit 76.

use std::{
    future::pending,
    path::Path,
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};

use super::{
    NetRequest, Node, Order, PlaceRequest, Placed, Progress, Repo,
    net::{self, Link},
    passed, random_id, valid_id,
    workspace::{self, Rewriter, Source},
};
use crate::{
    BoxFuture,
    daemon::{Output, Relay, Routed, Router},
    proto::{Class, Event, Fleet, Job, JobSpec, Outcome, Reply, Requirements, State, exit, now_ms},
    wire::{Kind, MAX_CHUNK},
};

/// How long a job that was in the global queue waits for a hub that restarts.
const HUB_RETURNS: Duration = net::pace(15_000, 1_500);

pub struct Remote {
    node: Arc<Node>,
    /// Dropping them ends this node's side of the fleet.
    _tasks: JoinSet<()>,
}

impl Remote {
    pub fn new(node: Arc<Node>, _tasks: JoinSet<()>) -> Remote {
        Remote { node, _tasks }
    }
}

impl Router for Remote {
    fn run(
        &self,
        spec: JobSpec,
        max_wait: Option<Duration>,
        relay: mpsc::Sender<Relay>,
    ) -> BoxFuture<'_, Result<Routed>> {
        Box::pin(async move {
            let deadline = max_wait.and_then(|d| Instant::now().checked_add(d));
            let run = Run::new(&self.node, spec, relay)?;
            let reached = tokio::select! {
                biased;
                r = run.reach() => r,
                _ = until(deadline) => Err(anyhow::anyhow!("no other node had room in time")),
            };
            match reached {
                Ok(worker) => run.follow(worker, deadline).await,
                Err(why) => Ok(Routed::Local(format!("{why:#}"))),
            }
        })
    }

    fn fleet(&self) -> BoxFuture<'_, Result<Fleet>> {
        Box::pin(async {
            let ask = async {
                let mut link =
                    net::dial(&self.node.hub, &self.node.token, &NetRequest::Fleet).await?;
                link.rx.reply().await
            };
            ask.await
                .with_context(|| format!("the hub at {} does not answer", self.node.hub))
        })
    }
}

async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(t) => sleep_until(t).await,
        None => pending().await,
    }
}

/// One job on its way.
struct Run<'a> {
    node: &'a Node,
    relay: mpsc::Sender<Relay>,
    /// What the caller gets back in the end.
    job: Job,
}

/// A worker that has all it needs, or is about to ask for permission to start.
struct Worker {
    name: String,
    link: Link,
    /// Open until the worker has the job in its queue, so that the hub counts it.
    placement: Option<Link>,
    /// None if the job came without files.
    source: Option<Source>,
}

impl<'a> Run<'a> {
    fn new(node: &'a Node, spec: JobSpec, relay: mpsc::Sender<Relay>) -> Result<Run<'a>> {
        let job = Job {
            id: random_id()?,
            state: State::Queued,
            class: spec.class.unwrap_or(Class::Heavy),
            budget: 0,
            position: None,
            reason: None,
            origin: None,
            node: None,
            tree: None,
            created_ms: now_ms(),
            started_ms: None,
            ended_ms: None,
            outcome: None,
            spec,
        };
        Ok(Run { node, relay, job })
    }

    async fn tell(&self, event: Event) -> Result<()> {
        let sent = self.relay.send(Relay::Event(event)).await;
        sent.context("the caller is gone")
    }

    async fn queued(&self, position: u32, reason: String) -> Result<()> {
        let id = self.job.id.clone();
        self.tell(Event::Queued {
            id,
            position,
            reason,
        })
        .await
    }

    /// Finds a worker and gives it the files. An error says why the job has to run here.
    async fn reach(&self) -> Result<Worker> {
        ensure!(self.node.hub_up.load(Relaxed), "the hub is away");
        let spec = &self.job.spec;
        let dir = Path::new(&spec.dir);
        let source = if dir.ancestors().any(is_repository) {
            Some(Source::open(dir).await?)
        } else {
            ensure!(
                spec.require.node.is_some(),
                "this is not a git repository; only `--where node=NAME` sends a command without files"
            );
            ensure!(spec.pull.is_empty(), "--pull needs a git repository");
            None
        };
        let (name, addr, placement) = self.place(source.as_ref()).await?;
        let link = self.connect(&name, &addr, source.as_ref()).await;
        Ok(Worker {
            link: link.with_context(|| format!("{name} did not take the job"))?,
            name,
            placement: Some(placement),
            source,
        })
    }

    async fn place(&self, source: Option<&Source>) -> Result<(String, String, Link)> {
        let spec = &self.job.spec;
        let defaults = &self.node.config.queue;
        let request = NetRequest::Place {
            request: PlaceRequest {
                origin: self.node.name().into(),
                require: spec.require.clone(),
                class: self.job.class,
                weight: spec.weight.unwrap_or(1),
                mem: spec.mem.unwrap_or(match self.job.class {
                    Class::Heavy => defaults.heavy_mem.0,
                    Class::Light => defaults.light_mem.0,
                }),
                repo_id: source.map(|s| s.repo_id.clone()),
            },
        };
        // Set once the job had a place in line: then a hub that restarts is worth waiting for.
        let mut give_up = None;
        loop {
            let mut in_line = false;
            let e = match self.ask(&request, &mut in_line).await {
                Ok((Placed::Node { name, addr }, link)) => return Ok((name, addr, link)),
                Ok((Placed::Local { reason } | Placed::Wait { reason, .. }, _)) => bail!(reason),
                Err(e) => e,
            };
            if in_line {
                give_up = Some(Instant::now() + HUB_RETURNS);
            }
            if give_up.is_none_or(|t| Instant::now() >= t) {
                return Err(e.context("the hub did not place it"));
            }
            sleep(net::pace(1_000, 50)).await;
        }
    }

    /// Asks the hub and waits in its queue.
    async fn ask(&self, request: &NetRequest, in_line: &mut bool) -> Result<(Placed, Link)> {
        let mut link = net::dial(&self.node.hub, &self.node.token, request).await?;
        loop {
            match link.rx.reply().await? {
                Placed::Wait { position, reason } => {
                    self.queued(position, reason).await?;
                    *in_line = true;
                }
                placed => return Ok((placed, link)),
            }
        }
    }

    async fn connect(&self, name: &str, addr: &str, source: Option<&Source>) -> Result<Link> {
        ensure!(valid_id(name), "the hub named a node that cannot exist");
        let spec = &self.job.spec;
        let request = NetRequest::Run {
            origin: self.node.name().into(),
            spec: Box::new(JobSpec {
                dir: String::new(),
                env: passed(&self.node.config.fleet.env_pass, &spec.env),
                session: None,
                require: Requirements::default(),
                pull: spec.pull.iter().map(|p| slashes(p)).collect(),
                ..spec.clone()
            }),
            repo: source.map(|s| Repo {
                id: s.repo_id.clone(),
                commits: s.recent.clone(),
            }),
        };
        let mut link = net::dial(addr, &self.node.token, &request).await?;
        let Some(source) = source else {
            return Ok(link);
        };
        let Progress::Have { commits } = link.rx.reply().await? else {
            bail!("it answered something else than asked");
        };
        ensure!(
            commits.iter().all(|c| source.recent.contains(c)),
            "it named commits that it was not asked about"
        );
        let (mut to, from) = tokio::io::duplex(MAX_CHUNK);
        let pack = async {
            let (snapshot, ()) = tokio::try_join!(
                async move { Ok(source.pack(&commits, &mut to).await?) },
                net::send_stream(&link.tx, from)
            )?;
            link.tx.frame(Kind::End, Vec::new()).await?;
            link.tx.send(&Order::Snapshot(snapshot)).await?;
            anyhow::Ok(())
        };
        tokio::select! {
            biased;
            // The worker has nothing to say now, except that something is wrong.
            r = link.rx.reply::<Progress>() => {
                r?;
                bail!("it answered in the middle of the files");
            }
            r = pack => r?,
        }
        Ok(link)
    }

    /// Follows a job that a worker has, to its end.
    async fn follow(mut self, mut worker: Worker, deadline: Option<Instant>) -> Result<Routed> {
        let name = worker.name.clone();
        let mut started = false;
        match self.converse(&mut worker, deadline, &mut started).await {
            Ok(End::Final) => {}
            Ok(End::NeverStarted(why)) => return Ok(Routed::Local(format!("{name}: {why}"))),
            Err(e) if !started => return Ok(Routed::Local(format!("{name}: {e:#}"))),
            Err(e) => {
                self.job.state = State::Lost;
                self.job.reason = Some(format!(
                    "lost {name}, so nobody knows how the command ended: {e:#}"
                ));
                self.job.outcome = Some(Outcome {
                    code: exit::INFRASTRUCTURE,
                    ..Outcome::default()
                });
            }
        }
        self.job.node = Some(name);
        self.job.ended_ms = Some(now_ms());
        Ok(Routed::Done(Box::new(self.job)))
    }

    /// An error means that the worker did not say how it ended. `started` is set just before `Go` is
    /// sent: from then on the command may have run.
    async fn converse(
        &mut self,
        worker: &mut Worker,
        deadline: Option<Instant>,
        started: &mut bool,
    ) -> Result<End> {
        let Worker {
            name,
            link,
            placement,
            source,
        } = worker;
        // The caller's side of the paths in the output.
        let root = match source {
            Some(s) => s.root.to_string_lossy().into_owned(),
            None => self.job.spec.dir.clone(),
        };
        let mut paths: Option<(Rewriter, Rewriter)> = None;
        loop {
            let frame = tokio::select! {
                biased;
                // Nothing starts without `Go`, so there is nobody to ask. Hanging up frees the slot.
                _ = until(deadline), if !*started => {
                    return Ok(End::NeverStarted("it had no room in time".into()));
                }
                f = link.rx.recv() => f?.context("it hung up")?,
            };
            let progress = match frame.kind {
                Kind::Stdout => {
                    let out = match &mut paths {
                        Some((p, _)) => p.push(&frame.body),
                        None => frame.body,
                    };
                    self.output(Output::Stdout(out)).await?;
                    continue;
                }
                Kind::Stderr => {
                    let out = match &mut paths {
                        Some((_, p)) => p.push(&frame.body),
                        None => frame.body,
                    };
                    self.output(Output::Stderr(out)).await?;
                    continue;
                }
                _ => frame.json::<Reply<Progress>>()?,
            };
            match progress {
                Reply::Ok(Progress::Accepted { id }) => {
                    ensure!(valid_id(&id), "its job ID is not valid");
                    self.job.id = id;
                    *placement = None;
                }
                Reply::Ok(Progress::Queued { position, reason }) => {
                    self.queued(position, format!("{name}: {reason}")).await?;
                }
                Reply::Ok(Progress::Ready { root: there }) => {
                    paths = Some((Rewriter::new(&there, &root), Rewriter::new(&there, &root)));
                    *started = true;
                    self.job.started_ms = Some(now_ms());
                    link.tx.send(&Order::Go).await?;
                    self.tell(Event::Started {
                        id: self.job.id.clone(),
                        node: name.clone(),
                    })
                    .await?;
                }
                Reply::Ok(Progress::Finished { job, files }) => {
                    if let Some((out, err)) = paths.take() {
                        self.output(Output::Stdout(out.finish())).await?;
                        self.output(Output::Stderr(err.finish())).await?;
                    }
                    // With `Go` sent, it can still lack the program. Nothing has run then either.
                    let missing = job.started_ms.is_none()
                        && job.outcome.is_some_and(|o| o.code == exit::USAGE);
                    if !*started || missing {
                        // Also when somebody cancelled it there: this machine can still do it.
                        let why = job.reason;
                        return Ok(End::NeverStarted(
                            why.unwrap_or_else(|| "it ended the job early".into()),
                        ));
                    }
                    ensure!(job.outcome.is_some(), "its daemon lost the job");
                    self.job.state = job.state;
                    self.job.class = job.class;
                    self.job.budget = job.budget;
                    self.job.reason = job.reason;
                    self.job.outcome = job.outcome;
                    if files && let Err(e) = self.pull(link, source.as_ref()).await {
                        let text = format!("dacq: cannot copy files back from {name}: {e:#}\n");
                        self.output(Output::Stderr(text.into_bytes())).await?;
                        // Success would make the caller go on with files that are not there.
                        if let Some(o) = self.job.outcome.as_mut().filter(|o| o.code == 0) {
                            o.code = exit::INFRASTRUCTURE;
                        }
                    }
                    return Ok(End::Final);
                }
                Reply::Ok(Progress::Have { .. }) => bail!("it answered something else than asked"),
                Reply::Err(e) if *started => bail!(e),
                Reply::Err(e) => return Ok(End::NeverStarted(e)),
            }
        }
    }

    async fn output(&self, out: Output) -> Result<()> {
        let (Output::Stdout(b) | Output::Stderr(b)) = &out;
        if b.is_empty() {
            return Ok(());
        }
        let sent = self.relay.send(Relay::Output(out)).await;
        sent.context("the caller is gone")
    }

    async fn pull(&self, link: &mut Link, source: Option<&Source>) -> Result<()> {
        let source = source.context("it sent files of a job that has none")?;
        let (to, mut from) = tokio::io::duplex(MAX_CHUNK);
        tokio::try_join!(
            net::receive_stream(&mut link.rx, to, self.node.max_stream()),
            async {
                let mut from = &mut from;
                let globs = &self.job.spec.pull;
                workspace::extract(&mut from, &source.root, globs, &source.rel_dir).await?;
                tokio::io::copy(from, &mut tokio::io::sink()).await?;
                anyhow::Ok(())
            }
        )?;
        Ok(())
    }
}

/// Whether git would take it for the root of a working tree. An empty `.git` directory does not count; a
/// linked worktree has a file of that name.
fn is_repository(dir: &Path) -> bool {
    let git = dir.join(".git");
    git.is_file() || git.join("HEAD").exists()
}

/// A pattern as any system reads it.
fn slashes(pattern: &str) -> String {
    match cfg!(windows) {
        true => pattern.replace('\\', "/"),
        false => pattern.into(),
    }
}

enum End {
    /// `Run::job` says how.
    Final,
    /// The worker says so, and why.
    NeverStarted(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_git_directory_is_no_repository() {
        let dir = tempfile::tempdir().unwrap();
        let git = dir.path().join(".git");
        assert!(!is_repository(dir.path()));
        std::fs::create_dir(&git).unwrap();
        assert!(!is_repository(dir.path()));
        std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        assert!(is_repository(dir.path()));
        std::fs::remove_dir_all(&git).unwrap();
        std::fs::write(&git, "gitdir: /elsewhere\n").unwrap();
        assert!(is_repository(dir.path()));
    }
}
