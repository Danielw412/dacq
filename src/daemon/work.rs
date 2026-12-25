//! Jobs that the daemon runs itself, and trees that nobody looks after any more.

use std::{
    convert::Infallible,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Result, bail};
use tokio::{
    io::AsyncReadExt,
    select,
    sync::{mpsc, oneshot, watch},
    task::{JoinSet, spawn_blocking},
    time::{Instant, sleep, timeout},
};

use super::{Daemon, Ending, NewJob, Output, Prepare, lock, stopped, unknown, warn};
use crate::{
    proc,
    proto::{ENV_JOB, Job, JobSpec, Outcome, State, TreeRef, exit},
    store::{End, Log},
};

/// How long output may take to arrive after its command has ended. A process that escaped the tree could
/// hold the pipe open for ever.
const DRAIN: Duration = Duration::from_secs(5);
/// Between two attempts to end a tree that nobody looks after.
const KILL_EVERY: Duration = Duration::from_secs(5);

type Stop = watch::Receiver<Option<&'static str>>;

/// What it takes to run a job. The environment is here and nowhere else: it can hold secrets.
struct Work {
    argv: Vec<String>,
    dir: PathBuf,
    env: Vec<(String, String)>,
    /// `env` is all there is.
    clear_env: bool,
    time_limit: Option<Duration>,
    prepare: Option<Prepare>,
}

impl Ending {
    /// The command did not even start.
    fn failed(reason: String) -> Ending {
        Ending {
            state: State::Exited,
            outcome: Some(Outcome {
                code: exit::USAGE,
                ..Outcome::default()
            }),
            reason: Some(reason),
        }
    }
}

impl Daemon {
    /// Queues a job that the daemon runs.
    pub(super) fn take_job(
        &self,
        mut spec: JobSpec,
        key: String,
        origin: Option<String>,
        prepare: Option<Prepare>,
    ) -> Result<Job> {
        if spec.argv.is_empty() {
            bail!("there is no command to run");
        }
        if prepare.is_none() && !Path::new(&spec.dir).is_absolute() {
            bail!("the directory {:?} is not absolute", spec.dir);
        }
        let Some(me) = self.me.upgrade().filter(|_| *self.open.borrow()) else {
            bail!("the daemon is starting or stopping; try again in a moment");
        };
        let work = Work {
            argv: spec.argv.clone(),
            dir: spec.dir.clone().into(),
            env: std::mem::take(&mut spec.env),
            clear_env: origin.is_none(),
            time_limit: spec.time_limit_ms.map(Duration::from_millis),
            prepare,
        };
        let (written, log) = watch::channel(End::default());
        let mut line = lock(&self.queue);
        let new = NewJob {
            spec,
            key,
            origin,
            ticket: Vec::new(),
            log: Some(log),
        };
        let id = self.enqueue(&mut line, new)?;
        let Some(live) = line.live.get(&id) else {
            return Err(unknown(&id));
        };
        let (job, stop) = (live.job.subscribe(), live.stop.subscribe());
        self.save(&mut line, None);
        drop(line);
        tokio::spawn(me.run_job(id, work, job.clone(), stop, written));
        self.poll();
        let job = job.borrow().clone();
        Ok(job)
    }

    async fn run_job(
        self: std::sync::Arc<Self>,
        id: String,
        work: Work,
        mut job: watch::Receiver<Job>,
        stop: Stop,
        written: watch::Sender<End>,
    ) {
        let left = job.wait_for(|j| j.state != State::Queued).await;
        if !left.is_ok_and(|j| j.state == State::Running) {
            return;
        }
        let (out, output) = mpsc::channel(16);
        let store = self.store.clone();
        let name = id.clone();
        let mut writer = tokio::spawn(async move {
            if let Ok(log) = spawn_blocking(move || store.create_log(&name)).await {
                write_log(log, output, written).await;
            }
        });
        let ending = self.execute(&id, work, out, stop).await;
        if timeout(DRAIN, &mut writer).await.is_err() {
            writer.abort();
        }
        self.finish(&id, ending);
        spawn_blocking(move || self.prune_logs());
    }

    async fn execute(
        &self,
        id: &str,
        work: Work,
        out: mpsc::Sender<Output>,
        mut stop: Stop,
    ) -> Ending {
        let failed = async |reason: String| {
            let _ = out
                .send(Output::Stderr(format!("dacq: {reason}\n").into()))
                .await;
            Ending::failed(reason)
        };
        let mut dir = work.dir;
        // Held until the job has ended.
        let mut _guard = None;
        if let Some(prepare) = work.prepare {
            let prepared = select! {
                biased;
                why = stopped(&mut stop) => return Ending::cancelled(why, None),
                prepared = prepare(out.clone()) => prepared,
            };
            match prepared {
                Ok(p) => (dir, _guard) = (p.dir, Some(p.guard)),
                Err(e) => return failed(format!("cannot prepare its directory: {e:#}")).await,
            }
        }

        let mut env: Vec<_> = work
            .env
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        env.push((ENV_JOB.into(), id.into()));
        let program = work.argv.first().cloned().unwrap_or_default();
        let spec = proc::Spec {
            argv: work.argv.into_iter().map(Into::into).collect(),
            dir,
            env,
            clear_env: work.clear_env,
            stdin: Stdio::null(),
            stdout: Stdio::piped(),
            stderr: Stdio::piped(),
            low_priority: self.config.queue.low_priority,
        };
        // Dropping `halt` ends the command.
        let (halt, halted) = oneshot::channel::<Infallible>();
        let halted = Box::pin(async { drop(halted.await) });
        let mut child = match self.machine.start(spec, halted) {
            Ok(c) => c,
            Err(e) => return failed(format!("cannot start {program}: {e}")).await,
        };
        self.started(id, child.tree);

        let mut pumps = JoinSet::new();
        if let Some(from) = child.stdout {
            pumps.spawn(pump(from, Output::Stdout, out.clone()));
        }
        if let Some(from) = child.stderr {
            pumps.spawn(pump(from, Output::Stderr, out.clone()));
        }
        drop(out);

        let limit = async {
            match work.time_limit {
                Some(d) => sleep(d).await,
                None => std::future::pending().await,
            }
        };
        let mut cancelled = None;
        let mut too_long = false;
        let end = select! {
            biased;
            end = &mut child.end => end,
            why = stopped(&mut stop) => {
                cancelled = Some(why);
                drop(halt);
                child.end.await
            }
            () = limit => {
                too_long = true;
                drop(halt);
                child.end.await
            }
        };
        let _ = timeout(DRAIN, async { while pumps.join_next().await.is_some() {} }).await;

        match (cancelled, end) {
            (Some(why), end) => Ending::cancelled(why, end.ok()),
            (None, Ok(outcome)) => Ending {
                state: State::Exited,
                outcome: Some(Outcome {
                    code: if too_long {
                        exit::TIME_LIMIT
                    } else {
                        outcome.code
                    },
                    ..outcome
                }),
                reason: too_long.then(|| "it reached its time limit".into()),
            },
            (None, Err(e)) => Ending::lost(&format!("lost sight of its processes: {e}")),
        }
    }

    /// Waits until a tree that nobody reports on is gone. Ends it after `grace`, or when it has to stop.
    pub(super) async fn outlive(
        &self,
        id: &str,
        tree: TreeRef,
        mut stop: Stop,
        grace: Option<Duration>,
    ) {
        let mut cancelled = *stop.borrow();
        let grace = cancelled.map_or(grace, |_| Some(Duration::ZERO));
        let mut kill_at = grace.map(|g| Instant::now() + g);
        let mut pause = Duration::from_millis(50);
        while self.machine.alive(tree) {
            if kill_at.is_some_and(|t| t <= Instant::now()) {
                if let Err(e) = self.machine.kill(tree).await {
                    warn(format_args!("cannot end job {id}: {e}"));
                }
                // Its slot is not free before it is gone, so try again.
                kill_at = Some(Instant::now() + KILL_EVERY);
                continue;
            }
            select! {
                () = sleep(pause) => pause = (pause * 2).min(Duration::from_secs(1)),
                why = stopped(&mut stop), if cancelled.is_none() => {
                    cancelled = Some(why);
                    kill_at = Some(Instant::now());
                }
            }
        }
        self.finish(
            id,
            match cancelled {
                Some(why) => Ending::cancelled(why, None),
                None => Ending::lost("nobody was there to see how it ended"),
            },
        );
    }
}

async fn pump(mut from: proc::Output, kind: fn(Vec<u8>) -> Output, out: mpsc::Sender<Output>) {
    let mut buf = vec![0; 16 << 10];
    while let Ok(n @ 1..) = from.read(&mut buf).await {
        if out.send(kind(buf[..n].to_vec())).await.is_err() {
            break;
        }
    }
}

async fn write_log(mut log: Log, mut output: mpsc::Receiver<Output>, written: watch::Sender<End>) {
    let mut batch = Vec::new();
    while output.recv_many(&mut batch, 16).await > 0 {
        let pieces = std::mem::take(&mut batch);
        let write = spawn_blocking(move || {
            let end = log.write(&pieces);
            (log, end)
        });
        let Ok((same, end)) = write.await else { return };
        log = same;
        written.send_replace(end);
    }
}
