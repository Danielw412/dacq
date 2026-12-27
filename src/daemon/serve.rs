//! One client's connection.

use std::{
    collections::BTreeMap,
    io,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::{
    io::{ReadHalf, WriteHalf, split},
    select,
    sync::{mpsc, watch},
    task::{JoinSet, spawn_blocking},
    time::{Instant, sleep_until, timeout},
};

use super::{
    Daemon, Ending, NewJob, ORPHAN_GRACE, Output, Queue, Relay, Routed, lock, shown, stopped,
    unknown,
};
use crate::{
    cli::VERSION,
    ipc::Duplex,
    proto::{Class, Event, Job, JobSpec, Reply, Report, Request, State, now_ms},
    store::{End, LogReader, Perf, Project, Record},
    wire::{Frame, Kind, Reader, Writer},
};

/// For a client to send its request, and to take an event. One that is stuck must not hold a slot.
const PATIENCE: Duration = Duration::from_secs(10);
/// Between two `Queued` events.
const NEWS_EVERY: Duration = Duration::from_secs(5);
/// For a client to start its command once it may.
const START_MAX: Duration = Duration::from_secs(30);
/// For a client to end its command once it must.
const CANCEL_MAX: Duration = Duration::from_secs(15);

struct Client<S> {
    r: Reader<ReadHalf<S>>,
    w: Writer<WriteHalf<S>>,
}

type Stop = watch::Receiver<Option<&'static str>>;

/// A client's place in line: its ID, how it stands, and whether it has to stop.
type Place = (String, watch::Receiver<Job>, Stop);

impl<S: Duplex> Client<S> {
    async fn event(&mut self, event: Event) -> io::Result<()> {
        timeout(PATIENCE, self.w.message(&Reply::Ok(event))).await?
    }

    async fn reply<T: Serialize>(&mut self, result: Result<T>) -> io::Result<()> {
        self.w.message(&reply(result)).await
    }
}

fn reply<T>(result: Result<T>) -> Reply<T> {
    match result {
        Ok(v) => Reply::Ok(v),
        Err(e) => Reply::Err(format!("{e:#}")),
    }
}

fn gone() -> io::Error {
    io::ErrorKind::UnexpectedEof.into()
}

impl Daemon {
    pub(super) async fn serve(self: Arc<Self>, stream: impl Duplex) {
        let (r, w) = split(stream);
        let client = Client {
            r: Reader::new(r),
            w: Writer::new(w),
        };
        // An error means that the client is gone. Its jobs have been seen to by then.
        let _ = self.answer(client).await;
    }

    async fn answer(&self, mut c: Client<impl Duplex>) -> io::Result<()> {
        let Some(frame) = timeout(PATIENCE, c.r.next()).await?? else {
            return Ok(()); // It only wanted to know whether we run.
        };
        let request = match frame.json() {
            Ok(r) => r,
            // The client can still run its command without us, so do not tell it that it is wrong.
            Err(_) if is_lease(&frame) => return Ok(()),
            Err(e) => {
                let e = anyhow::anyhow!(
                    "the daemon, dacq {VERSION}, does not understand this: {e}; restart it if you \
                     have just upgraded"
                );
                return c.reply::<()>(Err(e)).await;
            }
        };
        let mut open = self.open.subscribe();
        select! {
            _ = open.wait_for(|o| *o) => {}
            _ = c.r.next() => return Ok(()),
        }
        match request {
            Request::Lease { spec, max_wait_ms } => {
                let max_wait = max_wait_ms.map(Duration::from_millis);
                self.lease(c, spec, max_wait).await
            }
            Request::Offload { spec, max_wait_ms } => {
                let max_wait = max_wait_ms.map(Duration::from_millis);
                self.offload(c, spec, max_wait).await
            }
            Request::Submit { mut spec } => {
                let key = identify(&mut spec, true).await;
                let job = self.take_job(spec, key, None, None);
                c.reply(job).await
            }
            Request::Pause {
                for_ms,
                reason,
                except_lock,
            } => {
                let pause = self.pause(Duration::from_millis(for_ms), &reason, except_lock);
                c.reply(pause).await
            }
            Request::Resume => c.reply(Ok(self.unpause())).await,
            Request::Tied => c.reply(Ok(self.tied())).await,
            Request::Jobs => c.reply(Ok(self.jobs())).await,
            Request::Status => c.reply(Ok(self.status())).await,
            Request::Fleet => {
                let router = lock(&self.router).clone();
                let fleet = async {
                    match router {
                        Some(r) => r.fleet().await.map(Some),
                        None => Ok(None),
                    }
                };
                let fleet = c.unless_gone(fleet).await?;
                c.reply(fleet).await
            }
            Request::Wait { id } => {
                let job = c.unless_gone(self.wait(&id)).await?;
                c.reply(job).await
            }
            Request::Cancel { id } => {
                let job = match self.cancel(&id) {
                    Ok(()) => c.unless_gone(self.wait(&id)).await?,
                    Err(e) => Err(e),
                };
                c.reply(job).await
            }
            Request::Logs { id, follow, tail } => {
                let (reader, end) = match self.open_log(&id, tail).await {
                    Ok(l) => l,
                    Err(e) => return c.reply::<()>(Err(e)).await,
                };
                let (tx, mut rx) = mpsc::channel(4);
                let Client { mut r, mut w } = c;
                let send = async {
                    while let Some(o) = rx.recv().await {
                        write_output(&mut w, &o).await?;
                    }
                    Ok::<_, io::Error>(())
                };
                let read = async { read_log(reader, end, follow, tx).await };
                select! {
                    r = async { tokio::try_join!(read, send) } => r?,
                    _ = r.next() => return Ok(()),
                };
                w.end().await
            }
        }
    }

    /// Lets a client wait for its turn and then run its command.
    async fn lease(
        &self,
        mut c: Client<impl Duplex>,
        mut spec: JobSpec,
        max_wait: Option<Duration>,
    ) -> io::Result<()> {
        let deadline = max_wait.and_then(|d| Instant::now().checked_add(d));
        spec.env.clear();
        let key = identify(&mut spec, true).await;
        // Without a place there is nothing we can do for this client. It then runs its command unqueued.
        let Ok(place) = self.take_place(spec, key) else {
            return Ok(());
        };
        let (id, stop) = (place.0.clone(), place.2.clone());
        let held = self.hold(&mut c, place, deadline).await;
        if held.is_err() {
            drop(c);
            self.release(&id, stop).await;
        }
        held
    }

    /// Gives a client the place it parked, or a new one.
    fn take_place(&self, mut spec: JobSpec, key: String) -> Result<Place> {
        // An agent can rephrase the purpose on a retry without losing its place.
        let label = std::mem::take(&mut spec.label);
        let ticket = Sha256::digest(serde_json::to_vec(&spec)?).to_vec();
        spec.label = label;
        let mut line = lock(&self.queue);
        let parked = line
            .live
            .iter()
            .filter(|(_, l)| l.ticket == ticket && l.job.borrow().state == State::Parked);
        let oldest = parked.min_by_key(|(_, l)| l.job.borrow().created_ms);
        let id = match oldest.map(|(id, _)| id.clone()) {
            Some(id) => {
                if let Some(live) = line.live.get(&id) {
                    live.job.send_modify(|j| j.spec.label = spec.label);
                }
                line.sched.unpark(&id);
                id
            }
            None => self.enqueue(
                &mut line,
                NewJob {
                    spec,
                    key,
                    origin: None,
                    ticket,
                    log: None,
                },
            )?,
        };
        let live = line.live.get(&id).ok_or_else(|| unknown(&id))?;
        live.job.send_modify(|j| j.state = State::Queued);
        let (job, stop) = (live.job.subscribe(), live.stop.subscribe());
        drop(line);
        self.poll();
        Ok((id, job, stop))
    }

    /// Sees a client through its turn. An error means that it is gone and has left its job behind.
    async fn hold(
        &self,
        c: &mut Client<impl Duplex>,
        (id, mut job, mut stop): Place,
        deadline: Option<Instant>,
    ) -> io::Result<()> {
        let mut told = None;
        let mut next_news = Instant::now();
        loop {
            let (state, stands) = {
                let j = job.borrow_and_update();
                (j.state, (j.position.unwrap_or(1), j.reason.clone()))
            };
            match state {
                State::Queued => {}
                State::Running => break,
                _ => {
                    let _ = c.event(Event::Cancelled { id }).await;
                    return Ok(());
                }
            }
            let news = told.as_ref() != Some(&stands);
            if news && next_news <= Instant::now() {
                next_news = Instant::now() + NEWS_EVERY;
                let (position, reason) = stands.clone();
                told = Some(stands);
                c.event(Event::Queued {
                    id: id.clone(),
                    position,
                    reason: reason.unwrap_or_default(),
                })
                .await?;
                continue;
            }
            select! {
                _ = job.changed() => {}
                () = sleep_until(next_news), if news => {}
                () = until(deadline) => if let Some((position, reason)) = self.park(&id) {
                    // It is out of our hands now: somebody may have come back for it already.
                    let _ = c.event(Event::Parked { id, position, reason }).await;
                    return Ok(());
                },
                // It has nothing to say before its turn, so this can only be the end.
                _ = c.r.next() => return Err(gone()),
            }
        }

        let mut limit = Some(Instant::now() + START_MAX);
        let mut cancelled = false;
        c.event(Event::Granted { id: id.clone() }).await?;
        loop {
            select! {
                frame = c.r.next() => match frame?.ok_or_else(gone)?.json()? {
                    Report::Started { tree } => {
                        self.started(&id, tree);
                        limit = limit.filter(|_| cancelled);
                    }
                    Report::Finished { outcome } => {
                        self.finish(&id, Ending {
                            state: if cancelled { State::Cancelled } else { State::Exited },
                            outcome: Some(outcome),
                            reason: None,
                        });
                        return Ok(());
                    }
                },
                _ = stopped(&mut stop), if !cancelled => {
                    cancelled = true;
                    limit = Some(Instant::now() + CANCEL_MAX);
                    c.event(Event::Cancelled { id: id.clone() }).await?;
                }
                () = until(limit) => return Err(io::ErrorKind::TimedOut.into()),
            }
        }
    }

    /// Keeps the place of a client that has to leave. Returns where it stood and why it had to wait, or
    /// None if it need not leave after all.
    fn park(&self, id: &str) -> Option<(u32, String)> {
        let mut line = lock(&self.queue);
        let job = line.live.get(id)?.job.clone();
        if job.borrow().state != State::Queued {
            return None;
        }
        let stood = {
            let j = job.borrow();
            (
                j.position.unwrap_or(1),
                j.reason.clone().unwrap_or_default(),
            )
        };
        line.sched.park(Instant::now().into_std(), id);
        job.send_modify(|j| j.state = State::Parked);
        drop(line);
        self.poll();
        Some(stood)
    }

    /// Cleans up after a client that is gone.
    async fn release(&self, id: &str, stop: Stop) {
        let job = self.job(id).filter(|j| !j.state.is_final());
        let Some(job) = job else { return };
        match job.tree {
            Some(tree) => self.outlive(id, tree, stop, Some(ORPHAN_GRACE)).await,
            None => self.finish(id, Ending::cancelled("its client went away", None)),
        }
    }

    async fn offload(
        &self,
        mut c: Client<impl Duplex>,
        mut spec: JobSpec,
        max_wait: Option<Duration>,
    ) -> io::Result<()> {
        let Some(router) = lock(&self.router).clone() else {
            let reason = "this machine is not part of a fleet".into();
            return c.event(Event::Local { reason }).await;
        };
        let Client { mut r, mut w } = c;
        let away = self.send_away(&spec);
        // For the list of jobs sent away, which must not keep this one for longer than we do.
        let listed = Arc::downgrade(&away);
        let work = async {
            let (tx, mut relay) = mpsc::channel(16);
            // Its own task, so that a slow client does not keep it from talking to the worker. It ends
            // with this set, and that cancels the job.
            let mut run = JoinSet::new();
            run.spawn(async move {
                // The worker gets an empty directory field, so resolve the name at the origin.
                let start = Instant::now();
                if spec.label.project.is_empty() {
                    identify(&mut spec, false).await;
                    if let Some(job) = listed.upgrade() {
                        lock(&job).spec.label.clone_from(&spec.label);
                    }
                }
                let left = max_wait.map(|d| d.saturating_sub(start.elapsed()));
                router.run(spec, left, tx).await
            });
            let done = loop {
                select! {
                    biased;
                    Some(news) = relay.recv() => {
                        note(&mut lock(&away), &news);
                        pass_on(&mut w, news).await?;
                    }
                    Some(done) = run.join_next() => break done,
                }
            };
            while let Ok(news) = relay.try_recv() {
                pass_on(&mut w, news).await?;
            }
            let last = match done.context("the fleet failed").flatten() {
                Ok(Routed::Done(mut job)) => {
                    self.log_offload(&lock(&away), None);
                    job.spec = shown(job.spec);
                    let record = Record {
                        key: String::new(),
                        ours: false,
                        granted_ms: None,
                        waited: BTreeMap::new(),
                        job: (*job).clone(),
                    };
                    self.remember(&mut lock(&self.queue), record);
                    Ok(Event::Finished { job })
                }
                Ok(Routed::Local(reason)) => {
                    self.log_offload(&lock(&away), Some(reason.clone()));
                    Ok(Event::Local { reason })
                }
                Err(e) => {
                    self.log_offload(&lock(&away), Some(format!("{e:#}")));
                    Err(e)
                }
            };
            w.message(&reply(last)).await
        };
        select! {
            sent = work => sent,
            _ = r.next() => {
                self.log_offload(&lock(&away), Some("its client went away".into()));
                Ok(())
            }
        }
    }

    /// `reason` says why no other machine ran it to its end.
    fn log_offload(&self, job: &Job, reason: Option<String>) {
        let at_ms = now_ms();
        self.log(Perf::Offload {
            at_ms,
            project: job.spec.label.project.clone(),
            waited_ms: job
                .started_ms
                .unwrap_or(at_ms)
                .saturating_sub(job.created_ms),
            node: job.node.clone(),
            reason,
        });
    }

    /// Lists a job as sent away for as long as the caller keeps it.
    fn send_away(&self, spec: &JobSpec) -> Arc<Mutex<Job>> {
        let class = spec.class.unwrap_or(Class::Heavy);
        // The worker gives it its ID.
        let job = Job::new("-".into(), class, shown(spec.clone()));
        let job = Arc::new(Mutex::new(job));
        let away = &mut lock(&self.queue).away;
        away.retain(|j| j.strong_count() > 0);
        away.push(Arc::downgrade(&job));
        job
    }

    /// Opens a job's output. The channel says how far it reaches, and closes when that is final.
    pub(super) async fn open_log(
        &self,
        id: &str,
        tail: Option<u32>,
    ) -> Result<(LogReader, watch::Receiver<End>)> {
        let live = lock(&self.queue).live.get(id).map(|l| l.log.clone());
        // It becomes part of a path.
        if live.is_none() && !(id.len() == 8 && id.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err(unknown(id));
        }
        let (store, id) = (self.store.clone(), id.to_owned());
        spawn_blocking(move || {
            let end = match live.flatten() {
                Some(end) => end,
                None => {
                    let end = store.log_end(&id)?.with_context(|| {
                        format!(
                            "there is no output of {id} here: `dacq run` prints to its own terminal, \
                             and old output is deleted"
                        )
                    })?;
                    watch::channel(end).1
                }
            };
            let mut reader = store.read_log(&id);
            if let Some(lines) = tail {
                reader.tail(lines, *end.borrow())?;
            }
            Ok((reader, end))
        })
        .await?
    }
}

impl<S: Duplex> Client<S> {
    /// Waits for an answer, but not longer than the client does.
    async fn unless_gone<T>(&mut self, answer: impl Future<Output = T>) -> io::Result<T> {
        select! {
            v = answer => Ok(v),
            _ = self.r.next() => Err(gone()),
        }
    }
}

fn is_lease(frame: &Frame) -> bool {
    let value: Option<serde_json::Value> = frame.json().ok();
    value.is_some_and(|v| v["do"] == "lease")
}

/// Never resolves without a time.
async fn until(time: Option<Instant>) {
    match time {
        Some(t) => sleep_until(t).await,
        None => std::future::pending().await,
    }
}

/// Use one repository lookup for the label and, for local jobs, the learning key.
async fn identify(spec: &mut JobSpec, learn: bool) -> String {
    let dir = PathBuf::from(&spec.dir);
    let argv = learn.then(|| spec.argv.clone());
    let lookup = spawn_blocking(move || {
        let project = Project::find(&dir);
        let key = argv.map(|args| project.key(&args)).unwrap_or_default();
        (project.name().to_owned(), key)
    });
    // A dead network drive must not keep a client waiting.
    let (name, key) = match timeout(Duration::from_secs(1), lookup).await {
        Ok(Ok(found)) => found,
        _ => {
            let plain = Project::plain(&spec.dir);
            let key = if learn {
                plain.key(&spec.argv)
            } else {
                String::new()
            };
            (plain.name().to_owned(), key)
        }
    };
    if spec.label.project.is_empty() {
        spec.label.project = name;
    }
    spec.label = spec.label.display();
    key
}

/// Sends a job's output until it ends or, without `follow`, until all there is has been sent.
pub(super) async fn read_log(
    mut reader: LogReader,
    mut end: watch::Receiver<End>,
    follow: bool,
    to: mpsc::Sender<Output>,
) -> io::Result<()> {
    loop {
        // In this order: once it is closed, what it says is final.
        let closed = end.has_changed().is_err();
        let now = *end.borrow_and_update();
        loop {
            let (same, output) = spawn_blocking(move || {
                let output = reader.read(now);
                (reader, output)
            })
            .await?;
            reader = same;
            let output = output?;
            if output.is_empty() {
                break;
            }
            for o in output {
                to.send(o).await.map_err(|_| gone())?;
            }
        }
        if closed || !follow {
            return Ok(());
        }
        select! {
            _ = end.changed() => {}
            () = to.closed() => return Err(gone()),
        }
    }
}

async fn write_output<S: Duplex>(w: &mut Writer<WriteHalf<S>>, output: &Output) -> io::Result<()> {
    match output {
        Output::Stdout(b) => w.bytes(Kind::Stdout, b).await,
        Output::Stderr(b) => w.bytes(Kind::Stderr, b).await,
    }
}

/// Keeps up with a job on another machine.
fn note(job: &mut Job, news: &Relay) {
    match news {
        Relay::Event(Event::Queued {
            id,
            position,
            reason,
        }) => {
            job.id.clone_from(id);
            (job.position, job.reason) = (Some(*position), Some(reason.clone()));
        }
        Relay::Event(Event::Started { id, node }) => {
            job.id.clone_from(id);
            (job.position, job.reason) = (None, None);
            job.state = State::Running;
            job.started_ms = Some(now_ms());
            job.node = Some(node.clone());
        }
        _ => {}
    }
}

async fn pass_on<S: Duplex>(w: &mut Writer<WriteHalf<S>>, news: Relay) -> io::Result<()> {
    match news {
        Relay::Event(e) => w.message(&Reply::Ok(e)).await,
        Relay::Output(o) => write_output(w, &o).await,
    }
}
