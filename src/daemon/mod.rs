//! The per-machine agent: it owns the local queue and answers local clients.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::pending,
    io::ErrorKind,
    path::PathBuf,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use tokio::{
    select,
    sync::{Notify, mpsc, watch},
    task::{JoinSet, spawn_blocking},
    time::{Instant, sleep},
};

use crate::{
    BoxFuture,
    cli::VERSION,
    config::{Config, Paths},
    ipc::{self, Listener},
    proto::{
        Class, Event, Fleet, Job, JobSpec, Metrics, NodeStatus, Outcome, Pause, State, TreeRef,
        exit, now_ms,
    },
    sched::{Cause, GROWTH, Item, Paused, Scheduler},
    store::{End, Learned, Perf, Project, Record, Store},
    wire,
};
use machine::Machine;

mod machine;
mod serve;
#[cfg(test)]
mod tests;
mod work;

/// A piece of a job's output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

/// What the network side needs from the local queue. [`Daemon`] implements it.
///
/// A [`Job`] from here never holds an environment, and long commands are shortened. `started_ms` is set
/// when the command itself starts, not while [`Prepare`] runs, so a final job without it never started.
pub trait Queue: Send + Sync {
    /// Queues a job that the daemon runs. `origin` is the node that sent it. Its `env` is then added to
    /// the daemon's own environment; without an origin it is the whole environment. Fails while the
    /// daemon starts or stops.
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
    /// Returns at once; `wait` tells when the job has ended. Cancelling a finished job is no error.
    fn cancel(&self, id: &str) -> Result<()>;
    /// `addr` and `warm_repos` are left for the network side to fill in.
    fn status(&self) -> NodeStatus;
    /// Changes whenever a job starts or ends.
    fn changes(&self) -> watch::Receiver<u64>;
}

/// Gets a job's directory ready, such as checking out a workspace and installing packages. It runs once
/// the job is admitted, inside its slot, because it can be as heavy as the job itself. What it sends
/// joins the job's output. Dropping the future cancels it. An error means the command never started: the
/// job then ends with code 125, a reason, and no `started_ms`.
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
    /// If the command has not started after `max_wait`, withdraw it and return `Local`. A worker starts
    /// a command only with this side's permission, so that is known without asking. Once the permission
    /// is given, carry on as if there were no limit.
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

/// Finished jobs kept in memory, for `status` and `wait`.
const FINISHED: usize = 200;
/// Readings younger than this are good enough.
const FRESH: Duration = Duration::from_millis(900);
/// How late a reading may be and still follow on from the one before.
const RECENTLY: Duration = Duration::from_secs(5);
/// Between two readings in the performance log. There are none without jobs.
const LOG_EVERY: Duration = Duration::from_secs(30);
/// How long a tree may outlive its client.
const ORPHAN_GRACE: Duration = Duration::from_secs(5);
/// The longest pause. Whoever needs more can ask again.
const PAUSE_MAX: Duration = Duration::from_secs(12 * 3600);
/// How long shutting down may take: a polite kill, and then the last output.
const SHUTDOWN_MAX: Duration = Duration::from_secs(25);

pub struct Daemon {
    me: Weak<Daemon>,
    config: Config,
    paths: Paths,
    machine: Box<dyn Machine>,
    store: Store,
    queue: Mutex<Line>,
    router: Mutex<Option<Arc<dyn Router>>>,
    /// Jobs may start. False until jobs of an earlier daemon are accounted for, and when shutting down.
    open: watch::Sender<bool>,
    changes: watch::Sender<u64>,
    /// The time of the next look at the queue may have changed.
    wake: Notify,
    /// The number of the last snapshot of unfinished jobs on disk. Held while writing.
    saved: Mutex<u64>,
    /// Writes to disk that are under way.
    saving: watch::Sender<usize>,
    disk_failed: AtomicBool,
}

/// All that changes. Never locked across an await.
struct Line {
    sched: Scheduler,
    live: HashMap<String, Live>,
    /// Jobs that this daemon has sent away. Each belongs to the connection of its client.
    away: Vec<Weak<Mutex<Job>>>,
    /// Oldest first.
    finished: VecDeque<Job>,
    learned: Learned,
    metrics: Metrics,
    sampled: Option<Instant>,
    /// The last reading came soon after the one before. CPU use is counted from one to the next, so after
    /// a quiet time it says nothing about the jobs.
    steady: bool,
    /// When the performance log was last due for a reading.
    logged: Option<Instant>,
    tools: Vec<String>,
    snapshots: u64,
}

/// A job that is not final yet.
struct Live {
    key: String,
    /// The daemon runs it, not a client.
    ours: bool,
    /// What a client must ask for to get this place back after parking.
    ticket: Vec<u8>,
    since: Option<Instant>,
    /// The same moment in Unix time, for the history.
    granted_ms: Option<u64>,
    waited: Waited,
    job: watch::Sender<Job>,
    /// Says why, once the job has to stop.
    stop: watch::Sender<Option<&'static str>>,
    /// How far its output reaches. Closed once that is final. None if the output is not ours.
    log: Option<watch::Receiver<End>>,
}

impl Live {
    fn record(&self) -> Record {
        Record {
            key: self.key.clone(),
            ours: self.ours,
            granted_ms: self.granted_ms,
            waited: self.waited.spent.clone(),
            job: self.job.borrow().clone(),
        }
    }
}

/// What a job has spent its time in line on.
struct Waited {
    /// Since when it waits for this, if it does.
    now: Option<(Cause, Instant)>,
    /// In ms, up to then.
    spent: BTreeMap<Cause, u64>,
}

impl Waited {
    fn turn(&mut self, to: Option<Cause>, now: Instant) {
        if self.now.map(|n| n.0) == to {
            return;
        }
        if let Some((cause, since)) = self.now {
            let ms = now.duration_since(since).as_millis() as u64;
            if ms > 0 {
                *self.spent.entry(cause).or_default() += ms;
            }
        }
        self.now = to.map(|cause| (cause, now));
    }
}

/// How a job ended.
struct Ending {
    state: State,
    outcome: Option<Outcome>,
    reason: Option<String>,
}

impl Ending {
    /// `outcome` is what is known of a command that had started.
    fn cancelled(reason: &str, outcome: Option<Outcome>) -> Ending {
        Ending {
            state: State::Cancelled,
            outcome: Some(Outcome {
                code: exit::CANCELLED,
                ..outcome.unwrap_or_default()
            }),
            reason: Some(reason.into()),
        }
    }

    fn lost(reason: &str) -> Ending {
        Ending {
            state: State::Lost,
            outcome: None,
            reason: Some(reason.into()),
        }
    }
}

/// Nothing here can be left half done by a panic, so a poisoned lock is as good as any.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Unlike `eprintln`, survives that nobody listens any more.
fn warn(message: impl std::fmt::Display) {
    #[cfg(not(test))]
    let _ = std::io::Write::write_fmt(&mut std::io::stderr(), format_args!("dacq: {message}\n"));
    #[cfg(test)]
    eprintln!("dacq: {message}"); // which the test harness captures
}

/// Resolves with the reason once a job has to stop.
async fn stopped(stop: &mut watch::Receiver<Option<&'static str>>) -> &'static str {
    match stop.wait_for(Option::is_some).await.map(|why| *why) {
        Ok(Some(why)) => why,
        _ => pending().await,
    }
}

/// The part of a request that others may see: no environment, and no more of a command than people read.
fn shown(mut spec: JobSpec) -> JobSpec {
    spec.env.clear();
    let mut room = 1000;
    let mut argv = Vec::new();
    for mut arg in spec.argv {
        if arg.len() >= room {
            arg.truncate(arg.floor_char_boundary(room));
            arg.push('…');
            argv.push(arg);
            break;
        }
        room -= arg.len() + 1;
        argv.push(arg);
    }
    spec.argv = argv;
    spec
}

/// Keeps as many jobs as fit in `room` bytes of a message.
fn fit(jobs: &mut Vec<Job>, mut room: usize) {
    jobs.retain(|j| {
        let len = serde_json::to_vec(j).map_or(usize::MAX, |v| v.len());
        let fits = len <= room;
        room -= if fits { len } else { 0 };
        fits
    });
}

/// Common tools on PATH, by name.
fn tools(extra: &[String]) -> Vec<String> {
    const KNOWN: [&str; 20] = [
        "bun", "cargo", "clang", "cmake", "deno", "docker", "dotnet", "gcc", "git", "go", "gradle",
        "java", "make", "mvn", "node", "npm", "pnpm", "python3", "uv", "yarn",
    ];
    let path = std::env::var_os("PATH").unwrap_or_default();
    let dirs: Vec<_> = std::env::split_paths(&path).collect();
    let ends: &[&str] = if cfg!(windows) {
        &[".exe", ".cmd"]
    } else {
        &[""]
    };
    let found = |name: &&str| {
        let mut files = ends.iter().map(|e| format!("{name}{e}"));
        files.any(|f| dirs.iter().any(|d| d.join(&f).is_file()))
    };
    let mut tools: Vec<_> = KNOWN.into_iter().filter(found).map(String::from).collect();
    tools.extend(extra.iter().cloned());
    tools.sort();
    tools.dedup();
    tools
}

fn unknown(id: &str) -> anyhow::Error {
    anyhow::anyhow!("there is no job {id:?}; `dacq status` lists them")
}

impl Daemon {
    pub fn new(config: Config, paths: Paths) -> Result<Arc<Daemon>> {
        Ok(Daemon::on(Box::<machine::Real>::default(), config, paths))
    }

    fn on(machine: Box<dyn Machine>, config: Config, paths: Paths) -> Arc<Daemon> {
        Arc::new_cyclic(|me| Daemon {
            me: me.clone(),
            machine,
            store: Store::new(&paths.state),
            queue: Mutex::new(Line {
                sched: Scheduler::new(config.queue.clone()),
                live: HashMap::new(),
                away: Vec::new(),
                finished: VecDeque::new(),
                learned: Learned::default(),
                metrics: Metrics::default(),
                sampled: None,
                steady: false,
                logged: None,
                tools: Vec::new(),
                snapshots: 0,
            }),
            config,
            paths,
            router: Mutex::new(None),
            open: watch::Sender::new(false),
            changes: watch::Sender::new(0),
            wake: Notify::new(),
            saved: Mutex::new(0),
            saving: watch::Sender::new(0),
            disk_failed: AtomicBool::new(false),
        })
    }

    /// Resolves once `run` listens and knows which jobs of an earlier daemon still run. Nothing can be
    /// submitted before.
    pub async fn ready(&self) {
        let _ = self.open.subscribe().wait_for(|o| *o).await;
    }

    /// Until this is called, offloaded jobs are sent back to run locally.
    pub fn set_router(&self, router: Arc<dyn Router>) {
        *lock(&self.router) = Some(router);
    }

    /// Serves until `stop` resolves, then ends the jobs it runs itself. Clients' jobs go on.
    pub async fn run(&self, stop: impl Future<Output = ()>) -> Result<()> {
        let at = ipc::endpoint(&self.paths);
        // First of all: clients that wait redial for a few seconds only.
        let mut listener = match Listener::bind(&self.paths).await {
            Err(e) if e.kind() == ErrorKind::AddrInUse => {
                bail!("a daemon is already running at {at}")
            }
            l => l.with_context(|| format!("cannot listen at {at}"))?,
        };
        warn(format_args!("listening at {at}"));
        select! {
            () = stop => {}
            () = self.accept(&mut listener) => {}
            () = self.drive() => {}
        }
        // Until the end, so that no other daemon takes over before our jobs are gone.
        select! {
            () = self.shut_down() => {}
            () = async { loop { drop(next(&mut listener).await) } } => {}
        }
        Ok(())
    }

    async fn accept(&self, listener: &mut Listener) {
        // Dropped with this future, which closes every connection.
        let mut clients = JoinSet::new();
        loop {
            select! {
                stream = next(listener) => {
                    if let Some(me) = self.me.upgrade() {
                        clients.spawn(async move { me.serve(stream).await });
                    }
                }
                Some(_) = clients.join_next() => {}
            }
        }
    }

    /// Takes stock, then looks at the queue whenever time alone may let a job start.
    async fn drive(&self) {
        self.resume().await;
        loop {
            let quiet = self.quiet_for(Instant::now());
            select! {
                () = self.wake.notified() => {}
                () = async { match quiet {
                    Some(d) => sleep(d).await,
                    None => pending().await,
                } } => self.poll(),
            }
        }
    }

    /// How long there is nothing to do unless something happens. None means for ever.
    fn quiet_for(&self, now: Instant) -> Option<Duration> {
        let line = lock(&self.queue);
        let log = line.logged.filter(|_| !line.live.is_empty());
        let log = log.map(|t| (t + LOG_EVERY).saturating_duration_since(now));
        line.sched
            .quiet_for(now.into_std())
            .into_iter()
            .chain(log)
            .min()
    }

    /// Reads what an earlier daemon left behind. Its jobs that still run count from here on.
    async fn resume(&self) {
        let store = self.store.clone();
        let read = spawn_blocking(move || {
            if let Err(e) = store.create() {
                warn(format_args!("cannot use the state directory: {e}"));
            }
            let read = |what, records: std::io::Result<Vec<Record>>| {
                records.unwrap_or_else(|e| {
                    warn(format_args!("cannot read {what}: {e}"));
                    Vec::new()
                })
            };
            let finished = read("the history", store.finished());
            let unfinished = read("which jobs still run", store.unfinished());
            let pause = store.pause().unwrap_or_else(|e| {
                warn(format_args!(
                    "cannot read whether this machine is paused: {e}"
                ));
                None
            });
            (finished, unfinished, pause)
        });
        let (finished, unfinished, pause) = read.await.unwrap_or_default();

        let mut line = lock(&self.queue);
        finished.iter().for_each(|r| line.learned.add(r));
        let known = finished.len().saturating_sub(FINISHED);
        line.finished = finished.into_iter().skip(known).map(|r| r.job).collect();
        for record in unfinished {
            if !line.finished.iter().any(|j| j.id == record.job.id) {
                self.take_over(&mut line, record);
            }
        }
        if let Some(p) = pause {
            let left = Duration::from_millis(p.until_ms.saturating_sub(now_ms()));
            line.sched.pause(Paused {
                until: Instant::now().into_std() + left.min(PAUSE_MAX),
                reason: p.reason,
                except_lock: p.except_lock,
            });
        }
        self.save(&mut line, None);
        drop(line);
        self.open.send_replace(true);
        self.poll();

        // Nobody waits for this.
        let Some(me) = self.me.upgrade() else { return };
        spawn_blocking(move || {
            let tools = tools(&me.config.node.tools);
            lock(&me.queue).tools = tools;
            me.prune_logs();
        });
    }

    /// Deletes old output. Blocks.
    fn prune_logs(&self) {
        let live: Vec<_> = lock(&self.queue).live.keys().cloned().collect();
        if let Err(e) = self.store.prune_logs(&live) {
            warn(format_args!("cannot delete old output: {e}"));
        }
    }

    fn take_over(&self, line: &mut Line, record: Record) {
        let Record {
            key,
            ours,
            granted_ms,
            waited,
            job,
        } = record;
        let (id, tree) = (job.id.clone(), job.tree);
        line.sched.adopt(Instant::now().into_std(), item(&job));
        let stop = watch::Sender::new(None);
        let stopping = stop.subscribe();
        let live = Live {
            key,
            ours,
            ticket: Vec::new(),
            since: Some(Instant::now()),
            granted_ms,
            waited: Waited {
                now: None,
                spent: waited,
            },
            job: watch::Sender::new(job),
            stop,
            log: None,
        };
        line.live.insert(id.clone(), live);
        match (tree, self.me.upgrade()) {
            (Some(tree), Some(me)) if self.machine.alive(tree) => {
                // Nobody reads the output of our own jobs any more. Clients' jobs are fine.
                let grace = ours.then_some(ORPHAN_GRACE);
                tokio::spawn(async move { me.outlive(&id, tree, stopping, grace).await });
            }
            (Some(_), _) => self.end(line, &id, Ending::lost("it ended while no daemon ran")),
            (None, _) => self.end(
                line,
                &id,
                Ending::lost("the daemon stopped before it started"),
            ),
        }
    }

    /// Ends the jobs we run ourselves and leaves the others to the next daemon.
    async fn shut_down(&self) {
        self.open.send_replace(false);
        let why = "the daemon was stopped";
        let mut ending = Vec::new();
        {
            let mut line = lock(&self.queue);
            let ours = line.live.iter().filter(|(_, l)| l.ours);
            let ours: Vec<_> = ours.map(|(id, _)| id.clone()).collect();
            for id in ours {
                ending.extend(self.stop(&mut line, &id, why));
            }
        }
        let ended = async {
            for mut job in ending {
                let _ = job.wait_for(|j| j.state.is_final()).await;
            }
            self.save(&mut lock(&self.queue), None);
            let _ = self.saving.subscribe().wait_for(|n| *n == 0).await;
        };
        if tokio::time::timeout(SHUTDOWN_MAX, ended).await.is_err() {
            warn("some jobs would not end");
        }
        // It holds on to us as we do to it.
        lock(&self.router).take();
    }

    /// Puts a job at the end of the line.
    fn enqueue(&self, line: &mut Line, job: NewJob) -> Result<String> {
        let NewJob { spec, key, .. } = job;
        let limits = &self.config.queue;
        let light = spec.weight.is_none() && line.learned.is_light(&key);
        let class = spec
            .class
            .unwrap_or(if light { Class::Light } else { Class::Heavy });
        let default = match class {
            Class::Heavy => limits.heavy_mem.0,
            Class::Light => limits.light_mem.0,
        };
        let job_now = Job {
            budget: spec
                .mem
                .unwrap_or_else(|| line.learned.budget(&key, default)),
            origin: job.origin,
            ..Job::new(format!("{:08x}", getrandom::u32()?), class, shown(spec))
        };
        line.sched.add(item(&job_now));
        let id = job_now.id.clone();
        let live = Live {
            key,
            ours: job.log.is_some(),
            ticket: job.ticket,
            since: None,
            granted_ms: None,
            waited: Waited {
                now: Some((Cause::Other, Instant::now())),
                spent: BTreeMap::new(),
            },
            job: watch::Sender::new(job_now),
            stop: watch::Sender::new(None),
            log: job.log,
        };
        line.live.insert(id.clone(), live);
        Ok(id)
    }

    /// Starts what can start, and tells those who wait how they stand. Call it after every change.
    fn poll(&self) {
        let line = &mut *lock(&self.queue);
        let now = Instant::now();
        if *self.open.borrow() {
            if line.sched.paused(now.into_std()).is_none() && line.sched.unpause().is_some() {
                self.changes.send_modify(|n| *n += 1);
            }
            for id in line.sched.expired(now.into_std()) {
                let ending = Ending {
                    state: State::Expired,
                    outcome: None,
                    reason: Some("its command was not run again in time".into()),
                };
                self.end(line, &id, ending);
            }
            if line
                .live
                .values()
                .any(|l| l.job.borrow().state == State::Queued)
            {
                self.sample(line, now);
            }
            for id in line.sched.tick(now.into_std(), &line.metrics) {
                if let Some(live) = line.live.get_mut(&id) {
                    live.since = Some(now);
                    live.granted_ms = Some(now_ms());
                    live.waited.turn(None, now);
                    live.job.send_modify(|j| {
                        j.state = State::Running;
                        (j.position, j.reason) = (None, None);
                    });
                    self.changes.send_modify(|n| *n += 1);
                }
            }
            self.log_reading(line, now);
        }
        for (id, w) in line.sched.waiting() {
            if let Some(live) = line.live.get_mut(&id) {
                live.waited.turn(Some(w.cause), now);
                live.job.send_if_modified(|j| {
                    let old = (j.position, j.reason.as_ref());
                    let same = old == (Some(w.position), Some(&w.reason));
                    (j.position, j.reason) = (Some(w.position), Some(w.reason));
                    !same
                });
            }
        }
        self.wake.notify_one();
    }

    /// Reads the machine, and what our young jobs use of it at the same moment.
    fn sample(&self, line: &mut Line, now: Instant) {
        if line.sampled.is_some_and(|t| now - t < FRESH) {
            return;
        }
        for (id, live) in &line.live {
            let young = live.since.is_some_and(|t| now - t < GROWTH);
            let tree = live.job.borrow().tree;
            if let Some(tree) = tree.filter(|_| young)
                && let Some(rss) = self.machine.rss(tree)
            {
                line.sched.set_rss(id, rss);
            }
        }
        let steady = |t| now - t <= LOG_EVERY + RECENTLY;
        line.steady = line.sampled.is_some_and(steady);
        line.metrics = self.machine.sample();
        line.sampled = Some(now);
    }

    /// Writes down how busy the machine is, if there are jobs and it is time.
    fn log_reading(&self, line: &mut Line, now: Instant) {
        let due = line.logged.is_none_or(|t| now - t >= LOG_EVERY);
        if line.live.is_empty() || !due {
            return;
        }
        line.logged = Some(now);
        self.sample(line, now);
        if !line.steady {
            return;
        }
        let (heavy, light) = line.sched.used();
        let waiting = line.live.values();
        let waiting = waiting.filter(|l| l.job.borrow().state == State::Queued);
        self.log(Perf::Sample {
            at_ms: now_ms(),
            heavy,
            light,
            waiting: waiting.count() as u32,
            metrics: line.metrics,
        });
    }

    /// Adds to the performance log in the background. On a full disk it has gaps, which `save` warns of.
    fn log(&self, entry: Perf) {
        let Some(me) = self.me.upgrade() else { return };
        self.saving.send_modify(|n| *n += 1);
        spawn_blocking(move || {
            // One at a time, since a file that is too big gets replaced.
            let saved = lock(&me.saved);
            let _ = me.store.add_perf(&entry);
            drop(saved);
            me.saving.send_modify(|n| *n -= 1);
        });
    }

    fn started(&self, id: &str, tree: TreeRef) {
        let mut line = lock(&self.queue);
        if let Some(live) = line.live.get(id) {
            live.job.send_modify(|j| {
                j.tree = Some(tree);
                j.started_ms = Some(now_ms());
            });
            self.save(&mut line, None);
        }
    }

    /// Makes a job final and lets others start.
    fn finish(&self, id: &str, ending: Ending) {
        self.end(&mut lock(&self.queue), id, ending);
        self.poll();
    }

    fn end(&self, line: &mut Line, id: &str, ending: Ending) {
        let Some(mut live) = line.live.remove(id) else {
            return;
        };
        live.waited.turn(None, Instant::now());
        line.sched.remove(id);
        live.job.send_modify(|j| {
            j.state = ending.state;
            j.outcome = ending.outcome;
            j.position = None;
            j.reason = ending.reason;
            j.ended_ms = Some(now_ms());
        });
        let record = live.record();
        line.learned.add(&record);
        self.remember(line, record);
        self.changes.send_modify(|n| *n += 1);
    }

    fn remember(&self, line: &mut Line, record: Record) {
        line.finished.push_back(record.job.clone());
        if line.finished.len() > FINISHED {
            line.finished.pop_front();
        }
        self.save(line, Some(record));
    }

    /// Writes to disk in the background: a job that finished, and which ones have not.
    fn save(&self, line: &mut Line, finished: Option<Record>) {
        let unfinished: Vec<_> = line
            .live
            .values()
            .filter(|l| l.ours || l.job.borrow().tree.is_some())
            .map(Live::record)
            .collect();
        let pause = paused(line);
        line.snapshots += 1;
        let number = line.snapshots;
        let Some(me) = self.me.upgrade() else { return };
        self.saving.send_modify(|n| *n += 1);
        spawn_blocking(move || {
            let mut saved = lock(&me.saved);
            let added = finished.map_or(Ok(()), |r| me.store.add_finished(&r));
            // Threads may overtake each other; an old snapshot must not replace a newer one.
            let set = if number > *saved {
                *saved = number;
                let pause = me.store.set_pause(pause.as_ref());
                me.store.set_unfinished(&unfinished).and(pause)
            } else {
                Ok(())
            };
            match added.and(set) {
                Ok(()) => me.disk_failed.store(false, Ordering::Relaxed),
                Err(e) if !me.disk_failed.swap(true, Ordering::Relaxed) => {
                    warn(format_args!(
                        "cannot write to {}, so a restart will forget jobs: {e}",
                        me.paths.state.display()
                    ));
                }
                Err(_) => {}
            }
            drop(saved);
            me.saving.send_modify(|n| *n -= 1);
        });
    }

    /// Ends a job that waits, or asks a running one to stop. Returns the job to wait for, unless it is
    /// final already.
    fn stop(&self, line: &mut Line, id: &str, why: &'static str) -> Option<watch::Receiver<Job>> {
        let live = line.live.get(id)?;
        if live.job.borrow().state != State::Running {
            self.end(line, id, Ending::cancelled(why, None));
            return None;
        }
        live.stop.send_if_modified(|w| {
            let first = w.is_none();
            w.get_or_insert(why);
            first
        });
        Some(live.job.subscribe())
    }

    /// Starts no jobs for a while.
    fn pause(&self, length: Duration, reason: &str, except_lock: Option<String>) -> Result<Pause> {
        let plain = |c: char| if c.is_control() { ' ' } else { c };
        let reason: String = reason.trim().chars().take(200).map(plain).collect();
        ensure!(!reason.is_empty(), "say why; others see it while they wait");
        ensure!(
            !length.is_zero() && length <= PAUSE_MAX,
            "a pause lasts at most {}h",
            PAUSE_MAX.as_secs() / 3600
        );
        let mut line = lock(&self.queue);
        if let Some(p) = paused(&line)
            && (&p.reason, &p.except_lock) != (&reason, &except_lock)
        {
            bail!(
                "somebody else has paused this machine: {}; `dacq status` shows for how long",
                p.reason
            );
        }
        line.sched.pause(Paused {
            until: Instant::now().into_std() + length,
            reason,
            except_lock,
        });
        let pause = paused(&line).context("it is over already");
        self.pause_changed(line);
        pause
    }

    fn unpause(&self) -> Option<Pause> {
        let mut line = lock(&self.queue);
        let was = paused(&line);
        line.sched.unpause();
        self.pause_changed(line);
        was
    }

    fn pause_changed(&self, mut line: MutexGuard<Line>) {
        self.save(&mut line, None);
        drop(line);
        self.changes.send_modify(|n| *n += 1);
        self.poll();
    }

    /// Every job, newest first.
    fn jobs(&self) -> Vec<Job> {
        let line = lock(&self.queue);
        let live = line.live.values().map(|l| l.job.borrow().clone());
        let mut jobs: Vec<_> = live.chain(line.finished.iter().cloned()).collect();
        jobs.sort_by_key(|j| std::cmp::Reverse(j.created_ms));
        fit(&mut jobs, wire::MAX_JSON / 2);
        jobs
    }

    /// Jobs that end when this daemon stops, oldest first. The others have a client that carries on.
    fn tied(&self) -> Vec<Job> {
        let line = lock(&self.queue);
        let ours = line.live.values().filter(|l| l.ours);
        let ours = ours.map(|l| l.job.borrow().clone());
        let away = line.away.iter().filter_map(Weak::upgrade);
        let mut jobs: Vec<_> = ours.chain(away.map(|j| lock(&j).clone())).collect();
        jobs.sort_by_key(|j| j.created_ms);
        fit(&mut jobs, wire::MAX_JSON / 2);
        jobs
    }
}

fn paused(line: &Line) -> Option<Pause> {
    let now = Instant::now().into_std();
    line.sched.paused(now).map(|p| Pause {
        until_ms: now_ms() + p.until.duration_since(now).as_millis() as u64,
        reason: p.reason.clone(),
        except_lock: p.except_lock.clone(),
    })
}

/// What makes a new place in line.
struct NewJob {
    spec: JobSpec,
    key: String,
    origin: Option<String>,
    ticket: Vec<u8>,
    /// Only for jobs that the daemon runs.
    log: Option<watch::Receiver<End>>,
}

fn item(job: &Job) -> Item {
    Item {
        id: job.id.clone(),
        class: job.class,
        weight: job.spec.weight.unwrap_or(1),
        budget: job.budget,
        lock_key: job.spec.lock_key.clone(),
    }
}

/// The next client. A failure, such as too many open files, passes when clients leave.
async fn next(listener: &mut Listener) -> ipc::Stream {
    loop {
        match listener.accept().await {
            Ok(stream) => return stream,
            Err(e) => warn(format_args!("cannot accept a client: {e}")),
        }
        sleep(Duration::from_secs(1)).await;
    }
}

impl Queue for Daemon {
    fn submit(
        &self,
        spec: JobSpec,
        origin: Option<String>,
        prepare: Option<Prepare>,
    ) -> Result<Job> {
        // The directory is not known before `prepare` has run, and the same command in another
        // repository says nothing about this one.
        let key = match &prepare {
            Some(_) => String::new(),
            None => Project::plain(&spec.dir).key(&spec.argv),
        };
        self.take_job(spec, key, origin, prepare)
    }

    fn job(&self, id: &str) -> Option<Job> {
        let line = lock(&self.queue);
        let live = line.live.get(id).map(|l| l.job.borrow().clone());
        live.or_else(|| line.finished.iter().find(|j| j.id == id).cloned())
    }

    fn wait<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Job>> {
        Box::pin(async move {
            let live = lock(&self.queue).live.get(id).map(|l| l.job.subscribe());
            match live {
                Some(mut job) => Ok(job.wait_for(|j| j.state.is_final()).await?.clone()),
                None => self.job(id).ok_or_else(|| unknown(id)),
            }
        })
    }

    fn logs(&self, id: &str, follow: bool) -> Result<mpsc::Receiver<Output>> {
        if self.job(id).is_none() {
            return Err(unknown(id));
        }
        let me = self.me.upgrade().context("the daemon is gone")?;
        let (tx, rx) = mpsc::channel(4);
        let id = id.to_owned();
        tokio::spawn(async move {
            if let Ok((reader, end)) = me.open_log(&id, None).await {
                let _ = serve::read_log(reader, end, follow, tx).await;
            }
        });
        Ok(rx)
    }

    fn cancel(&self, id: &str) -> Result<()> {
        if self.job(id).is_none() {
            return Err(unknown(id));
        }
        self.stop(&mut lock(&self.queue), id, "cancelled");
        self.poll();
        Ok(())
    }

    fn status(&self) -> NodeStatus {
        let line = &mut *lock(&self.queue);
        self.sample(line, Instant::now());
        let (heavy_used, light_used) = line.sched.used();
        let mut jobs: Vec<_> = line.live.values().map(|l| l.job.borrow().clone()).collect();
        jobs.sort_by_key(|j| (j.state != State::Running, j.position, j.created_ms));
        // Several of these have to fit in one message about the fleet.
        fit(&mut jobs, wire::MAX_JSON / 8);
        NodeStatus {
            name: self.config.node.name.clone(),
            version: VERSION.into(),
            os: std::env::consts::OS.into(),
            arch: std::env::consts::ARCH.into(),
            tools: line.tools.clone(),
            accept_remote: self.config.fleet.accept_remote,
            addr: None,
            heavy_slots: self.config.queue.heavy_slots,
            light_slots: self.config.queue.light_slots,
            heavy_used,
            light_used,
            metrics: line.metrics,
            jobs,
            warm_repos: Vec::new(),
            paused: paused(line),
        }
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
}
