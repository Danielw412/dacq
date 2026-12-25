//! A local queue and machines for the tests.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use tokio::{
    sync::{Semaphore, mpsc, watch},
    task::{AbortHandle, JoinHandle},
    time::{sleep, timeout},
};

use crate::{
    BoxFuture,
    config::{Config, Paths},
    daemon::{Output, Prepare, Queue, Relay, Routed, Router},
    hub::{Hub, Token, join},
    proto::*,
};

pub fn status(name: &str) -> NodeStatus {
    NodeStatus {
        name: name.into(),
        version: "0".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        tools: Vec::new(),
        accept_remote: false,
        addr: None,
        heavy_slots: 1,
        light_slots: 1,
        heavy_used: 0,
        light_used: 0,
        metrics: Metrics {
            cpus: 4,
            cpu_idle: Some(90.0),
            mem_total: Some(16 << 30),
            mem_available: Some(8 << 30),
            ..Metrics::default()
        },
        jobs: Vec::new(),
        warm_repos: Vec::new(),
        paused: None,
    }
}

pub fn queued_job(class: Class) -> Job {
    Job {
        id: "q".into(),
        spec: JobSpec::default(),
        state: State::Queued,
        class,
        budget: 0,
        position: Some(1),
        reason: Some("waiting for a slot".into()),
        origin: None,
        node: None,
        tree: None,
        created_ms: 0,
        started_ms: None,
        ended_ms: None,
        outcome: None,
    }
}

/// Runs pretended commands in slots. See `command` for what it knows.
pub struct FakeQueue {
    me: Weak<FakeQueue>,
    name: String,
    slots: u32,
    room: Semaphore,
    jobs: Mutex<HashMap<String, Entry>>,
    changes: watch::Sender<u64>,
    /// Pretend that people here use every slot.
    pub busy: AtomicBool,
    /// Commands that really started.
    pub starts: AtomicUsize,
    /// Bytes of output that somebody took.
    pub read: Arc<AtomicU64>,
}

struct Entry {
    job: Job,
    log: Vec<Output>,
    task: Option<AbortHandle>,
}

impl FakeQueue {
    pub fn new(name: &str, slots: u32) -> Arc<FakeQueue> {
        Arc::new_cyclic(|me| FakeQueue {
            me: me.clone(),
            name: name.into(),
            slots,
            room: Semaphore::new(slots as usize),
            jobs: Mutex::default(),
            changes: watch::channel(0).0,
            busy: AtomicBool::new(false),
            starts: AtomicUsize::new(0),
            read: Arc::default(),
        })
    }

    pub fn starts(&self) -> usize {
        self.starts.load(SeqCst)
    }

    pub fn set_busy(&self, busy: bool) {
        self.busy.store(busy, SeqCst);
        self.changes.send_modify(|n| *n += 1);
    }

    /// Takes a slot without the status showing it, as if a local job had just been faster.
    pub fn take_slot(&self) {
        self.room.try_acquire().unwrap().forget();
    }

    pub fn jobs(&self) -> Vec<Job> {
        let jobs = self.jobs.lock().unwrap();
        jobs.values().map(|e| e.job.clone()).collect()
    }

    fn change(&self, id: &str, f: impl FnOnce(&mut Entry)) {
        f(self.jobs.lock().unwrap().get_mut(id).unwrap());
        self.changes.send_modify(|n| *n += 1);
    }

    async fn execute(self: Arc<Self>, id: String, spec: JobSpec, prepare: Option<Prepare>) {
        let _slot = self.room.acquire().await.unwrap();
        self.change(&id, |e| e.job.state = State::Running);
        let (log, mut lines) = mpsc::channel(4);
        let work = async {
            let prepared = prepare.expect("remote jobs are prepared")(log.clone()).await?;
            self.starts.fetch_add(1, SeqCst);
            let code = command(&spec, &prepared.dir, &log).await;
            drop((log, prepared.guard));
            anyhow::Ok(code)
        };
        let collect = async {
            while let Some(line) = lines.recv().await {
                self.change(&id, |e| e.log.push(line));
            }
        };
        let (code, ()) = tokio::join!(work, collect);
        self.change(&id, |e| {
            e.job.outcome = code.as_ref().ok().map(|c| Outcome {
                code: *c,
                peak_rss: 7,
                cpu_ms: 9,
            });
            e.job.state = match code {
                Ok(_) => State::Exited,
                Err(_) => State::Lost,
            };
        });
    }
}

async fn command(spec: &JobSpec, dir: &Path, log: &mpsc::Sender<Output>) -> i32 {
    let out = async |b: Vec<u8>| drop(log.send(Output::Stdout(b)).await);
    let err = async |b: Vec<u8>| drop(log.send(Output::Stderr(b)).await);
    let arg = |n: usize| spec.argv.get(n).cloned().unwrap_or_default();
    match arg(0).as_str() {
        // Shows files, then writes one.
        "build" => {
            for name in &spec.argv[1..] {
                let text = std::fs::read_to_string(dir.join(name)).unwrap_or("gone".into());
                out(format!("{name}: {text}\n").into()).await;
            }
            out(format!("in {}\n", dir.display()).into()).await;
            std::fs::create_dir_all(dir.join("dist")).unwrap();
            std::fs::write(dir.join("dist/app"), "built there").unwrap();
        }
        "exit" => return arg(1).parse().unwrap(),
        "pwd" => out(format!("in {}\n", dir.display()).into()).await,
        "ls" => {
            let n = std::fs::read_dir(dir).unwrap().count();
            out(format!("{n} files").into()).await;
        }
        "env" => {
            for (k, v) in &spec.env {
                out(format!("{k}={v}\n").into()).await;
            }
        }
        "mixed" => {
            for (stderr, bytes) in mixed() {
                match stderr {
                    true => err(bytes).await,
                    false => out(bytes).await,
                }
            }
        }
        "flood" => {
            for _ in 0..FLOOD / (64 << 10) {
                out(vec![b'x'; 64 << 10]).await;
            }
        }
        // Runs until a file exists.
        "until" => {
            out(b"started\n".to_vec()).await;
            while !Path::new(&arg(1)).exists() {
                sleep(Duration::from_millis(5)).await;
            }
        }
        other => panic!("no such pretended command: {other}"),
    }
    0
}

/// Ends a test that hangs. Nothing takes this long, not even with git and a virus scanner on a busy laptop.
pub const PATIENCE: Duration = Duration::from_secs(120);

pub const FLOOD: usize = 32 << 20;

/// Binary pieces of many sizes, on two streams.
pub fn mixed() -> Vec<(bool, Vec<u8>)> {
    let sizes = [1, 5, 70_000, 65_536, 3, 200_000, 65_537, 1, 1, 4096];
    let piece = |(i, n): (usize, &usize)| {
        let mut bytes: Vec<u8> = (0..*n).map(|b| (b * 31 + i) as u8).collect();
        *bytes.last_mut().unwrap() = 0xff; // never the start of a path, which may be held back
        (i % 3 == 1, bytes)
    };
    sizes.iter().enumerate().map(piece).collect()
}

impl Queue for FakeQueue {
    fn submit(
        &self,
        spec: JobSpec,
        origin: Option<String>,
        prepare: Option<Prepare>,
    ) -> Result<Job> {
        let me = self.me.upgrade().unwrap();
        let mut jobs = self.jobs.lock().unwrap();
        let id = format!("{}-{}", self.name, jobs.len() + 1);
        let job = Job {
            id: id.clone(),
            spec: spec.clone(),
            origin,
            ..queued_job(spec.class.unwrap_or(Class::Heavy))
        };
        let task = tokio::spawn(me.execute(id.clone(), spec, prepare));
        let entry = Entry {
            job: job.clone(),
            log: Vec::new(),
            task: Some(task.abort_handle()),
        };
        jobs.insert(id, entry);
        Ok(job)
    }

    fn job(&self, id: &str) -> Option<Job> {
        self.jobs.lock().unwrap().get(id).map(|e| e.job.clone())
    }

    fn wait<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Job>> {
        Box::pin(async move {
            let mut changes = self.changes();
            loop {
                let job = self.job(id).context("no such job")?;
                if job.state.is_final() {
                    return Ok(job);
                }
                changes.changed().await?;
            }
        })
    }

    fn logs(&self, id: &str, _follow: bool) -> Result<mpsc::Receiver<Output>> {
        let (tx, rx) = mpsc::channel(1);
        let (me, id, read) = (self.me.clone(), id.to_owned(), self.read.clone());
        let mut changes = self.changes();
        tokio::spawn(async move {
            let mut next = 0;
            loop {
                let Some(queue) = me.upgrade() else { return };
                let (line, end) = {
                    let jobs = queue.jobs.lock().unwrap();
                    let e = &jobs[&id];
                    (e.log.get(next).cloned(), e.job.state.is_final())
                };
                drop(queue);
                match line {
                    Some(line) => {
                        let (Output::Stdout(b) | Output::Stderr(b)) = &line;
                        let n = b.len() as u64;
                        if tx.send(line).await.is_err() {
                            return;
                        }
                        read.fetch_add(n, SeqCst);
                        next += 1;
                    }
                    None if end => return,
                    None => drop(changes.changed().await),
                }
            }
        });
        Ok(rx)
    }

    fn cancel(&self, id: &str) -> Result<()> {
        self.change(id, |e| {
            if let Some(task) = e.task.take() {
                task.abort();
            }
            if !e.job.state.is_final() {
                e.job.state = State::Cancelled;
                e.job.outcome = Some(Outcome {
                    code: exit::CANCELLED,
                    ..Outcome::default()
                });
            }
        });
        Ok(())
    }

    fn status(&self) -> NodeStatus {
        let jobs = self.jobs();
        let running = jobs.iter().filter(|j| j.state == State::Running).count() as u32;
        NodeStatus {
            heavy_slots: self.slots,
            heavy_used: match self.busy.load(SeqCst) {
                true => self.slots,
                false => running,
            },
            jobs: jobs.into_iter().filter(|j| !j.state.is_final()).collect(),
            ..status(&self.name)
        }
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
}

/// A fleet on loopback, with everything in this process.
pub struct World {
    pub dir: tempfile::TempDir,
    pub token: Token,
    pub hub: String,
    pub hub_task: JoinHandle<()>,
}

pub struct Machine {
    pub queue: Arc<FakeQueue>,
    pub router: Arc<dyn Router>,
    /// A directory in a repository.
    pub repo: PathBuf,
}

impl World {
    pub async fn new() -> World {
        let dir = tempfile::tempdir().unwrap();
        let token = Token::generate().unwrap();
        token.store(&Paths::under(dir.path())).unwrap();
        let mut world = World {
            dir,
            token,
            hub: "127.0.0.1:0".into(),
            hub_task: tokio::spawn(async {}),
        };
        world.start_hub().await;
        world
    }

    fn config(&self, name: &str) -> Config {
        let mut c = Config::default();
        c.node.name = name.into();
        c.fleet.hub = Some(self.hub.clone());
        c.fleet.hub_port = self.hub.rsplit_once(':').unwrap().1.parse().unwrap();
        c.fleet.port = 0;
        c
    }

    /// On the same port as before.
    pub async fn start_hub(&mut self) {
        let paths = Paths::under(self.dir.path());
        let hub = Hub::bind(&self.config("hub"), &paths).await.unwrap();
        self.hub = hub.addr().unwrap().to_string();
        self.hub_task = tokio::spawn(hub.run());
    }

    pub async fn stop_hub(&mut self) {
        self.hub_task.abort();
        let _ = (&mut self.hub_task).await;
    }

    pub async fn machine(&self, name: &str, slots: u32) -> Machine {
        self.machine_with(name, slots, |_| {}).await
    }

    /// A worker, which the hub knows already.
    pub async fn machine_with(
        &self,
        name: &str,
        slots: u32,
        change: impl FnOnce(&mut Config),
    ) -> Machine {
        let mut config = self.config(name);
        config.fleet.accept_remote = true;
        change(&mut config);
        let home = self.dir.path().join(name);
        let paths = Paths::under(&home);
        self.token.store(&paths).unwrap();
        let queue = FakeQueue::new(name, slots);
        let router = join(&config, &paths, queue.clone()).await.unwrap();
        let repo = home.join("repo").join("sub"); // printed, so with this system's separators
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(home.join("repo/.git")).unwrap();
        std::fs::write(home.join("repo/.git/HEAD"), "").unwrap();
        std::fs::write(home.join("repo/input"), "").unwrap();
        let machine = Machine {
            queue,
            router,
            repo,
        };
        until("the node is online", async || {
            let fleet = machine.router.fleet().await;
            let up = |n: &NodeState| n.online && n.node.name == name && n.node.addr.is_some();
            fleet.is_ok_and(|f| f.nodes.iter().any(up))
        })
        .await;
        machine
    }
}

impl Machine {
    /// A script for the fake checkout; see `workspace::Cache::checkout`.
    pub fn input(&self, text: &str) {
        std::fs::write(self.repo.join("../input"), text).unwrap();
    }

    pub fn spec(&self, argv: &[&str]) -> JobSpec {
        JobSpec {
            argv: argv.iter().map(|a| a.to_string()).collect(),
            dir: self.repo.to_str().unwrap().into(),
            ..JobSpec::default()
        }
    }

    pub async fn run(&self, spec: JobSpec) -> Ran {
        self.run_for(spec, None).await
    }

    pub async fn run_for(&self, spec: JobSpec, max_wait: Option<Duration>) -> Ran {
        let (relay, mut rx) = mpsc::channel(1);
        let mut ran = Ran::default();
        let take = async {
            while let Some(r) = rx.recv().await {
                match r {
                    Relay::Event(e) => ran.events.push(e),
                    Relay::Output(o) => ran.output.push(o),
                }
            }
        };
        let work = timeout(PATIENCE, self.router.run(spec, max_wait, relay));
        let (end, ()) = tokio::join!(work, take);
        match end.expect("the job ends").unwrap() {
            Routed::Done(job) => ran.job = Some(*job),
            Routed::Local(why) => ran.local = Some(why),
        }
        ran
    }
}

#[derive(Default, Debug)]
pub struct Ran {
    pub events: Vec<Event>,
    pub output: Vec<Output>,
    pub job: Option<Job>,
    pub local: Option<String>,
}

impl Ran {
    pub fn code(&self) -> Option<i32> {
        self.job.as_ref()?.outcome.map(|o| o.code)
    }

    pub fn local(&self) -> &str {
        self.local
            .as_deref()
            .unwrap_or_else(|| panic!("not local: {self:?}"))
    }

    pub fn stdout(&self) -> String {
        self.text(|o| matches!(o, Output::Stdout(_)))
    }

    pub fn stderr(&self) -> String {
        self.text(|o| matches!(o, Output::Stderr(_)))
    }

    fn text(&self, which: impl Fn(&Output) -> bool) -> String {
        let chosen = self.output.iter().filter(|o| which(o));
        let bytes: Vec<u8> = chosen
            .flat_map(|(Output::Stdout(b) | Output::Stderr(b))| b.clone())
            .collect();
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

pub async fn until(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let wait = async {
        while !check().await {
            sleep(Duration::from_millis(5)).await;
        }
    };
    let done = timeout(PATIENCE, wait).await;
    done.unwrap_or_else(|_| panic!("waited too long until {what}"));
}
