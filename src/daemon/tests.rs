//! The daemon with a fake machine and a clock that jumps ahead whenever nobody has anything to do.
//! tests/daemon.rs runs the real thing.

use std::{collections::BTreeSet, io, sync::atomic::AtomicU32, time::Duration};

use tokio::{
    io::{AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf, duplex, split},
    task::JoinHandle,
    time::timeout,
};

use super::{machine::Child, *};
use crate::{
    proc,
    proto::{Reply, Report, Request},
    wire::{Kind, Reader, Writer},
};

const GB: u64 = 1 << 30;

#[derive(Default)]
struct World {
    metrics: Metrics,
    samples: u32,
    trees: HashMap<u32, Tree>,
    started: Vec<Command>,
    kills: Vec<u32>,
}

/// What we were asked to start.
struct Command {
    dir: PathBuf,
    env: Vec<(String, String)>,
    clear_env: bool,
}

#[derive(Clone, Copy)]
struct Tree {
    alive: bool,
    /// How many kills it survives.
    stubborn: u32,
    rss: Option<u64>,
}

#[derive(Clone, Default)]
struct Fake(Arc<Mutex<World>>);

static PID: AtomicU32 = AtomicU32::new(1);

impl Fake {
    fn tree(&self) -> TreeRef {
        let pid = PID.fetch_add(1, Ordering::Relaxed);
        let tree = Tree {
            alive: true,
            stubborn: 0,
            rss: Some(0),
        };
        lock(&self.0).trees.insert(pid, tree);
        TreeRef { pid, start: 7 }
    }

    fn change(&self, tree: TreeRef, f: impl FnOnce(&mut Tree)) {
        f(lock(&self.0).trees.get_mut(&tree.pid).unwrap());
    }

    fn dies(&self, tree: TreeRef) {
        self.change(tree, |t| t.alive = false);
    }
}

impl Machine for Fake {
    fn sample(&self) -> Metrics {
        let mut w = lock(&self.0);
        w.samples += 1;
        w.metrics
    }

    /// Understands `missing`, and words that it does in turn: `out:x`, `err:x`, `sleep:secs`, `code:n`
    /// and `leak`, which leaves its pipe open.
    fn start(&self, spec: proc::Spec, stop: BoxFuture<'static, ()>) -> io::Result<Child> {
        let words: Vec<_> = spec
            .argv
            .iter()
            .map(|a| a.to_str().unwrap().to_owned())
            .collect();
        if words[0] == "missing" {
            return Err(io::ErrorKind::NotFound.into());
        }
        let text = |s: &std::ffi::OsString| s.to_str().unwrap().to_owned();
        let env = spec.env.iter().map(|(k, v)| (text(k), text(v))).collect();
        lock(&self.0).started.push(Command {
            dir: spec.dir,
            env,
            clear_env: spec.clear_env,
        });
        let tree = self.tree();
        let (mut out, stdout) = duplex(1 << 16);
        let (mut err, stderr) = duplex(1 << 16);
        let machine = self.clone();
        let work = async move {
            let mut code = 0;
            for word in words {
                match word.split_once(':') {
                    Some(("out", s)) => out.write_all(s.as_bytes()).await.unwrap(),
                    Some(("err", s)) => err.write_all(s.as_bytes()).await.unwrap(),
                    Some(("sleep", s)) => sleep(Duration::from_secs(s.parse().unwrap())).await,
                    Some(("code", s)) => code = s.parse().unwrap(),
                    _ if word == "leak" => {
                        let (_out, _err) = (out, err);
                        tokio::spawn(async {
                            pending::<()>().await;
                            drop((_out, _err))
                        });
                        break;
                    }
                    _ => {}
                }
            }
            code
        };
        let end = async move {
            let code = select! {
                code = work => code,
                () = stop => { sleep(Duration::from_secs(1)).await; 143 }
            };
            machine.dies(tree);
            Ok(Outcome {
                code,
                peak_rss: GB / 10,
                cpu_ms: 5,
            })
        };
        Ok(Child {
            tree,
            stdout: Some(Box::new(stdout)),
            stderr: Some(Box::new(stderr)),
            end: Box::pin(end),
        })
    }

    fn alive(&self, tree: TreeRef) -> bool {
        lock(&self.0).trees.get(&tree.pid).is_some_and(|t| t.alive)
    }

    fn rss(&self, tree: TreeRef) -> Option<u64> {
        lock(&self.0).trees.get(&tree.pid)?.rss
    }

    fn kill(&self, tree: TreeRef) -> BoxFuture<'static, io::Result<()>> {
        let mut w = lock(&self.0);
        w.kills.push(tree.pid);
        let t = w.trees.get_mut(&tree.pid).unwrap();
        let survives = t.stubborn > 0;
        t.stubborn = t.stubborn.saturating_sub(1);
        t.alive = survives;
        Box::pin(async move {
            if survives {
                Err(io::ErrorKind::PermissionDenied.into())
            } else {
                Ok(())
            }
        })
    }
}

/// A directory that goes away for good. A daemon may still be writing to it when its test ends.
struct Home(tempfile::TempDir);

impl Home {
    fn new() -> Home {
        Home(tempfile::tempdir().unwrap())
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        for _ in 0..100 {
            let _ = std::fs::remove_dir_all(self.0.path());
            std::thread::sleep(Duration::from_millis(1));
            if !self.0.path().exists() {
                break;
            }
        }
    }
}

struct Bench {
    daemon: Arc<Daemon>,
    machine: Fake,
    dir: Home,
    drive: JoinHandle<()>,
}

/// One heavy slot, unless a test says otherwise.
fn bench() -> Bench {
    slots(1)
}

fn slots(heavy_slots: u32) -> Bench {
    let machine = Fake::default();
    lock(&machine.0).metrics.mem_available = Some(100 * GB);
    start(heavy_slots, machine, Home::new())
}

fn start(heavy_slots: u32, machine: Fake, dir: Home) -> Bench {
    let config = Config {
        queue: crate::config::Queue {
            heavy_slots,
            light_slots: 2,
            settle: Duration::ZERO,
            ..Default::default()
        },
        ..Default::default()
    };
    let paths = Paths::under(dir.0.path());
    let daemon = Daemon::on(Box::new(machine.clone()), config, paths);
    let me = daemon.clone();
    let drive = tokio::spawn(async move { me.drive().await });
    Bench {
        daemon,
        machine,
        dir,
        drive,
    }
}

impl Bench {
    /// Another daemon takes over the state. The clients of this one must be gone.
    async fn restart(self) -> Bench {
        self.drive.abort();
        let mut saving = self.daemon.saving.subscribe();
        saving.wait_for(|n| *n == 0).await.unwrap();
        start(self.daemon.config.queue.heavy_slots, self.machine, self.dir)
    }

    /// A connection whose two ends hold `size` bytes.
    fn dial_with(&self, size: usize) -> Peer {
        let (ours, theirs) = duplex(size);
        let serving = tokio::spawn(self.daemon.clone().serve(theirs));
        let (r, w) = split(ours);
        Peer {
            r: Reader::new(r),
            w: Writer::new(w),
            serving,
        }
    }

    async fn ask(&self, request: Request) -> Peer {
        let mut p = self.dial_with(1 << 16);
        p.w.message(&request).await.unwrap();
        p
    }

    async fn lease(&self, spec: JobSpec) -> Peer {
        self.lease_for(spec, None).await
    }

    async fn lease_for(&self, spec: JobSpec, max_wait_ms: Option<u64>) -> Peer {
        self.ask(Request::Lease { spec, max_wait_ms }).await
    }

    /// A client whose command runs.
    async fn running(&self, name: &str) -> (Peer, String, TreeRef) {
        let mut p = self.lease(spec(&[name])).await;
        let id = p.granted().await;
        let tree = self.machine.tree();
        p.started(tree).await;
        (p, id, tree)
    }

    /// Asks for one JSON reply.
    async fn get<T: serde::de::DeserializeOwned>(&self, request: Request) -> Result<T> {
        let mut p = self.ask(request).await;
        p.r.message::<Reply<T>>().await.unwrap().into()
    }

    async fn submit(&self, argv: &[&str]) -> String {
        let spec = spec(argv);
        self.get::<Job>(Request::Submit { spec }).await.unwrap().id
    }

    async fn wait(&self, id: &str) -> Job {
        self.get(Request::Wait { id: id.into() }).await.unwrap()
    }

    async fn logs(&self, id: &str, follow: bool, tail: Option<u32>) -> (String, String) {
        let id = id.into();
        self.ask(Request::Logs { id, follow, tail })
            .await
            .output()
            .await
    }

    fn used(&self) -> (u32, u32) {
        lock(&self.daemon.queue).sched.used()
    }
}

struct Peer {
    r: Reader<ReadHalf<DuplexStream>>,
    w: Writer<WriteHalf<DuplexStream>>,
    serving: JoinHandle<()>,
}

impl Peer {
    async fn event(&mut self) -> Event {
        let reply = self.r.message::<Reply<Event>>().await.unwrap();
        Result::from(reply).unwrap()
    }

    /// Skips news about waiting.
    async fn granted(&mut self) -> String {
        loop {
            match self.event().await {
                Event::Queued { .. } => {}
                Event::Granted { id } => return id,
                e => panic!("{e:?}"),
            }
        }
    }

    async fn queued(&mut self) -> (String, u32, String) {
        match self.event().await {
            Event::Queued {
                id,
                position,
                reason,
            } => (id, position, reason),
            e => panic!("{e:?}"),
        }
    }

    async fn started(&mut self, tree: TreeRef) {
        self.w.message(&Report::Started { tree }).await.unwrap();
    }

    async fn finished(&mut self, code: i32) {
        let outcome = Outcome {
            code,
            peak_rss: GB / 10,
            cpu_ms: 1,
        };
        self.w.message(&Report::Finished { outcome }).await.unwrap();
        assert!(
            self.r.next().await.unwrap().is_none(),
            "the daemon hangs up"
        );
    }

    /// Reads up to the End frame.
    async fn output(&mut self) -> (String, String) {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        loop {
            let f = self.r.next().await.unwrap().unwrap();
            match f.kind {
                Kind::Stdout => out.extend(f.body),
                Kind::Stderr => err.extend(f.body),
                Kind::End => break,
                k => panic!("{k:?}: {}", String::from_utf8_lossy(&f.body)),
            }
        }
        (
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    /// Closes the connection, and waits until the daemon has cleaned up.
    async fn leave(self) {
        drop((self.r, self.w));
        self.serving.await.unwrap();
    }
}

fn spec(argv: &[&str]) -> JobSpec {
    JobSpec {
        argv: argv.iter().map(|a| a.to_string()).collect(),
        dir: std::env::temp_dir().to_str().unwrap().into(),
        ..JobSpec::default()
    }
}

async fn secs(n: u64) {
    sleep(Duration::from_secs(n)).await;
}

mod jobs;
mod leases;
mod network;
mod pause;
mod perf;
