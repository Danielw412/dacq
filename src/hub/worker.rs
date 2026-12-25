//! Runs jobs that other machines send. Everything here can make this machine run a command, so it only
//! ever talks to a peer that `net` has admitted, and checks what that peer says before it uses it.

use std::{
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};

use super::{
    NetRequest, Node, Order, Progress, Repo, listen_ip,
    net::{self, Link, Rx, Tx},
    passed, random_id, same_var, valid_id,
    workspace::{Cache, Tree},
};
use crate::{
    daemon::{Output, Prepare, Prepared, Queue},
    proto::{Job, JobSpec, Reply, Requirements, State},
    wire::{Kind, MAX_CHUNK},
    workspace::Snapshot,
};

/// How long a running job outlives a connection that broke.
const GRACE: Duration = net::pace(5_000, 300);

/// Waits for an address to listen on, since Tailscale may start after dacq, then serves until dropped.
pub async fn listen(node: Arc<Node>, cache: Arc<Cache>) {
    let mut quiet = false;
    let listener = loop {
        let bound = match listen_ip(&node.config.fleet) {
            Ok(ip) => net::bind(ip, node.config.fleet.port).await,
            Err(e) => Err(e),
        };
        match bound {
            Ok(l) => break l,
            Err(e) if !quiet => {
                eprintln!("dacq: cannot take jobs from other machines yet: {e:#}");
                quiet = true;
            }
            Err(_) => {}
        }
        sleep(net::pace(30_000, 200)).await;
    };
    if let Ok(addr) = listener.local_addr() {
        let _ = node.addr.set(addr);
        node.news.notify_one();
    }
    let token = node.token.clone();
    net::serve(listener, &token, move |request, mut link| {
        let (node, cache) = (node.clone(), cache.clone());
        async move {
            let NetRequest::Run { origin, spec, repo } = request else {
                return link.refuse("this is a node, not the hub").await;
            };
            match run(&node, &cache, &mut link, origin, *spec, repo).await {
                Ok(()) => link.finish().await,
                Err(e) => link.refuse(&format!("{e:#}")).await,
            }
        }
    })
    .await;
}

async fn run(
    node: &Arc<Node>,
    cache: &Arc<Cache>,
    link: &mut Link,
    origin: String,
    spec: JobSpec,
    repo: Option<Repo>,
) -> Result<()> {
    ensure!(valid_id(&origin), "the origin's name is not valid");
    ensure!(!spec.argv.is_empty(), "there is no command");
    ensure!(
        spec.pull.iter().all(|p| inside(p)),
        "--pull takes paths inside the repository"
    );
    let snapshot = match repo {
        Some(repo) => Some(fetch(node, cache, link, repo).await?),
        None => None,
    };
    let pull = spec.pull;
    let spec = JobSpec {
        dir: String::new(), // `prepare` decides
        env: environment(&node.config.fleet.env_pass, &spec.env),
        session: None,
        require: Requirements::default(),
        pull: Vec::new(),
        ..spec
    };
    let (ready, is_ready) = oneshot::channel();
    let (go, may_go) = oneshot::channel();
    let prepare = prepare(cache.clone(), snapshot, node.scratch.clone(), ready, may_go);
    let id = node.queue.submit(spec, Some(origin), Some(prepare))?.id;
    node.news.notify_one();
    let _stop = StopOnDrop(&*node.queue, &id);

    let mut go = Some(go);
    let end = tokio::select! {
        r = report(&*node.queue, &link.tx, &id, is_ready, &pull) => r,
        r = obey(&mut link.rx, &mut go) => match r {
            Ok(()) => return Ok(()), // cancelled
            Err(e) => Err(e),
        },
    };
    if end.is_err() && go.is_none() {
        let _ = timeout(GRACE, node.queue.wait(&id)).await;
    }
    end
}

/// Nothing keeps running for an origin that nobody talks to any more.
struct StopOnDrop<'a>(&'a dyn Queue, &'a str);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        let StopOnDrop(queue, id) = self;
        if queue.job(id).is_some_and(|j| !j.state.is_final()) {
            let _ = queue.cancel(id);
        }
    }
}

/// Takes the origin's working tree.
async fn fetch(node: &Node, cache: &Cache, link: &mut Link, repo: Repo) -> Result<Snapshot> {
    ensure!(
        valid_id(&repo.id) && repo.commits.len() <= 1000 && repo.commits.iter().all(|c| commit(c)),
        "the repository's description is not valid"
    );
    let commits = cache.have(&repo.id, &repo.commits).await?;
    link.tx.send(&Reply::Ok(Progress::Have { commits })).await?;
    let (to, mut from) = tokio::io::duplex(MAX_CHUNK);
    tokio::try_join!(
        net::receive_stream(&mut link.rx, to, node.max_stream()),
        async {
            let mut from = &mut from;
            cache.receive(&repo.id, &mut from).await?;
            // It may not need the last bytes, but somebody has to take them.
            tokio::io::copy(from, &mut tokio::io::sink()).await?;
            anyhow::Ok(())
        }
    )?;
    let frame = link.rx.recv().await?.context("the origin hung up")?;
    match frame.json()? {
        Order::Snapshot(s) if s.repo_id == repo.id && commit(&s.commit) && inside(&s.rel_dir) => {
            Ok(s)
        }
        _ => bail!("the snapshot is not valid"),
    }
}

fn commit(id: &str) -> bool {
    matches!(id.len(), 40 | 64) && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A relative path that stays below where it starts, by this system's rules.
fn inside(path: &str) -> bool {
    let plain = |c| matches!(c, Component::Normal(_) | Component::CurDir);
    !path.is_empty() && !path.contains('\0') && Path::new(path).components().all(plain)
}

/// What the daemon itself was started with, plus the variables that both machines let through.
fn environment(pass: &[String], sent: &[(String, String)]) -> Vec<(String, String)> {
    let sent = passed(pass, sent);
    std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .filter(|(k, _)| !sent.iter().any(|(s, _)| same_var(s, k)))
        .chain(sent.iter().cloned())
        .collect()
}

/// Where a job runs. Kept until its files are sent back, which is after the queue is done with it.
enum Files {
    Tree(Tree),
    /// Without a repository there is nothing to run on, and running in some directory of this
    /// machine that happens to have the same path would be worse than none.
    Scratch(PathBuf),
}

impl Files {
    fn root(&self) -> &Path {
        match self {
            Files::Tree(t) => &t.root,
            Files::Scratch(dir) => dir,
        }
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        if let (Files::Scratch(dir), Ok(rt)) = (self, Handle::try_current()) {
            let dir = std::mem::take(dir);
            rt.spawn_blocking(move || std::fs::remove_dir_all(dir));
        }
    }
}

type Ready = Result<Arc<Files>, String>;

/// Runs inside the job's slot, and ends just before the command would start: that needs `may_go`.
fn prepare(
    cache: Arc<Cache>,
    snapshot: Option<Snapshot>,
    scratch: PathBuf,
    ready: oneshot::Sender<Ready>,
    may_go: oneshot::Receiver<()>,
) -> Prepare {
    Box::new(move |log| {
        Box::pin(async move {
            let files = match &snapshot {
                Some(s) => checkout(&cache, s, log).await.map(Files::Tree),
                None => empty_dir(&scratch).map(Files::Scratch),
            };
            let files = match files {
                Ok(f) => Arc::new(f),
                Err(e) => {
                    let _ = ready.send(Err(format!("{e:#}")));
                    return Err(e);
                }
            };
            let dir = match &*files {
                Files::Tree(t) => t.dir.clone(),
                Files::Scratch(dir) => dir.clone(),
            };
            let _ = ready.send(Ok(files.clone()));
            may_go
                .await
                .context("the origin does not want it any more")?;
            Ok(Prepared {
                dir,
                guard: Box::new(files),
            })
        })
    })
}

async fn checkout(
    cache: &Arc<Cache>,
    snapshot: &Snapshot,
    log: mpsc::Sender<Output>,
) -> Result<Tree> {
    // What setup prints is not the command's output, so it must not end up in its stdout.
    let (tx, mut rx) = mpsc::channel(1);
    let relay = async {
        while let Some(Output::Stdout(b) | Output::Stderr(b)) = rx.recv().await {
            let _ = log.send(Output::Stderr(b)).await;
        }
    };
    let (tree, ()) = tokio::join!(cache.checkout(snapshot, tx), relay);
    Ok(tree?)
}

fn empty_dir(scratch: &Path) -> Result<PathBuf> {
    let dir = scratch.join(random_id()?);
    std::fs::create_dir_all(&dir).with_context(|| format!("cannot create {}", dir.display()))?;
    Ok(dir)
}

/// Tells the origin about the job, up to its end.
async fn report(
    queue: &dyn Queue,
    tx: &Tx,
    id: &str,
    mut ready: oneshot::Receiver<Ready>,
    pull: &[String],
) -> Result<()> {
    let tell = async |p: Progress| tx.send(&Reply::Ok(p)).await;
    tell(Progress::Accepted { id: id.into() }).await?;
    let mut changes = queue.changes();
    let mut logs = queue.logs(id, true)?;
    let mut preparing = true;
    let mut files = Ok(None);
    let mut told = None;
    loop {
        if preparing
            && let Some(job) = queue.job(id)
            && job.state == State::Queued
        {
            let place = (job.position.unwrap_or(1), job.reason.unwrap_or_default());
            if told.as_ref() != Some(&place) {
                let (position, reason) = place.clone();
                tell(Progress::Queued { position, reason }).await?;
                told = Some(place);
            }
        }
        tokio::select! {
            // First, so that the origin knows the root before any output of the command.
            biased;
            r = &mut ready, if preparing => {
                preparing = false;
                if let Ok(r) = r {
                    if let Ok(f) = &r {
                        let root = f.root().to_string_lossy().into_owned();
                        tell(Progress::Ready { root }).await?;
                    }
                    files = r.map(Some);
                }
            }
            out = logs.recv() => match out {
                Some(Output::Stdout(b)) => tx.frame(Kind::Stdout, b).await?,
                Some(Output::Stderr(b)) => tx.frame(Kind::Stderr, b).await?,
                None => break,
            },
            c = changes.changed(), if preparing => c?,
            _ = sleep(net::HEARTBEAT), if preparing => {} // the reason can change on its own
        }
    }
    let files = files.map_err(anyhow::Error::msg)?;
    let job = queue.wait(id).await?;
    let tree = match files.as_deref() {
        Some(Files::Tree(t)) if !pull.is_empty() && job.state == State::Exited => Some(t),
        _ => None,
    };
    let job = Box::new(Job {
        spec: JobSpec::default(), // the origin has it, and this one holds our environment
        ..job
    });
    tell(Progress::Finished {
        job,
        files: tree.is_some(),
    })
    .await?;
    if let Some(tree) = tree {
        let (mut to, from) = tokio::io::duplex(MAX_CHUNK);
        tokio::try_join!(
            async move { Ok(tree.collect(pull, &mut to).await?) },
            net::send_stream(tx, from)
        )?;
        tx.frame(Kind::End, Vec::new()).await?;
    }
    Ok(())
}

/// Waits for the origin's `Go`, then until it hangs up. An error means that it is lost.
async fn obey(rx: &mut Rx, go: &mut Option<oneshot::Sender<()>>) -> Result<()> {
    while let Some(frame) = rx.recv().await? {
        match (frame.json()?, go.take()) {
            (Order::Go, Some(go)) => {
                let _ = go.send(());
            }
            _ => bail!("the origin sent an order that makes no sense now"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_and_ids_from_the_network() {
        for good in [".", "a", "a/b c", "dist/**/*.js", ".github"] {
            assert!(inside(good), "{good:?}");
        }
        for bad in ["", "..", "/", "/etc", "a/../../b", "a/..", "a\0b"] {
            assert!(!inside(bad), "{bad:?}");
        }
        #[cfg(windows)]
        for bad in ["C:x", r"C:\x", r"a\..\b", r"\\host\share"] {
            assert!(!inside(bad), "{bad:?}");
        }
        assert!(valid_id("latitude7370") && valid_id("a.b_c-d"));
        for bad in [
            "",
            ".",
            "..",
            "a/b",
            r"a\b",
            "a b",
            "-rf",
            "é",
            "a\n",
            &"a".repeat(129),
        ] {
            assert!(!valid_id(bad), "{bad:?}");
        }
        assert!(commit(&"a1".repeat(20)));
        for bad in ["HEAD", "--upload-pack=x", &"g".repeat(40)] {
            assert!(!commit(bad), "{bad:?}");
        }
    }

    #[test]
    fn the_worker_applies_its_own_env_pass() {
        let sent = [("CI", "1"), ("LD_PRELOAD", "evil.so")].map(|(k, v)| (k.into(), v.into()));
        let env = environment(&["CI".into()], &sent);
        let get = |k| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(get("CI"), Some("1"));
        assert_eq!(get("LD_PRELOAD"), None);
        assert_eq!(env.iter().filter(|(k, _)| k == "CI").count(), 1);
        assert!(env.len() > 1, "a command needs the worker's own PATH");
    }
    /// Whatever the queue does with a cancelled job, and however late.
    #[tokio::test]
    async fn without_permission_there_is_nothing_to_start() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path(), &Default::default()).unwrap();
        for permit in [true, false] {
            let (ready, is_ready) = oneshot::channel();
            let (go, may_go) = oneshot::channel();
            let run = prepare(cache.clone(), None, dir.path().join("s"), ready, may_go);
            let origin = async {
                assert!(is_ready.await.unwrap().is_ok());
                match permit {
                    true => go.send(()).unwrap(),
                    false => drop(go),
                }
            };
            let (prepared, ()) = tokio::join!(run(mpsc::channel(1).0), origin);
            assert_eq!(prepared.is_ok(), permit);
        }
    }
}
