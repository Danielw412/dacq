//! The worker's side. One directory per repository:
//!
//! ```text
//! <repo_id>/git      mirror: a bare repository that only holds objects
//! <repo_id>/1/tree   a warm checkout
//! <repo_id>/1/index  its git index
//! <repo_id>/1/ready  exists only while the tree is whole and nobody uses it
//! ```
//!
//! `ready` is what makes this crash safe: a tree without it was left in the middle of something and is
//! thrown away.

use std::{
    collections::{BTreeMap, HashSet},
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::SystemTime,
};

use anyhow::{Context, anyhow};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
};

use super::{
    Result, Snapshot,
    archive::{self, Patterns},
    blocking,
    git::{self, Git, Scratch, TEMP, is_oid, unique},
    setup,
};
use crate::{config, daemon::Output};

/// Every job adds a small pack. Git slows down when there are many.
const MAX_PACKS: usize = 32;

/// A worker's mirrors and warm trees.
pub struct Cache {
    dir: PathBuf,
    trees_per_repo: usize,
    max_bytes: u64,
    repos: Mutex<BTreeMap<String, Arc<Repo>>>,
}

/// Whoever works with a mirror or a tree holds an `Arc` of this, so it is unused when the map has the
/// only one.
struct Repo {
    dir: PathBuf,
    /// Held while the mirror is created.
    creating: tokio::sync::Mutex<()>,
    /// One permit per tree in use.
    trees: Arc<Semaphore>,
    state: Mutex<State>,
}

struct State {
    slots: Vec<Slot>,
    mirror_bytes: u64,
    /// Nanoseconds since 1970, as in `Ready`.
    used: u64,
}

struct Slot {
    n: u32,
    busy: bool,
    ready: Ready,
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct Ready {
    used: u64,
    bytes: u64,
}

/// As made by [`super::Source::open`]. Everything else could be a path.
pub fn is_repo_id(s: &str) -> bool {
    let plain = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    s.len() <= 64 && plain(s) && s.rsplit_once('-').is_some_and(|(_, hash)| hash.len() == 16)
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn now() -> u64 {
    let since = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    since.map_or(0, |d| d.as_nanos() as u64)
}

impl Cache {
    pub fn open(dir: &Path, limits: &config::Workspace) -> Result<Arc<Cache>> {
        let mut cache = Cache {
            dir: PathBuf::new(),
            trees_per_repo: limits.trees_per_repo as usize,
            max_bytes: limits.max_cache.0,
            repos: Mutex::default(),
        };
        let doomed = cache
            .load(dir)
            .with_context(|| format!("cannot open the cache in {}", dir.display()))?;
        git::delete(doomed);
        cache.trim();
        Ok(Arc::new(cache))
    }

    /// Reads what is there, and returns the directories to delete.
    fn load(&mut self, dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
        fs::create_dir_all(dir)?;
        // Programs print the real path of their directory. It must be the one that gets rewritten.
        self.dir = real_path(dir)?;
        let mut doomed = Vec::new();
        let repos = self.repos.get_mut().unwrap_or_else(PoisonError::into_inner);
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(TEMP) {
                doomed.push(entry.path());
            } else if is_repo_id(&name) {
                let repo = Repo::new(entry.path(), self.trees_per_repo);
                let mut state = lock(&repo.state);
                for entry in fs::read_dir(&repo.dir)? {
                    let entry = entry?;
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if let Ok(n) = name.parse() {
                        let ready = fs::read(entry.path().join("ready")).ok();
                        match ready.and_then(|r| serde_json::from_slice::<Ready>(&r).ok()) {
                            Some(ready) => {
                                state.used = state.used.max(ready.used);
                                state.slots.push(Slot {
                                    n,
                                    busy: false,
                                    ready,
                                });
                            }
                            // One that cannot be moved stays, and `claim` passes over its number.
                            None => doomed.extend(discard(&self.dir, &entry.path())),
                        }
                    } else if name.starts_with(TEMP) {
                        doomed.push(entry.path());
                    }
                }
                state.mirror_bytes = size(&repo.mirror());
                drop(state);
                repos.insert(name, Arc::new(repo));
            }
        }
        Ok(doomed)
    }

    fn repo(&self, id: &str) -> Option<Arc<Repo>> {
        lock(&self.repos).get(id).cloned()
    }

    /// Which of these commits the mirror already holds.
    pub async fn have(&self, repo_id: &str, commits: &[String]) -> Result<Vec<String>> {
        let Some(repo) = self.repo(repo_id).filter(|r| r.mirror().exists()) else {
            return Ok(Vec::new());
        };
        lock(&repo.state).used = now();
        let asked: Vec<&str> = commits
            .iter()
            .map(String::as_str)
            .filter(|c| is_oid(c))
            .collect();
        let out = Git::mirror(&repo.mirror())
            .args(["cat-file", "--batch-check=%(objectname)"])
            .output(asked.join("\n").as_bytes())
            .await?;
        // Others come back as "<name> missing".
        let known: HashSet<&str> = std::str::from_utf8(&out)
            .context("git printed something odd")?
            .lines()
            .collect();
        Ok(asked
            .into_iter()
            .filter(|c| known.contains(c))
            .map(str::to_owned)
            .collect())
    }

    /// Stores a pack made by [`super::Source::pack`].
    pub async fn receive(
        &self,
        repo_id: &str,
        pack: &mut (dyn AsyncRead + Send + Unpin),
    ) -> Result<()> {
        if !is_repo_id(repo_id) {
            return Err(anyhow!("{repo_id:?} is not a repository id").into());
        }
        let repo = lock(&self.repos)
            .entry(repo_id.to_owned())
            .or_insert_with(|| Arc::new(Repo::new(self.dir.join(repo_id), self.trees_per_repo)))
            .clone();
        lock(&repo.state).used = now();
        let mirror = repo.mirror();
        {
            let _alone = repo.creating.lock().await;
            create_mirror(&repo.dir).await?;
        }

        // Received next to the mirror and moved in when complete, so that a cut or broken pack leaves
        // nothing behind.
        let scratch = Scratch::new(&repo.dir, &mirror.join("objects"))?;
        Git::mirror(&mirror)
            .env("GIT_OBJECT_DIRECTORY", scratch.objects())
            .args(["index-pack", "--stdin", "--fix-thin"])
            .args([format!("--max-input-size={}", self.max_bytes)])
            .stream(pack, &mut tokio::io::sink())
            .await
            .context("cannot store the pack")?;
        let to = mirror.join("objects/pack");
        let packs = blocking(move || {
            // Git looks for the .idx, so that goes last.
            let mut files: Vec<PathBuf> = fs::read_dir(scratch.objects().join("pack"))?
                .map(|e| Ok(e?.path()))
                .collect::<io::Result<_>>()?;
            files.sort_by_key(|f| f.extension().is_some_and(|e| e == "idx"));
            for file in files {
                let target = to.join(file.file_name().unwrap_or_default());
                // Named after its content.
                if !target.exists() {
                    fs::rename(&file, &target)?;
                }
            }
            Ok(fs::read_dir(&to)?.count() / 3)
        })
        .await?;
        if packs > MAX_PACKS {
            // Joins small packs. If it fails, everything is still there.
            let args = ["repack", "--geometric=2", "-d", "-q", "-n"];
            let _ = Git::mirror(&mirror).args(args).output(b"").await;
        }
        lock(&repo.state).mirror_bytes = blocking(move || Ok(size(&mirror))).await?;
        self.trim();
        Ok(())
    }

    /// Claims a warm tree, moves it to `snapshot` and installs dependencies if they changed. Waits if
    /// every tree is busy. What setup prints goes to `log`.
    pub async fn checkout(
        self: &Arc<Self>,
        snapshot: &Snapshot,
        log: mpsc::Sender<Output>,
    ) -> Result<Tree> {
        let rel = match snapshot.rel_dir.as_str() {
            "." => Some(PathBuf::new()),
            r => archive::relative(r.as_bytes(), cfg!(windows)),
        };
        let (true, Some(rel)) = (is_oid(&snapshot.commit), rel) else {
            return Err(anyhow!("the snapshot has a bad name").into());
        };
        let gone = || anyhow!("this machine no longer has the snapshot");
        let repo = self.repo(&snapshot.repo_id).ok_or_else(gone)?;
        let trees = repo.trees.clone();
        let permit = trees.acquire_owned().await.context("the cache is closed")?;
        // After the wait, or it could be out of date.
        lock(&repo.state).used = now();
        let commit = Git::mirror(&repo.mirror())
            .args(["cat-file", "commit", &snapshot.commit])
            .output(b"")
            .await
            .map_err(|_| gone())?;
        let head = String::from_utf8_lossy(&commit)
            .lines()
            .take_while(|l| !l.is_empty())
            .find_map(|l| l.strip_prefix("parent "))
            .map(str::to_owned);

        let mut claim = self.claim(repo, permit)?;
        let mut moved = claim.switch(&snapshot.commit, head.as_deref()).await;
        if moved.is_err() && claim.warm {
            // Whatever a job did to the tree, a new one does not have it.
            claim.renew()?;
            moved = claim.switch(&snapshot.commit, head.as_deref()).await;
        }
        if let Err(e) = moved {
            self.check_mirror(claim, &snapshot.commit).await;
            return Err(e.context("cannot check out the snapshot").into());
        }

        let root = claim.root();
        let (r, d) = (root.clone(), rel.clone());
        // It may hold only ignored files, and then it was not sent.
        blocking(move || archive::make_dirs(&r, &d)).await?;
        // Cancelled in here, the tree is thrown away: a package manager needs a moment to die, and may
        // still write to it. One that failed is gone.
        let installed = setup::run(&root, &snapshot.rel_dir, &claim.dir, &log).await;
        claim.whole = true;
        installed?;
        Ok(Tree {
            dir: if rel.as_os_str().is_empty() {
                root.clone()
            } else {
                root.join(rel)
            },
            root,
            rel_dir: snapshot.rel_dir.clone(),
            claim,
        })
    }

    /// Repositories with a ready tree.
    pub fn warm(&self) -> Vec<String> {
        let ready = |r: &Repo| lock(&r.state).slots.iter().any(|s| !s.busy);
        let repos = lock(&self.repos);
        repos
            .iter()
            .filter(|(_, r)| ready(r))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// The most recently used tree that is free, else a new one.
    fn claim(
        self: &Arc<Self>,
        repo: Arc<Repo>,
        permit: OwnedSemaphorePermit,
    ) -> anyhow::Result<Claim> {
        let mut state = lock(&repo.state);
        let free = state.slots.iter_mut().filter(|s| !s.busy);
        let (n, warm) = if let Some(slot) = free.max_by_key(|s| s.ready.used) {
            forget(&repo.dir.join(slot.n.to_string())).context("cannot claim a tree")?;
            slot.busy = true;
            (slot.n, true)
        } else {
            let taken = |n: &u32| {
                let dir = repo.dir.join(n.to_string());
                state.slots.iter().any(|s| s.n == *n)
                    // Left behind when it could not be deleted.
                    || dir.exists() && discard(&self.dir, &dir).map(|d| git::delete(vec![d])).is_err()
            };
            let n = (1..).find(|n| !taken(n)).unwrap_or_default();
            let ready = Ready::default();
            state.slots.push(Slot {
                n,
                busy: true,
                ready,
            });
            (n, false)
        };
        drop(state);
        Ok(Claim {
            dir: repo.dir.join(n.to_string()),
            cache: self.clone(),
            repo,
            n,
            warm,
            whole: false,
            _permit: permit,
        })
    }

    /// Forgets a mirror that lacks a part of `commit`, so that the next job sends everything again.
    async fn check_mirror(&self, claim: Claim, commit: &str) {
        let repo = claim.repo.clone();
        drop(claim);
        let whole = Git::mirror(&repo.mirror())
            .args([
                "rev-list",
                "--objects",
                "--quiet",
                &format!("{commit}^{{tree}}"),
                "--",
            ])
            .output(b"")
            .await;
        if whole.is_ok() {
            return;
        }
        let mut repos = lock(&self.repos);
        // The map and we.
        if Arc::strong_count(&repo) == 2 {
            repos.retain(|_, r| !Arc::ptr_eq(r, &repo));
            git::delete(discard(&self.dir, &repo.dir).into_iter().collect());
        }
    }

    /// Drops what was not used for the longest time until the rest fits.
    fn trim(&self) {
        let mut doomed = Vec::new();
        let mut repos = lock(&self.repos);
        loop {
            let mut total = 0;
            let mut oldest: Option<(u64, String, Option<u32>)> = None;
            for (id, repo) in repos.iter() {
                let state = lock(&repo.state);
                total +=
                    state.mirror_bytes + state.slots.iter().map(|s| s.ready.bytes).sum::<u64>();
                let free = state.slots.iter().filter(|s| !s.busy);
                let mut candidates: Vec<_> = free
                    .map(|s| (s.ready.used, id.clone(), Some(s.n)))
                    .collect();
                // A mirror goes after its trees: without it they are of no use.
                if state.slots.is_empty() && Arc::strong_count(repo) == 1 {
                    candidates.push((state.used, id.clone(), None));
                }
                oldest = oldest.into_iter().chain(candidates).min();
            }
            let Some((_, id, n)) = oldest.filter(|_| total > self.max_bytes) else {
                break;
            };
            let path = match n {
                Some(n) => {
                    let Some(repo) = repos.get(&id) else { break };
                    lock(&repo.state).slots.retain(|s| s.n != n);
                    repo.dir.join(n.to_string())
                }
                None => {
                    repos.remove(&id);
                    self.dir.join(&id)
                }
            };
            // Without it, what cannot be moved away now goes at the next start.
            let _ = forget(&path);
            doomed.extend(discard(&self.dir, &path));
        }
        drop(repos);
        if !doomed.is_empty() {
            git::delete(doomed);
        }
    }

    /// Measures a tree that was just given back.
    fn measure(&self, repo: &Repo, n: u32) {
        let dir = repo.dir.join(n.to_string());
        let bytes = size(&dir);
        let mut state = lock(&repo.state);
        if let Some(slot) = state.slots.iter_mut().find(|s| s.n == n) {
            slot.ready.bytes = bytes;
            if !slot.busy {
                let _ = slot.ready.write(&dir);
            }
        }
    }
}

/// Marks a slot as in use. The user may have deleted the whole cache, and then a job starts from nothing.
fn forget(slot: &Path) -> io::Result<()> {
    match fs::remove_file(slot.join("ready")) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

impl Ready {
    /// In one step: a file that was cut short would cost a tree that is whole.
    fn write(&self, slot: &Path) -> io::Result<()> {
        let new = slot.join("ready.new");
        fs::write(&new, serde_json::to_vec(self)?)?;
        fs::rename(&new, slot.join("ready"))
    }
}

impl Repo {
    fn new(dir: PathBuf, trees: usize) -> Repo {
        Repo {
            dir,
            creating: tokio::sync::Mutex::new(()),
            trees: Arc::new(Semaphore::new(trees)),
            state: Mutex::new(State {
                slots: Vec::new(),
                mirror_bytes: 0,
                used: 0,
            }),
        }
    }

    fn mirror(&self) -> PathBuf {
        self.dir.join("git")
    }
}

async fn create_mirror(dir: &Path) -> anyhow::Result<()> {
    let mirror = dir.join("git");
    if mirror.exists() {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    // Built aside: a crash must not leave half a mirror.
    let new = unique(dir)?;
    fs::create_dir(&new)?;
    let args = ["init", "-q", "--bare", "--template="];
    Git::mirror(&new).args(args).output(b"").await?;
    let config = new.join("config");
    // Line endings are those of the repository, on every worker.
    let text = fs::read_to_string(&config)?
        + "[core]\n\tautocrlf = false\n\teol = lf\n\tlongpaths = true\n";
    fs::write(&config, text)?;
    fs::rename(&new, &mirror)?;
    Ok(())
}

/// Moves a directory out of the way, where it is deleted at leisure. Returns its new place.
fn discard(cache: &Path, dir: &Path) -> io::Result<PathBuf> {
    let to = unique(cache)?;
    fs::rename(dir, &to)?;
    Ok(to)
}

/// Disk space, roughly. What cannot be read counts as nothing.
fn size(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let of = |e: fs::DirEntry| match e.metadata() {
        Ok(m) if m.is_dir() => size(&e.path()),
        Ok(m) => m.len().next_multiple_of(4096),
        Err(_) => 0,
    };
    4096 + entries.flatten().map(of).sum::<u64>()
}

fn real_path(path: &Path) -> io::Result<PathBuf> {
    let real = fs::canonicalize(path)?;
    // Few Windows programs understand \\?\C:\dir.
    let plain = real.to_str().and_then(|r| r.strip_prefix(r"\\?\"));
    Ok(match plain {
        Some(p) if cfg!(windows) && !p.starts_with("UNC\\") => p.into(),
        _ => real,
    })
}

/// A slot that belongs to one job.
struct Claim {
    cache: Arc<Cache>,
    repo: Arc<Repo>,
    n: u32,
    dir: PathBuf,
    /// Existed before.
    warm: bool,
    /// The tree matches its index, and can be used again.
    whole: bool,
    _permit: OwnedSemaphorePermit,
}

impl Claim {
    fn root(&self) -> PathBuf {
        self.dir.join("tree")
    }

    fn renew(&mut self) -> anyhow::Result<()> {
        if self.dir.exists() {
            git::delete(vec![discard(&self.cache.dir, &self.dir)?]);
        }
        self.warm = false;
        Ok(())
    }

    fn git(&self) -> Git {
        Git::mirror(&self.repo.mirror())
            .env("GIT_WORK_TREE", self.root())
            .env("GIT_INDEX_FILE", self.dir.join("index"))
    }

    /// Makes the tree equal to `commit`, except for ignored files.
    async fn switch(&self, commit: &str, head: Option<&str>) -> anyhow::Result<()> {
        fs::create_dir_all(self.root())?;
        // Writes the files that differ from the index or from the commit, and only those.
        let args = ["read-tree", "--reset", "-u", commit];
        self.git().args(args).output(b"").await?;
        let args = ["clean", "-ffdq", "-e", "node_modules"];
        self.git().args(args).output(b"").await?;
        let (dir, mirror, head) = (
            self.dir.clone(),
            self.repo.mirror(),
            head.map(str::to_owned),
        );
        blocking(move || write_dot_git(&dir, &mirror, head.as_deref())).await
    }
}

/// Gives the tree a repository of its own, because many tools ask git about the files around them. It is on
/// the caller's commit, with the caller's changes staged, and reads objects from the mirror. A job can do
/// what it likes to it: it is made new every time.
fn write_dot_git(slot: &Path, mirror: &Path, head: Option<&str>) -> anyhow::Result<()> {
    let git = slot.join("tree/.git");
    match fs::symlink_metadata(&git) {
        Ok(m) if m.is_dir() => fs::remove_dir_all(&git)?,
        Ok(_) => fs::remove_file(&git)?,
        Err(_) => {}
    }
    fs::create_dir_all(git.join("objects/info"))?;
    fs::create_dir_all(git.join("refs/heads"))?;
    let config = fs::read_to_string(mirror.join("config"))?;
    fs::write(
        git.join("config"),
        config.replace("bare = true", "bare = false"),
    )?;
    let objects = git::alternates(&mirror.join("objects"));
    fs::write(git.join("objects/info/alternates"), objects)?;
    let line = head.map_or("ref: refs/heads/main\n".into(), |h| format!("{h}\n"));
    fs::write(git.join("HEAD"), &line)?;
    if head.is_some() {
        fs::write(git.join("shallow"), &line)?;
    }
    Ok(git::copy_index(&slot.join("index"), &git.join("index"))?)
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut state = lock(&self.repo.state);
        let Some(at) = state.slots.iter().position(|s| s.n == self.n) else {
            return;
        };
        if let Some(slot) = state.slots.get_mut(at).filter(|_| self.whole) {
            slot.ready.used = now();
            if slot.ready.write(&self.dir).is_ok() {
                slot.busy = false;
                drop(state);
                let (cache, repo, n) = (self.cache.clone(), Arc::downgrade(&self.repo), self.n);
                let work = move || {
                    if let Some(repo) = repo.upgrade() {
                        cache.measure(&repo, n);
                    }
                    cache.trim();
                };
                // If it does not start, the next one that does will see to it.
                let _ = std::thread::Builder::new()
                    .name("measure".into())
                    .spawn(work);
                return;
            }
        }
        state.slots.remove(at);
        // What cannot be moved now has no `ready`, and is deleted later.
        git::delete(discard(&self.cache.dir, &self.dir).into_iter().collect());
    }
}

/// A checkout claimed by one job. Dropping it gives the tree back.
pub struct Tree {
    pub root: PathBuf,
    /// The snapshot's `rel_dir` inside `root`.
    pub dir: PathBuf,
    rel_dir: String,
    claim: Claim,
}

impl Tree {
    /// Writes the files that match as a tar stream, relative to `root`. The patterns are relative to the
    /// job's directory. Files that the job did not change are left out: the caller has them, and may have
    /// edited them since.
    pub async fn collect(
        &self,
        globs: &[String],
        out: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<()> {
        let patterns = Patterns::new(globs, &self.rel_dir)?;
        let args = ["ls-files", "-z", "-t", "-c", "-m"];
        let list = self.claim.git().args(args).output(b"").await?;
        let mut unchanged = HashSet::new();
        for record in list.split(|b| *b == 0) {
            match record {
                [b'C', b' ', name @ ..] => unchanged.remove(name),
                [_, b' ', name @ ..] => unchanged.insert(name.to_vec()),
                _ => false,
            };
        }
        Ok(archive::collect(self.root.clone(), patterns, unchanged, out).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_ids_cannot_be_paths() {
        assert!(is_repo_id("dacq-0123456789abcdef"));
        assert!(is_repo_id("-0123456789abcdef"));
        for bad in [
            "",
            "..",
            "dacq",
            "con",
            "../dacq-0123456789abcdef",
            "a/b-0123456789abcdef",
            r"a\b-0123456789abcdef",
            "a.b-0123456789abcdef",
            "A-0123456789abcdef",
            "a-0123456789abcde",
            "a:b-0123456789abcdef",
            &format!("{}-0123456789abcdef", "a".repeat(64)),
        ] {
            assert!(!is_repo_id(bad), "{bad}");
        }
    }
}
