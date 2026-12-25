//! Workspace copies, on real repositories.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    pin::Pin,
    process::Command,
    sync::Arc,
    task,
    time::{Duration, SystemTime},
};

use dacq::{
    config::{self, Size},
    daemon::Output,
    workspace::{Cache, Error, Snapshot, Source, Tree, extract},
};
use tokio::{io::AsyncWrite, sync::mpsc, time::timeout};

fn run<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// A temporary directory that waits for our background deletions, so that none is left behind.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        let dir = fs::canonicalize(tempfile::tempdir().unwrap().keep()).unwrap();
        // git does not understand the \\?\ that Windows puts in front.
        Dir(dir.to_str().unwrap().trim_start_matches(r"\\?\").into())
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        eventually("the temporary directory can be deleted", || {
            fs::remove_dir_all(&self.0).is_ok() || !self.0.exists()
        });
    }
}

fn eventually(what: &str, check: impl Fn() -> bool) {
    for _ in 0..200 {
        if check() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if !std::thread::panicking() {
        panic!("still not true: {what}");
    }
}

fn try_git(dir: &Path, args: &[&str]) -> Result<String, String> {
    let out = Command::new("git")
        .args(["-c", "protocol.file.allow=always", "-c", "gc.auto=0"])
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    match out.status.success() {
        true => Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned()),
        false => Err(String::from_utf8_lossy(&out.stderr).into_owned()),
    }
}

#[track_caller]
fn git(dir: &Path, args: &[&str]) -> String {
    try_git(dir, args).unwrap_or_else(|e| panic!("git {args:?}: {e}"))
}

fn write(root: &Path, file: &str, content: impl AsRef<[u8]>) {
    let path = root.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

/// Bytes that do not compress.
fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x as u8
    };
    (0..len).map(|_| next()).collect()
}

/// Every file below `root` with its content, kind and mode.
fn contents(root: &Path) -> BTreeMap<String, String> {
    fn visit(root: &Path, dir: &Path, all: &mut BTreeMap<String, String>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let name = format!("{:?}", path.strip_prefix(root).unwrap());
            let meta = fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                visit(root, &path, all);
            } else if meta.is_symlink() {
                all.insert(name, format!("link {:?}", fs::read_link(&path).unwrap()));
            } else {
                #[cfg(unix)]
                let executable =
                    std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o100 != 0;
                #[cfg(not(unix))]
                let executable = false;
                let content = fs::read(&path).unwrap();
                all.insert(name, format!("{content:?} executable: {executable}"));
            }
        }
    }
    let mut all = BTreeMap::new();
    visit(root, root, &mut all);
    all
}

/// What the worker should have: everything but git's own files and those that are ignored.
fn sent(root: &Path, ignored: &[&str]) -> BTreeMap<String, String> {
    let mut all = contents(root);
    all.retain(|name, _| {
        let name = name.trim_matches('"').replace("\\\\", "/");
        !name.starts_with(".git/") && name != ".git" && !ignored.iter().any(|i| name.starts_with(i))
    });
    all
}

fn times(root: &Path, all: &BTreeMap<String, String>) -> BTreeMap<String, SystemTime> {
    let time = |n: &String| {
        let path = root.join(n.trim_matches('"').replace("\\\\", "/"));
        fs::symlink_metadata(path).and_then(|m| m.modified())
    };
    all.keys()
        .filter_map(|n| Some((n.clone(), time(n).ok()?)))
        .collect()
}

/// The whole of a directory tree, for "nothing changed".
#[derive(PartialEq, Debug)]
struct State(BTreeMap<String, String>, BTreeMap<String, SystemTime>);

fn state(root: &Path) -> State {
    let all = contents(root);
    // Git freshens the time of an object that it would write again. Everything else must keep it.
    let mut times = times(root, &all);
    times.retain(|name, _| !name.contains("objects"));
    State(all, times)
}

struct Fixture {
    dir: Dir,
    root: PathBuf,
    cache: Arc<Cache>,
}

fn limits(trees: u32, max: u64) -> config::Workspace {
    config::Workspace {
        trees_per_repo: trees,
        max_cache: Size(max),
    }
}

impl Fixture {
    /// A repository with one commit, and a worker that has nothing.
    fn new(files: &[(&str, &str)]) -> Fixture {
        let dir = Dir::new();
        let root = dir.0.join("origin");
        fs::create_dir(&root).unwrap();
        git(&root, &["init", "-q", "-b", "main"]);
        git(&root, &["config", "core.autocrlf", "false"]);
        for (file, content) in files {
            write(&root, file, content);
        }
        if !files.is_empty() {
            git(&root, &["add", "-A"]);
            git(&root, &["commit", "-qm", "one"]);
        }
        let cache = Cache::open(&dir.0.join("cache"), &limits(2, 1 << 30)).unwrap();
        Fixture { dir, root, cache }
    }

    /// Everything an origin and a worker do up to the job.
    async fn job(&self, dir: &Path) -> Tree {
        let (snapshot, _) = send(&self.cache, dir).await;
        checkout(&self.cache, &snapshot).await.unwrap()
    }
}

async fn send(cache: &Cache, dir: &Path) -> (Snapshot, usize) {
    let source = Source::open(dir).await.unwrap();
    let have = cache.have(&source.repo_id, &source.recent).await.unwrap();
    let mut pack = Vec::new();
    let snapshot = source.pack(&have, &mut pack).await.unwrap();
    cache
        .receive(&snapshot.repo_id, &mut &pack[..])
        .await
        .unwrap();
    (snapshot, pack.len())
}

async fn checkout(cache: &Arc<Cache>, snapshot: &Snapshot) -> Result<Tree, Error> {
    checkout_and_log(cache, snapshot).await.0
}

async fn checkout_and_log(
    cache: &Arc<Cache>,
    snapshot: &Snapshot,
) -> (Result<Tree, Error>, String) {
    let (tx, mut rx) = mpsc::channel(8);
    let drain = async {
        let mut log = Vec::new();
        while let Some(Output::Stdout(b) | Output::Stderr(b)) = rx.recv().await {
            log.extend(b);
        }
        String::from_utf8_lossy(&log).into_owned()
    };
    tokio::join!(cache.checkout(snapshot, tx), drain)
}

/// Fails after some bytes, like a lost connection.
struct Broken(usize);

impl AsyncWrite for Broken {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut task::Context,
        buf: &[u8],
    ) -> task::Poll<std::io::Result<usize>> {
        if self.0 < buf.len() {
            return task::Poll::Ready(Err(std::io::ErrorKind::ConnectionReset.into()));
        }
        self.0 -= buf.len();
        task::Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut task::Context) -> task::Poll<std::io::Result<()>> {
        task::Poll::Ready(Ok(()))
    }
    fn poll_shutdown(
        self: Pin<&mut Self>,
        _: &mut task::Context,
    ) -> task::Poll<std::io::Result<()>> {
        task::Poll::Ready(Ok(()))
    }
}

/// Waits until no snapshot of `root` has files in the system's temporary directory.
fn no_scratch(root: &Path) {
    let root = root.to_string_lossy().replace('\\', "/");
    eventually("scratch directories are gone", || {
        fs::read_dir(std::env::temp_dir())
            .unwrap()
            .flatten()
            .all(|e| {
                let alternates = e.path().join("objects/info/alternates");
                !e.file_name().to_string_lossy().starts_with(".dacq-tmp-")
                    || !fs::read_to_string(alternates).is_ok_and(|t| t.contains(&root))
            })
    });
}

const FILES: [(&str, &str); 6] = [
    ("a.txt", "a\n"),
    ("dir/b.txt", "b\n"),
    ("dir/c.txt", "c\n"),
    (
        "old.txt",
        "a file that is long enough to count as renamed\n",
    ),
    ("gone.txt", "gone\n"),
    (".gitignore", "*.ignored\ndist/\n"),
];

/// All kinds of changes at once.
fn make_dirty(root: &Path) {
    write(root, "a.txt", "staged\n");
    git(root, &["add", "a.txt"]);
    write(root, "a.txt", "staged, then modified\n");
    write(root, "dir/b.txt", "modified\n");
    git(root, &["mv", "old.txt", "new.txt"]);
    fs::remove_file(root.join("gone.txt")).unwrap();
    git(root, &["rm", "-q", "--cached", "dir/c.txt"]);
    write(root, "staged-new.txt", "s\n");
    git(root, &["add", "staged-new.txt"]);
    write(root, "un tracked/ü.txt", "u\n");
    write(root, "x.ignored", "ignored\n");
    write(root, "dist/out.js", "ignored\n");
    write(
        root,
        "node_modules/p/index.js",
        "not ignored, still never sent\n",
    );
}

const NOT_SENT: [&str; 3] = ["x.ignored", "dist/", "node_modules/"];

#[test]
fn a_dirty_linked_worktree_arrives_exactly_and_stays_untouched() {
    let f = Fixture::new(&FILES);
    let wt = f.dir.0.join("wt");
    git(
        &f.root,
        &["worktree", "add", "-q", "-b", "feat", wt.to_str().unwrap()],
    );
    // Things of the user's that must not run.
    for hook in [
        "post-index-change",
        "pre-commit",
        "reference-transaction",
        "post-checkout",
    ] {
        write(
            &f.root,
            &format!(".git/hooks/{hook}"),
            "#!/bin/sh\necho ran >>\"$(git rev-parse --git-common-dir)/ran\"\n",
        );
    }
    for entry in fs::read_dir(f.root.join(".git/hooks")).unwrap() {
        #[cfg(unix)]
        fs::set_permissions(
            entry.unwrap().path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        #[cfg(not(unix))]
        drop(entry);
    }
    make_dirty(&wt);
    write(&wt, "hidden.txt", "1\n");
    write(&wt, "hidden2.txt", "1\n");
    git(&wt, &["add", "hidden.txt", "hidden2.txt"]);
    git(&wt, &["update-index", "--assume-unchanged", "hidden.txt"]);
    git(&wt, &["update-index", "--skip-worktree", "hidden2.txt"]);
    write(&wt, "hidden.txt", "2\n");
    write(&wt, "hidden2.txt", "2\n");
    git(&wt, &["config", "core.fsmonitor", "echo ran >>ran; false"]);
    git(&wt, &["config", "core.untrackedCache", "true"]);
    let _ = fs::remove_file(f.root.join(".git/ran"));

    let before = state(&f.dir.0.join("origin"));
    let before_wt = state(&wt);
    run(async {
        let tree = f.job(&wt.join("dir")).await;
        assert_eq!(sent(&tree.root, &[]), sent(&wt, &NOT_SENT));
        assert_eq!(tree.dir, tree.root.join("dir"));
        // Tools in the job see the caller's commit and changes.
        assert_eq!(
            git(&tree.root, &["rev-parse", "HEAD"]),
            git(&f.root, &["rev-parse", "main"])
        );
        let changes = git(&tree.root, &["status", "--porcelain"]);
        assert!(
            changes.contains("old.txt -> new.txt") && changes.contains("gone.txt"),
            "{changes}"
        );
    });
    assert_eq!(state(&f.dir.0.join("origin")), before);
    assert_eq!(state(&wt), before_wt);
    assert!(!f.root.join(".git/ran").exists());
    no_scratch(&f.root);
}

#[cfg(unix)]
#[test]
fn modes_links_and_odd_names() {
    use std::os::unix::{ffi::OsStrExt, fs::PermissionsExt, fs::symlink};
    let f = Fixture::new(&[
        ("tool", "#!/bin/sh\n"),
        ("d/f", "1"),
        ("e/f", "1"),
        ("plain", "1"),
    ]);
    let mode = |f: &Path, m| fs::set_permissions(f, PermissionsExt::from_mode(m)).unwrap();
    mode(&f.root.join("tool"), 0o755);
    fs::remove_dir_all(f.root.join("d")).unwrap();
    symlink("e", f.root.join("d")).unwrap(); // a directory became a link
    fs::remove_file(f.root.join("plain")).unwrap();
    write(&f.root, "plain/now/a/dir", "2"); // a file became a directory
    symlink("nowhere", f.root.join("dangling")).unwrap();
    for name in [
        "-rf",
        "--all",
        " lead",
        "new\nline",
        "quo\"te",
        "back\\slash",
        "*",
        ":(top)x",
        "\u{1}",
    ] {
        write(&f.root, name, name);
    }
    fs::write(
        f.root.join(std::ffi::OsStr::from_bytes(b"not \xff utf-8")),
        "x",
    )
    .unwrap();
    let before = state(&f.root);
    run(async {
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
        // The same tree, moved back to a clean state and forward again.
        drop(tree);
        assert_eq!(state(&f.root), before);
        git(&f.root, &["reset", "-q", "--hard"]);
        git(&f.root, &["clean", "-ffdqx"]);
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
    });
}

#[test]
fn unusual_repositories() {
    // No commit yet.
    let f = Fixture::new(&[]);
    write(&f.root, "a/new.txt", "1");
    run(async {
        let before = state(&f.root);
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
        assert_eq!(state(&f.root), before);
        git(&tree.root, &["status"]);
    });

    let f = Fixture::new(&FILES);
    for i in 0..5 {
        write(&f.root, "a.txt", format!("{i}"));
        git(&f.root, &["commit", "-qam", "next"]);
    }
    run(async {
        // Detached HEAD.
        git(&f.root, &["checkout", "-q", "HEAD~2"]);
        write(&f.root, "a.txt", "dirty");
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
        drop(tree);
        git(&f.root, &["checkout", "-qf", "main"]);

        // Shallow clone.
        let url = format!("file://{}", f.root.to_string_lossy().replace('\\', "/"));
        let url = if cfg!(windows) {
            url.replace("file://", "file:///")
        } else {
            url
        };
        git(&f.dir.0, &["clone", "-q", "--depth=2", &url, "shallow"]);
        let shallow = f.dir.0.join("shallow");
        write(&shallow, "a.txt", "dirty in the shallow clone");
        let before = state(&shallow);
        let tree = f.job(&shallow).await;
        assert_eq!(sent(&tree.root, &[]), sent(&shallow, &[]));
        assert_eq!(state(&shallow), before);
        drop(tree);

        // Clones that borrow objects or leave them with the remote.
        git(&f.root, &["config", "uploadpack.allowFilter", "true"]);
        git(&f.dir.0, &["clone", "-q", "--shared", "origin", "shared"]);
        git(
            &f.dir.0,
            &["clone", "-q", "--filter=blob:none", &url, "partial"],
        );
        for name in ["shared", "partial"] {
            let clone = f.dir.0.join(name);
            write(&clone, "a.txt", name);
            let before = state(&clone);
            let tree = f.job(&clone).await;
            assert_eq!(sent(&tree.root, &[]), sent(&clone, &[]));
            assert_eq!(state(&clone), before);
        }

        // Sparse checkout: what is not there does not arrive.
        git(
            &f.root,
            &["sparse-checkout", "set", "--cone", "--sparse-index", "dir"],
        );
        assert!(f.root.join("dir/b.txt").exists());
        let before = state(&f.root);
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
        assert_eq!(state(&f.root), before);
        drop(tree);
        git(
            &f.root,
            &["sparse-checkout", "set", "--no-cone", "/dir/c.txt"],
        );
        assert!(!f.root.join("dir/b.txt").exists());
        write(&f.root, "dir/c.txt", "modified in a sparse checkout");
        let before = state(&f.root);
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
        assert_eq!(state(&f.root), before);
        drop(tree);
        git(&f.root, &["checkout", "-qf", "HEAD"]);
        git(&f.root, &["sparse-checkout", "disable"]);

        // In the middle of a conflict.
        git(&f.root, &["checkout", "-qb", "other", "HEAD~1"]);
        write(&f.root, "a.txt", "theirs");
        git(&f.root, &["commit", "-qam", "theirs"]);
        assert!(try_git(&f.root, &["merge", "main"]).is_err());
        let before = state(&f.root);
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
        assert!(
            fs::read_to_string(tree.root.join("a.txt"))
                .unwrap()
                .contains("<<<<")
        );
        assert_eq!(state(&f.root), before);
    });
}

#[test]
fn line_endings_follow_the_users_settings() {
    let f = Fixture::new(&[
        ("text", "1\n2\n"),
        ("other", "x\n"),
        ("crlf.bat", "x\r\n"),
        (".gitattributes", "*.bat -text\n"),
    ]);
    git(&f.root, &["config", "core.autocrlf", "true"]);
    git(&f.root, &["config", "core.safecrlf", "true"]);
    write(&f.root, "text", "1\r\n2\r\n");
    write(&f.root, "new", "1\r\nmixed\n");
    run(async {
        let before = state(&f.root);
        let (snapshot, _) = send(&f.cache, &f.root).await;
        let tree = checkout(&f.cache, &snapshot).await.unwrap();
        let read = |n: &str| fs::read_to_string(tree.root.join(n)).unwrap();
        assert_eq!(read("text"), "1\n2\n");
        assert_eq!(read("new"), "1\nmixed\n");
        assert_eq!(read("crlf.bat"), "x\r\n");
        assert_eq!(state(&f.root), before);
    });
}

#[test]
fn a_change_right_after_git_add_is_seen() {
    // Same size and same second as the index: only the index's own time shows that git must look closer.
    let f = Fixture::new(&[("a", "0")]);
    let into_second = || {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_millis()
    };
    std::thread::sleep(Duration::from_millis(1000 - u64::from(into_second())));
    write(&f.root, "a", "1");
    git(&f.root, &["add", "a"]);
    write(&f.root, "a", "2");
    // A copy of the index that is made now must not look younger.
    std::thread::sleep(Duration::from_millis(1100));
    run(async {
        let tree = f.job(&f.root).await;
        assert_eq!(fs::read_to_string(tree.root.join("a")).unwrap(), "2");
    });
}

#[test]
fn what_cannot_be_sent_says_why() {
    #[track_caller]
    fn refused(root: &Path, why: &str) {
        let before = state(root);
        match run(Source::open(root)) {
            Err(Error::Unsupported(e)) => assert!(e.contains(why), "{e}"),
            other => panic!("{other:?}"),
        }
        assert_eq!(state(root), before);
    }
    let f = Fixture::new(&FILES);
    let lib = f.dir.0.join("lib");
    git(&f.dir.0, &["clone", "-q", "origin", "lib"]);

    write(&f.root, "nested/x", "x");
    git(&f.root.join("nested"), &["init", "-q"]);
    refused(&f.root, "nested is another git repository");
    fs::remove_dir_all(f.root.join("nested")).unwrap();

    git(&f.root, &["worktree", "add", "-q", "inner"]);
    run(Source::open(&f.root)).unwrap(); // another worktree of the same repository is just left out

    git(&f.root, &["submodule", "add", "-q", "../lib", "sub"]);
    refused(&f.root, "submodules cannot be sent yet (sub)");

    write(&lib, ".gitattributes", "*.bin filter=lfs diff=lfs\n");
    run(Source::open(&lib)).unwrap(); // no such file
    write(&lib, "big.bin", "x");
    refused(&lib, "Git LFS cannot be sent yet (big.bin)");

    write(&lib, ".gitattributes", "*.bin filter=mine\n");
    run(Source::open(&lib)).unwrap(); // not set up here, so git ignores it
    git(
        &lib,
        &["config", "filter.mine.clean", "echo ran >>ran; cat"],
    );
    refused(&lib, "git filter \"mine\"");
    assert!(!lib.join("ran").exists());

    fs::create_dir(f.dir.0.join("plain")).unwrap();
    refused(&f.dir.0.join("plain"), "is not in a git working tree");
    refused(&f.root.join(".git"), "is not in a git working tree");
}

#[test]
fn a_failed_or_cancelled_pack_changes_nothing() {
    let f = Fixture::new(&FILES);
    make_dirty(&f.root);
    write(&f.root, "big", noise(3 << 20, 1));
    let before = state(&f.root);
    run(async {
        let source = Source::open(&f.root).await.unwrap();
        for bytes in [0, 100, 100_000] {
            source.pack(&[], &mut Broken(bytes)).await.unwrap_err();
        }
        let mut cancelled = 0;
        for ms in (0..200).step_by(7) {
            let mut out = Vec::new();
            let r = timeout(Duration::from_millis(ms), source.pack(&[], &mut out)).await;
            cancelled += usize::from(r.is_err());
        }
        assert!(cancelled > 3);
        // Names from the network that are not ours to look up.
        for odd in [
            "--all",
            "HEAD",
            "^main",
            "0123456789012345678901234567890123456789",
        ] {
            source.pack(&[odd.into()], &mut Vec::new()).await.unwrap();
        }
    });
    no_scratch(&f.root);
    assert_eq!(state(&f.root), before);
}

#[test]
fn other_git_commands_may_run_meanwhile() {
    let f = Fixture::new(&FILES);
    for i in 0..300 {
        write(&f.root, &format!("many/{i}"), noise(2000, i));
    }
    let root = f.root.clone();
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let user = std::thread::spawn(move || {
        let mut n = 0;
        while stopped.try_recv().is_err() {
            write(&root, "a.txt", format!("{n}"));
            git(&root, &["add", "-A"]);
            git(&root, &["status"]);
            git(&root, &["commit", "-qm", "more"]);
            n += 1;
        }
        n
    });
    run(async {
        for _ in 0..8 {
            let tree = f.job(&f.root).await;
            assert_eq!(
                fs::read(tree.root.join("many/299")).unwrap(),
                noise(2000, 299)
            );
        }
    });
    stop.send(()).unwrap();
    assert!(user.join().unwrap() > 1);
    assert_eq!(git(&f.root, &["status", "--porcelain"]), "");
    git(&f.root, &["fsck", "--strict"]);
}

#[test]
fn only_what_is_missing_is_sent() {
    let f = Fixture::new(&FILES);
    write(&f.root, "asset", noise(1 << 20, 1));
    git(&f.root, &["add", "-A"]);
    git(&f.root, &["commit", "-qm", "asset"]);
    run(async {
        let (first, bytes) = send(&f.cache, &f.root).await;
        assert!(bytes > 1 << 20);
        let (again, bytes) = send(&f.cache, &f.root).await;
        assert_eq!(again, first);
        assert!(bytes < 1000, "{bytes} for nothing new");

        write(&f.root, "a.txt", "changed");
        git(&f.root, &["commit", "-qam", "changed"]);
        write(&f.root, "a.txt", "changed again");
        let (_, bytes) = send(&f.cache, &f.root).await;
        assert!(bytes < 2000, "{bytes} for one file");

        // A big file that is not committed is sent once.
        write(&f.root, "data", noise(1 << 20, 2));
        let (_, bytes) = send(&f.cache, &f.root).await;
        assert!(bytes > 1 << 20);
        write(&f.root, "a.txt", "changed once more");
        let (_, bytes) = send(&f.cache, &f.root).await;
        assert!(bytes < 2000, "{bytes} with a big untracked file");

        // The worker knows only a commit of another branch.
        git(&f.root, &["checkout", "-qfb", "feat", "HEAD~1"]);
        fs::remove_file(f.root.join("data")).unwrap();
        write(&f.root, "b.txt", "b");
        git(&f.root, &["add", "b.txt"]);
        git(&f.root, &["commit", "-qm", "on a new branch"]);
        let (snapshot, bytes) = send(&f.cache, &f.root).await;
        assert!(bytes < 2000, "{bytes} for a new branch");
        let tree = checkout(&f.cache, &snapshot).await.unwrap();
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));

        // Many small packs are joined.
        for i in 0..40 {
            write(&f.root, "b.txt", format!("{i}"));
            send(&f.cache, &f.root).await;
        }
        let packs = f
            .dir
            .0
            .join("cache")
            .join(&snapshot.repo_id)
            .join("git/objects/pack");
        assert!(fs::read_dir(packs).unwrap().count() < 100);
        drop(tree);
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
    });
}

#[test]
fn the_offer_to_the_worker_has_a_limit() {
    let f = Fixture::new(&[]);
    for i in 0..300 {
        let file = fs::File::create(f.root.join(format!("{i}"))).unwrap();
        file.set_len((300 << 10) + i).unwrap();
    }
    let offered = run(Source::open(&f.root)).unwrap().recent.len();
    assert!((1..=256).contains(&offered), "{offered}");
}

#[test]
fn a_warm_tree_keeps_what_did_not_change() {
    let f = Fixture::new(&FILES);
    run(async {
        let tree = f.job(&f.root).await;
        let root = tree.root.clone();
        let first = times(&root, &sent(&root, &[]));
        // What a job leaves behind.
        write(&root, "dist/cache", "ignored, kept");
        write(&root, "node_modules/p/index.js", "kept");
        write(&root, "leftover/x", "untracked");
        write(&root, "dir/c.txt", "broken by the job");
        fs::remove_file(root.join("old.txt")).unwrap();
        fs::remove_dir_all(root.join(".git")).unwrap();
        assert_eq!(f.cache.warm(), [""; 0]);
        drop(tree);
        assert_eq!(f.cache.warm().len(), 1);

        write(&f.root, "dir/b.txt", "changed");
        fs::remove_file(f.root.join("gone.txt")).unwrap();
        // File times are only as fine as the clock.
        std::thread::sleep(Duration::from_millis(30));
        let tree = f.job(&f.root).await;
        assert_eq!(tree.root, root);
        assert_eq!(sent(&root, &["dist/", "node_modules/"]), sent(&f.root, &[]));
        assert!(root.join("dist/cache").exists());
        assert!(root.join("node_modules/p/index.js").exists());
        assert!(!root.join("leftover").exists());
        let second = times(&root, &sent(&root, &[]));
        for (name, time) in &second {
            let rewritten = ["b.txt", "c.txt", "old.txt"]
                .iter()
                .any(|n| name.contains(n));
            if let Some(before) = first.get(name) {
                assert_eq!(before != time, rewritten, "{name}");
            }
        }
    });
}

#[test]
fn trees_are_exclusive_and_waiting_works() {
    let f = Fixture::new(&FILES);
    run(async {
        let a = f.job(&f.root).await;
        let b = f.job(&f.root).await;
        assert_ne!(a.root, b.root);
        let (snapshot, _) = send(&f.cache, &f.root).await;
        let mut third = Box::pin(checkout(&f.cache, &snapshot));
        assert!(
            timeout(Duration::from_millis(300), &mut third)
                .await
                .is_err()
        );
        let free = b.root.clone();
        drop(b);
        let c = timeout(Duration::from_secs(20), third)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c.root, free);
        drop(a);
    });
}

#[cfg(unix)]
#[test]
fn a_linked_node_modules_stays_behind() {
    // Agents link it from the main checkout. "node_modules/" in .gitignore does not cover a link.
    let f = Fixture::new(&[(".gitignore", "node_modules/\n"), ("a", "1")]);
    std::os::unix::fs::symlink("/nowhere/node_modules", f.root.join("node_modules")).unwrap();
    run(async {
        let tree = f.job(&f.root).await;
        assert!(fs::symlink_metadata(tree.root.join("node_modules")).is_err());
    });
}

#[test]
fn a_cache_deleted_by_hand_starts_again() {
    let f = Fixture::new(&FILES);
    run(async {
        let id = send(&f.cache, &f.root).await.0.repo_id;
        drop(f.job(&f.root).await);
        eventually("the cache can be deleted", || {
            let repo = f.dir.0.join("cache").join(&id);
            fs::remove_dir_all(&repo).is_ok() || !repo.exists()
        });
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
    });
}

#[test]
fn a_tree_left_in_the_middle_is_not_used_again() {
    let f = Fixture::new(&FILES);
    for i in 0..400 {
        write(&f.root, &format!("many/{i}"), "1");
    }
    run(async {
        let (one, _) = send(&f.cache, &f.root).await;
        for i in 0..400 {
            write(&f.root, &format!("many/{i}"), "2");
        }
        fs::remove_file(f.root.join("many/0")).unwrap();
        let (two, _) = send(&f.cache, &f.root).await;
        let want = sent(&f.root, &[]);
        for ms in (0..60).step_by(3) {
            drop(checkout(&f.cache, &one).await.unwrap());
            let _ = timeout(Duration::from_millis(ms), checkout(&f.cache, &two)).await;
            let tree = checkout(&f.cache, &two).await.unwrap();
            assert_eq!(sent(&tree.root, &[]), want, "cancelled after {ms} ms");
        }

        // A daemon that dies during a job, and with trees half made.
        let tree = checkout(&f.cache, &two).await.unwrap();
        write(&tree.root, "dist/marker", "x");
        write(&tree.root, "many/0", "half moved");
        std::mem::forget(tree);
        let again = Cache::open(&f.dir.0.join("cache"), &limits(2, 1 << 30)).unwrap();
        for _ in 0..2 {
            let tree = checkout(&again, &two).await.unwrap();
            assert_eq!(sent(&tree.root, &[]), want);
            std::mem::forget(tree);
        }

        // One that stopped properly keeps its warm trees.
        let third = Cache::open(&f.dir.0.join("cache"), &limits(2, 1 << 30)).unwrap();
        assert!(third.warm().is_empty());
        let tree = checkout(&third, &two).await.unwrap();
        write(&tree.root, "dist/marker", "x");
        drop(tree);
        let fourth = Cache::open(&f.dir.0.join("cache"), &limits(2, 1 << 30)).unwrap();
        assert_eq!(fourth.warm(), std::slice::from_ref(&two.repo_id));
        let tree = checkout(&fourth, &two).await.unwrap();
        assert!(tree.root.join("dist/marker").exists());
    });
}

#[test]
fn bad_packs_and_names_are_refused() {
    let f = Fixture::new(&FILES);
    run(async {
        let source = Source::open(&f.root).await.unwrap();
        let mut pack = Vec::new();
        let snapshot = source.pack(&[], &mut pack).await.unwrap();
        let id = &source.repo_id;
        f.cache
            .receive(id, &mut &b"not a pack at all, but long enough"[..])
            .await
            .unwrap_err();
        f.cache.receive(id, &mut &b""[..]).await.unwrap_err();
        f.cache
            .receive(id, &mut &pack[..pack.len() / 2])
            .await
            .unwrap_err();
        assert!(f.cache.have(id, &source.recent).await.unwrap().is_empty());
        for bad in [
            "..",
            "../x-0123456789abcdef",
            "",
            "--upload-pack=x-0123456789abcdef",
        ] {
            f.cache.receive(bad, &mut &pack[..]).await.unwrap_err();
            assert!(f.cache.have(bad, &source.recent).await.unwrap().is_empty());
        }
        f.cache.receive(id, &mut &pack[..]).await.unwrap();
        assert_eq!(
            f.cache.have(id, &source.recent).await.unwrap(),
            source.recent
        );
        assert!(
            f.cache
                .have(id, &["--all".into(), "HEAD".into()])
                .await
                .unwrap()
                .is_empty()
        );

        for (commit, rel_dir) in [
            ("--output=x", "."),
            ("HEAD", "."),
            ("0123456789012345678901234567890123456789", "."),
            (&snapshot.commit, "../.."),
            (&snapshot.commit, "/etc"),
            (&snapshot.commit, "a.txt"),
        ] {
            let bad = Snapshot {
                commit: commit.into(),
                rel_dir: rel_dir.into(),
                ..snapshot.clone()
            };
            assert!(
                checkout(&f.cache, &bad).await.is_err(),
                "{commit} {rel_dir}"
            );
        }
        // None of that keeps a tree.
        let a = checkout(&f.cache, &snapshot).await.unwrap();
        let b = checkout(&f.cache, &snapshot).await.unwrap();
        assert_eq!(sent(&b.root, &[]), sent(&f.root, &[]));
        drop((a, b));
        eventually("nothing temporary is left", || {
            fs::read_dir(f.dir.0.join("cache")).unwrap().count() == 1
                && fs::read_dir(f.dir.0.join("cache").join(id))
                    .unwrap()
                    .count()
                    == 3
        });
    });
}

#[test]
fn the_cache_stays_under_its_limit() {
    let f = Fixture::new(&FILES);
    let dir = f.dir.0.join("small");
    run(async {
        let cache = Cache::open(&dir, &limits(1, 6 << 20)).unwrap();
        let mut ids = Vec::new();
        for i in 0..4 {
            let root = f.dir.0.join(format!("r{i}"));
            fs::create_dir(&root).unwrap();
            git(&root, &["init", "-q"]);
            // One MB in the mirror and one in the tree.
            write(&root, "data", noise(1 << 20, 100 + i));
            let (snapshot, _) = send(&cache, &root).await;
            drop(checkout(&cache, &snapshot).await.unwrap());
            eventually("the tree was measured", || {
                fs::read_to_string(dir.join(&snapshot.repo_id).join("1/ready"))
                    .is_ok_and(|t| !t.contains("\"bytes\":0"))
            });
            ids.push(snapshot.repo_id);
        }
        eventually("the oldest is gone", || !dir.join(&ids[0]).exists());
        let mut warm = cache.warm();
        warm.sort();
        let mut last = ids[2..].to_vec();
        last.sort();
        assert_eq!(warm, last);

        // A tree in use is never taken away.
        drop(cache);
        let cache = Cache::open(&dir, &limits(1, 1)).unwrap();
        assert!(cache.warm().is_empty());
        let (snapshot, _) = {
            let cache = Cache::open(&dir, &limits(1, 1 << 30)).unwrap();
            send(&cache, &f.root).await
        };
        let cache = Cache::open(&dir, &limits(1, 1 << 30)).unwrap();
        let tree = checkout(&cache, &snapshot).await.unwrap();
        assert!(tree.root.join("a.txt").exists());
    });
}

/// How often setup ran in this tree. The file is ignored, so it stays.
fn runs(tree: &Tree) -> usize {
    fs::read_to_string(tree.root.join("runs.ignored"))
        .unwrap_or_default()
        .lines()
        .count()
}

#[test]
fn setup_runs_only_when_its_files_change() {
    let settings = "setup = 'echo run>>runs.ignored'\nsetup_key = ['deps.lock']\n";
    let f = Fixture::new(&[
        (".gitignore", "*.ignored\n"),
        (".dacq.toml", settings),
        ("deps.lock", "1"),
        ("a", "1"),
    ]);
    run(async {
        assert_eq!(runs(&f.job(&f.root).await), 1);
        write(&f.root, "a", "2");
        assert_eq!(runs(&f.job(&f.root).await), 1);
        write(&f.root, "deps.lock", "2");
        assert_eq!(runs(&f.job(&f.root).await), 2);

        // A failure is an error, says so, and is not remembered.
        write(
            &f.root,
            ".dacq.toml",
            settings.replace("runs.ignored'", "runs.ignored&&exit 3'"),
        );
        let (snapshot, _) = send(&f.cache, &f.root).await;
        for _ in 0..2 {
            let e = checkout(&f.cache, &snapshot)
                .await
                .err()
                .unwrap()
                .to_string();
            assert!(e.contains("failed with exit code 3"), "{e}");
        }
        write(&f.root, ".dacq.toml", settings);
        assert_eq!(runs(&f.job(&f.root).await), 5);
    });
}

#[test]
fn npm_installs_once() {
    let npm = if cfg!(windows) { "npm.cmd" } else { "npm" };
    if Command::new(npm).arg("--version").output().is_err() {
        eprintln!("skipped: npm is not installed");
        return;
    }
    let lock = r#"{"name":"x","lockfileVersion":3,"packages":{"":{"name":"x"}}}"#;
    let f = Fixture::new(&[
        ("web/package.json", r#"{"name":"x"}"#),
        ("web/package-lock.json", lock),
        ("web/src/a.js", "1"),
    ]);
    run(async {
        let install = async || {
            let (snapshot, _) = send(&f.cache, &f.root.join("web/src")).await;
            let (tree, log) = checkout_and_log(&f.cache, &snapshot).await;
            (
                tree.unwrap_or_else(|e| panic!("{e}: {log}")),
                log.contains("dependencies: npm ci"),
            )
        };
        assert!(install().await.1);
        write(&f.root, "web/src/a.js", "2");
        let (tree, again) = install().await;
        assert!(!again);
        // A job that removes the packages, or reinstalls them, takes the record along.
        fs::remove_dir_all(tree.root.join("web/node_modules")).unwrap();
        drop(tree);
        assert!(install().await.1);
        write(&f.root, "web/package-lock.json", format!("{lock}\n"));
        assert!(install().await.1);
    });
}

/// Drops `work` as soon as `started` is true, however long a busy machine needs for that.
async fn cancel_when<T>(work: impl Future<Output = T>, started: impl Fn() -> bool) {
    let watch = async {
        while !started() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let either = async {
        tokio::select! {
            _ = work => panic!("it ended by itself"),
            () = watch => {}
        }
    };
    timeout(Duration::from_secs(60), either)
        .await
        .expect("it starts");
}

#[test]
fn a_cancelled_setup_ends_everything_it_started() {
    // Something in the background that shows whether it is alive, as an install script might leave.
    let beat = if cfg!(windows) {
        "for /l %i in (1,1,600) do (echo beat>>..\\..\\..\\beat&ping -n 1 -w 50 127.0.0.1>nul)"
    } else {
        "(while :; do echo beat>>../../../beat; sleep 0.05; done) & sleep 60"
    };
    let f = Fixture::new(&[("a", "1")]);
    write(&f.root, ".dacq.toml", format!("setup = '{beat}'\n"));
    let beats = || fs::metadata(f.dir.0.join("cache/beat")).map_or(0, |m| m.len());
    run(async {
        let (snapshot, _) = send(&f.cache, &f.root).await;
        cancel_when(checkout(&f.cache, &snapshot), || beats() > 0).await;
        std::thread::sleep(Duration::from_millis(500));
        let after = beats();
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(beats(), after, "it still runs");

        // The next job does not believe that the setup was done.
        let (tx, _rx) = mpsc::channel(100);
        cancel_when(f.cache.checkout(&snapshot, tx), || beats() > after).await;
        write(&f.root, ".dacq.toml", "setup = ''");
        let tree = f.job(&f.root).await;
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[]));
    });
}

#[test]
fn setup_output_is_passed_on() {
    let f = Fixture::new(&[(".dacq.toml", "setup = 'echo out&&echo err>&2'\n")]);
    run(async {
        let (snapshot, _) = send(&f.cache, &f.root).await;
        let (tx, mut rx) = mpsc::channel(100);
        f.cache.checkout(&snapshot, tx).await.unwrap();
        let (mut out, mut err) = (String::new(), String::new());
        while let Some(o) = rx.recv().await {
            match o {
                Output::Stdout(b) => out += &String::from_utf8(b).unwrap(),
                Output::Stderr(b) => err += &String::from_utf8(b).unwrap(),
            }
        }
        assert_eq!(out.trim(), "out");
        assert!(
            err.contains("installing dependencies: echo out") && err.trim().ends_with("err"),
            "{err}"
        );
    });
}

#[test]
fn ignored_files_can_be_included() {
    let f = Fixture::new(&[(".gitignore", ".env*\n.dacq.toml\ndata/\n"), ("a", "1")]);
    write(
        &f.root,
        ".dacq.toml",
        "include = ['.env.test', 'data', 'missing/*']\n",
    );
    write(&f.root, ".env.test", "x");
    write(&f.root, ".env.production", "secret");
    write(&f.root, "data/big", noise(1 << 20, 7));
    run(async {
        let (snapshot, _) = send(&f.cache, &f.root).await;
        let tree = checkout(&f.cache, &snapshot).await.unwrap();
        assert_eq!(sent(&tree.root, &[]), sent(&f.root, &[".env.production"]));
        drop(tree);
        write(&f.root, "a", "2");
        let (_, bytes) = send(&f.cache, &f.root).await;
        assert!(bytes < 2000, "{bytes} although the worker has the data");
        // No longer included, no longer there.
        write(&f.root, ".dacq.toml", "");
        let tree = f.job(&f.root).await;
        assert!(!tree.root.join(".env.test").exists() && !tree.root.join("data").exists());
        drop(tree);
        write(&f.root, ".dacq.toml", "include = ['../secret']\n");
        let e = Source::open(&f.root).await.unwrap_err().to_string();
        assert!(e.contains("must stay inside"), "{e}");
    });
}

#[test]
fn clones_share_an_id_and_credentials_stay_out() {
    let f = Fixture::new(&FILES);
    let open = || run(Source::open(&f.root)).unwrap();
    let without_remote = open().repo_id;
    git(&f.dir.0, &["clone", "-q", "origin", "clone"]);
    // The clone's remote is a directory, which means nothing elsewhere. The first commit does.
    assert_eq!(
        run(Source::open(&f.dir.0.join("clone"))).unwrap().repo_id,
        without_remote
    );

    git(
        &f.root,
        &["remote", "add", "upstream", "git@github.com:Me/Thing.git"],
    );
    let id = open().repo_id;
    assert!(id.starts_with("thing-"), "{id}");
    git(
        &f.root,
        &[
            "remote",
            "add",
            "origin",
            "https://me:s3cret@GitHub.com/me/thing",
        ],
    );
    let source = open();
    assert_eq!(source.repo_id, id);
    assert!(!format!("{source:?}").contains("s3cret"));
    git(
        &f.root,
        &["config", "url.https://github.com/.insteadOf", "gh:"],
    );
    git(&f.root, &["remote", "set-url", "origin", "gh:me/thing"]);
    assert_eq!(open().repo_id, id);
}

#[test]
fn outputs_come_back() {
    let f = Fixture::new(&[
        ("web/src.txt", "1"),
        ("web/snap.txt", "1"),
        (".gitignore", "dist/\n"),
    ]);
    run(async {
        let tree = f.job(&f.root.join("web")).await;
        write(&tree.dir, "dist/a.js", "a");
        write(&tree.dir, "dist/deep/b.bin", noise(300_000, 3));
        write(&tree.dir, "snap.txt", "2");
        write(&tree.root, "elsewhere/dist/x", "not asked for");
        #[cfg(unix)]
        {
            fs::set_permissions(
                tree.dir.join("dist/a.js"),
                std::os::unix::fs::PermissionsExt::from_mode(0o775),
            )
            .unwrap();
            std::os::unix::fs::symlink("deep/b.bin", tree.dir.join("dist/latest")).unwrap();
            std::os::unix::fs::symlink("/etc/passwd", tree.dir.join("dist/outside")).unwrap();
        }
        // Edited by the user while the job ran.
        write(&f.root, "web/src.txt", "edited");
        write(&f.root, "web/dist/a.js", "an older result");
        let mut tar = Vec::new();
        let globs = ["dist".into(), "*.txt".into()];
        tree.collect(&globs, &mut tar).await.unwrap();
        extract(&mut &tar[..], &f.root, &globs, "web")
            .await
            .unwrap();

        let read = |n: &str| fs::read(f.root.join(n)).unwrap();
        assert_eq!(read("web/dist/a.js"), b"a");
        assert_eq!(read("web/dist/deep/b.bin"), noise(300_000, 3));
        assert_eq!(read("web/snap.txt"), b"2");
        assert_eq!(read("web/src.txt"), b"edited");
        assert!(!f.root.join("elsewhere").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |n: &str| f.root.join(n).metadata().unwrap().permissions().mode();
            assert!(mode("web/dist/a.js") & 0o100 != 0 && mode("web/dist/deep/b.bin") & 0o111 == 0);
            assert_eq!(read("web/dist/latest"), noise(300_000, 3));
            assert!(fs::symlink_metadata(f.root.join("web/dist/outside")).is_err());
        }
        tree.collect(&["../dist".into()], &mut Vec::new())
            .await
            .unwrap_err();
        tree.collect(&["dist".into()], &mut Broken(1000))
            .await
            .unwrap_err();

        // Cut anywhere, a stream leaves whole files or none.
        for cut in [100, 600, 5000, 200_000] {
            let to = f.dir.0.join(format!("cut{cut}"));
            fs::create_dir(&to).unwrap();
            assert!(extract(&mut &tar[..cut], &to, &globs, "web").await.is_err());
            assert!(!to.join("web/dist/deep/b.bin").exists());
            assert!(!format!("{:?}", contents(&to)).contains(".dacq-tmp"));
        }
    });
}

/// Written by hand, as the tar crate would not.
fn entry(name: &str, kind: tar::EntryType, target: &str) -> Vec<u8> {
    let file = kind.is_file();
    let mut h = tar::Header::new_gnu();
    h.as_old_mut().name[..name.len()].copy_from_slice(name.as_bytes());
    h.as_old_mut().linkname[..target.len()].copy_from_slice(target.as_bytes());
    h.set_entry_type(kind);
    h.set_mode(0o644);
    h.set_size(if file { 4 } else { 0 });
    h.set_cksum();
    let mut bytes = h.as_bytes().to_vec();
    if file {
        bytes.extend(b"evil");
        bytes.resize(1024, 0);
    }
    bytes
}

/// A worker may only send what `--pull` asked for, whatever else it would like to write here.
#[test]
fn files_that_nobody_asked_for_are_refused() {
    use tar::EntryType::{Directory, Regular, Symlink};
    let dir = Dir::new();
    let globs = ["dist/**".into(), "*.xml".into()];
    let asked = [
        entry("web/dist/a.js", Regular, ""),
        entry("web/report.xml", Regular, ""),
    ]
    .concat();
    let end = vec![0; 1024];
    run(async {
        let root = dir.0.join("fine");
        fs::create_dir(&root).unwrap();
        let tar = [&asked[..], &end].concat();
        extract(&mut &tar[..], &root, &globs, "web").await.unwrap();
        assert_eq!(contents(&root).len(), 2);

        for (i, extra) in [
            entry("web/src/main.rs", Regular, ""),
            entry("web/package.json", Regular, ""),
            entry("web/deep/report.xml", Regular, ""),
            entry("web/distant", Regular, ""),
            entry("web/dist/node_modules/x.js", Regular, ""),
            entry("dist/a.js", Regular, ""), // right name, wrong directory
            entry("report.xml", Regular, ""),
            entry(".bashrc", Regular, ""),
            entry("web/src", Symlink, "dist"),
            entry("web/src", Directory, ""),
            entry("web/src/", Directory, ""),
            entry("web/dist/empty", Directory, ""),
        ]
        .into_iter()
        .enumerate()
        {
            let root = dir.0.join(format!("extra{i}"));
            fs::create_dir(&root).unwrap();
            let tar = [&asked[..], &extra, &end].concat();
            let e = extract(&mut &tar[..], &root, &globs, "web").await;
            let e = e.unwrap_err().to_string();
            assert!(e.contains("refused"), "{i}: {e}");
            assert_eq!(contents(&root), contents(&dir.0.join("fine")), "{i}: {e}");
        }
        // Nothing asked for, nothing taken.
        let root = dir.0.join("none");
        fs::create_dir(&root).unwrap();
        extract(&mut &asked[..], &root, &[], ".").await.unwrap_err();
        assert!(contents(&root).is_empty());
    });
}

#[test]
fn extract_refuses_to_leave_the_directory() {
    use tar::EntryType::{Fifo, Link, Regular, Symlink};
    let all = ["**".into()];
    let dir = Dir::new();
    let root = dir.0.join("root");
    fs::create_dir(&root).unwrap();
    write(&dir.0, "victim", "safe");
    let absolute = dir.0.join("victim");
    let absolute = absolute.to_str().unwrap();
    let mut cases = vec![
        entry("../victim", Regular, ""),
        entry(absolute, Regular, ""),
        entry("a/../../victim", Regular, ""),
        entry(".git/hooks/pre-commit", Regular, ""),
        entry("l", Symlink, "../victim"),
        entry("l", Symlink, absolute),
        entry("l", Symlink, "x/../../victim"),
        entry("l", Link, "../victim"),
        entry("l", Link, "a"),
        entry("p", Fifo, ""),
    ];
    if cfg!(windows) {
        for name in ["NUL", "com1.txt", "a:stream", r"..\victim", r"C:\x", "dot."] {
            cases.push(entry(name, Regular, ""));
        }
    }
    run(async {
        for case in &cases {
            let e = extract(&mut &case[..], &root, &all, ".")
                .await
                .unwrap_err()
                .to_string();
            assert!(e.contains("refused"), "{e}");
        }
        #[cfg(unix)]
        {
            // The user's own link is not followed either, and neither is one from the stream.
            std::os::unix::fs::symlink("..", root.join("up")).unwrap();
            extract(&mut &entry("up/victim", Regular, "")[..], &root, &all, ".")
                .await
                .unwrap_err();
            let two = [entry("s", Symlink, "sub"), entry("s/x", Regular, "")].concat();
            extract(&mut &two[..], &root, &all, ".").await.unwrap_err();
            // A link at the target is replaced, not written through.
            std::os::unix::fs::symlink("../victim", root.join("out")).unwrap();
            extract(&mut &entry("out", Regular, "")[..], &root, &all, ".")
                .await
                .unwrap();
            assert_eq!(fs::read(root.join("out")).unwrap(), b"evil");
        }
    });
    assert_eq!(fs::read(dir.0.join("victim")).unwrap(), b"safe");
}
