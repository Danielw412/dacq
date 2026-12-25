//! Jobs that run on another node with real repositories, on loopback. The fleet's failures are tested in
//! `src/hub`, where a stand-in replaces workspaces, and copying trees in `tests/workspace.rs`.
//!
//! git is slow on Windows, so there are few calls to it here.

use std::{
    fs,
    path::{MAIN_SEPARATOR_STR, Path, PathBuf},
    process::Command,
};

use dacq::{BoxFuture, config, daemon, hub, proto};
use tokio::sync::mpsc;

#[allow(dead_code)]
#[path = "../src/hub/tests/fakes.rs"]
mod fakes;

use daemon::{Output, Relay};
use fakes::{Machine, World, until};
use proto::{JobSpec, State};

fn git(dir: &Path, args: &[&str]) {
    let mut git = Command::new("git");
    git.args(["-c", "user.name=t", "-c", "user.email=t@t"]);
    let out = git.args(args).current_dir(dir).output().unwrap();
    let why = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "git {args:?}: {why}");
}

/// Two nodes, and a repository on the first. Jobs run in its directory `pkg`.
struct Fleet {
    world: World,
    me: Machine,
    other: Machine,
    root: PathBuf,
    pkg: PathBuf,
}

impl Fleet {
    async fn new(setup: &str) -> Fleet {
        let world = World::new().await;
        let me = world.machine("me", 1).await;
        let other = world.machine("other", 1).await;
        // As git names it, but without the \\?\ that Windows puts in front.
        let dir = fs::canonicalize(world.dir.path()).unwrap();
        let dir = dir.to_str().unwrap().trim_start_matches(r"\\?\").to_owned();
        let root = Path::new(&dir).join("project");
        let pkg = root.join("pkg");
        fs::create_dir_all(&pkg).unwrap();
        fs::write(root.join(".gitignore"), "dist\n.env\n").unwrap();
        fs::write(root.join(".dacq.toml"), format!("setup = '{setup}'\n")).unwrap();
        for name in ["edited", "deleted"] {
            fs::write(pkg.join(name), "committed").unwrap();
        }
        git(&root, &["init", "-q"]);
        git(&root, &["add", "."]);
        git(&root, &["commit", "-qm", "one"]);
        Fleet {
            world,
            me,
            other,
            root,
            pkg,
        }
    }

    fn write(&self, name: &str, text: &str) {
        fs::write(self.pkg.join(name), text).unwrap();
    }

    fn spec(&self, argv: &[&str]) -> JobSpec {
        let mut spec = self.me.spec(argv);
        spec.dir = self.pkg.to_str().unwrap().into();
        spec.require.node = Some("other".into());
        spec
    }

    /// Background work may still hold files for a moment.
    async fn delete(self) {
        drop((self.me, self.other));
        self.world.hub_task.abort();
        let dir = self.world.dir.keep();
        until("the directory is deleted", async || {
            fs::remove_dir_all(&dir).is_ok() || !dir.exists()
        })
        .await;
    }
}

#[tokio::test]
async fn a_dirty_repository_goes_there_and_its_output_comes_back() {
    let f = Fleet::new("echo from setup").await;
    f.write("edited", "first");
    f.write("new", "first");
    f.write(".env", "secret");
    fs::remove_file(f.pkg.join("deleted")).unwrap();
    let mut spec = f.spec(&["build", "edited", "new", "deleted", ".env", "dist/app"]);
    spec.pull = vec![["dist", "**"].join(MAIN_SEPARATOR_STR)];
    let ran = f.me.run(spec.clone()).await;
    let pkg = f.pkg.display();
    assert_eq!(
        ran.stdout(),
        format!("edited: first\nnew: first\ndeleted: gone\n.env: gone\ndist/app: gone\nin {pkg}\n"),
        "{ran:?}"
    );
    assert_eq!(ran.code(), Some(0));
    let setup = ran.stderr();
    assert!(setup.contains("installing dependencies"), "{setup}");
    assert!(setup.contains("from setup"), "{setup}");
    let app = f.pkg.join("dist").join("app");
    assert_eq!(fs::read_to_string(&app).unwrap(), "built there");
    assert_eq!(fs::read_to_string(f.pkg.join("edited")).unwrap(), "first");
    assert!(!f.pkg.join("deleted").exists());

    // The tree is warm: what git ignores is still in it, and the setup need not run again.
    until("the hub knows that the tree is ready", async || {
        let fleet = f.me.router.fleet().await.unwrap();
        fleet
            .nodes
            .iter()
            .any(|n| n.node.name == "other" && !n.node.warm_repos.is_empty())
    })
    .await;
    fs::remove_file(&app).unwrap(); // so it cannot come from here
    f.write("edited", "second");
    fs::remove_file(f.pkg.join("new")).unwrap();
    f.write("deleted", "again");
    spec.pull = Vec::new();
    let ran = f.me.run(spec).await;
    assert_eq!(
        ran.stdout(),
        format!(
            "edited: second\nnew: gone\ndeleted: again\n.env: gone\ndist/app: built there\nin {pkg}\n"
        ),
        "{ran:?}"
    );
    assert_eq!(ran.stderr(), "");
    assert!(!app.exists(), "nobody asked for it this time");
    f.delete().await;
}

#[tokio::test]
async fn a_job_cancelled_during_setup_and_one_that_cannot_be_sent() {
    let forever = match cfg!(windows) {
        true => "ping -n 600 127.0.0.1>nul",
        false => "sleep 600",
    };
    let f = Fleet::new(forever).await;
    let (relay, mut rx) = mpsc::channel(1);
    let work = f.me.router.run(f.spec(&["build", "edited"]), None, relay);
    let setup_runs = async {
        let mut seen = Vec::new();
        while let Some(r) = rx.recv().await {
            if let Relay::Output(Output::Stderr(b) | Output::Stdout(b)) = r {
                seen.extend(b);
            }
            if String::from_utf8_lossy(&seen).contains("installing dependencies") {
                return;
            }
        }
        panic!("it ended: {}", String::from_utf8_lossy(&seen));
    };
    tokio::select! {
        r = tokio::time::timeout(fakes::PATIENCE, work) => panic!("{}", r.is_err()),
        () = setup_runs => {}
    }
    // The caller has left.
    until("the worker has cancelled it", async || {
        f.other
            .queue
            .jobs()
            .iter()
            .all(|j| j.state == State::Cancelled)
    })
    .await;
    assert_eq!(f.other.queue.starts(), 0);

    // The next one gets a tree and a slot.
    fs::write(f.root.join(".dacq.toml"), "").unwrap();
    let ran = f.me.run(f.spec(&["build", "edited"])).await;
    assert!(ran.stdout().starts_with("edited: committed\n"), "{ran:?}");
    assert_eq!((ran.code(), f.other.queue.starts()), (Some(0), 1));

    // A submodule, without the work of making a real one.
    let link = format!("160000,{},lib", "a".repeat(40));
    git(&f.root, &["update-index", "--add", "--cacheinfo", &link]);
    let ran = f.me.run(f.spec(&["build", "edited"])).await;
    assert_eq!(ran.local(), "submodules cannot be sent yet (lib)");
    assert_eq!(f.other.queue.jobs().len(), 2);
    f.delete().await;
}
