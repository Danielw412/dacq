//! What works when nothing breaks.

use std::{sync::atomic::Ordering::SeqCst, time::Duration};

use tokio::{sync::mpsc, time::sleep};

use super::fakes::*;
use crate::{
    config::{Config, Paths, Size},
    daemon::{Output, Queue, Relay},
    hub::{Hub, join, net},
    proto::*,
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[tokio::test]
async fn a_job_runs_elsewhere_as_if_it_ran_here() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let other = world.machine("other", 1).await;
    me.queue.set_busy(true);
    until("the hub knows", async || {
        me.router.fleet().await.unwrap().nodes[0].node.heavy_used == 1
    })
    .await;

    let ran = me.run(me.spec(&["pwd"])).await;
    let job = ran.job.as_ref().unwrap();
    assert_eq!((job.state, ran.code()), (State::Exited, Some(0)));
    assert_eq!(job.outcome.unwrap().peak_rss, 7);
    assert_eq!(job.node.as_deref(), Some("other"));
    assert_eq!(
        job.tree, None,
        "a PID of another machine must never look like one of ours"
    );
    assert_eq!(job.spec, me.spec(&["pwd"]));
    assert_eq!(ran.stdout(), format!("in {}\n", me.repo.display()));
    assert_eq!(
        ran.stderr(),
        "npm ci\n",
        "setup is not the command's output"
    );
    let started = Event::Started {
        id: job.id.clone(),
        node: "other".into(),
    };
    assert_eq!(ran.events.last(), Some(&started));

    assert_eq!(me.run(me.spec(&["exit", "3"])).await.code(), Some(3));
    assert_eq!(other.queue.starts(), 2);
    assert!(
        other
            .queue
            .jobs()
            .iter()
            .all(|j| j.origin.as_deref() == Some("me"))
    );

    // With room here, there is no reason to send it.
    me.queue.set_busy(false);
    until("the hub knows", async || {
        me.router.fleet().await.unwrap().nodes[0].node.heavy_used == 0
    })
    .await;
    assert_eq!(
        me.run(me.spec(&["pwd"])).await.local(),
        "this machine has room"
    );
    assert_eq!(other.queue.starts(), 2);
}

#[tokio::test]
async fn output_stays_exact_apart_and_in_order() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let _other = world.machine("other", 1).await;
    let mut spec = me.spec(&["mixed"]);
    spec.require.node = Some("other".into());
    let ran = me.run(spec).await;

    // Pieces may be split or joined on the way, but only within one stream.
    let join = |pieces: Vec<(bool, Vec<u8>)>| {
        let mut runs: Vec<(bool, Vec<u8>)> = Vec::new();
        for (stream, bytes) in pieces {
            match runs.last_mut() {
                Some((s, b)) if *s == stream => b.extend(bytes),
                _ => runs.push((stream, bytes)),
            }
        }
        runs
    };
    let got = ran.output.iter().skip(1).map(|o| match o {
        Output::Stdout(b) => (false, b.clone()),
        Output::Stderr(b) => (true, b.clone()),
    });
    assert_eq!(ran.output[0], Output::Stderr(b"npm ci\n".to_vec()));
    assert!(join(got.collect()) == join(mixed()));
}

#[tokio::test]
async fn a_burst_spreads_out_and_the_rest_waits_in_line() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let a = world.machine("a", 2).await;
    let b = world.machine("b", 1).await;
    me.queue.set_busy(true);
    until("the hub knows", async || {
        let fleet = me.router.fleet().await.unwrap();
        fleet
            .nodes
            .iter()
            .any(|n| n.node.name == "me" && n.node.heavy_used == 1)
    })
    .await;
    let release = world.dir.path().join("release");
    let mut spec = me.spec(&["until", release.to_str().unwrap()]);
    spec.label.project = "shop".into();
    spec.label.purpose = "Check login retries".into();
    let check = async {
        until("every slot is used", async || {
            a.queue.starts() + b.queue.starts() == 3
        })
        .await;
        sleep(ms(300)).await; // some heartbeats
        assert_eq!((a.queue.starts(), b.queue.starts()), (2, 1));
        let fleet = me.router.fleet().await.unwrap();
        assert_eq!(fleet.queued, 2);
        assert_eq!(fleet.waiting.len(), 2);
        for waiting in fleet.waiting {
            assert_eq!(waiting.origin, "me");
            assert_eq!(waiting.label, spec.label);
        }
        std::fs::write(&release, "").unwrap();
    };
    let run = || me.run(spec.clone());
    let (r1, r2, r3, r4, r5, ()) = tokio::join!(run(), run(), run(), run(), run(), check);
    let waited = |r: &Ran| matches!(r.events[0], Event::Queued { ref reason, .. } if reason.contains("a, b"));
    let all = [r1, r2, r3, r4, r5];
    assert!(all.iter().all(|r| r.code() == Some(0)), "{all:?}");
    assert_eq!(all.iter().filter(|r| waited(r)).count(), 2, "{all:?}");
    assert_eq!(a.queue.starts() + b.queue.starts(), 5);
    assert_eq!(me.router.fleet().await.unwrap().queued, 0);
}

#[tokio::test]
async fn only_env_pass_travels_and_secrets_stay_out_of_the_fleet_view() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let _strict = world
        .machine_with("strict", 1, |c| c.fleet.env_pass = vec!["CI".into()])
        .await;
    let mut spec = me.spec(&["env"]);
    spec.label.project = "shop".into();
    spec.label.purpose = "Check login retries".into();
    spec.require.node = Some("strict".into());
    let env = [("CI", "yes"), ("NO_COLOR", "mine"), ("API_KEY", "hunter2")];
    spec.env = env.map(|(k, v)| (k.into(), v.into())).to_vec();
    let out = me.run(spec.clone()).await.stdout();
    assert!(out.contains("CI=yes\n"), "{out}");
    assert!(!out.contains("hunter2"));
    assert!(
        !out.contains("NO_COLOR=mine"),
        "the worker does not let it in"
    );

    let release = world.dir.path().join("release");
    spec.argv = vec!["until".into(), release.to_str().unwrap().into()];
    let look = async {
        until("the job shows up", async || {
            let fleet = me.router.fleet().await.unwrap();
            let mut jobs = fleet.nodes.iter().flat_map(|n| &n.node.jobs);
            jobs.any(|j| {
                assert!(j.spec.env.is_empty(), "{j:?}");
                assert_eq!(j.spec.label.project, "shop");
                assert_eq!(j.spec.label.purpose, "Check login retries");
                j.spec.argv[0] == "until"
            })
        })
        .await;
        std::fs::write(&release, "").unwrap();
    };
    tokio::join!(me.run(spec), look);
}

#[tokio::test]
async fn files_come_back() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let _other = world.machine("other", 1).await;
    let big = "x".repeat(300_000);
    me.input(&big);
    let mut spec = me.spec(&["exit", "0"]);
    spec.require.node = Some("other".into());
    spec.pull = vec![["dist", "**"].join(std::path::MAIN_SEPARATOR_STR)]; // as typed here
    assert_eq!(me.run(spec.clone()).await.code(), Some(0));
    let pulled = me.repo.join("../pulled");
    assert!(std::fs::read_to_string(&pulled).unwrap() == big);
    let asked = std::fs::read_to_string(me.repo.join("../asked")).unwrap();
    assert_eq!(asked, format!("{} in sub", spec.pull[0]));

    // The command worked, but whoever goes on now would use old files.
    spec.pull = vec!["bad".into()];
    let ran = me.run(spec.clone()).await;
    assert_eq!(ran.code(), Some(exit::INFRASTRUCTURE));
    assert!(
        ran.stderr()
            .contains("cannot copy files back from other: disk error")
    );
    spec.argv = vec!["exit".into(), "4".into()];
    assert_eq!(me.run(spec.clone()).await.code(), Some(4));

    spec.pull = vec!["../secret".into()];
    assert!(me.run(spec).await.local().contains("inside the repository"));
}

#[tokio::test]
async fn without_a_repository_only_a_named_node_will_do() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let other = world.machine("other", 1).await;
    let mut spec = me.spec(&["ls"]);
    spec.dir = world.dir.path().to_str().unwrap().into();
    assert!(
        me.run(spec.clone())
            .await
            .local()
            .contains("not a git repository")
    );
    spec.require.node = Some("other".into());
    assert_eq!(me.run(spec.clone()).await.stdout(), "0 files");
    let scratch = world.dir.path().join("other/state/scratch");
    until("the directory is gone", async || {
        std::fs::read_dir(&scratch).unwrap().count() == 0
    })
    .await;
    spec.pull = vec!["a".into()];
    assert!(me.run(spec).await.local().contains("--pull needs"));
    assert_eq!(other.queue.starts(), 1);

    // What cannot be copied exactly is not sent at all.
    std::fs::write(me.repo.join("../.gitmodules"), "").unwrap();
    let mut spec = me.spec(&["ls"]);
    spec.require.node = Some("other".into());
    assert!(me.run(spec).await.local().contains("submodules"));
}

#[tokio::test]
async fn a_slow_reader_costs_no_memory_and_loses_nothing() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let other = world.machine("other", 1).await;
    let mut spec = me.spec(&["flood"]);
    spec.require.node = Some("other".into());

    let (relay, mut rx) = mpsc::channel(1);
    let work = me.router.run(spec.clone(), None, relay);
    let read = async {
        until("the command is done", async || {
            other.queue.jobs()[..].iter().any(|j| j.state.is_final())
        })
        .await;
        // Longer than the silence after which a peer counts as lost.
        sleep(net::SILENCE + ms(500)).await;
        let taken = other.queue.read.load(SeqCst) as usize;
        assert!(
            taken < FLOOD / 2,
            "{taken} bytes are on their way to nobody"
        );
        let mut n = 0;
        while let Some(r) = rx.recv().await {
            if let Relay::Output(Output::Stdout(b)) = r {
                assert!(b.iter().all(|b| *b == b'x'));
                n += b.len();
            }
        }
        n
    };
    let (end, n) = tokio::join!(work, read);
    assert!(end.is_ok());
    assert_eq!(n, FLOOD);

    // A caller that leaves while the worker is stuck sending.
    let (relay, rx) = mpsc::channel(1);
    let mut work = me.router.run(spec, None, relay);
    tokio::select! {
        _ = &mut work => panic!("nobody read its output"),
        _ = sleep(ms(500)) => {}
    }
    drop((work, rx));
    until("the worker has let go", async || {
        me.router
            .fleet()
            .await
            .unwrap()
            .nodes
            .iter()
            .all(|n| n.node.jobs.is_empty())
    })
    .await;
}

#[tokio::test]
async fn joining_needs_a_token_a_name_and_an_address() {
    let dir = tempfile::tempdir().unwrap();
    let paths = Paths::under(dir.path());
    let mut config = Config::default();
    config.node.name = "me".into();
    config.fleet.hub = Some("127.0.0.1:1".into());
    config.fleet.accept_remote = true;
    let refused = async |c: &Config| {
        let queue = FakeQueue::new("me", 1);
        format!("{:#}", join(c, &paths, queue).await.err().unwrap())
    };
    assert!(refused(&config).await.contains("no fleet token"));
    let hub = format!("{:#}", Hub::bind(&config, &paths).await.err().unwrap());
    assert!(hub.contains("no fleet token"), "{hub}");
    config.node.name = "../me".into();
    assert!(refused(&config).await.contains("node.name"));
    for hub in ["linuxbox", ":1", "linuxbox:", "linuxbox:http"] {
        config.fleet.hub = Some(hub.into());
        assert!(refused(&config).await.contains("host:port"), "{hub}");
    }
}

#[tokio::test]
async fn files_over_the_limit_are_not_taken() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let small = world
        .machine_with("small", 1, |c| c.workspace.max_cache = Size(100_000))
        .await;
    me.input(&"x".repeat(100_001));
    let mut spec = me.spec(&["pwd"]);
    spec.require.node = Some("small".into());
    let ran = me.run(spec).await;
    assert!(ran.local().contains("more than 97.7 KB"), "{ran:?}");
    assert!(small.queue.jobs().is_empty());
}

#[tokio::test]
async fn statuses_are_cut_down() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let mut spec = me.spec(&[&"é".repeat(5000)]);
    spec.env = vec![("API_KEY".into(), "hunter2".into())];
    let never = Box::new(|_| Box::pin(std::future::pending()) as crate::BoxFuture<_>);
    let id = me.queue.submit(spec, None, Some(never)).unwrap().id;
    until("the hub shows the job", async || {
        let fleet = me.router.fleet().await.unwrap();
        fleet.nodes[0].node.jobs.iter().any(|j| {
            assert!(j.spec.env.is_empty());
            assert_eq!(j.spec.argv[0].chars().count(), 100);
            j.id == id
        })
    })
    .await;
    me.queue.cancel(&id).unwrap();
}
