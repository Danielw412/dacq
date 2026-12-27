use std::sync::atomic::AtomicBool;

use super::*;

/// Sets its flag when it is dropped.
struct Guard(Arc<AtomicBool>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Text of every file below a directory.
fn files(dir: &std::path::Path) -> String {
    let mut text = String::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        text += &if path.is_dir() {
            files(&path)
        } else {
            String::from_utf8_lossy(&std::fs::read(path).unwrap()).into_owned()
        };
    }
    text
}

#[tokio::test(start_paused = true)]
async fn a_submitted_job_and_its_output() {
    let b = bench();
    let id = b
        .submit(&["out:one\n", "err:oops\n", "sleep:60", "out:two\n", "code:4"])
        .await;
    secs(1).await;
    // What there is so far, and then all of it as it comes.
    assert_eq!(
        b.logs(&id, false, None).await,
        ("one\n".into(), "oops\n".into())
    );
    let start = Instant::now();
    let all = ("one\ntwo\n".into(), "oops\n".into());
    assert_eq!(b.logs(&id, true, None).await, all);
    assert_eq!(start.elapsed().as_secs(), 59);
    let job = b.wait(&id).await;
    assert_eq!((job.state, job.outcome.unwrap().code), (State::Exited, 4));
    assert_eq!(b.logs(&id, true, None).await, all);
    assert_eq!(
        b.logs(&id, false, Some(1)).await,
        ("two\n".into(), String::new())
    );

    // The network side reads the same.
    let mut rx = b.daemon.logs(&id, true).unwrap();
    let mut seen = Vec::new();
    while let Some(o) = rx.recv().await {
        seen.push(o);
    }
    assert_eq!(seen[1], Output::Stderr("oops\n".into()));

    let e = b
        .get::<Job>(Request::Wait {
            id: "../../x".into(),
        })
        .await
        .unwrap_err();
    assert!(e.to_string().contains("there is no job"));
    for id in ["../../x", "00000000"] {
        let logs = Request::Logs {
            id: id.into(),
            follow: false,
            tail: None,
        };
        assert!(b.get::<()>(logs).await.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn following_a_job_that_waits() {
    let b = bench();
    let first = b.submit(&["sleep:10"]).await;
    let second = b.submit(&["out:x"]).await;
    let cancelled = b.submit(&["out:never"]).await;
    let start = Instant::now();
    let mut follow = b
        .ask(Request::Logs {
            id: cancelled.clone(),
            follow: true,
            tail: Some(5),
        })
        .await;
    assert_eq!(b.logs(&second, true, None).await.0, "x");
    assert_eq!(start.elapsed().as_secs(), 10);
    b.wait(&first).await;
    b.wait(&cancelled).await;
    assert_eq!(follow.output().await.0, "never");

    // Ends too when the job never gets its turn.
    let holder = b.submit(&["sleep:99"]).await;
    let id = b.submit(&["out:never"]).await;
    let mut follow = b
        .ask(Request::Logs {
            id: id.clone(),
            follow: true,
            tail: None,
        })
        .await;
    secs(1).await;
    b.daemon.cancel(&id).unwrap();
    assert_eq!(follow.output().await.0, "");
    b.daemon.cancel(&holder).unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_stuck_reader_does_not_hold_up_the_job() {
    let b = bench();
    let line = format!("out:{}", "x".repeat(50_000));
    let words: Vec<_> = (0..18).map(|_| &*line).collect();
    let id = b.submit(&words).await;
    let mut stuck = b.dial_with(100);
    let logs = Request::Logs {
        id: id.clone(),
        follow: true,
        tail: None,
    };
    stuck.w.message(&logs).await.unwrap();
    let job = timeout(Duration::from_secs(5), b.wait(&id)).await.unwrap();
    assert_eq!(job.state, State::Exited);
    assert_eq!(b.logs(&id, false, None).await.0.len(), 18 * 50_000);
    // And it still gets everything once it reads again.
    assert_eq!(stuck.output().await.0.len(), 18 * 50_000);
}

#[tokio::test(start_paused = true)]
async fn how_a_job_can_end() {
    let b = bench();
    let mut limited = spec(&["sleep:100"]);
    limited.time_limit_ms = Some(7_000);
    let start = Instant::now();
    let job: Job = b.get(Request::Submit { spec: limited }).await.unwrap();
    let job = b.wait(&job.id).await;
    assert_eq!((job.state, job.outcome.unwrap().code), (State::Exited, 124));
    assert_eq!(start.elapsed().as_secs(), 8);
    assert_eq!(job.reason.unwrap(), "it reached its time limit");

    let id = b.submit(&["sleep:100"]).await;
    secs(1).await;
    let job: Job = b.get(Request::Cancel { id }).await.unwrap();
    assert_eq!(
        (job.state, job.outcome.unwrap().code),
        (State::Cancelled, 130)
    );
    assert!(job.started_ms.is_some());

    let id = b.submit(&["missing"]).await;
    let job = b.wait(&id).await;
    assert_eq!((job.state, job.outcome.unwrap().code), (State::Exited, 125));
    assert!(job.started_ms.is_none());
    assert!(
        b.logs(&id, false, None)
            .await
            .1
            .starts_with("dacq: cannot start missing")
    );

    // A process that got away holds the pipe open. That must not hold the slot for ever.
    let id = b.submit(&["out:x", "leak"]).await;
    let job = timeout(Duration::from_secs(20), b.wait(&id)).await.unwrap();
    assert_eq!(job.outcome.unwrap().code, 0);
    assert_eq!(b.logs(&id, true, None).await.0, "x");

    for bad in [
        spec(&[]),
        JobSpec {
            dir: "here".into(),
            ..spec(&["x"])
        },
    ] {
        assert!(b.get::<Job>(Request::Submit { spec: bad }).await.is_err());
    }
    assert_eq!(b.used(), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn the_environment_goes_to_the_command_and_nowhere_else() {
    let b = bench();
    let secret = || JobSpec {
        env: vec![("TOKEN".into(), "hunter2".into())],
        ..spec(&["sleep:5", "out:done"])
    };
    // Every way to get at a job, while it waits, runs and has ended.
    let holder = b.submit(&["sleep:5"]).await;
    let mut seen = Vec::new();
    let mut look = async |p: &mut Peer| {
        let f = p.r.next().await.unwrap().unwrap();
        assert_eq!(f.kind, Kind::Json);
        seen.push(String::from_utf8(f.body).unwrap());
    };
    let mut p = b.ask(Request::Submit { spec: secret() }).await;
    look(&mut p).await;
    let id = b
        .daemon
        .jobs()
        .into_iter()
        .find(|j| j.id != holder)
        .unwrap()
        .id;
    let mut lease = b.lease(secret()).await;
    look(&mut lease).await;
    for _ in 0..3 {
        look(&mut b.ask(Request::Jobs).await).await;
        look(&mut b.ask(Request::Status).await).await;
        seen_by_network(&b, &id);
        assert!(!files(b.dir.0.path()).contains("hunter2"));
        secs(4).await;
    }
    look(&mut b.ask(Request::Wait { id: id.clone() }).await).await;
    look(&mut b.ask(Request::Cancel { id: id.clone() }).await).await;
    assert!(b.daemon.wait(&id).await.unwrap().spec.env.is_empty());
    for text in seen {
        assert!(
            !text.contains("hunter2") && !text.contains("TOKEN"),
            "{text}"
        );
    }
    assert!(files(b.dir.0.path()).contains(&id));

    let started = &lock(&b.machine.0).started;
    let c = started.last().unwrap();
    assert_eq!(c.dir, std::env::temp_dir());
    assert_eq!(
        c.env,
        [("TOKEN".into(), "hunter2".into()), ("DACQ_JOB".into(), id)]
    );
    assert!(c.clear_env, "a local caller sends all of it");

    fn seen_by_network(b: &Bench, id: &str) {
        assert!(b.daemon.job(id).unwrap().spec.env.is_empty());
        assert!(b.daemon.status().jobs.iter().all(|j| j.spec.env.is_empty()));
    }
}

#[tokio::test(start_paused = true)]
async fn preparing_happens_inside_the_slot() {
    let b = bench();
    b.daemon.ready().await;
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = Guard(dropped.clone());
    let prepare: Prepare = Box::new(move |log| {
        Box::pin(async move {
            log.send(Output::Stdout("npm ci\n".into())).await?;
            secs(300).await;
            Ok(Prepared {
                dir: "/tree".into(),
                guard: Box::new(guard),
            })
        })
    });
    let remote = JobSpec {
        env: vec![("CI".into(), "1".into())],
        dir: "not looked at".into(),
        ..spec(&["sleep:10", "out:tests\n"])
    };
    let job = b
        .daemon
        .submit(remote, Some("lapless".into()), Some(prepare))
        .unwrap();
    let mut next = b.lease(spec(&["next"])).await;
    next.queued().await;
    secs(299).await;
    // It has its slot, but the command has not started.
    let now = b.daemon.job(&job.id).unwrap();
    assert_eq!(
        (now.state, now.started_ms, now.tree),
        (State::Running, None, None)
    );
    assert_eq!(now.origin.unwrap(), "lapless");
    secs(2).await;
    assert!(b.daemon.job(&job.id).unwrap().started_ms.is_some());
    assert!(!dropped.load(Ordering::Relaxed));
    b.daemon.wait(&job.id).await.unwrap();
    assert!(dropped.load(Ordering::Relaxed));
    next.granted().await;
    assert_eq!(b.logs(&job.id, false, None).await.0, "npm ci\ntests\n");
    let started = &lock(&b.machine.0).started;
    let c = &started[0];
    assert_eq!((c.dir.to_str().unwrap(), &*c.env[0].0), ("/tree", "CI"));
    assert!(!c.clear_env, "another machine sends only a few variables");
}

#[tokio::test(start_paused = true)]
async fn preparing_can_fail_or_be_cancelled() {
    let b = bench();
    b.daemon.ready().await;
    let prepare: Prepare = Box::new(|_| Box::pin(async { anyhow::bail!("no such commit") }));
    let job = b
        .daemon
        .submit(spec(&["x"]), Some("a".into()), Some(prepare))
        .unwrap();
    let job = b.daemon.wait(&job.id).await.unwrap();
    assert_eq!((job.state, job.outcome.unwrap().code), (State::Exited, 125));
    assert!(job.started_ms.is_none(), "so the origin may run it itself");
    assert_eq!(
        job.reason.unwrap(),
        "cannot prepare its directory: no such commit"
    );

    let dropped = Arc::new(AtomicBool::new(false));
    let guard = Guard(dropped.clone());
    let prepare: Prepare = Box::new(move |log| {
        Box::pin(async move {
            // It keeps a copy of the channel for longer than it lives.
            tokio::spawn(async move { log.closed().await });
            let _guard = guard;
            pending().await
        })
    });
    let job = b
        .daemon
        .submit(spec(&["x"]), Some("a".into()), Some(prepare))
        .unwrap();
    secs(60).await;
    assert_eq!(b.daemon.job(&job.id).unwrap().state, State::Running);
    b.daemon.cancel(&job.id).unwrap();
    let job = timeout(Duration::from_secs(6), b.daemon.wait(&job.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((job.state, job.started_ms), (State::Cancelled, None));
    assert!(dropped.load(Ordering::Relaxed));
    assert!(lock(&b.machine.0).started.is_empty());
    assert_eq!(b.used(), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn budgets_and_classes_are_learned_and_survive_a_restart() {
    let b = bench();
    let first: Job = b.daemon.job(&b.submit(&["x"]).await).unwrap();
    assert_eq!((first.class, first.budget), (Class::Heavy, GB));
    b.wait(&first.id).await;
    // The fake reports a peak of a tenth of a GB.
    let second = b.submit(&["x"]).await;
    assert_eq!(b.wait(&second).await.budget, GB / 10 * 12 / 10);
    b.wait(&b.submit(&["x"]).await).await;
    let b = b.restart().await;
    secs(1).await;
    let light = b.wait(&b.submit(&["x"]).await).await;
    assert_eq!(light.class, Class::Light);
    let other = b.wait(&b.submit(&["y"]).await).await;
    assert_eq!((other.class, other.budget), (Class::Heavy, GB));
    let asked = JobSpec {
        weight: Some(1),
        mem: Some(5),
        ..spec(&["x"])
    };
    let job: Job = b.get(Request::Submit { spec: asked }).await.unwrap();
    assert_eq!((job.class, job.budget), (Class::Heavy, 5));
}

#[tokio::test(start_paused = true)]
async fn jobs_that_outlive_a_daemon_count_in_the_next() {
    let b = slots(2);
    let mut leases = Vec::new();
    let trees: Vec<_> = (0..3).map(|_| b.machine.tree()).collect();
    for (n, tree) in trees.iter().enumerate().take(2) {
        let mut p = b.lease(spec(&[&n.to_string()])).await;
        let id = p.granted().await;
        p.started(*tree).await;
        leases.push((p, id));
    }
    let mut waits = b.lease(spec(&["waits"])).await;
    waits.queued().await;
    let queued = b.submit(&["queued"]).await;
    secs(1).await;
    // A crash: nobody says goodbye.
    for (p, _) in &leases {
        p.serving.abort();
    }
    waits.serving.abort();
    b.machine.dies(trees[1]);
    let b = b.restart().await;

    b.running("next").await.0.serving.abort();
    let mut after = b.lease(spec(&["after"])).await;
    after.queued().await;
    assert_eq!(b.used(), (2, 0), "one lives, one is dead");
    let (alive, dead) = (&leases[0].1, &leases[1].1);
    assert_eq!(b.daemon.job(alive).unwrap().state, State::Running);
    assert_eq!(b.daemon.job(dead).unwrap().state, State::Lost);
    let job = b.wait(&queued).await;
    assert_eq!(job.state, State::Lost);
    assert_eq!(job.reason.unwrap(), "the daemon stopped before it started");

    // A client's job is left alone for as long as it runs.
    secs(3600).await;
    assert!(lock(&b.machine.0).kills.is_empty());
    b.machine.dies(trees[0]);
    let start = Instant::now();
    after.granted().await;
    assert!(start.elapsed() <= Duration::from_secs(1));
    assert_eq!(b.daemon.job(alive).unwrap().state, State::Lost);
    let all: BTreeSet<_> = b.daemon.jobs().into_iter().map(|j| j.id).collect();
    assert_eq!(all.len(), 5);
}

#[tokio::test(start_paused = true)]
async fn our_own_jobs_do_not_outlive_us() {
    let b = bench();
    let id = b.submit(&["sleep:1000"]).await;
    secs(1).await;
    let tree = b.daemon.job(&id).unwrap().tree.unwrap();
    // The old daemon's tasks go on here, unlike after a real crash, but its state is all we look at.
    let b = b.restart().await;
    let mut next = b.lease(spec(&["next"])).await;
    let start = Instant::now();
    next.granted().await;
    assert!((5..7).contains(&start.elapsed().as_secs()));
    assert_eq!(lock(&b.machine.0).kills, [tree.pid]);
    assert_eq!(b.daemon.job(&id).unwrap().state, State::Lost);
}

#[tokio::test(start_paused = true)]
async fn an_adopted_job_can_be_cancelled() {
    let b = bench();
    let mut p = b.lease(spec(&["x"])).await;
    let id = p.granted().await;
    p.started(b.machine.tree()).await;
    secs(1).await;
    p.serving.abort();
    let b = b.restart().await;
    secs(1).await;
    let job: Job = b.get(Request::Cancel { id }).await.unwrap();
    assert_eq!(
        (job.state, job.outcome.unwrap().code),
        (State::Cancelled, 130)
    );
    assert_eq!(b.used(), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn shutting_down() {
    let b = slots(3);
    let runs = b.submit(&["sleep:1000"]).await;
    let mut lease = b.lease(spec(&["lease"])).await;
    let leased = lease.granted().await;
    let tree = b.machine.tree();
    lease.started(tree).await;
    let mut wide = spec(&["waits"]);
    wide.weight = Some(3);
    let waits: Job = b.get(Request::Submit { spec: wide }).await.unwrap();
    let mut behind = b.lease(spec(&["behind"])).await;
    let (behind, ..) = behind.queued().await;
    secs(1).await;
    b.drive.abort();
    lease.serving.abort();
    let start = Instant::now();
    b.daemon.shut_down().await;
    assert_eq!(start.elapsed().as_secs(), 1);
    for id in [&runs, &waits.id] {
        let job = b.daemon.job(id).unwrap();
        assert_eq!(job.state, State::Cancelled);
        assert_eq!(job.reason.unwrap(), "the daemon was stopped");
    }
    assert!(b.daemon.submit(spec(&["late"]), None, None).is_err());
    let behind = b.daemon.job(&behind).unwrap();
    assert_eq!(behind.state, State::Queued, "nothing starts any more");
    assert_eq!(b.daemon.job(&leased).unwrap().state, State::Running);
    assert!(b.machine.alive(tree));
    let left = b.daemon.store.unfinished().unwrap();
    assert_eq!(
        left.iter().map(|r| &r.job.id).collect::<Vec<_>>(),
        [&leased]
    );
}

#[tokio::test(start_paused = true)]
async fn the_newest_snapshot_is_the_one_that_stays() {
    let b = bench();
    b.daemon.ready().await;
    for round in 0..20 {
        // Each writes a snapshot, in threads that race.
        let ids: Vec<_> = (0..20)
            .map(|_| b.daemon.submit(spec(&["sleep:9"]), None, None).unwrap().id)
            .collect();
        ids[1..].iter().for_each(|id| b.daemon.cancel(id).unwrap());
        let mut saving = b.daemon.saving.subscribe();
        saving.wait_for(|n| *n == 0).await.unwrap();
        let saved = b.daemon.store.unfinished().unwrap();
        assert_eq!(saved.len(), 1, "round {round}");
        assert_eq!(saved[0].job.id, ids[0]);
        b.daemon.cancel(&ids[0]).unwrap();
        b.daemon.wait(&ids[0]).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_daemon_does_nothing() {
    let b = bench();
    let samples = || lock(&b.machine.0).samples;
    secs(3600).await;
    assert_eq!(samples(), 0);
    // A job that runs with nobody waiting needs none either, except for the performance log. The same
    // goes for one that waits for a slot.
    let id = b.submit(&["sleep:3600"]).await;
    let waits = b.submit(&["x"]).await;
    secs(3000).await;
    let logged = 3000 / LOG_EVERY.as_secs() as u32;
    assert!(samples() <= logged + 2, "{}", samples());
    b.wait(&id).await;
    b.wait(&waits).await;
    // One that waits for memory does.
    secs(1).await;
    lock(&b.machine.0).metrics.mem_available = Some(GB);
    let id = b.submit(&["x"]).await;
    let before = samples();
    secs(10).await;
    let taken = samples() - before;
    assert!((9..=11).contains(&taken), "{taken}");
    b.daemon.cancel(&id).unwrap();
    let before = samples();
    secs(3600).await;
    assert_eq!(samples(), before);
}

#[tokio::test(start_paused = true)]
async fn memory_of_young_jobs_is_measured() {
    let b = slots(2);
    lock(&b.machine.0).metrics.mem_available = Some(5 * GB);
    let big = |name| JobSpec {
        mem: Some(3 * GB),
        ..spec(&[name])
    };
    let mut p = b.lease(big("a")).await;
    p.granted().await;
    let tree = b.machine.tree();
    p.started(tree).await;
    let mut next = b.lease(big("b")).await;
    let (_, _, reason) = next.queued().await;
    assert_eq!(
        reason,
        "waiting for memory: needs 3 GB, 1 GB free above the 1 GB floor"
    );
    secs(2).await;
    // It has all it wants, and other programs have left.
    b.machine.change(tree, |t| t.rss = Some(3 * GB));
    lock(&b.machine.0).metrics.mem_available = Some(4 * GB);
    next.granted().await;
}

#[tokio::test(start_paused = true)]
async fn lists_stay_within_a_message() {
    let b = bench();
    let holder = b.submit(&["sleep:9"]).await;
    let huge = JobSpec {
        lock_key: Some("k".repeat(100_000)),
        ..spec(&["bash", "-c", &"é".repeat(90_000), "more"])
    };
    for _ in 0..20 {
        b.get::<Job>(Request::Submit { spec: huge.clone() })
            .await
            .unwrap();
    }
    let jobs: Vec<Job> = b.get(Request::Jobs).await.unwrap();
    assert!((2..21).contains(&jobs.len()), "{}", jobs.len());
    assert_eq!(jobs[0].spec.argv.len(), 3);
    assert!(jobs[0].spec.argv[2].ends_with("é…"));
    let status: NodeStatus = b.get(Request::Status).await.unwrap();
    assert_eq!(status.jobs[0].id, holder, "running jobs first");
    assert_eq!((status.heavy_used, status.heavy_slots), (1, 1));
}
