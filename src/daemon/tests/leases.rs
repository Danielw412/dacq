use super::*;

#[tokio::test]
async fn a_run_from_a_subdirectory_shows_the_repository_and_purpose() {
    let b = bench();
    let repo = b.dir.0.path().join("storefront");
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::create_dir_all(repo.join("src")).unwrap();
    let mut job = spec(&["npm", "test"]);
    job.dir = repo.join("src").display().to_string();
    job.label.purpose = "Check login retries".into();
    let mut lease = b.lease(job).await;
    let id = lease.granted().await;
    let saved = b.daemon.job(&id).unwrap();
    assert_eq!(saved.spec.label.project, "storefront");
    assert_eq!(saved.spec.label.purpose, "Check login retries");
    lease.finished(0).await;
}

#[tokio::test(start_paused = true)]
async fn a_lease_from_start_to_end() {
    let b = bench();
    let mut a = b.lease(spec(&["a"])).await;
    let id = match a.event().await {
        Event::Granted { id } => id,
        e => panic!("nothing should be said before: {e:?}"),
    };
    let mut c = b.lease(spec(&["c"])).await;
    let (_, position, reason) = c.queued().await;
    assert_eq!(
        (position, &*reason),
        (1, "waiting for a heavy slot: 1 of 1 in use")
    );

    let tree = b.machine.tree();
    a.started(tree).await;
    secs(100).await;
    let job: Job = b.daemon.job(&id).unwrap();
    assert_eq!((job.state, job.tree), (State::Running, Some(tree)));
    a.finished(3).await;
    c.granted().await;
    let job = b.wait(&id).await;
    assert_eq!((job.state, job.outcome.unwrap().code), (State::Exited, 3));
    assert!(job.started_ms.is_some() && job.ended_ms.is_some());
}

#[tokio::test(start_paused = true)]
async fn news_is_rare_and_only_about_changes() {
    let b = bench();
    let (mut first, ..) = b.running("1").await;
    let mut second = b.lease(spec(&["2"])).await;
    second.queued().await;
    let mut third = b.lease(spec(&["3"])).await;
    let (_, position, reason) = third.queued().await;
    assert_eq!(position, 2);
    assert!(
        reason.starts_with("behind an earlier job that is waiting for"),
        "{reason}"
    );
    assert!(
        timeout(Duration::from_secs(60), third.event())
            .await
            .is_err()
    );
    second.leave().await;
    // More than 5 s since the last news, so at once.
    let (_, position, _) = timeout(Duration::from_millis(1), third.queued())
        .await
        .unwrap();
    assert_eq!(position, 1);
    // Memory runs short, which changes the reason every second.
    first.finished(0).await;
    third.granted().await;
    let mut fourth = b.lease(spec(&["4"])).await;
    fourth.queued().await;
    third.finished(0).await;
    fourth.granted().await;
    fourth.leave().await;
    secs(1).await; // The last reading is still good for that long.
    lock(&b.machine.0).metrics.mem_available = Some(GB);
    let mut fifth = b.lease(spec(&["5"])).await;
    let start = Instant::now();
    for n in 1..6 {
        lock(&b.machine.0).metrics.mem_available = Some(GB + n * GB / 10);
        fifth.queued().await;
    }
    assert!(start.elapsed() >= Duration::from_secs(20));
}

#[tokio::test(start_paused = true)]
async fn many_clients_at_once() {
    let b = slots(3);
    let running = Arc::new(AtomicU32::new(0));
    let order = Arc::new(Mutex::new(Vec::new()));
    let mut clients = JoinSet::new();
    for n in 0..300u64 {
        let class = if n % 3 == 0 {
            Class::Light
        } else {
            Class::Heavy
        };
        let mut p = b
            .lease(JobSpec {
                class: Some(class),
                ..spec(&[&n.to_string()])
            })
            .await;
        // Jobs that arrive at the same moment may swap places, so let each get its place first.
        let first = p.event().await;
        // Every seventh client dies: some while they wait, some while they run.
        let (dies, tree) = (n % 7 == 6, b.machine.tree());
        let (machine, running, order) = (b.machine.clone(), running.clone(), order.clone());
        clients.spawn(async move {
            if dies && n % 2 == 0 {
                secs(n % 50).await;
                machine.dies(tree);
                return p.leave().await;
            }
            if !matches!(first, Event::Granted { .. }) {
                p.granted().await;
            }
            let before = running.fetch_add(1, Ordering::Relaxed);
            assert!(before < 5, "3 heavy and 2 light");
            lock(&order).push((Instant::now(), class == Class::Light, n));
            p.started(tree).await;
            secs(1 + n * 7 % 5).await;
            running.fetch_sub(1, Ordering::Relaxed);
            machine.dies(tree);
            if dies {
                p.leave().await
            } else {
                p.finished(0).await
            }
        });
    }
    while let Some(done) = clients.join_next().await {
        done.unwrap();
    }
    assert_eq!(b.used(), (0, 0));
    assert!(lock(&b.daemon.queue).live.is_empty());
    let mut order = lock(&order).clone();
    order.sort(); // Several can start at the same moment.
    assert!(order.len() > 250);
    for light in [false, true] {
        let line: Vec<_> = order.iter().filter(|o| o.1 == light).map(|o| o.2).collect();
        assert!(line.is_sorted(), "first come, first served: {line:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_client_can_vanish_at_any_time() {
    let b = bench();
    // Before it says anything, as `dacq service` does.
    b.dial_with(64).leave().await;
    // In the middle of its request.
    let (mut ours, theirs) = duplex(64);
    let serving = tokio::spawn(b.daemon.clone().serve(theirs));
    ours.write_all(&[0, 0, 0]).await.unwrap();
    drop(ours);
    serving.await.unwrap();

    // While it waits.
    let mut holder = b.lease(spec(&["holder"])).await;
    let held = holder.granted().await;
    let mut p = b.lease(spec(&["waits"])).await;
    let (id, ..) = p.queued().await;
    p.leave().await;
    let job = b.daemon.job(&id).unwrap();
    assert_eq!((job.state, job.started_ms), (State::Cancelled, None));
    assert_eq!(b.used(), (1, 0));

    // Once it may start but has not: its slot is free at once.
    let start = Instant::now();
    holder.leave().await;
    assert_eq!(b.daemon.job(&held).unwrap().state, State::Cancelled);
    assert_eq!((b.used(), start.elapsed()), ((0, 0), Duration::ZERO));

    // While its command runs, which dies with it.
    let mut p = b.lease(spec(&["runs"])).await;
    let id = p.granted().await;
    let tree = b.machine.tree();
    p.started(tree).await;
    secs(1).await;
    b.machine.dies(tree);
    p.leave().await;
    assert_eq!(b.daemon.job(&id).unwrap().state, State::Lost);
    assert!(lock(&b.machine.0).kills.is_empty());

    // Its command outlives it: 5 s, and not a slot free before it is really gone.
    let mut p = b.lease(spec(&["survives"])).await;
    let id = p.granted().await;
    let tree = b.machine.tree();
    b.machine.change(tree, |t| t.stubborn = 1);
    p.started(tree).await;
    let mut next = b.lease(spec(&["next"])).await;
    next.queued().await;
    let start = Instant::now();
    p.leave().await;
    let took = start.elapsed().as_secs();
    assert!((10..12).contains(&took), "one kill failed: {took}");
    assert_eq!(lock(&b.machine.0).kills, [tree.pid, tree.pid]);
    next.granted().await;
    assert_eq!(b.daemon.job(&id).unwrap().state, State::Lost);

    // After it reported the end: nothing is left to do.
    next.started(b.machine.tree()).await;
    next.finished(0).await;
    next.leave().await;
    assert_eq!(b.used(), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn an_open_connection_counts_more_than_a_tree_out_of_sight() {
    // In a sandbox with PIDs of its own, the daemon cannot see the client's tree.
    let b = bench();
    let mut p = b.lease(spec(&["sandboxed"])).await;
    let id = p.granted().await;
    let tree = b.machine.tree();
    b.machine.change(tree, |t| (t.alive, t.rss) = (false, None));
    p.started(tree).await;
    let mut next = b.lease(spec(&["next"])).await;
    secs(1000).await;
    assert_eq!(b.daemon.job(&id).unwrap().state, State::Running);
    p.finished(0).await;
    next.granted().await;
    let job = b.daemon.job(&id).unwrap();
    assert_eq!(job.outcome.unwrap().peak_rss, GB / 10);
}

#[tokio::test(start_paused = true)]
async fn a_stuck_client_holds_up_nobody() {
    let b = bench();
    let (mut holder, ..) = b.running("holder").await;
    // It reads nothing, and not even the first news fits in its pipe.
    let mut stuck = b.dial_with(64);
    let lease = Request::Lease {
        spec: spec(&["stuck"]),
        max_wait_ms: None,
    };
    stuck.w.message(&lease).await.unwrap();
    secs(1).await;
    let mut next = b.lease(spec(&["next"])).await;
    next.queued().await;
    // The slot goes to the stuck one, which is given up on 10 s after it was first told something.
    holder.finished(0).await;
    let start = Instant::now();
    next.granted().await;
    assert_eq!(start.elapsed().as_secs(), 9);
    next.finished(0).await;

    // It reads, but never starts its command.
    let mut idle = b.lease(spec(&["idle"])).await;
    idle.granted().await;
    let mut next = b.lease(spec(&["next"])).await;
    let start = Instant::now();
    next.granted().await;
    assert_eq!(start.elapsed().as_secs(), 30);

    // It says nothing at all.
    let silent = b.dial_with(64);
    timeout(Duration::from_secs(11), silent.serving)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_parked_place_is_kept_skipped_and_reclaimed() {
    let b = bench();
    let (mut holder, ..) = b.running("holder").await;
    let wanted = || JobSpec {
        session: Some("s1".into()),
        ..spec(&["npm", "test"])
    };
    let mut p = b.lease_for(wanted(), Some(90_000)).await;
    let (id, ..) = p.queued().await;
    let start = Instant::now();
    let parked = p.event().await;
    assert_eq!(start.elapsed().as_secs(), 90);
    assert_eq!(
        parked,
        Event::Parked {
            id: id.clone(),
            position: 1,
            reason: "waiting for a heavy slot: 1 of 1 in use".into(),
        }
    );
    p.leave().await;
    let job = b.daemon.job(&id).unwrap();
    assert_eq!(job.state, State::Parked);
    assert_eq!(
        job.reason.unwrap(),
        "waiting for its command to be run again"
    );

    // Others who ask for something else, or in another session, line up behind.
    let mut other = b
        .lease(JobSpec {
            session: Some("s2".into()),
            ..wanted()
        })
        .await;
    let (other_id, ..) = other.queued().await;
    assert_ne!(other_id, id);
    let mut late = b.lease(spec(&["late"])).await;
    late.queued().await;

    // It is skipped while nobody is there.
    holder.finished(0).await;
    other.granted().await;
    // Its owner is back, and before all who came later.
    let mut retry = wanted();
    retry.label.project = "shop".into();
    retry.label.purpose = "Check login retries".into();
    let mut p = b.lease_for(retry, Some(90_000)).await;
    let (same, position, _) = p.queued().await;
    assert_eq!((&same, position), (&id, 1));
    assert_eq!(
        b.daemon.job(&id).unwrap().spec.label.purpose,
        "Check login retries"
    );
    other.finished(0).await;
    assert_eq!(p.granted().await, id);
    p.finished(0).await;
    late.granted().await;
}

#[tokio::test(start_paused = true)]
async fn a_parked_place_expires() {
    let b = bench();
    let (_holder, ..) = b.running("holder").await;
    let mut p = b.lease_for(spec(&["x"]), Some(0)).await;
    let (id, ..) = p.queued().await;
    assert!(matches!(p.event().await, Event::Parked { .. }));
    p.leave().await;
    let start = Instant::now();
    let job = b.wait(&id).await;
    assert_eq!(
        (job.state, start.elapsed().as_secs()),
        (State::Expired, 600)
    );
    let mut p = b.lease_for(spec(&["x"]), Some(0)).await;
    assert_ne!(p.queued().await.0, id);
}

#[tokio::test(start_paused = true)]
async fn no_wait_at_all_still_starts_when_there_is_room() {
    let b = bench();
    let mut p = b.lease_for(spec(&["x"]), Some(0)).await;
    assert!(matches!(p.event().await, Event::Granted { .. }));
}

#[tokio::test(start_paused = true)]
async fn one_lock_key_one_job() {
    let b = slots(3);
    let locked = |name| JobSpec {
        lock_key: Some("db".into()),
        ..spec(&[name])
    };
    let mut first = b.lease(locked("1")).await;
    first.granted().await;
    let tree = b.machine.tree();
    first.started(tree).await;
    let mut second = b.lease(locked("2")).await;
    let (_, _, reason) = second.queued().await;
    assert_eq!(
        reason,
        r#"waiting for the lock "db", which a running job holds"#
    );
    let third = b.submit(&["3"]).await;
    b.wait(&third).await;
    assert!(
        timeout(Duration::from_secs(99), second.event())
            .await
            .is_err()
    );
    // A client that dies gives it back too.
    b.machine.dies(tree);
    first.leave().await;
    second.granted().await;
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_lease() {
    let b = bench();
    // It runs: its client is asked to end it.
    let mut runs = b.lease(spec(&["runs"])).await;
    let id = runs.granted().await;
    runs.started(b.machine.tree()).await;
    let mut waits = b.lease(spec(&["waits"])).await;
    let (waiting, ..) = waits.queued().await;
    let mut cancel = b.ask(Request::Cancel { id: id.clone() }).await;
    assert_eq!(runs.event().await, Event::Cancelled { id: id.clone() });
    secs(8).await;
    runs.finished(130).await;
    let job: Job = Result::from(cancel.r.message::<Reply<Job>>().await.unwrap()).unwrap();
    assert_eq!(
        (job.state, job.outcome.unwrap().code),
        (State::Cancelled, 130)
    );
    assert!(lock(&b.machine.0).kills.is_empty());

    // It waits: it just leaves the line.
    waits.granted().await;
    let mut p = b.lease(spec(&["p"])).await;
    let (id, ..) = p.queued().await;
    let job: Job = b.get(Request::Cancel { id: id.clone() }).await.unwrap();
    assert_eq!(job.state, State::Cancelled);
    assert_eq!(p.event().await, Event::Cancelled { id });

    // Its client does not react: the daemon steps in, but not too soon.
    let tree = b.machine.tree();
    waits.started(tree).await;
    let start = Instant::now();
    let job: Job = b.get(Request::Cancel { id: waiting }).await.unwrap();
    assert_eq!(
        (job.state, start.elapsed().as_secs()),
        (State::Cancelled, 15)
    );
    assert_eq!(job.outcome.unwrap().code, 130);
    assert_eq!(lock(&b.machine.0).kills, [tree.pid]);

    // Once more is no error, and an unknown one is.
    b.get::<Job>(Request::Cancel { id: job.id }).await.unwrap();
    let e = b
        .get::<Job>(Request::Cancel { id: "nope".into() })
        .await
        .unwrap_err();
    assert!(e.to_string().contains("there is no job \"nope\""), "{e}");
}

#[tokio::test(start_paused = true)]
async fn a_request_from_another_version() {
    let b = bench();
    // A client that wants to run something is not told that it is wrong: it can go on without us.
    let mut p = b.dial_with(1 << 12);
    let lease = serde_json::json!({ "do": "lease", "spec": { "class": "gigantic" } });
    p.w.message(&lease).await.unwrap();
    assert!(p.r.next().await.unwrap().is_none());

    let mut p = b.dial_with(1 << 12);
    p.w.message(&serde_json::json!({ "do": "dance" }))
        .await
        .unwrap();
    let e = Result::from(p.r.message::<Reply<()>>().await.unwrap()).unwrap_err();
    assert!(e.to_string().contains("restart it"), "{e}");
}
