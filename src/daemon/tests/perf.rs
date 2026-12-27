use super::*;

impl Bench {
    /// Everything written so far is on disk.
    async fn written(&self) {
        let mut saving = self.daemon.saving.subscribe();
        saving.wait_for(|n| *n == 0).await.unwrap();
    }

    async fn record(&self, id: &str) -> Record {
        self.written().await;
        let mut records = self.daemon.store.finished().unwrap().into_iter();
        records.find(|r| r.job.id == id).unwrap()
    }

    async fn perf(&self) -> Vec<Perf> {
        self.written().await;
        self.daemon.store.perf_log().unwrap()
    }
}

/// Rounded, since the queue may take a moment to look.
fn waited(r: &Record) -> Vec<(Cause, u64)> {
    let secs = |ms: u64| (ms + 500) / 1000;
    let spent = r.waited.iter().map(|(c, ms)| (*c, secs(*ms)));
    spent.filter(|(_, s)| *s > 0).collect()
}

#[tokio::test(start_paused = true)]
async fn the_history_says_what_a_job_waited_for() {
    let b = bench();
    let (mut first, id, _) = b.running("first").await;
    let mut gone = b.lease_for(spec(&["next"]), Some(20_000)).await;
    gone.queued().await;
    let behind = b.submit(&["behind"]).await;
    secs(50).await;
    drop(gone);
    let mut next = b.lease(spec(&["next"])).await;
    let (next_id, ..) = next.queued().await;
    secs(10).await;
    first.finished(0).await;
    let r = b.record(&id).await;
    assert!(r.granted_ms.is_some());
    assert_eq!(waited(&r), []);

    // Its time in line survives a restart of the daemon.
    next.granted().await;
    let tree = b.machine.tree();
    next.started(tree).await;
    secs(5).await;
    b.daemon.cancel(&behind).unwrap();
    let r = b.record(&behind).await;
    assert_eq!((waited(&r), r.granted_ms), (vec![(Cause::Slot, 65)], None));
    next.serving.abort();
    let b = b.restart().await;
    b.machine.dies(tree);
    secs(2).await;
    let r = b.record(&next_id).await;
    assert_eq!(r.job.state, State::Lost);
    assert!(r.granted_ms.is_some());
    assert_eq!(waited(&r), [(Cause::Slot, 30), (Cause::Parked, 30)]);
}

#[tokio::test(start_paused = true)]
async fn the_machine_is_read_only_while_there_are_jobs() {
    let b = bench();
    secs(3600).await;
    let id = b.submit(&["sleep:300"]).await;
    let next = b.submit(&["x"]).await;
    b.wait(&id).await;
    b.wait(&next).await;
    let log = b.perf().await;
    // The first one would tell of the hour before.
    assert!((9..=10).contains(&log.len()), "{}", log.len());
    for entry in &log {
        let Perf::Sample {
            heavy,
            waiting,
            metrics,
            ..
        } = entry
        else {
            panic!("{entry:?}");
        };
        assert_eq!((heavy, waiting), (&1, &1));
        assert_eq!(metrics.mem_available, Some(100 * GB));
    }
    secs(3600).await;
    assert_eq!(b.perf().await.len(), log.len());
}

#[tokio::test(start_paused = true)]
async fn the_log_says_what_became_of_offloaded_jobs() {
    let b = bench();
    b.daemon.set_router(Arc::new(network::Hub::default()));
    for what in ["done", "local", "lost"] {
        let mut p = b.ask(network::offload(what)).await;
        while p.r.next().await.unwrap().is_some() {}
        // The threads that write may overtake each other.
        b.written().await;
    }
    let mut stuck = b.ask(network::offload("stuck")).await;
    stuck.queued().await;
    stuck.leave().await;
    let log = b.perf().await;
    let ends: Vec<_> = log
        .iter()
        .map(|entry| match entry {
            Perf::Offload {
                project,
                node,
                reason,
                ..
            } => {
                assert!(!project.is_empty());
                (node.as_deref(), reason.as_deref())
            }
            e => panic!("{e:?}"),
        })
        .collect();
    assert_eq!(
        ends,
        [
            (Some("linuxbox"), None),
            (None, Some("nobody is free")),
            (None, Some("lost linuxbox after the command had started")),
            (None, Some("its client went away")),
        ]
    );
}
