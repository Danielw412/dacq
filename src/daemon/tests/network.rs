use super::*;

/// Acts on the first word of a job: `done`, `local`, `lost`, `stuck` or `works`, which never ends.
#[derive(Default)]
pub(super) struct Hub {
    asked: Mutex<Vec<(JobSpec, Option<Duration>)>>,
    dropped: Arc<AtomicU32>,
}

struct Count(Arc<AtomicU32>);

impl Drop for Count {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl Router for Hub {
    fn run(
        &self,
        spec: JobSpec,
        max_wait: Option<Duration>,
        relay: mpsc::Sender<Relay>,
    ) -> BoxFuture<'_, Result<Routed>> {
        let what = spec.argv[0].clone();
        lock(&self.asked).push((spec.clone(), max_wait));
        let count = Count(self.dropped.clone());
        Box::pin(async move {
            let _count = count;
            let event = |e| relay.send(Relay::Event(e));
            event(Event::Queued {
                id: "r1".into(),
                position: 1,
                reason: "busy".into(),
            })
            .await?;
            match &*what {
                "local" => return Ok(Routed::Local("nobody is free".into())),
                "lost" => anyhow::bail!("lost linuxbox after the command had started"),
                "stuck" => pending().await,
                _ => {}
            }
            event(Event::Started {
                id: "r1".into(),
                node: "linuxbox".into(),
            })
            .await?;
            if what == "works" {
                pending::<()>().await;
            }
            relay
                .send(Relay::Output(Output::Stdout("hi\n".into())))
                .await?;
            relay
                .send(Relay::Output(Output::Stderr("ho\n".into())))
                .await?;
            let job = Job {
                id: "r1".into(),
                spec,
                state: State::Exited,
                class: Class::Heavy,
                budget: 1,
                position: None,
                reason: None,
                origin: Some("lapless".into()),
                node: Some("linuxbox".into()),
                tree: None,
                created_ms: now_ms() + 1000,
                started_ms: Some(1),
                ended_ms: Some(2),
                outcome: Some(Outcome::default()),
            };
            Ok(Routed::Done(Box::new(job)))
        })
    }

    fn fleet(&self) -> BoxFuture<'_, Result<Fleet>> {
        Box::pin(async {
            Ok(Fleet {
                hub: "linuxbox".into(),
                ..Fleet::default()
            })
        })
    }
}

pub(super) fn offload(what: &str) -> Request {
    Request::Offload {
        spec: JobSpec {
            env: vec![("CI".into(), "hunter2".into())],
            ..spec(&[what])
        },
        max_wait_ms: Some(5000),
    }
}

#[tokio::test(start_paused = true)]
async fn without_a_fleet_everything_is_local() {
    let b = bench();
    let mut p = b.ask(offload("done")).await;
    assert!(matches!(p.event().await, Event::Local { .. }));
    assert_eq!(b.get::<Option<Fleet>>(Request::Fleet).await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn offloaded_jobs_are_relayed() {
    let b = bench();
    let hub = Arc::new(Hub::default());
    b.daemon.set_router(hub.clone());
    let fleet = b.get::<Option<Fleet>>(Request::Fleet).await.unwrap();
    assert_eq!(fleet.unwrap().hub, "linuxbox");

    let mut request = offload("done");
    if let Request::Offload { spec, .. } = &mut request {
        let repo = b.dir.0.path().join("shop");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        spec.dir = repo.join("src").display().to_string();
        spec.label.purpose = "Check login retries".into();
    }
    let mut p = b.ask(request).await;
    assert!(matches!(p.event().await, Event::Queued { .. }));
    assert!(matches!(p.event().await, Event::Started { node, .. } if node == "linuxbox"));
    for (kind, text) in [(Kind::Stdout, "hi\n"), (Kind::Stderr, "ho\n")] {
        let f = p.r.next().await.unwrap().unwrap();
        assert_eq!((f.kind, &*f.body), (kind, text.as_bytes()));
    }
    let Event::Finished { job } = p.event().await else {
        panic!("the job is final");
    };
    assert!(job.spec.env.is_empty());
    assert!(p.r.next().await.unwrap().is_none());
    let (sent, max_wait) = lock(&hub.asked)[0].clone();
    assert_eq!(sent.label.project, "shop");
    assert_eq!(sent.label.purpose, "Check login retries");
    assert_eq!(sent.env.len(), 1, "the router picks what may leave");
    assert_eq!(max_wait, Some(Duration::from_secs(5)));
    // It is listed here too, with the node that ran it.
    assert_eq!(b.daemon.jobs()[0].node.as_deref(), Some("linuxbox"));

    let mut p = b.ask(offload("local")).await;
    p.queued().await;
    let reason = "nobody is free".into();
    assert_eq!(p.event().await, Event::Local { reason });

    // Nobody knows whether it ran, so it must not look as if it were safe to run it again.
    let mut p = b.ask(offload("lost")).await;
    p.queued().await;
    let reply = p.r.message::<Reply<Event>>().await.unwrap();
    assert_eq!(
        reply,
        Reply::Err("lost linuxbox after the command had started".into())
    );
}

#[tokio::test(start_paused = true)]
async fn hanging_up_cancels_an_offloaded_job() {
    let b = bench();
    let hub = Arc::new(Hub::default());
    b.daemon.set_router(hub.clone());
    let mut p = b.ask(offload("stuck")).await;
    p.queued().await;
    secs(1000).await;
    assert_eq!(hub.dropped.load(Ordering::Relaxed), 0);
    p.leave().await;
    tokio::task::yield_now().await;
    assert_eq!(hub.dropped.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn it_knows_which_jobs_end_with_it() {
    let b = bench();
    b.daemon.set_router(Arc::new(Hub::default()));
    let tied = async || {
        let mut jobs: Vec<Job> = b.get(Request::Tied).await.unwrap();
        jobs.sort_by_key(|j| j.spec.argv[0].clone());
        jobs
    };
    let names = |jobs: &[Job]| -> Vec<_> { jobs.iter().map(|j| j.spec.argv[0].clone()).collect() };

    // Clients carry on without a daemon, whether they run something or wait.
    let (_runs, ..) = b.running("runs").await;
    let mut waits = b.lease(spec(&["waits"])).await;
    waits.queued().await;
    assert_eq!(tied().await, []);

    b.submit(&["submitted"]).await;
    let sent_here = spec(&["from lapless"]);
    b.daemon
        .submit(sent_here, Some("lapless".into()), None)
        .unwrap();
    let mut stuck = b.ask(offload("stuck")).await;
    stuck.queued().await;
    let mut works = b.ask(offload("works")).await;
    works.queued().await;
    assert!(matches!(works.event().await, Event::Started { .. }));

    let jobs = tied().await;
    assert_eq!(
        names(&jobs),
        ["from lapless", "stuck", "submitted", "works"]
    );
    assert_eq!(jobs[0].origin.as_deref(), Some("lapless"));
    let how = |j: &Job| (j.id.clone(), j.state, j.position, j.node.clone());
    assert_eq!(how(&jobs[1]), ("r1".into(), State::Queued, Some(1), None));
    let there = Some("linuxbox".into());
    assert_eq!(how(&jobs[3]), ("r1".into(), State::Running, None, there));
    assert!(jobs.iter().all(|j| j.spec.env.is_empty()));

    stuck.leave().await;
    works.leave().await;
    assert_eq!(names(&tied().await), ["from lapless", "submitted"]);
    b.daemon.shut_down().await;
    assert_eq!(b.daemon.tied(), []);
    assert_eq!(b.daemon.status().jobs.len(), 2, "those of clients");
}
