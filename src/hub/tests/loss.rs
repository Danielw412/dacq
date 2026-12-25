//! Machines that vanish, and callers that give up. A command must never run twice, and never be reported
//! as "not started" when it may have.

use std::time::Duration;

use tokio::{
    net::{TcpListener, TcpStream, tcp},
    sync::mpsc,
    task::JoinSet,
    time::{Instant, sleep, timeout},
};

use super::fakes::*;
use crate::{
    daemon::{Queue, Routed},
    hub::{NetRequest, Order, Progress, net},
    proto::*,
    wire::{Kind, Reader, Writer},
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// One end of a connection without the manners of `Link`: it is silent unless told otherwise, and
/// dropping it says no goodbye.
struct Raw {
    rx: Reader<tcp::OwnedReadHalf>,
    tx: Writer<tcp::OwnedWriteHalf>,
}

impl Raw {
    fn new(stream: TcpStream) -> Raw {
        let (rx, tx) = stream.into_split();
        Raw {
            rx: Reader::new(rx),
            tx: Writer::new(tx),
        }
    }

    async fn say(&mut self, p: Progress) {
        self.tx.message(&Reply::Ok(p)).await.unwrap();
    }

    /// The next order, past the pack and signs of life.
    async fn order(&mut self) -> Order {
        loop {
            let f = self.rx.next().await.unwrap().expect("an order");
            if let Ok(o) = f.json() {
                return o;
            }
        }
    }

    /// Reads until the origin has hung up.
    async fn assert_no_go(&mut self) {
        while let Ok(Some(f)) = self.rx.next().await {
            assert!(
                !matches!(f.json(), Ok(Order::Go)),
                "permission after the time was up"
            );
        }
    }

    async fn progress(&mut self) -> Progress {
        loop {
            let f = self.rx.next().await.unwrap().expect("a message");
            if let Ok(Reply::Ok(p)) = f.json() {
                return p;
            }
        }
    }
}

/// A worker that does what the test says.
struct Puppet {
    listener: TcpListener,
    _heartbeat: JoinSet<()>,
}

impl Puppet {
    async fn new(world: &World) -> Puppet {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut status = Box::new(status("puppet"));
        status.accept_remote = true;
        status.addr = Some(listener.local_addr().unwrap().to_string());
        let request = NetRequest::Node {
            status: status.clone(),
        };
        let mut hub = net::dial(&world.hub, &world.token, &request).await.unwrap();
        hub.rx.reply::<()>().await.unwrap();
        let mut _heartbeat = JoinSet::new();
        _heartbeat.spawn(async move {
            let hub = hub; // all of it, or the rest is dropped here
            while hub.tx.send(&status).await.is_ok() {
                sleep(ms(50)).await;
            }
        });
        Puppet {
            listener,
            _heartbeat,
        }
    }

    /// Takes the next job, up to its place in this worker's queue.
    async fn accept(&self) -> Raw {
        let mut raw = Raw::new(self.listener.accept().await.unwrap().0);
        let token = raw.rx.next().await.unwrap().unwrap();
        assert_eq!((token.kind, token.body.len()), (Kind::Data, 64));
        let _run = raw.rx.next().await.unwrap().unwrap();
        let commits = vec!["b".repeat(40)];
        raw.say(Progress::Have { commits }).await;
        assert!(matches!(raw.order().await, Order::Snapshot(_)));
        raw.say(Progress::Accepted { id: "p1".into() }).await;
        raw
    }

    async fn start(&self) -> Raw {
        let mut raw = self.accept().await;
        raw.say(ready()).await;
        assert_eq!(raw.order().await, Order::Go);
        raw
    }
}

fn ready() -> Progress {
    Progress::Ready {
        root: "/tree".into(),
    }
}

fn finished(state: State, code: Option<i32>) -> Progress {
    let outcome = code.map(|code| Outcome {
        code,
        ..Outcome::default()
    });
    let job = Job {
        state,
        outcome,
        reason: None,
        ..queued_job(Class::Heavy)
    };
    Progress::Finished {
        job: Box::new(job),
        files: false,
    }
}

async fn to(world: &World, name: &str) -> (Machine, JobSpec) {
    let me = world.machine("me", 1).await;
    let mut spec = me.spec(&["exit", "0"]);
    spec.require.node = Some(name.into());
    (me, spec)
}

/// Runs a job against a script for the worker, which must get to its end.
async fn with<T>(run: impl Future<Output = Ran>, script: impl Future<Output = T>) -> (Ran, T) {
    tokio::pin!(run, script);
    tokio::select! {
        t = &mut script => (run.await, t),
        ran = &mut run => {
            let rest = timeout(ms(1_000), script).await;
            let t = rest.unwrap_or_else(|_| panic!("the script is stuck after {ran:?}"));
            (ran, t)
        }
    }
}

fn assert_lost(ran: &Ran) {
    let job = ran.job.as_ref().unwrap_or_else(|| panic!("{ran:?}"));
    assert_eq!((job.state, ran.code()), (State::Lost, Some(76)), "{ran:?}");
    assert!(job.reason.as_ref().unwrap().contains("puppet"), "{ran:?}");
}

#[tokio::test]
async fn a_worker_lost_before_the_start_means_run_it_here() {
    let world = World::new().await;
    let (me, spec) = to(&world, "puppet").await;
    let puppet = Puppet::new(&world).await;

    let hang_up_at_once = async { drop(puppet.listener.accept().await.unwrap()) };
    let (ran, ()) = with(me.run(spec.clone()), hang_up_at_once).await;
    assert!(
        ran.local().contains("puppet did not take the job"),
        "{ran:?}"
    );

    let (ran, _) = with(me.run(spec.clone()), async { drop(puppet.accept().await) }).await;
    assert!(ran.local().contains("puppet"), "{ran:?}");

    // It freezes: nothing closes the connection. Here before it took the job, then after.
    let freeze = async { puppet.listener.accept().await.unwrap() };
    let (ran, _raw) = with(me.run(spec.clone()), freeze).await;
    assert!(ran.local().contains("no sign of life"), "{ran:?}");
    let (ran, _raw) = with(me.run(spec.clone()), puppet.accept()).await;
    assert!(ran.local().contains("no sign of life"), "{ran:?}");

    let refuse = async {
        let mut raw = puppet.accept().await;
        let no = Reply::<()>::Err("setup failed".into());
        raw.tx.message(&no).await.unwrap();
        raw
    };
    let (ran, _raw) = with(me.run(spec.clone()), refuse).await;
    assert_eq!(ran.local(), "puppet: setup failed");

    let Puppet {
        listener,
        _heartbeat,
    } = puppet;
    drop(listener);
    assert!(me.run(spec).await.local().contains("did not take the job"));
}

#[tokio::test]
async fn a_worker_lost_after_the_start_means_nobody_knows() {
    let world = World::new().await;
    let (me, spec) = to(&world, "puppet").await;
    let puppet = Puppet::new(&world).await;

    let (ran, _) = with(me.run(spec.clone()), async { drop(puppet.start().await) }).await;
    assert_lost(&ran);

    let (ran, _raw) = with(me.run(spec.clone()), puppet.start()).await;
    assert_lost(&ran);

    let nonsense = async {
        let mut raw = puppet.start().await;
        raw.tx.bytes(Kind::Stdout, b"half").await.unwrap();
        raw.tx.message(&"what?").await.unwrap();
        raw
    };
    let (ran, _raw) = with(me.run(spec.clone()), nonsense).await;
    assert_lost(&ran);
    assert_eq!(ran.stdout(), "half");

    let trouble = async {
        let mut raw = puppet.start().await;
        let no = Reply::<()>::Err("disk full".into());
        raw.tx.message(&no).await.unwrap();
        raw
    };
    let (ran, _raw) = with(me.run(spec.clone()), trouble).await;
    assert_lost(&ran);

    let lost_there = async {
        let mut raw = puppet.start().await;
        raw.say(finished(State::Lost, None)).await;
        raw
    };
    let (ran, _raw) = with(me.run(spec), lost_there).await;
    assert_lost(&ran);
}

#[tokio::test]
async fn a_real_worker_that_stops() {
    let world = World::new().await;
    let (me, mut spec) = to(&world, "other").await;
    let other = world.machine("other", 1).await;
    me.input("60000"); // a checkout that takes a minute
    let queue = other.queue.clone();
    let stop = async {
        until("it is preparing", async || {
            queue.jobs().iter().any(|j| j.state == State::Running)
        })
        .await;
        drop(other.router);
    };
    let (ran, ()) = with(me.run(spec.clone()), stop).await;
    assert!(ran.local().contains("other"), "{ran:?}");
    assert_eq!(queue.starts(), 0);
    until("the job is gone too", async || {
        queue.jobs()[0].state.is_final()
    })
    .await;

    let other = world.machine("other", 1).await;
    me.input("");
    spec.argv = vec!["until".into(), "/nonexistent".into()];
    let queue = other.queue.clone();
    let stop = async {
        until("it runs", async || queue.starts() == 1).await;
        drop(other.router);
    };
    let (ran, ()) = with(me.run(spec), stop).await;
    assert_eq!(ran.code(), Some(76), "{ran:?}");
    until("the job is gone too", async || {
        queue.jobs()[0].state.is_final()
    })
    .await;
}

/// A daemon that stops there cancels its jobs too, and the caller still wants a result.
#[tokio::test]
async fn a_cancel_on_the_worker_sends_the_job_home_unless_it_runs() {
    let world = World::new().await;
    let (me, mut spec) = to(&world, "other").await;
    let other = world.machine("other", 1).await;
    me.input("60000");
    let cancel = async {
        until("it is there", async || !other.queue.jobs().is_empty()).await;
        other.queue.cancel(&other.queue.jobs()[0].id).unwrap();
    };
    let (ran, ()) = with(me.run(spec.clone()), cancel).await;
    assert!(ran.local().contains("other"), "{ran:?}");
    assert_eq!(other.queue.starts(), 0);

    me.input("");
    spec.argv = vec!["until".into(), "/nonexistent".into()];
    let cancel = async {
        until("it runs", async || other.queue.starts() == 1).await;
        let jobs = other.queue.jobs();
        let running = jobs.iter().find(|j| j.state == State::Running).unwrap();
        other.queue.cancel(&running.id).unwrap();
    };
    let (ran, ()) = with(me.run(spec), cancel).await;
    let state = ran.job.as_ref().map(|j| j.state);
    assert_eq!((state, ran.code()), (Some(State::Cancelled), Some(130)));
}

#[tokio::test]
async fn leaving_cancels_wherever_the_job_is() {
    let world = World::new().await;
    let (me, mut spec) = to(&world, "other").await;
    let other = world.machine("other", 1).await;
    let leave_when = async |spec: &JobSpec, when: &mut dyn FnMut() -> bool| {
        let (relay, mut rx) = mpsc::channel(8);
        let work = me.router.run(spec.clone(), None, relay);
        tokio::select! {
            _ = work => panic!("it cannot end"),
            _ = until("it is time", async || { while rx.try_recv().is_ok() {} when() }) => {}
        }
    };
    let last = || {
        other
            .queue
            .jobs()
            .into_iter()
            .max_by_key(|j| j.id.clone())
            .unwrap()
    };

    me.input("60000");
    leave_when(&spec, &mut || !other.queue.jobs().is_empty()).await;
    until("it is cancelled", async || last().state == State::Cancelled).await;
    assert_eq!(other.queue.starts(), 0);

    me.input("");
    spec.argv = vec!["until".into(), "/nonexistent".into()];
    leave_when(&spec, &mut || other.queue.starts() == 1).await;
    until("it is cancelled", async || last().state == State::Cancelled).await;

    // In the global queue.
    other.queue.set_busy(true);
    until("the hub knows", async || {
        me.router
            .fleet()
            .await
            .unwrap()
            .nodes
            .iter()
            .any(|n| n.node.heavy_used == 1)
    })
    .await;
    let mut polls = 0;
    leave_when(&spec, &mut || {
        polls += 1;
        polls > 20
    })
    .await;
    until("the line is empty", async || {
        me.router.fleet().await.unwrap().queued == 0
    })
    .await;
    assert_eq!(other.queue.jobs().len(), 2);
}

/// Asks `other` to run something, as an origin would, and lets it start.
async fn start_raw(world: &World, me: &Machine, go: bool) -> Raw {
    let fleet = me.router.fleet().await.unwrap();
    let other = fleet.nodes.iter().find(|n| n.node.name == "other").unwrap();
    let addr = other.node.addr.clone().unwrap();
    let mut raw = Raw::new(TcpStream::connect(addr).await.unwrap());
    raw.tx.bytes(Kind::Data, world.token.bytes()).await.unwrap();
    let request = NetRequest::Run {
        origin: "me".into(),
        spec: Box::new(me.spec(&["until", "/nonexistent"])),
        repo: None,
    };
    let call = serde_json::json!({ "version": VERSION, "request": request });
    raw.tx.message(&call).await.unwrap();
    assert!(matches!(raw.progress().await, Progress::Accepted { .. }));
    while !matches!(raw.progress().await, Progress::Ready { .. }) {}
    if go {
        raw.tx.message(&Order::Go).await.unwrap();
        while raw.rx.next().await.unwrap().unwrap().kind != Kind::Stdout {}
    }
    raw
}

#[tokio::test]
async fn an_origin_that_vanishes_takes_its_job_with_it() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let other = world.machine("other", 1).await;
    let running = || other.queue.jobs().iter().any(|j| !j.state.is_final());
    let ends = async || {
        let since = Instant::now();
        until("the job has ended", async || !running()).await;
        since.elapsed()
    };

    // Its process died: the connection closes without a goodbye. The job gets a moment to finish.
    let raw = start_raw(&world, &me, true).await;
    assert!(running());
    drop(raw);
    assert!(ends().await >= ms(280));

    // It went to sleep: nothing closes the connection.
    let raw = start_raw(&world, &me, true).await;
    assert!(ends().await >= ms(1_000));
    drop(raw);
    assert_eq!(other.queue.starts(), 2);

    // It never gave its permission. The slot must not stay taken, and nothing may start.
    drop(start_raw(&world, &me, false).await);
    ends().await;
    let mut raw = start_raw(&world, &me, false).await;
    raw.tx.message(&"bye").await.unwrap();
    ends().await;
    let _raw = start_raw(&world, &me, false).await;
    ends().await;
    assert_eq!(other.queue.starts(), 2);
}

#[tokio::test]
async fn a_hub_that_restarts_gets_its_queue_back() {
    let mut world = World::new().await;
    let (me, spec) = to(&world, "other").await;
    let other = world.machine("other", 1).await;
    other.queue.set_busy(true);
    until("the hub knows", async || {
        me.router
            .fleet()
            .await
            .unwrap()
            .nodes
            .iter()
            .any(|n| n.node.heavy_used == 1)
    })
    .await;
    let restart = async {
        let waiting = async || me.router.fleet().await.is_ok_and(|f| f.queued == 1);
        until("the job is in line", waiting).await;
        world.stop_hub().await;
        assert!(me.router.fleet().await.is_err());
        sleep(ms(300)).await;
        world.start_hub().await;
        until("the job is in line again", waiting).await;
        other.queue.set_busy(false);
    };
    let (ran, ()) = with(me.run(spec.clone()), restart).await;
    assert_eq!(ran.code(), Some(0), "{ran:?}");
    assert_eq!(other.queue.starts(), 1);

    // One that stays away holds up nobody for long.
    other.queue.set_busy(true);
    until("the hub knows", async || {
        me.router
            .fleet()
            .await
            .unwrap()
            .nodes
            .iter()
            .any(|n| n.node.heavy_used == 1)
    })
    .await;
    let stop = async {
        let waiting = async || me.router.fleet().await.is_ok_and(|f| f.queued == 1);
        until("the job is in line", waiting).await;
        world.stop_hub().await;
    };
    let (ran, ()) = with(me.run(spec.clone()), stop).await;
    assert!(ran.local().contains("the hub"), "{ran:?}");
    let since = Instant::now();
    assert!(me.run(spec).await.local().contains("the hub"));
    assert!(
        since.elapsed() < ms(200),
        "a job must not wait for a hub that is away"
    );
}

#[tokio::test]
async fn max_wait_in_the_global_queue_and_in_the_workers() {
    let world = World::new().await;
    let (me, spec) = to(&world, "other").await;
    let other = world.machine("other", 1).await;
    other.queue.take_slot(); // the hub does not know, so it sends the job there
    let ran = me.run_for(spec.clone(), Some(ms(200))).await;
    assert!(ran.local().contains("no room in time"), "{ran:?}");
    let queued =
        |e: &Event| matches!(e, Event::Queued { reason, .. } if reason.contains("other: "));
    assert!(ran.events.iter().any(queued), "{ran:?}");
    until("the worker has cancelled it", async || {
        other.queue.jobs()[0].state == State::Cancelled
    })
    .await;

    other.queue.set_busy(true);
    until("the hub knows", async || {
        me.router
            .fleet()
            .await
            .unwrap()
            .nodes
            .iter()
            .any(|n| n.node.heavy_used == 1)
    })
    .await;
    let ran = me.run_for(spec.clone(), Some(ms(200))).await;
    assert!(ran.local().contains("in time"), "{ran:?}");
    until("the line is empty", async || {
        me.router.fleet().await.unwrap().queued == 0
    })
    .await;
    let ran = me.run_for(spec, Some(Duration::ZERO)).await;
    assert!(ran.local().contains("in time"), "{ran:?}");
    assert_eq!(other.queue.jobs().len(), 1);
}

#[tokio::test]
async fn max_wait_ends_while_the_worker_is_about_to_start() {
    let world = World::new().await;
    let (me, spec) = to(&world, "puppet").await;
    let puppet = Puppet::new(&world).await;
    let wait = Some(ms(150));

    // `Ready` is already there when the origin notices that the time is up: its caller kept it busy.
    let (relay, mut rx) = mpsc::channel(1);
    let work = me.router.run(spec.clone(), wait, relay);
    let script = async {
        let mut raw = puppet.accept().await;
        for position in 1..=3 {
            let reason = "busy".into();
            raw.say(Progress::Queued { position, reason }).await;
        }
        raw.say(ready()).await;
        sleep(ms(300)).await;
        while rx.recv().await.is_some() {}
        raw.assert_no_go().await;
    };
    let (end, ()) = tokio::join!(work, script);
    assert!(matches!(end, Ok(Routed::Local(why)) if why.contains("in time")));

    // `Ready` comes just after the origin has left.
    let late = async {
        let mut raw = puppet.accept().await;
        sleep(ms(200)).await;
        let _ = raw.tx.message(&Reply::Ok(ready())).await;
        raw.assert_no_go().await;
    };
    let (ran, ()) = with(me.run_for(spec.clone(), wait), late).await;
    assert!(ran.local().contains("in time"), "{ran:?}");

    // It vanishes just before: nothing ran, so this is no reason for exit 76.
    let vanish = async {
        let raw = puppet.accept().await;
        sleep(ms(100)).await;
        drop(raw);
    };
    let (ran, ()) = with(me.run_for(spec.clone(), wait), vanish).await;
    assert!(ran.local().contains("puppet"), "{ran:?}");

    // It has started just before: the limit no longer matters.
    let started = async {
        let mut raw = puppet.start().await;
        let next = timeout(ms(400), raw.order()).await;
        assert!(next.is_err(), "a running command is left alone: {next:?}");
        raw.say(finished(State::Exited, Some(5))).await;
        raw
    };
    let (ran, _raw) = with(me.run_for(spec, wait), started).await;
    assert_eq!(ran.code(), Some(5), "{ran:?}");
}

/// The same with a real worker, whose checkout ends around the moment the wait does.
#[tokio::test]
async fn either_it_started_there_or_it_may_start_here() {
    let world = World::new().await;
    let (me, spec) = to(&world, "other").await;
    let other = world.machine("other", 1).await;
    let (mut there, mut here) = (0, 0);
    for i in 0..60 {
        me.input("30");
        let ran = me.run_for(spec.clone(), Some(ms(20 + i % 30))).await;
        match &ran.job {
            Some(_) => {
                assert_eq!(ran.code(), Some(0), "{ran:?}");
                there += 1;
            }
            None => here += 1,
        }
        until("the slot is free", async || {
            other.queue.jobs().iter().all(|j| j.state.is_final())
        })
        .await;
        // Only now, so that a start after the origin has left counts too.
        assert_eq!(other.queue.starts(), there, "after {ran:?}");
    }
    assert!(
        there > 0 && here > 0,
        "{there} there, {here} here: this tested no race"
    );
}
