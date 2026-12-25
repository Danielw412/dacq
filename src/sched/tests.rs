//! Hand-written cases. `sim` checks the same rules on random ones.

use super::*;

mod sim;

const GB: u64 = 1 << 30;
const MB: u64 = 1 << 20;

fn limits() -> Queue {
    Queue {
        heavy_slots: 2,
        light_slots: 2,
        temp_max: Some(90.0),
        ..Queue::default()
    }
}

fn idle() -> Metrics {
    Metrics {
        cpus: 8,
        cpu_idle: Some(95.0),
        mem_total: Some(16 * GB),
        mem_available: Some(12 * GB),
        mem_pressure: Some(0.0),
        temp: Some(50.0),
    }
}

fn heavy(id: &str) -> Item {
    Item {
        id: id.into(),
        class: Class::Heavy,
        weight: 1,
        budget: GB,
        lock_key: None,
    }
}

fn light(id: &str) -> Item {
    Item {
        class: Class::Light,
        budget: 256 * MB,
        ..heavy(id)
    }
}

fn locked(item: Item, key: &str) -> Item {
    Item {
        lock_key: Some(key.into()),
        ..item
    }
}

/// A scheduler with a clock and readings that a test can change.
struct Bench {
    s: Scheduler,
    now: Instant,
    m: Metrics,
}

impl Bench {
    fn new(limits: Queue) -> Bench {
        Bench {
            s: Scheduler::new(limits),
            now: Instant::now(),
            m: idle(),
        }
    }

    fn with(items: impl IntoIterator<Item = Item>) -> Bench {
        let mut b = Bench::new(limits());
        b.add(items);
        b
    }

    fn add(&mut self, items: impl IntoIterator<Item = Item>) {
        for i in items {
            self.s.add(i);
        }
    }

    fn tick(&mut self) -> Vec<String> {
        self.s.tick(self.now, &self.m)
    }

    fn after(&mut self, secs: u64) -> Vec<String> {
        self.now += Duration::from_secs(secs);
        self.tick()
    }

    fn reason(&self, id: &str) -> String {
        self.s.waiting()[id].reason.clone()
    }

    fn position(&self, id: &str) -> u32 {
        self.s.waiting()[id].position
    }
}

#[test]
fn each_class_has_its_own_slots_and_line() {
    let mut b = Bench::with([heavy("h1"), light("l1"), heavy("h2"), light("l2")]);
    b.add([light("l3"), heavy("h3"), light("l4")]);
    assert_eq!(b.tick(), ["h1", "l1", "l2"]);
    assert_eq!(
        b.reason("h2"),
        "waiting for the job that just started to settle"
    );
    assert_eq!(b.s.quiet_for(b.now), Some(Duration::from_secs(3)));
    assert_eq!(b.after(3), ["h2"]);
    assert_eq!(b.s.used(), (2, 2));
    assert_eq!(b.after(3), [""; 0]);
    assert_eq!(b.reason("h3"), "waiting for a heavy slot: 2 of 2 in use");
    assert_eq!(
        (b.position("h3"), b.position("l3"), b.position("l4")),
        (1, 1, 2)
    );
    assert_eq!(
        b.reason("l4"),
        "behind an earlier job that is waiting for a light slot: 2 of 2 in use"
    );
    assert_eq!(b.s.quiet_for(b.now), None, "only an ending can change this");
    b.s.remove("l1");
    assert_eq!(b.tick(), ["l3"]);
}

#[test]
fn a_pause_holds_back_all_but_one_lock_key() {
    let mine = |id| locked(heavy(id), "bench");
    let mut b = Bench::with([heavy("a"), light("l"), locked(heavy("b"), "other")]);
    b.add([mine("m1"), mine("m2")]);
    b.s.pause(Paused {
        until: b.now + Duration::from_secs(90),
        reason: "video".into(),
        except_lock: Some("bench".into()),
    });
    assert_eq!(b.tick(), ["m1"]);
    assert_eq!(b.reason("a"), "this machine is paused: video, 2m left");
    assert_eq!(b.reason("b"), b.reason("a"));
    assert_eq!(b.s.quiet_for(b.now), Some(PAUSE_NEWS));
    b.s.remove("m1");
    assert_eq!(b.after(60), ["m2"]);
    assert_eq!(b.reason("l"), "this machine is paused: video, 1m left");
    assert_eq!(b.s.quiet_for(b.now), Some(Duration::from_secs(30)));

    // Those that went first do not free the rest from the usual rules.
    b.m.cpu_idle = Some(1.0);
    assert_eq!(b.after(30), ["l"]);
    assert!(b.reason("a").starts_with("waiting for the CPU"));
    b.s.remove("m2");
    assert_eq!(b.tick(), ["a"]);

    // It ends on time also when nobody is in line.
    let mut b = Bench::with([]);
    b.s.pause(Paused {
        until: b.now + Duration::from_secs(90),
        reason: "video".into(),
        except_lock: None,
    });
    assert_eq!(b.s.quiet_for(b.now), Some(Duration::from_secs(90)));
    b.add([locked(heavy("m"), "bench")]);
    assert_eq!(b.tick(), [""; 0]);
    b.s.unpause();
    assert_eq!(b.tick(), ["m"]);
}

#[test]
fn a_wide_job_is_not_starved_by_narrow_ones() {
    let wide = Item {
        weight: 9, // more than there is: it gets them all
        ..heavy("wide")
    };
    let mut b = Bench::with([heavy("a"), wide, heavy("b")]);
    assert_eq!(b.tick(), ["a"]);
    assert_eq!(b.after(60), [""; 0]);
    assert_eq!(b.reason("wide"), "waiting for 2 heavy slots: 1 of 2 in use");
    b.s.remove("a");
    assert_eq!(b.tick(), ["wide"]);
    b.s.remove("wide");
    assert_eq!(b.tick(), ["b"]);
}

#[test]
fn a_stream_of_light_jobs_cannot_starve_a_heavy_one() {
    // They keep the CPU busy and hot, and would eat the memory the heavy one waits for.
    let mut b = Bench::with([light("l0"), light("l1")]);
    b.tick();
    b.m.cpu_idle = Some(0.0);
    b.m.temp = Some(99.0);
    b.m.mem_available = Some(4 * GB);
    b.add([Item {
        budget: 4 * GB,
        ..heavy("h")
    }]);
    b.add([light("l2")]);
    assert_eq!(b.tick(), [""; 0]);
    b.s.remove("l0");
    assert_eq!(b.after(1), [""; 0]);
    assert_eq!(
        b.reason("l2"),
        "waiting for memory: needs 256 MB, 2.8 GB free above the 1 GB floor, \
         4 GB of it kept for an earlier job"
    );
    b.m.mem_available = Some(6 * GB);
    assert_eq!(b.after(1), ["h", "l2"]);
}

#[test]
fn memory_is_kept_for_jobs_that_have_not_grown_yet() {
    let mut b = Bench::with([
        Item {
            budget: 4 * GB,
            ..heavy("a")
        },
        Item {
            budget: 4 * GB,
            ..heavy("b")
        },
    ]);
    b.m.mem_available = Some(8 * GB);
    assert_eq!(b.tick(), ["a"]);
    assert_eq!(b.after(4), [""; 0]);
    assert_eq!(
        b.reason("b"),
        "waiting for memory: needs 4 GB, 3 GB free above the 1 GB floor"
    );
    // It uses 1 GB of its 4, and the reading shows it.
    b.s.set_rss("a", GB);
    b.m.mem_available = Some(7 * GB);
    assert_eq!(b.after(1), [""; 0]);
    // After a minute it is as big as it gets.
    assert_eq!(b.after(55), ["b"]);
}

#[test]
fn additional_heavy_jobs_wait_for_a_calm_machine_but_the_first_does_not() {
    let mut b = Bench::with([heavy("a"), heavy("b")]);
    b.m.cpu_idle = Some(3.0);
    b.m.temp = Some(97.0);
    assert_eq!(b.tick(), ["a"]);
    assert_eq!(b.after(9), [""; 0]);
    assert_eq!(b.reason("b"), "waiting for the CPU: 3% idle, needs 15%");
    b.m.cpu_idle = Some(50.0);
    assert_eq!(b.after(1), [""; 0]);
    assert_eq!(
        b.reason("b"),
        "waiting for the CPU to cool down: 97 C, limit 90 C"
    );
    b.m.temp = Some(90.0);
    assert_eq!(b.after(1), ["b"]);
}

#[test]
fn memory_gates_give_way_when_nothing_of_ours_runs() {
    let mut b = Bench::with([heavy("a"), heavy("b")]);
    b.m.mem_available = Some(GB);
    b.m.mem_pressure = Some(50.0);
    assert_eq!(b.tick(), [""; 0]);
    assert_eq!(b.after(119), [""; 0]);
    b.m.mem_available = Some(200 * MB);
    assert_eq!(b.after(1), [""; 0]);
    assert_eq!(
        b.reason("a"),
        "waiting for memory: this machine has only 200 MB left"
    );
    b.m.mem_available = Some(300 * MB);
    assert_eq!(b.after(1), ["a"]);
    assert_eq!(b.after(500), [""; 0], "patience is for an idle queue only");
    b.m.mem_available = Some(12 * GB);
    assert_eq!(b.after(1), [""; 0]);
    assert_eq!(
        b.reason("b"),
        "waiting for memory pressure to ease: 50% now, limit 10%"
    );
}

#[test]
fn patience_outlasts_a_client_that_comes_and_goes() {
    // An agent whose tool times out every 90 s must not start the two minutes afresh each time.
    let mut b = Bench::with([heavy("a")]);
    b.m.mem_available = Some(GB);
    b.tick();
    b.after(90);
    b.s.park(b.now, "a");
    assert_eq!(b.after(5), [""; 0]);
    b.s.unpark("a");
    assert_eq!(b.after(24), [""; 0]);
    assert_eq!(b.after(1), ["a"]);
}

#[test]
fn unknown_readings_mean_slots_only() {
    let mut b = Bench::with([heavy("a"), heavy("b"), heavy("c"), light("l")]);
    b.m = Metrics::default();
    assert_eq!(b.tick(), ["a", "l"]);
    assert_eq!(b.after(3), ["b"]);
    assert!(b.reason("c").starts_with("waiting for a heavy slot"));
}

#[test]
fn a_parked_job_keeps_its_place_and_blocks_nobody() {
    let mut b = Bench::with([heavy("a"), heavy("p"), heavy("c")]);
    b.tick();
    b.s.park(b.now, "p");
    assert_eq!(b.after(3), ["c"]);
    b.add([heavy("d")]);
    b.tick();
    assert_eq!((b.position("p"), b.position("d")), (1, 1));
    assert_eq!(b.reason("p"), "waiting for its command to be run again");
    b.s.unpark("p");
    b.s.remove("a");
    assert_eq!(b.after(3), ["p"], "it was here before d");
}

#[test]
fn parked_jobs_expire() {
    let mut b = Bench::with([heavy("a")]);
    b.s.park(b.now, "a");
    assert_eq!(b.after(599), [""; 0]);
    assert_eq!(b.s.expired(b.now), [""; 0]);
    assert_eq!(b.s.quiet_for(b.now), Some(Duration::from_secs(1)));
    b.after(1);
    assert_eq!(b.s.expired(b.now), ["a"]);
}

#[test]
fn a_lock_holds_up_only_those_who_want_it() {
    let mut b = Bench::with([
        locked(heavy("a"), "db"),
        locked(heavy("b"), "db"),
        locked(light("l"), "db"),
        heavy("c"),
        heavy("d"),
    ]);
    b.tick();
    // One slot is enough for b once a is done, so c may use the other.
    assert_eq!(b.after(3), ["c"]);
    assert_eq!(
        b.reason("b"),
        r#"waiting for the lock "db", which a running job holds"#
    );
    b.s.remove("a");
    // Nor may the CPU that c uses hold up b.
    b.m.cpu_idle = Some(0.0);
    assert_eq!(b.tick(), ["b"]);
    b.s.remove("b");
    assert_eq!(b.tick(), ["l"]);
}

#[test]
fn passing_a_job_that_waits_for_a_lock_leaves_it_room() {
    let wide = Item {
        weight: 2,
        ..locked(heavy("wide"), "db")
    };
    let mut b = Bench::with([locked(heavy("a"), "db"), wide, heavy("c")]);
    b.tick();
    assert_eq!(b.after(60), [""; 0]);
    assert_eq!(
        b.reason("c"),
        "waiting for a heavy slot: 1 of 2 in use, 1 kept for an earlier job"
    );

    let big = Item {
        budget: 8 * GB,
        ..locked(heavy("big"), "db")
    };
    let mut b = Bench::with([locked(heavy("a"), "db"), big, heavy("c"), light("l")]);
    b.m.mem_available = Some(9 * GB);
    b.tick();
    assert_eq!(b.after(60), [""; 0]);
    assert!(b.reason("c").contains("8 GB of it kept"));
}

#[test]
fn a_later_job_does_not_take_a_lock_that_an_earlier_one_wants() {
    let mut b = Bench::with([heavy("a"), heavy("b")]);
    b.tick();
    b.after(3);
    b.add([locked(heavy("h"), "db"), locked(light("l"), "db")]);
    assert_eq!(b.after(3), [""; 0]);
    assert_eq!(
        b.reason("l"),
        r#"waiting for the lock "db", which an earlier job gets first"#
    );
}

#[test]
fn adopted_jobs_count_from_the_start() {
    let mut b = Bench::new(limits());
    for id in ["x", "y"] {
        b.s.adopt(
            b.now,
            Item {
                weight: u32::MAX, // from a file, perhaps under other limits
                ..locked(heavy(id), "db")
            },
        );
    }
    b.add([heavy("a"), locked(light("l"), "db")]);
    assert_eq!(b.after(100), [""; 0]);
    b.s.remove("x");
    b.s.remove("y");
    assert_eq!(b.tick(), ["a", "l"]);
}

#[test]
fn absurd_settings_do_not_overflow() {
    let mut b = Bench::new(Queue {
        settle: Duration::MAX,
        park_ttl: Duration::MAX,
        mem_patience: Duration::MAX,
        mem_floor: Size(u64::MAX),
        ..limits()
    });
    b.add([
        Item {
            budget: u64::MAX,
            ..heavy("a")
        },
        light("b"),
        heavy("c"),
    ]);
    b.s.park(b.now, "c");
    assert_eq!(b.after(1), [""; 0]);
    b.m.mem_available = None;
    assert_eq!(b.after(1), ["a", "b"]);
}
