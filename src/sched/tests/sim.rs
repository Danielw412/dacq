//! A simulated machine with random jobs. After every tick an oracle works out from scratch what the
//! scheduler was allowed to do. It shares no code with the scheduler, and knows the truth even when the
//! scheduler is lied to: see `Lie`.

use std::collections::HashMap;

use super::*;

/// Half a second.
type Step = u32;
const STEP: Duration = Duration::from_millis(500);

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// From `lo` up to and including `hi`.
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.range(1, 100) <= percent
    }
}

#[derive(Clone, Debug)]
struct Job {
    item: Item,
    arrives: Step,
    runs: Step,
    /// What it really uses, never more than its budget, and how soon.
    peak: u64,
    ramp: Step,
    /// Its client leaves this long after it arrived, for this long.
    parks: Option<(Step, Step)>,
    cancelled: Option<Step>,
    adopted: bool,
}

/// What the rest of the machine does in one stretch of time.
#[derive(Clone, Debug)]
struct Weather {
    mem_used: u64,
    pressure: f32,
    cpu_idle: f32,
    temp: f32,
}

#[derive(Clone, Debug)]
struct World {
    limits: Queue,
    jobs: Vec<Job>,
    mem_total: u64,
    /// One per 20 s, and the last one for ever.
    weather: Vec<Weather>,
    /// Which readings exist: CPU, memory, pressure, temperature.
    known: [bool; 4],
}

/// One rule the scheduler is made to break by telling it something untrue.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Lie {
    None,
    /// None either, but only the starts are checked, which is much faster.
    Unwatched,
    MoreHeavySlots,
    MoreLightSlots,
    HideLocks,
    HideMemory,
    SmallBudgets,
    GrownAtOnce,
    HidePressure,
    HideCpu,
    HideTemperature,
    NoSettling,
    NoPatience,
    EndlessPatience,
    LateNews,
    HideParking,
    GhostJob,
}

impl World {
    fn random(rng: &mut Rng) -> World {
        let limits = Queue {
            heavy_slots: rng.range(1, 4) as u32,
            light_slots: rng.range(1, 4) as u32,
            mem_floor: Size(rng.range(0, 4) * 512 * MB),
            temp_max: rng.chance(70).then_some(85.0),
            settle: Duration::from_secs(rng.range(0, 4)),
            mem_patience: Duration::from_secs(rng.range(5, 60)),
            ..Queue::default()
        };
        let mem_total = rng.range(4, 16) * GB;
        let calm = rng.chance(40);
        let mut weather: Vec<_> = (0..rng.range(1, 12))
            .map(|_| Weather {
                mem_used: rng.range(0, mem_total - 100 * MB),
                pressure: if rng.chance(20) { 40.0 } else { 0.0 },
                cpu_idle: rng.range(0, 100) as f32,
                temp: rng.range(40, 99) as f32,
            })
            .collect();
        if calm {
            weather.truncate(1);
        }
        // The last one stays, so it has to leave enough for patience to work.
        if let Some(w) = weather.last_mut() {
            w.mem_used = w.mem_used.min(mem_total - GB);
        }
        let busy = rng.range(1, 60);
        let jobs = (0..rng.range(1, 25))
            .map(|n| {
                let class = if rng.chance(50) {
                    Class::Heavy
                } else {
                    Class::Light
                };
                let budget = rng.range(1, if class == Class::Heavy { 48 } else { 6 }) * 128 * MB;
                let longest = if rng.chance(20) { 200 } else { 30 };
                Job {
                    item: Item {
                        id: format!("j{n}"),
                        class,
                        weight: if rng.chance(25) {
                            rng.range(2, 4) as u32
                        } else {
                            1
                        },
                        budget,
                        lock_key: rng.chance(30).then(|| format!("k{}", rng.range(1, 3))),
                    },
                    arrives: (n * busy) as Step / 4,
                    runs: rng.range(1, longest) as Step,
                    peak: budget * rng.range(10, 100) / 100,
                    ramp: rng.range(1, 119) as Step,
                    parks: rng
                        .chance(15)
                        .then(|| (rng.range(0, 40) as Step, rng.range(1, 80) as Step)),
                    cancelled: rng.chance(8).then(|| rng.range(0, 60) as Step),
                    adopted: n < 2 && rng.chance(15),
                }
            })
            .collect();
        World {
            limits,
            jobs,
            mem_total,
            weather,
            known: std::array::from_fn(|_| rng.chance(80)),
        }
    }
}

struct Run<'a> {
    world: &'a World,
    lie: Lie,
    s: Scheduler,
    zero: Instant,
    step: Step,
    /// The truth, as indices into `world.jobs`. In order of arrival.
    waiting: Vec<usize>,
    parked: Vec<usize>,
    running: Vec<(usize, Step)>,
    /// Jobs that were passed by a later one of their class.
    overtaken: Vec<usize>,
    started: HashMap<usize, Step>,
    /// Since when nothing has run although somebody came. It goes on while they are parked.
    idle: Option<Step>,
    /// The same, but somebody was there and memory was above the hard floor all along.
    stuck: Option<Step>,
    relaxed: bool,
}

/// Runs a world to its end. Returns when each job started, or the first rule that was broken.
fn run(world: &World, lie: Lie) -> Result<HashMap<usize, Step>, String> {
    let mut limits = world.limits.clone();
    match lie {
        Lie::MoreHeavySlots => limits.heavy_slots += 1,
        Lie::MoreLightSlots => limits.light_slots += 1,
        Lie::NoSettling => limits.settle = Duration::ZERO,
        Lie::NoPatience => limits.mem_patience = Duration::ZERO,
        Lie::EndlessPatience => limits.mem_patience = Duration::MAX,
        _ => {}
    }
    let mut r = Run {
        world,
        lie,
        s: Scheduler::new(limits),
        zero: Instant::now(),
        step: 0,
        waiting: Vec::new(),
        parked: Vec::new(),
        running: Vec::new(),
        overtaken: Vec::new(),
        started: HashMap::new(),
        idle: None,
        stuck: None,
        relaxed: false,
    };
    loop {
        r.events();
        r.tick().map_err(|e| format!("step {}: {e}", r.step))?;
        let all_arrived = world.jobs.iter().all(|j| j.arrives < r.step);
        if all_arrived && r.waiting.is_empty() && r.running.is_empty() {
            return Ok(r.started);
        }
        // Jobs run one at a time at worst, each after its patience.
        if r.step > 10_000 {
            return Err(format!("never finished: {} wait", r.waiting.len()));
        }
        r.step += 1;
    }
}

impl Run<'_> {
    fn job(&self, j: usize) -> &Job {
        &self.world.jobs[j]
    }

    fn weight(&self, j: usize) -> u32 {
        match self.job(j).item.class {
            Class::Heavy => self.job(j).item.weight.min(self.world.limits.heavy_slots),
            Class::Light => 1,
        }
    }

    fn key(&self, j: usize) -> Option<&str> {
        self.job(j).item.lock_key.as_deref()
    }

    fn slots(&self, class: Class) -> u32 {
        match class {
            Class::Heavy => self.world.limits.heavy_slots,
            Class::Light => self.world.limits.light_slots,
        }
    }

    fn rss(&self, j: usize, since: Step) -> u64 {
        let job = self.job(j);
        let age = u64::from(self.step - since).min(job.ramp.into());
        job.peak * age / u64::from(job.ramp)
    }

    fn weather(&self) -> &Weather {
        let n = (self.step / 40) as usize;
        self.world
            .weather
            .get(n)
            .unwrap_or(&self.world.weather[self.world.weather.len() - 1])
    }

    /// What is truly available, known or not.
    fn available(&self) -> u64 {
        let ours: u64 = self.running.iter().map(|&(j, s)| self.rss(j, s)).sum();
        self.world
            .mem_total
            .saturating_sub(self.weather().mem_used + ours)
    }

    fn metrics(&self) -> Metrics {
        let (w, k) = (self.weather(), self.world.known);
        Metrics {
            cpus: 8,
            cpu_idle: k[0].then_some(w.cpu_idle),
            mem_total: Some(self.world.mem_total),
            mem_available: k[1].then(|| self.available()),
            mem_pressure: k[2].then_some(w.pressure),
            temp: k[3].then_some(w.temp),
        }
    }

    /// Everything that happens outside the scheduler, and telling it so.
    fn events(&mut self) {
        let (step, now) = (self.step, self.zero + STEP * self.step);
        let ended = |w: &World, (j, s): (usize, Step)| step >= s + w.jobs[j].runs;
        for (j, s) in self.running.clone() {
            if ended(self.world, (j, s)) {
                self.running.retain(|r| r.0 != j);
                self.s.remove(&self.world.jobs[j].item.id);
            }
        }
        for j in 0..self.world.jobs.len() {
            let job = self.job(j).clone();
            // News of every third job reaches a deceived scheduler late.
            let late = if self.lie == Lie::LateNews && j % 3 == 0 {
                9
            } else {
                0
            };
            let told = match self.lie {
                Lie::HideLocks => Item {
                    lock_key: None,
                    ..job.item.clone()
                },
                Lie::SmallBudgets => Item {
                    budget: job.item.budget / 2,
                    ..job.item.clone()
                },
                _ => job.item.clone(),
            };
            if job.adopted {
                if step == 0 {
                    self.running.push((j, 0));
                    if self.lie != Lie::GhostJob {
                        self.s.adopt(now, told);
                    }
                }
                continue;
            }
            if step == job.arrives {
                self.waiting.push(j);
            }
            if step == job.arrives + late {
                self.s.add(told);
            }
            if !self.waiting.contains(&j) {
                continue;
            }
            if let Some((after, away)) = job.parks {
                if step == job.arrives + after {
                    self.parked.push(j);
                    if self.lie != Lie::HideParking {
                        self.s.park(now, &job.item.id);
                    }
                } else if step == job.arrives + after + away {
                    self.parked.retain(|p| *p != j);
                    self.s.unpark(&job.item.id);
                }
            }
            if job.cancelled.is_some_and(|c| step == job.arrives + c) {
                self.waiting.retain(|w| *w != j);
                self.parked.retain(|p| *p != j);
                self.s.remove(&job.item.id);
            }
        }
        for &(j, s) in &self.running {
            let rss = match self.lie {
                Lie::GrownAtOnce => u64::MAX,
                _ => self.rss(j, s),
            };
            self.s.set_rss(&self.world.jobs[j].item.id, rss);
        }
    }

    fn tick(&mut self) -> Result<(), String> {
        let truth = self.metrics();
        let mut told = truth;
        match self.lie {
            Lie::HideMemory => told.mem_available = None,
            Lie::HidePressure => told.mem_pressure = None,
            Lie::HideCpu => told.cpu_idle = None,
            Lie::HideTemperature => told.temp = None,
            _ => {}
        }
        if !self.running.is_empty() || self.waiting.is_empty() {
            self.idle = None;
        } else if self.present().next().is_some() {
            self.idle.get_or_insert(self.step);
        }

        for id in self.s.tick(self.zero + STEP * self.step, &told) {
            let j = self
                .waiting
                .iter()
                .copied()
                .find(|&w| self.job(w).item.id == id);
            let j = j.ok_or_else(|| format!("{id} started but was not waiting"))?;
            if self.parked.contains(&j) {
                return Err(format!("{id} started while parked"));
            }
            let broken = self.obstacles(j, &truth, true, &self.behind());
            if !broken.is_empty() {
                return Err(format!("{id} started in spite of {broken:?}"));
            }
            self.relaxed |= self.memory(j, &truth, false, &self.behind());
            let class = self.job(j).item.class;
            let passed = self.present().take_while(|w| *w != j);
            let passed: Vec<_> = passed
                .filter(|&w| self.job(w).item.class == class)
                .collect();
            self.overtaken.extend(passed);
            self.waiting.retain(|w| *w != j);
            self.running.push((j, self.step));
            self.started.insert(j, self.step);
        }
        match self.lie {
            // It cannot explain jobs it has not heard of.
            Lie::LateNews | Lie::Unwatched => Ok(()),
            _ => self.after(&truth),
        }
    }

    fn present(&self) -> impl Iterator<Item = usize> {
        self.waiting
            .iter()
            .copied()
            .filter(|w| !self.parked.contains(w))
    }

    /// Whether memory gates hold up this job. `patience` applies the exception for an idle queue.
    fn memory(&self, j: usize, m: &Metrics, patience: bool, behind: &[usize]) -> bool {
        let growth: u64 = self
            .running
            .iter()
            .filter(|(_, s)| self.step - s < 120)
            .map(|&(r, s)| self.job(r).item.budget - self.rss(r, s))
            .sum();
        // The memory of every earlier job that could be next is spoken for.
        let mut keyed: HashMap<&str, u64> = HashMap::new();
        let mut kept = 0;
        let earlier = self.present().take_while(|w| *w != j);
        for w in earlier.filter(|w| !behind.contains(w)) {
            let budget = self.job(w).item.budget;
            match self.key(w) {
                Some(k) => {
                    let most = keyed.entry(k).or_default();
                    *most = budget.max(*most);
                }
                None => kept += budget,
            }
        }
        let kept: u64 = kept + keyed.values().sum::<u64>();
        let need = growth + kept + self.job(j).item.budget + self.world.limits.mem_floor.0;
        let short = m.mem_available.is_some_and(|a| a < need)
            || m.mem_pressure
                .is_some_and(|p| p > self.world.limits.mem_pressure_max);
        let waited = self.idle.map_or(Duration::ZERO, |i| STEP * (self.step - i));
        let excused = patience
            && self.running.is_empty()
            && waited >= self.world.limits.mem_patience
            && m.mem_available.is_none_or(|a| a >= 256 * MB);
        short && !excused
    }

    /// Every rule that forbids this job to start now, named as in the reasons the scheduler gives.
    fn obstacles(
        &self,
        j: usize,
        m: &Metrics,
        patience: bool,
        behind: &[usize],
    ) -> Vec<&'static str> {
        let job = &self.job(j).item;
        let mut found = Vec::new();
        let earlier: Vec<_> = self.present().take_while(|w| *w != j).collect();
        let peers: Vec<_> = earlier
            .iter()
            .copied()
            .filter(|&w| self.job(w).item.class == job.class)
            .collect();
        let holds = |k: &str| self.running.iter().any(|r| self.key(r.0) == Some(k));

        if let Some(k) = self.key(j) {
            // Only who could start next has a claim: whoever waits behind others of its class has not.
            let mut claims = earlier.iter().filter(|&&w| self.key(w) == Some(k));
            if holds(k) || claims.any(|w| !behind.contains(w)) {
                found.push("lock");
            }
        }

        // If all who came earlier ran at once, as far as their locks let them, there must be room.
        let mut keyed: HashMap<&str, u32> = HashMap::new();
        let mut slots = self.weight(j);
        let running = self.running.iter().map(|r| r.0);
        let same = running.filter(|&r| self.job(r).item.class == job.class);
        for w in same.chain(peers.iter().copied()) {
            match self.key(w) {
                Some(k) => {
                    let most = keyed.entry(k).or_default();
                    *most = self.weight(w).max(*most);
                }
                None => slots += self.weight(w),
            }
        }
        if slots + keyed.values().sum::<u32>() > self.slots(job.class) {
            found.push("slot");
        }

        if self.memory(j, m, patience, behind) {
            found.push("memory");
        }
        if behind.contains(&j) {
            found.push("behind");
        }

        let additional = self
            .running
            .iter()
            .any(|r| self.job(r.0).item.class == Class::Heavy);
        if job.class == Class::Heavy && additional && !self.overtaken.contains(&j) {
            let limits = &self.world.limits;
            if m.cpu_idle.is_some_and(|i| i < limits.cpu_idle_min) {
                found.push("CPU:");
            }
            if m.temp.zip(limits.temp_max).is_some_and(|(t, max)| t > max) {
                found.push("cool");
            }
            let heavy = |j: &&usize| self.job(**j).item.class == Class::Heavy;
            let last = self
                .started
                .iter()
                .filter(|(j, _)| heavy(j))
                .map(|s| *s.1)
                .max();
            if last.is_some_and(|l| STEP * (self.step - l) < limits.settle) {
                found.push("settle");
            }
        }
        found
    }

    /// The jobs with an earlier one of their class that waits for something other than a lock. They have
    /// no claim on anything yet.
    fn behind(&self) -> Vec<usize> {
        let mut behind = Vec::new();
        let mut stopped = [false; 2];
        let mut keys: Vec<_> = self.running.iter().filter_map(|r| self.key(r.0)).collect();
        for w in self.present() {
            let stopped = &mut stopped[self.job(w).item.class as usize];
            if *stopped {
                behind.push(w);
                continue;
            }
            let key = self.key(w);
            *stopped = key.is_none_or(|k| !keys.contains(&k));
            keys.extend(key);
        }
        behind
    }

    /// What must hold between ticks.
    fn after(&mut self, m: &Metrics) -> Result<(), String> {
        for class in [Class::Heavy, Class::Light] {
            let of_class = self
                .running
                .iter()
                .filter(|r| self.job(r.0).item.class == class);
            let used: u32 = of_class.map(|r| self.weight(r.0)).sum();
            let (heavy, light) = self.s.used();
            let told = if class == Class::Heavy { heavy } else { light };
            if used != told {
                return Err(format!("{used} {class:?} slots in use, but it says {told}"));
            }
        }

        let waiting = self.s.waiting();
        let behind = self.behind();
        if waiting.len() != self.waiting.len() {
            return Err("a waiting job is missing".into());
        }
        let mut ahead = [0; 2];
        for &j in &self.waiting {
            let item = &self.job(j).item;
            let w = waiting.get(&item.id).ok_or("a waiting job has no reason")?;
            let ahead = &mut ahead[item.class as usize];
            if w.position != *ahead + 1 {
                return Err(format!(
                    "{} is at {}, not {}",
                    item.id,
                    w.position,
                    *ahead + 1
                ));
            }
            if self.parked.contains(&j) {
                if !w.reason.contains("run again") {
                    return Err(format!("{} is parked, not {:?}", item.id, w.reason));
                }
                continue;
            }
            *ahead += 1;
            // One that is behind another names the other's reason, and has its cause.
            let word = match w.cause {
                Cause::Lock => "the lock",
                Cause::Slot => "slot",
                Cause::Memory => "for memory",
                Cause::Cpu => "the CPU:",
                Cause::Temperature => "cool down",
                Cause::Settle => "settle",
                c => return Err(format!("{} has the cause {c:?}", item.id)),
            };
            if !w.reason.contains(word) {
                return Err(format!("{:?} is not {:?}", w.reason, w.cause));
            }
            // No obstacle at all means that it should have started. Patience is checked below.
            let true_reasons = self.obstacles(j, m, false, &behind);
            let said = match w
                .reason
                .starts_with("behind an earlier job that is waiting for ")
            {
                true => "behind",
                false if w.reason.starts_with("waiting for ") => &w.reason,
                false => return Err(format!("{:?} is not a reason", w.reason)),
            };
            if !true_reasons.iter().any(|r| said.contains(r)) {
                return Err(format!(
                    "{} waits for {true_reasons:?}, not {said:?}",
                    item.id
                ));
            }
        }

        // Nothing but a full machine may keep an idle queue idle.
        let hard = m.mem_available.is_some_and(|a| a < 256 * MB);
        if hard || !self.running.is_empty() || self.present().next().is_none() {
            self.stuck = None;
        } else {
            let since = *self.stuck.get_or_insert(self.step);
            let limit = self.world.limits.mem_patience + STEP;
            if STEP * (self.step - since) > limit {
                return Err(format!("nothing has started since step {since}"));
            }
        }

        // On a machine where only our jobs change, what we admit never eats into the floor.
        let floor = self.world.limits.mem_floor.0;
        let ours_alone = self.world.weather.len() == 1 && m.mem_available.is_some();
        let adopted = self.world.jobs.iter().any(|j| j.adopted);
        if ours_alone
            && !adopted
            && !self.relaxed
            && !self.running.is_empty()
            && self.available() < floor
        {
            return Err(format!("only {} left", Size(self.available())));
        }
        Ok(())
    }
}

/// Which random worlds to try. DACQ_SIM_SEEDS=100..5000 picks others.
fn seeds() -> std::ops::Range<u64> {
    let set = std::env::var("DACQ_SIM_SEEDS").unwrap_or("0..100".into());
    let (from, to) = set.split_once("..").unwrap();
    from.parse().unwrap()..to.parse().unwrap()
}

#[test]
fn every_rule_holds_in_random_worlds() {
    let mut started = 0;
    for seed in seeds() {
        let world = World::random(&mut Rng(seed));
        match run(&world, Lie::None) {
            Ok(s) => started += s.len(),
            Err(e) => panic!("seed {seed}, {e}\n{world:?}"),
        }
    }
    assert!(started > 500, "only {started} jobs ran");
}

/// Jobs that came later, however many, never make a job of their class start later. The same world is
/// run with and without them.
#[test]
fn later_jobs_never_delay_earlier_ones() {
    for seed in seeds() {
        let mut rng = Rng(seed);
        let mut world = World::random(&mut rng);
        // One class, on a machine where only our jobs use memory. Clients stay.
        world.weather.iter_mut().for_each(|w| w.mem_used = 0);
        for j in &mut world.jobs {
            j.item.class = Class::Heavy;
            (j.parks, j.cancelled, j.adopted) = (None, None, false);
        }
        let all = run(&world, Lie::Unwatched).unwrap_or_else(|e| panic!("seed {seed}, {e}"));
        world
            .jobs
            .truncate(rng.range(1, world.jobs.len() as u64) as usize);
        let few = run(&world, Lie::Unwatched).unwrap_or_else(|e| panic!("seed {seed}, {e}"));
        for (j, start) in few {
            assert!(
                all[&j] <= start,
                "seed {seed}: j{j} at {} not {start}\n{world:?}",
                all[&j]
            );
        }
    }
}

/// A simulation that never fails proves little. Break each rule in turn and see that it notices.
#[test]
fn the_simulation_notices_a_broken_rule() {
    for (lie, want) in [
        (Lie::MoreHeavySlots, "in spite of [\"slot\"]"),
        (Lie::MoreLightSlots, "in spite of [\"slot\"]"),
        (Lie::HideLocks, "in spite of [\"lock\"]"),
        (Lie::HideMemory, "in spite of [\"memory\"]"),
        (Lie::SmallBudgets, "in spite of [\"memory\"]"),
        (Lie::GrownAtOnce, "in spite of [\"memory\"]"),
        (Lie::HidePressure, "in spite of [\"memory\"]"),
        (Lie::HideCpu, "in spite of [\"CPU:\"]"),
        (Lie::HideTemperature, "in spite of [\"cool\"]"),
        (Lie::NoSettling, "in spite of [\"settle\"]"),
        (Lie::NoPatience, "in spite of [\"memory\"]"),
        (Lie::EndlessPatience, "nothing has started"),
        (Lie::LateNews, "\"behind\"]"),
        (Lie::HideParking, "started while parked"),
        (Lie::GhostJob, "in spite of [\"slot\"]"),
    ] {
        let found = seeds().find_map(|seed| {
            let error = run(&World::random(&mut Rng(seed)), lie).err()?;
            error.contains(want).then_some(error)
        });
        assert!(found.is_some(), "{lie:?} went unnoticed");
    }
}
