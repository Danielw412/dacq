//! Decides which job starts next. Pure: no I/O, no tasks, no clock. Time and metrics are arguments.
//! See "Scheduler" in the design for the rules.
//!
//! A tick walks the line once, in order of arrival. A job that has to wait still takes its slots and
//! memory out of what later jobs may use. If it waits for anything but its lock, its whole class waits
//! behind it. That is what keeps a later job from ever delaying an earlier one.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use crate::{
    config::{Queue, Size},
    proto::{Class, Metrics},
};

#[cfg(test)]
mod tests;

/// How long a job may take to grow into its budget. Until then the part it does not use yet is kept.
pub const GROWTH: Duration = Duration::from_secs(60);
/// Patience never starts a job with less than this available.
const HARD_FLOOR: u64 = 256 << 20;
/// How soon to look again at a job that waits for better readings.
const RECHECK: Duration = Duration::from_secs(1);
/// How often a job that waits for the end of a pause hears how long that takes.
const PAUSE_NEWS: Duration = Duration::from_secs(60);

/// A job as the scheduler sees it.
#[derive(Clone, Debug)]
pub struct Item {
    pub id: String,
    pub class: Class,
    pub weight: u32,
    pub budget: u64,
    pub lock_key: Option<String>,
}

/// Holds every job back for a while, except those with one lock key.
#[derive(Clone, Debug)]
pub struct Paused {
    pub until: Instant,
    pub reason: String,
    pub except_lock: Option<String>,
}

impl Paused {
    /// Why a job has to wait, or None if it need not.
    fn holds(&self, now: Instant, item: &Item) -> Option<String> {
        if self.except_lock.is_some() && self.except_lock == item.lock_key {
            return None;
        }
        let left = self.until.duration_since(now).as_secs().div_ceil(60);
        Some(format!(
            "this machine is paused: {}, {left}m left",
            self.reason
        ))
    }
}

/// What a reason comes down to, for statistics. A job behind another one waits for what that one waits
/// for: that is what would have to change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    Lock,
    Slot,
    Memory,
    Cpu,
    Temperature,
    Settle,
    Pause,
    /// Its client left with exit 75 and has not come back yet.
    Parked,
    /// Not looked at yet, or written by a newer dacq.
    #[serde(other)]
    Other,
}

/// Why a queued job has not started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Waiting {
    /// 1 is next. Each class has its own line.
    pub position: u32,
    pub reason: String,
    pub cause: Cause,
}

pub struct Scheduler {
    limits: Queue,
    /// In order of arrival.
    queued: Vec<Queued>,
    running: Vec<Running>,
    last_heavy: Option<Instant>,
    /// Since when nothing of ours runs although a job waits for memory.
    short_since: Option<Instant>,
    recheck: Option<Duration>,
    paused: Option<Paused>,
}

struct Queued {
    item: Item,
    parked: Option<Instant>,
    /// A later job of its class went first while this one waited for its lock. The gates that are there
    /// for the comfort of running jobs no longer apply, or the later job could delay this one.
    overtaken: bool,
    reason: String,
    cause: Cause,
}

struct Running {
    item: Item,
    since: Instant,
    rss: u64,
}

struct Wait {
    reason: String,
    /// A job that waits only for its lock lets later ones use what it leaves over.
    cause: Cause,
    /// When to look again even if no job starts or ends.
    recheck: Option<Duration>,
}

/// What jobs in line have left for the next one.
#[derive(Default)]
struct Room {
    /// Slots in use or kept, per class.
    slots: [u32; 2],
    /// Available memory above the floor, less what running jobs may still grow into and what is kept.
    /// Can be negative. None when unknown.
    mem: Option<i128>,
    kept_mem: u64,
    locks: HashMap<String, Share>,
}

/// Jobs with one lock key never overlap, so together they need only the most that one of them needs.
#[derive(Default)]
struct Share {
    slots: [u32; 2],
    mem: u64,
    held: bool,
}

impl Room {
    fn run(&mut self, item: &Item, still_to_grow: u64) {
        self.slots[item.class as usize] += item.weight;
        if let Some(m) = &mut self.mem {
            *m -= i128::from(still_to_grow);
        }
        if let Some(k) = &item.lock_key {
            let share = self.locks.entry(k.clone()).or_default();
            share.slots[item.class as usize] = item.weight;
            share.held = true;
        }
    }

    fn keep(&mut self, item: &Item) {
        let class = item.class as usize;
        let (mut slots, mut mem) = (item.weight, item.budget);
        if let Some(k) = &item.lock_key {
            let share = self.locks.entry(k.clone()).or_default();
            slots = slots.saturating_sub(share.slots[class]);
            mem = mem.saturating_sub(share.mem);
            share.slots[class] += slots;
            share.mem += mem;
        }
        self.slots[class] += slots;
        self.kept_mem = self.kept_mem.saturating_add(mem);
        if let Some(m) = &mut self.mem {
            *m -= i128::from(mem);
        }
    }
}

impl Scheduler {
    pub fn new(limits: Queue) -> Scheduler {
        Scheduler {
            limits,
            queued: Vec::new(),
            running: Vec::new(),
            last_heavy: None,
            short_since: None,
            recheck: None,
            paused: None,
        }
    }

    pub fn pause(&mut self, pause: Paused) {
        self.paused = Some(pause);
    }

    /// Ends a pause, and says what it was.
    pub fn unpause(&mut self) -> Option<Paused> {
        self.paused.take()
    }

    pub fn paused(&self, now: Instant) -> Option<&Paused> {
        self.paused.as_ref().filter(|p| p.until > now)
    }

    /// A weight above the number of slots would never fit, so it becomes all of them.
    fn fit(&self, mut item: Item) -> Item {
        item.weight = match item.class {
            Class::Heavy => item.weight.clamp(1, self.limits.heavy_slots.max(1)),
            Class::Light => 1,
        };
        item
    }

    /// Puts a job at the end of the line.
    pub fn add(&mut self, item: Item) {
        self.queued.push(Queued {
            item: self.fit(item),
            parked: None,
            overtaken: false,
            reason: "waiting for the queue to look at it".into(),
            cause: Cause::Other,
        });
    }

    /// Keeps a job's place but skips it until `unpark`.
    pub fn park(&mut self, now: Instant, id: &str) {
        if let Some(q) = self.queued.iter_mut().find(|q| q.item.id == id) {
            q.parked = Some(now);
            q.reason = "waiting for its command to be run again".into();
            q.cause = Cause::Parked;
        }
    }

    pub fn unpark(&mut self, id: &str) {
        if let Some(q) = self.queued.iter_mut().find(|q| q.item.id == id) {
            q.parked = None;
        }
    }

    /// Records a job that is already running, after a daemon restart.
    pub fn adopt(&mut self, now: Instant, item: Item) {
        self.running.push(Running {
            item: self.fit(item),
            since: now,
            rss: 0,
        });
    }

    /// Forgets a job, queued or running.
    pub fn remove(&mut self, id: &str) {
        self.queued.retain(|q| q.item.id != id);
        self.running.retain(|r| r.item.id != id);
    }

    /// Reports a running job's current memory. It matters only during its first [`GROWTH`].
    pub fn set_rss(&mut self, id: &str, rss: u64) {
        if let Some(r) = self.running.iter_mut().find(|r| r.item.id == id) {
            r.rss = rss;
        }
    }

    /// The jobs to start now, in order. They count as running from here on.
    pub fn tick(&mut self, now: Instant, metrics: &Metrics) -> Vec<String> {
        self.recheck = None;
        if !self.running.is_empty() || self.queued.is_empty() {
            self.short_since = None;
        }
        let mut room = Room {
            mem: metrics
                .mem_available
                .map(|a| i128::from(a) - i128::from(self.limits.mem_floor.0)),
            ..Room::default()
        };
        for r in &self.running {
            let growing = now.duration_since(r.since) < GROWTH;
            let left = r.item.budget.saturating_sub(r.rss);
            room.run(&r.item, if growing { left } else { 0 });
        }

        let paused = self.paused(now).cloned();
        let holds = |item: &Item| paused.as_ref().and_then(|p| p.holds(now, item));
        let mut started = Vec::new();
        let mut stopped: [Option<(String, Cause)>; 2] = [None, None];
        for mut q in std::mem::take(&mut self.queued) {
            let class = q.item.class;
            if q.parked.is_some() {
                // Skipped, and keeps nothing from others.
            } else if let Some(why) = holds(&q.item) {
                // The same. Those that may start must not wait for it.
                (q.reason, q.cause) = (why, Cause::Pause);
                self.recheck = Some(self.recheck.map_or(PAUSE_NEWS, |r| r.min(PAUSE_NEWS)));
            } else if let Some((why, cause)) = &stopped[class as usize] {
                q.reason = format!("behind an earlier job that is {why}");
                q.cause = *cause;
            } else if let Some(wait) = self.gate(now, metrics, &room, &q) {
                room.keep(&q.item);
                if let Some(d) = wait.recheck {
                    self.recheck = Some(self.recheck.map_or(d, |r| r.min(d)));
                }
                if wait.cause != Cause::Lock {
                    stopped[class as usize] = Some((wait.reason.clone(), wait.cause));
                }
                (q.reason, q.cause) = (wait.reason, wait.cause);
            } else {
                room.run(&q.item, q.item.budget);
                for earlier in &mut self.queued {
                    earlier.overtaken |= earlier.item.class == class
                        && earlier.parked.is_none()
                        && holds(&earlier.item).is_none();
                }
                if class == Class::Heavy {
                    self.last_heavy = Some(now);
                }
                started.push(q.item.id.clone());
                self.running.push(Running {
                    item: q.item,
                    since: now,
                    rss: 0,
                });
                continue;
            }
            self.queued.push(q);
        }
        started
    }

    /// Why a job cannot start now, or None if it can.
    fn gate(&mut self, now: Instant, m: &Metrics, room: &Room, q: &Queued) -> Option<Wait> {
        let blocked = |cause, reason, recheck| {
            Some(Wait {
                reason,
                cause,
                recheck,
            })
        };
        let item = &q.item;
        if let Some(k) = &item.lock_key
            && let Some(share) = room.locks.get(k)
        {
            let who = if share.held {
                "a running job holds"
            } else {
                "an earlier job gets first"
            };
            return Some(Wait {
                reason: format!("waiting for the lock {k:?}, which {who}"),
                cause: Cause::Lock,
                recheck: None,
            });
        }

        let (total, used, name) = match item.class {
            Class::Heavy => (self.limits.heavy_slots, self.used().0, "heavy"),
            Class::Light => (self.limits.light_slots, self.used().1, "light"),
        };
        let taken = room.slots[item.class as usize];
        if taken + item.weight > total {
            let what = match item.weight {
                1 => format!("a {name} slot"),
                n => format!("{n} {name} slots"),
            };
            let kept = match taken.saturating_sub(used) {
                0 => String::new(),
                n => format!(", {n} kept for an earlier job"),
            };
            return blocked(
                Cause::Slot,
                format!("waiting for {what}: {used} of {total} in use{kept}"),
                None,
            );
        }

        if let Some(reason) = self.short_of_memory(m, room, item) {
            let alone = self.running.is_empty();
            let patient = alone && {
                let since = *self.short_since.get_or_insert(now);
                now.duration_since(since) >= self.limits.mem_patience
            };
            if !patient {
                return blocked(Cause::Memory, reason, Some(RECHECK));
            }
            if let Some(a) = m.mem_available.filter(|a| *a < HARD_FLOOR) {
                return blocked(
                    Cause::Memory,
                    format!("waiting for memory: this machine has only {} left", Size(a)),
                    Some(RECHECK),
                );
            }
        }

        // The rest only spares other heavy jobs, so light ones cannot use it to starve a heavy one.
        let additional = self.running.iter().any(|r| r.item.class == Class::Heavy);
        if item.class == Class::Light || !additional || q.overtaken {
            return None;
        }
        if let Some(idle) = m.cpu_idle.filter(|i| *i < self.limits.cpu_idle_min) {
            let min = self.limits.cpu_idle_min;
            return blocked(
                Cause::Cpu,
                format!("waiting for the CPU: {idle:.0}% idle, needs {min:.0}%"),
                Some(RECHECK),
            );
        }
        if let Some(max) = self.limits.temp_max
            && let Some(t) = m.temp.filter(|t| *t > max)
        {
            return blocked(
                Cause::Temperature,
                format!("waiting for the CPU to cool down: {t:.0} C, limit {max:.0} C"),
                Some(RECHECK),
            );
        }
        if let Some(t) = self.last_heavy {
            let left = self.limits.settle.saturating_sub(now.duration_since(t));
            if !left.is_zero() {
                return blocked(
                    Cause::Settle,
                    "waiting for the job that just started to settle".into(),
                    Some(left),
                );
            }
        }
        None
    }

    fn short_of_memory(&self, m: &Metrics, room: &Room, item: &Item) -> Option<String> {
        if let Some(free) = room.mem.filter(|f| *f < i128::from(item.budget)) {
            // Without what is kept for others, so that the numbers add up for a reader.
            let free = free + i128::from(room.kept_mem);
            let kept = match room.kept_mem {
                0 => String::new(),
                n => format!(", {} of it kept for an earlier job", Size(n)),
            };
            return Some(format!(
                "waiting for memory: needs {}, {} free above the {} floor{kept}",
                Size(item.budget),
                Size(u64::try_from(free.max(0)).unwrap_or(u64::MAX)),
                self.limits.mem_floor,
            ));
        }
        let max = self.limits.mem_pressure_max;
        let pressure = m.mem_pressure.filter(|p| *p > max)?;
        Some(format!(
            "waiting for memory pressure to ease: {pressure:.0}% now, limit {max:.0}%"
        ))
    }

    /// Parked jobs older than the TTL. The caller removes them.
    pub fn expired(&self, now: Instant) -> Vec<String> {
        let old = |t: Instant| now.duration_since(t) >= self.limits.park_ttl;
        self.queued
            .iter()
            .filter(|q| q.parked.is_some_and(old))
            .map(|q| q.item.id.clone())
            .collect()
    }

    /// How long nothing can change unless a job arrives or ends. Call it after a tick. None means for
    /// ever.
    pub fn quiet_for(&self, now: Instant) -> Option<Duration> {
        self.queued
            .iter()
            .filter_map(|q| q.parked)
            .map(|t| self.limits.park_ttl.saturating_sub(now.duration_since(t)))
            .chain(self.recheck)
            .chain(self.paused(now).map(|p| p.until.duration_since(now)))
            .min()
    }

    /// Every queued job, as of the last tick.
    pub fn waiting(&self) -> HashMap<String, Waiting> {
        let mut ahead = [0; 2];
        let place = |q: &Queued| {
            let ahead = &mut ahead[q.item.class as usize];
            let waiting = Waiting {
                position: *ahead + 1,
                reason: q.reason.clone(),
                cause: q.cause,
            };
            *ahead += u32::from(q.parked.is_none());
            (q.item.id.clone(), waiting)
        };
        self.queued.iter().map(place).collect()
    }

    /// Heavy and light slots in use.
    pub fn used(&self) -> (u32, u32) {
        let sum = |c| {
            let of_class = self.running.iter().filter(|r| r.item.class == c);
            of_class.map(|r| r.item.weight).sum()
        };
        (sum(Class::Heavy), sum(Class::Light))
    }
}
