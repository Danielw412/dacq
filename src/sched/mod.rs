//! Decides which job starts next. Pure: no I/O, no tasks, no clock. Time and metrics are arguments.
//! See "Scheduler" in the design for the rules.

use std::{collections::HashMap, time::Instant};

use crate::{
    config::Queue,
    proto::{Class, Metrics},
};

/// A job as the scheduler sees it.
#[derive(Clone, Debug)]
pub struct Item {
    pub id: String,
    pub class: Class,
    pub weight: u32,
    pub budget: u64,
    pub lock_key: Option<String>,
}

/// Why a queued job has not started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Waiting {
    /// 1 is next.
    pub position: u32,
    pub reason: String,
}

pub struct Scheduler {}

#[expect(unused_variables, reason = "not implemented yet")]
impl Scheduler {
    pub fn new(limits: Queue) -> Scheduler {
        Scheduler {}
    }

    pub fn add(&mut self, now: Instant, item: Item) {
        todo!()
    }

    /// Keeps a job's place but skips it until `unpark`.
    pub fn park(&mut self, now: Instant, id: &str) {
        todo!()
    }

    pub fn unpark(&mut self, id: &str) {
        todo!()
    }

    /// Records a job that is already running, after a daemon restart.
    pub fn adopt(&mut self, now: Instant, item: Item) {
        todo!()
    }

    /// Forgets a job, queued or running.
    pub fn remove(&mut self, id: &str) {
        todo!()
    }

    /// Reports a running job's current memory.
    pub fn set_rss(&mut self, id: &str, rss: u64) {
        todo!()
    }

    /// The jobs to start now, in order. They count as running from here on.
    pub fn tick(&mut self, now: Instant, metrics: &Metrics) -> Vec<String> {
        todo!()
    }

    /// Parked jobs older than the TTL. The caller removes them.
    pub fn expired(&self, now: Instant) -> Vec<String> {
        todo!()
    }

    /// Every queued job, as of the last tick.
    pub fn waiting(&self) -> HashMap<String, Waiting> {
        todo!()
    }

    /// Heavy and light slots in use.
    pub fn used(&self) -> (u32, u32) {
        todo!()
    }
}
