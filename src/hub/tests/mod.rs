//! Whole fleets in one process, on loopback, with a faster clock (`net::pace`).

mod fakes;
mod fleet;
mod hostile;
mod loss;
pub mod workspace;

pub use fakes::{queued_job, status};
