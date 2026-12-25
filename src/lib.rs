//! dacq queues heavy commands started by coding agents, on one machine or a small fleet.
//! docs/DESIGN.md describes how the parts fit together.

pub mod cli;
pub mod client;
pub mod config;
pub mod daemon;
pub mod hub;
#[allow(unsafe_code)]
pub mod ipc;
#[allow(unsafe_code)]
pub mod metrics;
#[allow(unsafe_code)]
pub mod proc;
pub mod proto;
pub mod sched;
#[allow(unsafe_code)]
pub mod setup;
pub mod store;
pub mod wire;
pub mod workspace;

/// A boxed future, for the traits that are used as objects.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;
