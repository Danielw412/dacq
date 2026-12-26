//! Types shared by the client, the daemon and the hub.
//!
//! Everything here crosses a process boundary, possibly between two versions of dacq: add optional
//! fields freely, never change the meaning of one. Times are Unix milliseconds, sizes are bytes.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

/// Peers that speak another version are refused with a message naming both.
pub const VERSION: u32 = 1;

/// Exit codes that dacq itself uses. See docs/DESIGN.md.
pub mod exit {
    pub const STILL_QUEUED: i32 = 75;
    pub const INFRASTRUCTURE: i32 = 76;
    pub const TIME_LIMIT: i32 = 124;
    pub const USAGE: i32 = 125;
    pub const CANCELLED: i32 = 130;
}

/// Set to the job ID in the environment of every job. Its presence means "already admitted".
pub const ENV_JOB: &str = "DACQ_JOB";

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    Heavy,
    Light,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Queued,
    /// The client left with exit 75; its place is kept.
    Parked,
    Running,
    Exited,
    Cancelled,
    /// Parked for too long.
    Expired,
    /// Its process or its node vanished.
    Lost,
}

impl State {
    /// Whether a job in this state will never change again.
    pub fn is_final(self) -> bool {
        !matches!(self, State::Queued | State::Parked | State::Running)
    }
}

/// Short, public display text supplied at the origin. It never affects admission or execution.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobLabel {
    pub project: String,
    pub purpose: String,
}

impl JobLabel {
    pub const PROJECT_LIMIT: usize = 48;
    pub const PURPOSE_LIMIT: usize = 80;

    fn is_empty(&self) -> bool {
        self.project.is_empty() && self.purpose.is_empty()
    }

    /// Bound text from other versions too. A project is a name, never a path.
    pub fn display(&self) -> Self {
        let clean = |s: &str, limit| {
            s.trim()
                .chars()
                .filter(|c| !c.is_control())
                .take(limit)
                .collect()
        };
        let name = self.project.rsplit(['/', '\\']).next().unwrap_or_default();
        Self {
            project: clean(name, Self::PROJECT_LIMIT),
            purpose: clean(&self.purpose, Self::PURPOSE_LIMIT),
        }
    }
}

/// What a caller asks for.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobSpec {
    #[serde(skip_serializing_if = "JobLabel::is_empty")]
    pub label: JobLabel,
    /// For a lease this is only shown to people: the client runs the command itself, and may have
    /// arguments that are not UTF-8.
    pub argv: Vec<String>,
    /// Absolute, on the machine that receives the spec.
    pub dir: String,
    /// Full environment of a submitted job. Empty for leases.
    pub env: Vec<(String, String)>,
    /// None lets the daemon choose.
    pub class: Option<Class>,
    /// Heavy slots; None means 1.
    pub weight: Option<u32>,
    /// None means learned, else a default.
    pub mem: Option<u64>,
    /// Jobs with the same key never overlap.
    pub lock_key: Option<String>,
    /// Agent session, part of a parked ticket's identity.
    pub session: Option<String>,
    pub time_limit_ms: Option<u64>,
    pub require: Requirements,
    /// Files to copy back from a remote workspace.
    pub pull: Vec<String>,
}

/// Restricts which node may run a job. Empty matches any.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Requirements {
    pub node: Option<String>,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub tools: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub spec: JobSpec,
    pub state: State,
    pub class: Class,
    /// Memory set aside for it.
    pub budget: u64,
    /// Place in line, 1 is next. None when not waiting.
    pub position: Option<u32>,
    /// Why it waits, for people.
    pub reason: Option<String>,
    /// Node that sent it, for remote jobs.
    pub origin: Option<String>,
    /// Node that runs it, for offloaded jobs.
    pub node: Option<String>,
    pub tree: Option<TreeRef>,
    pub created_ms: u64,
    pub started_ms: Option<u64>,
    pub ended_ms: Option<u64>,
    pub outcome: Option<Outcome>,
}

impl Job {
    /// One that waits.
    pub fn new(id: String, class: Class, spec: JobSpec) -> Job {
        Job {
            id,
            spec,
            state: State::Queued,
            class,
            budget: 0,
            position: None,
            reason: None,
            origin: None,
            node: None,
            tree: None,
            created_ms: now_ms(),
            started_ms: None,
            ended_ms: None,
            outcome: None,
        }
    }
}

/// Names a process tree so that a reused PID is never mistaken for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeRef {
    pub pid: u32,
    /// Opaque: clock ticks since boot on Linux, a FILETIME on Windows.
    pub start: u64,
}

/// How a command ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    /// What `dacq run` or `dacq wait` exits with: the command's own code, 128 + n when signal n ended
    /// it on Unix, or `exit::TIME_LIMIT` or `exit::CANCELLED` when dacq ended it for that reason.
    pub code: i32,
    /// Highest resident memory of the whole tree.
    pub peak_rss: u64,
    pub cpu_ms: u64,
}

/// One reading of a machine. None means this platform cannot tell.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Metrics {
    pub cpus: u32,
    /// Percent, since the previous reading.
    pub cpu_idle: Option<f32>,
    pub mem_total: Option<u64>,
    pub mem_available: Option<u64>,
    /// PSI memory "some avg10", percent. Linux only.
    pub mem_pressure: Option<f32>,
    /// CPU package, Celsius.
    pub temp: Option<f32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub name: String,
    pub version: String,
    /// As in `std::env::consts`: "linux", "windows".
    pub os: String,
    pub arch: String,
    /// Such as "node24", "cargo".
    pub tools: Vec<String>,
    pub accept_remote: bool,
    /// host:port of its network listener.
    pub addr: Option<String>,
    pub heavy_slots: u32,
    pub light_slots: u32,
    pub heavy_used: u32,
    pub light_used: u32,
    pub metrics: Metrics,
    /// Waiting and running.
    pub jobs: Vec<Job>,
    /// Repository IDs with a ready checkout.
    pub warm_repos: Vec<String>,
    pub paused: Option<Pause>,
}

/// A machine that starts no jobs for a while. Those that run go on.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Pause {
    /// It ends by itself: whoever asked for it may be gone by then.
    pub until_ms: u64,
    /// For those who have to wait.
    pub reason: String,
    /// Jobs with this lock key still start.
    pub except_lock: Option<String>,
}

/// The hub's view of one node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeState {
    pub node: NodeStatus,
    pub last_seen_ms: u64,
    pub online: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WaitingJob {
    pub origin: String,
    pub label: JobLabel,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Fleet {
    pub hub: String,
    pub nodes: Vec<NodeState>,
    /// Length of the global queue.
    pub queued: u32,
    /// First jobs still awaiting placement, in order. Older hubs report only the count.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting: Vec<WaitingJob>,
}

/// The first frame a local client sends. One request per connection.
///
/// This enum is separate from [`crate::hub::NetRequest`] on purpose: a request that is only allowed
/// locally cannot even be parsed from the network.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Request {
    /// Wait for a slot, then hold it while the client runs the command. Replies are [`Event`]s; after
    /// `Granted` the client sends [`Report`]s. Closing the connection ends the lease.
    Lease {
        spec: JobSpec,
        max_wait_ms: Option<u64>,
    },
    /// Queue a job that the daemon runs. Reply: [`Job`].
    Submit { spec: JobSpec },
    /// Run on another machine if one is free. Replies: [`Event`]s and output frames, ending with
    /// `Finished`, or `Local`. Closing the connection cancels the job, and the client must not run the
    /// command itself after that: only `Local` says that it is safe.
    Offload {
        spec: JobSpec,
        /// If the command has not started by then, the daemon withdraws it and replies `Local`.
        max_wait_ms: Option<u64>,
    },
    /// Reply: `Vec<Job>`, newest first, finished ones included.
    Jobs,
    /// Reply: [`Job`] once it is final.
    Wait { id: String },
    /// Reply: output frames, then an End frame.
    Logs {
        id: String,
        follow: bool,
        /// Only the last n lines.
        tail: Option<u32>,
    },
    /// Reply: [`Job`].
    Cancel { id: String },
    /// Start no jobs for a while. Asking again with the same reason and key starts the time anew; anything
    /// else is refused until the pause is over. Reply: [`Pause`].
    Pause {
        for_ms: u64,
        reason: String,
        except_lock: Option<String>,
    },
    /// End the pause. Reply: `Option<Pause>`, what it was.
    Resume,
    /// Which jobs end if the daemon stops: those that it runs, and those that it has sent to other
    /// machines. Reply: `Vec<Job>`, oldest first.
    Tied,
    /// Reply: [`NodeStatus`].
    Status,
    /// Reply: `Option<Fleet>`.
    Fleet,
}

/// What a lease holder tells the daemon.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "did", rename_all = "snake_case")]
pub enum Report {
    Started { tree: TreeRef },
    Finished { outcome: Outcome },
}

/// Progress of a lease or an offloaded job.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    Queued {
        id: String,
        position: u32,
        reason: String,
    },
    Granted {
        id: String,
    },
    /// The maximum wait passed. The place in line is kept; the connection ends.
    Parked {
        id: String,
        position: u32,
        reason: String,
    },
    /// While queued, the end. After `Granted`, a request: the client kills its tree, reports
    /// `Finished`, and exits.
    Cancelled {
        id: String,
    },
    /// Another machine starts the command now.
    Started {
        id: String,
        node: String,
    },
    /// The offloaded job is final.
    Finished {
        job: Box<Job>,
    },
    /// Nothing started anywhere: take a lease and run it here.
    Local {
        reason: String,
    },
}

/// Wraps every JSON reply to a request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reply<T> {
    Ok(T),
    /// For people; it says what to do next.
    Err(String),
}

impl<T> From<Reply<T>> for anyhow::Result<T> {
    fn from(r: Reply<T>) -> Self {
        match r {
            Reply::Ok(v) => Ok(v),
            Reply::Err(e) => Err(anyhow::Error::msg(e)),
        }
    }
}
