//! Starts a command so that its whole process tree can be measured and killed.

use std::{ffi::OsString, io, path::PathBuf, process::Stdio};

use tokio::io::{AsyncRead, AsyncWrite};

use crate::proto::{Outcome, TreeRef};

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(windows, path = "windows.rs")]
#[cfg_attr(not(any(target_os = "linux", windows)), path = "other.rs")]
mod os;

pub struct Spec {
    pub argv: Vec<OsString>,
    pub dir: PathBuf,
    /// Added to this process's environment, or the whole of it with `clear_env`.
    pub env: Vec<(OsString, OsString)>,
    pub clear_env: bool,
    pub stdin: Stdio,
    pub stdout: Stdio,
    pub stderr: Stdio,
    pub low_priority: bool,
}

/// A running tree. Dropping it kills the tree.
pub struct Process(os::Process);

pub type Input = Box<dyn AsyncWrite + Send + Unpin>;
pub type Output = Box<dyn AsyncRead + Send + Unpin>;

impl Process {
    /// Fails if the command cannot be found or started. Nothing is left running then. Call it inside the
    /// runtime.
    pub fn start(spec: Spec) -> io::Result<Process> {
        os::Process::start(spec).map(Process)
    }

    pub fn tree(&self) -> TreeRef {
        self.0.tree()
    }

    /// The parent's end of each stream that was `Stdio::piped()`. Each can be taken once.
    pub fn take_stdin(&mut self) -> Option<Input> {
        self.0.take_stdin()
    }

    pub fn take_stdout(&mut self) -> Option<Output> {
        self.0.take_stdout()
    }

    pub fn take_stderr(&mut self) -> Option<Output> {
        self.0.take_stderr()
    }

    /// Returns once the command has exited and any leftover children are dead. Cancel safe.
    /// A non-zero exit is not an error.
    pub async fn wait(&mut self) -> io::Result<Outcome> {
        self.0.wait().await
    }

    /// Current resident memory of the tree.
    pub fn rss(&self) -> io::Result<u64> {
        self.0.rss()
    }

    /// Asks the tree to stop, as Ctrl-C would. For a signal that reached only dacq: a Ctrl-C typed at a
    /// terminal already reaches the tree by itself (the terminal is handed over on Linux, the console is
    /// shared on Windows), and the tree must never see one twice. Does nothing on Windows.
    pub fn interrupt(&self) -> io::Result<()> {
        self.0.interrupt()
    }

    /// Ends the tree: politely, then by force after a grace period. Safe to call twice.
    pub async fn kill(&mut self) -> io::Result<()> {
        self.0.kill().await
    }
}

/// Whether any process of a tree started earlier, perhaps by another dacq process, still runs.
/// A reused PID counts as not alive. So does a tree in a sandbox with PIDs of its own, seen from outside:
/// false is no proof that a job has ended while its client is still connected.
pub fn alive(tree: TreeRef) -> bool {
    os::alive(tree)
}

/// Resident memory of a tree this process did not start.
pub fn tree_rss(tree: TreeRef) -> io::Result<u64> {
    os::tree_rss(tree)
}

/// Kills a tree this process did not start. One that is already gone is not an error.
pub async fn kill_tree(tree: TreeRef) -> io::Result<()> {
    os::kill_tree(tree).await
}
