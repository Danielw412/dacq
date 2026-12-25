//! Copies a dirty git working tree to another machine and keeps warm checkouts there.

use std::{
    fmt,
    path::{Path, PathBuf},
};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncRead;

mod archive;
mod cache;
mod git;
mod rewrite;
mod setup;
mod source;

pub use cache::{Cache, Tree};
pub use rewrite::Rewriter;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug)]
pub enum Error {
    /// This tree cannot be sent, such as one with submodules. Says why. Run the job locally.
    Unsupported(String),
    Failed(anyhow::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Error::Unsupported(why) => write!(f, "{why}"),
            Error::Failed(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        Error::Failed(e)
    }
}

/// The caller's working tree, on the origin.
#[derive(Clone, Debug)]
pub struct Source {
    /// Same for every clone of a repository, on every machine. Safe as a file name.
    pub repo_id: String,
    pub root: PathBuf,
    /// The job's directory inside `root`, slash separated, "." for the root itself.
    pub rel_dir: String,
    /// Objects the worker may have already, for [`Cache::have`]: HEAD's latest ancestors, newest first,
    /// then the latest commits of other branches and the content of big uncommitted files.
    pub recent: Vec<String>,
}

/// Names the exact tree a job runs on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub repo_id: String,
    /// A synthetic commit that holds the dirty tree.
    pub commit: String,
    pub rel_dir: String,
}

/// Unpacks a [`Tree::collect`] stream under `root`. The machine that sent it does not decide what is
/// written here: a file is refused unless it matches `globs` as seen from `rel_dir`, and lands below `root`.
pub async fn extract(
    tar: &mut (dyn AsyncRead + Send + Unpin),
    root: &Path,
    globs: &[String],
    rel_dir: &str,
) -> Result<()> {
    let wanted = archive::Patterns::new(globs, rel_dir)?;
    Ok(archive::extract(tar, root, wanted).await?)
}

/// Runs file work that can be slow on another thread.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .context("a file task failed")?
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
