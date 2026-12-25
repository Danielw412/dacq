//! Copies a dirty git working tree to another machine and keeps warm checkouts there.

use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
};

use crate::{config, daemon::Output};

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

fn todo_error() -> Error {
    Error::Unsupported("sending workspaces is not implemented yet".into())
}

/// The caller's working tree, on the origin.
#[derive(Clone, Debug)]
pub struct Source {
    /// Same for every clone of a repository, on every machine. Safe as a file name.
    pub repo_id: String,
    pub root: PathBuf,
    /// The job's directory inside `root`, slash separated, "." for the root itself.
    pub rel_dir: String,
    /// HEAD's latest ancestors, newest first, so that the worker can say what it has.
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

#[expect(unused_variables, reason = "not implemented yet")]
impl Source {
    /// Inspects the repository around `dir`. Changes nothing.
    pub async fn open(dir: &Path) -> Result<Source> {
        Err(todo_error())
    }

    /// Writes the working tree to `out` as a thin pack against `have`, which is a subset of `recent`.
    /// The user's index, refs, objects and files stay untouched.
    pub async fn pack(
        &self,
        have: &[String],
        out: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<Snapshot> {
        Err(todo_error())
    }
}

/// A worker's mirrors and warm trees.
pub struct Cache {}

#[expect(unused_variables, reason = "not implemented yet")]
impl Cache {
    pub fn open(dir: &Path, limits: &config::Workspace) -> Result<Arc<Cache>> {
        Err(todo_error())
    }

    /// Which of these commits the mirror already holds.
    pub async fn have(&self, repo_id: &str, commits: &[String]) -> Result<Vec<String>> {
        Err(todo_error())
    }

    /// Stores a pack made by [`Source::pack`].
    pub async fn receive(
        &self,
        repo_id: &str,
        pack: &mut (dyn AsyncRead + Send + Unpin),
    ) -> Result<()> {
        Err(todo_error())
    }

    /// Claims a warm tree, moves it to `snapshot` and installs dependencies if they changed. Waits if
    /// every tree is busy. What setup prints goes to `log`.
    pub async fn checkout(
        self: &Arc<Self>,
        snapshot: &Snapshot,
        log: mpsc::Sender<Output>,
    ) -> Result<Tree> {
        Err(todo_error())
    }

    /// Repositories with a ready tree.
    pub fn warm(&self) -> Vec<String> {
        Vec::new()
    }
}

/// A checkout claimed by one job. Dropping it gives the tree back.
pub struct Tree {
    pub root: PathBuf,
    /// The snapshot's `rel_dir` inside `root`.
    pub dir: PathBuf,
}

#[expect(unused_variables, reason = "not implemented yet")]
impl Tree {
    /// Writes the files that match as a tar stream, relative to `root`.
    pub async fn collect(
        &self,
        globs: &[String],
        out: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<()> {
        Err(todo_error())
    }
}

/// Unpacks a [`Tree::collect`] stream under `root`. Refuses anything that would land outside it.
#[expect(unused_variables, reason = "not implemented yet")]
pub async fn extract(tar: &mut (dyn AsyncRead + Send + Unpin), root: &Path) -> Result<()> {
    Err(todo_error())
}

/// Replaces one path with another in a byte stream, also when it is split between chunks.
pub struct Rewriter {}

#[expect(unused_variables, reason = "not implemented yet")]
impl Rewriter {
    pub fn new(from: &str, to: &str) -> Rewriter {
        Rewriter {}
    }

    /// Returns what is ready to pass on. Holds back only what could be the start of a match.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        chunk.to_vec()
    }

    pub fn finish(self) -> Vec<u8> {
        Vec::new()
    }
}
