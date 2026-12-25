//! Stands in for `crate::workspace`. A "tree" is one file, `input`, whose text can also script a checkout.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
};

pub use crate::workspace::{Error, Result, Snapshot};
use crate::{config, daemon::Output};

pub struct Source {
    pub repo_id: String,
    pub root: PathBuf,
    pub rel_dir: String,
    pub recent: Vec<String>,
}

fn io(e: std::io::Error) -> Error {
    Error::Failed(e.into())
}

impl Source {
    pub async fn open(dir: &Path) -> Result<Source> {
        let root = dir.ancestors().find(|d| d.join(".git").exists()).unwrap();
        if root.join(".gitmodules").exists() {
            return Err(Error::Unsupported(
                "submodules are not supported yet".into(),
            ));
        }
        Ok(Source {
            repo_id: "repo1".into(),
            root: root.to_owned(),
            rel_dir: "sub".into(),
            recent: vec!["a".repeat(40), "b".repeat(40)],
        })
    }

    pub async fn pack(
        &self,
        have: &[String],
        out: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<Snapshot> {
        assert_eq!(have, ["b".repeat(40)], "what the worker said it has");
        let input = std::fs::read(self.root.join("input")).map_err(io)?;
        out.write_all(&input).await.map_err(io)?;
        Ok(Snapshot {
            repo_id: self.repo_id.clone(),
            commit: "c".repeat(40),
            rel_dir: self.rel_dir.clone(),
        })
    }
}

pub struct Cache {
    dir: PathBuf,
    inputs: Mutex<HashMap<String, Vec<u8>>>,
    trees: AtomicUsize,
}

impl Cache {
    pub fn open(dir: &Path, _: &config::Workspace) -> Result<Arc<Cache>> {
        Ok(Arc::new(Cache {
            dir: dir.to_owned(),
            inputs: Mutex::default(),
            trees: AtomicUsize::new(0),
        }))
    }

    pub async fn have(&self, _: &str, commits: &[String]) -> Result<Vec<String>> {
        Ok(commits.iter().skip(1).cloned().collect())
    }

    pub async fn receive(
        &self,
        repo_id: &str,
        pack: &mut (dyn AsyncRead + Send + Unpin),
    ) -> Result<()> {
        let mut input = Vec::new();
        pack.read_to_end(&mut input).await.map_err(io)?;
        self.inputs.lock().unwrap().insert(repo_id.into(), input);
        Ok(())
    }

    /// Takes as many milliseconds as `input` says, or fails if it says "broken".
    pub async fn checkout(
        self: &Arc<Self>,
        snapshot: &Snapshot,
        log: mpsc::Sender<Output>,
    ) -> Result<Tree> {
        let input = self.inputs.lock().unwrap()[&snapshot.repo_id].clone();
        let _ = log.send(Output::Stdout(b"npm ci\n".to_vec())).await;
        let text = String::from_utf8_lossy(&input);
        if text == "broken" {
            let _ = log.send(Output::Stdout(b"npm failed\n".to_vec())).await;
            return Err(Error::Failed(anyhow::anyhow!("setup failed")));
        }
        if let Ok(ms) = text.parse() {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        let n = self.trees.fetch_add(1, SeqCst);
        let root = self.dir.join(format!("tree{n}"));
        let dir = root.join(&snapshot.rel_dir);
        std::fs::create_dir_all(&dir).map_err(io)?;
        std::fs::write(root.join("input"), &input).map_err(io)?;
        Ok(Tree { root, dir })
    }

    pub fn warm(&self) -> Vec<String> {
        self.inputs.lock().unwrap().keys().cloned().collect()
    }
}

pub struct Tree {
    pub root: PathBuf,
    pub dir: PathBuf,
}

impl Drop for Tree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl Tree {
    pub async fn collect(
        &self,
        globs: &[String],
        out: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<()> {
        assert!(
            !globs.iter().any(|g| g.contains('\\')),
            "another system may read it"
        );
        let input = std::fs::read(self.root.join("input")).map_err(io)?;
        out.write_all(&input).await.map_err(io)?;
        match globs {
            [g] if g == "bad" => Err(Error::Failed(anyhow::anyhow!("disk error"))),
            _ => Ok(()),
        }
    }
}

pub async fn extract(
    tar: &mut (dyn AsyncRead + Send + Unpin),
    root: &Path,
    globs: &[String],
    rel_dir: &str,
) -> Result<()> {
    let asked = format!("{} in {rel_dir}", globs.join(" "));
    std::fs::write(root.join("asked"), asked).map_err(io)?;
    let mut files = Vec::new();
    tar.read_to_end(&mut files).await.map_err(io)?;
    std::fs::write(root.join("pulled"), files).map_err(io)
}

pub struct Rewriter {
    from: Vec<u8>,
    to: Vec<u8>,
    held: Vec<u8>,
}

impl Rewriter {
    pub fn new(from: &str, to: &str) -> Rewriter {
        Rewriter {
            from: from.into(),
            to: to.into(),
            held: Vec::new(),
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        self.held.extend_from_slice(chunk);
        let mut out = Vec::new();
        let find = |h: &[u8]| h.windows(self.from.len()).position(|w| w == self.from);
        while let Some(at) = find(&self.held) {
            out.extend(self.held.drain(..at));
            self.held.drain(..self.from.len());
            out.extend_from_slice(&self.to);
        }
        let keep = (0..self.from.len().min(self.held.len() + 1))
            .rev()
            .find(|n| self.held.ends_with(&self.from[..*n]))
            .unwrap_or(0);
        out.extend(self.held.drain(..self.held.len() - keep));
        out
    }

    pub fn finish(self) -> Vec<u8> {
        self.held
    }
}
