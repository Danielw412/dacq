//! Runs the git command line.

use std::{
    ffi::OsStr,
    fs, io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    process::Command,
};

/// Starts the name of everything temporary.
pub const TEMP: &str = ".dacq-tmp-";

/// A git command. Dropping its future kills it.
pub struct Git(Command);

impl Git {
    /// Runs in the user's repository with the user's settings, less those that run programs or write to
    /// the repository.
    pub fn user(dir: &Path) -> Git {
        let mut git = Git::new(dir);
        git.0.args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.untrackedCache=false",
            "-c",
            "core.splitIndex=false",
            "-c",
            "core.safecrlf=false",
            "-c",
            "core.sparseCheckout=false",
            "-c",
            "index.sparse=false",
        ]);
        git
    }

    /// Runs on a mirror, without anybody's settings.
    pub fn mirror(mirror: &Path) -> Git {
        let mut git = Git::new(mirror);
        git.0
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_DIR", mirror);
        git
    }

    fn new(dir: &Path) -> Git {
        let mut cmd = Command::new("git");
        // Set when dacq was started from a git hook or alias. They would point git somewhere else.
        for (name, _) in std::env::vars_os() {
            let n = name.to_string_lossy();
            let keep = [
                "GIT_CONFIG_GLOBAL",
                "GIT_CONFIG_SYSTEM",
                "GIT_CONFIG_NOSYSTEM",
                "GIT_EXEC_PATH",
            ];
            if n.starts_with("GIT_") && !keep.contains(&&*n) {
                cmd.env_remove(&name);
            }
        }
        cmd.env("LC_ALL", "C")
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env("GIT_NO_REPLACE_OBJECTS", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW: a daemon has no console to share
        Git(cmd)
    }

    pub fn args<S: AsRef<OsStr>>(mut self, args: impl IntoIterator<Item = S>) -> Git {
        self.0.args(args);
        self
    }

    pub fn env(mut self, name: &str, value: impl AsRef<OsStr>) -> Git {
        self.0.env(name, value);
        self
    }

    /// What it printed. Failing is an error that carries git's own message.
    pub async fn output(self, input: &[u8]) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.stream(&mut &input[..], &mut out).await?;
        Ok(out)
    }

    /// The first line it printed, or None if it failed, for questions where failing means no.
    pub async fn ask(mut self) -> Result<Option<String>> {
        let out = self.0.output().await.context("cannot run git")?;
        let text = String::from_utf8_lossy(&out.stdout);
        let line = text.lines().next().unwrap_or_default();
        Ok((out.status.success() && !line.is_empty()).then(|| line.to_owned()))
    }

    pub async fn stream(
        mut self,
        input: &mut (dyn AsyncRead + Send + Unpin),
        output: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<()> {
        self.0.stdin(Stdio::piped());
        let mut child = self.0.spawn().context("cannot run git")?;
        let (Some(mut stdin), Some(mut stdout), Some(mut stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            bail!("git has no pipes");
        };
        let mut message = Vec::new();
        let feed = async {
            let fed = tokio::io::copy(input, &mut stdin).await;
            drop(stdin);
            match fed {
                // git stopped reading. Its exit code and message say why.
                Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
                r => r.map(drop),
            }
        };
        let read = async {
            let drain = async {
                tokio::io::copy(&mut stdout, output).await?;
                output.flush().await
            };
            tokio::try_join!(drain, stderr.read_to_end(&mut message)).map(drop)
        };
        {
            // git may give up while the other side still waits to send more.
            tokio::pin!(feed, read);
            tokio::select! {
                r = &mut read => r?,
                r = &mut feed => {
                    r?;
                    read.await?;
                }
            }
        }
        let status = child.wait().await?;
        if !status.success() {
            let text = redact(String::from_utf8_lossy(&message).trim());
            bail!("git failed ({status}): {text}");
        }
        Ok(())
    }
}

/// Removes user names and passwords from URLs.
pub fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("://") {
        let (head, tail) = rest.split_at(at + 3);
        out.push_str(head);
        let host_end = tail
            .find(|c: char| c == '/' || c.is_whitespace() || c == '\'' || c == '"')
            .unwrap_or(tail.len());
        rest = tail[..host_end].rfind('@').map_or(tail, |a| &tail[a + 1..]);
    }
    out + rest
}

/// A full SHA-1 object name. Anything else could be read as an option or an expression.
pub fn is_oid(s: &str) -> bool {
    s.len() == 40
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A path that git printed.
pub fn path_from(bytes: &[u8]) -> Result<PathBuf> {
    #[cfg(unix)]
    return Ok(Path::new(<OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(bytes)).into());
    #[cfg(not(unix))]
    Ok(PathBuf::from(
        std::str::from_utf8(bytes)?.replace('/', std::path::MAIN_SEPARATOR_STR),
    ))
}

/// The bytes git uses for a path below the root of a tree.
pub fn path_bytes(path: &Path) -> Vec<u8> {
    #[cfg(unix)]
    return std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str()).to_vec();
    #[cfg(not(unix))]
    path.to_string_lossy().replace('\\', "/").into_bytes()
}

/// Object paths, one per line, as `objects/info/alternates` wants them.
pub fn alternates(objects: &Path) -> Vec<u8> {
    let mut line = b"\"".to_vec();
    for b in path_bytes(objects) {
        match b {
            b'"' | b'\\' => line.extend([b'\\', b]),
            b'\n' => line.extend(b"\\n"),
            b => line.push(b),
        }
    }
    line.extend(b"\"\n");
    line
}

/// Copies an index with its modification time. Git compares that with the files' times to find those that
/// changed right after the index was written; a newer index would hide such changes.
pub fn copy_index(from: &Path, to: &Path) -> io::Result<()> {
    let mut file = fs::File::open(from)?;
    let time = file.metadata()?.modified()?;
    let mut copy = fs::File::create(to)?;
    io::copy(&mut file, &mut copy)?;
    copy.set_modified(time)
}

/// It holds the user's files, and the directory above may be everybody's.
fn private_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    return std::os::unix::fs::DirBuilderExt::mode(&mut fs::DirBuilder::new(), 0o700).create(dir);
    #[cfg(not(unix))]
    fs::create_dir(dir)
}

/// A name in `parent` that nothing else uses. A cache deletes such leftovers when it opens.
pub fn unique(parent: &Path) -> io::Result<PathBuf> {
    let mut id = [0; 8];
    getrandom::fill(&mut id).map_err(|e| io::Error::other(e.to_string()))?;
    Ok(parent.join(format!("{TEMP}{:016x}", u64::from_ne_bytes(id))))
}

/// An object directory of our own that can read `objects`. Whatever git writes lands here and goes away
/// with it.
pub struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new(parent: &Path, objects: &Path) -> Result<Scratch> {
        let dir = unique(parent)?;
        private_dir(&dir).with_context(|| format!("cannot create {}", dir.display()))?;
        let scratch = Scratch(dir);
        fs::create_dir_all(scratch.objects().join("info"))?;
        fs::write(
            scratch.objects().join("info/alternates"),
            alternates(objects),
        )?;
        Ok(scratch)
    }

    pub fn objects(&self) -> PathBuf {
        self.0.join("objects")
    }

    pub fn index(&self) -> PathBuf {
        self.0.join("index")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        delete(vec![std::mem::take(&mut self.0)]);
    }
}

/// Removes directories without holding up the caller. On Windows a git that was just killed may still hold
/// files open, so it tries for a while.
pub fn delete(dirs: Vec<PathBuf>) {
    let work = move || {
        for dir in dirs {
            for _ in 0..50 {
                match fs::remove_dir_all(&dir) {
                    Err(e) if e.kind() != io::ErrorKind::NotFound => {
                        std::thread::sleep(Duration::from_millis(100));
                    }
                    _ => break,
                }
            }
        }
    };
    // What is left when this fails is swept up the next time a cache opens.
    let _ = std::thread::Builder::new()
        .name("delete".into())
        .spawn(work);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_are_redacted() {
        for (text, want) in [
            (
                "cannot access 'https://me:s3cret@example.com/x.git/': no",
                "cannot access 'https://example.com/x.git/': no",
            ),
            ("https://tok@h/a@b ssh://git@h", "https://h/a@b ssh://h"),
            ("https://u:p@ss@h/x", "https://h/x"),
            ("nothing here @ all://", "nothing here @ all://"),
        ] {
            assert_eq!(redact(text), want);
        }
    }

    #[test]
    fn only_full_object_names() {
        assert!(is_oid(&"0a".repeat(20)));
        for bad in [
            "",
            "HEAD",
            "--all",
            &"0A".repeat(20),
            &"0a".repeat(32),
            &format!("{}\n", "a".repeat(39)),
        ] {
            assert!(!is_oid(bad), "{bad:?}");
        }
    }
}
