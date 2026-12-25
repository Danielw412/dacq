//! Installs a tree's dependencies when they have changed.

use std::{ffi::OsString, fs, io::ErrorKind, path::Path, process::Stdio};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::{io::AsyncReadExt, sync::mpsc};

use super::{archive::Patterns, git::path_bytes};
use crate::{
    daemon::Output,
    proc::{self, Process, Spec},
};

pub const FILE: &str = ".dacq.toml";

/// `.dacq.toml`, at the root of a repository. Everything in it is optional.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// Shell command that installs dependencies, run at the root. Replaces what the lockfile suggests.
    /// Empty means there is nothing to install.
    setup: Option<String>,
    /// Patterns for the files that decide when `setup` runs again. Default: the nearest lockfile.
    setup_key: Vec<String>,
    /// Patterns for ignored files that jobs need, such as `.env.test`.
    pub include: Vec<String>,
}

impl Settings {
    pub fn load(root: &Path) -> Result<Settings> {
        let text = match fs::read_to_string(root.join(FILE)) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Settings::default()),
            r => r.with_context(|| format!("cannot read {FILE}"))?,
        };
        let settings: Settings = toml::from_str(&text).with_context(|| format!("in {FILE}"))?;
        Patterns::new(&settings.include, ".").with_context(|| format!("in {FILE}"))?;
        Patterns::new(&settings.setup_key, ".").with_context(|| format!("in {FILE}"))?;
        Ok(settings)
    }
}

/// Lockfile, command, and the directory the command fills. Of the JavaScript ones the first counts.
const LOCKFILES: [(&str, &str, &str); 7] = [
    (
        "pnpm-lock.yaml",
        "pnpm install --frozen-lockfile",
        "node_modules",
    ),
    ("bun.lock", "bun install --frozen-lockfile", "node_modules"),
    ("bun.lockb", "bun install --frozen-lockfile", "node_modules"),
    (
        "yarn.lock",
        "yarn install --frozen-lockfile",
        "node_modules",
    ),
    ("package-lock.json", "npm ci", "node_modules"),
    ("npm-shrinkwrap.json", "npm ci", "node_modules"),
    ("uv.lock", "uv sync --frozen", ".venv"),
];

/// One command to run, and how to tell that it need not run.
#[derive(Debug, PartialEq)]
struct Step {
    /// Below the root.
    dir: String,
    /// What the user sees.
    name: String,
    shell: bool,
    key: String,
    /// Directory that the command fills, relative to `dir`. The record of success lives in there, so that
    /// it goes away if a job deletes or reinstalls it.
    fills: Option<&'static str>,
}

/// Directories from `rel_dir` up to the root, "" for the root.
fn upwards(rel_dir: &str) -> impl Iterator<Item = &str> {
    let dir = if rel_dir == "." { "" } else { rel_dir };
    std::iter::successors(Some(dir), |d| {
        (!d.is_empty()).then(|| d.rsplit_once('/').map_or("", |(up, _)| up))
    })
}

fn plan(root: &Path, rel_dir: &str) -> Result<Vec<Step>> {
    let settings = Settings::load(root)?;
    let mut found: Vec<(&str, &str, &str, &str, Vec<u8>)> = Vec::new();
    for dir in upwards(rel_dir) {
        for (file, command, fills) in LOCKFILES {
            if found.iter().any(|f| f.3 == fills) {
                continue;
            }
            match fs::read(root.join(dir).join(file)) {
                Ok(content) => found.push((dir, file, command, fills, content)),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e).with_context(|| format!("cannot read {file}")),
            }
        }
        if !found.is_empty() {
            break;
        }
    }
    let Some(command) = settings.setup else {
        let step = |(dir, _, command, fills, content): (&str, _, &str, _, Vec<u8>)| {
            // Yarn 2 and later have their own file format, and another name for the same option.
            let modern = content.windows(11).any(|w| w == b"__metadata:");
            let name = match command.strip_prefix("yarn") {
                Some(_) if modern => "yarn install --immutable",
                _ => command,
            };
            Step {
                dir: dir.into(),
                name: name.into(),
                shell: false,
                key: digest(&[name.as_bytes(), &content]),
                fills: Some(fills),
            }
        };
        return Ok(found.into_iter().map(step).collect());
    };
    if command.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut parts = vec![command.clone().into_bytes()];
    if settings.setup_key.is_empty() {
        parts.extend(found.into_iter().map(|f| f.4));
    } else {
        for file in Patterns::new(&settings.setup_key, ".")?.find(root)? {
            parts.push(path_bytes(&file));
            parts.push(
                fs::read(root.join(&file))
                    .with_context(|| format!("cannot read {}", file.display()))?,
            );
        }
    }
    Ok(vec![Step {
        dir: String::new(),
        name: command,
        shell: true,
        key: digest(&parts),
        fills: None,
    }])
}

fn digest(parts: &[impl AsRef<[u8]>]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        let part = part.as_ref();
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part);
    }
    super::hex(&hash.finalize())
}

/// Runs what is needed for a job in `rel_dir`. `slot` is a directory outside the tree that belongs to it.
pub async fn run(
    root: &Path,
    rel_dir: &str,
    slot: &Path,
    log: &mpsc::Sender<Output>,
) -> Result<()> {
    let (r, d) = (root.to_owned(), rel_dir.to_owned());
    for step in super::blocking(move || plan(&r, &d)).await? {
        let dir = root.join(&step.dir);
        let record = match step.fills {
            Some(fills) => dir.join(fills).join(".dacq-setup"),
            None => slot.join("setup"),
        };
        if fs::read_to_string(&record).is_ok_and(|k| k == step.key) {
            continue;
        }
        match fs::remove_file(&record) {
            Err(e) if e.kind() != ErrorKind::NotFound => {
                return Err(e).context("cannot forget the last setup");
            }
            _ => {}
        }
        let line = format!("dacq: installing dependencies: {}\n", step.name);
        let _ = log.send(Output::Stderr(line.into_bytes())).await;
        execute(&step, &dir, log).await?;
        // Some projects have no packages, and some package managers use another place.
        if let Some(parent) = record.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&record, &step.key)?;
    }
    Ok(())
}

async fn execute(step: &Step, dir: &Path, log: &mpsc::Sender<Output>) -> Result<()> {
    // Package managers must not stop to ask.
    let mut env: Vec<(OsString, OsString)> = vec![("CI".into(), "true".into())];
    let argv: Vec<OsString> = if !step.shell {
        step.name.split(' ').map(OsString::from).collect()
    } else if cfg!(windows) {
        // cmd.exe has its own quoting rules. A variable gets the command there as it was written.
        env.push(("DACQ_SETUP".into(), step.name.clone().into()));
        ["cmd.exe", "/d", "/c", "%DACQ_SETUP%"]
            .map(OsString::from)
            .to_vec()
    } else {
        vec!["sh".into(), "-c".into(), step.name.clone().into()]
    };
    let mut process = Process::start(Spec {
        argv,
        dir: dir.to_owned(),
        env,
        clear_env: false,
        stdin: Stdio::null(),
        stdout: Stdio::piped(),
        stderr: Stdio::piped(),
        low_priority: true,
    })
    .with_context(|| format!("cannot run \"{}\"", step.name))?;
    let (out, err) = (process.take_stdout(), process.take_stderr());
    let (outcome, _, _) = tokio::join!(
        process.wait(),
        pump(out, Output::Stdout, log),
        pump(err, Output::Stderr, log)
    );
    match outcome?.code {
        0 => Ok(()),
        code => bail!("\"{}\" failed with exit code {code}", step.name),
    }
}

async fn pump(from: Option<proc::Output>, wrap: fn(Vec<u8>) -> Output, log: &mpsc::Sender<Output>) {
    let Some(mut from) = from else { return };
    loop {
        let mut chunk = Vec::with_capacity(8 << 10);
        match from.read_buf(&mut chunk).await {
            Ok(0) | Err(_) => return,
            // Reading goes on when nobody listens, or the command would block.
            Ok(_) => drop(log.send(wrap(chunk)).await),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(files: &[(&str, &str)], rel_dir: &str) -> Vec<(String, String)> {
        let dir = tempfile::tempdir().unwrap();
        for (file, content) in files {
            let path = dir.path().join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
        let steps = plan(dir.path(), rel_dir).unwrap();
        steps.into_iter().map(|s| (s.dir, s.name)).collect()
    }

    #[test]
    fn the_nearest_lockfile_decides() {
        let one = |d: &str, n: &str| vec![(d.to_owned(), n.to_owned())];
        let files = [
            ("package-lock.json", ""),
            ("web/pnpm-lock.yaml", ""),
            ("web/src/a.ts", ""),
            ("py/uv.lock", ""),
        ];
        assert_eq!(names(&files, "."), one("", "npm ci"));
        assert_eq!(names(&files, "docs"), one("", "npm ci"));
        assert_eq!(
            names(&files, "web/src"),
            one("web", "pnpm install --frozen-lockfile")
        );
        assert_eq!(names(&files, "py"), one("py", "uv sync --frozen"));
        assert_eq!(names(&[("a", "")], "x/y"), []);
        assert_eq!(
            names(&[("bun.lockb", "")], "."),
            one("", "bun install --frozen-lockfile")
        );
        assert_eq!(
            names(&[("yarn.lock", "# yarn lockfile v1")], "."),
            one("", "yarn install --frozen-lockfile")
        );
        assert_eq!(
            names(&[("yarn.lock", "__metadata:\n  version: 8")], "."),
            one("", "yarn install --immutable")
        );
        assert_eq!(
            names(&[("uv.lock", ""), ("package-lock.json", "")], ".").len(),
            2
        );
    }

    #[test]
    fn the_settings_file_wins() {
        let lock = ("package-lock.json", "");
        assert_eq!(
            names(&[lock, (FILE, "setup = 'make deps'")], "a/b"),
            [(String::new(), "make deps".to_owned())]
        );
        assert_eq!(names(&[lock, (FILE, "setup = ''")], "."), []);
        assert_eq!(names(&[lock, (FILE, "include = ['.env']")], ".").len(), 1);
    }

    #[test]
    fn mistakes_in_the_settings_file_are_reported() {
        let dir = tempfile::tempdir().unwrap();
        for (text, want) in [
            ("set_up = 'x'", "unknown field"),
            ("include = ['../secrets']", "must stay inside"),
            ("setup_key = ['/etc/passwd']", "must stay inside"),
        ] {
            fs::write(dir.path().join(FILE), text).unwrap();
            let e = format!("{:#}", Settings::load(dir.path()).unwrap_err());
            assert!(e.contains(want) && e.contains(FILE), "{e}");
        }
    }

    #[test]
    fn the_key_follows_the_files_it_names() {
        let dir = tempfile::tempdir().unwrap();
        let write = |f: &str, text: &str| fs::write(dir.path().join(f), text).unwrap();
        let key = || plan(dir.path(), ".").unwrap().remove(0).key;
        write(FILE, "setup = 'x'\nsetup_key = ['*.lock']");
        let empty = key();
        write("a.lock", "1");
        let one = key();
        write("other", "1");
        assert_eq!(key(), one);
        write("a.lock", "2");
        assert!(key() != one && one != empty);
        write(FILE, "setup = 'y'\nsetup_key = ['*.lock']");
        let y = key();
        write(FILE, "setup = 'x'\nsetup_key = ['*.lock']");
        assert_ne!(key(), y);
    }
}
