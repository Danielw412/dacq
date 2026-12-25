//! The origin's side: reads the user's repository and never writes to it.

use std::{collections::HashSet, fs, path::Path};

use anyhow::{Context, anyhow};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWrite;

use super::{
    Error, Result, Snapshot, Source,
    archive::Patterns,
    blocking,
    git::{self, Git, Scratch, path_bytes, path_from},
    hex,
    setup::{self, Settings},
};

/// How many commits to offer from HEAD, and again from all branches: agents work on many branches in many
/// worktrees, and the worker may know a neighbour of this one.
const RECENT: &str = "--max-count=64";
/// Changed files from this size are offered by content as well, so that they are not sent for every job
/// until somebody commits them.
const BIG: u64 = 256 << 10;
/// How many of those. A worker does not accept an endless list.
const MAX_BIG: usize = 256;
/// Commits to leave out of a pack. More would not make it smaller, only slower.
const MAX_BASES: usize = 16;

fn unsupported<T>(why: impl Into<String>) -> Result<T> {
    Err(Error::Unsupported(why.into()))
}

impl Source {
    /// Inspects the repository around `dir`. Changes nothing.
    pub async fn open(dir: &Path) -> Result<Source> {
        let args = [
            "rev-parse",
            "--path-format=absolute",
            "--show-object-format",
        ];
        let asked = Git::user(dir)
            .args(args)
            .args(["--show-toplevel", "--show-prefix"])
            .output(b"")
            .await;
        let text = match asked {
            Ok(t) => t,
            Err(e) => {
                let text = format!("{e:#}");
                let outside = ["not a git repository", "must be run in a work tree"];
                return match outside.iter().any(|o| text.contains(o)) {
                    true => unsupported(format!("{} is not in a git working tree", dir.display())),
                    false => Err(e.into()),
                };
            }
        };
        let lines: Vec<&[u8]> = text.split(|b| *b == b'\n').collect();
        let [format, root, prefix, b""] = lines[..] else {
            return unsupported("the path of this directory contains a line break");
        };
        if format != b"sha1" {
            return unsupported("SHA-256 repositories cannot be sent yet");
        }
        let root = path_from(root)?;
        let rel_dir = match std::str::from_utf8(prefix) {
            Ok("") => ".".into(),
            Ok(p) => p.trim_end_matches('/').to_owned(),
            Err(_) => return unsupported("the path of this directory is not valid Unicode"),
        };
        let files = Files::list(&root, None).await?;
        let (repo_id, head, all, big) = tokio::try_join!(
            repo_id(&root),
            commits(&root, "HEAD"),
            commits(&root, "--all"),
            big_files(&root, files.changed),
        )?;
        let mut seen = HashSet::new();
        let recent = head.into_iter().chain(all).chain(big);
        Ok(Source {
            repo_id,
            root,
            rel_dir,
            recent: recent.filter(|r| seen.insert(r.clone())).collect(),
        })
    }

    /// Writes the working tree to `out` as a thin pack against `have`, which is a subset of `recent`.
    /// The user's index, refs, objects and files stay untouched.
    pub async fn pack(
        &self,
        have: &[String],
        out: &mut (dyn AsyncWrite + Send + Unpin),
    ) -> Result<Snapshot> {
        let user = || Git::user(&self.root);
        let paths = user()
            .args(["rev-parse", "--path-format=absolute"])
            .args(["--git-path", "index", "--git-path", "objects"])
            .output(b"")
            .await?;
        let mut paths = paths.split(|b| *b == b'\n').map(path_from);
        let (Some(index), Some(objects)) = (paths.next(), paths.next()) else {
            return Err(anyhow!("git did not say where its index is").into());
        };
        let (index, objects) = (index?, objects?);
        let scratch = blocking(move || {
            let scratch = Scratch::new(&std::env::temp_dir(), &objects)?;
            match git::copy_index(&index, &scratch.index()) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    Err(e).context("cannot read the index")
                }
                _ => Ok(scratch), // no index yet: nothing was ever added
            }
        })
        .await?;
        // From here on, everything git writes goes to `scratch`.
        let scratched = || {
            user()
                .env("GIT_INDEX_FILE", scratch.index())
                .env("GIT_OBJECT_DIRECTORY", scratch.objects())
        };

        let files = Files::list(&self.root, Some(&scratch)).await?;
        if !files.hidden.is_empty() {
            // Entries that git was told not to look at. Added again without that mark, they are compared
            // with the files like all others, or dropped where a sparse checkout has no file.
            let args = ["update-index", "-z", "--index-info"];
            scratched().args(args).output(&files.hidden).await?;
        }
        scratched().args(["add", "-u"]).output(b"").await?;
        let mut extra = files.untracked;
        let root = self.root.clone();
        extra.extend(blocking(move || included(&root)).await?);
        if !extra.is_empty() {
            let args = [
                "update-index",
                "-z",
                "--add",
                "--remove",
                "--replace",
                "--stdin",
            ];
            let mut input = extra.join(&0);
            input.push(0);
            scratched().args(args).output(&input).await?;
        }
        let tree = line(scratched().args(["write-tree"]).output(b"").await?);

        let head = user().args(["rev-parse", "-q", "--verify", "HEAD^{commit}"]);
        let head = head.ask().await?;
        let mut commit = scratched().args(["commit-tree", &tree, "-m", "dacq snapshot"]);
        if let Some(head) = &head {
            commit = commit.args(["-p", head]);
        }
        // The same files on the same commit always make the same snapshot.
        for who in ["AUTHOR", "COMMITTER"] {
            commit = commit
                .env(&format!("GIT_{who}_NAME"), "dacq")
                .env(&format!("GIT_{who}_EMAIL"), "dacq")
                .env(&format!("GIT_{who}_DATE"), "1000000000 +0000");
        }
        let commit = line(commit.output(b"").await?);

        // Without history: HEAD, the snapshot, and what these two need that the worker does not have.
        let mut shallow: Vec<&str> = head.iter().map(String::as_str).collect();
        let known: Vec<_> = have
            .iter()
            .filter(|h| self.recent.contains(h) && git::is_oid(h))
            .cloned()
            .collect();
        let known = scratched()
            .args(["cat-file", "--batch-check=%(objecttype) %(objectname)"])
            .output(known.join("\n").as_bytes())
            .await?;
        let known = String::from_utf8_lossy(&known);
        let mut bases = Vec::new();
        for (kind, id) in known.lines().filter_map(|l| l.split_once(' ')) {
            match kind {
                "commit" if shallow.len() <= MAX_BASES => {
                    shallow.push(id);
                    bases.push(id);
                }
                "blob" => bases.push(id),
                _ => {} // gone from here since `open`
            }
        }
        let mut revs = String::new();
        for id in shallow {
            revs += &format!("--shallow {id}\n");
        }
        revs += &format!("{commit}\n--not\n{}\n", bases.join("\n"));
        let args = ["pack-objects", "--stdout", "--revs", "--thin", "--shallow"];
        scratched()
            .args(args)
            .args(["--delta-base-offset", "-q"])
            .stream(&mut revs.trim_end().as_bytes(), out)
            .await?;
        Ok(Snapshot {
            repo_id: self.repo_id.clone(),
            commit,
            rel_dir: self.rel_dir.clone(),
        })
    }
}

fn line(output: Vec<u8>) -> String {
    String::from_utf8_lossy(&output).trim().to_owned()
}

/// What a snapshot has to look at. Names are as git writes them.
struct Files {
    /// Entries marked "assume unchanged" or "skip worktree", ready for `update-index --index-info`.
    hidden: Vec<u8>,
    untracked: Vec<Vec<u8>>,
    /// Untracked and modified files. The modified ones only without `scratch`.
    changed: Vec<Vec<u8>>,
}

impl Files {
    /// Fails if the repository uses something that cannot be sent.
    async fn list(root: &Path, scratch: Option<&Scratch>) -> Result<Files> {
        let user = || match scratch {
            Some(s) => Git::user(root).env("GIT_INDEX_FILE", s.index()),
            None => Git::user(root),
        };
        // -v marks: "?" untracked, "C" changed, "S" or a small letter hidden, "H" or "M" others.
        let mut list = user()
            .args(["ls-files", "-z", "-v", "-s", "-c", "-o"])
            .args(["--exclude-standard", "-x", "node_modules"]);
        if scratch.is_none() {
            list = list.args(["-m"]); // only `open` needs it, and it can mean reading every file
        }
        let list = list.output(b"").await?;
        let mut files = Files {
            hidden: Vec::new(),
            untracked: Vec::new(),
            changed: Vec::new(),
        };
        let mut names = Vec::new();
        for record in list.split(|b| *b == 0) {
            let [mark, b' ', entry @ ..] = record else {
                continue;
            };
            if *mark == b'?' {
                if let Some(dir) = entry.strip_suffix(b"/") {
                    let dir = path_from(dir)?;
                    // Another worktree of this repository has a file there, and no part in this one.
                    if root.join(&dir).join(".git").is_dir() {
                        return unsupported(format!(
                            "{} is another git repository inside this one",
                            dir.display()
                        ));
                    }
                    continue;
                }
                files.untracked.push(entry.to_vec());
                files.changed.push(entry.to_vec());
                names.extend([entry, b"\0"].concat());
                continue;
            }
            // <mode> <object> <stage>\t<name>
            let Some(tab) = entry.iter().position(|b| *b == b'\t') else {
                continue;
            };
            let name = &entry[tab + 1..];
            if entry.starts_with(b"160000 ") {
                let name = String::from_utf8_lossy(name);
                return unsupported(format!("submodules cannot be sent yet ({name})"));
            }
            match mark {
                b'C' => files.changed.push(name.to_vec()),
                b'S' | b'a'..=b'z' => files.hidden.extend([entry, b"\0"].concat()),
                _ => {}
            }
            names.extend([name, b"\0"].concat());
        }
        let args = ["check-attr", "-z", "--stdin", "filter"];
        let attributes = user().args(args).output(&names).await?;
        refuse_filters(root, &attributes).await?;
        Ok(files)
    }
}

/// A filter makes files differ from what git stores, and is a program from the user's settings.
async fn refuse_filters(root: &Path, attributes: &[u8]) -> Result<()> {
    let fields: Vec<&[u8]> = attributes.split(|b| *b == 0).collect();
    let mut used = Vec::new();
    for [name, _, filter] in fields.as_chunks().0 {
        let filter = String::from_utf8_lossy(filter);
        if filter == "lfs" {
            let name = String::from_utf8_lossy(name);
            return unsupported(format!("files in Git LFS cannot be sent yet ({name})"));
        }
        if !matches!(&*filter, "unspecified" | "unset" | "set") && !used.contains(&filter) {
            used.push(filter);
        }
    }
    for filter in used {
        for step in ["clean", "smudge", "process"] {
            let key = format!("filter.{filter}.{step}");
            if Git::user(root)
                .args(["config", "--get", &key])
                .ask()
                .await?
                .is_some()
            {
                return unsupported(format!(
                    "files behind the git filter {filter:?} cannot be sent"
                ));
            }
        }
    }
    Ok(())
}

/// Ignored files that the repository wants sent, and its settings file, which may be ignored itself.
fn included(root: &Path) -> anyhow::Result<Vec<Vec<u8>>> {
    let mut globs = Settings::load(root)?.include;
    globs.push(setup::FILE.into());
    let found = Patterns::new(&globs, ".")?.find(root)?;
    Ok(found.iter().map(|f| path_bytes(f)).collect())
}

/// The latest commits, newest first. None before the first commit.
async fn commits(root: &Path, from: &str) -> anyhow::Result<Vec<String>> {
    let args = ["rev-list", RECENT, from, "--"];
    let out = Git::user(root)
        .args(args)
        .output(b"")
        .await
        .unwrap_or_default();
    Ok(line(out).lines().map(str::to_owned).collect())
}

/// Object names of the big files among `changed` and the included ones.
async fn big_files(root: &Path, mut changed: Vec<Vec<u8>>) -> anyhow::Result<Vec<String>> {
    let dir = root.to_owned();
    let input = blocking(move || {
        changed.extend(included(&dir)?);
        let mut input = Vec::new();
        let mut left = MAX_BIG;
        for name in changed {
            let big = fs::symlink_metadata(dir.join(path_from(&name)?))
                .is_ok_and(|m| m.is_file() && m.len() >= BIG);
            // This command reads one name per line.
            if left > 0 && big && !name.contains(&b'\n') && !name.starts_with(b"\"") {
                input.extend(name);
                input.push(b'\n');
                left -= 1;
            }
        }
        Ok(input)
    })
    .await?;
    if input.is_empty() {
        return Ok(Vec::new());
    }
    // A file that disappears meanwhile fails the command. It only means sending more.
    let args = ["hash-object", "--no-filters", "--stdin-paths"];
    let out = Git::user(root)
        .args(args)
        .output(&input)
        .await
        .unwrap_or_default();
    Ok(line(out).lines().map(str::to_owned).collect())
}

async fn repo_id(root: &Path) -> anyhow::Result<String> {
    let url = |name: String| {
        Git::user(root)
            .args(["remote", "get-url", "--", &name])
            .ask()
    };
    let mut found = url("origin".into()).await?;
    if found.is_none()
        && let Some(first) = Git::user(root).args(["remote"]).ask().await?
    {
        found = url(first).await?;
    }
    if let Some(place) = found.as_deref().and_then(remote_place) {
        let name = place.rsplit('/').next().unwrap_or_default();
        return Ok(make_id(name, &place));
    }
    // Clones without a common remote still share their first commit.
    let args = ["rev-list", "--max-parents=0", "HEAD", "--"];
    let roots = line(
        Git::user(root)
            .args(args)
            .output(b"")
            .await
            .unwrap_or_default(),
    );
    Ok(match roots.lines().min() {
        Some(first) => make_id("repo", first),
        None => make_id("repo", &root.to_string_lossy()),
    })
}

/// "host/path" of a remote, equal for all ways to write it. None if it is a local directory.
fn remote_place(url: &str) -> Option<String> {
    let (host, path) = match url.split_once("://") {
        Some((scheme, _)) if scheme.eq_ignore_ascii_case("file") => return None,
        Some((_, rest)) => rest.split_once('/')?,
        None => {
            // [user@]host:path. A single letter is a Windows drive, and a slash before the colon a path.
            let (host, path) = url.split_once(':')?;
            if host.len() < 2 || host.contains(['/', '\\']) {
                return None;
            }
            (host, path)
        }
    };
    let host = host
        .rsplit('@')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    // The port depends on the protocol, not on the repository.
    let host = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or_default(),
        None => host.split(':').next().unwrap_or_default(),
    };
    let host = match host {
        "www.github.com" | "ssh.github.com" => "github.com",
        h => h,
    };
    let path = path.split(['?', '#']).next().unwrap_or_default();
    let path = path.trim_matches('/').to_lowercase();
    let path = path
        .strip_suffix(".git")
        .unwrap_or(&path)
        .trim_end_matches('/');
    (!host.is_empty() && !path.is_empty()).then(|| format!("{host}/{path}"))
}

/// A readable name and a hash. See [`super::cache::is_repo_id`].
fn make_id(name: &str, place: &str) -> String {
    let name: String = name
        .chars()
        .take(32)
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    format!("{name}-{}", hex(&Sha256::digest(place)[..8]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_url_of_a_repository_gives_the_same_id() {
        for url in [
            "https://github.com/Danielw412/dacq",
            "https://github.com/danielw412/DACQ.git",
            "https://GitHub.com/Danielw412/dacq.git/",
            "https://user:s3cret@github.com/Danielw412/dacq.git",
            "https://ghp_s3cret@www.github.com/Danielw412/dacq?token=s3cret",
            "http://github.com:80/Danielw412//dacq/"
                .replace("//dacq", "/dacq")
                .as_str(),
            "git@github.com:Danielw412/dacq.git",
            "github.com:Danielw412/dacq",
            "git@github.com:/Danielw412/dacq.git",
            "ssh://git@github.com/Danielw412/dacq.git",
            "ssh://git@ssh.github.com:443/Danielw412/dacq.git",
            "git://github.com/Danielw412/dacq.git",
        ] {
            assert_eq!(
                remote_place(url).as_deref(),
                Some("github.com/danielw412/dacq"),
                "{url}"
            );
        }
        for other in [
            "https://github.com/Danielw412/dacq2",
            "https://github.com/other/dacq",
            "https://gitlab.com/Danielw412/dacq",
        ] {
            assert_ne!(remote_place(other).unwrap(), "github.com/danielw412/dacq");
        }
        assert_eq!(
            remote_place("ssh://git@[::1]:22/a/b.git").unwrap(),
            "::1/a/b"
        );
    }

    #[test]
    fn local_remotes_name_no_repository() {
        for url in [
            "/srv/git/x.git",
            "../x",
            "./a:b",
            "file:///srv/x",
            r"C:\src\x",
            "C:/src/x",
            "",
            "https://",
            "https://host/",
        ] {
            assert_eq!(remote_place(url), None, "{url}");
        }
    }

    #[test]
    fn ids_are_safe_file_names() {
        for name in [
            "dacq",
            "con",
            "NUL.x",
            "../../etc",
            "",
            "ü ñ",
            &"x".repeat(200),
        ] {
            let id = make_id(name, "place");
            assert!(super::super::cache::is_repo_id(&id), "{id}");
        }
    }
}
