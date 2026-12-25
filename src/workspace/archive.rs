//! Finds files by pattern, and moves them as tar streams that cannot write outside their root.

use std::{
    collections::{BTreeSet, HashSet},
    ffi::OsStr,
    fs,
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
};

use super::git::{path_bytes, path_from, unique};

const CHUNK: usize = 64 << 10;

/// Turns a name from outside into a path below some root, or None if it could lead anywhere else.
pub fn relative(name: &[u8], windows: bool) -> Option<PathBuf> {
    let fine = |part: &[u8]| {
        !matches!(part, b"" | b"." | b"..")
            && !part.contains(&0)
            && !part.eq_ignore_ascii_case(b".git")
            && !(windows && special_on_windows(part))
    };
    name.split(|b| *b == b'/')
        .all(fine)
        .then(|| path_from(name).ok())?
}

/// Device names, alternate streams, and names that Windows silently turns into others.
fn special_on_windows(part: &[u8]) -> bool {
    let bad = |b: &u8| *b < 0x20 || b"\\:<>|?*\"".contains(b);
    if part.iter().any(bad) || matches!(part.last(), Some(b'.' | b' ')) {
        return true;
    }
    let Ok(name) = std::str::from_utf8(part) else {
        return true;
    };
    let lower = name.to_ascii_lowercase();
    let stem = lower.split('.').next().unwrap_or_default().trim_end();
    let numbered = |s: &str| {
        let mut chars = s.chars();
        matches!(chars.next(), Some('0'..='9' | '¹' | '²' | '³')) && chars.next().is_none()
    };
    matches!(stem, "con" | "prn" | "aux" | "nul" | "conin$" | "conout$")
        || ["com", "lpt"]
            .iter()
            .any(|d| stem.strip_prefix(d).is_some_and(numbered))
        || stem.starts_with("git~") // the short name of .git
}

/// A link target, if it stays below the root wherever the link is. `..` may only come first: after
/// another name it could pass through a second link.
fn link_target(link: &Path, target: &[u8], windows: bool) -> Option<PathBuf> {
    let mut rest = target;
    let mut up = 0;
    while let Some(r) = rest.strip_prefix(b"../") {
        (rest, up) = (r, up + 1);
    }
    let depth = link.components().count() - 1;
    (up <= depth && relative(rest, windows).is_some())
        .then(|| path_from(target).ok())
        .flatten()
}

/// Patterns relative to the root of a tree. One that matches a directory includes all of it.
pub struct Patterns(Vec<(PathBuf, glob::Pattern)>);

impl Patterns {
    /// `base` is the directory the patterns are written for, as in [`super::Source::rel_dir`].
    pub fn new(globs: &[String], base: &str) -> Result<Patterns> {
        globs
            .iter()
            .map(|g| parse(g, base))
            .collect::<Result<_>>()
            .map(Patterns)
    }

    /// Files and links that match. Does not follow links, and passes over `.git` and `node_modules`.
    pub fn find(&self, root: &Path) -> Result<BTreeSet<PathBuf>> {
        let mut found = BTreeSet::new();
        for (start, pattern) in &self.0 {
            let through_link = start
                .ancestors()
                .skip(1)
                .any(|a| fs::symlink_metadata(root.join(a)).is_ok_and(|m| m.is_symlink()));
            if !through_link || start.as_os_str().is_empty() {
                walk(root, start, pattern, false, &mut found)
                    .with_context(|| format!("cannot search {}", root.join(start).display()))?;
            }
        }
        Ok(found)
    }

    /// Whether `find` could have found a file of this name.
    fn allow(&self, file: &Path) -> bool {
        self.0.iter().any(|(start, pattern)| {
            let below = file.strip_prefix(start);
            below.is_ok_and(|b| !b.iter().any(is_skipped))
                && file
                    .ancestors()
                    .take_while(|a| a.starts_with(start))
                    .any(|a| is_match(pattern, a))
        })
    }
}

fn is_skipped(name: &OsStr) -> bool {
    name == ".git" || name == "node_modules"
}

fn is_match(pattern: &glob::Pattern, path: &Path) -> bool {
    let options = glob::MatchOptions {
        require_literal_separator: true,
        ..Default::default()
    };
    pattern.matches_path_with(path, options)
}

/// The directory to start from, and the whole pattern.
fn parse(text: &str, base: &str) -> Result<(PathBuf, glob::Pattern)> {
    let mut pattern = Vec::new();
    let mut start = PathBuf::new();
    let mut literal = true;
    let text_ = if cfg!(windows) {
        text.replace('\\', "/")
    } else {
        text.to_owned()
    };
    if text_.starts_with('/')
        || text_.split('/').any(|p| p == "..")
        || (cfg!(windows) && text_.contains(':'))
    {
        bail!("pattern {text:?} must stay inside the repository");
    }
    let own = base.split('/').map(|p| (glob::Pattern::escape(p), p, true));
    let given = text_
        .split('/')
        .map(|p| (p.to_owned(), p, !p.contains(['*', '?', '['])));
    for (escaped, plain, is_literal) in own.chain(given) {
        if matches!(plain, "" | ".") {
            continue;
        }
        literal &= is_literal;
        if literal {
            start.push(plain);
        }
        pattern.push(escaped);
    }
    if pattern.is_empty() {
        pattern.push("**".into());
    }
    let pattern = glob::Pattern::new(&pattern.join("/"))
        .with_context(|| format!("pattern {text:?} is not valid"))?;
    Ok((start, pattern))
}

fn walk(
    root: &Path,
    at: &Path,
    pattern: &glob::Pattern,
    inside: bool,
    found: &mut BTreeSet<PathBuf>,
) -> io::Result<()> {
    let path = root.join(at);
    let Ok(meta) = fs::symlink_metadata(&path) else {
        return Ok(());
    };
    let inside = inside || is_match(pattern, at);
    if !meta.is_dir() {
        if inside && (meta.is_file() || meta.is_symlink()) {
            found.insert(at.to_owned());
        }
        return Ok(());
    }
    for entry in fs::read_dir(path)? {
        let name = entry?.file_name();
        if !is_skipped(&name) {
            walk(root, &at.join(name), pattern, inside, found)?;
        }
    }
    Ok(())
}

/// Sends the files that match, except those in `unchanged`, which holds names as git writes them.
pub async fn collect(
    root: PathBuf,
    patterns: Patterns,
    unchanged: HashSet<Vec<u8>>,
    out: &mut (dyn AsyncWrite + Send + Unpin),
) -> Result<()> {
    let (tx, mut rx) = mpsc::channel(4);
    let work = tokio::task::spawn_blocking(move || {
        let mut files = patterns.find(&root)?;
        files.retain(|f| !unchanged.contains(&path_bytes(f)));
        write_tar(
            &root,
            &files,
            io::BufWriter::with_capacity(CHUNK, ChunkWriter(tx)),
        )
    });
    while let Some(chunk) = rx.recv().await {
        out.write_all(&chunk).await?;
    }
    work.await??;
    Ok(out.flush().await?)
}

fn write_tar(root: &Path, files: &BTreeSet<PathBuf>, out: impl Write) -> Result<()> {
    let mut tar = tar::Builder::new(out);
    for file in files {
        let path = root.join(file);
        let mut header = tar::Header::new_gnu();
        if fs::symlink_metadata(&path)?.is_symlink() {
            let target = path_bytes(&fs::read_link(&path)?);
            // The other side refuses links that lead outside.
            if let Some(target) = link_target(file, &target, false) {
                header.set_entry_type(tar::EntryType::Symlink);
                header.set_size(0);
                tar.append_link(&mut header, file, target)?;
            }
            continue;
        }
        let source =
            fs::File::open(&path).with_context(|| format!("cannot read {}", path.display()))?;
        let meta = source.metadata()?;
        header.set_size(meta.len());
        header.set_mode(if is_executable(&meta) { 0o755 } else { 0o644 });
        // The header promises a length, whatever happens to the file meanwhile.
        let exact = source.chain(io::repeat(0)).take(meta.len());
        tar.append_data(&mut header, file, exact)?;
    }
    Ok(tar.into_inner()?.flush()?)
}

fn is_executable(meta: &fs::Metadata) -> bool {
    #[cfg(unix)]
    return std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o111 != 0;
    #[cfg(not(unix))]
    {
        let _ = meta;
        false
    }
}

pub async fn extract(
    tar: &mut (dyn AsyncRead + Send + Unpin),
    root: &Path,
    wanted: Patterns,
) -> Result<()> {
    let (tx, rx) = mpsc::channel(4);
    let root = root.to_owned();
    let work = tokio::task::spawn_blocking(move || read_tar(ChunkReader::new(rx), &root, &wanted));
    let fed = async {
        loop {
            let mut chunk = vec![0; CHUNK];
            let n = tar.read(&mut chunk).await?;
            chunk.truncate(n);
            // An empty chunk marks the end. Without it the reader reports a cut stream.
            if tx.send(chunk).await.is_err() || n == 0 {
                return io::Result::Ok(());
            }
        }
    }
    .await;
    drop(tx);
    let done = work.await?;
    fed?;
    done?;
    tokio::io::copy(tar, &mut tokio::io::sink()).await?;
    Ok(())
}

fn read_tar(input: impl Read, root: &Path, wanted: &Patterns) -> Result<()> {
    let windows = cfg!(windows);
    let mut archive = tar::Archive::new(input);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let name = entry.path_bytes().into_owned();
        let shown = String::from_utf8_lossy(&name).into_owned();
        let kind = entry.header().entry_type();
        let Some(file) = relative(&name, windows) else {
            bail!("refused {shown:?}: it does not name a file inside the target directory");
        };
        if !wanted.allow(&file) {
            bail!("refused {shown:?}: nobody asked for it");
        }
        let parent = file.parent().unwrap_or(Path::new(""));
        make_dirs(root, parent)?;
        // Moved into place when complete, so that nobody sees half a file.
        let part = Part(unique(&root.join(parent))?);
        if kind.is_file() {
            let mut out = fs::File::create_new(&part.0)?;
            let size = entry.size();
            if io::copy(&mut entry, &mut out)? != size {
                bail!("the stream ended inside {shown:?}");
            }
            #[cfg(unix)]
            if entry.header().mode()? & 0o111 != 0 {
                let mode = std::os::unix::fs::PermissionsExt::mode(&out.metadata()?.permissions());
                // Executable for whoever may read it.
                let mode = mode | ((mode & 0o444) >> 2);
                out.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(mode))?;
            }
        } else if kind.is_symlink() {
            let target = entry.link_name_bytes().unwrap_or_default();
            let Some(target) = link_target(&file, &target, windows) else {
                bail!("refused {shown:?}: the link leads outside the target directory");
            };
            symlink(&target, &part.0, &root.join(parent))
                .with_context(|| format!("cannot create the link {shown:?}"))?;
        } else {
            bail!("refused {shown:?}: it is neither a file nor a link");
        }
        fs::rename(&part.0, root.join(&file)).with_context(|| format!("cannot write {shown:?}"))?;
    }
    Ok(())
}

struct Part(PathBuf);

impl Drop for Part {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Creates `dir` below `root`, and refuses to pass through a link.
pub fn make_dirs(root: &Path, dir: &Path) -> Result<()> {
    let mut path = root.to_owned();
    for part in dir.components() {
        let Component::Normal(part) = part else {
            bail!("{} is not a plain path", dir.display());
        };
        path.push(part);
        match fs::symlink_metadata(&path) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => bail!("{} is in the way: it is not a directory", path.display()),
            Err(_) => match fs::create_dir(&path) {
                Err(e) if e.kind() != io::ErrorKind::AlreadyExists => {
                    return Err(e).with_context(|| format!("cannot create {}", path.display()));
                }
                _ => {}
            },
        }
    }
    Ok(())
}

#[cfg(unix)]
fn symlink(target: &Path, link: &Path, _: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(windows)]
fn symlink(target: &Path, link: &Path, parent: &Path) -> io::Result<()> {
    if parent.join(target).is_dir() {
        std::os::windows::fs::symlink_dir(target, link)
    } else {
        std::os::windows::fs::symlink_file(target, link)
    }
}

struct ChunkWriter(mpsc::Sender<Vec<u8>>);

impl Write for ChunkWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.0.blocking_send(buf.to_vec()) {
            Ok(()) => Ok(buf.len()),
            Err(_) => Err(io::ErrorKind::BrokenPipe.into()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct ChunkReader {
    rx: mpsc::Receiver<Vec<u8>>,
    chunk: Vec<u8>,
    at: usize,
    ended: bool,
}

impl ChunkReader {
    fn new(rx: mpsc::Receiver<Vec<u8>>) -> ChunkReader {
        ChunkReader {
            rx,
            chunk: Vec::new(),
            at: 0,
            ended: false,
        }
    }
}

impl Read for ChunkReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.at == self.chunk.len() && !self.ended {
            self.chunk = self
                .rx
                .blocking_recv()
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            self.at = 0;
            self.ended = self.chunk.is_empty();
        }
        let n = Read::read(&mut &self.chunk[self.at..], buf)?;
        self.at += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    #[test]
    fn names_that_leave_the_root_are_refused() {
        for ok in ["a", "a/b.txt", ".gitignore", "..a/b..", "ü/ñ", "a b/-x"] {
            assert!(relative(ok.as_bytes(), false).is_some(), "{ok}");
            assert!(
                relative(ok.as_bytes(), true).is_some() || ok == "..a/b..",
                "{ok}"
            );
        }
        for bad in [
            "",
            "/",
            "/etc/passwd",
            "../a",
            "a/../b",
            "a/..",
            "a//b",
            "./a",
            "a/",
            "a\0b",
            ".git/config",
            "sub/.GIT/hooks/x",
        ] {
            assert!(relative(bad.as_bytes(), false).is_none(), "{bad}");
            assert!(relative(bad.as_bytes(), true).is_none(), "{bad}");
        }
        for bad in [
            r"..\a",
            r"a\b",
            r"C:\a",
            "C:a",
            r"\\host\share",
            "a.txt:stream",
            "a/NUL",
            "nul.txt",
            "Aux",
            "com1",
            "LPT9.log",
            "com¹",
            "CONIN$",
            "con .txt",
            "a.",
            "a ",
            "a/b./c",
            "GIT~1/x",
            "a?",
            "a\u{1}",
        ] {
            assert!(relative(bad.as_bytes(), true).is_none(), "{bad}");
            assert!(relative(bad.as_bytes(), false).is_some(), "{bad}");
        }
        for ok in ["console", "com", "com10", "nully.txt", "auxiliary/x"] {
            assert!(relative(ok.as_bytes(), true).is_some(), "{ok}");
        }
    }

    #[test]
    fn the_end_of_a_stream_stays_the_end() {
        let (tx, rx) = mpsc::channel(4);
        tx.try_send(b"abc".to_vec()).unwrap();
        tx.try_send(Vec::new()).unwrap();
        let mut reader = ChunkReader::new(rx);
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        assert_eq!(
            (text.as_str(), reader.read(&mut [0; 9]).unwrap()),
            ("abc", 0)
        );

        // Without the mark, the sender went away in the middle.
        let (tx, rx) = mpsc::channel(4);
        tx.try_send(b"abc".to_vec()).unwrap();
        drop(tx);
        assert!(ChunkReader::new(rx).read_to_string(&mut text).is_err());
    }

    #[test]
    fn links_must_stay_inside() {
        let ok =
            |link: &str, to: &str| link_target(Path::new(link), to.as_bytes(), false).is_some();
        assert!(ok("a", "b"));
        assert!(ok("d/a", "../b"));
        assert!(ok("d/e/a", "../../b/c"));
        assert!(!ok("a", "../b"));
        assert!(!ok("d/a", "../../b"));
        assert!(!ok("d/a", "/etc"));
        assert!(!ok("d/a", "x/../../b"));
        assert!(!ok("d/a", ""));
        assert!(!ok("a", ".git/config"));
    }

    #[test]
    fn patterns() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for f in [
            "a.log",
            "dist/a.js",
            "dist/sub/b.js",
            "web/dist/c.js",
            "web/a[1].log",
            "node_modules/x/a.log",
            ".git/a.log",
            ".env",
        ] {
            fs::create_dir_all(root.join(f).parent().unwrap()).unwrap();
            fs::write(root.join(f), f).unwrap();
        }
        let find = |glob: &str, base: &str| -> Vec<String> {
            let found = Patterns::new(&[glob.into()], base)
                .unwrap()
                .find(root)
                .unwrap();
            found
                .iter()
                .map(|p| String::from_utf8(path_bytes(p)).unwrap())
                .collect()
        };
        assert_eq!(find("*.log", "."), ["a.log"]);
        assert_eq!(find("**/*.log", "."), ["a.log", "web/a[1].log"]);
        for whole in ["dist", "dist/", "./dist", "dist/**", "dist/**/*.js"] {
            assert_eq!(find(whole, "."), ["dist/a.js", "dist/sub/b.js"], "{whole}");
        }
        // The receiving side has only the names, and must come to the same answer.
        let all = "a.log dist/a.js dist/sub/b.js web/dist/c.js web/a[1].log node_modules/x/a.log \
                   .git/a.log .env";
        for glob in [
            "*.log",
            "**/*.log",
            "dist",
            "dist/**",
            "dist/*.js",
            "**",
            ".",
            "node_modules/x",
        ] {
            for base in [".", "web"] {
                let patterns = Patterns::new(&[glob.into()], base).unwrap();
                let names = all.split(' ').filter(|f| patterns.allow(Path::new(f)));
                let allowed: BTreeSet<_> = names.map(String::from).collect();
                let found = BTreeSet::from_iter(find(glob, base));
                assert_eq!(allowed, found, "{glob} in {base}");
            }
        }
        assert_eq!(find("node_modules/x", "."), ["node_modules/x/a.log"]);
        assert_eq!(find("dist/*.js", "."), ["dist/a.js"]);
        assert_eq!(find("dist", "web"), ["web/dist/c.js"]);
        assert_eq!(find(".", "web"), ["web/a[1].log", "web/dist/c.js"]);
        assert_eq!(find(".env*", "."), [".env"]);
        assert_eq!(find("missing/**", "."), [""; 0]);
        for bad in ["../x", "/etc/passwd", "a/../../b", "a[", "a***"] {
            assert!(Patterns::new(&[bad.into()], ".").is_err(), "{bad}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn patterns_do_not_follow_links() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("root/real")).unwrap();
        fs::write(dir.path().join("secret"), "s").unwrap();
        fs::write(dir.path().join("root/real/f"), "f").unwrap();
        let root = dir.path().join("root");
        std::os::unix::fs::symlink("..", root.join("out")).unwrap();
        for glob in ["out/secret", "out/*", "**/secret"] {
            let found = Patterns::new(&[glob.into()], ".")
                .unwrap()
                .find(&root)
                .unwrap();
            assert!(found.is_empty(), "{glob}: {found:?}");
        }
    }
}
