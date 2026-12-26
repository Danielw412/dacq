//! The rule in coding agents' instruction files that tells them to use dacq.
//!
//! The files belong to the user. Only the text between our two markers, and one line break on each side
//! of it, is ever touched, and removing the rule restores the file byte for byte.

use std::{
    fs,
    io::{self, ErrorKind, Write},
    ops::Range,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};

/// Later versions may change what follows this, but not this.
const START: &str = "<!-- dacq:start";
const END: &str = "<!-- dacq:end -->";

/// Agents read this in every session, so each line has to earn its place. [`OFFLOAD`] may go before
/// [`LAST`].
const RULE: &str = r#"<!-- dacq:start (written by `dacq agents install`, which overwrites changes made in here) -->
## Heavy commands go through dacq

Several coding agents share this machine. Queue heavy commands with a short purpose in the same call.
In 80 characters or fewer, name the feature and what should happen or what you are building.
The fleet sees this text. Leave out secrets, paths and private details. dacq finds the repository
name. Use `--project NAME` to override it if needed.

    dacq run --purpose "Verify login locks after five failed attempts" -- npm test

- Heavy: builds, test suites, type checks, linting a whole project, package installs, benchmarks.
- Not for quick commands (git, ls, grep, one small test) or anything that keeps running (dev servers,
  watch mode).
- Output and exit code are the command's own. Pipes and `&&` need a shell inside:
  `dacq run --purpose "Check that checkout tests pass on a clean install" -- bash -c "npm ci && npm test"`.
- `dacq: job ... is number 2 in line` is normal. Let it wait. Do not cancel it, start it again or run it
  without dacq.
- Run it in the background: waiting and running both count towards your tool's time limit. Only if your
  tool cannot, add `--max-wait 60s`, which limits the waiting but not the run. Exit code 75 then means
  that it has not run yet and keeps its place in line: run exactly the same command again.
- To measure something undisturbed, `dacq pause --for 30m --except-lock KEY --wait "why"` keeps all other
  jobs off this machine, with a KEY of your own. Run yours with `dacq run --lock KEY -- ...`, and
  `dacq resume` when you are done. Never resume a pause that is not yours.
- If there is no `dacq` command, run the heavy command without it.
<!-- dacq:end -->"#;

/// Where [`OFFLOAD`] goes.
const LAST: &str = "- If there is no `dacq` command";

/// For machines that should send work away. A job on another machine lacks more than one may think, and
/// an agent that does not know this would look for the mistake in the code.
const OFFLOAD: &str = r#"- Add `--offload` to tests, type checks, linting and builds that only have to pass:
  `dacq run --offload --purpose "Check that cart totals include tax" -- npm test`. When full, dacq can
  run them on another machine, usually Linux, on a copy of the repository with your changes. New files
  that git does not ignore are copied too.
- No `--offload` for package installs, or if the command needs this operating system, a service on this
  machine, variables you set, or files that git ignores, such as `.env`. What it writes stays there, so
  none either if you need its files, unless you name them: `--pull "dist/**"`.
- `dacq: running on ...` means that it went to another machine. If it fails there and your changes do not
  explain that, run it again without `--offload` before you look for the mistake. Do the same after exit
  code 76, which means that the result is unknown.
"#;

/// Agents, and their instruction file for every project. All of them read Markdown.
const AGENTS: [(&str, &str, &str); 4] = [
    ("Claude Code", ".claude", "CLAUDE.md"),
    ("Codex", ".codex", "AGENTS.md"),
    ("Gemini, Antigravity", ".gemini", "GEMINI.md"),
    ("OpenCode", ".config/opencode", "AGENTS.md"),
];

/// The instruction file of one agent.
#[derive(Debug)]
pub struct Agent {
    pub name: &'static str,
    /// None if the agent does not seem to be installed.
    pub file: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Absent,
    /// Written by another version, or edited.
    Outdated,
    Current,
}

/// Every agent dacq knows, looked up under a home directory.
pub fn agents(home: &Path) -> Vec<Agent> {
    AGENTS
        .iter()
        .map(|&(name, dir, file)| {
            let dir = home.join(dir);
            Agent {
                name,
                file: dir.is_dir().then(|| dir.join(file)),
            }
        })
        .collect()
}

pub fn state(file: &Path, offload: bool) -> Result<State> {
    if let Some(edit) = install(file, offload)? {
        return Ok(match edit.at.is_empty() {
            true => State::Absent,
            false => State::Outdated,
        });
    }
    Ok(State::Current)
}

/// A change to one file that has not been made yet.
#[derive(Debug)]
pub struct Edit {
    file: PathBuf,
    old: Vec<u8>,
    at: Range<usize>,
    new: Vec<u8>,
}

fn rule(offload: bool) -> String {
    match offload {
        true => RULE.replacen(LAST, &format!("{OFFLOAD}{LAST}"), 1),
        false => RULE.into(),
    }
}

/// What adds the rule or brings it up to date. None if there is nothing to do.
pub fn install(file: &Path, offload: bool) -> Result<Option<Edit>> {
    let old = read(file)?;
    let nl = line_break(&old);
    let rule = rule(offload).replace('\n', nl);
    let (at, new) = match find(&old).with_context(|| format!("in {}", file.display()))? {
        Some(at) => (at, rule),
        None if old.is_empty() => (0..0, rule + nl),
        // One line break before it: a blank line if the file ends as it should, and in any case
        // exactly what `uninstall` takes away again.
        None => (old.len()..old.len(), format!("{nl}{rule}{nl}")),
    };
    Ok(Edit::unless_same(file, old, at, new.into()))
}

/// What removes the rule. None if it is not there.
pub fn uninstall(file: &Path) -> Result<Option<Edit>> {
    let old = read(file)?;
    let Some(mut at) = find(&old).with_context(|| format!("in {}", file.display()))? else {
        return Ok(None);
    };
    at.end += break_at_start(&old[at.end..]);
    let before = &old[..at.start];
    let kept = before.len() - break_at_end(before);
    // Text may have been added after the rule. It must not join the line before it.
    if at.end == old.len() || kept == 0 || break_at_end(&before[..kept]) > 0 {
        at.start = kept;
    }
    Ok(Edit::unless_same(file, old, at, Vec::new()))
}

impl Edit {
    fn unless_same(file: &Path, old: Vec<u8>, at: Range<usize>, new: Vec<u8>) -> Option<Edit> {
        (old[at.clone()] != new).then(|| Edit {
            file: file.to_owned(),
            old,
            at,
            new,
        })
    }

    /// The lines that go and come, marked as in a diff.
    pub fn diff(&self) -> String {
        let mut text = String::new();
        for (mark, part) in [('-', &self.old[self.at.clone()]), ('+', &self.new[..])] {
            for l in String::from_utf8_lossy(part).lines() {
                text.push_str(format!("{mark} {l}").trim_end());
                text.push('\n');
            }
        }
        text
    }

    /// Makes the change in one step: whoever reads the file sees the old text or the new one.
    pub fn apply(self) -> Result<()> {
        let mut text = self.old;
        text.splice(self.at, self.new);
        let file = &self.file;
        if fs::metadata(file).is_ok_and(|m| m.permissions().readonly()) {
            bail!("{} is read-only", file.display());
        }
        if text.is_empty() && !file.is_symlink() {
            // We created it, or it was empty.
            return fs::remove_file(file)
                .with_context(|| format!("cannot remove {}", file.display()));
        }
        replace(file, &text).with_context(|| format!("cannot write {}", file.display()))
    }
}

fn read(file: &Path) -> Result<Vec<u8>> {
    let text = match fs::read(file) {
        Ok(t) => t,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("cannot read {}", file.display())),
    };
    if text.starts_with(b"\xff\xfe") || text.starts_with(b"\xfe\xff") {
        bail!("{} is UTF-16; save it as UTF-8 first", file.display());
    }
    Ok(text)
}

/// Writes next to the file and renames. Follows symbolic links, since people keep these files elsewhere
/// and link them.
fn replace(file: &Path, text: &[u8]) -> io::Result<()> {
    let target = match fs::canonicalize(file) {
        Ok(t) => t,
        Err(e) if e.kind() == ErrorKind::NotFound && !file.is_symlink() => file.to_owned(),
        Err(e) => return Err(e),
    };
    let mut name = target.file_name().unwrap_or_default().to_owned();
    name.push(format!(".dacq-{}", std::process::id()));
    let temp = target.with_file_name(name);
    let write = || {
        let mut f = fs::File::create_new(&temp)?;
        f.write_all(text)?;
        if let Ok(m) = fs::metadata(&target) {
            f.set_permissions(m.permissions())?;
        }
        f.sync_all()?;
        fs::rename(&temp, &target)
    };
    write().inspect_err(|_| {
        let _ = fs::remove_file(&temp);
    })
}

/// Where the rule is, markers included.
fn find(text: &[u8]) -> Result<Option<Range<usize>>> {
    let all = |marker: &str| -> Vec<usize> {
        let same = |w: &[u8]| w == marker.as_bytes();
        let places = text.windows(marker.len()).enumerate();
        places.filter(|(_, w)| same(w)).map(|(i, _)| i).collect()
    };
    match (&all(START)[..], &all(END)[..]) {
        ([], []) => Ok(None),
        ([start], [end]) if start < end => Ok(Some(*start..end + END.len())),
        _ => bail!(
            "the dacq markers do not form one pair; delete what is left of the rule by hand, then run \
             this again"
        ),
    }
}

fn line_break(text: &[u8]) -> &'static str {
    match text.iter().position(|&b| b == b'\n') {
        Some(i) if i > 0 && text[i - 1] == b'\r' => "\r\n",
        _ => "\n",
    }
}

/// Length of the line break this ends with.
fn break_at_end(text: &[u8]) -> usize {
    match text {
        [.., b'\r', b'\n'] => 2,
        [.., b'\n'] => 1,
        _ => 0,
    }
}

fn break_at_start(text: &[u8]) -> usize {
    match text {
        [b'\r', b'\n', ..] => 2,
        [b'\n', ..] => 1,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A home where Claude Code is installed and has these instructions.
    fn home(text: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let home = tempfile::tempdir().unwrap();
        fs::create_dir(home.path().join(".claude")).unwrap();
        let file = home.path().join(".claude/CLAUDE.md");
        fs::write(&file, text).unwrap();
        (home, file)
    }

    #[test]
    fn the_rule_comes_and_goes_without_a_trace() {
        for text in [
            &b"# Mine\n\nBe kind.\n"[..],
            b"# Mine\r\n\r\nBe kind.\r\n",
            b"no line break at the end",
            b"\n",
            b"\xef\xbb\xbfwith a BOM and \xff not UTF-8\n",
            b"mixed\r\nline\nbreaks\n\n\n",
        ] {
            let (_home, file) = home(text);
            assert_eq!(state(&file, false).unwrap(), State::Absent);
            install(&file, false).unwrap().unwrap().apply().unwrap();
            let with = fs::read(&file).unwrap();
            assert!(with.starts_with(text));
            assert_eq!(state(&file, false).unwrap(), State::Current);
            assert!(
                install(&file, false).unwrap().is_none(),
                "installing is idempotent"
            );
            let crlf = with.windows(2).filter(|w| w == b"\r\n").count();
            if text.starts_with(b"# Mine\r") {
                assert_eq!(crlf, with.iter().filter(|&&b| b == b'\n').count());
            }

            uninstall(&file).unwrap().unwrap().apply().unwrap();
            assert_eq!(fs::read(&file).unwrap(), text);
            assert!(uninstall(&file).unwrap().is_none());
            assert_eq!(fs::read_dir(file.parent().unwrap()).unwrap().count(), 1);
        }
    }

    #[test]
    fn a_file_of_ours_is_created_and_removed() {
        let (home, file) = home(b"");
        fs::remove_file(&file).unwrap();
        let all = agents(home.path());
        assert_eq!(all[0].file.as_deref(), Some(&*file));
        assert!(all[1..].iter().all(|a| a.file.is_none()));

        install(&file, false).unwrap().unwrap().apply().unwrap();
        assert_eq!(fs::read_to_string(&file).unwrap(), format!("{RULE}\n"));
        uninstall(&file).unwrap().unwrap().apply().unwrap();
        assert!(!file.exists());
    }

    #[test]
    fn an_old_rule_is_replaced_where_it_stands() {
        let (_home, file) = home(b"a\n\n<!-- dacq:start v0 -->\nold\n<!-- dacq:end -->\nb\n");
        assert_eq!(state(&file, false).unwrap(), State::Outdated);
        let edit = install(&file, false).unwrap().unwrap();
        let diff = edit.diff();
        assert!(diff.starts_with("- <!-- dacq:start v0 -->\n- old\n"));
        assert!(diff.contains("\n+     dacq run --purpose \"Verify login locks after five failed attempts\" -- npm test\n"));
        edit.apply().unwrap();
        assert_eq!(
            fs::read_to_string(&file).unwrap(),
            format!("a\n\n{RULE}\nb\n")
        );
        uninstall(&file).unwrap().unwrap().apply().unwrap();
        assert_eq!(fs::read_to_string(&file).unwrap(), "a\nb\n");
    }

    #[test]
    fn the_part_about_offloading_comes_and_goes() {
        let (_home, file) = home(b"mine\r\n");
        install(&file, false).unwrap().unwrap().apply().unwrap();
        let without = fs::read_to_string(&file).unwrap();
        assert!(!without.contains("--offload"));

        assert_eq!(state(&file, true).unwrap(), State::Outdated);
        install(&file, true).unwrap().unwrap().apply().unwrap();
        assert_eq!(state(&file, true).unwrap(), State::Current);
        let with = fs::read_to_string(&file).unwrap();
        let added = format!("{OFFLOAD}{LAST}").replace('\n', "\r\n");
        assert_eq!(with.replacen(&added, LAST, 1), without);
        assert_ne!(with, without);

        assert_eq!(state(&file, false).unwrap(), State::Outdated);
        uninstall(&file).unwrap().unwrap().apply().unwrap();
        assert_eq!(fs::read(&file).unwrap(), b"mine\r\n");
    }

    #[test]
    fn text_added_after_the_rule_keeps_its_own_line() {
        let (_home, file) = home(b"a");
        install(&file, false).unwrap().unwrap().apply().unwrap();
        let mut text = fs::read(&file).unwrap();
        text.extend(b"b\n");
        fs::write(&file, text).unwrap();
        uninstall(&file).unwrap().unwrap().apply().unwrap();
        assert_eq!(fs::read(&file).unwrap(), b"a\nb\n");
    }

    #[test]
    fn what_we_do_not_understand_stays_as_it_is() {
        for (text, want) in [
            (&b"<!-- dacq:start -->\nhalf"[..], "one pair"),
            (
                b"<!-- dacq:end -->\n<!-- dacq:start -->\n<!-- dacq:end -->",
                "one pair",
            ),
            (b"\xff\xfe#\0", "UTF-16"),
        ] {
            let (_home, file) = home(text);
            for r in [install(&file, false), uninstall(&file)] {
                let e = format!("{:#}", r.unwrap_err());
                assert!(e.contains(want) && e.contains("CLAUDE.md"), "{e}");
            }
        }
    }

    #[test]
    fn a_read_only_file_is_left_alone() {
        let (home, file) = home(b"mine\n");
        let set = |readonly| {
            let mut p = fs::metadata(&file).unwrap().permissions();
            p.set_readonly(readonly);
            fs::set_permissions(&file, p).unwrap();
        };
        set(true);
        let e = install(&file, false).unwrap().unwrap().apply().unwrap_err();
        assert!(e.to_string().contains("read-only"));
        assert_eq!(fs::read(&file).unwrap(), b"mine\n");
        set(false); // or Windows cannot delete it
        drop(home);
    }

    #[cfg(unix)]
    #[test]
    fn links_and_permissions_survive() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let (home, link) = home(b"");
        fs::remove_file(&link).unwrap();
        let real = home.path().join("dotfiles.md");
        fs::write(&real, "mine\n").unwrap();
        fs::set_permissions(&real, fs::Permissions::from_mode(0o600)).unwrap();
        symlink(&real, &link).unwrap();
        install(&link, false).unwrap().unwrap().apply().unwrap();
        assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
        assert!(fs::read_to_string(&real).unwrap().contains(START));
        let mode = fs::metadata(&real).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);

        // Nothing but the rule is left, and still the link stays.
        fs::write(&real, RULE).unwrap();
        uninstall(&link).unwrap().unwrap().apply().unwrap();
        assert_eq!(fs::read(&link).unwrap(), b"");
        assert!(link.is_symlink());

        // A link to nowhere is not ours to replace.
        fs::remove_file(&real).unwrap();
        assert!(install(&link, false).unwrap().unwrap().apply().is_err());
        assert!(link.is_symlink());
    }
}
