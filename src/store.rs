//! What must survive a daemon restart: the history of finished jobs, for learning; output of jobs the
//! daemon ran; and which jobs were running.
//!
//! Everything here blocks, so the daemon calls it from `spawn_blocking`. Nothing here may stop a job: on
//! a full disk, output and history get lost and jobs go on.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::{
    daemon::Output,
    proto::{Job, Metrics, Pause, State},
    sched::Cause,
};

/// The history is cut in half when it gets bigger than this, and so is the performance log.
const HISTORY_MAX: u64 = 1 << 20;
/// Runs of one command that are remembered.
const RUNS: usize = 20;
/// Commands that are remembered.
const COMMANDS: usize = 1000;
/// Output of one job is kept in files of about this size: the first and the last two.
const SEGMENT: u64 = 4 << 20;
const LOGS_MAX: u64 = 100 << 20;
const LOGS_AGE: Duration = Duration::from_secs(7 * 24 * 3600);
/// Largest piece of output in a file, and how much is read at once. A piece must fit in one read.
const PIECE: usize = 64 << 10;
const READ: u64 = 128 << 10;

/// A job as it is saved. `job.spec.env` is always empty: it can hold secrets.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    /// See [`Project::key`]. Empty if nothing should be learned from it.
    pub key: String,
    /// The daemon ran it, not a client.
    pub ours: bool,
    /// When it got its slot. From then until `job.started_ms` its directory was made ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_ms: Option<u64>,
    /// How long it waited for its slot, in ms, by cause.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub waited: BTreeMap<Cause, u64>,
    pub job: Job,
}

/// What the performance log holds beside the history.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Perf {
    /// The machine, every now and then while there are jobs.
    Sample {
        at_ms: u64,
        heavy: u32,
        light: u32,
        waiting: u32,
        metrics: Metrics,
    },
    /// What became of a request to offload.
    Offload {
        at_ms: u64,
        project: String,
        /// Until the command started there, or until this was settled.
        waited_ms: u64,
        /// Where the command started, if it did.
        node: Option<String>,
        /// Why no other machine ran it to its end.
        reason: Option<String>,
    },
}

impl Perf {
    pub fn at_ms(&self) -> u64 {
        match self {
            Perf::Sample { at_ms, .. } | Perf::Offload { at_ms, .. } => *at_ms,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Store {
    dir: PathBuf,
}

impl Store {
    pub fn new(state: &Path) -> Store {
        Store {
            dir: state.to_owned(),
        }
    }

    fn history(&self) -> PathBuf {
        self.dir.join("history.jsonl")
    }

    fn perf(&self) -> PathBuf {
        self.dir.join("perf.jsonl")
    }

    fn live(&self) -> PathBuf {
        self.dir.join("live.json")
    }

    fn paused(&self) -> PathBuf {
        self.dir.join("pause.json")
    }

    fn logs(&self) -> PathBuf {
        self.dir.join("logs")
    }

    /// Creates the directories, for this user only.
    pub fn create(&self) -> io::Result<()> {
        let mut dir = fs::DirBuilder::new();
        dir.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut dir, 0o700);
        dir.create(self.logs())
    }

    /// Finished jobs, oldest first.
    pub fn finished(&self) -> io::Result<Vec<Record>> {
        read_lines(&self.history())
    }

    pub fn add_finished(&self, record: &Record) -> io::Result<()> {
        add_line(&self.history(), record)
    }

    /// Oldest first, except that entries of the same moment may have changed places.
    pub fn perf_log(&self) -> io::Result<Vec<Perf>> {
        read_lines(&self.perf())
    }

    pub fn add_perf(&self, entry: &Perf) -> io::Result<()> {
        add_line(&self.perf(), entry)
    }

    /// The jobs that were running, or that the daemon was going to run, when it last ran.
    pub fn unfinished(&self) -> io::Result<Vec<Record>> {
        let text = read(&self.live())?;
        if text.is_empty() {
            return Ok(Vec::new());
        }
        Ok(serde_json::from_slice(&text)?)
    }

    pub fn set_unfinished(&self, records: &[Record]) -> io::Result<()> {
        replace(&self.live(), &serde_json::to_vec(records)?)
    }

    /// The pause when the daemon last ran. It may be over by now.
    pub fn pause(&self) -> io::Result<Option<Pause>> {
        let text = read(&self.paused())?;
        if text.is_empty() {
            return Ok(None);
        }
        Ok(serde_json::from_slice(&text)?)
    }

    pub fn set_pause(&self, pause: Option<&Pause>) -> io::Result<()> {
        match pause {
            Some(p) => replace(&self.paused(), &serde_json::to_vec(p)?),
            None => match fs::remove_file(self.paused()) {
                Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
                _ => Ok(()),
            },
        }
    }

    pub fn create_log(&self, id: &str) -> Log {
        let mut log = Log {
            base: self.logs().join(id),
            file: None,
            end: End::default(),
            lost: false,
        };
        log.write(&[]);
        log
    }

    /// Reads a job's output from the start.
    pub fn read_log(&self, id: &str) -> LogReader {
        LogReader {
            base: self.logs().join(id),
            file: None,
            at: End::default(),
            gap: false,
            skip: 0,
        }
    }

    /// Where the output of a finished job ends. None if there is none, or not any more.
    pub fn log_end(&self, id: &str) -> io::Result<Option<End>> {
        let of_job = self.log_files()?.into_iter().filter(|f| f.id == id);
        let end = of_job.map(|f| End {
            segment: f.segment,
            len: f.len,
        });
        Ok(end.max_by_key(|e| e.segment))
    }

    /// Deletes output that is old, then the oldest until the rest is small enough.
    pub fn prune_logs(&self, live: &[String]) -> io::Result<()> {
        self.prune(live, SystemTime::now(), LOGS_MAX)
    }

    fn prune(&self, live: &[String], now: SystemTime, max: u64) -> io::Result<()> {
        // Per job: when it last printed, the size, and the files.
        let mut jobs: HashMap<String, (SystemTime, u64, Vec<PathBuf>)> = HashMap::new();
        for f in self.log_files()? {
            let job = jobs
                .entry(f.id)
                .or_insert((SystemTime::UNIX_EPOCH, 0, Vec::new()));
            job.0 = job.0.max(f.modified);
            job.1 += f.len;
            job.2.push(f.path);
        }
        let mut total: u64 = jobs.values().map(|j| j.1).sum();
        jobs.retain(|id, _| !live.contains(id));
        let mut jobs: Vec<_> = jobs.into_values().collect();
        jobs.sort();
        for (modified, len, files) in jobs {
            let old = now.duration_since(modified).is_ok_and(|a| a > LOGS_AGE);
            if !old && total <= max {
                break;
            }
            for f in files {
                fs::remove_file(f)?;
            }
            total -= len;
        }
        Ok(())
    }

    fn log_files(&self) -> io::Result<Vec<LogFile>> {
        let mut found = Vec::new();
        for entry in fs::read_dir(self.logs())? {
            let entry = entry?;
            let name = entry.file_name();
            let mut parts = name.to_str().unwrap_or_default().split('.');
            if let (Some(id), Some(n), Some("log"), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
                && let Ok(segment) = n.parse()
                // One that is being deleted right now is no error.
                && let Ok(meta) = fs::metadata(entry.path())
            {
                found.push(LogFile {
                    id: id.into(),
                    segment,
                    len: meta.len(),
                    modified: meta.modified()?,
                    path: entry.path(),
                });
            }
        }
        Ok(found)
    }
}

struct LogFile {
    id: String,
    segment: u32,
    len: u64,
    modified: SystemTime,
    path: PathBuf,
}

/// Files that only this user can read.
#[cfg_attr(not(unix), expect(unused_mut))]
fn private() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

/// A missing file is an empty one.
fn read(path: &Path) -> io::Result<Vec<u8>> {
    match fs::read(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Vec::new()),
        r => r,
    }
}

/// Lines that make no sense, such as one cut short, are skipped.
fn read_lines<T: DeserializeOwned>(path: &Path) -> io::Result<Vec<T>> {
    let text = read(path)?;
    let lines = text.split(|b| *b == b'\n');
    Ok(lines
        .filter_map(|l| serde_json::from_slice(l).ok())
        .collect())
}

/// Adds a line to a file, and first drops its older half if it is too big.
fn add_line(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    if fs::metadata(path).is_ok_and(|m| m.len() > HISTORY_MAX) {
        let text = read(path)?;
        let half = &text[text.len() / 2..];
        let start = half.iter().position(|b| *b == b'\n').map_or(0, |n| n + 1);
        replace(path, &half[start..])?;
    }
    let mut file = private().read(true).append(true).create(true).open(path)?;
    let len = file.metadata()?.len();
    if len > 0 {
        let mut last = [0];
        file.seek(SeekFrom::End(-1))?;
        file.read_exact(&mut last)?;
        if last != *b"\n" {
            line.insert(0, b'\n');
        }
    }
    append(&mut file, path, len, &line)
}

/// Writes a file so that readers, and we after a crash, see the old content or the new one.
fn replace(path: &Path, data: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = private()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)?;
    let done = file.write_all(data);
    drop(file);
    let done = done.and_then(|()| fs::rename(&tmp, path));
    if done.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    done
}

/// Appends all of `data` or nothing. `len` is how long the file is.
fn append(file: &mut File, path: &Path, len: u64, data: &[u8]) -> io::Result<()> {
    let done = file.write_all(data);
    if done.is_err() {
        // Windows does not let a handle that only appends shorten a file.
        let _ = OpenOptions::new()
            .write(true)
            .open(path)
            .and_then(|f| f.set_len(len));
    }
    done
}

/// What earlier runs say about a command.
#[derive(Default)]
pub struct Learned {
    commands: HashMap<String, Runs>,
}

#[derive(Default)]
struct Runs {
    last_ms: u64,
    runs: VecDeque<Run>,
}

struct Run {
    ms: u64,
    peak: u64,
    ok: bool,
}

impl Learned {
    pub fn add(&mut self, record: &Record) {
        let job = &record.job;
        let (Some(start), Some(end), Some(outcome)) = (job.started_ms, job.ended_ms, job.outcome)
        else {
            return;
        };
        if record.key.is_empty() {
            return;
        }
        let command = self.commands.entry(record.key.clone()).or_default();
        command.last_ms = end;
        command.runs.push_back(Run {
            ms: end.saturating_sub(start),
            peak: outcome.peak_rss,
            ok: job.state == State::Exited && outcome.code == 0,
        });
        if command.runs.len() > RUNS {
            command.runs.pop_front();
        }
        if self.commands.len() > COMMANDS {
            let oldest = self.commands.iter().min_by_key(|c| c.1.last_ms);
            if let Some(key) = oldest.map(|c| c.0.clone()) {
                self.commands.remove(&key);
            }
        }
    }

    /// Memory to set aside. A run that failed may have stopped early, so without a good one the result
    /// is never below the default.
    pub fn budget(&self, key: &str, default: u64) -> u64 {
        let Some(command) = self.commands.get(key) else {
            return default;
        };
        // Zero means that nobody measured it.
        let peaks = command.runs.iter().map(|r| r.peak).filter(|p| *p > 0);
        match p90(peaks) {
            Some(p) if command.runs.iter().any(|r| r.ok && r.peak > 0) => p.saturating_add(p / 5),
            Some(p) => p.saturating_add(p / 5).max(default),
            None => default,
        }
    }

    /// Whether the command is known to be short and small.
    pub fn is_light(&self, key: &str) -> bool {
        self.commands.get(key).is_some_and(|c| {
            c.runs.iter().filter(|r| r.ok).count() >= 3
                && p90(c.runs.iter().map(|r| r.ms)).is_some_and(|ms| ms < 20_000)
                && p90(c.runs.iter().map(|r| r.peak)).is_some_and(|p| p < 400 << 20)
        })
    }
}

fn p90(values: impl Iterator<Item = u64>) -> Option<u64> {
    let mut v: Vec<_> = values.collect();
    v.sort_unstable();
    v.get((v.len() * 9).div_ceil(10).checked_sub(1)?).copied()
}

/// The project a directory belongs to.
pub struct Project {
    /// The same for all worktrees of a repository.
    id: String,
    root: String,
}

impl Project {
    /// Looks for the repository around `dir`. Blocks.
    pub fn find(dir: &Path) -> Project {
        let root = dir.ancestors().find(|d| d.join(".git").exists());
        let Some(root) = root else {
            return Project::plain(&dir.to_string_lossy());
        };
        let git = root.join(".git");
        // In a worktree it is a file that names a directory below the main one's.
        let link = fs::read_to_string(&git).ok();
        let link = link.as_ref().and_then(|t| t.strip_prefix("gitdir:"));
        let git = link.map_or(git.clone(), |l| root.join(l.trim()));
        let git = git.to_string_lossy().replace('\\', "/");
        Project {
            id: match git.split_once("/worktrees/") {
                Some((main, _)) => main.into(),
                None => git,
            },
            root: root.to_string_lossy().into(),
        }
    }

    /// A directory that is not looked at, such as one named by another machine.
    pub fn plain(dir: &str) -> Project {
        Project {
            id: dir.into(),
            root: dir.into(),
        }
    }

    /// A linked worktree's own directory is often a random ID. Prefer the main checkout's name.
    pub fn name(&self) -> &str {
        self.id
            .strip_suffix("/.git")
            .unwrap_or(&self.root)
            .trim_end_matches(['/', '\\'])
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or_default()
    }

    /// Names a command for learning. The path to a program does not matter, nor in which worktree it
    /// runs.
    pub fn key(&self, argv: &[String]) -> String {
        let mut hash = Sha256::new();
        hash.update(&self.id);
        for (n, arg) in argv.iter().enumerate() {
            let mut arg = match self.root.len() {
                0 | 1 => arg.clone(),
                _ => arg.replace(&self.root, "."),
            };
            if n == 0 {
                arg = arg.rsplit(['/', '\\']).next().unwrap_or_default().into();
                for end in [".exe", ".cmd", ".bat"] {
                    arg = arg.strip_suffix(end).unwrap_or(&arg).into();
                }
            }
            hash.update([0]);
            hash.update(arg);
        }
        let hash = hash.finalize();
        hash.iter().take(8).map(|b| format!("{b:02x}")).collect()
    }
}

/// How far a job's output reaches.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct End {
    segment: u32,
    len: u64,
}

fn segment(base: &Path, n: u32) -> PathBuf {
    // The ID holds no dot, so this appends.
    base.with_extension(format!("{n}.log"))
}

/// Stores one job's output, in the order it came. Each piece is a byte that tells stdout from stderr, a
/// big-endian u32 length, and the bytes.
pub struct Log {
    base: PathBuf,
    file: Option<File>,
    end: End,
    /// Something could not be written since the last piece in the file.
    lost: bool,
}

impl Log {
    /// Returns how far readers may read now. Never fails: what does not fit on the disk is lost, and
    /// readers are told.
    pub fn write(&mut self, output: &[Output]) -> End {
        let mut data = Vec::new();
        if self.lost {
            piece(
                &mut data,
                2,
                b"dacq: output is missing here: the disk was full\n",
            );
        }
        for o in output {
            let (kind, bytes) = match o {
                Output::Stdout(b) => (1, b),
                Output::Stderr(b) => (2, b),
            };
            bytes.chunks(PIECE).for_each(|b| piece(&mut data, kind, b));
        }
        self.lost = self.append(&data).is_err();
        self.end
    }

    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        if self.end.len >= SEGMENT {
            let next = self.end.segment + 1;
            let file = private()
                .create(true)
                .append(true)
                .open(segment(&self.base, next))?;
            if self.end.segment >= 2 {
                let _ = fs::remove_file(segment(&self.base, self.end.segment - 1));
            }
            self.file = Some(file);
            self.end = End {
                segment: next,
                len: 0,
            };
        }
        let file = match &mut self.file {
            Some(f) => f,
            none => none.insert(
                private()
                    .create(true)
                    .append(true)
                    .open(segment(&self.base, self.end.segment))?,
            ),
        };
        append(
            file,
            &segment(&self.base, self.end.segment),
            self.end.len,
            data,
        )?;
        self.end.len += data.len() as u64;
        Ok(())
    }
}

fn piece(data: &mut Vec<u8>, kind: u8, bytes: &[u8]) {
    data.push(kind);
    data.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    data.extend_from_slice(bytes);
}

pub struct LogReader {
    base: PathBuf,
    file: Option<File>,
    at: End,
    /// A segment was gone when we got to it.
    gap: bool,
    /// Lines left to leave out.
    skip: u64,
}

impl LogReader {
    /// The next pieces of output, or nothing once `end` is reached. Works while the job still writes.
    pub fn read(&mut self, end: End) -> io::Result<Vec<Output>> {
        while self.at.segment <= end.segment {
            let last = self.at.segment == end.segment;
            let file = match &mut self.file {
                Some(f) => f,
                none => match File::open(segment(&self.base, self.at.segment)) {
                    Ok(f) => none.insert(f),
                    Err(e) if e.kind() == ErrorKind::NotFound && last => return Ok(Vec::new()),
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        self.at.segment += 1;
                        self.gap = true;
                        continue;
                    }
                    Err(e) => return Err(e),
                },
            };
            let mut found = Vec::new();
            if std::mem::take(&mut self.gap) {
                let note = "dacq: output is missing here: there was too much to keep\n";
                found.push(Output::Stderr(note.into()));
            }
            let left = if last { end.len - self.at.len } else { READ };
            let mut data = Vec::new();
            file.seek(SeekFrom::Start(self.at.len))?;
            file.take(left.min(READ)).read_to_end(&mut data)?;
            let mut rest = &data[..];
            while let Some((kind, bytes, after)) = split_piece(rest) {
                join(&mut found, kind, bytes);
                rest = after;
            }
            let used = (data.len() - rest.len()) as u64;
            self.at.len += used;
            if used == 0 && !last {
                // A piece cut short by a crash ends a segment too.
                self.file = None;
                self.at = End {
                    segment: self.at.segment + 1,
                    len: 0,
                };
            }
            found.retain_mut(|o| {
                let (Output::Stdout(b) | Output::Stderr(b)) = o;
                skip_lines(b, &mut self.skip);
                !b.is_empty()
            });
            if !found.is_empty() {
                return Ok(found);
            }
            if used == 0 && last {
                break;
            }
        }
        Ok(Vec::new())
    }

    /// Leaves out all but the last `lines` before `end`. Call it before reading.
    pub fn tail(&mut self, lines: u32, end: End) -> io::Result<()> {
        let mut all = LogReader {
            base: self.base.clone(),
            file: None,
            at: End::default(),
            gap: false,
            skip: 0,
        };
        let (mut count, mut open) = (0, false);
        loop {
            let found = all.read(end)?;
            if found.is_empty() {
                break;
            }
            for Output::Stdout(b) | Output::Stderr(b) in &found {
                count += b.iter().filter(|c| **c == b'\n').count() as u64;
                open = b.last() != Some(&b'\n');
            }
        }
        self.skip = (count + u64::from(open)).saturating_sub(lines.into());
        Ok(())
    }
}

fn split_piece(data: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (head, rest) = data.split_first_chunk::<5>()?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let (bytes, rest) = rest.split_at_checked(len)?;
    Some((head[0], bytes, rest))
}

/// Adds a piece, to the last one if it is of the same stream.
fn join(found: &mut Vec<Output>, kind: u8, bytes: &[u8]) {
    match (found.last_mut(), kind) {
        (Some(Output::Stdout(b)), 1) | (Some(Output::Stderr(b)), 2) => b.extend_from_slice(bytes),
        (_, 1) => found.push(Output::Stdout(bytes.into())),
        _ => found.push(Output::Stderr(bytes.into())),
    }
}

fn skip_lines(bytes: &mut Vec<u8>, skip: &mut u64) {
    if *skip == 0 {
        return;
    }
    let ends = bytes.iter().enumerate().filter(|(_, b)| **b == b'\n');
    let mut cut = bytes.len();
    for (n, _) in ends {
        *skip -= 1;
        if *skip == 0 {
            cut = n + 1;
            break;
        }
    }
    bytes.drain(..cut);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{Class, JobSpec, Outcome};

    fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(&dir.path().join("state"));
        store.create().unwrap();
        (dir, store)
    }

    fn ran(id: &str, code: i32, secs: u64, peak: u64) -> Record {
        Record {
            key: "k".into(),
            ours: false,
            granted_ms: None,
            waited: BTreeMap::new(),
            job: Job {
                id: id.into(),
                spec: JobSpec::default(),
                state: State::Exited,
                class: Class::Heavy,
                budget: 0,
                position: None,
                reason: None,
                origin: None,
                node: None,
                tree: None,
                created_ms: 1000,
                started_ms: Some(1000),
                ended_ms: Some(1000 + secs * 1000),
                outcome: Some(Outcome {
                    code,
                    peak_rss: peak,
                    cpu_ms: 0,
                }),
            },
        }
    }

    fn learned(runs: impl IntoIterator<Item = Record>) -> Learned {
        let mut l = Learned::default();
        runs.into_iter().for_each(|r| l.add(&r));
        l
    }

    fn ids(records: &[Record]) -> Vec<&str> {
        records.iter().map(|r| &*r.job.id).collect()
    }

    fn all(reader: &mut LogReader, end: End) -> Vec<Output> {
        let mut found = Vec::new();
        loop {
            let more = reader.read(end).unwrap();
            if more.is_empty() {
                return found;
            }
            found.extend(more);
        }
    }

    fn text(output: &[Output]) -> String {
        let bytes = output
            .iter()
            .flat_map(|(Output::Stdout(b) | Output::Stderr(b))| b);
        String::from_utf8(bytes.copied().collect()).unwrap()
    }

    #[test]
    fn history_survives_a_line_cut_short() {
        let (_dir, s) = store();
        assert_eq!(s.finished().unwrap(), []);
        s.add_finished(&ran("a", 0, 1, 0)).unwrap();
        s.add_finished(&ran("b", 0, 1, 0)).unwrap();
        let len = fs::metadata(s.history()).unwrap().len();
        let file = OpenOptions::new().write(true).open(s.history()).unwrap();
        file.set_len(len - 7).unwrap();
        assert_eq!(ids(&s.finished().unwrap()), ["a"]);
        s.add_finished(&ran("c", 0, 1, 0)).unwrap();
        assert_eq!(ids(&s.finished().unwrap()), ["a", "c"]);
    }

    #[test]
    fn history_stays_small_and_keeps_the_newest() {
        let (_dir, s) = store();
        let mut big = ran("", 0, 1, 0);
        big.job.spec.argv = vec!["x".repeat(20_000)];
        for n in 0..120 {
            big.job.id = format!("j{n}");
            s.add_finished(&big).unwrap();
            assert!(fs::metadata(s.history()).unwrap().len() < HISTORY_MAX + 30_000);
        }
        let kept = s.finished().unwrap();
        assert!(kept.len() > 20, "{}", kept.len());
        assert_eq!(kept.last().unwrap().job.id, "j119");
    }

    #[test]
    fn the_history_of_other_versions_can_be_read() {
        let (_dir, s) = store();
        s.add_finished(&ran("old", 0, 1, 0)).unwrap();
        let text = fs::read_to_string(s.history()).unwrap();
        assert!(!text.contains("waited") && !text.contains("granted_ms"));
        let newer = text.replace(r#""ours":false"#, r#""ours":false,"waited":{"moon":5}"#);
        fs::write(s.history(), text + &newer).unwrap();
        let read = s.finished().unwrap();
        assert_eq!(read[0], ran("old", 0, 1, 0));
        assert_eq!(read[1].waited, BTreeMap::from([(Cause::Other, 5)]));
    }

    #[test]
    fn unfinished_jobs_are_replaced_as_a_whole() {
        let (_dir, s) = store();
        assert_eq!(s.unfinished().unwrap(), []);
        s.set_unfinished(&[ran("a", 0, 1, 0), ran("b", 0, 1, 0)])
            .unwrap();
        s.set_unfinished(&[ran("c", 0, 1, 0)]).unwrap();
        assert_eq!(ids(&s.unfinished().unwrap()), ["c"]);
        fs::write(s.live(), "[{").unwrap();
        assert!(s.unfinished().is_err());
    }

    #[cfg(unix)]
    #[test]
    fn only_this_user_can_read_it() {
        use std::os::unix::fs::PermissionsExt;
        let (_dir, s) = store();
        s.add_finished(&ran("a", 0, 1, 0)).unwrap();
        s.set_unfinished(&[]).unwrap();
        s.add_perf(&Perf::Offload {
            at_ms: 1,
            project: "shop".into(),
            waited_ms: 2,
            node: None,
            reason: Some("nobody is free".into()),
        })
        .unwrap();
        s.create_log("a");
        let mode = |p: PathBuf| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(s.dir.clone()), 0o700);
        for file in [
            s.history(),
            s.perf(),
            s.live(),
            segment(&s.logs().join("a"), 0),
        ] {
            assert_eq!(mode(file), 0o600);
        }
    }

    #[test]
    fn budgets_are_learned() {
        const MB: u64 = 1 << 20;
        let l = learned([]);
        assert_eq!(l.budget("k", 7), 7);
        // One outlier in ten does not count.
        let l = learned((0..10).map(|n| ran("a", 0, 1, if n == 0 { 900 } else { 100 } * MB)));
        assert_eq!(l.budget("k", 7), 120 * MB);
        assert_eq!(l.budget("other", 7), 7);
        // Only failures: they may have stopped early.
        let l = learned([ran("a", 1, 1, 10 * MB)]);
        assert_eq!(l.budget("k", 500 * MB), 500 * MB);
        assert_eq!(l.budget("k", MB), 12 * MB);
        // Nobody measured it.
        assert_eq!(learned([ran("a", 0, 1, 0)]).budget("k", 7), 7);
        // Old runs are forgotten.
        let l = learned((0..40).map(|n| ran("a", 0, 1, if n < 20 { 900 } else { 100 } * MB)));
        assert_eq!(l.budget("k", 7), 120 * MB);
    }

    #[test]
    fn a_command_becomes_light_once_it_is_known_to_be() {
        let good = || ran("a", 0, 19, 399 << 20);
        assert!(!learned([good(), good()]).is_light("k"));
        assert!(learned([good(), good(), good()]).is_light("k"));
        let failed = || ran("a", 1, 1, 1);
        assert!(!learned([failed(), failed(), failed(), good()]).is_light("k"));
        assert!(!learned([good(), good(), good(), ran("a", 1, 21, 1)]).is_light("k"));
        assert!(!learned([good(), good(), good(), ran("a", 0, 1, 400 << 20)]).is_light("k"));
    }

    #[test]
    fn learning_has_a_limit_too() {
        let l = learned((0..COMMANDS as u64 + 5).map(|n| Record {
            key: format!("k{n}"),
            ..ran("a", 0, n + 1, 50)
        }));
        assert_eq!(l.commands.len(), COMMANDS);
        assert_eq!((l.budget("k4", 7), l.budget("k5", 7)), (7, 60));
        let nameless = Record {
            key: String::new(),
            ..ran("a", 0, 1, 50)
        };
        assert_eq!(learned([nameless]).budget("", 7), 7);
    }

    #[test]
    fn a_command_is_the_same_in_every_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let (main, tree) = (dir.path().join("main"), dir.path().join("tree"));
        fs::create_dir_all(main.join(".git/worktrees/tree")).unwrap();
        fs::create_dir_all(tree.join("sub")).unwrap();
        let link = format!("gitdir: {}\n", main.join(".git/worktrees/tree").display());
        fs::write(tree.join(".git"), link).unwrap();
        assert_eq!(Project::find(&main).name(), "main");
        assert_eq!(Project::find(&tree.join("sub")).name(), "main");
        assert_eq!(Project::plain("/tmp/sandbox/").name(), "sandbox");
        let key = |dir: &Path, argv: &[&str]| {
            let argv: Vec<_> = argv.iter().map(|a| a.to_string()).collect();
            Project::find(dir).key(&argv)
        };
        let in_main = main.join("x").display().to_string();
        let in_tree = tree.join("x").display().to_string();
        let k = key(&main, &["npm", "test", &in_main]);
        assert_eq!(
            k,
            key(&tree.join("sub"), &["/usr/bin/npm", "test", &in_tree])
        );
        assert_eq!(k, key(&main, &[r"C:\node\npm.cmd", "test", &in_main]));
        assert_ne!(k, key(&main, &["npm", "test"]));
        assert_ne!(k, key(dir.path(), &["npm", "test", &in_main]));
        assert_ne!(key(&main, &["a", "b c"]), key(&main, &["a", "b", "c"]));
        let argv = ["/bin/ls".to_string(), "/x".into()];
        assert_eq!(Project::plain("/").key(&argv), {
            let argv = ["ls".to_string(), "/x".into()];
            Project::plain("/").key(&argv)
        });
    }

    #[test]
    fn output_keeps_its_streams_and_order() {
        let (_dir, s) = store();
        let mut log = s.create_log("a");
        let mut reader = s.read_log("a");
        assert_eq!(all(&mut reader, End::default()), []);
        let big = vec![b'x'; PIECE * 3];
        let first = [Output::Stdout("1".into()), Output::Stderr("2\n".into())];
        let end = log.write(&first);
        // What is written after `end` is not read yet, even if it is there.
        let later = log.write(&[Output::Stdout("3".into()), Output::Stdout(big.clone())]);
        assert_eq!(all(&mut reader, end), first);
        let rest = all(&mut reader, later);
        assert_eq!(text(&rest).len(), big.len() + 1);
        assert_eq!(s.log_end("a").unwrap(), Some(later));
        assert_eq!(s.log_end("b").unwrap(), None);
    }

    #[test]
    fn a_crash_in_the_middle_of_a_write_loses_only_that() {
        let (_dir, s) = store();
        let end = s.create_log("a").write(&[Output::Stdout("1\n".into())]);
        let path = segment(&s.logs().join("a"), 0);
        let mut file = OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(&[1, 0, 0, 0, 9, b'x']).unwrap();
        let found = s.log_end("a").unwrap().unwrap();
        assert!(found.len > end.len);
        assert_eq!(text(&all(&mut s.read_log("a"), found)), "1\n");
    }

    #[test]
    fn too_much_output_keeps_the_start_and_the_end() {
        let (_dir, s) = store();
        let mut log = s.create_log("a");
        let mut end = End::default();
        let mut follower = s.read_log("a");
        let mut followed = 0;
        let lines = 6 * SEGMENT / 1000;
        for n in 0..lines {
            end = log.write(&[Output::Stdout(format!("{n:>999}\n").into())]);
            if n % 100 == 0 {
                followed += text(&all(&mut follower, end)).lines().count();
            }
        }
        followed += text(&all(&mut follower, end)).lines().count();
        assert_eq!(followed as u64, lines, "one who keeps up misses nothing");

        let kept = text(&all(&mut s.read_log("a"), end));
        let kept: Vec<_> = kept.lines().map(str::trim).collect();
        assert_eq!(kept[0], "0");
        assert_eq!(kept[kept.len() - 1], (lines - 1).to_string());
        assert_eq!(
            kept.iter().filter(|l| l.contains("missing here")).count(),
            1
        );
        assert!(kept.len() as u64 * 1000 <= 4 * SEGMENT);
        assert_eq!(s.log_files().unwrap().len(), 3);
    }

    #[test]
    fn a_full_disk_loses_output_and_says_so() {
        let (_dir, s) = store();
        let mut log = s.create_log("a");
        log.write(&[Output::Stdout("1\n".into())]);
        // A handle that cannot be written to fails like a full disk does.
        let path = segment(&log.base, 0);
        log.file = Some(File::open(&path).unwrap());
        log.write(&[Output::Stdout("2\n".into())]);
        log.write(&[Output::Stdout("3\n".into())]);
        log.file = Some(OpenOptions::new().append(true).open(&path).unwrap());
        let end = log.write(&[Output::Stdout("4\n".into())]);
        assert_eq!(
            text(&all(&mut s.read_log("a"), end)),
            "1\ndacq: output is missing here: the disk was full\n4\n"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn nothing_is_left_half_written_on_a_full_disk() {
        let (_dir, s) = store();
        s.set_unfinished(&[ran("a", 0, 1, 0)]).unwrap();
        std::os::unix::fs::symlink("/dev/full", s.live().with_extension("tmp")).unwrap();
        assert!(s.set_unfinished(&[]).is_err());
        assert_eq!(ids(&s.unfinished().unwrap()), ["a"]);
        s.set_unfinished(&[]).unwrap();
    }

    /// A limit on the size of files acts like a disk that is full in the middle of a write. It needs a
    /// process of its own, which runs this same test.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_write_that_fails_halfway_is_undone() {
        const SMALL: &str = "DACQ_TEST_SMALL_DISK";
        let (dir, s) = store();
        if std::env::var_os(SMALL).is_none() {
            let limited = "trap '' XFSZ; ulimit -f 16; exec \"$0\" --exact \
                           store::tests::a_write_that_fails_halfway_is_undone";
            let run = std::process::Command::new("sh")
                .args(["-c", limited])
                .arg(std::env::current_exe().unwrap())
                .env(SMALL, "1")
                .output()
                .unwrap();
            assert!(run.status.success(), "{run:?}");
            return;
        }
        let mut log = s.create_log("a");
        let line = "x".repeat(999) + "\n";
        for _ in 0..50 {
            log.write(&[Output::Stdout(line.clone().into())]);
        }
        assert!(log.lost);
        assert_eq!(s.log_end("a").unwrap(), Some(log.end));
        let record = ran("a", 0, 1, 0);
        let added = (0..200).filter(|_| s.add_finished(&record).is_ok()).count();
        assert!(added < 200);
        assert_eq!(s.finished().unwrap().len(), added);
        assert!(fs::read(s.history()).unwrap().ends_with(b"\n"));
        drop(dir);
    }

    #[test]
    fn the_last_lines() {
        let (_dir, s) = store();
        let mut log = s.create_log("a");
        log.write(&[
            Output::Stdout("1\n2\n3".into()),
            Output::Stderr("\n4\n".into()),
        ]);
        let end = log.write(&[Output::Stdout("5".into())]);
        for (lines, want) in [
            (0, ""),
            (1, "5"),
            (2, "4\n5"),
            (3, "3\n4\n5"),
            (9, "1\n2\n3\n4\n5"),
        ] {
            let mut reader = s.read_log("a");
            reader.tail(lines, end).unwrap();
            assert_eq!(text(&all(&mut reader, end)), want, "{lines}");
        }
        // Following goes on after the tail.
        let mut reader = s.read_log("a");
        reader.tail(1, end).unwrap();
        let end = log.write(&[Output::Stdout("\n6\n".into())]);
        assert_eq!(text(&all(&mut reader, end)), "5\n6\n");
    }

    #[test]
    fn old_and_excess_output_is_deleted() {
        let (_dir, s) = store();
        for id in ["a", "b", "live"] {
            s.create_log(id).write(&[Output::Stdout(vec![b'x'; 100])]);
        }
        let old = SystemTime::now() - Duration::from_secs(100);
        let a = segment(&s.logs().join("a"), 0);
        let a = OpenOptions::new().write(true).open(a).unwrap();
        a.set_modified(old).unwrap();
        let kept = || {
            let mut ids: Vec<_> = s.log_files().unwrap().into_iter().map(|f| f.id).collect();
            ids.sort();
            ids
        };
        let live = ["live".to_string()];
        s.prune(&live, SystemTime::now(), 1000).unwrap();
        assert_eq!(kept(), ["a", "b", "live"]);
        s.prune(&live, SystemTime::now(), 250).unwrap();
        assert_eq!(kept(), ["b", "live"]);
        s.prune(&live, SystemTime::now() + LOGS_AGE * 2, 1000)
            .unwrap();
        assert_eq!(kept(), ["live"]);
    }
}
