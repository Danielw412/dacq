//! Every command gets a parent of its own, the guard: a fork of dacq that never execs.
//!
//! ```text
//! dacq -> guard -> command -> ...
//! ```
//!
//! The guard is a child subreaper, so everything the command starts stays below it, also after `setsid`
//! or a double fork. It gets a signal when dacq dies, however that happens, and kills the tree. It ends
//! when nothing is left below it, so a tree is alive exactly as long as its guard, and [`TreeRef`]
//! names the guard. This also works where the daemon cannot reach the tree, such as in a sandbox with
//! PID numbers of its own.
//!
//! dacq talks to the guard with signals: SIGINT is passed on to the command's process group, SIGTERM
//! ends the tree politely, SIGHUP kills it at once.
//!
//! What still escapes:
//! - What another program starts on request: `docker run`, `systemd-run`, an already running tmux.
//! - Processes of another user, as under `sudo`. We may not signal them, so the guard gives up on them.
//! - Whatever the command started, if somebody sends SIGKILL to the guard itself. The command dies then.

use std::{
    ffi::{c_int, c_ulong},
    fs,
    io::{self, Write},
    mem,
    os::unix::process::CommandExt,
    process::Command,
    ptr,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use libc::pid_t;
use tokio::{
    process::{ChildStderr, ChildStdin, ChildStdout},
    signal::unix::{Signal, SignalKind, signal},
    time::{self, Interval, MissedTickBehavior},
};

use super::{Input, Output, Spec};
use crate::proto::{Outcome, TreeRef};

/// Between SIGTERM and SIGKILL.
const GRACE: Duration = Duration::from_secs(10);
/// How long children left behind by a finished command may go on by themselves. Some are only writing
/// their last output, such as `tee` in `exec > >(tee log)`.
const LINGER: Duration = Duration::from_millis(200);
/// Between SIGTERM and SIGKILL for those children.
const LEFTOVER_GRACE: Duration = Duration::from_secs(2);
const SAMPLE_EVERY: Duration = Duration::from_secs(1);

pub struct Process {
    tree: TreeRef,
    stdin: Option<Input>,
    stdout: Option<Output>,
    stderr: Option<Output>,
    children: Signal,
    tick: Interval,
    peak_rss: u64,
    outcome: Option<Outcome>,
}

impl Process {
    pub fn start(spec: Spec) -> io::Result<Process> {
        reap_dropped();
        let Some((program, args)) = spec.argv.split_first() else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "no command"));
        };
        let mut cmd = Command::new(program);
        if spec.clear_env {
            cmd.env_clear();
        }
        cmd.args(args)
            .envs(spec.env)
            .current_dir(&spec.dir)
            .stdin(spec.stdin)
            .stdout(spec.stdout)
            .stderr(spec.stderr);
        let (dacq, low_priority) = (std::process::id() as pid_t, spec.low_priority);
        // SAFETY: `split` only makes system calls and works on its own stack, as a fork of a process
        // with threads must.
        unsafe { cmd.pre_exec(move || split(dacq, low_priority)) };

        // Before the fork, so that no exit is missed.
        let children = signal(SignalKind::child())?;
        let mut child = cmd.spawn().map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound && !spec.dir.is_dir() {
                let text = format!("the directory {} does not exist", spec.dir.display());
                return io::Error::new(e.kind(), text);
            }
            e
        })?;
        let mut tick = time::interval_at(time::Instant::now() + SAMPLE_EVERY, SAMPLE_EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let pid = child.id();
        // From here on, an error drops the Process, which kills the tree.
        let mut process = Process {
            tree: TreeRef {
                pid,
                start: stat(pid as pid_t).map_or(0, |s| s.start),
            },
            stdin: None,
            stdout: None,
            stderr: None,
            children,
            tick,
            peak_rss: 0,
            outcome: None,
        };
        if let Some(s) = child.stdin.take() {
            process.stdin = Some(Box::new(ChildStdin::from_std(s)?));
        }
        if let Some(s) = child.stdout.take() {
            process.stdout = Some(Box::new(ChildStdout::from_std(s)?));
        }
        if let Some(s) = child.stderr.take() {
            process.stderr = Some(Box::new(ChildStderr::from_std(s)?));
        }
        Ok(process)
    }

    pub fn tree(&self) -> TreeRef {
        self.tree
    }

    pub fn take_stdin(&mut self) -> Option<Input> {
        self.stdin.take()
    }

    pub fn take_stdout(&mut self) -> Option<Output> {
        self.stdout.take()
    }

    pub fn take_stderr(&mut self) -> Option<Output> {
        self.stderr.take()
    }

    pub async fn wait(&mut self) -> io::Result<Outcome> {
        loop {
            if let Some(outcome) = self.poll()? {
                return Ok(outcome);
            }
            tokio::select! {
                _ = self.children.recv() => {}
                _ = self.tick.tick() => {
                    self.peak_rss = self.peak_rss.max(self.rss().unwrap_or(0));
                }
            }
        }
    }

    pub fn rss(&self) -> io::Result<u64> {
        tree_rss(self.tree)
    }

    pub fn interrupt(&self) -> io::Result<()> {
        self.signal(libc::SIGINT)
    }

    pub async fn kill(&mut self) -> io::Result<()> {
        self.signal(libc::SIGTERM)?;
        self.signal(libc::SIGCONT)?;
        self.wait().await.map(drop)
    }

    /// The guard's PID cannot be reused before `poll` has reaped it.
    fn signal(&self, sig: c_int) -> io::Result<()> {
        match self.outcome {
            Some(_) => Ok(()),
            None => send(self.tree.pid as pid_t, sig),
        }
    }

    fn poll(&mut self) -> io::Result<Option<Outcome>> {
        let pid = self.tree.pid as pid_t;
        while self.outcome.is_none() {
            let mut status = 0;
            // SAFETY: rusage is plain data, for which zeroes are valid.
            let mut usage: libc::rusage = unsafe { mem::zeroed() };
            // SAFETY: both pointers are to live locals of the right type.
            let got = unsafe {
                libc::wait4(
                    pid,
                    &mut status,
                    libc::WNOHANG | libc::WUNTRACED,
                    &mut usage,
                )
            };
            if got == 0 {
                break;
            }
            if got < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::WIFSTOPPED(status) {
                // The command was stopped at the terminal, by Ctrl-Z for example, and the guard passed
                // it on. Stop this whole job too, so that the shell takes over.
                let sig = libc::WSTOPSIG(status);
                if matches!(sig, libc::SIGTSTP | libc::SIGTTIN | libc::SIGTTOU) {
                    stop_own_group(sig);
                    send(pid, libc::SIGCONT)?;
                }
                continue;
            }
            let ms = |t: libc::timeval| t.tv_sec as u64 * 1000 + t.tv_usec as u64 / 1000;
            self.outcome = Some(Outcome {
                code: exit_code(status),
                // The kernel's figure is for the largest single process, but misses nothing short.
                peak_rss: self.peak_rss.max(usage.ru_maxrss as u64 * 1024),
                cpu_ms: ms(usage.ru_utime) + ms(usage.ru_stime),
            });
        }
        Ok(self.outcome)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.outcome.is_none() {
            let _ = self.signal(libc::SIGHUP);
            let _ = self.signal(libc::SIGCONT);
            dropped().push(self.tree.pid as pid_t);
            reap_dropped();
        }
    }
}

/// Guards of dropped processes. They end by themselves but stay zombies until somebody reaps them.
static DROPPED: Mutex<Vec<pid_t>> = Mutex::new(Vec::new());

fn dropped() -> std::sync::MutexGuard<'static, Vec<pid_t>> {
    DROPPED.lock().unwrap_or_else(PoisonError::into_inner)
}

fn reap_dropped() {
    // SAFETY: waitpid accepts a null status. The PIDs are our own unreaped children.
    dropped().retain(|&pid| unsafe { libc::waitpid(pid, ptr::null_mut(), libc::WNOHANG) } == 0);
}

pub fn alive(tree: TreeRef) -> bool {
    stat(tree.pid as pid_t)
        .is_some_and(|s| s.start == tree.start && !matches!(s.state, b'Z' | b'X'))
}

/// Follows the kernel's lists of children (CONFIG_PROC_CHILDREN, which the big distributions set). That
/// costs far less than reading every process on the machine.
pub fn tree_rss(tree: TreeRef) -> io::Result<u64> {
    if !alive(tree) {
        return Err(io::ErrorKind::NotFound.into());
    }
    let children = |list: String| {
        list.split_ascii_whitespace()
            .filter_map(|pid| pid.parse().ok())
            .collect::<Vec<pid_t>>()
    };
    let guard = tree.pid;
    let mut todo = children(fs::read_to_string(format!(
        "/proc/{guard}/task/{guard}/children"
    ))?);
    let mut pages = 0;
    while let Some(pid) = todo.pop() {
        // Processes and threads that end meanwhile just drop out.
        pages += stat(pid).map_or(0, |s| s.rss);
        for thread in fs::read_dir(format!("/proc/{pid}/task"))
            .into_iter()
            .flatten()
            .flatten()
        {
            let list = fs::read_to_string(thread.path().join("children"));
            todo.extend(children(list.unwrap_or_default()));
        }
    }
    // SAFETY: sysconf takes no pointers.
    Ok(pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64)
}

pub async fn kill_tree(tree: TreeRef) -> io::Result<()> {
    if alive(tree) {
        send(tree.pid as pid_t, libc::SIGTERM)?;
        send(tree.pid as pid_t, libc::SIGCONT)?;
    }
    while alive(tree) {
        time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// A process that is already gone is not an error.
fn send(pid: pid_t, sig: c_int) -> io::Result<()> {
    // SAFETY: kill takes no pointers.
    if unsafe { libc::kill(pid, sig) } == 0 {
        return Ok(());
    }
    match io::Error::last_os_error() {
        e if e.raw_os_error() == Some(libc::ESRCH) => Ok(()),
        e => Err(e),
    }
}

/// Returns once the shell continues us, or at once if there is no shell to do that.
fn stop_own_group(sig: c_int) {
    // SAFETY: no pointers but the handler, which goes back where it came from.
    unsafe {
        // kill() may give the signal to another thread and return before it works. So sit that one out,
        // and then stop in this thread, which is immediate.
        let before = libc::signal(sig, libc::SIG_IGN);
        libc::kill(0, sig);
        libc::signal(sig, before);
        libc::raise(sig);
    }
}

fn exit_code(status: c_int) -> i32 {
    if libc::WIFSIGNALED(status) {
        128 + libc::WTERMSIG(status)
    } else {
        libc::WEXITSTATUS(status)
    }
}

// Everything below also runs in the guard, or between fork and exec. dacq may have other threads, and a
// lock they held at the fork stays locked forever. So: system calls only, no allocation, no panics.

struct Stat {
    state: u8,
    parent: pid_t,
    start: u64,
    /// Pages.
    rss: u64,
}

fn stat(pid: pid_t) -> Option<Stat> {
    let mut path = [0; 32];
    // The last byte stays 0.
    write!(path.get_mut(..31)?, "/proc/{pid}/stat").ok()?;
    let mut buf = [0u8; 1024];
    // SAFETY: the path ends with a 0, and read stays within buf.
    let len = unsafe {
        let fd = libc::open(path.as_ptr().cast(), libc::O_RDONLY | libc::O_CLOEXEC);
        if fd < 0 {
            return None;
        }
        let len = libc::read(fd, buf.as_mut_ptr().cast(), buf.len());
        libc::close(fd);
        len
    };
    let text = buf.get(..usize::try_from(len).ok()?)?;
    // The second field is the program's name in parentheses, which can itself contain anything.
    let name_end = text.iter().rposition(|&b| b == b')')?;
    let mut fields = text.get(name_end + 2..)?.split(|&b| b == b' ');
    Some(Stat {
        state: *fields.next()?.first()?,
        parent: number(fields.next()?)? as pid_t,
        start: number(fields.nth(17)?)?,
        rss: number(fields.nth(1)?)?,
    })
}

fn number(text: &[u8]) -> Option<u64> {
    let mut n = None;
    for b in text.iter().take_while(|b| b.is_ascii_digit()) {
        n = Some(
            n.unwrap_or(0u64)
                .wrapping_mul(10)
                .wrapping_add(u64::from(b - b'0')),
        );
    }
    n
}

fn each_process(mut f: impl FnMut(pid_t)) {
    // SAFETY: the path is a C string.
    let dir = unsafe { libc::open(c"/proc".as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
    let mut buf = [0u8; 4096];
    loop {
        // SAFETY: the kernel writes at most buf.len() bytes.
        let len = unsafe { libc::syscall(libc::SYS_getdents64, dir, buf.as_mut_ptr(), buf.len()) };
        let mut entries = match usize::try_from(len) {
            Ok(n) if n > 0 => buf.get(..n).unwrap_or_default(),
            _ => break,
        };
        // struct linux_dirent64: inode (8 bytes), offset (8), length of this entry (2), type (1), name.
        while let Some(&[a, b]) = entries.get(16..18) {
            let len = usize::from(u16::from_ne_bytes([a, b]));
            if let Some(pid) = entries.get(19..len).and_then(number) {
                f(pid as pid_t);
            }
            entries = entries.get(len.max(1)..).unwrap_or_default();
        }
    }
    // SAFETY: dir is ours, or -1, which close refuses.
    unsafe { libc::close(dir) };
}

/// Runs in the forked child just before exec. Forks again: the new process returns and becomes the
/// command, this one stays behind as its guard and never returns.
fn split(dacq: pid_t, low_priority: bool) -> io::Result<()> {
    // SAFETY: system calls on local data. clone without flags or a new stack is a plain fork; unlike
    // libc's it runs no fork handlers, which may take locks.
    unsafe {
        // Until exec, dacq's own signal handlers are still in place. They must not run here.
        let mut all: libc::sigset_t = mem::zeroed();
        let mut before: libc::sigset_t = mem::zeroed();
        libc::sigfillset(&mut all);
        libc::sigprocmask(libc::SIG_SETMASK, &all, &mut before);

        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGHUP as c_ulong);
        if libc::getppid() != dacq {
            libc::_exit(1); // dacq died before it could have told us
        }
        libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1 as c_ulong);
        let caller = libc::getpgrp();
        let tty = (0..3).find(|&fd| libc::tcgetpgrp(fd) >= 0);
        // In a pipeline, such as `dacq run -- X | less`, another program may need the terminal. X then
        // gets it when it asks: see `Guard::stopped`.
        let foreground = libc::tcgetpgrp(0) == caller && libc::tcgetpgrp(1) == caller;
        // Whoever kills dacq's process group must not take the guard with it.
        libc::setpgid(0, 0);

        let guard = libc::getpid();
        let none: c_ulong = 0;
        let flags = libc::SIGCHLD as c_ulong;
        let command = libc::syscall(libc::SYS_clone, flags, none, none, none, none) as pid_t;
        if command < 0 {
            return Err(io::Error::last_os_error());
        }
        if command > 0 {
            if let Some(fd) = tty {
                libc::dup2(fd, 0);
            }
            // The other ends of these files must see them close, dacq's spawn() among them.
            let first = c_int::from(tty.is_some());
            if libc::syscall(libc::SYS_close_range, first, c_int::MAX, 0) != 0 {
                for fd in first..4096 {
                    libc::close(fd);
                }
            }
            Guard {
                pid: guard,
                command,
                all,
                caller,
                tty: tty.is_some(),
                foreground,
                code: None,
            }
            .run()
        }

        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL as c_ulong);
        if libc::getppid() != guard {
            libc::_exit(1);
        }
        match tty {
            // SIGTTOU is still blocked, else this would stop us.
            Some(fd) => {
                libc::setpgid(0, 0);
                if foreground {
                    libc::tcsetpgrp(fd, libc::getpid());
                }
            }
            // Without a terminal in its streams a command should not find one at /dev/tty either: it
            // would be stopped when it asks for a password there, and nobody would notice.
            None => {
                libc::setsid();
            }
        }
        if low_priority {
            libc::nice(5);
        }
        libc::sigprocmask(libc::SIG_SETMASK, &before, ptr::null_mut());
    }
    Ok(())
}

struct Guard {
    pid: pid_t,
    command: pid_t,
    all: libc::sigset_t,
    /// dacq's process group, which had the terminal before.
    caller: pid_t,
    /// Whether file 0 is the terminal. No other file is open.
    tty: bool,
    /// Whether the command has the terminal.
    foreground: bool,
    /// Set when the command has exited. Its PID means nothing after that.
    code: Option<i32>,
}

#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Stage {
    Running,
    /// The command has exited; its children may finish.
    Lingering,
    Asked,
    Forced,
}

impl Guard {
    fn run(mut self) -> ! {
        // For people, and so that `killall -9 dacq` leaves somebody to clean up.
        // SAFETY: the name is a C string.
        unsafe { libc::prctl(libc::PR_SET_NAME, c"dacq-guard".as_ptr()) };
        let start = stat(self.pid).map_or(0, |s| s.start);
        let mut stage = Stage::Running;
        let mut deadline = None;
        loop {
            match self.next_signal(deadline) {
                Some(libc::SIGINT) if self.code.is_none() => {
                    let _ = send(-self.command, libc::SIGINT);
                }
                Some(libc::SIGTERM) if stage < Stage::Asked => {
                    self.signal_tree(start, libc::SIGTERM);
                    (stage, deadline) = (Stage::Asked, after(GRACE));
                }
                Some(libc::SIGHUP) => stage = Stage::Forced,
                None if stage == Stage::Lingering => {
                    self.signal_tree(start, libc::SIGTERM);
                    (stage, deadline) = (Stage::Asked, after(LEFTOVER_GRACE));
                }
                None if stage == Stage::Asked => stage = Stage::Forced,
                _ => {}
            }
            if self.reap() && stage == Stage::Running {
                (stage, deadline) = (Stage::Lingering, after(LINGER));
            }
            if stage == Stage::Forced {
                // Again after every exit, because a process may have forked while we were looking.
                if !self.signal_tree(start, libc::SIGKILL) {
                    self.exit();
                }
                deadline = after(Duration::from_secs(1));
            }
        }
    }

    /// None when the deadline has passed.
    fn next_signal(&self, deadline: Option<Instant>) -> Option<c_int> {
        loop {
            let left = deadline.map(|d| d.saturating_duration_since(Instant::now()));
            let left = left.map(|d| libc::timespec {
                tv_sec: d.as_secs() as libc::time_t,
                tv_nsec: d.subsec_nanos().into(),
            });
            let timeout = left.as_ref().map_or(ptr::null(), ptr::from_ref);
            // SAFETY: the pointers are to live values or null, which means no information and no limit.
            let sig = unsafe { libc::sigtimedwait(&self.all, ptr::null_mut(), timeout) };
            if sig > 0 {
                return Some(sig);
            }
            if io::Error::last_os_error().raw_os_error() == Some(libc::EAGAIN) {
                return None;
            }
        }
    }

    /// Collects what has ended. Exits when nothing is left. True once the command has exited.
    fn reap(&mut self) -> bool {
        loop {
            let mut status = 0;
            // SAFETY: status is a live local.
            let pid = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG | libc::WUNTRACED) };
            if pid < 0 {
                self.exit(); // no children, so no descendants: we adopt the orphans
            }
            if pid == 0 {
                return self.code.is_some();
            }
            if pid != self.command || self.code.is_some() {
                continue;
            }
            if libc::WIFSTOPPED(status) {
                self.stopped(libc::WSTOPSIG(status));
            } else {
                self.code = Some(exit_code(status));
                self.take_terminal();
            }
        }
    }

    fn exit(&self) -> ! {
        // SAFETY: _exit runs no handlers of the program we were forked from.
        unsafe { libc::_exit(self.code.unwrap_or(128 + libc::SIGKILL)) }
    }

    /// Does what a shell would when one of its jobs stops, with dacq's help: see `Process::poll`.
    fn stopped(&mut self, sig: c_int) {
        if !self.tty {
            return; // somebody did that on purpose, and will continue it
        }
        let wants_terminal = matches!(sig, libc::SIGTTIN | libc::SIGTTOU);
        if !wants_terminal || !self.caller_has_terminal() {
            self.take_terminal();
            let sig = if wants_terminal { sig } else { libc::SIGTSTP };
            // SAFETY: system calls on local data. All signals are blocked, so unblocking this one is what
            // stops us, right here, until dacq sends SIGCONT.
            unsafe {
                let mut one: libc::sigset_t = mem::zeroed();
                libc::sigemptyset(&mut one);
                libc::sigaddset(&mut one, sig);
                libc::signal(sig, libc::SIG_DFL);
                libc::kill(self.pid, sig);
                libc::sigprocmask(libc::SIG_UNBLOCK, &one, ptr::null_mut());
                libc::sigprocmask(libc::SIG_BLOCK, &one, ptr::null_mut());
                if wants_terminal && !self.caller_has_terminal() {
                    // Still in the background, so the command will stop again at once. Do not spin.
                    libc::poll(ptr::null_mut(), 0, 100);
                }
            }
        }
        if self.caller_has_terminal() {
            // SAFETY: tcsetpgrp takes no pointers. SIGTTOU is blocked.
            self.foreground = unsafe { libc::tcsetpgrp(0, self.command) } == 0;
        }
        let _ = send(-self.command, libc::SIGCONT);
    }

    fn caller_has_terminal(&self) -> bool {
        // SAFETY: tcgetpgrp takes no pointers.
        unsafe { libc::tcgetpgrp(0) == self.caller }
    }

    /// Back from the command to dacq.
    fn take_terminal(&mut self) {
        if mem::take(&mut self.foreground) {
            // SAFETY: tcsetpgrp takes no pointers. SIGTTOU is blocked.
            unsafe { libc::tcsetpgrp(0, self.caller) };
        }
    }

    /// Signals everything below the guard. False if there was nothing that we may signal.
    fn signal_tree(&self, start: u64, sig: c_int) -> bool {
        let mut any = false;
        each_process(|pid| {
            if self.is_above(pid, start) && send(pid, sig).is_ok() {
                any = true;
            }
        });
        // Some sandboxes have no usable /proc. The process group is better than nothing then.
        any || self.code.is_none() && send(-self.command, sig).is_ok()
    }

    fn is_above(&self, mut pid: pid_t, start: u64) -> bool {
        // Whatever is older than the guard cannot be below it, which ends most searches at once.
        while let Some(s) = stat(pid).filter(|s| s.start >= start) {
            if s.parent == self.pid {
                return true;
            }
            pid = s.parent;
        }
        false
    }
}

fn after(d: Duration) -> Option<Instant> {
    Instant::now().checked_add(d)
}
