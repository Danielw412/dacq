//! A job object holds the tree. Its name is made from the root's PID and start time, so another dacq
//! process finds exactly this tree by its `TreeRef`, orphans included, or nothing.

use std::{
    env,
    ffi::{OsStr, OsString},
    fs, io,
    iter::repeat_n,
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
    },
    path::{Path, PathBuf, absolute},
    ptr::{null, null_mut},
    time::Duration,
};

use tokio::{
    process::{Child, Command},
    time::sleep,
};
use windows_sys::Win32::{
    Foundation::{ERROR_MORE_DATA, FILETIME, HANDLE, WAIT_TIMEOUT},
    System::{
        Console::GetConsoleCP,
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, IsProcessInJob,
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOBOBJECT_LIMIT_VIOLATION_INFORMATION,
            JOBOBJECTINFOCLASS, JobObjectBasicAccountingInformation, JobObjectBasicProcessIdList,
            JobObjectExtendedLimitInformation, JobObjectLimitViolationInformation, OpenJobObjectW,
            QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
        },
        Threading::{
            BELOW_NORMAL_PRIORITY_CLASS, CREATE_NO_WINDOW, CREATE_SUSPENDED, GetProcessTimes,
            OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
            WaitForSingleObject,
        },
    },
};

use super::{Input, Output, Spec};
use crate::proto::{Outcome, TreeRef};

// From winnt.h. In windows-sys they come with 200 KB of other constants.
const JOB_OBJECT_QUERY: u32 = 4;
const JOB_OBJECT_TERMINATE: u32 = 8;

#[link(name = "ntdll")]
unsafe extern "system" {
    // ResumeThread needs the main thread's handle, which Tokio does not hand out.
    fn NtResumeProcess(process: HANDLE) -> i32;
}

pub struct Process {
    child: Child,
    job: Job,
    tree: TreeRef,
}

impl Process {
    pub fn start(spec: Spec) -> io::Result<Process> {
        let mut cmd = command(&spec)?;
        let mut flags = CREATE_SUSPENDED;
        if spec.low_priority {
            flags |= BELOW_NORMAL_PRIORITY_CLASS;
        }
        // SAFETY: takes nothing and only reads.
        if unsafe { GetConsoleCP() } == 0 {
            // Without a console to share, Windows would open a window for the child.
            flags |= CREATE_NO_WINDOW;
        }
        let child = cmd
            .current_dir(spec.dir)
            .stdin(spec.stdin)
            .stdout(spec.stdout)
            .stderr(spec.stderr)
            .creation_flags(flags)
            // Ends the suspended child if the job cannot be set up.
            .kill_on_drop(true)
            .spawn()?;
        let process = child.raw_handle().ok_or(io::ErrorKind::NotFound)?;
        let tree = TreeRef {
            pid: child.id().ok_or(io::ErrorKind::NotFound)?,
            start: start_time(process)?,
        };
        let job = Job::create(tree)?;
        // SAFETY: both handles are open: `job` and `child` own them.
        check(unsafe { AssignProcessToJobObject(job.raw(), process) })?;
        // SAFETY: as above.
        if unsafe { NtResumeProcess(process) } < 0 {
            return Err(io::Error::other("cannot resume the command"));
        }
        Ok(Process { child, job, tree })
    }

    pub fn tree(&self) -> TreeRef {
        self.tree
    }

    pub fn take_stdin(&mut self) -> Option<Input> {
        self.child.stdin.take().map(|s| Box::new(s) as Input)
    }

    pub fn take_stdout(&mut self) -> Option<Output> {
        self.child.stdout.take().map(|s| Box::new(s) as Output)
    }

    pub fn take_stderr(&mut self) -> Option<Output> {
        self.child.stderr.take().map(|s| Box::new(s) as Output)
    }

    pub async fn wait(&mut self) -> io::Result<Outcome> {
        let status = self.child.wait().await?;
        self.job.end().await?;
        let used = self.job.accounting()?;
        Ok(Outcome {
            code: status.code().unwrap_or(1),
            peak_rss: self.job.limits()?.PeakJobMemoryUsed as u64,
            cpu_ms: (used.TotalUserTime + used.TotalKernelTime) as u64 / 10_000,
        })
    }

    pub fn rss(&self) -> io::Result<u64> {
        self.job.memory()
    }

    pub fn interrupt(&self) -> io::Result<()> {
        Ok(())
    }

    /// At once: Windows can only ask a whole console to stop, and dacq shares its console with whoever
    /// called it.
    pub async fn kill(&mut self) -> io::Result<()> {
        self.job.end().await
    }
}

pub fn alive(tree: TreeRef) -> bool {
    match Job::open(tree) {
        Ok(job) => job.accounting().map_or(true, |a| a.ActiveProcesses > 0),
        // Any other error, such as access denied, means that it exists.
        Err(e) => e.kind() != io::ErrorKind::NotFound,
    }
}

pub fn tree_rss(tree: TreeRef) -> io::Result<u64> {
    Job::open(tree)?.memory()
}

pub async fn kill_tree(tree: TreeRef) -> io::Result<()> {
    match Job::open(tree) {
        Ok(job) => job.end().await,
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

struct Job(OwnedHandle);

impl Job {
    /// Closing the last handle, also by dying, kills everything in it.
    fn create(tree: TreeRef) -> io::Result<Job> {
        let name = Job::name(tree);
        // SAFETY: `name` ends in a zero and outlives the call. No attributes: not inheritable, so the
        // tree cannot keep its own job open.
        let job = Job::own(unsafe { CreateJobObjectW(null(), name.as_ptr()) })
            // A sandbox may forbid names. The job works without one, but only in this process.
            // SAFETY: both arguments may be null.
            .or_else(|_| Job::own(unsafe { CreateJobObjectW(null(), null()) }))?;
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: the pointer and size describe `limits`, the type this class takes.
        check(unsafe {
            SetInformationJobObject(
                job.raw(),
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            )
        })?;
        Ok(job)
    }

    /// `NotFound` if the tree is gone: the name goes with the last handle and the last process.
    fn open(tree: TreeRef) -> io::Result<Job> {
        let name = Job::name(tree);
        // SAFETY: `name` ends in a zero and outlives the call.
        Job::own(unsafe {
            OpenJobObjectW(JOB_OBJECT_QUERY | JOB_OBJECT_TERMINATE, 0, name.as_ptr())
        })
    }

    /// Global, since a client may come from another session, over ssh for one.
    fn name(tree: TreeRef) -> Vec<u16> {
        format!("Global\\dacq-{}-{:x}\0", tree.pid, tree.start)
            .encode_utf16()
            .collect()
    }

    fn own(h: HANDLE) -> io::Result<Job> {
        if h.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: a job handle that was just opened and that nobody else owns.
        Ok(Job(unsafe { OwnedHandle::from_raw_handle(h) }))
    }

    fn raw(&self) -> HANDLE {
        self.0.as_raw_handle()
    }

    /// Kills what is in the job and returns once it is gone.
    async fn end(&self) -> io::Result<()> {
        loop {
            // A process leaves the count before it lets go of its files. Its handle tells when it has.
            let dying = self.processes()?;
            if dying.is_empty() && self.accounting()?.ActiveProcesses == 0 {
                return Ok(());
            }
            // SAFETY: the handle is open.
            check(unsafe { TerminateJobObject(self.raw(), 1) })?;
            if dying.is_empty() {
                // What is left may not be opened, for example because it is elevated.
                sleep(Duration::from_millis(10)).await;
            }
            for p in dying {
                // SAFETY: `p` owns the handle, which was opened to be waited for.
                while unsafe { WaitForSingleObject(p.as_raw_handle(), 0) } == WAIT_TIMEOUT {
                    sleep(Duration::from_millis(1)).await;
                }
            }
        }
    }

    /// Up to a few hundred at a time.
    fn processes(&self) -> io::Result<Vec<OwnedHandle>> {
        #[repr(C)]
        struct List {
            _assigned: u32,
            len: u32,
            pids: [usize; 256],
        }
        let mut list = List {
            _assigned: 0,
            len: 0,
            pids: [0; 256],
        };
        // SAFETY: the pointer and size describe `list`, which is a JOBOBJECT_BASIC_PROCESS_ID_LIST with
        // room for more than one.
        let ok = check(unsafe {
            QueryInformationJobObject(
                self.raw(),
                JobObjectBasicProcessIdList,
                (&raw mut list).cast(),
                size_of::<List>() as u32,
                null_mut(),
            )
        });
        match ok {
            Err(e) if e.raw_os_error() != Some(ERROR_MORE_DATA as i32) => return Err(e),
            _ => {}
        }
        let pids = list.pids.iter().take(list.len as usize);
        Ok(pids.filter_map(|&pid| self.member(pid as u32)).collect())
    }

    /// None if it is gone and the PID may belong to a stranger.
    fn member(&self, pid: u32) -> Option<OwnedHandle> {
        let access = PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION;
        // SAFETY: takes no pointers.
        let h = unsafe { OpenProcess(access, 0, pid) };
        if h.is_null() {
            return None;
        }
        // SAFETY: just opened, and owned by nobody else.
        let h = unsafe { OwnedHandle::from_raw_handle(h) };
        let mut ours = 0;
        // SAFETY: both handles are open, and the result pointer is writable.
        let ok = unsafe { IsProcessInJob(h.as_raw_handle(), self.raw(), &mut ours) };
        (ok != 0 && ours != 0).then_some(h)
    }

    /// Committed memory, like the peak: what the tree takes from the limit that `metrics` reports.
    fn memory(&self) -> io::Result<u64> {
        // SAFETY: the class fills this type.
        unsafe {
            self.query::<JOBOBJECT_LIMIT_VIOLATION_INFORMATION>(JobObjectLimitViolationInformation)
        }
        .map(|i| i.JobMemory)
    }

    fn accounting(&self) -> io::Result<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION> {
        // SAFETY: the class fills this type.
        unsafe { self.query(JobObjectBasicAccountingInformation) }
    }

    fn limits(&self) -> io::Result<JOBOBJECT_EXTENDED_LIMIT_INFORMATION> {
        // SAFETY: the class fills this type.
        unsafe { self.query(JobObjectExtendedLimitInformation) }
    }

    /// # Safety
    /// `T` must be the plain C struct that `class` fills.
    unsafe fn query<T: Default>(&self, class: JOBOBJECTINFOCLASS) -> io::Result<T> {
        let mut info = T::default();
        // SAFETY: the pointer and size describe `info`, and the caller vouches for its type.
        check(unsafe {
            QueryInformationJobObject(
                self.raw(),
                class,
                (&raw mut info).cast(),
                size_of::<T>() as u32,
                null_mut(),
            )
        })?;
        Ok(info)
    }
}

fn start_time(process: RawHandle) -> io::Result<u64> {
    let [mut start, mut exit, mut kernel, mut user] = [FILETIME::default(); 4];
    // SAFETY: the caller's handle is open, and the pointers are to live, writable FILETIMEs.
    check(unsafe { GetProcessTimes(process, &mut start, &mut exit, &mut kernel, &mut user) })?;
    Ok(u64::from(start.dwHighDateTime) << 32 | u64::from(start.dwLowDateTime))
}

fn check(ok: i32) -> io::Result<()> {
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn command(spec: &Spec) -> io::Result<Command> {
    let (program, args) = spec
        .argv
        .split_first()
        .ok_or_else(|| invalid("no command given".into()))?;
    let program = resolve(program, spec)?;
    let mut cmd = Command::new(&program);
    // For these std starts cmd.exe and escapes for it.
    let batch = ["bat", "cmd"].iter().any(|e| has_extension(&program, e));
    for arg in args {
        let has = |special: &[u8]| arg.as_encoded_bytes().iter().any(|b| special.contains(b));
        if batch && has(b"\r\n") {
            return Err(invalid(format!(
                "{} is a batch file, which cannot take an argument with a line break",
                program.display()
            )));
        }
        // std quotes only what has spaces. That is enough for most programs, but those that come with
        // Git for Windows, bash first of all, expand these when they are outside quotes. A zero would
        // end the command line; std refuses it.
        if !batch && has(b"*?[{~'\"@") && !has(b"\0") {
            cmd.raw_arg(quote(arg));
        } else {
            cmd.arg(arg);
        }
    }
    if spec.clear_env {
        cmd.env_clear();
    }
    cmd.envs(spec.env.iter().map(|(k, v)| (k, v)));
    Ok(cmd)
}

/// Finds the file to run, as a shell would: std looks only for .exe files, and runs a batch file only
/// when it is named in full.
fn resolve(program: &OsStr, spec: &Spec) -> io::Result<PathBuf> {
    let var = |name: &str| {
        let own = || env::var_os(name).filter(|_| !spec.clear_env);
        let set = spec.env.iter().rfind(|(k, _)| k.eq_ignore_ascii_case(name));
        set.map(|(_, v)| v.clone()).or_else(own)
    };
    let extensions = var("PATHEXT").unwrap_or_else(|| ".COM;.EXE;.BAT;.CMD".into());
    let extensions = extensions.to_string_lossy();

    let in_dir = |dir: &Path| {
        // Relative to the command's directory, not dacq's.
        let file = absolute(spec.dir.join(dir).join(program)).ok()?;
        let with = extensions.split(';').map(|e| {
            let mut f = file.clone().into_os_string();
            f.push(e);
            PathBuf::from(f)
        });
        std::iter::once(file.clone())
            .chain(with)
            // Not is_file, which fails for the app execution aliases that Store apps such as Python
            // have in PATH.
            .find(|f| runnable(f) && fs::symlink_metadata(f).is_ok_and(|m| !m.is_dir()))
    };
    let found = if Path::new(program).components().count() > 1 {
        in_dir(Path::new(""))
    } else {
        let path = var("PATH").unwrap_or_default();
        env::split_paths(&path)
            .filter(|d| !d.as_os_str().is_empty())
            .find_map(|d| in_dir(&d))
    };
    found.ok_or_else(|| {
        let program = program.display();
        io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "no program named {program} was found; run a script or a shell's own command \
                 through its shell, such as `bash {program}` or `cmd /c {program}`"
            ),
        )
    })
}

/// What CreateProcess, or std through cmd.exe, can start.
fn runnable(file: &Path) -> bool {
    ["exe", "com", "bat", "cmd"]
        .iter()
        .any(|e| has_extension(file, e))
}

fn has_extension(file: &Path, want: &str) -> bool {
    file.extension()
        .is_some_and(|e| e.eq_ignore_ascii_case(want))
}

/// Backslashes count only before a quote, where they are doubled.
fn quote(arg: &OsStr) -> OsString {
    let mut out: Vec<u16> = vec![b'"'.into()];
    let mut backslashes = 0;
    for c in arg.encode_wide() {
        if c == u16::from(b'"') {
            out.extend(repeat_n(u16::from(b'\\'), backslashes + 1));
        }
        backslashes = if c == u16::from(b'\\') {
            backslashes + 1
        } else {
            0
        };
        out.push(c);
    }
    out.extend(repeat_n(u16::from(b'\\'), backslashes));
    out.push(b'"'.into());
    OsString::from_wide(&out)
}

fn invalid(why: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why)
}

#[cfg(test)]
mod tests {
    use std::{os::windows::process::CommandExt, process::Stdio};

    use windows_sys::Win32::System::{Console::GetConsoleWindow, Threading::DETACHED_PROCESS};

    use super::*;

    const ROLE: &str = "DACQ_TEST_WINDOW";

    /// Runs itself without a console, as a dacq that runs itself again as its command.
    #[tokio::test]
    async fn no_window_opens_when_dacq_has_no_console() {
        let me = env::current_exe().unwrap();
        let argv = [
            me.as_os_str(),
            "--exact".as_ref(),
            "proc::os::tests::no_window_opens_when_dacq_has_no_console".as_ref(),
        ];
        let role = env::var(ROLE).unwrap_or_default();
        if role == "command" {
            // SAFETY: neither takes anything, and both only read.
            let (console, window) = unsafe { (GetConsoleCP() != 0, GetConsoleWindow()) };
            std::process::exit(if console && window.is_null() { 42 } else { 1 });
        }
        if role == "dacq" {
            let spec = Spec {
                argv: argv.map(OsString::from).to_vec(),
                dir: env::current_dir().unwrap(),
                env: vec![(ROLE.into(), "command".into())],
                clear_env: false,
                stdin: Stdio::null(),
                stdout: Stdio::null(),
                stderr: Stdio::null(),
                low_priority: false,
            };
            let outcome = Process::start(spec).unwrap().wait().await.unwrap();
            std::process::exit(outcome.code);
        }
        let status = std::process::Command::new(argv[0])
            .args(&argv[1..])
            .env(ROLE, "dacq")
            .creation_flags(DETACHED_PROCESS)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(42));
    }
}
