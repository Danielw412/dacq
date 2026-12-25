//! A task in Task Scheduler. It runs the daemon under `conhost --headless`, which gives it a console
//! without a window. The console's host is all that the scheduler knows and can end, so the daemon is
//! found through its pipe.

use std::{
    env,
    fs::{self, File},
    io,
    os::windows::{
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Path, absolute},
    process::Command,
    thread::sleep,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use windows_sys::Win32::{
    Foundation::ERROR_PIPE_BUSY,
    System::{
        Pipes::GetNamedPipeServerProcessId,
        Threading::{
            OpenProcess, PROCESS_SYNCHRONIZE, PROCESS_TERMINATE, TerminateProcess,
            WaitForSingleObject,
        },
    },
};

use super::{Service, Status};
use crate::{config::Paths, ipc};

/// How long to wait for the daemon to start or stop.
const PATIENCE: Duration = Duration::from_secs(10);

pub fn install(_: Service, exe: &Path) -> Result<()> {
    let task = Task::find()?;
    if task.0.home.is_some() {
        bail!("the service would not see DACQ_HOME; unset it and try again");
    }
    task.install(exe)
}

pub fn uninstall(_: Service) -> Result<()> {
    Task::find()?.uninstall()
}

pub fn status(_: Service) -> Result<Status> {
    Task::find()?.status()
}

/// The task that belongs to these directories, so that a test never meets the real one.
struct Task(Paths);

impl Task {
    fn find() -> Result<Task> {
        Paths::find().map(Task)
    }

    fn name(&self) -> String {
        ipc::endpoint(&self.0).replace(r"\\.\pipe\", "")
    }

    fn install(&self, exe: &Path) -> Result<()> {
        if self.installed()? {
            self.stop()?;
        }
        let xml = self.xml(exe)?;
        // schtasks wants UTF-16 with a byte order mark.
        let xml: Vec<u8> = format!("\u{feff}{xml}")
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        let file = env::temp_dir().join(format!("{}-{}.xml", self.name(), std::process::id()));
        fs::write(&file, xml).with_context(|| format!("cannot write {}", file.display()))?;
        let created = self.schtasks("/create", &["/f".as_ref(), "/xml".as_ref(), file.as_ref()]);
        let _ = fs::remove_file(&file);
        created?;

        // One that somebody started by hand may stay; the task takes over when it ends.
        if self.daemon()?.is_none() {
            self.schtasks("/run", &[])?;
        }
        let deadline = Instant::now() + PATIENCE;
        while self.daemon()?.is_none() {
            if Instant::now() > deadline {
                bail!("installed, but the daemon did not start; run `dacq daemon` to see why");
            }
            sleep(Duration::from_millis(50));
        }
        Ok(())
    }

    fn uninstall(&self) -> Result<()> {
        if self.installed()? {
            self.stop()?;
            self.schtasks("/delete", &["/f".as_ref()])?;
        }
        Ok(())
    }

    fn status(&self) -> Result<Status> {
        let installed = self.installed()?;
        Ok(Status {
            installed,
            running: installed && self.daemon()?.is_some(),
        })
    }

    fn installed(&self) -> Result<bool> {
        let out = Command::new("schtasks")
            .args(["/query", "/tn", &self.name()])
            .output()
            .context("cannot run schtasks")?;
        Ok(out.status.success())
    }

    fn stop(&self) -> Result<()> {
        self.schtasks("/end", &[])?;
        let Some(pid) = self.daemon()? else {
            return Ok(());
        };
        // SAFETY: takes no pointers.
        let h = unsafe { OpenProcess(PROCESS_TERMINATE | PROCESS_SYNCHRONIZE, 0, pid) };
        if h.is_null() {
            return Err(io::Error::last_os_error()).context("cannot stop the daemon");
        }
        // SAFETY: just opened, and owned by nobody else.
        let h = unsafe { OwnedHandle::from_raw_handle(h) };
        // SAFETY: the handle is open, with the rights both calls need.
        unsafe {
            TerminateProcess(h.as_raw_handle(), 1);
            WaitForSingleObject(h.as_raw_handle(), PATIENCE.as_millis() as u32);
        }
        Ok(())
    }

    /// The process that serves this user's pipe.
    fn daemon(&self) -> Result<Option<u32>> {
        let deadline = Instant::now() + PATIENCE;
        let pipe = loop {
            // The flag, SECURITY_IDENTIFICATION, keeps a false server from acting as us.
            match File::options()
                .read(true)
                .write(true)
                .security_qos_flags(1 << 16)
                .open(ipc::endpoint(&self.0))
            {
                Ok(p) => break p,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(e)
                    if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32)
                        && Instant::now() < deadline =>
                {
                    sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(e).context("cannot reach the daemon"),
            }
        };
        let mut pid = 0;
        // SAFETY: the handle is open, and `pid` is writable.
        if unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut pid) } == 0 {
            return Err(io::Error::last_os_error()).context("cannot find the daemon");
        }
        Ok(Some(pid))
    }

    fn schtasks(&self, what: &str, args: &[&std::ffi::OsStr]) -> Result<()> {
        let out = Command::new("schtasks")
            .args([what, "/tn", &self.name()])
            .args(args)
            .output()
            .context("cannot run schtasks")?;
        if !out.status.success() {
            let why = String::from_utf8_lossy(&out.stderr);
            bail!("schtasks {what} failed: {}", why.trim());
        }
        Ok(())
    }

    /// The user is named in the trigger, since a task for any user's logon needs admin rights. The
    /// scheduler cannot see that a daemon crashed, so it starts one every few minutes, which does
    /// nothing while one runs. Tasks have a low priority by default, which every job would inherit.
    fn xml(&self, exe: &Path) -> Result<String> {
        let exe = absolute(exe)?;
        let exe = exe
            .to_str()
            .context("the path of dacq is not valid Unicode")?;
        // The only character that a path may have and XML may not.
        let exe = exe.replace('&', "&amp;");
        let user = Paths {
            home: None,
            ..self.0.clone()
        };
        let sid = ipc::endpoint(&user).replace(r"\\.\pipe\dacq-", "");
        Ok(format!(
            r#"<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo><Description>Runs dacq's queue</Description></RegistrationInfo>
  <Triggers>
    <LogonTrigger><UserId>{sid}</UserId></LogonTrigger>
    <TimeTrigger>
      <Repetition><Interval>PT5M</Interval></Repetition>
      <StartBoundary>2026-01-01T00:00:00</StartBoundary>
    </TimeTrigger>
  </Triggers>
  <Principals>
    <Principal id="user">
      <UserId>{sid}</UserId>
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>5</Priority>
  </Settings>
  <Actions Context="user">
    <Exec>
      <Command>%SystemRoot%\System32\conhost.exe</Command>
      <Arguments>--headless "{exe}" daemon</Arguments>
    </Exec>
  </Actions>
</Task>"#
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOME: &str = "DACQ_TEST_SERVICE_HOME";

    /// Not a test: the task below runs it in place of a daemon.
    #[test]
    fn stand_in() {
        let Some(home) = env::var_os(HOME) else {
            return;
        };
        let serve = async {
            let mut listener = ipc::Listener::bind(&Paths::under(Path::new(&home)))
                .await
                .unwrap();
            // Not for ever, in case the test below dies before it stops this.
            let _ = tokio::time::timeout(Duration::from_secs(60), async {
                loop {
                    listener.accept().await.unwrap();
                }
            })
            .await;
        };
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(serve);
    }

    #[test]
    fn the_path_is_escaped() {
        let task = Task(Paths::under(Path::new(r"C:\x")));
        let xml = task.xml(Path::new(r"C:\a & b\dacq.exe")).unwrap();
        assert!(
            xml.contains(r#"--headless "C:\a &amp; b\dacq.exe" daemon<"#),
            "{xml}"
        );
    }

    #[test]
    fn a_task_starts_updates_and_leaves_nothing() {
        let dir = tempfile::Builder::new()
            .prefix("dacq test ")
            .tempdir()
            .unwrap();
        // Its name comes from the temporary home, so it is not the real service.
        let task = Task(Paths::under(dir.path()));
        struct Cleanup<'a>(&'a Task);
        impl Drop for Cleanup<'_> {
            fn drop(&mut self) {
                let _ = self.0.uninstall();
            }
        }
        let _cleanup = Cleanup(&task);
        let status = |installed, running| Status { installed, running };
        assert_eq!(task.status().unwrap(), status(false, false));
        task.uninstall().unwrap();

        let exe = dir.path().join("stand in.cmd");
        let me = env::current_exe().unwrap();
        let script = format!(
            "@set {HOME}={}\r\n@\"{}\" stand_in\r\n",
            dir.path().display(),
            me.display()
        );
        fs::write(&exe, script).unwrap();
        task.install(&exe).unwrap();
        assert_eq!(task.status().unwrap(), status(true, true));
        let first = task.daemon().unwrap();

        task.install(&exe).unwrap();
        assert_eq!(task.status().unwrap(), status(true, true));
        assert_ne!(task.daemon().unwrap(), first);

        task.uninstall().unwrap();
        assert_eq!(task.status().unwrap(), status(false, false));
        assert_eq!(task.daemon().unwrap(), None);
    }
}
