//! Enough to run commands on macOS. Only the command itself is killed, not what it started.

use std::{io, os::unix::process::ExitStatusExt, time::Duration};

use tokio::process::{Child, Command};

use super::{Input, Output, Spec};
use crate::proto::{Outcome, TreeRef};

pub struct Process {
    child: Child,
    pid: u32,
}

impl Process {
    pub fn start(spec: Spec) -> io::Result<Process> {
        let Some((program, args)) = spec.argv.split_first() else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "no command"));
        };
        let mut cmd = Command::new(program);
        if spec.clear_env {
            cmd.env_clear();
        }
        let child = cmd
            .args(args)
            .envs(spec.env)
            .current_dir(&spec.dir)
            .stdin(spec.stdin)
            .stdout(spec.stdout)
            .stderr(spec.stderr)
            .kill_on_drop(true)
            .spawn()?;
        let pid = child.id().unwrap_or(0);
        Ok(Process { child, pid })
    }

    pub fn tree(&self) -> TreeRef {
        TreeRef {
            pid: self.pid,
            start: 0,
        }
    }

    pub fn take_stdin(&mut self) -> Option<Input> {
        Some(Box::new(self.child.stdin.take()?))
    }

    pub fn take_stdout(&mut self) -> Option<Output> {
        Some(Box::new(self.child.stdout.take()?))
    }

    pub fn take_stderr(&mut self) -> Option<Output> {
        Some(Box::new(self.child.stderr.take()?))
    }

    pub async fn wait(&mut self) -> io::Result<Outcome> {
        let status = self.child.wait().await?;
        let code = status.code().or(status.signal().map(|s| 128 + s));
        Ok(Outcome {
            code: code.unwrap_or(1),
            ..Outcome::default()
        })
    }

    pub fn rss(&self) -> io::Result<u64> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub fn interrupt(&self) -> io::Result<()> {
        self.signal(libc::SIGINT)
    }

    pub async fn kill(&mut self) -> io::Result<()> {
        self.signal(libc::SIGTERM)?;
        if let Ok(done) = tokio::time::timeout(Duration::from_secs(10), self.child.wait()).await {
            return done.map(drop);
        }
        self.child.kill().await
    }

    fn signal(&self, sig: i32) -> io::Result<()> {
        // None once it has been reaped, after which the PID may be somebody else's.
        let Some(pid) = self.child.id() else {
            return Ok(());
        };
        // SAFETY: kill takes no pointers.
        match unsafe { libc::kill(pid as libc::pid_t, sig) } {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

/// Without a start time a reused PID cannot be told apart, so claim nothing and touch nothing.
pub fn alive(_: TreeRef) -> bool {
    false
}

pub fn tree_rss(_: TreeRef) -> io::Result<u64> {
    Err(io::ErrorKind::Unsupported.into())
}

pub async fn kill_tree(_: TreeRef) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}
