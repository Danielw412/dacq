use std::io;

use super::{Input, Output, Spec};
use crate::proto::{Outcome, TreeRef};

pub struct Process;

impl Process {
    pub fn start(_: Spec) -> io::Result<Process> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub fn tree(&self) -> TreeRef {
        TreeRef { pid: 0, start: 0 }
    }
    pub fn take_stdin(&mut self) -> Option<Input> {
        None
    }
    pub fn take_stdout(&mut self) -> Option<Output> {
        None
    }
    pub fn take_stderr(&mut self) -> Option<Output> {
        None
    }
    pub async fn wait(&mut self) -> io::Result<Outcome> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub fn rss(&self) -> io::Result<u64> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub fn interrupt(&self) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub async fn kill(&mut self) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

pub fn alive(_: TreeRef) -> bool {
    false
}

pub fn tree_rss(_: TreeRef) -> io::Result<u64> {
    Err(io::ErrorKind::Unsupported.into())
}

pub async fn kill_tree(_: TreeRef) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}
