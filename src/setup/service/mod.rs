//! Starts `dacq daemon` at login, without admin rights.

use std::path::Path;

use anyhow::Result;

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(windows, path = "windows.rs")]
#[cfg_attr(not(any(target_os = "linux", windows)), path = "other.rs")]
mod os;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub installed: bool,
    pub running: bool,
}

/// Installs and starts it. Installing again updates the path.
pub fn install(exe: &Path) -> Result<()> {
    os::install(exe)
}

/// Stops and removes it. Not installed is not an error.
pub fn uninstall() -> Result<()> {
    os::uninstall()
}

pub fn status() -> Result<Status> {
    os::status()
}
