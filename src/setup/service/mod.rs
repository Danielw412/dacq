//! Starts dacq at login, without admin rights.

use std::path::Path;

use anyhow::{Result, bail};

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(windows, path = "windows.rs")]
#[cfg_attr(not(any(target_os = "linux", windows)), path = "other.rs")]
mod os;

/// The parts of dacq that run all the time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    Daemon,
    Hub,
}

impl Service {
    /// For people, and as in `dacq daemon`.
    pub fn name(self) -> &'static str {
        match self {
            Service::Daemon => "daemon",
            Service::Hub => "hub",
        }
    }

    fn check(self) -> Result<()> {
        if self == Service::Hub && !cfg!(target_os = "linux") {
            bail!("the hub runs on Linux for now; choose a Linux machine that is always on");
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub installed: bool,
    pub running: bool,
}

/// Installs and starts it. Installing again updates the path.
pub fn install(service: Service, exe: &Path) -> Result<()> {
    service.check()?;
    os::install(service, exe)
}

/// Stops and removes it. Not installed is not an error.
pub fn uninstall(service: Service) -> Result<()> {
    service.check()?;
    os::uninstall(service)
}

pub fn status(service: Service) -> Result<Status> {
    service.check()?;
    os::status(service)
}
