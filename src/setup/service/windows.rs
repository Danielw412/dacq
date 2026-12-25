use std::path::Path;

use anyhow::{Result, bail};

use super::Status;

pub fn install(_: &Path) -> Result<()> {
    bail!("starting at login is not supported here yet; run `dacq daemon` yourself")
}

pub fn uninstall() -> Result<()> {
    Ok(())
}

pub fn status() -> Result<Status> {
    Ok(Status {
        installed: false,
        running: false,
    })
}
