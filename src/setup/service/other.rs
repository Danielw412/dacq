use std::path::Path;

use anyhow::{Result, bail};

use super::{Service, Status};

pub fn install(_: Service, _: &Path) -> Result<()> {
    bail!("starting at login is not supported here yet; run `dacq daemon` yourself")
}

pub fn uninstall(_: Service) -> Result<()> {
    Ok(())
}

pub fn status(_: Service) -> Result<Status> {
    Ok(Status {
        installed: false,
        running: false,
    })
}
