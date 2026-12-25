use anyhow::{Context, Result, bail};
use lexopt::prelude::*;

use super::show;
use crate::setup::service::{self, Service, Status};

const HELP: &str = "\
Starts dacq at login.

  dacq service install|uninstall|status        this machine's daemon
  dacq service install|uninstall|status hub    the fleet's hub, on Linux only

`dacq service status` shows the hub too where it is installed.
On Linux, `loginctl enable-linger` starts both at boot, before anybody logs in.
";

const USAGE: &str = "usage: dacq service install|uninstall|status [hub]";

pub async fn main(mut args: lexopt::Parser) -> Result<i32> {
    let action = match args.next()? {
        Some(Value(v)) => v,
        Some(Short('h') | Long("help")) => {
            show(HELP)?;
            return Ok(0);
        }
        Some(other) => return Err(other.unexpected().into()),
        None => bail!(USAGE),
    };
    let which = match args.next()? {
        None => Service::Daemon,
        Some(Value(v)) if v == "hub" => Service::Hub,
        Some(other) => return Err(other.unexpected()).context(USAGE),
    };
    if let Some(extra) = args.next()? {
        return Err(extra.unexpected().into());
    }
    let name = which.name();
    match action.to_str().unwrap_or_default() {
        "install" => {
            let exe = std::env::current_exe().context("cannot find the path of dacq")?;
            service::install(which, &exe)?;
            show(&format!(
                "The {name} runs now, and will start when you log in.\n"
            ))?;
        }
        "uninstall" => {
            service::uninstall(which)?;
            show(&format!("The {name} no longer starts when you log in.\n"))?;
        }
        "status" => {
            let mut text = describe(service::status(which)?);
            if which == Service::Daemon
                && let Ok(hub) = service::status(Service::Hub)
                && hub.installed
            {
                text = format!("daemon: {text}hub: {}", describe(hub));
            }
            show(&text)?;
        }
        _ => bail!(USAGE),
    }
    Ok(0)
}

fn describe(s: Status) -> String {
    let installed = if s.installed {
        "installed"
    } else {
        "not installed"
    };
    let running = if s.running { "running" } else { "not running" };
    format!("{installed}, {running}\n")
}
