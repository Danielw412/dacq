use anyhow::{Context, Result, bail};
use lexopt::Arg;

use crate::setup::service;

const USAGE: &str = "usage: dacq service install|uninstall|status";

pub async fn main(mut args: lexopt::Parser) -> Result<i32> {
    let action = match args.next()? {
        Some(Arg::Value(v)) => v,
        Some(Arg::Short('h') | Arg::Long("help")) => {
            println!("{USAGE}");
            return Ok(0);
        }
        Some(other) => return Err(other.unexpected().into()),
        None => bail!(USAGE),
    };
    if let Some(extra) = args.next()? {
        return Err(extra.unexpected().into());
    }
    match action.to_str().unwrap_or_default() {
        "install" => {
            let exe = std::env::current_exe().context("cannot find the path of dacq")?;
            service::install(&exe)?;
            println!("The daemon runs now, and will start when you log in.");
        }
        "uninstall" => {
            service::uninstall()?;
            println!("The daemon no longer starts when you log in.");
        }
        "status" => {
            let s = service::status()?;
            println!(
                "{}, {}",
                if s.installed {
                    "installed"
                } else {
                    "not installed"
                },
                if s.running { "running" } else { "not running" },
            );
        }
        _ => bail!(USAGE),
    }
    Ok(0)
}
