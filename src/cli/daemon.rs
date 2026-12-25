//! `dacq daemon`: runs this machine's queue until it is told to stop.

use std::{future::pending, io};

use lexopt::prelude::*;
use tokio::select;

use super::{say, show};
use crate::{
    config::{Config, Paths},
    daemon::Daemon,
    hub,
};

const HELP: &str = "\
Runs this machine's queue until it is told to stop.

  dacq daemon

`dacq service install` starts it at every login.
";

pub async fn main(mut args: lexopt::Parser) -> anyhow::Result<i32> {
    match args.next()? {
        None => {}
        Some(Short('h') | Long("help")) => {
            show(HELP)?;
            return Ok(0);
        }
        Some(arg) => return Err(arg.unexpected().into()),
    }
    let paths = Paths::find()?;
    let config = Config::load(&paths)?;
    let stop = stop_signal()?;
    let daemon = Daemon::new(config.clone(), paths.clone())?;
    let fleet = async {
        // Not before: a second daemon must not get this far, and the local queue does not wait for it.
        daemon.ready().await;
        if config.fleet.hub.is_some() {
            match hub::join(&config, &paths, daemon.clone()).await {
                Ok(router) => daemon.set_router(router),
                Err(e) => say(format_args!(
                    "cannot join the fleet, so jobs run here only: {e:#}"
                )),
            }
        }
        pending().await
    };
    select! {
        ended = daemon.run(stop) => ended?,
        () = fleet => {}
    }
    Ok(0)
}

/// Resolves when somebody wants the daemon to stop. Listens from the call on.
#[cfg(unix)]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let mut hangup = signal(SignalKind::hangup())?;
    Ok(async move {
        select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
            _ = hangup.recv() => {}
        }
    })
}

#[cfg(windows)]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_logoff, ctrl_shutdown};
    let (mut c, mut brk, mut close) = (ctrl_c()?, ctrl_break()?, ctrl_close()?);
    let (mut logoff, mut shutdown) = (ctrl_logoff()?, ctrl_shutdown()?);
    Ok(async move {
        select! {
            _ = c.recv() => {}
            _ = brk.recv() => {}
            _ = close.recv() => {}
            _ = logoff.recv() => {}
            _ = shutdown.recv() => {}
        }
    })
}
