//! `dacq service`: what starts at login.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use lexopt::prelude::*;
use tokio::time::timeout;

use super::{pause::count, show, status::list};
use crate::{
    client::{self, Client, Error},
    config::Paths,
    proto::{Job, now_ms},
    setup::service::{self, Service, Status},
};

const HELP: &str = "\
Starts dacq at login.

  dacq service install|uninstall|status        this machine's daemon
  dacq service install|uninstall|status hub    the fleet's hub, on Linux only

  --force  install or uninstall even if that cancels jobs

Both stop a daemon that runs. Submitted jobs, jobs from other machines and jobs
sent to them would end with it. If there are any, dacq lists them and changes
nothing. Jobs that `dacq run` runs or keeps in line on this machine go on.

`dacq service status` shows the hub too where it is installed.
On Linux, `loginctl enable-linger` starts both at boot, before anybody logs in.
";

const USAGE: &str = "usage: dacq service install|uninstall|status [hub] [--force]";

/// How long the daemon may take to answer.
const ANSWER: Duration = Duration::from_secs(10);

pub async fn main(mut args: lexopt::Parser) -> Result<i32> {
    let (mut words, mut force) = (Vec::new(), false);
    while let Some(arg) = args.next()? {
        match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                return Ok(0);
            }
            Long("force") => force = true,
            Value(v) => words.push(v.string()?),
            _ => return Err(arg.unexpected().into()),
        }
    }
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let (action, which) = match words[..] {
        [action] => (action, Service::Daemon),
        [action, "hub"] => (action, Service::Hub),
        _ => bail!(USAGE),
    };
    let name = which.name();
    match action {
        "install" => {
            let exe = std::env::current_exe().context("cannot find the path of dacq")?;
            if !force {
                spare_jobs(which).await?;
            }
            service::install(which, &exe)?;
            show(&format!(
                "The {name} runs now, and will start when you log in.\n"
            ))?;
        }
        "uninstall" => {
            if !force {
                spare_jobs(which).await?;
            }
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

/// Fails if stopping the service would cancel jobs, or if nobody can tell.
async fn spare_jobs(which: Service) -> Result<()> {
    // Jobs outlive the hub. And a daemon that somebody started by hand is not stopped.
    if which == Service::Hub || !service::status(which)?.installed {
        return Ok(());
    }
    let paths = Paths::find()?;
    let (jobs, sure) = tied(async || Client::connect(&paths).await).await?;
    match refusal(&jobs, sure, now_ms()) {
        Some(why) => bail!(why),
        None => Ok(()),
    }
}

/// The jobs that end with the daemon, and whether it is sure of that.
async fn tied(dial: impl AsyncFn() -> client::Result<Client>) -> Result<(Vec<Job>, bool)> {
    let ask = async {
        let client = match dial().await {
            Err(Error::NotRunning) => return Ok((Vec::new(), true)),
            c => c?,
        };
        match client.tied().await {
            // It is older than this question, so any of its jobs may be one.
            Err(Error::Refused(_)) => Ok((dial().await?.status().await?.jobs, false)),
            jobs => anyhow::Ok((jobs?, true)),
        }
    };
    let answer = timeout(ANSWER, ask).await;
    answer
        .context("it does not answer")
        .flatten()
        .context("cannot ask the daemon whether this would cancel jobs; --force goes on anyway")
}

fn refusal(jobs: &[Job], sure: bool, now: u64) -> Option<String> {
    if jobs.is_empty() {
        return None;
    }
    let would = if sure { "would" } else { "could" };
    Some(format!(
        "nothing was changed, because this stops the daemon, which {would} cancel {}:\n\n{}\n\
         Try again later. --force cancels jobs, so use it only if all of these are yours.",
        count(jobs.len()),
        list(jobs, now)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{client::fake, proto::Request};

    #[tokio::test(start_paused = true)]
    async fn what_would_end_with_the_daemon() {
        let ask = async |clients| tied(fake::dialer(clients)).await;
        assert_eq!(ask(vec![]).await.unwrap(), (vec![], true), "no daemon");

        let jobs = || vec![fake::job("k3f9", "npm test")];
        let (client, daemon) = fake::serve(async move |mut d| {
            assert_eq!(d.request().await, Request::Tied);
            d.ok(jobs()).await;
        });
        assert_eq!(ask(vec![client]).await.unwrap(), (jobs(), true));
        daemon.await.unwrap();

        let (old, first) = fake::serve(async |mut d| {
            d.request().await;
            d.refuse("the daemon, dacq 0.1.0, does not understand this")
                .await;
        });
        let (again, second) = fake::serve(async move |mut d| {
            assert_eq!(d.request().await, Request::Status);
            d.ok(fake::node("laptop", jobs())).await;
        });
        assert_eq!(ask(vec![old, again]).await.unwrap(), (jobs(), false));
        first.await.unwrap();
        second.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_daemon_that_does_not_answer_is_not_stopped() {
        let (silent, _held) = fake::pair();
        let (broken, _task) = fake::serve(async |mut d| drop(d.request().await));
        for (client, why) in [
            (silent, "it does not answer"),
            (broken, "closed the connection"),
        ] {
            let e = tied(fake::dialer(vec![client])).await.unwrap_err();
            let e = format!("{e:#}");
            assert!(e.contains(why) && e.contains("--force"), "{e}");
        }
    }

    #[test]
    fn a_refusal_lists_the_jobs() {
        assert_eq!(refusal(&[], true, 0), None);
        let sent = Job {
            node: Some("linuxbox".into()),
            budget: 0,
            ..fake::job("k3f9", "npm test")
        };
        let jobs = [sent, fake::job("k3fa", "cargo bench")];
        let want = "\
nothing was changed, because this stops the daemon, which would cancel 2 jobs:

ID    STATE    TIME  CLASS  MEM   PROJECT  COMMAND
k3f9  running  5s    heavy  -     shop     npm test
      on linuxbox
k3fa  running  5s    heavy  1 GB  shop     cargo bench

Try again later. --force cancels jobs, so use it only if all of these are yours.";
        assert_eq!(refusal(&jobs, true, 5000).unwrap(), want);
        let one = refusal(&jobs[..1], false, 5000).unwrap();
        assert!(one.contains("could cancel 1 job:"), "{one}");
    }
}
