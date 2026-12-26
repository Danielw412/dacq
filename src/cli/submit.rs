//! `dacq submit`: leaves a job with the daemon.

use std::env;

use anyhow::{Result, bail};

use super::{args::JobArgs, connect, show};
use crate::proto::{ENV_JOB, JobSpec};

const HELP: &str = "\
Queues a command in the background and prints its job ID. It runs in this
directory, with this environment and without input. `dacq wait ID` gives its
exit code, `dacq logs ID` its output.

  dacq submit [--light|--heavy] [--weight N] [--mem 2g] [--time-limit 20m]
              [--lock KEY] [--project NAME] [--purpose TEXT] -- command args...

`dacq run --help` explains the options.
";

pub async fn main(args: lexopt::Parser) -> Result<i32> {
    let Some(args) = JobArgs::parse(args, false)? else {
        show(HELP)?;
        return Ok(0);
    };
    if !args.is_utf8() {
        bail!("submit needs arguments in UTF-8; `dacq run` takes any");
    }
    let env = env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        // The daemon gives the job its own.
        .filter(|(k, _)| k != ENV_JOB)
        .collect();
    let spec = JobSpec {
        env,
        ..args.spec()?
    };
    let job = connect().await?.submit(spec).await?;
    show(&format!("{}\n", job.id))?;
    Ok(0)
}
