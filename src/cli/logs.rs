//! `dacq logs`: prints what a submitted job wrote.

use std::io::ErrorKind;

use anyhow::{Context, Result};
use lexopt::prelude::*;

use super::{Copier, connect, show};

const HELP: &str = "\
Prints a submitted job's output. Output of `dacq run` goes to its own terminal
and is not kept.

  dacq logs [--follow] [--tail N] ID

  -f, --follow   go on until the job is over
  -n, --tail N   only the last N lines
";

pub async fn main(mut p: lexopt::Parser) -> Result<i32> {
    let (mut id, mut follow, mut tail) = (None, false, None);
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                return Ok(0);
            }
            Short('f') | Long("follow") => follow = true,
            Short('n') | Long("tail") => tail = Some(p.value()?.parse()?),
            Value(v) if id.is_none() => id = Some(v.string()?),
            _ => return Err(arg.unexpected().into()),
        }
    }
    let id = id.context("which job? `dacq status` lists them")?;
    let mut logs = connect().await?.logs(id, follow, tail).await?;
    let mut output = Copier::default();
    while let Some((kind, bytes)) = logs.next().await? {
        match output.copy(kind, &bytes) {
            Err(e) if e.kind() == ErrorKind::BrokenPipe => break,
            r => r?,
        }
    }
    Ok(0)
}
