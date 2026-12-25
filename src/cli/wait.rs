//! `dacq wait`: stands in for a submitted job until it is over.

use anyhow::Result;

use super::{conclude, connect, job_id, say, show};
use crate::{client::Error, proto::exit};

const HELP: &str = "\
Waits until a job is over and exits with its exit code: 76 if its result is
unknown, 130 if it was cancelled. Stopping the wait does not stop the job, so it
is safe to wait again.

  dacq wait ID
";

pub async fn main(args: lexopt::Parser) -> Result<i32> {
    let Some(id) = job_id(args)? else {
        show(HELP)?;
        return Ok(0);
    };
    match connect().await?.wait(id).await {
        Ok(job) => Ok(conclude(&job)),
        Err(e @ Error::Lost(_)) => {
            say(e);
            Ok(exit::INFRASTRUCTURE)
        }
        Err(e) => Err(e.into()),
    }
}
