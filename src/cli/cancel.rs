//! `dacq cancel`: stops a job, waiting or running.

use anyhow::Result;

use super::{connect, job_id, show};
use crate::proto::State;

const HELP: &str = "\
Stops a job, waiting or running, with everything it started.

  dacq cancel ID
";

pub async fn main(args: lexopt::Parser) -> Result<i32> {
    let Some(id) = job_id(args)? else {
        show(HELP)?;
        return Ok(0);
    };
    let job = connect().await?.cancel(id).await?;
    let what = match job.state {
        State::Cancelled => "cancelled",
        s if s.is_final() => "was already over",
        _ => "is being stopped",
    };
    show(&format!("{} {what}\n", job.id))?;
    Ok(0)
}
