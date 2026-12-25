//! `dacq pause` and `dacq resume`: keep this machine from starting jobs for a while.

use std::{env, time::Duration};

use anyhow::{Result, bail};
use lexopt::prelude::*;
use tokio::time::sleep;

use super::{connect, say, show, span};
use crate::{
    config::parse_duration,
    proto::{ENV_JOB, Job, Pause, State, now_ms},
};

const HELP: &str = "\
Keeps this machine from starting jobs for a while, its own and those of other
machines, for example to measure something undisturbed. Jobs that already run go
on. The pause ends by itself.

  dacq pause [options] REASON    as in `dacq pause --for 1h \"video benchmark\"`
  dacq resume                    end it now

  --for 30m          how long (30m), at most 12h
  --except-lock KEY  still start jobs that have --lock KEY, such as your own
  --wait             return once nothing else runs; the time starts then

The same command again starts the time anew. Everybody else who has to wait sees
the reason.
";

const RESUME_HELP: &str = "\
Ends a pause before its time. Leave one that somebody else has asked for alone.

  dacq resume
";

/// How often to look whether other jobs still run.
const LOOK_EVERY: Duration = Duration::from_secs(1);

pub async fn main(mut p: lexopt::Parser) -> Result<i32> {
    let (mut length, mut wait) = (Duration::from_secs(30 * 60), false);
    let (mut except_lock, mut reason) = (None, None);
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                return Ok(0);
            }
            Long("for") => length = parse_duration(&p.value()?.string()?)?,
            Long("except-lock") => except_lock = Some(p.value()?.string()?),
            Long("wait") => wait = true,
            Value(v) if reason.is_none() => reason = Some(v.string()?),
            _ => return Err(arg.unexpected().into()),
        }
    }
    let Some(reason) = reason else {
        bail!("say why, as in `dacq pause --for 1h \"video benchmark\"`; others see it");
    };
    let ask = async || {
        let client = connect().await?;
        anyhow::Ok(
            client
                .pause(length, reason.clone(), except_lock.clone())
                .await?,
        )
    };
    let mut pause = ask().await?;
    let own = env::var(ENV_JOB).ok();
    let others = async || {
        let s = connect().await?.status().await?;
        let n = running(&s.jobs, except_lock.as_ref(), own.as_deref());
        anyhow::Ok((n, s.paused.is_some()))
    };
    let (mut left, _) = others().await?;
    if wait && left > 0 {
        say(format_args!("paused; waiting for {} to end", count(left)));
        while left > 0 {
            sleep(LOOK_EVERY).await;
            let (n, paused) = others().await?;
            if !paused {
                bail!("the pause was over before the other jobs were; try a longer --for");
            }
            left = n;
        }
        pause = ask().await?;
    }
    let rest = match left {
        0 => "nothing else runs".into(),
        1 => "1 job still runs; --wait waits for its end".into(),
        n => format!("{n} jobs still run; --wait waits for their end"),
    };
    show(&format!("{}; {rest}\n", describe(&pause, now_ms())))?;
    Ok(0)
}

pub async fn resume(mut p: lexopt::Parser) -> Result<i32> {
    if let Some(arg) = p.next()? {
        return match arg {
            Short('h') | Long("help") => {
                show(RESUME_HELP)?;
                Ok(0)
            }
            _ => Err(arg.unexpected().into()),
        };
    }
    show(&match connect().await?.resume().await? {
        Some(p) => format!("resumed; it was {}\n", describe(&p, now_ms())),
        None => "this machine was not paused\n".into(),
    })?;
    Ok(0)
}

/// As in "paused for 12m30s more: video benchmark".
pub fn describe(p: &Pause, now: u64) -> String {
    let left = Duration::from_millis(p.until_ms.saturating_sub(now));
    // What was asked for a moment ago still reads as that.
    let left = span(Duration::from_secs(left.as_secs_f64().round() as u64));
    let except = p.except_lock.as_ref();
    let except = except.map_or(String::new(), |k| format!(", except for the lock {k:?}"));
    format!("paused for {left} more{except}: {}", p.reason)
}

/// Running jobs that a pause is meant to keep away.
fn running(jobs: &[Job], allowed: Option<&String>, own: Option<&str>) -> usize {
    let others = jobs.iter().filter(|j| {
        j.state == State::Running
            && Some(&*j.id) != own
            && (allowed.is_none() || j.spec.lock_key.as_ref() != allowed)
    });
    others.count()
}

pub fn count(n: usize) -> String {
    match n {
        1 => "1 job".into(),
        n => format!("{n} jobs"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::fake;

    #[test]
    fn a_pause_in_words() {
        let mut p = Pause {
            until_ms: 1_000_000,
            reason: "video benchmark".into(),
            except_lock: None,
        };
        assert_eq!(
            describe(&p, 1_000_000 - 749_996),
            "paused for 12m30s more: video benchmark"
        );
        p.except_lock = Some("bench".into());
        assert_eq!(
            describe(&p, 2_000_000),
            "paused for 0s more, except for the lock \"bench\": video benchmark"
        );
    }

    #[test]
    fn only_jobs_that_should_be_away_count() {
        let locked = |id: &str, key: &str| {
            let mut j = fake::job(id, "x");
            j.spec.lock_key = Some(key.into());
            j
        };
        let mut queued = fake::job("q", "x");
        queued.state = State::Queued;
        let jobs = [fake::job("a", "x"), locked("b", "bench"), queued];
        let bench = "bench".to_owned();
        assert_eq!(running(&jobs, None, None), 2);
        assert_eq!(running(&jobs, None, Some("a")), 1);
        assert_eq!(running(&jobs, Some(&bench), None), 1);
        assert_eq!(running(&jobs, Some(&bench), Some("a")), 0);
    }
}
