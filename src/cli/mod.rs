//! The command line. Each command lives in its own file and returns the exit code; an error is a mistake
//! that kept dacq from running anything, and exits 125.

use std::{
    ffi::OsString,
    fmt::Display,
    io::{self, IsTerminal, Write},
    time::Duration,
};

use anyhow::{Context, Result};
use lexopt::prelude::*;

use crate::{
    client::Client,
    config::Paths,
    proto::{Job, State, exit},
    wire::Kind,
};

mod agents;
mod args;
mod cancel;
mod daemon;
mod dashboard;
mod doctor;
mod hub;
mod logs;
mod pause;
mod run;
mod service;
mod stats;
mod status;
mod submit;
mod token;
mod wait;

const HELP: &str = "\
dacq queues heavy commands so that several agents can share a machine.

  dacq service install           start the queue now and at login
  dacq doctor                    check that it works
  dacq agents install --dry-run  preview the rule for coding agents
  dacq run -- npm test

Commands:
  run      wait for room, then run a command
  submit   queue a command in the background and print its ID
  wait     wait for a submitted job and exit with its code
  logs     print a submitted job's output
  cancel   stop a job
  status   show what is running and waiting
  dashboard  open a read-only fleet dashboard
  stats    show what jobs waited for and where the time went
  pause    start no jobs on this machine for a while
  resume   end a pause
  doctor   check that dacq works here
  agents   teach coding agents to use dacq
  service  start the daemon, or the hub, at login
  daemon   run this machine's queue
  hub      run the fleet's hub
  token    create or import the fleet token
  version  print the version

Setup and examples: https://github.com/Danielw412/dacq
";

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Runs the command line of this process and returns the exit code.
pub fn main() -> i32 {
    // One thread: dacq waits far more than it works, and on Linux a child's death signal follows the
    // thread that started it.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let result = match runtime {
        Ok(rt) => rt.block_on(dispatch(std::env::args_os().skip(1).collect())),
        Err(e) => Err(e.into()),
    };
    result.unwrap_or_else(|e| {
        say(format_args!("{e:#}"));
        exit::USAGE
    })
}

async fn connect() -> Result<Client> {
    Ok(Client::connect(&Paths::find()?).await?)
}

/// The only argument of `wait` and `cancel`. None means that help was asked for.
fn job_id(mut p: lexopt::Parser) -> Result<Option<String>> {
    let mut id = None;
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => return Ok(None),
            Value(v) if id.is_none() => id = Some(v.string()?),
            _ => return Err(arg.unexpected().into()),
        }
    }
    id.context("which job? `dacq status` lists them").map(Some)
}

/// Tells the user something. Losing stderr is no reason to stop, so this does not panic as eprintln does.
fn say(message: impl Display) {
    let _ = writeln!(io::stderr(), "dacq: {message}");
}

/// Prints a command's result. A reader that has seen enough, such as `head`, is not a failure.
fn show(text: &str) -> io::Result<()> {
    match Copier::default().copy(Kind::Stdout, text.as_bytes()) {
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        r => r,
    }
}

/// Passes on a job's output as it is, except to a Windows console, which takes nothing but UTF-8.
#[derive(Default)]
struct Copier {
    /// The start of a character whose rest is still to come, for each stream.
    out: Vec<u8>,
    err: Vec<u8>,
}

impl Copier {
    fn copy(&mut self, kind: Kind, bytes: &[u8]) -> io::Result<()> {
        fn write(
            mut to: impl Write + IsTerminal,
            tail: &mut Vec<u8>,
            bytes: &[u8],
        ) -> io::Result<()> {
            if cfg!(windows) && to.is_terminal() {
                to.write_all(decode(tail, bytes).as_bytes())?;
            } else {
                to.write_all(bytes)?;
            }
            to.flush()
        }
        match kind {
            Kind::Stderr => write(io::stderr().lock(), &mut self.err, bytes),
            _ => write(io::stdout().lock(), &mut self.out, bytes),
        }
    }
}

/// Reads a chunk of a stream as text. What may be the start of a character stays in `tail` for the next
/// chunk.
fn decode(tail: &mut Vec<u8>, bytes: &[u8]) -> String {
    tail.extend_from_slice(bytes);
    let unfinished = |b: &[u8]| str::from_utf8(b).is_err_and(|e| e.error_len().is_none());
    let keep = match tail.utf8_chunks().last() {
        Some(c) if unfinished(c.invalid()) => c.invalid().len(),
        _ => 0,
    };
    let rest = tail.split_off(tail.len() - keep);
    let text = String::from_utf8_lossy(tail).into_owned();
    *tail = rest;
    text
}

/// The exit code for a job that ran without us. Says so if it is not the command's own.
fn conclude(job: &Job) -> i32 {
    let id = &job.id;
    match (job.state, job.outcome) {
        (State::Exited, Some(o)) => {
            if o.code == exit::TIME_LIMIT && job.spec.time_limit_ms.is_some() {
                say(format_args!("job {id} was stopped at its time limit"));
            }
            o.code
        }
        (State::Cancelled | State::Expired, _) => {
            say(format_args!("job {id} was cancelled"));
            exit::CANCELLED
        }
        _ => {
            say(format_args!("job {id} was lost, so its result is unknown"));
            exit::INFRASTRUCTURE
        }
    }
}

/// A length of time in at most two units, such as "1m12s".
fn span(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m{:02}s", s / 60, s % 60),
        3600..86400 => format!("{}h{:02}m", s / 3600, s / 60 % 60),
        _ => format!("{}d{:02}h", s / 86400, s / 3600 % 24),
    }
}

async fn dispatch(mut args: Vec<OsString>) -> Result<i32> {
    if args.is_empty() {
        print!("{HELP}");
        return Ok(0);
    }
    let name = args.remove(0);
    let args = lexopt::Parser::from_args(args);
    match name.to_str().unwrap_or_default() {
        "run" => run::main(args).await,
        "submit" => submit::main(args).await,
        "wait" => wait::main(args).await,
        "logs" => logs::main(args).await,
        "cancel" => cancel::main(args).await,
        "status" => status::main(args).await,
        "dashboard" => dashboard::main(args).await,
        "stats" => stats::main(args).await,
        "pause" => pause::main(args).await,
        "resume" => pause::resume(args).await,
        "doctor" => doctor::main(args).await,
        "agents" => agents::main(args).await,
        "service" => service::main(args).await,
        "daemon" => daemon::main(args).await,
        "hub" => hub::main(args).await,
        "token" => token::main(args).await,
        "help" | "-h" | "--help" => {
            print!("{HELP}");
            Ok(0)
        }
        "version" | "-V" | "--version" => {
            println!("dacq {VERSION}");
            Ok(0)
        }
        _ => anyhow::bail!("unknown command {name:?}; `dacq help` lists them"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{client::fake, proto::Outcome};

    #[test]
    fn spans() {
        for (secs, want) in [(0, "0s"), (72, "1m12s"), (3600, "1h00m"), (90_000, "1d01h")] {
            assert_eq!(span(Duration::from_secs(secs)), want);
        }
    }

    #[test]
    fn characters_survive_a_split_between_chunks() {
        let text = "ok \u{2713} \u{1f980} \u{e9}\n";
        for size in 1..=text.len() {
            let mut tail = Vec::new();
            let chunks = text.as_bytes().chunks(size);
            let got: String = chunks.map(|c| decode(&mut tail, c)).collect();
            assert_eq!(got, text, "{size} bytes at a time");
            assert!(tail.is_empty());
        }
        // What is broken for good is not held back.
        let mut tail = Vec::new();
        assert_eq!(decode(&mut tail, b"a\xffb\xe2\x9c"), "a\u{fffd}b");
        assert_eq!(decode(&mut tail, b"c"), "\u{fffd}c");
        assert!(tail.is_empty());
    }

    #[test]
    fn a_job_that_is_over_has_an_exit_code() {
        let ended = |state, code: Option<i32>| {
            conclude(&Job {
                state,
                outcome: code.map(|code| Outcome {
                    code,
                    ..Outcome::default()
                }),
                ..fake::job("a1", "npm test")
            })
        };
        assert_eq!(ended(State::Exited, Some(3)), 3);
        assert_eq!(ended(State::Exited, Some(124)), 124);
        assert_eq!(ended(State::Cancelled, Some(143)), 130);
        assert_eq!(ended(State::Lost, None), 76);
    }
}
