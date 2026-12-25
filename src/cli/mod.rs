//! The command line. Each command lives in its own file and returns the exit code; an error is a mistake
//! that kept dacq from running anything, and exits 125.

use std::ffi::OsString;

use crate::proto::exit;

mod agents;
mod cancel;
mod daemon;
mod doctor;
mod hub;
mod logs;
mod run;
mod service;
mod status;
mod submit;
mod token;
mod wait;

const HELP: &str = "\
dacq queues heavy commands so that several agents can share a machine.

  dacq run -- npm test

Commands:
  run      wait for room, then run a command
  submit   queue a command in the background and print its ID
  wait     wait for a submitted job and exit with its code
  logs     print a submitted job's output
  cancel   stop a job
  status   show what is running and waiting
  doctor   check that dacq works here
  agents   teach coding agents to use dacq
  service  start the daemon at login
  daemon   run this machine's queue
  hub      run the fleet's hub
  token    create or import the fleet token
  version  print the version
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
        eprintln!("dacq: {e:#}");
        exit::USAGE
    })
}

async fn dispatch(mut args: Vec<OsString>) -> anyhow::Result<i32> {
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
