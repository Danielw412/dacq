//! `dacq agents`: teaches coding agents to use dacq.

use std::{fmt::Write, path::Path};

use anyhow::{Context, Result, bail};
use lexopt::prelude::*;

use super::show;
use crate::{
    config::{Config, Paths},
    setup::agents::{self, Edit, State},
};

type Plan = fn(&Path, bool) -> Result<Option<Edit>>;

const HELP: &str = "\
Adds a short rule about dacq to the global instructions of the coding agents
found here: Claude Code, Codex, Gemini CLI and Antigravity, and OpenCode. The
rest of each file stays as it is.

  dacq agents install [--dry-run]     add the rule, or bring it up to date
  dacq agents uninstall [--dry-run]   remove it
  dacq agents status                  show where it is

  --dry-run   show the change without making it

With `offload = true` under [agents] in config.toml, the rule also says when to
use --offload.
";

pub async fn main(mut p: lexopt::Parser) -> Result<i32> {
    let (mut action, mut dry_run) = (None, false);
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                return Ok(0);
            }
            Long("dry-run") => dry_run = true,
            Value(v) if action.is_none() => action = Some(v.string()?),
            _ => return Err(arg.unexpected().into()),
        }
    }
    let change: Option<(Plan, &str)> = match action.as_deref() {
        Some("install") => Some((agents::install, "added")),
        Some("uninstall") => Some((|file, _| agents::uninstall(file), "removed")),
        Some("status") => None,
        _ => bail!("say what to do: `dacq agents install`, `uninstall` or `status`"),
    };
    let paths = Paths::find()?;
    // Removing the rule must work whatever the settings are.
    let offload = action.as_deref() != Some("uninstall") && Config::load(&paths)?.agents.offload;
    // With DACQ_HOME, the agents' files are looked for under it too, so that tests stay off real ones.
    let home = match paths.home {
        Some(h) => h,
        None => std::env::home_dir().context("cannot find the home directory")?,
    };

    let mut out = String::new();
    let mut failed = false;
    for agent in agents::agents(&home) {
        let Some(file) = &agent.file else {
            let _ = writeln!(out, "{:20} not found", agent.name);
            continue;
        };
        let result = match change {
            None => agents::state(file, offload).map(|s| match s {
                State::Absent => "no rule; `dacq agents install` adds it".into(),
                State::Outdated => "old rule; `dacq agents install` updates it".into(),
                State::Current => "has the rule".into(),
            }),
            Some((plan, done)) => plan(file, offload).and_then(|edit| match edit {
                None => Ok("nothing to do".into()),
                Some(edit) if dry_run => Ok(format!("would change\n{}", edit.diff().trim_end())),
                Some(edit) => edit.apply().map(|()| done.into()),
            }),
        };
        let text = result.unwrap_or_else(|e| {
            failed = true;
            format!("failed: {e:#}")
        });
        let _ = writeln!(out, "{:20} {}: {text}", agent.name, file.display());
    }
    show(&out)?;
    Ok(i32::from(failed))
}
