//! The flags of `run` and `submit`, and the [`JobSpec`] they describe.

use std::{env, ffi::OsString, time::Duration};

use anyhow::{Context, Result, bail};
use lexopt::prelude::*;

use crate::{
    config::{Size, parse_duration},
    proto::{Class, JobLabel, JobSpec, Requirements},
};

/// Where agents put the ID of their session, for the commands they start. Gemini CLI has none.
const SESSIONS: [&str; 4] = [
    "CLAUDE_CODE_SESSION_ID",
    "CODEX_THREAD_ID",
    "OPENCODE_SESSION_ID",
    "ANTIGRAVITY_CONVERSATION_ID",
];

#[derive(Debug, Default)]
pub struct JobArgs {
    pub command: Vec<OsString>,
    label: JobLabel,
    class: Option<Class>,
    weight: Option<u32>,
    mem: Option<u64>,
    lock: Option<String>,
    pub time_limit: Option<Duration>,
    // Only `run` has these.
    pub max_wait: Option<Duration>,
    pub offload: bool,
    pub require: Requirements,
    pub pull: Vec<String>,
}

impl JobArgs {
    /// None means that help was asked for.
    pub fn parse(mut p: lexopt::Parser, run: bool) -> Result<Option<JobArgs>> {
        let mut a = JobArgs::default();
        while let Some(arg) = p.next()? {
            match arg {
                Short('h') | Long("help") => return Ok(None),
                Long("light") => a.class = Some(Class::Light),
                Long("heavy") => a.class = Some(Class::Heavy),
                Long("weight") => a.weight = Some(p.value()?.parse()?),
                Long("mem") => a.mem = Some(p.value()?.string()?.parse::<Size>()?.0),
                Long("lock") => a.lock = Some(p.value()?.string()?),
                Long("project") => {
                    a.label.project = label(&mut p, "--project", JobLabel::PROJECT_LIMIT)?;
                    if a.label.project.contains(['/', '\\']) {
                        bail!("--project takes a name, not a path");
                    }
                }
                Long("purpose") => {
                    a.label.purpose = label(&mut p, "--purpose", JobLabel::PURPOSE_LIMIT)?;
                }
                Long("time-limit") => a.time_limit = Some(duration(&mut p)?),
                Long("max-wait") if run => a.max_wait = Some(duration(&mut p)?),
                Long("offload") if run => a.offload = true,
                Long("where") if run => require(&mut a.require, &p.value()?.string()?)?,
                Long("pull") if run => a.pull.push(p.value()?.string()?),
                // The first word that is not ours starts the command; the rest is not ours to read.
                Value(program) => {
                    a.command.push(program);
                    a.command.extend(p.raw_args()?);
                }
                _ => return Err(arg.unexpected().into()),
            }
        }
        if a.command.is_empty() {
            bail!("no command given; it goes last, as in `dacq run -- npm test`");
        }
        if a.weight == Some(0) {
            bail!("--weight must be at least 1");
        }
        if a.weight.is_some() {
            if a.class == Some(Class::Light) {
                bail!("--weight is for heavy jobs; leave out --light");
            }
            a.class = Some(Class::Heavy);
        }
        if !a.offload && (a.require != Requirements::default() || !a.pull.is_empty()) {
            bail!("--where and --pull are about other machines; add --offload");
        }
        Ok(Some(a))
    }

    /// What every way to run the job needs. The environment and what is about other machines is left
    /// to the caller.
    pub fn spec(&self) -> Result<JobSpec> {
        let dir = env::current_dir().context("cannot find the current directory")?;
        Ok(JobSpec {
            label: self.label.clone(),
            argv: self
                .command
                .iter()
                .map(|a| a.to_string_lossy().into_owned())
                .collect(),
            dir: dir.to_string_lossy().into_owned(),
            class: self.class,
            weight: self.weight,
            mem: self.mem,
            lock_key: self.lock.clone(),
            session: session(|name| env::var(name).ok()),
            time_limit_ms: self.time_limit.map(|d| d.as_millis() as u64),
            ..JobSpec::default()
        })
    }

    /// Whether a [`JobSpec`] can carry the command as it is.
    pub fn is_utf8(&self) -> bool {
        self.command.iter().all(|a| a.to_str().is_some())
    }
}

fn label(p: &mut lexopt::Parser, flag: &str, limit: usize) -> Result<String> {
    let value = p.value()?.string()?;
    let text = value.trim();
    if text.is_empty() || text.chars().count() > limit || value.chars().any(char::is_control) {
        bail!("{flag} needs one line of 1 to {limit} characters");
    }
    Ok(text.into())
}

fn duration(p: &mut lexopt::Parser) -> Result<Duration> {
    parse_duration(&p.value()?.string()?)
}

fn require(r: &mut Requirements, text: &str) -> Result<()> {
    for part in text.split(',') {
        match part.split_once('=') {
            Some((_, "")) | None => bail!("--where {part:?} is not like os=linux or tool=node"),
            Some(("node", v)) => r.node = Some(v.into()),
            Some(("os", v)) => r.os = Some(v.into()),
            Some(("arch", v)) => r.arch = Some(v.into()),
            Some(("tool", v)) => r.tools.push(v.into()),
            Some((k, _)) => bail!("--where knows node, os, arch and tool, not {k:?}"),
        }
    }
    Ok(())
}

/// An agent started by another agent inherits the other's variable too, so all of them count.
fn session(var: impl Fn(&str) -> Option<String>) -> Option<String> {
    let ids: Vec<String> = SESSIONS
        .iter()
        .filter_map(|name| var(name))
        .filter(|id| !id.is_empty())
        .collect();
    (!ids.is_empty()).then(|| ids.join("+"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str, run: bool) -> Result<JobArgs> {
        let args = lexopt::Parser::from_args(line.split(' ').filter(|a| !a.is_empty()));
        JobArgs::parse(args, run).map(|a| a.expect("not help"))
    }

    #[test]
    fn every_flag_reaches_the_spec() {
        let a = parse(
            "--weight 2 --mem 2g --max-wait 90s --time-limit 20m --lock db --offload \
             --where os=linux,tool=node --where tool=cargo --pull dist/** --pull=*.xml -- npm test",
            true,
        )
        .unwrap();
        assert_eq!(a.max_wait, Some(Duration::from_secs(90)));
        let spec = a.spec().unwrap();
        assert_eq!(spec.argv, ["npm", "test"]);
        assert_eq!((spec.class, spec.weight), (Some(Class::Heavy), Some(2)));
        assert_eq!(spec.mem, Some(2 << 30));
        assert_eq!(spec.lock_key.as_deref(), Some("db"));
        assert_eq!(spec.time_limit_ms, Some(1_200_000));
        assert_eq!(a.require.os.as_deref(), Some("linux"));
        assert_eq!(a.require.tools, ["node", "cargo"]);
        assert_eq!(a.pull, ["dist/**", "*.xml"]);
    }

    #[test]
    fn public_labels_are_separate_from_the_command() {
        for run in [true, false] {
            let parser = lexopt::Parser::from_args([
                "--project",
                "web",
                "--purpose",
                "Check login retries",
                "--",
                "npm",
                "test",
                "--purpose",
                "private",
            ]);
            let spec = JobArgs::parse(parser, run)
                .unwrap()
                .unwrap()
                .spec()
                .unwrap();
            assert_eq!(spec.label.project, "web");
            assert_eq!(spec.label.purpose, "Check login retries");
            assert_eq!(spec.argv, ["npm", "test", "--purpose", "private"]);
        }
        for text in ["".into(), "a\nb".into(), "é".repeat(81)] {
            let parser = lexopt::Parser::from_args(["--purpose", &text, "npm"]);
            assert!(JobArgs::parse(parser, true).is_err());
        }
        let old: JobSpec = serde_json::from_str(r#"{"dir":"shop"}"#).unwrap();
        assert_eq!(old.label, JobLabel::default());
        assert!(serde_json::to_value(old).unwrap().get("label").is_none());
    }

    #[test]
    fn the_command_keeps_its_own_flags() {
        for (line, want) in [
            ("-- npm test -- --light", "npm test -- --light"),
            (
                "--light npm test --max-wait -h -- x",
                "npm test --max-wait -h -- x",
            ),
            ("-- -weird --flag", "-weird --flag"),
        ] {
            let a = parse(line, true).unwrap();
            assert_eq!(a.command.join(" ".as_ref()), want, "{line}");
        }
    }

    #[test]
    fn mistakes_say_what_to_do() {
        for (line, run, want) in [
            ("", true, "as in `dacq run -- npm test`"),
            ("--light", true, "no command"),
            ("--weight 0 x", true, "at least 1"),
            ("--project /home/shop x", true, "name"),
            ("--weight 2 --light x", true, "leave out --light"),
            ("--mem lots x", true, "not like 512m"),
            ("--max-wait 90 x", true, "not like 90s"),
            ("--where os=linux x", true, "add --offload"),
            ("--offload --where os x", true, "not like os=linux"),
            ("--offload --where cpu=8 x", true, "not \"cpu\""),
            ("--lihgt x", true, "--lihgt"),
            ("--offload x", false, "--offload"),
            ("--max-wait 9s x", false, "--max-wait"),
        ] {
            let e = format!("{:#}", parse(line, run).unwrap_err());
            assert!(e.contains(want), "{line}: {e}");
        }
    }

    #[test]
    fn sessions() {
        let of = |set: &'static [(&str, &str)]| {
            session(|name| {
                let found = set.iter().find(|(k, _)| *k == name);
                found.map(|(_, v)| v.to_string())
            })
        };
        assert_eq!(of(&[]), None);
        assert_eq!(of(&[("CODEX_THREAD_ID", "")]), None);
        assert_eq!(of(&[("CODEX_THREAD_ID", "t1")]).unwrap(), "t1");
        let nested = of(&[("CODEX_THREAD_ID", "t1"), ("CLAUDE_CODE_SESSION_ID", "c1")]);
        assert_eq!(nested.unwrap(), "c1+t1");
    }
}
