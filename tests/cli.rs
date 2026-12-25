//! The built program, from the outside. Each test has a DACQ_HOME of its own, so none meets the real
//! daemon, settings or instruction files.

use std::{
    fs,
    process::{Command, Output},
};

struct Home(tempfile::TempDir);

impl Home {
    fn new() -> Home {
        Home(tempfile::tempdir().unwrap())
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_dacq"));
        c.args(args)
            .env("DACQ_HOME", self.0.path())
            // The tests may themselves run under dacq.
            .env_remove("DACQ_JOB");
        c
    }

    fn dacq(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }
}

fn out(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn err(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn help_and_mistakes() {
    let home = Home::new();
    let help = home.dacq(&[]);
    assert!(help.status.success());
    assert!(out(&help).contains("dacq run -- npm test"));

    for command in [
        "run", "submit", "wait", "logs", "cancel", "status", "doctor", "agents",
    ] {
        let help = home.dacq(&[command, "--help"]);
        assert!(help.status.success(), "{command}");
        assert!(out(&help).contains(&format!("dacq {command}")), "{command}");
        assert!(help.stderr.is_empty(), "{command}");
        for l in out(&help).lines() {
            assert!(l.len() <= 80, "{command}: {l}");
        }

        let typo = home.dacq(&[command, "--hlep"]);
        assert_eq!(typo.status.code(), Some(125), "{command}");
        assert!(err(&typo).starts_with("dacq: "), "{command}");
    }

    let typo = home.dacq(&["rnu"]);
    assert_eq!(typo.status.code(), Some(125));
    assert!(typo.stdout.is_empty());
    assert!(err(&typo).contains("unknown command \"rnu\""));
}

#[test]
fn without_a_daemon_the_message_says_how_to_start_it() {
    let home = Home::new();
    for args in [
        &["status"][..],
        &["status", "--json"],
        &["wait", "a1"],
        &["logs", "a1"],
        &["cancel", "a1"],
        &["submit", "--", "true"],
    ] {
        let o = home.dacq(args);
        assert_eq!(o.status.code(), Some(125), "{args:?}");
        assert!(o.stdout.is_empty(), "{args:?}");
        assert!(err(&o).contains("dacq service install"), "{args:?}");
    }
    let doctor = home.dacq(&["doctor"]);
    assert_eq!(doctor.status.code(), Some(1));
    assert!(out(&doctor).contains("PROBLEM  daemon   not running"));
}

#[test]
fn agents_get_the_rule_under_dacq_home() {
    let home = Home::new();
    let claude = home.0.path().join(".claude");
    fs::create_dir(&claude).unwrap();
    let file = claude.join("CLAUDE.md");
    fs::write(&file, "Be kind.\r\n").unwrap();

    let dry = home.dacq(&["agents", "install", "--dry-run"]);
    assert!(dry.status.success());
    assert!(out(&dry).contains("+     dacq run -- npm test"));
    assert_eq!(fs::read(&file).unwrap(), b"Be kind.\r\n");

    assert!(out(&home.dacq(&["agents", "install"])).contains("added"));
    assert!(out(&home.dacq(&["agents", "status"])).contains("has the rule"));
    assert!(out(&home.dacq(&["agents", "install"])).contains("nothing to do"));
    assert!(out(&home.dacq(&["agents", "uninstall"])).contains("removed"));
    assert_eq!(fs::read(&file).unwrap(), b"Be kind.\r\n");

    fs::write(&file, "<!-- dacq:start -->").unwrap();
    let broken = home.dacq(&["agents", "install"]);
    assert_eq!(broken.status.code(), Some(1));
    assert!(out(&broken).contains("one pair"));
}
