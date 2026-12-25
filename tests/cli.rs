//! The built program, from the outside.

use std::process::{Command, Output};

fn dacq(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_dacq"))
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn help_and_mistakes() {
    let help = dacq(&[]);
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("dacq run -- npm test"));

    let typo = dacq(&["rnu"]);
    assert_eq!(typo.status.code(), Some(125));
    assert!(typo.stdout.is_empty());
    assert!(String::from_utf8_lossy(&typo.stderr).contains("unknown command \"rnu\""));
}
