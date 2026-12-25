use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use anyhow::{Context, Result, bail};

use super::Status;

const UNIT: &str = "dacq.service";

pub fn install(exe: &Path) -> Result<()> {
    let file = unit_file()?;
    // The service manager does not read the shell's profile. Remote jobs run with the daemon's PATH, and
    // it must find the same config as the clients.
    let vars = ["PATH", "DACQ_HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"];
    let env: Vec<(&str, String)> = vars
        .into_iter()
        .filter_map(|name| Some((name, env::var(name).ok()?)))
        .collect();
    let text = unit(exe, &env)?;
    if let Some(dir) = file.parent() {
        fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    }
    fs::write(&file, text).with_context(|| format!("cannot write {}", file.display()))?;
    systemctl(&["daemon-reload"])?;
    systemctl(&["enable", UNIT])?;
    systemctl(&["restart", UNIT])
}

pub fn uninstall() -> Result<()> {
    let file = unit_file()?;
    if !file.exists() {
        return Ok(());
    }
    systemctl(&["disable", "--now", UNIT])?;
    fs::remove_file(&file).with_context(|| format!("cannot remove {}", file.display()))?;
    systemctl(&["daemon-reload"])
}

pub fn status() -> Result<Status> {
    Ok(Status {
        installed: unit_file()?.exists(),
        running: Command::new("systemctl")
            .args(["--user", "--quiet", "is-active", UNIT])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success()),
    })
}

fn unit_file() -> Result<PathBuf> {
    let config = match env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        Some(dir) => dir.into(),
        None => Path::new(&env::var_os("HOME").context("HOME is not set")?).join(".config"),
    };
    Ok(config.join("systemd/user").join(UNIT))
}

/// Clients run their commands themselves, outside this unit, so stopping it cannot touch those. With
/// KillMode=mixed the daemon gets to end its own jobs politely, and only then is the rest killed.
/// Without OOMPolicy=continue, one of its jobs running out of memory would take the daemon down.
fn unit(exe: &Path, env: &[(&str, String)]) -> Result<String> {
    let exe = exe.to_str().context("the path of dacq is not UTF-8")?;
    if exe.contains(['"', '\'', '\\']) {
        bail!("systemd cannot run {exe}: move dacq to a path without quotes and backslashes");
    }
    let exe = quote(exe)?;
    let mut vars = String::new();
    for (name, value) in env {
        vars += &format!("Environment={}\n", quote(&format!("{name}={value}"))?);
    }
    Ok(format!(
        "\
# Written by `dacq service install`, which will overwrite changes.
[Unit]
Description=dacq job queue

[Service]
ExecStart={exe} daemon
{vars}Restart=on-failure
RestartSec=2
KillMode=mixed
TimeoutStopSec=20
OOMPolicy=continue

[Install]
WantedBy=default.target
"
    ))
}

/// One word of a unit file. A percent sign would start a specifier.
fn quote(word: &str) -> Result<String> {
    if word.chars().any(char::is_control) {
        bail!("{word:?} contains a control character");
    }
    let word = word.replace('\\', "\\\\").replace('"', "\\\"");
    Ok(format!("\"{}\"", word.replace('%', "%%")))
}

fn systemctl(args: &[&str]) -> Result<()> {
    let out = Command::new("systemctl")
        .arg("--user")
        .args(args)
        .stdin(Stdio::null())
        .output();
    let out = match out {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            bail!("this machine has no systemd; run `dacq daemon` yourself")
        }
        out => out.context("cannot run systemctl")?,
    };
    if !out.status.success() {
        let why = String::from_utf8_lossy(&out.stderr);
        bail!("systemctl --user {} failed: {}", args.join(" "), why.trim());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_the_unit_says() {
        let env = [("PATH", "/a \"b\"/bin:/50%/bin".to_string())];
        let text = unit(Path::new("/opt/my 50%/dacq"), &env).unwrap();
        for line in [
            r#"ExecStart="/opt/my 50%%/dacq" daemon"#,
            r#"Environment="PATH=/a \"b\"/bin:/50%%/bin""#,
            "KillMode=mixed",
            "OOMPolicy=continue",
            "WantedBy=default.target",
        ] {
            assert!(text.lines().any(|l| l == line), "{line} is not in\n{text}");
        }
        assert!(unit(Path::new("/a\nExecStartPre=/evil"), &[]).is_err());
        assert!(unit(Path::new("/it's/dacq"), &[]).is_err());
    }

    /// systemd itself reads the unit, without installing it.
    #[test]
    fn systemd_accepts_the_unit() {
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("my 50% dacq");
        fs::copy("/bin/true", &exe).unwrap();
        let file = dir.path().join(UNIT);
        let env = [("PATH", "/a \"b\"/bin:/50%/bin".to_string())];
        fs::write(&file, unit(&exe, &env).unwrap()).unwrap();
        let out = Command::new("systemd-analyze")
            .args(["verify", "--user", "--man=no"])
            .arg(&file)
            .output();
        let Ok(out) = out else {
            return; // no systemd here
        };
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!said.contains(UNIT), "{said}");
    }
}
