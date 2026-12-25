use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::Duration,
};

use anyhow::{Context, Result, bail};

use super::{Service, Status};
use crate::config::runtime_dir;

pub fn install(service: Service, exe: &Path) -> Result<()> {
    let (unit, file) = (unit_name(service), unit_file(service)?);
    // The service manager does not read the shell's profile. Remote jobs run with the daemon's PATH, and
    // it must find the same config as the clients.
    let vars = ["PATH", "DACQ_HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"];
    let env: Vec<(&str, String)> = vars
        .into_iter()
        .filter_map(|name| Some((name, env::var(name).ok()?)))
        .collect();
    let text = unit_text(service, exe, &env)?;
    if let Some(dir) = file.parent() {
        fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    }
    fs::write(&file, text).with_context(|| format!("cannot write {}", file.display()))?;
    systemctl(&["daemon-reload"])?;
    systemctl(&["enable", unit])?;
    systemctl(&["restart", unit])?;
    // systemctl is content once the program has started. One that cannot work exits right after that.
    thread::sleep(Duration::from_millis(500));
    if !status(service)?.running {
        let name = service.name();
        bail!(
            "installed, but the {name} did not start; run `dacq {name}` to see why. \
             systemd keeps trying"
        );
    }
    Ok(())
}

pub fn uninstall(service: Service) -> Result<()> {
    let file = unit_file(service)?;
    if !file.exists() {
        return Ok(());
    }
    systemctl(&["disable", "--now", unit_name(service)])?;
    fs::remove_file(&file).with_context(|| format!("cannot remove {}", file.display()))?;
    systemctl(&["daemon-reload"])
}

pub fn status(service: Service) -> Result<Status> {
    Ok(Status {
        installed: unit_file(service)?.exists(),
        running: user_systemctl()
            .args(["--quiet", "is-active", unit_name(service)])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success()),
    })
}

fn unit_name(service: Service) -> &'static str {
    match service {
        Service::Daemon => "dacq.service",
        Service::Hub => "dacq-hub.service",
    }
}

fn unit_file(service: Service) -> Result<PathBuf> {
    let config = match env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        Some(dir) => dir.into(),
        None => Path::new(&env::var_os("HOME").context("HOME is not set")?).join(".config"),
    };
    Ok(config.join("systemd/user").join(unit_name(service)))
}

/// Clients run their commands themselves, outside this unit, so stopping it cannot touch those. With
/// KillMode=mixed the daemon gets to end its own jobs politely, and only then is the rest killed.
/// Without OOMPolicy=continue, one of its jobs running out of memory would take the daemon down. The hub
/// has no jobs, so all that makes no difference there.
///
/// Without StartLimitIntervalSec=0, systemd gives up for good after a few quick failures. But the reason
/// may pass by itself: at boot, for example, the hub can be there before Tailscale.
fn unit_text(service: Service, exe: &Path, env: &[(&str, String)]) -> Result<String> {
    let exe = exe.to_str().context("the path of dacq is not UTF-8")?;
    if exe.contains(['"', '\'', '\\']) {
        bail!("systemd cannot run {exe}: move dacq to a path without quotes and backslashes");
    }
    let exe = quote(exe)?;
    let mut vars = String::new();
    for (name, value) in env {
        vars += &format!("Environment={}\n", quote(&format!("{name}={value}"))?);
    }
    let name = service.name();
    let restart_after = match service {
        // Clients wait 5 s for a daemon that is gone, and then run their commands unqueued.
        Service::Daemon => 2,
        // Without Tailscale this goes on for long, and every try writes to the journal.
        Service::Hub => 10,
    };
    Ok(format!(
        "\
# Written by `dacq service install`, which will overwrite changes.
[Unit]
Description=dacq {name}
StartLimitIntervalSec=0

[Service]
ExecStart={exe} {name}
{vars}Restart=on-failure
RestartSec={restart_after}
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

/// Without this variable systemctl does not find the user's service manager, and agents may run us in an
/// environment that lacks it.
fn user_systemctl() -> Command {
    let mut cmd = Command::new("systemctl");
    cmd.arg("--user");
    if let Some(dir) = runtime_dir(env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from)) {
        cmd.env("XDG_RUNTIME_DIR", dir);
    }
    cmd
}

fn systemctl(args: &[&str]) -> Result<()> {
    let out = user_systemctl().args(args).stdin(Stdio::null()).output();
    let out = match out {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            bail!("this machine has no systemd; run `dacq daemon` or `dacq hub` yourself")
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
        for (service, start) in [
            (Service::Daemon, r#"ExecStart="/opt/my 50%%/dacq" daemon"#),
            (Service::Hub, r#"ExecStart="/opt/my 50%%/dacq" hub"#),
        ] {
            let text = unit_text(service, Path::new("/opt/my 50%/dacq"), &env).unwrap();
            for line in [
                start,
                r#"Environment="PATH=/a \"b\"/bin:/50%%/bin""#,
                "Restart=on-failure",
                "StartLimitIntervalSec=0",
                "KillMode=mixed",
                "OOMPolicy=continue",
                "WantedBy=default.target",
            ] {
                assert!(text.lines().any(|l| l == line), "{line} is not in\n{text}");
            }
        }
        for exe in ["/a\nExecStartPre=/evil", "/it's/dacq"] {
            assert!(unit_text(Service::Daemon, Path::new(exe), &[]).is_err());
        }
    }

    /// systemd itself reads the unit, without installing it.
    #[test]
    fn systemd_accepts_the_unit() {
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("my 50% dacq");
        fs::copy("/bin/true", &exe).unwrap();
        let env = [("PATH", "/a \"b\"/bin:/50%/bin".to_string())];
        for service in [Service::Daemon, Service::Hub] {
            let file = dir.path().join(unit_name(service));
            fs::write(&file, unit_text(service, &exe, &env).unwrap()).unwrap();
            let out = Command::new("systemd-analyze")
                .args(["verify", "--user", "--man=no"])
                .arg(&file)
                .output();
            let Ok(out) = out else {
                return; // no systemd here
            };
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(!said.contains(unit_name(service)), "{said}");
        }
    }
}
