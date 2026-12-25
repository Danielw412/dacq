//! `dacq doctor`: finds out why dacq does not work here, and what to do about it.

use std::{fs, time::Duration};

use anyhow::Result;

use super::{VERSION, say, show};
use crate::{
    client::{self, Client, Error},
    config::{Config, Paths, Size},
    metrics::Sampler,
    proto::Metrics,
    setup::service::{self, Service},
};

const HELP: &str = "\
Checks the settings, the daemon, its service and the fleet, and says how to fix
what is wrong. Exits 1 if anything is.

  dacq doctor
";

/// What was looked at, and how it is.
struct Check(&'static str, Finding);

enum Finding {
    Fine(String),
    Problem { what: String, fix: String },
}

use Finding::Fine;

fn problem(what: impl Into<String>, fix: impl Into<String>) -> Finding {
    Finding::Problem {
        what: what.into(),
        fix: fix.into(),
    }
}

pub async fn main(mut p: lexopt::Parser) -> Result<i32> {
    use lexopt::prelude::*;
    if let Some(arg) = p.next()? {
        return match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                Ok(0)
            }
            _ => Err(arg.unexpected().into()),
        };
    }
    let paths = Paths::find()?;
    let config = Config::load(&paths);
    let dial = async || Client::connect(&paths).await;

    let mut sampler = Sampler::default();
    sampler.sample();
    // CPU use is a difference between two readings.
    // Well above the shortest time that the CPU can be judged by, a fifth of a second.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let metrics = sampler.sample();

    let mut checks = vec![
        Check("config", config_file(&paths, &config)),
        Check("daemon", daemon(&dial).await),
        Check("service", login_service(service::status(Service::Daemon))),
    ];
    let config = config.unwrap_or_default();
    checks.push(Check("metrics", readings(&metrics, config.queue.temp_max)));
    match &config.fleet.hub {
        None => checks.push(Check(
            "fleet",
            Fine("none; this machine works alone".into()),
        )),
        Some(hub) => {
            checks.push(Check("token", token(&paths)));
            checks.extend(fleet(&dial, hub).await.map(|f| Check("hub", f)));
        }
    }
    let (text, problems) = report(&checks);
    show(&text)?;
    if problems > 0 {
        say(format_args!("{problems} to fix"));
        return Ok(1);
    }
    Ok(0)
}

fn report(checks: &[Check]) -> (String, usize) {
    let mut text = String::new();
    let mut problems = 0;
    for Check(name, finding) in checks {
        match finding {
            Fine(what) => text += &format!("ok       {name:8} {what}\n"),
            Finding::Problem { what, fix } => {
                problems += 1;
                text += &format!("PROBLEM  {name:8} {what}\n{:18}fix: {fix}\n", "");
            }
        }
    }
    (text, problems)
}

fn config_file(paths: &Paths, config: &Result<Config>) -> Finding {
    let file = paths.config_file();
    match config {
        Ok(_) if file.exists() => Fine(file.display().to_string()),
        Ok(_) => Fine(format!("defaults; {} does not exist", file.display())),
        Err(e) => problem(
            format!("{e:#}").trim_end(),
            "correct the file; without it, dacq uses its defaults",
        ),
    }
}

async fn daemon(dial: &impl AsyncFn() -> client::Result<Client>) -> Finding {
    let status = match dial().await {
        Ok(c) => c.status().await,
        Err(e) => Err(e),
    };
    match status {
        Ok(s) if s.version == VERSION => Fine(format!("running, version {VERSION}")),
        Ok(s) => problem(
            format!("it is version {}, and this is {VERSION}", s.version),
            "restart it with `dacq service install`",
        ),
        Err(Error::NotRunning) => problem(
            "not running, so commands start without waiting for room",
            "`dacq service install`, or `dacq daemon` in a terminal",
        ),
        Err(e) => problem(e.to_string(), "restart it with `dacq service install`"),
    }
}

fn login_service(status: Result<service::Status>) -> Finding {
    match status {
        Ok(s) if s.installed && s.running => Fine("installed and running".into()),
        Ok(s) if s.installed => problem("installed but not running", "`dacq service install`"),
        Ok(_) => problem(
            "not installed, so the daemon does not start at login",
            "`dacq service install`",
        ),
        Err(e) => problem(format!("{e:#}"), "`dacq service install`"),
    }
}

fn readings(m: &Metrics, temp_max: Option<f32>) -> Finding {
    let (Some(free), Some(idle)) = (m.mem_available, m.cpu_idle) else {
        return problem(
            "memory or CPU use cannot be read, so only the slots limit jobs",
            "set heavy_slots = 1 under [queue] in config.toml if this machine gets too busy",
        );
    };
    if cfg!(target_os = "linux") && m.mem_pressure.is_none() {
        return problem(
            "/proc/pressure/memory cannot be read, so memory pressure does not hold jobs back",
            "start Linux with psi=1 on its command line",
        );
    }
    if temp_max.is_some() && m.temp.is_none() {
        return problem(
            "temp_max has no effect: the temperature cannot be read",
            "remove temp_max from config.toml",
        );
    }
    Fine(format!("{} free, CPU {:.0}%", Size(free), 100.0 - idle))
}

fn token(paths: &Paths) -> Finding {
    let file = paths.token_file();
    match fs::metadata(&file) {
        Ok(m) if m.len() == 0 => problem(
            format!("{} is empty", file.display()),
            "create or import the fleet's token; see `dacq token --help`",
        ),
        #[cfg(unix)]
        Ok(m) if std::os::unix::fs::PermissionsExt::mode(&m.permissions()) & 0o077 != 0 => problem(
            format!("other users can open {}", file.display()),
            format!("chmod 600 '{}'", file.display()),
        ),
        Ok(_) => Fine("present".into()),
        Err(e) => problem(
            format!("cannot open {}: {e}", file.display()),
            "create or import the fleet's token; see `dacq token --help`",
        ),
    }
}

/// None if there is no daemon to ask, which is a finding of its own.
async fn fleet(dial: &impl AsyncFn() -> client::Result<Client>, hub: &str) -> Option<Finding> {
    let fleet = match dial().await {
        Ok(c) => c.fleet().await,
        Err(_) => return None,
    };
    Some(match fleet {
        Ok(Some(f)) => {
            let online = f.nodes.iter().filter(|n| n.online).count();
            Fine(format!("{hub}, {online} of {} nodes online", f.nodes.len()))
        }
        Ok(None) => problem(
            "the daemon has not joined the fleet in config.toml",
            "restart it with `dacq service install`",
        ),
        Err(e) => problem(
            e.to_string(),
            format!("check that `dacq hub` runs at {hub} and that Tailscale is connected"),
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        client::fake::{dialer, run, serve},
        proto::Fleet,
    };

    fn what(f: Finding) -> String {
        match f {
            Fine(what) => format!("ok: {what}"),
            Finding::Problem { what, fix } => format!("{what} -> {fix}"),
        }
    }

    #[test]
    fn the_daemon_and_the_hub() {
        run(async {
            let none = dialer(vec![]);
            assert!(what(daemon(&none).await).starts_with("not running"));
            assert!(fleet(&none, "hub:1").await.is_none());

            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
                d.ok(None::<Fleet>).await;
            });
            let got = fleet(&dialer(vec![client]), "hub:1").await.map(what);
            assert!(got.unwrap().contains("not joined"));

            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
                d.refuse("the hub does not answer").await;
            });
            let got = fleet(&dialer(vec![client]), "hub:1").await.map(what);
            assert!(got.unwrap().contains("`dacq hub` runs at hub:1"));
        });
    }

    #[test]
    fn files() {
        let home = tempfile::tempdir().unwrap();
        let paths = Paths::under(home.path());
        fs::create_dir(&paths.config).unwrap();
        let config = || what(config_file(&paths, &Config::load(&paths)));
        assert!(config().starts_with("ok: defaults"));
        fs::write(paths.config_file(), "[queue]\nheavy_slot = 1\n").unwrap();
        assert!(config().contains("unknown field"));

        assert!(what(token(&paths)).contains("cannot open"));
        fs::write(paths.token_file(), "").unwrap();
        assert!(what(token(&paths)).contains("is empty"));
        fs::write(paths.token_file(), "secret").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |m| fs::set_permissions(paths.token_file(), fs::Permissions::from_mode(m));
            mode(0o644).unwrap();
            assert!(what(token(&paths)).contains("chmod 600"));
            mode(0o600).unwrap();
        }
        assert_eq!(what(token(&paths)), "ok: present");
    }

    #[test]
    fn every_problem_has_a_fix_in_the_report() {
        let (text, problems) = report(&[
            Check("config", Fine("defaults".into())),
            Check("daemon", problem("not running", "start it")),
        ]);
        assert_eq!(problems, 1);
        assert_eq!(
            text,
            "ok       config   defaults\n\
             PROBLEM  daemon   not running\n                  fix: start it\n"
        );
    }
}
