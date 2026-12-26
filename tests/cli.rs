//! The built program, from the outside. Each test has a DACQ_HOME of its own, so none meets the real
//! daemon, settings or instruction files.

use std::{
    fs,
    process::{Command, Output, Stdio},
    time::Duration,
};

use dacq::{
    config::Paths,
    ipc::{self, Listener},
    proc,
    proto::{Class, Event, Job, JobSpec, Outcome, Reply, Report, Request, State, TreeRef},
    wire::{Kind, Reader, Writer},
};
use tokio::{
    io::{ReadHalf, WriteHalf},
    time::timeout,
};

/// Longer than anything here takes, also on a busy machine.
const SOON: Duration = Duration::from_secs(30);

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
        "run",
        "submit",
        "wait",
        "logs",
        "cancel",
        "status",
        "doctor",
        "agents",
        "daemon",
        "service",
        "pause",
        "resume",
        "dashboard",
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
        &["pause", "x"],
        &["resume"],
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
    assert!(out(&dry).contains(
        "+     dacq run --purpose \"Verify login locks after five failed attempts\" -- npm test"
    ));
    assert_eq!(fs::read(&file).unwrap(), b"Be kind.\r\n");

    assert!(out(&home.dacq(&["agents", "install"])).contains("added"));
    assert!(out(&home.dacq(&["agents", "status"])).contains("has the rule"));
    assert!(out(&home.dacq(&["agents", "install"])).contains("nothing to do"));
    assert!(out(&home.dacq(&["agents", "uninstall"])).contains("removed"));
    assert_eq!(fs::read(&file).unwrap(), b"Be kind.\r\n");

    // The settings decide what the rule says, but nothing keeps it from being removed.
    let config = dacq::config::Paths::under(home.0.path()).config_file();
    fs::create_dir_all(config.parent().unwrap()).unwrap();
    home.dacq(&["agents", "install"]);
    fs::write(&config, "[agents]\noffload = true\n").unwrap();
    assert!(out(&home.dacq(&["agents", "status"])).contains("old rule"));
    home.dacq(&["agents", "install"]);
    assert!(out(&home.dacq(&["agents", "status"])).contains("has the rule"));
    let text = fs::read_to_string(&file).unwrap();
    assert!(text.contains(
        "dacq run --offload --purpose \"Check that cart totals include tax\" -- npm test"
    ));
    fs::write(&config, "nonsense").unwrap();
    assert_eq!(home.dacq(&["agents", "install"]).status.code(), Some(125));
    assert!(out(&home.dacq(&["agents", "uninstall"])).contains("removed"));
    assert_eq!(fs::read(&file).unwrap(), b"Be kind.\r\n");
    fs::remove_file(&config).unwrap();

    fs::write(&file, "<!-- dacq:start -->").unwrap();
    let broken = home.dacq(&["agents", "install"]);
    assert_eq!(broken.status.code(), Some(1));
    assert!(out(&broken).contains("one pair"));
}

#[cfg(not(target_os = "linux"))]
#[test]
fn the_hub_is_a_service_only_on_linux() {
    let home = Home::new();
    for action in ["install", "uninstall", "status"] {
        let o = home.dacq(&["service", action, "hub"]);
        assert_eq!(o.status.code(), Some(125), "{action}");
        assert!(err(&o).contains("the hub runs on Linux"), "{action}");
    }
}

/// A home with a stand-in for systemctl. It is the only program in PATH, so the real one cannot be
/// reached. A unit is active while there is a file of its name.
#[cfg(target_os = "linux")]
struct Systemd(Home);

#[cfg(target_os = "linux")]
impl Systemd {
    fn new() -> Systemd {
        use std::os::unix::fs::PermissionsExt;

        let s = Systemd(Home::new());
        fs::create_dir(s.path("bin")).unwrap();
        let systemctl = s.path("bin/systemctl");
        let script = "#!/bin/sh\n\
            echo \"$*\" >> \"$DACQ_HOME/log\"\n\
            for unit; do :; done\n\
            case \"$*\" in\n\
            *is-active*) [ -e \"$DACQ_HOME/$unit\" ];;\n\
            esac\n";
        fs::write(&systemctl, script).unwrap();
        fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();
        s
    }

    fn path(&self, name: &str) -> std::path::PathBuf {
        self.0.0.path().join(name)
    }

    /// `dacq service` and these.
    fn command(&self, args: &[&str]) -> Command {
        let mut c = self.0.command(&[&["service"], args].concat());
        c.env("PATH", self.path("bin"))
            .env("XDG_CONFIG_HOME", self.path("xdg"));
        c
    }

    /// How systemctl was called since the last time.
    fn calls(&self) -> String {
        let log = fs::read_to_string(self.path("log")).unwrap();
        fs::remove_file(self.path("log")).unwrap();
        log
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_daemon_with_jobs_is_not_stopped() {
    let s = Systemd::new();
    fs::write(s.path("dacq.service"), "").unwrap();
    let unit = s.path("xdg/systemd/user/dacq.service");
    // No unit yet, so there is nothing that this could stop, and nobody to ask.
    assert!(s.command(&["install"]).status().unwrap().success());
    fs::write(&unit, "as it was").unwrap();
    s.calls();

    let answer = |action: &str, jobs: Vec<Job>| {
        let mut c = s.command(&[action]);
        let (o, ()) = with_daemon(&mut c, &s.0, async |mut d| {
            let mut p = d.accept().await;
            assert_eq!(p.r.message::<Request>().await.unwrap(), Request::Tied);
            p.ok(jobs).await;
        });
        o
    };
    let spec = JobSpec {
        argv: vec!["make".into()],
        ..JobSpec::default()
    };
    let job = Job::new("507fb3ca".into(), Class::Heavy, spec);
    for action in ["install", "uninstall"] {
        let o = answer(action, vec![job.clone()]);
        assert_eq!(o.status.code(), Some(125), "{action}");
        let said = err(&o);
        assert!(said.contains("would cancel 1 job"), "{said}");
        assert!(said.contains("507fb3ca") && said.contains("make"), "{said}");
        assert_eq!(fs::read_to_string(&unit).unwrap(), "as it was");
        assert_eq!(s.calls(), "--user --quiet is-active dacq.service\n");
    }

    assert!(answer("install", vec![]).status.success());
    assert!(s.calls().contains("--user restart dacq.service\n"));
    // Whatever runs, it is not even asked.
    let mut c = s.command(&["uninstall", "--force"]);
    let (o, ()) = with_daemon(&mut c, &s.0, async |_| ());
    assert!(o.status.success(), "{o:?}");
    assert!(s.calls().starts_with("--user disable --now dacq.service\n"));
    assert!(!unit.exists());
}

#[cfg(target_os = "linux")]
#[test]
fn the_hub_is_a_service_beside_the_daemon() {
    let s = Systemd::new();
    let path = |name: &str| s.path(name);
    let service = |args: &[&str]| s.command(args).output().unwrap();
    let calls = || s.calls();
    let up = path("dacq-hub.service");
    let unit = path("xdg/systemd/user/dacq-hub.service");

    assert_eq!(out(&service(&["status"])), "not installed, not running\n");
    assert_eq!(out(&service(&["uninstall", "hub"])).lines().count(), 1);
    calls();

    fs::write(&up, "").unwrap();
    let o = service(&["install", "hub"]);
    assert!(out(&o).contains("The hub runs now"), "{o:?}");
    let text = fs::read_to_string(&unit).unwrap();
    assert!(text.contains("dacq\" hub\n"), "{text}");
    assert!(text.contains("DACQ_HOME="), "{text}");
    assert!(!path("xdg/systemd/user/dacq.service").exists());
    assert_eq!(
        calls(),
        "--user daemon-reload\n\
         --user enable dacq-hub.service\n\
         --user restart dacq-hub.service\n\
         --user --quiet is-active dacq-hub.service\n"
    );
    assert_eq!(out(&service(&["status", "hub"])), "installed, running\n");
    assert_eq!(
        out(&service(&["status"])),
        "daemon: not installed, not running\nhub: installed, running\n"
    );
    calls();

    assert!(service(&["uninstall", "hub"]).status.success());
    assert!(!unit.exists());
    assert_eq!(
        calls(),
        "--user disable --now dacq-hub.service\n--user daemon-reload\n"
    );

    // systemctl reports success also for a hub that ends at once, for lack of a token for example.
    fs::remove_file(&up).unwrap();
    let o = service(&["install", "hub"]);
    assert_eq!(o.status.code(), Some(125));
    assert!(err(&o).contains("run `dacq hub` to see why"), "{o:?}");

    for wrong in [
        &["install", "hbu"][..],
        &["install", "hub", "x"],
        &["start"],
    ] {
        assert_eq!(service(wrong).status.code(), Some(125), "{wrong:?}");
    }
}

// ---- With a daemon that follows a script, on the real socket or pipe ----

/// The daemon's end of one connection.
struct Peer {
    r: Reader<ReadHalf<ipc::Stream>>,
    w: Writer<WriteHalf<ipc::Stream>>,
}

impl Peer {
    async fn ok(&mut self, v: impl serde::Serialize) {
        self.w.message(&Reply::Ok(v)).await.unwrap();
    }

    async fn event(&mut self, e: Event) {
        self.ok(e).await;
    }

    async fn grant(&mut self) -> JobSpec {
        let Request::Lease { spec, .. } = self.r.message().await.unwrap() else {
            panic!("not a lease")
        };
        self.event(Event::Granted { id: "a1".into() }).await;
        spec
    }

    async fn started(&mut self) -> TreeRef {
        match self.r.message().await.unwrap() {
            Report::Started { tree } => tree,
            r => panic!("{r:?}"),
        }
    }

    async fn finished(&mut self) -> i32 {
        match self.r.message().await.unwrap() {
            Report::Finished { outcome } => outcome.code,
            r => panic!("{r:?}"),
        }
    }

    async fn closed(&mut self) -> bool {
        matches!(self.r.next().await, Ok(None))
    }
}

/// Runs dacq while `script` answers its connections.
fn with_daemon<T>(
    command: &mut Command,
    home: &Home,
    script: impl AsyncFnOnce(Script) -> T,
) -> (Output, T) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener = Listener::bind(&Paths::under(home.0.path())).await.unwrap();
            let child = command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let pid = child.id();
            let output = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap());
            let result = timeout(SOON, script(Script { listener, pid }));
            let result = result.await.expect("dacq does what the script expects");
            (output.await.unwrap(), result)
        })
}

struct Script {
    listener: Listener,
    /// dacq itself.
    #[cfg_attr(windows, expect(dead_code, reason = "Windows has no signals"))]
    pid: u32,
}

impl Script {
    async fn accept(&mut self) -> Peer {
        let (r, w) = tokio::io::split(self.listener.accept().await.unwrap());
        Peer {
            r: Reader::new(r),
            w: Writer::new(w),
        }
    }
}

/// `dacq run [flags] --` and a line for this system's shell.
fn run(home: &Home, flags: &[&str], unix: &str, windows: &str) -> Command {
    let mut c = home.command(&["run"]);
    c.args(flags).arg("--");
    if cfg!(windows) {
        c.args(["cmd", "/c", windows]);
    } else {
        c.args(["sh", "-c", unix]);
    }
    c
}

const SLEEP: (&str, &str) = ("sleep 60", "ping -n 60 127.0.0.1 >NUL");

#[test]
fn a_job_that_starts_at_once_is_like_the_command() {
    let home = Home::new();
    let mut c = run(
        &home,
        &["--light"],
        "echo out $DACQ_JOB; echo err >&2; exit 7",
        "echo out %DACQ_JOB%& echo err>&2& exit 7",
    );
    let (o, (spec, code)) = with_daemon(&mut c, &home, async |mut s| {
        let mut d = s.accept().await;
        let spec = d.grant().await;
        assert!(d.started().await.pid > 0);
        let code = d.finished().await;
        assert!(d.closed().await);
        (spec, code)
    });
    assert_eq!((o.status.code(), code), (Some(7), 7));
    assert_eq!(out(&o).trim_end(), "out a1");
    assert_eq!(err(&o).trim_end(), "err", "dacq adds nothing");
    assert_eq!(spec.class, Some(Class::Light));
    assert!(spec.env.is_empty());
}

#[test]
fn input_reaches_the_command() {
    let home = Home::new();
    let file = home.0.path().join("in.txt");
    // Windows sort.exe can mistake the four bytes b\na\n for UTF-16.
    fs::write(&file, "b\r\na\r\n").unwrap();
    let mut c = run(&home, &[], "sort", "sort");
    let o = c.stdin(fs::File::open(&file).unwrap()).output().unwrap();
    assert_eq!(out(&o).split_whitespace().collect::<Vec<_>>(), ["a", "b"]);
}

#[test]
fn without_a_daemon_the_command_still_runs() {
    let home = Home::new();
    let o = run(&home, &["--max-wait", "1s"], "exit 3", "exit 3")
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(3));
    assert_eq!(err(&o).lines().count(), 1, "{}", err(&o));
    // The same with no home at all.
    let mut c = run(&home, &[], "exit 3", "exit 3");
    for var in ["DACQ_HOME", "HOME", "APPDATA", "LOCALAPPDATA"] {
        c.env_remove(var);
    }
    assert_eq!(c.output().unwrap().status.code(), Some(3));
}

#[test]
fn a_job_inside_a_job_asks_nobody() {
    let home = Home::new();
    let o = run(&home, &[], "echo $DACQ_JOB", "echo %DACQ_JOB%")
        .env("DACQ_JOB", "outer")
        .output()
        .unwrap();
    assert_eq!((out(&o).trim_end(), &*err(&o)), ("outer", ""));
}

#[test]
fn a_command_that_cannot_start_gives_its_slot_back() {
    let home = Home::new();
    let mut c = home.command(&["run", "--", "no-such-program"]);
    let (o, closed) = with_daemon(&mut c, &home, async |mut s| {
        let mut d = s.accept().await;
        d.grant().await;
        d.closed().await
    });
    assert!(closed);
    assert_eq!(o.status.code(), Some(125));
    assert!(err(&o).contains("no-such-program"));
}

#[test]
fn the_time_limit_and_a_cancel_end_the_tree() {
    for (flags, code) in [(&["--time-limit", "300ms"][..], 124), (&[], 130)] {
        let home = Home::new();
        let mut c = run(&home, flags, SLEEP.0, SLEEP.1);
        let (o, (tree, reported)) = with_daemon(&mut c, &home, async |mut s| {
            let mut d = s.accept().await;
            d.grant().await;
            let tree = d.started().await;
            assert!(proc::alive(tree));
            if code == 130 {
                d.event(Event::Cancelled { id: "a1".into() }).await;
            }
            (tree, d.finished().await)
        });
        assert_eq!((o.status.code(), reported), (Some(code), code));
        assert!(!proc::alive(tree));
        assert!(err(&o).starts_with("dacq: "));
    }
}

#[test]
fn the_command_outlives_the_daemon() {
    let home = Home::new();
    let mut c = run(
        &home,
        &[],
        "sleep 1; echo done; exit 4",
        "ping -n 2 127.0.0.1 >NUL& echo done& exit 4",
    );
    let (o, ()) = with_daemon(&mut c, &home, async |mut s| {
        let mut d = s.accept().await;
        d.grant().await;
        d.started().await;
    });
    assert_eq!(o.status.code(), Some(4));
    assert_eq!((out(&o).trim_end(), &*err(&o)), ("done", ""));
}

#[test]
fn a_submitted_job_from_start_to_end() {
    let home = Home::new();
    let job = |state, outcome| Job {
        id: "a1".into(),
        spec: JobSpec::default(),
        state,
        class: Class::Heavy,
        budget: 0,
        position: None,
        reason: None,
        origin: None,
        node: None,
        tree: None,
        created_ms: 0,
        started_ms: None,
        ended_ms: None,
        outcome,
    };

    let mut c = home.command(&["submit", "--mem", "1g", "--", "npm", "test"]);
    c.env("FROM_CALLER", "yes").env("DACQ_JOB", "outer");
    let (o, request) = with_daemon(&mut c, &home, async |mut s| {
        let mut d = s.accept().await;
        let request: Request = d.r.message().await.unwrap();
        d.ok(job(State::Queued, None)).await;
        request
    });
    assert_eq!((out(&o).as_str(), err(&o).as_str()), ("a1\n", ""));
    let Request::Submit { spec } = request else {
        panic!("{request:?}")
    };
    assert_eq!(spec.argv, ["npm", "test"]);
    assert!(spec.env.contains(&("FROM_CALLER".into(), "yes".into())));
    assert!(spec.env.iter().all(|(k, _)| k != "DACQ_JOB"));

    let mut c = home.command(&["logs", "a1", "--follow", "--tail", "2"]);
    let (o, request) = with_daemon(&mut c, &home, async |mut s| {
        let mut d = s.accept().await;
        let request: Request = d.r.message().await.unwrap();
        d.w.bytes(Kind::Stdout, b"one \xff\n").await.unwrap();
        d.w.bytes(Kind::Stderr, b"two\n").await.unwrap();
        d.w.end().await.unwrap();
        request
    });
    assert_eq!(
        (&o.stdout[..], &o.stderr[..]),
        (&b"one \xff\n"[..], &b"two\n"[..])
    );
    let id = "a1".to_owned();
    assert_eq!(
        request,
        Request::Logs {
            id,
            follow: true,
            tail: Some(2)
        }
    );

    for (state, code, exit) in [(State::Exited, 9, 9), (State::Lost, 0, 76)] {
        let (o, ()) = with_daemon(&mut home.command(&["wait", "a1"]), &home, async |mut s| {
            let mut d = s.accept().await;
            let _: Request = d.r.message().await.unwrap();
            d.ok(job(
                state,
                Some(Outcome {
                    code,
                    ..Outcome::default()
                }),
            ))
            .await;
        });
        assert_eq!(o.status.code(), Some(exit));
    }
}

#[cfg(unix)]
mod unix {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    use super::*;

    fn signal(name: &str, pid: u32) {
        let status = Command::new("kill").args([name, &pid.to_string()]).status();
        assert!(status.unwrap().success());
    }

    #[test]
    fn arguments_that_are_not_utf8() {
        let home = Home::new();
        let mut c = home.command(&["run", "--", "printf", "%s"]);
        let o = c.arg(OsStr::from_bytes(b"a\xffb")).output().unwrap();
        assert_eq!(o.stdout, b"a\xffb");
    }

    #[test]
    fn stopping_dacq_while_it_waits_gives_the_place_up() {
        for name in ["-INT", "-TERM"] {
            let home = Home::new();
            let mut c = run(&home, &[], "echo ran", "");
            let (o, closed) = with_daemon(&mut c, &home, async |mut s| {
                let mut d = s.accept().await;
                let _: Request = d.r.message().await.unwrap();
                d.event(Event::Queued {
                    id: "a1".into(),
                    position: 1,
                    reason: "waiting for a heavy slot".into(),
                })
                .await;
                signal(name, s.pid);
                d.closed().await
            });
            assert!(closed);
            assert_eq!((o.status.code(), out(&o).as_str()), (Some(130), ""));
        }
    }

    #[test]
    fn signals_reach_the_command() {
        // Ctrl-C is for the command to interpret, SIGTERM means the end.
        for (name, code) in [("-INT", 5), ("-TERM", 130)] {
            let home = Home::new();
            let ready = home.0.path().join("ready");
            let script = "trap 'exit 5' INT; : >\"$READY\"; while :; do sleep 0.05; done";
            let mut c = run(&home, &[], script, "");
            c.env("READY", &ready);
            let (o, (tree, reported)) = with_daemon(&mut c, &home, async |mut s| {
                let mut d = s.accept().await;
                d.grant().await;
                let tree = d.started().await;
                while !ready.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                signal(name, s.pid);
                (tree, d.finished().await)
            });
            assert_eq!((o.status.code(), reported), (Some(code), code), "{name}");
            assert!(!proc::alive(tree));
        }
    }
}
