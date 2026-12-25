//! What `proc`, `metrics` and `ipc` promise, on every platform. What only one of them has is in a module
//! at the end.
//!
//! The commands under test are this same binary: see [`child`]. Each such process connects to its test
//! and holds the connection, so the test knows when it has started and when it is dead.

// The Windows half is still a stub. Its implementation removes this line.
#![cfg(not(windows))]

use std::{
    env,
    ffi::OsString,
    fs::File,
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    process::{Command, Stdio, exit},
    thread,
    time::{Duration, Instant},
};

use dacq::{
    config::Paths,
    ipc,
    metrics::Sampler,
    proc::{self, Process, Spec},
    proto::TreeRef,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

const ROLE: &str = "DACQ_TEST_ROLE";
const PORT: &str = "DACQ_TEST_PORT";

/// Longer than anything here takes, also on a busy machine.
const SOON: Duration = Duration::from_secs(20);

/// Not a test, but what the child processes run. DACQ_TEST_ROLE says what to do.
#[test]
fn child() {
    let Ok(role) = env::var(ROLE) else { return };
    let role: Vec<&str> = role.split(' ').collect();
    let number = |i: usize| role[i].parse::<usize>().unwrap();
    match role[0] {
        "exit" => exit(number(1) as i32),
        // `tree 3 20` is three processes deep, each with 20 MB.
        "tree" => {
            let memory = vec![1u8; number(2) << 20];
            let mut below = None;
            if number(1) > 1 {
                below = Some(
                    this_binary(&format!("tree {} {}", number(1) - 1, number(2)))
                        .stdout(Stdio::piped())
                        .spawn()
                        .unwrap(),
                );
                wait_for_ready(below.as_mut().unwrap());
            }
            let _held = check_in("tree");
            println!("ready");
            thread::sleep(SOON * 2);
            drop((memory, below));
        }
        // Exits while its children still run.
        "leave" => {
            let mut below = this_binary("tree 2 0")
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            wait_for_ready(&mut below);
            exit(7)
        }
        "echo" => {
            let mut text = String::new();
            std::io::stdin().read_to_string(&mut text).unwrap();
            eprint!("[err {text}]");
            print!("[out {text}]");
        }
        "upper" => {
            for line in std::io::stdin().lines() {
                println!("{}", line.unwrap().to_uppercase());
            }
        }
        "show" => {
            let var = |name| env::var(name).unwrap_or_default();
            let dir = env::current_dir().unwrap().canonicalize().unwrap();
            print!("[{} {} {}]", var("GIVEN"), var("CARGO"), dir.display());
        }
        "burn" => {
            let start = Instant::now();
            while start.elapsed() < Duration::from_millis(600) {}
        }
        // Exits with 40 + the number of Ctrl-C it got.
        "count" => in_runtime(async {
            let mut seen = 0;
            let first = tokio::signal::ctrl_c();
            tokio::pin!(first);
            // Polled once, the handler is in place.
            assert!(timeout(Duration::ZERO, &mut first).await.is_err());
            let _held = check_in("count");
            if timeout(SOON, first).await.is_ok() {
                seen += 1;
                while timeout(Duration::from_secs(1), tokio::signal::ctrl_c())
                    .await
                    .is_ok()
                {
                    seen += 1;
                }
            }
            exit(40 + seen)
        }),
        // Is dacq: runs the rest of the role as a command, in the foreground, and passes on a Ctrl-C
        // that reached only itself.
        "dacq" => in_runtime(async {
            let mut p = Process::start(Spec {
                stdin: Stdio::inherit(),
                stdout: Stdio::inherit(),
                stderr: Stdio::inherit(),
                ..spec(&role[1..].join(" "))
            })
            .unwrap();
            let tree = p.tree();
            let _held = check_in(&format!("{} {}", tree.pid, tree.start));
            let outcome = loop {
                tokio::select! {
                    done = p.wait() => break done.unwrap(),
                    _ = tokio::signal::ctrl_c() => p.interrupt().unwrap(),
                }
            };
            exit(outcome.code)
        }),
        "listen" => in_runtime(async {
            let bound = ipc::Listener::bind(&Paths::find().unwrap()).await;
            let _held = check_in(match &bound {
                Ok(_) => "listening",
                Err(e) if e.kind() == ErrorKind::AddrInUse => "in use",
                Err(e) => panic!("{e}"),
            });
            sleep(SOON * 2).await;
        }),
        other => panic!("unknown role {other}"),
    }
    std::io::stdout().flush().unwrap();
    exit(0)
}

fn in_runtime(f: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f);
}

fn check_in(text: &str) -> Option<std::net::TcpStream> {
    let port: u16 = env::var(PORT).ok()?.parse().unwrap();
    let mut s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    writeln!(s, "{text}").unwrap();
    Some(s)
}

fn wait_for_ready(p: &mut std::process::Child) {
    let out = BufReader::new(p.stdout.as_mut().unwrap());
    assert!(out.lines().any(|l| l.unwrap().ends_with("ready")));
}

/// The arguments that make this binary run only [`child`].
fn child_args() -> Vec<OsString> {
    let exe = env::current_exe().unwrap().into_os_string();
    let mut args = vec![exe];
    args.extend(["child", "--exact", "--nocapture"].map(OsString::from));
    args
}

fn this_binary(role: &str) -> Command {
    let args = child_args();
    let mut cmd = Command::new(&args[0]);
    cmd.args(&args[1..]).env(ROLE, role);
    cmd
}

fn spec(role: &str) -> Spec {
    Spec {
        argv: child_args(),
        dir: env::current_dir().unwrap(),
        env: vec![(ROLE.into(), role.into())],
        clear_env: false,
        stdin: Stdio::null(),
        stdout: Stdio::null(),
        stderr: Stdio::null(),
        low_priority: false,
    }
}

/// Where the processes of one test check in.
struct Door(TcpListener);

struct Visitor {
    said: String,
    stream: tokio::io::BufReader<TcpStream>,
}

impl Door {
    async fn open() -> Door {
        Door(TcpListener::bind("127.0.0.1:0").await.unwrap())
    }

    fn port(&self) -> OsString {
        self.0.local_addr().unwrap().port().to_string().into()
    }

    fn spec(&self, role: &str) -> Spec {
        let mut s = spec(role);
        s.env.push((PORT.into(), self.port()));
        s
    }

    async fn next(&self) -> Visitor {
        let (stream, _) = timeout(SOON, self.0.accept())
            .await
            .expect("a process did not start")
            .unwrap();
        let mut stream = tokio::io::BufReader::new(stream);
        let mut said = String::new();
        stream.read_line(&mut said).await.unwrap();
        Visitor {
            said: said.trim().into(),
            stream,
        }
    }

    async fn take(&self, n: usize) -> Vec<Visitor> {
        let mut all = Vec::new();
        for _ in 0..n {
            all.push(self.next().await);
        }
        all
    }
}

impl Visitor {
    async fn lives(&mut self) -> bool {
        timeout(Duration::from_millis(300), self.stream.read_u8())
            .await
            .is_err()
    }

    fn tree(&self) -> TreeRef {
        let (pid, start) = self.said.split_once(' ').unwrap();
        TreeRef {
            pid: pid.parse().unwrap(),
            start: start.parse().unwrap(),
        }
    }
}

async fn all_dead(visitors: &mut [Visitor]) {
    for v in visitors {
        let end = timeout(SOON, v.stream.read_u8()).await;
        assert!(end.expect("a process survived").is_err());
    }
}

async fn read_all(from: Option<proc::Output>) -> String {
    let mut text = String::new();
    from.unwrap().read_to_string(&mut text).await.unwrap();
    text
}

#[tokio::test]
async fn exit_codes() {
    for code in [0, 3, 255] {
        let mut p = Process::start(spec(&format!("exit {code}"))).unwrap();
        let outcome = p.wait().await.unwrap();
        assert_eq!(outcome.code, code);
        assert_eq!(p.wait().await.unwrap(), outcome, "asked again");
        assert!(!proc::alive(p.tree()));
        p.interrupt().unwrap();
        p.kill().await.unwrap();
    }
}

#[tokio::test]
async fn what_cannot_start_is_an_error() {
    let mut s = spec("exit 0");
    s.argv = vec!["dacq-no-such-command".into()];
    let e = Process::start(s).err().unwrap();
    assert_eq!(e.kind(), ErrorKind::NotFound);

    let mut s = spec("exit 0");
    s.dir = s.dir.join("no-such-directory");
    assert!(Process::start(s).is_err());

    let mut s = spec("exit 0");
    s.argv.clear();
    assert!(Process::start(s).is_err());
}

#[tokio::test]
async fn streams_can_be_pipes() {
    let mut p = Process::start(Spec {
        stdin: Stdio::piped(),
        stdout: Stdio::piped(),
        stderr: Stdio::piped(),
        ..spec("echo")
    })
    .unwrap();
    let mut stdin = p.take_stdin().unwrap();
    assert!(p.take_stdin().is_none());
    stdin.write_all("höhö".as_bytes()).await.unwrap();
    drop(stdin);
    // More than the command wrote: nobody else may hold the other ends open.
    let (out, err) = tokio::join!(read_all(p.take_stdout()), read_all(p.take_stderr()));
    assert!(out.ends_with("[out höhö]"), "{out}");
    assert!(err.ends_with("[err höhö]"), "{err}");
    assert_eq!(p.wait().await.unwrap().code, 0);
}

#[tokio::test]
async fn streams_can_be_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name| dir.path().join(name);
    std::fs::write(path("in"), "text").unwrap();
    let mut p = Process::start(Spec {
        stdin: File::open(path("in")).unwrap().into(),
        stdout: File::create(path("out")).unwrap().into(),
        stderr: File::create(path("err")).unwrap().into(),
        ..spec("echo")
    })
    .unwrap();
    assert!(p.take_stdin().is_none() && p.take_stdout().is_none() && p.take_stderr().is_none());
    assert_eq!(p.wait().await.unwrap().code, 0);
    let read = |name| std::fs::read_to_string(path(name)).unwrap();
    assert!(read("out").ends_with("[out text]"));
    assert!(read("err").ends_with("[err text]"));
}

#[tokio::test]
async fn directory_and_environment() {
    let dir = tempfile::tempdir().unwrap();
    // Both sides compare this form. It is not for `Spec::dir`: on Windows it starts with \\?\.
    let canonical = dir.path().canonicalize().unwrap();
    // Cargo sets CARGO for its tests.
    let cargo = env::var("CARGO").unwrap_or_default();
    for (clear_env, inherited) in [(false, cargo.as_str()), (true, "")] {
        let mut s = spec("show");
        s.env.push(("GIVEN".into(), "a b\"c".into()));
        s.dir = dir.path().to_owned();
        s.clear_env = clear_env;
        s.stdout = Stdio::piped();
        let mut p = Process::start(s).unwrap();
        let out = read_all(p.take_stdout()).await;
        let want = format!("[a b\"c {inherited} {}]", canonical.display());
        assert!(out.ends_with(&want), "{out} is not {want}");
        p.wait().await.unwrap();
    }
}

#[tokio::test]
async fn kill_ends_the_whole_tree() {
    let door = Door::open().await;
    let mut p = Process::start(door.spec("tree 3 0")).unwrap();
    let mut tree = door.take(3).await;
    assert!(proc::alive(p.tree()));
    p.kill().await.unwrap();
    all_dead(&mut tree).await;
    assert_ne!(p.wait().await.unwrap().code, 0);
    assert!(!proc::alive(p.tree()));
    p.kill().await.unwrap();
}

#[tokio::test]
async fn drop_ends_the_whole_tree() {
    let door = Door::open().await;
    let p = Process::start(door.spec("tree 3 0")).unwrap();
    let mut tree = door.take(3).await;
    let name = p.tree();
    drop(p);
    all_dead(&mut tree).await;
    let start = Instant::now();
    while proc::alive(name) {
        assert!(start.elapsed() < SOON);
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn children_left_behind_die_with_the_command() {
    let door = Door::open().await;
    let mut p = Process::start(door.spec("leave")).unwrap();
    let mut tree = door.take(2).await;
    let outcome = timeout(SOON, p.wait()).await.unwrap().unwrap();
    assert_eq!(outcome.code, 7);
    all_dead(&mut tree).await;
}

#[tokio::test]
async fn the_tree_dies_with_dacq() {
    let door = Door::open().await;
    let mut dacq = this_binary("dacq tree 3 0")
        .env(PORT, door.port())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut all = door.take(4).await;
    dacq.kill().unwrap(); // SIGKILL, or TerminateProcess
    dacq.wait().unwrap();
    all_dead(&mut all).await;
}

#[tokio::test]
async fn a_tree_can_be_found_and_killed_by_another_process() {
    let door = Door::open().await;
    let mut dacq = this_binary("dacq tree 3 20")
        .env(PORT, door.port())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut all = door.take(4).await;
    let owner = all.iter().position(|v| v.said != "tree").unwrap();
    let tree = all[owner].tree();
    assert!(proc::alive(tree));
    let rss = proc::tree_rss(tree).unwrap();
    assert!((60 << 20..400 << 20).contains(&rss), "{rss}");

    let reused = TreeRef {
        start: tree.start + 1,
        ..tree
    };
    assert!(!proc::alive(reused));
    assert!(proc::tree_rss(reused).is_err());
    proc::kill_tree(reused).await.unwrap();
    for v in &mut all {
        assert!(v.lives().await, "a reused PID was killed");
    }

    proc::kill_tree(tree).await.unwrap();
    assert!(!proc::alive(tree));
    all_dead(&mut all).await;
    assert_ne!(dacq.wait().unwrap().code(), Some(0));
    proc::kill_tree(tree).await.unwrap();
}

#[tokio::test]
async fn use_of_memory_and_cpu_is_measured() {
    let door = Door::open().await;
    let mut p = Process::start(door.spec("tree 3 20")).unwrap();
    let _tree = door.take(3).await;
    let rss = p.rss().unwrap();
    assert!((60 << 20..400 << 20).contains(&rss), "{rss}");
    // Giving up on wait() must lose nothing.
    for _ in 0..5 {
        let waited = timeout(Duration::from_millis(500), p.wait()).await;
        assert!(waited.is_err());
    }
    p.kill().await.unwrap();
    let peak = p.wait().await.unwrap().peak_rss;
    assert!((60 << 20..400 << 20).contains(&peak), "{peak}");

    let mut p = Process::start(spec("burn")).unwrap();
    let cpu = p.wait().await.unwrap().cpu_ms;
    assert!((50..2000).contains(&cpu), "{cpu}");
}

#[tokio::test]
async fn metrics_are_plausible_and_cheap() {
    let mut sampler = Sampler::default();
    assert_eq!(sampler.sample().cpu_idle, None, "no earlier reading");
    sleep(Duration::from_millis(500)).await;
    let m = sampler.sample();
    assert!(m.cpus > 0);
    assert!((0.0..=100.0).contains(&m.cpu_idle.unwrap()), "{m:?}");
    let (total, available) = (m.mem_total.unwrap(), m.mem_available.unwrap());
    assert!(
        total > 256 << 20 && available > 0 && available <= total,
        "{m:?}"
    );
    if let Some(t) = m.temp {
        assert!((1.0..130.0).contains(&t), "{m:?}");
    }
    // The fastest of many, since other tests run at the same time.
    let cost = (0..200)
        .map(|_| {
            let start = Instant::now();
            sampler.sample();
            start.elapsed()
        })
        .min()
        .unwrap();
    println!("one reading takes {cost:?}: {m:?}");
    assert!(cost < Duration::from_millis(1), "{cost:?}");
}

#[tokio::test]
async fn clients_reach_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    // Longer than a socket address can be.
    let long = dir.path().join("x".repeat(120));
    for home in [dir.path(), &long] {
        let paths = Paths::under(home);
        let e = ipc::connect(&paths).await.err().unwrap();
        assert_eq!(e.kind(), ErrorKind::NotFound, "before the first start");

        let mut listener = ipc::Listener::bind(&paths).await.unwrap();
        for _ in 0..3 {
            let (client, server) = tokio::join!(ipc::connect(&paths), listener.accept());
            let (mut client, mut server) = (client.unwrap(), server.unwrap());
            client.write_all(b"ping").await.unwrap();
            let mut buf = [0; 4];
            server.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"ping");
            drop(client);
            assert!(server.read_u8().await.is_err(), "closing is noticed");
        }
        let e = ipc::Listener::bind(&paths).await.err().unwrap();
        assert_eq!(e.kind(), ErrorKind::AddrInUse);
        assert!(ipc::connect(&paths).await.is_ok(), "still there");

        drop(listener);
        let e = ipc::connect(&paths).await.err().unwrap();
        assert_eq!(e.kind(), ErrorKind::NotFound, "after the last stop");
        drop(ipc::Listener::bind(&paths).await.unwrap());
    }
    assert_ne!(
        ipc::endpoint(&Paths::under(dir.path())),
        ipc::endpoint(&Paths::under(&long))
    );
}

#[tokio::test]
async fn only_one_daemon_starts_and_a_dead_one_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let paths = Paths::under(dir.path());
    for _ in 0..2 {
        let door = Door::open().await;
        let mut daemons: Vec<_> = (0..4)
            .map(|_| {
                this_binary("listen")
                    .env(PORT, door.port())
                    .env("DACQ_HOME", dir.path())
                    .stdout(Stdio::null())
                    .spawn()
                    .unwrap()
            })
            .collect();
        let said: Vec<String> = door.take(4).await.into_iter().map(|v| v.said).collect();
        assert_eq!(said.iter().filter(|s| *s == "listening").count(), 1);
        assert!(ipc::connect(&paths).await.is_ok());
        for d in &mut daemons {
            d.kill().unwrap();
            d.wait().unwrap();
        }
        let e = ipc::connect(&paths).await.err().unwrap();
        assert_eq!(e.kind(), ErrorKind::NotFound, "all were killed");
    }
}

#[cfg(windows)]
#[tokio::test]
async fn interrupt_does_nothing() {
    let door = Door::open().await;
    let mut p = Process::start(door.spec("count")).unwrap();
    let mut command = door.next().await;
    p.interrupt().unwrap();
    assert!(command.lives().await);
    p.kill().await.unwrap();
}

#[cfg(target_os = "linux")]
mod linux {
    use std::os::unix::{fs::PermissionsExt, process::CommandExt};

    use super::*;

    /// `sh -c script` with the arguments that run a role as "$0" "$@".
    fn sh(script: &str, mut s: Spec) -> Spec {
        s.argv
            .splice(0..0, ["sh", "-c", script].map(OsString::from));
        s
    }

    #[tokio::test]
    async fn signals_become_exit_codes() {
        for (sig, code) in [("KILL", 137), ("TERM", 143), ("INT", 130)] {
            let mut s = spec("");
            s.argv = ["sh", "-c", &format!("kill -{sig} $$")]
                .map(OsString::from)
                .to_vec();
            assert_eq!(Process::start(s).unwrap().wait().await.unwrap().code, code);
        }
    }

    #[tokio::test]
    async fn a_new_session_is_no_way_out() {
        // Left behind by a double fork, in a session of its own.
        let script = r#"(setsid "$0" "$@" &); sleep 60"#;
        for by_kill in [true, false] {
            let door = Door::open().await;
            let mut p = Process::start(sh(script, door.spec("tree 2 0"))).unwrap();
            let mut tree = door.take(2).await;
            if by_kill {
                p.kill().await.unwrap();
            } else {
                drop(p);
            }
            all_dead(&mut tree).await;
        }
    }

    #[tokio::test]
    async fn ignoring_sigterm_only_buys_time() {
        let door = Door::open().await;
        let script = r#"trap "" TERM; exec "$0" "$@""#;
        let mut p = Process::start(sh(script, door.spec("tree 2 0"))).unwrap();
        let mut tree = door.take(2).await;
        let start = Instant::now();
        p.kill().await.unwrap();
        let took = start.elapsed().as_secs_f32();
        assert!((9.9..15.0).contains(&took), "{took}");
        assert_eq!(p.wait().await.unwrap().code, 137);
        all_dead(&mut tree).await;
    }

    #[tokio::test]
    async fn last_words_of_a_child_left_behind_arrive() {
        let mut s = spec("");
        s.argv = ["sh", "-c", "(sleep 0.05; echo last words) & exit 0"]
            .map(OsString::from)
            .to_vec();
        s.stdout = Stdio::piped();
        let mut p = Process::start(s).unwrap();
        let (out, done) = tokio::join!(read_all(p.take_stdout()), p.wait());
        assert_eq!((out.as_str(), done.unwrap().code), ("last words\n", 0));
    }

    #[tokio::test]
    async fn killing_the_process_group_of_dacq_kills_the_tree() {
        let door = Door::open().await;
        let mut dacq = this_binary("dacq tree 3 0")
            .env(PORT, door.port())
            .stdout(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let mut all = door.take(4).await;
        let group = format!("-{}", dacq.id());
        let killed = Command::new("kill").args(["-9", "--", &group]).status();
        assert!(killed.unwrap().success());
        dacq.wait().unwrap();
        all_dead(&mut all).await;
    }

    #[tokio::test]
    async fn low_priority_is_nicer() {
        let mut got = Vec::new();
        for low_priority in [false, true] {
            let mut p = Process::start(Spec {
                argv: vec!["nice".into()],
                stdout: Stdio::piped(),
                low_priority,
                ..spec("")
            })
            .unwrap();
            let out = read_all(p.take_stdout()).await;
            got.push(out.trim().parse::<i32>().unwrap());
            p.wait().await.unwrap();
        }
        assert_eq!(got[1], (got[0] + 5).min(19));
    }

    #[tokio::test]
    async fn the_socket_is_private() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        std::fs::create_dir(&paths.run).unwrap();
        let open = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(&paths.run, open).unwrap();
        let _listener = ipc::Listener::bind(&paths).await.unwrap();
        let mode = |p: &std::path::Path| p.metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&paths.run), 0o700);
        assert_eq!(mode(ipc::endpoint(&paths).as_ref()), 0o600);
    }

    #[tokio::test]
    async fn interrupt_reaches_the_command_once() {
        let door = Door::open().await;
        let mut p = Process::start(door.spec("count")).unwrap();
        let _command = door.next().await;
        p.interrupt().unwrap();
        assert_eq!(p.wait().await.unwrap().code, 41);
    }

    /// A terminal with a program in it, made by script(1). Dropping it hangs up.
    struct Terminal {
        script: Process,
        keys: proc::Input,
        screen: proc::Output,
        seen: String,
    }

    impl Terminal {
        fn open(command: &str, mut s: Spec) -> Terminal {
            s.argv = ["script", "-qefc", command, "/dev/null"]
                .map(OsString::from)
                .to_vec();
            s.stdin = Stdio::piped();
            s.stdout = Stdio::piped();
            s.env.push(("PS1".into(), "$ ".into()));
            s.env.push(("SHELL".into(), "/bin/bash".into()));
            let mut script = Process::start(s).unwrap();
            Terminal {
                keys: script.take_stdin().unwrap(),
                screen: script.take_stdout().unwrap(),
                script,
                seen: String::new(),
            }
        }

        async fn type_in(&mut self, keys: &str) {
            self.keys.write_all(keys.as_bytes()).await.unwrap();
            self.keys.flush().await.unwrap();
        }

        /// Reads on until the text appears, and forgets everything up to there.
        async fn shows(&mut self, text: &str) {
            let mut buf = [0; 1024];
            loop {
                if let Some(at) = self.seen.find(text) {
                    self.seen.drain(..at + text.len());
                    return;
                }
                let n = match timeout(SOON, self.screen.read(&mut buf)).await {
                    Ok(Ok(n)) if n > 0 => n,
                    _ => panic!("no {text:?}, but {:?}", self.seen),
                };
                self.seen += &String::from_utf8_lossy(&buf[..n]);
            }
        }
    }

    /// The command line of a role, for a shell.
    fn line() -> String {
        let quoted = child_args()
            .into_iter()
            .map(|a| format!("'{}'", a.to_str().unwrap()));
        quoted.collect::<Vec<_>>().join(" ")
    }

    #[tokio::test]
    async fn a_typed_ctrl_c_reaches_the_command_once() {
        let door = Door::open().await;
        let mut t = Terminal::open(&line(), door.spec("dacq count"));
        let _both = door.take(2).await;
        t.type_in("\x03").await;
        assert_eq!(t.script.wait().await.unwrap().code, 41);
    }

    /// `dacq run -- X | less`: less needs the keyboard, so X gets the terminal only if it asks.
    #[tokio::test]
    async fn the_rest_of_a_pipeline_keeps_the_terminal() {
        let door = Door::open().await;
        let reader = r#"sh -c 'trap "" INT; read x </dev/tty; echo got-$x; cat >/dev/null'"#;
        let pipeline = format!("set -o pipefail; {} | {reader}", line());
        let mut t = Terminal::open(&pipeline, door.spec("dacq count"));
        let _both = door.take(2).await;
        t.type_in("key\n").await;
        t.shows("got-key").await;
        // This one reaches only dacq, which passes it on.
        t.type_in("\x03").await;
        assert_eq!(t.script.wait().await.unwrap().code, 41);

        let mut t = Terminal::open(&format!("{} | cat", line()), spec("dacq upper"));
        t.type_in("asks\n").await;
        t.shows("ASKS").await;
        t.type_in("\x04").await;
        assert_eq!(t.script.wait().await.unwrap().code, 0);
    }

    #[tokio::test]
    async fn job_control_works_through_dacq() {
        let shell = "bash --norc --noprofile -i";
        let mut t = Terminal::open(shell, spec("dacq upper"));
        t.shows("$ ").await;
        t.type_in(&format!("{}\n", line())).await;
        t.type_in("first\n").await;
        t.shows("FIRST").await;
        // The shell gets the terminal back when the command is stopped.
        t.type_in("\x1a").await;
        t.shows("Stopped").await;
        t.type_in("echo shell-$((40 + 2))\n").await;
        t.shows("shell-42").await;
        t.type_in("fg\n").await;
        t.type_in("second\n").await;
        t.shows("SECOND").await;
        // And after it has ended.
        t.type_in("\x04").await;
        t.type_in("echo code-$?\n").await;
        t.shows("code-0").await;

        // In the background it has to stop when it wants to read.
        t.type_in(&format!("{} &\n", line())).await;
        while timeout(Duration::from_millis(200), t.shows("Stopped"))
            .await
            .is_err()
        {
            t.type_in("jobs\n").await;
        }
        t.type_in("fg\n").await;
        t.type_in("third\n").await;
        t.shows("THIRD").await;
        t.type_in("\x04").await;
        t.type_in("exit 5\n").await;
        assert_eq!(t.script.wait().await.unwrap().code, 5);
    }

    #[tokio::test]
    async fn ctrl_z_without_a_shell_does_not_hang() {
        let mut t = Terminal::open(&line(), spec("dacq upper"));
        t.type_in("first\n").await;
        t.shows("FIRST").await;
        t.type_in("\x1a").await;
        t.type_in("second\n").await;
        t.shows("SECOND").await;
        t.type_in("\x04").await;
        assert_eq!(t.script.wait().await.unwrap().code, 0);
    }
}
