//! `dacq daemon` with real processes, over its real endpoint. The rules are tested in src/daemon/tests,
//! with a clock that can be moved.
//!
//! The commands it runs are this same binary: see [`child`]. Each holds a connection to its test, which
//! breaks when it dies.

use std::{
    env,
    io::{BufRead, BufReader, Read},
    net::{TcpListener, TcpStream},
    process::{Child, Command, Output, Stdio, exit},
    time::{Duration, Instant},
};

use dacq::{
    config::Paths,
    ipc, proc,
    proto::{Event, Fleet, Job, JobSpec, Reply, Report, Request, State},
    store::Record,
    wire::{Kind, Reader, Writer},
};
use tokio::{
    io::{ReadHalf, WriteHalf, split},
    task::spawn_blocking,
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
    match &*role {
        "print" => {
            print!("[out {}]", env::var("DACQ_JOB").unwrap());
            eprint!("[err]");
            exit(7)
        }
        // Reads a file of its directory and leaves another.
        "work" => {
            print!("[{}]", std::fs::read_to_string("note.txt").unwrap());
            std::fs::write("result.txt", "made there").unwrap();
            exit(0)
        }
        // Until the test closes the connection.
        "hold" => {
            let _ = check_in().read(&mut [0]);
            exit(0)
        }
        "tree" => {
            let mut below = this_binary("hold").spawn().unwrap();
            let _held = check_in();
            below.wait().unwrap();
            exit(0)
        }
        // Takes a lease and runs `tree`, as `dacq run` does.
        "client" => run(async {
            let mut c = Client::lease(&Paths::find().unwrap(), "client").await;
            c.granted().await;
            let mut p = proc::Process::start(proc::Spec {
                argv: vec![
                    env::current_exe().unwrap().into(),
                    "child".into(),
                    "--exact".into(),
                ],
                dir: env::temp_dir(),
                env: vec![(ROLE.into(), "tree".into())],
                clear_env: false,
                stdin: Stdio::null(),
                stdout: Stdio::null(),
                stderr: Stdio::null(),
                low_priority: false,
            })
            .unwrap();
            c.w.message(&Report::Started { tree: p.tree() })
                .await
                .unwrap();
            let _ = p.wait().await;
        }),
        r => panic!("{r}"),
    }
}

fn check_in() -> TcpStream {
    let port: u16 = env::var(PORT).unwrap().parse().unwrap();
    TcpStream::connect(("127.0.0.1", port)).unwrap()
}

fn this_binary(role: &str) -> Command {
    let mut c = Command::new(env::current_exe().unwrap());
    c.args(["child", "--exact", "--nocapture"]).env(ROLE, role);
    c
}

fn run<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async { timeout(SOON * 2, f).await.unwrap() })
}

struct Daemon {
    home: tempfile::TempDir,
    process: Child,
    /// Where `hold` checks in.
    port: TcpListener,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn dacq_daemon(home: &std::path::Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_dacq"));
    c.arg("daemon")
        .env("DACQ_HOME", home)
        .stderr(Stdio::piped());
    c
}

impl Daemon {
    async fn start() -> Daemon {
        Daemon::with(tempfile::tempdir().unwrap(), "").await
    }

    /// Two heavy slots, and no gate that depends on how busy this machine is.
    async fn with(home: tempfile::TempDir, more: &str) -> Daemon {
        let paths = Paths::under(home.path());
        std::fs::create_dir_all(&paths.config).unwrap();
        let queue = "[queue]\nheavy_slots = 2\nsettle = \"0s\"\ncpu_idle_min = 0\nmem_floor = \"0\"\n\
                     heavy_mem = \"1m\"\nmem_pressure_max = 100\n";
        std::fs::write(paths.config_file(), format!("{queue}{more}")).unwrap();
        let process = dacq_daemon(home.path()).spawn().unwrap();
        let port = TcpListener::bind("127.0.0.1:0").unwrap();
        let d = Daemon {
            home,
            process,
            port,
        };
        d.up().await;
        d
    }

    fn paths(&self) -> Paths {
        Paths::under(self.home.path())
    }

    async fn up(&self) {
        let start = Instant::now();
        while ipc::connect(&self.paths()).await.is_err() {
            assert!(start.elapsed() < SOON, "the daemon does not listen");
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// Ends it without a chance to clean up, and starts another.
    async fn crash(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
        self.process = dacq_daemon(self.home.path()).spawn().unwrap();
        self.up().await;
    }

    /// Waits until this many running jobs are on disk, where the next daemon finds them. On a busy disk
    /// that takes a while.
    async fn saved(&self, count: usize) {
        let file = self.paths().state.join("live.json");
        let start = Instant::now();
        loop {
            let text = std::fs::read(&file).unwrap_or_default();
            let records: Vec<Record> = serde_json::from_slice(&text).unwrap_or_default();
            if records.iter().filter(|r| r.job.tree.is_some()).count() == count {
                return;
            }
            assert!(start.elapsed() < SOON, "{count} on disk, not {records:?}");
            sleep(Duration::from_millis(10)).await;
        }
    }

    async fn ask<T: serde::de::DeserializeOwned>(&self, request: Request) -> T {
        let mut c = Client::dial(&self.paths(), &request).await;
        let reply: Reply<T> = c.r.message().await.unwrap();
        Result::from(reply).unwrap()
    }

    async fn submit(&self, role: &str) -> Job {
        let port = self.port.local_addr().unwrap().port().to_string();
        let mut env: Vec<_> = env::vars().collect();
        env.extend([(ROLE.into(), role.into()), (PORT.into(), port)]);
        let exe = env::current_exe().unwrap().to_str().unwrap().into();
        let spec = JobSpec {
            argv: vec![exe, "child".into(), "--exact".into(), "--nocapture".into()],
            dir: env::temp_dir().to_str().unwrap().into(),
            env,
            ..JobSpec::default()
        };
        self.ask(Request::Submit { spec }).await
    }

    /// The built client.
    fn dacq(&self, args: &[&str]) -> Command {
        let port = self.port.local_addr().unwrap().port().to_string();
        let mut c = Command::new(env!("CARGO_BIN_EXE_dacq"));
        c.args(args)
            .env("DACQ_HOME", self.home.path())
            .env(PORT, port)
            // The tests may themselves run under dacq.
            .env_remove("DACQ_JOB")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        c
    }

    /// `dacq run` or `submit`, with flags, and this binary in a role as the command.
    fn job(&self, args: &[&str], role: &str) -> Command {
        let mut c = self.dacq(args);
        c.arg("--").arg(env::current_exe().unwrap());
        c.args(["child", "--exact", "--nocapture"]).env(ROLE, role);
        c
    }

    /// Runs the client to its end: its exit code, output and messages.
    async fn ask_client(&self, args: &[&str]) -> (i32, String, String) {
        ended(self.dacq(args).spawn().unwrap()).await
    }

    /// Waits until this many jobs are in a state.
    async fn until(&self, count: usize, state: State) -> Vec<Job> {
        let start = Instant::now();
        loop {
            let mut jobs: Vec<Job> = self.ask(Request::Jobs).await;
            jobs.retain(|j| j.state == state);
            if jobs.len() == count {
                return jobs;
            }
            assert!(start.elapsed() < SOON, "{count} {state:?}, not {jobs:?}");
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// A process that takes a lease and runs `tree` in it.
    fn client(&self) -> Child {
        let port = self.port.local_addr().unwrap().port().to_string();
        this_binary("client")
            .env("DACQ_HOME", self.home.path())
            .env(PORT, port)
            .stdout(Stdio::null())
            .spawn()
            .unwrap()
    }

    /// The connections of the two processes of a `tree`.
    async fn tree(&self) -> [TcpStream; 2] {
        self.port.set_nonblocking(true).unwrap();
        let mut found = Vec::new();
        let start = Instant::now();
        while found.len() < 2 {
            match self.port.accept() {
                Ok((s, _)) => found.push(s),
                Err(_) => sleep(Duration::from_millis(10)).await,
            }
            assert!(start.elapsed() < SOON, "it does not start");
        }
        found.try_into().unwrap()
    }
}

async fn ended(process: Child) -> (i32, String, String) {
    let o: Output = spawn_blocking(|| process.wait_with_output().unwrap())
        .await
        .unwrap();
    let text = |b| String::from_utf8(b).unwrap();
    (o.status.code().unwrap(), text(o.stdout), text(o.stderr))
}

fn is_dead(process: &TcpStream) -> bool {
    process.set_nonblocking(true).unwrap();
    // It never sends anything, so either there is nothing yet or the connection is broken.
    match process.peek(&mut [0]) {
        Ok(_) => true,
        Err(e) => e.kind() != std::io::ErrorKind::WouldBlock,
    }
}

async fn dead(tree: &[TcpStream; 2]) {
    let start = Instant::now();
    while !tree.iter().all(is_dead) {
        assert!(start.elapsed() < SOON, "something survives");
        sleep(Duration::from_millis(10)).await;
    }
}

struct Client {
    r: Reader<ReadHalf<ipc::Stream>>,
    w: Writer<WriteHalf<ipc::Stream>>,
}

impl Client {
    async fn dial(paths: &Paths, request: &Request) -> Client {
        let (r, w) = split(ipc::connect(paths).await.unwrap());
        let mut c = Client {
            r: Reader::new(r),
            w: Writer::new(w),
        };
        c.w.message(request).await.unwrap();
        c
    }

    async fn lease(paths: &Paths, name: &str) -> Client {
        let spec = JobSpec {
            argv: vec![name.into()],
            dir: env::temp_dir().to_str().unwrap().into(),
            ..JobSpec::default()
        };
        Client::dial(
            paths,
            &Request::Lease {
                spec,
                max_wait_ms: None,
            },
        )
        .await
    }

    async fn event(&mut self) -> Event {
        Result::from(self.r.message::<Reply<Event>>().await.unwrap()).unwrap()
    }

    async fn granted(&mut self) {
        while !matches!(self.event().await, Event::Granted { .. }) {}
    }
}

#[test]
fn output_and_exit_code_of_a_real_job() {
    run(async {
        let d = Daemon::start().await;
        let id = d.submit("print").await.id;
        let job: Job = d.ask(Request::Wait { id: id.clone() }).await;
        let outcome = job.outcome.unwrap();
        assert_eq!((job.state, outcome.code), (State::Exited, 7));
        assert!(outcome.peak_rss > 0);
        let logs = Request::Logs {
            id: id.clone(),
            follow: true,
            tail: None,
        };
        let mut c = Client::dial(&d.paths(), &logs).await;
        let (mut out, mut err) = (Vec::new(), Vec::new());
        loop {
            let f = c.r.next().await.unwrap().unwrap();
            match f.kind {
                Kind::Stdout => out.extend(f.body),
                Kind::Stderr => err.extend(f.body),
                Kind::End => break,
                k => panic!("{k:?}"),
            }
        }
        let (out, err) = (
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        );
        assert!(
            out.contains(&format!("[out {id}]")) && !out.contains("[err]"),
            "{out}"
        );
        assert!(err.contains("[err]") && !err.contains("[out"), "{err}");
    });
}

#[test]
fn cancelling_ends_the_whole_tree() {
    run(async {
        let d = Daemon::start().await;
        let id = d.submit("tree").await.id;
        let tree = d.tree().await;
        let job: Job = d.ask(Request::Cancel { id }).await;
        assert_eq!(
            (job.state, job.outcome.unwrap().code),
            (State::Cancelled, 130)
        );
        dead(&tree).await;
    });
}

#[test]
fn a_killed_client_leaves_nothing_behind() {
    run(async {
        let d = Daemon::start().await;
        let mut clients = [d.client(), d.client()];
        let mut trees = [d.tree().await, d.tree().await];
        let mut next = Client::lease(&d.paths(), "next").await;
        assert!(matches!(next.event().await, Event::Queued { .. }));
        clients.iter_mut().for_each(|c| c.kill().unwrap());
        next.granted().await;
        for tree in &mut trees {
            dead(tree).await;
        }
        for c in &mut clients {
            c.wait().unwrap();
        }
    });
}

#[test]
fn a_crashed_daemon_is_replaced() {
    run(async {
        let mut d = Daemon::start().await;
        let ours = d.submit("tree").await.id;
        let our_tree = d.tree().await;
        let mut client = d.client();
        let their_tree = d.tree().await;
        let running = async |d: &Daemon| {
            let jobs: Vec<Job> = d.ask(Request::Jobs).await;
            jobs.into_iter()
                .filter(|j| j.tree.is_some() && j.state == State::Running)
                .count()
        };
        d.saved(2).await;

        d.crash().await;
        dead(&our_tree).await;
        let job: Job = d.ask(Request::Wait { id: ours }).await;
        assert_eq!(job.state, State::Lost);
        assert!(!their_tree.iter().any(is_dead), "a client's job goes on");
        assert_eq!(running(&d).await, 1);

        // It still counts: there is room for one more, not two.
        let mut a = Client::lease(&d.paths(), "a").await;
        a.granted().await;
        let mut b = Client::lease(&d.paths(), "b").await;
        assert!(matches!(b.event().await, Event::Queued { .. }));
        drop(their_tree);
        b.granted().await;
        client.wait().unwrap();
    });
}

#[test]
fn only_one_daemon_runs() {
    run(async {
        let d = Daemon::start().await;
        let second = dacq_daemon(d.home.path()).output().unwrap();
        assert_eq!(second.status.code(), Some(125));
        let text = String::from_utf8_lossy(&second.stderr).into_owned();
        assert!(text.contains("already running"), "{text}");
        d.submit("print").await;
    });
}

#[cfg(unix)]
#[test]
fn told_to_stop_it_ends_its_own_jobs_only() {
    run(async {
        let mut d = Daemon::start().await;
        d.submit("tree").await;
        let our_tree = d.tree().await;
        let mut client = d.client();
        let their_tree = d.tree().await;
        let mut waits = Client::lease(&d.paths(), "waits").await;
        assert!(matches!(waits.event().await, Event::Queued { .. }));

        let pid = d.process.id().to_string();
        assert!(Command::new("kill").arg(pid).status().unwrap().success());
        assert!(
            waits.r.next().await.unwrap().is_none(),
            "it hangs up, without an error"
        );
        let start = Instant::now();
        let status = loop {
            if let Some(s) = d.process.try_wait().unwrap() {
                break s;
            }
            assert!(start.elapsed() < SOON);
            sleep(Duration::from_millis(10)).await;
        };
        assert!(status.success());
        dead(&our_tree).await;
        assert!(!their_tree.iter().any(is_dead));
        assert!(ipc::connect(&d.paths()).await.is_err());
        drop(their_tree);
        client.wait().unwrap();
    });
}

// ---- The built client and the built daemon together ----

#[test]
fn run_is_like_the_command() {
    run(async {
        let d = Daemon::start().await;
        let (code, out, err) = ended(d.job(&["run"], "print").spawn().unwrap()).await;
        assert_eq!((code, &*err), (7, "[err]"), "dacq adds nothing");
        let job = &d.until(1, State::Exited).await[0];
        assert!(out.contains(&format!("[out {}]", job.id)), "{out}");
        let outcome = job.outcome.unwrap();
        assert_eq!(outcome.code, 7);
        assert!(outcome.peak_rss > 0);

        let (code, _, err) = d.ask_client(&["run", "--", "no-such-program"]).await;
        assert_eq!(code, 125);
        assert!(err.contains("no-such-program"), "{err}");
    });
}

#[test]
fn submit_wait_logs_and_status() {
    run(async {
        let d = Daemon::start().await;
        let (code, out, _) = ended(d.job(&["submit"], "print").spawn().unwrap()).await;
        let id = out.trim();
        assert_eq!(code, 0);
        assert_eq!(d.ask_client(&["wait", id]).await.0, 7);
        let (code, out, err) = d.ask_client(&["logs", id]).await;
        assert_eq!((code, &*err), (0, "[err]"));
        assert!(out.contains(&format!("[out {id}]")), "{out}");

        let held = d.job(&["submit", "--weight", "2"], "tree").spawn().unwrap();
        let held = ended(held).await.1;
        let tree = d.tree().await;
        let waits = d.job(&["run"], "print").spawn().unwrap();
        d.until(1, State::Queued).await;
        let (code, out, _) = d.ask_client(&["status"]).await;
        assert_eq!(code, 0);
        assert!(
            out.contains(held.trim()) && out.contains("waiting for a heavy slot"),
            "{out}"
        );
        assert_eq!(d.ask_client(&["cancel", held.trim()]).await.0, 0);
        dead(&tree).await;
        assert_eq!(d.ask_client(&["wait", held.trim()]).await.0, 130);
        let (code, _, err) = ended(waits).await;
        assert_eq!(code, 7);
        assert!(err.starts_with("dacq: "), "it says why it waited: {err}");
        assert_eq!(d.ask_client(&["wait", "nope"]).await.0, 125);
    });
}

#[test]
fn cancelling_a_run() {
    run(async {
        let d = Daemon::start().await;
        let client = d.job(&["run"], "tree").spawn().unwrap();
        let tree = d.tree().await;
        let id = d.until(1, State::Running).await.remove(0).id;
        assert_eq!(d.ask_client(&["cancel", &id]).await.0, 0);
        assert_eq!(ended(client).await.0, 130);
        dead(&tree).await;
        let job = &d.until(1, State::Cancelled).await[0];
        assert_eq!(job.outcome.unwrap().code, 130);
        assert!(
            job.outcome.unwrap().peak_rss > 0,
            "as the client reported it"
        );
    });
}

#[test]
fn a_machine_to_yourself() {
    run(async {
        let d = Daemon::start().await;
        let other = d.job(&["run"], "tree").spawn().unwrap();
        let tree = d.tree().await;
        let pause = [
            "pause",
            "--for",
            "5m",
            "--except-lock",
            "bench",
            "video test",
        ];
        let (code, out, err) = d.ask_client(&pause).await;
        assert_eq!(code, 0, "{err}");
        assert!(out.starts_with("paused for 5m00s more"), "{out}");
        assert!(out.contains("1 job still runs"), "{out}");

        let mut quiet = pause.to_vec();
        quiet.insert(1, "--wait");
        let mut quiet = d.dacq(&quiet).spawn().unwrap();
        let waits = d.job(&["run"], "print").spawn().unwrap();
        let queued = d.until(1, State::Queued).await;
        assert!(
            queued[0]
                .reason
                .as_ref()
                .unwrap()
                .contains("paused: video test")
        );
        sleep(Duration::from_millis(1500)).await;
        assert!(
            quiet.try_wait().unwrap().is_none(),
            "the other job still runs"
        );
        drop(tree);
        assert_eq!(ended(other).await.0, 0);
        let (code, out, _) = ended(quiet).await;
        assert!(code == 0 && out.contains("nothing else runs"), "{out}");

        let mine = d.job(&["run", "--lock", "bench"], "print").spawn().unwrap();
        assert_eq!(ended(mine).await.0, 7);
        d.until(1, State::Queued).await;
        let (code, _, err) = d.ask_client(&["pause", "something else"]).await;
        assert!(code == 125 && err.contains("video test"), "{err}");

        let (code, out, _) = d.ask_client(&["resume"]).await;
        assert!(
            code == 0 && out.starts_with("resumed; it was paused for"),
            "{out}"
        );
        assert_eq!(ended(waits).await.0, 7);
        assert!(d.ask_client(&["resume"]).await.1.contains("not paused"));
    });
}

#[test]
fn coming_back_for_a_parked_place() {
    run(async {
        let d = Daemon::start().await;
        let holder = d.job(&["run", "--weight", "2"], "tree").spawn().unwrap();
        let tree = d.tree().await;
        // Long enough that the client sends only its start and a hash.
        let long = "x".repeat(20_000);
        let wanted = |end: &str| {
            let mut c = d.job(&["run", "--max-wait", "500ms"], "print");
            c.arg("--skip").arg(format!("{long}{end}"));
            c
        };
        let (code, out, err) = ended(wanted("1").spawn().unwrap()).await;
        assert_eq!((code, &*out), (75, ""), "{err}");
        let id = d.until(1, State::Parked).await.remove(0).id;
        // A command that differs only at the far end is another one.
        assert_eq!(ended(wanted("2").spawn().unwrap()).await.0, 75);
        assert_eq!(d.until(2, State::Parked).await.len(), 2);
        assert_eq!(ended(wanted("1").spawn().unwrap()).await.0, 75);
        assert_eq!(d.until(2, State::Parked).await.len(), 2);

        drop(tree);
        ended(holder).await;
        let (code, out, _) = ended(wanted("1").spawn().unwrap()).await;
        assert_eq!(code, 7);
        assert!(
            out.contains(&format!("[out {id}]")),
            "the same place: {out}"
        );
    });
}

#[test]
fn clients_survive_a_new_daemon() {
    run(async {
        let mut d = Daemon::start().await;
        let runs = d.job(&["run", "--weight", "2"], "tree").spawn().unwrap();
        let tree = d.tree().await;
        let waits = d.job(&["run"], "print").spawn().unwrap();
        d.until(1, State::Queued).await;
        d.until(1, State::Running).await;
        d.saved(1).await;
        d.crash().await;
        // The one that waits has dialled again, and still waits for the one that runs.
        d.until(1, State::Queued).await;
        assert!(!tree.iter().any(is_dead));
        drop(tree);
        assert_eq!(ended(runs).await.0, 0);
        assert_eq!(ended(waits).await.0, 7);
        d.until(1, State::Exited).await;
        d.until(1, State::Lost).await;
    });
}

/// A hub that is killed with its test.
struct Hub(Child);

impl Drop for Hub {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn two_daemons_and_a_hub() {
    run(async {
        let home = tempfile::tempdir().unwrap();
        let paths = Paths::under(home.path());
        std::fs::create_dir(&paths.config).unwrap();
        // A hub on loopback keeps the whole fleet there.
        let config = "[fleet]\nhub = \"127.0.0.1:1\"\nhub_port = 0\n";
        std::fs::write(paths.config_file(), config).unwrap();
        let dacq = |command: &[&str]| {
            let mut c = Command::new(env!("CARGO_BIN_EXE_dacq"));
            c.args(command).env("DACQ_HOME", home.path());
            c
        };
        let token = dacq(&["token", "create"]).output().unwrap();
        assert!(token.status.success());
        let mut hub = Hub(dacq(&["hub"]).stderr(Stdio::piped()).spawn().unwrap());
        let mut line = String::new();
        let mut says = BufReader::new(hub.0.stderr.take().unwrap());
        says.read_line(&mut line).unwrap();
        let hub_at = line.trim().rsplit(' ').next().unwrap();

        let node = async |name: &str| {
            let home = tempfile::tempdir().unwrap();
            let own = Paths::under(home.path());
            std::fs::create_dir(&own.config).unwrap();
            std::fs::copy(paths.token_file(), own.token_file()).unwrap();
            let fleet = format!(
                "[node]\nname = \"{name}\"\n[fleet]\nhub = \"{hub_at}\"\nport = 0\n\
                 accept_remote = {}\nenv_pass = [\"{ROLE}\", \"{PORT}\"]\n",
                name == "there"
            );
            Daemon::with(home, &fleet).await
        };
        let (here, mut there) = (node("here").await, node("there").await);
        let start = Instant::now();
        loop {
            // It joins a moment after it listens.
            let fleet: Option<Fleet> = here.ask(Request::Fleet).await;
            let nodes = fleet.map(|f| f.nodes).unwrap_or_default();
            if nodes.iter().any(|n| n.online && n.node.addr.is_some()) && nodes.len() == 2 {
                break;
            }
            assert!(start.elapsed() < SOON, "{nodes:?}");
            sleep(Duration::from_millis(50)).await;
        }

        let remote = |role: &str| {
            let mut c = here.job(&["run", "--offload", "--where", "node=there"], role);
            // Not in a repository, so it runs in an empty directory.
            c.current_dir(here.home.path());
            c
        };
        let (code, out, err) = ended(remote("print").spawn().unwrap()).await;
        assert_eq!(code, 7, "{err}");
        let ran = there.until(1, State::Exited).await.remove(0);
        assert_eq!(ran.origin.as_deref(), Some("here"));
        assert!(out.contains(&format!("[out {}]", ran.id)), "{out}");
        assert!(err.contains("[err]"), "{err}");
        let sent = here.until(1, State::Exited).await.remove(0);
        assert_eq!(sent.node.as_deref(), Some("there"));

        // From a repository, the job sees the tree as it is, and what it makes comes back.
        let repo = here.home.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        let git = |args: &[&str]| {
            let mut c = Command::new("git");
            c.args(["-c", "user.name=t", "-c", "user.email=t@localhost"]);
            let done = c.args(args).current_dir(&repo).output().unwrap();
            assert!(done.status.success(), "{done:?}");
        };
        git(&["init", "-q"]);
        std::fs::write(repo.join("note.txt"), "committed").unwrap();
        git(&["add", "."]);
        git(&["commit", "-qm", "one"]);
        std::fs::write(repo.join("note.txt"), "not committed").unwrap();
        let flags = [
            "run",
            "--offload",
            "--where",
            "node=there",
            "--pull",
            "result.txt",
        ];
        let work = here.job(&flags, "work").current_dir(&repo).spawn().unwrap();
        let (code, out, err) = ended(work).await;
        assert_eq!(code, 0, "{err}");
        assert!(out.contains("[not committed]"), "{out}");
        let result = std::fs::read_to_string(repo.join("result.txt")).unwrap();
        assert_eq!(result, "made there");
        there.until(2, State::Exited).await;

        // A client that dies takes its job on the other machine with it.
        let mut client = remote("tree").spawn().unwrap();
        let tree = here.tree().await;
        client.kill().unwrap();
        client.wait().unwrap();
        dead(&tree).await;
        there.until(1, State::Cancelled).await;

        // The worker is lost after the command has started: nobody may say that it is safe to run again.
        let client = remote("tree").spawn().unwrap();
        let tree = here.tree().await;
        let sent: Vec<Job> = here.ask(Request::Tied).await;
        let taken: Vec<Job> = there.ask(Request::Tied).await;
        assert_eq!((sent.len(), taken.len()), (1, 1));
        assert_eq!(sent[0].id, taken[0].id);
        assert_eq!(sent[0].node.as_deref(), Some("there"));
        assert_eq!(taken[0].origin.as_deref(), Some("here"));
        there.process.kill().unwrap();
        dead(&tree).await;
        assert_eq!(ended(client).await.0, 76);
    });
}
