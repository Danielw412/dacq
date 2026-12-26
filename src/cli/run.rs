//! `dacq run`: waits for a turn, then runs the command as if dacq were not there.

use std::{
    env,
    ffi::OsString,
    future::pending,
    hash::{DefaultHasher, Hash, Hasher},
    io::{self, ErrorKind},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep, timeout},
};

use super::{Copier, args::JobArgs, conclude, say, show, span};
use crate::{
    client::{self, Client, Error, Lease, Progress},
    config::{Config, Paths, Size},
    proc::{self, Process},
    proto::{ENV_JOB, Event, JobSpec, Outcome, Report, exit},
};

const HELP: &str = "\
Waits until this machine has room, then runs a command. Input, output and exit
code are the command's own.

  dacq run [options] -- command args...

  --purpose TEXT    what you build or verify (public, up to 80 characters)
  --project NAME    override the repository name (up to 48 characters)
  --max-wait 90s    give up waiting after this long and exit 75; the place in
                    line is kept for the same command from the same directory
  --time-limit 20m  stop the command after this long and exit 124
  --light           small job: uses a light slot
  --heavy           big job: uses a heavy slot, even if it looked small before
  --weight N        heavy slots to take (1)
  --mem 2g          memory it needs, instead of what dacq has learned
  --lock KEY        never run together with another job that has this key
  --offload         run on another machine of the fleet if one is free
  --where os=linux,tool=node
                    with --offload: machines that will do; also arch=, node=
  --pull GLOB       with --offload: copy these files back afterwards; repeatable

Exit codes besides the command's own: 75 still queued, 76 result unknown, 124
time limit, 125 dacq was used wrongly or nothing ran, 130 cancelled.
";

/// How long the daemon may take over its first answer, which it gives at once when it is well.
const ANSWER: Duration = Duration::from_secs(30);
/// How long a restarting daemon may be away: this many tries, this far apart.
const REDIALS: u32 = 10;
const REDIAL_PAUSE: Duration = Duration::from_millis(500);
/// Bytes of a command line that a lease carries in full.
const SHOWN: usize = 4096;

/// What waiting led to.
enum Turn {
    /// Run the command here, under this lease if there is a daemon.
    Run(Option<(String, Lease)>),
    /// Exit with this code.
    Leave(i32),
}

/// Someone wants dacq itself to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    /// Ctrl-C. The command decides what that means, as it would without dacq.
    Interrupt,
    /// SIGTERM, from a tool that has given up on us.
    Terminate,
}

pub async fn main(args: lexopt::Parser) -> Result<i32> {
    let Some(args) = JobArgs::parse(args, true)? else {
        show(HELP)?;
        return Ok(0);
    };
    let mut stops = stops();
    if env::var_os(ENV_JOB).is_some_and(|id| !id.is_empty()) {
        // Inside a job. Its priority is inherited.
        return execute(&args, None, false, &mut stops).await;
    }
    let paths = Paths::find();
    // A broken config file is for the daemon and `dacq doctor` to report, not a reason to stop here.
    let config = match &paths {
        Ok(p) => Config::load(p).unwrap_or_default(),
        Err(_) => Config::default(),
    };
    let dial = async || match &paths {
        Ok(p) => Client::connect(p).await,
        Err(e) => Err(Error::Lost(io::Error::other(e.to_string()))),
    };
    let turn = tokio::select! {
        Some(_) = stops.recv() => Turn::Leave(exit::CANCELLED),
        turn = wait_for_turn(&dial, &args, &config) => turn?,
    };
    match turn {
        Turn::Run(lease) => execute(&args, lease, config.queue.low_priority, &mut stops).await,
        Turn::Leave(code) => Ok(code),
    }
}

/// Listens from the start, so that nothing is missed between two waits.
fn stops() -> mpsc::Receiver<Stop> {
    let (tx, rx) = mpsc::channel(1);
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        for (kind, stop) in [
            (SignalKind::interrupt(), Stop::Interrupt),
            (SignalKind::terminate(), Stop::Terminate),
        ] {
            if let Ok(mut signals) = signal(kind) {
                let tx = tx.clone();
                tokio::spawn(async move {
                    while signals.recv().await.is_some() && tx.send(stop).await.is_ok() {}
                });
            }
        }
    }
    #[cfg(windows)]
    if let Ok(mut signals) = tokio::signal::windows::ctrl_c() {
        tokio::spawn(async move {
            while signals.recv().await.is_some() && tx.send(Stop::Interrupt).await.is_ok() {}
        });
    }
    rx
}

async fn wait_for_turn(
    dial: &impl AsyncFn() -> client::Result<Client>,
    args: &JobArgs,
    config: &Config,
) -> Result<Turn> {
    let spec = args.spec()?;
    let deadline = args.max_wait.and_then(|d| Instant::now().checked_add(d));
    if args.offload {
        let client = match dial().await {
            Ok(c) => c,
            Err(e) => {
                may_run_here(args, config, &e.to_string())?;
                return Ok(unqueued(&e));
            }
        };
        let remote = if args.is_utf8() {
            let env = config.fleet.env_pass.iter();
            let spec = JobSpec {
                env: env
                    .filter_map(|k| Some((k.clone(), env::var(k).ok()?)))
                    .collect(),
                require: args.require.clone(),
                pull: args.pull.clone(),
                ..spec.clone()
            };
            offload(client, spec, left(deadline)).await
        } else {
            Remote::Nowhere("its arguments are not UTF-8".into())
        };
        match remote {
            Remote::Over(code) => return Ok(Turn::Leave(code)),
            Remote::Nowhere(why) => {
                let late = left(deadline) == Some(Duration::ZERO);
                match may_run_here(args, config, &why) {
                    Err(e) if late => {
                        say(format_args!(
                            "{e}. Run the same command again to go on waiting"
                        ));
                        return Ok(Turn::Leave(exit::STILL_QUEUED));
                    }
                    fits => fits?,
                }
                // When it is late, the line here has its own message: the place in it.
                if !late {
                    say(format_args!("running here: {why}"));
                }
            }
        }
    }
    wait_in_line(dial, spec, deadline, config).await
}

/// What remains of the longest wait.
fn left(deadline: Option<Instant>) -> Option<Duration> {
    deadline.map(|d| d.saturating_duration_since(Instant::now()))
}

/// Refuses to fall back to this machine if `--where` rules it out. Tools are given the benefit of the
/// doubt.
fn may_run_here(args: &JobArgs, config: &Config, why: &str) -> Result<()> {
    let r = &args.require;
    for (key, want, have) in [
        ("os", &r.os, env::consts::OS),
        ("arch", &r.arch, env::consts::ARCH),
        ("node", &r.node, config.node.name.as_str()),
    ] {
        if let Some(want) = want
            && !want.eq_ignore_ascii_case(have)
        {
            bail!("no machine with {key}={want} can take this: {why}");
        }
    }
    Ok(())
}

/// Waits for a lease. A daemon that is missing or broken never keeps the command from running.
async fn wait_in_line(
    dial: &impl AsyncFn() -> client::Result<Client>,
    mut spec: JobSpec,
    deadline: Option<Instant>,
    config: &Config,
) -> Result<Turn> {
    shorten(&mut spec.argv);
    let mut line = Line::default();
    loop {
        let e = match line.wait(dial, &spec, deadline, config).await {
            Ok(turn) => return Ok(turn),
            Err(Error::Refused(why)) => bail!(why),
            Err(e) => e,
        };
        // Whoever was in line waits for a daemon that restarts. Else all of them would start at once.
        if line.shown.is_none() || line.redials == REDIALS {
            return Ok(unqueued(&e));
        }
        line.redials += 1;
        sleep(REDIAL_PAUSE).await;
    }
}

/// Tools pass thousands of file names, but the daemon needs a lease's command only to show it and to know
/// a parked one again. For the latter, the last word stands for all that is left out.
fn shorten(argv: &mut Vec<String>) {
    let mut bytes = 0;
    let shown = argv.iter().take_while(|a| {
        bytes += a.len() + 1;
        bytes <= SHOWN
    });
    let rest = argv.split_off(shown.count());
    if rest.is_empty() {
        return;
    }
    let size = rest.iter().map(|a| a.len() as u64 + 1).sum();
    let mut hash = DefaultHasher::new();
    rest.hash(&mut hash);
    argv.push(format!(
        "... {} more, {}, {:016x}",
        rest.len(),
        Size(size),
        hash.finish()
    ));
}

fn unqueued(e: &Error) -> Turn {
    match e {
        Error::NotRunning => say(
            "the daemon is not running, so this starts without waiting for room; \
             `dacq service install` starts it",
        ),
        e => say(format_args!(
            "{e}, so this starts without waiting for room; `dacq doctor` may know why"
        )),
    }
    Turn::Run(None)
}

#[derive(Default)]
struct Line {
    /// The position and kind of reason last shown.
    shown: Option<(u32, String)>,
    since: Option<Instant>,
    redials: u32,
}

impl Line {
    /// Waits as long as one connection lasts.
    async fn wait(
        &mut self,
        dial: &impl AsyncFn() -> client::Result<Client>,
        spec: &JobSpec,
        deadline: Option<Instant>,
        config: &Config,
    ) -> client::Result<Turn> {
        let mut lease = dial().await?.lease(spec.clone(), left(deadline)).await?;
        let mut event = timeout(ANSWER, lease.next())
            .await
            .map_err(io::Error::from)??;
        loop {
            match event {
                Event::Granted { id } => {
                    if let Some(since) = self.since {
                        say(format_args!("starting after {}", span(since.elapsed())));
                    }
                    return Ok(Turn::Run(Some((id, lease))));
                }
                Event::Queued {
                    id,
                    position,
                    reason,
                } => {
                    self.redials = 0;
                    if let Some(news) = self.news(&id, position, &reason) {
                        say(news);
                    }
                }
                Event::Parked {
                    position, reason, ..
                } => {
                    say(format_args!(
                        "still number {position} in line: {reason}. Your place is kept for {}: run \
                         the same command again",
                        span(config.queue.park_ttl)
                    ));
                    return Ok(Turn::Leave(exit::STILL_QUEUED));
                }
                Event::Cancelled { id } => {
                    say(format_args!("job {id} was cancelled"));
                    return Ok(Turn::Leave(exit::CANCELLED));
                }
                // These belong to offloaded jobs.
                Event::Started { .. } | Event::Finished { .. } | Event::Local { .. } => {}
            }
            event = lease.next().await?;
        }
    }

    /// What to tell the user, if it is news. Agents pay for every line, so numbers that move inside a
    /// reason are not.
    fn news(&mut self, id: &str, position: u32, reason: &str) -> Option<String> {
        self.since.get_or_insert_with(Instant::now);
        let kind = reason.split(':').next().unwrap_or_default();
        let now = Some((position, kind.to_owned()));
        if self.shown == now {
            return None;
        }
        self.shown = now;
        Some(format!("job {id} is number {position} in line: {reason}"))
    }
}

/// How an attempt to run elsewhere ended.
enum Remote {
    /// Exit with this code.
    Over(i32),
    /// Nothing started anywhere, and nothing will. Says why.
    Nowhere(String),
}

/// Runs a job elsewhere. Only the daemon's word makes it [`Remote::Nowhere`]: whatever else goes wrong,
/// the command may have started, and it must not run twice.
async fn offload(client: Client, spec: JobSpec, max_wait: Option<Duration>) -> Remote {
    let mut job = match client.offload(spec, max_wait).await {
        Ok(job) => job,
        // The daemon never got the whole request.
        Err(e) => return Remote::Nowhere(e.to_string()),
    };
    let mut line = Line::default();
    let mut output = Copier::default();
    loop {
        match job.next().await {
            Ok(Progress::Output(kind, bytes)) => {
                if output.copy(kind, &bytes).is_err() {
                    // Nobody reads the output any more. Closing the connection cancels the job.
                    return Remote::Over(exit::CANCELLED);
                }
            }
            Ok(Progress::Event(event)) => match event {
                Event::Queued {
                    id,
                    position,
                    reason,
                } => {
                    if let Some(news) = line.news(&id, position, &reason) {
                        say(news);
                    }
                }
                Event::Started { node, .. } => say(format_args!("running on {node}")),
                Event::Finished { job } => return Remote::Over(conclude(&job)),
                Event::Cancelled { id } => {
                    say(format_args!("job {id} was cancelled"));
                    return Remote::Over(exit::CANCELLED);
                }
                Event::Local { reason } => return Remote::Nowhere(reason),
                // These belong to leases.
                Event::Granted { .. } | Event::Parked { .. } => {}
            },
            Err(e) => {
                say(format_args!(
                    "lost the offloaded job, which may have run or not: {e}"
                ));
                return Remote::Over(exit::INFRASTRUCTURE);
            }
        }
    }
}

/// Runs the command in this terminal and returns its exit code.
async fn execute(
    args: &JobArgs,
    lease: Option<(String, Lease)>,
    low_priority: bool,
    stops: &mut mpsc::Receiver<Stop>,
) -> Result<i32> {
    let (id, mut lease) = lease.unzip();
    let mut child = Process::start(proc::Spec {
        argv: args.command.clone(),
        dir: env::current_dir().context("cannot find the current directory")?,
        env: id
            .iter()
            .map(|id| (ENV_JOB.into(), id.into()))
            .collect::<Vec<(OsString, OsString)>>(),
        clear_env: false,
        stdin: Stdio::inherit(),
        stdout: Stdio::inherit(),
        stderr: Stdio::inherit(),
        low_priority,
    })
    .map_err(|e| cannot_start(&args.command, &e))?;
    if let Some(l) = &mut lease {
        // If this fails, the daemon is gone, and the command carries on without it.
        let _ = l.report(Report::Started { tree: child.tree() }).await;
    }

    let limit = async {
        match args.time_limit {
            Some(d) => sleep(d).await,
            None => pending().await,
        }
    };
    tokio::pin!(limit);
    let mut listening = lease.is_some();
    let code = loop {
        tokio::select! {
            biased;
            outcome = child.wait() => {
                return Ok(finish(lease, outcome.context("lost track of the command")?).await);
            }
            Some(stop) = stops.recv() => {
                if stop == Stop::Terminate || child.interrupt().is_err() {
                    break exit::CANCELLED;
                }
            }
            () = &mut limit => {
                say("the time limit is reached; stopping the command");
                break exit::TIME_LIMIT;
            }
            event = next(&mut lease), if listening => match event {
                Ok(Event::Cancelled { id }) => {
                    say(format_args!("job {id} was cancelled"));
                    break exit::CANCELLED;
                }
                Ok(_) => {}
                // Keep the connection: if only we think it is broken, closing it would end the job.
                Err(_) => listening = false,
            },
        }
    };
    child.kill().await.context("cannot stop the command")?;
    let outcome = child.wait().await.unwrap_or_default();
    Ok(finish(lease, Outcome { code, ..outcome }).await)
}

async fn next(lease: &mut Option<Lease>) -> client::Result<Event> {
    match lease {
        Some(l) => l.next().await,
        None => pending().await,
    }
}

async fn finish(lease: Option<Lease>, outcome: Outcome) -> i32 {
    if let Some(mut l) = lease {
        let _ = l.report(Report::Finished { outcome }).await;
    }
    outcome.code
}

fn cannot_start(command: &[OsString], e: &io::Error) -> anyhow::Error {
    let program = command.first().map(|p| p.to_string_lossy());
    let program = program.unwrap_or_default();
    if e.kind() == ErrorKind::NotFound && command.len() == 1 && program.contains(' ') {
        return anyhow!(
            "there is no program called {program:?}; give each word by itself, as in \
             `dacq run -- npm test`"
        );
    }
    anyhow!("cannot start {program:?}: {e}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        client::fake::{self, Peer, dialer, pair, run, serve},
        proto::{Job, Request, State},
        wire::Kind,
    };

    fn args(line: &str) -> JobArgs {
        JobArgs::parse(lexopt::Parser::from_args(line.split(' ')), true)
            .unwrap()
            .unwrap()
    }

    fn queued(position: u32, reason: &str) -> Event {
        Event::Queued {
            id: "a1".into(),
            position,
            reason: reason.into(),
        }
    }

    fn granted() -> Event {
        Event::Granted { id: "a1".into() }
    }

    async fn turn(line: &str, clients: Vec<Client>) -> Result<Turn> {
        wait_for_turn(&dialer(clients), &args(line), &Config::default()).await
    }

    fn leaves(turn: Result<Turn>) -> i32 {
        match turn.unwrap() {
            Turn::Leave(code) => code,
            Turn::Run(_) => panic!("it should not run here"),
        }
    }

    fn lease_id(turn: Result<Turn>) -> Option<String> {
        match turn.unwrap() {
            Turn::Run(lease) => lease.map(|(id, _)| id),
            Turn::Leave(code) => panic!("left with {code}"),
        }
    }

    async fn is_offload(d: &mut Peer) -> JobSpec {
        match d.request().await {
            Request::Offload { spec, .. } => spec,
            r => panic!("{r:?}"),
        }
    }

    async fn is_lease(d: &mut Peer) -> (JobSpec, Option<u64>) {
        match d.request().await {
            Request::Lease { spec, max_wait_ms } => (spec, max_wait_ms),
            r => panic!("{r:?}"),
        }
    }

    #[test]
    fn a_turn_comes_after_waiting() {
        run(async {
            let (client, daemon) = serve(|mut d| async move {
                let request = is_lease(&mut d).await;
                d.ok(queued(2, "waiting for a heavy slot")).await;
                d.ok(queued(1, "waiting for a heavy slot")).await;
                d.ok(granted()).await;
                request
            });
            let turn = turn("--max-wait 90s --mem 1g npm test", vec![client]).await;
            assert_eq!(lease_id(turn).as_deref(), Some("a1"));
            let (spec, max_wait) = daemon.await.unwrap();
            assert_eq!(spec.argv, ["npm", "test"]);
            assert_eq!(spec.mem, Some(1 << 30));
            assert!(spec.env.is_empty());
            assert!((89_000..=90_000).contains(&max_wait.unwrap()));
        });
    }

    #[test]
    fn the_daemon_does_not_get_a_whole_file_list() {
        run(async {
            let (client, daemon) = serve(|mut d| async move {
                let (spec, _) = is_lease(&mut d).await;
                d.ok(granted()).await;
                spec.argv
            });
            let line = format!("eslint{}", " src/some/file.ts".repeat(100_000));
            assert!(lease_id(turn(&line, vec![client]).await).is_some());
            let argv = daemon.await.unwrap();
            assert_eq!(argv[0], "eslint");
            assert!(argv.join(" ").len() < SHOWN + 64);
        });
    }

    #[test]
    fn shortened_commands_stay_different() {
        let short = |first: &str, last: &str| {
            let mut argv = vec![first.to_owned()];
            argv.extend((0..1000).map(|i| format!("src/file{i:04}.ts")));
            argv.push(last.into());
            shorten(&mut argv);
            argv
        };
        let a = short("eslint", "a.ts");
        assert_eq!(a, short("eslint", "a.ts"));
        // Same beginning, number of words and size.
        assert_ne!(a, short("eslint", "b.ts"));
        let last = a.last().unwrap();
        assert!(
            last.starts_with("... 7") && last.contains(" more, 1"),
            "{last}"
        );

        let mut fits = vec!["npm".to_owned(), "x".repeat(SHOWN - 5)];
        let same = fits.clone();
        shorten(&mut fits);
        assert_eq!(fits, same);
        let mut script = vec!["bash".to_owned(), "-c".into(), "x".repeat(5000)];
        shorten(&mut script);
        assert_eq!(script[..2], ["bash", "-c"]);
        assert!(
            script[2].starts_with("... 1 more, 4.9 KB, "),
            "{}",
            script[2]
        );
    }

    #[test]
    fn parked_cancelled_and_refused() {
        run(async {
            for (event, code) in [
                (
                    Event::Parked {
                        id: "a1".into(),
                        position: 1,
                        reason: "waiting for a heavy slot".into(),
                    },
                    75,
                ),
                (Event::Cancelled { id: "a1".into() }, 130),
            ] {
                let (client, _daemon) = serve(|mut d| async move {
                    d.request().await;
                    d.ok(event).await;
                });
                assert_eq!(leaves(turn("x", vec![client]).await), code);
            }
            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
                d.refuse("weight 9 is more than the 2 heavy slots here")
                    .await;
            });
            let e = turn("--weight 9 x", vec![client]).await.err().unwrap();
            assert!(e.to_string().contains("heavy slots here"));
        });
    }

    #[test]
    fn no_daemon_means_no_waiting() {
        run(async {
            assert_eq!(lease_id(turn("x", vec![]).await), None);
            // One that hangs up without a word is no better.
            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
            });
            assert_eq!(lease_id(turn("x", vec![client]).await), None);
        });
    }

    #[test]
    fn a_restarted_daemon_is_asked_again() {
        run(async {
            let (first, _d1) = serve(|mut d| async move {
                d.request().await;
                d.ok(queued(3, "waiting for memory: needs 2.0 GB")).await;
            });
            let (second, _d2) = serve(|mut d| async move {
                d.request().await;
                d.ok(granted()).await;
            });
            let turn = turn("x", vec![first, second]).await;
            assert_eq!(lease_id(turn).as_deref(), Some("a1"));
        });
    }

    #[test]
    fn only_news_is_shown() {
        let mut line = Line::default();
        for (position, reason, shown) in [
            (2, "waiting for memory: needs 2.0 GB, 1.1 GB free", true),
            (2, "waiting for memory: needs 2.0 GB, 1.2 GB free", false),
            (1, "waiting for memory: needs 2.0 GB, 1.2 GB free", true),
            (1, "waiting for a heavy slot", true),
        ] {
            assert_eq!(line.news("a1", position, reason).is_some(), shown);
        }
    }

    #[test]
    fn an_offloaded_job_ends_with_its_own_code() {
        run(async {
            let (client, daemon) = serve(|mut d| async move {
                let spec = is_offload(&mut d).await;
                d.ok(Event::Started {
                    id: "a1".into(),
                    node: "linuxbox".into(),
                })
                .await;
                d.w.bytes(Kind::Stdout, b"").await.unwrap();
                d.ok(Event::Finished {
                    job: Box::new(Job {
                        state: State::Exited,
                        outcome: Some(Outcome {
                            code: 3,
                            ..Outcome::default()
                        }),
                        ..fake::job("a1", "x")
                    }),
                })
                .await;
                spec
            });
            let line = "--offload --where tool=node --pull dist/** x";
            assert_eq!(leaves(turn(line, vec![client]).await), 3);
            let spec = daemon.await.unwrap();
            assert_eq!(spec.require.tools, ["node"]);
            assert_eq!(spec.pull, ["dist/**"]);
            let allowed = Config::default().fleet.env_pass;
            assert!(spec.env.iter().all(|(k, _)| allowed.contains(k)));
        });
    }

    #[test]
    fn nothing_started_elsewhere_so_it_runs_here() {
        run(async {
            let (first, _d1) = serve(|mut d| async move {
                is_offload(&mut d).await;
                let reason = "no hub".into();
                d.ok(Event::Local { reason }).await;
            });
            let (second, daemon) = serve(|mut d| async move {
                let (spec, _) = is_lease(&mut d).await;
                d.ok(granted()).await;
                spec
            });
            let turn = turn("--offload --pull a x", vec![first, second]).await;
            assert_eq!(lease_id(turn).as_deref(), Some("a1"));
            assert!(daemon.await.unwrap().pull.is_empty());
        });
    }

    #[test]
    fn a_job_that_may_have_started_is_not_run_again() {
        run(async {
            for (event, refuse) in [
                (Some(queued(1, "waiting for a machine")), false),
                (None, false),
                (None, true),
            ] {
                let (first, _d1) = serve(move |mut d| async move {
                    d.request().await;
                    if let Some(e) = event {
                        d.ok(e).await;
                    }
                    if refuse {
                        d.refuse("the hub is confused").await;
                    }
                });
                let (second, mut unused) = pair();
                let turn = turn("--offload x", vec![first, second]).await;
                assert_eq!(leaves(turn), 76);
                assert!(unused.closed().await, "no lease was asked for");
            }
        });
    }

    #[test]
    fn where_also_holds_for_this_machine() {
        run(async {
            let e = turn("--offload --where os=plan9 x", vec![]).await;
            let e = e.err().unwrap().to_string();
            assert!(e.contains("os=plan9"), "{e}");
            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
                sleep(Duration::from_millis(20)).await;
                let reason = "no machine was free".into();
                d.ok(Event::Local { reason }).await;
            });
            let line = "--offload --where os=plan9 --max-wait 10ms x";
            assert_eq!(leaves(turn(line, vec![client]).await), 75);
            let here = format!("--offload --where os={} x", env::consts::OS);
            assert_eq!(lease_id(turn(&here, vec![]).await), None);
        });
    }

    #[test]
    fn waiting_too_long_for_another_machine_parks_here() {
        run(async {
            let (first, d1) = serve(|mut d| async move {
                let request = d.request().await;
                d.ok(queued(4, "waiting for a machine")).await;
                sleep(Duration::from_millis(60)).await;
                let reason = "no machine was free".into();
                d.ok(Event::Local { reason }).await;
                request
            });
            let (second, d2) = serve(|mut d| async move {
                let (_, max_wait) = is_lease(&mut d).await;
                d.ok(Event::Parked {
                    id: "b1".into(),
                    position: 1,
                    reason: "waiting for a heavy slot".into(),
                })
                .await;
                max_wait
            });
            let turn = turn("--offload --max-wait 50ms x", vec![first, second]).await;
            assert_eq!(leaves(turn), 75);
            let Request::Offload { max_wait_ms, .. } = d1.await.unwrap() else {
                panic!("not an offload")
            };
            assert!((1..=50).contains(&max_wait_ms.unwrap()));
            assert_eq!(d2.await.unwrap(), Some(0));
        });
    }

    #[test]
    fn a_program_that_is_not_there() {
        let e = |words: &[&str]| {
            let command: Vec<OsString> = words.iter().map(OsString::from).collect();
            cannot_start(&command, &ErrorKind::NotFound.into()).to_string()
        };
        assert!(e(&["npm", "test"]).starts_with("cannot start \"npm\": "));
        assert!(e(&["npm test"]).contains("each word by itself"));
    }
}
