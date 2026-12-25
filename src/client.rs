//! Talks to the local daemon: one method per [`Request`], each on a connection of its own.

use std::{
    fmt,
    io::{self, ErrorKind},
    time::Duration,
};

use serde::de::DeserializeOwned;
use tokio::io::{ReadHalf, WriteHalf};

use crate::{
    config::Paths,
    ipc,
    proto::{Event, Fleet, Job, JobSpec, NodeStatus, Pause, Reply, Report, Request},
    wire::{Frame, Kind, Reader, Writer},
};

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why the daemon did not do what was asked.
#[derive(Debug)]
pub enum Error {
    /// There is no daemon. Commands then run without one.
    NotRunning,
    /// The connection failed or broke off.
    Lost(io::Error),
    /// The daemon said no, in its own words.
    Refused(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Error::NotRunning => write!(
                f,
                "the daemon is not running; start it with `dacq service install`, or `dacq daemon` \
                 in a terminal"
            ),
            Error::Lost(e) if e.kind() == ErrorKind::UnexpectedEof => {
                write!(f, "the daemon closed the connection")
            }
            Error::Lost(e) => write!(f, "no answer from the daemon: {e}"),
            Error::Refused(why) => write!(f, "{why}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Lost(e)
    }
}

/// A connection that has not been used yet.
pub struct Client {
    r: Reader<ReadHalf<ipc::Stream>>,
    w: Writer<WriteHalf<ipc::Stream>>,
}

impl Client {
    pub async fn connect(paths: &Paths) -> Result<Client> {
        match ipc::connect(paths).await {
            Ok(stream) => Ok(Client::new(stream)),
            Err(e) if e.kind() == ErrorKind::NotFound => Err(Error::NotRunning),
            Err(e) => Err(Error::Lost(e)),
        }
    }

    pub fn new(stream: ipc::Stream) -> Client {
        let (r, w) = tokio::io::split(stream);
        Client {
            r: Reader::new(r),
            w: Writer::new(w),
        }
    }

    pub async fn lease(mut self, spec: JobSpec, max_wait: Option<Duration>) -> Result<Lease> {
        let max_wait_ms = max_wait.map(|d| d.as_millis() as u64);
        self.w
            .message(&Request::Lease { spec, max_wait_ms })
            .await?;
        Ok(Lease(self))
    }

    pub async fn offload(mut self, spec: JobSpec, max_wait: Option<Duration>) -> Result<Offload> {
        let max_wait_ms = max_wait.map(|d| d.as_millis() as u64);
        self.w
            .message(&Request::Offload { spec, max_wait_ms })
            .await?;
        Ok(Offload(self))
    }

    pub async fn submit(self, spec: JobSpec) -> Result<Job> {
        self.ask(Request::Submit { spec }).await
    }

    /// Newest first, finished ones included.
    pub async fn jobs(self) -> Result<Vec<Job>> {
        self.ask(Request::Jobs).await
    }

    /// Resolves once the job is final.
    pub async fn wait(self, id: String) -> Result<Job> {
        self.ask(Request::Wait { id }).await
    }

    pub async fn logs(mut self, id: String, follow: bool, tail: Option<u32>) -> Result<Logs> {
        self.w.message(&Request::Logs { id, follow, tail }).await?;
        Ok(Logs(self))
    }

    pub async fn cancel(self, id: String) -> Result<Job> {
        self.ask(Request::Cancel { id }).await
    }

    pub async fn pause(
        self,
        length: Duration,
        reason: String,
        except_lock: Option<String>,
    ) -> Result<Pause> {
        let for_ms = length.as_millis() as u64;
        self.ask(Request::Pause {
            for_ms,
            reason,
            except_lock,
        })
        .await
    }

    /// What the pause was, if there was one.
    pub async fn resume(self) -> Result<Option<Pause>> {
        self.ask(Request::Resume).await
    }

    /// Jobs that end if the daemon stops.
    pub async fn tied(self) -> Result<Vec<Job>> {
        self.ask(Request::Tied).await
    }

    pub async fn status(self) -> Result<NodeStatus> {
        self.ask(Request::Status).await
    }

    /// None when this machine works alone.
    pub async fn fleet(self) -> Result<Option<Fleet>> {
        self.ask(Request::Fleet).await
    }

    async fn ask<T: DeserializeOwned>(mut self, request: Request) -> Result<T> {
        self.w.message(&request).await?;
        reply(&self.next().await?)
    }

    async fn next(&mut self) -> Result<Frame> {
        let frame = self.r.next().await?;
        frame.ok_or_else(|| Error::Lost(ErrorKind::UnexpectedEof.into()))
    }
}

fn reply<T: DeserializeOwned>(frame: &Frame) -> Result<T> {
    match frame.json()? {
        Reply::Ok(v) => Ok(v),
        Reply::Err(why) => Err(Error::Refused(why)),
    }
}

/// A place in line, then a slot. Dropping it tells the daemon that this process is gone.
pub struct Lease(Client);

impl Lease {
    /// Cancel safe.
    pub async fn next(&mut self) -> Result<Event> {
        reply(&self.0.next().await?)
    }

    /// Not cancel safe.
    pub async fn report(&mut self, report: Report) -> Result<()> {
        Ok(self.0.w.message(&report).await?)
    }
}

/// A job on its way to another machine. Dropping it cancels the job, which may have started by then: only
/// [`Event::Local`] says that it has not.
pub struct Offload(Client);

pub enum Progress {
    Event(Event),
    Output(Kind, Vec<u8>),
}

impl Offload {
    /// Cancel safe.
    pub async fn next(&mut self) -> Result<Progress> {
        let frame = self.0.next().await?;
        match frame.kind {
            Kind::Stdout | Kind::Stderr => Ok(Progress::Output(frame.kind, frame.body)),
            _ => reply(&frame).map(Progress::Event),
        }
    }
}

/// The output of a job the daemon ran.
pub struct Logs(Client);

impl Logs {
    /// The next piece, or None at the end.
    pub async fn next(&mut self) -> Result<Option<(Kind, Vec<u8>)>> {
        let frame = self.0.next().await?;
        match frame.kind {
            Kind::Stdout | Kind::Stderr => Ok(Some((frame.kind, frame.body))),
            Kind::End => Ok(None),
            // Only an error arrives as a message here.
            _ => reply::<()>(&frame).map(|()| None),
        }
    }
}

/// A daemon that follows a script, for the tests of everything that talks to one.
#[cfg(test)]
pub mod fake {
    use std::cell::RefCell;

    use tokio::{io::DuplexStream, task::JoinHandle};

    use super::*;

    /// The daemon's end of one connection.
    pub struct Peer {
        pub r: Reader<ReadHalf<DuplexStream>>,
        pub w: Writer<WriteHalf<DuplexStream>>,
    }

    impl Peer {
        pub async fn request(&mut self) -> Request {
            self.r.message().await.unwrap()
        }

        pub async fn ok<T: serde::Serialize>(&mut self, v: T) {
            self.w.message(&Reply::Ok(v)).await.unwrap();
        }

        pub async fn refuse(&mut self, why: &str) {
            let e: Reply<()> = Reply::Err(why.into());
            self.w.message(&e).await.unwrap();
        }

        /// Whether the client has closed the connection, or does so now.
        pub async fn closed(&mut self) -> bool {
            matches!(self.r.next().await, Ok(None))
        }
    }

    pub fn pair() -> (Client, Peer) {
        let (near, far) = tokio::io::duplex(1 << 16);
        let (r, w) = tokio::io::split(far);
        let peer = Peer {
            r: Reader::new(r),
            w: Writer::new(w),
        };
        (Client::new(Box::new(near)), peer)
    }

    /// Answers one connection.
    pub fn serve<F>(script: impl FnOnce(Peer) -> F) -> (Client, JoinHandle<F::Output>)
    where
        F: Future<Output: Send> + Send + 'static,
    {
        let (client, peer) = pair();
        (client, tokio::spawn(script(peer)))
    }

    /// Hands out these connections in order; after the last one, no daemon runs.
    pub fn dialer(clients: Vec<Client>) -> impl AsyncFn() -> Result<Client> {
        let clients = RefCell::new(clients.into_iter());
        async move || clients.borrow_mut().next().ok_or(Error::NotRunning)
    }

    pub fn run<F: Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f)
    }

    /// A running heavy job, to change where a test needs something else.
    pub fn job(id: &str, command: &str) -> Job {
        let spec = JobSpec {
            argv: command.split(' ').map(String::from).collect(),
            dir: "/home/me/shop".into(),
            ..JobSpec::default()
        };
        Job {
            state: crate::proto::State::Running,
            budget: 1 << 30,
            created_ms: 0,
            started_ms: Some(0),
            ..Job::new(id.into(), crate::proto::Class::Heavy, spec)
        }
    }

    pub fn node(name: &str, jobs: Vec<Job>) -> NodeStatus {
        NodeStatus {
            name: name.into(),
            version: "0.1.0".into(),
            os: "windows".into(),
            arch: "x86_64".into(),
            tools: vec![],
            accept_remote: false,
            addr: None,
            heavy_slots: 2,
            light_slots: 4,
            heavy_used: 1,
            light_used: 0,
            metrics: crate::proto::Metrics {
                cpus: 8,
                cpu_idle: Some(77.0),
                mem_total: Some(32 << 30),
                mem_available: Some(3 << 29),
                mem_pressure: None,
                temp: Some(61.6),
            },
            jobs,
            warm_repos: vec![],
            paused: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{fake::*, *};

    #[test]
    fn each_call_sends_its_request_and_reads_its_reply() {
        run(async {
            let (client, daemon) = serve(|mut d| async move {
                let request = d.request().await;
                d.ok(vec![job("a1", "npm test")]).await;
                request
            });
            assert_eq!(client.jobs().await.unwrap()[0].id, "a1");
            assert_eq!(daemon.await.unwrap(), Request::Jobs);

            let (client, daemon) = serve(|mut d| async move {
                let request = d.request().await;
                d.ok(None::<Fleet>).await;
                request
            });
            assert_eq!(client.fleet().await.unwrap(), None);
            assert_eq!(daemon.await.unwrap(), Request::Fleet);

            let (client, daemon) = serve(|mut d| async move {
                let request = d.request().await;
                d.ok(job("a1", "npm test")).await;
                request
            });
            client.cancel("a1".into()).await.unwrap();
            assert_eq!(daemon.await.unwrap(), Request::Cancel { id: "a1".into() });
        });
    }

    #[test]
    fn errors_can_be_told_apart() {
        run(async {
            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
                d.refuse("no job a1").await;
            });
            let e = client.wait("a1".into()).await.unwrap_err();
            assert!(matches!(&e, Error::Refused(why) if why == "no job a1"));

            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
            });
            let e = client.status().await.unwrap_err();
            assert_eq!(e.to_string(), "the daemon closed the connection");

            let home = tempfile::tempdir().unwrap();
            let e = Client::connect(&Paths::under(home.path())).await;
            assert!(matches!(e, Err(Error::NotRunning)));
        });
    }

    #[test]
    fn logs_end_with_an_end_or_an_error() {
        run(async {
            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
                d.w.bytes(Kind::Stdout, b"one\n").await.unwrap();
                d.w.bytes(Kind::Stderr, b"\xff").await.unwrap();
                d.w.end().await.unwrap();
            });
            let mut logs = client.logs("a1".into(), true, Some(5)).await.unwrap();
            assert_eq!(
                logs.next().await.unwrap(),
                Some((Kind::Stdout, b"one\n".to_vec()))
            );
            assert_eq!(
                logs.next().await.unwrap(),
                Some((Kind::Stderr, b"\xff".to_vec()))
            );
            assert_eq!(logs.next().await.unwrap(), None);

            let (client, _daemon) = serve(|mut d| async move {
                d.request().await;
                d.refuse("no output is kept for a1").await;
            });
            let mut logs = client.logs("a1".into(), false, None).await.unwrap();
            assert!(matches!(logs.next().await, Err(Error::Refused(_))));
        });
    }
}
