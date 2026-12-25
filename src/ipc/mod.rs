//! Connects local clients to the daemon: a Unix socket, or a named pipe on Windows. Only the current
//! user can connect.

use std::io;

use tokio::io::{AsyncRead, AsyncWrite};

use crate::config::Paths;

#[cfg_attr(unix, path = "unix.rs")]
#[cfg_attr(windows, path = "windows.rs")]
mod os;

pub trait Duplex: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Duplex for T {}

pub type Stream = Box<dyn Duplex>;

pub struct Listener(os::Listener);

impl Listener {
    /// Creates the endpoint. Replaces a stale socket, never a live one: a running daemon is
    /// `ErrorKind::AddrInUse`, also when two start at the same moment.
    pub async fn bind(paths: &Paths) -> io::Result<Listener> {
        os::Listener::bind(paths).await.map(Listener)
    }

    /// The next client. Cancel safe.
    pub async fn accept(&mut self) -> io::Result<Stream> {
        self.0.accept().await
    }
}

/// Connects to the daemon. `ErrorKind::NotFound` means none is running; clients then run commands
/// unqueued.
pub async fn connect(paths: &Paths) -> io::Result<Stream> {
    os::connect(paths).await
}

/// The address, for messages to people. It differs per DACQ_HOME, so tests never meet the real daemon.
pub fn endpoint(paths: &Paths) -> String {
    os::endpoint(paths)
}
