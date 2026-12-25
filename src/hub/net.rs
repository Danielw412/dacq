//! Connections between machines: who may connect, and how a dead peer is noticed.
//!
//! This is the part that faces the network. A stranger gets one look at 69 bytes and no answer.

use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize, de::IgnoredAny};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{Instant, sleep, timeout, timeout_at},
};

use super::{NetRequest, Token};
use crate::{
    proto::{self, Reply},
    wire::{Frame, Kind, MAX_CHUNK, MAX_JSON, Reader, Writer},
};

/// How often a connection with nothing to say proves that it is alive.
pub const HEARTBEAT: Duration = pace(5_000, 100);
/// A peer that was quiet for this long is gone. TCP alone would take many minutes to notice.
pub const SILENCE: Duration = pace(20_000, 2_000);
/// Longest pause between a node's attempts to reach the hub.
pub const RETRY_MAX: Duration = pace(10_000, 200);
/// Time to connect, and for a new connection to prove that it knows the token.
pub const HANDSHAKE: Duration = pace(5_000, 1_000);
/// Time for the last frames to leave after this side has hung up.
const LINGER: Duration = pace(5_000, 500);
/// Each waiting or running remote job uses one, and so does each node on the hub.
const MAX_CONNECTIONS: usize = if cfg!(test) { 40 } else { 256 };

/// This module's own tests run on a faster clock.
pub const fn pace(real_ms: u64, test_ms: u64) -> Duration {
    Duration::from_millis(if cfg!(test) { test_ms } else { real_ms })
}

// ---- Addresses ----

/// This machine's Tailscale addresses, IPv4 first.
pub fn tailnet() -> Vec<IpAddr> {
    // Connecting a UDP socket sends nothing: the system only picks the interface address it would use.
    // The targets are Tailscale's own service addresses, which exist on every tailnet.
    let source = |any: IpAddr, to: IpAddr| {
        let socket = UdpSocket::bind((any, 0)).ok()?;
        socket.connect((to, 53)).ok()?;
        Some(socket.local_addr().ok()?.ip())
    };
    let v4 = |to| source(Ipv4Addr::UNSPECIFIED.into(), IpAddr::V4(to));
    let ts4 = v4(Ipv4Addr::new(100, 100, 100, 100)).filter(|ip| in_tailnet(*ip));
    let service6 = Ipv6Addr::new(0xfd7a, 0x115c, 0xa1e0, 0, 0, 0, 0, 0x53);
    let ts6 = source(Ipv6Addr::UNSPECIFIED.into(), service6.into()).filter(|ip| in_tailnet(*ip));
    // Some mobile and home providers also hand out 100.64.0.0/10. Without a Tailscale IPv6 address as
    // proof, an address that leads to the public internet is taken for one of those.
    let carrier = ts6.is_none() && ts4 == v4(Ipv4Addr::new(192, 0, 2, 1));
    ts4.filter(|_| !carrier).into_iter().chain(ts6).collect()
}

/// 100.64.0.0/10 or fd7a:115c:a1e0::/48.
fn in_tailnet(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.octets()[0] == 100 && ip.octets()[1] & 0xc0 == 64,
        IpAddr::V6(ip) => ip.segments()[..3] == [0xfd7a, 0x115c, 0xa1e0],
    }
}

pub async fn bind(ip: IpAddr, port: u16) -> Result<TcpListener> {
    ensure!(
        ip.is_loopback() || in_tailnet(ip),
        "refusing to listen on {ip}: it is not a Tailscale address"
    );
    let at = SocketAddr::new(ip, port);
    TcpListener::bind(at)
        .await
        .with_context(|| format!("cannot listen on {at}"))
}

// ---- Accepting ----

/// Serves until dropped. Every conversation ends with it.
pub async fn serve<F>(
    listener: TcpListener,
    token: &Token,
    handle: impl Fn(NetRequest, Link) -> F + Clone + Send + 'static,
) where
    F: Future<Output = ()> + Send + 'static,
{
    let expected = Sha256::digest(hello(token)).into();
    let loopback = listener.local_addr().is_ok_and(|a| a.ip().is_loopback());
    let mut open = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            Some(_) = open.join_next() => continue,
            a = listener.accept() => a,
        };
        let Ok((mut stream, peer)) = accepted else {
            sleep(HEARTBEAT).await; // such as too many open files
            continue;
        };
        // Linux also accepts packets for the Tailscale address that arrive on another interface.
        let known = if loopback {
            peer.ip().is_loopback()
        } else {
            in_tailnet(peer.ip())
        };
        if !known || open.len() >= MAX_CONNECTIONS {
            continue;
        }
        let handle = handle.clone();
        open.spawn(async move {
            if !admit(&mut stream, &expected).await {
                return;
            }
            let mut link = Link::new(stream);
            match link.request().await {
                Ok(request) => handle(request, link).await,
                Err(e) => link.refuse(&format!("{e:#}")).await,
            }
        });
    }
}

const HELLO: usize = 5 + Token::LEN;

/// The first frame of every connection. Its length is fixed, so exactly this much is read from a
/// stranger.
fn hello(token: &Token) -> [u8; HELLO] {
    let mut frame = [0; HELLO];
    frame[0] = Kind::Data as u8;
    frame[4] = Token::LEN as u8;
    frame[5..].copy_from_slice(token.bytes());
    frame
}

async fn admit(stream: &mut TcpStream, expected: &[u8; 32]) -> bool {
    let mut got = [0; HELLO];
    let read = timeout(HANDSHAKE, stream.read_exact(&mut got)).await;
    matches!(read, Ok(Ok(_))) && same(&Sha256::digest(got).into(), expected)
}

/// Takes the same time wherever the first difference is.
fn same(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let diff = a.iter().zip(b).fold(0, |d, (a, b)| d | (a ^ b));
    std::hint::black_box(diff) == 0
}

/// Follows the token. The version comes first so that it can be read when the request cannot.
#[derive(Serialize, Deserialize)]
struct Call<T> {
    version: u32,
    request: T,
}

// ---- Connecting ----

/// Connects, proves who we are, and asks.
pub async fn dial(addr: &str, token: &Token, request: &NetRequest) -> Result<Link> {
    let stream = timeout(HANDSHAKE, TcpStream::connect(addr))
        .await
        .map_err(|_| anyhow::anyhow!("no answer from {addr}"))?
        .with_context(|| format!("cannot reach {addr}"))?;
    let (local, peer) = (stream.local_addr()?.ip(), stream.peer_addr()?.ip());
    ensure!(
        may_see_token(local, peer, &tailnet()),
        "{addr} is not reached through Tailscale; is it running?"
    );
    let link = Link::new(stream);
    link.tx.frame(Kind::Data, token.bytes().to_vec()).await?;
    link.tx
        .send(&Call {
            version: proto::VERSION,
            request,
        })
        .await?;
    Ok(link)
}

/// With Tailscale down, its addresses and names lead to whatever network this laptop is on. The token
/// must not go there.
fn may_see_token(local: IpAddr, peer: IpAddr, ours: &[IpAddr]) -> bool {
    peer.is_loopback() || (in_tailnet(peer) && ours.contains(&local))
}

// ---- Conversations ----

// These two frames belong to the connection itself; no message of a conversation looks like them.
const ALIVE: &[u8] = br#""alive""#;
const BYE: &[u8] = br#""bye""#;

/// An admitted connection. Both sides send a sign of life when they have nothing else to say. Dropping
/// it says goodbye, so the peer can tell a decision from an accident.
pub struct Link {
    pub tx: Tx,
    pub rx: Rx,
    _open: oneshot::Sender<()>,
}

/// Sending waits while the peer is slow; at most a few chunks are held here.
#[derive(Clone)]
pub struct Tx(mpsc::Sender<Frame>);

pub struct Rx {
    reader: Reader<OwnedReadHalf>,
    /// Set while a frame is awaited. It survives a cancelled `recv`.
    deadline: Option<Instant>,
}

impl Link {
    fn new(stream: TcpStream) -> Link {
        let _ = stream.set_nodelay(true);
        let (read, write) = stream.into_split();
        let (tx, frames) = mpsc::channel(2);
        let (_open, closed) = oneshot::channel::<()>();
        tokio::spawn(async move {
            tokio::select! {
                _ = send_all(write, frames) => {}
                // A peer that stopped reading must not keep the socket open.
                _ = async { let _ = closed.await; sleep(LINGER).await } => {}
            }
        });
        Link {
            tx: Tx(tx),
            rx: Rx {
                reader: Reader::new(read),
                deadline: None,
            },
            _open,
        }
    }

    async fn request(&mut self) -> Result<NetRequest> {
        let frame = self.rx.recv().await?.context("no request")?;
        let Call { version, .. } = frame.json::<Call<IgnoredAny>>()?;
        ensure!(
            version == proto::VERSION,
            "this machine speaks version {} and the other one version {version}; update dacq on both",
            proto::VERSION
        );
        Ok(frame.json::<Call<NetRequest>>()?.request)
    }

    /// Answers with an error and ends the conversation.
    pub async fn refuse(self, why: &str) {
        let _ = timeout(SILENCE, self.tx.send(&Reply::<()>::Err(why.into()))).await;
        self.finish().await;
    }

    /// Lets the peer hang up first. Closing a socket with unread input resets it, which can destroy
    /// the last frames on their way.
    pub async fn finish(mut self) {
        while let Ok(Some(_)) = self.rx.recv().await {}
    }
}

async fn send_all(write: OwnedWriteHalf, mut frames: mpsc::Receiver<Frame>) -> io::Result<()> {
    let mut out = Writer::new(write);
    loop {
        match timeout(HEARTBEAT, frames.recv()).await {
            Ok(Some(f)) => out.frame(f.kind, &f.body).await?,
            Ok(None) => return out.frame(Kind::Json, BYE).await,
            Err(_) => out.frame(Kind::Json, ALIVE).await?,
        }
    }
}

impl Tx {
    pub async fn send<T: Serialize>(&self, message: &T) -> io::Result<()> {
        let body = serde_json::to_vec(message)?;
        if body.len() > MAX_JSON {
            return Err(io::Error::other("the message is too long to send"));
        }
        self.push(Kind::Json, body).await
    }

    /// Bytes of any length, or an End frame.
    pub async fn frame(&self, kind: Kind, body: Vec<u8>) -> io::Result<()> {
        if body.len() <= MAX_CHUNK {
            return self.push(kind, body).await;
        }
        for chunk in body.chunks(MAX_CHUNK) {
            self.push(kind, chunk.to_vec()).await?;
        }
        Ok(())
    }

    async fn push(&self, kind: Kind, body: Vec<u8>) -> io::Result<()> {
        let gone = |_| io::Error::new(io::ErrorKind::BrokenPipe, "the connection was lost");
        self.0.send(Frame { kind, body }).await.map_err(gone)
    }
}

impl Rx {
    /// The next frame. None means that the peer hung up on purpose, an error that it is lost.
    /// Cancel safe.
    pub async fn recv(&mut self) -> io::Result<Option<Frame>> {
        loop {
            let deadline = *self
                .deadline
                .get_or_insert_with(|| Instant::now() + SILENCE);
            let frame = match timeout_at(deadline, self.reader.next()).await {
                Ok(f) => f?.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::UnexpectedEof, "the connection was lost")
                })?,
                Err(_) => {
                    let quiet = format!("no sign of life for {} s", SILENCE.as_secs());
                    return Err(io::Error::new(io::ErrorKind::TimedOut, quiet));
                }
            };
            self.deadline = None;
            match &frame.body[..] {
                ALIVE if frame.kind == Kind::Json => {}
                BYE if frame.kind == Kind::Json => return Ok(None),
                _ => return Ok(Some(frame)),
            }
        }
    }

    /// The next message, unwrapped from its [`Reply`].
    pub async fn reply<T: serde::de::DeserializeOwned>(&mut self) -> Result<T> {
        let frame = self.recv().await?.context("it hung up")?;
        frame.json::<Reply<T>>()?.into()
    }
}

/// Sends everything `from` yields. The caller ends the stream once it knows that it is complete.
pub async fn send_stream(tx: &Tx, mut from: impl AsyncRead + Unpin) -> Result<()> {
    loop {
        let mut body = Vec::with_capacity(MAX_CHUNK);
        if from.read_buf(&mut body).await? == 0 {
            return Ok(());
        }
        tx.frame(Kind::Data, body).await?;
    }
}

/// Writes a stream to `to`, up to its End frame.
pub async fn receive_stream(
    rx: &mut Rx,
    mut to: impl AsyncWrite + Unpin,
    limit: u64,
) -> Result<()> {
    let mut left = limit;
    loop {
        let frame = rx.recv().await?.context("the stream was cut short")?;
        match frame.kind {
            Kind::Data => {
                left = left
                    .checked_sub(frame.body.len() as u64)
                    .with_context(|| format!("more than {} to copy", crate::config::Size(limit)))?;
                // A consumer may stop early, such as before the padding of a tar.
                let _ = to.write_all(&frame.body).await;
            }
            Kind::End => return Ok(()),
            Kind::Json => match frame.json()? {
                Reply::<IgnoredAny>::Err(e) => bail!(e),
                Reply::Ok(_) => bail!("a message in the middle of a stream"),
            },
            _ => bail!("output in the middle of a stream"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_tailscale_and_loopback_addresses_are_used() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        for yes in ["100.64.0.0", "100.127.255.255", "fd7a:115c:a1e0::1"] {
            assert!(in_tailnet(ip(yes)), "{yes}");
        }
        for no in [
            "100.63.255.255",
            "100.128.0.0",
            "192.168.1.5",
            "0.0.0.0",
            "::",
            "fd7a:115c:a1e1::1",
            "::ffff:100.64.0.1",
        ] {
            assert!(!in_tailnet(ip(no)), "{no}");
            let refused = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(bind(ip(no), 0));
            assert!(
                refused.unwrap_err().to_string().contains("refusing"),
                "{no}"
            );
        }
        assert!(tailnet().into_iter().all(in_tailnet));
    }

    #[test]
    fn digests_are_compared_in_full() {
        let a = [7; 32];
        assert!(same(&a, &a));
        for i in 0..32 {
            let mut b = a;
            b[i] ^= 0x80;
            assert!(!same(&a, &b));
        }
    }

    #[test]
    fn the_token_stays_away_from_other_networks() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        let ours = [ip("100.64.0.1"), ip("fd7a:115c:a1e0::1")];
        for (local, peer, ours, want) in [
            ("127.0.0.1", "127.0.0.1", &[][..], true),
            ("100.64.0.1", "100.64.0.2", &ours, true),
            ("fd7a:115c:a1e0::1", "fd7a:115c:a1e0::2", &ours, true),
            // Tailscale is down: its addresses go to the router of a café.
            ("192.168.1.5", "100.64.0.2", &[], false),
            ("192.168.1.5", "100.64.0.2", &ours, false),
            // So does its name, to an address of the café's choice.
            ("192.168.1.5", "192.168.1.1", &[], false),
            ("192.168.1.5", "192.168.1.1", &ours, false),
            // A provider that uses the same range as Tailscale.
            ("100.80.0.1", "100.64.0.2", &[], false),
        ] {
            let got = may_see_token(ip(local), ip(peer), ours);
            assert_eq!(got, want, "{local} to {peer}");
        }
    }
}
