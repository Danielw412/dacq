//! Framing for every dacq connection: Unix sockets, named pipes and TCP.
//!
//! A frame is one kind byte, a big-endian u32 length, and that many bytes. JSON carries messages; the
//! other kinds carry bytes as they are, so output is never encoded or copied through strings.

use std::io;

use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Largest JSON message. An environment of a submitted job is the biggest thing in one.
pub const MAX_JSON: usize = 1 << 20;
/// Largest chunk of bytes. Writers split longer data.
pub const MAX_CHUNK: usize = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Json = 0,
    Stdout = 1,
    Stderr = 2,
    /// Pack and tar streams.
    Data = 3,
    /// Ends a sequence of the others. Empty.
    End = 4,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    pub kind: Kind,
    pub body: Vec<u8>,
}

impl Frame {
    pub fn json<T: DeserializeOwned>(&self) -> io::Result<T> {
        if self.kind != Kind::Json {
            return Err(bad(format!("expected a message, got {:?}", self.kind)));
        }
        serde_json::from_slice(&self.body).map_err(|e| bad(format!("bad message: {e}")))
    }
}

/// Reads frames. `next` is cancel safe: dropped in a `select!`, it loses nothing.
pub struct Reader<R> {
    inner: R,
    buf: Vec<u8>,
}

impl<R: AsyncRead + Unpin> Reader<R> {
    pub fn new(inner: R) -> Self {
        Reader {
            inner,
            buf: Vec::new(),
        }
    }

    /// The next frame, or None if the peer closed between frames.
    pub async fn next(&mut self) -> io::Result<Option<Frame>> {
        loop {
            if let Some(f) = self.take()? {
                return Ok(Some(f));
            }
            self.buf.reserve(4096);
            if self.inner.read_buf(&mut self.buf).await? == 0 {
                return if self.buf.is_empty() {
                    Ok(None)
                } else {
                    Err(io::ErrorKind::UnexpectedEof.into())
                };
            }
        }
    }

    /// The next message. The peer closing instead is an error.
    pub async fn message<T: DeserializeOwned>(&mut self) -> io::Result<T> {
        match self.next().await? {
            Some(f) => f.json(),
            None => Err(io::ErrorKind::UnexpectedEof.into()),
        }
    }

    fn take(&mut self) -> io::Result<Option<Frame>> {
        let Some((head, _)) = self.buf.split_first_chunk::<5>() else {
            return Ok(None);
        };
        let kind = match head[0] {
            0 => Kind::Json,
            1 => Kind::Stdout,
            2 => Kind::Stderr,
            3 => Kind::Data,
            4 => Kind::End,
            k => return Err(bad(format!("unknown frame kind {k}; is this dacq?"))),
        };
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let max = match kind {
            Kind::Json => MAX_JSON,
            Kind::End => 0,
            _ => MAX_CHUNK,
        };
        if len > max {
            return Err(bad(format!(
                "{kind:?} frame of {len} bytes is over the limit"
            )));
        }
        if self.buf.len() < 5 + len {
            return Ok(None);
        }
        let rest = self.buf.split_off(5 + len);
        let mut body = std::mem::replace(&mut self.buf, rest);
        body.drain(..5);
        Ok(Some(Frame { kind, body }))
    }
}

/// Writes frames and flushes each. Not cancel safe: a dropped write can leave half a frame, so give
/// the writer to one task.
pub struct Writer<W> {
    inner: W,
}

impl<W: AsyncWrite + Unpin> Writer<W> {
    pub fn new(inner: W) -> Self {
        Writer { inner }
    }

    pub async fn message<T: Serialize>(&mut self, v: &T) -> io::Result<()> {
        let body = serde_json::to_vec(v)?;
        if body.len() > MAX_JSON {
            return Err(bad(format!(
                "message of {} bytes is over the limit",
                body.len()
            )));
        }
        self.frame(Kind::Json, &body).await
    }

    /// Sends bytes as one or more frames. Empty input sends nothing.
    pub async fn bytes(&mut self, kind: Kind, data: &[u8]) -> io::Result<()> {
        for chunk in data.chunks(MAX_CHUNK) {
            self.frame(kind, chunk).await?;
        }
        Ok(())
    }

    pub async fn end(&mut self) -> io::Result<()> {
        self.frame(Kind::End, &[]).await
    }

    /// One frame as it is. The caller keeps to the limit of its kind.
    pub(crate) async fn frame(&mut self, kind: Kind, body: &[u8]) -> io::Result<()> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(kind as u8);
        out.extend_from_slice(&(body.len() as u32).to_be_bytes());
        out.extend_from_slice(body);
        self.inner.write_all(&out).await?;
        self.inner.flush().await
    }
}

fn bad(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{Event, Reply, Request};

    fn run<F: Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn round_trip_through_a_tiny_pipe() {
        run(async {
            let (a, b) = tokio::io::duplex(7); // every frame arrives in pieces
            let big = vec![9u8; MAX_CHUNK + 3];
            let sent = big.clone();
            let task = tokio::spawn(async move {
                let mut w = Writer::new(a);
                w.message(&Request::Status).await.unwrap();
                w.bytes(Kind::Stdout, &sent).await.unwrap();
                w.bytes(Kind::Stderr, b"").await.unwrap();
                w.end().await.unwrap();
            });
            let mut r = Reader::new(b);
            assert_eq!(r.message::<Request>().await.unwrap(), Request::Status);
            let mut got = Vec::new();
            loop {
                let f = r.next().await.unwrap().unwrap();
                match f.kind {
                    Kind::Stdout => got.extend(f.body),
                    k => break assert_eq!(k, Kind::End),
                }
            }
            assert_eq!(got, big);
            assert_eq!(r.next().await.unwrap(), None);
            task.await.unwrap();
        });
    }

    #[test]
    fn a_cancelled_read_loses_nothing() {
        run(async {
            let (mut a, b) = tokio::io::duplex(64);
            let mut r = Reader::new(b);
            a.write_all(&[1, 0, 0]).await.unwrap();
            tokio::select! {
                biased;
                _ = r.next() => panic!("half a header is not a frame"),
                _ = tokio::task::yield_now() => {}
            }
            a.write_all(&[0, 2, b'h', b'i']).await.unwrap();
            let f = r.next().await.unwrap().unwrap();
            assert_eq!((f.kind, &f.body[..]), (Kind::Stdout, &b"hi"[..]));
        });
    }

    #[test]
    fn hostile_input_is_refused() {
        for (input, want) in [
            (&b"GET / HTTP/1.1\r\n"[..], "unknown frame kind"),
            (&[0, 0xff, 0xff, 0xff, 0xff][..], "over the limit"),
            (&[4, 0, 0, 0, 1, 0][..], "over the limit"),
            (&[1, 0, 0, 0, 9, b'x'][..], "unexpected end"),
        ] {
            let err = run(Reader::new(input).next()).unwrap_err().to_string();
            assert!(err.contains(want), "{input:?}: {err}");
        }
        let frame = Frame {
            kind: Kind::Stdout,
            body: b"{}".to_vec(),
        };
        assert!(frame.json::<Request>().is_err());
    }

    #[test]
    fn json_stays_readable_by_other_versions() {
        let e = Event::Granted { id: "a1".into() };
        assert_eq!(
            serde_json::to_string(&Reply::Ok(e)).unwrap(),
            r#"{"ok":{"event":"granted","id":"a1"}}"#
        );
        let old: Request = serde_json::from_str(
            r#"{"do":"submit","spec":{"argv":["x"],"dir":"/","from_the_future":1}}"#,
        )
        .unwrap();
        assert!(matches!(old, Request::Submit { spec } if spec.argv == ["x"]));
    }
}
