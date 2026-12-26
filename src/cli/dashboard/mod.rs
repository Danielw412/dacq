//! A foreground, loopback-only viewer. Neither the daemon nor the hub speaks HTTP.

use std::{io, net::Ipv4Addr, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use lexopt::prelude::*;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    task::JoinSet,
    time::{Instant, timeout},
};

use super::{say, show};
use crate::config::Paths;

mod snapshot;
#[cfg(test)]
mod tests;

const HELP: &str = "\
Open a read-only dashboard on this computer. Ctrl-C stops it.

  dacq dashboard [--port PORT] [--no-open] [--demo]

By default, listen on 127.0.0.1:8787 and open the browser.
Use --no-open on a headless host, or --demo to try simulated data.
For private HTTPS access from other devices, run this on the same host
in a second terminal (adjust the port if needed):

  tailscale serve http://127.0.0.1:8787

Anyone allowed to reach it can see machine names, projects and job purposes.
";

const PAGE: &str = include_str!("index.html");

pub async fn main(mut args: lexopt::Parser) -> Result<i32> {
    let mut port = 8787u16;
    let mut open = true;
    let mut demo = false;
    while let Some(arg) = args.next()? {
        match arg {
            Short('h') | Long("help") => {
                show(HELP)?;
                return Ok(0);
            }
            Long("no-open") => open = false,
            Long("demo") => demo = true,
            Long("port") => port = args.value()?.parse()?,
            _ => return Err(arg.unexpected().into()),
        }
    }
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .await
        .with_context(|| format!("cannot listen on 127.0.0.1:{port}, try --port 8788"))?;
    let paths = if demo { None } else { Some(Paths::find()?) };
    let url = format!("http://{}/", listener.local_addr()?);
    show(&format!("{url}\n"))?;
    if open {
        open_browser(url);
    }
    serve(listener, paths).await?;
    Ok(0)
}

fn open_browser(url: String) {
    tokio::spawn(async move {
        #[cfg(windows)]
        let mut command = tokio::process::Command::new("rundll32.exe");
        #[cfg(windows)]
        command.arg("url.dll,FileProtocolHandler");
        #[cfg(unix)]
        let mut command = tokio::process::Command::new(if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        });
        if !command.arg(&url).status().await.is_ok_and(|s| s.success()) {
            say(format_args!("open {url} in your browser"));
        }
    });
}

struct Dashboard {
    page: String,
    paths: Option<Paths>,
    cache: Mutex<Option<Snapshot>>,
}

struct Snapshot {
    expires: Instant,
    json: Option<Arc<[u8]>>,
}

impl Dashboard {
    fn new(paths: Option<Paths>) -> Self {
        // The file itself is an offline demo. Only a live host enables the data request.
        let page = if paths.is_some() {
            PAGE.replacen("<body data-demo>", "<body>", 1)
        } else {
            PAGE.to_owned()
        };
        Self {
            page,
            paths,
            cache: Mutex::new(None),
        }
    }

    async fn data(&self, paths: &Paths) -> Option<Arc<[u8]>> {
        // Share even an in-flight read across viewers. There is no timer when nobody is looking.
        let mut cache = self.cache.lock().await;
        if let Some(last) = &*cache
            && Instant::now() < last.expires
        {
            return last.json.clone();
        }
        let json = timeout(Duration::from_secs(4), snapshot::read(paths))
            .await
            .ok()
            .and_then(Result::ok)
            .map(Arc::from);
        let expires = Instant::now() + Duration::from_secs(if json.is_some() { 4 } else { 1 });
        *cache = Some(Snapshot {
            expires,
            json: json.clone(),
        });
        json
    }

    async fn respond(&self, mut stream: TcpStream) -> io::Result<()> {
        match (request(&mut stream).await?, &self.paths) {
            (Some("/"), _) => send(&mut stream, "200 OK", "text/html", self.page.as_bytes()).await,
            (Some("/fleet.json"), Some(paths)) => match self.data(paths).await {
                Some(data) => send(&mut stream, "200 OK", "application/json", &data).await,
                None => {
                    send(
                        &mut stream,
                        "503 Service Unavailable",
                        "text/plain",
                        b"Unavailable",
                    )
                    .await
                }
            },
            _ => send(&mut stream, "404 Not Found", "text/plain", b"Not found").await,
        }
    }
}

async fn serve(listener: TcpListener, paths: Option<Paths>) -> io::Result<()> {
    let dashboard = Arc::new(Dashboard::new(paths));
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            Some(_) = clients.join_next() => continue,
            connection = listener.accept() => {
                let (stream, peer) = connection?;
                if !peer.ip().is_loopback() || clients.len() >= 16 {
                    continue;
                }
                let dashboard = dashboard.clone();
                clients.spawn(async move {
                    let _ = timeout(Duration::from_secs(8), dashboard.respond(stream)).await;
                });
            }
        }
    }
}

// One bounded GET, then close. Restrict Host to prevent DNS rebinding. Tailscale Serve
// can forward the original HTTPS name. No cross-origin requests or arbitrary paths.
async fn request(stream: impl AsyncRead + Unpin) -> io::Result<Option<&'static str>> {
    let mut reader = BufReader::new(stream.take(8192));
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let path = match line.as_str() {
        "GET / HTTP/1.1\r\n" => "/",
        "GET /fleet.json HTTP/1.1\r\n" => "/fleet.json",
        _ => return Ok(None),
    };
    let mut host = false;
    let mut dashboard = false;
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" {
            return Ok((host && (path == "/" || dashboard)).then_some(path));
        }
        let Some((key, value)) = line.split_once(':') else {
            return Ok(None);
        };
        if key.eq_ignore_ascii_case("host") {
            let name = value
                .trim()
                .split_once(':')
                .map_or(value.trim(), |(n, _)| n);
            if host || !(matches!(name, "127.0.0.1" | "localhost") || name.ends_with(".ts.net")) {
                return Ok(None);
            }
            host = true;
        }
        if key.eq_ignore_ascii_case("x-dacq") && value.trim() == "dashboard" {
            dashboard = true;
        }
    }
}

async fn send(stream: &mut TcpStream, status: &str, kind: &str, body: &[u8]) -> io::Result<()> {
    let headers = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\n\
         Content-Security-Policy: default-src 'none'; script-src 'unsafe-inline'; \
         style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.shutdown().await
}
