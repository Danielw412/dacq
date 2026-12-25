//! One instance of the pipe always listens. A client that comes while it is taken gets "busy" and tries
//! again; "not found" only ever means that no daemon runs.

use std::{
    io,
    mem::replace,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    ptr::null_mut,
    time::Duration,
};

use sha2::{Digest, Sha256};
use tokio::{
    net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions},
    time::{Instant, sleep},
};
use windows_sys::Win32::{
    Foundation::{ERROR_ACCESS_DENIED, ERROR_PIPE_BUSY, LocalFree},
    Security::{
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
            GetSecurityInfo, SDDL_REVISION_1, SE_KERNEL_OBJECT,
        },
        GetTokenInformation, OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES, TOKEN_QUERY,
        TOKEN_USER, TokenUser,
    },
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

use super::Stream;
use crate::config::Paths;

/// How long a client puts up with a daemon that is there but does not accept.
const PATIENCE: Duration = Duration::from_secs(5);

pub struct Listener {
    name: String,
    next: NamedPipeServer,
}

impl Listener {
    pub async fn bind(paths: &Paths) -> io::Result<Listener> {
        let name = name(paths)?;
        let next = listen(&name, true).map_err(|e| match e.raw_os_error() {
            // How Windows says that the name is taken.
            Some(e) if e == ERROR_ACCESS_DENIED as i32 => io::ErrorKind::AddrInUse.into(),
            _ => e,
        })?;
        Ok(Listener { name, next })
    }

    pub async fn accept(&mut self) -> io::Result<Stream> {
        self.next.connect().await?;
        // Before the connected one can be closed, so that the name never disappears. If this fails, the
        // client stays in `next` for another try.
        let next = listen(&self.name, false)?;
        Ok(Box::new(replace(&mut self.next, next)))
    }
}

/// Creates an instance that only this user can open. Tokio refuses remote clients by default.
fn listen(name: &str, first: bool) -> io::Result<NamedPipeServer> {
    let sid = user_sid()?;
    let sddl = wide(&format!("O:{sid}D:P(A;;GA;;;{sid})"));
    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        ..Default::default()
    };
    // SAFETY: `sddl` ends in a zero, and the result pointer is writable. The size is optional.
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut attributes.lpSecurityDescriptor,
            null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `attributes` is complete and outlives the call, as does the descriptor in it.
    let server = unsafe {
        ServerOptions::new()
            .first_pipe_instance(first)
            .create_with_security_attributes_raw(name, (&raw mut attributes).cast())
    };
    // SAFETY: the conversion allocated it with LocalAlloc, and nothing uses it any more.
    unsafe { LocalFree(attributes.lpSecurityDescriptor) };
    server
}

pub async fn connect(paths: &Paths) -> io::Result<Stream> {
    let name = name(paths)?;
    let deadline = Instant::now() + PATIENCE;
    loop {
        match ClientOptions::new().open(&name) {
            Ok(client) if owner(&client)? == user_sid()? => return Ok(Box::new(client)),
            // Any user can create a pipe of any name, and we are about to send it an environment.
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("{name} belongs to another user"),
                ));
            }
            Err(e) if e.raw_os_error() != Some(ERROR_PIPE_BUSY as i32) => return Err(e),
            Err(_) if Instant::now() > deadline => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the daemon does not answer",
                ));
            }
            Err(_) => sleep(Duration::from_millis(10)).await,
        }
    }
}

pub fn endpoint(paths: &Paths) -> String {
    name(paths).unwrap_or_else(|e| format!("unknown pipe: {e}"))
}

fn name(paths: &Paths) -> io::Result<String> {
    let sid = user_sid()?;
    Ok(match &paths.home {
        None => format!(r"\\.\pipe\dacq-{sid}"),
        Some(home) => {
            let home = home.to_string_lossy().to_lowercase();
            let hash = Sha256::digest(home.as_bytes());
            let hash: String = hash.iter().take(8).map(|b| format!("{b:02x}")).collect();
            format!(r"\\.\pipe\dacq-{sid}-{hash}")
        }
    })
}

fn user_sid() -> io::Result<String> {
    let mut token = null_mut();
    // SAFETY: the pseudo handle is always valid, and `token` is writable.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: just opened, and owned by nobody else.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    // A TOKEN_USER, and behind it the SID it points to, of at most 68 bytes. u64 aligns it.
    let mut buf = [0u64; 16];
    let mut len = 0;
    // SAFETY: the pointer and size describe `buf`, and `len` is writable.
    let ok = unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buf.as_mut_ptr().cast(),
            size_of_val(&buf) as u32,
            &mut len,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call filled the start of `buf` with a TOKEN_USER, whose SID lies in `buf` too.
    unsafe { sid_text((*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid) }
}

fn owner(pipe: &NamedPipeClient) -> io::Result<String> {
    let (mut sid, mut descriptor) = (null_mut(), null_mut());
    // SAFETY: the handle is open, the two result pointers are writable, and the others may be null.
    let e = unsafe {
        GetSecurityInfo(
            pipe.as_raw_handle(),
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut sid,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut descriptor,
        )
    };
    if e != 0 {
        return Err(io::Error::from_raw_os_error(e as i32));
    }
    // SAFETY: the call succeeded, so `sid` points into `descriptor`, which is freed only afterwards.
    let text = unsafe { sid_text(sid) };
    // SAFETY: the call allocated it with LocalAlloc, and nothing uses it any more.
    unsafe { LocalFree(descriptor) };
    text
}

/// # Safety
/// `sid` must point to a valid SID.
unsafe fn sid_text(sid: PSID) -> io::Result<String> {
    let mut text = null_mut();
    // SAFETY: the caller vouches for `sid`, and `text` is writable.
    if unsafe { ConvertSidToStringSidW(sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut out = String::new();
    let mut at = text;
    // SAFETY: `text` is a string that ends in a zero, and `at` never goes past that.
    while let c @ 1.. = unsafe { *at } {
        // "S-1-5-21-..." is ASCII.
        out.push(c as u8 as char);
        // SAFETY: as above.
        at = unsafe { at.add(1) };
    }
    // SAFETY: the conversion allocated it with LocalAlloc, and nothing uses it any more.
    unsafe { LocalFree(text.cast()) };
    Ok(out)
}

fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain([0]).collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[test]
    fn the_name_follows_the_user_and_the_home() {
        let real = Paths {
            home: None,
            ..Paths::under(Path::new(r"C:\x"))
        };
        assert!(endpoint(&real).starts_with(r"\\.\pipe\dacq-S-1-5-"));
        let at = |p| endpoint(&Paths::under(Path::new(p)));
        assert_ne!(at(r"C:\x"), endpoint(&real));
        assert_ne!(at(r"C:\x"), at(r"C:\y"));
        assert_eq!(at(r"C:\x"), at(r"c:\X"));
    }

    #[tokio::test]
    async fn no_client_sees_a_gap() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        let none = connect(&paths).await.err().unwrap();
        assert_eq!(none.kind(), io::ErrorKind::NotFound);

        let mut listener = Listener::bind(&paths).await.unwrap();
        let clients = async {
            let mut all = tokio::task::JoinSet::new();
            for i in 0..100u8 {
                let paths = paths.clone();
                all.spawn(async move {
                    for _ in 0..5 {
                        let mut s = connect(&paths).await.unwrap();
                        s.write_all(&[i]).await.unwrap();
                        assert_eq!(s.read_u8().await.unwrap(), i);
                        // The next client may come while this one's instance is being closed.
                    }
                });
            }
            while let Some(r) = all.join_next().await {
                r.unwrap();
            }
        };
        let server = async {
            loop {
                let mut s = listener.accept().await.unwrap();
                let b = s.read_u8().await.unwrap();
                s.write_u8(b).await.unwrap();
            }
        };
        tokio::select! { _ = clients => {}, _ = server => {} }
    }

    #[tokio::test]
    async fn a_client_that_leaves_at_once_does_not_stop_the_listener() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        let mut listener = Listener::bind(&paths).await.unwrap();
        for _ in 0..3 {
            drop(connect(&paths).await.unwrap());
            let mut gone = listener.accept().await.unwrap();
            assert_eq!(gone.read(&mut [0; 8]).await.unwrap(), 0);
        }
        let (client, server) = tokio::join!(connect(&paths), listener.accept());
        client.unwrap().write_all(b"hi").await.unwrap();
        let mut got = Vec::new();
        server.unwrap().read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"hi");
    }

    #[tokio::test]
    async fn a_dead_daemon_can_be_replaced_while_its_clients_still_hold_on() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        let listener = Listener::bind(&paths).await.unwrap();
        let taken = Listener::bind(&paths).await.err().unwrap();
        assert_eq!(taken.kind(), io::ErrorKind::AddrInUse);

        let _old_client = connect(&paths).await.unwrap();
        drop(listener);
        let none = connect(&paths).await.err().unwrap();
        assert_eq!(none.kind(), io::ErrorKind::NotFound);
        Listener::bind(&paths).await.unwrap();
    }

    #[tokio::test]
    async fn only_this_user_may_open_it() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        let _listener = Listener::bind(&paths).await.unwrap();
        // icacls does not read pipes, .NET does. Not as SDDL, which abbreviates some users.
        let script = format!(
            "$c = New-Object IO.Pipes.NamedPipeClientStream('.', '{}', 'InOut'); $c.Connect(5000); \
             $a = $c.GetAccessControl(); $sid = [Security.Principal.SecurityIdentifier]; \
             $a.GetOwner($sid).Value; $a.GetAccessRules($true, $true, $sid) | ForEach-Object {{ \
             $_.IdentityReference.Value + ' ' + $_.AccessControlType }}",
            endpoint(&paths).trim_start_matches(r"\\.\pipe\")
        );
        let out = tokio::process::Command::new("powershell")
            .args(["-NoProfile", "-Command", &script])
            .output()
            .await
            .unwrap();
        let sid = user_sid().unwrap();
        let got = String::from_utf8_lossy(&out.stdout);
        let got: Vec<_> = got.lines().collect();
        let only = format!("{sid} Allow");
        assert_eq!(got, [sid, only], "{out:?}");
    }
}
