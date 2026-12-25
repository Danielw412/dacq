use std::{
    fs::{self, DirBuilder, File, OpenOptions, Permissions, TryLockError},
    io::{self, ErrorKind},
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
        },
    },
    path::{Path, PathBuf},
};

use tokio::net::{UnixListener, UnixStream};

use super::Stream;
use crate::config::Paths;

const NAME: &str = "dacq.sock";
/// What fits in sockaddr_un on Linux; macOS and the BSDs have 4 bytes less.
const MAX_PATH: usize = if cfg!(target_os = "linux") { 107 } else { 103 };

pub struct Listener {
    socket: UnixListener,
    path: PathBuf,
    /// Locked for as long as the daemon lives. The kernel releases it even after a crash, so a socket
    /// without a lock is stale, and only one of two daemons that start together can get it.
    lock: File,
}

impl Listener {
    pub async fn bind(paths: &Paths) -> io::Result<Listener> {
        let dir = &paths.run;
        DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        // It may have existed before. This fails if the directory is somebody else's.
        fs::set_permissions(dir, Permissions::from_mode(0o700))?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(dir.join("dacq.lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    ErrorKind::AddrInUse,
                    "a dacq daemon is already running",
                ));
            }
            Err(TryLockError::Error(e)) => return Err(e),
        }
        let path = dir.join(NAME);
        match fs::remove_file(&path) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let (_dir, short) = short_path(dir)?;
        let socket = UnixListener::bind(short)?;
        fs::set_permissions(&path, Permissions::from_mode(0o600))?;
        Ok(Listener { socket, path, lock })
    }

    pub async fn accept(&mut self) -> io::Result<Stream> {
        let (stream, _) = self.socket.accept().await?;
        Ok(Box::new(stream))
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        // Still locked, so this cannot be the socket of a daemon that follows us.
        let _ = fs::remove_file(&self.path);
        // Closing is not enough: a child that is just being forked has a copy for a moment.
        let _ = self.lock.unlock();
    }
}

pub async fn connect(paths: &Paths) -> io::Result<Stream> {
    let (_dir, path) = short_path(&paths.run)?;
    match UnixStream::connect(path).await {
        Ok(s) => Ok(Box::new(s)),
        // Refused: the socket of a daemon that crashed.
        Err(e) if e.kind() == ErrorKind::ConnectionRefused => Err(ErrorKind::NotFound.into()),
        Err(e) => Err(e),
    }
}

pub fn endpoint(paths: &Paths) -> String {
    paths.run.join(NAME).display().to_string()
}

/// A path to the socket that fits in a socket address. A longer one is reached through a file descriptor
/// of its directory, which Linux offers as a path for as long as it is open.
fn short_path(dir: &Path) -> io::Result<(Option<File>, PathBuf)> {
    let path = dir.join(NAME);
    if path.as_os_str().as_bytes().len() <= MAX_PATH || !cfg!(target_os = "linux") {
        return Ok((None, path));
    }
    let dir = File::open(dir)?;
    let path = Path::new("/proc/self/fd").join(dir.as_raw_fd().to_string());
    Ok((Some(dir), path.join(NAME)))
}
