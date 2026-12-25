use std::io;

use super::Stream;
use crate::config::Paths;

pub struct Listener;

impl Listener {
    pub async fn bind(_: &Paths) -> io::Result<Listener> {
        Err(io::ErrorKind::Unsupported.into())
    }
    pub async fn accept(&mut self) -> io::Result<Stream> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

pub async fn connect(_: &Paths) -> io::Result<Stream> {
    Err(io::ErrorKind::NotFound.into())
}

pub fn endpoint(_: &Paths) -> String {
    String::new()
}
