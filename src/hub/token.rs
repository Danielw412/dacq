//! The secret that makes a machine part of the fleet.

use std::{fs, io::Write, path::Path};

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};

use crate::config::Paths;

/// 32 random bytes in hex. It has no Debug or Display, so that it cannot end up in a message by accident.
#[derive(Clone)]
pub struct Token([u8; Token::LEN]);

impl Token {
    pub const LEN: usize = 64;

    pub fn generate() -> Result<Token> {
        let mut raw = [0u8; Token::LEN / 2];
        getrandom::fill(&mut raw).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
        Token::parse(&hex(&raw))
    }

    /// The error never repeats the text: it could be a token with a typo.
    pub fn parse(text: &str) -> Result<Token> {
        let text = text.trim().to_ascii_lowercase();
        match text.as_bytes().try_into() {
            Ok(t) if text.bytes().all(|b| b.is_ascii_hexdigit()) => Ok(Token(t)),
            _ => bail!(
                "that is not a fleet token: it must be {} hex digits",
                Token::LEN
            ),
        }
    }

    pub fn load(paths: &Paths) -> Result<Token> {
        let file = paths.token_file();
        let text = match fs::read_to_string(&file) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => bail!(
                "this machine has no fleet token; run `dacq token create` on one machine and \
                 `dacq token import` on the others"
            ),
            Err(e) => return Err(e).with_context(|| format!("cannot read {}", file.display())),
        };
        private(&file)?;
        Token::parse(&text).with_context(|| format!("in {}", file.display()))
    }

    /// Replaces the file in one step, so that nobody ever reads half a token or a readable file.
    pub fn store(&self, paths: &Paths) -> Result<()> {
        let file = paths.token_file();
        let new = file.with_extension(format!("new{}", std::process::id()));
        let write = || {
            fs::create_dir_all(&paths.config)?;
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let mut out = options.open(&new)?;
            out.write_all(&self.0)?;
            out.write_all(b"\n")?;
            fs::rename(&new, &file)
        };
        write().map_err(|e| {
            let _ = fs::remove_file(&new);
            anyhow::Error::new(e).context(format!("cannot write {}", file.display()))
        })
    }

    /// Tells tokens apart without giving one away.
    pub fn fingerprint(&self) -> String {
        hex(&Sha256::digest(self.0)[..4])
    }

    pub(super) fn bytes(&self) -> &[u8; Token::LEN] {
        &self.0
    }
}

#[cfg(unix)]
fn private(file: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if fs::metadata(file)?.permissions().mode() & 0o077 != 0 {
        bail!(
            "other users can read the fleet token; run `chmod 600 {0}`, and make a new token if \
             somebody may have seen it",
            file.display()
        );
    }
    Ok(())
}

/// The profile directory is already private to the user on Windows.
#[cfg(not(unix))]
fn private(_: &Path) -> Result<()> {
    Ok(())
}

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn survives_the_file_and_says_nothing_about_itself() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        let missing = Token::load(&paths).err().unwrap().to_string();
        assert!(missing.contains("dacq token create"), "{missing}");

        let token = Token::generate().unwrap();
        assert!(token.bytes() != Token::generate().unwrap().bytes());
        token.store(&paths).unwrap();
        assert!(Token::load(&paths).unwrap().bytes() == token.bytes());
        assert_eq!(fs::read_dir(&paths.config).unwrap().count(), 1);

        let text = String::from_utf8(token.bytes().to_vec()).unwrap();
        assert!(!text.contains(&token.fingerprint()));
        for wrong in [
            &text[1..],
            &format!("{text}0"),
            &text.replace(&text[..1], "x"),
            "",
        ] {
            let err = format!("{:#}", Token::parse(wrong).err().unwrap());
            assert!(wrong.is_empty() || !err.contains(wrong), "{err}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_readable_file_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        Token::generate().unwrap().store(&paths).unwrap();
        let mode = |m| fs::set_permissions(paths.token_file(), fs::Permissions::from_mode(m));
        let now = fs::metadata(paths.token_file()).unwrap().permissions();
        assert_eq!(now.mode() & 0o777, 0o600);
        mode(0o640).unwrap();
        let err = Token::load(&paths).err().unwrap().to_string();
        assert!(err.contains("chmod 600"), "{err}");
    }
}
