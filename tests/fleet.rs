//! `dacq hub` and `dacq token` as separate processes. What happens inside a fleet is tested in `src/hub`.

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::Path,
    process::{Child, Command, Output, Stdio},
    time::Duration,
};

fn dacq(home: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_dacq"));
    c.args(args).env("DACQ_HOME", home);
    c
}

fn token(home: &Path, args: &[&str], stdin: &str) -> (Option<i32>, String) {
    let mut child = dacq(home, &[&["token"], args].concat())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // It may not want any input, and be gone already.
    let _ = child.stdin.take().unwrap().write_all(stdin.as_bytes());
    let out: Output = child.wait_with_output().unwrap();
    let text = [out.stdout, out.stderr].concat();
    (out.status.code(), String::from_utf8(text).unwrap())
}

#[test]
fn a_token_reaches_the_second_machine_and_no_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (dir.path().join("a"), dir.path().join("b"));
    let (code, text) = token(&a, &["status"], "");
    assert_eq!(code, Some(1));
    assert!(text.contains("dacq token create"), "{text}");

    let (code, text) = token(&a, &["create"], "");
    assert_eq!(code, Some(0), "{text}");
    let file = a.join("config").join("fleet.token"); // compared with what is printed
    let secret = std::fs::read_to_string(&file).unwrap();
    let secret = secret.trim();
    assert_eq!(secret.len(), 64);
    assert!(!text.contains(secret));
    let file_name = file.display();
    let hint = match cfg!(windows) {
        true => format!("Get-Content \"{file_name}\" | ssh MACHINE dacq token import"),
        false => format!("ssh MACHINE dacq token import < \"{file_name}\""),
    };
    assert!(text.contains(&hint), "{text}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    // Another one would lock this machine out of its fleet.
    assert_eq!(token(&a, &["create"], "").0, Some(125));
    assert_eq!(std::fs::read_to_string(&file).unwrap().trim(), secret);

    // An argument ends up in shell histories and process lists; a message must not repeat it.
    for args in [
        &["import", secret][..],
        &[secret],
        &["import", "--token", secret],
    ] {
        let (code, text) = token(&b, args, "");
        assert_eq!(code, Some(125));
        assert!(!text.contains(secret), "{text}");
    }
    let (code, text) = token(&b, &["import"], &secret[1..]);
    assert_eq!(code, Some(125));
    assert!(
        text.contains("64 hex digits") && !text.contains(&secret[1..]),
        "{text}"
    );
    assert!(!b.join("config/fleet.token").exists());

    assert_eq!(token(&b, &["import"], &format!("{secret}\r\n")).0, Some(0));
    let print = |home| {
        let (code, text) = token(home, &["status"], "");
        assert_eq!(code, Some(0));
        assert!(!text.contains(secret));
        text.split("fingerprint is ").nth(1).unwrap()[..8].to_owned()
    };
    assert_eq!(print(&a), print(&b));
}

struct Hub(Child);

impl Drop for Hub {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn the_hub_needs_a_token_and_ignores_strangers() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("config")).unwrap();
    // A hub on a loopback address keeps everything on loopback.
    let config = "[fleet]\nhub = \"127.0.0.1:1\"\nhub_port = 0\n";
    std::fs::write(dir.path().join("config/config.toml"), config).unwrap();
    let refused = dacq(dir.path(), &["hub"]).output().unwrap();
    assert_eq!(refused.status.code(), Some(125));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("no fleet token"));

    assert_eq!(token(dir.path(), &["create"], "").0, Some(0));
    let child = dacq(dir.path(), &["hub"]).stderr(Stdio::piped()).spawn();
    let mut hub = Hub(child.unwrap());
    let mut line = String::new();
    let stderr = hub.0.stderr.take().unwrap();
    BufReader::new(stderr).read_line(&mut line).unwrap();
    let addr = line.trim().rsplit(' ').next().unwrap();
    assert!(addr.starts_with("127.0.0.1:"), "{line}");

    let ask = |token: &str| {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let request = br#"{"version":1,"request":{"do":"fleet"}}"#;
        let hello = [&[3, 0, 0, 0, 64], token.as_bytes()].concat();
        let ask = [&[0, 0, 0, 0, request.len() as u8][..], request].concat();
        let _ = stream.write_all(&[hello, ask].concat());
        let mut head = [0; 5];
        stream.read_exact(&mut head).ok()?;
        let mut body = vec![0; u32::from_be_bytes(head[1..].try_into().unwrap()) as usize];
        stream.read_exact(&mut body).ok()?;
        String::from_utf8(body).ok()
    };
    assert_eq!(ask(&"0".repeat(64)), None);
    let secret = std::fs::read_to_string(dir.path().join("config/fleet.token")).unwrap();
    let fleet = ask(secret.trim()).unwrap();
    assert!(fleet.contains(r#""nodes":[]"#), "{fleet}");
}
