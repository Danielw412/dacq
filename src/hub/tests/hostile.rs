//! Strangers, and members that send nonsense.

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    task::JoinSet,
    time::timeout,
};

use super::fakes::*;
use crate::hub::{NetRequest, Token, net};

/// The address of the hub and of a worker.
async fn targets(world: &World, me: &Machine) -> [String; 2] {
    let fleet = me.router.fleet().await.unwrap();
    [world.hub.clone(), fleet.nodes[0].node.addr.clone().unwrap()]
}

/// Sends bytes and returns everything that comes back until the other side closes.
async fn answer(addr: &str, sent: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let _ = stream.write_all(sent).await;
    let mut got = Vec::new();
    // Closing a socket with unread input resets it, which is as good as an end.
    let read = timeout(PATIENCE, stream.read_to_end(&mut got)).await;
    let _ = read.expect("the connection is closed");
    got
}

fn frame(kind: u8, body: &[u8]) -> Vec<u8> {
    let len = (body.len() as u32).to_be_bytes();
    [&[kind][..], &len, body].concat()
}

#[tokio::test]
async fn a_stranger_learns_nothing() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let good = world.token.bytes();
    let fleet = br#"{"version":1,"request":{"do":"fleet"}}"#;
    let mut last = *good;
    last[63] ^= 1;
    let mut first = *good;
    first[0] ^= 1;
    let other = Token::generate().unwrap();
    let mut cases = JoinSet::new();
    for addr in targets(&world, &me).await {
        for (what, hello) in [
            ("no token at all", vec![]),
            ("another token", frame(3, other.bytes())),
            ("its last digit is wrong", frame(3, &last)),
            ("its first digit is wrong", frame(3, &first)),
            ("upper case", frame(3, &good.to_ascii_uppercase())),
            ("a digit is missing", frame(3, &good[1..])),
            ("a digit too many", frame(3, &[&good[..], b"0"].concat())),
            ("another kind of frame", frame(0, good)),
            (
                "a web browser",
                b"GET / HTTP/1.1\r\nHost: example\r\n\r\n".repeat(9),
            ),
            ("a huge frame", frame(3, &[0; 60_000])),
            (
                "a length that is a lie",
                [&[3, 255, 255, 255, 255], &good[..]].concat(),
            ),
        ] {
            let (addr, sent) = (addr.clone(), [hello, frame(0, fleet)].concat());
            cases.spawn(async move {
                let got = answer(&addr, &sent).await;
                assert!(got.is_empty(), "{what}: {}", String::from_utf8_lossy(&got));
            });
        }
        // It says nothing, or stops in the middle.
        for sent in [vec![], frame(3, good)[..68].to_vec()] {
            let addr = addr.clone();
            cases.spawn(async move { assert!(answer(&addr, &sent).await.is_empty()) });
        }
    }
    cases.join_all().await;
    // Members are still served.
    assert!(me.router.fleet().await.is_ok());
}

#[tokio::test]
async fn nonsense_from_a_member_ends_only_its_own_connection() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let hello = frame(3, world.token.bytes());
    let old = br#"{"version":99,"request":{"do":"something new"}}"#;
    let mut cases = JoinSet::new();
    for addr in targets(&world, &me).await {
        for (sent, want) in [
            (vec![0, 255, 255, 255, 255], "over the limit"),
            (vec![9, 0, 0, 0, 0], "unknown frame kind"),
            (frame(0, b"{"), "bad message"),
            (
                frame(0, br#"{"version":1,"request":{"do":"submit"}}"#),
                "bad message",
            ),
            (frame(1, b"hello"), "expected a message"),
            (frame(0, old), "version 1 and the other one version 99"),
        ] {
            let (addr, sent) = (addr.clone(), [&hello[..], &sent].concat());
            cases.spawn(async move {
                let got = answer(&addr, &sent).await;
                let got = String::from_utf8_lossy(&got).into_owned();
                assert!(got.contains(want), "{sent:?}: {got}");
            });
        }
    }
    cases.join_all().await;
    assert!(me.router.fleet().await.is_ok());
}

#[tokio::test]
async fn requests_that_make_no_sense_are_refused() {
    let world = World::new().await;
    let me = world.machine("me", 1).await;
    let [hub, node] = targets(&world, &me).await;
    let refused = async |addr: &str, request: &str| {
        let request: NetRequest = serde_json::from_str(request).unwrap();
        let mut link = net::dial(addr, &world.token, &request).await.unwrap();
        let answer = link.rx.reply::<serde_json::Value>().await;
        format!(
            "{:#}",
            answer.err().unwrap_or_else(|| panic!("{request:?}"))
        )
    };
    let run = |origin: &str, argv: &str, repo: &str| {
        format!(r#"{{"do":"run","origin":"{origin}","spec":{{"argv":{argv}}},"repo":{repo}}}"#)
    };
    assert!(
        refused(&hub, &run("me", r#"["x"]"#, "null"))
            .await
            .contains("runs no jobs")
    );
    assert!(
        refused(&node, r#"{"do":"fleet"}"#)
            .await
            .contains("not the hub")
    );
    let bad = |id: &str| format!(r#"{{"id":"{id}","commits":[]}}"#);
    for (request, want) in [
        (run("../me", r#"["x"]"#, "null"), "origin"),
        (run("me", "[]", "null"), "no command"),
        (run("me", r#"["x"]"#, &bad("../../etc")), "repository"),
        (run("me", r#"["x"]"#, &bad("")), "repository"),
        (
            run("me", r#"["x"]"#, r#"{"id":"r","commits":["--exec=x"]}"#),
            "repository",
        ),
    ] {
        let why = refused(&node, &request).await;
        assert!(why.contains(want), "{request}: {why}");
    }
    let mut status = Box::new(status("a b"));
    let dial = async |status| {
        let request = NetRequest::Node { status };
        net::dial(&hub, &world.token, &request).await.unwrap()
    };
    assert!(dial(status.clone()).await.rx.reply::<()>().await.is_err());

    // The newest of two machines with one name wins, and the other is told.
    status.name = "twin".into();
    let mut first = dial(status.clone()).await;
    first.rx.reply::<()>().await.unwrap();
    let mut second = dial(status.clone()).await;
    second.rx.reply::<()>().await.unwrap();
    first.tx.send(&status).await.unwrap();
    let why = first.rx.reply::<()>().await.unwrap_err().to_string();
    assert!(why.contains("also called twin"), "{why}");
    drop(first);
    let fleet = me.router.fleet().await.unwrap();
    assert!(
        fleet
            .nodes
            .iter()
            .any(|n| n.node.name == "twin" && n.online)
    );

    // Too many connections: the newest is dropped, the others go on.
    let mut held = Vec::new();
    until("the hub is full", async || {
        let mut link = dial(status.clone()).await;
        let full = link.rx.reply::<()>().await.is_err();
        held.push(link);
        full
    })
    .await;
    assert!(held.len() <= 41);
    drop(held);
    until("there is room again", async || {
        me.router.fleet().await.is_ok()
    })
    .await;
}
