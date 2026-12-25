use super::*;

fn pause(secs: u64, reason: &str, except_lock: Option<&str>) -> Request {
    Request::Pause {
        for_ms: secs * 1000,
        reason: reason.into(),
        except_lock: except_lock.map(String::from),
    }
}

fn locked(name: &str, key: &str) -> JobSpec {
    JobSpec {
        lock_key: Some(key.into()),
        ..spec(&[name])
    }
}

#[tokio::test(start_paused = true)]
async fn a_pause_ends_by_itself() {
    let b = slots(2);
    let (mut runs, ..) = b.running("runs").await;
    let mut changes = b.daemon.changes();
    changes.borrow_and_update();
    let p: Pause = b.get(pause(90, "video", None)).await.unwrap();
    assert_eq!((&*p.reason, p.except_lock), ("video", None));
    assert!(p.until_ms > now_ms() + 80_000);
    assert!(changes.has_changed().unwrap(), "the hub hears of it");
    changes.borrow_and_update();

    let start = Instant::now();
    let mut waits = b.lease(spec(&["waits"])).await;
    let (_, position, reason) = waits.queued().await;
    assert_eq!(
        (position, &*reason),
        (1, "this machine is paused: video, 2m left")
    );
    let submitted = b.submit(&["submitted"]).await;
    runs.finished(0).await;
    waits.granted().await;
    let waited = start.elapsed().as_secs();
    assert!((89..=91).contains(&waited), "{waited} s");
    assert!(changes.has_changed().unwrap(), "and of its end");
    assert_eq!(b.daemon.status().paused, None);
    assert_eq!(b.wait(&submitted).await.state, State::Exited);
}

#[tokio::test(start_paused = true)]
async fn one_lock_key_gets_through_and_others_can_end_it() {
    let b = bench();
    let mine = || pause(600, "video", Some("bench"));
    b.get::<Pause>(mine()).await.unwrap();
    let mut waits = b.lease(spec(&["waits"])).await;
    waits.queued().await;
    b.lease(locked("mine", "bench")).await.granted().await;

    // Only the same request may change a pause.
    secs(300).await;
    let e = b.get::<Pause>(pause(60, "video", None)).await.unwrap_err();
    assert!(e.to_string().contains("somebody else has paused"), "{e}");
    let again: Pause = b.get(mine()).await.unwrap();
    assert!(again.until_ms > now_ms() + 590_000, "the time starts anew");

    let was: Option<Pause> = b.get(Request::Resume).await.unwrap();
    assert_eq!(was.unwrap().reason, "video");
    waits.granted().await;
    let was: Option<Pause> = b.get(Request::Resume).await.unwrap();
    assert_eq!(was, None);
}

#[tokio::test(start_paused = true)]
async fn a_pause_survives_a_restart_and_its_end_too() {
    let b = bench();
    b.get::<Pause>(pause(600, "video", Some("bench")))
        .await
        .unwrap();
    let b = b.restart().await;
    let mut waits = b.lease(spec(&["waits"])).await;
    assert!(waits.queued().await.2.contains("paused: video"));
    let p = b.daemon.status().paused.unwrap();
    assert_eq!(p.except_lock.as_deref(), Some("bench"));

    b.get::<Option<Pause>>(Request::Resume).await.unwrap();
    waits.granted().await;
    waits.leave().await;
    let b = b.restart().await;
    b.lease(spec(&["next"])).await.granted().await;
    assert_eq!(b.daemon.status().paused, None);
}

#[tokio::test(start_paused = true)]
async fn a_pause_needs_a_reason_and_an_end() {
    let b = bench();
    for (request, want) in [
        (pause(60, " \t", None), "say why"),
        (pause(0, "x", None), "at most 12h"),
        (pause(13 * 3600, "x", None), "at most 12h"),
        (pause(u64::MAX / 1000, "x", None), "at most 12h"),
    ] {
        let e = b.get::<Pause>(request).await.unwrap_err().to_string();
        assert!(e.contains(want), "{e}");
    }
    assert_eq!(b.daemon.status().paused, None);
    let long = format!("a\x1b[2J{}", "é".repeat(500));
    let p: Pause = b.get(pause(60, &long, None)).await.unwrap();
    assert_eq!(p.reason.chars().count(), 200);
    assert!(!p.reason.contains('\x1b'));
}
