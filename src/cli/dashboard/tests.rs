use super::*;
use crate::{
    client::fake,
    ipc,
    proto::{Fleet, Metrics, NodeState, NodeStatus, Pause, Reply, Request, State},
    wire::{Reader, Writer},
};
use serde_json::Value;

fn node(online: bool) -> NodeState {
    let mut job = fake::job("secret-id", r"C:\secret\cargo.exe test --token=secret");
    job.state = State::Queued;
    job.spec.dir = "/secret/dacq/".into();
    job.spec.env.push(("secret".into(), "secret".into()));
    job.reason = Some("waiting for the lock \"secret\"".into());
    job.position = Some(2);
    NodeState {
        online,
        last_seen_ms: 10,
        node: NodeStatus {
            name: "desktop".into(),
            version: "secret".into(),
            os: "windows".into(),
            arch: "x86_64".into(),
            tools: vec![],
            accept_remote: true,
            addr: Some("secret".into()),
            heavy_slots: 2,
            light_slots: 4,
            heavy_used: 0,
            light_used: 0,
            metrics: Metrics {
                cpu_idle: Some(72.2),
                ..Metrics::default()
            },
            jobs: vec![job],
            warm_repos: vec![],
            paused: Some(Pause {
                until_ms: 200,
                reason: "secret".into(),
                except_lock: None,
            }),
        },
    }
}

#[test]
fn task_types_never_forward_arbitrary_arguments_or_guess_from_flags() {
    for (command, activity) in [
        (r"C:\secret\cargo.exe test --token=secret", Some("Tests")),
        ("npm.cmd run build --secret", Some("Build")),
        ("python -m pytest secret", Some("Tests")),
        ("pnpm run lint secret", Some("Lint")),
        ("npm run secret test", None),
        ("bash -c secret", None),
        ("cargo run -- test secret", None),
    ] {
        let mut state = node(true);
        state.node.jobs = vec![fake::job("secret", command)];
        let row = snapshot::machine(&state);
        assert_eq!(row["jobs"][0]["activity"].as_str(), activity, "{command}");
        assert!(!row.to_string().contains("secret"));
    }
}

#[test]
fn occupying_a_slot_does_not_mean_the_command_has_started() {
    let mut state = node(true);
    let mut job = fake::job("secret", "npm test");
    job.created_ms = 1000;
    job.started_ms = None;
    state.node.jobs = vec![job];
    let row = snapshot::machine(&state);
    assert_eq!(row["jobs"][0]["state"], "starting");
    assert_eq!(row["jobs"][0]["since"], 1000);
    state.node.jobs[0].started_ms = Some(7000);
    let row = snapshot::machine(&state);
    assert_eq!(row["jobs"][0]["state"], "running");
    assert_eq!(row["jobs"][0]["since"], 7000);
}

#[test]
fn an_offloaded_job_keeps_its_origin_label_without_a_path() {
    let mut state = node(true);
    let spec = &mut state.node.jobs[0].spec;
    spec.dir.clear();
    spec.label.project = "shop".into();
    spec.label.purpose = "Check login retries".into();
    let row = snapshot::machine(&state);
    assert_eq!(row["jobs"][0]["project"], "shop");
    assert_eq!(row["jobs"][0]["purpose"], "Check login retries");
    assert!(!row.to_string().contains("secret"));
}

#[test]
fn only_show_safe_fields_and_no_stale_jobs() {
    let row = snapshot::machine(&node(true));
    assert!(!row.to_string().contains("secret"));
    assert_eq!(row["cpu"], 28);
    assert_eq!(row["paused"], 200);
    let job = &row["jobs"][0];
    assert_eq!(job["project"], "dacq");
    assert_eq!(job["program"], "cargo.exe");
    assert_eq!(job["position"], 2);
    assert_eq!(job["reason"], "Waiting for a lock");
    let offline = snapshot::machine(&node(false));
    assert!(offline.get("jobs").is_none());
    assert!(offline.get("cpu").is_none());
    assert_eq!(offline["seen"], 10);
}

async fn get(dashboard: &Dashboard, request: &str) -> String {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    client.write_all(request.as_bytes()).await.unwrap();
    let mut reply = String::new();
    let (sent, read) = tokio::join!(dashboard.respond(server), client.read_to_string(&mut reply));
    sent.unwrap();
    read.unwrap();
    reply
}

const DATA: &str =
    "GET /fleet.json HTTP/1.1\r\nHost: desktop.example.ts.net\r\nX-Dacq: dashboard\r\n\r\n";
const PAGE_REQUEST: &str = "GET / HTTP/1.1\r\nHost: 127.0.0.1:8787\r\n\r\n";

#[tokio::test]
async fn only_the_live_page_can_request_data() {
    let demo = Dashboard::new(None);
    assert!(get(&demo, PAGE_REQUEST).await.contains("<body data-demo>"));
    assert!(get(&demo, DATA).await.starts_with("HTTP/1.1 404"));
    let home = tempfile::tempdir().unwrap();
    let live = Dashboard::new(Some(Paths::under(home.path())));
    assert!(get(&live, PAGE_REQUEST).await.contains("<body>"));
    for invalid in [
        DATA.replace("desktop.example.ts.net", "evil.example"),
        DATA.replace("X-Dacq: dashboard\r\n", ""),
        DATA.replace("GET", "POST"),
        DATA.replace("/fleet.json", "/cancel"),
        DATA.replace("X-Dacq", "Host: localhost\r\nX-Dacq"),
        DATA.replace("X-Dacq", &"a".repeat(8200)),
    ] {
        assert_eq!(request(invalid.as_bytes()).await.unwrap(), None);
    }
    assert!(get(&live, DATA).await.starts_with("HTTP/1.1 503"));
}

async fn answer(listener: &mut ipc::Listener, want: Request, value: impl serde::Serialize) {
    let mut peer = listener.accept().await.unwrap();
    let request: Request = Reader::new(&mut peer).message().await.unwrap();
    assert_eq!(request, want);
    Writer::new(peer).message(&Reply::Ok(value)).await.unwrap();
}

#[tokio::test]
async fn fleet_or_local_over_ipc_and_one_read_for_two_viewers() {
    for local in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let paths = Paths::under(home.path());
        let mut listener = ipc::Listener::bind(&paths).await.unwrap();
        let dashboard = Dashboard::new(Some(paths));
        let daemon = async {
            let fleet = (!local).then(|| Fleet {
                nodes: vec![node(true)],
                queued: 3,
                ..Fleet::default()
            });
            answer(&mut listener, Request::Fleet, fleet).await;
            if local {
                answer(&mut listener, Request::Status, node(true).node).await;
            }
        };
        let ((), a, b) = timeout(Duration::from_secs(10), async {
            tokio::join!(daemon, get(&dashboard, DATA), get(&dashboard, DATA))
        })
        .await
        .unwrap();
        assert_eq!(a, b);
        assert!(a.starts_with("HTTP/1.1 200"), "{a}");
        let (_, body) = a.split_once("\r\n\r\n").unwrap();
        let data: Value = serde_json::from_str(body).unwrap();
        assert_eq!(data["local"], local);
        assert_eq!(data["waiting"], if local { 0 } else { 3 });
        assert_eq!(data["nodes"][0]["name"], "desktop");
    }
}
