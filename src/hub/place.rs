//! Chooses a node for a job.

use std::{cmp::Reverse, collections::HashMap};

use serde::{Deserialize, Serialize};

use super::slots;
use crate::{
    config::Size,
    proto::{Class, JobLabel, NodeState, NodeStatus, Requirements, State},
};

// The defaults of [queue]. A node's own limits are not in its status, and its queue applies them anyway.
const MEM_FLOOR: u64 = 1 << 30;
const CPU_IDLE_MIN: f32 = 15.0;
const MEM_PRESSURE_MAX: f32 = 10.0;

/// What the hub needs to know to place a job.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlaceRequest {
    pub origin: String,
    /// For viewers of the global queue only.
    #[serde(default)]
    pub label: JobLabel,
    pub require: Requirements,
    pub class: Class,
    pub weight: u32,
    pub mem: u64,
    pub repo_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Placement {
    Node(String),
    /// Run on the origin.
    Local(String),
    /// Nothing fits yet: keep it in the global queue. Says why.
    Wait(String),
}

/// Picks a node. Pure: same fleet, same request, same answer. `pending` counts the slots of jobs of
/// this class placed on a node that its last heartbeat does not show yet.
///
/// The requirements bind the origin too. If it does not meet them, `Local` means that the command cannot
/// run anywhere, so that is only the answer when no node that is online could ever take it.
pub fn place(
    nodes: &[NodeState],
    pending: &HashMap<String, u32>,
    request: &PlaceRequest,
) -> Placement {
    if fits_here(nodes, pending, request) {
        return Placement::Local("this machine has room".into());
    }
    let best = workers(nodes, request)
        .filter_map(|n| match room(n, pending, request) {
            Room::Now(headroom) => Some((headroom, Reverse(&n.node.name))),
            _ => None,
        })
        .max();
    if let Some((_, Reverse(name))) = best {
        return Placement::Node(name.clone());
    }
    match waits_for(nodes, pending, request) {
        names if !names.is_empty() => {
            Placement::Wait(format!("waiting for room on {}", names.join(", ")))
        }
        _ if origin(nodes, request).is_some() => {
            Placement::Local("no other machine can take it".into())
        }
        _ => Placement::Local(why_not(nodes, request)),
    }
}

/// Whether the origin could start it now.
pub fn fits_here(
    nodes: &[NodeState],
    pending: &HashMap<String, u32>,
    request: &PlaceRequest,
) -> bool {
    origin(nodes, request).is_some_and(|n| matches!(room(n, pending, request), Room::Now(_)))
}

/// The nodes a waiting request waits for.
pub fn waits_for(
    nodes: &[NodeState],
    pending: &HashMap<String, u32>,
    request: &PlaceRequest,
) -> Vec<String> {
    let choosy = origin(nodes, request).is_none();
    workers(nodes, request)
        .filter(|n| match room(n, pending, request) {
            Room::Later => true,
            Room::Tight => choosy,
            _ => false,
        })
        .map(|n| n.node.name.clone())
        .collect()
}

/// The origin, if it can run the command itself.
fn origin<'a>(nodes: &'a [NodeState], request: &PlaceRequest) -> Option<&'a NodeState> {
    nodes
        .iter()
        .find(|n| n.node.name == request.origin && matches(&n.node, &request.require))
}

/// Other nodes that are allowed to run it.
fn workers<'a>(
    nodes: &'a [NodeState],
    request: &'a PlaceRequest,
) -> impl Iterator<Item = &'a NodeState> {
    nodes.iter().filter(|n| {
        n.online
            && n.node.accept_remote
            && n.node.addr.is_some()
            && n.node.name != request.origin
            && matches(&n.node, &request.require)
    })
}

/// Why nothing that is online can ever run it, for the person who typed the requirements.
fn why_not(nodes: &[NodeState], request: &PlaceRequest) -> String {
    let want = &request.require;
    if let Some(name) = &want.node {
        match nodes
            .iter()
            .find(|n| n.node.name.eq_ignore_ascii_case(name))
        {
            None => return format!("no machine in the fleet is called {name}"),
            Some(n) if !n.online => return format!("{name} is offline"),
            Some(_) => {}
        }
    }
    let one = |change: &dyn Fn(&mut Requirements)| {
        let mut r = Requirements::default();
        change(&mut r);
        r
    };
    let mut parts = Vec::new();
    if let Some(node) = &want.node {
        parts.push((
            format!("the name {node}"),
            one(&|r| r.node = want.node.clone()),
        ));
    }
    if let Some(os) = &want.os {
        parts.push((format!("os {os}"), one(&|r| r.os = want.os.clone())));
    }
    if let Some(arch) = &want.arch {
        parts.push((format!("arch {arch}"), one(&|r| r.arch = want.arch.clone())));
    }
    for tool in &want.tools {
        parts.push((
            format!("tool {tool}"),
            one(&|r| r.tools = vec![tool.clone()]),
        ));
    }
    let online = |want: &Requirements| nodes.iter().any(|n| n.online && matches(&n.node, want));
    if let Some((part, _)) = parts.iter().find(|(_, r)| !online(r)) {
        return format!("no machine in the fleet has {part}");
    }
    if !online(want) {
        let parts: Vec<_> = parts.into_iter().map(|(p, _)| p).collect();
        return format!("no machine in the fleet has {} together", parts.join(", "));
    }
    if workers(nodes, request).next().is_none() {
        return "the machines that could run it do not accept remote jobs".into();
    }
    format!(
        "no machine that could run it has {} of memory",
        Size(request.mem)
    )
}

enum Room {
    Now(Headroom),
    /// Once a job there ends.
    Later,
    /// It has the memory, but programs outside dacq use it, or somebody has paused it. Who can run the job
    /// elsewhere does not wait for that.
    Tight,
    Never,
}

/// Compared in this order: warm repo, free slots, idle CPU threads, free memory.
type Headroom = (bool, u32, u32, u64);

fn room(state: &NodeState, pending: &HashMap<String, u32>, request: &PlaceRequest) -> Room {
    let (node, metrics) = (&state.node, &state.node.metrics);
    if !state.online || metrics.mem_total.is_some_and(|m| m < request.mem) {
        return Room::Never;
    }
    if node.paused.is_some() {
        return Room::Tight;
    }
    let pending = pending.get(&node.name).copied().unwrap_or(0);
    let (slots_there, used) = match request.class {
        Class::Heavy => (node.heavy_slots, node.heavy_used),
        Class::Light => (node.light_slots, node.light_used),
    };
    let need = slots(request.class, request.weight).min(slots_there.max(1));
    let free = slots_there.saturating_sub(used.saturating_add(pending));
    // What was placed a moment ago has not taken its memory yet; assume jobs of one burst are alike.
    let mem = request
        .mem
        .saturating_mul(1 + u64::from(pending))
        .saturating_add(MEM_FLOOR);
    let in_line = |s: State| s == State::Queued;
    let busy = pending > 0
        || node.heavy_used > 0
        || node.light_used > 0
        || node.jobs.iter().any(|j| in_line(j.state));
    // As in the scheduler, these hold back only an additional job.
    let loaded = busy
        && (metrics.mem_pressure.is_some_and(|p| p > MEM_PRESSURE_MAX)
            || (request.class == Class::Heavy
                && metrics.cpu_idle.is_some_and(|i| i < CPU_IDLE_MIN)));
    let line = node
        .jobs
        .iter()
        .any(|j| in_line(j.state) && j.class == request.class);

    if free >= need && metrics.mem_available.is_none_or(|m| m >= mem) && !loaded && !line {
        let warm = request
            .repo_id
            .as_ref()
            .is_some_and(|r| node.warm_repos.contains(r));
        let idle = metrics.cpus as f32 * metrics.cpu_idle.unwrap_or(50.0) / 100.0;
        Room::Now((warm, free, idle as u32, metrics.mem_available.unwrap_or(0)))
    } else if busy {
        Room::Later
    } else {
        Room::Tight
    }
}

fn matches(node: &NodeStatus, want: &Requirements) -> bool {
    let is = |want: &Option<String>, have: &str| {
        want.as_ref().is_none_or(|w| w.eq_ignore_ascii_case(have))
    };
    // "node" matches "node24".
    let tool = |want: &String| {
        node.tools.iter().any(|have| {
            have.strip_prefix(want.as_str())
                .is_some_and(|v| v.bytes().all(|b| b.is_ascii_digit() || b == b'.'))
        })
    };
    is(&want.node, &node.name)
        && is(&want.os, &node.os)
        && is(&want.arch, &node.arch)
        && want.tools.iter().all(tool)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        hub::tests::{queued_job, status},
        proto::Pause,
    };

    fn node(name: &str, change: impl FnOnce(&mut NodeStatus)) -> NodeState {
        let mut node = status(name);
        node.accept_remote = true;
        node.addr = Some("127.0.0.1:1".into());
        change(&mut node);
        NodeState {
            node,
            last_seen_ms: 0,
            online: true,
        }
    }

    fn request() -> PlaceRequest {
        PlaceRequest {
            origin: "me".into(),
            label: JobLabel::default(),
            require: Requirements::default(),
            class: Class::Heavy,
            weight: 1,
            mem: 1 << 30,
            repo_id: Some("repo".into()),
        }
    }

    fn full(n: &mut NodeStatus) {
        n.heavy_used = n.heavy_slots;
    }

    fn pick(nodes: &[NodeState], request: &PlaceRequest) -> Placement {
        place(nodes, &HashMap::new(), request)
    }

    fn on(name: &str) -> Placement {
        Placement::Node(name.into())
    }

    #[test]
    fn local_wins_only_when_it_could_start_now() {
        let r = request();
        let other = node("a", |_| {});
        let local = |p: Placement| matches!(p, Placement::Local(_));
        assert!(local(pick(&[other.clone(), node("me", |_| {})], &r)));
        for busy in [
            node("me", full),
            node("me", |n| n.metrics.mem_available = Some(1 << 30)),
            node("me", |n| n.jobs = vec![queued_job(Class::Heavy)]),
            node("me", |n| {
                n.heavy_used = 1;
                n.metrics.cpu_idle = Some(3.0);
            }),
        ] {
            assert_eq!(pick(&[other.clone(), busy], &r), on("a"));
        }
        // A busy CPU alone does not hold back the only job.
        let hot = node("me", |n| n.metrics.cpu_idle = Some(3.0));
        assert!(local(pick(&[other.clone(), hot], &r)));
        // The hub may not have heard from the origin yet.
        assert_eq!(pick(&[other], &r), on("a"));
    }

    #[test]
    fn requirements_filter() {
        let me = node("me", full);
        let nodes = [
            me.clone(),
            node("mac", |n| n.os = "macos".into()),
            node("off", |n| n.accept_remote = false),
            node("tux", |n| n.tools = vec!["node24".into(), "cargo".into()]),
        ];
        for (require, want) in [
            (r#"{"os":"macos"}"#, Some("mac")),
            (r#"{"node":"TUX"}"#, Some("tux")),
            (r#"{"tools":["node"]}"#, Some("tux")),
            (r#"{"tools":["node24","cargo"]}"#, Some("tux")),
            (r#"{"tools":["node2"]}"#, Some("tux")),
            (r#"{"tools":["no"]}"#, None),
            (r#"{"tools":["node18"]}"#, None),
            (r#"{"node":"off"}"#, None),
            (r#"{"arch":"sparc"}"#, None),
        ] {
            let r = PlaceRequest {
                require: serde_json::from_str(require).unwrap(),
                ..request()
            };
            match (pick(&nodes, &r), want) {
                (Placement::Node(n), Some(w)) => assert_eq!(n, w, "{require}"),
                (Placement::Local(_), None) => {}
                (p, _) => panic!("{require}: {p:?}"),
            }
        }
        let mut gone = node("tux", |_| {});
        gone.online = false;
        assert!(matches!(pick(&[me, gone], &request()), Placement::Local(_)));
    }

    #[test]
    fn preferences_apply_in_order() {
        let r = request();
        let plain = node("b", |_| {});
        assert_eq!(pick(&[plain.clone(), node("a", |_| {})], &r), on("a"));
        let roomy = node("c", |n| n.metrics.mem_available = Some(64 << 30));
        assert_eq!(pick(&[plain.clone(), roomy.clone()], &r), on("c"));
        let warm = node("d", |n| {
            n.warm_repos = vec!["repo".into()];
            n.metrics.mem_available = Some(4 << 30);
        });
        assert_eq!(pick(&[plain, roomy.clone(), warm.clone()], &r), on("d"));
        let warm_but_full = node("d", |n| {
            n.warm_repos = vec!["repo".into()];
            full(n);
        });
        assert_eq!(pick(&[roomy, warm_but_full], &r), on("c"));
    }

    #[test]
    fn a_burst_spreads_out() {
        let nodes = [
            node("me", full),
            node("a", |n| n.heavy_slots = 2),
            node("b", |n| n.heavy_slots = 1),
        ];
        let mut pending = HashMap::new();
        let mut got = Vec::new();
        while let Placement::Node(n) = place(&nodes, &pending, &request()) {
            *pending.entry(n.clone()).or_insert(0) += 1;
            got.push(n);
        }
        assert_eq!(got, ["a", "a", "b"]);
        assert_eq!(
            place(&nodes, &pending, &request()),
            Placement::Wait("waiting for room on a, b".into())
        );
    }

    #[test]
    fn a_paused_machine_gets_nothing() {
        let paused = |n: &mut NodeStatus| {
            n.paused = Some(Pause {
                until_ms: 0,
                reason: "video".into(),
                except_lock: None,
            });
        };
        let there = node("a", paused);
        assert_eq!(
            pick(
                &[node("me", full), there.clone(), node("z", |_| {})],
                &request()
            ),
            on("z")
        );
        // Whoever can run it here does not wait for the end of a pause there.
        assert!(matches!(
            pick(&[node("me", full), there.clone()], &request()),
            Placement::Local(_)
        ));
        let r = PlaceRequest {
            require: serde_json::from_str(r#"{"node":"a"}"#).unwrap(),
            ..request()
        };
        assert!(matches!(
            pick(&[node("me", |_| {}), there], &r),
            Placement::Wait(_)
        ));
        // A paused origin sends its jobs away.
        assert_eq!(
            pick(&[node("me", paused), node("z", |_| {})], &request()),
            on("z")
        );
    }

    #[test]
    fn an_origin_that_could_run_it_does_not_wait_in_vain() {
        let me = node("me", full);
        let small = |n: &mut NodeStatus| n.metrics.mem_available = Some(3 << 30);
        let r = PlaceRequest {
            mem: 8 << 30,
            ..request()
        };
        // Idle and still too full: no job there will ever make room.
        assert!(matches!(
            pick(&[me.clone(), node("a", small)], &r),
            Placement::Local(_)
        ));
        let busy = node("a", |n| {
            small(n);
            n.light_used = 1;
        });
        assert!(matches!(pick(&[me.clone(), busy], &r), Placement::Wait(_)));
        // More weight than any node has slots means all of them, as in the local queue.
        let r = PlaceRequest {
            weight: 9,
            ..request()
        };
        assert_eq!(pick(&[me, node("a", |_| {})], &r), on("a"));
    }

    #[test]
    fn an_origin_that_cannot_run_it_waits_as_long_as_somebody_could() {
        let mac = |change: &dyn Fn(&mut NodeStatus)| {
            node("mac", |n| {
                n.os = "macos".into();
                change(n);
            })
        };
        let r = PlaceRequest {
            require: serde_json::from_str(r#"{"os":"macos"}"#).unwrap(),
            mem: 8 << 30,
            ..request()
        };
        let me = node("me", |_| {});
        let tux = node("tux", |_| {});
        let short = |n: &mut NodeStatus| n.metrics.mem_available = Some(3 << 30);
        for later in [mac(&full), mac(&short)] {
            let wait = Placement::Wait("waiting for room on mac".into());
            assert_eq!(pick(&[me.clone(), tux.clone(), later.clone()], &r), wait);
            assert_eq!(
                pick(&[later], &r),
                wait,
                "the hub may not know the origin yet"
            );
        }
        let why = |nodes: &[NodeState], require: &str| {
            let r = PlaceRequest {
                require: serde_json::from_str(require).unwrap(),
                ..r.clone()
            };
            match pick(nodes, &r) {
                Placement::Local(why) => why,
                p => panic!("{require}: {p:?}"),
            }
        };
        let mut gone = mac(&|_| {});
        gone.online = false;
        let nodes = [me, tux, gone];
        for (require, want) in [
            (
                r#"{"tools":["cargo"]}"#,
                "no machine in the fleet has tool cargo",
            ),
            (r#"{"os":"macos"}"#, "no machine in the fleet has os macos"),
            (r#"{"node":"mac"}"#, "mac is offline"),
            (r#"{"node":"vax"}"#, "no machine in the fleet is called vax"),
        ] {
            assert_eq!(why(&nodes, require), want);
        }
        let both = r#"{"os":"macos","tools":["cargo"]}"#;
        let nodes = [
            mac(&|_| {}),
            node("tux", |n| n.tools = vec!["cargo".into()]),
        ];
        assert_eq!(
            why(&nodes, both),
            "no machine in the fleet has os macos, tool cargo together"
        );
        let os = r#"{"os":"macos"}"#;
        assert!(why(&[mac(&|n| n.accept_remote = false)], os).contains("do not accept"));
        assert_eq!(
            why(&[mac(&|n| n.metrics.mem_total = Some(4 << 30))], os),
            "no machine that could run it has 8 GB of memory"
        );
    }

    #[test]
    fn hostile_numbers_do_not_overflow() {
        let r = PlaceRequest {
            weight: u32::MAX,
            mem: u64::MAX,
            ..request()
        };
        let nodes = [node("a", |n| {
            n.heavy_used = u32::MAX;
            n.metrics.cpus = u32::MAX;
            n.metrics.mem_total = None;
        })];
        let pending = HashMap::from([("a".to_string(), u32::MAX)]);
        assert!(matches!(place(&nodes, &pending, &r), Placement::Wait(_)));
    }
}
