//! The hub: it knows every node and places jobs on them. It keeps nothing on disk; after a restart the
//! nodes connect and ask again.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::{Result, bail, ensure};
use tokio::{net::TcpListener, sync::watch, time::sleep};

use super::{
    NetRequest, PlaceRequest, Placed, Placement, Token, listen_ip,
    net::{self, Link},
    place, slots, valid_id,
};
use crate::{
    config::{Config, Paths},
    proto::{Class, Fleet, NodeState, NodeStatus, Reply, WaitingJob, now_ms},
};

/// After a start, the time in which every node that is up has connected again: one attempt that fails
/// slowly, the longest pause, and a little more.
const SETTLE: Duration = net::HANDSHAKE
    .saturating_add(net::RETRY_MAX)
    .saturating_add(net::pace(1_000, 100));

pub struct Hub {
    name: String,
    listener: TcpListener,
    token: Token,
}

impl Hub {
    /// Fails without a token, and without a Tailscale address.
    pub async fn bind(config: &Config, paths: &Paths) -> Result<Hub> {
        let token = Token::load(paths)?;
        let listener = net::bind(listen_ip(&config.fleet)?, config.fleet.hub_port).await?;
        Ok(Hub {
            name: config.node.name.clone(),
            listener,
            token,
        })
    }

    pub fn addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves until dropped.
    pub async fn run(self) {
        let state = Arc::new(Shared {
            name: self.name,
            state: Mutex::new(State {
                settling: true,
                ..State::default()
            }),
        });
        let hub = state.clone();
        let settle = async {
            sleep(SETTLE).await;
            let mut state = hub.state();
            state.settling = false;
            state.assign();
        };
        let serve = net::serve(self.listener, &self.token, move |request, link| {
            let hub = state.clone();
            async move {
                match request {
                    NetRequest::Node { status } => hub.node(*status, link).await,
                    NetRequest::Place { request } => hub.place(request, link).await,
                    NetRequest::Fleet => {
                        let sent = link.tx.send(&Reply::Ok(hub.fleet())).await;
                        match sent {
                            Ok(()) => link.finish().await,
                            Err(e) => link.refuse(&e.to_string()).await,
                        }
                    }
                    NetRequest::Run { .. } => link.refuse("this is a hub; it runs no jobs").await,
                }
            }
        });
        tokio::join!(serve, settle);
    }
}

struct Shared {
    name: String,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Just started: a node that is missing may be about to connect.
    settling: bool,
    nodes: Vec<NodeState>,
    /// The connection each node was last heard on.
    connections: HashMap<String, u64>,
    /// The global queue, in order.
    queue: Vec<Waiting>,
    pending: Vec<Pending>,
    last_id: u64,
}

struct Waiting {
    id: u64,
    request: PlaceRequest,
    answer: watch::Sender<Placed>,
}

/// A placed job that its node may not have reported yet.
struct Pending {
    id: u64,
    node: String,
    class: Class,
    slots: u32,
    /// The origin has hung up: the node has the job, or never will. Its next heartbeat tells.
    settled: bool,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn fleet(&self) -> Fleet {
        let state = self.state();
        let mut nodes = state.nodes.clone();
        nodes.sort_by(|a, b| a.node.name.cmp(&b.node.name));
        Fleet {
            hub: self.name.clone(),
            nodes,
            queued: state.queue.len() as u32,
            waiting: state
                .queue
                .iter()
                .take(50)
                .map(|w| WaitingJob {
                    origin: w.request.origin.clone(),
                    label: w.request.label.display(),
                })
                .collect(),
        }
    }

    async fn node(&self, status: NodeStatus, mut link: Link) {
        let name = status.name.clone();
        let id = self.state().next_id();
        let stay = async {
            ensure!(
                valid_id(&name),
                "node.name has characters that are not allowed"
            );
            self.state().heard(id, status)?;
            link.tx.send(&Reply::Ok(())).await?;
            while let Some(frame) = link.rx.recv().await? {
                let status: NodeStatus = frame.json()?;
                ensure!(status.name == name, "a node cannot change its name");
                self.state().heard(id, status)?;
            }
            anyhow::Ok(())
        };
        let end = stay.await;
        self.state().gone(&name, id);
        if let Err(e) = end {
            link.refuse(&format!("{e:#}")).await;
        }
    }

    async fn place(&self, request: PlaceRequest, mut link: Link) {
        if !valid_id(&request.origin) {
            return link.refuse("the origin's name is not valid").await;
        }
        let (id, mut answers) = self.state().enqueue(request);
        let _leave = Leave(self, id);
        loop {
            let answer = answers.borrow_and_update().clone();
            let waiting = matches!(answer, Placed::Wait { .. });
            if link.tx.send(&Reply::Ok(answer)).await.is_err() {
                return;
            }
            if !waiting {
                return link.finish().await;
            }
            tokio::select! {
                _ = answers.changed() => {}
                _ = link.rx.recv() => return, // it hung up; there is nothing else to say
            }
        }
    }
}

/// Settles a request however its connection ends.
struct Leave<'a>(&'a Shared, u64);

impl Drop for Leave<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.queue.retain(|w| w.id != self.1);
        for p in state.pending.iter_mut().filter(|p| p.id == self.1) {
            p.settled = true;
        }
        state.assign();
    }
}

impl State {
    fn next_id(&mut self) -> u64 {
        self.last_id += 1;
        self.last_id
    }

    fn heard(&mut self, connection: u64, status: NodeStatus) -> Result<()> {
        let name = &status.name;
        let latest = self.connections.entry(name.clone()).or_default();
        if *latest > connection {
            bail!(
                "another machine is also called {name}; set node.name in config.toml on one of them"
            );
        }
        *latest = connection;
        self.pending.retain(|p| !p.settled || p.node != *name);
        let seen = NodeState {
            last_seen_ms: now_ms(),
            online: true,
            node: status,
        };
        match self
            .nodes
            .iter_mut()
            .find(|n| n.node.name == seen.node.name)
        {
            Some(n) => *n = seen,
            None => self.nodes.push(seen),
        }
        self.assign();
        Ok(())
    }

    fn gone(&mut self, name: &str, connection: u64) {
        if self.connections.get(name) != Some(&connection) {
            return; // it is back on a newer connection
        }
        for n in self.nodes.iter_mut().filter(|n| n.node.name == name) {
            n.online = false;
        }
        self.assign();
    }

    fn enqueue(&mut self, request: PlaceRequest) -> (u64, watch::Receiver<Placed>) {
        let id = self.next_id();
        let (answer, answers) = watch::channel(Placed::Wait {
            position: 0,
            reason: String::new(),
        });
        self.queue.push(Waiting {
            id,
            request,
            answer,
        });
        self.assign();
        (id, answers)
    }

    /// Goes through the queue in order and places what fits.
    fn assign(&mut self) {
        let State {
            settling,
            nodes,
            queue,
            pending,
            ..
        } = self;
        // Nodes that an earlier job of the same class waits for. A later one must not take their room.
        let mut reserved: Vec<(Class, String)> = Vec::new();
        let mut position = 0;
        queue.retain(|w| {
            let request = &w.request;
            let mut taken = HashMap::new();
            for p in pending.iter().filter(|p| p.class == request.class) {
                let n: &mut u32 = taken.entry(p.node.clone()).or_default();
                *n = n.saturating_add(p.slots);
            }
            for (class, node) in &reserved {
                if *class == request.class && *node != request.origin {
                    taken.insert(node.clone(), u32::MAX);
                }
            }
            let asleep = |n: &NodeState| n.node.name == request.origin && !n.online;
            let placement = if nodes.iter().any(asleep) {
                Placement::Wait("its machine is away".into())
            } else {
                match place::place(nodes, &taken, request) {
                    Placement::Local(_)
                        if *settling && !place::fits_here(nodes, &taken, request) =>
                    {
                        Placement::Wait("the hub has just started".into())
                    }
                    Placement::Wait(reason) => {
                        let names = place::waits_for(nodes, &taken, request);
                        reserved.extend(names.into_iter().map(|n| (request.class, n)));
                        Placement::Wait(reason)
                    }
                    placement => placement,
                }
            };
            let (node, answer) = match placement {
                Placement::Wait(reason) => {
                    position += 1;
                    let new = Placed::Wait { position, reason };
                    w.answer.send_if_modified(|old| {
                        let changed = *old != new;
                        *old = new;
                        changed
                    });
                    return true;
                }
                Placement::Local(reason) => (request.origin.clone(), Placed::Local { reason }),
                Placement::Node(name) => {
                    let found = nodes.iter().find(|n| n.node.name == name);
                    let addr = found.and_then(|n| n.node.addr.clone()).unwrap_or_default();
                    (name.clone(), Placed::Node { name, addr })
                }
            };
            pending.push(Pending {
                id: w.id,
                node,
                class: request.class,
                slots: slots(request.class, request.weight),
                settled: false,
            });
            w.answer.send_replace(answer);
            false
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{hub::tests::status, proto::Requirements};

    /// A worker with two slots, `used` of them taken.
    fn node(name: &str, used: u32) -> NodeStatus {
        NodeStatus {
            accept_remote: true,
            addr: Some("127.0.0.1:1".into()),
            heavy_slots: 2,
            heavy_used: used,
            ..status(name)
        }
    }

    fn request(origin: &str, weight: u32) -> PlaceRequest {
        PlaceRequest {
            origin: origin.into(),
            label: Default::default(),
            require: Requirements::default(),
            class: Class::Heavy,
            weight,
            mem: 0,
            repo_id: None,
        }
    }

    fn answer(rx: &watch::Receiver<Placed>) -> String {
        match &*rx.borrow() {
            Placed::Node { name, .. } => name.clone(),
            Placed::Local { .. } => "local".into(),
            Placed::Wait { position, .. } => format!("wait {position}"),
        }
    }

    #[test]
    fn small_jobs_cannot_starve_a_big_one() {
        let mut s = State::default();
        s.heard(1, node("a", 1)).unwrap();
        s.heard(2, node("me", 2)).unwrap();
        s.heard(3, node("idle", 0)).unwrap();
        let (_, big) = s.enqueue(request("x", 2));
        assert_eq!(answer(&big), "idle");
        let (_, big) = s.enqueue(request("x", 2));
        assert_eq!(answer(&big), "wait 1");
        // "a" has a free slot, but the big job waits for both.
        let (_, small) = s.enqueue(request("me", 1));
        assert_eq!(answer(&small), "wait 2");
        let mut light = request("me", 1);
        light.class = Class::Light;
        light.require.node = Some("a".into());
        assert_eq!(
            answer(&s.enqueue(light).1),
            "a",
            "another class, another kind of slot"
        );
        // The origin's own room is its own business.
        s.heard(2, node("me", 1)).unwrap();
        assert_eq!(answer(&small), "local");
        s.heard(1, node("a", 0)).unwrap();
        assert_eq!(answer(&big), "a");
    }

    #[test]
    fn a_placed_job_counts_until_its_node_reports_it() {
        let hub = Shared {
            name: "hub".into(),
            state: Mutex::default(),
        };
        let place = |weight| hub.state().enqueue(request("x", weight));
        hub.state().heard(1, node("a", 0)).unwrap();
        let (id, rx) = place(2);
        assert_eq!(answer(&rx), "a");
        let (_, next) = place(1);
        assert_eq!(answer(&next), "wait 1");
        // Its files are still on their way, so this heartbeat says nothing about it.
        hub.state().heard(1, node("a", 0)).unwrap();
        assert_eq!(answer(&next), "wait 1");
        drop(Leave(&hub, id));
        assert_eq!(answer(&next), "wait 1");
        hub.state().heard(1, node("a", 2)).unwrap();
        assert_eq!(answer(&next), "wait 1");
        hub.state().heard(1, node("a", 1)).unwrap();
        assert_eq!(answer(&next), "a");
        assert_eq!(hub.state().pending.len(), 1);
    }

    #[test]
    fn a_new_hub_gives_the_nodes_time_to_connect() {
        let mut s = State {
            settling: true,
            ..State::default()
        };
        s.heard(1, node("me", 2)).unwrap();
        let (_, rx) = s.enqueue(request("me", 1));
        assert_eq!(answer(&rx), "wait 1");
        s.heard(2, node("a", 0)).unwrap();
        assert_eq!(answer(&rx), "a");
        let (_, nobody) = s.enqueue(request("me", 2));
        s.gone("a", 2);
        assert_eq!(answer(&nobody), "wait 1");
        s.settling = false;
        s.assign();
        assert_eq!(answer(&nobody), "local");
    }

    #[test]
    fn a_new_hub_lets_a_job_start_at_home() {
        let mut s = State {
            settling: true,
            ..State::default()
        };
        s.heard(1, node("me", 0)).unwrap();
        assert_eq!(answer(&s.enqueue(request("me", 1)).1), "local");
    }

    #[test]
    fn nodes_come_and_go() {
        let mut s = State::default();
        s.heard(1, node("a", 2)).unwrap();
        let (_, waits) = s.enqueue(request("x", 1));
        assert_eq!(answer(&waits), "wait 1");
        s.gone("a", 1);
        assert_eq!(answer(&waits), "local", "nobody is left to wait for");
        // It is back before the hub noticed that the old connection is dead.
        s.heard(2, node("a", 0)).unwrap();
        s.gone("a", 1);
        assert!(s.nodes[0].online);
        assert!(s.heard(1, node("a", 0)).is_err());
        // A sleeping origin's job must not take a slot.
        s.heard(3, node("x", 2)).unwrap();
        s.heard(2, node("a", 2)).unwrap();
        let (_, rx) = s.enqueue(request("x", 1));
        s.gone("x", 3);
        s.heard(2, node("a", 0)).unwrap();
        assert_eq!(answer(&rx), "wait 1");
        s.heard(4, node("x", 2)).unwrap();
        assert_eq!(answer(&rx), "a");
    }
}
