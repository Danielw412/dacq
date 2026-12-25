//! Joins machines into a fleet: the hub itself, the heartbeat each node sends, the network listener that
//! accepts remote jobs, and the Router that sends them.

use std::{collections::HashMap, sync::Arc};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::{
    config::{Config, Paths},
    daemon::{Queue, Router},
    proto::{Class, NodeState, Requirements},
};

/// The only requests a network listener understands. The first frame of a network connection proves
/// knowledge of the fleet token; nothing else is read before that.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum NetRequest {}

/// What the hub needs to know to place a job.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlaceRequest {
    pub origin: String,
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

/// Picks a node. Pure: same fleet, same request, same answer. `pending` counts jobs placed on a node
/// that its last heartbeat does not show yet.
#[expect(unused_variables, reason = "not implemented yet")]
pub fn place(
    nodes: &[NodeState],
    pending: &HashMap<String, u32>,
    request: &PlaceRequest,
) -> Placement {
    Placement::Local("placement is not implemented yet".into())
}

/// Starts this node's side of the fleet: heartbeats, and the network listener if `accept_remote` is
/// set. `dacq daemon` calls it when a hub is configured. The fleet stops when the Router is dropped.
#[expect(unused_variables, reason = "not implemented yet")]
pub async fn join(
    config: &Config,
    paths: &Paths,
    queue: Arc<dyn Queue>,
) -> Result<Arc<dyn Router>> {
    anyhow::bail!("the fleet is not implemented yet")
}
