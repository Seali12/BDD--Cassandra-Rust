//! This module defines the `GossipDigest` struct, which represents the state of a node
//! in a gossip protocol. It includes fields for the node's endpoint, heartbeat status,
//! last update timestamp, and load information.
//!
//! The `GossipDigest` struct serves to track the heartbeat and load state of each node
//! in a distributed system, allowing for efficient health checks and updates.
//!
//! # Fields:
//! - `endpoint`: Represents the IP address of the node.
//! - `heartbeat_state`: Tracks the node's version and generation, stored in a
//!   `HeartBeatState` struct.
//! - `last_updated`: Timestamp of the last update for this node, used to detect
//!   recent activity and prevent stale data.
//! - `load_information`: Information about the current load or status of the node.
use super::heartbeat_state::HeartBeatState;
use std::time::Instant;

#[derive(Debug, PartialEq, Clone)]
/// Data type representing an Gossip Digest statement from Gossip Protocol.
/// Where its attributes store the endpoint , heatbeat state and
/// the information from a node.
pub struct GossipDigest {
    pub endpoint: String,
    pub heartbeat_state: HeartBeatState,
    pub last_updated: Instant,
    pub load_information: String,
    pub state: bool,
}

impl GossipDigest {
    /// Creates a new `GossipDigest` instance with the provided IP address.
    pub fn new(ip_address: String) -> Self {
        Self {
            endpoint: ip_address,
            heartbeat_state: HeartBeatState::new(),
            last_updated: Instant::now(),
            load_information: String::new(),
            state: true,
        }
    }
}
