use crate::heartbeat_state::HeartBeatState;
use std::time::Instant;

/// Information that is shared in a SYN message between nodes to update information.
/// Endpoint is the IP address of the current node. heartbeat state contains the
/// information about whether the node is alive or dead. last_update is a timestamp
/// to check last update.
/// Should be implemented to handle list of Gossip Digest in SYN messages (So it
/// communicates information about multiple nodes to another note via Gossip)
#[derive(Debug, PartialEq)]
pub struct GossipDigest {
    pub endpoint: String,
    pub heartbeat_state: HeartBeatState,
    pub last_updated: Instant,
    pub load_information: String,
}

impl GossipDigest {
    pub fn new(ip_address: String) -> Self {
        Self {
            endpoint: ip_address,
            heartbeat_state: HeartBeatState::new(),
            last_updated: Instant::now(),
            load_information: String::new(),
        }
    }
}
