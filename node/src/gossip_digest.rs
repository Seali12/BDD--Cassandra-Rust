use std::{net::SocketAddr, io::Error, time::Instant};
use crate::heart_beat_state::HeartBeatState;

/// Information that is shared in a SYN message between nodes to update information.
/// Endpoint is the IP address of the current node. heart_beat state contains the
/// information about whether the node is alive or dead. last_update is a timestamp
/// to check last update.
/// Should be implemented to handle list of Gossip Digest in SYN messages (So it 
/// communicates information about multiple nodes to another note via Gossip)
#[derive(Debug)]
pub struct GossipDigest {
    pub endpoint: Result<SocketAddr, Error>,
    pub heart_beat_state: HeartBeatState,
    pub last_updated: Instant,
}
