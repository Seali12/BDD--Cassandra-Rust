use super::heartbeat_state::HeartBeatState;
use std::time::Instant;

#[derive(Debug, PartialEq, Clone)]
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
