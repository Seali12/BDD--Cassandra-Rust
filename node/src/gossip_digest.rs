use std::{net::SocketAddr, io::Error};
use crate::heart_beat_state::HeartBeatState;

#[derive(Debug)]
pub struct GossipDigest {
    pub endpoint: Result<SocketAddr, Error>,
    pub heart_beat_state: HeartBeatState,
}
