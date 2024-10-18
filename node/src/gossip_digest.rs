use crate::heartbeat_state::HeartBeatState;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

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

    pub fn serialize(gossip_digest: &HashMap<String, Self>) -> String {
        gossip_digest
            .iter()
            .map(|(id, digest)| {
                format!(
                    "{}:{}:{}:{}:{}:{}",
                    id,
                    digest.endpoint,
                    digest.load_information,
                    digest.heartbeat_state.generation,
                    digest.heartbeat_state.version,
                    digest.last_updated.elapsed().as_secs()
                )
            })
            .collect::<Vec<String>>()
            .join("|")
    }

    fn update(
        to_modify: bool,
        gossip_digest: &mut HashMap<String, Self>,
        remote_id: &str,
        remote_endpoint: String,
        remote_generation: usize,
        remote_version: usize,
        remote_last_updated: Instant,
        remote_information: String,
    ) {
        if to_modify {
            gossip_digest
                .entry(remote_id.to_string())
                .and_modify(|e| {
                    e.endpoint.clone_from(&remote_endpoint);
                    e.heartbeat_state.generation = remote_generation;
                    e.heartbeat_state.version = remote_version;
                    e.last_updated = remote_last_updated;
                    e.load_information.clone_from(&remote_information);
                })
                .or_insert(Self {
                    endpoint: remote_endpoint,
                    heartbeat_state: HeartBeatState {
                        generation: remote_generation,
                        version: remote_version,
                    },
                    last_updated: remote_last_updated,
                    load_information: remote_information,
                });
        }
    }

    fn verify_update(
        info_parts: Vec<&str>,
        gossip_digest: &mut HashMap<String, Self>,
        to_modify: bool,
        outdated_nodes: &mut Vec<String>,
    ) {
        let remote_id: String = info_parts[0].to_string();
        let remote_endpoint: String = info_parts[1].to_string();
        let remote_information: String = info_parts[2].to_string();
        let remote_generation: usize = info_parts[3].parse::<usize>().unwrap_or(0);
        let remote_version: usize = info_parts[4].parse::<usize>().unwrap_or(0);
        let remote_last_updated: Instant =
            Instant::now() - Duration::from_secs(info_parts[5].parse::<u64>().unwrap_or(0));

        let should_update: bool = if let Some(existing_digest) = gossip_digest.get(&remote_id) {
            remote_generation > existing_digest.heartbeat_state.generation
                || (remote_generation == existing_digest.heartbeat_state.generation
                    && remote_version > existing_digest.heartbeat_state.version)
        } else {
            true
        };

        if should_update {
            Self::update(
                to_modify,
                gossip_digest,
                &remote_id,
                remote_endpoint,
                remote_generation,
                remote_version,
                remote_last_updated,
                remote_information,
            );
        } else {
            outdated_nodes.push(remote_id.clone());
        }
    }

    pub fn process(
        gossip_digest: &mut HashMap<String, Self>,
        serialized_gossip: &str,
        to_modify: bool,
    ) -> Vec<String> {
        let mut outdated_nodes: Vec<String> = Vec::new();

        for node_info in serialized_gossip.split('|') {
            let info_parts: Vec<&str> = node_info.split(':').collect();

            if info_parts.len() == 6 {
                Self::verify_update(info_parts, gossip_digest, to_modify, &mut outdated_nodes);
            }
        }

        outdated_nodes
    }
}
