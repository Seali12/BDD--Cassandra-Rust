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

    /* 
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
        /*
        if to_modify {
            gossip_digest
                .entry(remote_id.to_string())
                .and_modify(|e| {
                    e.endpoint.clone_from(&remote_gossip_digest.endpoint);
                    e.heartbeat_state.generation = remote_gossip_digest.heartbeat_state.generation;
                    e.heartbeat_state.version = remote_gossip_digest.heartbeat_state.version;
                    e.last_updated = remote_gossip_digest.last_updated;
                    e.load_information.clone_from(&remote_gossip_digest.load_information);
                })
                .or_insert(Self {
                    endpoint: remote_gossip_digest.endpoint,
                    heartbeat_state: HeartBeatState {
                        generation: remote_gossip_digest.heartbeat_state.generation,
                        version: remote_gossip_digest.heartbeat_state.version,
                    },
                    last_updated: remote_gossip_digest.last_updated,
                    load_information: remote_gossip_digest.load_information,
                });
        }
        */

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

        /*
        let mut remote_gossip_digest: GossipDigest = Self::new(remote_endpoint);
        remote_gossip_digest.heartbeat_state.generation = remote_generation;
        remote_gossip_digest.heartbeat_state.version = remote_version;
        remote_gossip_digest.last_updated = remote_last_updated;
        remote_gossip_digest.load_information = remote_information;

        */

        if should_update {
            /*
            Self::update(
                to_modify,
                gossip_digest,
                &remote_id,
                remote_gossip_digest
            );
            */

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
    */
}

/*
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::gossip_digest::GossipDigest;

    fn assert_correct_digest_information(gossip_digest: &GossipDigest, expected_ip_address: &str, expected_load_information: &str, expected_generation: usize, expected_version: usize) {
        assert_eq!(gossip_digest.endpoint, expected_ip_address);
        assert_eq!(gossip_digest.load_information, expected_load_information);
        assert_eq!(gossip_digest.heartbeat_state.generation, expected_generation);
        assert_eq!(gossip_digest.heartbeat_state.version, expected_version);
    }

    #[test]
    fn assert_gossip_digest_correct_initialization() {
        let ip_address: &str = "127.0.0.1";
        let gossip_digest: GossipDigest = GossipDigest::new(ip_address.clone().to_string());

        assert_correct_digest_information(&gossip_digest, ip_address, "", 0, 0);
        assert!(gossip_digest.last_updated.elapsed().as_secs() < 1);
    }

    #[test]
    fn assert_gossip_digest_correct_serialization_with_1_node() {
        let mut gossip_map: HashMap<String, GossipDigest> = HashMap::new();
        gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        
        let serialized: String = GossipDigest::serialize(&gossip_map);

        println!("{:?}", serialized);
        
        assert_eq!(serialized, "1:127.0.0.1::0:0:0");
    }

    #[test]
    fn assert_gossip_digest_correct_serialization_with_various_nodes() {
        let mut gossip_map: HashMap<String, GossipDigest> = HashMap::new();
        gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("2".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("3".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        
        let serialized: String = GossipDigest::serialize(&gossip_map);

        assert!(serialized.contains("1:127.0.0.1::0:0:0"));
        assert!(serialized.contains("2:127.0.0.1::0:0:0"));
        assert!(serialized.contains("3:127.0.0.1::0:0:0"));
    }

    #[test]
    fn assert_gossip_digest_process_with_no_outdated_nodes_and_one_node() {
        let mut gossip_map: HashMap<String, GossipDigest> = HashMap::new();
        gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));

        let serialized_gossip: &str = "1:192.168.1.1:Info:1:1:0";

        let outdated_nodes: Vec<String> = GossipDigest::process(&mut gossip_map, serialized_gossip, true);
        
        assert!(outdated_nodes.is_empty());

        let updated_digest: &GossipDigest = gossip_map.get("1").unwrap();

        assert_correct_digest_information(updated_digest, "192.168.1.1", "Info", 1, 1);
    }

    #[test]
    fn assert_gossip_digest_process_with_one_outdated_node_and_one_node() {
        let mut gossip_map: HashMap<String, GossipDigest> = HashMap::new();
        gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));

        let serialized_gossip: &str = "1:192.168.1.1:Old Info:0:0:10";

        let outdated_nodes: Vec<String> = GossipDigest::process(&mut gossip_map, serialized_gossip, true);
        
        assert_eq!(outdated_nodes, vec!["1".to_string()]);

        let old_digest: &GossipDigest = gossip_map.get("1").unwrap();

        assert_correct_digest_information(old_digest, "127.0.0.1", "", 0, 0);
    }

    #[test]
    fn assert_gossip_digest_process_with_no_outdated_nodes_and_various_nodes() {
        let mut gossip_map: HashMap<String, GossipDigest> = HashMap::new();
        gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("2".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("3".to_string(), GossipDigest::new("127.0.0.1".to_string()));

        let serialized_gossip: &str = "1:192.168.1.1:Info:1:1:0|2:192.168.1.1:Info:1:1:0|3:192.168.1.1:Info:1:1:0";

        let outdated_nodes: Vec<String> = GossipDigest::process(&mut gossip_map, serialized_gossip, true);
   
        assert!(outdated_nodes.is_empty());

        let updated_first_digest: &GossipDigest = gossip_map.get("1").unwrap();
        assert_correct_digest_information(updated_first_digest, "192.168.1.1", "Info", 1, 1);

        let updated_second_digest: &GossipDigest = gossip_map.get("2").unwrap();
        assert_correct_digest_information(updated_second_digest, "192.168.1.1", "Info", 1, 1);

        let updated_third_digest: &GossipDigest = gossip_map.get("3").unwrap();
        assert_correct_digest_information(updated_third_digest, "192.168.1.1", "Info", 1, 1);
    }

    #[test]
    fn assert_gossip_digest_process_with_one_outdated_node_and_various_nodes() {
        let mut gossip_map: HashMap<String, GossipDigest> = HashMap::new();
        gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("2".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("3".to_string(), GossipDigest::new("127.0.0.1".to_string()));

        let serialized_gossip: &str = "1:192.168.1.1:Info:1:1:0|2:192.168.1.1:Old Info:0:0:10|3:192.168.1.1:Info:1:1:0";

        let outdated_nodes: Vec<String> = GossipDigest::process(&mut gossip_map, serialized_gossip, true);
   
        assert_eq!(outdated_nodes, vec!["2".to_string()]);

        let updated_first_digest: &GossipDigest = gossip_map.get("1").unwrap();
        assert_correct_digest_information(updated_first_digest, "192.168.1.1", "Info", 1, 1);

        let old_second_digest: &GossipDigest = gossip_map.get("2").unwrap();
        assert_correct_digest_information(old_second_digest, "127.0.0.1", "", 0, 0);

        let updated_third_digest: &GossipDigest = gossip_map.get("3").unwrap();
        assert_correct_digest_information(updated_third_digest, "192.168.1.1", "Info", 1, 1);
    }

    #[test]
    fn assert_gossip_digest_process_with_various_outdated_nodes_and_various_nodes() {
        let mut gossip_map: HashMap<String, GossipDigest> = HashMap::new();
        gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("2".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        gossip_map.insert("3".to_string(), GossipDigest::new("127.0.0.1".to_string()));

        let serialized_gossip: &str = "1:192.168.1.1:Old Info:0:0:10|2:192.168.1.1:Old Info:0:0:10|3:192.168.1.1:Info:1:1:0";

        let outdated_nodes: Vec<String> = GossipDigest::process(&mut gossip_map, serialized_gossip, true);
   
        assert_eq!(outdated_nodes, vec!["1".to_string(), "2".to_string()]);

        let old_first_digest: &GossipDigest = gossip_map.get("1").unwrap();
        assert_correct_digest_information(old_first_digest, "127.0.0.1", "", 0, 0);

        let old_second_digest: &GossipDigest = gossip_map.get("2").unwrap();
        assert_correct_digest_information(old_second_digest, "127.0.0.1", "", 0, 0);

        let updated_third_digest: &GossipDigest = gossip_map.get("3").unwrap();
        assert_correct_digest_information(updated_third_digest, "192.168.1.1", "Info", 1, 1);
    }
}
*/