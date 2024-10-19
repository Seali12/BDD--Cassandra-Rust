use rand::seq::SliceRandom;
use std::{
    collections::HashMap,
    io::Read,
    net::TcpStream,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::{gossip_digest::GossipDigest, heartbeat_state::HeartBeatState};
use std::io;
use std::io::Write;

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

// Borrar esta función porque está en el archivo gossip_digest
pub fn serialize_gossip_digest(gossip_digest: &HashMap<String, GossipDigest>) -> String {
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

// Borrar esta función porque está en el archivo gossip_digest
pub fn process_gossip(
    gossip_digest: &mut HashMap<String, GossipDigest>,
    serialized_gossip: &str,
    to_modify: bool,
) -> Vec<String> {
    let mut outdated_nodes: Vec<String> = Vec::new();

    for node_info in serialized_gossip.split('|') {
        let info_parts: Vec<&str> = node_info.split(':').collect();

        if info_parts.len() == 6 {
            let remote_id = info_parts[0].to_string();
            let remote_endpoint = info_parts[1].to_string();
            let remote_information = info_parts[2].to_string();
            let remote_generation = info_parts[3].parse::<usize>().unwrap_or(0);
            let remote_version = info_parts[4].parse::<usize>().unwrap_or(0);
            let remote_last_updated =
                Instant::now() - Duration::from_secs(info_parts[5].parse::<u64>().unwrap_or(0));

            let should_update = if let Some(existing_digest) = gossip_digest.get(&remote_id) {
                remote_generation > existing_digest.heartbeat_state.generation
                    || (remote_generation == existing_digest.heartbeat_state.generation
                        && remote_version > existing_digest.heartbeat_state.version)
            } else {
                true
            };

            if should_update {
                if to_modify {
                    gossip_digest
                        .entry(remote_id.clone())
                        .and_modify(|e| {
                            e.endpoint.clone_from(&remote_endpoint);
                            e.heartbeat_state.generation = remote_generation;
                            e.heartbeat_state.version = remote_version;
                            e.last_updated = remote_last_updated;
                            e.load_information.clone_from(&remote_information);
                        })
                        .or_insert(GossipDigest {
                            endpoint: remote_endpoint,
                            heartbeat_state: HeartBeatState {
                                generation: remote_generation,
                                version: remote_version,
                            },
                            last_updated: remote_last_updated,
                            load_information: remote_information,
                        });

                    //println!("Updated information for Node {}", remote_id);
                }
            } else {
                outdated_nodes.push(remote_id.clone());
            }
        }
    }

    outdated_nodes
}

pub fn handle_ack_message(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    message: &str,
) {
    let parts: Vec<&str> = message.split(',').collect();
    if parts.len() >= 4 && parts[2] == "ACK" {
        let mut gossip_digest_guard = gossip_digest.lock().unwrap();
        process_gossip(&mut gossip_digest_guard, parts[3], true);
    }
}

pub fn send_ack2(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    id: &str,
    node_id: &str,
    outdated_nodes: Vec<String>,
) {
    if outdated_nodes.is_empty() {
        return;
    }

    let gossip_digest_guard = gossip_digest.lock().unwrap();
    let mut ack2_gossip = String::new();

    for node in outdated_nodes {
        if let Some(digest) = gossip_digest_guard.get(&node) {
            ack2_gossip.push_str(&format!(
                "{}:{}:{}:{}:{}|",
                node,
                digest.endpoint,
                digest.heartbeat_state.generation,
                digest.heartbeat_state.version,
                digest.last_updated.elapsed().as_secs()
            ));
        }
    }

    if !ack2_gossip.is_empty() {
        ack2_gossip.pop(); // elimino '|'
        let message = format!(
            "{},{},ACK2,{}",
            id, gossip_digest_guard[id].heartbeat_state.version, ack2_gossip
        );

        if let Ok(mut stream) = TcpStream::connect(format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
        )) {
            if stream.write_all(message.as_bytes()).is_ok() {
                //println!("Envie ACK2 al nodo {}, mensaje: {}", node_id, message);
            } else {
                //println!("Fallo al enviar ACK2 al nodo {}", node_id);
            }
        } else {
            println!("Fallo al conectar con el nodo {} para ACK2", node_id);
        }
    }
}

pub fn send_syn_to_random_nodes(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    id: &str,
    neighbors: &Arc<Mutex<Vec<String>>>,
) {
    let gossip_digest_guard = gossip_digest.lock().unwrap();
    let serialized_gossip = serialize_gossip_digest(&gossip_digest_guard);
    let neighbors = neighbors.lock().unwrap().clone();
    drop(gossip_digest_guard);

    let available_neighbors: Vec<String> = neighbors
        .into_iter()
        .filter(|node_id| node_id != id)
        .collect();

    // Seleccionar hasta 3 nodos aleatorios
    let mut rng = rand::thread_rng();
    let selected_nodes: Vec<String> = available_neighbors
        .choose_multiple(&mut rng, 3.min(available_neighbors.len()))
        .cloned()
        .collect();

    for node_id in selected_nodes {
        let _ = send_syn_to_node(gossip_digest, id, &node_id, &serialized_gossip);
    }
}

fn send_syn_to_node(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    id: &str,
    node_id: &str,
    serialized_gossip: &str,
) -> io::Result<()> {
    let mut stream = TcpStream::connect_timeout(
        &format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
        )
        .parse()
        .unwrap(),
        Duration::from_secs(5),
    )?;

    let gossip_digest_guard = gossip_digest.lock().unwrap();
    let message = format!(
        "{},{},SYN,{}",
        id, gossip_digest_guard[id].heartbeat_state.version, serialized_gossip
    );
    drop(gossip_digest_guard);

    stream.write_all(message.as_bytes())?;

    // Esperar y procesar la respuesta ACK
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut response = [0; 1024];
    match stream.read(&mut response) {
        Ok(size) if size > 0 => {
            let response_str = String::from_utf8_lossy(&response[..size]);
            handle_ack_message(gossip_digest, &response_str);
        }
        Ok(_) => println!("Conexión cerrada por el nodo {}", node_id),
        Err(e) => println!("Error al recibir respuesta del nodo {}: {}", node_id, e),
    }

    Ok(())
}
