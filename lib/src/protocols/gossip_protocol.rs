//! This module implements gossip message processing functions
//! enabling synchronization and state updates across neighboring nodes.
//!

use rand::{rngs::ThreadRng, seq::SliceRandom, thread_rng};
use std::{
    borrow::Cow,
    collections::HashMap,
    io::Read,
    net::TcpStream,
    sync::{Arc, Mutex, MutexGuard},
    thread,
    time::{Duration, Instant},
};

use super::gossip_digest::GossipDigest;
use super::heartbeat_state::HeartBeatState;
use std::io;
use std::io::Write;

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";


use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes::{cipher::generic_array::GenericArray, Aes128};

fn get_fixed_key() -> [u8; 16] {
    let key = "encriptacionkey1"; // Clave fija
    let mut key_bytes = [0u8; 16];
    key_bytes.copy_from_slice(key.as_bytes());
    key_bytes
}


/// Función para encriptar un mensaje
fn encrypt_message(message: &str) -> Vec<u8> {
    let key = get_fixed_key(); // Generar la clave fija
    let cipher = Aes128::new(GenericArray::from_slice(&key));

    let mut buffer = message.as_bytes().to_vec();

    // Asegurar que el tamaño sea múltiplo de 16 bytes (bloques de AES)
    let padding_length = 16 - (buffer.len() % 16);
    buffer.extend(vec![0; padding_length]);

    // Encriptar cada bloque
    let mut encrypted_message = Vec::new();
    for chunk in buffer.chunks_exact_mut(16) {
        let mut block = GenericArray::clone_from_slice(chunk);
        cipher.encrypt_block(&mut block);
        encrypted_message.extend_from_slice(&block);
    }

    encrypted_message
}


/// Función para desencriptar un mensaje
fn decrypt_message(encrypted_data: &[u8]) -> String {
    let key = get_fixed_key(); // Generar la clave fija
    let cipher = Aes128::new(GenericArray::from_slice(&key));

    let mut decrypted_message = Vec::new();

    // Desencriptar cada bloque
    for chunk in encrypted_data.chunks_exact(16) {
        let mut block = GenericArray::clone_from_slice(chunk);
        cipher.decrypt_block(&mut block);
        decrypted_message.extend_from_slice(&block);
    }

    // Eliminar el padding (ceros)
    let message = String::from_utf8(decrypted_message)
        .unwrap_or_else(|_| "Error al decodificar el mensaje".to_string());

    message.trim_end_matches('\0').to_string()
}


/// Represents basic information about a remote node, including its id,
///  endpoint address, generation, version, last update time, and additional information.
struct RemoteNodeInfo {
    id: String,
    endpoint: String,
    generation: usize,
    version: usize,
    last_updated: Instant,
    information: String,
}

/// Converts a `HashMap` containing node digests into a serialized string
/// This format enables messages to be transmitted and parsed easily at the other
/// end of the gossip protocol.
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

/// Processes a serialized gossip message, updating node states in the `HashMap`
/// and returning outdated nodes.
pub fn process_gossip(
    gossip_digest: &mut HashMap<String, GossipDigest>,
    serialized_gossip: &str,
    to_modify: bool,
) -> Vec<String> {
    let mut outdated_nodes: Vec<String> = Vec::new();

    for node_info in serialized_gossip.split('|') {
        let info_parts: Vec<&str> = node_info.split(':').collect();
        if info_parts.len() == 6 {
            let remote_info = RemoteNodeInfo {
                id: info_parts[0].to_string(),
                endpoint: info_parts[1].to_string(),
                generation: info_parts[3].parse::<usize>().unwrap_or(0),
                version: info_parts[4].parse::<usize>().unwrap_or(0),
                last_updated: Instant::now()
                    - Duration::from_secs(info_parts[5].parse::<u64>().unwrap_or(0)),
                information: info_parts[2].to_string(),
            };

            let should_update = if let Some(existing_digest) = gossip_digest.get(&remote_info.id) {
                remote_info.generation > existing_digest.heartbeat_state.generation
                    || (remote_info.generation == existing_digest.heartbeat_state.generation
                        && remote_info.version > existing_digest.heartbeat_state.version)
            } else {
                true
            };
            if should_update {
                update_info(gossip_digest, &remote_info, to_modify);
            } else {
                outdated_nodes.push(remote_info.id);
            }
        }
    }
    outdated_nodes
}

fn update_info(
    gossip_digest: &mut HashMap<String, GossipDigest>,
    remote_info: &RemoteNodeInfo,
    to_modify: bool,
) {
    if to_modify {
        gossip_digest
            .entry(remote_info.id.clone())
            .and_modify(|e| {
                e.endpoint.clone_from(&remote_info.endpoint);
                e.heartbeat_state.generation = remote_info.generation;
                e.heartbeat_state.version = remote_info.version;
                e.last_updated = remote_info.last_updated;
                e.load_information.clone_from(&remote_info.information);
            })
            .or_insert(GossipDigest {
                endpoint: remote_info.endpoint.clone(),
                heartbeat_state: HeartBeatState {
                    generation: remote_info.generation,
                    version: remote_info.version,
                },
                last_updated: remote_info.last_updated,
                load_information: remote_info.information.clone(),
            });
    }
}

/// Process a messages ACK from the node, and verifies that the data in gossip_diggest
/// is ip-to-date
pub fn handle_ack_message(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    message: &str,
) -> io::Result<()> {
    let parts: Vec<&str> = message.split(',').collect();

    if parts.len() >= 4 && parts[2] == "ACK" {
        let mut gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> = gossip_digest
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

        process_gossip(&mut gossip_digest_guard, parts[3], true);
    }

    Ok(())
}

fn save_digest(
    gossip_digest_guard: &MutexGuard<'_, HashMap<String, GossipDigest>>,
    node: String,
    ack2_gossip: &mut String,
) {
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

fn send_ack2(
    mut ack2_gossip: String,
    id: &str,
    gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>>,
    node_id: &str,
) {
    ack2_gossip.pop(); // elimino '|'

    let message: String = format!(
        "{},{},ACK2,{}",
        id, gossip_digest_guard[id].heartbeat_state.version, ack2_gossip
    );
    let encrypted_data = encrypt_message(&message);
    if let Ok(mut stream) = TcpStream::connect(format!(
        "{}:{}",
        BASE_IP_ADDRESS,
        BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
    )) {
        if stream.write_all(&encrypted_data).is_err() {
            println!("Fallo al enviar ACK2 al nodo {}", node_id);
        }
    } else {
        println!("Fallo al conectar con el nodo {} para ACK2", node_id);
    }
}

/// Handles a messages ACK2 from the node, and verifies that the node have
/// correct inforamtion
pub fn handle_ack2_message(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    id: &str,
    node_id: &str,
    outdated_nodes: Vec<String>,
) -> io::Result<()> {
    if outdated_nodes.is_empty() {
        return Ok(());
    }

    let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
        gossip_digest
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

    let mut ack2_gossip: String = String::new();
    for node in outdated_nodes {
        save_digest(&gossip_digest_guard, node, &mut ack2_gossip);
    }
    if !ack2_gossip.is_empty() {
        send_ack2(ack2_gossip, id, gossip_digest_guard, node_id);
    }
    Ok(())
}

fn read_from_stream(
    mut stream: TcpStream,
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    node_id: &str,
) -> Result<(), io::Error> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;

    let mut response: [u8; 1024] = [0; 1024];
    match stream.read(&mut response) {
        Ok(size) if size > 0 => {
            let encrypted_data = &response[..size];
            let decrypted_message = decrypt_message(encrypted_data);
            handle_ack_message(gossip_digest, &decrypted_message)?;
        }
        Ok(_) => println!("Conexión cerrada por el nodo {}", node_id),
        Err(e) => println!("Error al recibir respuesta del nodo {}: {}", node_id, e),
    };

    Ok(())
}

fn send_syn_to_node(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    id: &str,
    node_id: &str,
    serialized_gossip: &str,
) -> io::Result<()> {
    let mut stream: TcpStream = TcpStream::connect_timeout(
        &format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
        )
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Error parsing: {:?}", e)))?,
        Duration::from_secs(5),
    )?;
    let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
        gossip_digest
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

    let message: String = format!(
        "{},{},SYN,{}",
        id, gossip_digest_guard[id].heartbeat_state.version, serialized_gossip
    );
    drop(gossip_digest_guard);
    let encrypted_message = encrypt_message(&message);
    stream.write_all(&encrypted_message)?;
    read_from_stream(stream, gossip_digest, node_id)?;
    Ok(())
}

/// Send SYN gossip message to a randomly select nodes from the neighbors
pub fn send_syn_to_random_nodes(
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
    id: &str,
    neighbors: &Arc<Mutex<Vec<String>>>,
) -> io::Result<()> {
    let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
        gossip_digest
            .lock()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

    let serialized_gossip: String = serialize_gossip_digest(&gossip_digest_guard);
    let neighbors: Vec<String> = neighbors
        .lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
        .clone();
    drop(gossip_digest_guard);

    let selected_nodes = choose_nodes(neighbors, id);

    for node_id in selected_nodes {
        let _ = send_syn_to_node(gossip_digest, id, &node_id, &serialized_gossip);
    }

    Ok(())
}

fn choose_nodes(neighbors: Vec<String>, id: &str) -> Vec<String> {
    let available_neighbors: Vec<String> = neighbors
        .into_iter()
        .filter(|node_id| node_id != id)
        .collect();
    let mut rng: ThreadRng = thread_rng();
    let selected_nodes: Vec<String> = available_neighbors
        .choose_multiple(&mut rng, 3.min(available_neighbors.len()))
        .cloned()
        .collect();
    selected_nodes
}

pub fn handle_syn(
    id: &str,
    gossip_digest_guard: &mut HashMap<String, GossipDigest>,
    parts: Vec<&str>,
    stream: &mut TcpStream,
    gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
) -> io::Result<()> {
    let outdated_nodes = process_gossip(gossip_digest_guard, parts[3], false);

    let ack_gossip = serialize_gossip_digest(gossip_digest_guard);
    let response = format!(
        "{},{},ACK,{}",
        id, gossip_digest_guard[id].heartbeat_state.version, ack_gossip
    );
    let encrypted_data = encrypt_message(&response);
    stream.write_all(&encrypted_data)?;

    let gossip_digest_clone = Arc::clone(gossip_digest);
    let id_clone = id.to_string();
    let node_id_clone = parts[0].to_string();
    thread::spawn(move || {
        let _ = handle_ack2_message(
            &gossip_digest_clone,
            &id_clone,
            &node_id_clone,
            outdated_nodes,
        );
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn assert_correct_digest_information(
        gossip_digest: &GossipDigest,
        expected_ip_address: &str,
        expected_load_information: &str,
        expected_generation: usize,
        expected_version: usize,
    ) {
        assert_eq!(gossip_digest.endpoint, expected_ip_address);
        assert_eq!(gossip_digest.load_information, expected_load_information);
        assert_eq!(
            gossip_digest.heartbeat_state.generation,
            expected_generation
        );
        assert_eq!(gossip_digest.heartbeat_state.version, expected_version);
    }

    fn assert_correct_handle_ack_message(
        message: &str,
    ) -> Arc<Mutex<HashMap<String, GossipDigest>>> {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::new(Mutex::new(HashMap::new()));

        // pongo en un bloque de codigo para no bloquear la ejecución del test
        {
            let mut gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        }

        let result: Result<(), io::Error> = handle_ack_message(&gossip_digest, message);

        assert!(result.is_ok());

        gossip_digest
    }

    fn assert_correct_sending_ack2_message(
        outdated_nodes: Vec<String>,
    ) -> (Arc<Mutex<HashMap<String, GossipDigest>>>, GossipDigest) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::new(Mutex::new(HashMap::new()));

        // pongo en un bloque de codigo para no bloquear la ejecución del test
        {
            let mut gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        }

        // pongo en un bloque de codigo para no bloquear la ejecución del test
        let initial_digest: GossipDigest = {
            let gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            gossip_map.get("1").unwrap().clone()
        };

        let result: Result<(), io::Error> =
            handle_ack2_message(&gossip_digest, "1", "0", outdated_nodes);
        assert!(result.is_ok());

        (gossip_digest, initial_digest)
    }

    fn assert_correct_sending_syn_message(
        neighbors: Vec<String>,
    ) -> Arc<Mutex<HashMap<String, GossipDigest>>> {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::new(Mutex::new(HashMap::new()));

        // pongo en un bloque de codigo para no bloquear la ejecución del test
        {
            let mut gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();

            gossip_map.insert("1".to_string(), GossipDigest::new("127.0.0.1".to_string()));
            gossip_map.insert("2".to_string(), GossipDigest::new("127.0.0.1".to_string()));
            gossip_map.insert("3".to_string(), GossipDigest::new("127.0.0.1".to_string()));
            gossip_map.insert("4".to_string(), GossipDigest::new("127.0.0.1".to_string()));
        }

        // pongo en un bloque de codigo para no bloquear la ejecución del test
        let neighbors: Arc<Mutex<Vec<String>>> = { Arc::new(Mutex::new(neighbors)) };

        let result: Result<(), io::Error> =
            send_syn_to_random_nodes(&gossip_digest, "1", &neighbors);

        assert!(result.is_ok());

        gossip_digest
    }

    #[test]
    fn assert_node_handles_ack_message_and_updates_gossip_digest_information() {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            assert_correct_handle_ack_message("1,5,ACK,1:192.168.1.1:Info:1:1:0");

        // pongo en un bloque de codigo para no bloquear la ejecución del test
        {
            let gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            let updated_digest: &GossipDigest = gossip_map.get("1").unwrap();

            assert_correct_digest_information(updated_digest, "192.168.1.1", "Info", 1, 1);
        }
    }

    #[test]
    fn assert_node_handles_ack_message_and_does_not_update_gossip_digest_information() {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            assert_correct_handle_ack_message("1,30,ACK,1:192.168.1.1:Old Info:0:0:10");

        // pongo en un bloque de codigo para no bloquear la ejecución del test
        {
            let gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            let old_digest: &GossipDigest = gossip_map.get("1").unwrap();

            assert_correct_digest_information(old_digest, "127.0.0.1", "", 0, 0);
        }
    }

    #[test]
    fn assert_node_sends_ack2_message_with_outdated_nodes_and_it_does_not_update_gossip_digest_information(
    ) {
        let (gossip_digest, initial_digest) =
            assert_correct_sending_ack2_message(vec!["1".to_string()]);

        {
            let gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            let updated_digest: &GossipDigest = gossip_map.get("1").unwrap();

            assert_correct_digest_information(
                &initial_digest,
                &updated_digest.endpoint,
                &initial_digest.load_information,
                initial_digest.heartbeat_state.generation,
                initial_digest.heartbeat_state.version,
            );
        }
    }

    #[test]
    fn assert_node_sends_ack2_message_with_no_outdated_nodes_and_it_does_not_update_gossip_digest_information(
    ) {
        let (gossip_digest, initial_digest) = assert_correct_sending_ack2_message(vec![]);

        {
            let gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            let updated_digest: &GossipDigest = gossip_map.get("1").unwrap();

            assert_correct_digest_information(
                &initial_digest,
                &updated_digest.endpoint,
                &initial_digest.load_information,
                initial_digest.heartbeat_state.generation,
                initial_digest.heartbeat_state.version,
            );
        }
    }

    #[test]
    fn assert_node_sends_syn_message_with_no_neighbors_and_does_not_update_gossip_digest_information(
    ) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            assert_correct_sending_syn_message(vec![]);

        {
            let gossip_map: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            let old_digest: &GossipDigest = gossip_map.get("1").unwrap();

            assert_correct_digest_information(old_digest, "127.0.0.1", "", 0, 0);
        }
    }
}
