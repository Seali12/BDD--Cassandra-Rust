
//! This module provides functions and utilities to initialize nodes and manage network
//! connections. It includes neighbor generation, connection
//! replacement, and configuration settings for IP and port management.

use super::protocols::gossip_digest::GossipDigest;
use rand::Rng;
use std::{
    collections::{HashMap, HashSet},
    io::{self, Error},
    net::{SocketAddr, TcpListener},
    sync::{Arc, MutexGuard},
};

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";


///Extracts the IP address from a `TcpListener` socket and returned as a string

pub fn take_ip_address_from_socket(listener: &TcpListener) -> io::Result<String> {
    let socket_address: SocketAddr = listener.local_addr()?;
    let string_socket_address: String = socket_address.to_string();
    let vector_socket_address: Vec<&str> = string_socket_address.split(':').collect();

    Ok(vector_socket_address[0].to_string())
}

/// Initializes a node's listener on a specific port based on its id
/// and assign a gossip_digest

pub fn initilize_node_information(
    id: &str,
) -> Result<(TcpListener, HashMap<String, GossipDigest>), Error> {
    let port: usize = BASE_PORT + id.parse::<usize>().unwrap_or(0);
    let listener: TcpListener = TcpListener::bind(format!("{}:{}", BASE_IP_ADDRESS, port))?;
    let mut node_information_for_gossip: HashMap<String, GossipDigest> = HashMap::new();
    let mut ip_address: String = take_ip_address_from_socket(&listener)?;
    ip_address.pop();
    ip_address.push_str(id);
    node_information_for_gossip.insert(id.to_owned(), GossipDigest::new(ip_address.clone()));
    Ok((listener, node_information_for_gossip))
}

///  Assing to each node the replicators
///  this replicators are constants during the run.

pub fn initialize_replicators() -> HashMap<String, Vec<String>> {
    let mut replicators_map: HashMap<String, Vec<String>> = HashMap::new();
    for id_i32 in 1..=8 {
        let id = id_i32.to_string();
        let mut replicators: Vec<String> = Vec::new();

        if id_i32 == 1 {
            replicators.push("8".to_string());
            replicators.push("2".to_string());
        } else if id_i32 == 8 {
            replicators.push("7".to_string());
            replicators.push("1".to_string());
        } else {
            let id_left = (id_i32 - 1).to_string(); // Nodo a la izquierda
            let id_right = (id_i32 + 1).to_string(); // Nodo a la derecha
            replicators.push(id_left);
            replicators.push(id_right);
        }
        // Insertar los replicadores en el HashMap
        replicators_map.insert(id, replicators);
    }
    replicators_map
}

/// Generate a random neighbors for a node, they are diferent from
/// the actual node. This is for Sampling Protocol, the neighbors changes
/// each twenty seconds.

pub fn generate_rand_neighbors(
    rng: &mut rand::prelude::ThreadRng,
    id: &Arc<String>,
    current_neighbors: HashSet<String>,
) -> Vec<String> {
    let mut new_neighbors = Vec::new();
    while new_neighbors.len() < 2 {
        let rand_neighbor = rng.gen_range(2..=8).to_string();
        if rand_neighbor != **id
            && !current_neighbors.contains(&rand_neighbor)
            && !new_neighbors.contains(&rand_neighbor)
        {
            new_neighbors.push(rand_neighbor);
        }
    }
    new_neighbors
}

/// Replaces the old neighbors connections for the new ones
/// in local and global data structure

pub fn replace_neighbors(
    replaceable_neighbors: Vec<String>,
    new_neighbors: Vec<String>,
    mut neighbors_guard: MutexGuard<'_, Vec<String>>,
    mut node_connections_guard: MutexGuard<'_, HashMap<String, Vec<String>>>,
    id: &Arc<String>,
) {
    for (old, new) in replaceable_neighbors.iter().zip(new_neighbors.iter()) {
        if let Some(index) = neighbors_guard.iter().position(|x| x == old) {
            neighbors_guard[index].clone_from(new);
        }
        if let Some(connections) = node_connections_guard.get_mut(&**id) {
            if let Some(pos) = connections.iter().position(|x| x == old) {
                connections[pos].clone_from(new);
            }
        }
        if let Some(old_connections) = node_connections_guard.get_mut(old) {
            old_connections.retain(|x| x != &**id);
        }
        node_connections_guard
            .entry(new.clone())
            .or_default()
            .push(id.to_string());
    }
}
