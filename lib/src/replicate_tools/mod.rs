//! Module for managing replication of querys between nodes and replicators
use crate::{
    crypto::{decrypt_message, encrypt_message},
    utils_node::execute_node_query,
};
use std::{
    collections::HashMap,
    io::{self, Error, Read, Write},
    net::TcpStream,
};
use std::{net::SocketAddr, time::Duration};

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

/// Handles a replicate query message, extracts and executes the query.
/// This function processes a replicate query received from a node, reconstructs the query string,
/// and calls `execute_node_query` to execute it. If the message format is invalid, it logs an error.
pub fn handle_replicate(
    parts: Vec<&str>,
    node_id: &String,
    id: &String,
    stream: &mut TcpStream,
    table_type: i32,
    nodes: &usize,
) -> io::Result<()> {
    if parts.len() >= 4 {
        let mut query: String = parts[3..].join("/");
        query.pop();
        query.pop();

        execute_node_query(&query, node_id, id, stream, "REPLICATE", table_type, nodes)?;
    } else {
        eprintln!("Invalid REPLICATE message format");
    }

    Ok(())
}

/// Replicates a query to specified replicator nodes.
/// This function sends a query to the replicator nodes of the given node, establishing a connection
/// and sending the query with its associated table type. If the connection to a replicator fails,
/// an error message is printed.
pub fn replicate_query(
    query: &str,
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: &str,
    table_type: i32,
) -> io::Result<()> {
    for (node_id, replicators_id) in replicator_nodes {
        if node_id == id {
            for replicator in replicators_id {
                let address: String = format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + replicator.parse::<usize>().unwrap_or(0)
                );
                match TcpStream::connect(address) {
                    Ok(mut stream) => {
                        let message: String =
                            format!("{}/{}/REPLICATE/{}/{}", id, 0, query, table_type);
                        let encrypted_data: Vec<u8> = encrypt_message(&message);

                        stream.write_all(&encrypted_data)?;
                    }
                    Err(e) => {
                        if !query.contains("SELECT") {
                            log_query_rep(
                                id.parse::<usize>().unwrap_or(0),
                                query,
                                replicator.parse::<usize>().unwrap_or(0),
                            );
                        }
                        println!("Failed to connect to replicator Node {}: {}", replicator, e);
                    }
                }
            }
            break;
        }
    }

    Ok(())
}

fn send_to_replicators(
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: usize,
    query: &str,
    table_type: i32,
) -> Option<Vec<u8>> {
    for (node_id, replicators) in replicator_nodes {
        if *node_id == id.to_string() {
            for replicator in replicators {
                let address: String = format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + replicator.parse::<usize>().unwrap_or(0)
                );
                match TcpStream::connect(address) {
                    Ok(mut stream) => {
                        let message: String =
                            format!("{}/{}/QUERY/{}/{}", id, 0, query, table_type);
                        let encrypted_data: Vec<u8> = encrypt_message(&message);

                        if let Err(e) = stream.write_all(&encrypted_data) {
                            eprintln!("Failed to send query to Node {}: {}", replicator, e);
                            continue;
                        }
                        let (buffer, size) = match read_replicator_response(stream, replicator) {
                            Some(value) => value,
                            None => continue,
                        };

                        let encrypted_data: &[u8] = &buffer[..size];
                        let decrypted_message: String = decrypt_message(encrypted_data);
                        return Some(decrypted_message.into());
                    }
                    Err(_) => continue,
                }
            }
        }
    }
    None
}

fn log_query_rep(id: usize, query: &str, rep_id: usize) {
    let log_message = format!("{}|{}|{}\n", id, query, rep_id);
    let address = format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + 1);
    let socket_addr: SocketAddr = match address.parse() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!("Failed to parse address {}: {}", address, e);
            return; // O maneja el error según sea necesario
        }
    };
    let stream = TcpStream::connect_timeout(&socket_addr, Duration::from_secs(1));
    match stream {
        Ok(mut stream) => {
            let message = format!("{}/{}/LOG/{}", 1, rep_id, log_message);
            let encrypted_data: Vec<u8> = encrypt_message(&message);
            if let Err(e) = stream.write_all(&encrypted_data) {
                eprintln!("Failed to send query to Node {}: {}", 1, e);
            }
        }
        Err(e) => eprintln!("Failed to send to {}: {}", address, e),
    }
}

/// This function recive and id and a query
/// then write them in a file.
/// This is what the node read to be repaired
pub fn log_query(id: usize, query: &str) {
    let log_message = format!("{}|{}\n", id, query);
    let address = format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + 1);
    let socket_addr: SocketAddr = match address.parse() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!("Failed to parse address {}: {}", address, e);
            return; // O maneja el error según sea necesario
        }
    };
    let stream = TcpStream::connect_timeout(&socket_addr, Duration::from_secs(1));
    match stream {
        Ok(mut stream) => {
            let message = format!("{}/{}/LOG/{}", 1, id, log_message);
            let encrypted_data: Vec<u8> = encrypt_message(&message);
            if let Err(e) = stream.write_all(&encrypted_data) {
                eprintln!("Failed to send query to Node {}: {}", 1, e);
            }
        }
        Err(e) => eprintln!("Failed to send to {}: {}", address, e),
    }
}

fn read_replicator_response(
    mut stream: TcpStream,
    replicator: &String,
) -> Option<([u8; 1024], usize)> {
    let mut buffer: [u8; 1024] = [0; 1024];

    let size: usize = match stream.read(&mut buffer) {
        Ok(size) if size > 0 => size,
        Ok(_) => {
            eprintln!("Connection closed by Node {}", replicator);
            return None; //siguiente iteración si no se leyó nada
        }
        Err(e) => {
            eprintln!("Failed to read response from Node {}: {}", replicator, e);
            return None; //siguiente iteración en caso de error
        }
    };

    Some((buffer, size))
}

/// Function to send a message to a specific replicator node
/// that recive as a parameter
pub fn send_to_replicator(
    replicator_nodes: &HashMap<String, Vec<String>>,
    node_id: usize,
    replicator_id: &str,
    query: &str,
    table_type: i32,
) -> Option<[u8; 1024]> {
    if let Some(replicators) = replicator_nodes.get(&node_id.to_string()) {
        if replicators.contains(&replicator_id.to_string()) {
            // Formamos la dirección para el replicador específico
            let address: String = format!(
                "{}:{}",
                BASE_IP_ADDRESS,
                BASE_PORT + replicator_id.parse::<usize>().unwrap_or(0)
            );

            if let Ok(mut stream) = TcpStream::connect(address) {
                let message: String = format!("{}/{}/QUERY/{}/{}", node_id, 0, query, table_type);

                if let Err(e) = stream.write_all(message.as_bytes()) {
                    eprintln!("Failed to send query to Node {}: {}", replicator_id, e);
                    return None;
                }

                let mut buffer: [u8; 1024] = [0; 1024];

                if let Err(e) = stream.read(&mut buffer) {
                    eprintln!("Failed to read response from Node {}: {}", replicator_id, e);
                    return None;
                }

                return Some(buffer);
            }
        }
    }

    None
}

/// Manages the scenario where a node is unavailable and handles replication.
/// This function attempts to send query to the replicator nodes. if connection is successful,
/// it processes the response. if node and its replicators are unavailable, it logs an error and
/// returns an error message.
pub fn manage_node_unavailable(
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: usize,
    query: &str,
    table_type: i32,
    e: Error,
    index: usize,
) -> String {
    if let Some(replicator_buffer) = send_to_replicators(replicator_nodes, id, query, table_type) {
        let mut decrypted_message: String = String::from_utf8_lossy(&replicator_buffer).to_string();
        if index != 0 {
            decrypted_message = decrypted_message
                .lines()
                .skip(1)
                .collect::<Vec<&str>>()
                .join("\n");
            decrypted_message
        } else {
            decrypted_message
        }
    } else {
        eprintln!(
            "Failed to connect to Node {} and all its replicators: {}",
            id, e
        );
        format!(
            "{}/0/QUERY_ERROR/Failed to connect to node and replicators",
            id
        )
    }
}
