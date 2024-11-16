use crate::utils_node::{execute_node_query, initialize_replicators};
use std::{
    collections::HashMap,
    io::{self, Error, Read, Write},
    net::TcpStream,
    path::PathBuf,
};

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

pub fn handle_replicate(
    parts: Vec<&str>,
    node_id: &String,
    id: &String,
    stream: &mut TcpStream,
    table_type: i32,
) -> io::Result<()> {
    if parts.len() >= 4 {
        let mut query = parts[3..].join(",");
        query.pop();
        query.pop();
        execute_node_query(&query, node_id, id, stream, "REPLICATE", table_type)?;
    } else {
        eprintln!("Invalid REPLICATE message format");
    }
    Ok(())
}

pub fn replicate_query(
    query: &str,
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: &str,
    table_type: i32,
) -> io::Result<()> {
    for (node_id, replicators_id) in replicator_nodes {
        if node_id == id {
            for replicator in replicators_id {
                let address = format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + replicator.parse::<usize>().unwrap_or(0)
                );
                match TcpStream::connect(address) {
                    Ok(mut stream) => {
                        let message = format!("{},{},REPLICATE,{},{}", id, 0, query, table_type);
                        stream.write_all(message.as_bytes())?;
                    }
                    Err(e) => {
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
) -> Option<[u8; 1024]> {
    for (node_id, replicators) in replicator_nodes {
        if *node_id == id.to_string() {
            for replicator in replicators {
                let address = format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + replicator.parse::<usize>().unwrap_or(0)
                );
                match TcpStream::connect(address) {
                    Ok(mut stream) => {
                        let message = format!("{},{},QUERY,{},{}", id, 0, query, table_type);
                        if let Err(e) = stream.write_all(message.as_bytes()) {
                            eprintln!("Failed to send query to Node {}: {}", replicator, e);
                            continue;
                        }
                        let mut buffer = [0; 1024];
                        if let Err(e) = stream.read(&mut buffer) {
                            eprintln!("Failed to read response from Node {}: {}", replicator, e);
                            continue;
                        }
                        return Some(buffer);
                    }
                    Err(_) => continue,
                }
            }
        }
    }
    None
}

/// Fnction to send a message to a specific replicator node
/// that recive as a parameter
pub fn send_to_replicator(
    replicator_nodes: &HashMap<String, Vec<String>>,
    node_id: usize,
    replicator_id: &str,
    query: &str,
    table_type: i32,
) -> Option<[u8; 1024]> {
    // Buscamos el nodo por ID
    if let Some(replicators) = replicator_nodes.get(&node_id.to_string()) {
        // Verificamos si el replicador específico existe
        if replicators.contains(&replicator_id.to_string()) {
            // Formamos la dirección para el replicador específico
            let address = format!(
                "{}:{}",
                BASE_IP_ADDRESS,
                BASE_PORT + replicator_id.parse::<usize>().unwrap_or(0)
            );
            // Intentamos conectar con el replicador
            if let Ok(mut stream) = TcpStream::connect(address) {
                let message = format!("{},{},QUERY,{},{}", node_id, 0, query, table_type);

                // Enviamos la query
                if let Err(e) = stream.write_all(message.as_bytes()) {
                    eprintln!("Failed to send query to Node {}: {}", replicator_id, e);
                    return None;
                }
                // Leemos la respuesta
                let mut buffer = [0; 1024];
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

pub fn manage_node_unavailable(
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: usize,
    query: &str,
    table_type: i32,
    e: Error,
) -> String {
    if let Some(replicator_buffer) = send_to_replicators(replicator_nodes, id, query, table_type) {
        String::from_utf8_lossy(&replicator_buffer).to_string()
    } else {
        eprintln!(
            "Failed to connect to Node {} and all its replicators: {}",
            id, e
        );
        format!(
            "{},0,QUERY_ERROR,Failed to connect to node and replicators",
            id
        )
    }
}

fn copy_table_data(from_node: &str, to_node: &str, table_name: &str) -> io::Result<()> {
    let current_dir = PathBuf::from("../node/");
    let source_path = current_dir
        .join("tablas")
        .join(format!("nodo{}", from_node))
        .join(format!("{}.csv", table_name));

    let dest_path = current_dir
        .join("tablas")
        .join(format!("nodo{}", to_node))
        .join(format!("{}.csv", table_name));

    if let Some(parent) = dest_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if source_path.exists() {
        std::fs::copy(source_path, dest_path)?;
    }

    Ok(())
}

pub fn update_node_data(node_id: &str, source_replicator: &str) -> io::Result<()> {
    copy_table_data(
        source_replicator,
        node_id,
        &format!("estadoVuelosOrigen{}", node_id),
    )?;
    copy_table_data(
        source_replicator,
        node_id,
        &format!("estadoVuelosDestino{}", node_id),
    )?;
    copy_table_data(
        source_replicator,
        node_id,
        &format!("seguimientoVuelos{}", node_id),
    )?;

    let replicators = if let Some(replicator_nodes) = initialize_replicators().get(node_id) {
        replicator_nodes.clone()
    } else {
        return Ok(());
    };
    //tablas de los replicadores
    for replicator_id in replicators {
        copy_table_data(
            source_replicator,
            node_id,
            &format!("estadoVuelosOrigen{}", replicator_id),
        )?;
        copy_table_data(
            source_replicator,
            node_id,
            &format!("estadoVuelosDestino{}", replicator_id),
        )?;
        copy_table_data(
            source_replicator,
            node_id,
            &format!("seguimientoVuelos{}", replicator_id),
        )?;
    }
    Ok(())
}
