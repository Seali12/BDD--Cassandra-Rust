//! This module provides functions and utilities to initialize nodes and manage network
//! connections. It includes neighbor generation, connection
//! replacement, and configuration settings for IP and port management.

use crate::{
    cql::{
        errors::{ErrorCql, GenericResult},
        execute::execute_query,
        parser::{add_id_to_table_name, parser, prepare_query_for_parser},
    },
    protocols::native_protocol::{handle_error, process_query_result, Frame, OpCode},
};

use super::protocols::gossip_digest::GossipDigest;
use rand::Rng;
use std::{
    collections::{HashMap, HashSet},
    env,
    fs::OpenOptions,
    io::{self, Error, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{Arc, Mutex, MutexGuard},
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

pub fn execute_node_query(
    query: &str,
    node_id: &String,
    id: &String,
    stream: &mut TcpStream,
    response_type: &str,
    table_type: i32,
) -> io::Result<()> {
    let modified_query = add_id_to_table_name(query, node_id, id, table_type);
    let mut query_parts = prepare_query_for_parser(&modified_query);

    match parser(&mut query_parts) {
        Ok(parsed_query) => match execute_query(parsed_query) {
            Ok(result) => {
                println!("Executed query from Node {}: {}", node_id, result);
                let response = format!("{},{},{}_RESULT,{}", id, 0, response_type, result);
                stream.write_all(response.as_bytes())?;
            }
            Err(e) => {
                eprintln!("Error executing query from Node {}: {}", node_id, e);
                let error_response = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
                stream.write_all(error_response.as_bytes())?;
            }
        },
        Err(e) => {
            eprintln!("Error parsing query from Node {}: {}", node_id, e);
            let error_response = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
            stream.write_all(error_response.as_bytes())?;
        }
    }
    Ok(())
}

pub fn choose_table_type(query: &str, modified_query: &mut String, id: &String) {
    if let Some(pk) = query.find("PRIMARY KEY") {
        if let Some(pk_end) = query[pk..].find(')') {
            let key = &query[pk..pk + pk_end + 1];
            if key.contains("origin") {
                *modified_query = add_id_to_table_name(query, id, id, 0);
            } else if key.contains("destiny") {
                *modified_query = add_id_to_table_name(query, id, id, 1);
            } else {
                *modified_query = add_id_to_table_name(query, id, id, 2);
            }
        }
    }
}

pub fn write_to_file(query: &str, file_name: &str, column_name: &str) -> GenericResult<()> {
    let value = match extract_value_from_query(query, column_name) {
        Some(v) => v,
        None => return Err(Box::new(ErrorCql::Error) as Box<dyn std::error::Error + Send + Sync>),
    };
    if value.is_empty() || (file_name.contains("airport") && value.contains('-')) {
        return Ok(());
    }

    let mut current_dir = env::current_dir()?;
    while !current_dir.join(file_name).exists() {
        if !current_dir.pop() {
            return Err(Box::new(ErrorCql::Error) as Box<dyn std::error::Error + Send + Sync>);
        }
    }

    let file_path = current_dir.join(file_name);

    let content = std::fs::read_to_string(&file_path)?;
    if content.lines().any(|line| line == value) {
        if file_name.contains("Vuelos") {
            return Err(
                Box::new(ErrorCql::ExistingFlight) as Box<dyn std::error::Error + Send + Sync>
            );
        }
        return Ok(());
    }

    let mut file = OpenOptions::new().append(true).open(file_path)?;
    writeln!(file, "{}", value)?;

    Ok(())
}

fn extract_value_from_query(query: &str, column_name: &str) -> Option<String> {
    let values_start = query.find("VALUES")?;
    let values_content = &query[values_start..];
    let mut values = Vec::new();
    let mut in_quote = false;
    let mut current_value = String::new();

    for c in values_content.chars() {
        match c {
            '\'' => {
                if in_quote {
                    values.push(current_value.clone());
                    current_value.clear();
                }
                in_quote = !in_quote;
            }
            _ if in_quote => current_value.push(c),
            _ => continue,
        }
    }
    let position = if query.contains("seguimientoVuelos") || query.contains("estadoVuelos") {
        match column_name {
            "flight_number" => 0,
            "origin" => 2,
            "destiny" => 3,
            _ => return None,
        }
    } else {
        return None;
    };

    values.get(position).cloned()
}

pub fn execute_pk_query<F>(
    query: &str,
    rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    id: &String,
    values: &[String],
    pk_origin: bool,
    pk_destiny: bool,
    function: F,
) -> Result<Frame, Error>
where
    F: Fn(
        &str,
        &Arc<Mutex<HashMap<String, Vec<String>>>>,
        &String,
        &[String],
        i32,
    ) -> io::Result<Option<Frame>>,
{
    let mut frame = Frame::new(OpCode::Error, b"Error executing operation".to_vec());

    if pk_origin {
        if let Ok(Some(frame_)) = function(query, rep_nodes, id, values, 0) {
            frame = frame_
        }
    }
    if pk_destiny {
        if let Ok(Some(frame_)) = function(query, rep_nodes, id, values, 1) {
            frame = frame_
        }
    }
    if !pk_destiny && !pk_origin {
        if let Ok(Some(frame_)) = function(query, rep_nodes, id, values, 2) {
            frame = frame_
        }
    }

    Ok(frame)
}

pub fn handle_query(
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
        execute_node_query(&query, node_id, id, stream, "QUERY", table_type)?;
    } else {
        eprintln!("Invalid QUERY message format from Node {}", node_id);
        let error_response = format!("{},{},QUERY_ERROR,Invalid query format", id, 0);
        stream.write_all(error_response.as_bytes())?;
    }
    Ok(())
}

//para cuando toca insertar en el mismo nodo que recibe el insert, no pide el dato a otro nodo ya que es si mismo
pub fn handle_query_locally(
    query: &str,
    result_body: &mut Vec<u8>,
    table_type: i32,
    id: &String,
    index: usize,
) -> (Frame, String) {
    let modified_query = add_id_to_table_name(query, id, id, table_type);
    let mut query_parts = prepare_query_for_parser(&modified_query);
    match parser(&mut query_parts) {
        Ok(parsed_query) => match execute_query(parsed_query) {
            Ok(result) => {
                let mut formatted_result = format!("{},{},QUERY_RESULT,{}", id, 0, result);
                if index != 0 {
                    formatted_result = formatted_result
                        .lines()
                        .skip(1)
                        .collect::<Vec<&str>>()
                        .join("\n");
                }
                (process_query_result(&result, result_body), formatted_result)
            }
            Err(e) => (handle_error(&e.to_string()), "".to_string()),
        },
        Err(e) => (handle_error(&e.to_string()), "".to_string()),
    }
}
