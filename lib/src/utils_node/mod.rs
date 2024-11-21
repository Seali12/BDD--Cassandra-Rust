//! This module provides functions and utilities to initialize nodes and manage network
//! connections. It includes neighbor generation, connection
//! replacement, and configuration settings for IP and port management.

use crate::{
    cql::{
        errors::{ErrorCql, GenericResult},
        execute::execute_query,
        parser::{add_id_to_table_name, extract_table_name, parser, prepare_query_for_parser},
    },
    protocols::native_protocol::{handle_error, process_query_result, Frame, OpCode},
};

use super::protocols::gossip_digest::GossipDigest;
use rand::Rng;
use std::io::BufRead;
use std::{
    collections::{HashMap, HashSet},
    env,
    fs::{File, OpenOptions},
    io::{self, BufReader, Error, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
};

use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes::{cipher::generic_array::GenericArray, Aes128};

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

fn get_fixed_key() -> [u8; 16] {
    let key = "encriptacionkey1"; // Clave fija
    let mut key_bytes = [0u8; 16];
    key_bytes.copy_from_slice(key.as_bytes());
    key_bytes
}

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
                let encrypted_data = encrypt_message(&response);
                stream.write_all(&encrypted_data)?;
            }
            Err(e) => {
                eprintln!("Error executing query from Node {}: {}", node_id, e);
                let error_response = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
                let encrypted_data = encrypt_message(&error_response);
                stream.write_all(&encrypted_data)?;
            }
        },
        Err(e) => {
            eprintln!("Error parsing query from Node {}: {}", node_id, e);
            let error_response = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
            let encrypted_data = encrypt_message(&error_response);
            stream.write_all(&encrypted_data)?;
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

    let file_path = PathBuf::from("../files").join(file_name);

    if !file_path.exists() {
        return Err(Box::new(ErrorCql::Error) as Box<dyn std::error::Error + Send + Sync>);
    }

    let mut file = OpenOptions::new().append(true).open(file_path)?;

    writeln!(file, "{}", value)?;
    Ok(())
}

pub fn check_if_flight_exist(
    file_path: &PathBuf,
    value: &String,
    file_name: &str,
) -> GenericResult<()> {
    let content = std::fs::read_to_string(file_path)?;
    if content.lines().any(|line| line == *value) {
        if file_name.contains("Vuelos") {
            return Err(
                Box::new(ErrorCql::ExistingFlight) as Box<dyn std::error::Error + Send + Sync>
            );
        }
        return Ok(());
    };
    Ok(())
}

pub fn extract_value_from_query(query: &str, column_name: &str) -> Option<String> {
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

pub fn log_node_alive(id: &String) -> io::Result<()> {
    let line = format!("{}=ALIVE", id);
    let log_path = PathBuf::from("../node/log.txt");
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)?;

    writeln!(file, "{}", line)?;

    Ok(())
}

pub fn check_replicators_state(id: &str, replicators: &Vec<String>) -> io::Result<Option<String>> {
    // como el semilla nunca muere es el mas actualizado siempre
    if replicators.contains(&"1".to_string()) {
        println!("Using seed node (1) as replicator for node {}", id);
        return Ok(Some("1".to_string()));
    }
    let mut alive_replicators = Vec::new();
    let mut last_dead_replicator = None;
    let mut first_alive_positions: HashMap<String, usize> = HashMap::new();
    let current_states: HashMap<String, bool> = HashMap::new();

    let log_path = PathBuf::from("log.txt");
    let file = File::open(log_path)?;
    let reader = BufReader::new(file);
    let lines: Vec<String> = reader.lines().collect::<Result<_, _>>()?;

    check_state(
        lines,
        replicators,
        &mut first_alive_positions,
        current_states,
        &mut alive_replicators,
        &mut last_dead_replicator,
    );
    if !alive_replicators.is_empty() {
        alive_replicators.sort_by_key(|r| first_alive_positions.get(r).unwrap_or(&usize::MAX));
        println!("Found longest-living replicator: {}", alive_replicators[0]);
        Ok(Some(alive_replicators[0].clone()))
    } else if last_dead_replicator.is_some() {
        println!(
            "Using last dead replicator: {}",
            last_dead_replicator.as_ref().unwrap()
        );
        Ok(last_dead_replicator)
    } else {
        println!("No replicator state found for node {}", id);
        Ok(None)
    }
}

fn check_state(
    lines: Vec<String>,
    replicators: &Vec<String>,
    first_alive_positions: &mut HashMap<String, usize>,
    mut current_states: HashMap<String, bool>,
    alive_replicators: &mut Vec<String>,
    last_dead_replicator: &mut Option<String>,
) {
    for (position, line) in lines.iter().enumerate() {
        for replicator in replicators {
            if line == &format!("{}=ALIVE", replicator) {
                // Guardamos la primera posición ALIVE si no existe
                if !first_alive_positions.contains_key(replicator) {
                    first_alive_positions.insert(replicator.clone(), position);
                }
                current_states.insert(replicator.clone(), true);
            } else if line == &format!("{}=DEAD", replicator) {
                current_states.insert(replicator.clone(), false);
            }
        }
    }
    for (replicator, is_alive) in current_states.iter() {
        if *is_alive {
            alive_replicators.push(replicator.clone());
        }
    }
    if alive_replicators.is_empty() {
        for line in lines.iter().rev() {
            for replicator in replicators {
                if line == &format!("{}=DEAD", replicator) && last_dead_replicator.is_none() {
                    *last_dead_replicator = Some(replicator.clone());
                    break;
                }
            }
            if last_dead_replicator.is_some() {
                break;
            }
        }
    }
}

pub fn clear_files() -> io::Result<()> {
    let files = ["seguimientoVuelos.txt", "estadoVuelos.txt"];

    for file_name in files.iter() {
        let file_path = PathBuf::from("../files").join(file_name);

        if !file_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Could not find {}", file_name),
            ));
        }

        std::fs::write(file_path, "")?;
    }
    Ok(())
}

pub fn write_files_for_insert(query: &str) -> GenericResult<()> {
    write_to_file(
        query,
        format!("{}.txt", extract_table_name(query).unwrap_or_default()).as_str(),
        "flight_number",
    )?;

    Ok(())
}

pub fn check_previous_state(node_id: &str) -> io::Result<bool> {
    let current_dir = env::current_dir()?;
    let log_path = current_dir.join("log.txt");

    if !log_path.exists() {
        return Ok(false);
    }

    let file = File::open(log_path)?;
    let reader = BufReader::new(file);
    let lines: Vec<String> = reader.lines().collect::<Result<_, _>>()?;

    for line in lines.iter().rev() {
        if line == &format!("{}=ALIVE", node_id) {
            return Ok(true);
        } else if line == &format!("{}=DEAD", node_id) {
            return Ok(false);
        }
    }
    Ok(false)
}

pub fn write_node_state(node_id: &str, state: &str) -> io::Result<()> {
    let current_dir = env::current_dir()?;
    let log_path = current_dir.join("log.txt");

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)?;

    writeln!(file, "{}={}", node_id, state)?;

    Ok(())
}

pub fn values_to_hash(values: &[String], query: &str, combined_values: &mut Vec<String>) {
    for pair in values.chunks(2) {
        if (query.contains("origin") || query.contains("destiny")) && pair.len() == 2 {
            let combined = format!("{}/{}", pair[0], pair[1]);
            combined_values.push(combined);
        } else {
            for value in pair {
                combined_values.push(value.to_string());
            }
        }
    }
}
