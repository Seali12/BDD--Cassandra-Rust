//! This module provides functions and utilities to initialize nodes and manage network
//! connections. It includes neighbor generation, connection
//! replacement, and configuration settings for IP and port management.
use super::protocols::gossip_digest::GossipDigest;

use crate::{
    account::Account,
    cql::{
        errors::{ErrorCql, GenericResult},
        execute::execute_query,
        parser::{
            add_id_to_table_name, extract_table_name, file_exists_in_folder, parser,
            prepare_query_for_parser,
        },
    },
    crypto::encrypt_message,
    dinamic_cluster::{clear_node_directory, update_config_nodes, update_node_files},
    hash::hashing,
    log::write_to_log,
    permissions::Permissions,
    protocols::native_protocol::{handle_error, process_query_result, Frame, OpCode},
    record::Record,
};
use rand::Rng;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, Error, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    ops::ControlFlow,
    path::PathBuf,
    str::Lines,
    sync::{Arc, Mutex, MutexGuard},
};

pub type NodeInfo<'a> = (&'a Arc<Mutex<usize>>, &'a Arc<Mutex<Vec<String>>>);

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "node";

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
) -> io::Result<(TcpListener, HashMap<String, GossipDigest>)> {
    let port: usize = BASE_PORT;
    let direction_node = BASE_IP_ADDRESS.to_owned() + id;
    let listener: TcpListener = TcpListener::bind(format!("{}:{}", direction_node, port))?;
    let mut node_information_for_gossip: HashMap<String, GossipDigest> = HashMap::new();
    let mut ip_address: String = take_ip_address_from_socket(&listener)?;

    ip_address.pop();
    ip_address.push_str(id);
    let gossip_digest = GossipDigest::new(ip_address.clone());
    node_information_for_gossip.insert(id.to_owned(), gossip_digest);

    Ok((listener, node_information_for_gossip))
}

///  Assing to each node the replicators
///  this replicators are constants during the run.
pub fn initialize_replicators(
    nodes_count: &Arc<Mutex<usize>>,
    nodes_i: &Arc<Mutex<Vec<String>>>,
) -> HashMap<String, Vec<String>> {
    let nodes_count = nodes_count.lock().expect("Failed to lock nodes count");
    let inactive_nodes_list = nodes_i.lock().expect("Failed to lock inactive nodes");
    let mut replicators_map = HashMap::new();
    let inactive_set: HashSet<String> = inactive_nodes_list.iter().cloned().collect();

    for i in 1..=*nodes_count {
        let current = i.to_string();
        if !inactive_set.contains(&current) {
            let mut rep_list = Vec::new();

            let mut next = i + 1;
            if next > *nodes_count {
                next = 1;
            }
            while inactive_set.contains(&next.to_string()) {
                next += 1;
                if next > *nodes_count {
                    next = 1;
                }
                if next == i {
                    break;
                }
            }

            let mut prev = if i == 1 { *nodes_count } else { i - 1 };
            while inactive_set.contains(&prev.to_string()) {
                prev = if prev == 1 { *nodes_count } else { prev - 1 };
                if prev == i {
                    break;
                }
            }

            if prev != i {
                rep_list.push(prev.to_string());
            }
            if next != i && next != prev {
                rep_list.push(next.to_string());
            }

            replicators_map.insert(current, rep_list);
        }
    }

    replicators_map
}
/// Generate a random neighbors for a node, they are diferent from
/// the actual node. This is for Sampling Protocol, the neighbors changes
/// each twenty seconds.
pub fn generate_rand_neighbors(
    rng: &mut rand::prelude::ThreadRng,
    id: &Arc<String>,
    total_nodes: &usize,
    inactive_nodes: &[String],
) -> Vec<String> {
    let mut new_neighbors: Vec<String> = Vec::new();
    while new_neighbors.len() < 2 {
        let rand_neighbor: String = rng.gen_range(2..=*total_nodes).to_string();

        if rand_neighbor != **id
            && !inactive_nodes.contains(&rand_neighbor)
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
    rep_neigh: Vec<String>,
    new_neigh: Vec<String>,
    mut neigh_grd: MutexGuard<'_, Vec<String>>,
    mut node_conexsgrd: MutexGuard<'_, HashMap<String, Vec<String>>>,
    id: &Arc<String>,
) {
    for (old, new) in rep_neigh.iter().zip(new_neigh.iter()) {
        if let Some(index) = neigh_grd.iter().position(|x| x == old) {
            neigh_grd[index].clone_from(new);
        }

        if let Some(connections) = node_conexsgrd.get_mut(&**id) {
            if let Some(pos) = connections.iter().position(|x| x == old) {
                connections[pos].clone_from(new);
            }
        }

        if let Some(old_connections) = node_conexsgrd.get_mut(old) {
            old_connections.retain(|x| x != &**id);
        }

        node_conexsgrd
            .entry(new.clone())
            .or_default()
            .push(id.to_string());
    }
}

/// Executes a query for a specific node and sends the result or error back through the stream.
/// This function parses and executes the given query, formats the response or error,
/// encrypts it, and writes it to the provided `TcpStream`.
pub fn execute_node_query(
    query: &str,
    node_id: &String,
    id: &String,
    stream: &mut TcpStream,
    response_type: &str,
    table_type: i32,
    node_info: NodeInfo,
) -> io::Result<()> {
    let (nodes, nodes_i) = node_info;
    let modified_query: String = add_id_to_table_name(query, node_id, id, table_type);
    let mut query_parts: Vec<String> = prepare_query_for_parser(&modified_query);
    match parser(&mut query_parts) {
        Ok(parsed_query) => match execute_query(parsed_query, nodes, nodes_i) {
            Ok(result) => {
                println!("Executed query from Node {}: {}", node_id, result);
                let response: String = format!("{}/{}/{}_RESULT/{}", id, 0, response_type, result);
                let encrypted_data: Vec<u8> = encrypt_message(&response);

                stream.write_all(&encrypted_data)?;
            }

            Err(e) => {
                eprintln!("Error executing query from Node {}: {}", node_id, e);

                let error_response: String = format!("{}/{}/{}_ERROR/{}", id, 0, response_type, e);
                let encrypted_data: Vec<u8> = encrypt_message(&error_response);

                stream.write_all(&encrypted_data)?;
            }
        },
        Err(e) => {
            eprintln!("Error parsing query from Node {}: {}", node_id, e);

            let error_response: String = format!("{}/{}/{}_ERROR/{}", id, 0, response_type, e);
            let encrypted_data: Vec<u8> = encrypt_message(&error_response);

            stream.write_all(&encrypted_data)?;
        }
    }
    Ok(())
}
/// Modifies a query to include the table type based on the presence of specific keys in its definition.
/// This function checks if the query contains a `PRIMARY KEY` definition. If found, it determines
/// whether the key refers to "origin", "destiny", or another key, and updates the `modified_query` string
/// with the appropriate table type identifier.
pub fn choose_table_type(query: &str, modified_query: &mut String, id: &String) {
    if let Some(pk) = query.find("PRIMARY KEY") {
        if let Some(pk_end) = query[pk..].find(')') {
            let key: &str = &query[pk..pk + pk_end + 1];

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

/// Writes a value extracted from a query to a specified file if certain conditions are met.
/// This function extracts a value from the query based on a given column name, validates the value,
/// and appends it to the file specified by `file_name`. If the file does not exist or the value
/// fails validation, the function returns an error.
pub fn write_to_file(query: &str, file_name: &str, column_name: &str) -> GenericResult<()> {
    let value: String = match extract_value_from_query(query, column_name) {
        Some(v) => v,
        None => return Err(Box::new(ErrorCql::Error) as Box<dyn std::error::Error + Send + Sync>),
    };

    if value.is_empty() || (file_name.contains("airport") && value.contains('-')) {
        return Ok(());
    }
    let file_path: PathBuf = PathBuf::from("../files").join(file_name);
    if !file_path.exists() {
        return Err(Box::new(ErrorCql::Error) as Box<dyn std::error::Error + Send + Sync>);
    }
    let mut file: File = OpenOptions::new().append(true).open(file_path)?;

    writeln!(file, "{}", value)?;

    Ok(())
}

/// Checks if a specific value exists in the content of a file.
/// This function reads the content of the file at the specified `file_path` and checks if the `value`
/// exists as a line. If the file name contains "Vuelos" and the value exists, it returns an error
/// indicating a duplicate flight. Otherwise, it indicates success.
pub fn check_if_flight_exist(
    file_path: &PathBuf,
    value: &String,
    file_name: &str,
) -> GenericResult<()> {
    let content: String = std::fs::read_to_string(file_path)?;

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

/// This function parses the `VALUES` section of a query to retrieve the value corresponding to the
/// specified `column_name`. If the column is not present in the query, it returns `None` or an empty
/// string depending on the conditions.
pub fn extract_value_from_query(query: &str, column_name: &str) -> Option<String> {
    let values_start: usize = query.find("VALUES")?;
    let values_content: &str = &query[values_start..];
    let mut values: Vec<String> = Vec::new();

    let in_quote: bool = false;
    let current_value: String = String::new();
    let start_idx: usize = query.find('(')?;

    let end_idx: usize = query[start_idx..].find(')')?;
    let columns_str: &str = &query[start_idx + 1..start_idx + end_idx];
    let columns: Vec<String> = columns_str
        .split(',')
        .map(|s| s.trim().to_lowercase())
        .collect();
    load_values(values_content, in_quote, &mut values, current_value);
    if column_name == "flight_number" && !columns.contains(&"flight_number".to_string()) {
        return Some(String::new());
    }
    if columns.contains(&"flight_number".to_string()) {
        let position: usize = match column_name {
            "flight_number" => 0,
            "origin" => 2,
            "destiny" => 3,
            _ => return None,
        };
        values.get(position).cloned()
    } else {
        Some(String::new())
    }
}

fn load_values(
    values_content: &str,
    mut in_quote: bool,
    values: &mut Vec<String>,
    mut current_value: String,
) {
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
}

/// This function determines the type of primary key (`origin`, `destiny`, or neither) associated with
/// the query and invokes the provided callback function with the appropriate parameters.
/// It returns a `Frame` indicating the result of the operation.
pub fn execute_pk_query<F>(
    query: &str,
    rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    id: &String,
    values: &[String],
    function: F,
    pk_info: (bool, bool),
    node_info: NodeInfo,
) -> io::Result<Frame>
where
    F: Fn(
        &str,
        &Arc<Mutex<HashMap<String, Vec<String>>>>,
        &String,
        &[String],
        i32,
        NodeInfo,
    ) -> io::Result<Option<Frame>>,
{
    let mut frame: Frame = Frame::new(OpCode::Error, b"Error executing operation".to_vec());
    let (pk_origin, pk_destiny) = pk_info;
    if pk_origin {
        if let Ok(Some(frame_)) = function(query, rep_nodes, id, values, 0, node_info) {
            frame = frame_
        }
    }

    if pk_destiny {
        if let Ok(Some(frame_)) = function(query, rep_nodes, id, values, 1, node_info) {
            frame = frame_
        }
    }

    if !pk_destiny && !pk_origin {
        if let Ok(Some(frame_)) = function(query, rep_nodes, id, values, 2, node_info) {
            frame = frame_
        }
    }

    Ok(frame)
}

/// This function processes a query message received from a node, reconstructs the query string,
/// and calls `execute_node_query` to execute it. If the message format is invalid, an error response is sent back.
pub fn handle_query(
    parts: Vec<&str>,
    node_id: &String,
    id: &String,
    stream: &mut TcpStream,
    table_type: i32,
    node_info: NodeInfo,
) -> io::Result<()> {
    if parts.len() >= 4 {
        let mut query: String = parts[3..].join("/");
        query.pop();
        query.pop();
        execute_node_query(&query, node_id, id, stream, "QUERY", table_type, node_info)?;
    } else {
        eprintln!("Invalid QUERY message format from Node {}", node_id);
        let error_response: String = format!("{}/{}/QUERY_ERROR/Invalid query format", id, 0);
        stream.write_all(error_response.as_bytes())?;
    }

    Ok(())
}

/// Updates the list of inactive nodes and adjusts node gossip digest state
pub fn handle_down_node(
    node_id: &str,
    nodes_i: &Arc<Mutex<Vec<String>>>,
    mut gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>>,
    own_id: &String,
    nodes: &Arc<Mutex<usize>>,
) -> io::Result<()> {
    let dead_node_id = node_id.to_owned();

    if let Ok(mut inactive) = nodes_i.lock() {
        if !inactive.contains(&dead_node_id) {
            inactive.push(dead_node_id.clone());
            if let Some(digest) = gossip_digest_guard.get_mut(&dead_node_id) {
                digest.state = false;
            }
        }
    }
    Ok(())
}

/// The seed node update the new node with the actual information in the cluster
/// write the message in the file logs
pub fn handle_new_node(
    id: &String,
    node_id: &str,
    neighbors: &Arc<Mutex<Vec<String>>>,
    node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    nodes: &Arc<Mutex<usize>>,
    nodes_i: &Arc<Mutex<Vec<String>>>,
) -> io::Result<()> {
    if *id == "1" {
        let new_node_id = node_id;
        if let Ok(mut neighbors) = neighbors.lock() {
            if !neighbors.contains(&new_node_id.to_owned()) {
                if let Err(e) = update_config_nodes(new_node_id) {
                    eprintln!("Error updating config.txt: {}", e);
                }

                neighbors.push(new_node_id.to_owned());
                write_to_log("NODE_UP", new_node_id, "New node joined the network")?;

                if let Ok(mut connections) = node_connections.lock() {
                    connections
                        .entry(new_node_id.to_owned())
                        .or_insert_with(Vec::new)
                        .push("1".to_string());

                    if let Some(conns) = connections.get_mut("1") {
                        conns.push(new_node_id.to_owned());
                    }
                }
            }
        }
    }
    Ok(())
}

fn calculate_replicators(
    nodes_count: usize,
    inactive_nodes: &[String],
) -> HashMap<String, Vec<String>> {
    let mut replicators_map = HashMap::new();
    let inactive_set: HashSet<String> = inactive_nodes.iter().cloned().collect();

    for i in 1..=nodes_count {
        let current = i.to_string();
        if !inactive_set.contains(&current) {
            let mut rep_list = Vec::new();

            let mut next = i + 1;
            if next > nodes_count {
                next = 1;
            }
            while inactive_set.contains(&next.to_string()) {
                next += 1;
                if next > nodes_count {
                    next = 1;
                }
                if next == i {
                    break;
                }
            }

            let mut prev = if i == 1 { nodes_count } else { i - 1 };
            while inactive_set.contains(&prev.to_string()) {
                prev = if prev == 1 { nodes_count } else { prev - 1 };
                if prev == i {
                    break;
                }
            }

            if prev != i {
                rep_list.push(prev.to_string());
            }
            if next != i && next != prev {
                rep_list.push(next.to_string());
            }

            replicators_map.insert(current, rep_list);
        }
    }

    replicators_map
}

/// Processes and executes a query on the local node, returning both a Frame response and formatted result string.
/// Used when query should be handled by current node rather than forwarding.
pub fn query_locally(
    query: &str,
    result_body: &mut Vec<u8>,
    table_type: i32,
    id: &String,
    index: usize,
    nodes: &Arc<Mutex<usize>>,
    nodes_i: &Arc<Mutex<Vec<String>>>,
) -> (Frame, String) {
    let modified_query: String = add_id_to_table_name(query, id, id, table_type);
    let mut query_parts: Vec<String> = prepare_query_for_parser(&modified_query);

    match parser(&mut query_parts) {
        Ok(parsed_query) => match execute_query(parsed_query, nodes, nodes_i) {
            Ok(result) => {
                let mut formatted_result: String = format!("{}/{}/QUERY_RESULT/{}", id, 0, result);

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

/// Clears all .txt files in specified directory by emptying their contents.
/// Used for database cleanup operations.
pub fn clear_files(dir_path: &str) -> io::Result<()> {
    let directory: PathBuf = PathBuf::from(dir_path);

    if !directory.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("Directory {} does not exist", dir_path),
        ));
    }
    let mut txt_files: Vec<String> = Vec::new();
    for entry in fs::read_dir(&directory)? {
        let entry: fs::DirEntry = entry?;
        let path: PathBuf = entry.path();

        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("txt") {
            if let Some(file_name) = path.file_name().and_then(|s| s.to_str()) {
                txt_files.push(file_name.to_string());
            }
        }
    }
    for file_name in txt_files.iter() {
        let file_path: PathBuf = directory.join(file_name);

        fs::write(file_path, "")?;
    }
    println!(
        "Todos los archivos .txt en '{}' han sido limpiados.",
        dir_path
    );

    Ok(())
}

/// Writes flight number information to corresponding table file when doing an insert operation.
pub fn write_files_for_insert(query: &str) -> GenericResult<()> {
    write_to_file(
        query,
        format!("{}.txt", extract_table_name(query).unwrap_or_default()).as_str(),
        "flight_number",
    )?;

    Ok(())
}

/// Processes values for hashing, combining pairs for origin/destiny queries or using individual
/// values otherwise. Prepares values for node assignment.
pub fn values_to_hash(values: &[String], query: &str, combined_values: &mut Vec<String>) {
    for pair in values.chunks(2) {
        if (query.contains("origin") || query.contains("destiny")) && pair.len() == 2 {
            let combined: String = format!("{}/{}", pair[0], pair[1]);
            combined_values.push(combined);
        } else {
            for value in pair {
                combined_values.push(value.to_string());
            }
        }
    }
}

/// Checks if a table has primary keys for origin, destiny, or both by examining metadata files.
/// Returns a tuple of booleans indicating existence of each key type.
pub fn is_pk_destiny_or_origin(query: &str) -> Result<(bool, bool), io::Result<Frame>> {
    let mut pk_origin: bool = false;
    let mut pk_destiny: bool = false;
    let mut t_name: String = String::new();

    match extract_table_name(query) {
        Some(table) => t_name = table,
        None => println!("{}", &ErrorCql::InvalidTable.to_string()),
    }
    t_name.push_str("Origen.meta");
    if file_exists_in_folder("./tablas/metadata", &t_name) {
        pk_origin = true;
    }
    t_name = t_name.replace("Origen", "Destino");
    if file_exists_in_folder("./tablas/metadata", &t_name) {
        pk_destiny = true;
    }

    Ok((pk_origin, pk_destiny))
}

/// Parses and validates raw query data from client, extracts query string, table type,
/// and user permissions. Handles authentication information if provided.
pub fn parse_client_query(
    body: &[u8],
    accounts: Option<Arc<Vec<Account>>>,
) -> Result<(String, i32, Permissions), io::Result<Frame>> {
    let query_length: usize = i32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;

    if body.len() < 4 + query_length {
        return Err(Ok(Frame::new(OpCode::Error, b"Query incomplete".to_vec())));
    }
    let clean_bytes: Vec<u8> = body[4..]
        .iter()
        .filter(|&&byte| byte.is_ascii_graphic() || byte == b' ' || byte == b';' || byte == b'|')
        .cloned()
        .collect();

    let mut query: String = String::from_utf8_lossy(&clean_bytes).to_string();
    let table_type: i32;
    if query.contains("origin") {
        table_type = 0;
    } else if query.contains("destiny") {
        table_type = 1;
    } else {
        table_type = 2;
    }
    let permissions: Permissions = permission_from_user_pass(&accounts, &mut query);
    Ok((query, table_type, permissions))
}

fn permission_from_user_pass(
    accounts: &Option<Arc<Vec<Account>>>,
    query: &mut String,
) -> Permissions {
    let mut permissions: Permissions = Permissions::Write;

    if let Some(accounts) = accounts {
        let vec_query_user_password: Vec<String> =
            query.split('|').map(|s| s.to_string()).collect();

        *query = vec_query_user_password[0].to_string();

        let user: String = vec_query_user_password[1].clone();
        let password: String = vec_query_user_password[2].clone();

        for account in accounts.as_ref() {
            if account.matches(&user, &password) {
                permissions = account.permissions.clone();
            }
        }
    }

    permissions
}

/// Check if values to be hashed are the same
/// key to avoid conflict between key values
pub fn check_value_to_hash(combined_values: &mut Vec<String>) {
    let has_slash: bool = combined_values
        .first()
        .map(|v| v.contains('/'))
        .unwrap_or(false);

    combined_values.retain(|value| value.contains('/') == has_slash);
}

/// Returns the list of replicator node IDs for a given node. Used in replication process.
pub fn get_replicator_ids(
    rep_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    id: usize,
) -> io::Result<Option<Vec<String>>> {
    let rep_map: HashMap<String, Vec<String>> = rep_nodes
        .lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?
        .clone();

    Ok(rep_map.get(&id.to_string()).cloned())
}

/// Returns a HashMap containing the most recent record for each flight number
/// based on the last_updated timestamp. Used for data synchronization.
pub fn find_latest_records_by_flight(
    records: &HashMap<String, Record>,
) -> HashMap<String, &Record> {
    let mut latest_by_flight: HashMap<String, &Record> = HashMap::new();

    for (_key, record) in records.iter() {
        let flight_number: &String = &record.values[0];

        latest_by_flight
            .entry(flight_number.clone())
            .and_modify(|existing_record| {
                if record.last_updated > existing_record.last_updated {
                    *existing_record = record;
                }
            })
            .or_insert(record);
    }

    latest_by_flight
}

/// Groups records from primary data based on hash values. Records are organized by nodes
/// that should contain them according to their hashing value. Used for read repair process.
pub fn group_records_by_hash(
    primary_data: &str,
    values: &[String],
    query: &str,
    nodes: &Arc<Mutex<usize>>,
    nodes_i: &Arc<Mutex<Vec<String>>>,
) -> io::Result<HashMap<usize, String>> {
    let mut lines: Lines<'_> = primary_data.lines();
    let header: &str = lines.next().unwrap_or("");

    let records: Vec<String> = lines
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.to_string())
        .collect();

    let mut combined_values: Vec<String> = Vec::new();

    values_to_hash(values, query, &mut combined_values);

    let mut records_by_hash: HashMap<usize, String> = HashMap::new();

    for value in combined_values {
        let id_hash: usize = hashing(&value, nodes, nodes_i);

        let entry: &mut String = records_by_hash
            .entry(id_hash)
            .or_insert_with(|| format!("{}\n", header));

        choose_record_by_pk(query, value, &records, entry);
    }

    Ok(records_by_hash)
}

fn choose_record_by_pk(query: &str, value: String, records: &Vec<String>, entry: &mut String) {
    if query.contains("origin") || query.contains("destiny") {
        let value_to_match: &str = value.split('/').next().unwrap_or("");

        for record in records {
            let fields: Vec<&str> = record.split(',').collect();

            let field_value: Option<&&str> = if query.contains("origin") {
                fields.get(2)
            } else {
                fields.get(3)
            };

            if let Some(&field) = field_value {
                if field == value_to_match {
                    entry.push_str(record);
                    entry.push('\n');
                }
            }
        }
    } else {
        for record in records {
            if record.contains(&value) {
                entry.push_str(record);
                entry.push('\n');
            }
        }
    }
}

/// Function that execute a query but do not connect to other Node
/// this is for reapir a new node that was dead
pub fn execute_node_query_recovery(
    query: &str,
    node_id: &String,
    id: &String,
    table_type: i32,
    nodes: &Arc<Mutex<usize>>,
    nodes_i: &Arc<Mutex<Vec<String>>>,
) -> io::Result<()> {
    let modified_query = add_id_to_table_name(query, node_id, id, table_type);
    let mut query_parts = prepare_query_for_parser(&modified_query);
    match parser(&mut query_parts) {
        Ok(parsed_query) => {
            if let Ok(result) = execute_query(parsed_query, nodes, nodes_i) {
                println!("Recovery executed query from Node {}: {}", node_id, result);
            }
            Ok(())
        }
        Err(e) => {
            eprintln!("Error parsing query from Node {}: {}", node_id, e);
            Ok(())
        }
    }
}

/// Creates directories for nodes inside the "tablas" directory.
pub fn create_node_directory(node_id: &str) -> io::Result<()> {
    let base_path = PathBuf::from("tablas");
    if !base_path.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "El directorio '../tablas' no existe",
        ));
    }
    let dir_path = base_path.join(format!("nodo{}", node_id));
    std::fs::create_dir_all(dir_path)?;

    Ok(())
}

/// Creates CSV files for each node and its replicators inside their respective directory
pub fn create_node_csv_files_for_node(
    node_id: &str,
    nodes: &usize,
    replicators: &HashMap<String, Vec<String>>,
) -> io::Result<()> {
    let seguimiento_header =
        "flight_number,fuel,speed,coordenates,origin,destiny,date,last_updated\n";
    let estado_header = "flight_number,status,origin,destiny,date,last_updated\n";
    if let Ok(node_id_num) = node_id.parse::<usize>() {
        if node_id_num <= *nodes {
            let base_path = PathBuf::from("tablas").join(format!("nodo{}", node_id));

            let rep_ids = replicators.get(node_id).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("No se encontraron replicadores para el nodo {}", node_id),
                )
            })?;
            let mut ids_to_process = vec![node_id.to_string()];
            ids_to_process.extend(rep_ids.iter().cloned());
            for id in ids_to_process {
                let seguimiento = base_path.join(format!("seguimientoVuelos{}.csv", id));
                std::fs::write(seguimiento, seguimiento_header)?;
                let estado_origen = base_path.join(format!("estadoVuelosOrigen{}.csv", id));
                std::fs::write(estado_origen, estado_header)?;
                let estado_destino = base_path.join(format!("estadoVuelosDestino{}.csv", id));
                std::fs::write(estado_destino, estado_header)?;
            }
        }
    }
    Ok(())
}

/// Makes a sampling interating to manage active and inactive nodes
pub fn process_sampling_iteration(
    node_info: NodeInfo,
    prev_inactive_clone: &Arc<Mutex<Vec<String>>>,
    neighbors: &Arc<Mutex<Vec<String>>>,
    id: &Arc<String>,
    id_seed_node: usize,
    node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    rng: &mut rand::prelude::ThreadRng,
) -> ControlFlow<()> {
    let (nodes, inactive_nodes) = node_info;
    let total_nodes = match nodes.lock() {
        Ok(guard) => *guard,
        Err(_) => return ControlFlow::Break(()),
    };
    let inactive = match inactive_nodes.lock() {
        Ok(guard) => guard.clone(),
        Err(_) => return ControlFlow::Break(()),
    };
    let mut prev_inactive_guard = match prev_inactive_clone.lock() {
        Ok(guard) => guard,
        Err(_) => return ControlFlow::Break(()),
    };
    let new_inactive: Vec<String> = inactive
        .iter()
        .filter(|node| !prev_inactive_guard.contains(node))
        .cloned()
        .collect();
    prev_inactive_guard.clone_from(&inactive);
    drop(prev_inactive_guard);
    let replace = {
        match neighbors.lock() {
            Ok(n_guard) => n_guard
                .iter()
                .filter(|&n| *n != **id && *n != id_seed_node.to_string())
                .cloned()
                .collect::<Vec<String>>(),
            Err(_) => return ControlFlow::Break(()),
        }
    };

    handle_inactive_nodes(
        new_inactive,
        replace,
        neighbors,
        node_connections,
        id,
        rng,
        (total_nodes, inactive),
    );
    ControlFlow::Continue(())
}

/// Manages inactives nodes and updates connections and neighbors
pub fn handle_inactive_nodes(
    new_inactive: Vec<String>,
    replace: Vec<String>,
    neighbors: &Arc<Mutex<Vec<String>>>,
    node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    id: &Arc<String>,
    rng: &mut rand::prelude::ThreadRng,
    node_info: (usize, Vec<String>),
) {
    let (total_nodes, inactive) = node_info;
    if !new_inactive.is_empty() {
        let mut current_neighbors = replace.clone();
        if !current_neighbors.is_empty() && !new_inactive.is_empty() {
            if let Some(last) = current_neighbors.last_mut() {
                last.clone_from(&new_inactive[0]);
            }
        }

        if let (Ok(n_guard), Ok(gard)) = (neighbors.lock(), node_connections.lock()) {
            replace_neighbors(replace, current_neighbors, n_guard, gard, id);
        }
    } else {
        let new_neigh = generate_rand_neighbors(rng, id, &total_nodes, &inactive);

        if let (Ok(n_guard), Ok(gard)) = (neighbors.lock(), node_connections.lock()) {
            replace_neighbors(replace, new_neigh, n_guard, gard, id);
        }
    }
}
