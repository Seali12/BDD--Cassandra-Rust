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
    hash::hashing,
    permissions::Permissions,
    protocols::{gossip_digest, native_protocol::{handle_error, process_query_result, Frame, OpCode}},
    record::Record,
};

use rand::Rng;

use std::{
    collections::{HashMap, HashSet},
    env, fs,
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    str::Lines,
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
) -> io::Result<(TcpListener, HashMap<String, GossipDigest>)> {
    let port: usize = BASE_PORT + id.parse::<usize>().unwrap_or(0);
    let listener: TcpListener = TcpListener::bind(format!("{}:{}", BASE_IP_ADDRESS, port))?;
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
pub fn initialize_replicators() -> HashMap<String, Vec<String>> {
    let mut replicators_map: HashMap<String, Vec<String>> = HashMap::new();

    for id_i32 in 1..=8 {
        let id: String = id_i32.to_string();
        let mut replicators: Vec<String> = Vec::new();

        if id_i32 == 1 {
            replicators.push("8".to_string());
            replicators.push("2".to_string());
        } else if id_i32 == 8 {
            replicators.push("7".to_string());
            replicators.push("1".to_string());
        } else {
            let id_left: String = (id_i32 - 1).to_string(); // Nodo a la izquierda
            let id_right: String = (id_i32 + 1).to_string(); // Nodo a la derecha

            replicators.push(id_left);
            replicators.push(id_right);
        }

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
    let mut new_neighbors: Vec<String> = Vec::new();

    while new_neighbors.len() < 2 {
        let rand_neighbor: String = rng.gen_range(2..=8).to_string();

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
) -> io::Result<()> {
    let modified_query: String = add_id_to_table_name(query, node_id, id, table_type);
    let mut query_parts: Vec<String> = prepare_query_for_parser(&modified_query);

    match parser(&mut query_parts) {
        Ok(parsed_query) => match execute_query(parsed_query) {
            Ok(result) => {
                println!("Executed query from Node {}: {}", node_id, result);

                let response: String = format!("{},{},{}_RESULT,{}", id, 0, response_type, result);
                let encrypted_data: Vec<u8> = encrypt_message(&response);

                stream.write_all(&encrypted_data)?;
            }
            Err(e) => {
                eprintln!("Error executing query from Node {}: {}", node_id, e);

                let error_response: String = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
                let encrypted_data: Vec<u8> = encrypt_message(&error_response);

                stream.write_all(&encrypted_data)?;
            }
        },
        Err(e) => {
            eprintln!("Error parsing query from Node {}: {}", node_id, e);

            let error_response: String = format!("{},{},{}_ERROR,{}", id, 0, response_type, e);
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
    let start_idx: usize = query.find('(')?; // columnas de la query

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
    pk_origin: bool,
    pk_destiny: bool,
    function: F,
) -> io::Result<Frame>
where
    F: Fn(
        &str,
        &Arc<Mutex<HashMap<String, Vec<String>>>>,
        &String,
        &[String],
        i32,
    ) -> io::Result<Option<Frame>>,
{
    let mut frame: Frame = Frame::new(OpCode::Error, b"Error executing operation".to_vec());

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

/// This function processes a query message received from a node, reconstructs the query string,
/// and calls `execute_node_query` to execute it. If the message format is invalid, an error response is sent back.
pub fn handle_query(
    parts: Vec<&str>,
    node_id: &String,
    id: &String,
    stream: &mut TcpStream,
    table_type: i32,
) -> io::Result<()> {
    if parts.len() >= 4 {
        let mut query: String = parts[3..].join(",");

        query.pop();
        query.pop();

        execute_node_query(&query, node_id, id, stream, "QUERY", table_type)?;
    } else {
        eprintln!("Invalid QUERY message format from Node {}", node_id);

        let error_response: String = format!("{},{},QUERY_ERROR,Invalid query format", id, 0);

        stream.write_all(error_response.as_bytes())?;
    }

    Ok(())
}

/// Processes and executes a query on the local node, returning both a Frame response and formatted result string.
/// Used when query should be handled by current node rather than forwarding.
pub fn handle_query_locally(
    query: &str,
    result_body: &mut Vec<u8>,
    table_type: i32,
    id: &String,
    index: usize,
) -> (Frame, String) {
    let modified_query: String = add_id_to_table_name(query, id, id, table_type);
    let mut query_parts: Vec<String> = prepare_query_for_parser(&modified_query);

    match parser(&mut query_parts) {
        Ok(parsed_query) => match execute_query(parsed_query) {
            Ok(result) => {
                let mut formatted_result: String = format!("{},{},QUERY_RESULT,{}", id, 0, result);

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

/// Writes ALIVE in the log file if the node revives.
pub fn log_node_alive(id: &String) -> io::Result<()> {
    let line: String = format!("{}=ALIVE", id);
    let log_path: PathBuf = PathBuf::from("../node/log.txt");

    let mut file: File = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)?;

    writeln!(file, "{}", line)?;

    Ok(())
}

/// Determines most actualized replicator by checking node states in log.
/// Returns seed node if available, otherwise finds most recently alive replicator.
pub fn check_replicators_state(_id: &str, rep: &Vec<String>) -> io::Result<Option<String>> {
    if rep.contains(&"1".to_string()) {
        // como el semilla nunca muere es el mas actualizado siempre
        return Ok(Some("1".to_string()));
    }

    let mut a_rep: Vec<String> = Vec::new();
    let mut l_rep: Option<String> = None;
    let mut f_alive: HashMap<String, usize> = HashMap::new();
    let curr_st: HashMap<String, bool> = HashMap::new();

    let log_path: PathBuf = PathBuf::from("log.txt");
    let file: File = File::open(log_path)?;
    let reader: BufReader<File> = BufReader::new(file);
    let lines: Vec<String> = reader.lines().collect::<Result<_, _>>()?;

    check_state(lines, rep, &mut f_alive, curr_st, &mut a_rep, &mut l_rep);

    if !a_rep.is_empty() {
        a_rep.sort_by_key(|r| f_alive.get(r).copied().unwrap_or(usize::MAX));
        Ok(Some(a_rep[0].clone()))
    } else if let Some(ref last_rep) = l_rep {
        println!("Using last dead replicator: {}", last_rep);
        Ok(l_rep)
    } else {
        Ok(None)
    }
}

fn check_state(
    lines: Vec<String>,
    rep: &Vec<String>,
    first_alive: &mut HashMap<String, usize>,
    mut current_st: HashMap<String, bool>,
    alive_rep: &mut Vec<String>,
    last_rep: &mut Option<String>,
) {
    for (position, line) in lines.iter().enumerate() {
        for replicator in rep {
            if line == &format!("{}=ALIVE", replicator) {
                if !first_alive.contains_key(replicator) {
                    // guardamos la primera posicion ALIVE si no existe
                    first_alive.insert(replicator.clone(), position);
                }

                current_st.insert(replicator.clone(), true);
            } else if line == &format!("{}=DEAD", replicator) {
                current_st.insert(replicator.clone(), false);
            }
        }
    }

    for (replicator, is_alive) in current_st.iter() {
        if *is_alive {
            alive_rep.push(replicator.clone());
        }
    }

    if alive_rep.is_empty() {
        for line in lines.iter().rev() {
            for replicator in rep {
                if line == &format!("{}=DEAD", replicator) && last_rep.is_none() {
                    *last_rep = Some(replicator.clone());
                    break;
                }
            }

            if last_rep.is_some() {
                break;
            }
        }
    }
}

/// Clears all .txt files in specified directory by emptying their contents.
/// Used for database cleanup operations.
pub fn clear_files(dir_path: &str) -> io::Result<()> {
    let directory: PathBuf = PathBuf::from(dir_path);

    if !directory.exists() {
        // verifico que la carpeta existe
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
            // solo los archivos .txt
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

/// Reads log file to determine the last recorded state (ALIVE/DEAD) of a node.
/// Used in node failure detection.
pub fn check_previous_state(node_id: &str) -> io::Result<bool> {
    let current_dir: PathBuf = env::current_dir()?;
    let log_path: PathBuf = current_dir.join("log.txt");

    if !log_path.exists() {
        return Ok(false);
    }

    let file: File = File::open(log_path)?;
    let reader: BufReader<File> = BufReader::new(file);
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

fn write_node_state(node_id: &str, state: &str) -> io::Result<()> {
    let current_dir: PathBuf = env::current_dir()?;
    let log_path: PathBuf = current_dir.join("log.txt");

    let mut file: File = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)?;

    writeln!(file, "{}={}", node_id, state)?;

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

    // limpieza de los bytes antes de crear el String, manteniendo solo caracteres deseados
    let clean_bytes: Vec<u8> = body[4..]
        .iter()
        .filter(
            |&&byte| byte.is_ascii_graphic() || byte == b' ' || byte == b';' || byte == b'|', // pipe
        )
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

    let permissions: Permissions = permission_from_user_pass(accounts, &mut query);

    Ok((query, table_type, permissions))
}

fn permission_from_user_pass(
    accounts: Option<Arc<Vec<Account>>>,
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

/// Updates node state (ALIVE/DEAD) if changed from last check and records it in the log file.
/// Used for node monitoring in gossip protocol.
pub fn check_last_state(
    is_alive: bool,
    last_state: bool,
    node_id: &str,
    digest: &mut GossipDigest,
    last_seen_states: &mut HashMap<String, bool>,
) -> io::Result<()> {
    if is_alive != last_state {
        if is_alive {
            write_node_state(node_id, "ALIVE")?;
            digest.last_updated = std::time::Instant::now();
        } else if check_previous_state(node_id)? {
            write_node_state(node_id, "DEAD")?;
        }
        last_seen_states.insert(node_id.to_string(), is_alive);
    };

    Ok(())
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
        let id_hash: usize = hashing(value.clone());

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
