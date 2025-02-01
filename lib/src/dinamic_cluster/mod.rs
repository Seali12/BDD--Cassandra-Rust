use crate::protocols::native_protocol::Frame;
use crate::protocols::native_protocol::OpCode;
use crate::{
    crypto::{decrypt_message, encrypt_message},
    protocols::gossip_digest::GossipDigest,
};
use std::io::Read;
use std::{
    collections::{HashMap, HashSet},
    fs::OpenOptions,
    io::{self, Error, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "node";

/// Updates the files associated with a specific node
/// and creates new directories for the node, with the header of the files
pub fn update_node_files(
    node_id: &String,
    replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
) -> io::Result<()> {
    let seguimiento_header =
        "flight_number,fuel,speed,coordenates,origin,destiny,date,last_updated\n";
    let state_header = "flight_number,status,origin,destiny,date,last_updated\n";

    let replicators = replicator_nodes
        .lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

    let base_path = PathBuf::from("tablas");
    let node_path = base_path.join(format!("nodo{}", node_id));

    // Buscar las réplicas asociadas al nodo actual
    if let Some(rep_ids) = replicators.get(node_id) {
        // Crear vector con el ID del nodo actual y sus réplicas
        let mut ids_to_process = vec![node_id.clone()];
        ids_to_process.extend(rep_ids.iter().cloned());

        // Crear archivos para el nodo actual y sus réplicas
        for id in ids_to_process {
            // Crear archivos CSV
            let seguimiento = node_path.join(format!("seguimientoVuelos{}.csv", id));
            std::fs::write(seguimiento, seguimiento_header)?;

            let estado_origen = node_path.join(format!("estadoVuelosOrigen{}.csv", id));
            std::fs::write(estado_origen, state_header)?;

            let estado_destino = node_path.join(format!("estadoVuelosDestino{}.csv", id));
            std::fs::write(estado_destino, state_header)?;
        }

        println!("Archivos recreados exitosamente para el nodo {}", node_id);
    } else {
        println!(
            "No se encontraron configuraciones de réplica para el nodo {}",
            node_id
        );
    }

    Ok(())
}

///creates a file with the header from seguimientoVuelos and estadoVuelos
pub fn create_file_with_header(path: &Path, filename: &str, header: &str) -> io::Result<()> {
    let file_path = path.join(filename);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(file_path)?;

    file.write_all(header.as_bytes())?;
    file.sync_all()?;

    Ok(())
}

fn find_next_active_node(
    current: usize,
    total_nodes: usize,
    inactive_set: &HashSet<String>,
    step: i32,
) -> usize {
    let mut next = current;
    loop {
        next = if step > 0 {
            if next == total_nodes {
                1
            } else {
                next + 1
            }
        } else if next == 1 {
            total_nodes
        } else {
            next - 1
        };

        if !inactive_set.contains(&next.to_string()) || next == current {
            break;
        }
    }
    next
}

/// Updates replicators for active nodes
pub fn update_replicators(
    replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    inactive_nodes: &[String],
    total_nodes: usize,
) -> io::Result<()> {
    let mut replicators = replicator_nodes
        .lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;

    let inactive_set: HashSet<String> = inactive_nodes.iter().cloned().collect();
    replicators.clear();

    for i in 1..=total_nodes {
        let current = i.to_string();
        if !inactive_set.contains(&current) {
            let mut rep_list = Vec::new();

            let next = find_next_active_node(i, total_nodes, &inactive_set, 1);
            let prev = find_next_active_node(i, total_nodes, &inactive_set, -1);

            if prev != i {
                rep_list.push(prev.to_string());
            }
            if next != i && next != prev {
                rep_list.push(next.to_string());
            }

            replicators.insert(current, rep_list);
        }
    }
    println!("NUEVOS REPLICADORES: {:?}", replicators);
    Ok(())
}

/// sends a message TCP to the seed node indicating that there is a new node in the cluster
pub fn notify_seed_node(new_node_id: &str) -> io::Result<()> {
    let direction_node = BASE_IP_ADDRESS.to_owned() + "1";
    let address = format!("{}:{}", direction_node, BASE_PORT);
    let stream = TcpStream::connect(address.clone());
    match stream {
        Ok(mut stream) => {
            let message = format!("{}/0/NEW_NODE/0", new_node_id);
            let encrypted_data = encrypt_message(&message);
            stream.write_all(&encrypted_data)?;
            Ok(())
        }
        Err(e) => Err(io::Error::new(
            io::ErrorKind::Other,
            format!("Failed to connect to seed node: {}", e),
        )),
    }
}

/// Notifies about active nodes on a down node
pub fn notify_dead_node(
    dead_node: &str,
    gossip_digest: &HashMap<String, GossipDigest>,
) -> io::Result<()> {
    for (node_id, digest) in gossip_digest.iter() {
        let direction_node = BASE_IP_ADDRESS.to_owned() + node_id;
        let address = format!("{}:{}", direction_node, BASE_PORT);
        if digest.state && node_id != "1" {
            if let Ok(mut stream) = TcpStream::connect(address) {
                let message = format!("{}/1/DEAD_NODE/0", dead_node);
                let encrypted_data = encrypt_message(&message);
                if let Err(e) = stream.write_all(&encrypted_data) {
                    eprintln!("Failed to notify node {} about dead node: {}", node_id, e);
                }
            }
        }
    }
    Ok(())
}

/// Updates the configuration file with the id of a new node
pub fn update_config_nodes(new_node_id: &str) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .truncate(true)
        .create(true)
        .open("config.txt")?;

    writeln!(file, "nodes={}", new_node_id)?;
    Ok(())
}

/// Gets information about inactive nodes and new inactive nodes from the previous state
pub fn info_inactive(
    nodes: &Arc<Mutex<usize>>,
    inactive_nodes: &Arc<Mutex<Vec<String>>>,
    prev_inactive_clone: &Arc<Mutex<Vec<String>>>,
) -> Option<(usize, Vec<String>, Vec<String>)> {
    let total_nodes = match nodes.lock() {
        Ok(guard) => *guard,
        Err(_) => return None,
    };
    let inactive = match inactive_nodes.lock() {
        Ok(guard) => guard.clone(),
        Err(_) => return None,
    };
    let mut prev_inactive_guard = match prev_inactive_clone.lock() {
        Ok(guard) => guard,
        Err(_) => return None,
    };
    let new_inactive: Vec<String> = inactive
        .iter()
        .filter(|node| !prev_inactive_guard.contains(node))
        .cloned()
        .collect();
    prev_inactive_guard.clone_from(&inactive);
    drop(prev_inactive_guard);
    Some((total_nodes, inactive, new_inactive))
}

/// Clears a node directory by removing all files except its queries file, creating necessary directories if they don't exist
pub fn clear_node_directory(node_id: &str) -> io::Result<()> {
    let base_path = PathBuf::from("tablas");
    let node_dir = format!("nodo{}", node_id);
    let node_path = base_path.join(node_dir);
    let queries_file = format!("queries{}.txt", node_id);

    if base_path.exists() {
        if node_path.exists() {
            for entry in std::fs::read_dir(&node_path)? {
                let entry = entry?;
                let path = entry.path();
                if path.is_file()
                    && !path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .map(|name| name == queries_file)
                        .unwrap_or(false)
                {
                    std::fs::remove_file(path)?;
                }
            }
        } else {
            std::fs::create_dir_all(&node_path)?;
        }
    } else {
        std::fs::create_dir_all(&base_path)?;
        std::fs::create_dir_all(&node_path)?;
    }

    Ok(())
}

/// Reorganizes nodes by sending REORGANIZE messages to active nodes, updating replication task after dead/new nodes
pub fn reorganize_directories(
    new_inactive_nodes: &[String],
    replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    total_nodes: usize,
) {
    let mut available_nodes = Vec::new();
    for i in 1..=total_nodes {
        let node_id_str = i.to_string();
        if !new_inactive_nodes.contains(&node_id_str) {
            available_nodes.push(node_id_str);
        }
    }

    let replicator_string = {
        let replicator_data = replicator_nodes.lock().unwrap();
        let mut replicator_string = String::new();
        for (key, values) in replicator_data.iter() {
            replicator_string.push_str(&format!("{}:[{}];", key, values.join(",")));
        }
        replicator_string
    };

    let inactive_string = new_inactive_nodes.join(";");

    for node in available_nodes.iter() {
        if node != "1" {
            let direction_node = BASE_IP_ADDRESS.to_owned() + node;
            let address = format!("{}:{}", direction_node, BASE_PORT);

            if let Ok(mut stream) = TcpStream::connect(address) {
                let message = format!(
                    "{}/{}/REORGANIZE/{}/{}/",
                    node, replicator_string, inactive_string, total_nodes,
                );
                let encrypted_data = encrypt_message(&message);
                if let Err(e) = stream.write_all(&encrypted_data) {
                    eprintln!("Failed to send REORGANIZE message to node {}: {}", node, e);
                }
            }
        }
    }
}

fn log_query_to_file(query: &str, id: &String) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(format!("tablas/nodo{}/queries{}.txt", id, id))?;
    writeln!(file, "{}", query)?;
    Ok(())
}

/// Logs successful queries (except selects, creates, and specific updates) to a file and sends them to the seed node for synchronization
pub fn write_log(
    from_queries_file: &bool,
    query: String,
    result: &Result<Frame, Error>,
    id: &String,
) {
    if let Ok(frame) = result {
        let should_skip_logging = *from_queries_file
            || frame.opcode == OpCode::Error
            || query.contains("SELECT")
            || query.contains("CREATE TABLE")
            || (query.contains("seguimientoVuelos") && query.contains("UPDATE"));

        if !should_skip_logging {
            if let Err(e) = log_query_to_file(&query, id) {
                println!("Error logging query: {}", e);
            }
            let direction_node = BASE_IP_ADDRESS.to_owned() + "1";
            let address = format!("{}:{}", direction_node, BASE_PORT);
            let stream = TcpStream::connect(address.clone());
            match stream {
                Ok(mut stream) => {
                    let message = format!("{}/0/LOG/0", query);
                    let encrypted_data = encrypt_message(&message);
                    if let Err(e) = stream.write_all(&encrypted_data) {
                        println!("Error writing to stream: {}", e);
                    }
                }
                Err(e) => {
                    println!("Failed to connect to seed node: {}", e);
                }
            }
        }
    }
}

/// Logs a received query to the node query file by node ID
pub fn handle_log_msg(parts: Vec<&str>, id: &String) -> Result<(), Error> {
    let query = parts[0];
    log_query_to_file(query, id)
}

/// Handles DATA messages by reading from stream, decrypting content, and updating the queries file with the received message
pub fn handle_data_message(
    parts: Vec<&str>,
    id: &String,
    stream: &mut TcpStream,
) -> Option<Result<(), Error>> {
    if parts.len() > 3 {
        let mut full_message = String::new();

        full_message.push_str(&parts[3..].join("/"));

        let mut buffer = [0; 8192];
        loop {
            match stream.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => {
                    let chunk = decrypt_message(&buffer[..n]);
                    if !chunk.is_empty() {
                        if let Some(content) = chunk.split("/").last() {
                            full_message.push_str(content);
                        }
                    }
                    if n < 8192 {
                        break;
                    }
                }
                Err(e) => {
                    println!("Error leyendo stream: {:?}", e);
                    break;
                }
            }
        }

        if let Some(value) = update_queries_file(id, full_message) {
            return value;
        }
    }
    None
}

fn update_queries_file(id: &String, full_message: String) -> Option<Option<Result<(), Error>>> {
    let path = PathBuf::from("tablas")
        .join(format!("nodo{}", id))
        .join(format!("queries{}.txt", id));
    if let Err(e) = std::fs::write(&path, "") {
        println!("Error limpiando archivo: {:?}", e);
        return Some(Some(Ok(())));
    }


    if let Err(e) = std::fs::write(path, full_message) {
        println!("Error escribiendo queries: {:?}", e);
    } else {
        println!("Archivo actualizado exitosamente");
    }
    None
}

/// Reads queries from queries file and sends them to the specified node with RESPOND_DATA message
pub fn handle_respond_data(node_id: &str, id: &String) {
    let path = PathBuf::from("tablas").join("nodo1").join("queries1.txt");
    if let Ok(content) = std::fs::read_to_string(path) {
        let direction_node = BASE_IP_ADDRESS.to_owned() + node_id;
        let address = format!("{}:{}", direction_node, BASE_PORT);
        if let Ok(mut node_stream) = TcpStream::connect(address) {
            let message = format!("{}/0/RESPOND_DATA/{}", id, content);
            let encrypted_data = encrypt_message(&message);
            if let Err(e) = node_stream.write_all(&encrypted_data) {
                println!("Error enviando RESPOND_DATA: {:?}", e);
            }
        }
    }
}
