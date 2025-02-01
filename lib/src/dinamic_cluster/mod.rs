use crate::protocols::native_protocol::Frame;
use crate::protocols::native_protocol::OpCode;
use crate::{crypto::encrypt_message, protocols::gossip_digest::GossipDigest};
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
                if path.is_file() {
                    if path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .map(|name| name == queries_file)
                        .unwrap_or(false)
                    {
                        if node_id != "1" {
                            OpenOptions::new().write(true).truncate(true).open(path)?;
                        }
                    } else {
                        std::fs::remove_file(path)?;
                    }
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
    for node in available_nodes.iter() {
        if node != "1" {
            let direction_node = BASE_IP_ADDRESS.to_owned() + node;
            let address = format!("{}:{}", direction_node, BASE_PORT);

            if let Ok(mut stream) = TcpStream::connect(address) {
                let message = format!("{}/{}/REORGANIZE/1", node, replicator_string);
                let encrypted_data = encrypt_message(&message);
                if let Err(e) = stream.write_all(&encrypted_data) {
                    eprintln!("Failed to send REORGANIZE message to node {}: {}", node, e);
                }
            }
        }
    }
}

pub fn handle_reorganize_msg(parts: Vec<&str>) -> Result<(), Error> {
    let node_id = parts[0];
    let replicator_str = parts[1];
    let mut replicator_nodes = HashMap::new();
    for entry in replicator_str.split(';') {
        if !entry.is_empty() {
            if let Some((key, values_str)) = entry.split_once(':') {
                let values = values_str
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .split(',')
                    .map(|s| s.to_string())
                    .collect();

                replicator_nodes.insert(key.to_string(), values);
            }
        }
    }
    let rep_nodes: Arc<Mutex<HashMap<String, Vec<String>>>> =
        Arc::new(Mutex::new(replicator_nodes));
    clear_node_directory(node_id)?;
    update_node_files(&node_id.to_string(), &rep_nodes)?;
    Ok(())
}

fn log_query_to_file(query: &str, id: &String) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(format!("tablas/nodo{}/queries{}.txt", id, id))?;
    writeln!(file, "{}", query)?;
    Ok(())
}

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

pub fn handle_log_msg(parts: Vec<&str>, id: &String) -> Result<(), Error> {
    let query = parts[0];
    log_query_to_file(query, id)
}
