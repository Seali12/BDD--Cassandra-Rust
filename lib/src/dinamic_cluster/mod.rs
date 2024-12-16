use crate::crypto::encrypt_message;
use std::{
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Error, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "node";

/// Updates the files associated with a specific node
/// and creates new directories for the node, with the header of the files
pub fn update_node_files(
    node_id: &String,
    _inactive_nodes: &[String],
    replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
) -> io::Result<()> {
    if node_id != "1" {
        return Ok(());
    }
    let seguimiento_header =
        "flight_number,fuel,speed,coordenates,origin,destiny,date,last_updated\n";
    let state_header = "flight_number,status,origin,destiny,date,last_updated\n";
    let replicators = replicator_nodes
        .lock()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Lock error: {:?}", e)))?;
    let base_path = PathBuf::from("tablas");
    std::fs::create_dir_all(&base_path)?;
    for (node_id, rep_ids) in replicators.iter() {
        let node_path = base_path.join(format!("nodo{}", node_id));
        std::fs::create_dir_all(&node_path)?;

        let mut ids_to_process = vec![node_id.clone()];
        ids_to_process.extend(rep_ids.iter().cloned());

        create_new_directories(ids_to_process, node_path, seguimiento_header, state_header)?;
    }

    println!("Directorios y archivos recreados exitosamente");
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

fn create_new_directories(
    ids_to_process: Vec<String>,
    node_path: PathBuf,
    seguimiento_header: &str,
    estado_header: &str,
) -> Result<(), Error> {
    for id in ids_to_process {
        create_file_with_header(
            &node_path,
            &format!("seguimientoVuelos{}.csv", id),
            seguimiento_header,
        )?;
        create_file_with_header(
            &node_path,
            &format!("estadoVuelosOrigen{}.csv", id),
            estado_header,
        )?;
        create_file_with_header(
            &node_path,
            &format!("estadoVuelosDestino{}.csv", id),
            estado_header,
        )?;
    }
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
/// The seed node update the new node with the actual information in the cluster
/// write the message in the file logs
pub fn handle_new_node(
    id: &String,
    node_id: &str,
    neighbors: &Arc<Mutex<Vec<String>>>,
    node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
) -> Result<(), Error> {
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
    };
    Ok(())
}

fn check_last_state(node_id: &str, event_type: &str) -> io::Result<bool> {
    let file = match File::open("log.txt") {
        Ok(file) => file,
        Err(_) => return Ok(true),
    };

    let reader = BufReader::new(file);
    let lines: Vec<String> = reader.lines().collect::<Result<_, _>>()?;

    for line in lines.iter().rev() {
        if line.contains(&format!("Nodo: {}", node_id)) {
            return Ok(!line.contains(event_type));
        }
    }

    Ok(true)
}

fn write_to_log(event_type: &str, node_id: &str, details: &str) -> io::Result<()> {
    if (event_type == "NODE_DOWN" || event_type == "NODE_UP")
        && !check_last_state(node_id, event_type)?
    {
        return Ok(());
    }
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let log_message = format!(
        "[{}] {} - Nodo: {} - {}\n",
        timestamp, event_type, node_id, details
    );
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("log.txt")?;

    file.write_all(log_message.as_bytes())
}

fn update_config_nodes(new_node_id: &str) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .truncate(true)
        .create(true)
        .open("../node/config.txt")?;

    writeln!(file, "nodes={}", new_node_id)?;
    Ok(())
}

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
    *prev_inactive_guard = inactive.clone();
    drop(prev_inactive_guard);
    Some((total_nodes, inactive, new_inactive))
}
