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

/// Deletes directories associated to the nodes and recreates their structure
pub fn clear_node_directories(node_id: &str, _inactive_nodes: &[String]) -> io::Result<()> {
    if node_id == "1" {
        let base_path = PathBuf::from("tablas");
        if base_path.exists() {
            println!("Borrando directorios de nodos para recreación");

            let temp_path = base_path.with_extension("temp");
            if temp_path.exists() {
                std::fs::remove_dir_all(&temp_path)?;
            }
            std::fs::create_dir_all(&temp_path)?;

            for entry in (std::fs::read_dir(&base_path)?).flatten() {
                if let Some(dir_name) = entry.file_name().to_str() {
                    if dir_name.starts_with("nodo") {
                        std::fs::remove_dir_all(entry.path())?;
                    }
                }
            }

            std::fs::remove_dir_all(&temp_path)?;
        }
    }
    Ok(())
}
