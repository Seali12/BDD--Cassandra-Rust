use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Error, Write},
    sync::MutexGuard,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{protocols::gossip_digest::GossipDigest, utils_node::notify_dead_node};
/// write the state of nodes, marking nodes as down or up based on their presence in the new_inactive_nodes list.
pub fn log_node_state(
    new_inactive_nodes: &Vec<String>,
    last_inactive: &MutexGuard<'_, Vec<String>>,
    digest_guard: &MutexGuard<'_, HashMap<String, GossipDigest>>,
) -> Result<(), Error> {
    for node in new_inactive_nodes {
        if !last_inactive.contains(node) {
            write_to_log("NODE_DOWN", node, "El nodo se cayó")?;
            notify_dead_node(node, digest_guard)?;
        }
    }
    for node in &**last_inactive {
        if !new_inactive_nodes.contains(node) {
            write_to_log("NODE_UP", node, "El nodo se levantó")?;
        }
    }
    Ok(())
}

/// write in the file log if the node is down or up also writes wich node is down or up 
/// and a timestamp
pub fn write_to_log(event: &str, id: &str, details: &str) -> io::Result<()> {
    if (event == "NODE_DOWN" || event == "NODE_UP") && !check_last_state(id, event)? {
        return Ok(());
    }

    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let log_message = format!("[{}] {} - Nodo: {} - {}\n", timestamp, event, id, details);

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("log.txt")?;

    file.write_all(log_message.as_bytes())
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
