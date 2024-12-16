use crate::{dinamic_cluster::notify_dead_node, protocols::gossip_digest::GossipDigest};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Error, Write},
    sync::MutexGuard,
    time::{SystemTime, UNIX_EPOCH},
};

/// Handles node status changes and registers events in a log file and notifies about dead nodes
pub fn handle_node_status_changes(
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

/// Writes a message ina log file, if the event has not been registered recently
pub fn write_to_log(event_type: &str, node_id: &str, details: &str) -> io::Result<()> {
    if (event_type == "NODE_DOWN" || event_type == "NODE_UP")
        && !check_last_state(node_id, event_type)?
    {
        return Ok(());
    }
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("Timestamp error: {:?}", e)))?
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
