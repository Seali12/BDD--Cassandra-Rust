use murmur3::murmur3_32;
use std::collections::{HashMap, HashSet};
use std::io::{self, Cursor};
use std::sync::{Arc, Mutex};

pub fn hashing(
    value: &str,
    nodes: &Arc<Mutex<usize>>,
    inactive_nodes: &Arc<Mutex<Vec<String>>>,
) -> usize {
    let hash_value = hash_key(value).expect("Problem with hash");
    let nodes_count = nodes.lock().expect("Failed to lock nodes count");
    println!("VALUE QUE SE VA A HASHEAR: {}",value);
    const BASE_NODES: usize = 100;
    let base_node = (hash_value % BASE_NODES) + 1;
    println!("VALOR BASE QUE DIO HASHING: {}", base_node);
    let target_node = ((base_node - 1) % *nodes_count) + 1;
    println!("TARGET NODE QUE DIO: {}", target_node);

    let inactive_nodes_list = inactive_nodes
        .lock()
        .expect("Failed to lock inactive nodes");
    if !inactive_nodes_list.contains(&target_node.to_string()) {
        return target_node;
    }
    let goes_to_first_replica = hash_key_for_replica_decision(value);
    let replicators = get_node_replicators(target_node, &nodes_count, &inactive_nodes_list);
    
    if goes_to_first_replica {
        replicators.0
    } else {
        replicators.1
    }
}

fn hash_key_for_replica_decision(value: &str) -> bool {
    let mut buffer: Cursor<&[u8]> = Cursor::new(value.as_bytes());
    let hash = murmur3_32(&mut buffer, 42).expect("Failed to hash for replica");
    hash % 2 == 0
}

fn get_node_replicators(target: usize, nodes: &usize, inactive_nodes: &[String]) -> (usize, usize) {
    let mut prev = if target == 1 { *nodes } else { target - 1 };
    let mut next = if target == *nodes { 1 } else { target + 1 };
    
    while inactive_nodes.contains(&prev.to_string()) {
        prev = if prev == 1 { *nodes } else { prev - 1 };
    }
    
    while inactive_nodes.contains(&next.to_string()) {
        next = if next == *nodes { 1 } else { next + 1 };
    }
    
    (prev, next)
}

fn calculate_replicators(nodes: &usize, inactive_nodes: &[String]) -> HashMap<String, Vec<String>> {
    let mut replicators_map = HashMap::new();
    let inactive_set: HashSet<String> = inactive_nodes.iter().cloned().collect();

    for i in 1..=*nodes {
        let current = i.to_string();
        if !inactive_set.contains(&current) {
            let mut rep_list = Vec::new();
            let mut next = i + 1;
            if next > *nodes {
                next = 1;
            }
            while inactive_set.contains(&next.to_string()) {
                next += 1;
                if next > *nodes {
                    next = 1;
                }
                if next == i {
                    break;
                }
            }
            let mut prev = if i == 1 { *nodes } else { i - 1 };
            while inactive_set.contains(&prev.to_string()) {
                prev = if prev == 1 { *nodes } else { prev - 1 };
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

pub fn hash_key(key: &str) -> io::Result<usize> {
    let mut buffer: Cursor<&[u8]> = Cursor::new(key.as_bytes());
    let hash: u32 = murmur3_32(&mut buffer, 0).map_err(|e| {
        io::Error::new(
            io::ErrorKind::Other,
            format!("Error hashing value: {:?}", e),
        )
    })?;
    Ok(hash as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_consistent_hashing() {
        let value = "test_key";
        let nodes = Arc::new(Mutex::new(8));
        let inactive = Arc::new(Mutex::new(vec![]));
        
        // Mismo valor debería ir al mismo nodo
        let result1 = hashing(value, &nodes, &inactive);
        let result2 = hashing(value, &nodes, &inactive);
        assert_eq!(result1, result2);
    }

    #[test]
    fn test_replica_consistency() {
        let value = "test_key";
        let nodes = Arc::new(Mutex::new(8));
        let inactive = Arc::new(Mutex::new(vec!["2".to_string()]));
        
        let result1 = hashing(value, &nodes, &inactive);
        let result2 = hashing(value, &nodes, &inactive);
        assert_eq!(result1, result2);
    }
}