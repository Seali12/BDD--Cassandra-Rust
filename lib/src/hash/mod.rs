//! This module processes values from the `WHERE` clause of a query,
//! hashes values based on specific fields origin/date or destination/date
//! and maps these hashed values to node IDs
use murmur3::murmur3_32;
use std::collections::{HashMap, HashSet};
use std::io::{self, Cursor};
use std::sync::{Arc, Mutex};

// *** FUNCIONES HASHING ***
/// Return the value of the node who has the value hash considering inactive nodes
pub fn hashing(
    value: &String,
    nodes: &Arc<Mutex<usize>>,
    inactive_nodes: &Arc<Mutex<Vec<String>>>,
) -> usize {
    let hash_value = hash_key(&value).expect("Problem with hash");

    // Hacemos el lock dentro de la función para tener los valores más recientes
    let nodes_count = nodes.lock().expect("Failed to lock nodes count");
    let max_value = *nodes_count * 10;
    let hash_in_range = ((hash_value % max_value) + 1) as u32;

    println!("hash_in_range:{:?}", hash_in_range);
    // Determinar el nodo original basado en el rango
    let target_node = ((hash_in_range - 1) / 10) + 1;
    println!("TARGET_NODE:{:?}", target_node);

    // Lock para obtener la lista actualizada de nodos inactivos
    let inactive_nodes_list = inactive_nodes
        .lock()
        .expect("Failed to lock inactive nodes");
    println!("INACTIVE PARA HASH: {:?}", *inactive_nodes_list);

    if !inactive_nodes_list.contains(&target_node.to_string()) {
        return target_node as usize;
    }

    // Si el nodo está inactivo, encontrar su replicador basado en la posición en el rango
    let temp_replicators = calculate_replicators(&*nodes_count, &inactive_nodes_list);
    let position_in_range = hash_in_range % 10;
    println!("RANGO GENERADO: {}", position_in_range);
    let value_to_return = find_replacement_node(
        target_node as usize,
        position_in_range,
        &*nodes_count,
        &inactive_nodes_list,
        &temp_replicators,
    );
    println!("lo que retorna: {:?}", value_to_return);
    value_to_return
}

fn find_replacement_node(
    target_node: usize,
    position_in_range: u32,
    nodes: &usize,
    inactive_nodes: &[String],
    replicators: &HashMap<String, Vec<String>>,
) -> usize {
    // Calcular replicadores temporales incluyendo el nodo caído
    let mut temp_inactive = inactive_nodes.to_vec();
    temp_inactive.retain(|x| x != &target_node.to_string());
    let temp_replicators = calculate_replicators(nodes, &temp_inactive);

    if let Some(rep_list) = temp_replicators.get(&target_node.to_string()) {
        // Si está en la primera mitad del rango (1-5)
        if position_in_range <= 5 {
            // Usar el replicador "inferior"
            rep_list
                .first()
                .map(|s| s.parse::<usize>().unwrap_or(1))
                .unwrap_or(1)
        } else {
            // Usar el replicador "superior"
            rep_list
                .get(1)
                .map(|s| s.parse::<usize>().unwrap_or(1))
                .unwrap_or(
                    rep_list
                        .first()
                        .map(|s| s.parse::<usize>().unwrap_or(1))
                        .unwrap_or(1),
                )
        }
    } else {
        // Si no podemos determinar los replicadores, devolver el primer nodo activo
        for i in 1..=*nodes {
            if !inactive_nodes.contains(&i.to_string()) {
                return i;
            }
        }
        1 // Fallback al nodo 1 si no hay otra opción
    }
}

fn calculate_replicators(nodes: &usize, inactive_nodes: &[String]) -> HashMap<String, Vec<String>> {
    let mut replicators_map = HashMap::new();
    let inactive_set: HashSet<String> = inactive_nodes.iter().cloned().collect();

    for i in 1..=*nodes {
        let current = i.to_string();
        if !inactive_set.contains(&current) {
            let mut rep_list = Vec::new();

            // Buscar siguiente nodo activo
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

            // Buscar nodo activo anterior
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

/// Hash the key using murmur3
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
    fn test_hashing_with_inactive_nodes() {
        let inactive = Arc::new(Mutex::new(vec!["2".to_string(), "3".to_string()]));
        let nodes = Arc::new(Mutex::new(8));
        let result = hashing(&"test".to_string(), &nodes, &inactive);
        let inactive_guard = inactive.lock().unwrap();
        assert!(!inactive_guard.contains(&result.to_string()));
    }

    #[test]
    fn test_replicator_calculation() {
        let inactive = vec!["2".to_string()];
        let nodes = 4;
        let replicators = calculate_replicators(&nodes, &inactive);

        assert!(replicators.contains_key("1"));
        assert!(!replicators.contains_key("2")); // Nodo inactivo
        assert!(replicators.contains_key("3"));
        assert!(replicators.contains_key("4"));
    }

    #[test]
    fn test_hash_range_distribution() {
        let inactive = Arc::new(Mutex::new(vec![]));
        let nodes = Arc::new(Mutex::new(8));

        // Probar varios valores para verificar la distribución en rangos
        for i in 0..100 {
            let result = hashing(&format!("test{}", i), &nodes, &inactive);
            let nodes_guard = nodes.lock().unwrap();
            assert!(result >= 1 && result <= *nodes_guard);
        }
    }

    #[test]
    fn assert_hashing_gives_correct_and_valid_value() {
        let key: &str = "test";
        let result: io::Result<usize> = hash_key(key);

        assert!(result.is_ok());

        let hashed_value: usize = result.unwrap();

        assert_eq!(hashed_value.to_string().len(), 10);
        assert_eq!(hashed_value, 3127628307_usize);
    }
}
