use crate::utils_node::{execute_node_query, initialize_replicators};
use std::{
    collections::HashMap,
    io::{self, Error, Read, Write},
    net::TcpStream,
    path::PathBuf,
};

use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes::{cipher::generic_array::GenericArray, Aes128};

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

fn get_fixed_key() -> [u8; 16] {
    let key = "encriptacionkey1"; // Clave fija
    let mut key_bytes = [0u8; 16];
    key_bytes.copy_from_slice(key.as_bytes());
    key_bytes
}

fn encrypt_message(message: &str) -> Vec<u8> {
    let key = get_fixed_key(); // Generar la clave fija
    let cipher = Aes128::new(GenericArray::from_slice(&key));

    let mut buffer = message.as_bytes().to_vec();

    // Asegurar que el tamaño sea múltiplo de 16 bytes (bloques de AES)
    let padding_length = 16 - (buffer.len() % 16);
    buffer.extend(vec![0; padding_length]);

    // Encriptar cada bloque
    let mut encrypted_message = Vec::new();
    for chunk in buffer.chunks_exact_mut(16) {
        let mut block = GenericArray::clone_from_slice(chunk);
        cipher.encrypt_block(&mut block);
        encrypted_message.extend_from_slice(&block);
    }

    encrypted_message
}

fn decrypt_message(encrypted_data: &[u8]) -> String {
    let key = get_fixed_key(); // Generar la clave fija
    let cipher = Aes128::new(GenericArray::from_slice(&key));

    let mut decrypted_message = Vec::new();

    // Desencriptar cada bloque
    for chunk in encrypted_data.chunks_exact(16) {
        let mut block = GenericArray::clone_from_slice(chunk);
        cipher.decrypt_block(&mut block);
        decrypted_message.extend_from_slice(&block);
    }

    // Eliminar el padding (ceros)
    let message = String::from_utf8(decrypted_message)
        .unwrap_or_else(|_| "Error al decodificar el mensaje".to_string());

    message.trim_end_matches('\0').to_string()
}

pub fn handle_replicate(
    parts: Vec<&str>,
    node_id: &String,
    id: &String,
    stream: &mut TcpStream,
    table_type: i32,
) -> io::Result<()> {
    if parts.len() >= 4 {
        let mut query = parts[3..].join(",");
        query.pop();
        query.pop();
        execute_node_query(&query, node_id, id, stream, "REPLICATE", table_type)?;
    } else {
        eprintln!("Invalid REPLICATE message format");
    }
    Ok(())
}

pub fn replicate_query(
    query: &str,
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: &str,
    table_type: i32,
) -> io::Result<()> {
    for (node_id, replicators_id) in replicator_nodes {
        if node_id == id {
            for replicator in replicators_id {
                let address = format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + replicator.parse::<usize>().unwrap_or(0)
                );
                match TcpStream::connect(address) {
                    Ok(mut stream) => {
                        let message = format!("{},{},REPLICATE,{},{}", id, 0, query, table_type);
                        let encrypted_data = encrypt_message(&message);
                        stream.write_all(&encrypted_data)?;
                    }
                    Err(e) => {
                        println!("Failed to connect to replicator Node {}: {}", replicator, e);
                    }
                }
            }
            break;
        }
    }
    Ok(())
}

fn send_to_replicators(
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: usize,
    query: &str,
    table_type: i32,
) -> Option<Vec<u8>> {
    for (node_id, replicators) in replicator_nodes {
        if *node_id == id.to_string() {
            for replicator in replicators {
                let address = format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + replicator.parse::<usize>().unwrap_or(0)
                );
                match TcpStream::connect(address) {
                    Ok(mut stream) => {
                        let message = format!("{},{},QUERY,{},{}", id, 0, query, table_type);
                        let encrypted_data = encrypt_message(&message);
                        if let Err(e) = stream.write_all(&encrypted_data) {
                            eprintln!("Failed to send query to Node {}: {}", replicator, e);
                            continue;
                        }
                        let mut buffer = [0; 1024];
                        let size = match stream.read(&mut buffer) {
                            Ok(size) if size > 0 => size, // Guarda el tamaño leído si es mayor que 0
                            Ok(_) => {
                                eprintln!("Conexión cerrada por el nodo {}", replicator);
                                continue; // Continua con la siguiente iteración si no se leyó nada
                            }
                            Err(e) => {
                                eprintln!("Failed to read response from Node {}: {}", replicator, e);
                                continue; // Continua con la siguiente iteración en caso de error
                            }
                        };
                        
                        let encrypted_data = &buffer[..size];
                        let decrypted_message = decrypt_message( encrypted_data);
                        println!("Mensaje desencriptado: {}", decrypted_message);
                        return Some(decrypted_message.into());
                    }
                    Err(_) => continue,
                }
            }
        }
    }
    None
}

/// Fnction to send a message to a specific replicator node
/// that recive as a parameter
pub fn send_to_replicator(
    replicator_nodes: &HashMap<String, Vec<String>>,
    node_id: usize,
    replicator_id: &str,
    query: &str,
    table_type: i32,
) -> Option<[u8; 1024]> {
    // Buscamos el nodo por ID
    if let Some(replicators) = replicator_nodes.get(&node_id.to_string()) {
        // Verificamos si el replicador específico existe
        if replicators.contains(&replicator_id.to_string()) {
            // Formamos la dirección para el replicador específico
            let address = format!(
                "{}:{}",
                BASE_IP_ADDRESS,
                BASE_PORT + replicator_id.parse::<usize>().unwrap_or(0)
            );
            // Intentamos conectar con el replicador
            if let Ok(mut stream) = TcpStream::connect(address) {
                let message = format!("{},{},QUERY,{},{}", node_id, 0, query, table_type);

                // Enviamos la query
                if let Err(e) = stream.write_all(message.as_bytes()) {
                    eprintln!("Failed to send query to Node {}: {}", replicator_id, e);
                    return None;
                }
                // Leemos la respuesta
                let mut buffer = [0; 1024];
                if let Err(e) = stream.read(&mut buffer) {
                    eprintln!("Failed to read response from Node {}: {}", replicator_id, e);
                    return None;
                }

                return Some(buffer);
            }
        }
    }
    None
}

pub fn manage_node_unavailable(
    replicator_nodes: &HashMap<String, Vec<String>>,
    id: usize,
    query: &str,
    table_type: i32,
    e: Error,
) -> String {
    if let Some(replicator_buffer) = send_to_replicators(replicator_nodes, id, query, table_type) {
        String::from_utf8_lossy(&replicator_buffer).to_string()
    } else {
        eprintln!(
            "Failed to connect to Node {} and all its replicators: {}",
            id, e
        );
        format!(
            "{},0,QUERY_ERROR,Failed to connect to node and replicators",
            id
        )
    }
}

fn copy_table_data(from_node: &str, to_node: &str, table_name: &str) -> io::Result<()> {
    let current_dir = PathBuf::from("../node/");
    let source_path = current_dir
        .join("tablas")
        .join(format!("nodo{}", from_node))
        .join(format!("{}.csv", table_name));

    let dest_path = current_dir
        .join("tablas")
        .join(format!("nodo{}", to_node))
        .join(format!("{}.csv", table_name));

    if let Some(parent) = dest_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if source_path.exists() {
        std::fs::copy(source_path, dest_path)?;
    }

    Ok(())
}

pub fn update_node_data(node_id: &str, source_replicator: &str) -> io::Result<()> {
    copy_table_data(
        source_replicator,
        node_id,
        &format!("estadoVuelosOrigen{}", node_id),
    )?;
    copy_table_data(
        source_replicator,
        node_id,
        &format!("estadoVuelosDestino{}", node_id),
    )?;
    copy_table_data(
        source_replicator,
        node_id,
        &format!("seguimientoVuelos{}", node_id),
    )?;

    let replicators = if let Some(replicator_nodes) = initialize_replicators().get(node_id) {
        replicator_nodes.clone()
    } else {
        return Ok(());
    };
    //tablas de los replicadores
    for replicator_id in replicators {
        copy_table_data(
            source_replicator,
            node_id,
            &format!("estadoVuelosOrigen{}", replicator_id),
        )?;
        copy_table_data(
            source_replicator,
            node_id,
            &format!("estadoVuelosDestino{}", replicator_id),
        )?;
        copy_table_data(
            source_replicator,
            node_id,
            &format!("seguimientoVuelos{}", replicator_id),
        )?;
    }
    Ok(())
}
