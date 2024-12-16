use lib::protocols::gossip_digest::GossipDigest;
use lib::protocols::native_protocol::{Frame, OpCode};
use node::node::Node;
use std::collections::HashMap;
use std::fs::{self};
use std::io::{self};
use std::path::Path;
use std::sync::{Arc, Mutex};

// Mock structs y helpers para testing
const TEST_DIR: &str = "tablas";

#[derive(Debug)]
struct TestNode {
    id: Arc<String>,
    replicator_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

impl TestNode {
    fn new(id: String) -> io::Result<Self> {
        // replicators mock - hacemos que el nodo 1 sea su propio replicador
        let replicators = HashMap::new();
        let mut gossip = HashMap::new();
        gossip.insert(id.clone(), GossipDigest::new("127.0.0.1:0".to_string()));

        Ok(TestNode {
            id: Arc::new(id),
            replicator_nodes: Arc::new(Mutex::new(replicators)),
        })
    }

    fn handle_query(&self, query: &str) -> io::Result<Frame> {
        //body de la query con el formato correcto
        let query_bytes = query.as_bytes();
        let length = query_bytes.len() as i32;
        let mut body = length.to_be_bytes().to_vec();
        body.extend_from_slice(query_bytes);
        // Llamar al handler original
        Node::handle_client_query(
            &body,
            Arc::clone(&self.replicator_nodes),
            &self.id,
            &None,
            &Arc::new(Mutex::new(8)),
            &Arc::new(Mutex::new(Vec::new())),
            &false,
        )
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))
    }
}

fn setup() -> io::Result<TestNode> {
    // Crear estructura de directorios para tests
    fs::create_dir_all(format!("{}/metadata", TEST_DIR))?;
    fs::create_dir_all(format!("{}/nodo1", TEST_DIR))?;

    // Establecer variable de entorno para el directorio de test
    std::env::set_var("TABLE_DIR", TEST_DIR);
    TestNode::new("1".to_string())
}

fn remove_last_updated_column(content: &str) -> String {
    content
        .lines()
        .map(|line| {
            let mut parts: Vec<&str> = line.split(',').collect();
            if parts.len() > 5 {
                // Asegura que haya al menos seis columnas para eliminar la última
                parts.pop();
            }
            parts.join(",")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

// para traducir los bytes del select a string para el t
fn clean_binary_string(input: &str) -> String {
    let bytes: Vec<u8> = input.bytes().collect();
    let mut result = Vec::new();
    let mut current_word = Vec::new();
    let mut is_reading = false;

    for byte in bytes {
        if byte == 0 {
            if !current_word.is_empty() {
                result.push(String::from_utf8_lossy(&current_word).to_string());
                current_word.clear();
            }
            is_reading = false;
            continue;
        }

        if byte.is_ascii_graphic() || byte == b'.' || byte == b':' || byte == b'-' {
            is_reading = true;
            current_word.push(byte);
        } else if is_reading {
            if !current_word.is_empty() {
                result.push(String::from_utf8_lossy(&current_word).to_string());
                current_word.clear();
            }
            is_reading = false;
        }
    }
    if !current_word.is_empty() {
        result.push(String::from_utf8_lossy(&current_word).to_string());
    }

    let mut headers = Vec::new();
    let mut data = Vec::new();
    let mut is_header = true;
    for item in result {
        if is_header {
            headers.push(item.clone());
            if &item == "last_updated" {
                is_header = false;
            }
        } else {
            data.push(item);
        }
    }
    format!("{}\n{}\n", headers.join(","), data.join(","))
}

#[test]
fn test_create_table() -> io::Result<()> {
    let node = setup()?;
    let _ = node.handle_query(
        "CREATE TABLE testVuelos (
                flight_number TEXT,
                origin TEXT,
                destiny TEXT,
                date TEXT,
                PRIMARY KEY ((destiny, date))
            )",
    )?;

    let metadata_path = format!("{}/metadata/testVuelosDestino.meta", TEST_DIR);
    let table_path = format!("{}/nodo1/testVuelosDestino1.csv", TEST_DIR);

    assert!(
        Path::new(&metadata_path).exists(),
        "Metadata file not created"
    );
    assert!(Path::new(&table_path).exists(), "Table file not created");
    Ok(())
}

#[test]
fn test_insert() -> io::Result<()> {
    let node = setup()?;
    let clear_result = node
        .handle_query("DELETE FROM estadoVuelos WHERE origin = 'Aalborg' AND date = '2024-10-28'")
        .unwrap();
    assert!(matches!(clear_result.opcode, OpCode::Result));

    let _ = node
        .handle_query(
            "INSERT INTO estadoVuelos (flight_number, status, origin, destiny, date) 
             VALUES ('AA123', 'landed', 'Aalborg', 'Rome', '2024-10-28')",
        )
        .unwrap();

    let mut content1 = std::fs::read_to_string("tablas/nodo1/estadoVuelosOrigen1.csv")?;
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testVuelosInsert.csv")?;
    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

#[test]
fn test_update() -> io::Result<()> {
    let node = setup()?;
    let _ = node
        .handle_query(
            "UPDATE estadoVuelos SET destiny = 'SFO' 
             WHERE origin = 'Aalborg' AND date = '2024-10-28'",
        )
        .unwrap();

    let mut content1 = std::fs::read_to_string("tablas/nodo1/estadoVuelosOrigen1.csv").unwrap();
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testVuelosUpdate.csv").unwrap();

    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

#[test]
fn test_delete() -> io::Result<()> {
    let node = setup()?;
    let delete_result = node
        .handle_query("DELETE FROM estadoVuelos WHERE origin = 'Aalborg' AND date = '2024-10-28'")
        .unwrap();

    assert!(matches!(delete_result.opcode, OpCode::Result));

    let mut content1 = std::fs::read_to_string("tablas/nodo1/estadoVuelosOrigen1.csv").unwrap();
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testVuelosDelete.csv").unwrap();

    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

#[test]
fn test_select() -> io::Result<()> {
    let node = setup()?;

    let result = node.handle_query(
        "SELECT * FROM estadoVuelos WHERE origin = 'Aalborg' AND date = '2024-10-28'",
    )?;

    let response = std::str::from_utf8(&result.body).unwrap();
    let content_1 = remove_last_updated_column(&clean_binary_string(response));
    let expected = "flight_number,status,origin,destiny,date\nAA123,landed,Aalborg,Rome,2024-10-28";

    assert_eq!(
        content_1, expected,
        "La respuesta del SELECT no coincide con lo esperado"
    );
    Ok(())
}

#[test]
fn test_insert_seguimiento() -> io::Result<()> {
    let node = setup()?;
    let clear_result = node
        .handle_query("DELETE FROM seguimientoVuelos WHERE flight_number = 'OO615'")
        .unwrap();
    assert!(matches!(clear_result.opcode, OpCode::Result));

    let _ = node
        .handle_query(
            "INSERT INTO seguimientoVuelos (flight_number, fuel, speed, coordenates, origin, destiny, date) 
             VALUES ('OO615', 100, 800, '0.0:0.0', 'Oslo', 'Singapore', '2024-10-28')",
        )
        .unwrap();

    let mut content1 = std::fs::read_to_string("tablas/nodo1/seguimientoVuelos1.csv")?;
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testSeguimientoInsert.csv")?;
    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

#[test]
fn test_update_seguimiento() -> io::Result<()> {
    let node = setup()?;
    let _ = node
        .handle_query(
            "UPDATE seguimientoVuelos SET coordenates = '40.7:-74.0' 
             WHERE flight_number = 'OO615'",
        )
        .unwrap();

    let mut content1 = std::fs::read_to_string("tablas/nodo1/seguimientoVuelos1.csv").unwrap();
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testSeguimientoUpdate.csv").unwrap();

    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

#[test]
fn test_delete_seguimiento() -> io::Result<()> {
    let node = setup()?;
    let delete_result = node
        .handle_query("DELETE FROM seguimientoVuelos WHERE flight_number = 'OO615'")
        .unwrap();

    assert!(matches!(delete_result.opcode, OpCode::Result));
    let mut content1 = std::fs::read_to_string("tablas/nodo1/seguimientoVuelos1.csv").unwrap();
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testSeguimientoDelete.csv").unwrap();

    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

#[test]
fn test_select_seguimiento() -> io::Result<()> {
    let node = setup()?;

    let result =
        node.handle_query("SELECT * FROM seguimientoVuelos WHERE flight_number = 'OO615'")?;

    let response = std::str::from_utf8(&result.body).unwrap();
    let content_1 = remove_last_updated_column(&clean_binary_string(response));
    let expected = "flight_number,fuel,speed,coordenates,origin,destiny,date\nOO615,100,800,0.0:0.0,Oslo,Singapore,2024-10-28";

    assert_eq!(
        content_1, expected,
        "La respuesta del SELECT no coincide con lo esperado"
    );
    Ok(())
}

#[test]
fn test_error_handling() -> io::Result<()> {
    let node = setup()?;
    let result = node.handle_query("SELECT * FROM nonexistent_table")?;

    assert!(matches!(result.opcode, OpCode::Error));

    let result = node
        .handle_query("INSERT INTO testVuelos VALUES ()")
        .unwrap();
    assert!(matches!(result.opcode, OpCode::Error));

    let result = node
        .handle_query("SELECT invalid_column FROM testVuelos")
        .unwrap();
    assert!(matches!(result.opcode, OpCode::Error));

    Ok(())
}
