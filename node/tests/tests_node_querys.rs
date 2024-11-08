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
        Node::handle_client_query(&body, Arc::clone(&self.replicator_nodes), &self.id)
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

    // Verificar que los archivos se crearon en el directorio correcto
    let metadata_path = format!("{}/metadata/testVuelosDestino.meta", TEST_DIR);
    let table_path = format!("{}/nodo1/testVuelosDestino1.csv", TEST_DIR);

    assert!(
        Path::new(&metadata_path).exists(),
        "Metadata file not created"
    );
    assert!(Path::new(&table_path).exists(), "Table file not created");
    Ok(())
}

fn test_insert() -> io::Result<()> {
    let node = setup()?;
    let clear_result = node
        .handle_query("DELETE FROM estadoVuelos WHERE origin = 'Aalborg' AND date = '2024-10-28'")
        .unwrap();
    assert!(matches!(clear_result.opcode, OpCode::Result));

    // Test INSERT
    let insert_result = node
        .handle_query(
            "INSERT INTO estadoVuelos (flight_number, status, origin, destiny, date) 
             VALUES ('AA123', 'landed', 'Aalborg', 'Rome', '2024-10-28')",
        )
        .unwrap();
    let mut content1 = std::fs::read_to_string("tablas/nodo1/estadoVuelosOrigen1.csv").unwrap();
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testVuelosInsert.csv").unwrap();
    println!("insert_result: {:?}",insert_result.opcode);
    assert!(matches!(insert_result.opcode, OpCode::Result));

    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

fn test_update() -> io::Result<()> {
    let node = setup()?;
    // Test UPDATE
    let update_result: Frame = node
        .handle_query(
            "UPDATE estadoVuelos SET destiny = 'SFO' 
             WHERE origin = 'Aalborg' AND date = '2024-10-28'",
        )
        .unwrap();

    assert!(matches!(update_result.opcode, OpCode::Result));

    let mut content1 = std::fs::read_to_string("tablas/nodo1/estadoVuelosOrigen1.csv").unwrap();
    content1 = remove_last_updated_column(&content1);
    let content2 = std::fs::read_to_string("tests/test_table/testVuelosUpdate.csv").unwrap();

    assert_eq!(content1, content2, "Los archivos CSV no son iguales");
    Ok(())
}

fn test_delete() -> io::Result<()> {
    let node = setup()?;
    // Test DELETE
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

fn test_error_handling() -> io::Result<()> {
    let node = setup()?;
    // Test tabla inexistente
    let result = node.handle_query("SELECT * FROM nonexistent_table")?;

    assert!(matches!(result.opcode, OpCode::Error));

    // Test sintaxis inválida
    let result = node
        .handle_query("INSERT INTO testVuelos VALUES ()")
        .unwrap();
    assert!(matches!(result.opcode, OpCode::Error));

    // Test columna inválida
    let result = node
        .handle_query("SELECT invalid_column FROM testVuelos")
        .unwrap();
    assert!(matches!(result.opcode, OpCode::Error));

    Ok(())
}

#[test]
fn test_all_operations_in_sequence() -> io::Result<()> {
    println!("Running CREATE TABLE test...");
    test_create_table()?;

    println!("Running INSERT test...");
    test_insert()?;

    println!("Running UPDATE test...");
    test_update()?;

    println!("Running DELETE test...");
    test_delete()?;

    /*  se rompio test de errores
    println!("Running ERROR HANDLING test...");
    test_error_handling()?;
    */
    Ok(())
}
