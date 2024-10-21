/*
Correr el programa: cargo run --bin nodo-id
*/

use std::{
    collections::{HashMap, HashSet},
    env,
    fs::File,
    io::{self, BufRead, BufReader, Cursor, Error, ErrorKind::InvalidData, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        mpsc::{channel, Sender},
        Arc, Mutex, MutexGuard,
    },
    thread,
    time::{Duration, Instant},
};

use crate::cql::{
    execute::execute_query,
    parser::{
        add_id_to_table_name, extract_values_from_condition, extract_where_clause, parse_data,
        parser, prepare_query_for_parser,
    },
};
use crate::gossip_digest::GossipDigest;
use crate::gossip_protocol::{
    handle_ack_message, process_gossip, send_ack2, send_syn_to_random_nodes,
    serialize_gossip_digest,
};
use crate::native_protocol::{handle_error, handle_startup, Frame, OpCode};

use murmur3::murmur3_32;
use rand::{rngs::ThreadRng, Rng};

const BASE_PORT: usize = 8000;
const CANTIDAD_NODOS: usize = 8;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

#[derive(Debug, Clone)]
pub struct Node {
    pub id: Arc<String>,
    pub listener: Arc<TcpListener>,
    message_sender: Sender<(String, String)>,
    gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>>,
    is_seed_node: bool,
    neighbors: Arc<Mutex<Vec<String>>>,
    node_connections: Arc<Mutex<HashMap<String, Vec<String>>>>,
    replicator_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

fn take_ip_address_from_socket(listener: &TcpListener) -> io::Result<String> {
    let socket_address: SocketAddr = listener.local_addr()?;
    let string_socket_address: String = socket_address.to_string();
    let vector_socket_address: Vec<&str> = string_socket_address.split(':').collect();

    Ok(vector_socket_address[0].to_string())
}

fn initialize_replicators() -> HashMap<String, Vec<String>> {
    let mut replicators_map: HashMap<String, Vec<String>> = HashMap::new();
    // Inicializar replicadores para los nodos del 1 al 8
    for id_i32 in 1..=8 {
        let id = id_i32.to_string();
        let mut replicators: Vec<String> = Vec::new();

        if id_i32 == 1 {
            replicators.push("8".to_string());
            replicators.push("2".to_string());
        } else if id_i32 == 8 {
            replicators.push("7".to_string());
            replicators.push("1".to_string());
        } else {
            let id_left = (id_i32 - 1).to_string(); // Nodo a la izquierda
            let id_right = (id_i32 + 1).to_string(); // Nodo a la derecha
            replicators.push(id_left);
            replicators.push(id_right);
        }

        // Insertar los replicadores en el HashMap
        replicators_map.insert(id, replicators);
    }

    replicators_map
}

impl Node {
    /// Creates new node from id. id must be positive and should not be the same as
    /// other node's id.
    pub fn new(id: String) -> Result<Self, Error> {
        if id.parse::<usize>().is_err() {
            return Err(Error::new(InvalidData, "Node id is not valid"));
        }

        let port: usize = BASE_PORT + id.parse::<usize>().unwrap_or(0);
        let listener: TcpListener = TcpListener::bind(format!("{}:{}", BASE_IP_ADDRESS, port))?;

        let mut node_information_for_gossip: HashMap<String, GossipDigest> = HashMap::new();
        let mut ip_address: String = take_ip_address_from_socket(&listener)?;
        ip_address.pop();
        ip_address.push_str(id.as_str());

        node_information_for_gossip.insert(id.clone(), GossipDigest::new(ip_address.clone()));

        let (message_sender, _) = channel();

        let mut initial_neighbors = Vec::new();
        let is_seed_node: bool = id == "1";

        let mut node_connections = HashMap::new();
        for i in 1..=8 {
            node_connections.insert(i.to_string(), Vec::new());
        }

        if is_seed_node {
            for i in 1..=8 {
                initial_neighbors.push(i.to_string());
            }
        } else {
            initial_neighbors.push("1".to_string()); // seed
            initial_neighbors.push(id.clone()); // el mismo
            let mut rng: ThreadRng = rand::thread_rng();
            while initial_neighbors.len() < 4 {
                let rand = rng.gen_range(2..=8).to_string();
                if !initial_neighbors.contains(&rand)
                    && Self::can_add_connection(&node_connections, &rand)
                {
                    initial_neighbors.push(rand.clone());
                    node_connections.get_mut(&id).unwrap().push(rand.clone());
                    node_connections.get_mut(&rand).unwrap().push(id.clone());
                }
            }
        }

        let replicators = initialize_replicators();

        let node = Node {
            id: Arc::new(id.clone()),
            listener: Arc::new(listener),
            message_sender,
            gossip_digest: Arc::new(Mutex::new(node_information_for_gossip)),
            is_seed_node,
            neighbors: Arc::new(Mutex::new(initial_neighbors)),
            node_connections: Arc::new(Mutex::new(node_connections)),
            replicator_nodes: Arc::new(Mutex::new(replicators)),
        };

        if is_seed_node {
            node.initialize_with_file_data(&id)?;
        }

        Ok(node)
    }

    fn initialize_with_file_data(&self, id: &String) -> Result<(), Error> {
        let current_dir = env::current_dir()?;
        let file_path = current_dir.join("initial_data.txt");
        let file = File::open(file_path)?;
        let reader = BufReader::new(file);

        for (index, line) in reader.lines().enumerate() {
            match line {
                Ok(query) => {
                    let query_bytes = query.into_bytes();
                    let query_length = query_bytes.len() as i32;
                    let mut body = query_length.to_be_bytes().to_vec();
                    body.extend_from_slice(&query_bytes);

                    match Self::handle_client_query(&body, Arc::clone(&self.replicator_nodes), id) {
                        Frame {
                            opcode: OpCode::Error,
                            body,
                            ..
                        } => {
                            let error_message = String::from_utf8_lossy(&body);
                            println!("Error executing query {}: {}", index + 1, error_message);
                        }
                        _ => println!("Unexpected response from query {} execution", index + 1),
                    }
                }
                Err(e) => println!("Error reading line {}: {}", index + 1, e),
            }

            println!("Finished processing query {}", index + 1);
        }

        println!("Finished processing all queries");
        Ok(())
    }

    fn can_add_connection(node_connections: &HashMap<String, Vec<String>>, node_id: &str) -> bool {
        node_connections
            .get(node_id)
            .map_or(true, |connections| connections.len() < 2)
    }

    pub fn run(&self) -> io::Result<()> {
        self.start_heartbeat_increment();
        self.start_gossip();
        self.start_discovery();
        self.start_periodic_print();
        self.start_sampling();
        self.start_connection_handler()
    }

    fn start_heartbeat_increment(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            let mut gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> =
                gossip_digest.lock().unwrap();
            if let Some(current_node_digest) = gossip_digest_guard.get_mut(&*id) {
                current_node_digest.heartbeat_state.version += 1;
                current_node_digest.last_updated = Instant::now();
            }
        });
    }

    fn start_gossip(&self) {
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let id = Arc::clone(&self.id);
        let neighbors = Arc::clone(&self.neighbors);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            send_syn_to_random_nodes(&gossip_digest, &id, &neighbors);
        });
    }

    fn start_discovery(&self) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> =
            Arc::clone(&self.gossip_digest);
        let id: Arc<String> = Arc::clone(&self.id);
        let neighbors = Arc::clone(&self.neighbors);
        let node_connections = Arc::clone(&self.node_connections);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(1));
            Self::discover_nodes(&neighbors, &gossip_digest, &id, &node_connections);
        });
    }

    fn start_periodic_print(&self) {
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let id = Arc::clone(&self.id);
        let is_seed_node = self.is_seed_node;
        let neighbors = Arc::clone(&self.neighbors);

        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(3));
            Self::print_state(&gossip_digest, &id, is_seed_node, &neighbors);
        });
    }

    fn start_sampling(&self) {
        let neighbors = Arc::clone(&self.neighbors);
        let id = Arc::clone(&self.id);
        let node_connections = Arc::clone(&self.node_connections);
        let is_seed_node = self.is_seed_node;
        thread::spawn(move || {
            let mut rng = rand::thread_rng();
            loop {
                thread::sleep(Duration::from_secs(20));

                if is_seed_node {
                    // El nodo semilla (1) no actualiza sus vecinos
                    continue;
                }

                let mut neighbors_guard = neighbors.lock().unwrap();
                let mut node_connections_guard = node_connections.lock().unwrap();

                // Get the current set of neighbors
                let current_neighbors: HashSet<String> = neighbors_guard.iter().cloned().collect();

                // Generate two new random neighbors
                let mut new_neighbors = Vec::new();
                while new_neighbors.len() < 2 {
                    let rand_neighbor = rng.gen_range(2..=8).to_string();
                    if rand_neighbor != *id
                        && !current_neighbors.contains(&rand_neighbor)
                        && !new_neighbors.contains(&rand_neighbor)
                    {
                        new_neighbors.push(rand_neighbor);
                    }
                }

                // Find neighbors to replace (not including self and node 1)
                let replaceable_neighbors: Vec<String> = neighbors_guard
                    .iter()
                    .filter(|&n| *n != *id && *n != "1")
                    .cloned()
                    .collect();

                // Replace old neighbors with new ones
                for (old, new) in replaceable_neighbors.iter().zip(new_neighbors.iter()) {
                    if let Some(index) = neighbors_guard.iter().position(|x| x == old) {
                        neighbors_guard[index].clone_from(new);
                    }

                    // Update node_connections
                    if let Some(connections) = node_connections_guard.get_mut(&*id) {
                        if let Some(pos) = connections.iter().position(|x| x == old) {
                            connections[pos].clone_from(new);
                        }
                    }
                    if let Some(old_connections) = node_connections_guard.get_mut(old) {
                        old_connections.retain(|x| x != &*id);
                    }
                    node_connections_guard
                        .entry(new.clone())
                        .or_default()
                        .push(id.to_string());
                }

                println!("Node {} updated neighbors: {:?}", *id, *neighbors_guard);
            }
        });
    }

    fn start_connection_handler(&self) -> io::Result<()> {
        let listener = Arc::clone(&self.listener);
        let id = Arc::clone(&self.id);
        let gossip_digest = Arc::clone(&self.gossip_digest);
        let sender = self.message_sender.clone();
        let replicator_nodes = Arc::clone(&self.replicator_nodes);

        thread::spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(stream) => {
                        let id = Arc::clone(&id);
                        let gossip_digest = Arc::clone(&gossip_digest);
                        let sender = sender.clone();
                        let replicator_nodes = Arc::clone(&replicator_nodes);
                        thread::spawn(move || {
                            if let Err(e) = Self::handle_connection(
                                stream,
                                &gossip_digest,
                                &id,
                                &sender,
                                &replicator_nodes,
                            ) {
                                eprintln!("Error handling connection: {}", e);
                            }
                        });
                    }
                    Err(e) => eprintln!("Error accepting connection: {}", e),
                }
            }
        });

        Ok(())
    }

    fn handle_connection(
        mut stream: TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &Arc<String>,
        sender: &Sender<(String, String)>,
        replicator_nodes: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) -> io::Result<()> {
        let mut buffer = [0; 1024];
        let size = stream.read(&mut buffer)?;
        if size == 0 {
            return Ok(());
        }

        // Es una conexión de cliente
        if let Ok(frame) = Frame::from_reader(&mut &buffer[..size]) {
            Self::handle_client_connection(&mut stream, Arc::clone(replicator_nodes), frame, id)
        } else {
            // Es una conexión de nodo
            let message = String::from_utf8_lossy(&buffer[..size]);
            Self::handle_node_connection(&mut stream, gossip_digest, id, sender, &message)
        }
    }

    fn handle_client_connection(
        stream: &mut TcpStream,
        replicator_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
        initial_frame: Frame,
        id: &String,
    ) -> io::Result<()> {
        let response = match initial_frame.opcode {
            OpCode::Startup => handle_startup(),
            OpCode::Query => {
                Self::handle_client_query(&initial_frame.body, Arc::clone(&replicator_nodes), &id)
            }
            _ => handle_error("Unexpected OpCode"),
        };
        stream.write_all(&response.to_bytes())?;

        loop {
            let frame = Frame::from_reader(stream)?;
            let response = match frame.opcode {
                OpCode::Query => {
                    Self::handle_client_query(&frame.body, Arc::clone(&replicator_nodes), id)
                }
                _ => handle_error("Unexpected OpCode"),
            };
            stream.write_all(&response.to_bytes())?;
        }
    }

    fn handle_node_connection(
        stream: &mut TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &Arc<String>,
        sender: &Sender<(String, String)>,
        initial_message: &str,
    ) -> io::Result<()> {
        Self::process_node_message(stream, gossip_digest, id, sender, initial_message)?;

        loop {
            let mut buffer = [0; 1024];
            let size = stream.read(&mut buffer)?;
            if size == 0 {
                break;
            }
            let message = String::from_utf8_lossy(&buffer[..size]);
            Self::process_node_message(stream, gossip_digest, id, sender, &message)?;
        }
        Ok(())
    }

    fn handle_client_query(
        body: &[u8],
        replicator_nodes: Arc<Mutex<HashMap<String, Vec<String>>>>,
        id: &String,
    ) -> Frame {
        let query_length = i32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;
        if body.len() < 4 + query_length {
            return Frame::new(OpCode::Error, b"Query incomplete".to_vec());
        }
        let query = String::from_utf8_lossy(&body[4..4 + query_length]).to_string();
        let condition = extract_where_clause(&query);
        let values = extract_values_from_condition(&condition);

        if query.contains("SELECT") {
            let mut result_str = String::new();
            let mut result_body = Vec::new();
            if query.contains("origin") && query.contains("date") {
                let mut index = 0;
                result_body.extend_from_slice(&(2i32).to_be_bytes());

                for value in values {
                    let id_with_data = Self::hashing(value);
                    println!("ID QUE DIO EL HASH: {}", id_with_data);
                    let replicators = replicator_nodes.lock().unwrap().clone();
                    let register =
                        Self::send_query_to_node(id_with_data, &query, &replicators, index); // ARGENTI/2'24-10-15
                    result_str = result_str + &register;

                    index = index + 1;
                }

                let frame_response = Self::handle_response(&result_str, &mut result_body);
                return frame_response;
            }
            result_body.extend_from_slice(&(1i32).to_be_bytes()); // kind = 1 (Void)
            Frame::new(OpCode::Result, result_body)
        } else if query.contains("INSERT") {
            let mut result_body = Vec::new();

            // PROBAMOS INSERT CON HASH
            match Self::extract_values_insert(&query) {
                Some(value) => {
                    let id_with_data = Self::hashing(value);
                    let replicators = replicator_nodes.lock().unwrap().clone();
                    // caso de que se debe insertar el nodo en el mismo id que el hash genera
                    if &id_with_data.to_string() == id {
                        let frame = Self::handle_response_locally(&query, &mut result_body);
                        Self::replicate_insert(&query, replicators, &id_with_data.to_string())
                            .unwrap();
                        return frame;
                    }

                    println!("ID QUE DIO EL HASH: {}", id_with_data);
                    result_body.extend_from_slice(&(5i32).to_be_bytes());
                    let buffer = Self::send_query_to_node(id_with_data, &query, &replicators, 0);
                    let frame_response = Self::handle_response(&buffer, &mut result_body);

                    Self::replicate_insert(&query, replicators, &id_with_data.to_string()).unwrap();

                    return frame_response;
                }
                None => println!("No se encontro valor."),
            }
            result_body.extend_from_slice(&(1i32).to_be_bytes()); // kind = 1 (Void)
            return Frame::new(OpCode::Result, result_body);
        } else if query.starts_with("create ")
            || query.starts_with("alter ")
            || query.starts_with("drop ")
        {
            let mut result_body = Vec::new();
            result_body.extend_from_slice(&(5i32).to_be_bytes()); // kind = 5
            result_body.extend_from_slice(b"SCHEMA_CHANGE");
            return Frame::new(OpCode::Result, result_body);
        } else {
            return handle_error("Consulta no soportada");
        }
    }

    // para sacar el valor que va a ir a origin osea el aeropuerto del insert
    fn extract_values_insert(query: &str) -> Option<String> {
        // Buscar la sección después de 'VALUES'
        if let Some(values_pos) = query.to_uppercase().find("VALUES") {
            // Extraer los valores entre paréntesis
            let values_section = &query[values_pos..];
            if let Some(start_pos) = values_section.find('(') {
                if let Some(end_pos) = values_section.find(')') {
                    let values_str = &values_section[start_pos + 1..end_pos];

                    // Dividir los valores por comas y eliminar espacios
                    let values: Vec<&str> = values_str.split(',').map(|v| v.trim()).collect();

                    // Verificar que hay al menos cinco valores (para 'origin' y 'date')
                    if values.len() >= 5 {
                        // Extraer 'origin' de la tercera posición (índice 2)
                        let origin = values[2].trim_matches('\'');

                        // Extraer 'date' de la quinta posición (índice 4)
                        let date = values[4].trim_matches('\'');

                        // Combinar origin/date en un string
                        return Some(format!("{}/{}", origin, date));
                    }
                }
            }
        }

        None
    }

    fn send_query_to_node(
        id: usize,
        query: &str,
        replicator_nodes: &HashMap<String, Vec<String>>,
        index: i32,
    ) -> String {
        let address = format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + id);
        let mut buffer = [0; 1024]; // Buffer para leer los datos de la conexión

        match TcpStream::connect(address) {
            Ok(mut stream) => {
                let message = format!("{},{},QUERY,{}", id, 0, query);
                if let Err(e) = stream.write_all(message.as_bytes()) {
                    eprintln!("Failed to send query to Node {}: {}", id, e);
                    return String::new(); // Devolver una cadena vacía en caso de error
                }
                if let Err(e) = stream.read(&mut buffer) {
                    eprintln!("Failed to read response from Node {}: {}", id, e);
                    return String::new(); // Devolver una cadena vacía si hay error al leer
                }
            }
            Err(e) => {
                if let Some(replicator_buffer) =
                    Self::send_to_replicators(replicator_nodes, id, query)
                {
                    // Convertir el buffer replicado en un String y devolverlo
                    return String::from_utf8_lossy(&replicator_buffer).to_string();
                }
                eprintln!(
                    "Failed to connect to Node {} and all its replicators: {}",
                    id, e
                );
                return String::new(); // Devolver cadena vacía si falla la conexión con el nodo y replicadores
            }
        }
        let mut result = String::from_utf8_lossy(&buffer).to_string();
        // para un resultado que se arma de a partes en distintos se toma solo el primer header
        if index != 0 {
            result = result.lines().skip(1).collect::<Vec<&str>>().join("\n");
        }
        result
    }

    fn handle_response(response: &String, result_body: &mut Vec<u8>) -> Frame {
        let parts: Vec<&str> = response.split(',').collect();
        if parts.len() >= 4 && parts[2] == "QUERY_RESULT" {
            let result = parts[3..].join(",");
            Self::process_query_result(result, result_body)
        } else {
            handle_error("Invalid response from Node")
        }
    }

    fn handle_response_locally(query: &str, result_body: &mut Vec<u8>) -> Frame {
        let modified_query = add_id_to_table_name(
            query,
            &std::env::args().nth(1).unwrap(),
            &std::env::args().nth(1).unwrap(),
        );
        let mut query_parts = prepare_query_for_parser(&modified_query);
        match parser(&mut query_parts) {
            Ok(parsed_query) => match execute_query(parsed_query) {
                Ok(result) => Self::process_query_result(result, result_body),
                Err(e) => handle_error(&format!("Error executing query: {}", e)),
            },
            Err(e) => handle_error(&format!("Error parsing query: {}", e)),
        }
    }

    fn process_query_result(result: String, result_body: &mut Vec<u8>) -> Frame {
        let (cols, rows) = parse_data(&result);
        let flags: i32 = 0;

        result_body.extend_from_slice(&flags.to_be_bytes());
        result_body.extend_from_slice(&cols.len().to_be_bytes());

        for col in cols {
            result_body.extend_from_slice(&(col.len() as u16).to_be_bytes());
            result_body.extend_from_slice(col.as_bytes());
        }
        result_body.extend_from_slice(&rows.len().to_be_bytes());
        for row in rows {
            for value in row {
                result_body.extend_from_slice(&(value.len() as i32).to_be_bytes());
                result_body.extend_from_slice(value.as_bytes());
            }
        }
        Frame::new(OpCode::Result, result_body.to_vec())
    }

    fn process_node_message(
        stream: &mut TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        _sender: &Sender<(String, String)>,
        message: &str,
    ) -> io::Result<()> {
        let parts: Vec<&str> = message.split(',').collect();
        if parts.len() >= 4 {
            let node_id = parts[0].to_string();
            let message_type = parts[2];

            let mut gossip_digest_guard = gossip_digest.lock().unwrap();
            match message_type {
                "REPLICATE" => {
                    if parts.len() >= 4 {
                        let query = parts[3..].join(",");
                        let modified_query =
                            add_id_to_table_name(&query, &node_id, &id.to_string());
                        let mut query_parts = prepare_query_for_parser(&modified_query);
                        match parser(&mut query_parts) {
                            Ok(parsed_query) => match execute_query(parsed_query) {
                                Ok(result) => println!("Replicated query result: {}", result),
                                Err(e) => eprintln!("Error executing replicated query: {}", e),
                            },
                            Err(e) => eprintln!("Error parsing replicated query: {}", e),
                        }
                    } else {
                        eprintln!("Invalid REPLICATE message format");
                    }
                }
                "SYN" => {
                    let outdated_nodes = process_gossip(&mut gossip_digest_guard, parts[3], false);

                    // ACK
                    let ack_gossip = serialize_gossip_digest(&gossip_digest_guard);
                    let response = format!(
                        "{},{},ACK,{}",
                        id, gossip_digest_guard[id].heartbeat_state.version, ack_gossip
                    );
                    stream.write_all(response.as_bytes())?;

                    // ACK2
                    let gossip_digest_clone = Arc::clone(gossip_digest);
                    let id_clone = id.to_string();
                    let node_id_clone = node_id.clone();
                    thread::spawn(move || {
                        send_ack2(
                            &gossip_digest_clone,
                            &id_clone,
                            &node_id_clone,
                            outdated_nodes,
                        );
                    });
                }
                "ACK" => {
                    handle_ack_message(gossip_digest, message);
                }
                "ACK2" => {
                    process_gossip(&mut gossip_digest_guard, parts[3], true);
                }
                "QUERY" => {
                    let id_clone = id.to_string();
                    if parts.len() >= 4 {
                        let query = parts[3..].join(",");
                        let modified_query = add_id_to_table_name(&query, &id_clone, &id_clone);
                        let mut query_parts = prepare_query_for_parser(&modified_query);
                        match parser(&mut query_parts) {
                            Ok(parsed_query) => match execute_query(parsed_query) {
                                Ok(result) => {
                                    println!("Executed query from Node {}: {}", node_id, result);
                                    let response = format!("{},{},QUERY_RESULT,{}", id, 0, result);
                                    stream.write_all(response.as_bytes())?;
                                }
                                Err(e) => {
                                    eprintln!("Error executing query from Node {}: {}", node_id, e);
                                    let error_response = format!("{},{},QUERY_ERROR,{}", id, 0, e);
                                    stream.write_all(error_response.as_bytes())?;
                                }
                            },
                            Err(e) => {
                                eprintln!("Error parsing query from Node {}: {}", node_id, e);
                                let error_response = format!("{},{},QUERY_ERROR,{}", id, 0, e);
                                stream.write_all(error_response.as_bytes())?;
                            }
                        }
                    } else {
                        eprintln!("Invalid QUERY message format from Node {}", node_id);
                        let error_response =
                            format!("{},{},QUERY_ERROR,Invalid query format", id, 0);
                        stream.write_all(error_response.as_bytes())?;
                    }
                }
                _ => {
                    println!(
                        "Tipo de mensaje desconocido del nodo {}: {}",
                        node_id, message_type
                    );
                }
            }
        }
        Ok(())
    }

    fn discover_nodes(
        neighbors: &Arc<Mutex<Vec<String>>>,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        node_connections: &Arc<Mutex<HashMap<String, Vec<String>>>>,
    ) {
        let neighbors = neighbors.lock().unwrap().clone();
        let mut node_connections = node_connections.lock().unwrap();
        println!("Node {} neighbors: {:?}", id, neighbors);

        for node_id in neighbors.iter() {
            if node_id != id && Self::attempt_connection(node_id).is_ok() {
                let mut gossip_digest_guard = gossip_digest.lock().unwrap();
                if !gossip_digest_guard.contains_key(node_id) {
                    gossip_digest_guard.insert(
                        node_id.clone(),
                        GossipDigest::new(format!(
                            "{}:{}",
                            BASE_IP_ADDRESS,
                            BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
                        )),
                    );
                }
                // Asegurar conexión bidireccional
                node_connections
                    .entry(id.to_string())
                    .or_default()
                    .push(node_id.clone());
                node_connections
                    .entry(node_id.clone())
                    .or_default()
                    .push(id.to_string())
            }
        }
    }

    fn attempt_connection(node_id: &str) -> io::Result<()> {
        let address: String = format!(
            "{}:{}",
            BASE_IP_ADDRESS,
            BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
        );
        let stream: TcpStream =
            TcpStream::connect_timeout(&address.parse().unwrap(), Duration::from_secs(1))?;
        stream.set_read_timeout(Some(Duration::from_millis(100)))?;
        stream.set_write_timeout(Some(Duration::from_millis(100)))?;
        Ok(())
    }

    fn print_state(
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &str,
        is_seed_node: bool,
        neighbors: &Arc<Mutex<Vec<String>>>,
    ) {
        println!(
            "Node {} - Seed: {} - Current cluster state:",
            id, is_seed_node
        );
        let gossip_digest_map = gossip_digest.lock().unwrap();
        let neighbors = neighbors.lock().unwrap();
        let neighbor_set: HashSet<String> = neighbors.iter().cloned().collect();

        for (node_id, gossip_digest) in gossip_digest_map.iter() {
            if neighbor_set.contains(node_id) || node_id == id {
                let digest = if node_id == id
                    || gossip_digest.last_updated.elapsed() < Duration::from_secs(15)
                {
                    "ALIVE"
                } else {
                    "DEAD"
                };

                println!(
                    "Node {}: State: {}, Heartbeat: {}, Last updated: {:.2?} ago",
                    node_id,
                    digest,
                    gossip_digest.heartbeat_state.version,
                    gossip_digest.last_updated.elapsed()
                );
            }
        }
        println!("\n");
    }

    pub fn manage_input(&self) -> io::Result<()> {
        loop {
            let mut input = String::new();
            std::io::stdin().read_line(&mut input)?;
            let input = input.trim();
            if input.to_lowercase() == "exit" {
                break;
            }
        }
        Ok(())
    }

    // *** FUNCIONES READ REPAIR Y PASAJE DE DATOS ***

    fn replicate_insert(
        query: &str,
        replicator_nodes: HashMap<String, Vec<String>>,
        id: &str,
    ) -> io::Result<()> {
        for (node_id, replicators_id) in replicator_nodes {
            if node_id == id {
                for replicator in replicators_id {
                    println!("REPLICATOR:{}", replicator);
                    let address = format!(
                        "{}:{}",
                        BASE_IP_ADDRESS,
                        BASE_PORT + replicator.parse::<usize>().unwrap_or(0)
                    );
                    println!("PORT: {}", address);
                    match TcpStream::connect(address) {
                        Ok(mut stream) => {
                            let message = format!("{},{},REPLICATE,{}", id, 0, query);
                            stream.write_all(message.as_bytes())?;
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

    // *** FUNCIONES HASHING ***

    fn hashing(value: String) -> usize {
        let id_data: usize = Self::return_id_with_data(value /*, token_ranges*/);
        id_data
    }

    fn return_id_with_data(
        value: String, /*, token_ranges: &Arc<Mutex<HashMap<String, Vec<(String, String)>>>>*/
    ) -> usize {
        let hashed_value: usize = Self::hash_key(&value);

        (hashed_value % CANTIDAD_NODOS) + 1
    }

    fn hash_key(key: &str) -> usize {
        let mut buffer = Cursor::new(key.as_bytes());

        let hash = murmur3_32(&mut buffer, 0).unwrap();

        hash.try_into().unwrap()
    }

    fn send_to_replicators(
        replicator_nodes: &HashMap<String, Vec<String>>,
        id: usize,
        query: &str,
    ) -> Option<[u8; 1024]> {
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
                            let message = format!("{},{},QUERY,{}", id, 0, query);
                            if let Err(e) = stream.write_all(message.as_bytes()) {
                                eprintln!("Failed to send query to Node {}: {}", replicator, e);
                                continue;
                            }
                            let mut buffer = [0; 1024];
                            if let Err(e) = stream.read(&mut buffer) {
                                eprintln!(
                                    "Failed to read response from Node {}: {}",
                                    replicator, e
                                );
                                continue;
                            }
                            return Some(buffer);
                        }
                        Err(_) => continue,
                    }
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use crate::{gossip_digest::GossipDigest, node::{Node, BASE_IP_ADDRESS, BASE_PORT}};
    use std::{collections::HashMap, io::{Error, ErrorKind::InvalidData}, sync::{Arc, Mutex, MutexGuard}, thread, time::{Duration, Instant}};

    use crate::cql::parser::parse_data;

    fn assert_node_is_created_with_valid_id(id: usize) -> Node {
        let node_result: Result<Node, Error> = Node::new(id.to_string());

        assert!(node_result.is_ok());

        node_result.unwrap()
    }

    fn assert_node_has_correct_ip_address(node: &Node, id: usize) {
        let ip_address: String = node.listener.local_addr().unwrap().to_string();

        assert_eq!(ip_address, format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + id));
    }

    fn assert_node_has_correct_gossip_digest(node: &Node, id: usize) {
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> = node.clone().gossip_digest;
        let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> = gossip_digest.lock().unwrap();
        let gossip_digest_node: &GossipDigest = gossip_digest_guard.get(&id.to_string()).unwrap();

        assert_eq!(gossip_digest_node.endpoint, format!("127.0.0.{}", id));
        assert_eq!(gossip_digest_node.heartbeat_state.generation, 0);
        assert_eq!(gossip_digest_node.heartbeat_state.version, 0);
        assert_eq!(gossip_digest_node.load_information, "");
    }

    fn assert_seed_node_has_correct_neighbors(node: &Node) {
        let neighbors: MutexGuard<'_, Vec<String>> = node.neighbors.lock().unwrap();

        assert!(neighbors.contains(&"1".to_string()));
        assert!(neighbors.contains(&"2".to_string()));
        assert!(neighbors.contains(&"3".to_string()));
        assert!(neighbors.contains(&"4".to_string()));
        assert!(neighbors.contains(&"5".to_string()));
        assert!(neighbors.contains(&"6".to_string()));
        assert!(neighbors.contains(&"7".to_string()));
        assert!(neighbors.contains(&"8".to_string()));
        assert_eq!(neighbors.len(), 8);
    }

    fn assert_non_seed_node_has_correct_neighbors(node: &Node, id: usize) {
        let neighbors: MutexGuard<'_, Vec<String>> = node.neighbors.lock().unwrap();

        assert!(neighbors.contains(&"1".to_string()));
        assert!(neighbors.contains(&id.to_string()));
        assert_eq!(neighbors.len(), 4);
    }

    fn assert_seed_node_has_correct_node_connections(node: &Node) {
        let node_connections: MutexGuard<'_, HashMap<String, Vec<String>>> = node.node_connections.lock().unwrap();

        assert_eq!(node_connections.len(), 8);

        let active_connections_node_1: Option<&Vec<String>> = node_connections.get("1");
        let active_connections_node_2: Option<&Vec<String>> = node_connections.get("2");
        let active_connections_node_3: Option<&Vec<String>> = node_connections.get("3");
        let active_connections_node_4: Option<&Vec<String>> = node_connections.get("4");
        let active_connections_node_5: Option<&Vec<String>> = node_connections.get("5");
        let active_connections_node_6: Option<&Vec<String>> = node_connections.get("6");
        let active_connections_node_7: Option<&Vec<String>> = node_connections.get("7");
        let active_connections_node_8: Option<&Vec<String>> = node_connections.get("8");

        assert!(active_connections_node_1.is_some());
        assert!(active_connections_node_2.is_some());
        assert!(active_connections_node_3.is_some());
        assert!(active_connections_node_4.is_some());
        assert!(active_connections_node_5.is_some());
        assert!(active_connections_node_6.is_some());
        assert!(active_connections_node_7.is_some());
        assert!(active_connections_node_8.is_some());

        assert!(active_connections_node_1.unwrap().is_empty());
        assert!(active_connections_node_2.unwrap().is_empty());
        assert!(active_connections_node_3.unwrap().is_empty());
        assert!(active_connections_node_4.unwrap().is_empty());
        assert!(active_connections_node_5.unwrap().is_empty());
        assert!(active_connections_node_6.unwrap().is_empty());
        assert!(active_connections_node_7.unwrap().is_empty());
        assert!(active_connections_node_8.unwrap().is_empty());
    }

    fn assert_non_seed_node_has_correct_node_connections(node: &Node, id: usize) {
        let node_connections: MutexGuard<'_, HashMap<String, Vec<String>>> = node.node_connections.lock().unwrap();

        assert_eq!(node_connections.len(), 8);

        let active_connections_of_node: &Vec<String> = node_connections.get(&id.to_string()).unwrap();

        assert_eq!(active_connections_of_node.len(), 2);
        assert!(node_connections.get(&active_connections_of_node[0]).is_some());
        assert!(node_connections.get(&active_connections_of_node[1]).is_some());

        let active_connections_of_first_neighbor_node: Vec<String> = node_connections.get(&active_connections_of_node[0]).unwrap().clone();
        let active_connections_of_second_neighbor_node: Vec<String> = node_connections.get(&active_connections_of_node[1]).unwrap().clone();
        
        assert_eq!(active_connections_of_first_neighbor_node[0], id.to_string());
        assert_eq!(active_connections_of_second_neighbor_node[0], id.to_string());
    }

    fn assert_node_has_correct_replicators(node: Node) {
        let replicator_nodes: MutexGuard<'_, HashMap<String, Vec<String>>> = node.replicator_nodes.lock().unwrap();
        
        assert_eq!(replicator_nodes.len(), 8);

        let mut replicator_map: HashMap<String, Vec<String>> = HashMap::new();

        replicator_map.insert("1".to_string(), vec!["8".to_string(), "2".to_string()]);
        replicator_map.insert("2".to_string(), vec!["1".to_string(), "3".to_string()]);
        replicator_map.insert("3".to_string(), vec!["2".to_string(), "4".to_string()]);
        replicator_map.insert("4".to_string(), vec!["3".to_string(), "5".to_string()]);
        replicator_map.insert("5".to_string(), vec!["4".to_string(), "6".to_string()]);
        replicator_map.insert("6".to_string(), vec!["5".to_string(), "7".to_string()]);
        replicator_map.insert("7".to_string(), vec!["6".to_string(), "8".to_string()]);
        replicator_map.insert("8".to_string(), vec!["7".to_string(), "1".to_string()]);
        assert_eq!(*replicator_nodes, replicator_map);
    }

    fn assert_version_is_initialized(gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>) -> Instant {
        let initial_last_updated: Instant = {
            let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> = gossip_digest.lock().unwrap();
            let node_digest: &GossipDigest = gossip_digest_guard.get("2").unwrap();

            assert_eq!(node_digest.heartbeat_state.version, 0);

            node_digest.last_updated
        };
        
        initial_last_updated
    }

    fn assert_version_and_last_updated_are_increased(gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>>, initial_last_updated: Instant) {
        let gossip_digest_guard: MutexGuard<'_, HashMap<String, GossipDigest>> = gossip_digest.lock().unwrap();
        let node_digest: &GossipDigest = gossip_digest_guard.get("2").unwrap();
        
        assert!(node_digest.heartbeat_state.version >= 1);
        assert!(node_digest.last_updated > initial_last_updated);
    }

    fn save_original_neighbors_and_node_connections(node: &Node) -> (Vec<String>, HashMap<String, Vec<String>>) {
        let original_neighbors: Vec<String> = {
            let neighbors_guard: MutexGuard<'_, Vec<String>> = node.neighbors.lock().unwrap();

            neighbors_guard.clone()
        };

        let original_connections: HashMap<String, Vec<String>> = {
            let node_connections_guard: MutexGuard<'_, HashMap<String, Vec<String>>> = node.node_connections.lock().unwrap();
    
            node_connections_guard.clone()
        };
        (original_neighbors, original_connections)
    }

    fn assert_node_1_and_self_are_kept_neighbors(updated_neighbors: &MutexGuard<'_, Vec<String>>, id: String) {
        assert!(updated_neighbors.contains(&id));
        assert!(updated_neighbors.contains(&"1".to_string()));
    }

    fn assert_old_neighbors_are_not_kept(updated_neighbors: MutexGuard<'_, Vec<String>>, original_neighbors: Vec<String>) {
        assert!(!updated_neighbors.contains(&original_neighbors[2]));
        assert!(!updated_neighbors.contains(&original_neighbors[3]));
    }

    fn assert_neighbors_are_updated(node: &Node, original_neighbors: Vec<String>, id: String) {
        let updated_neighbors: MutexGuard<'_, Vec<String>> = node.neighbors.lock().unwrap();

        assert_ne!(original_neighbors, *updated_neighbors);
        assert_node_1_and_self_are_kept_neighbors(&updated_neighbors, id);
        assert_old_neighbors_are_not_kept(updated_neighbors, original_neighbors);
    }

    fn assert_older_node_connections_are_now_empty(original_active_connections_of_node: &Vec<String>, updated_connections: MutexGuard<'_, HashMap<String, Vec<String>>>) {
        let first_outdated_node_connection: &String = &original_active_connections_of_node[0];
        let second_outdated_node_connection: &String = &original_active_connections_of_node[1];

        assert!(updated_connections.get(first_outdated_node_connection).unwrap().is_empty());
        assert!(updated_connections.get(second_outdated_node_connection).unwrap().is_empty());
    }

    fn assert_old_node_connections_are_not_kept(original_connections: HashMap<String, Vec<String>>, id: String, updated_connections: MutexGuard<'_, HashMap<String, Vec<String>>>) {
        let original_active_connections_of_node: &Vec<String> = original_connections.get(&id.to_string()).unwrap();
        let updated_active_connections_of_node: &Vec<String> = updated_connections.get(&id.to_string()).unwrap();

        assert_ne!(original_active_connections_of_node, updated_active_connections_of_node);

        let first_original_node_connection: &String = &original_active_connections_of_node[0];
        let second_original_node_connection: &String = &original_active_connections_of_node[1];

        assert!(!updated_active_connections_of_node.contains(first_original_node_connection));
        assert!(!updated_active_connections_of_node.contains(second_original_node_connection));

        assert_older_node_connections_are_now_empty(original_active_connections_of_node, updated_connections);
    }

    fn assert_node_connections_are_updated(node: Node, original_connections: HashMap<String, Vec<String>>, id: String) {
        let updated_connections: MutexGuard<'_, HashMap<String, Vec<String>>> = node.node_connections.lock().unwrap();
        
        assert_ne!(original_connections, *updated_connections);
        assert_old_node_connections_are_not_kept(original_connections, id, updated_connections);
    }
    
    // Ver por qué se cuelga el test
    #[test]
    fn assert_seed_node_is_created_successfully() {
        let id: usize = 1;

        let node: Node = assert_node_is_created_with_valid_id(id);

        assert_eq!(*node.id, id.to_string());
        assert_node_has_correct_ip_address(&node, id);
        assert!(node.is_seed_node);
        assert_node_has_correct_gossip_digest(&node, id);
        assert_non_seed_node_has_correct_neighbors(&node, id);
        assert_seed_node_has_correct_neighbors(&node);
        assert_seed_node_has_correct_node_connections(&node);
        assert_node_has_correct_replicators(node);
    }

    #[test]
    fn assert_non_seed_node_is_created_successfully() {
        let id: usize = 3;

        let node: Node = assert_node_is_created_with_valid_id(id);

        assert_eq!(*node.id, id.to_string());
        assert_node_has_correct_ip_address(&node, id);
        assert!(!node.is_seed_node);
        assert_node_has_correct_gossip_digest(&node, id);
        assert_non_seed_node_has_correct_neighbors(&node, id);
        assert_non_seed_node_has_correct_node_connections(&node, id);
        assert_node_has_correct_replicators(node);
    }

    #[test]
    fn assert_node_is_not_created_with_invalid_id() {
        let result: Result<Node, Error> = Node::new("-1".to_string());

        assert!(result.is_err());

        let error: Error = result.unwrap_err();

        assert_eq!(error.kind(), InvalidData);
        assert_eq!(error.to_string(), "Node id is not valid");
    }

    #[test]
    fn assert_node_with_existing_id_is_not_created() {
        let node = Node::new("2".to_string());

        let duplicated_node = Node::new("2".to_string());

        assert!(node.is_ok());
        assert!(duplicated_node.is_err());
    }

    #[test]
    fn test_hashing() {
        let value = "test_key".to_string();
        let result = Node::hashing(value);
        assert!(result >= 1 && result <= 8);
    }

    #[test]
    fn test_parse_data() {
        let data = "id,destination,origin\n1,New York,London\n2,Paris,Berlin\n";
        let (cols, rows) = parse_data(data);
        assert_eq!(cols, vec!["id", "destination", "origin"]);
        assert_eq!(rows, vec![
            vec!["1", "New York", "London"],
            vec!["2", "Paris", "Berlin"]
        ]);
    }

    ///////////////////////////////////////////////////////////
    #[test]
    fn assert_node_runs_and_heartbeat_increment_updates_version_and_last_update() {
        let node: Node = Node::new("2".to_string()).unwrap();
        
        let gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>> = Arc::clone(&node.gossip_digest);
        
        let initial_last_updated: Instant = assert_version_is_initialized(&gossip_digest);

        let _ = node.run();
        
        thread::sleep(Duration::from_secs(2));
        
        assert_version_and_last_updated_are_increased(gossip_digest, initial_last_updated);
    }

    // Ver por qué se cuelga
    /*
    #[test]
    fn assert_seed_node_does_not_update_neighbors_nor_node_connections()
        let node: Node = Node::new("1".to_string()).unwrap();

        let (original_neighbors, original_connections) = save_original_neighbors_and_node_connections(&node);

        let _ = node.run();
        thread::sleep(Duration::from_secs(25));

        let updated_neighbors: MutexGuard<'_, Vec<String>> = node.neighbors.lock().unwrap();
        assert_eq!(original_neighbors, *updated_neighbors);

        let updated_connections: MutexGuard<'_, HashMap<String, Vec<String>>> = node.node_connections.lock().unwrap();
        assert_eq!(original_connections, *updated_connections);
    }
    */

    #[test]
    fn assert_non_seed_node_updates_neighbors_and_node_connections_correctly() {
        let id: String = "2".to_string();
        let node: Node = Node::new(id.clone()).unwrap();
        
        let (original_neighbors, original_connections) = save_original_neighbors_and_node_connections(&node);

        let _ = node.run();

        thread::sleep(Duration::from_secs(25));

        assert_neighbors_are_updated(&node, original_neighbors, id.clone());
        assert_node_connections_are_updated(node, original_connections, id);
    }
}
