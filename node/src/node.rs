/*
Correr el programa: cargo run --bin nodo-id
*/

const BASE_PORT: usize = 8000;
static BASE_IP_ADDRESS: &str = "127.0.0.1";

use murmur3::murmur3_32;

const CANTIDAD_NODOS: usize = 4;

use std::io::Cursor;

use std::{
    collections::{HashMap, HashSet},
    io::{self, Error, ErrorKind::InvalidData, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        mpsc::{channel, Sender},
        Arc, Mutex, MutexGuard,
    },
    thread,
    time::{Duration, Instant},
};

use crate::cql::execute::execute_query;
use crate::cql::parser::{add_id_to_table_name, parse_data, parser, prepare_query_for_parser, extract_values_from_condition, extract_where_clause};
use crate::gossip_digest::GossipDigest;
use crate::gossip_protocol::{
    handle_ack_message, process_gossip, send_ack2, send_syn_to_random_nodes,
    serialize_gossip_digest,
};
use crate::native_protocol::{handle_error, handle_startup, Frame, OpCode};
use rand::Rng;

/// Node structure for a single element in the cluster.
/// id identifies the node uniquely. listener contains the ip address of
/// the node. message_sender and message receiver is to exchange messages
/// between nodes. data is the one that a node receives from another one
/// and stores. gossip_digest contains the information that is going to
/// be shared in gossip.
#[derive(Debug)]
pub struct Node {
    pub id: Arc<String>,
    pub listener: Arc<TcpListener>,
    message_sender: Sender<(String, String)>,
    gossip_digest: Arc<Mutex<HashMap<String, GossipDigest>>>,
    is_seed_node: bool,
    neighbors: Arc<Mutex<Vec<String>>>,
    node_connections: Arc<Mutex<HashMap<String, Vec<String>>>>,
    replicator_nodes: Arc<Mutex<Vec<String>>>,
}

fn take_ip_address_from_socket(listener: &TcpListener) -> io::Result<String> {
    let socket_address: SocketAddr = listener.local_addr()?;
    let string_socket_address: String = socket_address.to_string();
    let vector_socket_address: Vec<&str> = string_socket_address.split(':').collect();

    Ok(vector_socket_address[0].to_string())
}

fn initialize_replicators(id: &String){
    let id_i32: i32 = id.parse().expect("Cannot parse");

    if *id == "1".to_string(){
        
    }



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
            let mut rng = rand::thread_rng();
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

        let replicators = if Self::is_keyspace_1(&id) {
            vec![
                "1".to_string(),
                "2".to_string(),
                "3".to_string(),
                "4".to_string(),
            ]
        } else {
            vec![
                "5".to_string(),
                "6".to_string(),
                "7".to_string(),
                "8".to_string(),
            ]
        };

        Ok(Node {
            id: Arc::new(id),
            listener: Arc::new(listener),
            message_sender,
            gossip_digest: Arc::new(Mutex::new(node_information_for_gossip)),
            is_seed_node,
            neighbors: Arc::new(Mutex::new(initial_neighbors)),
            node_connections: Arc::new(Mutex::new(node_connections)),
            replicator_nodes: Arc::new(Mutex::new(replicators)),
        })
    }

    fn can_add_connection(node_connections: &HashMap<String, Vec<String>>, node_id: &str) -> bool {
        node_connections
            .get(node_id)
            .map_or(true, |connections| connections.len() < 2)
    }

    /// Starts node, exchanges information with nodes and prints the information
    /// about the node and the other nodes that it knows about
    pub fn run(&self) -> io::Result<()> {
        self.start_heartbeat_increment();
        self.start_gossip();
        self.start_discovery();
        self.start_periodic_print();
        self.start_sampling();
        self.start_connection_handler()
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

    fn handle_connection(
        mut stream: TcpStream,
        gossip_digest: &Arc<Mutex<HashMap<String, GossipDigest>>>,
        id: &Arc<String>,
        sender: &Sender<(String, String)>,
        replicator_nodes: &Arc<Mutex<Vec<String>>>,
    ) -> io::Result<()> {
        let mut buffer = [0; 1024];
        let size = stream.read(&mut buffer)?;
        if size == 0 {
            return Ok(());
        }

        // Es una conexión de cliente
        if let Ok(frame) = Frame::from_reader(&mut &buffer[..size]) {
            Self::handle_client_connection(&mut stream, id, Arc::clone(replicator_nodes), frame)
        } else {
            // Es una conexión de nodo
            let message = String::from_utf8_lossy(&buffer[..size]);
            Self::handle_node_connection(&mut stream, gossip_digest, id, sender, &message)
        }
    }

    fn handle_client_connection(
        stream: &mut TcpStream,
        id: &Arc<String>,
        replicator_nodes: Arc<Mutex<Vec<String>>>,
        initial_frame: Frame,
    ) -> io::Result<()> {
        let response = match initial_frame.opcode {
            OpCode::Startup => handle_startup(),
            OpCode::Query => {
                Self::handle_client_query(&initial_frame.body, id, Arc::clone(&replicator_nodes))
            }
            _ => handle_error("Unexpected OpCode"),
        };
        stream.write_all(&response.to_bytes())?;

        loop {
            let frame = Frame::from_reader(stream)?;
            let response = match frame.opcode {
                OpCode::Query => {
                    Self::handle_client_query(&frame.body, id, Arc::clone(&replicator_nodes))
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
        id: &String,
        replicator_nodes: Arc<Mutex<Vec<String>>>,
    ) -> Frame {
        let query_length = i32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;
        if body.len() < 4 + query_length {
            return Frame::new(OpCode::Error, b"Query incomplete".to_vec());
        }
        let query = String::from_utf8_lossy(&body[4..4 + query_length]).to_string();

        let condition = extract_where_clause(&query);
        println!("condition: {:?}",condition);
        let values = extract_values_from_condition(&condition);
        println!("values: {:?}",values);

        

        if query.contains("SELECT") {
            println!("Query received: {}", query);
    
            if query.contains("origin") {
                for value in values {
                    println!("LLEGO al value: {:?}",value);
                    let id_with_data = Self::hashing(value);
                    
                        println!("llego al retorno");
                        return Self::send_query_to_node_4(id_with_data, &query);
                    
                }
            }
    
            let mut result_body = Vec::new();
            result_body.extend_from_slice(&(2i32).to_be_bytes()); 
    
            let modified_query = add_id_to_table_name(&query, id);
    
            let mut query_parts = prepare_query_for_parser(&modified_query);
            let query = parser(&mut query_parts);
    
            match query {
                Ok(query) => match execute_query(query) {
                    Ok(result) => {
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
                        return Frame::new(OpCode::Result, result_body);
                    }
                    Err(e) => {
                        eprintln!("Error ejecutando la consulta: {}", e);
                    }
                },
                Err(e) => {
                    eprintln!("Error parseando la consulta: {}", e);
                }
            }
            Frame::new(OpCode::Result, result_body)
        } else if query.contains("INSERT") {
            let mut result_body = Vec::new();
            result_body.extend_from_slice(&(5i32).to_be_bytes()); // kind = 1 (Void)
            println!("Query received: {}", query);

            // PROBAMOS INSERT CON HASH 
            
            match Self::extract_origin_value(&query) {
                Some(value) => {
                    
                    println!("Valor para 'origin': {}", value);
            
                    println!("LLEGO al value: {:?}",value);
                    let id_with_data = Self::hashing(value);
                    println!("{}", id_with_data);
        
                    println!("llego al retorno");
                    return Self::send_query_to_node_4(id_with_data, &query);
                    
            
            
                },
                None => println!("No se encontró el valor para 'origin'."),
            }


            let modified_query = add_id_to_table_name(&query, id);
            let mut query_parts = prepare_query_for_parser(&modified_query);
            let query_parsed = parser(&mut query_parts);

            match query_parsed {
                Ok(query_parsed) => match execute_query(query_parsed) {
                    Ok(result) => {
                        println!("{}", result);
                        if result == "Insert executed successfully" {
                            let query_clone = query.to_string();
                            let id_clone = id.to_string();
                            let replicator_nodes_clone = Arc::clone(&replicator_nodes);
                            thread::spawn(move || {
                                let nodes = replicator_nodes_clone.lock().unwrap().clone();
                                if let Err(e) =
                                    Self::replicate_insert(&query_clone, &nodes, &id_clone)
                                {
                                    eprintln!("Error replicating INSERT: {}", e);
                                }
                            });
                        }
                        return Frame::new(OpCode::Result, result_body);
                    }
                    Err(e) => {
                        eprintln!("Error ejecutando la consulta: {}", e);
                    }
                },
                Err(e) => {
                    eprintln!("Error parseando la consulta: {}", e);
                }
            }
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


    fn extract_origin_value(query: &str) -> Option<String> {
        // Buscar la sección después de 'VALUES'
        if let Some(values_pos) = query.to_uppercase().find("VALUES") {
            // Extraer los valores entre paréntesis
            let values_section = &query[values_pos..];
            if let Some(start_pos) = values_section.find('(') {
                if let Some(end_pos) = values_section.find(')') {
                    let values_str = &values_section[start_pos+1..end_pos];
                    
                    // Dividir los valores por comas y eliminar espacios
                    let values: Vec<&str> = values_str.split(',').map(|v| v.trim()).collect();
                    
                    // El valor de 'origin' siempre está en la tercera posición (índice 2)
                    return values.get(2).map(|&v| v.trim_matches('\'').to_string());
                }
            }
        }
        
        None
    }

    pub fn hashing(value: String) -> /*Frame*/ usize {
        let id_data: usize = Self::return_id_with_data(value/*, token_ranges*/);
        println!("Data is in node {:?}", id_data);

        id_data
        
        /*
        let mut result_body: Vec<u8> = Vec::new();
        result_body.extend_from_slice(&(1i32).to_be_bytes()); // kind = 1 (Void)
        return Frame::new(OpCode::Result, result_body);
        */
    } 

    fn return_id_with_data(value: String/*, token_ranges: &Arc<Mutex<HashMap<String, Vec<(String, String)>>>>*/) -> usize {
        let hashed_value: usize = Self::hash_key(&value);
        println!("{:?}", hashed_value);

        (hashed_value % CANTIDAD_NODOS) + 1
    }

    pub fn hash_key(key: &str) -> usize {
        let mut buffer = Cursor::new(key.as_bytes());
        
        let hash = murmur3_32(&mut buffer, 0).unwrap();
        println!("VALOR DEL HASH {}",hash);
        println!("El valor va a caer en el nodo: {:?}", (hash % 8) + 1);

        hash.try_into().unwrap()
    }

    fn send_query_to_node_4(id: usize, query: &str) -> Frame {
        let address = format!("{}:{}", BASE_IP_ADDRESS, BASE_PORT + id);
        match TcpStream::connect(address) {
            Ok(mut stream) => {
                let message = format!("{},{},QUERY,{}", id, 0, query);
                if let Err(e) = stream.write_all(message.as_bytes()) {
                    eprintln!("Failed to send query to Node 4: {}", e);
                    return handle_error("Failed to send query to Node 4");
                }
    
                let mut buffer = [0; 1024];
                match stream.read(&mut buffer) {
                    Ok(size) => {
                        if size == 0 {
                            return handle_error("No response from Node 4");
                        }
                        
                        let response = String::from_utf8_lossy(&buffer[..size]);
                        let parts: Vec<&str> = response.split(',').collect();
                        if parts.len() >= 4 && parts[2] == "QUERY_RESULT" {
                            let result = parts[3..].join(",");
                            let mut result_body = Vec::new();
                            result_body.extend_from_slice(&(2i32).to_be_bytes()); // kind = 2 (Rows)
    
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
                            return Frame::new(OpCode::Result, result_body);
                        } else {
                            return handle_error("Invalid response from Node 4");
                        }
                    },
                    Err(e) => {
                        eprintln!("Failed to read response from Node 4: {}", e);
                        return handle_error("Failed to read response from Node 4");
                    }
                }
            },
            Err(e) => {
                eprintln!("Failed to connect to Node 4: {}", e);
                return handle_error("Failed to connect to Node 4");
            }
        }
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
            println!("{}", message_type);
            match message_type {
                "REPLICATE" => {
                    if parts.len() >= 4 {
                        let query = parts[3..].join(",");
                        let modified_query = add_id_to_table_name(&query, &id.to_string());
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
                        let modified_query = add_id_to_table_name(&query, &id_clone);
                        let mut query_parts = prepare_query_for_parser(&modified_query);
                        match parser(&mut query_parts) {
                            Ok(parsed_query) => match execute_query(parsed_query) {
                                Ok(result) => {
                                    println!("Executed query from Node {}: {}", node_id, result);
                                    let response = format!("{},{},QUERY_RESULT,{}", id, 0, result);
                                    stream.write_all(response.as_bytes())?;
                                },
                                Err(e) => {
                                    eprintln!("Error executing query from Node {}: {}", node_id, e);
                                    let error_response = format!("{},{},QUERY_ERROR,{}", id, 0, e);
                                    stream.write_all(error_response.as_bytes())?;
                                },
                            },
                            Err(e) => {
                                eprintln!("Error parsing query from Node {}: {}", node_id, e);
                                let error_response = format!("{},{},QUERY_ERROR,{}", id, 0, e);
                                stream.write_all(error_response.as_bytes())?;
                            },
                        }
                    } else {
                        eprintln!("Invalid QUERY message format from Node {}", node_id);
                        let error_response = format!("{},{},QUERY_ERROR,Invalid query format", id, 0);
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

    fn is_keyspace_1(id: &String) -> bool {
        id == "1" || id == "2" || id == "3" || id == "4"
    }

    fn replicate_insert(query: &str, replicator_nodes: &[String], id: &str) -> io::Result<()> {
        for node_id in replicator_nodes {
            if node_id != id {
                let address = format!(
                    "{}:{}",
                    BASE_IP_ADDRESS,
                    BASE_PORT + node_id.parse::<usize>().unwrap_or(0)
                );
                match TcpStream::connect(address) {
                    Ok(mut stream) => {
                        let message = format!("{},{},REPLICATE,{}", id, 0, query);
                        stream.write_all(message.as_bytes())?;
                    }
                    Err(e) => {
                        println!("Failed to connect to replicator Node {}: {}", node_id, e);
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::node::Node;
    use std::io::{Error, ErrorKind::InvalidData};

    #[test]
    fn assert_node_with_invalid_id_is_not_created() {
        let result: Result<Node, Error> = Node::new("-1".to_string());
        assert!(result.is_err());

        let error: Error = result.unwrap_err();
        assert_eq!(error.kind(), InvalidData);
        assert_eq!(error.to_string(), "Node id is not valid");
    }
}
